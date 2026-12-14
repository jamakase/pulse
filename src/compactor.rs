use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::prelude::*;
use tokio::sync::RwLock;

use crate::config::Config;
use crate::query;
use crate::wal::Wal;

pub async fn run_loop(config: Arc<Config>, wal: Arc<Wal>, lock: Arc<RwLock<()>>) {
    let mut interval = tokio::time::interval(Duration::from_secs(config.compact_interval_secs));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        interval.tick().await;
        match compact_once(&config, &wal, &lock).await {
            Ok(0) => {}
            Ok(n) => tracing::info!(sealed_files = n, "compacted WAL into Parquet"),
            Err(e) => tracing::error!(error = %e, "compaction failed"),
        }
        match merge_partitions(&config.events_dir(), &lock).await {
            Ok(0) => {}
            Ok(n) => tracing::info!(partitions = n, "merged small Parquet files"),
            Err(e) => tracing::error!(error = %e, "partition merge failed"),
        }
        if let Err(e) = enforce_ttl(&config.events_dir(), config.ttl_days) {
            tracing::error!(error = %e, "TTL cleanup failed");
        }
    }
}

/// Seal the current WAL, rewrite all sealed files into Hive-partitioned
/// Parquet (product=…/date=…), then delete them. The write lock is held for
/// the parquet-write + delete window so queries never see an event in both
/// the WAL and Parquet at once.
pub async fn compact_once(config: &Config, wal: &Wal, lock: &RwLock<()>) -> anyhow::Result<usize> {
    let sealed = wal.rotate_and_list_sealed()?;
    if sealed.is_empty() {
        return Ok(0);
    }

    let ctx = SessionContext::new();
    let paths: Vec<String> = sealed
        .iter()
        .map(|p| p.to_string_lossy().into_owned())
        .collect();
    let schema = query::wal_schema();
    let df = ctx
        .read_json(
            paths,
            JsonReadOptions::default()
                .schema(&schema)
                .file_extension(".ndjson"),
        )
        .await?;

    let events_dir = config.events_dir();
    let _guard = lock.write().await;
    df.write_parquet(
        &events_dir.to_string_lossy(),
        DataFrameWriteOptions::new()
            .with_partition_by(vec!["product".to_string(), "date".to_string()]),
        None,
    )
    .await?;
    for path in &sealed {
        std::fs::remove_file(path)?;
    }
    Ok(sealed.len())
}

/// Every compaction adds one small file to each partition it touches — with
/// steady traffic that is one file a minute, ~1000 a day. A query lists and
/// opens every file, so tens of thousands of them push even a one-day query
/// past the timeout. Fold them back: a past day into one file as soon as it
/// has two, today once it has `TODAY_MAX_FILES` (so roughly every half hour,
/// not every minute).
pub const TODAY_MAX_FILES: usize = 30;

/// Merge the small files of every partition that needs it. Returns how many
/// partitions were rewritten.
pub async fn merge_partitions(events_dir: &Path, lock: &RwLock<()>) -> anyhow::Result<usize> {
    if !events_dir.exists() {
        return Ok(0);
    }
    let today = chrono::Utc::now().format("%Y-%m-%d").to_string();
    let mut merged = 0;
    for product in std::fs::read_dir(events_dir)?.filter_map(|e| e.ok()) {
        if !product.path().is_dir() {
            continue;
        }
        for part in std::fs::read_dir(product.path())?.filter_map(|e| e.ok()) {
            let dir = part.path();
            let Some(date) = dir
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|n| n.strip_prefix("date="))
                .map(str::to_string)
            else {
                continue;
            };
            if !dir.is_dir() {
                continue;
            }
            let threshold = if date.as_str() >= today.as_str() {
                TODAY_MAX_FILES
            } else {
                2
            };
            if parquet_files(&dir)?.len() < threshold {
                continue;
            }
            // Held for the whole rewrite: erasure rewrites partitions under the
            // same lock, and queries must not see old and merged files at once.
            let _guard = lock.write().await;
            let files = parquet_files(&dir)?;
            if files.len() >= threshold {
                merge_partition(events_dir, &dir, &files).await?;
                merged += 1;
            }
        }
    }
    Ok(merged)
}

/// Rewrite `files` of one partition as a single file sorted by time. The new
/// file is written outside `events/` (queries scan everything under it), moved
/// in, and only then are the old files removed: a crash in between leaves
/// duplicates for one partition rather than losing it.
async fn merge_partition(
    events_dir: &Path,
    dir: &Path,
    files: &[std::path::PathBuf],
) -> anyhow::Result<()> {
    let ctx = SessionContext::new();
    let schema = query::parquet_file_schema();
    let paths: Vec<String> = files
        .iter()
        .map(|p| p.to_string_lossy().into_owned())
        .collect();
    let df = ctx
        .read_parquet(paths, ParquetReadOptions::default().schema(schema.as_ref()))
        .await?
        .sort(vec![col("occurred_at").sort(true, true)])?;

    let tmp_dir = events_dir.with_file_name(".merge");
    std::fs::create_dir_all(&tmp_dir)?;
    let name = format!(
        "merged-{}.parquet",
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
    );
    let tmp = tmp_dir.join(&name);
    df.write_parquet(
        &tmp.to_string_lossy(),
        DataFrameWriteOptions::new().with_single_file_output(true),
        None,
    )
    .await?;
    std::fs::rename(&tmp, dir.join(&name))?;
    for f in files {
        match std::fs::remove_file(f) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        }
    }
    Ok(())
}

fn parquet_files(dir: &Path) -> anyhow::Result<Vec<std::path::PathBuf>> {
    Ok(std::fs::read_dir(dir)?
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("parquet"))
        .collect())
}

/// Drop date partitions older than the TTL. Partitions are immutable, so this
/// is just directory removal.
pub fn enforce_ttl(events_dir: &Path, ttl_days: i64) -> anyhow::Result<()> {
    if ttl_days <= 0 || !events_dir.exists() {
        return Ok(());
    }
    let cutoff = (chrono::Utc::now() - chrono::Duration::days(ttl_days))
        .format("%Y-%m-%d")
        .to_string();
    for product in std::fs::read_dir(events_dir)?.filter_map(|e| e.ok()) {
        if !product.path().is_dir() {
            continue;
        }
        for part in std::fs::read_dir(product.path())?.filter_map(|e| e.ok()) {
            let path = part.path();
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if let Some(date) = name.strip_prefix("date=")
                && path.is_dir()
                && date < cutoff.as_str()
            {
                tracing::info!(partition = name, "dropping expired partition");
                std::fs::remove_dir_all(&path)?;
            }
        }
    }
    Ok(())
}
