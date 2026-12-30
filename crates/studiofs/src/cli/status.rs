//! `studiofs status` — show filesystem status.

mod summary;
use crate::cli::WRITE_PATH_OBSERVABILITY_FILE;
use crate::cli::cache_layout::describe_cache_layout_state;
use crate::cli::compatibility;
use crate::cli::utils::format_bytes;
use crate::diagnostics::{LocalDiagnosticsDiscovery, collector::LocalEvidenceReader};
use clap::Args;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use studiofs_cache::runtime::{
    CacheIndex, CacheIndexError, CacheIndexStats, LocalPayloadBackendKind,
    LocalPayloadRuntimeDetection, detect_cache_backends,
};
use studiofs_meta::compat::ClientCapabilities;
use studiofs_meta::counters;
use studiofs_meta::schema::{MetadataBackend, MetadataConfig};
use studiofs_meta::{MetaEngine, MetaError, RedbMetaEngine};
use studiofs_meta::{PgSyncDiagnostics, PgSyncPageDiagnostics};
use studiofs_vfs::{VfsFuseAsyncWriteSnapshot, VfsWritePathObservabilitySnapshot};
#[cfg(test)]
use uuid::Uuid;

const WRITE_PATH_STALE_WARN_MS: u64 = 5_000;

fn local_cache_path(meta_dir: &Path, cache_dir: Option<&Path>, volume_uuid: &str) -> PathBuf {
    let base = cache_dir
        .map(Path::to_path_buf)
        .unwrap_or_else(|| meta_dir.join("cache"));
    base.join(volume_uuid)
}

#[derive(Debug, Clone, Copy)]
pub enum Verbosity {
    Normal,
    Verbose,
}

impl Verbosity {
    fn is_verbose(self) -> bool {
        matches!(self, Self::Verbose)
    }
}

#[derive(Debug, Args)]
#[command(about = "Show local durability, shared publication and volume status")]
#[command(after_help = "\
EXAMPLES:
  studiofs status myvolume
  studiofs status myvolume --path shots --recursive
  studiofs status --path /mnt/studio/shot.exr --json
  studiofs status myvolume --verbose
  studiofs status myvolume --cache-dir D:\\cache\\studiofs

Path status requires a live mount. Cached bytes count whole objects, including
shared objects in full. Synced means published. It does not guarantee peer
catch-up or replace an orderly unmount.
")]
pub(crate) struct StatusArgs {
    /// Volume name (optional for an absolute mounted path)
    #[arg(required_unless_present = "path")]
    name: Option<String>,

    /// Mounted path, relative to the named volume or absolute
    #[arg(long, conflicts_with_all = ["cache_dir", "verbose"])]
    path: Option<PathBuf>,

    /// Summarize the subtree and list up to 20 entries other than synced
    #[arg(long, requires = "path")]
    recursive: bool,

    /// List every entry, including synced paths
    #[arg(long, requires = "recursive")]
    all: bool,

    /// Emit one versioned path status object
    #[arg(long, requires = "path")]
    json: bool,

    /// Override local cache base directory (defaults to `<meta-dir>/cache`)
    #[arg(long)]
    cache_dir: Option<PathBuf>,

    /// Include expert metrics, scratch details and bounded PostgreSQL size lookup
    #[arg(long)]
    verbose: bool,
}

impl StatusArgs {
    pub(super) fn execute(&self) -> anyhow::Result<i32> {
        if let Some(path) = &self.path {
            return super::path_sync::Query::Status {
                volume: self.name.as_deref(),
                path,
                recursive: self.recursive,
                all: self.all,
                json: self.json,
            }
            .execute();
        }
        let name = self
            .name
            .as_deref()
            .ok_or_else(|| anyhow::anyhow!("missing volume"))?;
        let meta_dir = super::utils::get_default_meta_dir(name)?;
        let verbosity = if self.verbose {
            Verbosity::Verbose
        } else {
            Verbosity::Normal
        };
        run(name, &meta_dir, self.cache_dir.as_deref(), verbosity)?;
        Ok(0)
    }
}

fn detect_backends_or_warn(
    cache_path: &Path,
    detector: impl FnOnce(&Path) -> std::io::Result<LocalPayloadRuntimeDetection>,
) -> Option<LocalPayloadRuntimeDetection> {
    match detector(cache_path) {
        Ok(detection) => Some(detection),
        Err(_) => {
            eprintln!("warning: failed to inspect cache backend contract");
            None
        }
    }
}

fn detect_backends(cache_path: &Path) -> Option<LocalPayloadRuntimeDetection> {
    detect_backends_or_warn(cache_path, detect_cache_backends)
}

fn format_ms(value: f64) -> String {
    format!("{value:.3}ms")
}

fn format_payload_limit_status(upload: &studiofs_vfs::VfsUploadStats) -> String {
    format!(
        "Payload limits upload/download Mbps: {}/{}; throttle wait upload/download: {}/{}",
        upload.upload_limit_mbps,
        upload.download_limit_mbps,
        format_ms(upload.upload_throttle_wait_nanos as f64 / 1_000_000.0),
        format_ms(upload.download_throttle_wait_nanos as f64 / 1_000_000.0)
    )
}

fn format_duration_us(value: u64) -> String {
    format_ms(value as f64 / 1_000.0)
}

fn format_optional_duration_us(value: Option<u64>) -> String {
    value
        .map(format_duration_us)
        .unwrap_or_else(|| "unknown".to_string())
}

fn format_version(value: Option<u64>) -> String {
    value
        .map(|value| value.to_string())
        .unwrap_or_else(|| "unknown".to_string())
}

fn format_cache_scrub(snapshot: &studiofs_vfs::VfsCacheScrubSnapshot, now_ms: u64) -> String {
    let last_pass = snapshot.cache_scrub_pass_completed_at.map_or_else(
        || "never".to_owned(),
        |timestamp| format_last_successful_sync(i64::try_from(timestamp).ok(), now_ms),
    );
    let progress = snapshot.progress.map_or_else(
        || "idle".to_owned(),
        |progress| {
            progress.last_object_id.map_or_else(
                || "starting".to_owned(),
                |id| format!("scanned through object {id}"),
            )
        },
    );
    let corrupt = snapshot.cache_scrub_corrupt;
    let total = corrupt.checksum + corrupt.missing + corrupt.size + corrupt.io;
    format!(
        "  Cache scrub: last pass {last_pass}, {progress}, {total} corrupt, {} refetch failures",
        snapshot.cache_scrub_refetch_failed
    )
}

fn shell_quote_cli_arg(value: &str) -> String {
    if !value.is_empty()
        && value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'-' | b'_' | b'.' | b':')
        })
    {
        value.to_string()
    } else if cfg!(windows) {
        // PowerShell single-quoted strings escape a quote by doubling it.
        format!("'{}'", value.replace('\'', "''"))
    } else {
        format!("'{}'", value.replace('\'', "'\\''"))
    }
}

fn format_scratch_over_limit_directories(
    volume_name: &str,
    entries: &[studiofs_vfs::ScratchPromoteOverLimitEntry],
) -> Vec<String> {
    let volume_arg = shell_quote_cli_arg(volume_name);
    entries
        .iter()
        .map(|entry| {
            let guidance = if entry.path_is_lossy {
                "manual promotion requires a UTF-8 path".to_owned()
            } else {
                let path_arg = shell_quote_cli_arg(&entry.relative_path);
                format!("run `studiofs scratch promote --volume {volume_arg} -- {path_arg}`")
            };
            format!(
                "  Scratch dir `{}` exceeds promote limit; {guidance} ({} > {} entries)",
                entry.relative_path, entry.entry_count, entry.entry_limit
            )
        })
        .collect()
}

fn format_scratch_status_section(
    volume_name: &str,
    scratch: Option<&studiofs_vfs::VfsScratchStatusSnapshot>,
    over_limit_fallback: &[studiofs_vfs::ScratchPromoteOverLimitEntry],
) -> Vec<String> {
    let mut lines = vec![String::new(), "Scratch".to_string(), "───────".to_string()];
    let Some(scratch) = scratch else {
        lines.push("  Status unavailable".to_string());
        lines.extend(format_scratch_over_limit_directories(
            volume_name,
            over_limit_fallback,
        ));
        return lines;
    };
    lines.extend([
        format!("  Entries:                 {}", scratch.entry_count),
        format!(
            "  Bytes:                   {}",
            format_bytes(scratch.total_bytes)
        ),
        format!(
            "  No longer matching rule: {}",
            scratch.no_longer_matching_count
        ),
        format!(
            "  Over promote limit:      {}",
            scratch.over_limit_directories.len()
        ),
        format!("  Conflicts:               {}", scratch.conflicts.len()),
        format!("  Orphans:                 {}", scratch.orphans.len()),
        format!(
            "  Tracked matching rule:   {}",
            scratch.tracked_matching_rule_count
        ),
        format!(
            "  Rule file warnings:      {}",
            scratch.rule_file_warnings.len()
        ),
    ]);

    for path in scratch.no_longer_matching_paths.iter().take(10) {
        lines.push(format!("    no longer matching: {path}"));
    }
    if scratch.no_longer_matching_count > 10 {
        lines.push(format!(
            "    ... and {} more",
            scratch.no_longer_matching_count - 10
        ));
    }

    lines.extend(format_scratch_over_limit_directories(
        volume_name,
        &scratch.over_limit_directories,
    ));

    for conflict in scratch.conflicts.iter().take(10) {
        let display = conflict
            .relative_path
            .as_deref()
            .unwrap_or(&conflict.conflict_name);
        lines.push(format!(
            "    conflict: `{display}` (was `{}`)",
            conflict.original_name
        ));
    }
    if scratch.conflicts.len() > 10 {
        lines.push(format!(
            "    ... and {} more conflicts",
            scratch.conflicts.len() - 10
        ));
    }

    for orphan in scratch.orphans.iter().take(10) {
        lines.push(format!(
            "    orphan: {} ({} entries, {})",
            orphan.id,
            orphan.entry_count,
            format_bytes(orphan.total_bytes)
        ));
    }
    if scratch.orphans.len() > 10 {
        lines.push(format!(
            "    ... and {} more orphans",
            scratch.orphans.len() - 10
        ));
    }

    for path in scratch.tracked_matching_rule_paths.iter().take(10) {
        lines.push(format!("    tracked matching rule: {path}"));
    }
    if scratch.tracked_matching_rule_count > 10 {
        lines.push(format!(
            "    ... and {} more tracked entries matching a rule",
            scratch.tracked_matching_rule_count - 10
        ));
    }

    for warning in &scratch.rule_file_warnings {
        let line_list: Vec<String> = warning.lines.iter().map(ToString::to_string).collect();
        lines.push(format!(
            "    warning: `{}` line(s) {} match `.studiofsignore` (rule files are always tracked)",
            warning.rule_file_path,
            line_list.join(", ")
        ));
    }

    lines
}

fn print_scratch_status_section(
    volume_name: &str,
    scratch: Option<&studiofs_vfs::VfsScratchStatusSnapshot>,
    over_limit_fallback: &[studiofs_vfs::ScratchPromoteOverLimitEntry],
) {
    for line in format_scratch_status_section(volume_name, scratch, over_limit_fallback) {
        println!("{line}");
    }
}

fn mounted_runtime_snapshot(
    discovery: &LocalDiagnosticsDiscovery,
) -> Option<crate::diagnostics::DiagnosticsRuntimeSnapshot> {
    let client = crate::diagnostics::LocalDiagnosticsClient::new(discovery.clone());
    let snapshot = crate::runtime_bridge::block_on(async {
        tokio::time::timeout(Duration::from_secs(2), client.runtime_snapshot()).await?
    })
    .ok()?;
    // Legacy Health may omit the PID, but runtime details require a matching publisher.
    (snapshot.write_path.publisher_pid == discovery.pid
        && snapshot.generated_unix_ms >= discovery.started_unix_ms
        && snapshot.generated_unix_ms <= current_unix_ms())
    .then_some(snapshot)
}

fn print_summary(
    name: &str,
    local: Option<(&str, MetadataBackend)>,
    unavailable: &str,
    verbosity: Verbosity,
) -> Option<LocalDiagnosticsDiscovery> {
    let evidence = super::utils::get_client_root().ok().and_then(|root| {
        crate::runtime_bridge::block_on(async {
            Ok::<_, std::io::Error>(
                LocalEvidenceReader::status_sample(&root, name, local.map(|(uuid, _)| uuid)).await,
            )
        })
        .ok()
        .flatten()
    });
    let raw = evidence.as_ref().map(|(_, health)| health);
    let sample = summary::classify(raw, local.map(|(_, backend)| backend), current_unix_ms());
    println!(
        "{}",
        summary::render(&sample, raw, raw.is_none().then_some(unavailable))
    );
    if let Some(h) = raw {
        let pg = &h.synchronization.state.pg_sync;
        if verbosity.is_verbose() {
            print_pg_sync_diagnostics(pg);
        }
        println!("  {}", format_payload_limit_status(&h.upload));
    }
    evidence.map(|(d, _)| d)
}

fn format_page(page: Option<&PgSyncPageDiagnostics>) -> String {
    let Some(page) = page else {
        return "none".to_string();
    };
    let first = format_version(page.first_batch_version);
    let last = format_version(page.last_batch_version);
    let batch_unit = if page.batch_count == 1 {
        "batch"
    } else {
        "batches"
    };
    let event_unit = if page.event_count == 1 {
        "event"
    } else {
        "events"
    };
    let oversized = if page.oversized { ", oversized" } else { "" };
    format!(
        "{first}..{last} ({} {batch_unit}, {} {event_unit}, {}, more={}, query={}, apply={}, total={}{oversized})",
        page.batch_count,
        page.event_count,
        format_bytes(page.response_bytes),
        page.has_more,
        format_duration_us(page.query_duration_us),
        format_duration_us(page.apply_duration_us),
        format_duration_us(page.total_duration_us),
    )
}

fn current_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| u64::try_from(duration.as_millis()).ok())
        .unwrap_or_default()
}

fn format_last_successful_sync(timestamp: Option<i64>, now_ms: u64) -> String {
    let Some(timestamp) = timestamp.and_then(|timestamp| u64::try_from(timestamp).ok()) else {
        return "unknown".to_string();
    };
    let age_ms = now_ms.saturating_sub(timestamp);
    if age_ms < 1_000 {
        format!("{age_ms}ms ago")
    } else if age_ms < 60_000 {
        format!("{:.1}s ago", age_ms as f64 / 1_000.0)
    } else if age_ms < 3_600_000 {
        format!("{:.1}m ago", age_ms as f64 / 60_000.0)
    } else {
        format!("{:.1}h ago", age_ms as f64 / 3_600_000.0)
    }
}

fn format_sync_backend(backend: Option<MetadataBackend>) -> &'static str {
    match backend {
        Some(MetadataBackend::Postgres) => "PostgreSQL",
        Some(MetadataBackend::RedisCompatible) => "Valkey / Redis-compatible",
        Some(MetadataBackend::RedbLocal) => "local redb only",
        // Diagnostics served by a mounted process that predates the field.
        None => "unknown",
    }
}

fn format_sync_progress(diagnostics: &PgSyncDiagnostics) -> String {
    let applied = format_version(diagnostics.local_applied_version);
    let cursor = match diagnostics.startup_target_version {
        Some(target) => format!(
            "  Local applied/target:   {applied}/{target}\n  Target remaining:       {}",
            format_version(diagnostics.remaining_version_distance)
        ),
        None => format!("  Local applied version:  {applied}"),
    };
    let checkpoint = &diagnostics.checkpoint;
    format!(
        concat!(
            "{} Sync\n────────────────\n",
            "  Lifecycle:              {:?}\n",
            "{}\n",
            "  Remote head:            {}\n",
            "  Checkpoint version:     {}\n",
            "  Checkpoint payload:     {}\n",
            "  Checkpoint timings:     build={}, publish={}, total={}\n",
            "  Current page:           {}\n",
            "  Last page:              {}\n",
            "  Source connected:       {}"
        ),
        format_sync_backend(diagnostics.backend),
        diagnostics.lifecycle,
        cursor,
        format_version(diagnostics.remote_head_version),
        format_version(checkpoint.checkpoint_version),
        checkpoint
            .last_checkpoint_payload_bytes
            .map(format_bytes)
            .unwrap_or_else(|| "unknown".to_string()),
        format_optional_duration_us(checkpoint.last_checkpoint_build_duration_us),
        format_optional_duration_us(checkpoint.last_checkpoint_publish_duration_us),
        format_optional_duration_us(checkpoint.last_checkpoint_total_duration_us),
        format_page(diagnostics.current_page.as_ref()),
        format_page(diagnostics.last_page.as_ref()),
        if diagnostics.source_connected {
            "yes"
        } else {
            "no"
        },
    )
}

fn print_pg_sync_diagnostics(diagnostics: &PgSyncDiagnostics) {
    if diagnostics.byos_quarantined_events != 0 {
        println!(
            "  BYOS conflict:          {} unpublished journal events quarantined. Preserve this cache for explicit recovery.",
            diagnostics.byos_quarantined_events
        );
    }
    let refresh_state = if diagnostics.checkpoint.refresh_needed {
        "needed"
    } else {
        "not needed"
    };
    if let Some(reason) = diagnostics.checkpoint.refresh_reason {
        println!("  Checkpoint refresh:     {refresh_state} ({reason})");
    } else {
        println!("  Checkpoint refresh:     {refresh_state}");
    }
    println!(
        "  Write authority:        {}",
        if diagnostics.write_authority {
            "read-write"
        } else {
            "read-only"
        }
    );
    if let Some(reason) = diagnostics.write_authority_reason {
        println!("  Authority reason:       {reason}");
    }
    println!(
        "  Metadata backend:       {}",
        format_sync_backend(diagnostics.backend)
    );
    println!("  Sync errors:            {}", diagnostics.sync_errors);
    println!(
        "  Last successful sync:   {}",
        format_last_successful_sync(diagnostics.last_successful_sync_unix_ms, current_unix_ms(),)
    );
    println!(
        "  Last sync error:        {}",
        if diagnostics.last_sync_error.is_some() {
            "present (redacted)"
        } else {
            "none"
        }
    );
    println!(
        "  Rebootstrap required:   {}",
        if diagnostics.rebootstrap_required {
            "yes"
        } else {
            "no"
        }
    );
}

fn format_finite_ms(value: f64) -> String {
    if value.is_finite() {
        format_ms(value)
    } else {
        "unavailable".to_string()
    }
}

fn format_quantile_ms(value: f64, saturated: bool) -> String {
    if saturated {
        format!("{}+ (saturated)", format_ms(value))
    } else {
        format_ms(value)
    }
}

fn format_staged_upload_cache_pressure_line(
    snapshot: &VfsWritePathObservabilitySnapshot,
) -> String {
    format!(
        "  Staged current/peak/upload/cache pressure: {}/{}/{}/{}",
        format_bytes(snapshot.dirty_pressure.pending_persisted_slice_bytes as u64),
        format_bytes(snapshot.dirty_pressure.staged_peak_bytes as u64),
        format_bytes(snapshot.dirty_pressure.pending_upload_bytes as u64),
        format_bytes(snapshot.dirty_pressure.cache_pressure_bytes as u64)
    )
}

fn format_optional_bytes(value: Option<usize>) -> String {
    value
        .map(|bytes| format_bytes(bytes as u64))
        .unwrap_or_else(|| "unbounded".to_string())
}

fn format_optional_count(value: Option<usize>) -> String {
    value
        .map(|count| count.to_string())
        .unwrap_or_else(|| "unbounded".to_string())
}

fn format_optional_profile_bytes(value: Option<u64>) -> String {
    value
        .map(format_bytes)
        .unwrap_or_else(|| "unavailable".to_string())
}

fn format_optional_profile_count(value: Option<u16>) -> String {
    value
        .map(|count| count.to_string())
        .unwrap_or_else(|| "unavailable".to_string())
}

fn format_optional_switch(value: Option<bool>) -> &'static str {
    match value {
        Some(true) => "on",
        Some(false) => "off",
        None => "unavailable",
    }
}

fn has_raw_fuse_profile_knobs(snapshot: &VfsFuseAsyncWriteSnapshot) -> bool {
    snapshot.shared_buffer_budget_bytes.is_some()
        || snapshot.read_buffer_budget_bytes.is_some()
        || snapshot.write_buffer_budget_bytes.is_some()
        || snapshot.prefetch_concurrency.is_some()
        || snapshot.upload_concurrency.is_some()
        || snapshot.download_concurrency.is_some()
        || snapshot.kernel_writeback_cache.is_some()
}

fn format_fuse_profile_buffer_knobs(snapshot: &VfsFuseAsyncWriteSnapshot) -> String {
    if let Some(bytes) = snapshot.shared_buffer_budget_bytes {
        format!("shared {}", format_bytes(bytes))
    } else {
        format!(
            "read {}, write {}",
            format_optional_profile_bytes(snapshot.read_buffer_budget_bytes),
            format_optional_profile_bytes(snapshot.write_buffer_budget_bytes)
        )
    }
}

fn format_fuse_async_write_diagnostics(snapshot: &VfsFuseAsyncWriteSnapshot) -> Vec<String> {
    let mode = if snapshot.enabled {
        "enabled"
    } else {
        "disabled"
    };
    let has_profile_knobs = has_raw_fuse_profile_knobs(snapshot);
    let mut lines = Vec::with_capacity(if has_profile_knobs { 6 } else { 5 });
    lines.push(format!(
        "  FUSE async writes:        {mode} (profile: {})",
        match snapshot.linux_fuse_profile.as_ref() {
            profile @ ("direct" | "adaptive" | "kernel" | "raw-macfuse-like" | "conservative"
            | "high-throughput") => profile,
            _ => "unknown",
        }
    ));
    if has_profile_knobs {
        lines.push(format!(
            "  FUSE profile knobs:       {}, prefetch {}, upload {}, download {}, writeback {}",
            format_fuse_profile_buffer_knobs(snapshot),
            format_optional_profile_count(snapshot.prefetch_concurrency),
            format_optional_profile_count(snapshot.upload_concurrency),
            format_optional_profile_count(snapshot.download_concurrency),
            format_optional_switch(snapshot.kernel_writeback_cache)
        ));
    }
    lines.push(format!(
        "  FUSE async pending:       {} writes, {} current, {} peak",
        snapshot.pending_writes,
        format_bytes(snapshot.pending_bytes as u64),
        format_bytes(snapshot.peak_pending_bytes as u64)
    ));
    lines.push(format!(
        "  FUSE async caps:          max {}, max writes {}, per-handle {}",
        format_optional_bytes(snapshot.max_pending_bytes),
        format_optional_count(snapshot.max_pending_writes),
        format_optional_bytes(snapshot.per_handle_pending_bytes)
    ));
    lines.push(format!(
        "  FUSE async completions:   {} ok, {} errors, {} task failures",
        snapshot.completed_writes, snapshot.failed_writes, snapshot.task_failed_writes
    ));
    lines.push(format!(
        "  FUSE async waits:         admission {}/{}, barriers {}/{}",
        snapshot.admission_waits,
        format_finite_ms(snapshot.admission_wait_total_ms),
        snapshot.barrier_waits,
        format_finite_ms(snapshot.barrier_wait_total_ms)
    ));
    lines
}

fn snapshot_freshness(snapshot_age_ms: u64) -> &'static str {
    if snapshot_age_ms > WRITE_PATH_STALE_WARN_MS {
        "stale"
    } else {
        "fresh"
    }
}

fn stale_snapshot_warning(snapshot_age_ms: u64) -> Option<&'static str> {
    (snapshot_age_ms > WRITE_PATH_STALE_WARN_MS)
        .then_some("mounted metrics are stale; publisher may be stopped")
}

fn metrics_volume_path(metrics_path: &Path) -> Option<&Path> {
    metrics_path.parent()
}

fn read_write_path_observability(
    cache_path: &Path,
) -> Option<(PathBuf, VfsWritePathObservabilitySnapshot)> {
    let metrics_path = cache_path.join(WRITE_PATH_OBSERVABILITY_FILE);
    use std::io::Read;
    let metadata = std::fs::symlink_metadata(&metrics_path).ok()?;
    if !metadata.is_file() || metadata.len() > 1024 * 1024 {
        return None;
    }
    let file = std::fs::File::open(&metrics_path).ok()?;
    let snapshot = serde_json::from_reader(file.take(1024 * 1024)).ok()?;
    Some((metrics_path, snapshot))
}

fn read_write_path_observability_from_cache_root(
    cache_root: &Path,
    volume_uuid: Option<&str>,
) -> Option<(PathBuf, VfsWritePathObservabilitySnapshot)> {
    let uuid = volume_uuid?;
    uuid::Uuid::parse_str(uuid).ok()?;
    read_write_path_observability(&cache_root.join(uuid))
}

fn print_cached_header(metrics_path: &Path, generated: u64) {
    println!("  Metrics file:              {}", metrics_path.display());
    if let Some(volume_path) = metrics_volume_path(metrics_path) {
        println!("  Metrics volume:            {}", volume_path.display());
    }
    let Some(snapshot_age_ms) = current_unix_ms()
        .checked_sub(generated)
        .filter(|_| generated != 0)
    else {
        println!("  Snapshot age:              unknown");
        return;
    };
    println!("  Snapshot age:              {}ms", snapshot_age_ms);
    println!(
        "  Snapshot freshness:        {}",
        snapshot_freshness(snapshot_age_ms)
    );
    if let Some(warning) = stale_snapshot_warning(snapshot_age_ms) {
        println!("  Warning:                   {warning}");
    }
}

fn print_mounted_write_path_fallback(
    mounted_write_path: Option<(PathBuf, VfsWritePathObservabilitySnapshot)>,
) {
    println!("\nCached Write Path (historical only)");
    println!("──────────────────");
    let Some((metrics_path, snapshot)) = mounted_write_path else {
        println!("  Metrics file:              unavailable");
        println!("  Hint:                      check --cache-dir or wait for mounted publisher");
        return;
    };

    print_cached_header(&metrics_path, snapshot.generated_unix_ms);
    println!("  Uptime:                    {:.1}s", snapshot.uptime_secs);
    println!("  {}", format_payload_limit_status(&snapshot.upload));
    println!(
        "  flush barrier calls:       {} ({:.2}/s)",
        snapshot.flush_barrier_calls, snapshot.flush_barrier_calls_per_sec
    );
    println!(
        "  landing accepted writes:   {} ({}, {:.2}MiB/s)",
        snapshot.landing_zone.accepted_writes,
        format_bytes(snapshot.landing_zone.accepted_bytes),
        snapshot.landing_zone.accepted_mib_per_sec
    );
    println!(
        "  landing recoverable segs:  {}",
        snapshot.landing_zone.recoverable_segments
    );
    println!(
        "  landing accept avg/max:    {}/{}",
        format_ms(snapshot.landing_zone.accept_avg_ms),
        format_ms(snapshot.landing_zone.accept_max_ms)
    );
    println!(
        "  landing syncs data/manifest/rewrite: {}/{}/{}",
        snapshot.landing_zone.data_syncs,
        snapshot.landing_zone.manifest_syncs,
        snapshot.landing_zone.manifest_rewrites
    );
    println!(
        "  payload_store_sync_data calls: {} ({:.2}/s)",
        snapshot.payload_store_sync_data.calls, snapshot.payload_store_sync_data.calls_per_sec
    );
    println!(
        "  payload bursts count/bytes: {}/{}",
        snapshot.payload_burst.bursts,
        format_bytes(snapshot.payload_burst.total_bytes)
    );
    println!(
        "  payload persist calls/avg/max: {}/{}/{}",
        snapshot.payload_persist.calls,
        format_ms(snapshot.payload_persist.avg_ms),
        format_ms(snapshot.payload_persist.max_ms)
    );
    println!(
        "  metadata commit calls/avg/max: {}/{}/{}",
        snapshot.metadata_commit.calls,
        format_ms(snapshot.metadata_commit.avg_ms),
        format_ms(snapshot.metadata_commit.max_ms)
    );
    for line in format_fuse_async_write_diagnostics(&snapshot.fuse_async_write) {
        println!("{line}");
    }
}

fn scan_cache_usage(
    detection: Option<&LocalPayloadRuntimeDetection>,
) -> Result<Option<(CacheIndexStats, usize)>, CacheIndexError> {
    detection
        .filter(|detection| detection.runtime_backend() == Some(LocalPayloadBackendKind::Current))
        .map(|detection| CacheIndex::read_status(&detection.layout.redb_index_path))
        .transpose()
}

const REMOTE_METADATA_SIZE_TIMEOUT: Duration = Duration::from_secs(10);

/// Query the persisted PostgreSQL metadata size with a bounded deadline.
///
/// Callers must not hold a local redb handle across this call: a mount started
/// meanwhile must be able to take exclusive ownership of the cache.
/// Metadata-backend lines for `status`. Redis has no size query yet, so it
/// reports the volume id and a typed gap; no URL is printed.
fn format_meta_backend_lines(metadata: &MetadataConfig, remote_size: Option<u64>) -> Vec<String> {
    let heading = format!(
        "\n  Meta backend: {}",
        format_sync_backend(Some(metadata.backend))
    );
    if metadata.backend == MetadataBackend::Postgres
        && let Some(pg) = &metadata.postgres
    {
        let size = remote_size.map_or_else(|| "unavailable".to_owned(), format_bytes);
        return vec![
            heading,
            format!("  Postgres vol:  {}", pg.volume_id),
            format!("  Postgres size: {size}"),
        ];
    }
    if metadata.backend == MetadataBackend::RedisCompatible {
        let volume = metadata
            .shared_volume_id()
            .map_or_else(|| "unknown".to_owned(), |id| id.to_string());
        return vec![
            heading,
            format!("  Valkey vol:    {volume}"),
            "  Valkey size:   unavailable".to_owned(),
        ];
    }
    vec![heading]
}

fn read_remote_metadata_size(pg: &studiofs_meta::schema::PostgresConfig) -> anyhow::Result<u64> {
    crate::runtime_bridge::block_on(async {
        tokio::time::timeout(REMOTE_METADATA_SIZE_TIMEOUT, async {
            let mut admin = studiofs_meta::open_shared_metadata_admin(&pg.url).await?;
            let size = admin.remote_metadata_size(pg.volume_id).await;
            admin.abort().await;
            Ok::<_, anyhow::Error>(size?)
        })
        .await
        .map_err(|_| {
            anyhow::anyhow!(
                "timed out after {}s",
                REMOTE_METADATA_SIZE_TIMEOUT.as_secs()
            )
        })?
    })
}

pub fn run(
    name: &str,
    meta_dir: &Path,
    cache_dir: Option<&Path>,
    verbosity: Verbosity,
) -> anyhow::Result<()> {
    let db_path = meta_dir.join(format!("{name}.db"));

    let local = match RedbMetaEngine::open_read_only(&db_path) {
        Ok(local) => local,
        Err(MetaError::NotFormatted) => {
            let sample = summary::classify(None, None, current_unix_ms());
            println!(
                "{}",
                summary::render(
                    &sample,
                    None,
                    Some("local metadata not found, check the volume name and client root")
                )
            );
            return Ok(());
        }
        Err(error @ MetaError::RedbDatabaseBusy) => {
            let Some(session) = print_summary(
                name,
                None,
                "metadata busy and diagnostics unavailable, keep the cache and check the mount",
                verbosity,
            ) else {
                return Err(error.into());
            };
            println!("  Name:       {name}");
            println!("  Metadata:   busy (mounted)");
            if verbosity.is_verbose() {
                if let Some(snapshot) = mounted_runtime_snapshot(&session) {
                    if let Some(quota) = snapshot.logical_quota {
                        println!(
                            "  Logical quota: {} used / {} total / {} free bytes",
                            quota.used_bytes, quota.limit_bytes, quota.free_bytes
                        );
                    }
                    if let Some(scrub) = snapshot.cache_scrub {
                        println!("{}", format_cache_scrub(&scrub, current_unix_ms()));
                    }
                    let fallback = snapshot
                        .scratch_auto_promote
                        .as_ref()
                        .map_or(&[][..], |s| s.over_limit_directories.as_slice());
                    print_scratch_status_section(name, snapshot.scratch_status.as_ref(), fallback);
                } else {
                    println!("  Runtime detail unavailable");
                }
                let base = cache_dir
                    .map(Path::to_path_buf)
                    .unwrap_or_else(|| meta_dir.join("cache"));
                print_mounted_write_path_fallback(read_write_path_observability_from_cache_root(
                    &base,
                    Some(&session.volume_uuid),
                ));
            }
            return Ok(());
        }
        Err(error) => return Err(error.into()),
    };
    let (
        format_info,
        local_compatibility,
        total_inodes,
        used_space,
        next_inode,
        logical_quota,
        scratch_status,
    ) = {
        let engine: &dyn MetaEngine = &local;
        let format_info = engine
            .get_format_info()
            .map_err(|_| anyhow::anyhow!("cannot read local volume format"))?;
        anyhow::ensure!(
            format_info.name == name && uuid::Uuid::parse_str(&format_info.uuid).is_ok(),
            "local volume identity unavailable"
        );
        studiofs_meta::ensure_supported_format_version(&format_info)?;
        let (_, local_compatibility) = local.upgrade_and_cutover_state()?;

        let total_inodes = engine.get_counter(counters::TOTAL_INODES)?;
        let used_space = engine.get_counter(counters::USED_SPACE)?;
        let next_inode = engine.get_counter(counters::NEXT_INODE)?;
        let logical_quota = if verbosity.is_verbose()
            && let Some(store) = engine.retained_store()
            && let Some(limit) = store.volume_settings()?.logical_quota_bytes
        {
            let used = engine.logical_usage(&Default::default())?;
            let free = u128::from(limit).saturating_sub(used);
            Some((used, limit, free))
        } else {
            None
        };
        let scratch_status = verbosity.is_verbose().then(|| {
            studiofs_vfs::inspect_scratch_status(
                engine,
                studiofs_vfs::scratch_promote_entry_limit_from_env(),
            )
        });
        (
            format_info,
            local_compatibility,
            total_inodes,
            used_space,
            next_inode,
            logical_quota,
            scratch_status,
        )
    };
    // Release the shared metadata lock before inspecting the payload index or
    // querying PostgreSQL, so a mount started meanwhile is not blocked.
    drop(local);

    print_summary(
        name,
        Some((&format_info.uuid, format_info.metadata.backend)),
        "volume stopped or diagnostics unavailable, check the mount and refresh status",
        verbosity,
    );
    let remote_size = format_info
        .metadata
        .postgres
        .as_ref()
        .filter(|_| {
            verbosity.is_verbose() && format_info.metadata.backend == MetadataBackend::Postgres
        })
        .and_then(|pg| {
            read_remote_metadata_size(pg)
                .inspect_err(|_| eprintln!("warning: remote metadata size is unavailable"))
                .ok()
        });

    let cache_path = local_cache_path(meta_dir, cache_dir, &format_info.uuid);
    let cache_backend_detection = detect_backends(&cache_path);
    let cache_usage = match scan_cache_usage(cache_backend_detection.as_ref()) {
        Ok(stats) => stats,
        Err(_) => {
            eprintln!("warning: failed to read local cache index");
            None
        }
    };
    let mounted_write_path = if verbosity.is_verbose() {
        read_write_path_observability(&cache_path)
    } else {
        None
    };

    let local_db_size = std::fs::metadata(&db_path).map(|m| m.len()).unwrap_or(0);

    println!("StudioFS Volume Status");
    println!("──────────────────────");
    println!("  Name:       {}", format_info.name);
    println!("  UUID:       {}", format_info.uuid);
    println!(
        "  Block size: {} MiB",
        format_info.block_size / (1024 * 1024)
    );

    for line in format_meta_backend_lines(&format_info.metadata, remote_size) {
        println!("{line}");
    }

    println!("\n  Inodes:     {}", total_inodes);
    println!("  Next inode: {}", next_inode);
    println!("  Next inode/object ID: {}", next_inode);

    if let Some((used, limit, free)) = logical_quota {
        println!("  Logical quota: {used} used / {limit} total / {free} free bytes");
    }
    println!("\n  Used space: {}", format_bytes(used_space));

    println!("\n  Metadata:   {:?}", db_path);
    println!("  Meta size:   {}", format_bytes(local_db_size));

    println!("\nCompatibility (local only)");
    println!("──────────────────────────");
    for line in compatibility::format_local_status(
        &ClientCapabilities::for_backend(format_info.metadata.backend),
        name,
        format_info.format_version,
        local_compatibility.unpublished_events,
    ) {
        println!("{line}");
    }

    println!("\nLocal Cache");
    println!("───────────");
    println!("  Root:                {}", cache_path.display());
    let runtime_ready = cache_backend_detection
        .as_ref()
        .and_then(LocalPayloadRuntimeDetection::runtime_backend)
        == Some(LocalPayloadBackendKind::Current);
    let contract_state = describe_cache_layout_state(cache_backend_detection.as_ref());
    let remediation = if let Some(detection) = cache_backend_detection.as_ref() {
        if detection.runtime_backend() == Some(LocalPayloadBackendKind::Current) {
            "none"
        } else if detection.has_runtime_layout() {
            "runtime layout is incomplete; mount will reprovision missing runtime directories on first use"
        } else {
            "mount will provision the local cache layout on first use"
        }
    } else {
        "inspect the cache root manually"
    };
    println!(
        "  Runtime:             {}",
        LocalPayloadBackendKind::Current
    );
    println!(
        "  Runtime readiness:   {}",
        if runtime_ready { "ready" } else { "blocked" }
    );
    println!("  Cache layout state:  {}", contract_state);
    if let Some(detection) = cache_backend_detection.as_ref() {
        println!(
            "  Local cache index:   {} ({})",
            detection.layout.redb_index_path.display(),
            if detection.index_exists {
                "present"
            } else {
                "absent"
            }
        );
        println!(
            "  Local cache payload: {} ({})",
            detection.layout.payload_objects_dir.display(),
            if detection.payload_objects_dir_exists {
                "present"
            } else {
                "absent"
            }
        );
        println!(
            "  Local cache upload:  {} ({})",
            detection.layout.upload_stage_objects_dir.display(),
            if detection.upload_objects_dir_exists {
                "present"
            } else {
                "absent"
            }
        );
        println!(
            "  Runtime root:        {}",
            detection.layout.runtime_root.display()
        );
    }
    println!("  Init guidance:       {}", remediation);
    println!(
        "  Reconcile needed:    {}",
        match cache_usage {
            Some((stats, pending)) if stats.dirty_bytes > 0 || pending > 0 => "yes",
            Some(_) => "no",
            None => "unknown",
        }
    );
    if let Some((stats, pending_uploads)) = cache_usage {
        println!(
            "  Usage bytes:         {}",
            format_bytes(stats.current_bytes)
        );
        println!("  Dirty bytes:         {}", format_bytes(stats.dirty_bytes));
        println!(
            "  Evictable bytes:     {}",
            format_bytes(stats.evictable_bytes)
        );
        println!("  Pending uploads:    {}", pending_uploads);
    } else {
        println!("  Usage bytes:         unknown");
        println!("  Dirty bytes:         unknown");
        println!("  Evictable bytes:     unknown");
        println!("  Pending uploads:    unknown");
    }

    match scratch_status {
        None => (),
        Some(Ok(scratch_status)) => {
            print_scratch_status_section(name, Some(&scratch_status), &[]);
        }
        Some(Err(_)) => {
            eprintln!("warning: failed to inspect scratch status");
        }
    }

    if verbosity.is_verbose() {
        println!("\nCached Write Path (historical only)");
        println!("──────────────────");
        if let Some((metrics_path, snapshot)) = mounted_write_path {
            print_cached_header(&metrics_path, snapshot.generated_unix_ms);
            println!("  Uptime:                    {:.1}s", snapshot.uptime_secs);
            println!(
                "  flush barrier calls:       {} ({:.2}/s)",
                snapshot.flush_barrier_calls, snapshot.flush_barrier_calls_per_sec
            );
            println!(
                "  landing accepted writes:   {} ({}, {:.2}MiB/s)",
                snapshot.landing_zone.accepted_writes,
                format_bytes(snapshot.landing_zone.accepted_bytes),
                snapshot.landing_zone.accepted_mib_per_sec
            );
            println!(
                "  landing recoverable segs:  {}",
                snapshot.landing_zone.recoverable_segments
            );
            println!(
                "  landing accept avg/max:    {}/{}",
                format_ms(snapshot.landing_zone.accept_avg_ms),
                format_ms(snapshot.landing_zone.accept_max_ms)
            );
            println!(
                "  landing syncs data/manifest/rewrite: {}/{}/{}",
                snapshot.landing_zone.data_syncs,
                snapshot.landing_zone.manifest_syncs,
                snapshot.landing_zone.manifest_rewrites
            );
            println!(
                "  landing sync total/avg/max: {}/{}/{}",
                format_ms(snapshot.landing_zone.sync_total_ms),
                format_ms(snapshot.landing_zone.sync_avg_ms),
                format_ms(snapshot.landing_zone.sync_max_ms)
            );
            println!(
                "  payload_store_sync_data calls: {} ({:.2}/s)",
                snapshot.payload_store_sync_data.calls,
                snapshot.payload_store_sync_data.calls_per_sec
            );
            println!(
                "  payload_store_sync_data total: {}",
                format_ms(snapshot.payload_store_sync_data.total_ms)
            );
            println!(
                "  payload_store_sync_data avg:   {}",
                format_ms(snapshot.payload_store_sync_data.avg_ms)
            );
            println!(
                "  payload_store_sync_data max:   {}",
                format_ms(snapshot.payload_store_sync_data.max_ms)
            );
            println!(
                "  payload_store_sync_data p50/p95/p99: {}/{}/{}",
                format_quantile_ms(
                    snapshot.payload_store_sync_data.latency_quantiles_ms.p50,
                    snapshot
                        .payload_store_sync_data
                        .latency_quantiles_saturated
                        .p50
                ),
                format_quantile_ms(
                    snapshot.payload_store_sync_data.latency_quantiles_ms.p95,
                    snapshot
                        .payload_store_sync_data
                        .latency_quantiles_saturated
                        .p95
                ),
                format_quantile_ms(
                    snapshot.payload_store_sync_data.latency_quantiles_ms.p99,
                    snapshot
                        .payload_store_sync_data
                        .latency_quantiles_saturated
                        .p99
                )
            );
            println!(
                "  sync barrier queue wait total/avg/max: {}/{}/{}",
                format_ms(snapshot.payload_store_sync_data.queue_wait_total_ms),
                format_ms(snapshot.payload_store_sync_data.queue_wait_avg_ms),
                format_ms(snapshot.payload_store_sync_data.queue_wait_max_ms)
            );
            println!(
                "  sync barrier interval avg/max: {}/{}",
                format_ms(snapshot.payload_store_sync_data.barrier_interval_avg_ms),
                format_ms(snapshot.payload_store_sync_data.barrier_interval_max_ms)
            );
            println!(
                "  payload bursts count/bytes: {}/{}",
                snapshot.payload_burst.bursts,
                format_bytes(snapshot.payload_burst.total_bytes)
            );
            println!(
                "  payload burst avg bytes/max bytes: {}/{}",
                format_bytes(snapshot.payload_burst.avg_bytes_per_burst as u64),
                format_bytes(snapshot.payload_burst.max_bytes_per_burst)
            );
            println!(
                "  payload burst avg payloads/max payloads: {:.2}/{}",
                snapshot.payload_burst.avg_payloads_per_burst,
                snapshot.payload_burst.max_payloads_per_burst
            );
            println!(
                "  payload burst avg interval/max interval: {}/{}",
                format_ms(snapshot.payload_burst.avg_interval_ms),
                format_ms(snapshot.payload_burst.max_interval_ms)
            );
            println!(
                "  payload persist calls/avg/max: {}/{}/{}",
                snapshot.payload_persist.calls,
                format_ms(snapshot.payload_persist.avg_ms),
                format_ms(snapshot.payload_persist.max_ms)
            );
            println!(
                "  payload persist p50/p95/p99: {}/{}/{}",
                format_quantile_ms(
                    snapshot.payload_persist.latency_quantiles_ms.p50,
                    snapshot.payload_persist.latency_quantiles_saturated.p50
                ),
                format_quantile_ms(
                    snapshot.payload_persist.latency_quantiles_ms.p95,
                    snapshot.payload_persist.latency_quantiles_saturated.p95
                ),
                format_quantile_ms(
                    snapshot.payload_persist.latency_quantiles_ms.p99,
                    snapshot.payload_persist.latency_quantiles_saturated.p99
                )
            );
            println!(
                "  metadata commit calls/avg/max: {}/{}/{}",
                snapshot.metadata_commit.calls,
                format_ms(snapshot.metadata_commit.avg_ms),
                format_ms(snapshot.metadata_commit.max_ms)
            );
            println!(
                "  metadata commit p50/p95/p99: {}/{}/{}",
                format_quantile_ms(
                    snapshot.metadata_commit.latency_quantiles_ms.p50,
                    snapshot.metadata_commit.latency_quantiles_saturated.p50
                ),
                format_quantile_ms(
                    snapshot.metadata_commit.latency_quantiles_ms.p95,
                    snapshot.metadata_commit.latency_quantiles_saturated.p95
                ),
                format_quantile_ms(
                    snapshot.metadata_commit.latency_quantiles_ms.p99,
                    snapshot.metadata_commit.latency_quantiles_saturated.p99
                )
            );
            println!(
                "  metadata commit interval avg/max: {}/{}",
                format_ms(snapshot.metadata_commit_cadence.avg_interval_ms),
                format_ms(snapshot.metadata_commit_cadence.max_interval_ms)
            );
            println!(
                "  eager flush checks/triggered/empty/below-threshold: {}/{}/{}/{}",
                snapshot.eager_flush.checks,
                snapshot.eager_flush.triggered,
                snapshot.eager_flush.skipped_empty,
                snapshot.eager_flush.skipped_below_threshold
            );
            println!(
                "  local_cache_io model/calls: {}/{}",
                match snapshot.local_cache_io.execution_model.as_str() {
                    model @ "inline-runtime-worker-with-blocking-isolation" => model,
                    _ => "unknown",
                },
                snapshot.local_cache_io.calls
            );
            println!(
                "  local_cache_io handoff total/avg/max: {}/{}/{}",
                format_ms(snapshot.local_cache_io.handoff_total_ms),
                format_ms(snapshot.local_cache_io.handoff_avg_ms),
                format_ms(snapshot.local_cache_io.handoff_max_ms)
            );
            println!(
                "  local_cache_io backend total/avg/max: {}/{}/{}",
                format_ms(snapshot.local_cache_io.backend_io_total_ms),
                format_ms(snapshot.local_cache_io.backend_io_avg_ms),
                format_ms(snapshot.local_cache_io.backend_io_max_ms)
            );
            println!(
                "  fetch cache_hits/s3/s3_errors/singleflight/bytes/prefetch_skips: {}/{}/{}/{}/{}/{}",
                snapshot.fetch.cache_hits,
                snapshot.fetch.s3_fetches,
                snapshot.fetch.s3_errors,
                snapshot.fetch.singleflight_joins,
                format_bytes(snapshot.fetch.bytes_downloaded),
                snapshot.fetch.prefetch_skips
            );
            println!(
                "  cache scrub refetch failures: {}",
                snapshot.fetch.cache_scrub_refetch_failures
            );
            println!(
                "  crypto read objects/bytes/failures/malformed: {}/{}/{}/{}",
                snapshot.fetch.encrypted_objects_read,
                format_bytes(snapshot.fetch.encrypted_bytes_read),
                snapshot.fetch.encrypted_object_read_failures,
                snapshot.fetch.malformed_encrypted_objects
            );
            println!(
                "  crypto write objects/bytes/failures: {}/{}/{}",
                snapshot.upload.encrypted_objects_written,
                format_bytes(snapshot.upload.encrypted_bytes_written),
                snapshot.upload.encrypted_object_write_failures
            );
            let upload = &snapshot.upload;
            let policy = upload
                .compression_policy
                .map_or_else(|| "unavailable".to_owned(), |policy| policy.to_string());
            let ratio = upload
                .compression_stored_logical_ratio
                .map_or_else(|| "unavailable".to_owned(), |ratio| format!("{ratio:.6}"));
            println!("  compression policy={policy} stored/logical={ratio}");
            println!(
                "  compression uploaded logical={} stored={} v3={} raw_probe={} raw_threshold={} decode_time={}",
                format_bytes(upload.logical_bytes_uploaded),
                format_bytes(upload.stored_bytes_uploaded),
                upload.v3_fragments_uploaded,
                upload.raw_probe_fragments_uploaded,
                upload.raw_threshold_fragments_uploaded,
                format_ms(upload.decompression_nanos as f64 / 1_000_000.0),
            );
            println!("  {}", format_payload_limit_status(&snapshot.upload));
            println!(
                "  fetch stages avg/max ms s3_get {}/{} decode {}/{} assemble_copy {}/{} cache_put {}/{} total {}/{}",
                format_ms(snapshot.fetch.s3_get_avg_ms),
                format_ms(snapshot.fetch.s3_get_max_ms),
                format_ms(snapshot.fetch.object_decode_avg_ms),
                format_ms(snapshot.fetch.object_decode_max_ms),
                format_ms(snapshot.fetch.assemble_copy_avg_ms),
                format_ms(snapshot.fetch.assemble_copy_max_ms),
                format_ms(snapshot.fetch.local_cache_put_avg_ms),
                format_ms(snapshot.fetch.local_cache_put_max_ms),
                format_ms(snapshot.fetch.fetch_total_avg_ms),
                format_ms(snapshot.fetch.fetch_total_max_ms),
            );
            println!(
                "  WinFSP callbacks write/flush/cleanup->flush_fh: {}/{}/{}",
                snapshot.winfsp_callbacks.write,
                snapshot.winfsp_callbacks.flush,
                snapshot.winfsp_callbacks.cleanup_flush_fh
            );
            println!(
                "  Write backpressure events/wait/max: {}/{}/{}ms",
                snapshot.write_backpressure.events,
                snapshot.write_backpressure.wait_total_ms,
                snapshot.write_backpressure.stall_max_ms
            );
            println!(
                "  Dirty pressure current/peak/limit: {}/{}/{}",
                format_bytes(snapshot.dirty_pressure.total_dirty_bytes as u64),
                format_bytes(snapshot.dirty_pressure.dirty_peak_bytes as u64),
                format_bytes(snapshot.dirty_pressure.dirty_limit_bytes as u64)
            );
            println!("{}", format_staged_upload_cache_pressure_line(&snapshot));
            println!(
                "  Soft throttle / hard backpressure: {}/{}",
                snapshot.write_backpressure.soft_throttle_events,
                snapshot.write_backpressure.hard_events
            );
        } else {
            println!("  Metrics file:              unavailable");
            println!("  Hint:                      mount the volume and rerun with --verbose");
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use studiofs_cache::open_local_payload_backend;

    #[test]
    fn sync_backend_names_each_metadata_backend() {
        assert_eq!(
            format_sync_backend(Some(MetadataBackend::Postgres)),
            "PostgreSQL"
        );
        assert_eq!(
            format_sync_backend(Some(MetadataBackend::RedisCompatible)),
            "Valkey / Redis-compatible"
        );
        assert_eq!(
            format_sync_backend(Some(MetadataBackend::RedbLocal)),
            "local redb only"
        );
        assert_eq!(format_sync_backend(None), "unknown");
    }

    #[test]
    fn redb_access_status_reports_locked_cache_index() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let volume_uuid = Uuid::new_v4();
        let _mounted_backend = open_local_payload_backend(tmp.path(), &volume_uuid.to_string())
            .expect("open mounted local payload backend");

        let detection = detect_backends(tmp.path()).unwrap();
        let error = scan_cache_usage(Some(&detection)).unwrap_err();
        assert!(error.to_string().contains("already open"));
    }

    #[test]
    fn scan_cache_usage_reads_runtime_written_index() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let volume_uuid = Uuid::new_v4();
        {
            let backend =
                studiofs_cache::open_local_payload_backend(tmp.path(), &volume_uuid.to_string())
                    .expect("open local payload backend")
                    .backend;
            backend.put(10, b"dirty", false).unwrap();
            backend.put(11, b"cached", true).unwrap();
            backend.sync_data().unwrap();
        }

        let detection = detect_backends(tmp.path()).unwrap();
        let (usage, pending) = scan_cache_usage(Some(&detection))
            .expect("scan cache usage")
            .expect("cache usage present");
        assert_eq!(usage.current_bytes, 11);
        assert_eq!(pending, 1);
        assert_eq!(usage.dirty_bytes, 5);
        assert_eq!(usage.evictable_bytes, 6);
    }

    #[test]
    fn scan_cache_usage_skips_incomplete_runtime_without_creating_index() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = studiofs_cache::runtime::LocalPayloadLayout::from_cache_root(tmp.path());
        std::fs::create_dir_all(&layout.index_dir).unwrap();

        let detection = detect_backends(tmp.path()).unwrap();
        assert!(detection.has_runtime_layout());
        assert_eq!(detection.runtime_backend(), None);
        assert!(!layout.redb_index_path.exists());

        let usage = scan_cache_usage(Some(&detection)).expect("scan cache usage");
        assert!(usage.is_none(), "incomplete runtimes should be skipped");
        assert!(
            !layout.redb_index_path.exists(),
            "status inspection must not create a cache index for partial runtimes"
        );
    }

    #[test]
    fn detect_cache_backends_with_fallback_returns_none_on_error() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let detection = detect_backends_or_warn(tmp.path(), |_| {
            Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "simulated permission error",
            ))
        });
        assert!(detection.is_none());
    }

    #[test]
    fn detect_backends_returns_detection_when_probe_succeeds() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let detection = detect_backends(tmp.path());
        assert!(detection.is_some());
    }

    #[test]
    fn read_write_path_observability_returns_none_when_file_missing() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        assert!(read_write_path_observability(tmp.path()).is_none());
    }

    #[test]
    fn read_write_path_observability_reads_snapshot_file() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let metrics_path = tmp.path().join(WRITE_PATH_OBSERVABILITY_FILE);
        let snapshot = VfsWritePathObservabilitySnapshot {
            publisher_pid: 42,
            generated_unix_ms: 123,
            uptime_secs: 4.0,
            pending_uploads: 7,
            backend_tag: "local-payload-runtime".to_string(),
            flush_barrier_calls: 11,
            flush_barrier_calls_per_sec: 2.5,
            payload_store_sync_data: Default::default(),
            local_cache_io: Default::default(),
            winfsp_callbacks: Default::default(),
            winfsp_write_path: Default::default(),
            vfs_write_path: Default::default(),
            vfs_read_path: Default::default(),
            fuse_callbacks: Default::default(),
            macfuse_open_cache: Default::default(),
            fuse_async_write: Default::default(),
            fuse_async_read: Default::default(),
            landing_zone: Default::default(),
            drain_lag: Default::default(),
            winfsp_foreground_flushes: Default::default(),
            foreground_reads: Default::default(),
            write_backpressure: Default::default(),
            dirty_pressure: Default::default(),
            upload: Default::default(),
            fetch: Default::default(),
            cache_pipeline: Default::default(),
            payload_burst: Default::default(),
            payload_persist: Default::default(),
            metadata_commit: Default::default(),
            metadata_commit_cadence: Default::default(),
            metadata_engine: Default::default(),
            namespace_create: Default::default(),
            eager_flush: Default::default(),
            tuning: Default::default(),
            allocator: None,
            ..Default::default()
        };
        std::fs::write(&metrics_path, serde_json::to_vec(&snapshot).unwrap()).unwrap();

        let loaded = read_write_path_observability(tmp.path()).expect("metrics");
        assert_eq!(loaded.0, metrics_path);
        assert_eq!(loaded.1.backend_tag, "local-payload-runtime");
        assert_eq!(loaded.1.flush_barrier_calls, 11);
    }

    #[test]
    fn mounted_status_labels_staged_current_and_peak_pressure() {
        let mut snapshot = VfsWritePathObservabilitySnapshot::default();
        snapshot.dirty_pressure.pending_persisted_slice_bytes = 512;
        snapshot.dirty_pressure.staged_peak_bytes = 1024;
        snapshot.dirty_pressure.pending_upload_bytes = 2048;
        snapshot.dirty_pressure.cache_pressure_bytes = 4096;

        assert_eq!(
            format_staged_upload_cache_pressure_line(&snapshot),
            "  Staged current/peak/upload/cache pressure: 512B/1.0KiB/2.0KiB/4.0KiB"
        );
    }

    #[test]
    fn mounted_status_formats_payload_limit_fallback() {
        let upload = studiofs_vfs::VfsUploadStats {
            upload_limit_mbps: 17,
            download_limit_mbps: 29,
            upload_throttle_wait_nanos: 1_500_000,
            download_throttle_wait_nanos: 2_500_000,
            ..Default::default()
        };
        assert_eq!(
            format_payload_limit_status(&upload),
            "Payload limits upload/download Mbps: 17/29; throttle wait upload/download: 1.500ms/2.500ms"
        );
    }

    #[test]
    fn mounted_status_formats_cache_scrub() {
        let snapshot = studiofs_vfs::VfsCacheScrubSnapshot {
            cache_scrub_pass_completed_at: Some(1_000),
            progress: Some(studiofs_vfs::VfsCacheScrubProgress {
                started_unix_ms: 1_200,
                last_object_id: Some(12),
            }),
            cache_scrub_corrupt: studiofs_vfs::VfsCacheScrubCorruption {
                checksum: 1,
                size: 2,
                ..Default::default()
            },
            cache_scrub_refetch_failed: 2,
            ..Default::default()
        };
        assert_eq!(
            format_cache_scrub(&snapshot, 2_500),
            "  Cache scrub: last pass 1.5s ago, scanned through object 12, 3 corrupt, 2 refetch failures"
        );
        assert_eq!(
            format_cache_scrub(&Default::default(), 2_500),
            "  Cache scrub: last pass never, idle, 0 corrupt, 0 refetch failures"
        );
    }

    #[test]
    fn format_scratch_over_limit_directories_reports_promote_guidance() {
        let lines = format_scratch_over_limit_directories(
            "myvol",
            &[studiofs_vfs::ScratchPromoteOverLimitEntry {
                dir_ino: 77,
                relative_path: "-renders/O'Brien ".to_string(),
                path_is_lossy: false,
                entry_count: 4,
                entry_limit: 3,
            }],
        );
        assert_eq!(lines.len(), 1);
        let expected_argument = if cfg!(windows) {
            "'-renders/O''Brien '"
        } else {
            "'-renders/O'\\''Brien '"
        };
        assert!(lines[0].contains(&format!(
            "exceeds promote limit; run `studiofs scratch promote --volume myvol -- {expected_argument}`"
        )));
        assert!(lines[0].contains("4 > 3"));
    }

    #[test]
    fn mounted_status_formats_fuse_async_write_diagnostics() {
        let snapshot = studiofs_vfs::VfsFuseAsyncWriteSnapshot {
            snapshot_generation: 1,
            enabled: true,
            linux_fuse_profile: "raw-macfuse-like".into(),
            fuse_max_write_bytes: 16 * 1024 * 1024,
            fuse_max_readahead_bytes: 128 * 1024,
            fuse_max_background: Some(128),
            fuse_congestion_threshold: Some(96),
            shared_buffer_budget_bytes: Some(300 * 1024 * 1024),
            prefetch_concurrency: Some(1),
            upload_concurrency: Some(20),
            download_concurrency: Some(200),
            kernel_writeback_cache: Some(false),
            max_pending_bytes: Some(128 * 1024 * 1024),
            max_pending_writes: Some(1024),
            per_handle_pending_bytes: Some(32 * 1024 * 1024),
            pending_writes: 3,
            pending_bytes: 256 * 1024,
            peak_pending_bytes: 512 * 1024,
            completed_writes: 17,
            failed_writes: 2,
            task_failed_writes: 1,
            admission_waits: 5,
            admission_wait_total_ms: 6.5,
            barrier_waits: 7,
            barrier_wait_total_ms: 8.5,
            ..Default::default()
        };

        let lines = format_fuse_async_write_diagnostics(&snapshot);

        assert_eq!(
            lines,
            [
                "  FUSE async writes:        enabled (profile: raw-macfuse-like)",
                "  FUSE profile knobs:       shared 300.0MiB, prefetch 1, upload 20, download 200, writeback off",
                "  FUSE async pending:       3 writes, 256.0KiB current, 512.0KiB peak",
                "  FUSE async caps:          max 128.0MiB, max writes 1024, per-handle 32.0MiB",
                "  FUSE async completions:   17 ok, 2 errors, 1 task failures",
                "  FUSE async waits:         admission 5/6.500ms, barriers 7/8.500ms",
            ]
        );
    }

    #[test]
    fn mounted_status_formats_fuse_writeback_when_it_is_the_only_profile_knob() {
        let snapshot = studiofs_vfs::VfsFuseAsyncWriteSnapshot {
            linux_fuse_profile: "raw-macfuse-like".into(),
            kernel_writeback_cache: Some(true),
            ..Default::default()
        };

        let lines = format_fuse_async_write_diagnostics(&snapshot);

        assert_eq!(
            lines[1],
            "  FUSE profile knobs:       read unavailable, write unavailable, prefetch unavailable, upload unavailable, download unavailable, writeback on"
        );
    }

    #[test]
    fn mounted_status_formats_non_finite_fuse_async_waits_as_unavailable() {
        let snapshot = studiofs_vfs::VfsFuseAsyncWriteSnapshot {
            linux_fuse_profile: "conservative".into(),
            admission_wait_total_ms: f64::NAN,
            barrier_wait_total_ms: f64::INFINITY,
            ..Default::default()
        };

        let lines = format_fuse_async_write_diagnostics(&snapshot);

        assert_eq!(
            lines[4],
            "  FUSE async waits:         admission 0/unavailable, barriers 0/unavailable"
        );
        assert_eq!(
            lines[3],
            "  FUSE async completions:   0 ok, 0 errors, 0 task failures"
        );
    }

    #[test]
    fn mounted_status_freshness_warns_after_threshold() {
        assert_eq!(snapshot_freshness(WRITE_PATH_STALE_WARN_MS), "fresh");
        assert!(stale_snapshot_warning(WRITE_PATH_STALE_WARN_MS).is_none());

        assert_eq!(snapshot_freshness(WRITE_PATH_STALE_WARN_MS + 1), "stale");
        assert_eq!(
            stale_snapshot_warning(WRITE_PATH_STALE_WARN_MS + 1),
            Some("mounted metrics are stale; publisher may be stopped")
        );
    }

    #[test]
    fn mounted_status_derives_metrics_volume_path() {
        let metrics_path =
            PathBuf::from("/cache-root/volume-uuid").join(WRITE_PATH_OBSERVABILITY_FILE);

        assert_eq!(
            metrics_volume_path(&metrics_path),
            Some(Path::new("/cache-root/volume-uuid"))
        );
    }

    #[test]
    fn pg_sync_page_format_includes_boundaries_and_progress_counts() {
        let page = PgSyncPageDiagnostics {
            first_batch_version: Some(4),
            last_batch_version: Some(9),
            batch_count: 3,
            event_count: 7,
            response_bytes: 128,
            has_more: true,
            oversized: true,
            ..Default::default()
        };

        assert_eq!(
            format_page(Some(&page)),
            "4..9 (3 batches, 7 events, 128B, more=true, query=0.000ms, apply=0.000ms, total=0.000ms, oversized)"
        );
    }

    #[test]
    fn pg_sync_page_format_pluralizes_single_counts() {
        let page = PgSyncPageDiagnostics {
            first_batch_version: Some(1),
            last_batch_version: Some(1),
            batch_count: 1,
            event_count: 1,
            response_bytes: 1,
            ..Default::default()
        };

        assert_eq!(
            format_page(Some(&page)),
            "1..1 (1 batch, 1 event, 1B, more=false, query=0.000ms, apply=0.000ms, total=0.000ms)"
        );
    }

    #[test]
    fn pg_sync_last_successful_sync_format_reports_age() {
        assert_eq!(format_last_successful_sync(Some(1_234), 2_000), "766ms ago");
        assert_eq!(format_last_successful_sync(Some(1_000), 2_500), "1.5s ago");
        assert_eq!(format_last_successful_sync(Some(1_000), 61_000), "1.0m ago");
        assert_eq!(
            format_last_successful_sync(Some(1_000), 3_601_000),
            "1.0h ago"
        );
        assert_eq!(format_last_successful_sync(None, 2_000), "unknown");
    }

    #[test]
    fn read_write_path_observability_status_rejects_unidentified_sibling_metrics() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let older_dir = tmp.path().join(Uuid::new_v4().to_string());
        let newer_dir = tmp.path().join(Uuid::new_v4().to_string());
        std::fs::create_dir_all(&older_dir).unwrap();
        std::fs::create_dir_all(&newer_dir).unwrap();
        let older = VfsWritePathObservabilitySnapshot {
            generated_unix_ms: 100,
            backend_tag: "older".to_string(),
            ..Default::default()
        };
        let newer = VfsWritePathObservabilitySnapshot {
            generated_unix_ms: 200,
            backend_tag: "newer".to_string(),
            ..Default::default()
        };
        std::fs::write(
            older_dir.join(WRITE_PATH_OBSERVABILITY_FILE),
            serde_json::to_vec(&older).unwrap(),
        )
        .unwrap();
        std::fs::write(
            newer_dir.join(WRITE_PATH_OBSERVABILITY_FILE),
            serde_json::to_vec(&newer).unwrap(),
        )
        .unwrap();

        assert!(read_write_path_observability_from_cache_root(tmp.path(), None).is_none());
        let selected = older_dir.file_name().unwrap().to_str();
        let (path, snapshot) =
            read_write_path_observability_from_cache_root(tmp.path(), selected).unwrap();
        assert_eq!(path, older_dir.join(WRITE_PATH_OBSERVABILITY_FILE));
        assert_eq!(snapshot.generated_unix_ms, 100);
    }

    #[test]
    fn format_quantile_ms_marks_saturated_values() {
        assert_eq!(format_quantile_ms(5000.0, true), "5000.000ms+ (saturated)");
        assert_eq!(format_quantile_ms(120.5, false), "120.500ms");
    }

    #[test]
    fn status_parses_cache_dir() {
        let cli =
            crate::cli::parse_for_test(&["status", "vol", "--cache-dir", "D:\\cache\\studiofs"])
                .unwrap();
        match cli.command {
            crate::cli::Commands::Status(StatusArgs {
                name,
                cache_dir,
                verbose,
                ..
            }) => {
                assert_eq!(name.as_deref(), Some("vol"));
                assert_eq!(cache_dir.unwrap(), PathBuf::from("D:\\cache\\studiofs"));
                assert!(!verbose);
            }
            other => panic!("expected Status, got {other:?}"),
        }
    }

    #[test]
    fn status_parses_verbose_flag() {
        let cli = crate::cli::parse_for_test(&["status", "vol", "--verbose"]).unwrap();
        match cli.command {
            crate::cli::Commands::Status(StatusArgs {
                name,
                cache_dir,
                verbose,
                ..
            }) => {
                assert_eq!(name.as_deref(), Some("vol"));
                assert!(cache_dir.is_none());
                assert!(verbose);
            }
            other => panic!("expected Status, got {other:?}"),
        }
    }

    #[test]
    fn status_meta_backend_lines_cover_postgres_and_redis_without_urls() {
        let pg = studiofs_meta::schema::shared_metadata_config("postgres://u:SECRETPW@db/x", 7);
        let pg_lines = format_meta_backend_lines(&pg, None);
        assert_eq!(pg_lines[0], "\n  Meta backend: PostgreSQL");
        assert!(
            pg_lines.contains(&"  Postgres vol:  7".to_owned()),
            "{pg_lines:?}"
        );
        assert!(
            pg_lines.contains(&"  Postgres size: unavailable".to_owned()),
            "{pg_lines:?}"
        );

        let redis = studiofs_meta::schema::shared_metadata_config("redis://:SECRETPW@cache/0", 9);
        let redis_lines = format_meta_backend_lines(&redis, None);
        assert_eq!(
            redis_lines,
            vec![
                "\n  Meta backend: Valkey / Redis-compatible".to_owned(),
                "  Valkey vol:    9".to_owned(),
                "  Valkey size:   unavailable".to_owned(),
            ]
        );
        assert!(!redis_lines.join("\n").contains("SECRETPW"));
    }

    #[test]
    fn format_scratch_status_section_preserves_unknown_counts() {
        let fallback = [studiofs_vfs::ScratchPromoteOverLimitEntry {
            dir_ino: 77,
            relative_path: "renders".to_string(),
            path_is_lossy: false,
            entry_count: 4,
            entry_limit: 3,
        }];
        let rendered = format_scratch_status_section("proj", None, &fallback).join("\n");

        assert!(rendered.contains("Status unavailable"));
        assert!(rendered.contains("Scratch dir `renders` exceeds promote limit"));
        assert!(!rendered.contains("Entries:"));
    }

    #[test]
    fn format_scratch_status_section_renders_all_required_fields() {
        let snapshot = studiofs_vfs::VfsScratchStatusSnapshot {
            entry_count: 3,
            total_bytes: 2048,
            no_longer_matching_count: 1,
            no_longer_matching_paths: vec!["renders/old.tmp".to_string()],
            over_limit_directories: vec![studiofs_vfs::ScratchPromoteOverLimitEntry {
                dir_ino: 42,
                relative_path: "renders/big".to_string(),
                path_is_lossy: false,
                entry_count: 100_005,
                entry_limit: 100_000,
            }],
            conflicts: vec![studiofs_vfs::ScratchConflictSummary {
                ino: 77,
                original_name: "shot.tmp".to_string(),
                conflict_name: "shot.tmp.scratch-conflict-1".to_string(),
                relative_path: Some("shots/shot.tmp.scratch-conflict-1".to_string()),
            }],
            orphans: vec![studiofs_vfs::ScratchOrphanSummary {
                id: "1700000000000/deleted_dir/auto.tmp".to_string(),
                timestamp_unix_ms: 1_700_000_000_000,
                root_old_path: "deleted_dir/auto.tmp".to_string(),
                entry_count: 1,
                total_bytes: 512,
                materialized: true,
            }],
            tracked_matching_rule_count: 1,
            tracked_matching_rule_paths: vec!["legacy.tmp".to_string()],
            rule_file_warnings: vec![studiofs_vfs::ScratchRuleFileWarning {
                rule_file_path: ".studiofsignore".to_string(),
                lines: vec![4],
            }],
        };

        let rendered = format_scratch_status_section("proj", Some(&snapshot), &[]).join("\n");
        assert!(rendered.contains("Scratch"));
        assert!(rendered.contains("Entries:                 3"));
        assert!(rendered.contains(&format!("Bytes:                   {}", format_bytes(2048))));
        assert!(rendered.contains("No longer matching rule: 1"));
        assert!(rendered.contains("renders/old.tmp"));
        assert!(rendered.contains("Over promote limit:      1"));
        assert!(rendered.contains("studiofs scratch promote --volume proj -- renders/big"));
        assert!(rendered.contains("Conflicts:               1"));
        assert!(rendered.contains("shots/shot.tmp.scratch-conflict-1"));
        assert!(rendered.contains("Orphans:                 1"));
        assert!(rendered.contains("1700000000000/deleted_dir/auto.tmp"));
        assert!(rendered.contains("Tracked matching rule:   1"));
        assert!(rendered.contains("legacy.tmp"));
        assert!(rendered.contains("Rule file warnings:      1"));
        assert!(rendered.contains("`.studiofsignore` line(s) 4 match `.studiofsignore`"));
    }

    #[test]
    fn scratch_payloads_never_count_as_dirty_or_pending_upload_in_status() {
        let tmp = studiofs_test_support::workspace_target_tempdir("status-scratch-dirty-");
        let uuid = Uuid::new_v4().to_string();
        let cache_path = tmp.path().join(&uuid);
        let opened = open_local_payload_backend(&cache_path, &uuid).unwrap();
        opened
            .backend
            .put_scratch_batch(&[studiofs_cache::local::LocalPayloadPut {
                object_id: 501,
                data: bytes::Bytes::from_static(b"scratch-payload-bytes"),
                evictable: false,
            }])
            .unwrap();
        drop(opened);

        let detection = detect_cache_backends(&cache_path).unwrap();
        let (usage, pending) = scan_cache_usage(Some(&detection)).unwrap().unwrap();
        assert_eq!(usage.dirty_bytes, 0);
        assert_eq!(pending, 0);
    }
}
