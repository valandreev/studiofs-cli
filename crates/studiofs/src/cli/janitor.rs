//! `studiofs janitor` — remove orphaned data objects not referenced by metadata.

use crate::cli::cache_layout::describe_cache_layout_state;
use clap::Args;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime};
use tokio_util::sync::CancellationToken;

use studiofs_cache::runtime::{
    LocalPayloadBackendKind, LocalPayloadRuntimeDetection, detect_cache_backends,
};
use studiofs_cache::{OpenLocalPayloadBackendError, open_local_payload_backend};
use studiofs_meta::{
    JanitorDeletionSettlement, JanitorMetadataSession, JanitorProtection, JanitorSweepCheckpoint,
    JanitorSweepScope,
};
mod pipeline;
#[cfg(test)]
use pipeline::run_one_cycle;
use pipeline::{
    CycleOutcome, ForeignVolumeMarkerError, JanitorCycleContext, JanitorListing,
    JanitorObjectStore, RunBudget, classify_error, run_one_cycle_resumable,
};
use studiofs_data::janitor::{
    JanitorDeleteError, JanitorEntry, JanitorFailureClass, JanitorLister,
};

/// `--loop` gives up after this many failed or overloaded cycles in a row.
const MAX_CONSECUTIVE_FAILED_CYCLES: u32 = 5;

/// Decides what follows a cycle: the next sleep, a clean stop, or the run's error.
#[derive(Debug, Default)]
struct LoopBreaker {
    consecutive_failures: u32,
}

impl LoopBreaker {
    /// Terminal errors end the run at once. A transient error or an overloaded cycle
    /// ends a single run; under `--loop` it backs off (interval x 2^(n-1), at most 8x)
    /// and opens the circuit after [`MAX_CONSECUTIVE_FAILED_CYCLES`]. Success resets it.
    fn after_cycle(
        &mut self,
        cycle: anyhow::Result<CycleOutcome>,
        loop_mode: bool,
        interval: Duration,
    ) -> anyhow::Result<Option<Duration>> {
        let failure = match cycle {
            Ok(CycleOutcome::Overloaded) => anyhow::anyhow!(
                "janitor cycle stopped early: S3 overload circuit open; unfinished work stays queued or checkpointed"
            ),
            Ok(CycleOutcome::TransientErrors) => {
                anyhow::anyhow!("janitor cycle completed with transient errors")
            }
            Ok(_) => {
                self.consecutive_failures = 0;
                return Ok(loop_mode.then_some(interval));
            }
            Err(error) if classify_error(&error) == JanitorFailureClass::Terminal => {
                return Err(
                    error.context("janitor stopped: terminal failure, retrying cannot help")
                );
            }
            Err(error) => error.context("janitor cycle failed: transient failure"),
        };
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        if !loop_mode {
            return Err(failure);
        }
        if self.consecutive_failures >= MAX_CONSECUTIVE_FAILED_CYCLES {
            return Err(failure.context(format!(
                "janitor circuit open after {} consecutive failed cycles",
                self.consecutive_failures
            )));
        }
        let delay = interval.saturating_mul(1 << (self.consecutive_failures - 1).min(3));
        eprintln!(
            "janitor: {failure:#}; retry {} of {} in {}s",
            self.consecutive_failures,
            MAX_CONSECUTIVE_FAILED_CYCLES - 1,
            delay.as_secs()
        );
        Ok(Some(delay))
    }
}

struct OpenDalJanitorStore(studiofs_data::janitor::JanitorObjectStore);

impl JanitorListing for JanitorLister {
    async fn next_entry(&mut self) -> anyhow::Result<Option<JanitorEntry>> {
        Ok(self.next().await?)
    }
}

impl JanitorObjectStore for OpenDalJanitorStore {
    type Listing = JanitorLister;

    async fn list(&self, prefix: &str, after_key: Option<&str>) -> anyhow::Result<JanitorLister> {
        Ok(self.0.list_after(prefix, after_key).await?)
    }

    async fn last_modified(&self, key: &str) -> anyhow::Result<Option<SystemTime>> {
        Ok(self.0.last_modified(key).await?)
    }

    async fn stat_key(&self, key: &str) -> anyhow::Result<studiofs_data::janitor::JanitorKeyStat> {
        Ok(self.0.stat_key(key).await?)
    }

    async fn delete(&self, key: &str) -> Result<(), JanitorDeleteError> {
        self.0.delete(key).await
    }

    async fn delete_batch(&self, keys: &[String]) -> Vec<Result<(), JanitorDeleteError>> {
        self.0.delete_batch(keys).await
    }
}

struct JanitorOptions {
    cache_dir: Option<PathBuf>,
    dry_run: bool,
    loop_mode: bool,
    interval_minutes: u64,
    skip_newer_minutes: u64,
    max_deletes: u64,
    max_scan_entries: Option<u64>,
    max_runtime_minutes: Option<u64>,
    s3_requests_per_second: u32,
    full_scan: bool,
    output: JanitorOutput,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum JanitorOutput {
    Text,
    Jsonl,
}

#[derive(Debug, Clone)]
pub(super) struct ProgressSnapshot {
    phase: &'static str,
    phase_started: Instant,
    scanned: Option<u64>,
    listed_entries: Option<u64>,
    candidates: Option<u64>,
    protected: Option<u64>,
    young: Option<u64>,
    unknown: Option<u64>,
    head_attempted: Option<u64>,
    delete_attempted: Option<u64>,
    delete_confirmed: Option<u64>,
    would_delete: Option<u64>,
    s3_rate_limit_per_second: u32,
}

struct ProgressReporter {
    state: Arc<Mutex<ProgressSnapshot>>,
    stop: std::sync::mpsc::Sender<()>,
    thread: Option<JoinHandle<()>>,
}

fn publish_live_progress(
    progress: Option<&Arc<Mutex<ProgressSnapshot>>>,
    stats: &pipeline::JanitorStats,
    dry_run: bool,
) {
    let Some(progress) = progress else {
        return;
    };
    if let Ok(mut state) = progress.lock() {
        state.scanned = Some(stats.scanned_files);
        state.listed_entries = Some(stats.initial_listing_entries);
        state.candidates = Some(stats.orphan_candidates);
        state.protected = Some(stats.referenced_files);
        state.young = Some(stats.skipped_young);
        state.unknown = Some(stats.skipped_unknown_age);
        state.head_attempted = Some(stats.head_requests);
        state.delete_attempted = Some(stats.delete_requests);
        state.delete_confirmed = Some(if dry_run { 0 } else { stats.deleted });
        state.would_delete = Some(if dry_run { stats.deleted } else { 0 });
    }
}

fn set_live_progress_phase(progress: Option<&Arc<Mutex<ProgressSnapshot>>>, phase: &'static str) {
    if let Some(progress) = progress
        && let Ok(mut state) = progress.lock()
        && state.phase != phase
    {
        state.phase = phase;
        state.phase_started = Instant::now();
    }
}

impl ProgressReporter {
    fn start(output: JanitorOutput, s3_rate_limit_per_second: u32) -> Self {
        let state = Arc::new(Mutex::new(ProgressSnapshot {
            phase: "metadata_open",
            phase_started: Instant::now(),
            scanned: None,
            listed_entries: None,
            candidates: None,
            protected: None,
            young: None,
            unknown: None,
            head_attempted: None,
            delete_attempted: None,
            delete_confirmed: None,
            would_delete: None,
            s3_rate_limit_per_second,
        }));
        let (stop, stopped) = std::sync::mpsc::channel();
        let thread = spawn_progress_events(
            Arc::clone(&state),
            Duration::from_secs(5),
            stopped,
            move |snapshot, elapsed| {
                emit_progress(output, &snapshot, elapsed);
            },
        );
        Self {
            state,
            stop,
            thread: Some(thread),
        }
    }

    fn phase(&self, phase: &'static str) {
        set_live_progress_phase(Some(&self.state), phase);
    }

    fn begin_cycle(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.scanned = Some(0);
            state.listed_entries = Some(0);
            state.candidates = Some(0);
            state.protected = Some(0);
            state.young = Some(0);
            state.unknown = Some(0);
            state.head_attempted = Some(0);
            state.delete_attempted = Some(0);
            state.delete_confirmed = Some(0);
            state.would_delete = Some(0);
        }
    }
}

fn spawn_progress_events(
    state: Arc<Mutex<ProgressSnapshot>>,
    interval: Duration,
    stopped: std::sync::mpsc::Receiver<()>,
    mut emit: impl FnMut(ProgressSnapshot, u64) + Send + 'static,
) -> JoinHandle<()> {
    std::thread::spawn(move || {
        loop {
            match stopped.recv_timeout(interval) {
                Ok(()) | Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
            }
            let Ok(snapshot) = state.lock().map(|state| state.clone()) else {
                break;
            };
            let elapsed = duration_ms(snapshot.phase_started.elapsed());
            emit(snapshot, elapsed);
        }
    })
}

impl Drop for ProgressReporter {
    fn drop(&mut self) {
        let _ = self.stop.send(());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn emit_progress(output: JanitorOutput, state: &ProgressSnapshot, elapsed_ms: u64) {
    match output {
        JanitorOutput::Text => println!("{}", progress_text_line(state, elapsed_ms)),
        JanitorOutput::Jsonl => println!("{}", progress_json_event(state, elapsed_ms)),
    }
}

fn progress_text_line(state: &ProgressSnapshot, elapsed_ms: u64) -> String {
    format!(
        "Janitor progress: phase={} phase_elapsed={}s scanned={} listed_entries={} candidates={} protected={} young={} unknown={} HEAD={} DELETE_attempted={} DELETE_confirmed={} DELETE_would={} s3_rate_limit_per_second={}",
        state.phase,
        elapsed_ms / 1000,
        optional_count(state.scanned),
        optional_count(state.listed_entries),
        optional_count(state.candidates),
        optional_count(state.protected),
        optional_count(state.young),
        optional_count(state.unknown),
        optional_count(state.head_attempted),
        optional_count(state.delete_attempted),
        optional_count(state.delete_confirmed),
        optional_count(state.would_delete),
        state.s3_rate_limit_per_second,
    )
}

fn progress_json_event(state: &ProgressSnapshot, elapsed_ms: u64) -> serde_json::Value {
    serde_json::json!({
        "schema_version": 1,
        "event": "progress",
        "phase": state.phase,
        "phase_elapsed_ms": elapsed_ms,
        "scanned": state.scanned,
        "listed_entries": state.listed_entries,
        "orphan_candidates": state.candidates,
        "protected": state.protected,
        "skipped_young": state.young,
        "skipped_unknown": state.unknown,
        "head_attempted": state.head_attempted,
        "delete_attempted": state.delete_attempted,
        "delete_confirmed": state.delete_confirmed,
        "would_delete": state.would_delete,
        "s3_rate_limit_per_second": state.s3_rate_limit_per_second,
    })
}

fn optional_count(value: Option<u64>) -> String {
    value.map_or_else(|| "unknown".to_string(), |count| count.to_string())
}

struct JanitorRunRequest {
    name: String,
    meta_dir: PathBuf,
    options: JanitorOptions,
}

trait JanitorMetadataSource {
    fn try_acquire_global_janitor_lock(&mut self) -> anyhow::Result<bool>;
    fn validate_protection(&mut self) -> anyhow::Result<()>;
    fn retire_abandoned_uploads(&mut self, dry_run: bool) -> anyhow::Result<u64>;
    fn check_eligibility(
        &mut self,
        object_ids: &[u64],
        eligible_before: i64,
    ) -> anyhow::Result<JanitorProtection>;
    fn gc_candidate_page(
        &mut self,
        after: Option<(i64, u64)>,
        limit: usize,
        eligible_before: i64,
        backfill: bool,
    ) -> anyhow::Result<Vec<(u64, i64)>>;
    /// Fencing tokens of the claimed objects; a missing object is protected.
    fn claim_deletions(
        &mut self,
        object_ids: &[u64],
    ) -> anyhow::Result<std::collections::HashMap<u64, i64>>;
    /// Objects whose claim PostgreSQL confirmed; see `JanitorMetadataSession::settle_deletions`.
    fn settle_deletions(
        &mut self,
        settlements: &[JanitorDeletionSettlement],
    ) -> anyhow::Result<std::collections::HashSet<u64>>;
    fn prune_deletion_fences(&mut self) -> anyhow::Result<u64>;
    fn load_sweep_checkpoint(
        &mut self,
        scope: JanitorSweepScope<'_>,
        persist_initial: bool,
    ) -> anyhow::Result<JanitorSweepCheckpoint>;
    fn save_sweep_checkpoint(
        &mut self,
        scope: JanitorSweepScope<'_>,
        checkpoint: &JanitorSweepCheckpoint,
    ) -> anyhow::Result<()>;
    fn release_global_janitor_lock(&mut self) -> anyhow::Result<()>;
}

impl JanitorMetadataSource for JanitorMetadataSession {
    fn try_acquire_global_janitor_lock(&mut self) -> anyhow::Result<bool> {
        JanitorMetadataSession::try_acquire_global_janitor_lock(self).map_err(anyhow::Error::new)
    }

    fn retire_abandoned_uploads(&mut self, dry_run: bool) -> anyhow::Result<u64> {
        JanitorMetadataSession::retire_abandoned_uploads(self, dry_run).map_err(anyhow::Error::new)
    }

    fn validate_protection(&mut self) -> anyhow::Result<()> {
        JanitorMetadataSession::validate_protection(self).map_err(anyhow::Error::new)
    }

    fn check_eligibility(
        &mut self,
        object_ids: &[u64],
        eligible_before: i64,
    ) -> anyhow::Result<JanitorProtection> {
        JanitorMetadataSession::check_eligibility(self, object_ids, eligible_before)
            .map_err(anyhow::Error::new)
    }

    fn gc_candidate_page(
        &mut self,
        after: Option<(i64, u64)>,
        limit: usize,
        eligible_before: i64,
        backfill: bool,
    ) -> anyhow::Result<Vec<(u64, i64)>> {
        JanitorMetadataSession::gc_candidate_page(self, after, limit, eligible_before, backfill)
            .map_err(anyhow::Error::new)
    }

    fn claim_deletions(
        &mut self,
        object_ids: &[u64],
    ) -> anyhow::Result<std::collections::HashMap<u64, i64>> {
        JanitorMetadataSession::claim_deletions(self, object_ids).map_err(anyhow::Error::new)
    }

    fn settle_deletions(
        &mut self,
        settlements: &[JanitorDeletionSettlement],
    ) -> anyhow::Result<std::collections::HashSet<u64>> {
        JanitorMetadataSession::settle_deletions(self, settlements).map_err(anyhow::Error::new)
    }

    fn prune_deletion_fences(&mut self) -> anyhow::Result<u64> {
        JanitorMetadataSession::prune_deletion_fences(self).map_err(anyhow::Error::new)
    }

    fn load_sweep_checkpoint(
        &mut self,
        scope: JanitorSweepScope<'_>,
        persist_initial: bool,
    ) -> anyhow::Result<JanitorSweepCheckpoint> {
        JanitorMetadataSession::load_sweep_checkpoint(self, scope, persist_initial)
            .map_err(anyhow::Error::new)
    }

    fn save_sweep_checkpoint(
        &mut self,
        scope: JanitorSweepScope<'_>,
        checkpoint: &JanitorSweepCheckpoint,
    ) -> anyhow::Result<()> {
        JanitorMetadataSession::save_sweep_checkpoint(self, scope, checkpoint)
            .map_err(anyhow::Error::new)
    }

    fn release_global_janitor_lock(&mut self) -> anyhow::Result<()> {
        JanitorMetadataSession::release_global_janitor_lock(self).map_err(anyhow::Error::new)
    }
}

fn with_acquired_global_janitor_lock<M, T>(
    metadata: &mut M,
    work: impl FnOnce(&mut M) -> anyhow::Result<T>,
) -> anyhow::Result<T>
where
    M: JanitorMetadataSource + ?Sized,
{
    let result = work(metadata);
    match metadata.release_global_janitor_lock() {
        Ok(()) => result,
        Err(release_error) if result.is_err() => {
            eprintln!("Warning: failed to release global janitor lock: {release_error}");
            result
        }
        Err(release_error) => Err(release_error.context("failed to release global janitor lock")),
    }
}

impl JanitorRunRequest {
    fn from_args(args: JanitorArgs) -> anyhow::Result<Self> {
        let meta_dir = super::utils::get_default_meta_dir(&args.name)?;
        Ok(Self {
            name: args.name,
            meta_dir,
            options: JanitorOptions {
                cache_dir: args.cache_dir,
                dry_run: args.dry_run,
                loop_mode: args.r#loop,
                interval_minutes: args.interval_minutes,
                skip_newer_minutes: args.skip_newer_minutes,
                max_deletes: args.max_deletes,
                max_scan_entries: args.max_scan_entries,
                max_runtime_minutes: args.max_runtime_minutes,
                s3_requests_per_second: args.s3_requests_per_second,
                full_scan: args.full_scan,
                output: args.output,
            },
        })
    }
}

#[derive(Debug, Args)]
#[command(about = "Delete remote data objects that no metadata references")]
#[command(after_help = "\
EXAMPLES:
  studiofs janitor myvolume --dry-run
  studiofs janitor myvolume --max-deletes 500 --skip-newer-minutes 15
  studiofs janitor myvolume --loop --interval-minutes 30
  studiofs janitor myvolume --full-scan --s3-requests-per-second 8
")]
pub(crate) struct JanitorArgs {
    /// Volume name
    name: String,

    /// Optional local cache base directory for pending-upload diagnostics.
    #[arg(long)]
    cache_dir: Option<PathBuf>,

    /// Do not delete, only report what would be deleted
    #[arg(long)]
    dry_run: bool,

    /// Run continuously with a sleep interval between cycles
    #[arg(long)]
    r#loop: bool,

    /// Interval between cycles in loop mode
    #[arg(long, default_value_t = 30)]
    interval_minutes: u64,

    /// Skip objects newer than this many minutes
    #[arg(long, default_value_t = 15)]
    skip_newer_minutes: u64,

    /// Stop a cycle after this many successful deletions; the rest of the bucket is not listed
    #[arg(long, default_value_t = 500, value_parser = clap::value_parser!(u64).range(1..))]
    max_deletes: u64,

    /// Stop listing a cycle after this many entries and report it as partial
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    max_scan_entries: Option<u64>,

    /// Stop admitting new work after this many minutes per cycle and report it as partial
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    max_runtime_minutes: Option<u64>,

    /// Maximum S3 HTTP request starts per second (requests are issued one at a time)
    #[arg(long, default_value_t = 4, value_parser = clap::value_parser!(u32).range(1..=32))]
    s3_requests_per_second: u32,

    /// Ignore saved scan progress and start this sweep at the beginning of the namespace
    #[arg(long)]
    full_scan: bool,

    /// Output readable text or versioned JSON Lines events
    #[arg(long, value_enum, default_value = "text")]
    output: JanitorOutput,
}

impl JanitorArgs {
    pub(crate) fn dispatch(self) -> anyhow::Result<()> {
        let output = self.output;
        let result = JanitorRunRequest::from_args(self).and_then(run);
        match result {
            Ok(()) => Ok(()),
            Err(error) if error.downcast_ref::<crate::cli::CommandExit>().is_some() => Err(error),
            Err(error) => {
                eprintln!("janitor error: {error:#}");
                use studiofs_meta::JanitorMetadataError as MetadataError;
                let metadata_error = error
                    .chain()
                    .find_map(|cause| cause.downcast_ref::<MetadataError>());
                let (code, label, outcome) = match metadata_error {
                    Some(MetadataError::UnsafeToDelete(_)) => (
                        4,
                        "janitor stopped: unsafe metadata state; verify volume protection and format binding",
                        "unsafe",
                    ),
                    Some(MetadataError::SchemaUnavailable(_)) => (
                        5,
                        "janitor stopped: the PostgreSQL schema or privileges do not fit this version",
                        "schema_unavailable",
                    ),
                    // Only a failure that a retry can fix is reported as a connectivity problem.
                    None if classify_error(&error) == JanitorFailureClass::Terminal => {
                        (5, "janitor failed; see the error above", "failed")
                    }
                    _ => (
                        5,
                        "janitor stopped: backend unavailable; verify PostgreSQL/S3 connectivity and retry",
                        "backend_failure",
                    ),
                };
                if output == JanitorOutput::Jsonl {
                    println!(
                        "{}",
                        serde_json::json!({
                            "schema_version": 1,
                            "event": "summary",
                            "outcome": outcome,
                            "coverage": "unknown",
                            "exit_code": code,
                            "message": label,
                        })
                    );
                }
                Err(anyhow::Error::new(crate::cli::CommandExit { code, label }))
            }
        }
    }
}

fn normalize_prefix(format_info: &studiofs_meta::FormatInfo) -> String {
    let raw = if format_info.data_prefix.trim().is_empty() {
        studiofs_data::canonical_data_prefix(&format_info.name)
    } else {
        format_info.data_prefix.clone()
    };
    if raw.ends_with('/') {
        raw
    } else {
        format!("{}/", raw)
    }
}

fn local_cache_path(
    meta_dir: &std::path::Path,
    cache_dir: Option<&std::path::Path>,
    volume_uuid: &str,
) -> PathBuf {
    let base = cache_dir
        .map(std::path::Path::to_path_buf)
        .unwrap_or_else(|| meta_dir.join("cache"));
    base.join(volume_uuid)
}

fn map_cache_backend_error(
    cache_dir: &std::path::Path,
    source: OpenLocalPayloadBackendError,
) -> anyhow::Error {
    anyhow::anyhow!(
        "failed to open local cache backend at '{}': {source}",
        cache_dir.display()
    )
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct JanitorLocalCacheState {
    pending_uploads: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct JanitorLocalCacheReport {
    path: PathBuf,
    state_description: String,
    pending_uploads: Option<usize>,
}

struct JanitorStartBanner<'a> {
    name: &'a str,
    dry_run: bool,
    endpoint: &'a str,
    bucket: &'a str,
    prefix: &'a str,
    local_cache_report: Option<&'a JanitorLocalCacheReport>,
    skip_newer_minutes: u64,
    max_deletes: u64,
    s3_requests_per_second: u32,
}

impl JanitorLocalCacheReport {
    fn from_inspection(
        path: PathBuf,
        detection: Option<&LocalPayloadRuntimeDetection>,
        state: Option<JanitorLocalCacheState>,
    ) -> Self {
        Self {
            path,
            state_description: describe_cache_layout_state(detection).to_string(),
            pending_uploads: state.map(|state| state.pending_uploads),
        }
    }
}

fn build_start_banner_lines(banner: JanitorStartBanner<'_>) -> Vec<String> {
    let mut lines = vec![
        format!("Janitor started for '{}'", banner.name),
        format!(
            "  Mode:       {}",
            if banner.dry_run { "dry-run" } else { "delete" }
        ),
        format!("  Storage:    {} / {}", banner.endpoint, banner.bucket),
        format!("  Prefix:     {}", banner.prefix),
        "  Scope:      remote objects only".to_string(),
    ];
    if let Some(report) = banner.local_cache_report {
        lines.push(format!(
            "  Local cache: {} (diagnostics only)",
            report.path.display()
        ));
        lines.push(format!("  Local cache state: {}", report.state_description));
        if let Some(pending_uploads) = report.pending_uploads {
            lines.push(format!("  Local pending uploads: {pending_uploads}"));
        }
    }
    lines.push(format!(
        "  Grace:      {}",
        format_minutes(banner.skip_newer_minutes)
    ));
    lines.push(format!("  Max delete: {}", banner.max_deletes));
    lines.push(format!(
        "  S3 rate:    <= {} HTTP requests/second",
        banner.s3_requests_per_second
    ));
    lines
}

fn format_minutes(minutes: u64) -> String {
    match minutes {
        1 => "1 minute".to_string(),
        minutes => format!("{minutes} minutes"),
    }
}

fn duration_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn wait_or_cancel(rt: &tokio::runtime::Runtime, cancellation: &CancellationToken, delay: Duration) {
    rt.block_on(async {
        tokio::select! {
            _ = cancellation.cancelled() => {},
            _ = tokio::time::sleep(delay) => {},
        }
    });
}

fn inspect_local_cache_runtime(
    meta_dir: &std::path::Path,
    cache_dir: Option<&std::path::Path>,
    volume_uuid: &str,
) -> anyhow::Result<(
    PathBuf,
    Option<LocalPayloadRuntimeDetection>,
    Option<JanitorLocalCacheState>,
)> {
    let cache_path = local_cache_path(meta_dir, cache_dir, volume_uuid);
    let detection = match detect_cache_backends(&cache_path) {
        Ok(detection) => detection,
        Err(error) => {
            eprintln!(
                "warning: failed to inspect local cache layout at '{}': {error}",
                cache_path.display()
            );
            return Ok((cache_path, None, None));
        }
    };
    if detection.runtime_backend() != Some(LocalPayloadBackendKind::Current) {
        return Ok((cache_path, Some(detection), None));
    }
    if detection.needs_runtime_provisioning() {
        eprintln!(
            "warning: local cache runtime at '{}' is incomplete; skipping pending-upload inspection",
            cache_path.display()
        );
        return Ok((cache_path, Some(detection), None));
    }

    let store = match open_local_payload_backend(&cache_path, volume_uuid) {
        Ok(store) => store.backend,
        Err(source) => {
            let error = map_cache_backend_error(&cache_path, source);
            eprintln!("warning: {error}");
            return Ok((cache_path, Some(detection), None));
        }
    };
    Ok((
        cache_path,
        Some(detection),
        Some(JanitorLocalCacheState {
            pending_uploads: store.dirty_object_count(),
        }),
    ))
}

async fn verify_janitor_volume_marker(
    store: &studiofs_data::DataStore,
    format_info: &studiofs_meta::FormatInfo,
    dry_run: bool,
) -> anyhow::Result<()> {
    if dry_run {
        match store.read_volume_marker().await? {
            None => Ok(()),
            Some(existing) if existing.uuid == format_info.uuid => Ok(()),
            Some(existing) => Err(anyhow::Error::new(ForeignVolumeMarkerError {
                bucket: format_info.bucket.clone(),
                name: format_info.name.clone(),
                owner_uuid: existing.uuid,
                owner_backend: existing.backend.to_string(),
                local_uuid: format_info.uuid.clone(),
            })),
        }
    } else {
        let backend = studiofs_data::VolumeMarkerBackend::from(format_info.metadata.backend);
        match store.ensure_volume_marker(backend).await? {
            studiofs_data::VolumeMarkerClaim::Claimed(_)
            | studiofs_data::VolumeMarkerClaim::AlreadyOurs(_) => Ok(()),
            studiofs_data::VolumeMarkerClaim::Foreign(existing) => {
                Err(anyhow::Error::new(ForeignVolumeMarkerError {
                    bucket: format_info.bucket.clone(),
                    name: format_info.name.clone(),
                    owner_uuid: existing.uuid,
                    owner_backend: existing.backend.to_string(),
                    local_uuid: format_info.uuid.clone(),
                }))
            }
        }
    }
}

fn run(request: JanitorRunRequest) -> anyhow::Result<()> {
    let JanitorRunRequest {
        name,
        meta_dir,
        options,
    } = request;
    let JanitorOptions {
        cache_dir,
        dry_run,
        loop_mode,
        interval_minutes,
        skip_newer_minutes,
        max_deletes,
        max_scan_entries,
        max_runtime_minutes,
        s3_requests_per_second,
        full_scan,
        output,
    } = options;
    let db_path = meta_dir.join(format!("{name}.db"));
    if !db_path.exists() {
        return Err(anyhow::anyhow!(
            "Volume '{}' not found at {:?}",
            name,
            db_path
        ));
    }

    let progress = ProgressReporter::start(output, s3_requests_per_second);
    eprintln!("janitor phase=metadata_open started");
    let metadata_open_started = Instant::now();
    let mut metadata = JanitorMetadataSession::open(&db_path)?;
    let format_info = metadata.format_info().clone();
    super::utils::validate_local_volume(&name, &format_info)?;
    let metadata_open_elapsed = metadata_open_started.elapsed();
    eprintln!(
        "janitor phase=metadata_open completed duration_ms={}",
        duration_ms(metadata_open_elapsed)
    );
    progress.phase("storage_setup");

    let prefix = normalize_prefix(&format_info);
    let local_cache_report = if let Some(cache_dir) = cache_dir.as_deref() {
        let (cache_path, detection, local_cache_state) =
            inspect_local_cache_runtime(meta_dir.as_path(), Some(cache_dir), &format_info.uuid)?;
        Some(JanitorLocalCacheReport::from_inspection(
            cache_path,
            detection.as_ref(),
            local_cache_state,
        ))
    } else {
        None
    };

    let store = OpenDalJanitorStore(studiofs_data::janitor::JanitorObjectStore::from_s3(
        &format_info.endpoint,
        &format_info.bucket,
        &format_info.access_key,
        &format_info.secret_key,
        &format_info.region,
        s3_requests_per_second,
    )?);
    progress.phase("waiting_for_cycle");
    let sweep_scope = JanitorSweepScope {
        volume_uuid: &format_info.uuid,
        endpoint: &format_info.endpoint,
        bucket: &format_info.bucket,
        data_prefix: &prefix,
        listing_strategy: "opendal-start-after-v1",
    };

    let rt = tokio::runtime::Runtime::new()?;
    let marker_store =
        studiofs_data::DataStore::new(&studiofs_data::DataStoreConfig::from(&format_info))?;
    let cancellation = CancellationToken::new();
    let signal_cancel = cancellation.clone();
    rt.spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            eprintln!("janitor: draining admitted work; press Ctrl+C again to exit immediately");
            signal_cancel.cancel();
            // A hard exit is safe: an unfinished claim is fenced out when its lease expires.
            if tokio::signal::ctrl_c().await.is_ok() {
                std::process::exit(130);
            }
        }
    });
    let skip_secs = skip_newer_minutes.saturating_mul(60);

    for line in build_start_banner_lines(JanitorStartBanner {
        name: &name,
        dry_run,
        endpoint: &format_info.endpoint,
        bucket: &format_info.bucket,
        prefix: &prefix,
        local_cache_report: local_cache_report.as_ref(),
        skip_newer_minutes,
        max_deletes,
        s3_requests_per_second,
    }) {
        if output == JanitorOutput::Text {
            println!("{line}");
        }
    }

    let mut restart_pending = full_scan;
    let mut marker_verified = false;
    let interval = Duration::from_secs(interval_minutes.max(1).saturating_mul(60));
    let mut breaker = LoopBreaker::default();
    let mut command_exit: Option<(u8, &'static str)> = None;
    loop {
        if cancellation.is_cancelled() {
            if output == JanitorOutput::Text {
                println!("Janitor stopped: cancellation requested");
            }
            command_exit = Some((2, "janitor stopped: cancellation requested"));
            break;
        }
        let cycle_started = Instant::now();
        let lock_started = Instant::now();
        progress.begin_cycle();
        progress.phase("global_lock");
        eprintln!("janitor phase=global_lock started");
        let lock_acquired =
            match JanitorMetadataSource::try_acquire_global_janitor_lock(&mut metadata) {
                Ok(acquired) => acquired,
                Err(error) => {
                    let error = error.context("failed to acquire global janitor lock");
                    match breaker.after_cycle(Err(error), loop_mode, interval)? {
                        Some(delay) => {
                            progress.phase("waiting_for_cycle");
                            wait_or_cancel(&rt, &cancellation, delay);
                        }
                        None => break,
                    }
                    continue;
                }
            };
        let lock_wait_elapsed = lock_started.elapsed();
        eprintln!(
            "janitor phase=global_lock completed acquired={} duration_ms={}",
            lock_acquired,
            duration_ms(lock_wait_elapsed)
        );
        if !lock_acquired {
            if output == JanitorOutput::Text {
                println!(
                    "Janitor cycle skipped: lock_busy (wait_ms={})",
                    duration_ms(lock_wait_elapsed)
                );
            }
            if !loop_mode {
                command_exit = Some((3, "janitor stopped: global lock is busy"));
                break;
            }
            progress.phase("waiting_for_cycle");
            wait_or_cancel(&rt, &cancellation, interval);
            continue;
        }
        let global_lock_acquired = Instant::now();

        let protection_started = Instant::now();
        progress.phase("protection");
        eprintln!("janitor phase=protection started");
        let mut protection_elapsed = Duration::ZERO;
        let cycle_result = with_acquired_global_janitor_lock(&mut metadata, |metadata| {
            JanitorMetadataSource::validate_protection(metadata)?;
            protection_elapsed = protection_started.elapsed();
            eprintln!(
                "janitor phase=protection completed duration_ms={}",
                duration_ms(protection_elapsed)
            );
            if !marker_verified {
                progress.phase("volume_marker");
                rt.block_on(verify_janitor_volume_marker(
                    &marker_store,
                    &format_info,
                    dry_run,
                ))?;
                marker_verified = true;
            }
            // The owning client proves its abandoned uploads; this cycle then deletes them.
            let abandoned_uploads =
                JanitorMetadataSource::retire_abandoned_uploads(metadata, dry_run)?;

            let mut checkpoint = JanitorMetadataSource::load_sweep_checkpoint(
                metadata,
                sweep_scope,
                !dry_run && !restart_pending,
            )?;
            if restart_pending {
                checkpoint = JanitorSweepCheckpoint::default();
            }

            let transport_before = store.0.transport_stats();
            progress.phase("object_scan");
            let stats = rt.block_on(run_one_cycle_resumable(
                JanitorCycleContext {
                    store: &store,
                    prefix: &prefix,
                    dry_run,
                    skip_newer_than_secs: skip_secs,
                    budget: RunBudget {
                        max_deletes,
                        max_scan_entries,
                        max_runtime: max_runtime_minutes
                            .map(|minutes| Duration::from_secs(minutes.saturating_mul(60))),
                        cancel: cancellation.clone(),
                        progress: Some(Arc::clone(&progress.state)),
                    },
                    metadata,
                },
                checkpoint,
                &sweep_scope,
                !dry_run,
            ))?;
            restart_pending = false;
            let fences_pruned = if dry_run {
                0
            } else {
                JanitorMetadataSource::prune_deletion_fences(metadata)?
            };

            Ok((stats, fences_pruned, transport_before, abandoned_uploads))
        });
        let cycle_elapsed = cycle_started.elapsed();
        let global_lock_hold_elapsed = global_lock_acquired.elapsed();
        let (stats, fences_pruned, transport_before, abandoned_uploads) = match cycle_result {
            Ok(done) => done,
            Err(error) => {
                match breaker.after_cycle(Err(error), loop_mode, interval)? {
                    Some(delay) => {
                        progress.phase("waiting_for_cycle");
                        wait_or_cancel(&rt, &cancellation, delay);
                    }
                    None => break,
                }
                continue;
            }
        };
        let transport = store.0.transport_stats();
        progress.phase("cycle_summary");

        if output == JanitorOutput::Jsonl {
            println!(
                "{}",
                serde_json::json!({
                    "schema_version": 1,
                    "event": "cycle",
                    "outcome": stats.cycle_outcome().label(),
                    "partial": stats.cycle_outcome() != CycleOutcome::Complete,
                    "coverage": if stats.scan_complete { "complete" } else { "partial" },
                    "scanned": stats.scanned_files,
                    "listed_entries": stats.initial_listing_entries,
                    "protected": stats.referenced_files,
                    "abandoned_uploads": abandoned_uploads,
                    "orphan_candidates": stats.orphan_candidates,
                    "skipped_young": stats.skipped_young,
                    "skipped_unknown": stats.skipped_unknown_age,
                    "delete_attempted": stats.delete_requests,
                    "delete_confirmed": if dry_run { 0 } else { stats.deleted },
                    "would_delete": if dry_run { stats.deleted } else { 0 },
                    "metadata_open_ms": duration_ms(metadata_open_elapsed),
                    "global_lock_wait_ms": duration_ms(lock_wait_elapsed),
                    "global_lock_hold_ms": duration_ms(global_lock_hold_elapsed),
                    "protection_ms": duration_ms(protection_elapsed),
                    "initial_listing_ms": duration_ms(stats.initial_listing_elapsed),
                    "head_ms": duration_ms(stats.head_elapsed),
                    "delete_ms": duration_ms(stats.delete_elapsed),
                    "cycle_ms": duration_ms(cycle_elapsed),
                    "s3_throttled": transport.throttled.saturating_sub(transport_before.throttled),
                    "s3_retries": transport.retries.saturating_sub(transport_before.retries),
                    "s3_rate_limit_per_second": s3_requests_per_second,
                    "s3_request_interval_ms": duration_ms(transport.request_interval),
                    "first_entry_ms": stats.first_listing_entry.map(duration_ms),
                    "first_candidate_ms": stats.time_to_first_candidate.map(duration_ms),
                    "peak_buffered_candidates": stats.peak_buffered_candidates,
                    "head_attempted": stats.head_requests,
                    "delete_errors": stats.delete_errors,
                    "head_errors": stats.head_errors,
                })
            );
        } else {
            println!("Janitor cycle done:");
            println!("  scanned:              {}", stats.scanned_files);
            println!("  referenced:           {}", stats.referenced_files);
            println!(
                "  abandoned uploads:    {abandoned_uploads} ({})",
                if dry_run { "would retire" } else { "retired" }
            );
            println!("  orphan candidates:    {}", stats.orphan_candidates);
            println!("  skipped young:        {}", stats.skipped_young);
            println!("  skipped unknown age:  {}", stats.skipped_unknown_age);
            println!("  deferred candidates: {}", stats.skipped_deferred);
            println!("  outcome:              {}", stats.cycle_outcome().label());
            println!(
                "  scan coverage:        {} (next={})",
                if stats.scan_complete {
                    "complete"
                } else {
                    "partial"
                },
                stats.scan_position
            );
            println!(
                "  {}: {}",
                if dry_run { "would delete" } else { "deleted" },
                stats.deleted
            );
            println!("  delete errors:        {}", stats.delete_errors);
            println!("  head errors:          {}", stats.head_errors);
            println!("  fences pruned:        {fences_pruned}");
            println!(
                "  janitor timings: metadata_open_ms={} global_lock_wait_ms={} global_lock_hold_ms={} protection_ms={} initial_listing_ms={} head_ms={} delete_ms={} object_work_ms={} cycle_ms={}",
                duration_ms(metadata_open_elapsed),
                duration_ms(lock_wait_elapsed),
                duration_ms(global_lock_hold_elapsed),
                duration_ms(protection_elapsed),
                duration_ms(stats.initial_listing_elapsed),
                duration_ms(stats.head_elapsed),
                duration_ms(stats.delete_elapsed),
                duration_ms(stats.cycle_elapsed),
                duration_ms(cycle_elapsed),
            );
            println!(
                "  janitor counts: listed_entries={} peak_buffered_candidates={} scanned={} first_entry_ms={} first_candidate_ms={} opendal_head_calls={} opendal_delete_calls={} list_pages=unavailable claims={} claim_protected={} claim_finish={} skipped_non_canonical={} s3_throttled={} s3_retries={} s3_request_interval_ms={}",
                stats.initial_listing_entries,
                stats.peak_buffered_candidates,
                stats.scanned_files,
                stats
                    .first_listing_entry
                    .map(duration_ms)
                    .map(|ms| ms.to_string())
                    .unwrap_or_else(|| "unavailable".to_string()),
                stats
                    .time_to_first_candidate
                    .map(duration_ms)
                    .map(|ms| ms.to_string())
                    .unwrap_or_else(|| "unavailable".to_string()),
                stats.head_requests,
                stats.delete_requests,
                stats.claims,
                stats.claim_protected,
                stats.claim_finishes,
                stats.skipped_non_canonical,
                transport
                    .throttled
                    .saturating_sub(transport_before.throttled),
                transport.retries.saturating_sub(transport_before.retries),
                duration_ms(transport.request_interval),
            );
        }
        if cancellation.is_cancelled() || stats.cycle_outcome() == CycleOutcome::Cancelled {
            if output == JanitorOutput::Text {
                println!("Janitor stopped: cancellation requested after admitted work drained");
            }
            command_exit = Some((
                2,
                "janitor stopped: cancellation requested after admitted work drained",
            ));
            break;
        }
        // Loop mode reports the latest cycle, not a partial result from an earlier one.
        command_exit = (stats.cycle_outcome() != CycleOutcome::Complete).then_some((
            2,
            "janitor completed with partial scan coverage or retryable work",
        ));
        match breaker.after_cycle(Ok(stats.cycle_outcome()), loop_mode, interval)? {
            Some(delay) => {
                progress.phase("waiting_for_cycle");
                wait_or_cancel(&rt, &cancellation, delay);
            }
            None => break,
        }
    }

    // Join the heartbeat so no progress event can follow the final summary.
    drop(progress);
    if let Some((code, label)) = command_exit {
        if output == JanitorOutput::Jsonl {
            let outcome = match code {
                2 => "partial",
                3 => "lock_busy",
                4 => "unsafe",
                _ => "backend_failure",
            };
            println!(
                "{}",
                serde_json::json!({"schema_version":1,"event":"summary","outcome":outcome,"coverage":if code==2 {"partial"} else {"unknown"},"exit_code":code,"message":label})
            );
        }
        Err(anyhow::Error::new(crate::cli::CommandExit { code, label }))
    } else {
        if output == JanitorOutput::Jsonl {
            println!(
                "{}",
                serde_json::json!({"schema_version":1,"event":"summary","outcome":"complete","coverage":"complete","exit_code":0})
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::pg_test_schema::PgTestSchema;
    use std::path::Path;
    use studiofs_meta::snapshot_ports::UploadedObjectDeletionOutcome;

    mod adversarial;
    mod adversarial_live;

    const CLI_NAME: &str = if cfg!(windows) {
        "studiofs.exe"
    } else {
        "studiofs"
    };

    #[derive(serde::Deserialize)]
    struct CargoDirectories {
        build_directory: PathBuf,
        target_directory: PathBuf,
    }

    /// Bin unit-test harnesses live under `deps` or `build` in Cargo's build
    /// directory. The standalone CLI uses the same target triple and profile
    /// under the (possibly separate) target directory.
    fn cli_binary() -> anyhow::Result<PathBuf> {
        let metadata = std::process::Command::new(env!("CARGO"))
            .args(["metadata", "--offline", "--no-deps", "--format-version=1"])
            .current_dir(studiofs_test_support::workspace_root())
            .output()?;
        anyhow::ensure!(
            metadata.status.success(),
            "cargo metadata failed: {}",
            metadata.status
        );
        let dirs: CargoDirectories = serde_json::from_slice(&metadata.stdout)?;
        resolve_cli_binary(&std::env::current_exe()?, dirs)
    }

    fn resolve_cli_binary(test_exe: &Path, mut dirs: CargoDirectories) -> anyhow::Result<PathBuf> {
        // Compare the roots before mapping a profile symlinked outside both of them.
        if dirs.build_directory != dirs.target_directory {
            dirs.build_directory = dirs.build_directory.canonicalize()?;
            // Keep the expected path for the missing-binary diagnostic if target is absent.
            if let Ok(target) = dirs.target_directory.canonicalize() {
                dirs.target_directory = target;
            }
        }
        let binary = cli_binary_path(&test_exe.canonicalize()?, &dirs)?;
        anyhow::ensure!(
            binary.is_file(),
            "standalone CLI is missing at {}; run cargo test with --workspace --all-targets to build it",
            binary.display()
        );
        Ok(binary)
    }

    fn cli_binary_path(test_exe: &Path, dirs: &CargoDirectories) -> anyhow::Result<PathBuf> {
        let profile_dir = test_exe
            .ancestors()
            .find(
                |path| matches!(path.file_name(), Some(name) if name == "deps" || name == "build"),
            )
            .and_then(Path::parent)
            .ok_or_else(|| {
                anyhow::anyhow!("cannot find Cargo profile directory from {test_exe:?}")
            })?;
        let profile_dir = if dirs.build_directory == dirs.target_directory {
            profile_dir.to_path_buf()
        } else {
            let relative = profile_dir
                .strip_prefix(&dirs.build_directory)
                .with_context(|| {
                    format!(
                        "Cargo profile {profile_dir:?} is outside build directory {:?}",
                        dirs.build_directory
                    )
                })?;
            dirs.target_directory.join(relative)
        };
        Ok(profile_dir.join(CLI_NAME))
    }

    #[test]
    fn cli_binary_layout_split_preserves_profile_and_triple() -> anyhow::Result<()> {
        let dirs = CargoDirectories {
            build_directory: "build/workspace".into(),
            target_directory: "target".into(),
        };
        for (profile, harness) in [
            ("debug", "deps/studiofs-hash"),
            (
                "aarch64-apple-darwin/ci",
                "build/studiofs/hash/out/studiofs-hash",
            ),
        ] {
            let exe = dirs.build_directory.join(profile).join(harness);
            let expected = dirs.target_directory.join(profile).join(CLI_NAME);
            assert_eq!(cli_binary_path(&exe, &dirs)?, expected);
        }
        Ok(())
    }

    #[test]
    fn cli_binary_layout_shared_directory() -> anyhow::Result<()> {
        let dirs = CargoDirectories {
            build_directory: "target".into(),
            target_directory: "target".into(),
        };
        let exe = Path::new("target/release/deps/studiofs-hash");
        assert_eq!(
            cli_binary_path(exe, &dirs)?,
            Path::new("target/release").join(CLI_NAME)
        );
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn cli_binary_layout_aliased_roots_with_symlinked_profile() -> anyhow::Result<()> {
        use std::os::unix::fs::symlink;

        let temp = studiofs_test_support::workspace_target_tempdir("janitor-cli-");
        let dirs = CargoDirectories {
            build_directory: temp.path().join("alias"),
            target_directory: temp.path().join("target"),
        };
        let profile = temp.path().join("external");
        let shared = temp.path().join("shared");
        std::fs::create_dir(&shared)?;
        std::fs::create_dir_all(profile.join("deps"))?;
        symlink(&shared, &dirs.build_directory)?;
        symlink(&shared, &dirs.target_directory)?;
        symlink(&profile, shared.join("debug"))?;
        let exe = dirs.build_directory.join("debug/deps/studiofs-hash");
        std::fs::write(&exe, [])?;
        let expected = profile.join(CLI_NAME);
        std::fs::write(&expected, [])?;
        assert_eq!(resolve_cli_binary(&exe, dirs)?, expected.canonicalize()?);
        Ok(())
    }

    #[test]
    fn cli_binary_layout_missing_target_rejects_stale_binaries() -> anyhow::Result<()> {
        let temp = studiofs_test_support::workspace_target_tempdir("janitor-cli-");
        let dirs = CargoDirectories {
            build_directory: temp.path().join("intermediate"),
            target_directory: temp.path().join("target"),
        };
        let exe = dirs.build_directory.join("debug/deps/studiofs-hash");
        std::fs::create_dir_all(dirs.build_directory.join("debug/deps"))?;
        std::fs::write(&exe, [])?;
        std::fs::write(dirs.build_directory.join("debug").join(CLI_NAME), [])?;
        std::fs::create_dir_all(dirs.target_directory.join("release"))?;
        std::fs::write(dirs.target_directory.join("release").join(CLI_NAME), [])?;
        let expected = dirs
            .target_directory
            .canonicalize()?
            .join("debug")
            .join(CLI_NAME);
        let error = resolve_cli_binary(&exe, dirs).unwrap_err();
        assert!(
            error.to_string().contains(&expected.display().to_string()),
            "{error}"
        );
        Ok(())
    }

    #[test]
    #[ignore = "requires --workspace --all-targets to build the standalone CLI"]
    fn cli_binary_is_built_for_the_current_test_profile() {
        let binary = cli_binary().expect("standalone CLI should be available to the test harness");
        assert!(binary.is_file(), "{}", binary.display());
    }

    /// Returns once S3 dates every key in the past by this host's clock. With a
    /// zero grace window the janitor skips a future-dated object as unknown age,
    /// and the S3 server clock may run ahead of this host. HEAD dates have second
    /// precision while listings carry milliseconds, hence the 1 s margin.
    async fn wait_until_s3_keys_are_past(writer: &Operator, keys: &[String]) -> anyhow::Result<()> {
        let mut newest = SystemTime::UNIX_EPOCH;
        for key in keys {
            let modified = writer
                .stat(key)
                .await?
                .last_modified()
                .with_context(|| format!("S3 returned no Last-Modified for {key}"))?;
            newest = newest.max(modified.into());
        }
        let ahead = (newest + Duration::from_secs(1))
            .duration_since(SystemTime::now())
            .unwrap_or_default();
        anyhow::ensure!(
            ahead < Duration::from_secs(10),
            "S3 server clock runs {ahead:?} ahead of this host"
        );
        tokio::time::sleep(ahead).await;
        Ok(())
    }

    #[test]
    fn progress_jsonl_reports_versioned_fields_and_unknown_counts() {
        let state = ProgressSnapshot {
            phase: "object_scan",
            phase_started: Instant::now(),
            scanned: Some(12),
            listed_entries: Some(8),
            candidates: Some(3),
            protected: Some(4),
            young: Some(2),
            unknown: Some(1),
            head_attempted: Some(3),
            delete_attempted: None,
            delete_confirmed: None,
            would_delete: None,
            s3_rate_limit_per_second: 4,
        };
        let event = progress_json_event(&state, 1_800_000);
        assert_eq!(event["schema_version"], 1);
        assert_eq!(event["event"], "progress");
        assert_eq!(event["phase_elapsed_ms"], 1_800_000);
        assert_eq!(event["scanned"], 12);
        assert!(event["delete_attempted"].is_null());
        let text = progress_text_line(&state, 1_800_000);
        assert!(text.contains("phase=object_scan phase_elapsed=1800s"));
        assert!(text.contains("DELETE_attempted=unknown"));

        let state = Arc::new(Mutex::new(state));
        let mut dry_run_stats = pipeline::JanitorStats::default();
        dry_run_stats.deleted = 2;
        publish_live_progress(Some(&state), &dry_run_stats, true);
        let event = progress_json_event(&state.lock().unwrap(), 50);
        assert_eq!(event["delete_confirmed"], 0);
        assert_eq!(event["would_delete"], 2);
    }

    #[test]
    fn progress_heartbeat_runs_while_operation_is_pending_and_reports_long_elapsed_time() {
        let state = Arc::new(Mutex::new(ProgressSnapshot {
            phase: "metadata_open",
            phase_started: Instant::now()
                .checked_sub(Duration::from_secs(30 * 60))
                .unwrap_or_else(Instant::now),
            scanned: None,
            listed_entries: None,
            candidates: None,
            protected: None,
            young: None,
            unknown: None,
            head_attempted: None,
            delete_attempted: None,
            delete_confirmed: None,
            would_delete: None,
            s3_rate_limit_per_second: 4,
        }));
        let (stop, stopped) = std::sync::mpsc::channel();
        let (events, received) = std::sync::mpsc::channel();
        let reporter = spawn_progress_events(
            state,
            Duration::from_millis(10),
            stopped,
            move |snapshot, elapsed| {
                events
                    .send(progress_json_event(&snapshot, elapsed))
                    .unwrap();
            },
        );
        let pending_operation = received.recv_timeout(Duration::from_secs(1)).unwrap();
        assert_eq!(pending_operation["event"], "progress");
        assert_eq!(
            pending_operation["phase_elapsed_ms"].as_u64().unwrap() / 60_000,
            30
        );
        assert_eq!(pending_operation["phase"], "metadata_open");
        stop.send(()).unwrap();
        reporter.join().unwrap();
    }
    use anyhow::Context;
    use opendal::{Operator, services::S3};
    use std::collections::HashMap;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, Ordering};
    use studiofs_cache::runtime::LocalPayloadLayout;
    use studiofs_meta::{JanitorEligibility, MAX_JANITOR_ELIGIBILITY_BATCH};
    use studiofs_meta::{MetaFormat, MetaInodes, RedbMetaEngine};

    #[derive(Default)]
    struct FakeJanitorStore {
        entries: Vec<studiofs_data::janitor::JanitorEntry>,
        deleted: Mutex<Vec<String>>,
        list_requests: AtomicU64,
        head_requests: AtomicU64,
        fail_list: bool,
        /// Fail the listing after yielding this many entries.
        fail_list_after: Option<usize>,
        /// Stall the listing after yielding every entry.
        hang_list: bool,
        fail_head: bool,
        hang_head: bool,
        head_missing: bool,
        head_young: bool,
        fail_delete: bool,
        /// Reject every delete as access denied.
        deny_delete: bool,
        missing_delete: bool,
        hang_delete: bool,
        cancel_on_delete: Option<CancellationToken>,
        /// Cancel this token when the listing stalls, so cancellation lands inside a list wait.
        cancel_on_list_hang: Option<CancellationToken>,
    }

    struct FakeListing {
        entries: std::vec::IntoIter<JanitorEntry>,
        fail_after: Option<usize>,
        hang: bool,
        cancel_on_hang: Option<CancellationToken>,
        yielded: usize,
    }

    impl JanitorListing for FakeListing {
        async fn next_entry(&mut self) -> anyhow::Result<Option<JanitorEntry>> {
            if self.fail_after == Some(self.yielded) {
                anyhow::bail!("list page failed")
            }
            let entry = self.entries.next();
            if entry.is_none() && self.hang {
                if let Some(cancel) = &self.cancel_on_hang {
                    cancel.cancel();
                }
                std::future::pending::<()>().await;
            }
            self.yielded += 1;
            Ok(entry)
        }
    }

    impl JanitorObjectStore for FakeJanitorStore {
        type Listing = FakeListing;

        async fn list(&self, prefix: &str, after_key: Option<&str>) -> anyhow::Result<FakeListing> {
            self.list_requests.fetch_add(1, Ordering::Relaxed);
            if self.fail_list {
                anyhow::bail!("list failed")
            }
            Ok(FakeListing {
                entries: self
                    .entries
                    .iter()
                    .filter(|entry| entry.key.starts_with(prefix))
                    .filter(|entry| {
                        after_key.is_none_or(|after_key| entry.key.as_str() > after_key)
                    })
                    .cloned()
                    .collect::<Vec<_>>()
                    .into_iter(),
                fail_after: self.fail_list_after,
                hang: self.hang_list,
                cancel_on_hang: self.cancel_on_list_hang.clone(),
                yielded: 0,
            })
        }

        async fn last_modified(&self, _key: &str) -> anyhow::Result<Option<SystemTime>> {
            self.head_requests.fetch_add(1, Ordering::Relaxed);
            if self.fail_head {
                return Err(
                    opendal::Error::new(opendal::ErrorKind::Unexpected, "head failed")
                        .set_temporary()
                        .into(),
                );
            }
            if self.hang_head {
                std::future::pending::<()>().await;
            }
            if self.head_missing {
                return Ok(None);
            }
            let age = if self.head_young { 30 } else { 3600 };
            Ok(Some(SystemTime::now() - Duration::from_secs(age)))
        }

        async fn delete(&self, key: &str) -> Result<(), JanitorDeleteError> {
            self.deleted.lock().unwrap().push(key.to_string());
            if let Some(cancel) = &self.cancel_on_delete {
                cancel.cancel();
                tokio::task::yield_now().await;
            }
            if self.hang_delete {
                std::future::pending::<()>().await;
            }
            if self.deny_delete {
                Err(JanitorDeleteError::Terminal("access denied".to_string()))
            } else if self.fail_delete {
                Err(JanitorDeleteError::Other("delete failed".to_string()))
            } else if self.missing_delete {
                Err(JanitorDeleteError::NotFound)
            } else {
                Ok(())
            }
        }
    }

    #[derive(Default)]
    struct FakeJanitorMetadata {
        lock_acquired: bool,
        validation_error: Option<&'static str>,
        eligibility_error: Option<&'static str>,
        default_eligibility: Option<JanitorEligibility>,
        outcomes: JanitorProtection,
        validation_reads: u64,
        eligibility_reads: Vec<Vec<u64>>,
        gc_candidates: Vec<(u64, i64)>,
        gc_candidate_reads: Vec<(Option<u64>, usize)>,
        gc_candidate_acks: Vec<u64>,
        gc_candidate_retries: Vec<u64>,
        gc_candidate_backfills: u64,
        nested_runtime: Option<std::sync::Arc<tokio::runtime::Runtime>>,
        releases: u64,
        claim_protected: Vec<u64>,
        claim_error: Option<&'static str>,
        /// Object IDs of each `claim_deletions` call.
        claim_batches: Vec<Vec<u64>>,
        /// Fails a whole settle call, as a lost PostgreSQL connection would.
        settle_error: Option<&'static str>,
        finish_error: Option<&'static str>,
        claims: Vec<u64>,
        finishes: Vec<(u64, i64, UploadedObjectDeletionOutcome)>,
        sweep_checkpoint: Option<JanitorSweepCheckpoint>,
        sweep_checkpoint_writes: u64,
    }

    /// Fencing token the fake metadata hands out for `object_id`.
    fn fake_token(object_id: u64) -> i64 {
        i64::try_from(object_id).unwrap() + 1000
    }

    /// Every canonical key the CLI must delete for `object_id`: legacy plus fragments.
    fn canonical_keys(object_id: u64) -> Vec<String> {
        std::iter::once(studiofs_data::object::format_object_key(
            "test/objects/",
            object_id,
        ))
        .chain(studiofs_data::object::format_object_fragment_keys(
            "test/objects/",
            object_id,
        ))
        .collect()
    }

    impl FakeJanitorMetadata {
        fn eligible() -> Self {
            Self {
                lock_acquired: true,
                default_eligibility: Some(JanitorEligibility::Eligible {
                    pending_deletion: None,
                }),
                ..Self::default()
            }
        }
    }

    impl JanitorMetadataSource for FakeJanitorMetadata {
        fn try_acquire_global_janitor_lock(&mut self) -> anyhow::Result<bool> {
            Ok(self.lock_acquired)
        }

        fn retire_abandoned_uploads(&mut self, _dry_run: bool) -> anyhow::Result<u64> {
            Ok(0)
        }

        fn validate_protection(&mut self) -> anyhow::Result<()> {
            self.validation_reads += 1;
            if let Some(error) = self.validation_error {
                anyhow::bail!(error);
            }
            Ok(())
        }

        fn check_eligibility(
            &mut self,
            object_ids: &[u64],
            _eligible_before: i64,
        ) -> anyhow::Result<JanitorProtection> {
            self.eligibility_reads.push(object_ids.to_vec());
            if let Some(error) = self.eligibility_error {
                anyhow::bail!(error);
            }
            if let Some(runtime) = &self.nested_runtime {
                runtime.block_on(async {});
            }
            Ok(object_ids
                .iter()
                .filter_map(|id| {
                    let eligibility = if self.gc_candidate_retries.contains(id) {
                        Some(JanitorEligibility::Deferred)
                    } else {
                        self.outcomes
                            .get(id)
                            .or(self.default_eligibility.as_ref())
                            .copied()
                    };
                    eligibility.map(|eligibility| (*id, eligibility))
                })
                .collect())
        }

        fn gc_candidate_page(
            &mut self,
            after: Option<(i64, u64)>,
            limit: usize,
            eligible_before: i64,
            backfill: bool,
        ) -> anyhow::Result<Vec<(u64, i64)>> {
            self.gc_candidate_reads
                .push((after.map(|(_, id)| id), limit));
            self.gc_candidate_backfills += u64::from(backfill);
            let after_secs = after.map(|(micros, _)| micros.div_euclid(1_000_000));
            let after_id = after.map(|(_, id)| id);
            let mut candidates = self
                .gc_candidates
                .iter()
                .copied()
                .filter(|(id, eligible_at)| {
                    *eligible_at <= eligible_before
                        && after_secs.is_none_or(|after_secs| {
                            *eligible_at > after_secs
                                || (*eligible_at == after_secs && Some(*id) > after_id)
                        })
                })
                .collect::<Vec<_>>();
            candidates.sort_unstable_by_key(|(id, eligible_at)| (*eligible_at, *id));
            Ok(candidates
                .into_iter()
                .take(limit)
                .map(|(id, eligible_at)| (id, eligible_at.saturating_mul(1_000_000)))
                .collect())
        }

        fn claim_deletions(
            &mut self,
            object_ids: &[u64],
        ) -> anyhow::Result<std::collections::HashMap<u64, i64>> {
            self.claim_batches.push(object_ids.to_vec());
            self.claims.extend_from_slice(object_ids);
            if let Some(error) = self.claim_error {
                anyhow::bail!(error);
            }
            Ok(object_ids
                .iter()
                .filter(|id| !self.claim_protected.contains(id))
                .map(|id| (*id, fake_token(*id)))
                .collect())
        }

        fn settle_deletions(
            &mut self,
            settlements: &[JanitorDeletionSettlement],
        ) -> anyhow::Result<std::collections::HashSet<u64>> {
            if let Some(error) = self.settle_error {
                anyhow::bail!(error);
            }
            let mut finished = std::collections::HashSet::new();
            for settlement in settlements {
                let (object_id, token, outcome, defer) = match *settlement {
                    JanitorDeletionSettlement::Finished {
                        object_id,
                        fencing_token,
                        outcome,
                    } => (object_id, Some(fencing_token), outcome, true),
                    // The ledger records a released claim as retryable.
                    JanitorDeletionSettlement::Released {
                        object_id,
                        fencing_token,
                    } => (
                        object_id,
                        Some(fencing_token),
                        UploadedObjectDeletionOutcome::Retryable,
                        false,
                    ),
                    JanitorDeletionSettlement::Deferred { object_id } => (
                        object_id,
                        None,
                        UploadedObjectDeletionOutcome::Retryable,
                        true,
                    ),
                };
                let confirmed = token.is_some() && self.finish_error.is_none();
                if let Some(token) = token {
                    self.finishes.push((object_id, token, outcome));
                }
                if confirmed {
                    finished.insert(object_id);
                }
                if confirmed && defer && outcome == UploadedObjectDeletionOutcome::Deleted {
                    self.gc_candidate_acks.push(object_id);
                } else if defer {
                    self.gc_candidate_retries.push(object_id);
                }
            }
            Ok(finished)
        }

        fn prune_deletion_fences(&mut self) -> anyhow::Result<u64> {
            Ok(0)
        }

        fn load_sweep_checkpoint(
            &mut self,
            _scope: JanitorSweepScope<'_>,
            persist_initial: bool,
        ) -> anyhow::Result<JanitorSweepCheckpoint> {
            let checkpoint = self
                .sweep_checkpoint
                .clone()
                .unwrap_or(JanitorSweepCheckpoint {
                    after_key: None,
                    pending_object_id: None,
                    pending_key: None,
                });
            if persist_initial && self.sweep_checkpoint.is_none() {
                self.sweep_checkpoint = Some(checkpoint.clone());
                self.sweep_checkpoint_writes += 1;
            }
            Ok(checkpoint)
        }

        fn save_sweep_checkpoint(
            &mut self,
            _scope: JanitorSweepScope<'_>,
            checkpoint: &JanitorSweepCheckpoint,
        ) -> anyhow::Result<()> {
            self.sweep_checkpoint = Some(checkpoint.clone());
            self.sweep_checkpoint_writes += 1;
            Ok(())
        }

        fn release_global_janitor_lock(&mut self) -> anyhow::Result<()> {
            self.releases += 1;
            Ok(())
        }
    }

    fn sweep_scope() -> JanitorSweepScope<'static> {
        JanitorSweepScope {
            volume_uuid: "volume",
            endpoint: "endpoint",
            bucket: "bucket",
            data_prefix: "test/objects/",
            listing_strategy: "start_after",
        }
    }

    fn sweep_checkpoint() -> JanitorSweepCheckpoint {
        JanitorSweepCheckpoint {
            after_key: None,
            pending_object_id: None,
            pending_key: None,
        }
    }

    #[test]
    fn janitor_restart_with_single_entry_budget_drains_fragments_and_wraps() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let mut keys = canonical_keys(42);
        keys.extend(canonical_keys(43));
        keys.sort();
        let store = FakeJanitorStore {
            entries: keys
                .into_iter()
                .map(|key| JanitorEntry {
                    key,
                    is_file: true,
                    last_modified: None,
                })
                .collect(),
            ..Default::default()
        };
        let mut metadata = FakeJanitorMetadata::eligible();
        let mut completed = false;
        for _ in 0..10 {
            // Recreate the in-memory state from the durable row on each invocation.
            let checkpoint = metadata
                .sweep_checkpoint
                .clone()
                .unwrap_or_else(sweep_checkpoint);
            let stats = rt
                .block_on(run_one_cycle_resumable(
                    JanitorCycleContext {
                        store: &store,
                        prefix: "test/objects/",
                        dry_run: false,
                        skip_newer_than_secs: 0,
                        budget: RunBudget {
                            max_deletes: 100,
                            max_scan_entries: Some(1),
                            max_runtime: None,
                            cancel: CancellationToken::new(),
                            progress: None,
                        },
                        metadata: &mut metadata,
                    },
                    checkpoint,
                    &sweep_scope(),
                    true,
                ))
                .unwrap();
            assert!(stats.initial_listing_entries <= 1);
            if stats.scan_complete {
                completed = true;
                break;
            }
        }
        assert!(completed);
        assert_eq!(metadata.claims, vec![42, 43]);
        assert_eq!(metadata.sweep_checkpoint, Some(sweep_checkpoint()));
    }

    #[test]
    fn janitor_stop_after_completed_batch_keeps_its_progress() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let batch = MAX_JANITOR_ELIGIBILITY_BATCH as u64;
        let mut keys: Vec<String> = (1..=batch + 6).flat_map(canonical_keys).collect();
        keys.sort();
        let store = FakeJanitorStore {
            entries: keys
                .into_iter()
                .map(|key| JanitorEntry {
                    key,
                    is_file: true,
                    last_modified: None,
                })
                .collect(),
            ..Default::default()
        };
        let mut metadata = FakeJanitorMetadata::eligible();
        // The first batch completes; the cap then stops the trailing batch midway.
        let stats = rt
            .block_on(run_one_cycle_resumable(
                JanitorCycleContext {
                    store: &store,
                    prefix: "test/objects/",
                    dry_run: false,
                    skip_newer_than_secs: 0,
                    budget: RunBudget::deletes(batch + 1),
                    metadata: &mut metadata,
                },
                sweep_checkpoint(),
                &sweep_scope(),
                true,
            ))
            .unwrap();
        assert_eq!(stats.outcome, pipeline::CycleOutcome::DeleteCapReached);
        assert!(!stats.scan_complete);
        let saved = metadata.sweep_checkpoint.clone().unwrap();
        assert_ne!(
            saved,
            sweep_checkpoint(),
            "completed batch progress was discarded"
        );
        assert_eq!(saved.pending_object_id, Some(batch + 1));
    }

    #[test]
    fn cancellation_during_list_wait_keeps_completed_batch_progress() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let cancellation = CancellationToken::new();
        let batch = MAX_JANITOR_ELIGIBILITY_BATCH as u64;
        let mut keys: Vec<String> = (1..=batch + 1).flat_map(canonical_keys).collect();
        keys.sort();
        let store = FakeJanitorStore {
            entries: keys
                .into_iter()
                .map(|key| JanitorEntry {
                    key,
                    is_file: true,
                    last_modified: None,
                })
                .collect(),
            hang_list: true,
            cancel_on_list_hang: Some(cancellation.clone()),
            ..Default::default()
        };
        let mut metadata = FakeJanitorMetadata::eligible();
        // The first batch completes; the cancel then lands while the next page stalls.
        let stats = rt
            .block_on(run_one_cycle_resumable(
                JanitorCycleContext {
                    store: &store,
                    prefix: "test/objects/",
                    dry_run: false,
                    skip_newer_than_secs: 0,
                    budget: RunBudget {
                        cancel: cancellation,
                        ..RunBudget::deletes(batch + 36)
                    },
                    metadata: &mut metadata,
                },
                sweep_checkpoint(),
                &sweep_scope(),
                true,
            ))
            .unwrap();
        assert_eq!(stats.outcome, CycleOutcome::Cancelled);
        assert!(!stats.scan_complete);
        assert_eq!(metadata.claims, (1..=batch).collect::<Vec<_>>());
        let saved = metadata
            .sweep_checkpoint
            .clone()
            .expect("completed batch progress was not checkpointed");
        assert_eq!(saved.pending_object_id, Some(batch + 1));
        assert_eq!(stats.scan_position, saved.after_key.unwrap());
    }

    #[test]
    fn cancellation_drains_admitted_delete_before_unlock_and_replays_checkpoint() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let cancellation = CancellationToken::new();
        let mut entries = [42, 43]
            .into_iter()
            .map(|id| JanitorEntry {
                key: canonical_keys(id)[0].clone(),
                is_file: true,
                last_modified: Some(SystemTime::now() - Duration::from_secs(3600)),
            })
            .collect::<Vec<_>>();
        entries.sort_by(|a, b| a.key.cmp(&b.key));
        let store = FakeJanitorStore {
            entries: entries.clone(),
            cancel_on_delete: Some(cancellation.clone()),
            ..Default::default()
        };
        let mut metadata = FakeJanitorMetadata::eligible();
        assert!(metadata.try_acquire_global_janitor_lock().unwrap());
        let stats = with_acquired_global_janitor_lock(&mut metadata, |metadata| {
            rt.block_on(run_one_cycle_resumable(
                JanitorCycleContext {
                    store: &store,
                    prefix: "test/objects/",
                    dry_run: false,
                    skip_newer_than_secs: 0,
                    budget: RunBudget {
                        max_deletes: 10,
                        max_scan_entries: None,
                        max_runtime: None,
                        cancel: cancellation.clone(),
                        progress: None,
                    },
                    metadata,
                },
                sweep_checkpoint(),
                &sweep_scope(),
                true,
            ))
        })
        .unwrap();

        assert_eq!(stats.outcome, CycleOutcome::Cancelled);
        // The admitted batch drains after cancellation; both claimed objects finish.
        assert_eq!(metadata.claim_batches, [vec![42, 43]]);
        assert_eq!(
            metadata.finishes,
            [
                (42, fake_token(42), UploadedObjectDeletionOutcome::Deleted),
                (43, fake_token(43), UploadedObjectDeletionOutcome::Deleted),
            ]
        );
        assert_eq!(metadata.releases, 1);
        let checkpoint = metadata.sweep_checkpoint.clone().unwrap();
        assert_eq!(checkpoint, sweep_checkpoint());

        let resumed = FakeJanitorStore {
            entries,
            ..Default::default()
        };
        let stats = rt
            .block_on(run_one_cycle_resumable(
                JanitorCycleContext {
                    store: &resumed,
                    prefix: "test/objects/",
                    dry_run: false,
                    skip_newer_than_secs: 0,
                    budget: RunBudget::deletes(10),
                    metadata: &mut metadata,
                },
                checkpoint,
                &sweep_scope(),
                true,
            ))
            .unwrap();
        assert_eq!(stats.deleted, 2);
        assert_eq!(metadata.claims, vec![42, 43, 42, 43]);
    }

    #[test]
    fn janitor_resumed_object_refreshes_age_and_dry_run_preserves_checkpoint() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        // A pending-deletion timestamp must not bypass the refreshed age of a resumed object.
        for (young, missing, pending_deletion) in [
            (true, false, None),
            (false, true, None),
            (true, false, Some(0)),
            (false, true, Some(0)),
        ] {
            let mut keys = canonical_keys(42);
            keys.sort();
            let checkpoint = JanitorSweepCheckpoint {
                after_key: Some(keys[0].clone()),
                pending_object_id: Some(42),
                pending_key: Some(keys[0].clone()),
            };
            let store = FakeJanitorStore {
                entries: keys
                    .into_iter()
                    .map(|key| JanitorEntry {
                        key,
                        is_file: true,
                        last_modified: Some(SystemTime::now() - Duration::from_secs(3600)),
                    })
                    .collect(),
                head_young: young,
                head_missing: missing,
                ..Default::default()
            };
            let mut metadata = FakeJanitorMetadata {
                sweep_checkpoint: Some(checkpoint.clone()),
                default_eligibility: Some(JanitorEligibility::Eligible { pending_deletion }),
                ..FakeJanitorMetadata::eligible()
            };
            let stats = rt
                .block_on(run_one_cycle_resumable(
                    JanitorCycleContext {
                        store: &store,
                        prefix: "test/objects/",
                        dry_run: true,
                        skip_newer_than_secs: 60,
                        budget: RunBudget::deletes(100),
                        metadata: &mut metadata,
                    },
                    checkpoint.clone(),
                    &sweep_scope(),
                    false,
                ))
                .unwrap();
            assert_eq!(stats.deleted, 0);
            assert!(metadata.claims.is_empty());
            assert_eq!(metadata.sweep_checkpoint, Some(checkpoint));
            assert_eq!(metadata.sweep_checkpoint_writes, 0);
            assert!(store.head_requests.load(Ordering::Relaxed) > 0);
            assert_eq!(stats.skipped_young + stats.skipped_unknown_age, 1);
        }
    }

    #[test]
    fn janitor_capped_eof_batch_replays_unprocessed_candidates() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let mut keys = canonical_keys(42);
        keys.extend(canonical_keys(43));
        keys.sort();
        let store = FakeJanitorStore {
            entries: keys
                .into_iter()
                .map(|key| JanitorEntry {
                    key,
                    is_file: true,
                    last_modified: None,
                })
                .collect(),
            ..Default::default()
        };
        let mut metadata = FakeJanitorMetadata::eligible();
        let checkpoint = sweep_checkpoint();
        let stats = rt
            .block_on(run_one_cycle_resumable(
                JanitorCycleContext {
                    store: &store,
                    prefix: "test/objects/",
                    dry_run: false,
                    skip_newer_than_secs: 0,
                    budget: RunBudget::deletes(1),
                    metadata: &mut metadata,
                },
                checkpoint.clone(),
                &sweep_scope(),
                true,
            ))
            .unwrap();
        assert_eq!(stats.deleted, 1);
        assert!(!stats.scan_complete);
        assert_eq!(metadata.sweep_checkpoint, Some(checkpoint));
    }

    #[test]
    fn janitor_metadata_faults_release_lock_before_any_object_store_request() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        for error in [
            "unsafe_to_delete: identity mismatch",
            "unsafe_to_delete: snapshot bootstrap incomplete",
            "backend_unavailable: PostgreSQL timeout",
        ] {
            let mut metadata = FakeJanitorMetadata {
                validation_error: Some(error),
                ..FakeJanitorMetadata::eligible()
            };
            let store = FakeJanitorStore {
                entries: studiofs_data::object::format_object_fragment_keys("test/objects/", 9)
                    .into_iter()
                    .map(|key| JanitorEntry {
                        key,
                        is_file: true,
                        last_modified: None,
                    })
                    .collect(),
                ..FakeJanitorStore::default()
            };
            assert!(
                metadata.try_acquire_global_janitor_lock().unwrap(),
                "{error}"
            );
            let result = with_acquired_global_janitor_lock(&mut metadata, |metadata| {
                metadata.validate_protection()?;
                rt.block_on(run_one_cycle(JanitorCycleContext {
                    store: &store,
                    prefix: "test/objects/",
                    dry_run: false,
                    skip_newer_than_secs: 0,
                    budget: RunBudget::deletes(1),
                    metadata,
                }))
            });
            assert!(result.is_err(), "{error}");
            assert_eq!(store.list_requests.load(Ordering::Relaxed), 0, "{error}");
            assert_eq!(store.head_requests.load(Ordering::Relaxed), 0, "{error}");
            assert!(store.deleted.lock().unwrap().is_empty(), "{error}");
            assert_eq!(metadata.releases, 1, "{error}");
            assert_eq!(metadata.validation_reads, 1, "{error}");
            assert!(metadata.eligibility_reads.is_empty(), "{error}");
        }
    }

    #[test]
    fn janitor_healthy_metadata_progresses_and_dry_run_never_writes_or_deletes() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let entries = studiofs_data::object::format_object_fragment_keys("test/objects/", 42)
            .into_iter()
            .map(|key| JanitorEntry {
                key,
                is_file: true,
                last_modified: None,
            })
            .collect();
        let store = FakeJanitorStore {
            entries,
            ..FakeJanitorStore::default()
        };
        let mut metadata = FakeJanitorMetadata::eligible();
        assert!(metadata.try_acquire_global_janitor_lock().unwrap());
        let stats = with_acquired_global_janitor_lock(&mut metadata, |metadata| {
            metadata.validate_protection()?;
            rt.block_on(run_one_cycle(JanitorCycleContext {
                store: &store,
                prefix: "test/objects/",
                dry_run: false,
                skip_newer_than_secs: 0,
                budget: RunBudget::deletes(1),
                metadata,
            }))
        })
        .unwrap();
        assert_eq!(stats.deleted, 1);
        assert_eq!(store.list_requests.load(Ordering::Relaxed), 1);
        assert!(!store.deleted.lock().unwrap().is_empty());
        assert_eq!(metadata.releases, 1);
        assert_eq!(metadata.validation_reads, 1);
        assert_eq!(metadata.eligibility_reads.len(), 1);

        let dry_run_store = FakeJanitorStore {
            entries: store.entries.clone(),
            ..FakeJanitorStore::default()
        };
        let mut dry_run_metadata = FakeJanitorMetadata::eligible();
        assert!(dry_run_metadata.try_acquire_global_janitor_lock().unwrap());
        let stats = with_acquired_global_janitor_lock(&mut dry_run_metadata, |metadata| {
            metadata.validate_protection()?;
            rt.block_on(run_one_cycle(JanitorCycleContext {
                store: &dry_run_store,
                prefix: "test/objects/",
                dry_run: true,
                skip_newer_than_secs: 0,
                budget: RunBudget::deletes(1),
                metadata,
            }))
        })
        .unwrap();
        assert_eq!(stats.deleted, 1);
        assert_eq!(dry_run_store.list_requests.load(Ordering::Relaxed), 1);
        assert_eq!(dry_run_store.head_requests.load(Ordering::Relaxed), 1);
        assert!(dry_run_store.deleted.lock().unwrap().is_empty());
        assert_eq!(dry_run_metadata.releases, 1);
        assert_eq!(dry_run_metadata.validation_reads, 1);
        assert_eq!(dry_run_metadata.eligibility_reads.len(), 1);
    }

    fn fake_cycle_context<'a>(
        store: &'a FakeJanitorStore,
        metadata: &'a mut FakeJanitorMetadata,
    ) -> JanitorCycleContext<'a, FakeJanitorStore> {
        JanitorCycleContext {
            store,
            prefix: "test/objects/",
            dry_run: false,
            skip_newer_than_secs: 60,
            budget: RunBudget::deletes(1),
            metadata,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fake_store_deletes_only_discovered_unprotected_objects() {
        let keys_for = |object_id| {
            studiofs_data::object::format_object_fragment_keys("test/objects/", object_id)
                .into_iter()
                .map(|key| studiofs_data::janitor::JanitorEntry {
                    key,
                    is_file: true,
                    last_modified: None,
                })
                .collect::<Vec<_>>()
        };
        let mut entries = keys_for(1);
        entries.extend(keys_for(2));
        entries.extend(keys_for(3));
        let store = FakeJanitorStore {
            entries,
            deleted: Mutex::new(Vec::new()),
            ..FakeJanitorStore::default()
        };
        let mut metadata = FakeJanitorMetadata {
            outcomes: HashMap::from([
                (1, JanitorEligibility::Protected),
                (2, JanitorEligibility::Protected),
            ]),
            ..FakeJanitorMetadata::eligible()
        };
        let stats = run_one_cycle(JanitorCycleContext {
            store: &store,
            prefix: "test/objects/",
            dry_run: false,
            skip_newer_than_secs: 60,
            budget: RunBudget::deletes(1),
            metadata: &mut metadata,
        })
        .await
        .unwrap();

        assert_eq!(stats.referenced_files, 2);
        assert_eq!(stats.orphan_candidates, 1);
        assert_eq!(stats.deleted, 1);
        assert_eq!(*store.deleted.lock().unwrap(), canonical_keys(3));
        assert_eq!(metadata.claims, [3]);
        assert_eq!(
            metadata.finishes,
            [(3, fake_token(3), UploadedObjectDeletionOutcome::Deleted)]
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn claim_protection_and_claim_failure_prevent_every_delete() {
        let entries: Vec<_> = canonical_keys(1)
            .into_iter()
            .map(|key| JanitorEntry {
                key,
                is_file: true,
                last_modified: None,
            })
            .collect();
        let store = FakeJanitorStore {
            entries: entries.clone(),
            ..FakeJanitorStore::default()
        };
        let mut metadata = FakeJanitorMetadata {
            claim_protected: vec![1],
            ..FakeJanitorMetadata::eligible()
        };
        let stats = run_one_cycle(fake_cycle_context(&store, &mut metadata))
            .await
            .unwrap();
        assert_eq!(
            (stats.claims, stats.claim_protected, stats.deleted),
            (1, 1, 0)
        );
        assert!(store.deleted.lock().unwrap().is_empty());
        assert!(metadata.finishes.is_empty());

        let store = FakeJanitorStore {
            entries,
            ..FakeJanitorStore::default()
        };
        let mut metadata = FakeJanitorMetadata {
            claim_error: Some("backend_unavailable: claim timed out"),
            ..FakeJanitorMetadata::eligible()
        };
        assert!(
            run_one_cycle(fake_cycle_context(&store, &mut metadata))
                .await
                .is_err()
        );
        assert!(store.deleted.lock().unwrap().is_empty());
        assert!(metadata.finishes.is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unconfirmed_finish_and_failed_delete_are_not_reported_as_deleted() {
        let entries = fragment_entries(u64::from(pipeline::OVERLOAD_TRIP_OBJECTS + 1));
        // Repeated PG finish failures after successful S3 deletes must not trip the S3 breaker.
        let store = FakeJanitorStore {
            entries: entries.clone(),
            ..FakeJanitorStore::default()
        };
        let mut metadata = FakeJanitorMetadata {
            finish_error: Some("stale_claim: deletion claim is no longer current"),
            ..FakeJanitorMetadata::eligible()
        };
        let stats = run_one_cycle(fake_cycle_context(&store, &mut metadata))
            .await
            .unwrap();
        assert_eq!(
            (stats.deleted, stats.delete_errors, stats.claim_finishes),
            (0, u64::from(pipeline::OVERLOAD_TRIP_OBJECTS + 1), 0)
        );
        assert_eq!(stats.outcome, CycleOutcome::Complete);
        assert_eq!(stats.cycle_outcome(), CycleOutcome::TransientErrors);
        assert_eq!(store.deleted.lock().unwrap().len(), entries.len() * 2);
        assert_eq!(
            metadata.gc_candidate_retries.len(),
            u64::from(pipeline::OVERLOAD_TRIP_OBJECTS + 1) as usize
        );

        // A failed or hung S3 delete records a retryable outcome under the same claim.
        for (fail_delete, hang_delete) in [(true, false), (false, true)] {
            let store = FakeJanitorStore {
                entries: canonical_keys(2)
                    .into_iter()
                    .map(|key| JanitorEntry {
                        key,
                        is_file: true,
                        last_modified: None,
                    })
                    .collect(),
                fail_delete,
                hang_delete,
                ..FakeJanitorStore::default()
            };
            let mut metadata = FakeJanitorMetadata::eligible();
            let stats = run_one_cycle(fake_cycle_context(&store, &mut metadata))
                .await
                .unwrap();
            assert_eq!((stats.deleted, stats.delete_errors), (0, 1));
            assert_eq!(
                metadata.finishes,
                [(2, fake_token(2), UploadedObjectDeletionOutcome::Retryable)]
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn listing_timestamps_decide_object_age_conservatively_without_head() {
        let ago = |secs| Some(SystemTime::now() - Duration::from_secs(secs));
        let ahead = Some(SystemTime::now() + Duration::from_secs(300));
        let entry = |key: String, last_modified| JanitorEntry {
            key,
            is_file: true,
            last_modified,
        };
        let legacy = |id| studiofs_data::object::format_object_key("test/objects/", id);
        let fragment =
            |id| studiofs_data::object::format_object_fragment_keys("test/objects/", id)[0].clone();
        // Entries follow S3's lexicographic listing order.
        let entries = vec![
            // Old legacy key plus a young fragment: the newest key decides, so it is young.
            entry(legacy(1), ago(3600)),
            entry(fragment(1), ago(30)),
            // A duplicated listing of one key is one object, claimed once.
            entry(legacy(2), ago(3600)),
            entry(legacy(2), ago(3600)),
            entry(fragment(2), ago(3600)),
            // Clock skew: a future-dated key makes the whole object's age unknown.
            entry(legacy(3), ago(3600)),
            entry(fragment(3), ahead),
            // Only the key listed without a timestamp is HEADed.
            entry(legacy(4), ago(3600)),
            entry(fragment(4), None),
            // Malformed paths are never parsed into an object.
            entry(format!("{}x", legacy(6)), ago(3600)),
            // An old pending-deletion mark does not override a young listed key.
            entry(legacy(7), ago(30)),
            entry("test/objects/zzzz/not-an-object".to_owned(), ago(3600)),
        ];
        let store = FakeJanitorStore {
            entries,
            ..FakeJanitorStore::default()
        };
        let pending_long_ago = i64::try_from(
            (SystemTime::now() - Duration::from_secs(3600))
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs(),
        )
        .unwrap();
        let mut metadata = FakeJanitorMetadata {
            outcomes: HashMap::from([(
                7,
                JanitorEligibility::Eligible {
                    pending_deletion: Some(pending_long_ago),
                },
            )]),
            ..FakeJanitorMetadata::eligible()
        };
        let mut ctx = fake_cycle_context(&store, &mut metadata);
        ctx.budget.max_deletes = u64::MAX;
        let stats = run_one_cycle(ctx).await.unwrap();

        assert_eq!(stats.skipped_non_canonical, 2);
        assert_eq!(stats.orphan_candidates, 5);
        assert_eq!(stats.skipped_young, 2);
        assert_eq!(stats.skipped_unknown_age, 1);
        assert_eq!(stats.head_requests, 1);
        assert_eq!(store.head_requests.load(Ordering::Relaxed), 1);
        assert_eq!(metadata.claims, vec![2, 4]);
        assert_eq!(stats.deleted, 2);
        let expected: Vec<String> = canonical_keys(2)
            .into_iter()
            .chain(canonical_keys(4))
            .collect();
        assert_eq!(*store.deleted.lock().unwrap(), expected);

        // A key listed out of order fails the cycle before its object is judged.
        let store = FakeJanitorStore {
            entries: vec![
                entry(legacy(8), ago(3600)),
                entry(legacy(9), ago(3600)),
                entry(fragment(8), ago(30)),
            ],
            ..FakeJanitorStore::default()
        };
        let mut metadata = FakeJanitorMetadata::eligible();
        let mut ctx = fake_cycle_context(&store, &mut metadata);
        ctx.budget.max_deletes = u64::MAX;
        let error = run_one_cycle(ctx).await.unwrap_err();
        assert!(
            format!("{error:#}").contains("not in lexicographic order after 3 entries"),
            "{error:#}"
        );
        assert!(metadata.claims.is_empty());
        assert!(store.deleted.lock().unwrap().is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn legacy_keys_are_cleaned_and_non_canonical_keys_are_never_touched() {
        let store = FakeJanitorStore {
            entries: [
                studiofs_data::object::format_object_key("test/objects/", 5),
                "test/objects/0007/0000000000000007/extra".to_string(),
                "test/objects/unrelated/0000000000000006".to_string(),
            ]
            .into_iter()
            .map(|key| JanitorEntry {
                key,
                is_file: true,
                last_modified: None,
            })
            .collect(),
            ..FakeJanitorStore::default()
        };
        let mut metadata = FakeJanitorMetadata::eligible();
        let stats = run_one_cycle(fake_cycle_context(&store, &mut metadata))
            .await
            .unwrap();
        assert_eq!(stats.skipped_non_canonical, 2);
        assert_eq!(metadata.eligibility_reads, [vec![5]]);
        assert_eq!(*store.deleted.lock().unwrap(), canonical_keys(5));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unknown_missing_or_failed_eligibility_aborts_batch_before_any_deletes() {
        for failure in ["unknown", "missing", "error"] {
            let entries = [1, 2]
                .into_iter()
                .flat_map(|id| {
                    studiofs_data::object::format_object_fragment_keys("test/objects/", id)
                })
                .map(|key| JanitorEntry {
                    key,
                    is_file: true,
                    last_modified: None,
                })
                .collect();
            let store = FakeJanitorStore {
                entries,
                ..FakeJanitorStore::default()
            };
            let eligible = JanitorEligibility::Eligible {
                pending_deletion: None,
            };
            let mut metadata = match failure {
                "unknown" => FakeJanitorMetadata {
                    outcomes: HashMap::from([(1, eligible), (2, JanitorEligibility::Unknown)]),
                    ..FakeJanitorMetadata::eligible()
                },
                "missing" => FakeJanitorMetadata {
                    outcomes: HashMap::from([(1, eligible)]),
                    default_eligibility: None,
                    ..FakeJanitorMetadata::eligible()
                },
                _ => FakeJanitorMetadata {
                    eligibility_error: Some("metadata query failed"),
                    ..FakeJanitorMetadata::eligible()
                },
            };

            assert!(
                run_one_cycle(fake_cycle_context(&store, &mut metadata))
                    .await
                    .is_err()
            );
            assert_eq!(metadata.eligibility_reads, [vec![1, 2]], "{failure}");
            assert_eq!(store.head_requests.load(Ordering::Relaxed), 0, "{failure}");
            assert!(store.deleted.lock().unwrap().is_empty(), "{failure}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn eligibility_requests_are_split_into_bounded_batches() {
        let batch = MAX_JANITOR_ELIGIBILITY_BATCH;
        let entries = (1..=2 * batch as u64 + 1)
            .flat_map(|id| studiofs_data::object::format_object_fragment_keys("test/objects/", id))
            .map(|key| JanitorEntry {
                key,
                is_file: true,
                last_modified: None,
            })
            .collect();
        let store = FakeJanitorStore {
            entries,
            ..FakeJanitorStore::default()
        };
        let mut metadata = FakeJanitorMetadata::eligible();
        let stats = run_one_cycle(JanitorCycleContext {
            store: &store,
            prefix: "test/objects/",
            dry_run: true,
            skip_newer_than_secs: 0,
            budget: RunBudget::deletes(u64::MAX),
            metadata: &mut metadata,
        })
        .await
        .unwrap();

        assert_eq!(
            metadata
                .eligibility_reads
                .iter()
                .map(Vec::len)
                .collect::<Vec<_>>(),
            [batch, batch, 1]
        );
        assert!(
            metadata
                .eligibility_reads
                .iter()
                .all(|batch| batch.len() <= MAX_JANITOR_ELIGIBILITY_BATCH)
        );
        assert_eq!(stats.orphan_candidates, 2 * batch as u64 + 1);
    }

    #[test]
    fn metadata_owned_runtime_works_inside_the_cli_runtime() {
        let entries = studiofs_data::object::format_object_fragment_keys("test/objects/", 1)
            .into_iter()
            .map(|key| JanitorEntry {
                key,
                is_file: true,
                last_modified: None,
            })
            .collect();
        let store = FakeJanitorStore {
            entries,
            ..FakeJanitorStore::default()
        };
        let metadata_runtime = std::sync::Arc::new(tokio::runtime::Runtime::new().unwrap());
        let mut metadata = FakeJanitorMetadata {
            nested_runtime: Some(std::sync::Arc::clone(&metadata_runtime)),
            ..FakeJanitorMetadata::eligible()
        };
        let cli_runtime = tokio::runtime::Runtime::new().unwrap();
        let stats = cli_runtime
            .block_on(run_one_cycle(fake_cycle_context(&store, &mut metadata)))
            .unwrap();

        assert_eq!(stats.orphan_candidates, 1);
        assert_eq!(metadata.eligibility_reads.len(), 1);
        drop(cli_runtime);
        drop(metadata);
        drop(metadata_runtime);
    }

    /// Every fragment key of objects `1..=count`, in listing order.
    fn fragment_entries(count: u64) -> Vec<JanitorEntry> {
        (1..=count)
            .flat_map(|id| studiofs_data::object::format_object_fragment_keys("test/objects/", id))
            .map(|key| JanitorEntry {
                key,
                is_file: true,
                last_modified: None,
            })
            .collect()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failing_or_stalled_listing_page_stops_cycle_after_completed_batches() {
        let batch = MAX_JANITOR_ELIGIBILITY_BATCH as u64;
        let failing = FakeJanitorStore {
            entries: fragment_entries(batch + 6),
            // Fail inside the second batch, after the first batch's entries.
            fail_list_after: Some(
                (MAX_JANITOR_ELIGIBILITY_BATCH + 3) * studiofs_data::object::CLOUD_FRAGMENT_COUNT,
            ),
            ..FakeJanitorStore::default()
        };
        let stalled = FakeJanitorStore {
            entries: fragment_entries(batch + 6),
            hang_list: true,
            ..FakeJanitorStore::default()
        };
        for store in [failing, stalled] {
            let mut metadata = FakeJanitorMetadata::eligible();
            let mut ctx = fake_cycle_context(&store, &mut metadata);
            ctx.budget.max_deletes = u64::MAX;
            let error = run_one_cycle(ctx).await.unwrap_err();
            assert!(
                format!("{error:#}").contains("failed to list janitor objects"),
                "{error:#}"
            );
            // The batch completed before the failing page stays deleted and finished;
            // the partially buffered batch is never acted on.
            let finished: Vec<u64> = metadata.finishes.iter().map(|(id, ..)| *id).collect();
            assert_eq!(finished, (1..=batch).collect::<Vec<_>>());
            assert_eq!(metadata.eligibility_reads.len(), 1);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn listing_failure_keeps_the_checkpoint_of_completed_batches() {
        let batch = MAX_JANITOR_ELIGIBILITY_BATCH as u64;
        let store = FakeJanitorStore {
            entries: fragment_entries(batch + 6),
            fail_list_after: Some(
                (MAX_JANITOR_ELIGIBILITY_BATCH + 3) * studiofs_data::object::CLOUD_FRAGMENT_COUNT,
            ),
            ..FakeJanitorStore::default()
        };
        let mut metadata = FakeJanitorMetadata::eligible();
        let mut ctx = fake_cycle_context(&store, &mut metadata);
        ctx.budget.max_deletes = u64::MAX;
        run_one_cycle_resumable(ctx, sweep_checkpoint(), &sweep_scope(), true)
            .await
            .unwrap_err();
        // The failed cycle still resumes behind the batch it finished, not at the start.
        let saved = metadata.sweep_checkpoint.expect("checkpoint saved");
        assert_eq!(saved.pending_object_id, Some(batch + 1));
        assert!(saved.after_key.is_some());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn janitor_drains_ten_thousand_gc_candidates_in_bounded_pages_before_listing() {
        let now = i64::try_from(
            SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs(),
        )
        .unwrap();
        let mut metadata = FakeJanitorMetadata {
            gc_candidates: (1..=10_000).map(|id| (id, now - 3600)).collect(),
            ..FakeJanitorMetadata::eligible()
        };
        let store = FakeJanitorStore::default();
        let stats = run_one_cycle(JanitorCycleContext {
            store: &store,
            prefix: "test/objects/",
            dry_run: true,
            skip_newer_than_secs: 0,
            budget: RunBudget::deletes(10_000),
            metadata: &mut metadata,
        })
        .await
        .expect("drain GC candidates");

        assert_eq!(stats.deleted, 10_000);
        assert_eq!(stats.queued_candidates_scanned, 10_000);
        assert_eq!(
            metadata.gc_candidate_reads.len(),
            10_000_usize.div_ceil(MAX_JANITOR_ELIGIBILITY_BATCH)
        );
        assert!(
            metadata
                .gc_candidate_reads
                .iter()
                .all(|(_, limit)| *limit <= MAX_JANITOR_ELIGIBILITY_BATCH)
        );
        assert_eq!(store.list_requests.load(Ordering::Relaxed), 0);
        assert!(store.deleted.lock().unwrap().is_empty());
        assert_eq!(
            metadata.gc_candidate_backfills, 0,
            "dry run must not write the queue"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dry_run_counts_queued_object_once_when_listing_revisits_it() {
        let old = i64::try_from(
            SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs(),
        )
        .unwrap()
            - 3600;
        let store = FakeJanitorStore {
            entries: studiofs_data::object::format_object_fragment_keys("test/objects/", 5)
                .into_iter()
                .map(|key| JanitorEntry {
                    key,
                    is_file: true,
                    last_modified: None,
                })
                .collect(),
            ..FakeJanitorStore::default()
        };
        let mut metadata = FakeJanitorMetadata {
            gc_candidates: vec![(5, old)],
            ..FakeJanitorMetadata::eligible()
        };
        let stats = run_one_cycle(JanitorCycleContext {
            store: &store,
            prefix: "test/objects/",
            dry_run: true,
            skip_newer_than_secs: 0,
            budget: RunBudget::deletes(10),
            metadata: &mut metadata,
        })
        .await
        .expect("dry-run cycle");
        assert_eq!(stats.deleted, 1);
        assert_eq!(stats.orphan_candidates, 1);
        assert_eq!(store.list_requests.load(Ordering::Relaxed), 1);
        assert!(store.deleted.lock().unwrap().is_empty());
        assert!(metadata.claims.is_empty());
        assert!(metadata.gc_candidate_acks.is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn queued_candidate_acknowledges_only_confirmed_deletion_and_keeps_failures() {
        let old = i64::try_from(
            SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs(),
        )
        .unwrap()
            - 3600;
        let store = FakeJanitorStore {
            entries: studiofs_data::object::format_object_fragment_keys("test/objects/", 5)
                .into_iter()
                .map(|key| JanitorEntry {
                    key,
                    is_file: true,
                    last_modified: None,
                })
                .collect(),
            fail_delete: true,
            ..FakeJanitorStore::default()
        };
        let mut metadata = FakeJanitorMetadata {
            gc_candidates: vec![(5, old)],
            ..FakeJanitorMetadata::eligible()
        };
        let stats = run_one_cycle(JanitorCycleContext {
            store: &store,
            prefix: "test/objects/",
            dry_run: false,
            skip_newer_than_secs: 0,
            budget: RunBudget::deletes(2),
            metadata: &mut metadata,
        })
        .await
        .expect("record retryable deletion");
        assert_eq!(stats.delete_errors, 1);
        assert_eq!(stats.skipped_deferred, 1);
        assert_eq!(metadata.claims, vec![5]);
        assert_eq!(metadata.gc_candidate_retries, vec![5]);
        assert!(metadata.gc_candidate_acks.is_empty());

        let store = FakeJanitorStore::default();
        let mut metadata = FakeJanitorMetadata {
            gc_candidates: vec![(6, old)],
            ..FakeJanitorMetadata::eligible()
        };
        let stats = run_one_cycle(JanitorCycleContext {
            store: &store,
            prefix: "test/objects/",
            dry_run: false,
            skip_newer_than_secs: 0,
            budget: RunBudget::deletes(1),
            metadata: &mut metadata,
        })
        .await
        .expect("confirm deletion");
        assert_eq!(stats.deleted, 1);
        assert_eq!(metadata.gc_candidate_acks, vec![6]);
        assert!(metadata.gc_candidate_backfills > 0);
        assert_eq!(store.list_requests.load(Ordering::Relaxed), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn queued_protected_rows_are_deferred_and_a_settle_failure_is_not_fatal() {
        let old = i64::try_from(
            SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs(),
        )
        .unwrap()
            - 3600;
        for settle_error in [None, Some("backend_unavailable: settle timed out")] {
            let store = FakeJanitorStore::default();
            let mut metadata = FakeJanitorMetadata {
                gc_candidates: vec![(7, old), (8, old)],
                outcomes: [(7, JanitorEligibility::Protected)].into_iter().collect(),
                settle_error,
                ..FakeJanitorMetadata::eligible()
            };
            let stats = run_one_cycle(JanitorCycleContext {
                store: &store,
                prefix: "test/objects/",
                dry_run: false,
                skip_newer_than_secs: 0,
                budget: RunBudget::deletes(1),
                metadata: &mut metadata,
            })
            .await
            .expect("a settle failure after the S3 deletes must not abort the cycle");
            assert_eq!(stats.referenced_files, 1);
            assert_eq!(metadata.claims, vec![8]);
            if settle_error.is_none() {
                assert_eq!((stats.deleted, stats.delete_errors), (1, 0));
                assert_eq!(metadata.gc_candidate_acks, vec![8]);
                assert_eq!(metadata.gc_candidate_retries, vec![7]);
            } else {
                // PostgreSQL never confirmed the deletion: the claim expires and is retried.
                assert_eq!((stats.deleted, stats.delete_errors), (0, 1));
                assert!(metadata.finishes.is_empty());
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fake_store_failures_skip_deletion_and_not_found_fragments_are_tolerated() {
        let entries = studiofs_data::object::format_object_fragment_keys("test/objects/", 4)
            .into_iter()
            .map(|key| studiofs_data::janitor::JanitorEntry {
                key,
                is_file: true,
                last_modified: None,
            })
            .collect::<Vec<_>>();
        let listing_failure = FakeJanitorStore {
            fail_list: true,
            ..FakeJanitorStore::default()
        };
        let mut listing_metadata = FakeJanitorMetadata::eligible();
        assert!(
            run_one_cycle(fake_cycle_context(&listing_failure, &mut listing_metadata))
                .await
                .is_err()
        );
        assert!(listing_failure.deleted.lock().unwrap().is_empty());

        let head_failure = FakeJanitorStore {
            entries: entries.clone(),
            fail_head: true,
            ..FakeJanitorStore::default()
        };
        let mut head_metadata = FakeJanitorMetadata::eligible();
        let stats = run_one_cycle(fake_cycle_context(&head_failure, &mut head_metadata))
            .await
            .unwrap();
        assert_eq!(stats.skipped_unknown_age, 1);
        assert_eq!(stats.head_errors, 1);
        assert_eq!(stats.deleted, 0);
        assert!(head_failure.deleted.lock().unwrap().is_empty());

        let delete_failure = FakeJanitorStore {
            entries: entries.clone(),
            fail_delete: true,
            ..FakeJanitorStore::default()
        };
        let mut delete_metadata = FakeJanitorMetadata::eligible();
        let stats = run_one_cycle(fake_cycle_context(&delete_failure, &mut delete_metadata))
            .await
            .unwrap();
        assert_eq!(stats.delete_errors, 1);
        assert_eq!(stats.deleted, 0);

        let missing_fragments = FakeJanitorStore {
            entries,
            missing_delete: true,
            ..FakeJanitorStore::default()
        };
        let mut missing_metadata = FakeJanitorMetadata::eligible();
        let stats = run_one_cycle(fake_cycle_context(
            &missing_fragments,
            &mut missing_metadata,
        ))
        .await
        .unwrap();
        assert_eq!(stats.delete_errors, 0);
        assert_eq!(stats.deleted, 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fake_store_age_and_cap_gates_skip_deletion() {
        let entries_for = |object_ids: &[u64]| {
            object_ids
                .iter()
                .flat_map(|&id| {
                    studiofs_data::object::format_object_fragment_keys("test/objects/", id)
                })
                .map(|key| JanitorEntry {
                    key,
                    is_file: true,
                    last_modified: None,
                })
                .collect::<Vec<_>>()
        };
        // Unknown and young HEAD ages never delete.
        for (store, young, unknown) in [
            (
                FakeJanitorStore {
                    entries: entries_for(&[5]),
                    head_missing: true,
                    ..FakeJanitorStore::default()
                },
                0,
                1,
            ),
            (
                FakeJanitorStore {
                    entries: entries_for(&[5]),
                    head_young: true,
                    ..FakeJanitorStore::default()
                },
                1,
                0,
            ),
        ] {
            let mut metadata = FakeJanitorMetadata::eligible();
            let stats = run_one_cycle(fake_cycle_context(&store, &mut metadata))
                .await
                .unwrap();
            assert_eq!(
                (stats.skipped_young, stats.skipped_unknown_age),
                (young, unknown)
            );
            assert_eq!(stats.deleted, 0);
            assert!(store.deleted.lock().unwrap().is_empty());
        }

        // Pending-deletion timestamps decide age without HEAD; future timestamps are unknown.
        let now = i64::try_from(
            SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs(),
        )
        .unwrap();
        let store = FakeJanitorStore {
            entries: entries_for(&[6, 7, 8]),
            fail_head: true,
            ..FakeJanitorStore::default()
        };
        let pending = HashMap::from([
            (
                6,
                JanitorEligibility::Eligible {
                    pending_deletion: Some(now),
                },
            ),
            (
                7,
                JanitorEligibility::Eligible {
                    pending_deletion: Some(now + 3600),
                },
            ),
            (
                8,
                JanitorEligibility::Eligible {
                    pending_deletion: Some(now - 3600),
                },
            ),
        ]);
        let mut metadata = FakeJanitorMetadata {
            outcomes: pending,
            default_eligibility: Some(JanitorEligibility::Eligible {
                pending_deletion: None,
            }),
            ..FakeJanitorMetadata::eligible()
        };
        let stats = run_one_cycle(fake_cycle_context(&store, &mut metadata))
            .await
            .unwrap();
        assert_eq!(stats.head_requests, 0);
        assert_eq!(stats.skipped_young, 1);
        assert_eq!(stats.skipped_unknown_age, 1);
        assert_eq!(stats.deleted, 1);
        assert_eq!(*store.deleted.lock().unwrap(), canonical_keys(8));

        // The delete cap stops further candidates before any HEAD or delete request.
        let store = FakeJanitorStore {
            entries: entries_for(&[9, 10, 11]),
            ..FakeJanitorStore::default()
        };
        let mut metadata = FakeJanitorMetadata::eligible();
        let stats = run_one_cycle(fake_cycle_context(&store, &mut metadata))
            .await
            .unwrap();
        assert_eq!(stats.deleted, 1);
        assert_eq!(stats.outcome, pipeline::CycleOutcome::DeleteCapReached);
        assert_eq!(stats.head_requests, 1);
        assert_eq!(*store.deleted.lock().unwrap(), canonical_keys(9));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn delete_cap_counts_only_confirmed_successes_and_stops_listing() {
        // Object 1 is claim-protected, 2 is referenced: neither consumes the cap.
        let store = FakeJanitorStore {
            entries: fragment_entries(MAX_JANITOR_ELIGIBILITY_BATCH as u64 * 3),
            ..FakeJanitorStore::default()
        };
        let mut metadata = FakeJanitorMetadata {
            claim_protected: vec![1],
            outcomes: HashMap::from([(2, JanitorEligibility::Protected)]),
            ..FakeJanitorMetadata::eligible()
        };
        let mut ctx = fake_cycle_context(&store, &mut metadata);
        ctx.budget.max_deletes = 2;
        let stats = run_one_cycle(ctx).await.unwrap();

        assert_eq!(stats.outcome, pipeline::CycleOutcome::DeleteCapReached);
        assert_eq!(stats.deleted, 2);
        assert_eq!(stats.claim_protected, 1);
        assert_eq!(stats.referenced_files, 1);
        assert_eq!(metadata.claims, vec![1, 3, 4]);
        // The deletion that met the cap still ran through its PostgreSQL finish.
        assert_eq!(
            metadata.finishes,
            vec![
                (3, fake_token(3), UploadedObjectDeletionOutcome::Deleted),
                (4, fake_token(4), UploadedObjectDeletionOutcome::Deleted),
            ]
        );
        let mut expected = canonical_keys(3);
        expected.extend(canonical_keys(4));
        assert_eq!(*store.deleted.lock().unwrap(), expected);
        // Only the first eligibility batch was listed: it closes on the first key of the
        // next object, and the tail is never scanned.
        assert_eq!(metadata.eligibility_reads.len(), 1);
        assert_eq!(
            stats.initial_listing_entries,
            (MAX_JANITOR_ELIGIBILITY_BATCH * studiofs_data::object::CLOUD_FRAGMENT_COUNT) as u64
                + 1
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failed_deletes_never_consume_the_delete_cap() {
        let store = FakeJanitorStore {
            entries: fragment_entries(3),
            fail_delete: true,
            ..FakeJanitorStore::default()
        };
        let mut metadata = FakeJanitorMetadata::eligible();
        let stats = run_one_cycle(fake_cycle_context(&store, &mut metadata))
            .await
            .unwrap();

        assert_eq!(stats.outcome, pipeline::CycleOutcome::Complete);
        assert_eq!(stats.deleted, 0);
        assert_eq!(stats.delete_errors, 3);
        assert_eq!(metadata.claims, vec![1, 2, 3]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scan_budget_stops_listing_and_finishes_already_listed_candidates() {
        // Objects 1..=3 are listed whole, but the listing is cut before object 4 starts,
        // so object 3 is not known to be complete and waits for the next run.
        let fragments = studiofs_data::object::CLOUD_FRAGMENT_COUNT as u64;
        let store = FakeJanitorStore {
            entries: fragment_entries(10),
            ..FakeJanitorStore::default()
        };
        let mut metadata = FakeJanitorMetadata::eligible();
        let mut ctx = fake_cycle_context(&store, &mut metadata);
        ctx.budget.max_deletes = u64::MAX;
        ctx.budget.max_scan_entries = Some(3 * fragments);
        let stats = run_one_cycle(ctx).await.unwrap();

        assert_eq!(stats.outcome, pipeline::CycleOutcome::ScanBudgetExhausted);
        assert_eq!(stats.initial_listing_entries, 3 * fragments);
        assert_eq!(stats.deleted, 2);
        assert_eq!(metadata.claims, vec![1, 2]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stalled_head_probe_times_out_as_unknown_age() {
        let store = FakeJanitorStore {
            entries: fragment_entries(2),
            hang_head: true,
            ..FakeJanitorStore::default()
        };
        let mut metadata = FakeJanitorMetadata::eligible();
        let stats = tokio::time::timeout(
            Duration::from_secs(30),
            run_one_cycle(fake_cycle_context(&store, &mut metadata)),
        )
        .await
        .expect("a stalled HEAD must not hold the cycle")
        .unwrap();

        assert_eq!(stats.outcome, pipeline::CycleOutcome::Complete);
        assert_eq!(stats.skipped_unknown_age, 2);
        assert!(metadata.claims.is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn exhausted_time_budget_admits_no_listing_or_candidate() {
        let store = FakeJanitorStore {
            entries: fragment_entries(3),
            ..FakeJanitorStore::default()
        };
        let mut metadata = FakeJanitorMetadata::eligible();
        let mut ctx = fake_cycle_context(&store, &mut metadata);
        ctx.budget.max_runtime = Some(Duration::ZERO);
        let stats = run_one_cycle(ctx).await.unwrap();

        assert_eq!(stats.outcome, pipeline::CycleOutcome::TimeBudgetExhausted);
        assert_eq!(stats.initial_listing_entries, 0);
        assert_eq!(store.head_requests.load(Ordering::Relaxed), 0);
        assert!(metadata.claims.is_empty());
        assert!(metadata.eligibility_reads.is_empty());
    }

    struct FakeS3 {
        list_requests: AtomicU64,
        head_requests: AtomicU64,
        delete_requests: AtomicU64,
        multi_delete_requests: AtomicU64,
        multi_delete_status: std::sync::Mutex<Option<&'static str>>,
        multi_delete_response: std::sync::Mutex<Option<&'static str>>,
        multi_delete_error_key: std::sync::Mutex<Option<String>>,
        delete_error_key: std::sync::Mutex<Option<String>>,
        delete_error_status: std::sync::Mutex<Option<&'static str>>,
        list_requests_before_first_delete: AtomicU64,
        object_count: u64,
        /// Never answer this 0-based list page, simulating a stalled provider.
        stall_page: Option<u64>,
        response_delay: Duration,
        /// Hold each response until this many requests are active at once.
        response_barrier: Option<tokio::sync::Barrier>,
        active_requests: AtomicU64,
        peak_active_requests: AtomicU64,
        request_starts: std::sync::Mutex<Vec<Instant>>,
        /// Fault responses served, in order, before normal ones: an HTTP status line plus
        /// headers (`"503 Service Unavailable|Retry-After: 1"`), or `"DROP"` to close the
        /// connection without an answer.
        faults: std::sync::Mutex<std::collections::VecDeque<&'static str>>,
        /// When nonzero, every Nth request (after queued faults) receives `periodic_fault`.
        fault_every: AtomicU64,
        periodic_fault: std::sync::Mutex<&'static str>,
        requests: AtomicU64,
        /// Listed object IDs are `n * id_stride`; 65,536 keeps keys of more than 65,535
        /// objects in S3's lexicographic order by pinning them to one shard.
        id_stride: AtomicU64,
    }

    async fn fake_s3_request(listener: tokio::net::TcpListener, fake: std::sync::Arc<FakeS3>) {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let fake = fake.clone();
            tokio::spawn(async move {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};

                let mut request = Vec::new();
                let mut buffer = [0u8; 1024];
                while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                    let Ok(read) = stream.read(&mut buffer).await else {
                        return;
                    };
                    if read == 0 {
                        return;
                    }
                    request.extend_from_slice(&buffer[..read]);
                }
                let header_end = request
                    .windows(4)
                    .position(|window| window == b"\r\n\r\n")
                    .unwrap()
                    + 4;
                let headers = String::from_utf8_lossy(&request[..header_end]);
                let content_length = headers
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().ok())
                            .flatten()
                    })
                    .unwrap_or(0);
                while request.len() < header_end + content_length {
                    let Ok(read) = stream.read(&mut buffer).await else {
                        return;
                    };
                    if read == 0 {
                        return;
                    }
                    request.extend_from_slice(&buffer[..read]);
                }
                let body =
                    String::from_utf8_lossy(&request[header_end..header_end + content_length])
                        .into_owned();
                let active = fake.active_requests.fetch_add(1, Ordering::Relaxed) + 1;
                fake.peak_active_requests
                    .fetch_max(active, Ordering::Relaxed);
                let request = String::from_utf8_lossy(&request);
                fake.request_starts.lock().unwrap().push(Instant::now());
                let first_line = request.lines().next().unwrap_or_default();
                let (status, body, extra_headers) = if first_line.starts_with("GET ") {
                    fake.list_requests.fetch_add(1, Ordering::Relaxed);
                    // Token `pageN` requests the N-th (1-based) page.
                    let page = first_line
                        .split("continuation-token=page")
                        .nth(1)
                        .and_then(|rest| {
                            rest.split(|c: char| !c.is_ascii_digit())
                                .next()?
                                .parse::<u64>()
                                .ok()
                        })
                        .map_or(0, |page| page - 1);
                    if fake.stall_page == Some(page) {
                        std::future::pending::<()>().await;
                    }
                    let start = page * 1000 + 1;
                    let end = (start + 1000).min(fake.object_count + 1);
                    let stride = fake.id_stride.load(Ordering::Relaxed);
                    let contents = (start..end)
                        .map(|n| n * stride)
                        .map(|id| format!(
                            "<Contents><Key>test/objects/{:04x}/{id:016x}/0</Key><LastModified>2020-01-01T00:00:00.000Z</LastModified><ETag>\"tag\"</ETag><Size>1</Size><StorageClass>STANDARD</StorageClass></Contents>",
                            id & 0xffff
                        ))
                        .collect::<String>();
                    let truncated = end <= fake.object_count;
                    let next = if truncated {
                        format!(
                            "<NextContinuationToken>page{}</NextContinuationToken>",
                            page + 2
                        )
                    } else {
                        String::new()
                    };
                    let body = format!(
                        "<ListBucketResult><Name>test</Name><Prefix>test/objects/</Prefix><KeyCount>{}</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>{truncated}</IsTruncated>{next}{contents}</ListBucketResult>",
                        end - start
                    );
                    ("200 OK", body, "Content-Type: application/xml\r\n")
                } else if first_line.starts_with("HEAD ") {
                    fake.head_requests.fetch_add(1, Ordering::Relaxed);
                    (
                        "200 OK",
                        String::new(),
                        "Last-Modified: Wed, 01 Jan 2020 00:00:00 GMT\r\n",
                    )
                } else if first_line.starts_with("DELETE ") {
                    if fake.delete_requests.fetch_add(1, Ordering::Relaxed) == 0 {
                        fake.list_requests_before_first_delete.store(
                            fake.list_requests.load(Ordering::Relaxed),
                            Ordering::Relaxed,
                        );
                    }
                    let error_key = fake.delete_error_key.lock().unwrap().clone();
                    if error_key.is_some_and(|key| first_line.contains(&key)) {
                        let status =
                            (*fake.delete_error_status.lock().unwrap()).unwrap_or("403 Forbidden");
                        (status, String::new(), "")
                    } else {
                        ("204 No Content", String::new(), "")
                    }
                } else if first_line.starts_with("POST ") && first_line.contains("?delete") {
                    if fake.multi_delete_requests.fetch_add(1, Ordering::Relaxed) == 0
                        && fake.delete_requests.load(Ordering::Relaxed) == 0
                    {
                        fake.list_requests_before_first_delete.store(
                            fake.list_requests.load(Ordering::Relaxed),
                            Ordering::Relaxed,
                        );
                    }
                    if let Some(status) = *fake.multi_delete_status.lock().unwrap() {
                        (status, String::new(), "")
                    } else if let Some(body) = *fake.multi_delete_response.lock().unwrap() {
                        (
                            "200 OK",
                            body.to_owned(),
                            "Content-Type: application/xml\r\n",
                        )
                    } else {
                        let error_key = fake.multi_delete_error_key.lock().unwrap().clone();
                        let keys = body
                            .split("<Key>")
                            .skip(1)
                            .filter_map(|part| part.split_once("</Key>").map(|(key, _)| key));
                        let mut response = String::from("<DeleteResult>");
                        for key in keys {
                            if error_key.as_deref() == Some(key) {
                                response.push_str(&format!("<Error><Key>{key}</Key><Code>AccessDenied</Code><Message>denied</Message></Error>"));
                            } else {
                                response.push_str(&format!("<Deleted><Key>{key}</Key></Deleted>"));
                            }
                        }
                        response.push_str("</DeleteResult>");
                        ("200 OK", response, "Content-Type: application/xml\r\n")
                    }
                } else {
                    ("501 Not Implemented", String::new(), "")
                };
                let request_number = fake.requests.fetch_add(1, Ordering::Relaxed) + 1;
                let every = fake.fault_every.load(Ordering::Relaxed);
                let fault = fake.faults.lock().unwrap().pop_front().or_else(|| {
                    (every != 0 && request_number.is_multiple_of(every))
                        .then(|| *fake.periodic_fault.lock().unwrap())
                });
                if fault == Some("DROP") {
                    fake.active_requests.fetch_sub(1, Ordering::Relaxed);
                    return;
                }
                let fault_headers;
                let (status, body, extra_headers) = match fault {
                    Some(fault) => {
                        let (status, headers) = fault.split_once('|').unwrap_or((fault, ""));
                        fault_headers = if headers.is_empty() {
                            String::new()
                        } else {
                            format!("{headers}\r\n")
                        };
                        (status, String::new(), fault_headers.as_str())
                    }
                    None => (status, body, extra_headers),
                };
                let response = format!(
                    "HTTP/1.1 {status}\r\n{extra_headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                if !fake.response_delay.is_zero() {
                    tokio::time::sleep(fake.response_delay).await;
                }
                if let Some(barrier) = &fake.response_barrier {
                    // Bounded: a missing overlap fails the peak assertion instead of hanging.
                    let _ = tokio::time::timeout(Duration::from_secs(5), barrier.wait()).await;
                }
                let _ = stream.write_all(response.as_bytes()).await;
                fake.active_requests.fetch_sub(1, Ordering::Relaxed);
            });
        }
    }

    async fn fake_s3_operator(
        object_count: u64,
    ) -> (
        Operator,
        std::sync::Arc<FakeS3>,
        String,
        tokio::task::JoinHandle<()>,
    ) {
        fake_s3_operator_with_stall(object_count, None).await
    }

    async fn fake_s3_operator_with_stall(
        object_count: u64,
        stall_page: Option<u64>,
    ) -> (
        Operator,
        std::sync::Arc<FakeS3>,
        String,
        tokio::task::JoinHandle<()>,
    ) {
        fake_s3_operator_with_options(object_count, stall_page, Duration::ZERO, None).await
    }

    async fn fake_s3_operator_with_options(
        object_count: u64,
        stall_page: Option<u64>,
        response_delay: Duration,
        response_barrier: Option<tokio::sync::Barrier>,
    ) -> (
        Operator,
        std::sync::Arc<FakeS3>,
        String,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let fake = std::sync::Arc::new(FakeS3 {
            list_requests: AtomicU64::new(0),
            head_requests: AtomicU64::new(0),
            delete_requests: AtomicU64::new(0),
            multi_delete_requests: AtomicU64::new(0),
            multi_delete_status: std::sync::Mutex::new(None),
            multi_delete_response: std::sync::Mutex::new(None),
            multi_delete_error_key: std::sync::Mutex::new(None),
            delete_error_key: std::sync::Mutex::new(None),
            delete_error_status: std::sync::Mutex::new(None),
            list_requests_before_first_delete: AtomicU64::new(0),
            object_count,
            stall_page,
            response_delay,
            response_barrier,
            active_requests: AtomicU64::new(0),
            peak_active_requests: AtomicU64::new(0),
            request_starts: std::sync::Mutex::new(Vec::new()),
            faults: std::sync::Mutex::default(),
            fault_every: AtomicU64::new(0),
            periodic_fault: std::sync::Mutex::new("503 Service Unavailable"),
            requests: AtomicU64::new(0),
            id_stride: AtomicU64::new(1),
        });
        let task = tokio::spawn(fake_s3_request(listener, fake.clone()));
        let op = studiofs_data::http::s3_operator(
            S3::default()
                .endpoint(&endpoint)
                .bucket("test")
                .access_key_id("test")
                .secret_access_key("test")
                .region("us-east-1")
                .disable_config_load()
                .disable_ec2_metadata(),
        )
        .unwrap();
        (op, fake, endpoint, task)
    }

    #[tokio::test]
    async fn s3_transport_paces_request_starts() {
        let (_op, fake, endpoint, server) =
            fake_s3_operator_with_options(0, None, Duration::ZERO, None).await;
        let store = studiofs_data::janitor::JanitorObjectStore::from_s3(
            &endpoint,
            "test",
            "test",
            "test",
            "us-east-1",
            2,
        )
        .unwrap();
        let (first, second) = tokio::join!(
            store.stat_key("test/objects/0000/0000000000000001/0"),
            store.stat_key("test/objects/0000/0000000000000002/0"),
        );
        assert!(first.is_ok() && second.is_ok());
        let request_starts = fake.request_starts.lock().unwrap().clone();
        assert_eq!(request_starts.len(), 2);
        assert!(request_starts[1].duration_since(request_starts[0]) >= Duration::from_millis(400));
        assert!(fake.peak_active_requests.load(Ordering::Relaxed) <= 2);
        assert_eq!(fake.head_requests.load(Ordering::Relaxed), 2);
        server.abort();
        let _ = server.await;
    }

    const FAULT_KEY: &str = "test/objects/0000/0000000000000001/0";

    fn fault_store(endpoint: &str) -> studiofs_data::janitor::JanitorObjectStore {
        studiofs_data::janitor::JanitorObjectStore::from_s3(
            endpoint,
            "test",
            "test",
            "test",
            "us-east-1",
            32,
        )
        .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn s3_multi_delete_partial_failure_settles_each_claim_independently() {
        let (op, fake, _endpoint, server) = fake_s3_operator(2).await;
        let failed = canonical_keys(1)[1].clone();
        *fake.multi_delete_error_key.lock().unwrap() = Some(failed.clone());
        *fake.delete_error_key.lock().unwrap() = Some(failed.clone());
        *fake.delete_error_status.lock().unwrap() = Some("500 Internal Server Error");
        let store = OpenDalJanitorStore(studiofs_data::janitor::JanitorObjectStore::new(op));
        let mut metadata = FakeJanitorMetadata::eligible();

        let stats = run_one_cycle(JanitorCycleContext {
            store: &store,
            prefix: "test/objects/",
            dry_run: false,
            skip_newer_than_secs: 0,
            budget: RunBudget::deletes(u64::MAX),
            metadata: &mut metadata,
        })
        .await
        .unwrap();
        server.abort();
        let _ = server.await;

        assert_eq!(fake.multi_delete_requests.load(Ordering::Relaxed), 1);
        let keys_per_object = studiofs_data::object::CLOUD_FRAGMENT_COUNT as u64 + 1;
        assert_eq!(
            fake.delete_requests.load(Ordering::Relaxed),
            2 * keys_per_object
        );
        assert_eq!(stats.deleted, 1);
        assert_eq!(stats.delete_errors, 1);
        assert_eq!(stats.delete_requests, 2 * keys_per_object);
        assert_eq!(stats.cycle_outcome(), CycleOutcome::TransientErrors);
        assert_eq!(metadata.finishes.len(), 2);
        assert_eq!(
            metadata.finishes[0].2,
            UploadedObjectDeletionOutcome::Retryable
        );
        assert_eq!(
            metadata.finishes[1].2,
            UploadedObjectDeletionOutcome::Deleted
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn s3_multi_delete_settles_claims_only_for_confirmed_acknowledgements() {
        for (body, expected) in [
            (
                "<Error><Code>InternalError</Code></Error>",
                UploadedObjectDeletionOutcome::Retryable,
            ),
            (
                "<DeleteResult><Error><Key>other</Key><Code>AccessDenied</Code></Error></DeleteResult>",
                UploadedObjectDeletionOutcome::Retryable,
            ),
            (
                "<DeleteResult><Errors><Error><Key>test/objects/0000/0000000000000001/0</Key><Code>AccessDenied</Code></Error></Errors></DeleteResult>",
                UploadedObjectDeletionOutcome::Retryable,
            ),
            (
                "<DeleteResult/><!-- complete -->",
                UploadedObjectDeletionOutcome::Deleted,
            ),
        ] {
            let (_op, fake, endpoint, server) = fake_s3_operator(2).await;
            *fake.multi_delete_response.lock().unwrap() = Some(body);
            let store = OpenDalJanitorStore(fault_store(&endpoint));
            let mut metadata = FakeJanitorMetadata::eligible();

            let stats = run_one_cycle(JanitorCycleContext {
                store: &store,
                prefix: "test/objects/",
                dry_run: false,
                skip_newer_than_secs: 0,
                budget: RunBudget::deletes(u64::MAX),
                metadata: &mut metadata,
            })
            .await
            .unwrap();
            server.abort();
            let _ = server.await;

            assert_eq!(fake.multi_delete_requests.load(Ordering::Relaxed), 1);
            assert_eq!(fake.delete_requests.load(Ordering::Relaxed), 0);
            let confirmed = expected == UploadedObjectDeletionOutcome::Deleted;
            assert_eq!(stats.deleted, if confirmed { 2 } else { 0 }, "{body}");
            assert_eq!(stats.delete_errors, if confirmed { 0 } else { 2 }, "{body}");
            assert_eq!(metadata.finishes.len(), 2);
            assert!(
                metadata.finishes.iter().all(|finish| finish.2 == expected),
                "{body}"
            );
        }
    }

    #[tokio::test]
    async fn s3_unsupported_multi_delete_falls_back_and_is_remembered() {
        let (_op, fake, endpoint, server) = fake_s3_operator(0).await;
        *fake.multi_delete_status.lock().unwrap() = Some("501 Not Implemented");
        let store = fault_store(&endpoint);
        let keys = vec![FAULT_KEY.to_owned(), format!("{FAULT_KEY}-other")];

        assert!(
            store
                .delete_batch(&keys)
                .await
                .into_iter()
                .all(|result| result.is_ok())
        );
        assert!(
            store
                .delete_batch(&keys)
                .await
                .into_iter()
                .all(|result| result.is_ok())
        );
        server.abort();
        let _ = server.await;

        assert_eq!(fake.multi_delete_requests.load(Ordering::Relaxed), 1);
        assert_eq!(fake.delete_requests.load(Ordering::Relaxed), 4);
    }

    #[tokio::test]
    async fn s3_multi_delete_retries_throttle_at_the_shared_request_gate() {
        let (_op, fake, endpoint, server) = fake_s3_operator(0).await;
        fake.faults
            .lock()
            .unwrap()
            .push_back("503 Service Unavailable");
        let store = fault_store(&endpoint);
        let keys = vec![FAULT_KEY.to_owned(), format!("{FAULT_KEY}-other")];

        let results = store.delete_batch(&keys).await;
        let starts = fake.request_starts.lock().unwrap().clone();
        let transport = store.transport_stats();
        server.abort();
        let _ = server.await;

        assert!(results.into_iter().all(|result| result.is_ok()));
        assert_eq!(fake.multi_delete_requests.load(Ordering::Relaxed), 2);
        assert_eq!((transport.throttled, transport.retries), (1, 1));
        assert!(starts[1].duration_since(starts[0]) >= Duration::from_millis(50));
    }

    #[tokio::test]
    async fn s3_sustained_multi_delete_throttle_fails_the_batch_without_single_deletes() {
        let (_op, fake, endpoint, server) = fake_s3_operator(0).await;
        fake.faults.lock().unwrap().extend(
            ["503 Service Unavailable"; studiofs_data::janitor::JANITOR_S3_MAX_RETRIES + 1],
        );
        let store = fault_store(&endpoint);
        let keys = vec![FAULT_KEY.to_owned(), format!("{FAULT_KEY}-other")];

        let results = store.delete_batch(&keys).await;
        server.abort();
        let _ = server.await;

        // Every key stays retryable, and no per-key DELETE multiplies the overload.
        assert_eq!(results.len(), 2);
        assert!(
            results
                .iter()
                .all(|result| matches!(result, Err(JanitorDeleteError::Other(_)))),
            "{results:?}"
        );
        assert_eq!(
            fake.multi_delete_requests.load(Ordering::Relaxed),
            studiofs_data::janitor::JANITOR_S3_MAX_RETRIES as u64 + 1
        );
        assert_eq!(fake.delete_requests.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn s3_throttle_honors_retry_after_and_slows_the_request_gate() {
        let (_op, fake, endpoint, server) = fake_s3_operator(0).await;
        fake.faults.lock().unwrap().extend([
            "503 Service Unavailable|Retry-After: 1",
            "429 Too Many Requests",
        ]);
        let store = fault_store(&endpoint);
        let base = Duration::from_secs(1) / 32;

        let stat = store.stat_key(FAULT_KEY).await;
        assert!(
            matches!(stat, Ok(studiofs_data::janitor::JanitorKeyStat::Found(_))),
            "{stat:?}"
        );
        // One attempt plus one retry per throttle, then success: no unbounded retrying.
        assert_eq!(fake.head_requests.load(Ordering::Relaxed), 3);
        let transport = store.transport_stats();
        assert_eq!((transport.throttled, transport.retries), (2, 2));
        // Two throttles doubled the spacing twice; one success shrank it by only 1/8.
        assert!(transport.request_interval > base * 3, "{transport:?}");
        let starts = fake.request_starts.lock().unwrap().clone();
        assert!(
            starts[1].duration_since(starts[0]) >= Duration::from_secs(1),
            "Retry-After must hold back the next request"
        );

        let cycle_start = store.transport_stats();
        assert!(store.stat_key(FAULT_KEY).await.is_ok());
        let next_cycle = store.transport_stats();
        assert_eq!((cycle_start.throttled, cycle_start.retries), (2, 2));
        assert_eq!(
            (
                next_cycle.throttled.saturating_sub(cycle_start.throttled),
                next_cycle.retries.saturating_sub(cycle_start.retries),
            ),
            (0, 0)
        );
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn s3_sustained_throttle_and_dropped_connections_stop_after_bounded_retries() {
        let (_op, fake, endpoint, server) = fake_s3_operator(0).await;
        fake.faults.lock().unwrap().extend([
            "DROP",
            "503 Service Unavailable",
            "503 Service Unavailable",
            "503 Service Unavailable",
            "503 Service Unavailable",
        ]);
        let store = fault_store(&endpoint);
        let base = Duration::from_secs(1) / 32;

        let result = store.delete(FAULT_KEY).await;
        assert!(
            matches!(result, Err(JanitorDeleteError::Other(_))),
            "{result:?}"
        );
        let attempts = 1 + studiofs_data::janitor::JANITOR_S3_MAX_RETRIES as u64;
        assert_eq!(fake.delete_requests.load(Ordering::Relaxed), attempts);
        assert_eq!(fake.faults.lock().unwrap().len(), 1, "no extra attempt");
        let transport = store.transport_stats();
        assert_eq!(transport.retries, attempts - 1);
        assert_eq!(transport.throttled, attempts);
        // Every failure halved the request rate.
        assert!(transport.request_interval >= base * 16, "{transport:?}");
        let starts = fake.request_starts.lock().unwrap().clone();
        let gaps: Vec<_> = starts.windows(2).map(|w| w[1] - w[0]).collect();
        assert!(gaps.windows(2).all(|w| w[1] >= w[0]), "{gaps:?}");
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn s3_permission_denied_is_terminal_and_vanished_keys_are_not_failures() {
        use studiofs_data::janitor::{JanitorKeyStat, classify_object_error};

        let (_op, fake, endpoint, server) = fake_s3_operator(0).await;
        fake.faults.lock().unwrap().extend([
            "403 Forbidden",
            "403 Forbidden",
            "404 Not Found",
            "404 Not Found",
        ]);
        let store = fault_store(&endpoint);

        let delete = store.delete(FAULT_KEY).await;
        assert!(
            matches!(delete, Err(JanitorDeleteError::Terminal(_))),
            "{delete:?}"
        );
        let stat = store.stat_key(FAULT_KEY).await.unwrap_err();
        assert_eq!(classify_object_error(&stat), JanitorFailureClass::Terminal);
        // An already-deleted key is success for DELETE and absence for HEAD.
        let vanished = store.delete(FAULT_KEY).await;
        assert!(
            matches!(vanished, Ok(()) | Err(JanitorDeleteError::NotFound)),
            "{vanished:?}"
        );
        assert!(matches!(
            store.stat_key(FAULT_KEY).await,
            Ok(JanitorKeyStat::Missing)
        ));
        assert_eq!(fake.delete_requests.load(Ordering::Relaxed), 2);
        assert_eq!(fake.head_requests.load(Ordering::Relaxed), 2);
        assert_eq!(store.transport_stats().retries, 0);
        server.abort();
        let _ = server.await;
    }

    #[test]
    fn failure_classes_follow_the_retry_policy() {
        use opendal::ErrorKind;
        use studiofs_meta::JanitorMetadataError;

        let class = |error: anyhow::Error| classify_error(&error);
        let transient = JanitorFailureClass::Transient;
        let terminal = JanitorFailureClass::Terminal;
        assert_eq!(
            class(JanitorMetadataError::BackendUnavailable("connection reset".into()).into()),
            transient
        );
        assert_eq!(
            class(anyhow::Error::new(JanitorMetadataError::StaleClaim).context("finish")),
            transient
        );
        assert_eq!(
            class(JanitorMetadataError::UnsafeToDelete("volume binding mismatch").into()),
            terminal
        );
        assert_eq!(
            class(anyhow::Error::new(pipeline::OperationTimedOut("listing page")).context("list")),
            transient
        );
        assert_eq!(
            class(opendal::Error::new(ErrorKind::RateLimited, "slow down").into()),
            transient
        );
        assert_eq!(
            class(
                opendal::Error::new(ErrorKind::Unexpected, "reset")
                    .set_temporary()
                    .into()
            ),
            transient
        );
        assert_eq!(
            class(opendal::Error::new(ErrorKind::PermissionDenied, "denied").into()),
            terminal
        );
        assert_eq!(
            class(opendal::Error::new(ErrorKind::ConfigInvalid, "NoSuchBucket").into()),
            terminal
        );
        // OpenDAL's retry layer marks final errors persistent; the kind still decides.
        assert_eq!(
            class(
                opendal::Error::new(ErrorKind::PermissionDenied, "denied")
                    .set_persistent()
                    .into()
            ),
            terminal
        );
        assert_eq!(class(anyhow::anyhow!("listing is out of order")), terminal);
    }

    #[test]
    fn loop_breaker_backs_off_recovers_and_stops_after_bounded_failures() {
        use pipeline::CycleOutcome::{Complete, Overloaded, ScanBudgetExhausted};
        use studiofs_meta::JanitorMetadataError;

        let interval = Duration::from_secs(60);
        let pg_down = || -> anyhow::Result<CycleOutcome> {
            Err(JanitorMetadataError::BackendUnavailable("connection reset".into()).into())
        };
        // A single run reports transient and overloaded cycles as failures; budgets are not.
        assert!(
            LoopBreaker::default()
                .after_cycle(pg_down(), false, interval)
                .is_err()
        );
        assert!(
            LoopBreaker::default()
                .after_cycle(Ok(Overloaded), false, interval)
                .is_err()
        );
        assert_eq!(
            LoopBreaker::default()
                .after_cycle(Ok(ScanBudgetExhausted), false, interval)
                .unwrap(),
            None
        );

        // Under --loop a PG disconnect or overload backs off; a healthy cycle resets it.
        let mut breaker = LoopBreaker::default();
        assert_eq!(
            breaker.after_cycle(pg_down(), true, interval).unwrap(),
            Some(interval)
        );
        assert_eq!(
            breaker.after_cycle(Ok(Overloaded), true, interval).unwrap(),
            Some(interval * 2)
        );
        assert_eq!(
            breaker.after_cycle(Ok(Complete), true, interval).unwrap(),
            Some(interval)
        );
        // Sustained failure grows the delay and then gives up instead of spinning.
        let delays: Vec<_> = (1..MAX_CONSECUTIVE_FAILED_CYCLES)
            .map(|_| breaker.after_cycle(pg_down(), true, interval).unwrap())
            .collect();
        assert_eq!(delays, [1, 2, 4, 8].map(|factor| Some(interval * factor)));
        let error = breaker.after_cycle(pg_down(), true, interval).unwrap_err();
        assert!(
            format!("{error:#}").contains("circuit open after 5 consecutive failed cycles"),
            "{error:#}"
        );

        // Terminal failures never retry, even in loop mode.
        let error = LoopBreaker::default()
            .after_cycle(
                Err(JanitorMetadataError::UnsafeToDelete("volume binding mismatch").into()),
                true,
                interval,
            )
            .unwrap_err();
        assert!(
            format!("{error:#}").contains("terminal failure"),
            "{error:#}"
        );
    }

    #[test]
    fn transient_object_errors_fail_cycles_and_healthy_cycles_reset_loop_breaker() {
        use CycleOutcome::{Complete, DeleteCapReached, TransientErrors};

        let interval = Duration::from_secs(10);
        for (head_errors, delete_errors) in [(1, 0), (0, 1)] {
            let mut stats = pipeline::JanitorStats::default();
            stats.head_errors = head_errors;
            stats.delete_errors = delete_errors;
            assert_eq!(stats.cycle_outcome(), TransientErrors);
            assert!(
                LoopBreaker::default()
                    .after_cycle(Ok(stats.cycle_outcome()), false, interval)
                    .is_err()
            );

            let mut breaker = LoopBreaker::default();
            for _ in 0..MAX_CONSECUTIVE_FAILED_CYCLES - 1 {
                assert!(
                    breaker
                        .after_cycle(Ok(stats.cycle_outcome()), true, interval)
                        .unwrap()
                        .is_some()
                );
            }
            assert!(
                breaker
                    .after_cycle(Ok(stats.cycle_outcome()), true, interval)
                    .is_err()
            );
            assert_eq!(
                breaker.after_cycle(Ok(Complete), true, interval).unwrap(),
                Some(interval)
            );
            assert_eq!(
                breaker
                    .after_cycle(Ok(DeleteCapReached), true, interval)
                    .unwrap(),
                Some(interval)
            );
            assert!(
                breaker
                    .after_cycle(Ok(stats.cycle_outcome()), true, interval)
                    .unwrap()
                    .is_some()
            );
        }

        let mut budget_limited = pipeline::JanitorStats::default();
        budget_limited.outcome = DeleteCapReached;
        budget_limited.delete_errors = 1;
        assert_eq!(budget_limited.cycle_outcome(), TransientErrors);
        budget_limited.delete_errors = 0;
        assert_eq!(budget_limited.cycle_outcome(), DeleteCapReached);
        budget_limited.delete_errors = 1;
        budget_limited.outcome = CycleOutcome::Overloaded;
        assert_eq!(budget_limited.cycle_outcome(), CycleOutcome::Overloaded);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn transient_object_failures_open_the_overload_circuit_without_losing_work() {
        let start = JanitorSweepCheckpoint {
            after_key: Some("test/objects/0000".to_string()),
            ..sweep_checkpoint()
        };
        let store = FakeJanitorStore {
            entries: fragment_entries(8),
            fail_delete: true,
            ..FakeJanitorStore::default()
        };
        let mut metadata = FakeJanitorMetadata::eligible();
        let mut ctx = fake_cycle_context(&store, &mut metadata);
        ctx.budget.max_deletes = u64::MAX;
        let stats = run_one_cycle_resumable(ctx, start.clone(), &sweep_scope(), true)
            .await
            .unwrap();

        assert_eq!(stats.outcome, pipeline::CycleOutcome::Overloaded);
        // The whole listed batch is claimed at once; the admitted batch drains.
        assert_eq!(metadata.claim_batches, [(1..=8).collect::<Vec<_>>()]);
        // The batch admits all keys for the claimed objects before draining failures.
        assert_eq!(stats.delete_requests, 16);
        assert_eq!(store.deleted.lock().unwrap().len(), 16);
        // Every claim is finished retryable because every delete failed.
        assert_eq!(metadata.finishes.len(), metadata.claims.len());
        assert!(
            metadata
                .finishes
                .iter()
                .all(|(_, _, outcome)| *outcome == UploadedObjectDeletionOutcome::Retryable)
        );
        assert_eq!(metadata.gc_candidate_retries, (1..=8).collect::<Vec<_>>());
        // The listed batch replays next cycle: the saved scan position did not move.
        assert!(!stats.scan_complete);
        assert_eq!(metadata.sweep_checkpoint, Some(start));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn terminal_delete_failure_releases_its_claim_and_stops_the_cycle() {
        let store = FakeJanitorStore {
            entries: fragment_entries(3),
            deny_delete: true,
            ..FakeJanitorStore::default()
        };
        let mut metadata = FakeJanitorMetadata::eligible();
        let mut ctx = fake_cycle_context(&store, &mut metadata);
        ctx.budget.max_deletes = u64::MAX;
        let error = run_one_cycle(ctx).await.unwrap_err();

        assert_eq!(
            classify_error(&error),
            JanitorFailureClass::Terminal,
            "{error:#}"
        );
        // Every admitted claim is settled before the terminal failure returns.
        assert_eq!(metadata.claims, [1, 2, 3]);
        assert_eq!(
            metadata.finishes,
            [1, 2, 3].map(|id| (id, fake_token(id), UploadedObjectDeletionOutcome::Retryable))
        );
        assert_eq!(metadata.gc_candidate_retries, [1, 2, 3]);
        assert_eq!(store.deleted.lock().unwrap().len(), 6);
    }

    fn create_local_metadata_fixture(meta_dir: &std::path::Path, endpoint: &str) -> PathBuf {
        create_metadata_fixture(
            meta_dir,
            endpoint,
            studiofs_meta::schema::MetadataConfig::default(),
        )
    }

    fn create_postgres_metadata_fixture(
        meta_dir: &std::path::Path,
        endpoint: &str,
        postgres_url: &str,
        volume_id: i64,
    ) -> PathBuf {
        use studiofs_meta::schema::{MetadataBackend, MetadataConfig, PostgresConfig};
        create_metadata_fixture(
            meta_dir,
            endpoint,
            MetadataConfig {
                redis: None,
                backend: MetadataBackend::Postgres,
                postgres: Some(PostgresConfig {
                    url: postgres_url.to_string(),
                    volume_id,
                }),
                ..MetadataConfig::default()
            },
        )
    }

    fn create_metadata_fixture(
        meta_dir: &std::path::Path,
        endpoint: &str,
        metadata: studiofs_meta::schema::MetadataConfig,
    ) -> PathBuf {
        use studiofs_meta::schema::{
            CURRENT_FORMAT_VERSION, DEFAULT_BLOCK_SIZE, ENCRYPTION_KEY_LENGTH, EncryptionConfig,
            FormatInfo,
        };

        std::fs::create_dir_all(meta_dir).unwrap();
        let name = "janitor-fixture";
        let db_path = meta_dir.join(format!("{name}.db"));
        let engine = RedbMetaEngine::open(&db_path).unwrap();
        engine
            .set_format_info(&FormatInfo {
                format_version: CURRENT_FORMAT_VERSION,
                name: name.to_string(),
                uuid: "janitor-fixture-uuid".to_string(),
                endpoint: endpoint.to_string(),
                bucket: "test".to_string(),
                access_key: "fixture".to_string(),
                secret_key: "fixture".to_string(),
                region: "us-east-1".to_string(),
                data_prefix: "test/objects/".to_string(),
                metadata,
                encryption: EncryptionConfig::new([0; ENCRYPTION_KEY_LENGTH]),
                block_size: DEFAULT_BLOCK_SIZE,
            })
            .unwrap();
        engine.init_root(0, 0).unwrap();
        drop(engine);
        db_path
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn janitor_delete_cap_stops_opendal_listing_after_first_page() {
        let (op, fake, _endpoint, server) = fake_s3_operator(20_005).await;
        let store = OpenDalJanitorStore(studiofs_data::janitor::JanitorObjectStore::new(op));
        let mut metadata = FakeJanitorMetadata::eligible();
        let stats = tokio::time::timeout(
            Duration::from_secs(30),
            run_one_cycle(JanitorCycleContext {
                store: &store,
                prefix: "test/objects/",
                dry_run: false,
                skip_newer_than_secs: 60,
                budget: RunBudget::deletes(2),
                metadata: &mut metadata,
            }),
        )
        .await
        .unwrap();
        server.abort();
        let _ = server.await;
        let stats = stats.unwrap();

        // A batch closes on the first key of the next object.
        let batch = MAX_JANITOR_ELIGIBILITY_BATCH as u64 + 1;
        // Meeting the cap in the first batch ends the cycle: only the 1,000-key pages
        // that list that batch, of 21, are ever requested.
        assert_eq!(
            fake.list_requests.load(Ordering::Relaxed),
            batch.div_ceil(1_000)
        );
        assert_eq!(stats.outcome, pipeline::CycleOutcome::DeleteCapReached);
        assert_eq!(stats.scanned_files, batch);
        assert_eq!(stats.orphan_candidates, 2);
        assert_eq!(stats.deleted, 2);
        assert_eq!(stats.initial_listing_entries, batch);
        // Buffered candidates stay at one eligibility batch regardless of key count.
        assert_eq!(
            stats.peak_buffered_candidates,
            MAX_JANITOR_ELIGIBILITY_BATCH as u64
        );
        assert!(stats.first_listing_entry.is_some());
        assert!(stats.time_to_first_candidate.is_some());
        // Listing pages carry LastModified, so age checks issue no HEAD.
        assert_eq!(stats.head_requests, 0);
        assert_eq!(fake.head_requests.load(Ordering::Relaxed), 0);
        // Legacy key plus every fragment key per deleted object.
        let keys_per_object = studiofs_data::object::CLOUD_FRAGMENT_COUNT as u64 + 1;
        assert_eq!(stats.delete_requests, 2 * keys_per_object);
        assert_eq!(fake.delete_requests.load(Ordering::Relaxed), 0);
        assert_eq!(fake.multi_delete_requests.load(Ordering::Relaxed), 1);
        println!(
            "janitor streaming: pages={} listed={} peak_buffered={} first_candidate_ms={} head_calls={} delete_calls={} object_work_ms={}",
            fake.list_requests.load(Ordering::Relaxed),
            stats.initial_listing_entries,
            stats.peak_buffered_candidates,
            duration_ms(stats.time_to_first_candidate.unwrap()),
            stats.head_requests,
            stats.delete_requests,
            duration_ms(stats.cycle_elapsed)
        );
    }

    /// Reads a numeric benchmark knob from the environment.
    fn bench_knob(key: &str, default: u64) -> u64 {
        std::env::var(key)
            .ok()
            .map(|value| {
                value
                    .parse()
                    .unwrap_or_else(|_| panic!("{key} must be a u64"))
            })
            .unwrap_or(default)
    }

    /// Samples this process's peak RSS until the returned flag is set.
    fn sample_peak_rss() -> (
        std::sync::Arc<std::sync::atomic::AtomicBool>,
        std::thread::JoinHandle<u64>,
    ) {
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = stop.clone();
        let sampler = std::thread::spawn(move || {
            let pid = sysinfo::Pid::from_u32(std::process::id());
            let mut system = sysinfo::System::new().expect("sysinfo supports this host");
            let mut peak = 0;
            loop {
                system.refresh_processes_specifics(
                    sysinfo::ProcessesToUpdate::Some(&[pid]),
                    true,
                    sysinfo::ProcessRefreshKind::nothing().with_memory(),
                );
                peak = peak.max(system.process(pid).map_or(0, sysinfo::Process::memory));
                if flag.load(Ordering::Relaxed) {
                    return peak;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        });
        (stop, sampler)
    }

    /// Synthetic listing benchmark: real OpenDAL S3 client and request gate against
    /// a loopback S3 listing, with fake metadata protecting all but every Nth object.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "synthetic listing benchmark; tune with STUDIOFS_JANITOR_SYNTHETIC_* (see docs/perf/sfs-979-janitor-benchmark.md)"]
    async fn janitor_synthetic_listing_benchmark() {
        let keys = bench_knob("STUDIOFS_JANITOR_SYNTHETIC_KEYS", 1_000_000);
        let orphan_every = bench_knob("STUDIOFS_JANITOR_SYNTHETIC_ORPHAN_EVERY", 1_000).max(1);
        let fault_every = bench_knob("STUDIOFS_JANITOR_SYNTHETIC_FAULT_EVERY", 0);
        let rps = u32::try_from(bench_knob("STUDIOFS_JANITOR_SYNTHETIC_RPS", 32)).unwrap();
        let stride = 1 << 16;
        let (_op, fake, endpoint, server) = fake_s3_operator(keys).await;
        fake.id_stride.store(stride, Ordering::Relaxed);
        fake.fault_every.store(fault_every, Ordering::Relaxed);
        if std::env::var("STUDIOFS_JANITOR_SYNTHETIC_FAULT").as_deref() == Ok("429") {
            *fake.periodic_fault.lock().unwrap() = "429 Too Many Requests";
        }
        let store = OpenDalJanitorStore(
            studiofs_data::janitor::JanitorObjectStore::from_s3(
                &endpoint,
                "test",
                "test",
                "test",
                "us-east-1",
                rps,
            )
            .unwrap(),
        );
        let mut metadata = FakeJanitorMetadata {
            lock_acquired: true,
            default_eligibility: Some(JanitorEligibility::Protected),
            outcomes: (orphan_every..=keys)
                .step_by(usize::try_from(orphan_every).unwrap())
                .map(|n| {
                    (
                        n * stride,
                        JanitorEligibility::Eligible {
                            pending_deletion: None,
                        },
                    )
                })
                .collect(),
            ..FakeJanitorMetadata::default()
        };
        let orphans = keys / orphan_every;
        let rss_before = {
            let (stop, sampler) = sample_peak_rss();
            stop.store(true, Ordering::Relaxed);
            sampler.join().unwrap()
        };
        let (stop, sampler) = sample_peak_rss();
        let started = Instant::now();
        let stats = run_one_cycle(JanitorCycleContext {
            store: &store,
            prefix: "test/objects/",
            dry_run: false,
            skip_newer_than_secs: 60,
            budget: RunBudget::deletes(u64::MAX),
            metadata: &mut metadata,
        })
        .await
        .unwrap();
        let elapsed = started.elapsed();
        stop.store(true, Ordering::Relaxed);
        let rss_peak = sampler.join().unwrap();
        server.abort();
        let _ = server.await;
        let transport = store.0.transport_stats();
        // The fake records every eligibility ID it is asked about; that is fixture memory.
        let fixture_bytes: usize = metadata
            .eligibility_reads
            .iter()
            .map(|ids| ids.capacity() * 8 + 24)
            .sum();

        let report = serde_json::json!({
            "label": "synthetic",
            "keys": keys,
            "orphans": orphans,
            "s3_requests_per_second": rps,
            "fault_every": fault_every,
            "outcome": stats.outcome.label(),
            "scanned": stats.scanned_files,
            "deleted": stats.deleted,
            "elapsed_ms": duration_ms(elapsed),
            "first_candidate_ms": stats.time_to_first_candidate.map(duration_ms),
            "delete_rate_per_second": stats.deleted as f64 / elapsed.as_secs_f64(),
            "list_requests": fake.list_requests.load(Ordering::Relaxed),
            "delete_requests": fake.delete_requests.load(Ordering::Relaxed),
            "batch_delete_requests": fake.multi_delete_requests.load(Ordering::Relaxed),
            "head_requests": fake.head_requests.load(Ordering::Relaxed),
            "peak_s3_in_flight": fake.peak_active_requests.load(Ordering::Relaxed),
            "peak_buffered_candidates": stats.peak_buffered_candidates,
            "s3_throttled": transport.throttled,
            "s3_retries": transport.retries,
            "rss_before_mib": rss_before / (1 << 20),
            "rss_peak_mib": rss_peak / (1 << 20),
            "fixture_retained_mib": fixture_bytes / (1 << 20),
        });
        let dir = studiofs_test_support::workspace_root().join("target/janitor-benchmark");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join(format!("synthetic-{keys}-fault{fault_every}.json")),
            serde_json::to_vec_pretty(&report).unwrap(),
        )
        .unwrap();
        println!("janitor synthetic benchmark: {report}");

        assert_eq!(stats.outcome, pipeline::CycleOutcome::Complete);
        assert_eq!(stats.scanned_files, keys);
        assert_eq!(stats.deleted, orphans);
        assert!(stats.peak_buffered_candidates <= MAX_JANITOR_ELIGIBILITY_BATCH as u64);
        assert_eq!(fake.peak_active_requests.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn janitor_stalled_opendal_page_times_out_after_first_page_was_processed() {
        // Page 3 never arrives; the objects of the first two pages must already be processed.
        let (op, fake, _endpoint, server) = fake_s3_operator_with_stall(3_000, Some(2)).await;
        let store = OpenDalJanitorStore(studiofs_data::janitor::JanitorObjectStore::new(op));
        let mut metadata = FakeJanitorMetadata::eligible();
        let result = tokio::time::timeout(
            Duration::from_secs(30),
            run_one_cycle(JanitorCycleContext {
                store: &store,
                prefix: "test/objects/",
                dry_run: true,
                skip_newer_than_secs: 60,
                budget: RunBudget::deletes(u64::MAX),
                metadata: &mut metadata,
            }),
        )
        .await
        .unwrap();
        server.abort();
        let _ = server.await;

        let error = format!("{:#}", result.unwrap_err());
        assert!(
            error.contains("failed to list janitor objects after 2000 entries"),
            "{error}"
        );
        assert!(error.contains("listing page timed out"), "{error}");
        assert_eq!(fake.list_requests.load(Ordering::Relaxed), 3);
        // A batch closes on the next object's key, so 2,000 listed objects close
        // (2,000 - 1) / batch whole batches; the tail is never acted on.
        let full_batches = (2_000 - 1) / MAX_JANITOR_ELIGIBILITY_BATCH;
        assert_eq!(metadata.eligibility_reads.len(), full_batches);
        assert_eq!(fake.head_requests.load(Ordering::Relaxed), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn janitor_dry_run_never_sends_delete_requests() {
        let (op, fake, _endpoint, server) = fake_s3_operator(1).await;
        let store = OpenDalJanitorStore(studiofs_data::janitor::JanitorObjectStore::new(op));
        let mut metadata = FakeJanitorMetadata::eligible();
        let result = tokio::time::timeout(
            Duration::from_secs(30),
            run_one_cycle(JanitorCycleContext {
                store: &store,
                prefix: "test/objects/",
                dry_run: true,
                skip_newer_than_secs: 60,
                budget: RunBudget::deletes(1),
                metadata: &mut metadata,
            }),
        )
        .await
        .unwrap();
        server.abort();
        let _ = server.await;
        let stats = result.unwrap();

        assert_eq!(stats.deleted, 1);
        assert_eq!(stats.head_requests, 0);
        assert_eq!(
            stats.head_requests,
            fake.head_requests.load(Ordering::Relaxed)
        );
        assert_eq!(stats.delete_requests, 0);
        assert_eq!(fake.delete_requests.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn janitor_run_rejects_local_metadata_before_listing_objects() {
        let (_op, fake, endpoint, server) = fake_s3_operator(1).await;
        let temp = studiofs_test_support::workspace_target_tempdir("janitor-meta-");
        let meta_dir = temp.path().join("meta");
        let db_path = create_local_metadata_fixture(&meta_dir, &endpoint);
        let before = std::fs::read(&db_path).unwrap();
        let result = tokio::task::spawn_blocking(move || {
            run(JanitorRunRequest {
                name: "janitor-fixture".to_string(),
                meta_dir,
                options: JanitorOptions {
                    cache_dir: None,
                    dry_run: false,
                    loop_mode: false,
                    interval_minutes: 30,
                    skip_newer_minutes: 1,
                    max_deletes: 1,
                    max_scan_entries: None,
                    max_runtime_minutes: None,
                    s3_requests_per_second: 4,
                    full_scan: false,
                    output: JanitorOutput::Text,
                },
            })
        })
        .await
        .unwrap();
        server.abort();
        let _ = server.await;
        let error = result.unwrap_err();

        assert!(error.to_string().contains("unsafe_to_delete"));
        assert_eq!(fake.list_requests.load(Ordering::Relaxed), 0);
        assert_eq!(fake.head_requests.load(Ordering::Relaxed), 0);
        assert_eq!(fake.delete_requests.load(Ordering::Relaxed), 0);
        assert_eq!(std::fs::read(&db_path).unwrap(), before);
    }

    struct FailClosedRun {
        result: anyhow::Result<()>,
        s3_requests: u64,
        metadata_unchanged: bool,
    }

    /// Runs one real `run()` cycle against a PostgreSQL-backed fixture and a fake S3.
    async fn run_postgres_fixture_once(postgres_url: String, hold_lock: bool) -> FailClosedRun {
        let (_op, fake, endpoint, server) = fake_s3_operator(1).await;
        let temp = studiofs_test_support::workspace_target_tempdir("janitor-pg-");
        let meta_dir = temp.path().join("meta");
        let volume_id = live_test_volume_id();
        let db_path =
            create_postgres_metadata_fixture(&meta_dir, &endpoint, &postgres_url, volume_id);
        let before = std::fs::read(&db_path).unwrap();
        if hold_lock {
            // The lock holder registers a maintenance client session, which needs
            // the deployed schema and a row for the fixture volume.
            let (mut client, connection) =
                tokio_postgres::connect(&postgres_url, tokio_postgres::NoTls)
                    .await
                    .unwrap();
            let connection_task = tokio::spawn(connection);
            studiofs_meta::pg_engine::schema::ensure_studiofs_pg_schema_committed(&mut client)
                .await
                .unwrap();
            client
                .execute(
                    "INSERT INTO volumes (vol, name, uuid, block_size) \
                     VALUES ($1, 'janitor-fixture', 'janitor-fixture', 8192)",
                    &[&volume_id],
                )
                .await
                .unwrap();
            client
                .execute(
                    "INSERT INTO metadata_state (vol, metadata_format_version, version, snapshot,
                        checkpoint_sha256, checkpoint_publication_state, checkpoint_generation)
                     VALUES ($1, $2, 0, ''::bytea, decode(repeat('00', 32), 'hex'), 'pending', 0)",
                    &[
                        &volume_id,
                        &(studiofs_meta::schema::CURRENT_FORMAT_VERSION as i16),
                    ],
                )
                .await
                .unwrap();
            studiofs_meta::pg_engine::insert_initial_volume_protocol(
                &client,
                volume_id,
                "test fixture",
            )
            .await
            .unwrap();
            drop(client);
            let _ = connection_task.await;
        }
        let run_db_path = db_path.clone();
        let result = tokio::task::spawn_blocking(move || {
            let mut holder = hold_lock.then(|| {
                let mut session = JanitorMetadataSession::open(&run_db_path).unwrap();
                assert!(session.try_acquire_global_janitor_lock().unwrap());
                session
            });
            let result = run(JanitorRunRequest {
                name: "janitor-fixture".to_string(),
                meta_dir,
                options: JanitorOptions {
                    cache_dir: None,
                    dry_run: false,
                    loop_mode: false,
                    interval_minutes: 30,
                    skip_newer_minutes: 0,
                    max_deletes: 1,
                    max_scan_entries: None,
                    max_runtime_minutes: None,
                    s3_requests_per_second: 4,
                    full_scan: false,
                    output: JanitorOutput::Text,
                },
            });
            if let Some(session) = holder.as_mut() {
                session.release_global_janitor_lock().unwrap();
            }
            result
        })
        .await
        .unwrap();
        server.abort();
        let _ = server.await;
        FailClosedRun {
            result,
            s3_requests: fake.list_requests.load(Ordering::Relaxed)
                + fake.head_requests.load(Ordering::Relaxed)
                + fake.delete_requests.load(Ordering::Relaxed)
                + fake.multi_delete_requests.load(Ordering::Relaxed),
            metadata_unchanged: std::fs::read(&db_path).unwrap() == before,
        }
    }

    #[tokio::test]
    async fn janitor_run_unreachable_postgres_fails_closed_without_s3_requests() {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let url = format!("postgresql://janitor:leak-canary@127.0.0.1:{port}/studiofs");
        let run = run_postgres_fixture_once(url, false).await;
        let error = format!("{:#}", run.result.unwrap_err());

        assert!(error.contains("backend_unavailable"), "{error}");
        assert!(!error.contains("leak-canary"), "{error}");
        assert_eq!(run.s3_requests, 0);
        assert!(run.metadata_unchanged);
    }

    #[tokio::test]
    async fn janitor_run_silent_postgres_times_out_without_s3_requests() {
        // Accepts TCP but never speaks the protocol, so only the bounded connect timeout ends it.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!(
            "postgresql://janitor@{}/studiofs",
            listener.local_addr().unwrap()
        );
        let started = Instant::now();
        let run = run_postgres_fixture_once(url, false).await;
        drop(listener);
        let error = format!("{:#}", run.result.unwrap_err());

        assert!(error.contains("backend_unavailable"), "{error}");
        assert!(started.elapsed() < Duration::from_secs(60));
        assert_eq!(run.s3_requests, 0);
        assert!(run.metadata_unchanged);
    }

    #[tokio::test]
    #[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
    async fn janitor_run_lock_busy_skips_cycle_without_s3_requests() {
        let schema = live_postgres_schema().expect("create isolated PostgreSQL schema");
        let run = run_postgres_fixture_once(schema.dsn().to_owned(), true).await;

        let error = run.result.unwrap_err();
        let exit = error
            .downcast_ref::<crate::cli::CommandExit>()
            .expect("busy global lock maps to a typed command exit");
        assert_eq!(exit.code, 3);
        assert_eq!(run.s3_requests, 0);
        assert!(run.metadata_unchanged);
    }

    #[test]
    fn janitor_parses_flags_and_defaults() {
        let cli = crate::cli::parse_for_test(&[
            "janitor",
            "vol",
            "--cache-dir",
            "D:\\cache\\studiofs",
            "--dry-run",
            "--loop",
            "--interval-minutes",
            "45",
            "--skip-newer-minutes",
            "20",
            "--max-deletes",
            "600",
        ])
        .unwrap();

        match cli.command {
            crate::cli::Commands::Janitor(JanitorArgs {
                name,
                cache_dir,
                dry_run,
                r#loop,
                interval_minutes,
                skip_newer_minutes,
                max_deletes,
                max_scan_entries,
                max_runtime_minutes,
                s3_requests_per_second,
                full_scan,
                ..
            }) => {
                assert_eq!(name, "vol");
                assert_eq!(cache_dir, Some(PathBuf::from("D:\\cache\\studiofs")));
                assert!(dry_run);
                assert!(r#loop);
                assert_eq!(interval_minutes, 45);
                assert_eq!(skip_newer_minutes, 20);
                assert_eq!(max_deletes, 600);
                assert_eq!(max_scan_entries, None);
                assert_eq!(max_runtime_minutes, None);
                assert_eq!(s3_requests_per_second, 4);
                assert!(!full_scan);
            }
            other => panic!("expected Janitor, got {other:?}"),
        }
    }

    #[test]
    fn janitor_budget_and_scan_flags_parse_and_reject_conflicts() {
        let cli = crate::cli::parse_for_test(&[
            "janitor",
            "vol",
            "--max-scan-entries",
            "10000",
            "--max-runtime-minutes",
            "30",
        ])
        .unwrap();
        let crate::cli::Commands::Janitor(args) = cli.command else {
            panic!("expected Janitor");
        };
        assert_eq!(args.max_scan_entries, Some(10_000));
        assert_eq!(args.max_runtime_minutes, Some(30));

        let serial =
            crate::cli::parse_for_test(&["janitor", "vol", "--s3-requests-per-second", "1"])
                .unwrap();
        let crate::cli::Commands::Janitor(serial) = serial.command else {
            panic!("expected Janitor");
        };
        assert_eq!(serial.s3_requests_per_second, 1);

        for flag in [
            "--max-deletes",
            "--max-scan-entries",
            "--max-runtime-minutes",
            "--s3-requests-per-second",
        ] {
            assert!(
                crate::cli::parse_for_test(&["janitor", "vol", flag, "0"]).is_err(),
                "{flag} 0 must be rejected"
            );
        }
        assert!(
            crate::cli::parse_for_test(&["janitor", "vol", "--s3-requests-per-second", "33"])
                .is_err(),
            "a request rate above the supported maximum must be rejected"
        );
        for removed in ["--pg-concurrency", "--s3-concurrency", "--reset-scan"] {
            assert!(
                crate::cli::parse_for_test(&["janitor", "vol", removed, "1"]).is_err(),
                "{removed} no longer exists"
            );
        }
        for flag in ["--max-scan-entries", "--max-runtime-minutes"] {
            assert!(
                crate::cli::parse_for_test(&["janitor", "vol", "--loop", flag, "5"]).is_ok(),
                "{flag} should be resumable in loop mode"
            );
        }
        assert!(crate::cli::parse_for_test(&["janitor", "vol", "--full-scan"]).is_ok());
    }

    #[test]
    fn janitor_start_banner_omits_local_cache_when_not_requested() {
        let lines = build_start_banner_lines(JanitorStartBanner {
            name: "test",
            dry_run: false,
            endpoint: "https://s3.example",
            bucket: "studiofs",
            prefix: "test/objects/",
            local_cache_report: None,
            skip_newer_minutes: 1,
            max_deletes: 100_000,
            s3_requests_per_second: 4,
        });

        assert_eq!(
            lines,
            vec![
                "Janitor started for 'test'".to_string(),
                "  Mode:       delete".to_string(),
                "  Storage:    https://s3.example / studiofs".to_string(),
                "  Prefix:     test/objects/".to_string(),
                "  Scope:      remote objects only".to_string(),
                "  Grace:      1 minute".to_string(),
                "  Max delete: 100000".to_string(),
                "  S3 rate:    <= 4 HTTP requests/second".to_string(),
            ]
        );
        assert!(
            lines.iter().all(|line| !line.contains("Cache")),
            "default janitor banner should not mention local cache paths"
        );
    }

    #[test]
    fn janitor_inspects_local_runtime_via_generic_backend_api() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let meta_dir = temp.path().join("meta");
        let cache_base = temp.path().join("cache-root");
        let volume_uuid = "de305d54-75b4-431b-adb2-eb6b9e546014";
        std::fs::create_dir_all(&meta_dir).unwrap();

        let cache_root = cache_base.join(volume_uuid);
        let backend = studiofs_cache::open_local_payload_backend_with_budget(
            &cache_root,
            volume_uuid,
            4 * 1024 * 1024,
        )
        .unwrap()
        .backend;
        backend.put(11, b"dirty", false).unwrap();
        backend.put(22, b"uploaded", true).unwrap();
        backend.sync_data().unwrap();
        backend.mark_uploading(22).unwrap();
        backend.mark_uploaded(22).unwrap();
        drop(backend);

        let (inspected_path, detection, local_cache_state) =
            inspect_local_cache_runtime(&meta_dir, Some(cache_base.as_path()), volume_uuid)
                .unwrap();

        assert_eq!(inspected_path, cache_root);
        assert_eq!(
            detection
                .as_ref()
                .and_then(LocalPayloadRuntimeDetection::runtime_backend),
            Some(LocalPayloadBackendKind::Current)
        );
        assert_eq!(
            local_cache_state,
            Some(JanitorLocalCacheState { pending_uploads: 1 })
        );
    }

    #[test]
    fn janitor_local_cache_inspection_is_best_effort_when_backend_is_locked() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let meta_dir = temp.path().join("meta");
        let cache_base = temp.path().join("cache-root");
        let volume_uuid = "de305d54-75b4-431b-adb2-eb6b9e546014";
        std::fs::create_dir_all(&meta_dir).unwrap();

        let cache_root = cache_base.join(volume_uuid);
        let _backend_guard = studiofs_cache::open_local_payload_backend_with_budget(
            &cache_root,
            volume_uuid,
            4 * 1024 * 1024,
        )
        .unwrap();

        let (inspected_path, detection, local_cache_state) =
            inspect_local_cache_runtime(&meta_dir, Some(cache_base.as_path()), volume_uuid)
                .unwrap();

        assert_eq!(inspected_path, cache_root);
        assert_eq!(
            detection
                .as_ref()
                .and_then(LocalPayloadRuntimeDetection::runtime_backend),
            Some(LocalPayloadBackendKind::Current)
        );
        assert_eq!(
            local_cache_state, None,
            "janitor should warn and continue when the local backend cannot be opened"
        );
    }

    #[test]
    fn janitor_local_cache_inspection_does_not_provision_missing_runtime_paths() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let meta_dir = temp.path().join("meta");
        let cache_base = temp.path().join("cache-root");
        let volume_uuid = "de305d54-75b4-431b-adb2-eb6b9e546014";
        std::fs::create_dir_all(&meta_dir).unwrap();

        let cache_root = cache_base.join(volume_uuid);
        let layout = LocalPayloadLayout::from_cache_root(&cache_root);
        std::fs::create_dir_all(&layout.index_dir).unwrap();

        let (inspected_path, detection, local_cache_state) =
            inspect_local_cache_runtime(&meta_dir, Some(cache_base.as_path()), volume_uuid)
                .unwrap();

        assert_eq!(inspected_path, cache_root);
        assert_eq!(
            detection
                .as_ref()
                .and_then(LocalPayloadRuntimeDetection::runtime_backend),
            None
        );
        assert_eq!(local_cache_state, None);
        assert!(
            !layout.payload_objects_dir.exists(),
            "janitor inspection should not provision missing runtime directories"
        );
        assert!(
            layout.index_dir.exists(),
            "the seeded partial runtime directory should stay intact"
        );
        assert!(
            !layout.upload_stage_objects_dir.exists(),
            "janitor inspection should not provision the upload directory as a side effect"
        );
        assert!(
            !layout.tmp_dir.exists(),
            "janitor inspection should not create tmp directories as a side effect"
        );
    }

    async fn listed_files(
        store: &OpenDalJanitorStore,
        prefix: &str,
        after: Option<&str>,
    ) -> Vec<String> {
        let mut listing = store.list(prefix, after).await.unwrap();
        let mut files = Vec::new();
        while let Some(entry) = listing.next_entry().await.unwrap() {
            if entry.is_file {
                files.push(entry.key);
            } else {
                eprintln!(
                    "live listing directory entry prefix={prefix} key={}",
                    entry.key
                );
            }
        }
        files
    }

    struct GatedDeleteStore {
        inner: OpenDalJanitorStore,
        first_delete: tokio::sync::Mutex<
            Option<(
                tokio::sync::oneshot::Sender<()>,
                tokio::sync::oneshot::Receiver<()>,
            )>,
        >,
    }

    struct LiveS3Config<'a> {
        endpoint: &'a str,
        bucket: &'a str,
        access_key: &'a str,
        secret_key: &'a str,
        region: &'a str,
        prefix: &'a str,
    }

    impl JanitorObjectStore for GatedDeleteStore {
        type Listing = JanitorLister;

        async fn list(
            &self,
            prefix: &str,
            after_key: Option<&str>,
        ) -> anyhow::Result<Self::Listing> {
            self.inner.list(prefix, after_key).await
        }

        async fn last_modified(&self, key: &str) -> anyhow::Result<Option<SystemTime>> {
            self.inner.last_modified(key).await
        }

        async fn stat_key(
            &self,
            key: &str,
        ) -> anyhow::Result<studiofs_data::janitor::JanitorKeyStat> {
            self.inner.stat_key(key).await
        }

        async fn delete(&self, key: &str) -> Result<(), JanitorDeleteError> {
            if let Some((entered, release)) = self.first_delete.lock().await.take() {
                let _ = entered.send(());
                let _ = release.await;
            }
            self.inner.delete(key).await
        }
    }

    fn run_live_postgres_cycle<S: JanitorObjectStore + Send + 'static>(
        db_path: PathBuf,
        store: S,
        volume_uuid: String,
        endpoint: String,
        bucket: String,
        prefix: String,
        cancel: CancellationToken,
    ) -> anyhow::Result<pipeline::JanitorStats> {
        let mut metadata = JanitorMetadataSession::open(db_path)?;
        anyhow::ensure!(
            metadata.try_acquire_global_janitor_lock()?,
            "PostgreSQL janitor lock was unexpectedly busy"
        );
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?;
        let scope = JanitorSweepScope {
            volume_uuid: &volume_uuid,
            endpoint: &endpoint,
            bucket: &bucket,
            data_prefix: &prefix,
            listing_strategy: "start_after",
        };

        with_acquired_global_janitor_lock(&mut metadata, |metadata| {
            metadata.validate_protection()?;
            let checkpoint = metadata.load_sweep_checkpoint(scope, true)?;
            runtime.block_on(run_one_cycle_resumable(
                JanitorCycleContext {
                    store: &store,
                    prefix: &prefix,
                    dry_run: false,
                    skip_newer_than_secs: 0,
                    budget: RunBudget {
                        max_deletes: 1,
                        max_scan_entries: None,
                        max_runtime: None,
                        cancel,
                        progress: None,
                    },
                    metadata,
                },
                checkpoint,
                &scope,
                true,
            ))
        })
    }

    fn live_postgres_schema() -> anyhow::Result<PgTestSchema> {
        let dsn = test_env("STUDIOFS_TEST_PG_DSN")
            .context("STUDIOFS_TEST_PG_DSN must be set (environment or workspace .env)")?;
        PgTestSchema::new(&dsn)
    }

    fn live_test_volume_id() -> i64 {
        // Advisory locks are scoped to the database and keyed by volume ID.
        1_i64 << 48 | (uuid::Uuid::new_v4().as_u128() >> 80) as i64
    }

    async fn create_live_postgres_janitor_fixture(
        postgres_url: &str,
        s3: &LiveS3Config<'_>,
        client_root: &std::path::Path,
        object_id: u64,
    ) -> anyhow::Result<(i64, PathBuf, studiofs_meta::schema::FormatInfo)> {
        use studiofs_meta::schema::{
            CURRENT_FORMAT_VERSION, DEFAULT_BLOCK_SIZE, ENCRYPTION_KEY_LENGTH, EncryptionConfig,
            FormatInfo, MetadataBackend, MetadataConfig, PostgresConfig,
        };

        let (mut client, connection) =
            tokio_postgres::connect(postgres_url, tokio_postgres::NoTls).await?;
        let connection_task = tokio::spawn(connection);
        studiofs_meta::pg_engine::schema::ensure_studiofs_pg_schema_committed(&mut client).await?;

        let run_id = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)?
            .as_nanos();
        let name = format!("janitor-{run_id}");
        let uuid = uuid::Uuid::new_v4().to_string();
        let volume_id = live_test_volume_id();
        client
            .execute(
                "INSERT INTO volumes (vol, name, uuid, block_size) VALUES ($1, $2, $3, $4)",
                &[&volume_id, &name, &uuid, &(DEFAULT_BLOCK_SIZE as i32)],
            )
            .await?;
        let metadata = MetadataConfig {
            redis: None,
            backend: MetadataBackend::Postgres,
            postgres: Some(PostgresConfig {
                url: postgres_url.to_string(),
                volume_id,
            }),
            ..MetadataConfig::default()
        };
        let format_info = FormatInfo {
            format_version: CURRENT_FORMAT_VERSION,
            name,
            uuid,
            endpoint: s3.endpoint.to_string(),
            bucket: s3.bucket.to_string(),
            access_key: s3.access_key.to_string(),
            secret_key: s3.secret_key.to_string(),
            region: s3.region.to_string(),
            data_prefix: s3.prefix.to_string(),
            metadata,
            encryption: EncryptionConfig::new([0; ENCRYPTION_KEY_LENGTH]),
            block_size: DEFAULT_BLOCK_SIZE,
        };
        let format_info_bytes = serde_json::to_vec(&format_info)?;
        let checkpoint_sha256 = vec![0_u8; 32];
        client
            .execute(
                "INSERT INTO metadata_state (vol, metadata_format_version, version, checkpoint_version, snapshot, checkpoint_sha256, format_info, checkpoint_publication_state, checkpoint_generation) VALUES ($1, $2, 0, 0, $3, $4, $5, 'published', 1)",
                &[&volume_id, &(CURRENT_FORMAT_VERSION as i16), &Vec::<u8>::new(), &checkpoint_sha256, &format_info_bytes],
            )
            .await?;
        studiofs_meta::pg_engine::insert_initial_volume_protocol(
            &client,
            volume_id,
            "test fixture",
        )
        .await?;
        client
            .execute(
                "INSERT INTO snapshot_reachability_bootstrap (vol, initialized_version) VALUES ($1, 0)",
                &[&volume_id],
            )
            .await?;
        let object_id = i64::try_from(object_id)?;
        client
            .execute(
                "INSERT INTO snapshot_payload_gc_candidates (vol, object_id, eligible_at) VALUES ($1, $2, clock_timestamp() - interval '1 hour')",
                &[&volume_id, &object_id],
            )
            .await?;
        connection_task.abort();

        // The generated volume name also isolates the bucket ownership marker.
        let meta_dir =
            crate::cli::utils::default_meta_dir_in_client_root(client_root, &format_info.name)?;
        std::fs::create_dir_all(&meta_dir)?;
        let db_path = meta_dir.join(format!("{}.db", format_info.name));
        let engine = RedbMetaEngine::open(&db_path)?;
        engine.set_format_info(&format_info)?;
        engine.init_root(0, 0)?;
        let next_event_seq = engine.get_counter(studiofs_meta::schema::counters::NEXT_EVENT_SEQ)?;
        engine.set_counter(
            studiofs_meta::schema::counters::LOCAL_PG_FLUSHED_EVENT_SEQ,
            next_event_seq,
        )?;
        drop(engine);
        Ok((volume_id, db_path, format_info))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires local STUDIOFS_TEST_PG_DSN and a live STUDIOFS_S3_* bucket"]
    async fn live_cli_dry_run_keeps_eligible_candidate_and_object() -> anyhow::Result<()> {
        let schema = live_postgres_schema()?;
        let postgres_url = schema.dsn();
        let env = |key: &str, default: &str| test_env(key).unwrap_or_else(|| default.to_string());
        let endpoint = env("STUDIOFS_S3_ENDPOINT", "http://127.0.0.1:9000");
        let bucket = env("STUDIOFS_S3_BUCKET", "studiofs-test");
        let access_key = env("STUDIOFS_S3_ACCESS_KEY", "studiofs");
        let secret_key = env("STUDIOFS_S3_SECRET_KEY", "studiofs123");
        let region = env("STUDIOFS_S3_REGION", "us-east-1");
        let object_id = u64::try_from(
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)?
                .as_nanos()
                % u128::try_from(i64::MAX)?,
        )?;
        let prefix = format!("janitor-dry-run-{object_id:016x}/objects/");
        let s3 = LiveS3Config {
            endpoint: &endpoint,
            bucket: &bucket,
            access_key: &access_key,
            secret_key: &secret_key,
            region: &region,
            prefix: &prefix,
        };
        let writer = studiofs_data::http::s3_operator(
            S3::default()
                .endpoint(&endpoint)
                .bucket(&bucket)
                .access_key_id(&access_key)
                .secret_access_key(&secret_key)
                .region(&region),
        )?
        // Fixture writes retry temporary S3 errors, as the janitor store does.
        .layer(opendal::layers::RetryLayer::new());
        let key = studiofs_data::object::format_object_key(&prefix, object_id);
        writer.write(&key, b"sample dry-run".to_vec()).await?;
        wait_until_s3_keys_are_past(&writer, std::slice::from_ref(&key)).await?;

        let temp = studiofs_test_support::workspace_target_tempdir("janitor-dry-run-");
        let client_root = temp.path().join("client");
        let (volume_id, _db_path, format_info) =
            create_live_postgres_janitor_fixture(postgres_url, &s3, &client_root, object_id)
                .await?;
        let (client, connection) =
            tokio_postgres::connect(postgres_url, tokio_postgres::NoTls).await?;
        let connection_task = tokio::spawn(connection);
        let object_id_sql = i64::try_from(object_id)?;
        let candidate_before: String = client
            .query_one(
                "SELECT row_to_json(candidate)::text FROM snapshot_payload_gc_candidates AS candidate WHERE vol = $1 AND object_id = $2",
                &[&volume_id, &object_id_sql],
            )
            .await?
            .get(0);
        let state_before: String = client
            .query_one(
                "SELECT concat_ws('|', (SELECT count(*) FROM snapshot_payload_sweep_checkpoints WHERE vol = $1), (SELECT count(*) FROM snapshot_payload_upload_objects WHERE vol = $1), (SELECT count(*) FROM snapshot_payload_upload_watermarks WHERE vol = $1))",
                &[&volume_id],
            )
            .await?
            .get(0);

        let binary = cli_binary()?;
        let output = std::process::Command::new(&binary)
            .args([
                "janitor",
                &format_info.name,
                "--dry-run",
                "--output",
                "jsonl",
                "--full-scan",
                "--skip-newer-minutes",
                "0",
                "--max-deletes",
                "10",
            ])
            .env("STUDIOFS_CLIENT_ROOT", &client_root)
            .output()?;
        anyhow::ensure!(
            output.status.success(),
            "live dry-run CLI exited with {}",
            output.status
        );
        let events: Vec<serde_json::Value> = std::str::from_utf8(&output.stdout)?
            .lines()
            .map(serde_json::from_str)
            .collect::<Result<_, _>>()?;
        let cycle = events
            .iter()
            .find(|event| event["event"] == "cycle")
            .expect("JSONL cycle event");
        let summary = events
            .iter()
            .find(|event| event["event"] == "summary")
            .expect("JSONL final summary");
        assert_eq!(cycle["would_delete"], 1);
        assert_eq!(cycle["delete_attempted"], 0);
        assert_eq!(cycle["delete_confirmed"], 0);
        assert_eq!(summary["outcome"], "complete");
        assert_eq!(summary["exit_code"], 0);

        let partial = std::process::Command::new(&binary)
            .args([
                "janitor",
                &format_info.name,
                "--dry-run",
                "--output",
                "jsonl",
                "--full-scan",
                "--skip-newer-minutes",
                "0",
                "--max-deletes",
                "1",
            ])
            .env("STUDIOFS_CLIENT_ROOT", &client_root)
            .output()?;
        assert_eq!(partial.status.code(), Some(2));
        let partial_events: Vec<serde_json::Value> = std::str::from_utf8(&partial.stdout)?
            .lines()
            .map(serde_json::from_str)
            .collect::<Result<_, _>>()?;
        let partial_summary = partial_events
            .iter()
            .find(|event| event["event"] == "summary")
            .expect("JSONL partial summary");
        assert_eq!(partial_summary["outcome"], "partial");
        assert_eq!(partial_summary["exit_code"], 2);

        let candidate_after: String = client
            .query_one(
                "SELECT row_to_json(candidate)::text FROM snapshot_payload_gc_candidates AS candidate WHERE vol = $1 AND object_id = $2",
                &[&volume_id, &object_id_sql],
            )
            .await?
            .get(0);
        let state_after: String = client
            .query_one(
                "SELECT concat_ws('|', (SELECT count(*) FROM snapshot_payload_sweep_checkpoints WHERE vol = $1), (SELECT count(*) FROM snapshot_payload_upload_objects WHERE vol = $1), (SELECT count(*) FROM snapshot_payload_upload_watermarks WHERE vol = $1))",
                &[&volume_id],
            )
            .await?
            .get(0);
        assert_eq!(candidate_after, candidate_before);
        assert_eq!(state_after, state_before);
        let object_store =
            OpenDalJanitorStore(studiofs_data::janitor::JanitorObjectStore::from_s3(
                &endpoint,
                &bucket,
                &access_key,
                &secret_key,
                &region,
                32,
            )?);
        assert!(
            listed_files(&object_store, &prefix, None)
                .await
                .contains(&key)
        );

        connection_task.abort();
        writer.delete(&key).await?;
        drop(temp);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires local STUDIOFS_TEST_PG_DSN and a live STUDIOFS_S3_* bucket"]
    async fn cancellation_drains_live_postgres_claim_and_rustfs_delete_before_unlock()
    -> anyhow::Result<()> {
        let schema = live_postgres_schema()?;
        let postgres_url = schema.dsn();
        let env = |key: &str, default: &str| test_env(key).unwrap_or_else(|| default.to_string());
        let endpoint = env("STUDIOFS_S3_ENDPOINT", "http://127.0.0.1:9000");
        let bucket = env("STUDIOFS_S3_BUCKET", "studiofs-test");
        let access_key = env("STUDIOFS_S3_ACCESS_KEY", "studiofs");
        let secret_key = env("STUDIOFS_S3_SECRET_KEY", "studiofs123");
        let region = env("STUDIOFS_S3_REGION", "us-east-1");
        let object_id = u64::try_from(
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)?
                .as_nanos()
                % u128::try_from(i64::MAX)?,
        )?;
        let prefix = format!("janitor-cancellation-{object_id:016x}/objects/");
        let s3 = LiveS3Config {
            endpoint: &endpoint,
            bucket: &bucket,
            access_key: &access_key,
            secret_key: &secret_key,
            region: &region,
            prefix: &prefix,
        };
        let writer = studiofs_data::http::s3_operator(
            S3::default()
                .endpoint(&endpoint)
                .bucket(&bucket)
                .access_key_id(&access_key)
                .secret_access_key(&secret_key)
                .region(&region),
        )?
        // Fixture writes retry temporary S3 errors, as the janitor store does.
        .layer(opendal::layers::RetryLayer::new());
        let store = OpenDalJanitorStore(studiofs_data::janitor::JanitorObjectStore::from_s3(
            &endpoint,
            &bucket,
            &access_key,
            &secret_key,
            &region,
            32,
        )?);
        let key = studiofs_data::object::format_object_key(&prefix, object_id);
        writer.write(&key, b"janitor-cancel".to_vec()).await?;
        wait_until_s3_keys_are_past(&writer, std::slice::from_ref(&key)).await?;

        let temp = studiofs_test_support::workspace_target_tempdir("janitor-live-");
        let (volume_id, db_path, format_info) =
            create_live_postgres_janitor_fixture(postgres_url, &s3, temp.path(), object_id).await?;
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let gated_store = GatedDeleteStore {
            inner: store,
            first_delete: tokio::sync::Mutex::new(Some((entered_tx, release_rx))),
        };
        // Connect and open the competing session before the gate: the held DELETE runs under
        // the 1 s test DELETE timeout, so only the claim query and lock probe may run inside it.
        let (client, connection) =
            tokio_postgres::connect(postgres_url, tokio_postgres::NoTls).await?;
        let connection_task = tokio::spawn(connection);
        let mut competing = tokio::task::spawn_blocking({
            let db_path = db_path.clone();
            move || JanitorMetadataSession::open(db_path)
        })
        .await??;
        let cancellation = CancellationToken::new();
        let worker = tokio::task::spawn_blocking({
            let db_path = db_path.clone();
            let volume_uuid = format_info.uuid.clone();
            let prefix = prefix.clone();
            let endpoint = endpoint.clone();
            let bucket = bucket.clone();
            let cancellation = cancellation.clone();
            move || {
                run_live_postgres_cycle(
                    db_path,
                    gated_store,
                    volume_uuid,
                    endpoint,
                    bucket,
                    prefix,
                    cancellation,
                )
            }
        });

        tokio::time::timeout(Duration::from_secs(30), entered_rx)
            .await
            .context("timed out waiting for the live DELETE to be admitted")??;
        let claim = client
            .query_one(
                "SELECT state, reconcile_owner IS NOT NULL, reconcile_lease_expires_at > clock_timestamp() FROM snapshot_payload_upload_objects WHERE vol = $1 AND object_id = $2",
                &[&volume_id, &(object_id as i64)],
            )
            .await?;
        assert_eq!(claim.get::<_, String>(0), "delete_pending");
        assert!(claim.get::<_, bool>(1));
        assert!(claim.get::<_, bool>(2));
        cancellation.cancel();
        assert!(
            !tokio::task::spawn_blocking(move || competing.try_acquire_global_janitor_lock())
                .await??
        );
        release_tx
            .send(())
            .expect("release the admitted RustFS delete");
        let stats = tokio::time::timeout(Duration::from_secs(60), worker)
            .await
            .context("timed out waiting for the admitted RustFS delete to drain")???;
        connection_task.abort();
        assert_eq!(stats.outcome, CycleOutcome::Cancelled);
        assert_eq!(stats.claims, 1);
        assert_eq!(stats.claim_finishes, 1);
        assert_eq!(stats.deleted, 1);
        let restart_store =
            OpenDalJanitorStore(studiofs_data::janitor::JanitorObjectStore::from_s3(
                &endpoint,
                &bucket,
                &access_key,
                &secret_key,
                &region,
                32,
            )?);
        assert!(listed_files(&restart_store, &prefix, None).await.is_empty());
        let restarted = tokio::task::spawn_blocking({
            let db_path = db_path.clone();
            let volume_uuid = format_info.uuid.clone();
            let prefix = prefix.clone();
            let endpoint = endpoint.clone();
            let bucket = bucket.clone();
            move || {
                run_live_postgres_cycle(
                    db_path,
                    restart_store,
                    volume_uuid,
                    endpoint,
                    bucket,
                    prefix,
                    CancellationToken::new(),
                )
            }
        })
        .await??;
        assert_eq!(restarted.claims, 0);
        assert_eq!(restarted.queued_candidates_scanned, 0);

        let (client, connection) =
            tokio_postgres::connect(postgres_url, tokio_postgres::NoTls).await?;
        let connection_task = tokio::spawn(connection);
        let acknowledged: bool = client
            .query_one(
                "SELECT acknowledged_at IS NOT NULL FROM snapshot_payload_gc_candidates WHERE vol = $1 AND object_id = $2",
                &[&volume_id, &(object_id as i64)],
            )
            .await?
            .get(0);
        assert!(acknowledged);
        connection_task.abort();
        drop(temp);
        Ok(())
    }

    /// Live check: S3 `start_after` resume, partial hex prefixes without a
    /// trailing `/`, and repeated one-entry runs of the resumable listing.
    /// Reads an ignored-test setting from the process environment, then the workspace `.env`.
    fn test_env(key: &str) -> Option<String> {
        let non_empty = |value: &String| !value.trim().is_empty();
        std::env::var(key).ok().filter(non_empty).or_else(|| {
            dotenvy::from_path_iter(studiofs_test_support::workspace_root().join(".env"))
                .ok()?
                .filter_map(Result::ok)
                .find_map(|(name, value)| (name == key).then_some(value))
                .filter(non_empty)
        })
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires live S3 backend with an existing bucket (STUDIOFS_S3_* in environment or .env)"]
    async fn live_s3_resumable_listing_covers_every_object() {
        let env = |key: &str, default: &str| test_env(key).unwrap_or_else(|| default.to_string());
        let endpoint = env("STUDIOFS_S3_ENDPOINT", "http://127.0.0.1:9000");
        let bucket = env("STUDIOFS_S3_BUCKET", "studiofs-test");
        let access_key = env("STUDIOFS_S3_ACCESS_KEY", "studiofs");
        let secret_key = env("STUDIOFS_S3_SECRET_KEY", "studiofs123");
        let region = env("STUDIOFS_S3_REGION", "us-east-1");
        let writer = studiofs_data::http::s3_operator(
            S3::default()
                .endpoint(&endpoint)
                .bucket(&bucket)
                .access_key_id(&access_key)
                .secret_access_key(&secret_key)
                .region(&region),
        )
        .unwrap()
        // Fixture writes retry temporary S3 errors, as the janitor store does.
        .layer(opendal::layers::RetryLayer::new());
        let store = OpenDalJanitorStore(
            studiofs_data::janitor::JanitorObjectStore::from_s3(
                &endpoint,
                &bucket,
                &access_key,
                &secret_key,
                &region,
                // Keep each gated HEAD well below the cfg(test) 1 s HEAD timeout.
                32,
            )
            .unwrap(),
        );
        let ids = [0x1_0000_u64, 0x2_0000, 0x1_0001, 0x5_abcd];
        let run_id = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_nanos();

        for strategy in ["start_after"] {
            let root = format!("janitor-listing-{run_id}-{strategy}/objects/");
            let foreign = format!("{root}not-canonical");
            let mut keys = vec![foreign.clone()];
            for id in ids {
                keys.push(studiofs_data::object::format_object_key(&root, id));
                keys.push(studiofs_data::object::format_object_fragment_key(
                    &root, id, 0,
                ));
            }
            keys.sort();
            for key in &keys {
                writer.write(key, b"x".to_vec()).await.unwrap();
            }
            wait_until_s3_keys_are_past(&writer, &keys).await.unwrap();

            assert_eq!(listed_files(&store, &root, None).await, keys);
            // Resume strictly after a key, even when directory entries are synthesized.
            assert_eq!(listed_files(&store, &root, Some(&keys[1])).await, keys[2..]);
            // Shard and object-ID cursors are key prefixes, not `/`-terminated directories.
            let shard: Vec<_> = keys
                .iter()
                .filter(|key| key.starts_with(&format!("{root}0000/")))
                .cloned()
                .collect();
            assert_eq!(shard.len(), 4);
            assert_eq!(
                listed_files(&store, &format!("{root}0000"), None).await,
                shard
            );
            assert_eq!(
                listed_files(&store, &format!("{root}0000/000000000001"), None).await,
                shard[..2]
            );
            assert!(
                listed_files(&store, &format!("{root}00000"), None)
                    .await
                    .is_empty()
            );

            let mut metadata = FakeJanitorMetadata::eligible();
            let mut completed = false;
            let mut skipped = (0_u64, 0_u64, 0_u64);
            for _ in 0..2_000 {
                let checkpoint = metadata
                    .sweep_checkpoint
                    .clone()
                    .unwrap_or_else(sweep_checkpoint);
                let budget = RunBudget {
                    max_deletes: 100,
                    max_scan_entries: Some(1),
                    max_runtime: None,
                    cancel: CancellationToken::new(),
                    progress: None,
                };
                let stats = run_one_cycle_resumable(
                    JanitorCycleContext {
                        store: &store,
                        prefix: &root,
                        dry_run: false,
                        skip_newer_than_secs: 0,
                        budget,
                        metadata: &mut metadata,
                    },
                    checkpoint,
                    &sweep_scope(),
                    true,
                )
                .await
                .unwrap();
                assert!(stats.initial_listing_entries <= 1);
                skipped.0 += stats.skipped_young;
                skipped.1 += stats.skipped_unknown_age;
                skipped.2 += stats.delete_errors;
                if stats.scan_complete {
                    completed = true;
                    break;
                }
            }
            assert!(
                completed,
                "{strategy}: one-entry runs never completed the sweep"
            );
            let mut claims = metadata.claims.clone();
            claims.sort_unstable();
            let mut expected = ids.to_vec();
            expected.sort_unstable();
            assert_eq!(
                claims, expected,
                "{strategy}: every orphan must be claimed once (young, unknown_age, delete_errors) = {skipped:?}"
            );
            assert_eq!(
                listed_files(&store, &root, None).await,
                vec![foreign.clone()]
            );
            writer.delete(&foreign).await.unwrap();
        }
    }

    #[tokio::test]
    async fn janitor_marker_guard_handles_live_and_dry_run_modes() {
        let raw = opendal::Operator::new(opendal::services::Memory::default()).unwrap();
        let make_format = |uuid: &str| {
            studiofs_meta::FormatInfo::new(
                "vol".into(),
                uuid.into(),
                studiofs_meta::FormatInfoDataStore {
                    endpoint: "https://storage.example".into(),
                    bucket: "bucket-demo".into(),
                    access_key: "ak".into(),
                    secret_key: "sk".into(),
                    region: "us-east-1".into(),
                },
                4,
            )
            .unwrap()
        };

        let vol_a = make_format("uuid-a");
        let vol_b = make_format("uuid-b");
        let store_a = studiofs_data::DataStore::with_operator_for_test(
            &studiofs_data::DataStoreConfig::from(&vol_a),
            raw.clone(),
        )
        .unwrap();
        let store_b = studiofs_data::DataStore::with_operator_for_test(
            &studiofs_data::DataStoreConfig::from(&vol_b),
            raw.clone(),
        )
        .unwrap();

        // Dry-run accepts missing marker without writing it.
        verify_janitor_volume_marker(&store_a, &vol_a, true)
            .await
            .expect("dry-run janitor should accept missing marker");
        assert_eq!(store_a.read_volume_marker().await.unwrap(), None);

        // Live janitor claims missing marker automatically.
        verify_janitor_volume_marker(&store_a, &vol_a, false)
            .await
            .expect("live janitor should claim missing marker");
        assert_eq!(
            store_a.read_volume_marker().await.unwrap().unwrap().uuid,
            "uuid-a"
        );

        // Both modes accept own marker and refuse a foreign marker.
        verify_janitor_volume_marker(&store_a, &vol_a, false)
            .await
            .expect("live janitor should accept own marker");
        verify_janitor_volume_marker(&store_a, &vol_a, true)
            .await
            .expect("dry-run janitor should accept own marker");

        let err_live = verify_janitor_volume_marker(&store_b, &vol_b, false)
            .await
            .expect_err("live janitor must refuse foreign marker");
        assert!(err_live.to_string().contains("uuid-a"), "{err_live}");
        assert_eq!(classify_error(&err_live), JanitorFailureClass::Terminal);
        let mut breaker = LoopBreaker::default();
        assert!(
            breaker
                .after_cycle(Err(err_live), true, Duration::from_secs(60))
                .is_err(),
            "foreign marker error must terminate --loop mode immediately"
        );

        let err_dry = verify_janitor_volume_marker(&store_b, &vol_b, true)
            .await
            .expect_err("dry-run janitor must refuse foreign marker");
        assert!(err_dry.to_string().contains("uuid-a"), "{err_dry}");
        assert_eq!(classify_error(&err_dry), JanitorFailureClass::Terminal);

        // Malformed marker is also terminal.
        raw.write("vol/.studiofs-volume", b"not-json".to_vec())
            .await
            .unwrap();
        let err_malformed = verify_janitor_volume_marker(&store_a, &vol_a, true)
            .await
            .expect_err("malformed marker must be rejected");
        assert_eq!(
            classify_error(&err_malformed),
            JanitorFailureClass::Terminal
        );
        let mut breaker = LoopBreaker::default();
        assert!(
            breaker
                .after_cycle(Err(err_malformed), true, Duration::from_secs(60))
                .is_err(),
            "malformed marker error must terminate --loop mode immediately"
        );
    }
}
