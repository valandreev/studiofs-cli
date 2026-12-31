use super::result::PhaseWorkReport;
use crate::cli::WRITE_PATH_OBSERVABILITY_FILE;
use anyhow::{Context, Result, anyhow, bail};
use std::future::Future;
use std::path::Path;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use studiofs_vfs::VfsWritePathObservabilitySnapshot;
use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System};
use tokio::fs;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::Semaphore;
use tokio::sync::watch;
use tokio::task::JoinSet;

use super::profiling::{cpu_utilization_percent, process_cpu_time};
use super::progress::{ProgressBar, ProgressCounter};
use super::result::{
    AdvancedMetricsReport, BenchmarkProfileReport, BenchmarkReport, CpuProfileReport,
    MountedBarrierReport, MountedCachedStoreReport, MountedFetchReport,
    MountedLocalFirstReadComparisonReport, MountedLocalFirstReadPhaseReport, MountedMemoryReport,
    MountedObservabilityReport, MountedPortableAllocatorReport, MountedPortablePhaseProfileReport,
    MountedPortableProcessReport, MountedPortableProfileReport, MountedPostUploadIdleReport,
    MountedProcessReport, MountedRuntimeReport, MountedUploadReport, MountedWorkloadShapeReport,
    MountedWriteCallbackReport, MountedWriteDiagnosticsReport, MountedWritePathWindowReport,
    MountedWritebackTimelineReport, MountedWritebackTimelineSampleReport, MountedWriterStateReport,
    OpReport, PublicBenchDuringUploadReadReport, PublicBenchReadMetricsReport, PublicBenchReport,
    PublicBenchUploadDrainReport, PublicBenchWorkloadReport, PublicBenchWriteMetricsReport,
    RuntimeStatsPhaseDeltaReport, SizeClassOpReport, WritePathGateBacklogReport,
    WritePathGateCounterDeltaReport, WritePathGateReport, benchmark_build_metadata,
    benchmark_command_metadata, benchmark_platform_metadata, missing_runtime_stats_report,
    runtime_stats_delta, runtime_stats_report,
};
use super::telemetry::{
    PhaseOperationLog, PhaseTelemetry, build_advanced_metrics, phase_telemetry_to_report,
    stream_reports_from_telemetry,
};

const WRITE_PATH_SNAPSHOT_FRESH_TIMEOUT: Duration = Duration::from_secs(2);
use super::workload::{
    SizeClass, SizeClassBounds, WorkFile, WorkloadPlan, build_access_sequence, build_file_worklist,
    build_work_sizes, classify_size, fill_deterministic_bytes, public_bench_workload,
    split_stream_segments,
};
use super::{BenchmarkConfig, CLEANUP_ATTEMPTS, CLEANUP_RETRY_DELAY};
use studiofs_vfs::{RUNTIME_STATS_FILE_NAME_STR, RuntimeStatsSnapshot, VfsPortableAllocatorStats};

#[derive(Clone, Copy)]
enum PendingUploadTarget {
    Active,
    Idle,
}

impl PendingUploadTarget {
    fn label(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Idle => "idle",
        }
    }

    fn matches(self, pending_uploads: usize, required_pending_uploads: usize) -> bool {
        match self {
            Self::Active => pending_uploads >= required_pending_uploads.max(1),
            Self::Idle => pending_uploads == 0,
        }
    }
}

struct PendingUploadObservation {
    target: PendingUploadTarget,
    observed: bool,
    required_pending_uploads: usize,
    waited: Duration,
    pending_uploads: usize,
}

#[derive(Clone, Copy)]
struct PendingUploadScanContext<'a> {
    metrics_path: Option<&'a Path>,
    expected_publisher_pid: u32,
    upload_dir: Option<&'a Path>,
}

impl PendingUploadScanContext<'_> {
    async fn scan(self) -> Result<usize> {
        scan_pending_uploads(
            self.metrics_path,
            self.expected_publisher_pid,
            self.upload_dir,
        )
        .await
    }
}

const MOUNTED_MEMORY_SAMPLE_INTERVAL: Duration = Duration::from_millis(100);
const OPERATOR_WRITE_THROUGHPUT_TARGET_BYTES_PER_SEC: f64 = 1_000.0 * 1024.0 * 1024.0;
const OPERATOR_RSS_PEAK_TARGET_BYTES: u64 = 2 * 1024 * 1024 * 1024;
const OPERATOR_KNOWN_WRITE_AMPLIFICATION_TARGET: f64 = 1.20;
const MAX_TEST_WRITE_CHUNK_BYTES: usize = 64 * 1024 * 1024;
const PUBLIC_BENCH_LARGE_READ_LIMIT_BYTES: u64 = 1024 * 1024;
const PUBLIC_BENCH_LARGE_HOT_READ_RUNS: usize = 10;
const PUBLIC_BENCH_LARGE_HOT_READ_BEST: usize = 4;
const SIZE_CLASS_SMALL: &str = "small";
const SIZE_CLASS_MEDIUM: &str = "medium";
const SIZE_CLASS_LARGE: &str = "large";
const PHASE_WRITE: &str = "write";
const PHASE_DURING_UPLOAD_READ: &str = "during-upload-read";
const PHASE_FIRST_READ: &str = "first-read";
const PHASE_UPLOAD_DRAIN_WAIT: &str = "upload-drain-wait";
const PHASE_POST_UPLOAD_READ: &str = "post-upload-read";
const PHASE_STAT: &str = "stat";
const PHASE_HOT_READ: &str = "hot-read";
const PHASE_LARGE_HOT_READ_BEST4: &str = "large-hot-read-best4";
const PHASE_PSEUDO_RANDOM_READ: &str = "pseudo-random-read";
const PHASE_SEQUENTIAL_MEDIUM_READ: &str = "sequential-medium-read";
const LEGACY_POST_UPLOAD_READ_FALLBACK_REASON: &str =
    "upload-drain-wait phase missing; using legacy post-upload-read fallback";

struct MeasuredMountedPhaseResult {
    started: Instant,
    started_at: String,
    writes: PhaseTelemetry,
    writes_by_stream: Vec<PhaseTelemetry>,
    writes_wall: Duration,
    writes_cpu: Duration,
    reads: PhaseTelemetry,
    reads_by_stream: Vec<PhaseTelemetry>,
    reads_wall: Duration,
    reads_cpu: Duration,
    stats: PhaseTelemetry,
    stats_wall: Duration,
    write_path_after_write: Option<VfsWritePathObservabilitySnapshot>,
    runtime_stats_after_write: Option<RuntimeStatsSnapshot>,
    runtime_stats_before_read: Option<RuntimeStatsSnapshot>,
    runtime_stats_after_read: Option<RuntimeStatsSnapshot>,
    runtime_stats_after_drain: Option<RuntimeStatsSnapshot>,
    runtime_stats_after_first_read: Option<RuntimeStatsSnapshot>,
    runtime_stats_after_hot_read: Option<RuntimeStatsSnapshot>,
    runtime_stats_after_large_hot: Option<RuntimeStatsSnapshot>,
    runtime_stats_after_pseudo_random_read: Option<RuntimeStatsSnapshot>,
    runtime_stats_after_sequential_medium_read: Option<RuntimeStatsSnapshot>,
    runtime_stats_after_stat: Option<RuntimeStatsSnapshot>,
    runtime_stats_warnings: Vec<String>,
    total_wall: Duration,
    total_cpu: Duration,
    during_upload_observation: Option<PendingUploadObservation>,
    public_read_phases: Option<PublicBenchReadPhaseTelemetry>,
}

struct TimedPhaseTelemetry {
    telemetry: PhaseTelemetry,
    wall: Duration,
    pending_uploads_before: usize,
    pending_uploads_after: usize,
}

struct PublicBenchReadPhaseTelemetry {
    first_read: TimedPhaseTelemetry,
    hot_read: TimedPhaseTelemetry,
    large_hot_read_best4: TimedPhaseTelemetry,
    pseudo_random_read: TimedPhaseTelemetry,
    sequential_medium_read: TimedPhaseTelemetry,
}

struct RuntimeStatsPhaseSnapshots<'a> {
    whole_run_before: &'a RuntimeStatsSnapshot,
    after_write: &'a Option<RuntimeStatsSnapshot>,
    before_read: &'a Option<RuntimeStatsSnapshot>,
    after_read: &'a Option<RuntimeStatsSnapshot>,
    after_drain: &'a Option<RuntimeStatsSnapshot>,
    after_first_read: &'a Option<RuntimeStatsSnapshot>,
    after_hot_read: &'a Option<RuntimeStatsSnapshot>,
    after_large_hot: &'a Option<RuntimeStatsSnapshot>,
    after_pseudo_random_read: &'a Option<RuntimeStatsSnapshot>,
    after_sequential_medium_read: &'a Option<RuntimeStatsSnapshot>,
    after_stat: &'a Option<RuntimeStatsSnapshot>,
}

#[derive(Clone)]
struct MountedWorkloadFiles {
    files: Arc<[WorkFile]>,
    targets: Arc<[Arc<str>]>,
}

impl MountedWorkloadFiles {
    fn new(files: Vec<WorkFile>) -> Self {
        let files: Arc<[WorkFile]> = Arc::from(files);
        let targets = operation_log_targets(&files);
        Self { files, targets }
    }

    fn len(&self) -> usize {
        self.files.len()
    }
}

#[derive(Default)]
struct MountedMemoryAccumulator {
    mount_pid: u32,
    rss_bytes_steady_state: Option<u64>,
    rss_bytes_peak: u64,
    dirty_bytes_steady_state: Option<u64>,
    dirty_bytes_peak: u64,
    staged_bytes_peak: u64,
    dirty_limit_bytes: u64,
}

impl MountedMemoryAccumulator {
    fn new(mount_pid: u32) -> Self {
        Self {
            mount_pid,
            ..Self::default()
        }
    }

    fn observe_rss(&mut self, rss_bytes: u64) {
        self.rss_bytes_steady_state = Some(rss_bytes);
        self.rss_bytes_peak = self.rss_bytes_peak.max(rss_bytes);
    }

    fn observe_dirty_pressure(
        &mut self,
        dirty_bytes: u64,
        dirty_limit_bytes: u64,
        staged_peak_bytes: u64,
    ) {
        self.dirty_bytes_steady_state = Some(dirty_bytes);
        self.dirty_bytes_peak = self.dirty_bytes_peak.max(dirty_bytes);
        self.staged_bytes_peak = self.staged_bytes_peak.max(staged_peak_bytes);
        self.dirty_limit_bytes = self.dirty_limit_bytes.max(dirty_limit_bytes);
    }

    fn into_report(self) -> Option<MountedMemoryReport> {
        if self.rss_bytes_steady_state.is_none() && self.dirty_bytes_steady_state.is_none() {
            return None;
        }
        Some(MountedMemoryReport {
            mount_pid: self.mount_pid,
            rss_bytes_steady_state: self.rss_bytes_steady_state,
            rss_bytes_peak: self.rss_bytes_steady_state.map(|_| self.rss_bytes_peak),
            dirty_bytes_steady_state: self.dirty_bytes_steady_state,
            dirty_bytes_peak: self.dirty_bytes_steady_state.map(|_| self.dirty_bytes_peak),
            staged_bytes_peak: self
                .dirty_bytes_steady_state
                .map(|_| self.staged_bytes_peak),
            dirty_limit_bytes: self
                .dirty_bytes_steady_state
                .map(|_| self.dirty_limit_bytes),
        })
    }
}

#[derive(Clone)]
struct MountedPortablePhaseControl {
    phase_tx: tokio::sync::mpsc::Sender<PhaseBoundary>,
}

struct PhaseBoundary {
    next: String,
    completed: Option<PhaseWorkReport>,
    ready: tokio::sync::oneshot::Sender<()>,
}

impl MountedPortablePhaseControl {
    async fn set_phase(&self, phase: &str) -> Result<()> {
        self.transition(phase, None).await
    }

    async fn finish(&self, telemetry: &PhaseTelemetry) -> Result<()> {
        self.transition("", Some(telemetry.work_report())).await
    }

    async fn transition(&self, next: &str, completed: Option<PhaseWorkReport>) -> Result<()> {
        let (ready, ack) = tokio::sync::oneshot::channel();
        self.phase_tx
            .send(PhaseBoundary {
                next: next.to_owned(),
                completed,
                ready,
            })
            .await
            .map_err(|_| anyhow!("mounted sampler stopped"))?;
        ack.await.context("mounted sampler missed phase boundary")
    }
}

#[derive(Debug, Clone, Copy)]
struct PhaseClock {
    wall: Instant,
    unix_ms: u64,
    runner_cpu: Option<Duration>,
}

impl PhaseClock {
    fn now() -> Self {
        Self {
            wall: Instant::now(),
            unix_ms: unix_ms_now(),
            runner_cpu: process_cpu_time(),
        }
    }
}

#[derive(Debug, Clone)]
struct MountedProcessTelemetrySample {
    observed: PhaseClock,
    rss_bytes: u64,
    virtual_memory_bytes: u64,
    cpu_usage_percent: f64,
    cpu_time_ms: u64,
    disk_read_bytes_total: u64,
    disk_write_bytes_total: u64,
}

#[derive(Default)]
struct MountedPortableProcessAccumulator {
    mount_pid: u32,
    sample_count: u64,
    rss_bytes_steady_state: Option<u64>,
    rss_bytes_peak: u64,
    virtual_memory_bytes_peak: u64,
    cpu_usage_percent_sum: f64,
    cpu_usage_percent_peak: f64,
    first_cpu_time_ms: Option<u64>,
    last_cpu_time_ms: Option<u64>,
    first_disk_read_bytes_total: Option<u64>,
    last_disk_read_bytes_total: Option<u64>,
    first_disk_write_bytes_total: Option<u64>,
    last_disk_write_bytes_total: Option<u64>,
}

impl MountedPortableProcessAccumulator {
    fn new(mount_pid: u32) -> Self {
        Self {
            mount_pid,
            ..Self::default()
        }
    }

    fn observe(&mut self, sample: &MountedProcessTelemetrySample) {
        self.sample_count = self.sample_count.saturating_add(1);
        self.rss_bytes_steady_state = Some(sample.rss_bytes);
        self.rss_bytes_peak = self.rss_bytes_peak.max(sample.rss_bytes);
        self.virtual_memory_bytes_peak = self
            .virtual_memory_bytes_peak
            .max(sample.virtual_memory_bytes);
        self.cpu_usage_percent_sum += sample.cpu_usage_percent;
        self.cpu_usage_percent_peak = self.cpu_usage_percent_peak.max(sample.cpu_usage_percent);
        self.first_cpu_time_ms.get_or_insert(sample.cpu_time_ms);
        self.last_cpu_time_ms = Some(sample.cpu_time_ms);
        self.first_disk_read_bytes_total
            .get_or_insert(sample.disk_read_bytes_total);
        self.last_disk_read_bytes_total = Some(sample.disk_read_bytes_total);
        self.first_disk_write_bytes_total
            .get_or_insert(sample.disk_write_bytes_total);
        self.last_disk_write_bytes_total = Some(sample.disk_write_bytes_total);
    }

    fn into_report(self) -> Option<MountedPortableProcessReport> {
        if self.sample_count == 0 {
            return None;
        }
        Some(MountedPortableProcessReport {
            mount_pid: self.mount_pid,
            sample_count: self.sample_count,
            rss_bytes_steady_state: self.rss_bytes_steady_state,
            rss_bytes_peak: self.rss_bytes_steady_state.map(|_| self.rss_bytes_peak),
            virtual_memory_bytes_peak: Some(self.virtual_memory_bytes_peak),
            cpu_usage_percent_avg: Some(self.cpu_usage_percent_sum / self.sample_count as f64),
            cpu_usage_percent_peak: Some(self.cpu_usage_percent_peak),
            cpu_time_ms_delta: match (self.first_cpu_time_ms, self.last_cpu_time_ms) {
                (Some(first), Some(last)) if self.sample_count >= 2 => last.checked_sub(first),
                _ => None,
            },
            disk_read_bytes_delta: match (
                self.first_disk_read_bytes_total,
                self.last_disk_read_bytes_total,
            ) {
                (Some(first), Some(last)) if self.sample_count >= 2 => last.checked_sub(first),
                _ => None,
            },
            disk_write_bytes_delta: match (
                self.first_disk_write_bytes_total,
                self.last_disk_write_bytes_total,
            ) {
                (Some(first), Some(last)) if self.sample_count >= 2 => last.checked_sub(first),
                _ => None,
            },
        })
    }
}

#[derive(Default)]
struct MountedPortableAllocatorAccumulator {
    latest: Option<VfsPortableAllocatorStats>,
    peak_bytes: u64,
}

impl MountedPortableAllocatorAccumulator {
    fn observe(&mut self, stats: &VfsPortableAllocatorStats) {
        self.peak_bytes = self.peak_bytes.max(stats.peak_bytes);
        self.latest = Some(stats.clone());
    }

    fn into_report(self) -> Option<MountedPortableAllocatorReport> {
        self.latest.map(|latest| MountedPortableAllocatorReport {
            current_bytes: latest.current_bytes,
            peak_bytes: latest.peak_bytes.max(self.peak_bytes),
            allocated_total_bytes: latest.allocated_total_bytes,
            deallocated_total_bytes: latest.deallocated_total_bytes,
            allocation_count: latest.allocation_count,
            deallocation_count: latest.deallocation_count,
            reallocation_count: latest.reallocation_count,
        })
    }
}

#[derive(Default)]
struct MountedPortablePhaseAccumulator {
    work: PhaseWorkReport,
    process: MountedPortableProcessAccumulator,
    allocator: MountedPortableAllocatorAccumulator,
}

impl MountedPortablePhaseAccumulator {
    fn new(mount_pid: u32) -> Self {
        Self {
            work: Default::default(),
            process: MountedPortableProcessAccumulator::new(mount_pid),
            allocator: MountedPortableAllocatorAccumulator::default(),
        }
    }
}

struct MountedPortableTelemetryAccumulator {
    process: MountedPortableProcessAccumulator,
    allocator: MountedPortableAllocatorAccumulator,
    phases: Vec<(String, MountedPortablePhaseAccumulator)>,
}

impl MountedPortableTelemetryAccumulator {
    fn new(mount_pid: u32) -> Self {
        Self {
            process: MountedPortableProcessAccumulator::new(mount_pid),
            allocator: MountedPortableAllocatorAccumulator::default(),
            phases: Vec::new(),
        }
    }

    fn observe_process(&mut self, phase: &str, sample: &MountedProcessTelemetrySample) {
        self.process.observe(sample);
        if let Some(acc) = self.phase(phase) {
            acc.process.observe(sample);
        }
    }

    fn phase(&mut self, phase: &str) -> Option<&mut MountedPortablePhaseAccumulator> {
        if phase.is_empty() {
            return None;
        }
        if self.phases.last().is_none_or(|(name, _)| name != phase) {
            self.phases.push((
                phase.to_owned(),
                MountedPortablePhaseAccumulator::new(self.process.mount_pid),
            ));
        }
        self.phases.last_mut().map(|(_, acc)| acc)
    }

    fn observe_allocator(&mut self, phase: &str, stats: &VfsPortableAllocatorStats) {
        self.allocator.observe(stats);
        if let Some(acc) = self.phase(phase) {
            acc.allocator.observe(stats);
        }
    }

    fn into_report(self) -> Option<MountedPortableProfileReport> {
        if self.process.sample_count == 0 && self.phases.is_empty() {
            return None;
        }
        let mount_pid = self.process.mount_pid;
        let unknown = || MountedPortableProcessReport {
            mount_pid,
            ..Default::default()
        };
        let process = self.process.into_report().unwrap_or_else(unknown);
        let phases = self
            .phases
            .into_iter()
            .map(|(phase, accumulator)| {
                let mut process = accumulator.process.into_report().unwrap_or_else(unknown);
                // Interior samples cannot represent a full phase when either edge was missed.
                if !accumulator.work.process_boundaries_complete {
                    process = MountedPortableProcessReport {
                        sample_count: process.sample_count,
                        ..unknown()
                    };
                }
                process.cpu_usage_percent_avg = process
                    .cpu_time_ms_delta
                    .zip(accumulator.work.wall_ms)
                    .filter(|(_, wall)| *wall > 0.)
                    .map(|(ms, wall)| 100. * ms as f64 / wall);
                MountedPortablePhaseProfileReport {
                    cpu_seconds_per_gib: process
                        .cpu_time_ms_delta
                        .zip(accumulator.work.application_io.as_ref())
                        .filter(|(_, io)| io.bytes > 0)
                        .map(|(ms, io)| ms as f64 / 1000. * (1u64 << 30) as f64 / io.bytes as f64),
                    work: accumulator.work,
                    phase,
                    process,
                    allocator: accumulator.allocator.into_report(),
                }
            })
            .collect();
        Some(MountedPortableProfileReport {
            process,
            allocator: self.allocator.into_report(),
            phases,
        })
    }
}

struct MountedProfileAccumulator {
    memory: MountedMemoryAccumulator,
    portable: MountedPortableTelemetryAccumulator,
    writeback_timeline: MountedWritebackTimelineAccumulator,
}

impl MountedProfileAccumulator {
    fn new(mount_pid: u32) -> Self {
        Self {
            memory: MountedMemoryAccumulator::new(mount_pid),
            portable: MountedPortableTelemetryAccumulator::new(mount_pid),
            writeback_timeline: MountedWritebackTimelineAccumulator::new(1000),
        }
    }

    fn observe_process(&mut self, phase: &str, sample: &MountedProcessTelemetrySample) {
        self.memory.observe_rss(sample.rss_bytes);
        self.portable.observe_process(phase, sample);
    }

    fn observe_snapshot(
        &mut self,
        phase: &str,
        started: u64,
        snapshot: &VfsWritePathObservabilitySnapshot,
    ) {
        if snapshot.publisher_pid != self.portable.process.mount_pid
            || !fresh_at(snapshot.generated_unix_ms, started, unix_ms_now())
        {
            return;
        }
        self.memory.observe_dirty_pressure(
            snapshot.dirty_pressure.total_dirty_bytes as u64,
            snapshot.dirty_pressure.dirty_limit_bytes as u64,
            snapshot.dirty_pressure.staged_peak_bytes as u64,
        );
        if let Some(allocator) = &snapshot.allocator {
            self.portable.observe_allocator(phase, allocator);
        }
        self.writeback_timeline.observe(phase, snapshot);
    }

    fn into_reports(
        self,
    ) -> (
        Option<MountedMemoryReport>,
        Option<MountedPortableProfileReport>,
        Option<MountedWritebackTimelineReport>,
    ) {
        (
            self.memory.into_report(),
            self.portable.into_report(),
            self.writeback_timeline.into_report(),
        )
    }
}

struct MountedWritebackTimelineAccumulator {
    bucket_ms: u64,
    first_generated_unix_ms: Option<u64>,
    previous: Option<VfsWritePathObservabilitySnapshot>,
    active: Option<MountedWritebackTimelineBucket>,
    samples: Vec<MountedWritebackTimelineSampleReport>,
}

impl MountedWritebackTimelineAccumulator {
    fn new(bucket_ms: u64) -> Self {
        Self {
            bucket_ms: bucket_ms.max(1),
            first_generated_unix_ms: None,
            previous: None,
            active: None,
            samples: Vec::new(),
        }
    }

    fn observe(&mut self, phase: &str, snapshot: &VfsWritePathObservabilitySnapshot) {
        let first = *self
            .first_generated_unix_ms
            .get_or_insert(snapshot.generated_unix_ms);
        let Some(previous) = self.previous.as_ref() else {
            self.previous = Some(snapshot.clone());
            return;
        };
        let delta_ms = snapshot
            .generated_unix_ms
            .saturating_sub(previous.generated_unix_ms);
        if delta_ms == 0 {
            return;
        }

        let elapsed_ms = snapshot.generated_unix_ms.saturating_sub(first);
        let bucket_end_ms = elapsed_ms
            .saturating_add(self.bucket_ms - 1)
            .saturating_div(self.bucket_ms)
            .saturating_mul(self.bucket_ms)
            .max(self.bucket_ms);
        if self
            .active
            .as_ref()
            .is_some_and(|active| active.elapsed_ms != bucket_end_ms || active.phase != phase)
            && let Some(active) = self.active.take()
        {
            self.samples.push(active.into_sample());
        }

        self.active
            .get_or_insert_with(|| MountedWritebackTimelineBucket::new(bucket_end_ms, phase))
            .observe_delta(phase, previous, snapshot, delta_ms);
        self.previous = Some(snapshot.clone());
    }

    fn into_report(mut self) -> Option<MountedWritebackTimelineReport> {
        if let Some(active) = self.active.take() {
            self.samples.push(active.into_sample());
        }
        (!self.samples.is_empty()).then_some(MountedWritebackTimelineReport {
            bucket_ms: self.bucket_ms,
            samples: self.samples,
        })
    }
}

struct MountedWritebackTimelineBucket {
    elapsed_ms: u64,
    phase: String,
    duration_ms: u64,
    foreground_write_bytes_delta: u64,
    payload_persist_bytes_delta: u64,
    upload_completed_bytes_delta: u64,
    writer_stack_dirty_bytes: u64,
    pending_persisted_slice_bytes: u64,
    pending_upload_bytes: u64,
    upload_queue_depth: usize,
    active_uploads: usize,
    backpressure_events_delta: u64,
    backpressure_wait_ms_delta: u64,
    soft_throttle_events_delta: u64,
    hard_backpressure_events_delta: u64,
    materialization_calls_delta: u64,
    materialization_total_ms_delta: f64,
    cache_materialize_batches_delta: u64,
    cache_materialize_payloads_delta: u64,
    cache_materialize_bytes_delta: u64,
    local_cache_io_calls_delta: u64,
    local_cache_backend_io_total_ms_delta: f64,
    local_cache_backend_io_cumulative_max_ms: f64,
}

impl MountedWritebackTimelineBucket {
    fn new(elapsed_ms: u64, phase: &str) -> Self {
        Self {
            elapsed_ms,
            phase: phase.to_string(),
            duration_ms: 0,
            foreground_write_bytes_delta: 0,
            payload_persist_bytes_delta: 0,
            upload_completed_bytes_delta: 0,
            writer_stack_dirty_bytes: 0,
            pending_persisted_slice_bytes: 0,
            pending_upload_bytes: 0,
            upload_queue_depth: 0,
            active_uploads: 0,
            backpressure_events_delta: 0,
            backpressure_wait_ms_delta: 0,
            soft_throttle_events_delta: 0,
            hard_backpressure_events_delta: 0,
            materialization_calls_delta: 0,
            materialization_total_ms_delta: 0.0,
            cache_materialize_batches_delta: 0,
            cache_materialize_payloads_delta: 0,
            cache_materialize_bytes_delta: 0,
            local_cache_io_calls_delta: 0,
            local_cache_backend_io_total_ms_delta: 0.0,
            local_cache_backend_io_cumulative_max_ms: 0.0,
        }
    }

    fn observe_delta(
        &mut self,
        phase: &str,
        before: &VfsWritePathObservabilitySnapshot,
        after: &VfsWritePathObservabilitySnapshot,
        delta_ms: u64,
    ) {
        self.phase = phase.to_string();
        self.duration_ms = self.duration_ms.saturating_add(delta_ms);
        self.foreground_write_bytes_delta = self.foreground_write_bytes_delta.saturating_add(
            after
                .winfsp_write_path
                .write_bytes
                .saturating_sub(before.winfsp_write_path.write_bytes),
        );
        self.payload_persist_bytes_delta = self.payload_persist_bytes_delta.saturating_add(
            after
                .payload_burst
                .total_bytes
                .saturating_sub(before.payload_burst.total_bytes),
        );
        self.upload_completed_bytes_delta = self.upload_completed_bytes_delta.saturating_add(
            after
                .upload
                .completed_upload_bytes
                .saturating_sub(before.upload.completed_upload_bytes),
        );
        self.writer_stack_dirty_bytes = after.dirty_pressure.writer_stack_dirty_bytes as u64;
        self.pending_persisted_slice_bytes =
            after.dirty_pressure.pending_persisted_slice_bytes as u64;
        self.pending_upload_bytes = after.dirty_pressure.pending_upload_bytes as u64;
        self.upload_queue_depth = after.upload.pending_uploads;
        self.active_uploads = after.upload.active_uploads;
        self.backpressure_events_delta = self.backpressure_events_delta.saturating_add(
            after
                .write_backpressure
                .events
                .saturating_sub(before.write_backpressure.events),
        );
        self.backpressure_wait_ms_delta = self.backpressure_wait_ms_delta.saturating_add(
            after
                .write_backpressure
                .wait_total_ms
                .saturating_sub(before.write_backpressure.wait_total_ms),
        );
        self.soft_throttle_events_delta = self.soft_throttle_events_delta.saturating_add(
            after
                .write_backpressure
                .soft_throttle_events
                .saturating_sub(before.write_backpressure.soft_throttle_events),
        );
        self.hard_backpressure_events_delta = self.hard_backpressure_events_delta.saturating_add(
            after
                .write_backpressure
                .hard_events
                .saturating_sub(before.write_backpressure.hard_events),
        );
        self.materialization_calls_delta = self.materialization_calls_delta.saturating_add(
            after
                .payload_persist
                .calls
                .saturating_sub(before.payload_persist.calls),
        );
        self.materialization_total_ms_delta +=
            (after.payload_persist.total_ms - before.payload_persist.total_ms).max(0.0);
        self.cache_materialize_batches_delta = self.cache_materialize_batches_delta.saturating_add(
            after
                .cache_pipeline
                .materialize
                .batches
                .saturating_sub(before.cache_pipeline.materialize.batches),
        );
        self.cache_materialize_payloads_delta =
            self.cache_materialize_payloads_delta.saturating_add(
                after
                    .cache_pipeline
                    .materialize
                    .payloads
                    .saturating_sub(before.cache_pipeline.materialize.payloads),
            );
        self.cache_materialize_bytes_delta = self.cache_materialize_bytes_delta.saturating_add(
            after
                .cache_pipeline
                .materialize
                .bytes
                .saturating_sub(before.cache_pipeline.materialize.bytes),
        );
        self.local_cache_io_calls_delta = self.local_cache_io_calls_delta.saturating_add(
            after
                .local_cache_io
                .calls
                .saturating_sub(before.local_cache_io.calls),
        );
        self.local_cache_backend_io_total_ms_delta += (after.local_cache_io.backend_io_total_ms
            - before.local_cache_io.backend_io_total_ms)
            .max(0.0);
        self.local_cache_backend_io_cumulative_max_ms = after.local_cache_io.backend_io_max_ms;
    }

    fn bytes_per_sec(bytes: u64, duration_ms: u64) -> f64 {
        if duration_ms == 0 {
            0.0
        } else {
            bytes as f64 * 1000.0 / duration_ms as f64
        }
    }

    fn into_sample(self) -> MountedWritebackTimelineSampleReport {
        MountedWritebackTimelineSampleReport {
            elapsed_ms: self.elapsed_ms,
            phase: self.phase,
            foreground_write_bytes_per_sec: Self::bytes_per_sec(
                self.foreground_write_bytes_delta,
                self.duration_ms,
            ),
            payload_persist_bytes_per_sec: Self::bytes_per_sec(
                self.payload_persist_bytes_delta,
                self.duration_ms,
            ),
            upload_completed_bytes_per_sec: Self::bytes_per_sec(
                self.upload_completed_bytes_delta,
                self.duration_ms,
            ),
            writer_stack_dirty_bytes: self.writer_stack_dirty_bytes,
            pending_persisted_slice_bytes: self.pending_persisted_slice_bytes,
            pending_upload_bytes: self.pending_upload_bytes,
            upload_queue_depth: self.upload_queue_depth,
            active_uploads: self.active_uploads,
            backpressure_events_delta: self.backpressure_events_delta,
            backpressure_wait_ms_delta: self.backpressure_wait_ms_delta,
            soft_throttle_events_delta: self.soft_throttle_events_delta,
            hard_backpressure_events_delta: self.hard_backpressure_events_delta,
            materialization_calls_delta: self.materialization_calls_delta,
            materialization_total_ms_delta: self.materialization_total_ms_delta,
            cache_materialize_batches_delta: self.cache_materialize_batches_delta,
            cache_materialize_payloads_delta: self.cache_materialize_payloads_delta,
            cache_materialize_bytes_delta: self.cache_materialize_bytes_delta,
            local_cache_io_calls_delta: self.local_cache_io_calls_delta,
            local_cache_backend_io_total_ms_delta: self.local_cache_backend_io_total_ms_delta,
            local_cache_backend_io_cumulative_max_ms: self.local_cache_backend_io_cumulative_max_ms,
        }
    }
}

fn sample_mount_process(
    system: &mut Option<System>,
    pid: Pid,
) -> Option<MountedProcessTelemetrySample> {
    let system = system.as_mut()?;
    system.refresh_processes_specifics(
        ProcessesToUpdate::Some(&[pid]),
        true,
        ProcessRefreshKind::nothing()
            .with_memory()
            .with_cpu()
            .with_disk_usage(),
    );
    // Timestamp the completed refresh before inspecting or forwarding its counters.
    let observed = PhaseClock::now();
    system.process(pid).map(|process| {
        let disk_usage = process.disk_usage();
        MountedProcessTelemetrySample {
            observed,
            rss_bytes: process.memory(),
            virtual_memory_bytes: process.virtual_memory(),
            cpu_usage_percent: process.cpu_usage() as f64,
            cpu_time_ms: process.accumulated_cpu_time(),
            disk_read_bytes_total: disk_usage.total_read_bytes,
            disk_write_bytes_total: disk_usage.total_written_bytes,
        }
    })
}

async fn read_write_path_observability_snapshot(
    metrics_path: &Path,
    expected_publisher_pid: u32,
) -> Result<Option<VfsWritePathObservabilitySnapshot>> {
    match fs::read(metrics_path).await {
        Ok(bytes) => {
            let snapshot = serde_json::from_slice::<VfsWritePathObservabilitySnapshot>(&bytes)
                .context("parse write-path observability snapshot")?;
            if snapshot.publisher_pid != expected_publisher_pid {
                return Ok(None);
            }
            Ok(Some(snapshot))
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err).with_context(|| format!("read {}", metrics_path.display())),
    }
}

fn unix_ms_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}

// Timestamps are truncated to milliseconds. Equality cannot prove publication after the boundary.
fn fresh_at(generated: u64, started: u64, now: u64) -> bool {
    generated > started
        && generated <= now
        && now - generated <= WRITE_PATH_SNAPSHOT_FRESH_TIMEOUT.as_millis() as u64
}

async fn read_snapshot_after(
    path: &Path,
    publisher_pid: u32,
    started_ms: u64,
) -> Result<Option<VfsWritePathObservabilitySnapshot>> {
    Ok(read_write_path_observability_snapshot(path, publisher_pid)
        .await?
        .filter(|s| fresh_at(s.generated_unix_ms, started_ms, unix_ms_now())))
}

async fn read_fresh_write_path_observability_snapshot(
    metrics_path: &Path,
    expected_publisher_pid: u32,
    started_ms: u64,
) -> Result<Option<VfsWritePathObservabilitySnapshot>> {
    let deadline = Instant::now() + WRITE_PATH_SNAPSHOT_FRESH_TIMEOUT;
    loop {
        if let Some(snapshot) =
            read_snapshot_after(metrics_path, expected_publisher_pid, started_ms).await?
        {
            return Ok(Some(snapshot));
        }
        if Instant::now() >= deadline {
            return Ok(None);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[cfg(test)]
fn spawn_mounted_memory_sampler(
    mount_pid: u32,
    metrics_path: Option<&Path>,
) -> (
    watch::Sender<bool>,
    tokio::task::JoinHandle<MountedMemoryAccumulator>,
) {
    let (stop_tx, _phase_control, handle) = spawn_mounted_profile_sampler(mount_pid, metrics_path);
    let handle = tokio::spawn(async move {
        let accumulator = handle
            .await
            .expect("mounted profile sampler task should not panic");
        accumulator.memory
    });
    (stop_tx, handle)
}

fn spawn_mounted_profile_sampler(
    mount_pid: u32,
    metrics_path: Option<&Path>,
) -> (
    watch::Sender<bool>,
    MountedPortablePhaseControl,
    tokio::task::JoinHandle<MountedProfileAccumulator>,
) {
    spawn_mounted_profile_sampler_with(
        mount_pid,
        metrics_path,
        sample_mount_process,
        |path, pid| async move { read_write_path_observability_snapshot(&path, pid).await },
    )
}

fn spawn_mounted_profile_sampler_with<
    F: Future<Output = Result<Option<VfsWritePathObservabilitySnapshot>>> + Send,
>(
    mount_pid: u32,
    metrics_path: Option<&Path>,
    mut sample: impl FnMut(&mut Option<System>, Pid) -> Option<MountedProcessTelemetrySample>
    + Send
    + 'static,
    mut read_snapshot: impl FnMut(std::path::PathBuf, u32) -> F + Send + 'static,
) -> (
    watch::Sender<bool>,
    MountedPortablePhaseControl,
    tokio::task::JoinHandle<MountedProfileAccumulator>,
) {
    let pid = Pid::from_u32(mount_pid);
    let metrics_path = metrics_path.map(Path::to_path_buf);
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let (phase_tx, mut phase_rx) = tokio::sync::mpsc::channel::<PhaseBoundary>(1);
    let phase_control = MountedPortablePhaseControl { phase_tx };
    let mut started = PhaseClock::now();
    let handle = tokio::spawn(async move {
        let mut system = System::new().ok();
        let mut accumulator = MountedProfileAccumulator::new(mount_pid);
        let mut warned_metrics_error = false;

        let mut phase = String::new();
        let mut opening_observed = false;

        loop {
            if let Some(process_sample) = sample(&mut system, pid) {
                accumulator.observe_process(&phase, &process_sample);
            }
            if let Some(metrics_path) = metrics_path.as_deref() {
                match read_snapshot(metrics_path.to_owned(), mount_pid).await {
                    Ok(Some(snapshot)) => {
                        accumulator.observe_snapshot(&phase, started.unix_ms, &snapshot)
                    }
                    Ok(None) => {}
                    Err(error) => {
                        if !warned_metrics_error {
                            tracing::warn!(
                                target: "studiofs.cache.profile",
                                mount_pid,
                                metrics_path = %metrics_path.display(),
                                error = %error,
                                "mounted memory sampler failed to read write-path observability snapshot"
                            );
                            warned_metrics_error = true;
                        }
                    }
                }
            }

            tokio::select! {
                changed = stop_rx.changed() => {
                    if changed.is_err() || *stop_rx.borrow() {
                        break;
                    }
                }
                Some(boundary) = phase_rx.recv() => {
                    // Acknowledge only after sampling both sides, even for sub-interval work.
                    let closing = sample(&mut system, pid);
                    let ended = closing.as_ref().map_or_else(PhaseClock::now, |s| s.observed);
                    if let Some(closing) = &closing {
                        accumulator.observe_process(&phase, closing);
                    }
                    if let Some(acc) = accumulator.portable.phase(&phase) {
                        acc.work = boundary.completed.unwrap_or_default();
                        acc.work.process_boundaries_complete = opening_observed && closing.is_some();
                        acc.work.started_unix_ms = Some(started.unix_ms);
                        acc.work.wall_ms = ended.wall.checked_duration_since(started.wall)
                            .map(|wall|wall.as_secs_f64()*1000.);
                        acc.work.runner_cpu_ms = started.runner_cpu.zip(ended.runner_cpu)
                            .and_then(|(start,end)|end.checked_sub(start))
                            .map(|cpu|cpu.as_secs_f64()*1000.);
                    }
                    if let Some(path) = metrics_path.as_deref()
                        && let Ok(Some(snapshot)) = read_snapshot(path.to_owned(), mount_pid).await
                    {
                        accumulator.observe_snapshot(&phase, started.unix_ms, &snapshot);
                    }
                    // Both ends use the clocks carried by their process observations.
                    phase = boundary.next;
                    let opening = if phase.is_empty() { None } else { sample(&mut system, pid) };
                    opening_observed = opening.is_some();
                    started = opening.as_ref().map_or_else(PhaseClock::now, |s| s.observed);
                    accumulator.writeback_timeline.previous = None;
                    if let Some(opening) = opening {
                        accumulator.observe_process(&phase, &opening);
                    }
                    let _ = boundary.ready.send(());
                }
                _ = tokio::time::sleep(MOUNTED_MEMORY_SAMPLE_INTERVAL) => {}
            }
        }

        if let Some(process_sample) = sample(&mut system, pid) {
            accumulator.observe_process(&phase, &process_sample);
            if let Some(acc) = accumulator.portable.phase(&phase) {
                acc.work.process_boundaries_complete = opening_observed;
            }
        }
        if let Some(metrics_path) = metrics_path.as_deref()
            && let Ok(Some(snapshot)) = read_snapshot(metrics_path.to_owned(), mount_pid).await
        {
            accumulator.observe_snapshot(&phase, started.unix_ms, &snapshot);
        }

        accumulator
    });
    (stop_tx, phase_control, handle)
}

#[cfg(test)]
async fn sample_mounted_memory_during<F, Fut, T>(
    mount_pid: u32,
    metrics_path: Option<&Path>,
    work: F,
) -> Result<(T, Option<MountedMemoryReport>)>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let (mounted_memory_stop, mounted_memory_handle) =
        spawn_mounted_memory_sampler(mount_pid, metrics_path);
    let result = work().await;
    let _ = mounted_memory_stop.send(true);
    let mounted_memory = mounted_memory_handle
        .await
        .map_err(|error| anyhow!("mounted memory sampler panicked: {error}"))?
        .into_report();
    result.map(|value| (value, mounted_memory))
}

async fn sample_mounted_profile_during<F, Fut, T>(
    mount_pid: u32,
    metrics_path: Option<&Path>,
    work: F,
) -> Result<(
    T,
    Option<MountedMemoryReport>,
    Option<MountedPortableProfileReport>,
    Option<MountedWritebackTimelineReport>,
)>
where
    F: FnOnce(MountedPortablePhaseControl) -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let (mounted_profile_stop, phase_control, mounted_profile_handle) =
        spawn_mounted_profile_sampler(mount_pid, metrics_path);
    let result = Box::pin(work(phase_control)).await;
    let _ = mounted_profile_stop.send(true);
    let (mounted_memory, mounted_portable_profile, mounted_writeback_timeline) =
        mounted_profile_handle
            .await
            .map_err(|error| anyhow!("mounted profile sampler panicked: {error}"))?
            .into_reports();
    result.map(|value| {
        (
            value,
            mounted_memory,
            mounted_portable_profile,
            mounted_writeback_timeline,
        )
    })
}

async fn scan_legacy_pending_upload_artifacts(upload_dir: &Path) -> Result<usize> {
    let mut entries = match fs::read_dir(upload_dir).await {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(err) => return Err(err).with_context(|| format!("read {}", upload_dir.display())),
    };

    let mut pending_uploads = 0usize;
    while let Some(entry) = entries
        .next_entry()
        .await
        .with_context(|| format!("read {}", upload_dir.display()))?
    {
        if entry.path().extension().is_some_and(|ext| ext == "pending") {
            pending_uploads = pending_uploads.saturating_add(1);
        }
    }

    Ok(pending_uploads)
}

async fn scan_pending_uploads(
    metrics_path: Option<&Path>,
    expected_publisher_pid: u32,
    upload_dir: Option<&Path>,
) -> Result<usize> {
    if let Some(path) = metrics_path {
        let snapshot = read_write_path_observability_snapshot(path, expected_publisher_pid)
            .await?
            .filter(|snapshot| {
                unix_ms_now().abs_diff(snapshot.generated_unix_ms)
                    <= WRITE_PATH_SNAPSHOT_FRESH_TIMEOUT.as_millis() as u64
            })
            .context("live mount upload queue unavailable or stale")?;
        return Ok(snapshot.pending_uploads);
    }

    if let Some(upload_dir) = upload_dir {
        return scan_legacy_pending_upload_artifacts(upload_dir).await;
    }

    bail!("upload queue unavailable")
}

async fn wait_for_pending_upload_target(
    metrics_path: Option<&Path>,
    expected_publisher_pid: u32,
    upload_dir: Option<&Path>,
    target: PendingUploadTarget,
    required_pending_uploads: usize,
    timeout: Duration,
) -> Result<PendingUploadObservation> {
    let start = Instant::now();
    let started_ms = unix_ms_now();
    loop {
        let pending_uploads = if let Some(path) = metrics_path {
            let Some(snapshot) =
                read_snapshot_after(path, expected_publisher_pid, started_ms).await?
            else {
                if start.elapsed() >= timeout {
                    bail!("no fresh mount snapshot for upload {}", target.label());
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            };
            snapshot.pending_uploads
        } else {
            scan_pending_uploads(None, expected_publisher_pid, upload_dir).await?
        };
        if target.matches(pending_uploads, required_pending_uploads) {
            return Ok(PendingUploadObservation {
                target,
                observed: true,
                required_pending_uploads,
                waited: start.elapsed(),
                pending_uploads,
            });
        }
        if start.elapsed() >= timeout {
            return Ok(PendingUploadObservation {
                target,
                observed: false,
                required_pending_uploads,
                waited: start.elapsed(),
                pending_uploads,
            });
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn pending_upload_validation_message(observation: &PendingUploadObservation) -> Option<String> {
    if observation.observed {
        return None;
    }

    Some(match observation.target {
        PendingUploadTarget::Active => format!(
            "did not observe pending_uploads >= {} before timeout",
            observation.required_pending_uploads.max(1)
        ),
        PendingUploadTarget::Idle => "did not observe pending_uploads == 0 before timeout".into(),
    })
}

fn build_mounted_write_path_window(
    before: Option<VfsWritePathObservabilitySnapshot>,
    after: Option<VfsWritePathObservabilitySnapshot>,
) -> Option<MountedWritePathWindowReport> {
    if before.is_none() && after.is_none() {
        return None;
    }
    Some(MountedWritePathWindowReport { before, after })
}

fn snapshot_delta_u64(
    before: Option<&VfsWritePathObservabilitySnapshot>,
    after: Option<&VfsWritePathObservabilitySnapshot>,
    get: impl Fn(&VfsWritePathObservabilitySnapshot) -> u64,
) -> u64 {
    let before = before.map(&get).unwrap_or_default();
    let after = after.map(&get).unwrap_or_default();
    after.saturating_sub(before)
}

fn snapshot_delta_f64(
    before: Option<&VfsWritePathObservabilitySnapshot>,
    after: Option<&VfsWritePathObservabilitySnapshot>,
    get: impl Fn(&VfsWritePathObservabilitySnapshot) -> f64,
) -> f64 {
    let before = before.map(&get).unwrap_or_default();
    let after = after.map(&get).unwrap_or_default();
    (after - before).max(0.0)
}

fn after_dirty_pressure_u64(
    after: Option<&VfsWritePathObservabilitySnapshot>,
    get: impl Fn(&studiofs_vfs::VfsWritePathDirtyPressureStats) -> usize,
) -> Option<u64> {
    after.map(|snapshot| get(&snapshot.dirty_pressure) as u64)
}

fn build_mounted_write_diagnostics_report(
    writes: &OpReport,
    mounted_memory: Option<&MountedMemoryReport>,
    before: Option<&VfsWritePathObservabilitySnapshot>,
    after: Option<&VfsWritePathObservabilitySnapshot>,
) -> MountedWriteDiagnosticsReport {
    let winfsp_write_bytes_delta = snapshot_delta_u64(before, after, |snapshot| {
        snapshot.winfsp_write_path.write_bytes
    });
    let vfs_write_bytes_delta = snapshot_delta_u64(before, after, |snapshot| {
        snapshot.vfs_write_path.write_bytes
    });
    let payload_persisted_bytes_delta =
        snapshot_delta_u64(before, after, |snapshot| snapshot.payload_burst.total_bytes);
    let cache_materialize_batches_delta = snapshot_delta_u64(before, after, |snapshot| {
        snapshot.cache_pipeline.materialize.batches
    });
    let cache_materialize_payloads_delta = snapshot_delta_u64(before, after, |snapshot| {
        snapshot.cache_pipeline.materialize.payloads
    });
    let cache_materialize_bytes_delta = snapshot_delta_u64(before, after, |snapshot| {
        snapshot.cache_pipeline.materialize.bytes
    });
    let upload_accounted_bytes_delta = snapshot_delta_u64(before, after, |snapshot| {
        snapshot
            .upload
            .completed_upload_bytes
            .saturating_add(snapshot.upload.pending_upload_bytes)
    });
    let local_accounted_bytes_delta = payload_persisted_bytes_delta
        .max(cache_materialize_bytes_delta)
        .max(upload_accounted_bytes_delta);
    let payload_accounted_bytes_delta = local_accounted_bytes_delta.max(writes.bytes);
    let landing_accepted_bytes_delta = snapshot_delta_u64(before, after, |snapshot| {
        snapshot.landing_zone.accepted_bytes
    });
    let payload_persist_calls_delta =
        snapshot_delta_u64(before, after, |snapshot| snapshot.payload_persist.calls);
    let local_cache_io_calls_delta =
        snapshot_delta_u64(before, after, |snapshot| snapshot.local_cache_io.calls);
    let local_cache_backend_io_total_ms_delta = snapshot_delta_f64(before, after, |snapshot| {
        snapshot.local_cache_io.backend_io_total_ms
    });
    let hard_backpressure_events_delta = snapshot_delta_u64(before, after, |snapshot| {
        snapshot.write_backpressure.hard_events
    });
    let soft_throttle_events_delta = snapshot_delta_u64(before, after, |snapshot| {
        snapshot.write_backpressure.soft_throttle_events
    });
    let known_local_write_amplification = (writes.bytes > 0).then(|| {
        (payload_accounted_bytes_delta + landing_accepted_bytes_delta) as f64 / writes.bytes as f64
    });
    let write_throughput_target_met =
        writes.throughput_bytes_per_sec >= OPERATOR_WRITE_THROUGHPUT_TARGET_BYTES_PER_SEC;
    let rss_bytes_peak = mounted_memory.and_then(|memory| memory.rss_bytes_peak);
    let rss_target_met = rss_bytes_peak.map(|rss| rss <= OPERATOR_RSS_PEAK_TARGET_BYTES);
    let landing_journal_active = landing_accepted_bytes_delta > 0;

    let mut blockers = Vec::new();
    if !write_throughput_target_met {
        blockers.push("write throughput below 1000 MiB/s target".to_string());
    }
    match rss_target_met {
        Some(true) => {}
        Some(false) => blockers.push("peak RSS exceeded 2 GiB target".to_string()),
        None => blockers.push("peak RSS unavailable".to_string()),
    }
    if landing_journal_active {
        blockers.push("landing journal accepted bytes during mounted write".to_string());
    }
    match known_local_write_amplification {
        Some(amplification) if amplification <= OPERATOR_KNOWN_WRITE_AMPLIFICATION_TARGET => {}
        Some(_) => blockers.push("known local write amplification exceeded 1.20x".to_string()),
        None => blockers.push("known local write amplification unavailable".to_string()),
    }

    MountedWriteDiagnosticsReport {
        pass: blockers.is_empty(),
        blockers,
        write_throughput_target_bytes_per_sec: OPERATOR_WRITE_THROUGHPUT_TARGET_BYTES_PER_SEC,
        write_throughput_bytes_per_sec: writes.throughput_bytes_per_sec,
        write_throughput_mib_per_sec: writes.throughput_bytes_per_sec / (1024.0 * 1024.0),
        write_throughput_target_met,
        rss_peak_target_bytes: OPERATOR_RSS_PEAK_TARGET_BYTES,
        rss_bytes_peak,
        rss_target_met,
        logical_write_bytes: writes.bytes,
        winfsp_write_bytes_delta,
        vfs_write_bytes_delta,
        payload_persisted_bytes_delta,
        payload_accounted_bytes_delta,
        landing_accepted_bytes_delta,
        known_local_write_amplification,
        landing_journal_active,
        dirty_bytes_peak: mounted_memory.and_then(|memory| memory.dirty_bytes_peak),
        staged_bytes_peak: mounted_memory.and_then(|memory| memory.staged_bytes_peak),
        dirty_limit_bytes: mounted_memory.and_then(|memory| memory.dirty_limit_bytes),
        writer_stack_dirty_bytes_after: after_dirty_pressure_u64(after, |pressure| {
            pressure.writer_stack_dirty_bytes
        }),
        pending_persisted_slice_bytes_after: after_dirty_pressure_u64(after, |pressure| {
            pressure.pending_persisted_slice_bytes
        }),
        pending_upload_bytes_after: after_dirty_pressure_u64(after, |pressure| {
            pressure.pending_upload_bytes
        }),
        cache_pressure_bytes_after: after_dirty_pressure_u64(after, |pressure| {
            pressure.cache_pressure_bytes
        }),
        total_accounted_bytes_after: after_dirty_pressure_u64(after, |pressure| {
            pressure.total_accounted_bytes
        }),
        payload_persist_calls_delta,
        cache_materialize_batches_delta,
        cache_materialize_payloads_delta,
        cache_materialize_bytes_delta,
        local_cache_io_calls_delta,
        local_cache_backend_io_total_ms_delta,
        hard_backpressure_events_delta,
        soft_throttle_events_delta,
    }
}

fn mib_per_sec(report: &OpReport) -> f64 {
    report.throughput_bytes_per_sec / (1024.0 * 1024.0)
}

fn first_read_phase_mib_per_sec(
    comparison: Option<&MountedLocalFirstReadComparisonReport>,
) -> Option<f64> {
    comparison
        .and_then(|comparison| {
            comparison
                .phases
                .iter()
                .find(|phase| phase.phase == PHASE_FIRST_READ)
        })
        .map(|phase| mib_per_sec(&phase.results))
}

fn portable_phase_cpu_percent(
    portable_profile: Option<&MountedPortableProfileReport>,
    phase_name: &str,
) -> Option<f64> {
    portable_profile.and_then(|profile| {
        profile
            .phases
            .iter()
            .find(|phase| phase.phase == phase_name)
            .and_then(|phase| phase.process.cpu_usage_percent_avg)
    })
}

fn build_write_path_gate_report(
    workload: &WorkloadPlan,
    writes: &OpReport,
    reads: &OpReport,
    portable_profile: Option<&MountedPortableProfileReport>,
    diagnostics: Option<&MountedWriteDiagnosticsReport>,
    comparison: Option<&MountedLocalFirstReadComparisonReport>,
) -> WritePathGateReport {
    let cpu_percent = portable_profile.and_then(|profile| profile.process.cpu_usage_percent_avg);
    let write_phase_cpu_percent = portable_phase_cpu_percent(portable_profile, PHASE_WRITE);
    let read_phase_cpu_percent =
        portable_phase_cpu_percent(portable_profile, PHASE_DURING_UPLOAD_READ);
    let dirty_backlog = WritePathGateBacklogReport {
        dirty_bytes_peak: diagnostics.and_then(|report| report.dirty_bytes_peak),
        staged_bytes_peak: diagnostics.and_then(|report| report.staged_bytes_peak),
        dirty_limit_bytes: diagnostics.and_then(|report| report.dirty_limit_bytes),
        writer_stack_dirty_bytes_after: diagnostics
            .and_then(|report| report.writer_stack_dirty_bytes_after),
        pending_persisted_slice_bytes_after: diagnostics
            .and_then(|report| report.pending_persisted_slice_bytes_after),
        pending_upload_bytes_after: diagnostics
            .and_then(|report| report.pending_upload_bytes_after),
        cache_pressure_bytes_after: diagnostics
            .and_then(|report| report.cache_pressure_bytes_after),
        total_accounted_bytes_after: diagnostics
            .and_then(|report| report.total_accounted_bytes_after),
    };
    let top_wait_counter_deltas = diagnostics
        .map(|report| {
            vec![
                WritePathGateCounterDeltaReport {
                    name: "hard_backpressure_events".to_string(),
                    value: report.hard_backpressure_events_delta as f64,
                    unit: "events".to_string(),
                },
                WritePathGateCounterDeltaReport {
                    name: "soft_throttle_events".to_string(),
                    value: report.soft_throttle_events_delta as f64,
                    unit: "events".to_string(),
                },
                WritePathGateCounterDeltaReport {
                    name: "payload_persist_calls".to_string(),
                    value: report.payload_persist_calls_delta as f64,
                    unit: "calls".to_string(),
                },
                WritePathGateCounterDeltaReport {
                    name: "local_cache_io_calls".to_string(),
                    value: report.local_cache_io_calls_delta as f64,
                    unit: "calls".to_string(),
                },
                WritePathGateCounterDeltaReport {
                    name: "local_cache_backend_io_total_ms".to_string(),
                    value: report.local_cache_backend_io_total_ms_delta,
                    unit: "ms".to_string(),
                },
            ]
        })
        .unwrap_or_default();

    WritePathGateReport {
        profile: "write-path-gate".to_string(),
        workload_kind: "single_file_sequential".to_string(),
        payload_file_count: workload.sizes.len(),
        payload_file_bytes: workload.sizes.iter().copied().max().unwrap_or_default(),
        write_mib_per_sec: mib_per_sec(writes),
        repeated_read_mib_per_sec: mib_per_sec(reads),
        post_drain_warm_read_mib_per_sec: first_read_phase_mib_per_sec(comparison),
        cpu_percent,
        write_phase_cpu_percent,
        read_phase_cpu_percent,
        dirty_backlog,
        top_wait_counter_deltas,
    }
}

fn mounted_bridge_type() -> &'static str {
    #[cfg(windows)]
    {
        "winfsp"
    }
    #[cfg(not(windows))]
    {
        "fuse"
    }
}

fn metadata_root_from_cache_path(cache_path: &Path) -> Option<String> {
    let cache_base = cache_path.parent()?;
    if cache_base.file_name().and_then(|name| name.to_str()) != Some("cache") {
        return None;
    }
    cache_base.parent().map(|path| path.display().to_string())
}

fn build_mounted_runtime_report(
    params: &BenchmarkConfig,
    mount_point: &Path,
    cache_path: Option<&Path>,
    workload: &WorkloadPlan,
) -> MountedRuntimeReport {
    MountedRuntimeReport {
        linux_host_block_device_io: None,
        mounted_path: mount_point.display().to_string(),
        cache_root: cache_path
            .map(|path| path.display().to_string())
            .unwrap_or_else(|| "unavailable".to_string()),
        metadata_root: cache_path.and_then(metadata_root_from_cache_path),
        block_size: params.block_size,
        chunk_size: studiofs_meta::schema::DEFAULT_CHUNK_SIZE as u64,
        read_size: params.read_size,
        workload_shape: MountedWorkloadShapeReport {
            sizes: workload.source.clone(),
            repeat: params.workload_repeat,
            files: workload.sizes.len(),
            small_files: workload.small_files,
            medium_files: workload.medium_files,
            large_files: workload.large_files,
            access_pattern: format!("{:?}", params.access_pattern).to_lowercase(),
            concurrency: params.concurrency,
            sequential_streams: params.sequential_streams,
            io_depth: params.io_depth,
        },
        os: std::env::consts::OS.to_string(),
        bridge_type: mounted_bridge_type().to_string(),
    }
}

fn per_second_f64(value: u64, uptime_secs: f64) -> f64 {
    if uptime_secs <= f64::EPSILON {
        0.0
    } else {
        value as f64 / uptime_secs
    }
}

fn mounted_post_upload_idle_report(
    comparison: Option<&MountedLocalFirstReadComparisonReport>,
) -> Option<MountedPostUploadIdleReport> {
    let comparison = comparison?;
    let (phase, fallback_reason) = comparison
        .phases
        .iter()
        .find(|phase| phase.phase == PHASE_UPLOAD_DRAIN_WAIT)
        .map(|phase| (phase, None))
        .or_else(|| {
            comparison
                .phases
                .iter()
                .find(|phase| phase.phase == PHASE_POST_UPLOAD_READ)
                .map(|phase| (phase, Some(LEGACY_POST_UPLOAD_READ_FALLBACK_REASON)))
        })?;
    let reason = match (phase.validation_message.as_deref(), fallback_reason) {
        (Some(validation), Some(fallback)) => Some(format!("{validation} ({fallback})")),
        (Some(validation), None) => Some(validation.to_string()),
        (None, Some(fallback)) => Some(fallback.to_string()),
        (None, None) => None,
    };
    Some(MountedPostUploadIdleReport {
        observed: phase.target_state_observed,
        timed_out: !phase.target_state_observed,
        wait_ms: phase.wait_ms,
        pending_uploads_before: phase.pending_uploads_before,
        pending_uploads_after: phase.pending_uploads_after,
        reason,
    })
}

fn size_class_report<'a>(
    reports: &'a [SizeClassOpReport],
    class: &str,
) -> Option<&'a SizeClassOpReport> {
    reports.iter().find(|report| report.class == class)
}

fn compact_op_report(report: &OpReport) -> OpReport {
    OpReport {
        operations: report.operations,
        bytes: report.bytes,
        elapsed_ms: report.elapsed_ms,
        avg_latency_ms: report.avg_latency_ms,
        p50_ms: report.p50_ms,
        p95_ms: report.p95_ms,
        p99_ms: report.p99_ms,
        throughput_bytes_per_sec: report.throughput_bytes_per_sec,
        latency_histogram: report.latency_histogram.clone(),
        operations_log: Vec::new(),
    }
}

fn log_skipped_public_bench_report(reason: &str) {
    tracing::warn!(
        target: "studiofs.bench",
        reason,
        "skipping public benchmark summary report"
    );
}

fn public_bench_large_file_size_bytes(workload: &WorkloadPlan, medium_max: u64) -> u64 {
    let mut max_overall = 0;
    let mut max_large_size = 0;
    for &size in &workload.sizes {
        max_overall = max_overall.max(size);
        if size > medium_max {
            max_large_size = max_large_size.max(size);
        }
    }
    if max_large_size > 0 {
        max_large_size
    } else if workload.large_files > 0 {
        max_overall
    } else {
        0
    }
}

// Builds the compact public `studiofs bench` summary. The caller gates this to
// the public command; missing mounted upload evidence is logged for debugging.
fn build_public_bench_report(
    params: &BenchmarkConfig,
    workload: &WorkloadPlan,
    advanced_metrics: &AdvancedMetricsReport,
    comparison: Option<&MountedLocalFirstReadComparisonReport>,
    read_phases: Option<&PublicBenchReadPhaseTelemetry>,
    post_upload_idle: Option<&MountedPostUploadIdleReport>,
) -> Option<PublicBenchReport> {
    debug_assert_eq!(params.command_name, "studiofs bench");

    let Some(small_files) =
        size_class_report(&advanced_metrics.size_class_stats.writes, SIZE_CLASS_SMALL)
    else {
        log_skipped_public_bench_report("small write metrics missing");
        return None;
    };
    let Some(medium_files) =
        size_class_report(&advanced_metrics.size_class_stats.writes, SIZE_CLASS_MEDIUM)
    else {
        log_skipped_public_bench_report("medium write metrics missing");
        return None;
    };
    let Some(large_file) =
        size_class_report(&advanced_metrics.size_class_stats.writes, SIZE_CLASS_LARGE)
    else {
        log_skipped_public_bench_report("large write metrics missing");
        return None;
    };
    let write_metrics = PublicBenchWriteMetricsReport {
        small_files: small_files.clone(),
        medium_files: medium_files.clone(),
        large_file: large_file.clone(),
    };
    let Some(comparison) = comparison else {
        log_skipped_public_bench_report("local-first read comparison missing");
        return None;
    };
    let Some(during_upload) = comparison
        .phases
        .iter()
        .find(|phase| phase.phase == PHASE_DURING_UPLOAD_READ)
    else {
        log_skipped_public_bench_report("during-upload-read phase missing");
        return None;
    };
    let Some(upload_drain) = post_upload_idle else {
        log_skipped_public_bench_report("upload drain observation missing");
        return None;
    };
    let Some(read_phases) = read_phases else {
        log_skipped_public_bench_report("public read phases missing");
        return None;
    };
    let large_file_size_bytes =
        public_bench_large_file_size_bytes(workload, params.size_class_medium_max);

    Some(PublicBenchReport {
        workload: PublicBenchWorkloadReport {
            small_files: workload.small_files,
            medium_files: workload.medium_files,
            large_files: workload.large_files,
            large_file_size_bytes,
        },
        write_metrics,
        during_upload_read: PublicBenchDuringUploadReadReport {
            phase: during_upload.phase.clone(),
            metrics: compact_op_report(&during_upload.results),
            wait_target: during_upload.wait_target.clone(),
            target_state_observed: during_upload.target_state_observed,
            valid_for_target: during_upload.valid_for_target,
            wait_ms: during_upload.wait_ms,
            pending_uploads_before: during_upload.pending_uploads_before,
            pending_uploads_after: during_upload.pending_uploads_after,
            validation_message: during_upload.validation_message.clone(),
        },
        read_metrics: PublicBenchReadMetricsReport {
            first_read: phase_telemetry_to_report(
                &read_phases.first_read.telemetry,
                read_phases.first_read.wall,
            ),
            hot_read: phase_telemetry_to_report(
                &read_phases.hot_read.telemetry,
                read_phases.hot_read.wall,
            ),
            large_hot_read_best4: phase_telemetry_to_report(
                &read_phases.large_hot_read_best4.telemetry,
                read_phases.large_hot_read_best4.wall,
            ),
            pseudo_random_read: phase_telemetry_to_report(
                &read_phases.pseudo_random_read.telemetry,
                read_phases.pseudo_random_read.wall,
            ),
            sequential_medium_read: phase_telemetry_to_report(
                &read_phases.sequential_medium_read.telemetry,
                read_phases.sequential_medium_read.wall,
            ),
        },
        upload_drain: PublicBenchUploadDrainReport {
            observed_idle: upload_drain.observed,
            timed_out: upload_drain.timed_out,
            wait_ms: upload_drain.wait_ms,
            pending_uploads_before: upload_drain.pending_uploads_before,
            pending_uploads_after: upload_drain.pending_uploads_after,
            reason: upload_drain.reason.clone(),
        },
    })
}

fn build_mounted_observability_report(
    snapshot: Option<&VfsWritePathObservabilitySnapshot>,
    mounted_memory: Option<&MountedMemoryReport>,
    comparison: Option<&MountedLocalFirstReadComparisonReport>,
) -> Option<MountedObservabilityReport> {
    let post_upload_idle = mounted_post_upload_idle_report(comparison);
    let process = mounted_memory.map(|memory| MountedProcessReport {
        mount_pid: memory.mount_pid,
        rss_bytes_steady_state: memory.rss_bytes_steady_state,
        rss_bytes_peak: memory.rss_bytes_peak,
    });
    let Some(snapshot) = snapshot else {
        if post_upload_idle.is_none() && process.is_none() {
            return None;
        }
        return Some(MountedObservabilityReport {
            write_callback: None,
            writer: None,
            cached_store: None,
            upload: None,
            fetch: None,
            process,
            barriers: None,
            post_upload_idle,
        });
    };

    Some(MountedObservabilityReport {
        write_callback: Some(MountedWriteCallbackReport {
            callbacks: snapshot.winfsp_callbacks.write,
            bytes: snapshot.winfsp_write_path.write_bytes,
            throughput_bytes_per_sec: per_second_f64(
                snapshot.winfsp_write_path.write_bytes,
                snapshot.uptime_secs,
            ),
            latency: snapshot.winfsp_write_path.callback.clone(),
        }),
        writer: Some(MountedWriterStateReport {
            dirty_bytes: snapshot.dirty_pressure.total_dirty_bytes,
            dirty_slice_count: snapshot.dirty_pressure.dirty_slice_count,
            frozen_slice_count: snapshot.dirty_pressure.frozen_slice_count,
            staged_bytes: snapshot.dirty_pressure.pending_persisted_slice_bytes,
            dirty_limit_bytes: snapshot.dirty_pressure.dirty_limit_bytes,
        }),
        cached_store: Some(MountedCachedStoreReport {
            staging_bytes: snapshot.dirty_pressure.pending_persisted_slice_bytes,
            staging_throughput_bytes_per_sec: per_second_f64(
                snapshot.payload_burst.total_bytes,
                snapshot.uptime_secs,
            ),
            staging_latency: snapshot.payload_persist.clone(),
            local_cache_backend_latency: snapshot.local_cache_io.clone(),
            cache_counters_available: false,
            cache_counters_unavailable_reason: Some(
                "mounted write-path snapshot does not expose read-cache hit/miss counters"
                    .to_string(),
            ),
            cache_hits: None,
            cache_misses: None,
        }),
        upload: Some(MountedUploadReport {
            backlog_count: snapshot.upload.pending_uploads,
            backlog_bytes: snapshot.upload.pending_upload_bytes,
            throughput_bytes_per_sec: snapshot.upload.completed_upload_bytes_per_sec,
            retry_count: snapshot.upload.pending_retry_count,
            active_uploads: snapshot.upload.active_uploads,
            completed_uploads: snapshot.upload.completed_uploads,
            completed_upload_bytes: snapshot.upload.completed_upload_bytes,
            raw: snapshot.upload.clone(),
        }),
        fetch: Some(MountedFetchReport {
            cache_hits: snapshot.fetch.cache_hits,
            s3_fetches: snapshot.fetch.s3_fetches,
            s3_errors: snapshot.fetch.s3_errors,
            singleflight_joins: snapshot.fetch.singleflight_joins,
            retries: snapshot.fetch.retries,
            bytes_downloaded: snapshot.fetch.bytes_downloaded,
            prefetch_skips: snapshot.fetch.prefetch_skips,
            raw: snapshot.fetch.clone(),
        }),
        process,
        barriers: Some(MountedBarrierReport {
            flush_barrier_calls: snapshot.flush_barrier_calls,
            cleanup_barrier_calls: snapshot.winfsp_foreground_flushes.cleanup,
            fsync_barrier_calls: snapshot.payload_store_sync_data.calls,
            close_barrier_calls: snapshot.winfsp_foreground_flushes.close,
            flush_fsync_close_latency: snapshot.payload_store_sync_data.clone(),
        }),
        post_upload_idle,
    })
}

fn mounted_write_chunk_size(block_size: u64) -> usize {
    usize::try_from(block_size)
        .unwrap_or(MAX_TEST_WRITE_CHUNK_BYTES)
        .clamp(1, MAX_TEST_WRITE_CHUNK_BYTES)
}

fn mounted_read_chunk_size(read_size: u64) -> usize {
    usize::try_from(read_size)
        .unwrap_or(MAX_TEST_WRITE_CHUNK_BYTES)
        .clamp(1, MAX_TEST_WRITE_CHUNK_BYTES)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct MountedReadPlan {
    bytes_to_read: u64,
    chunk_size: usize,
}

#[derive(Clone, Copy)]
struct MountedWriteOptions {
    sync_all: bool,
    chunk_size: usize,
    run_seed: u64,
}

#[derive(Clone, Copy)]
struct MountedReadValidation {
    seed: u64,
    write_chunk_size: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MountedReadValidationMode {
    Full,
    FirstChunk,
}

#[derive(Clone, Copy)]
struct MountedReadOptions {
    read_size: u64,
    full_file_reads: bool,
    write_chunk_size: usize,
    run_seed: u64,
    validation_mode: MountedReadValidationMode,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct MountedReadOperation {
    work_index: usize,
    offset: u64,
    bytes_to_read: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PublicBenchReadPhaseKind {
    First,
    Hot,
    LargeHot,
    PseudoRandom,
    SequentialMedium,
}

fn mounted_read_plan(file_size: u64, read_size: u64, full_file_read: bool) -> MountedReadPlan {
    MountedReadPlan {
        bytes_to_read: if full_file_read {
            file_size
        } else {
            read_size.min(file_size)
        },
        chunk_size: mounted_read_chunk_size(read_size),
    }
}

fn mounted_read_plan_for_operation(
    file_size: u64,
    read_size: u64,
    full_file_read: bool,
    bytes_to_read: Option<u64>,
) -> MountedReadPlan {
    let mut plan = mounted_read_plan(file_size, read_size, full_file_read);
    if let Some(bytes_to_read) = bytes_to_read {
        plan.bytes_to_read = bytes_to_read.min(file_size);
    }
    plan
}

fn mounted_queued_read_worker_count(
    concurrency: usize,
    io_depth: usize,
    operation_count: usize,
) -> usize {
    concurrency.max(io_depth.max(1)).min(operation_count)
}

fn public_bench_read_operations(
    kind: PublicBenchReadPhaseKind,
    workload_files: &[WorkFile],
    size_class_bounds: SizeClassBounds,
) -> Vec<MountedReadOperation> {
    match kind {
        PublicBenchReadPhaseKind::First | PublicBenchReadPhaseKind::Hot => workload_files
            .iter()
            .map(|file| MountedReadOperation {
                work_index: file.index,
                offset: 0,
                bytes_to_read: Some(file.size),
            })
            .collect(),
        PublicBenchReadPhaseKind::SequentialMedium => workload_files
            .iter()
            .filter(|file| {
                classify_size(
                    file.size,
                    size_class_bounds.small_max,
                    size_class_bounds.medium_max,
                ) == SizeClass::Medium
            })
            .map(|file| MountedReadOperation {
                work_index: file.index,
                offset: 0,
                bytes_to_read: Some(file.size),
            })
            .collect(),
        PublicBenchReadPhaseKind::LargeHot => workload_files
            .iter()
            .filter(|file| {
                classify_size(
                    file.size,
                    size_class_bounds.small_max,
                    size_class_bounds.medium_max,
                ) == SizeClass::Large
            })
            .map(|file| MountedReadOperation {
                work_index: file.index,
                offset: 0,
                bytes_to_read: Some(file.size),
            })
            .collect(),
        PublicBenchReadPhaseKind::PseudoRandom => {
            let public_workload = public_bench_workload();
            let mut operations = Vec::with_capacity(public_workload.read_order.len());
            let large_work_index = public_workload.large_file.index;
            let mut large_offsets = public_workload.large_file_read_offsets.iter().copied();
            for work_index in public_workload.read_order {
                let Some(file) = workload_files.get(work_index) else {
                    continue;
                };
                let is_large = classify_size(
                    file.size,
                    size_class_bounds.small_max,
                    size_class_bounds.medium_max,
                ) == SizeClass::Large;
                let is_designated_large = work_index == large_work_index;
                operations.push(MountedReadOperation {
                    work_index,
                    offset: if is_designated_large {
                        large_offsets
                            .next()
                            .unwrap_or(0)
                            .min(file.size.saturating_sub(1))
                    } else {
                        0
                    },
                    bytes_to_read: is_large.then_some(PUBLIC_BENCH_LARGE_READ_LIMIT_BYTES),
                });
            }
            operations
        }
    }
}

fn deterministic_write_chunks(total_size: u64, max_chunk_size: usize) -> Vec<(u64, usize)> {
    let max_chunk_size = max_chunk_size.max(1) as u64;
    let mut chunks = Vec::new();
    let mut offset = 0u64;
    while offset < total_size {
        let len = (total_size - offset).min(max_chunk_size) as usize;
        chunks.push((offset, len));
        offset += len as u64;
    }
    chunks
}

fn deterministic_run_seed(run_id: &str) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in run_id.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn deterministic_write_seed(item: &WorkFile, run_seed: u64) -> u64 {
    run_seed.wrapping_add(item.index as u64).wrapping_add(123)
}

async fn write_deterministic_file_with_buffer(
    path: &Path,
    total_size: u64,
    seed: u64,
    max_chunk_size: usize,
    scratch: &mut Vec<u8>,
    sync_all: bool,
    telemetry: &mut PhaseTelemetry,
) -> Result<()> {
    let generation = Instant::now();
    let chunks = deterministic_write_chunks(total_size, max_chunk_size);
    let max_len = chunks.iter().map(|(_, len)| *len).max().unwrap_or_default();
    fill_deterministic_bytes(scratch, max_len, seed);
    telemetry
        .generation
        .record(generation.elapsed(), max_len as u64);
    let io = Instant::now();
    let mut completed = 0;
    let mut out = fs::File::create(path)
        .await
        .with_context(|| format!("create {}", path.display()))?;
    telemetry.create.record(io.elapsed(), 0);
    for (_, len) in chunks {
        // Tokio may defer OS write errors until another write or flush.
        // Time only buffered acceptance of the first nonempty chunk.
        let first = (completed == 0 && len > 0).then(Instant::now);
        out.write_all(&scratch[..len])
            .await
            .with_context(|| format!("write {}", path.display()))?;
        if let Some(first) = first {
            telemetry
                .first_nonempty_write_buffered_acceptance
                .record(first.elapsed(), len as u64);
        }
        completed += len as u64;
    }
    anyhow::ensure!(completed == total_size, "incomplete benchmark write");
    telemetry.application_io.record(io.elapsed(), completed);
    let flush = Instant::now();
    out.flush().await?;
    telemetry.flush.record(flush.elapsed(), 0);
    if sync_all {
        let sync = Instant::now();
        out.sync_all().await?;
        telemetry.sync_all.record(sync.elapsed(), 0);
    }
    // Tokio may defer the OS close. Measure only release of our handle.
    let release = Instant::now();
    drop(out);
    telemetry.handle_drop.record(release.elapsed(), 0);
    Ok(())
}

fn validate_deterministic_read_chunk(
    path: &Path,
    actual: &[u8],
    file_offset: u64,
    expected_cycle: &[u8],
) -> Result<()> {
    if actual.is_empty() || expected_cycle.is_empty() {
        return Ok(());
    }

    let mut checked = 0usize;
    while checked < actual.len() {
        let cycle_offset =
            (file_offset.saturating_add(checked as u64) % expected_cycle.len() as u64) as usize;
        let take = (actual.len() - checked).min(expected_cycle.len() - cycle_offset);
        let actual_part = &actual[checked..checked + take];
        let expected_part = &expected_cycle[cycle_offset..cycle_offset + take];
        if actual_part != expected_part {
            let mismatch = actual_part
                .iter()
                .zip(expected_part)
                .position(|(actual, expected)| actual != expected)
                .unwrap_or(0);
            let absolute_offset = file_offset
                .saturating_add(checked as u64)
                .saturating_add(mismatch as u64);
            bail!(
                "deterministic content mismatch reading {} at offset {}: expected 0x{:02x}, got 0x{:02x}",
                path.display(),
                absolute_offset,
                expected_part[mismatch],
                actual_part[mismatch]
            );
        }
        checked += take;
    }

    Ok(())
}

#[derive(Default)]
struct MountedReadValidationCache {
    seed: Option<u64>,
    write_chunk_size: usize,
    expected_cycle: Vec<u8>,
}

impl MountedReadValidationCache {
    fn expected_cycle(&mut self, validation: MountedReadValidation) -> &[u8] {
        let write_chunk_size = validation.write_chunk_size.max(1);
        if self.seed != Some(validation.seed) || self.write_chunk_size != write_chunk_size {
            fill_deterministic_bytes(&mut self.expected_cycle, write_chunk_size, validation.seed);
            self.seed = Some(validation.seed);
            self.write_chunk_size = write_chunk_size;
        }
        &self.expected_cycle
    }
}

#[cfg(test)]
async fn read_file_with_plan(
    path: &Path,
    plan: MountedReadPlan,
    validation: MountedReadValidation,
    start_offset: u64,
) -> Result<u64> {
    let mut buffer = Vec::new();
    let mut validation_cache = MountedReadValidationCache::default();
    read_file_with_plan_using_buffer(
        path,
        plan,
        validation,
        start_offset,
        &mut buffer,
        &mut validation_cache,
        MountedReadValidationMode::Full,
    )
    .await
    .map(|result| result.bytes)
}

#[cfg(windows)]
const FILE_FLAG_SEQUENTIAL_SCAN_BITS: u32 = 0x0800_0000;

async fn open_read_file_for_plan(path: &Path, plan: MountedReadPlan) -> Result<fs::File> {
    let sequential_hint = plan.bytes_to_read > plan.chunk_size as u64;
    #[cfg(windows)]
    if sequential_hint {
        use std::os::windows::fs::OpenOptionsExt;

        let file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(FILE_FLAG_SEQUENTIAL_SCAN_BITS)
            .open(path)
            .with_context(|| format!("open {}", path.display()))?;
        return Ok(fs::File::from_std(file));
    }
    let _ = sequential_hint;

    fs::File::open(path)
        .await
        .with_context(|| format!("open {}", path.display()))
}

struct ReadMeasurement {
    bytes: u64,
    io: Duration,
    verification: Duration,
    verified_bytes: u64,
}

impl ReadMeasurement {
    fn record(self, telemetry: &mut PhaseTelemetry) -> u64 {
        telemetry.application_io.record(self.io, self.bytes);
        telemetry
            .verification
            .record(self.verification, self.verified_bytes);
        self.bytes
    }
}

async fn read_file_with_plan_using_buffer(
    path: &Path,
    plan: MountedReadPlan,
    validation: MountedReadValidation,
    start_offset: u64,
    buffer: &mut Vec<u8>,
    validation_cache: &mut MountedReadValidationCache,
    validation_mode: MountedReadValidationMode,
) -> Result<ReadMeasurement> {
    let start = Instant::now();
    let mut input = open_read_file_for_plan(path, plan).await?;

    if start_offset > 0 {
        input
            .seek(std::io::SeekFrom::Start(start_offset))
            .await
            .with_context(|| format!("seek {}", path.display()))?;
    }

    let mut io = start.elapsed();
    buffer.resize(plan.chunk_size, 0);
    let prepare = Instant::now();
    let expected_cycle = validation_cache.expected_cycle(validation);
    let mut verification = prepare.elapsed();
    let mut verified_bytes = 0;
    let mut remaining = plan.bytes_to_read;
    let mut offset = start_offset;
    while remaining > 0 {
        let len = remaining.min(plan.chunk_size as u64) as usize;
        let read = Instant::now();
        input
            .read_exact(&mut buffer[..len])
            .await
            .with_context(|| format!("read {}", path.display()))?;
        io += read.elapsed();
        let should_validate = match validation_mode {
            MountedReadValidationMode::Full => true,
            MountedReadValidationMode::FirstChunk => offset == start_offset,
        };
        if should_validate {
            let verify = Instant::now();
            validate_deterministic_read_chunk(path, &buffer[..len], offset, expected_cycle)?;
            verification += verify.elapsed();
            verified_bytes += len as u64;
        }
        remaining -= len as u64;
        offset = offset.saturating_add(len as u64);
    }
    Ok(ReadMeasurement {
        bytes: offset - start_offset,
        io,
        verification,
        verified_bytes,
    })
}

async fn run_mounted_write_phase(
    params: &BenchmarkConfig,
    workload_files: MountedWorkloadFiles,
    order: &[usize],
    size_class_bounds: SizeClassBounds,
) -> Result<(PhaseTelemetry, Vec<PhaseTelemetry>)> {
    let progress = ProgressBar::start("StudioFS test write", order.len());
    let counter = progress.counter();
    let write_options = MountedWriteOptions {
        sync_all: params.media_streams,
        chunk_size: mounted_write_chunk_size(params.block_size),
        run_seed: deterministic_run_seed(&params.run_id),
    };
    if params.sequential_streams {
        let writes_by_stream = run_filesystem_writes_sequential_streams(
            workload_files,
            order,
            params.concurrency,
            params.io_depth,
            write_options,
            size_class_bounds,
            counter,
        )
        .await;
        progress.finish();
        let writes_by_stream = writes_by_stream?;
        let mut merged = PhaseTelemetry::default();
        for stream in &writes_by_stream {
            merged += stream;
        }
        Ok((merged, writes_by_stream))
    } else {
        let writes = run_filesystem_writes(
            workload_files,
            order,
            params.io_depth,
            params.concurrency,
            write_options,
            size_class_bounds,
            counter,
        )
        .await;
        progress.finish();
        Ok((writes?, Vec::new()))
    }
}

async fn run_mounted_read_phase(
    params: &BenchmarkConfig,
    workload_files: MountedWorkloadFiles,
    order: &[usize],
    size_class_bounds: SizeClassBounds,
) -> Result<(PhaseTelemetry, Vec<PhaseTelemetry>)> {
    let progress = ProgressBar::start("StudioFS test read", order.len());
    let counter = progress.counter();
    let read_options = MountedReadOptions {
        read_size: params.read_size,
        full_file_reads: params.full_file_reads,
        write_chunk_size: mounted_write_chunk_size(params.block_size),
        run_seed: deterministic_run_seed(&params.run_id),
        validation_mode: MountedReadValidationMode::Full,
    };
    if params.sequential_streams {
        let reads_by_stream = run_filesystem_reads_sequential_streams(
            workload_files,
            order,
            params.concurrency,
            params.io_depth,
            read_options,
            size_class_bounds,
            counter,
        )
        .await;
        progress.finish();
        let reads_by_stream = reads_by_stream?;
        let mut merged = PhaseTelemetry::default();
        for stream in &reads_by_stream {
            merged += stream;
        }
        Ok((merged, reads_by_stream))
    } else {
        let reads = run_filesystem_reads(
            workload_files,
            order,
            params.io_depth,
            params.concurrency,
            read_options,
            size_class_bounds,
            counter,
        )
        .await;
        progress.finish();
        Ok((reads?, Vec::new()))
    }
}

async fn run_mounted_read_operations(
    label: &'static str,
    params: &BenchmarkConfig,
    workload_files: MountedWorkloadFiles,
    operations: Vec<MountedReadOperation>,
    size_class_bounds: SizeClassBounds,
) -> Result<TimedPhaseTelemetry> {
    let progress = ProgressBar::start(label, operations.len());
    let counter = progress.counter();
    let started = Instant::now();
    let telemetry = run_filesystem_read_operations(
        workload_files,
        operations,
        params.io_depth,
        params.concurrency,
        MountedReadOptions {
            read_size: params.read_size,
            full_file_reads: params.full_file_reads,
            write_chunk_size: mounted_write_chunk_size(params.block_size),
            run_seed: deterministic_run_seed(&params.run_id),
            validation_mode: MountedReadValidationMode::FirstChunk,
        },
        size_class_bounds,
        counter,
    )
    .await;
    progress.finish();
    Ok(TimedPhaseTelemetry {
        telemetry: telemetry?,
        wall: started.elapsed(),
        pending_uploads_before: 0,
        pending_uploads_after: 0,
    })
}

async fn run_mounted_read_operations_with_pending_uploads(
    label: &'static str,
    params: &BenchmarkConfig,
    workload_files: MountedWorkloadFiles,
    operations: Vec<MountedReadOperation>,
    size_class_bounds: SizeClassBounds,
    pending_uploads: PendingUploadScanContext<'_>,
) -> Result<TimedPhaseTelemetry> {
    let pending_uploads_before = pending_uploads.scan().await?;
    let mut phase =
        run_mounted_read_operations(label, params, workload_files, operations, size_class_bounds)
            .await?;
    phase.pending_uploads_before = pending_uploads_before;
    phase.pending_uploads_after = pending_uploads.scan().await?;
    Ok(phase)
}

fn best_read_phases(mut phases: Vec<TimedPhaseTelemetry>, count: usize) -> TimedPhaseTelemetry {
    phases.sort_by(|left, right| {
        let throughput = |phase: &TimedPhaseTelemetry| {
            phase
                .telemetry
                .overall
                .to_report(phase.wall.as_secs_f64() * 1000.0)
                .throughput_bytes_per_sec
        };
        throughput(right).total_cmp(&throughput(left))
    });

    let mut telemetry = PhaseTelemetry::default();
    let mut wall = Duration::ZERO;
    for phase in phases.into_iter().take(count) {
        telemetry += &phase.telemetry;
        wall += phase.wall;
    }
    TimedPhaseTelemetry {
        telemetry,
        wall,
        pending_uploads_before: 0,
        pending_uploads_after: 0,
    }
}

fn public_read_phase_reports(
    observation: &PendingUploadObservation,
    phases: &PublicBenchReadPhaseTelemetry,
) -> Vec<MountedLocalFirstReadPhaseReport> {
    [
        (PHASE_HOT_READ, &phases.hot_read),
        (PHASE_LARGE_HOT_READ_BEST4, &phases.large_hot_read_best4),
        (PHASE_PSEUDO_RANDOM_READ, &phases.pseudo_random_read),
        (PHASE_SEQUENTIAL_MEDIUM_READ, &phases.sequential_medium_read),
    ]
    .into_iter()
    .map(|(phase, timed)| {
        let results = phase_telemetry_to_report(&timed.telemetry, timed.wall);
        MountedLocalFirstReadPhaseReport {
            phase: phase.to_string(),
            wait_target: observation.target.label().to_string(),
            target_state_observed: observation.observed,
            valid_for_target: observation.observed && results.operations > 0,
            required_pending_uploads: observation.required_pending_uploads,
            wait_ms: 0.0,
            pending_uploads_before: timed.pending_uploads_before,
            pending_uploads_after: timed.pending_uploads_after,
            validation_message: pending_upload_validation_message(observation),
            results,
        }
    })
    .collect()
}

fn operation_log_targets(files: &[WorkFile]) -> Arc<[Arc<str>]> {
    files
        .iter()
        .map(|file| Arc::<str>::from(file.path.display().to_string()))
        .collect::<Vec<_>>()
        .into()
}

async fn collect_phase_workers(
    mut join_set: JoinSet<Result<PhaseTelemetry>>,
    panic_context: &'static str,
    failure_context: &'static str,
) -> Result<PhaseTelemetry> {
    let mut merged = PhaseTelemetry::default();
    while let Some(result) = join_set.join_next().await {
        match result {
            Ok(Ok(telemetry)) => {
                merged += &telemetry;
            }
            Ok(Err(err)) => {
                abort_and_drain_workers(&mut join_set).await;
                return Err(err).context(failure_context);
            }
            Err(err) => {
                abort_and_drain_workers(&mut join_set).await;
                return Err(err).context(panic_context);
            }
        }
    }
    Ok(merged)
}

async fn abort_and_drain_workers<T: 'static>(join_set: &mut JoinSet<T>) {
    join_set.abort_all();
    while join_set.join_next().await.is_some() {}
}

async fn collect_stream_workers(
    mut join_set: JoinSet<Result<(usize, PhaseTelemetry)>>,
    stream_count: usize,
    panic_context: &'static str,
    failure_context: &'static str,
) -> Result<Vec<PhaseTelemetry>> {
    let mut by_stream = vec![PhaseTelemetry::default(); stream_count];
    while let Some(result) = join_set.join_next().await {
        match result {
            Ok(Ok((stream_id, telemetry))) => {
                by_stream[stream_id] = telemetry;
            }
            Ok(Err(err)) => {
                abort_and_drain_workers(&mut join_set).await;
                return Err(err).context(failure_context);
            }
            Err(err) => {
                abort_and_drain_workers(&mut join_set).await;
                return Err(err).context(panic_context);
            }
        }
    }
    Ok(by_stream)
}

async fn run_mounted_stat_phase(
    workload_files: MountedWorkloadFiles,
    order: &[usize],
    concurrency: usize,
    size_class_bounds: SizeClassBounds,
) -> Result<PhaseTelemetry> {
    let stat_order: Vec<usize> = order
        .iter()
        .copied()
        .filter(|work_index| {
            classify_size(
                workload_files.files[*work_index].size,
                size_class_bounds.small_max,
                size_class_bounds.medium_max,
            ) == SizeClass::Small
        })
        .collect();
    if stat_order.is_empty() {
        return Ok(PhaseTelemetry::default());
    }
    let progress = ProgressBar::start("StudioFS test stat", stat_order.len());
    let counter = progress.counter();

    let worker_count = concurrency.max(1).min(stat_order.len());
    let next_operation = Arc::new(AtomicUsize::new(0));
    let stat_order: Arc<[usize]> = Arc::from(stat_order);
    let mut join_set = JoinSet::new();

    for worker_id in 0..worker_count {
        let files = Arc::clone(&workload_files.files);
        let targets = Arc::clone(&workload_files.targets);
        let stat_order = Arc::clone(&stat_order);
        let next_operation = Arc::clone(&next_operation);
        let counter = counter.clone();

        join_set.spawn(async move {
            let mut telemetry = PhaseTelemetry::default();
            loop {
                let op_index = next_operation.fetch_add(1, Ordering::Relaxed);
                if op_index >= stat_order.len() {
                    return Ok::<_, anyhow::Error>(telemetry);
                }
                let work_index = stat_order[op_index];
                let item = &files[work_index];
                let start = Instant::now();
                let metadata = fs::metadata(&item.path)
                    .await
                    .with_context(|| format!("stat {}", item.path.display()))?;
                let elapsed = start.elapsed();
                if metadata.len() != item.size {
                    bail!(
                        "stat {} reported size {}, expected {}",
                        item.path.display(),
                        metadata.len(),
                        item.size
                    );
                }
                telemetry.application_io.record(elapsed, 0);
                telemetry.record_operation(PhaseOperationLog {
                    operation_index: op_index as u64,
                    work_index,
                    worker_id,
                    target: Arc::clone(&targets[work_index]),
                    size_class: SizeClass::Small,
                    bytes: 0,
                    elapsed,
                });
                counter.inc();
            }
        });
    }

    let telemetry = collect_phase_workers(
        join_set,
        "filesystem stat worker panicked",
        "filesystem stat worker failed",
    )
    .await?;
    progress.finish();
    Ok(telemetry)
}

async fn cleanup_mount_artifacts_report(path: &Path) -> Result<OpReport> {
    let mut telemetry = PhaseTelemetry::default();
    let started = Instant::now();
    for attempt in 1..=CLEANUP_ATTEMPTS {
        match fs::remove_dir_all(path).await {
            Ok(()) => break,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => break,
            Err(err) if attempt < CLEANUP_ATTEMPTS => {
                tracing::warn!(
                    target: "studiofs.cache.profile",
                    error = %err,
                    work_root = %path.display(),
                    attempt,
                    "cache benchmark cleanup retrying"
                );
                tokio::time::sleep(CLEANUP_RETRY_DELAY).await;
            }
            Err(err) => return Err(err).with_context(|| format!("remove {}", path.display())),
        }
    }
    let elapsed = started.elapsed();
    telemetry.record(SizeClass::Small, elapsed, 0);
    Ok(phase_telemetry_to_report(&telemetry, elapsed))
}

async fn cleanup_mount_artifacts_best_effort(path: &Path, run_id: &str) -> Option<OpReport> {
    match cleanup_mount_artifacts_report(path).await {
        Ok(report) => Some(report),
        Err(error) => {
            tracing::warn!(
                target: "studiofs.cache.profile",
                run_id,
                error = %error,
                work_root = %path.display(),
                "cache benchmark cleanup failed"
            );
            None
        }
    }
}

async fn run_filesystem_writes(
    workload_files: MountedWorkloadFiles,
    order: &[usize],
    io_depth: usize,
    concurrency: usize,
    write_options: MountedWriteOptions,
    size_class_bounds: SizeClassBounds,
    progress: ProgressCounter,
) -> Result<PhaseTelemetry> {
    let queue_depth = io_depth.max(1);
    let worker_count = concurrency.max(queue_depth);
    let counter = Arc::new(AtomicUsize::new(0));
    let sem = Arc::new(Semaphore::new(queue_depth));
    let order: Arc<[usize]> = Arc::from(order);
    let mut join_set = JoinSet::new();

    for worker_id in 0..worker_count {
        let files = Arc::clone(&workload_files.files);
        let targets = Arc::clone(&workload_files.targets);
        let order = Arc::clone(&order);
        let counter = Arc::clone(&counter);
        let sem = Arc::clone(&sem);
        let progress = progress.clone();

        join_set.spawn(async move {
            let mut telemetry = PhaseTelemetry::default();
            let mut scratch = Vec::with_capacity(write_options.chunk_size);
            loop {
                let op_index = counter.fetch_add(1, Ordering::Relaxed);
                if op_index >= order.len() {
                    return Ok::<_, anyhow::Error>(telemetry);
                }
                let work_index = order[op_index];
                let item = &files[work_index];
                let permit = sem
                    .acquire()
                    .await
                    .map_err(|e| anyhow!("filesystem write semaphore closed: {e}"))?;
                let _permit = permit;
                let start = Instant::now();
                write_deterministic_file_with_buffer(
                    &item.path,
                    item.size,
                    deterministic_write_seed(item, write_options.run_seed),
                    write_options.chunk_size,
                    &mut scratch,
                    write_options.sync_all,
                    &mut telemetry,
                )
                .await
                .with_context(|| format!("write {}", item.path.display()))?;

                let elapsed = start.elapsed();
                let class = classify_size(
                    item.size,
                    size_class_bounds.small_max,
                    size_class_bounds.medium_max,
                );
                telemetry.record_operation(PhaseOperationLog {
                    operation_index: op_index as u64,
                    work_index,
                    worker_id,
                    target: Arc::clone(&targets[work_index]),
                    size_class: class,
                    bytes: item.size,
                    elapsed,
                });
                progress.inc();
            }
        });
    }

    collect_phase_workers(
        join_set,
        "filesystem write worker panicked",
        "filesystem write worker failed",
    )
    .await
}

async fn run_filesystem_reads(
    workload_files: MountedWorkloadFiles,
    order: &[usize],
    io_depth: usize,
    concurrency: usize,
    read_options: MountedReadOptions,
    size_class_bounds: SizeClassBounds,
    progress: ProgressCounter,
) -> Result<PhaseTelemetry> {
    let queue_depth = io_depth.max(1);
    let worker_count = concurrency.max(queue_depth);
    let counter = Arc::new(AtomicUsize::new(0));
    let sem = Arc::new(Semaphore::new(queue_depth));
    let order: Arc<[usize]> = Arc::from(order);
    let mut join_set = JoinSet::new();

    for worker_id in 0..worker_count {
        let files = Arc::clone(&workload_files.files);
        let targets = Arc::clone(&workload_files.targets);
        let order = Arc::clone(&order);
        let counter = Arc::clone(&counter);
        let sem = Arc::clone(&sem);
        let progress = progress.clone();

        join_set.spawn(async move {
            let mut telemetry = PhaseTelemetry::default();
            let mut read_buffer =
                Vec::with_capacity(mounted_read_chunk_size(read_options.read_size));
            let mut validation_cache = MountedReadValidationCache::default();
            loop {
                let op_index = counter.fetch_add(1, Ordering::Relaxed);
                if op_index >= order.len() {
                    return Ok::<_, anyhow::Error>(telemetry);
                }
                let work_index = order[op_index];
                let item = &files[work_index];
                let read_plan = mounted_read_plan(
                    item.size,
                    read_options.read_size,
                    read_options.full_file_reads,
                );

                let permit = sem
                    .acquire()
                    .await
                    .map_err(|e| anyhow!("filesystem read semaphore closed: {e}"))?;
                let _permit = permit;

                let validation = MountedReadValidation {
                    seed: deterministic_write_seed(item, read_options.run_seed),
                    write_chunk_size: read_options.write_chunk_size,
                };
                let start = Instant::now();
                let bytes_read = read_file_with_plan_using_buffer(
                    &item.path,
                    read_plan,
                    validation,
                    0,
                    &mut read_buffer,
                    &mut validation_cache,
                    read_options.validation_mode,
                )
                .await
                .with_context(|| format!("read {}", item.path.display()))?
                .record(&mut telemetry);
                let elapsed = start.elapsed();
                let class = classify_size(
                    item.size,
                    size_class_bounds.small_max,
                    size_class_bounds.medium_max,
                );

                telemetry.record_operation(PhaseOperationLog {
                    operation_index: op_index as u64,
                    work_index,
                    worker_id,
                    target: Arc::clone(&targets[work_index]),
                    size_class: class,
                    bytes: bytes_read,
                    elapsed,
                });
                progress.inc();
            }
        });
    }

    collect_phase_workers(
        join_set,
        "filesystem read worker panicked",
        "filesystem read worker failed",
    )
    .await
}

async fn run_filesystem_read_operations(
    workload_files: MountedWorkloadFiles,
    operations: Vec<MountedReadOperation>,
    io_depth: usize,
    concurrency: usize,
    read_options: MountedReadOptions,
    size_class_bounds: SizeClassBounds,
    progress: ProgressCounter,
) -> Result<PhaseTelemetry> {
    if operations.is_empty() {
        return Ok(PhaseTelemetry::default());
    }
    let queue_depth = io_depth.max(1);
    let worker_count = mounted_queued_read_worker_count(concurrency, queue_depth, operations.len());
    let counter = Arc::new(AtomicUsize::new(0));
    let sem = Arc::new(Semaphore::new(queue_depth));
    let operations: Arc<[MountedReadOperation]> = Arc::from(operations);
    let mut join_set = JoinSet::new();

    for worker_id in 0..worker_count {
        let files = Arc::clone(&workload_files.files);
        let targets = Arc::clone(&workload_files.targets);
        let operations = Arc::clone(&operations);
        let counter = Arc::clone(&counter);
        let sem = Arc::clone(&sem);
        let progress = progress.clone();

        join_set.spawn(async move {
            let mut telemetry = PhaseTelemetry::default();
            let mut read_buffer =
                Vec::with_capacity(mounted_read_chunk_size(read_options.read_size));
            let mut validation_cache = MountedReadValidationCache::default();
            loop {
                let op_index = counter.fetch_add(1, Ordering::Relaxed);
                let Some(operation) = operations.get(op_index) else {
                    return Ok::<_, anyhow::Error>(telemetry);
                };
                let item = &files[operation.work_index];
                let read_plan = mounted_read_plan_for_operation(
                    item.size.saturating_sub(operation.offset),
                    read_options.read_size,
                    read_options.full_file_reads,
                    operation.bytes_to_read,
                );

                let permit = sem
                    .acquire()
                    .await
                    .map_err(|e| anyhow!("filesystem public bench read semaphore closed: {e}"))?;
                let _permit = permit;

                let validation = MountedReadValidation {
                    seed: deterministic_write_seed(item, read_options.run_seed),
                    write_chunk_size: read_options.write_chunk_size,
                };
                let start = Instant::now();
                let bytes_read = read_file_with_plan_using_buffer(
                    &item.path,
                    read_plan,
                    validation,
                    operation.offset,
                    &mut read_buffer,
                    &mut validation_cache,
                    read_options.validation_mode,
                )
                .await
                .with_context(|| format!("read {}", item.path.display()))?
                .record(&mut telemetry);
                let elapsed = start.elapsed();
                let class = classify_size(
                    item.size,
                    size_class_bounds.small_max,
                    size_class_bounds.medium_max,
                );

                telemetry.record_operation(PhaseOperationLog {
                    operation_index: op_index as u64,
                    work_index: operation.work_index,
                    worker_id,
                    target: Arc::clone(&targets[operation.work_index]),
                    size_class: class,
                    bytes: bytes_read,
                    elapsed,
                });
                progress.inc();
            }
        });
    }

    collect_phase_workers(
        join_set,
        "filesystem public bench read worker panicked",
        "filesystem public bench read worker failed",
    )
    .await
}

async fn run_filesystem_writes_sequential_streams(
    workload_files: MountedWorkloadFiles,
    order: &[usize],
    stream_count: usize,
    io_depth: usize,
    write_options: MountedWriteOptions,
    size_class_bounds: SizeClassBounds,
    progress: ProgressCounter,
) -> Result<Vec<PhaseTelemetry>> {
    let segments = split_stream_segments(order, stream_count);
    let stream_slots = segments.len();
    let sem = Arc::new(Semaphore::new(io_depth.max(1)));
    let mut join_set = JoinSet::new();

    for (stream_id, segment) in segments.into_iter().enumerate() {
        let sem = Arc::clone(&sem);
        let files = Arc::clone(&workload_files.files);
        let targets = Arc::clone(&workload_files.targets);
        let progress = progress.clone();
        join_set.spawn(async move {
            let mut telemetry = PhaseTelemetry::default();
            let mut scratch = Vec::with_capacity(write_options.chunk_size);
            for work_index in segment {
                let item = &files[work_index];
                let permit = sem
                    .acquire()
                    .await
                    .map_err(|e| anyhow!("filesystem sequential write semaphore closed: {e}"))?;
                let _permit = permit;
                let start = Instant::now();
                write_deterministic_file_with_buffer(
                    &item.path,
                    item.size,
                    deterministic_write_seed(item, write_options.run_seed),
                    write_options.chunk_size,
                    &mut scratch,
                    write_options.sync_all,
                    &mut telemetry,
                )
                .await
                .with_context(|| format!("write {}", item.path.display()))?;
                let elapsed = start.elapsed();
                let class = classify_size(
                    item.size,
                    size_class_bounds.small_max,
                    size_class_bounds.medium_max,
                );
                telemetry.record_operation(PhaseOperationLog {
                    operation_index: work_index as u64,
                    work_index,
                    worker_id: stream_id,
                    target: Arc::clone(&targets[work_index]),
                    size_class: class,
                    bytes: item.size,
                    elapsed,
                });
                progress.inc();
            }
            Ok::<_, anyhow::Error>((stream_id, telemetry))
        });
    }

    collect_stream_workers(
        join_set,
        stream_slots,
        "filesystem sequential write stream panicked",
        "filesystem sequential write stream failed",
    )
    .await
}

async fn run_filesystem_reads_sequential_streams(
    workload_files: MountedWorkloadFiles,
    order: &[usize],
    stream_count: usize,
    io_depth: usize,
    read_options: MountedReadOptions,
    size_class_bounds: SizeClassBounds,
    progress: ProgressCounter,
) -> Result<Vec<PhaseTelemetry>> {
    let segments = split_stream_segments(order, stream_count);
    let stream_slots = segments.len();
    let sem = Arc::new(Semaphore::new(io_depth.max(1)));
    let mut join_set = JoinSet::new();

    for (stream_id, segment) in segments.into_iter().enumerate() {
        let sem = Arc::clone(&sem);
        let files = Arc::clone(&workload_files.files);
        let targets = Arc::clone(&workload_files.targets);
        let progress = progress.clone();
        join_set.spawn(async move {
            let mut telemetry = PhaseTelemetry::default();
            let mut read_buffer =
                Vec::with_capacity(mounted_read_chunk_size(read_options.read_size));
            let mut validation_cache = MountedReadValidationCache::default();
            for work_index in segment {
                let item = &files[work_index];
                let read_plan = mounted_read_plan(
                    item.size,
                    read_options.read_size,
                    read_options.full_file_reads,
                );
                let permit = sem
                    .acquire()
                    .await
                    .map_err(|e| anyhow!("filesystem sequential read semaphore closed: {e}"))?;
                let _permit = permit;
                let validation = MountedReadValidation {
                    seed: deterministic_write_seed(item, read_options.run_seed),
                    write_chunk_size: read_options.write_chunk_size,
                };
                let start = Instant::now();
                let bytes_read = read_file_with_plan_using_buffer(
                    &item.path,
                    read_plan,
                    validation,
                    0,
                    &mut read_buffer,
                    &mut validation_cache,
                    read_options.validation_mode,
                )
                .await
                .with_context(|| format!("read {}", item.path.display()))?
                .record(&mut telemetry);
                let elapsed = start.elapsed();
                let class = classify_size(
                    item.size,
                    size_class_bounds.small_max,
                    size_class_bounds.medium_max,
                );
                telemetry.record_operation(PhaseOperationLog {
                    operation_index: work_index as u64,
                    work_index,
                    worker_id: stream_id,
                    target: Arc::clone(&targets[work_index]),
                    size_class: class,
                    bytes: bytes_read,
                    elapsed,
                });
                progress.inc();
            }
            Ok::<_, anyhow::Error>((stream_id, telemetry))
        });
    }

    collect_stream_workers(
        join_set,
        stream_slots,
        "filesystem sequential read stream panicked",
        "filesystem sequential read stream failed",
    )
    .await
}

async fn clear_mount_artifacts(path: &Path) -> Result<()> {
    match fs::remove_dir_all(path).await {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => return Err(err).with_context(|| format!("remove {}", path.display())),
    }
    fs::create_dir_all(path)
        .await
        .with_context(|| format!("create {}", path.display()))
}

async fn capture_runtime_stats_snapshot(
    path: &Path,
    label: &str,
    warnings: &mut Vec<String>,
) -> Option<RuntimeStatsSnapshot> {
    let text = match fs::read_to_string(path).await {
        Ok(text) => text,
        Err(error) => {
            warnings.push(format!(
                "runtime stats unavailable at {} for {label}: {error}",
                path.display()
            ));
            return None;
        }
    };
    match RuntimeStatsSnapshot::parse_text(&text) {
        Ok(snapshot) => Some(snapshot),
        Err(error) => {
            warnings.push(format!(
                "runtime stats malformed at {} for {label}: {error}",
                path.display()
            ));
            None
        }
    }
}

fn build_runtime_stats_phase_deltas(
    snapshots: RuntimeStatsPhaseSnapshots<'_>,
) -> Vec<RuntimeStatsPhaseDeltaReport> {
    let mut phases = Vec::new();
    if let Some(after_write) = snapshots.after_write.as_ref() {
        push_runtime_stats_phase_delta(
            &mut phases,
            PHASE_WRITE,
            snapshots.whole_run_before,
            after_write,
        );
        if let Some(before_read) = snapshots.before_read.as_ref() {
            push_runtime_stats_phase_delta(
                &mut phases,
                "upload-transition",
                after_write,
                before_read,
            );
        }
    }

    if let (Some(before_read), Some(after_read)) = (
        snapshots.before_read.as_ref(),
        snapshots.after_read.as_ref(),
    ) {
        push_runtime_stats_phase_delta(
            &mut phases,
            PHASE_DURING_UPLOAD_READ,
            before_read,
            after_read,
        );
    }

    let mut previous = snapshots.after_read.as_ref();
    for (phase, snapshot) in [
        (PHASE_STAT, snapshots.after_stat),
        (PHASE_UPLOAD_DRAIN_WAIT, snapshots.after_drain),
        (PHASE_FIRST_READ, snapshots.after_first_read),
        (PHASE_HOT_READ, snapshots.after_hot_read),
        ("large-hot-read", snapshots.after_large_hot),
        (PHASE_PSEUDO_RANDOM_READ, snapshots.after_pseudo_random_read),
        (
            PHASE_SEQUENTIAL_MEDIUM_READ,
            snapshots.after_sequential_medium_read,
        ),
    ] {
        if let (Some(before), Some(after)) = (previous, snapshot) {
            push_runtime_stats_phase_delta(&mut phases, phase, before, after);
        }
        previous = snapshot.as_ref();
    }

    phases
}

fn push_runtime_stats_phase_delta(
    phases: &mut Vec<RuntimeStatsPhaseDeltaReport>,
    phase: &str,
    before: &RuntimeStatsSnapshot,
    after: &RuntimeStatsSnapshot,
) {
    if after.generated_unix_ms <= before.generated_unix_ms {
        return;
    }
    phases.push(RuntimeStatsPhaseDeltaReport {
        phase: phase.to_string(),
        delta: runtime_stats_delta(phase, before, after),
    });
}

pub(crate) async fn run_mounted_end_to_end(
    params: &BenchmarkConfig,
    mount_pid: u32,
    volume: &str,
    mount_point: &Path,
    work_root: &Path,
    cache_path: Option<&Path>,
) -> Result<BenchmarkReport> {
    let benchmark_result = async {
        clear_mount_artifacts(work_root)
            .await
            .context("prepare mount benchmark directory")?;

        let size_class_bounds = SizeClassBounds {
            small_max: params.size_class_small_max,
            medium_max: params.size_class_medium_max,
        };
        let workload = build_work_sizes(
            params.block_size,
            &params.sizes,
            size_class_bounds,
            params.workload_repeat,
        );
        if workload.sizes.is_empty() {
            anyhow::bail!("nothing to benchmark");
        }
        let workload_files =
            MountedWorkloadFiles::new(build_file_worklist(&workload.sizes, work_root));
        let order = build_access_sequence(
            workload_files.len(),
            params.access_pattern,
            0x55aa_55aa_d00d_f00d,
        );
        let runtime_stats_path = mount_point.join(RUNTIME_STATS_FILE_NAME_STR);

        for warmup in 0..params.warmup_runs {
            tracing::info!(
                target: "studiofs.cache.profile",
                run_id = %params.run_id,
                warmup = warmup + 1,
                total_warmups = params.warmup_runs,
                "cache benchmark warm-up cycle started"
            );
            let _ =
                run_mounted_write_phase(params, workload_files.clone(), &order, size_class_bounds)
                    .await?;
            let _ =
                run_mounted_read_phase(params, workload_files.clone(), &order, size_class_bounds)
                    .await?;
        }
        let mut runtime_stats_warnings = Vec::new();
        let runtime_stats_before = capture_runtime_stats_snapshot(
            &runtime_stats_path,
            "benchmark start",
            &mut runtime_stats_warnings,
        )
        .await;

        let cache_upload_dir = cache_path.map(|path| path.join("upload"));
        let write_path_observability_path =
            cache_path.map(|path| path.join(WRITE_PATH_OBSERVABILITY_FILE));

        let measured_write_path_before = match write_path_observability_path.as_deref() {
            Some(path) => read_write_path_observability_snapshot(path, mount_pid).await?,
            None => None,
        };
        let measured_write_path_before_for_report = measured_write_path_before.clone();
        let workload_files_ref = workload_files.clone();
        let order_ref = &order;
        let cache_upload_dir_ref = &cache_upload_dir;
        let write_path_observability_path_ref = &write_path_observability_path;
        let runtime_stats_path_ref = &runtime_stats_path;
        #[cfg(target_os = "linux")]
        let devices_before = super::device_io::capture().await;
        let (measured_run, mounted_memory, mounted_portable_profile, mounted_writeback_timeline) =
            sample_mounted_profile_during(
                mount_pid,
                write_path_observability_path_ref.as_deref(),
                |portable_profile| async move {
                    let mut runtime_stats_warnings = Vec::new();
                    let started = Instant::now();
                    let started_cpu = process_cpu_time();
                    let started_at = format!("{:.0}", jiff::Timestamp::now());

                    tracing::info!(
                        target: "studiofs.cache.profile",
                        run_id = %params.run_id,
                        phase = "e2e-write",
                        "cache benchmark phase start"
                    );
                    portable_profile.set_phase(PHASE_WRITE).await?;
                    let write_phase_started_unix_ms = unix_ms_now();
                    let writes_wall_start = Instant::now();
                    let writes_cpu_start = process_cpu_time();
                    let (writes, writes_by_stream) = run_mounted_write_phase(
                        params,
                        workload_files_ref.clone(),
                        order_ref,
                        size_class_bounds,
                    )
                    .await?;
                    let writes_wall = writes_wall_start.elapsed();
                    let writes_cpu = writes_cpu_start
                        .and_then(|start_cpu| {
                            process_cpu_time().map(|end_cpu| end_cpu.saturating_sub(start_cpu))
                        })
                        .unwrap_or_default();
                    portable_profile.finish(&writes).await?;
                    let runtime_stats_after_write = capture_runtime_stats_snapshot(
                        runtime_stats_path_ref,
                        "write phase",
                        &mut runtime_stats_warnings,
                    )
                    .await;
                    let write_path_after_write = match write_path_observability_path_ref.as_deref()
                    {
                        Some(path) => {
                            read_fresh_write_path_observability_snapshot(
                                path,
                                mount_pid,
                                write_phase_started_unix_ms,
                            )
                            .await?
                        }
                        None => None,
                    };

                    portable_profile.set_phase("upload-transition").await?;
                    let during_upload_observation =
                        if let Some(upload_dir) = cache_upload_dir_ref.as_deref() {
                            Some(
                                wait_for_pending_upload_target(
                                    write_path_observability_path_ref.as_deref(),
                                    mount_pid,
                                    Some(upload_dir),
                                    PendingUploadTarget::Active,
                                    params.during_upload_min_pending,
                                    params.during_upload_timeout,
                                )
                                .await?,
                            )
                        } else {
                            None
                        };
                    let runtime_stats_before_read = capture_runtime_stats_snapshot(
                        runtime_stats_path_ref,
                        "during-upload-read phase start",
                        &mut runtime_stats_warnings,
                    )
                    .await;

                    tracing::info!(
                        target: "studiofs.cache.profile",
                        run_id = %params.run_id,
                        phase = "e2e-read",
                        "cache benchmark phase start"
                    );
                    portable_profile.set_phase(PHASE_DURING_UPLOAD_READ).await?;
                    let reads_wall_start = Instant::now();
                    let reads_cpu_start = process_cpu_time();
                    let (reads, reads_by_stream) = run_mounted_read_phase(
                        params,
                        workload_files_ref.clone(),
                        order_ref,
                        size_class_bounds,
                    )
                    .await?;
                    let reads_wall = reads_wall_start.elapsed();
                    let reads_cpu = reads_cpu_start
                        .and_then(|start_cpu| {
                            process_cpu_time().map(|end_cpu| end_cpu.saturating_sub(start_cpu))
                        })
                        .unwrap_or_default();
                    portable_profile.finish(&reads).await?;
                    let runtime_stats_after_read = capture_runtime_stats_snapshot(
                        runtime_stats_path_ref,
                        "during-upload-read phase",
                        &mut runtime_stats_warnings,
                    )
                    .await;

                    tracing::info!(
                        target: "studiofs.cache.profile",
                        run_id = %params.run_id,
                        phase = "e2e-stat",
                        "cache benchmark phase start"
                    );
                    portable_profile.set_phase(PHASE_STAT).await?;
                    let stats_wall_start = Instant::now();
                    let stats = run_mounted_stat_phase(
                        workload_files_ref.clone(),
                        order_ref,
                        params.concurrency,
                        size_class_bounds,
                    )
                    .await?;
                    let stats_wall = stats_wall_start.elapsed();
                    portable_profile.finish(&stats).await?;
                    let runtime_stats_after_stat = capture_runtime_stats_snapshot(
                        runtime_stats_path_ref,
                        "stat phase",
                        &mut runtime_stats_warnings,
                    )
                    .await;

                    let total_wall = Instant::now() - started;
                    let total_cpu = started_cpu
                        .and_then(|cpu_start| {
                            process_cpu_time().map(|cpu_end| cpu_end.saturating_sub(cpu_start))
                        })
                        .unwrap_or_default();

                    let mut measured = MeasuredMountedPhaseResult {
                        started,
                        started_at,
                        writes,
                        writes_by_stream,
                        writes_wall,
                        writes_cpu,
                        reads,
                        reads_by_stream,
                        reads_wall,
                        reads_cpu,
                        stats,
                        stats_wall,
                        write_path_after_write,
                        runtime_stats_after_write,
                        runtime_stats_before_read,
                        runtime_stats_after_read,
                        runtime_stats_after_drain: None,
                        runtime_stats_after_first_read: None,
                        runtime_stats_after_hot_read: None,
                        runtime_stats_after_large_hot: None,
                        runtime_stats_after_pseudo_random_read: None,
                        runtime_stats_after_sequential_medium_read: None,
                        runtime_stats_after_stat,
                        runtime_stats_warnings,
                        total_wall,
                        total_cpu,
                        during_upload_observation,
                        public_read_phases: None,
                    };
                    let report_snapshot_started_unix_ms = unix_ms_now();
                    let mut measured_write_path_after_for_report =
                        match write_path_observability_path_ref.as_deref() {
                            Some(path) => {
                                read_fresh_write_path_observability_snapshot(
                                    path,
                                    mount_pid,
                                    report_snapshot_started_unix_ms,
                                )
                                .await?
                            }
                            None => None,
                        };
                    let profile = params.profile.then_some(BenchmarkProfileReport {
                        enabled: true,
                        profile_mode: "pyroscope".to_string(),
                        cpu_profile: CpuProfileReport {
                            total_wall_ms: measured.total_wall.as_secs_f64() * 1000.0,
                            total_cpu_ms: measured.total_cpu.as_secs_f64() * 1000.0,
                            cpu_utilization_percent: cpu_utilization_percent(
                                measured.total_cpu,
                                measured.total_wall,
                            ),
                            write_phase_cpu_percent: cpu_utilization_percent(
                                measured.writes_cpu,
                                measured.writes_wall,
                            ),
                            read_phase_cpu_percent: cpu_utilization_percent(
                                measured.reads_cpu,
                                measured.reads_wall,
                            ),
                        },
                        endpoint: None,
                        artifacts: Vec::new(),
                        warnings: Vec::new(),
                    });
                    let paths = (cache_path, cache_upload_dir_ref.as_deref());
                    let local_first_read_comparison = match paths {
                        (Some(cache_path), Some(upload_dir)) => {
                            let during_phase = MountedLocalFirstReadPhaseReport {
                                phase: PHASE_DURING_UPLOAD_READ.to_string(),
                                wait_target: measured
                                    .during_upload_observation
                                    .as_ref()
                                    .map(|observation| observation.target.label().to_string())
                                    .unwrap_or_else(|| {
                                        PendingUploadTarget::Active.label().to_string()
                                    }),
                                target_state_observed: measured
                                    .during_upload_observation
                                    .as_ref()
                                    .map(|observation| observation.observed)
                                    .unwrap_or(false),
                                valid_for_target: measured
                                    .during_upload_observation
                                    .as_ref()
                                    .map(|observation| observation.observed)
                                    .unwrap_or(false),
                                required_pending_uploads: measured
                                    .during_upload_observation
                                    .as_ref()
                                    .map(|observation| observation.required_pending_uploads)
                                    .unwrap_or(params.during_upload_min_pending),
                                wait_ms: measured
                                    .during_upload_observation
                                    .as_ref()
                                    .map(|observation| observation.waited.as_secs_f64() * 1000.0)
                                    .unwrap_or_default(),
                                pending_uploads_before: measured
                                    .during_upload_observation
                                    .as_ref()
                                    .map(|observation| observation.pending_uploads)
                                    .unwrap_or_default(),
                                pending_uploads_after: scan_pending_uploads(
                                    write_path_observability_path_ref.as_deref(),
                                    mount_pid,
                                    Some(upload_dir),
                                )
                                .await?,
                                validation_message: measured
                                    .during_upload_observation
                                    .as_ref()
                                    .and_then(pending_upload_validation_message),
                                results: phase_telemetry_to_report(
                                    &measured.reads,
                                    measured.reads_wall,
                                ),
                            };
                            let cache_path_for_log = upload_dir.parent().unwrap_or(upload_dir);
                            let metrics_path = write_path_observability_path_ref.as_deref();
                            let post_workload_files = workload_files_ref.clone();
                            let pending_upload_scan = PendingUploadScanContext {
                                metrics_path,
                                expected_publisher_pid: mount_pid,
                                upload_dir: Some(upload_dir),
                            };
                            let pending_uploads_before =
                                scan_pending_uploads(metrics_path, mount_pid, Some(upload_dir))
                                    .await?;
                            tracing::info!(
                                target: "studiofs.cache.profile",
                                run_id = %params.run_id,
                                phase = "e2e-upload-drain-wait",
                                pending_uploads_before,
                                "cache benchmark waiting for upload idle"
                            );
                            portable_profile.set_phase(PHASE_UPLOAD_DRAIN_WAIT).await?;
                            let idle_observation = wait_for_pending_upload_target(
                                metrics_path,
                                mount_pid,
                                Some(upload_dir),
                                PendingUploadTarget::Idle,
                                0,
                                Duration::from_secs(60),
                            )
                            .await?;
                            portable_profile.set_phase("").await?;
                            measured.runtime_stats_after_drain = capture_runtime_stats_snapshot(
                                runtime_stats_path_ref,
                                "after_drain",
                                &mut measured.runtime_stats_warnings,
                            )
                            .await;
                            let drain_phase = MountedLocalFirstReadPhaseReport {
                                phase: PHASE_UPLOAD_DRAIN_WAIT.to_string(),
                                wait_target: idle_observation.target.label().to_string(),
                                target_state_observed: idle_observation.observed,
                                valid_for_target: idle_observation.observed,
                                required_pending_uploads: idle_observation.required_pending_uploads,
                                wait_ms: idle_observation.waited.as_secs_f64() * 1000.0,
                                pending_uploads_before,
                                pending_uploads_after: idle_observation.pending_uploads,
                                validation_message: pending_upload_validation_message(
                                    &idle_observation,
                                ),
                                results: phase_telemetry_to_report(
                                    &PhaseTelemetry::default(),
                                    idle_observation.waited,
                                ),
                            };

                            tracing::info!(
                                target: "studiofs.cache.profile",
                                run_id = %params.run_id,
                                phase = "e2e-first-read",
                                cache_path = %cache_path_for_log.display(),
                                upload_dir = %upload_dir.display(),
                                "cache benchmark phase start"
                            );
                            portable_profile.set_phase(PHASE_FIRST_READ).await?;
                            let first_read = run_mounted_read_operations_with_pending_uploads(
                                "StudioFS bench first read",
                                params,
                                post_workload_files.clone(),
                                public_bench_read_operations(
                                    PublicBenchReadPhaseKind::First,
                                    &post_workload_files.files,
                                    size_class_bounds,
                                ),
                                size_class_bounds,
                                pending_upload_scan,
                            )
                            .await?;
                            portable_profile.finish(&first_read.telemetry).await?;
                            measured.runtime_stats_after_first_read =
                                capture_runtime_stats_snapshot(
                                    runtime_stats_path_ref,
                                    "first-read phase",
                                    &mut measured.runtime_stats_warnings,
                                )
                                .await;
                            let first_phase = MountedLocalFirstReadPhaseReport {
                                phase: PHASE_FIRST_READ.to_string(),
                                wait_target: idle_observation.target.label().to_string(),
                                target_state_observed: idle_observation.observed,
                                valid_for_target: idle_observation.observed,
                                required_pending_uploads: idle_observation.required_pending_uploads,
                                wait_ms: 0.0,
                                pending_uploads_before: first_read.pending_uploads_before,
                                pending_uploads_after: first_read.pending_uploads_after,
                                validation_message: pending_upload_validation_message(
                                    &idle_observation,
                                ),
                                results: phase_telemetry_to_report(
                                    &first_read.telemetry,
                                    first_read.wall,
                                ),
                            };

                            tracing::info!(
                                target: "studiofs.cache.profile",
                                run_id = %params.run_id,
                                phase = "e2e-hot-read",
                                "cache benchmark phase start"
                            );
                            portable_profile.set_phase(PHASE_HOT_READ).await?;
                            let hot_read = run_mounted_read_operations_with_pending_uploads(
                                "StudioFS bench hot read",
                                params,
                                post_workload_files.clone(),
                                public_bench_read_operations(
                                    PublicBenchReadPhaseKind::Hot,
                                    &post_workload_files.files,
                                    size_class_bounds,
                                ),
                                size_class_bounds,
                                pending_upload_scan,
                            )
                            .await?;
                            portable_profile.finish(&hot_read.telemetry).await?;
                            measured.runtime_stats_after_hot_read = capture_runtime_stats_snapshot(
                                runtime_stats_path_ref,
                                "hot-read phase",
                                &mut measured.runtime_stats_warnings,
                            )
                            .await;

                            let large_hot_read_pending_uploads_before =
                                pending_upload_scan.scan().await?;
                            let mut large_hot_reads =
                                Vec::with_capacity(PUBLIC_BENCH_LARGE_HOT_READ_RUNS);
                            for run_index in 0..PUBLIC_BENCH_LARGE_HOT_READ_RUNS {
                                tracing::info!(
                                    target: "studiofs.cache.profile",
                                    run_id = %params.run_id,
                                    phase = "e2e-large-hot-read",
                                    run = run_index + 1,
                                    "cache benchmark phase start"
                                );
                                portable_profile
                                    .set_phase(&format!("large-hot-read-{}", run_index + 1))
                                    .await?;
                                large_hot_reads.push(
                                    run_mounted_read_operations(
                                        "StudioFS bench large hot read",
                                        params,
                                        post_workload_files.clone(),
                                        public_bench_read_operations(
                                            PublicBenchReadPhaseKind::LargeHot,
                                            &post_workload_files.files,
                                            size_class_bounds,
                                        ),
                                        size_class_bounds,
                                    )
                                    .await?,
                                );
                                portable_profile
                                    .finish(&large_hot_reads[run_index].telemetry)
                                    .await?;
                            }
                            measured.runtime_stats_after_large_hot =
                                capture_runtime_stats_snapshot(
                                    runtime_stats_path_ref,
                                    "after_large_hot",
                                    &mut measured.runtime_stats_warnings,
                                )
                                .await;
                            let large_hot_read_pending_uploads_after =
                                pending_upload_scan.scan().await?;
                            let mut large_hot_read_best4 =
                                best_read_phases(large_hot_reads, PUBLIC_BENCH_LARGE_HOT_READ_BEST);
                            large_hot_read_best4.pending_uploads_before =
                                large_hot_read_pending_uploads_before;
                            large_hot_read_best4.pending_uploads_after =
                                large_hot_read_pending_uploads_after;

                            tracing::info!(
                                target: "studiofs.cache.profile",
                                run_id = %params.run_id,
                                phase = "e2e-pseudo-random-read",
                                "cache benchmark phase start"
                            );
                            portable_profile.set_phase(PHASE_PSEUDO_RANDOM_READ).await?;
                            let pseudo_random_read =
                                run_mounted_read_operations_with_pending_uploads(
                                    "StudioFS bench pseudo-random read",
                                    params,
                                    post_workload_files.clone(),
                                    public_bench_read_operations(
                                        PublicBenchReadPhaseKind::PseudoRandom,
                                        &post_workload_files.files,
                                        size_class_bounds,
                                    ),
                                    size_class_bounds,
                                    pending_upload_scan,
                                )
                                .await?;
                            portable_profile
                                .finish(&pseudo_random_read.telemetry)
                                .await?;
                            measured.runtime_stats_after_pseudo_random_read =
                                capture_runtime_stats_snapshot(
                                    runtime_stats_path_ref,
                                    "pseudo-random-read phase",
                                    &mut measured.runtime_stats_warnings,
                                )
                                .await;

                            tracing::info!(
                                target: "studiofs.cache.profile",
                                run_id = %params.run_id,
                                phase = "e2e-sequential-medium-read",
                                "cache benchmark phase start"
                            );
                            portable_profile
                                .set_phase(PHASE_SEQUENTIAL_MEDIUM_READ)
                                .await?;
                            let sequential_medium_read =
                                run_mounted_read_operations_with_pending_uploads(
                                    "StudioFS bench sequential medium read",
                                    params,
                                    post_workload_files.clone(),
                                    public_bench_read_operations(
                                        PublicBenchReadPhaseKind::SequentialMedium,
                                        &post_workload_files.files,
                                        size_class_bounds,
                                    ),
                                    size_class_bounds,
                                    pending_upload_scan,
                                )
                                .await?;
                            portable_profile
                                .finish(&sequential_medium_read.telemetry)
                                .await?;
                            measured.runtime_stats_after_sequential_medium_read =
                                capture_runtime_stats_snapshot(
                                    runtime_stats_path_ref,
                                    "sequential-medium-read phase",
                                    &mut measured.runtime_stats_warnings,
                                )
                                .await;

                            let public_read_phases = PublicBenchReadPhaseTelemetry {
                                first_read,
                                hot_read,
                                large_hot_read_best4,
                                pseudo_random_read,
                                sequential_medium_read,
                            };
                            let mut comparison_phases =
                                vec![during_phase, drain_phase, first_phase];
                            comparison_phases.extend(public_read_phase_reports(
                                &idle_observation,
                                &public_read_phases,
                            ));

                            measured_write_path_after_for_report = match metrics_path {
                                Some(path) => {
                                    read_fresh_write_path_observability_snapshot(
                                        path,
                                        mount_pid,
                                        unix_ms_now(),
                                    )
                                    .await?
                                }
                                None => None,
                            };
                            measured.public_read_phases = Some(public_read_phases);
                            Some(MountedLocalFirstReadComparisonReport {
                                cache_path: cache_path.display().to_string(),
                                upload_dir: upload_dir.display().to_string(),
                                phases: comparison_phases,
                            })
                        }
                        _ => None,
                    };
                    Ok(Box::new((
                        measured,
                        profile,
                        local_first_read_comparison,
                        measured_write_path_after_for_report,
                    )))
                },
            )
            .await?;
        #[cfg(target_os = "linux")]
        let device_io = devices_before
            .zip(super::device_io::capture().await)
            .and_then(|(before, after)| super::device_io::delta(before, after))
            .map(
                |(read_bytes, written_bytes)| super::result::HostBlockDeviceIo {
                    read_bytes,
                    written_bytes,
                },
            );
        #[cfg(not(target_os = "linux"))]
        let device_io = None;
        let (measured, profile, local_first_read_comparison, measured_write_path_after_for_report) =
            *measured_run;
        let measured_write_path_after_write_for_report = measured.write_path_after_write.clone();
        let mounted_write_path_window = build_mounted_write_path_window(
            measured_write_path_before,
            measured_write_path_after_write_for_report.clone(),
        );
        let advanced_metrics = build_advanced_metrics(
            size_class_bounds,
            &measured.writes,
            &measured.reads,
            None,
            measured.writes_wall.as_secs_f64() * 1000.0,
            measured.reads_wall.as_secs_f64() * 1000.0,
        );
        let stream_results = stream_reports_from_telemetry(
            &measured.writes_by_stream,
            &measured.reads_by_stream,
            measured.writes_wall.as_secs_f64() * 1000.0,
            measured.reads_wall.as_secs_f64() * 1000.0,
        );
        let public_bench = if params.command_name == "studiofs bench" {
            let post_upload_idle =
                mounted_post_upload_idle_report(local_first_read_comparison.as_ref());
            build_public_bench_report(
                params,
                &workload,
                &advanced_metrics,
                local_first_read_comparison.as_ref(),
                measured.public_read_phases.as_ref(),
                post_upload_idle.as_ref(),
            )
        } else {
            None
        };
        let mounted_runtime = Some(MountedRuntimeReport {
            linux_host_block_device_io: device_io,
            ..build_mounted_runtime_report(params, mount_point, cache_path, &workload)
        });
        let mounted_observability = build_mounted_observability_report(
            measured_write_path_after_for_report.as_ref(),
            mounted_memory.as_ref(),
            local_first_read_comparison.as_ref(),
        );
        let writes_report = phase_telemetry_to_report(&measured.writes, measured.writes_wall);
        let reads_report = phase_telemetry_to_report(&measured.reads, measured.reads_wall);
        let mounted_write_diagnostics = Some(build_mounted_write_diagnostics_report(
            &writes_report,
            mounted_memory.as_ref(),
            measured_write_path_before_for_report.as_ref(),
            measured_write_path_after_write_for_report.as_ref(),
        ));
        let write_path_gate = params.write_path_gate.then(|| {
            build_write_path_gate_report(
                &workload,
                &writes_report,
                &reads_report,
                mounted_portable_profile.as_ref(),
                mounted_write_diagnostics.as_ref(),
                local_first_read_comparison.as_ref(),
            )
        });
        runtime_stats_warnings.extend(measured.runtime_stats_warnings);
        let runtime_stats_after = capture_runtime_stats_snapshot(
            &runtime_stats_path,
            "benchmark end",
            &mut runtime_stats_warnings,
        )
        .await;
        let runtime_stats_path_display = runtime_stats_path.display().to_string();
        let runtime_stats = match (runtime_stats_before, runtime_stats_after) {
            (Some(before), Some(after)) => {
                let phases = build_runtime_stats_phase_deltas(RuntimeStatsPhaseSnapshots {
                    whole_run_before: &before,
                    after_write: &measured.runtime_stats_after_write,
                    before_read: &measured.runtime_stats_before_read,
                    after_read: &measured.runtime_stats_after_read,
                    after_drain: &measured.runtime_stats_after_drain,
                    after_first_read: &measured.runtime_stats_after_first_read,
                    after_hot_read: &measured.runtime_stats_after_hot_read,
                    after_large_hot: &measured.runtime_stats_after_large_hot,
                    after_pseudo_random_read: &measured.runtime_stats_after_pseudo_random_read,
                    after_sequential_medium_read: &measured
                        .runtime_stats_after_sequential_medium_read,
                    after_stat: &measured.runtime_stats_after_stat,
                });
                runtime_stats_report(
                    runtime_stats_path_display,
                    before,
                    after,
                    phases,
                    runtime_stats_warnings,
                )
            }
            _ => missing_runtime_stats_report(
                Some(runtime_stats_path_display),
                if runtime_stats_warnings.is_empty() {
                    "runtime stats were unavailable for this benchmark run".to_string()
                } else {
                    runtime_stats_warnings.join("; ")
                },
            ),
        };

        let cleanup = cleanup_mount_artifacts_best_effort(work_root, &params.run_id).await;
        let total_elapsed_ms = (Instant::now() - measured.started).as_secs_f64() * 1000.0;
        let completed_at = format!("{:.0}", jiff::Timestamp::now());

        Ok::<_, anyhow::Error>(BenchmarkReport {
            run_id: params.run_id.clone(),
            mode: "e2e".to_string(),
            cache_dir: params.target.display().to_string(),
            started_at: measured.started_at,
            completed_at,
            total_elapsed_ms,
            block_size: params.block_size,
            read_size: params.read_size,
            concurrency: params.concurrency,
            sequential_streams: params.sequential_streams,
            io_depth: params.io_depth,
            warmup_runs: params.warmup_runs,
            sizes: workload.source,
            workload_repeat: params.workload_repeat,
            workload_files: workload_files.len(),
            workload_small_files: workload.small_files,
            workload_medium_files: workload.medium_files,
            workload_large_files: workload.large_files,
            access_pattern: format!("{:?}", params.access_pattern).to_lowercase(),
            l1_limit: params.l1_limit,
            command: benchmark_command_metadata(params.command_name, "e2e", params.run_id.clone()),
            platform: benchmark_platform_metadata(),
            build: benchmark_build_metadata(),
            runtime_stats,
            work_root: Some(work_root.display().to_string()),
            volume: Some(volume.to_string()),
            mount_point: Some(mount_point.display().to_string()),
            l1_bytes: None,
            cache_pipeline: None,
            profile,
            advanced_metrics: Some(advanced_metrics),
            public_bench,
            write_path_gate,
            stream_results,
            mounted_memory,
            mounted_runtime,
            mounted_observability,
            mounted_write_path_window,
            mounted_write_diagnostics,
            mounted_writeback_timeline,
            mounted_portable_profile,
            local_first_read_comparison,
            small_file_stats: Some(phase_telemetry_to_report(
                &measured.stats,
                measured.stats_wall,
            )),
            cleanup,
            writes: writes_report,
            reads: reads_report,
        })
    }
    .await;
    match benchmark_result {
        Ok(report) => Ok(report),
        Err(err) => {
            let _ = cleanup_mount_artifacts_report(work_root).await;
            Err(err)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::result::{
        LatencyHistogramReport, OperationLogReport, SizeClassBoundaryReport, SizeClassStatsReport,
    };
    use super::*;
    use std::path::PathBuf;
    use studiofs_vfs::vfs::{VfsWritePathVfsWriteStats, VfsWritePathWinfspWritePathStats};
    use studiofs_vfs::{
        VfsPortableAllocatorStats, VfsWritePathBackpressureStats, VfsWritePathBurstStats,
        VfsWritePathDirtyPressureStats, VfsWritePathLandingZoneStats,
        VfsWritePathLocalCacheIoStats, VfsWritePathObservabilitySnapshot,
        VfsWritePathStageLatencyStats,
    };

    struct DropCounter {
        drops: Arc<AtomicUsize>,
    }

    impl Drop for DropCounter {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[tokio::test]
    async fn collect_phase_workers_drains_aborted_tasks_after_failure() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut join_set = JoinSet::new();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let pending_drops = Arc::clone(&drops);
        join_set.spawn(async move {
            let _guard = DropCounter {
                drops: pending_drops,
            };
            let _ = started_tx.send(());
            std::future::pending::<Result<PhaseTelemetry>>().await
        });
        started_rx.await.expect("pending worker started");
        join_set.spawn(async { Err::<PhaseTelemetry, _>(anyhow!("stop")) });

        let result = collect_phase_workers(join_set, "worker panicked", "worker failed").await;
        let Err(err) = result else {
            panic!("expected worker failure");
        };

        assert!(err.to_string().contains("worker failed"));
        assert_eq!(drops.load(Ordering::Relaxed), 1);
    }

    fn benchmark_config_with_block_size(block_size: u64) -> BenchmarkConfig {
        BenchmarkConfig {
            command_name: "studiofs devbench",
            target: PathBuf::from("/mnt/studiofs-benchmark"),
            block_size,
            read_size: 128 * 1024,
            size_class_small_max: 10 * 1024,
            size_class_medium_max: block_size,
            workload_repeat: 1,
            concurrency: 1,
            sequential_streams: false,
            io_depth: 1,
            warmup_runs: 0,
            sizes: super::super::workload::WorkloadSizeInput::ExplicitList(vec![4096]),
            access_pattern: super::super::BenchmarkAccessPattern::Sequential,
            during_upload_min_pending: 1,
            during_upload_timeout: Duration::from_secs(1),
            l1_limit: 64 * 1024 * 1024,
            profile: false,
            full_file_reads: false,
            write_path_gate: false,
            media_streams: false,
            run_id: "test-run".to_string(),
        }
    }

    #[test]
    fn write_path_gate_report_counts_actual_payload_files_not_size_class() {
        fn op_report(throughput_bytes_per_sec: f64) -> OpReport {
            OpReport {
                operations: 1,
                bytes: 64 * 1024,
                elapsed_ms: 1.0,
                avg_latency_ms: 1.0,
                p50_ms: 1.0,
                p95_ms: 1.0,
                p99_ms: 1.0,
                throughput_bytes_per_sec,
                latency_histogram: LatencyHistogramReport {
                    bucket_upper_bounds_ns: Vec::new(),
                    bucket_counts: Vec::new(),
                },
                operations_log: Vec::new(),
            }
        }

        let workload = WorkloadPlan {
            sizes: vec![64 * 1024],
            source: "explicit".to_string(),
            small_files: 1,
            medium_files: 0,
            large_files: 0,
        };
        let writes = op_report(64.0 * 1024.0 * 1024.0);
        let reads = op_report(32.0 * 1024.0 * 1024.0);

        let report = build_write_path_gate_report(&workload, &writes, &reads, None, None, None);

        assert_eq!(report.payload_file_count, 1);
        assert_eq!(report.payload_file_bytes, 64 * 1024);
    }

    #[test]
    fn write_path_gate_report_uses_portable_phase_cpu_when_pyroscope_profile_absent() {
        fn process_report(cpu_usage_percent_avg: Option<f64>) -> MountedPortableProcessReport {
            MountedPortableProcessReport {
                mount_pid: 42,
                sample_count: 3,
                rss_bytes_steady_state: None,
                rss_bytes_peak: None,
                virtual_memory_bytes_peak: None,
                cpu_usage_percent_avg,
                cpu_usage_percent_peak: None,
                cpu_time_ms_delta: None,
                disk_read_bytes_delta: None,
                disk_write_bytes_delta: None,
            }
        }

        fn op_report(throughput_bytes_per_sec: f64) -> OpReport {
            OpReport {
                operations: 1,
                bytes: 8 * 1024 * 1024,
                elapsed_ms: 1.0,
                avg_latency_ms: 1.0,
                p50_ms: 1.0,
                p95_ms: 1.0,
                p99_ms: 1.0,
                throughput_bytes_per_sec,
                latency_histogram: LatencyHistogramReport {
                    bucket_upper_bounds_ns: Vec::new(),
                    bucket_counts: Vec::new(),
                },
                operations_log: Vec::new(),
            }
        }

        let workload = WorkloadPlan {
            sizes: vec![8 * 1024 * 1024],
            source: "explicit".to_string(),
            small_files: 0,
            medium_files: 0,
            large_files: 1,
        };
        let portable_profile = MountedPortableProfileReport {
            process: process_report(Some(55.0)),
            allocator: None,
            phases: vec![
                MountedPortablePhaseProfileReport {
                    cpu_seconds_per_gib: None,
                    work: Default::default(),
                    phase: PHASE_WRITE.to_string(),
                    process: process_report(Some(61.0)),
                    allocator: None,
                },
                MountedPortablePhaseProfileReport {
                    cpu_seconds_per_gib: None,
                    work: Default::default(),
                    phase: PHASE_DURING_UPLOAD_READ.to_string(),
                    process: process_report(Some(47.0)),
                    allocator: None,
                },
            ],
        };

        let report = build_write_path_gate_report(
            &workload,
            &op_report(128.0 * 1024.0 * 1024.0),
            &op_report(96.0 * 1024.0 * 1024.0),
            Some(&portable_profile),
            None,
            None,
        );

        assert_eq!(report.cpu_percent, Some(55.0));
        assert_eq!(report.write_phase_cpu_percent, Some(61.0));
        assert_eq!(report.read_phase_cpu_percent, Some(47.0));
    }

    fn runtime_snapshot_at(generated_unix_ms: u64) -> RuntimeStatsSnapshot {
        RuntimeStatsSnapshot {
            generated_unix_ms,
            ..RuntimeStatsSnapshot::default()
        }
    }

    fn test_op_report_with_operations_log() -> OpReport {
        OpReport {
            operations: 1,
            bytes: 64 * 1024 * 1024,
            elapsed_ms: 120.0,
            avg_latency_ms: 120.0,
            p50_ms: 120.0,
            p95_ms: 120.0,
            p99_ms: 120.0,
            throughput_bytes_per_sec: 533.0 * 1024.0 * 1024.0,
            latency_histogram: LatencyHistogramReport {
                bucket_upper_bounds_ns: vec![50_000],
                bucket_counts: vec![0, 1],
            },
            operations_log: vec![OperationLogReport {
                operation_index: 7,
                work_index: 0,
                worker_id: 0,
                target: "/mnt/studiofs-benchmark/large.bin".to_string(),
                size_class: "large".to_string(),
                bytes: 64 * 1024 * 1024,
                elapsed_ms: 120.0,
                throughput_bytes_per_sec: 533.0 * 1024.0 * 1024.0,
            }],
        }
    }

    fn test_timed_phase(class: SizeClass, bytes: u64) -> TimedPhaseTelemetry {
        let mut telemetry = PhaseTelemetry::default();
        telemetry.record(class, Duration::from_millis(10), bytes);
        TimedPhaseTelemetry {
            telemetry,
            wall: Duration::from_millis(10),
            pending_uploads_before: 0,
            pending_uploads_after: 0,
        }
    }

    #[test]
    fn best_read_phases_uses_fastest_runs() {
        let phases = [10, 40, 20, 50, 30]
            .into_iter()
            .map(|mib| test_timed_phase(SizeClass::Large, mib * 1024 * 1024))
            .collect();

        let best = best_read_phases(phases, 2);
        let report = phase_telemetry_to_report(&best.telemetry, best.wall);

        assert_eq!(report.operations, 2);
        assert_eq!(report.bytes, 90 * 1024 * 1024);
    }

    fn test_public_read_phases() -> PublicBenchReadPhaseTelemetry {
        PublicBenchReadPhaseTelemetry {
            first_read: test_timed_phase(SizeClass::Large, 1024 * 1024),
            hot_read: test_timed_phase(SizeClass::Large, 1024 * 1024),
            large_hot_read_best4: test_timed_phase(SizeClass::Large, 4 * 1024 * 1024),
            pseudo_random_read: test_timed_phase(SizeClass::Large, 1024 * 1024),
            sequential_medium_read: test_timed_phase(SizeClass::Medium, 5 * 1024 * 1024),
        }
    }

    fn test_size_class_report(class: &str, operations: u64, bytes: u64) -> SizeClassOpReport {
        SizeClassOpReport {
            class: class.to_string(),
            operations,
            bytes,
            avg_latency_ms: 1.0,
            p50_ms: 1.0,
            p95_ms: 1.0,
            p99_ms: 1.0,
            throughput_bytes_per_sec: bytes as f64,
        }
    }

    #[test]
    fn public_bench_report_keeps_summary_metrics_without_duplicate_operation_log() {
        let mut params = benchmark_config_with_block_size(16 * 1024 * 1024);
        params.command_name = "studiofs bench";
        params.size_class_medium_max = 8 * 1024 * 1024;
        let workload = WorkloadPlan {
            sizes: vec![1024, 5 * 1024 * 1024, 4 * 1024 * 1024 * 1024],
            source: "fixed-public-bench".to_string(),
            small_files: 1,
            medium_files: 1,
            large_files: 1,
        };
        let advanced_metrics = AdvancedMetricsReport {
            size_class_boundaries: SizeClassBoundaryReport {
                small_max_bytes: 256 * 1024,
                medium_max_bytes: 8 * 1024 * 1024,
            },
            size_class_stats: SizeClassStatsReport {
                writes: vec![
                    test_size_class_report("small", 1, 1024),
                    test_size_class_report("medium", 1, 5 * 1024 * 1024),
                    test_size_class_report("large", 1, 4 * 1024 * 1024 * 1024),
                ],
                reads: Vec::new(),
            },
            cache_levels: None,
        };
        let comparison = MountedLocalFirstReadComparisonReport {
            cache_path: r"D:\cache".to_string(),
            upload_dir: r"D:\cache\upload".to_string(),
            phases: vec![MountedLocalFirstReadPhaseReport {
                phase: PHASE_DURING_UPLOAD_READ.to_string(),
                wait_target: "active".to_string(),
                target_state_observed: true,
                valid_for_target: true,
                required_pending_uploads: 1,
                wait_ms: 20.0,
                pending_uploads_before: 2,
                pending_uploads_after: 1,
                validation_message: Some("idle observation came from fallback phase".to_string()),
                results: test_op_report_with_operations_log(),
            }],
        };
        let post_upload_idle = MountedPostUploadIdleReport {
            observed: true,
            timed_out: false,
            wait_ms: 240.0,
            pending_uploads_before: 1,
            pending_uploads_after: 0,
            reason: None,
        };

        let report = build_public_bench_report(
            &params,
            &workload,
            &advanced_metrics,
            Some(&comparison),
            Some(&test_public_read_phases()),
            Some(&post_upload_idle),
        )
        .expect("public bench report");

        assert!(report.during_upload_read.metrics.operations_log.is_empty());
        assert_eq!(comparison.phases[0].results.operations_log.len(), 1);
        assert_eq!(report.during_upload_read.metrics.operations, 1);
        assert_eq!(
            report.write_metrics.large_file.bytes,
            4 * 1024 * 1024 * 1024
        );
        assert_eq!(
            report.workload.large_file_size_bytes,
            4 * 1024 * 1024 * 1024
        );
    }

    #[test]
    fn operational_read_phase_reports_retain_all_public_read_phases() {
        let observation = PendingUploadObservation {
            target: PendingUploadTarget::Idle,
            observed: true,
            required_pending_uploads: 0,
            waited: Duration::from_millis(25),
            pending_uploads: 0,
        };
        let mut phases = test_public_read_phases();
        phases.hot_read.pending_uploads_before = 4;
        phases.hot_read.pending_uploads_after = 3;
        phases.large_hot_read_best4.pending_uploads_before = 3;
        phases.large_hot_read_best4.pending_uploads_after = 2;
        phases.pseudo_random_read.pending_uploads_before = 2;
        phases.pseudo_random_read.pending_uploads_after = 1;
        phases.sequential_medium_read.pending_uploads_before = 1;
        phases.sequential_medium_read.pending_uploads_after = 0;

        let reports = public_read_phase_reports(&observation, &phases);

        assert_eq!(
            reports
                .iter()
                .map(|report| report.phase.as_str())
                .collect::<Vec<_>>(),
            vec![
                PHASE_HOT_READ,
                "large-hot-read-best4",
                PHASE_PSEUDO_RANDOM_READ,
                PHASE_SEQUENTIAL_MEDIUM_READ,
            ]
        );
        assert!(reports.iter().all(|report| report.valid_for_target));
        assert!(reports.iter().all(|report| report.results.operations > 0));
        assert_eq!(
            reports
                .iter()
                .map(|report| (report.pending_uploads_before, report.pending_uploads_after,))
                .collect::<Vec<_>>(),
            vec![(4, 3), (3, 2), (2, 1), (1, 0)]
        );
    }

    #[test]
    fn zero_operation_read_phase_is_not_valid_for_target() {
        let observation = PendingUploadObservation {
            target: PendingUploadTarget::Idle,
            observed: true,
            required_pending_uploads: 0,
            waited: Duration::from_millis(25),
            pending_uploads: 0,
        };
        let mut phases = test_public_read_phases();
        phases.pseudo_random_read = TimedPhaseTelemetry {
            telemetry: PhaseTelemetry::default(),
            wall: Duration::ZERO,
            pending_uploads_before: 0,
            pending_uploads_after: 0,
        };

        let reports = public_read_phase_reports(&observation, &phases);
        let report = reports
            .iter()
            .find(|report| report.phase == PHASE_PSEUDO_RANDOM_READ)
            .expect("pseudo-random phase report");

        assert_eq!(report.results.operations, 0);
        assert!(!report.valid_for_target);
    }

    #[test]
    fn public_bench_large_file_size_falls_back_to_max_workload_size_when_bounds_are_custom() {
        let workload = WorkloadPlan {
            sizes: vec![1024, 5 * 1024 * 1024, 4 * 1024 * 1024 * 1024],
            source: "fixed-public-bench".to_string(),
            small_files: 1,
            medium_files: 1,
            large_files: 1,
        };

        let large_size = public_bench_large_file_size_bytes(&workload, 8 * 1024 * 1024 * 1024);

        assert_eq!(large_size, 4 * 1024 * 1024 * 1024);
    }

    #[test]
    fn public_bench_read_operations_are_deterministic_and_bound_large_slices() {
        let workload = public_bench_workload();
        let files = build_file_worklist(&workload.file_sizes(), Path::new("Z:/bench"));
        let bounds = SizeClassBounds {
            small_max: crate::cli::benchmark_engine::workload::PUBLIC_BENCH_SMALL_MAX_BYTES,
            medium_max: crate::cli::benchmark_engine::workload::PUBLIC_BENCH_MEDIUM_MAX_BYTES,
        };

        let random =
            public_bench_read_operations(PublicBenchReadPhaseKind::PseudoRandom, &files, bounds);
        let first = public_bench_read_operations(PublicBenchReadPhaseKind::First, &files, bounds);
        let hot = public_bench_read_operations(PublicBenchReadPhaseKind::Hot, &files, bounds);
        let medium = public_bench_read_operations(
            PublicBenchReadPhaseKind::SequentialMedium,
            &files,
            bounds,
        );

        assert_eq!(
            random
                .iter()
                .take(12)
                .map(|op| op.work_index)
                .collect::<Vec<_>>(),
            vec![932, 794, 647, 604, 531, 905, 481, 589, 851, 365, 142, 395]
        );
        assert_eq!(
            first[workload.large_file.index].bytes_to_read,
            Some(workload.large_file.size)
        );
        assert_eq!(
            hot[workload.large_file.index].bytes_to_read,
            Some(workload.large_file.size)
        );
        let large = random
            .iter()
            .find(|operation| operation.work_index == workload.large_file.index)
            .expect("large-file random read operation");
        assert_eq!(large.bytes_to_read, Some(1024 * 1024));
        assert!(large.offset < workload.large_file.size);
        assert_eq!(
            medium
                .iter()
                .take(4)
                .map(|op| op.work_index)
                .collect::<Vec<_>>(),
            vec![1000, 1001, 1002, 1003]
        );
        assert!(medium.iter().all(|op| op.offset == 0));
        assert_eq!(medium[0].bytes_to_read, Some(files[1000].size));
    }

    #[test]
    fn mounted_read_plan_for_operation_allows_zero_remaining_bytes() {
        let plan = mounted_read_plan_for_operation(0, 1024, false, Some(1024));

        assert_eq!(plan.bytes_to_read, 0);
    }

    #[test]
    fn mounted_queued_read_worker_count_honors_io_depth_above_concurrency() {
        let workers = mounted_queued_read_worker_count(1, 32, 64);

        assert_eq!(workers, 32);
    }

    #[test]
    fn mounted_read_validation_cache_reuses_cycle_for_same_seed_and_chunk_size() {
        let mut cache = MountedReadValidationCache::default();
        let validation = MountedReadValidation {
            seed: 7,
            write_chunk_size: 16,
        };

        let first = cache.expected_cycle(validation).to_vec();
        let second = cache.expected_cycle(validation);

        assert_eq!(second, first.as_slice());
        assert_eq!(cache.seed, Some(7));
        assert_eq!(cache.write_chunk_size, 16);

        let different = cache.expected_cycle(MountedReadValidation {
            seed: 8,
            write_chunk_size: 16,
        });
        assert_ne!(different, first.as_slice());
    }

    #[test]
    fn deterministic_write_seed_is_independent_of_stream_assignment() {
        let item = WorkFile {
            path: PathBuf::from("Z:/bench/file.bin"),
            size: 1,
            index: 7,
        };

        assert_eq!(deterministic_write_seed(&item, 11), 11 + 7 + 123);
    }

    #[test]
    fn public_bench_large_offsets_do_not_drift_when_custom_bounds_classify_all_files_large() {
        let workload = public_bench_workload();
        let files = build_file_worklist(&workload.file_sizes(), Path::new("Z:/bench"));
        let operations = public_bench_read_operations(
            PublicBenchReadPhaseKind::PseudoRandom,
            &files,
            SizeClassBounds {
                small_max: 0,
                medium_max: 0,
            },
        );

        let designated_large = operations
            .iter()
            .find(|operation| operation.work_index == workload.large_file.index)
            .expect("designated large operation");

        assert_eq!(designated_large.offset, workload.large_file_read_offsets[0]);
        assert!(
            operations
                .iter()
                .take_while(|operation| operation.work_index != workload.large_file.index)
                .all(|operation| operation.offset == 0)
        );
    }

    #[test]
    fn validate_deterministic_read_chunk_uses_full_u64_offset_before_modulo() {
        let expected_cycle = [0u8, 1, 2, 3, 4, 5, 6];
        let file_offset = u64::from(u32::MAX) + 2;
        let actual: Vec<u8> = (0..3)
            .map(|checked| {
                let offset = (file_offset + checked) % expected_cycle.len() as u64;
                expected_cycle[offset as usize]
            })
            .collect();

        validate_deterministic_read_chunk(
            Path::new("Z:/bench/large.bin"),
            &actual,
            file_offset,
            &expected_cycle,
        )
        .expect("u64-offset validation should not truncate on 32-bit-sized offsets");
    }

    #[test]
    fn runtime_stats_phase_deltas_start_read_after_transition_wait() {
        let whole_run_before = runtime_snapshot_at(100);
        let after_write = runtime_snapshot_at(200);
        let before_read = runtime_snapshot_at(350);
        let after_read = runtime_snapshot_at(450);
        let after_stat = runtime_snapshot_at(500);

        let phases = build_runtime_stats_phase_deltas(RuntimeStatsPhaseSnapshots {
            whole_run_before: &whole_run_before,
            after_write: &Some(after_write),
            before_read: &Some(before_read),
            after_read: &Some(after_read),
            after_drain: &None,
            after_first_read: &None,
            after_hot_read: &None,
            after_large_hot: &None,
            after_pseudo_random_read: &None,
            after_sequential_medium_read: &None,
            after_stat: &Some(after_stat),
        });

        assert_eq!(phases[0].phase, PHASE_WRITE);
        assert_eq!(phases[0].delta.interval_ms, 100);
        assert_eq!(phases[1].phase, "upload-transition");
        assert_eq!(phases[1].delta.interval_ms, 150);
        assert_eq!(phases[2].phase, PHASE_DURING_UPLOAD_READ);
        assert_eq!(phases[2].delta.interval_ms, 100);
        assert_eq!(phases[3].phase, PHASE_STAT);
        assert_eq!(phases[3].delta.interval_ms, 50);
    }

    #[test]
    fn runtime_stats_phase_deltas_omit_stat_when_after_read_missing() {
        let whole_run_before = runtime_snapshot_at(100);
        let after_write = runtime_snapshot_at(200);
        let before_read = runtime_snapshot_at(350);
        let after_stat = runtime_snapshot_at(500);

        let phases = build_runtime_stats_phase_deltas(RuntimeStatsPhaseSnapshots {
            whole_run_before: &whole_run_before,
            after_write: &Some(after_write),
            before_read: &Some(before_read),
            after_read: &None,
            after_drain: &None,
            after_first_read: &None,
            after_hot_read: &None,
            after_large_hot: &None,
            after_pseudo_random_read: &None,
            after_sequential_medium_read: &None,
            after_stat: &Some(after_stat),
        });

        assert_eq!(phases[0].phase, PHASE_WRITE);
        assert_eq!(phases[1].phase, "upload-transition");
        assert_eq!(phases.len(), 2);
    }

    #[test]
    fn runtime_stats_phase_deltas_omit_stat_when_intermediate_missing() {
        let whole_run_before = runtime_snapshot_at(100);
        let after_stat = runtime_snapshot_at(500);

        let phases = build_runtime_stats_phase_deltas(RuntimeStatsPhaseSnapshots {
            whole_run_before: &whole_run_before,
            after_write: &None,
            before_read: &None,
            after_read: &None,
            after_drain: &None,
            after_first_read: &None,
            after_hot_read: &None,
            after_large_hot: &None,
            after_pseudo_random_read: &None,
            after_sequential_medium_read: &None,
            after_stat: &Some(after_stat),
        });

        assert!(phases.is_empty());
    }

    fn single_file_workload() -> WorkloadPlan {
        WorkloadPlan {
            sizes: vec![4096],
            source: "explicit-list(1)".to_string(),
            small_files: 1,
            medium_files: 0,
            large_files: 0,
        }
    }

    async fn write_snapshot(
        path: &Path,
        publisher_pid: u32,
        total_dirty_bytes: usize,
        dirty_limit_bytes: usize,
    ) {
        write_snapshot_with_pressure(
            path,
            publisher_pid,
            total_dirty_bytes,
            dirty_limit_bytes,
            0,
            0,
        )
        .await;
    }

    async fn write_snapshot_with_pressure(
        path: &Path,
        publisher_pid: u32,
        total_dirty_bytes: usize,
        dirty_limit_bytes: usize,
        pending_uploads: usize,
        staged_peak_bytes: usize,
    ) {
        let snapshot = VfsWritePathObservabilitySnapshot {
            publisher_pid,
            generated_unix_ms: unix_ms_now(),
            dirty_pressure: VfsWritePathDirtyPressureStats {
                total_dirty_bytes,
                dirty_limit_bytes,
                staged_peak_bytes,
                ..Default::default()
            },
            pending_uploads,
            ..Default::default()
        };
        let bytes = serde_json::to_vec(&snapshot).expect("serialize snapshot");
        fs::write(path, bytes).await.expect("write snapshot");
    }

    async fn write_snapshot_with_allocator(
        path: &Path,
        publisher_pid: u32,
        current_bytes: u64,
        peak_bytes: u64,
    ) {
        let snapshot = VfsWritePathObservabilitySnapshot {
            publisher_pid,
            generated_unix_ms: unix_ms_now(),
            allocator: Some(VfsPortableAllocatorStats {
                current_bytes,
                peak_bytes,
                allocated_total_bytes: peak_bytes,
                deallocated_total_bytes: peak_bytes.saturating_sub(current_bytes),
                allocation_count: 7,
                deallocation_count: 3,
                reallocation_count: 1,
            }),
            ..Default::default()
        };
        let bytes = serde_json::to_vec(&snapshot).expect("serialize snapshot");
        fs::write(path, bytes).await.expect("write snapshot");
    }

    #[tokio::test]
    async fn read_write_path_observability_snapshot_ignores_mismatched_publisher_pid() {
        let temp = studiofs_test_support::workspace_target_tempdir("mounted-");
        let metrics_path = temp.path().join("write_path_observability.json");
        write_snapshot(&metrics_path, 7, 512, 1024).await;

        let snapshot = read_write_path_observability_snapshot(&metrics_path, 42)
            .await
            .expect("read snapshot");

        assert!(snapshot.is_none());
    }

    // The fixture must publish strictly after the acknowledged phase start.
    async fn await_next_publish_timestamp() {
        let boundary = unix_ms_now();
        tokio::time::timeout(Duration::from_secs(1), async {
            while unix_ms_now() <= boundary {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("publication clock did not advance");
    }

    #[tokio::test]
    async fn sample_mounted_memory_during_scopes_collection_to_measured_run() {
        let temp = studiofs_test_support::workspace_target_tempdir("mounted-");
        let metrics_path = temp.path().join("write_path_observability.json");
        let mount_pid = std::process::id();

        write_snapshot(&metrics_path, mount_pid, 64, 1024).await;
        let (_, mounted_memory) =
            sample_mounted_memory_during(mount_pid, Some(&metrics_path), || async {
                await_next_publish_timestamp().await;
                write_snapshot_with_pressure(&metrics_path, mount_pid, 256, 1024, 0, 512).await;
                Ok::<_, anyhow::Error>(())
            })
            .await
            .expect("sample measured run");

        write_snapshot(&metrics_path, mount_pid, 4096, 1024).await;

        let mounted_memory = mounted_memory.expect("mounted memory");
        assert_eq!(mounted_memory.dirty_bytes_peak, Some(256));
        assert_eq!(mounted_memory.staged_bytes_peak, Some(512));
        assert_eq!(mounted_memory.dirty_limit_bytes, Some(1024));
    }

    #[tokio::test]
    async fn read_file_with_plan_rejects_corrupt_deterministic_payload() {
        let temp = studiofs_test_support::workspace_target_tempdir("mounted-");
        let path = temp.path().join("benchmark_file_000000.bin");
        fs::write(&path, vec![0xAA; 4096])
            .await
            .expect("write corrupt test payload");

        let plan = mounted_read_plan(4096, 1024, true);
        let result = read_file_with_plan(
            &path,
            plan,
            MountedReadValidation {
                seed: 123,
                write_chunk_size: 1024,
            },
            0,
        )
        .await;

        assert!(
            result.is_err(),
            "mounted reads should validate deterministic workload contents, not just byte counts"
        );
    }

    #[tokio::test]
    async fn read_file_with_plan_accepts_deterministic_payload_across_write_chunks() {
        let temp = studiofs_test_support::workspace_target_tempdir("mounted-");
        let path = temp.path().join("benchmark_file_000000.bin");
        let mut scratch = Vec::new();
        write_deterministic_file_with_buffer(
            &path,
            4096 + 257,
            123,
            1024,
            &mut scratch,
            false,
            &mut PhaseTelemetry::default(),
        )
        .await
        .expect("write deterministic test payload");

        let bytes_read = read_file_with_plan(
            &path,
            mounted_read_plan(4096 + 257, 1536, true),
            MountedReadValidation {
                seed: 123,
                write_chunk_size: 1024,
            },
            0,
        )
        .await
        .expect("read deterministic test payload");

        assert_eq!(bytes_read, 4096 + 257);
    }

    #[tokio::test]
    async fn sampled_read_validation_does_not_scan_later_chunks_for_throughput_phase() {
        let temp = studiofs_test_support::workspace_target_tempdir("mounted-");
        let path = temp.path().join("benchmark_file_000000.bin");
        let mut scratch = Vec::new();
        write_deterministic_file_with_buffer(
            &path,
            4096,
            123,
            1024,
            &mut scratch,
            false,
            &mut PhaseTelemetry::default(),
        )
        .await
        .expect("write deterministic test payload");
        let mut bytes = fs::read(&path).await.expect("read deterministic payload");
        bytes[2048] ^= 0xFF;
        fs::write(&path, bytes).await.expect("write corrupt tail");
        let mut buffer = Vec::new();
        let mut validation_cache = MountedReadValidationCache::default();

        let bytes_read = read_file_with_plan_using_buffer(
            &path,
            mounted_read_plan(4096, 1024, true),
            MountedReadValidation {
                seed: 123,
                write_chunk_size: 1024,
            },
            0,
            &mut buffer,
            &mut validation_cache,
            MountedReadValidationMode::FirstChunk,
        )
        .await
        .expect("sampled validation should only check the first chunk");

        assert_eq!(bytes_read.bytes, 4096);
    }

    #[tokio::test]
    async fn mounted_stat_phase_records_only_small_files() {
        let temp = studiofs_test_support::workspace_target_tempdir("mounted-");
        let small_path = temp.path().join("small.bin");
        let medium_path = temp.path().join("medium.bin");
        fs::write(&small_path, vec![0x11; 1024])
            .await
            .expect("write small file");
        fs::write(&medium_path, vec![0x22; 8192])
            .await
            .expect("write medium file");
        let workload_files = MountedWorkloadFiles::new(vec![
            WorkFile {
                path: small_path,
                size: 1024,
                index: 0,
            },
            WorkFile {
                path: medium_path,
                size: 8192,
                index: 1,
            },
        ]);

        let telemetry = run_mounted_stat_phase(
            workload_files,
            &[0, 1],
            4,
            SizeClassBounds {
                small_max: 1024,
                medium_max: 8192,
            },
        )
        .await
        .expect("stat phase");
        let report = phase_telemetry_to_report(&telemetry, Duration::from_millis(1));

        assert_eq!(report.operations, 1);
        assert_eq!(report.bytes, 0);
        assert_eq!(report.operations_log.len(), 1);
        assert_eq!(report.operations_log[0].work_index, 0);
        assert_eq!(report.operations_log[0].size_class, "small");
    }

    #[tokio::test]
    async fn cleanup_mount_artifacts_best_effort_keeps_report_on_cleanup_failure() {
        let temp = studiofs_test_support::workspace_target_tempdir("mounted-");
        let file_path = temp.path().join("not-a-directory");
        fs::write(&file_path, b"still here")
            .await
            .expect("write file");

        let cleanup = cleanup_mount_artifacts_best_effort(&file_path, "run-1").await;

        assert!(cleanup.is_none());
        assert!(file_path.exists());
    }

    #[tokio::test]
    async fn sample_mounted_profile_during_tracks_phase_and_allocator_peaks() {
        let temp = studiofs_test_support::workspace_target_tempdir("mounted-");
        let metrics_path = temp.path().join("write_path_observability.json");
        let mount_pid = std::process::id();

        write_snapshot_with_allocator(&metrics_path, mount_pid, 64, 128).await;
        let metrics_path_ref = &metrics_path;
        let (_, mounted_memory, portable_profile, _) = sample_mounted_profile_during(
            mount_pid,
            Some(&metrics_path),
            move |profile| async move {
                profile.set_phase(PHASE_WRITE).await?;
                await_next_publish_timestamp().await;
                write_snapshot_with_allocator(metrics_path_ref, mount_pid, 256, 512).await;
                profile.set_phase(PHASE_DURING_UPLOAD_READ).await?;
                await_next_publish_timestamp().await;
                write_snapshot_with_allocator(metrics_path_ref, mount_pid, 128, 1024).await;
                Ok::<_, anyhow::Error>(())
            },
        )
        .await
        .expect("sample mounted profile");

        assert!(mounted_memory.is_some());
        let portable_profile = portable_profile.expect("portable profile");
        assert_eq!(
            portable_profile.allocator.as_ref().unwrap().peak_bytes,
            1024
        );
        assert!(
            portable_profile
                .phases
                .iter()
                .any(|phase| phase.phase == PHASE_WRITE
                    && phase.allocator.as_ref().unwrap().peak_bytes == 512)
        );
        assert!(
            portable_profile
                .phases
                .iter()
                .any(|phase| phase.phase == PHASE_DURING_UPLOAD_READ
                    && phase.allocator.as_ref().unwrap().peak_bytes == 1024)
        );
    }

    #[test]
    fn pending_upload_validation_message_explains_missing_active_uploads() {
        let observation = PendingUploadObservation {
            target: PendingUploadTarget::Active,
            observed: false,
            required_pending_uploads: 4,
            waited: Duration::from_secs(10),
            pending_uploads: 0,
        };

        assert_eq!(
            pending_upload_validation_message(&observation).as_deref(),
            Some("did not observe pending_uploads >= 4 before timeout")
        );
    }

    #[test]
    fn pending_upload_validation_message_explains_missing_idle_uploads() {
        let observation = PendingUploadObservation {
            target: PendingUploadTarget::Idle,
            observed: false,
            required_pending_uploads: 0,
            waited: Duration::from_secs(60),
            pending_uploads: 2,
        };

        assert_eq!(
            pending_upload_validation_message(&observation).as_deref(),
            Some("did not observe pending_uploads == 0 before timeout")
        );
    }

    #[tokio::test]
    async fn scan_pending_uploads_prefers_live_snapshot_pending_count() {
        let temp = studiofs_test_support::workspace_target_tempdir("mounted-");
        let metrics_path = temp.path().join("write_path_observability.json");
        let upload_dir = temp.path().join("upload");
        fs::create_dir_all(&upload_dir)
            .await
            .expect("create legacy upload dir");
        fs::write(upload_dir.join("legacy.pending"), b"legacy")
            .await
            .expect("write legacy pending artifact");
        write_snapshot_with_pressure(&metrics_path, 42, 0, 1024, 7, 0).await;

        assert_eq!(
            scan_pending_uploads(Some(&metrics_path), 42, Some(&upload_dir))
                .await
                .expect("scan pending uploads"),
            7
        );
    }

    #[test]
    fn mounted_write_path_window_is_absent_when_both_snapshots_missing() {
        assert!(build_mounted_write_path_window(None, None).is_none());
    }

    #[test]
    fn sfs1365_device_json_distinguishes_absence_and_idle() {
        let mut report = build_mounted_runtime_report(
            &benchmark_config_with_block_size(4096),
            Path::new("/mnt/studiofs-benchmark"),
            None,
            &single_file_workload(),
        );
        let key = "linux_host_block_device_io";
        assert!(serde_json::to_value(&report).unwrap().get(key).is_none());
        report.linux_host_block_device_io = Some(super::super::result::HostBlockDeviceIo {
            read_bytes: 0,
            written_bytes: 512,
        });
        let json = serde_json::to_value(report).unwrap();
        assert_eq!(json[key]["read_bytes"], 0);
        assert_eq!(json[key]["written_bytes"], 512);
    }

    #[test]
    fn mounted_runtime_report_uses_schema_chunk_size_not_block_size() {
        let block_size = studiofs_meta::schema::DEFAULT_CHUNK_SIZE as u64 / 2;
        let params = benchmark_config_with_block_size(block_size);
        let workload = single_file_workload();

        let report = build_mounted_runtime_report(
            &params,
            Path::new("/mnt/studiofs-benchmark"),
            None,
            &workload,
        );

        assert_eq!(report.block_size, block_size);
        assert_eq!(
            report.chunk_size,
            studiofs_meta::schema::DEFAULT_CHUNK_SIZE as u64
        );
    }

    #[test]
    fn mounted_observability_staging_throughput_uses_cumulative_payload_bytes() {
        let snapshot = VfsWritePathObservabilitySnapshot {
            uptime_secs: 2.0,
            dirty_pressure: VfsWritePathDirtyPressureStats {
                pending_persisted_slice_bytes: 999,
                ..Default::default()
            },
            payload_burst: VfsWritePathBurstStats {
                total_bytes: 4096,
                ..Default::default()
            },
            ..Default::default()
        };

        let report = build_mounted_observability_report(Some(&snapshot), None, None)
            .expect("observability report");
        let cached_store = report.cached_store.expect("cached store report");

        assert_eq!(cached_store.staging_bytes, 999);
        assert_eq!(cached_store.staging_throughput_bytes_per_sec, 2048.0);
    }

    #[test]
    fn mounted_writeback_timeline_accumulates_second_deltas() {
        let mut timeline = MountedWritebackTimelineAccumulator::new(1000);
        let before = VfsWritePathObservabilitySnapshot {
            generated_unix_ms: 10_000,
            winfsp_write_path: VfsWritePathWinfspWritePathStats {
                write_bytes: 10 * 1024 * 1024,
                ..Default::default()
            },
            payload_burst: VfsWritePathBurstStats {
                total_bytes: 5 * 1024 * 1024,
                ..Default::default()
            },
            payload_persist: VfsWritePathStageLatencyStats {
                calls: 2,
                total_ms: 6.0,
                ..Default::default()
            },
            local_cache_io: VfsWritePathLocalCacheIoStats {
                calls: 2,
                backend_io_total_ms: 5.0,
                backend_io_max_ms: 3.0,
                ..Default::default()
            },
            write_backpressure: VfsWritePathBackpressureStats {
                events: 1,
                wait_total_ms: 4,
                soft_throttle_events: 1,
                hard_events: 0,
                ..Default::default()
            },
            upload: studiofs_vfs::VfsUploadStats {
                completed_upload_bytes: 1024,
                ..Default::default()
            },
            cache_pipeline: studiofs_vfs::VfsCachePipelineStats {
                materialize: studiofs_vfs::VfsCachePipelineMaterializeStats {
                    batches: 3,
                    payloads: 6,
                    bytes: 24 * 1024 * 1024,
                    ..Default::default()
                },
            },
            fetch: studiofs_vfs::VfsFetchStats {
                ..Default::default()
            },
            ..Default::default()
        };
        let after = VfsWritePathObservabilitySnapshot {
            generated_unix_ms: 11_000,
            winfsp_write_path: VfsWritePathWinfspWritePathStats {
                write_bytes: 74 * 1024 * 1024,
                ..Default::default()
            },
            payload_burst: VfsWritePathBurstStats {
                total_bytes: 37 * 1024 * 1024,
                ..Default::default()
            },
            payload_persist: VfsWritePathStageLatencyStats {
                calls: 10,
                total_ms: 50.0,
                ..Default::default()
            },
            local_cache_io: VfsWritePathLocalCacheIoStats {
                calls: 11,
                backend_io_total_ms: 45.0,
                backend_io_max_ms: 12.0,
                ..Default::default()
            },
            write_backpressure: VfsWritePathBackpressureStats {
                events: 4,
                wait_total_ms: 29,
                soft_throttle_events: 3,
                hard_events: 1,
                ..Default::default()
            },
            dirty_pressure: VfsWritePathDirtyPressureStats {
                writer_stack_dirty_bytes: 64 * 1024 * 1024,
                pending_persisted_slice_bytes: 128 * 1024 * 1024,
                pending_upload_bytes: 256 * 1024 * 1024,
                ..Default::default()
            },
            upload: studiofs_vfs::VfsUploadStats {
                pending_uploads: 4,
                active_uploads: 2,
                completed_upload_bytes: 17 * 1024 * 1024 + 1024,
                ..Default::default()
            },
            cache_pipeline: studiofs_vfs::VfsCachePipelineStats {
                materialize: studiofs_vfs::VfsCachePipelineMaterializeStats {
                    batches: 11,
                    payloads: 22,
                    bytes: 88 * 1024 * 1024,
                    inflight_batches: 1,
                    inflight_batches_peak: 2,
                },
            },
            fetch: studiofs_vfs::VfsFetchStats {
                ..Default::default()
            },
            ..Default::default()
        };

        timeline.observe(PHASE_WRITE, &before);
        timeline.observe(PHASE_WRITE, &after);
        let report = timeline.into_report().expect("timeline report");

        assert_eq!(report.bucket_ms, 1000);
        assert_eq!(report.samples.len(), 1);
        let sample = &report.samples[0];
        assert_eq!(sample.elapsed_ms, 1000);
        assert_eq!(sample.phase, PHASE_WRITE);
        assert_eq!(
            sample.foreground_write_bytes_per_sec,
            64.0 * 1024.0 * 1024.0
        );
        assert_eq!(sample.payload_persist_bytes_per_sec, 32.0 * 1024.0 * 1024.0);
        assert_eq!(
            sample.upload_completed_bytes_per_sec,
            17.0 * 1024.0 * 1024.0
        );
        assert_eq!(sample.pending_upload_bytes, 256 * 1024 * 1024);
        assert_eq!(sample.upload_queue_depth, 4);
        assert_eq!(sample.active_uploads, 2);
        assert_eq!(sample.backpressure_events_delta, 3);
        assert_eq!(sample.backpressure_wait_ms_delta, 25);
        assert_eq!(sample.soft_throttle_events_delta, 2);
        assert_eq!(sample.hard_backpressure_events_delta, 1);
        assert_eq!(sample.materialization_calls_delta, 8);
        assert_eq!(sample.materialization_total_ms_delta, 44.0);
        assert_eq!(sample.cache_materialize_batches_delta, 8);
        assert_eq!(sample.cache_materialize_payloads_delta, 16);
        assert_eq!(sample.cache_materialize_bytes_delta, 64 * 1024 * 1024);
        assert_eq!(sample.local_cache_io_calls_delta, 9);
        assert_eq!(sample.local_cache_backend_io_total_ms_delta, 40.0);
        assert_eq!(sample.local_cache_backend_io_cumulative_max_ms, 12.0);
    }

    #[test]
    fn post_upload_idle_report_uses_visible_upload_drain_wait_phase() {
        let comparison = MountedLocalFirstReadComparisonReport {
            cache_path: r"D:\cache".to_string(),
            upload_dir: r"D:\cache\upload".to_string(),
            phases: vec![
                MountedLocalFirstReadPhaseReport {
                    phase: PHASE_UPLOAD_DRAIN_WAIT.to_string(),
                    wait_target: "idle".to_string(),
                    target_state_observed: true,
                    valid_for_target: true,
                    required_pending_uploads: 0,
                    wait_ms: 1234.0,
                    pending_uploads_before: 9,
                    pending_uploads_after: 0,
                    validation_message: None,
                    results: super::super::result::OpReport {
                        operations: 2,
                        bytes: 8 * 1024 * 1024,
                        elapsed_ms: 100.0,
                        avg_latency_ms: 50.0,
                        p50_ms: 50.0,
                        p95_ms: 50.0,
                        p99_ms: 50.0,
                        throughput_bytes_per_sec: 80.0 * 1024.0 * 1024.0,
                        latency_histogram: super::super::result::LatencyHistogramReport {
                            bucket_upper_bounds_ns: vec![50_000],
                            bucket_counts: vec![2, 0],
                        },
                        operations_log: Vec::new(),
                    },
                },
                MountedLocalFirstReadPhaseReport {
                    phase: "post-upload-read".to_string(),
                    wait_target: "idle".to_string(),
                    target_state_observed: true,
                    valid_for_target: true,
                    required_pending_uploads: 0,
                    wait_ms: 0.0,
                    pending_uploads_before: 0,
                    pending_uploads_after: 0,
                    validation_message: None,
                    results: super::super::result::OpReport {
                        operations: 1,
                        bytes: 8 * 1024 * 1024,
                        elapsed_ms: 50.0,
                        avg_latency_ms: 50.0,
                        p50_ms: 50.0,
                        p95_ms: 50.0,
                        p99_ms: 50.0,
                        throughput_bytes_per_sec: 160.0 * 1024.0 * 1024.0,
                        latency_histogram: super::super::result::LatencyHistogramReport {
                            bucket_upper_bounds_ns: vec![50_000],
                            bucket_counts: vec![1, 0],
                        },
                        operations_log: Vec::new(),
                    },
                },
            ],
        };

        let report = mounted_post_upload_idle_report(Some(&comparison)).expect("idle report");

        assert_eq!(report.wait_ms, 1234.0);
        assert_eq!(report.pending_uploads_before, 9);
        assert_eq!(report.pending_uploads_after, 0);
    }

    #[test]
    fn post_upload_idle_report_marks_legacy_post_upload_read_fallback() {
        let comparison = MountedLocalFirstReadComparisonReport {
            cache_path: r"D:\cache".to_string(),
            upload_dir: r"D:\cache\upload".to_string(),
            phases: vec![MountedLocalFirstReadPhaseReport {
                phase: "post-upload-read".to_string(),
                wait_target: "idle".to_string(),
                target_state_observed: true,
                valid_for_target: true,
                required_pending_uploads: 0,
                wait_ms: 0.0,
                pending_uploads_before: 0,
                pending_uploads_after: 0,
                validation_message: Some("idle observation came from fallback phase".to_string()),
                results: super::super::result::OpReport {
                    operations: 1,
                    bytes: 8 * 1024 * 1024,
                    elapsed_ms: 50.0,
                    avg_latency_ms: 50.0,
                    p50_ms: 50.0,
                    p95_ms: 50.0,
                    p99_ms: 50.0,
                    throughput_bytes_per_sec: 160.0 * 1024.0 * 1024.0,
                    latency_histogram: super::super::result::LatencyHistogramReport {
                        bucket_upper_bounds_ns: vec![50_000],
                        bucket_counts: vec![1, 0],
                    },
                    operations_log: Vec::new(),
                },
            }],
        };

        let report = mounted_post_upload_idle_report(Some(&comparison)).expect("idle report");

        assert_eq!(report.wait_ms, 0.0);
        assert_eq!(
            report.reason.as_deref(),
            Some(
                "idle observation came from fallback phase (upload-drain-wait phase missing; using legacy post-upload-read fallback)"
            )
        );
    }

    #[tokio::test]
    async fn sfs1291_buffered_first_write_acceptance_counts_only_the_first_chunk() {
        let temp = studiofs_test_support::workspace_target_tempdir("mounted-");
        for size in [10, 0] {
            let mut work = PhaseTelemetry::default();
            write_deterministic_file_with_buffer(
                &temp.path().join("output"),
                size,
                0,
                4,
                &mut Vec::new(),
                false,
                &mut work,
            )
            .await
            .unwrap();
            let row = serde_json::to_value(work.work_report()).unwrap();
            let acceptance = &row["first_nonempty_write_buffered_acceptance"];
            if size == 0 {
                assert!(acceptance.is_null());
            } else {
                assert_eq!(acceptance["operations"], 1);
                assert_eq!(acceptance["bytes"], 4);
            }
            assert!(row.get("first_nonempty_write").is_none());
            assert_eq!(row["application_io"]["bytes"], size);
            assert_eq!(row["flush"]["operations"], 1);
            assert!(row["sync_all"].is_null());
        }
    }

    #[test]
    fn deterministic_write_chunks_cover_file_without_full_file_buffer() {
        let chunks = deterministic_write_chunks(10, 4);

        assert_eq!(chunks, vec![(0, 4), (4, 4), (8, 2)]);
        assert!(chunks.iter().all(|(_, len)| *len <= 4));
    }

    #[test]
    fn mounted_operator_read_plan_reads_full_file_in_read_size_chunks() {
        let plan = mounted_read_plan(8 * 1024 * 1024 * 1024, 4 * 1024 * 1024, true);

        assert_eq!(plan.bytes_to_read, 8 * 1024 * 1024 * 1024);
        assert_eq!(plan.chunk_size, 4 * 1024 * 1024);
    }

    #[test]
    fn mounted_sampled_read_plan_keeps_single_sample_read() {
        let plan = mounted_read_plan(8 * 1024 * 1024 * 1024, 4 * 1024 * 1024, false);

        assert_eq!(plan.bytes_to_read, 4 * 1024 * 1024);
        assert_eq!(plan.chunk_size, 4 * 1024 * 1024);
    }

    #[test]
    fn mounted_write_diagnostics_uses_upload_accounting_when_payload_burst_is_unavailable() {
        let after = VfsWritePathObservabilitySnapshot {
            winfsp_write_path: VfsWritePathWinfspWritePathStats {
                write_bytes: 1024,
                ..Default::default()
            },
            upload: studiofs_vfs::VfsUploadStats {
                pending_upload_bytes: 400,
                completed_upload_bytes: 624,
                ..Default::default()
            },
            ..Default::default()
        };
        let memory = MountedMemoryReport {
            mount_pid: 4242,
            rss_bytes_steady_state: Some(512),
            rss_bytes_peak: Some(512),
            dirty_bytes_steady_state: Some(0),
            dirty_bytes_peak: Some(0),
            staged_bytes_peak: Some(0),
            dirty_limit_bytes: Some(2 * 1024 * 1024 * 1024),
        };
        let writes = super::super::result::OpReport {
            operations: 1,
            bytes: 1024,
            elapsed_ms: 1.0,
            avg_latency_ms: 1.0,
            p50_ms: 1.0,
            p95_ms: 1.0,
            p99_ms: 1.0,
            throughput_bytes_per_sec: 1_200.0 * 1024.0 * 1024.0,
            latency_histogram: super::super::result::LatencyHistogramReport {
                bucket_upper_bounds_ns: vec![50_000],
                bucket_counts: vec![1, 0],
            },
            operations_log: Vec::new(),
        };

        let diagnostics =
            build_mounted_write_diagnostics_report(&writes, Some(&memory), None, Some(&after));

        assert_eq!(diagnostics.payload_accounted_bytes_delta, 1024);
        assert_eq!(diagnostics.known_local_write_amplification, Some(1.0));
        assert!(diagnostics.pass);
    }

    #[test]
    fn mounted_write_diagnostics_reports_gate_metrics_from_write_path_window() {
        let before = VfsWritePathObservabilitySnapshot {
            winfsp_write_path: VfsWritePathWinfspWritePathStats {
                write_bytes: 100,
                ..Default::default()
            },
            vfs_write_path: VfsWritePathVfsWriteStats {
                write_bytes: 100,
                ..Default::default()
            },
            payload_burst: VfsWritePathBurstStats {
                total_bytes: 100,
                ..Default::default()
            },
            landing_zone: VfsWritePathLandingZoneStats {
                accepted_bytes: 0,
                ..Default::default()
            },
            payload_persist: VfsWritePathStageLatencyStats {
                calls: 2,
                ..Default::default()
            },
            cache_pipeline: studiofs_vfs::VfsCachePipelineStats {
                materialize: studiofs_vfs::VfsCachePipelineMaterializeStats {
                    batches: 3,
                    payloads: 6,
                    bytes: 768,
                    ..Default::default()
                },
            },
            local_cache_io: VfsWritePathLocalCacheIoStats {
                calls: 4,
                backend_io_total_ms: 11.0,
                ..Default::default()
            },
            write_backpressure: VfsWritePathBackpressureStats {
                hard_events: 1,
                soft_throttle_events: 2,
                ..Default::default()
            },
            ..Default::default()
        };
        let after = VfsWritePathObservabilitySnapshot {
            winfsp_write_path: VfsWritePathWinfspWritePathStats {
                write_bytes: 1124,
                ..Default::default()
            },
            vfs_write_path: VfsWritePathVfsWriteStats {
                write_bytes: 1124,
                ..Default::default()
            },
            payload_burst: VfsWritePathBurstStats {
                total_bytes: 1124,
                ..Default::default()
            },
            landing_zone: VfsWritePathLandingZoneStats {
                accepted_bytes: 0,
                ..Default::default()
            },
            payload_persist: VfsWritePathStageLatencyStats {
                calls: 10,
                ..Default::default()
            },
            cache_pipeline: studiofs_vfs::VfsCachePipelineStats {
                materialize: studiofs_vfs::VfsCachePipelineMaterializeStats {
                    batches: 11,
                    payloads: 22,
                    bytes: 1792,
                    ..Default::default()
                },
            },
            local_cache_io: VfsWritePathLocalCacheIoStats {
                calls: 14,
                backend_io_total_ms: 51.0,
                ..Default::default()
            },
            write_backpressure: VfsWritePathBackpressureStats {
                hard_events: 3,
                soft_throttle_events: 7,
                ..Default::default()
            },
            dirty_pressure: VfsWritePathDirtyPressureStats {
                writer_stack_dirty_bytes: 64,
                pending_persisted_slice_bytes: 128,
                pending_upload_bytes: 256,
                cache_pressure_bytes: 384,
                total_accounted_bytes: 512,
                ..Default::default()
            },
            ..Default::default()
        };
        let memory = MountedMemoryReport {
            mount_pid: 4242,
            rss_bytes_steady_state: Some(768 * 1024 * 1024),
            rss_bytes_peak: Some(1024 * 1024 * 1024),
            dirty_bytes_steady_state: Some(128),
            dirty_bytes_peak: Some(256),
            staged_bytes_peak: Some(512),
            dirty_limit_bytes: Some(2 * 1024 * 1024 * 1024),
        };
        let writes = super::super::result::OpReport {
            operations: 1,
            bytes: 1024,
            elapsed_ms: 1.0,
            avg_latency_ms: 1.0,
            p50_ms: 1.0,
            p95_ms: 1.0,
            p99_ms: 1.0,
            throughput_bytes_per_sec: 1_200.0 * 1024.0 * 1024.0,
            latency_histogram: super::super::result::LatencyHistogramReport {
                bucket_upper_bounds_ns: vec![50_000],
                bucket_counts: vec![1, 0],
            },
            operations_log: Vec::new(),
        };

        let diagnostics = build_mounted_write_diagnostics_report(
            &writes,
            Some(&memory),
            Some(&before),
            Some(&after),
        );

        assert!(diagnostics.pass);
        assert!(diagnostics.write_throughput_target_met);
        assert_eq!(diagnostics.rss_target_met, Some(true));
        assert_eq!(diagnostics.payload_persisted_bytes_delta, 1024);
        assert_eq!(diagnostics.cache_materialize_batches_delta, 8);
        assert_eq!(diagnostics.cache_materialize_payloads_delta, 16);
        assert_eq!(diagnostics.cache_materialize_bytes_delta, 1024);
        assert_eq!(diagnostics.landing_accepted_bytes_delta, 0);
        assert_eq!(diagnostics.known_local_write_amplification, Some(1.0));
        assert!(!diagnostics.landing_journal_active);
        assert_eq!(diagnostics.total_accounted_bytes_after, Some(512));
        assert_eq!(diagnostics.hard_backpressure_events_delta, 2);
        assert_eq!(diagnostics.soft_throttle_events_delta, 5);
        assert!(diagnostics.blockers.is_empty());
    }

    #[test]
    fn mounted_write_diagnostics_clamps_async_accounting_to_accepted_write_bytes() {
        let gib = 1024 * 1024 * 1024;
        let after = VfsWritePathObservabilitySnapshot {
            vfs_write_path: VfsWritePathVfsWriteStats {
                write_bytes: gib,
                ..Default::default()
            },
            upload: studiofs_vfs::VfsUploadStats {
                completed_upload_bytes: 652 * 1024 * 1024,
                pending_upload_bytes: 64 * 1024 * 1024,
                ..Default::default()
            },
            cache_pipeline: studiofs_vfs::VfsCachePipelineStats {
                materialize: studiofs_vfs::VfsCachePipelineMaterializeStats {
                    bytes: 844 * 1024 * 1024,
                    ..Default::default()
                },
            },
            dirty_pressure: VfsWritePathDirtyPressureStats {
                writer_stack_dirty_bytes: 116 * 1024 * 1024,
                pending_persisted_slice_bytes: 128 * 1024 * 1024,
                pending_upload_bytes: 64 * 1024 * 1024,
                total_accounted_bytes: 308 * 1024 * 1024,
                ..Default::default()
            },
            ..Default::default()
        };
        let writes = super::super::result::OpReport {
            operations: 1,
            bytes: gib,
            elapsed_ms: 1.0,
            avg_latency_ms: 1.0,
            p50_ms: 1.0,
            p95_ms: 1.0,
            p99_ms: 1.0,
            throughput_bytes_per_sec: 1_200.0 * 1024.0 * 1024.0,
            latency_histogram: super::super::result::LatencyHistogramReport {
                bucket_upper_bounds_ns: vec![50_000],
                bucket_counts: vec![1, 0],
            },
            operations_log: Vec::new(),
        };

        let diagnostics = build_mounted_write_diagnostics_report(&writes, None, None, Some(&after));

        assert_eq!(diagnostics.payload_accounted_bytes_delta, gib);
        assert_eq!(diagnostics.known_local_write_amplification, Some(1.0));
    }

    #[tokio::test]
    async fn sfs1293_short_phases_have_ordered_process_boundaries() {
        let (_, _, profile, _) =
            sample_mounted_profile_during(std::process::id(), None, |control| async move {
                control.set_phase(PHASE_WRITE).await?;
                control.set_phase(PHASE_UPLOAD_DRAIN_WAIT).await?;
                control.set_phase(PHASE_FIRST_READ).await?;
                Ok(())
            })
            .await
            .unwrap();
        let phases = profile.unwrap().phases;
        assert_eq!(
            phases.iter().map(|p| p.phase.as_str()).collect::<Vec<_>>(),
            [PHASE_WRITE, PHASE_UPLOAD_DRAIN_WAIT, PHASE_FIRST_READ]
        );
        assert!(
            phases
                .iter()
                .all(|p| p.process.sample_count >= 2 && p.process.rss_bytes_peak.is_some())
        );
    }

    #[test]
    fn sfs1293_single_sample_and_reset_are_unknown() {
        let mut acc = MountedPortableProcessAccumulator::new(1);
        let mut sample = MountedProcessTelemetrySample {
            observed: PhaseClock::now(),
            rss_bytes: 1,
            virtual_memory_bytes: 1,
            cpu_usage_percent: 0.,
            cpu_time_ms: 5,
            disk_read_bytes_total: 0,
            disk_write_bytes_total: 0,
        };
        acc.observe(&sample);
        assert_eq!(acc.into_report().unwrap().cpu_time_ms_delta, None);
        for (end, expected) in [(4, None), (5, Some(0)), (8, Some(3))] {
            let mut acc = MountedPortableProcessAccumulator::new(1);
            sample.cpu_time_ms = 5;
            acc.observe(&sample);
            sample.cpu_time_ms = end;
            acc.observe(&sample);
            assert_eq!(acc.into_report().unwrap().cpu_time_ms_delta, expected);
        }
    }

    #[tokio::test]
    async fn sfs1293_stale_idle_is_not_drain_proof() {
        let temp = studiofs_test_support::workspace_target_tempdir("mounted-");
        let metrics = temp.path().join("metrics");
        fs::write(
            &metrics,
            serde_json::to_vec(&VfsWritePathObservabilitySnapshot {
                publisher_pid: 42,
                ..Default::default()
            })
            .unwrap(),
        )
        .await
        .unwrap();
        for pid in [42, 43] {
            let result = wait_for_pending_upload_target(
                Some(&metrics),
                pid,
                Some(temp.path()),
                PendingUploadTarget::Idle,
                0,
                Duration::ZERO,
            )
            .await;
            assert!(result.is_err());
        }
    }

    #[test]
    fn sfs1293_runtime_order_and_gaps() {
        let phases = build_runtime_stats_phase_deltas(RuntimeStatsPhaseSnapshots {
            whole_run_before: &runtime_snapshot_at(100),
            after_write: &Some(runtime_snapshot_at(100)),
            before_read: &Some(runtime_snapshot_at(110)),
            after_read: &Some(runtime_snapshot_at(120)),
            after_stat: &Some(runtime_snapshot_at(130)),
            after_drain: &None,
            after_first_read: &Some(runtime_snapshot_at(160)),
            after_hot_read: &Some(runtime_snapshot_at(170)),
            after_large_hot: &None,
            after_pseudo_random_read: &None,
            after_sequential_medium_read: &Some(runtime_snapshot_at(200)),
        });
        assert_eq!(
            phases.iter().map(|p| p.phase.as_str()).collect::<Vec<_>>(),
            [
                "upload-transition",
                PHASE_DURING_UPLOAD_READ,
                PHASE_STAT,
                PHASE_HOT_READ
            ]
        );
    }

    #[tokio::test]
    async fn sfs1293_application_io_excludes_runner_work() {
        let temp = studiofs_test_support::workspace_target_tempdir("mounted-");
        let config = benchmark_config_with_block_size(1024);
        let report = run_mounted_end_to_end(
            &config,
            std::process::id(),
            "fixture",
            temp.path(),
            &temp.path().join("work"),
            None,
        )
        .await
        .unwrap();
        let json = serde_json::to_value(report.mounted_portable_profile.unwrap()).unwrap();
        for (phase, runner) in [
            (PHASE_WRITE, "generation"),
            (PHASE_DURING_UPLOAD_READ, "verification"),
        ] {
            let row = json["phases"]
                .as_array()
                .unwrap()
                .iter()
                .find(|p| p["phase"] == phase)
                .expect("phase");
            assert_eq!(row["application_io"]["bytes"], 4096);
            assert_eq!(row["application_io"]["operations"], 1);
            assert!(row["application_io"]["worst_ms"].is_number());
            assert!(row["cpu_seconds_per_gib"].is_number());
            assert_eq!(row[runner]["operations"], 1);
            if phase == PHASE_WRITE {
                assert_eq!(
                    row["first_nonempty_write_buffered_acceptance"]["operations"],
                    1
                );
                assert_eq!(row["create"]["operations"], 1);
                assert_eq!(row["handle_drop"]["operations"], 1);
                assert_eq!(row["flush"]["operations"], 1);
                assert!(row["sync_all"].is_null());
            }
        }
    }

    #[test]
    fn sfs1293_missing_process_preserves_work_without_fabricating_cpu() {
        let mut portable = MountedPortableTelemetryAccumulator::new(42);
        let mut work = PhaseTelemetry::default();
        work.application_io.record(Duration::from_millis(7), 123);
        portable.phase(PHASE_WRITE).unwrap().work = work.work_report();
        let report = portable
            .into_report()
            .expect("retain application measurements");
        let phase = &report.phases[0];
        assert_eq!(phase.process.sample_count, 0);
        assert_eq!(phase.process.cpu_time_ms_delta, None);
        assert_eq!(phase.process.rss_bytes_peak, None);
        assert_eq!(phase.cpu_seconds_per_gib, None);
        assert_eq!(phase.work.application_io.as_ref().unwrap().bytes, 123);
    }

    #[tokio::test]
    async fn sfs1293_media_sync_and_runner_cpu_are_separate() {
        let temp = studiofs_test_support::workspace_target_tempdir("mounted-");
        let mut config = benchmark_config_with_block_size(1024);
        config.media_streams = true;
        config.sequential_streams = true;
        config.full_file_reads = true;
        config.io_depth = 4;
        config.concurrency = 4;
        config.sizes = super::super::workload::WorkloadSizeInput::ExplicitList(vec![4097; 4]);
        let report = run_mounted_end_to_end(
            &config,
            std::process::id(),
            "fixture",
            temp.path(),
            &temp.path().join("work"),
            None,
        )
        .await
        .unwrap();
        assert_eq!(report.stream_results.unwrap().len(), 4);
        let json = serde_json::to_value(report.mounted_portable_profile.unwrap()).unwrap();
        let write = &json["phases"][0];
        assert_eq!(write["flush"]["operations"], 4);
        assert_eq!(write["sync_all"]["operations"], 4);
        assert_eq!(write["application_io"]["bytes"], 16388);
        assert!(write["runner_cpu_ms"].is_number());
        assert!(write["wall_ms"].is_number());
    }

    #[tokio::test]
    async fn sfs1293_missing_live_queue_is_not_zero() {
        let temp = studiofs_test_support::workspace_target_tempdir("mounted-");
        let metrics = temp.path().join("metrics");
        assert!(
            scan_pending_uploads(Some(&metrics), 42, Some(temp.path()))
                .await
                .is_err()
        );
        write_snapshot(&metrics, 43, 0, 0).await;
        assert!(
            scan_pending_uploads(Some(&metrics), 42, Some(temp.path()))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn sfs1293_expected_bytes_include_partial_last_cycle() {
        let temp = studiofs_test_support::workspace_target_tempdir("mounted-");
        let path = temp.path().join("sample");
        let mut telemetry = PhaseTelemetry::default();
        write_deterministic_file_with_buffer(
            &path,
            11,
            123,
            8,
            &mut Vec::new(),
            false,
            &mut telemetry,
        )
        .await
        .unwrap();
        // Independently calculated little-endian XorShift64 vector for seed 123.
        assert_eq!(
            fs::read(&path).await.unwrap(),
            [184, 43, 59, 229, 172, 129, 169, 76, 184, 43, 59]
        );
    }

    #[test]
    fn sfs1293_review_timestamp_must_advance() {
        assert!(!fresh_at(99, 100, 101));
        assert!(!fresh_at(100, 100, 101));
        assert!(fresh_at(101, 100, 101));
        assert!(!fresh_at(102, 100, 101));
    }

    #[tokio::test]
    async fn sfs1293_review_fresh_upload_snapshot_requires_same_publisher() {
        let temp = studiofs_test_support::workspace_target_tempdir("mounted-");
        let path = temp.path().join("metrics");
        for pending in [0, 1] {
            let generated = unix_ms_now();
            let snapshot = VfsWritePathObservabilitySnapshot {
                publisher_pid: 42,
                generated_unix_ms: generated,
                pending_uploads: pending,
                ..Default::default()
            };
            fs::write(&path, serde_json::to_vec(&snapshot).unwrap())
                .await
                .unwrap();
            assert!(
                read_snapshot_after(&path, 42, generated)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(
                read_snapshot_after(&path, 43, generated - 1)
                    .await
                    .unwrap()
                    .is_none()
            );
            let fresh = read_snapshot_after(&path, 42, generated - 1)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(fresh.pending_uploads, pending);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn sfs1293_review_delayed_boundary_excludes_gap_from_short_phase() {
        let temp = studiofs_test_support::workspace_target_tempdir("mounted-");
        let counter = Arc::new(AtomicUsize::new(0));
        let observed = counter.clone();
        let mut reads = 0;
        let (stop, control, handle) = spawn_mounted_profile_sampler_with(
            42,
            Some(&temp.path().join("metrics")),
            move |_, _| {
                let tick = observed.load(Ordering::SeqCst) as u64;
                Some(MountedProcessTelemetrySample {
                    observed: PhaseClock::now(),
                    cpu_time_ms: tick * 50,
                    rss_bytes: 1000 - tick * 100,
                    virtual_memory_bytes: 0,
                    cpu_usage_percent: 0.,
                    disk_read_bytes_total: 0,
                    disk_write_bytes_total: 0,
                })
            },
            move |_, _| {
                let boundary = matches!(reads, 1 | 3 | 5);
                reads += 1;
                let counter = counter.clone();
                async move {
                    tokio::task::yield_now().await;
                    if boundary {
                        counter.fetch_add(1, Ordering::SeqCst);
                    }
                    Ok(None)
                }
            },
        );
        control.set_phase(PHASE_WRITE).await.unwrap();
        control.set_phase(PHASE_FIRST_READ).await.unwrap();
        control.set_phase("").await.unwrap();
        stop.send(true).unwrap();
        let report = handle.await.unwrap().portable.into_report().unwrap();
        assert_eq!(report.phases.len(), 2);
        assert_eq!(report.phases[0].phase, PHASE_WRITE);
        assert_eq!(report.phases[1].phase, PHASE_FIRST_READ);
        assert_eq!(report.phases[1].process.cpu_time_ms_delta, Some(0));
        assert_eq!(report.phases[1].process.rss_bytes_peak, Some(800));
        assert_eq!(report.process.cpu_time_ms_delta, Some(150));
    }

    #[tokio::test(start_paused = true)]
    async fn sfs1293_delta_clock_tracks_process_observation() {
        let base = Instant::now();
        let mut elapsed = 0;
        let mut calls = 0;
        let (stop, control, handle) = spawn_mounted_profile_sampler_with(
            42,
            None,
            move |_, _| {
                let time = elapsed;
                // Initial poll, close unnamed interval, then open write. Advance
                // both counters after this observation but before returning it.
                if calls == 2 {
                    elapsed += 50;
                }
                calls += 1;
                Some(MountedProcessTelemetrySample {
                    observed: PhaseClock {
                        wall: base + Duration::from_millis(time),
                        unix_ms: 100 + time,
                        runner_cpu: Some(Duration::from_millis(time)),
                    },
                    cpu_time_ms: time,
                    rss_bytes: 1,
                    virtual_memory_bytes: 0,
                    cpu_usage_percent: 0.,
                    disk_read_bytes_total: 0,
                    disk_write_bytes_total: 0,
                })
            },
            |_, _| async { Ok(None) },
        );
        control.set_phase(PHASE_WRITE).await.unwrap();
        control.set_phase("").await.unwrap();
        stop.send(true).unwrap();
        let report = handle.await.unwrap().portable.into_report().unwrap();
        let write = &report.phases[0];
        assert_eq!(write.process.cpu_time_ms_delta, Some(50));
        assert_eq!(write.work.wall_ms, Some(50.));
        assert_eq!(write.work.runner_cpu_ms, Some(50.));
        assert_eq!(write.work.started_unix_ms, Some(100));
    }

    #[tokio::test(start_paused = true)]
    async fn sfs1293_delta_sampler_snapshot_freshness() {
        // With time paused: initial poll, opening boundary, periodic poll,
        // then either shutdown or closing boundary.
        for (label, target, close) in [
            ("periodic", 2, false),
            ("boundary", 3, true),
            ("shutdown", 3, false),
        ] {
            for (offset, pid, expected) in [(0, 42, None), (1, 42, Some(256)), (1, 43, None)] {
                let started = unix_ms_now() - 1;
                let mut reads = 0;
                let (stop, control, handle) = spawn_mounted_profile_sampler_with(
                    42,
                    Some(Path::new("fixture")),
                    move |_, _| {
                        Some(MountedProcessTelemetrySample {
                            observed: PhaseClock {
                                unix_ms: started,
                                ..PhaseClock::now()
                            },
                            cpu_time_ms: 0,
                            rss_bytes: 1,
                            virtual_memory_bytes: 0,
                            cpu_usage_percent: 0.,
                            disk_read_bytes_total: 0,
                            disk_write_bytes_total: 0,
                        })
                    },
                    move |_, _| {
                        let selected = reads == target;
                        reads += 1;
                        async move {
                            Ok(selected.then(|| VfsWritePathObservabilitySnapshot {
                                publisher_pid: pid,
                                generated_unix_ms: started + offset,
                                dirty_pressure: VfsWritePathDirtyPressureStats {
                                    total_dirty_bytes: 256,
                                    ..Default::default()
                                },
                                ..Default::default()
                            }))
                        }
                    },
                );
                control.set_phase(PHASE_WRITE).await.unwrap();
                if close {
                    control.set_phase("").await.unwrap();
                }
                stop.send(true).unwrap();
                let memory = handle.await.unwrap().memory.into_report().unwrap();
                assert_eq!(
                    memory.dirty_bytes_peak, expected,
                    "{label} offset={offset} pid={pid}"
                );
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn sfs1293_missing_process_boundary_invalidates_partial_phase() {
        // Initial poll, unnamed close, write open, two polls, write close.
        for missing in [2, 5] {
            let mut call = 0;
            let (ready, polled) = tokio::sync::oneshot::channel();
            let mut ready = Some(ready);
            let (stop, control, handle) = spawn_mounted_profile_sampler_with(
                42,
                None,
                move |_, _| {
                    let index = call;
                    call += 1;
                    if index == 4 {
                        ready.take().unwrap().send(()).unwrap();
                    }
                    (index != missing).then(|| MountedProcessTelemetrySample {
                        observed: PhaseClock::now(),
                        cpu_time_ms: index * 10,
                        rss_bytes: 256,
                        virtual_memory_bytes: 0,
                        cpu_usage_percent: 0.,
                        disk_read_bytes_total: 0,
                        disk_write_bytes_total: 0,
                    })
                },
                |_, _| async { Ok(None) },
            );
            control.set_phase(PHASE_WRITE).await.unwrap();
            tokio::time::timeout(Duration::from_secs(1), polled)
                .await
                .unwrap()
                .unwrap();
            let mut work = PhaseTelemetry::default();
            work.application_io.record(Duration::from_millis(1), 4096);
            control.finish(&work).await.unwrap();
            stop.send(true).unwrap();
            let report = handle.await.unwrap().portable.into_report().unwrap();
            let row = &report.phases[0];
            assert_eq!(row.process.sample_count, 3);
            assert_eq!(row.process.cpu_time_ms_delta, None);
            assert_eq!(row.process.cpu_usage_percent_avg, None);
            assert_eq!(row.cpu_seconds_per_gib, None);
            assert_eq!(row.process.rss_bytes_peak, None);
            assert_eq!(row.work.application_io.as_ref().unwrap().bytes, 4096);
            assert_eq!(
                serde_json::to_value(row).unwrap()["process_boundaries_complete"],
                false
            );
        }
    }
}
