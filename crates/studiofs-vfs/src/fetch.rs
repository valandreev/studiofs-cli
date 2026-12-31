//! FetchScheduler — adaptive block fetcher with singleflight request coalescing.
//!
//! Replaces `FetchThrottle`, `InFlightGuard`, `inflight_fetches`, and the VFS-level
//! retry loop with a clean, self-contained component that:
//!
//! 1. Uses an [`AimdController`] for elastic concurrency (TCP-cwnd–like).
//! 2. Coalesces concurrent complete requests for the same block via singleflight
//!    (DashMap + tokio broadcast), so only one complete fetch runs per block.
//! 3. Applies its own retry with exponential backoff per fetch, independent of
//!    OpenDAL's internal `RetryLayer`.
//! 4. Routes local cache get/put through Tokio's blocking pool so file-backed
//!    cache I/O never blocks async worker threads.

use crate::aimd::{AimdConfig, AimdController, AimdPermit};
use crate::qos::{QosController, TransitMemoryBudget};
use crate::runtime::LocalCacheIoTiming;
use crate::vfs::VfsConfig;
use bytes::Bytes;
use dashmap::DashMap;
use futures::StreamExt;
use opendal::ErrorKind;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use studiofs_cache::CachedStore;
use studiofs_data::object::{CLOUD_FRAGMENT_SIZE, validate_cloud_fragment_layout};
use studiofs_data::store::{DataError, DataStore};
use tokio::sync::broadcast;
use tokio::task;
use tracing::{debug, error, info, warn};

// ─────────────────────────────────────────────────────────────────────────────
// Configuration
// ─────────────────────────────────────────────────────────────────────────────

/// Capacity of the broadcast channel used for singleflight notifications.
const BROADCAST_CAPACITY: usize = 2;
/// Cap concurrent fragment GETs per logical object fetch to keep peak
/// in-flight fragment memory bounded.
const MAX_FRAGMENT_FETCH_IN_FLIGHT: usize = 8;
pub(crate) const MAX_PARTIAL_FETCH_SIZE: usize = 256 * 1024;

// ─────────────────────────────────────────────────────────────────────────────
// Errors
// ─────────────────────────────────────────────────────────────────────────────

/// Error returned by a fetch operation.
#[derive(Debug, thiserror::Error)]
pub enum FetchError {
    /// Remote read or metadata lookup found no object by the requested key.
    #[error("object not found: {key}")]
    NotFound {
        /// Object key requested by the fetcher that was not found.
        key: String,
    },

    /// Remote fetch failed after exhausting all attempts.
    #[error("fetch failed after {attempts} attempts: {source}")]
    Exhausted {
        /// Number of attempts that were made for this fetch.
        attempts: u32,
        /// Underlying storage or protocol error returned by the final attempt.
        source: DataError,
    },

    /// Object decode failed after downloading a remote fragment payload.
    #[error("object decode error: {0}")]
    Decode(#[from] studiofs_data::object::ObjectError),

    /// Local cache layer returned an error.
    #[error("cache access error: {0}")]
    CacheAccess(String),

    /// Prefetch was skipped due to temporary scheduling pressure.
    #[error("prefetch skipped: no foreground headroom")]
    PrefetchSkipped,

    /// The fetched object fragment layout did not pass validation.
    #[error("corrupt fragment layout for object {object_id}: {reason}")]
    CorruptFragment {
        /// Object identifier associated with the invalid fragment payload.
        object_id: u64,
        /// Validation failure detail.
        reason: String,
    },

    /// Caller requested a payload range that is reversed, empty, oversized, or crosses a fragment.
    #[error("invalid payload range {start}..{end} for object {object_id}")]
    InvalidRange {
        /// Object identifier the caller requested.
        object_id: u64,
        /// Requested inclusive start offset.
        start: u64,
        /// Requested exclusive end offset.
        end: u64,
    },

    /// Transit-memory budget was insufficient to stage in-flight fragment buffers.
    #[error(
        "transit memory budget too small: required={required_bytes} bytes, budget={budget_bytes} bytes"
    )]
    TransitBudgetTooSmall {
        /// Bytes required for the requested transit buffer layout.
        required_bytes: usize,
        /// Available budget bytes at the time of fetch scheduling.
        budget_bytes: usize,
    },
}

// ─────────────────────────────────────────────────────────────────────────────
// Metrics
// ─────────────────────────────────────────────────────────────────────────────

/// Lock-free counters for observability (logged periodically by the VFS).
pub struct FetchMetrics {
    /// Cache hit count.
    pub cache_hits: AtomicU64,
    /// Bytes served from the local payload-cache fast path.
    pub cache_hit_bytes: AtomicU64,
    /// Number of successful logical DataStore fragment-read attempts.
    pub s3_fetches: AtomicU64,
    /// Number of fetch errors reported by S3.
    pub s3_errors: AtomicU64,
    /// Singleflight join count (non-owner readers for in-flight objects).
    pub singleflight_joins: AtomicU64,
    /// Retry count across fetch stages.
    pub retries: AtomicU64,
    /// Total bytes downloaded from remote and validated payloads.
    pub bytes_downloaded: AtomicU64,
    /// Number of encrypted remote objects successfully read and decrypted.
    pub encrypted_objects_read: AtomicU64,
    /// Number of encrypted remote bytes successfully read and decrypted.
    pub encrypted_bytes_read: AtomicU64,
    /// Number of encrypted remote read failures from deterministic crypto validation.
    pub encrypted_object_read_failures: AtomicU64,
    /// Number of encrypted objects rejected as malformed or unsupported before AEAD success.
    pub malformed_encrypted_objects: AtomicU64,
    /// Number of prefetches skipped because admission was closed.
    pub prefetch_skips: AtomicU64,
    /// Total count of local cache I/O calls.
    pub local_cache_io_calls: AtomicU64,
    /// Total local cache handoff latency in nanoseconds.
    pub local_cache_io_handoff_total_ns: AtomicU64,
    /// Peak local cache handoff latency in nanoseconds.
    pub local_cache_io_handoff_max_ns: AtomicU64,
    /// Total local cache backend I/O latency in nanoseconds.
    pub local_cache_io_backend_total_ns: AtomicU64,
    /// Peak local cache backend I/O latency in nanoseconds.
    pub local_cache_io_backend_max_ns: AtomicU64,
    /// Completed logical DataStore read attempts, including errors and timeouts.
    /// A partial read can issue several HTTP GETs within one attempt.
    pub s3_get_calls: AtomicU64,
    /// Total logical read/decrypt attempt latency in nanoseconds.
    pub s3_get_total_ns: AtomicU64,
    /// Peak logical read/decrypt attempt latency in nanoseconds, not per-HTTP-GET.
    pub s3_get_max_ns: AtomicU64,
    /// Count of object decode calls.
    pub object_decode_calls: AtomicU64,
    /// Total object decode latency in nanoseconds.
    pub object_decode_total_ns: AtomicU64,
    /// Peak object decode latency in nanoseconds.
    pub object_decode_max_ns: AtomicU64,
    /// Count of assembled-copy operations during reassembly.
    pub assemble_copy_calls: AtomicU64,
    /// Total assembled-copy latency in nanoseconds.
    pub assemble_copy_total_ns: AtomicU64,
    /// Peak assembled-copy latency in nanoseconds.
    pub assemble_copy_max_ns: AtomicU64,
    /// Count of local cache put calls.
    pub local_cache_put_calls: AtomicU64,
    /// Total local cache put latency in nanoseconds.
    pub local_cache_put_total_ns: AtomicU64,
    /// Peak local cache put latency in nanoseconds.
    pub local_cache_put_max_ns: AtomicU64,
    /// Total fetch call count.
    pub fetch_total_calls: AtomicU64,
    /// Total end-to-end fetch latency in nanoseconds.
    pub fetch_total_ns: AtomicU64,
    /// Peak end-to-end fetch latency in nanoseconds.
    pub fetch_total_max_ns: AtomicU64,
}

impl FetchMetrics {
    fn new() -> Self {
        Self {
            cache_hits: AtomicU64::new(0),
            cache_hit_bytes: AtomicU64::new(0),
            s3_fetches: AtomicU64::new(0),
            s3_errors: AtomicU64::new(0),
            singleflight_joins: AtomicU64::new(0),
            retries: AtomicU64::new(0),
            bytes_downloaded: AtomicU64::new(0),
            encrypted_objects_read: AtomicU64::new(0),
            encrypted_bytes_read: AtomicU64::new(0),
            encrypted_object_read_failures: AtomicU64::new(0),
            malformed_encrypted_objects: AtomicU64::new(0),
            prefetch_skips: AtomicU64::new(0),
            local_cache_io_calls: AtomicU64::new(0),
            local_cache_io_handoff_total_ns: AtomicU64::new(0),
            local_cache_io_handoff_max_ns: AtomicU64::new(0),
            local_cache_io_backend_total_ns: AtomicU64::new(0),
            local_cache_io_backend_max_ns: AtomicU64::new(0),
            s3_get_calls: AtomicU64::new(0),
            s3_get_total_ns: AtomicU64::new(0),
            s3_get_max_ns: AtomicU64::new(0),
            object_decode_calls: AtomicU64::new(0),
            object_decode_total_ns: AtomicU64::new(0),
            object_decode_max_ns: AtomicU64::new(0),
            assemble_copy_calls: AtomicU64::new(0),
            assemble_copy_total_ns: AtomicU64::new(0),
            assemble_copy_max_ns: AtomicU64::new(0),
            local_cache_put_calls: AtomicU64::new(0),
            local_cache_put_total_ns: AtomicU64::new(0),
            local_cache_put_max_ns: AtomicU64::new(0),
            fetch_total_calls: AtomicU64::new(0),
            fetch_total_ns: AtomicU64::new(0),
            fetch_total_max_ns: AtomicU64::new(0),
        }
    }
}

impl std::fmt::Display for FetchMetrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "cache_hits={} s3={} errors={} singleflight={} retries={} bytes={} encrypted_objects={} encrypted_bytes={} crypto_read_failures={} malformed_encrypted_objects={} prefetch_skips={} local_cache_io_calls={} local_cache_handoff_max_ms={:.3} local_cache_backend_max_ms={:.3} s3_get_max_ms={:.3} decode_max_ms={:.3} assemble_copy_max_ms={:.3} local_cache_put_max_ms={:.3} fetch_total_max_ms={:.3}",
            self.cache_hits.load(Ordering::Relaxed),
            self.s3_fetches.load(Ordering::Relaxed),
            self.s3_errors.load(Ordering::Relaxed),
            self.singleflight_joins.load(Ordering::Relaxed),
            self.retries.load(Ordering::Relaxed),
            self.bytes_downloaded.load(Ordering::Relaxed),
            self.encrypted_objects_read.load(Ordering::Relaxed),
            self.encrypted_bytes_read.load(Ordering::Relaxed),
            self.encrypted_object_read_failures.load(Ordering::Relaxed),
            self.malformed_encrypted_objects.load(Ordering::Relaxed),
            self.prefetch_skips.load(Ordering::Relaxed),
            self.local_cache_io_calls.load(Ordering::Relaxed),
            self.local_cache_io_handoff_max_ns.load(Ordering::Relaxed) as f64 / 1_000_000.0,
            self.local_cache_io_backend_max_ns.load(Ordering::Relaxed) as f64 / 1_000_000.0,
            self.s3_get_max_ns.load(Ordering::Relaxed) as f64 / 1_000_000.0,
            self.object_decode_max_ns.load(Ordering::Relaxed) as f64 / 1_000_000.0,
            self.assemble_copy_max_ns.load(Ordering::Relaxed) as f64 / 1_000_000.0,
            self.local_cache_put_max_ns.load(Ordering::Relaxed) as f64 / 1_000_000.0,
            self.fetch_total_max_ns.load(Ordering::Relaxed) as f64 / 1_000_000.0,
        )
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// FetchScheduler
// ─────────────────────────────────────────────────────────────────────────────

/// Result broadcast to singleflight waiters.
#[derive(Clone, Debug)]
pub(crate) enum BroadcastResult {
    /// Singleflight fetch completed successfully and carried the payload.
    Success(Bytes),
    /// Singleflight fetch failed; waiters must retry via cache or upstream logic.
    Failure,
}

/// Adaptive block fetcher with singleflight dedup and AIMD concurrency.
pub struct FetchScheduler {
    pub(crate) observations: crate::vfs::io_observation::FetchCounters,
    speculative:
        parking_lot::Mutex<lru::LruCache<u64, (u64, crate::vfs::io_observation::Coverage)>>,
    has_speculative: std::sync::atomic::AtomicBool,
    /// AIMD-based adaptive concurrency controller.
    aimd: AimdController,
    /// In-flight fetch map for singleflight dedup.
    /// Key: `object_id`.  Value: broadcast sender that signals completion.
    inflight: DashMap<u64, broadcast::Sender<BroadcastResult>>,
    /// S3 data store (read-optimised operator).
    data_store: Arc<DataStore>,
    /// Shared cached-store runtime used by the foreground read path.
    cached_store: Arc<CachedStore>,
    /// Maximum attempts per fetch operation.
    max_fetch_attempts: u32,
    /// Maximum attempts for best-effort prefetch fetches.
    prefetch_max_fetch_attempts: u32,
    /// Per-request hard timeout.
    request_timeout: Duration,
    /// Base backoff delay between retries.
    retry_base_delay: Duration,
    /// Maximum per-attempt backoff delay.
    retry_max_delay: Duration,
    /// Last observed send-request network error timestamp (unix ms).
    last_send_error_ms: AtomicU64,
    /// Keep this many AIMD slots free for foreground demand reads.
    prefetch_reserve_slots: usize,
    /// Max time (ms) prefetch waits to acquire an AIMD slot before skipping.
    prefetch_acquire_wait_ms: AtomicU64,
    /// Metrics.
    pub metrics: FetchMetrics,
    /// Independent fetch-stage credits so uploads/materialize cannot consume
    /// all execution capacity even if AIMD window is large.
    qos: Arc<QosController>,
    /// Shared transit-memory budget to cap active in-flight buffer footprint.
    transit_memory_budget: Arc<TransitMemoryBudget>,
}

macro_rules! impl_record_stage {
    ($fn_name:ident, $calls:ident, $total_ns:ident, $max_ns:ident) => {
        fn $fn_name(&self, duration: Duration) {
            Self::record_stage_duration(
                &self.metrics.$calls,
                &self.metrics.$total_ns,
                &self.metrics.$max_ns,
                duration,
            );
        }
    };
}

impl FetchScheduler {
    fn record_stage_duration(
        calls: &AtomicU64,
        total: &AtomicU64,
        max: &AtomicU64,
        duration: Duration,
    ) {
        let ns = duration.to_nanos_u64();
        calls.fetch_add(1, Ordering::Relaxed);
        total.fetch_add(ns, Ordering::Relaxed);
        max.fetch_max(ns, Ordering::Relaxed);
    }

    impl_record_stage!(record_s3_get, s3_get_calls, s3_get_total_ns, s3_get_max_ns);
    impl_record_stage!(
        record_object_decode,
        object_decode_calls,
        object_decode_total_ns,
        object_decode_max_ns
    );
    impl_record_stage!(
        record_assemble_copy,
        assemble_copy_calls,
        assemble_copy_total_ns,
        assemble_copy_max_ns
    );
    impl_record_stage!(
        record_local_cache_put,
        local_cache_put_calls,
        local_cache_put_total_ns,
        local_cache_put_max_ns
    );
    impl_record_stage!(
        record_fetch_total,
        fetch_total_calls,
        fetch_total_ns,
        fetch_total_max_ns
    );

    fn record_local_cache_io(&self, timing: LocalCacheIoTiming) {
        self.metrics
            .local_cache_io_calls
            .fetch_add(1, Ordering::Relaxed);
        self.metrics
            .local_cache_io_handoff_total_ns
            .fetch_add(timing.handoff_ns, Ordering::Relaxed);
        self.metrics
            .local_cache_io_handoff_max_ns
            .fetch_max(timing.handoff_ns, Ordering::Relaxed);
        self.metrics
            .local_cache_io_backend_total_ns
            .fetch_add(timing.backend_io_ns, Ordering::Relaxed);
        self.metrics
            .local_cache_io_backend_max_ns
            .fetch_max(timing.backend_io_ns, Ordering::Relaxed);
    }

    /// Create a new fetch scheduler.
    ///
    /// # Arguments
    /// - `data_store`: read-optimised `DataStore` (no `ConcurrentLimitLayer` — AIMD manages concurrency).
    /// - `cached_store`: shared cached-store runtime used by the committed read path.
    /// - `aimd_config`: AIMD parameters (use [`AimdConfig::fetch_default()`] for sane defaults).
    pub fn new(
        data_store: Arc<DataStore>,
        cached_store: Arc<CachedStore>,
        aimd_config: AimdConfig,
        default_prefetch_reserve_slots: usize,
        qos: Arc<QosController>,
        transit_memory_budget: Arc<TransitMemoryBudget>,
        config: &VfsConfig,
    ) -> Self {
        let max_fetch_attempts = config.fetch_max_attempts.max(1);
        let prefetch_max_fetch_attempts = config.prefetch_fetch_max_attempts.max(1);
        let request_timeout_s = config.fetch_request_timeout_secs.max(1);
        let retry_base_ms = config.fetch_retry_base_ms.max(1);
        let retry_max_ms = config.fetch_retry_max_ms.max(retry_base_ms);
        let prefetch_reserve_slots = if config.fetch_prefetch_reserve > 0 {
            config.fetch_prefetch_reserve
        } else {
            default_prefetch_reserve_slots
        };
        let prefetch_acquire_wait_ms = config.fetch_prefetch_acquire_wait_ms.max(1);

        debug!(
            initial_window = aimd_config.initial_window,
            max_window = aimd_config.max_window,
            max_fetch_attempts,
            prefetch_max_fetch_attempts,
            request_timeout_s,
            retry_base_ms,
            retry_max_ms,
            prefetch_reserve_slots,
            prefetch_acquire_wait_ms,
            "FetchScheduler created"
        );
        Self {
            aimd: AimdController::new(aimd_config),
            inflight: DashMap::new(),
            data_store,
            cached_store,
            max_fetch_attempts,
            prefetch_max_fetch_attempts,
            request_timeout: Duration::from_secs(request_timeout_s),
            retry_base_delay: Duration::from_millis(retry_base_ms),
            retry_max_delay: Duration::from_millis(retry_max_ms),
            last_send_error_ms: AtomicU64::new(0),
            prefetch_reserve_slots,
            prefetch_acquire_wait_ms: AtomicU64::new(prefetch_acquire_wait_ms),
            metrics: FetchMetrics::new(),
            observations: Default::default(),
            speculative: parking_lot::Mutex::new(lru::LruCache::new(
                std::num::NonZeroUsize::new(4096).unwrap(),
            )),
            has_speculative: Default::default(),
            qos,
            transit_memory_budget,
        }
    }

    // ── Public API ──────────────────────────────────────────────────────

    /// Fetch a block, returning validated raw payload data.
    ///
    /// Entry point for complete-object reads. It handles:
    /// 1. L1/L2 cache check (fast path).
    /// 2. Singleflight dedup (only one complete fetch per `object_id`).
    /// 3. AIMD-governed concurrency for the actual HTTP request.
    /// 4. Retry with exponential backoff on transient errors.
    /// 5. Cache population on success.
    pub async fn fetch_block(&self, object_id: u64, keys: &[String]) -> Result<Bytes, FetchError> {
        self.fetch_block_with_class(
            object_id,
            keys,
            FetchClass::Foreground,
            LocalCacheHint::CheckFastPath,
        )
        .await
    }

    /// Fetch a block after the caller already confirmed a local cache miss.
    ///
    /// This preserves singleflight and cache population while skipping the
    /// eager pre-singleflight whole-block cache lookup, so the read path does
    /// not immediately repeat a just-failed direct `read_into()` probe.
    pub async fn fetch_block_after_local_miss(
        &self,
        object_id: u64,
        keys: &[String],
    ) -> Result<Bytes, FetchError> {
        self.fetch_block_with_class(
            object_id,
            keys,
            FetchClass::Foreground,
            LocalCacheHint::ConfirmedMiss,
        )
        .await
    }

    /// Fetch a small payload range after a confirmed local-cache miss.
    /// Partial reads never publish a complete-object singleflight result or cache entry.
    pub async fn fetch_block_range_after_local_miss(
        &self,
        object_id: u64,
        keys: &[String],
        range: Range<u64>,
    ) -> Result<Bytes, FetchError> {
        // Caller-range errors are not remote corruption; they fail before any remote attempt.
        let invalid_range = || FetchError::InvalidRange {
            object_id,
            start: range.start,
            end: range.end,
        };
        let range_len = range
            .end
            .checked_sub(range.start)
            .ok_or_else(invalid_range)?;
        if range_len == 0 || range_len > MAX_PARTIAL_FETCH_SIZE as u64 {
            return Err(invalid_range());
        }
        let cached_range = async || -> Result<Option<Bytes>, FetchError> {
            let Some(payload) = self.probe(object_id, ProbeKind::Range).await? else {
                return Ok(None);
            };
            let payload = slice_payload_range(payload, &range);
            self.metrics.cache_hits.fetch_add(1, Ordering::Relaxed);
            self.metrics
                .cache_hit_bytes
                .fetch_add(payload.len() as u64, Ordering::Relaxed);
            Ok(Some(payload))
        };
        if let Some(payload) = cached_range().await? {
            return Ok(payload);
        }

        // A partial read may reuse a complete fetch already in flight, but never
        // registers itself in the full-object singleflight map.
        let mut joined_full_fetch = false;
        if let Some(mut rx) = self.inflight.get(&object_id).map(|entry| entry.subscribe()) {
            let _join = self.observations.fetch_join_ns.start();
            joined_full_fetch = true;
            self.metrics
                .singleflight_joins
                .fetch_add(1, Ordering::Relaxed);
            if let Ok(Ok(BroadcastResult::Success(payload))) =
                tokio::time::timeout(self.request_timeout, rx.recv()).await
            {
                return Ok(slice_payload_range(payload, &range));
            }
        }

        // A full fetch may have populated cache while this partial read waited.
        if joined_full_fetch && let Some(payload) = cached_range().await? {
            return Ok(payload);
        }

        // Partial reads stage one fragment regardless of the object's key count.
        let budget_bytes = fetch_transit_budget_bytes(1);
        let budget_limit = self.transit_memory_budget.budget_bytes();
        if budget_bytes > budget_limit {
            return Err(FetchError::TransitBudgetTooSmall {
                required_bytes: budget_bytes,
                budget_bytes: budget_limit,
            });
        }
        let transit = self.observations.fetch_transit_ns.start();
        let _transit_credit = self
            .transit_memory_budget
            .acquire_foreground(budget_bytes)
            .await;

        drop(transit);
        let fragment_index =
            usize::try_from(range.start / CLOUD_FRAGMENT_SIZE as u64).map_err(|_| {
                FetchError::CorruptFragment {
                    object_id,
                    reason: "partial payload fragment index does not fit usize".to_string(),
                }
            })?;
        let fragment_start = (fragment_index as u64) * CLOUD_FRAGMENT_SIZE as u64;
        let local_range = (range.start - fragment_start)..(range.end - fragment_start);
        if local_range.end > CLOUD_FRAGMENT_SIZE as u64 {
            return Err(invalid_range());
        }
        let key = keys
            .get(fragment_index)
            .ok_or_else(|| FetchError::CorruptFragment {
                object_id,
                reason: "partial payload range refers to a missing cloud fragment".to_string(),
            })?;
        let (payload, _) = self
            .fetch_fragment_with_retry(
                object_id,
                fragment_index,
                key,
                FetchClass::Foreground,
                Some(local_range),
            )
            .await?;
        if payload.len() as u64 > range_len {
            return Err(FetchError::CorruptFragment {
                object_id,
                reason: "partial payload fetch returned more bytes than requested".to_string(),
            });
        }
        // A remote range result cannot credit an earlier, evicted full
        // prefetch. Retire its observation without touching the cache.
        if self.has_speculation() {
            self.speculative.lock().pop(&object_id);
        }
        Ok(payload)
    }

    /// Best-effort prefetch fetch.
    ///
    /// Uses the same singleflight map as foreground reads but never consumes
    /// the last reserved foreground slots.
    pub async fn fetch_block_prefetch(
        &self,
        object_id: u64,
        keys: &[String],
    ) -> Result<Bytes, FetchError> {
        self.fetch_block_with_class(
            object_id,
            keys,
            FetchClass::Prefetch { scrub: false },
            LocalCacheHint::CheckFastPath,
        )
        .await
    }

    pub(crate) async fn refetch_scrubbed_payload(
        &self,
        object_id: u64,
        keys: &[String],
    ) -> Result<Bytes, FetchError> {
        self.fetch_block_with_class(
            object_id,
            keys,
            FetchClass::Prefetch { scrub: true },
            LocalCacheHint::Skip,
        )
        .await
    }

    pub(crate) fn has_speculation(&self) -> bool {
        self.has_speculative.load(Ordering::Relaxed)
    }

    pub(crate) fn consume_speculation(&self, object: u64, start: u64, len: u64) {
        if let Some((size, coverage)) = self.speculative.lock().get_mut(&object) {
            let m = &self.observations;
            coverage.consume(
                start,
                start.saturating_add(len).min(*size),
                &m.prefetch_unique_bytes,
                &m.prefetch_repeat_bytes,
                &m.prefetch_unclassified_bytes,
            );
        }
    }

    async fn fetch_block_with_class(
        &self,
        object_id: u64,
        keys: &[String],
        class: FetchClass,
        local_cache_hint: LocalCacheHint,
    ) -> Result<Bytes, FetchError> {
        // ── Fast path: cache ────────────────────────────────────────
        if matches!(local_cache_hint, LocalCacheHint::CheckFastPath)
            && let Some(cached) = self.probe(object_id, ProbeKind::Eager).await?
        {
            self.metrics.cache_hits.fetch_add(1, Ordering::Relaxed);
            self.metrics
                .cache_hit_bytes
                .fetch_add(cached.len() as u64, Ordering::Relaxed);
            return Ok(cached);
        }

        if matches!(class, FetchClass::Prefetch { .. }) && !self.prefetch_admission_open() {
            self.metrics.prefetch_skips.fetch_add(1, Ordering::Relaxed);
            return Err(FetchError::PrefetchSkipped);
        }

        // ── Singleflight ───────────────────────────────────────────
        //
        // Try to become the "fetcher" for this object_id.  If another task
        // is already fetching, we subscribe to its broadcast and wait.
        loop {
            // We need to handle the DashMap entry carefully:
            // - Occupied → subscribe, drop entry ref, await.
            // - Vacant → insert sender, drop entry ref, proceed as fetcher.
            let action = {
                match self.inflight.entry(object_id) {
                    dashmap::Entry::Occupied(e) => {
                        let rx = e.get().subscribe();
                        self.metrics
                            .singleflight_joins
                            .fetch_add(1, Ordering::Relaxed);
                        Action::Wait(rx)
                    }
                    dashmap::Entry::Vacant(e) => {
                        let (tx, _) = broadcast::channel(BROADCAST_CAPACITY);
                        e.insert(tx);
                        Action::Fetch
                    }
                }
            };

            match action {
                Action::Fetch => break,
                Action::Wait(mut rx) => {
                    // Wait for the fetcher to finish (with a generous timeout
                    // to avoid infinite hangs).
                    let join = self.observations.fetch_join_ns.start();
                    let recv = tokio::time::timeout(Duration::from_secs(300), rx.recv()).await;
                    drop(join);
                    match recv {
                        Ok(Ok(BroadcastResult::Success(payload))) => {
                            return Ok(payload);
                        }
                        // Fetcher failed, channel closed, or timeout.
                        // Become a new fetcher ourselves.
                        Ok(Ok(BroadcastResult::Failure)) | Ok(Err(_)) | Err(_) => {
                            debug!(
                                object_id,
                                "singleflight: fetcher failed, becoming new fetcher"
                            );
                        }
                    }
                    // Loop back to try to become the fetcher.
                    continue;
                }
            }
        }

        // ── We are the fetcher ──────────────────────────────────────

        // Guard ownership before the first await. A sibling fetch can fail
        // and cancel us even during the local cache recheck.
        let cleanup = InFlightCleanup {
            object_id,
            inflight: &self.inflight,
            active: std::cell::Cell::new(true),
        };

        // Another fetch may have filled the cache since either kind of miss.
        // Scrub refetches must still bypass the cache.
        let result = if local_cache_hint != LocalCacheHint::Skip
            && let Some(cached) = self.probe(object_id, ProbeKind::Recheck).await?
        {
            self.metrics.cache_hits.fetch_add(1, Ordering::Relaxed);
            self.metrics
                .cache_hit_bytes
                .fetch_add(cached.len() as u64, Ordering::Relaxed);
            Ok(cached)
        } else {
            let result = self.do_fetch_with_retry(object_id, keys, class).await;
            // Only an elected prefetch that actually fetched a payload creates
            // coverage. Neither joining nor finding it cached is production.
            if let Ok(bytes) = &result {
                if matches!(class, FetchClass::Prefetch { scrub: false }) {
                    let len = bytes.len() as u64;
                    self.speculative
                        .lock()
                        .put(object_id, (len, Default::default()));
                    self.has_speculative.store(true, Ordering::Relaxed);
                    self.observations.prefetch_loaded_bytes.add(len);
                } else if self.has_speculation() {
                    self.speculative.lock().pop(&object_id);
                }
            }
            result
        };

        // Hand off cache hits and remote results through the same sender.
        if let Some((_, tx)) = self.inflight.remove(&object_id) {
            let broadcast_result = match &result {
                Ok(payload) => BroadcastResult::Success(payload.clone()),
                Err(_) => BroadcastResult::Failure,
            };
            let _ = tx.send(broadcast_result);
        }
        // Defuse cleanup guard — we already removed the entry.
        cleanup.defuse();

        result
    }

    /// Warm up the HTTP connection pool by issuing real GET requests.
    ///
    /// `check()` only does HEAD/stat which primes a different part of the
    /// reqwest connection pool.  We need actual GET requests to warm up
    /// the read path.  Issuing a few parallel GETs to a non-existent key
    /// forces TCP connection establishment — the resulting 404/NotFound
    /// errors are expected and ignored.
    pub async fn warmup(&self, timeout: Duration) -> Result<(), String> {
        use futures::future::join_all;

        // Fire N parallel GETs to prime N connections in the pool.
        // Keys that don't exist will return NotFound quickly, but the
        // TCP handshake (the slow part) still happens.
        const WARMUP_CONCURRENCY: usize = 4;
        let futs: Vec<_> = (0..WARMUP_CONCURRENCY)
            .map(|i| {
                let ds = &self.data_store;
                async move {
                    let key = format!("__studiofs_warmup_{i}__");
                    // Warmup probes expect NotFound; use the bounded regular API so no
                    // unbounded full-read remains on the foreground fetch path.
                    ds.get_payload_by_key_with_stats(&key)
                        .await
                        .map(|(data, _)| data)
                }
            })
            .collect();

        match tokio::time::timeout(timeout, join_all(futs)).await {
            Ok(results) => {
                let ok_count = results.iter().filter(|r| r.is_ok()).count();
                let err_count = results.len() - ok_count;
                debug!(
                    ok = ok_count,
                    not_found = err_count,
                    "FetchScheduler: warmup done ({WARMUP_CONCURRENCY} connections primed)"
                );
                Ok(())
            }
            Err(_) => {
                warn!(
                    timeout_ms = duration_to_millis_u64(timeout),
                    "FetchScheduler: warmup timed out (reads will retry)"
                );
                Err("warmup timed out".into())
            }
        }
    }

    // ── Observability ───────────────────────────────────────────────

    /// Current AIMD window size.
    pub fn window(&self) -> f64 {
        self.aimd.window()
    }

    /// Current in-flight S3 requests (not counting cache hits).
    pub fn in_flight(&self) -> usize {
        self.aimd.in_flight()
    }

    /// Current effective AIMD concurrency limit.
    pub fn effective_limit(&self) -> usize {
        self.aimd.effective_limit()
    }

    /// Log a summary line (call periodically from a background task).
    pub fn log_stats(&self) {
        info!(
            window = format!("{:.1}/{:.0}", self.aimd.window(), 0),
            ok = self.aimd.total_successes(),
            fail = self.aimd.total_failures(),
            "fetch: {} inflight={}",
            self.metrics,
            self.aimd.in_flight(),
        );
    }

    /// Reference to the underlying data store.
    pub fn data_store(&self) -> &Arc<DataStore> {
        &self.data_store
    }

    /// Current prefetch acquire-wait timeout in milliseconds.
    pub fn prefetch_acquire_wait_ms(&self) -> u64 {
        self.prefetch_acquire_wait_ms.load(Ordering::Acquire)
    }

    /// Adjust the prefetch acquire-wait timeout at runtime.
    /// `0` means "skip immediately" — prefetch attempts will not wait at all.
    pub fn set_prefetch_acquire_wait_ms(&self, ms: u64) {
        self.set_prefetch_wait_ms(ms);
    }

    /// Adjust the prefetch acquire-wait timeout at runtime.
    /// `0` means "skip immediately" — prefetch attempts will not wait at all.
    pub fn set_prefetch_wait_ms(&self, ms: u64) {
        self.prefetch_acquire_wait_ms.store(ms, Ordering::Release);
    }

    /// True if a send-request network error happened recently.
    pub fn recent_send_error(&self, within: Duration) -> bool {
        let ts = self.last_send_error_ms.load(Ordering::Relaxed);
        if ts == 0 {
            return false;
        }
        now_millis().saturating_sub(ts) <= duration_to_millis_u64(within)
    }

    #[cfg(test)]
    /// Insert an inflight singleflight sender for deterministic test coordination.
    pub(crate) fn test_insert_inflight_fetch(
        &self,
        object_id: u64,
    ) -> broadcast::Sender<BroadcastResult> {
        let (tx, _) = broadcast::channel(BROADCAST_CAPACITY);
        self.inflight.insert(object_id, tx.clone());
        tx
    }

    // ── Internal ────────────────────────────────────────────────────

    /// Fetch all remote fragments, decode them, reassemble, and populate cache.
    async fn do_fetch_with_retry(
        &self,
        object_id: u64,
        keys: &[String],
        class: FetchClass,
    ) -> Result<Bytes, FetchError> {
        let total_start = Instant::now();
        let result = self.do_fetch_with_retry_inner(object_id, keys, class).await;
        self.record_fetch_total(total_start.elapsed());
        result
    }

    async fn do_fetch_with_retry_inner(
        &self,
        object_id: u64,
        keys: &[String],
        class: FetchClass,
    ) -> Result<Bytes, FetchError> {
        let budget_bytes = fetch_transit_budget_bytes(keys.len());
        let budget_limit = self.transit_memory_budget.budget_bytes();
        if budget_bytes > budget_limit {
            return Err(FetchError::TransitBudgetTooSmall {
                required_bytes: budget_bytes,
                budget_bytes: budget_limit,
            });
        }
        let transit = self.observations.fetch_transit_ns.start();
        let _transit_credit = match class {
            FetchClass::Foreground => {
                self.transit_memory_budget
                    .acquire_foreground(budget_bytes)
                    .await
            }
            FetchClass::Prefetch { .. } => {
                let wait = tokio::time::timeout(
                    Duration::from_millis(self.prefetch_acquire_wait_ms.load(Ordering::Acquire)),
                    self.transit_memory_budget.acquire_background(budget_bytes),
                )
                .await;
                match wait {
                    Ok(guard) => guard,
                    Err(_) => {
                        self.metrics.prefetch_skips.fetch_add(1, Ordering::Relaxed);
                        return Err(FetchError::PrefetchSkipped);
                    }
                }
            }
        };

        drop(transit);
        if let [key] = keys {
            let (payload, xxh64) = self
                .fetch_fragment_with_retry(object_id, 0, key, class, None)
                .await?;
            validate_single_fragment_payload_len(object_id, payload.len())?;
            let cache_put_start = Instant::now();
            self.payload_store_put_async(object_id, payload.clone(), xxh64, class)
                .await?;
            self.record_local_cache_put(cache_put_start.elapsed());
            return Ok(payload);
        }

        // Fetch fragments concurrently and copy each part into its final offset
        // as soon as it completes to avoid keeping both full `Vec<Bytes>` and
        // final payload in memory at once.
        let fragment_window = keys.len().min(MAX_FRAGMENT_FETCH_IN_FLIGHT);
        let mut in_flight = futures::stream::iter(keys.iter().cloned().enumerate())
            .map(|(fragment_index, key)| async move {
                self.fetch_fragment_with_retry(object_id, fragment_index, &key, class, None)
                    .await
                    .map(|(part, _)| (fragment_index, part))
            })
            .buffer_unordered(fragment_window.max(1));

        let mut assembled = vec![0u8; keys.len().saturating_mul(CLOUD_FRAGMENT_SIZE)];
        let mut lengths = vec![0usize; keys.len()];
        while let Some(next) = in_flight.next().await {
            let (fragment_index, part) = next?;
            let start = fragment_index.saturating_mul(CLOUD_FRAGMENT_SIZE);
            let end = start.saturating_add(part.len());
            if end > assembled.len() {
                return Err(FetchError::CorruptFragment {
                    object_id,
                    reason: "fragment bounds exceed assembled payload buffer".to_string(),
                });
            }
            let copy_start = Instant::now();
            assembled[start..end].copy_from_slice(&part);
            self.record_assemble_copy(copy_start.elapsed());
            lengths[fragment_index] = part.len();
        }

        let total_len =
            validate_cloud_fragment_layout(&lengths).map_err(|e| FetchError::CorruptFragment {
                object_id,
                reason: e.to_string(),
            })?;
        assembled.truncate(total_len);
        let payload = Bytes::from(assembled);

        // Populate cache (L1 + L2) with the reconstructed logical block.
        let cache_put_start = Instant::now();
        self.payload_store_put_async(object_id, payload.clone(), None, class)
            .await?;
        self.record_local_cache_put(cache_put_start.elapsed());

        Ok(payload)
    }

    async fn foreground_local_io_permit(
        &self,
    ) -> Result<crate::qos::ForegroundLocalIoPermit, FetchError> {
        self.qos
            .acquire_foreground_local_io(1)
            .await
            .map_err(|error| {
                FetchError::CacheAccess(format!("local cache I/O permit failed: {error}"))
            })
    }

    async fn probe(&self, object_id: u64, kind: ProbeKind) -> Result<Option<Bytes>, FetchError> {
        let mut pending = crate::vfs::io_observation::PendingObservation(Some(
            &self.observations.probe_cancelled,
        ));
        let result = self.payload_store_get_async(object_id).await;
        pending.0 = None;
        let result = result.inspect_err(|_| self.observations.probe_errors.inc())?;
        let m = &self.observations;
        match (kind, result.is_some()) {
            (ProbeKind::Range, true) => &m.range_probe_hits,
            (ProbeKind::Range, false) => &m.range_probe_misses,
            (ProbeKind::Eager, true) => &m.eager_hits,
            (ProbeKind::Eager, false) => &m.eager_misses,
            (ProbeKind::Recheck, true) => &m.recheck_hits,
            (ProbeKind::Recheck, false) => &m.recheck_misses,
        }
        .inc();
        if let Some(data) = &result {
            m.probe_hit_bytes.add(data.len() as u64);
        }
        Ok(result)
    }

    async fn payload_store_get_async(&self, object_id: u64) -> Result<Option<Bytes>, FetchError> {
        let wait = self.observations.probe_permit_ns.start();
        let local_io = self.foreground_local_io_permit().await?;
        drop(wait);
        let cached_store = self.cached_store.clone();
        let submitted_at = Instant::now();
        let (result, timing) = task::spawn_blocking(move || {
            // The closure keeps running if this future is dropped, so it owns the slot.
            let _local_io = local_io;
            let io_started = Instant::now();
            let handoff_ns = io_started
                .checked_duration_since(submitted_at)
                .unwrap_or_default()
                .to_nanos_u64();
            let result = cached_store.get(object_id);
            let backend_io_ns = io_started.elapsed().to_nanos_u64();
            (
                result,
                LocalCacheIoTiming {
                    handoff_ns,
                    backend_io_ns,
                },
            )
        })
        .await
        .map_err(|error| {
            FetchError::CacheAccess(format!("payload store get task failed: {error}"))
        })?;
        self.observations.probe_handoff_ns.add(timing.handoff_ns);
        self.observations.probe_backend_ns.add(timing.backend_io_ns);
        self.record_local_cache_io(timing);
        Ok(result)
    }

    async fn payload_store_put_async(
        &self,
        object_id: u64,
        payload: Bytes,
        xxh64: Option<u64>,
        class: FetchClass,
    ) -> Result<(), FetchError> {
        if matches!(class, FetchClass::Prefetch { scrub: true }) {
            let backend = self.cached_store.local_payload_backend();
            let Some(backend) = backend
                .as_any()
                .downcast_ref::<studiofs_cache::PersistentLocalPayloadBackend>()
            else {
                return Err(FetchError::CacheAccess(
                    "scrub requires the persistent payload backend".into(),
                ));
            };
            return crate::runtime::run_local_cache_io(|| {
                backend.put_scrub_refetch(object_id, &payload, xxh64)
            })
            .0
            .map_err(|error| FetchError::CacheAccess(error.to_string()));
        }
        let wait = self.observations.fill_permit_ns.start();
        let local_io = self.foreground_local_io_permit().await?;
        drop(wait);
        let len = payload.len() as u64;
        let cached_store = self.cached_store.clone();
        let submitted_at = Instant::now();
        let (result, timing) = task::spawn_blocking(move || {
            // The closure keeps running if this future is dropped, so it owns the slot.
            let _local_io = local_io;
            let io_started = Instant::now();
            let handoff_ns = io_started
                .checked_duration_since(submitted_at)
                .unwrap_or_default()
                .to_nanos_u64();
            let result = cached_store.local_payload_backend().put_with_checksum(
                object_id,
                payload.as_ref(),
                true,
                xxh64,
            );
            let backend_io_ns = io_started.elapsed().to_nanos_u64();
            (
                result,
                LocalCacheIoTiming {
                    handoff_ns,
                    backend_io_ns,
                },
            )
        })
        .await
        .map_err(|error| {
            FetchError::CacheAccess(format!("payload store put task failed: {error}"))
        })?;
        self.observations.fill_handoff_ns.add(timing.handoff_ns);
        self.observations.fill_backend_ns.add(timing.backend_io_ns);
        self.record_local_cache_io(timing);
        self.observations.fill_calls.inc();
        if result.is_ok() {
            self.observations.fill_bytes.add(len);
        } else {
            self.observations.fill_errors.inc();
        }
        result.map_err(|error| FetchError::CacheAccess(error.to_string()))
    }

    /// Read/decrypt one fragment or payload range with retries + AIMD.
    async fn fetch_fragment_with_retry(
        &self,
        object_id: u64,
        fragment_index: usize,
        key: &str,
        class: FetchClass,
        payload_range: Option<Range<u64>>,
    ) -> Result<(Bytes, Option<u64>), FetchError> {
        let mut last_err: Option<DataError> = None;
        let overall_start = Instant::now();
        let max_attempts = match class {
            FetchClass::Foreground => self.max_fetch_attempts,
            FetchClass::Prefetch { scrub: true } => 2,
            FetchClass::Prefetch { scrub: false } => self.prefetch_max_fetch_attempts.max(1),
        };
        let mut attempts_made = 0;

        for attempt in 0..max_attempts {
            attempts_made = attempt + 1;
            let foreground = matches!(class, FetchClass::Foreground);
            let transfer_error = |source| FetchError::Exhausted {
                attempts: attempts_made,
                source,
            };
            let mut range_budget = None;
            if foreground && let Some(range) = &payload_range {
                let _pacing = self.observations.fetch_pacing_ns.start();
                range_budget = Some(
                    self.data_store
                        .acquire_download_range_budget(range, true)
                        .await
                        .map_err(transfer_error)?,
                );
            }
            // Acquire an AIMD permit — blocks until the concurrency window
            // allows another in-flight request.
            let wait_start = Instant::now();
            let admission = self.observations.fetch_admission_ns.start();
            let permit = match class {
                FetchClass::Foreground => self.aimd.acquire().await,
                FetchClass::Prefetch { .. } => {
                    let Some(permit) = self.acquire_prefetch_permit().await else {
                        self.metrics.prefetch_skips.fetch_add(1, Ordering::Relaxed);
                        return Err(FetchError::PrefetchSkipped);
                    };
                    permit
                }
            };
            let _fetch_qos =
                self.qos.acquire_fetch().await.map_err(|e| {
                    FetchError::CacheAccess(format!("fetch qos permit failed: {e}"))
                })?;
            drop(admission);
            // Prefetch budget is charged only after it has been admitted.
            if !foreground && let Some(range) = &payload_range {
                let _pacing = self.observations.fetch_pacing_ns.start();
                range_budget = Some(
                    self.data_store
                        .acquire_download_range_budget(range, false)
                        .await
                        .map_err(transfer_error)?,
                );
            }
            let wait_ms = duration_to_millis_u64(wait_start.elapsed());
            if wait_ms > 100 {
                debug!(
                    object_id,
                    wait_ms,
                    window = format!("{:.1}", self.aimd.window()),
                    "AIMD permit waited"
                );
            }

            match class {
                FetchClass::Foreground if RAM_FILL.try_with(|_| ()).is_ok() => {
                    &self.observations.ram_fill_attempts
                }
                FetchClass::Foreground => &self.observations.foreground_attempts,
                FetchClass::Prefetch { scrub: false } => &self.observations.prefetch_attempts,
                FetchClass::Prefetch { scrub: true } => &self.observations.scrub_attempts,
            }
            .inc();
            let req_start = Instant::now();
            let get_result = match &mut range_budget {
                Some(budget) => tokio::time::timeout(self.request_timeout, budget.read(key))
                    .await
                    .map(|result| {
                        result.map(|(payload, stats)| (opendal::Buffer::from(payload), stats))
                    }),
                // Regular full fetch: bound encrypted body to fragment+envelope geometry.
                // Snapshot artifacts use the generic full-read API elsewhere.
                None => {
                    tokio::time::timeout(
                        self.request_timeout,
                        self.data_store.get_payload_by_key_with_stats(key),
                    )
                    .await
                }
            };
            let req_elapsed = req_start.elapsed();
            let req_ms = duration_to_millis_u64(req_elapsed);

            // Throttle completed frame bodies outside the network timeout and permits,
            // including failed attempts that will be retried or fall back to a full GET.
            drop(_fetch_qos);
            let settle_range = async move {
                if let Some(budget) = range_budget {
                    let _pacing = self.observations.fetch_pacing_ns.start();
                    budget.finish().await.map_err(transfer_error)?;
                }
                Ok::<_, FetchError>(())
            };
            match get_result {
                Ok(Ok((compressed, read_stats))) => {
                    self.record_s3_get(req_elapsed);
                    permit.success();
                    settle_range.await?;
                    if payload_range.is_none() {
                        let _pacing = self.observations.fetch_pacing_ns.start();
                        self.data_store
                            .charge_download_bytes(read_stats.encrypted_bytes, foreground)
                            .await
                            .map_err(transfer_error)?;
                    }
                    self.metrics.s3_fetches.fetch_add(1, Ordering::Relaxed);
                    self.metrics
                        .bytes_downloaded
                        .fetch_add(compressed.len() as u64, Ordering::Relaxed);
                    self.metrics
                        .encrypted_objects_read
                        .fetch_add(1, Ordering::Relaxed);
                    self.metrics
                        .encrypted_bytes_read
                        .fetch_add(read_stats.encrypted_bytes, Ordering::Relaxed);

                    debug!(
                        object_id,
                        fragment_index,
                        key,
                        bytes = compressed.len(),
                        req_ms,
                        total_ms = duration_to_millis_u64(overall_start.elapsed()),
                        attempt,
                        "remote fragment read ok"
                    );

                    let result = if payload_range.is_some() {
                        (compressed.to_bytes(), None)
                    } else {
                        // Decode STFS object payload (v2 or v3).
                        let decode_start = Instant::now();
                        let decoded = self
                            .data_store
                            .decode_payload_with_checksum(compressed)
                            .await;
                        self.record_object_decode(decode_start.elapsed());
                        let (payload, xxh64) = match decoded {
                            Ok(pair) => pair,
                            Err(DataError::Object(err)) => return Err(FetchError::Decode(err)),
                            Err(err) => {
                                return Err(FetchError::Exhausted {
                                    attempts: attempts_made,
                                    source: err,
                                });
                            }
                        };
                        (payload, Some(xxh64))
                    };
                    self.observations
                        .fetch_verified_bytes
                        .add(result.0.len() as u64);
                    return Ok(result);
                }
                Ok(Err(e)) => {
                    self.record_s3_get(req_elapsed);
                    // NotFound — data consistency issue, NOT a server
                    // overload signal.  Release the permit neutrally
                    // (drop without calling failure()) so the AIMD
                    // window is unaffected.
                    if matches!(&e, DataError::OpenDal(oe) if oe.kind() == ErrorKind::NotFound) {
                        drop(permit);
                        settle_range.await?;
                        return Err(FetchError::NotFound {
                            key: key.to_owned(),
                        });
                    }

                    // Classify the error: only *transient* server errors
                    // (HTTP 5xx, rate limiting) should shrink the AIMD
                    // window.  Persistent/timeout errors are connection-
                    // level issues — penalising them causes cascading
                    // window collapse that stalls the whole system.
                    let is_send_error = is_send_request_error(&e);
                    if is_send_error {
                        self.last_send_error_ms
                            .store(now_millis(), Ordering::Relaxed);
                    }

                    let is_server_overload = match &e {
                        DataError::OpenDal(oe) => {
                            oe.kind() == ErrorKind::RateLimited
                                || (oe.is_temporary() && !is_send_error)
                        }
                        _ => false,
                    };

                    if is_server_overload {
                        permit.failure();
                    } else {
                        // Timeout / persistent — neutral release.
                        drop(permit);
                    }

                    settle_range.await?;
                    self.metrics.s3_errors.fetch_add(1, Ordering::Relaxed);
                    let retryable = e.is_retryable();
                    if !retryable {
                        record_crypto_read_failure(&self.metrics, &e);
                    }

                    if retryable && attempt + 1 < max_attempts {
                        let retry_base = if is_send_error {
                            self.retry_base_delay.max(Duration::from_millis(200))
                        } else {
                            self.retry_base_delay
                        };
                        let delay = retry_base
                            .saturating_mul(2u32.saturating_pow(attempt))
                            .min(self.retry_max_delay);
                        let delay = jittered_delay(delay, object_id, attempt);
                        self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                        if matches!(class, FetchClass::Prefetch { .. }) {
                            debug!(
                                attempt = attempt + 1,
                                max = max_attempts,
                                key,
                                fragment_index,
                                req_ms,
                                delay_ms = duration_to_millis_u64(delay),
                                is_server_overload,
                                is_send_error,
                                error = %e,
                                "prefetch fetch failed, retrying"
                            );
                        } else {
                            warn!(
                                attempt = attempt + 1,
                                max = max_attempts,
                                key,
                                fragment_index,
                                req_ms,
                                delay_ms = duration_to_millis_u64(delay),
                                is_server_overload,
                                is_send_error,
                                error = %e,
                                "fetch failed, retrying"
                            );
                        }
                        tokio::time::sleep(delay).await;
                    } else if retryable {
                        if matches!(class, FetchClass::Prefetch { .. }) {
                            debug!(
                                attempts = max_attempts,
                                key,
                                fragment_index,
                                req_ms,
                                total_ms = duration_to_millis_u64(overall_start.elapsed()),
                                error = %e,
                                "prefetch exhausted retries"
                            );
                        } else {
                            error!(
                                attempts = max_attempts,
                                key,
                                fragment_index,
                                req_ms,
                                total_ms = duration_to_millis_u64(overall_start.elapsed()),
                                error = %e,
                                "fetch exhausted all retries"
                            );
                        }
                    } else if matches!(class, FetchClass::Prefetch { .. }) {
                        debug!(
                            attempts = attempts_made,
                            key,
                            fragment_index,
                            req_ms,
                            total_ms = duration_to_millis_u64(overall_start.elapsed()),
                            error = %e,
                            "prefetch failed with non-retryable crypto error"
                        );
                    } else {
                        error!(
                            attempts = attempts_made,
                            key,
                            fragment_index,
                            req_ms,
                            total_ms = duration_to_millis_u64(overall_start.elapsed()),
                            error = %e,
                            "fetch failed with non-retryable crypto error"
                        );
                    }

                    last_err = Some(e);
                    if !retryable {
                        break;
                    }
                }
                Err(_elapsed) => {
                    self.record_s3_get(req_elapsed);
                    // Hard timeout — connection-level issue, NOT server
                    // overload.  Release permit neutrally so AIMD
                    // window stays intact.
                    drop(permit);
                    settle_range.await?;
                    self.metrics.s3_errors.fetch_add(1, Ordering::Relaxed);

                    let timeout_err = DataError::Storage(format!(
                        "request timeout after {}s",
                        self.request_timeout.as_secs()
                    ));

                    if attempt + 1 < max_attempts {
                        let delay = self
                            .retry_base_delay
                            .saturating_mul(2u32.saturating_pow(attempt))
                            .min(self.retry_max_delay);
                        self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                        if matches!(class, FetchClass::Prefetch { .. }) {
                            debug!(
                                attempt = attempt + 1,
                                max = max_attempts,
                                key,
                                fragment_index,
                                timeout_s = self.request_timeout.as_secs(),
                                delay_ms = duration_to_millis_u64(delay),
                                "prefetch timed out, retrying"
                            );
                        } else {
                            warn!(
                                attempt = attempt + 1,
                                max = max_attempts,
                                key,
                                fragment_index,
                                timeout_s = self.request_timeout.as_secs(),
                                delay_ms = duration_to_millis_u64(delay),
                                "fetch timed out, retrying (AIMD window unchanged)"
                            );
                        }
                        tokio::time::sleep(delay).await;
                    } else {
                        if matches!(class, FetchClass::Prefetch { .. }) {
                            debug!(
                                attempts = max_attempts,
                                key,
                                fragment_index,
                                total_ms = duration_to_millis_u64(overall_start.elapsed()),
                                "prefetch timed out, retries exhausted"
                            );
                        } else {
                            error!(
                                attempts = max_attempts,
                                key,
                                fragment_index,
                                total_ms = duration_to_millis_u64(overall_start.elapsed()),
                                "fetch timed out, all retries exhausted"
                            );
                        }
                    }

                    last_err = Some(timeout_err);
                }
            }
        }

        Err(FetchError::Exhausted {
            attempts: attempts_made,
            source: last_err.expect("at least one error"),
        })
    }

    fn prefetch_admission_open(&self) -> bool {
        self.aimd
            .has_capacity_with_reserve(self.prefetch_reserve_slots)
    }

    async fn acquire_prefetch_permit(&self) -> Option<AimdPermit<'_>> {
        let wait = Duration::from_millis(self.prefetch_acquire_wait_ms());
        let deadline = tokio::time::Instant::now() + wait;
        let permit = self.try_acquire_prefetch_permit();
        if permit.is_some() || wait.is_zero() {
            return permit;
        }
        tokio::time::timeout_at(
            deadline,
            self.aimd
                .wait_for_prefetch_permit(self.prefetch_reserve_slots),
        )
        .await
        .ok()
    }

    fn try_acquire_prefetch_permit(&self) -> Option<AimdPermit<'_>> {
        self.aimd
            .try_acquire_with_reserve(self.prefetch_reserve_slots)
    }
}

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(duration_to_millis_u64)
        .unwrap_or(0)
}

fn slice_payload_range(payload: Bytes, range: &Range<u64>) -> Bytes {
    let start = usize::try_from(range.start).unwrap_or(usize::MAX);
    if start >= payload.len() {
        return Bytes::new();
    }
    let end = usize::try_from(range.end)
        .unwrap_or(usize::MAX)
        .min(payload.len());
    payload.slice(start..end)
}

fn fetch_transit_budget_bytes(fragment_count: usize) -> usize {
    let assembled_bytes = fragment_count.saturating_mul(CLOUD_FRAGMENT_SIZE);
    if fragment_count <= 1 {
        return assembled_bytes.max(1);
    }
    let fragment_window = fragment_count.min(MAX_FRAGMENT_FETCH_IN_FLIGHT);
    assembled_bytes
        .saturating_add(fragment_window.saturating_mul(CLOUD_FRAGMENT_SIZE))
        .max(1)
}

fn validate_single_fragment_payload_len(object_id: u64, len: usize) -> Result<(), FetchError> {
    if len > CLOUD_FRAGMENT_SIZE {
        return Err(FetchError::CorruptFragment {
            object_id,
            reason: format!("fragment 0 length {len} exceeds max {CLOUD_FRAGMENT_SIZE}"),
        });
    }
    Ok(())
}

trait DurationToU64 {
    fn to_nanos_u64(self) -> u64;
}

impl DurationToU64 for Duration {
    fn to_nanos_u64(self) -> u64 {
        u64::try_from(self.as_nanos()).unwrap_or(u64::MAX)
    }
}

fn duration_to_millis_u64(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn is_send_request_error(err: &DataError) -> bool {
    match err {
        DataError::OpenDal(oe) => {
            oe.kind() == ErrorKind::Unexpected
                && oe
                    .to_string()
                    .to_ascii_lowercase()
                    .contains("send http request")
        }
        _ => false,
    }
}

fn record_crypto_read_failure(metrics: &FetchMetrics, err: &DataError) {
    match err {
        DataError::Crypto(crypto_error) => {
            metrics
                .encrypted_object_read_failures
                .fetch_add(1, Ordering::Relaxed);
            if is_malformed_encrypted_object(crypto_error) {
                metrics
                    .malformed_encrypted_objects
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        DataError::InvalidCryptoConfig(_) => {
            metrics
                .encrypted_object_read_failures
                .fetch_add(1, Ordering::Relaxed);
        }
        _ => {}
    }
}

fn is_malformed_encrypted_object(err: &studiofs_data::crypto::CryptoError) -> bool {
    matches!(
        err,
        studiofs_data::crypto::CryptoError::MalformedEnvelope(_)
            | studiofs_data::crypto::CryptoError::UnsupportedVersion(_)
            | studiofs_data::crypto::CryptoError::UnsupportedAlgorithm(_)
            | studiofs_data::crypto::CryptoError::UnknownKeyId(_)
            | studiofs_data::crypto::CryptoError::InvalidNonceLength { .. }
            | studiofs_data::crypto::CryptoError::InvalidDataKeyLength(_)
            | studiofs_data::crypto::CryptoError::FrameLayoutOverflow
            | studiofs_data::crypto::CryptoError::ObjectLengthOverflow
    )
}

fn jittered_delay(base: Duration, object_id: u64, attempt: u32) -> Duration {
    let base_ms = duration_to_millis_u64(base);
    if base_ms == 0 {
        return base;
    }
    let time = now_millis();
    let mut seed = object_id ^ ((attempt as u64) << 32) ^ time;
    seed ^= seed >> 12;
    seed ^= seed << 25;
    seed ^= seed >> 27;
    let jitter_pct = 70 + (seed % 61); // [70..130]
    let ms = base_ms.saturating_mul(jitter_pct).saturating_div(100);
    Duration::from_millis(ms.max(1))
}

// ─────────────────────────────────────────────────────────────────────────────
// Singleflight actions (internal)
// ─────────────────────────────────────────────────────────────────────────────

enum Action {
    Fetch,
    Wait(broadcast::Receiver<BroadcastResult>),
}

tokio::task_local! {
    pub(crate) static RAM_FILL: ();
}

enum ProbeKind {
    Eager,
    Recheck,
    Range,
}

#[derive(Clone, Copy, Debug)]
enum FetchClass {
    Foreground,
    Prefetch { scrub: bool },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LocalCacheHint {
    CheckFastPath,
    ConfirmedMiss,
    Skip,
}

// ─────────────────────────────────────────────────────────────────────────────
// In-flight cleanup guard
// ─────────────────────────────────────────────────────────────────────────────

/// RAII guard that removes the in-flight entry on drop if not defused.
///
/// Cancellation, panic, or an early error releases ownership and signals
/// failure so waiters can retry.
struct InFlightCleanup<'a> {
    /// Object identifier for the singleflight in-flight guard.
    object_id: u64,
    /// Shared singleflight map containing active sender channels.
    inflight: &'a DashMap<u64, broadcast::Sender<BroadcastResult>>,
    /// Whether cleanup should run on drop.
    active: std::cell::Cell<bool>,
}

impl InFlightCleanup<'_> {
    fn defuse(self) {
        self.active.set(false);
        // Don't run Drop — we consumed ownership.
        std::mem::forget(self);
    }
}

impl Drop for InFlightCleanup<'_> {
    fn drop(&mut self) {
        if self.active.get() {
            let removed = self.inflight.remove(&self.object_id);
            if let Some((_, tx)) = removed {
                // Tell waiters the fetch failed before the channel closes.
                let _ = tx.send(BroadcastResult::Failure);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{StudioVfs, VfsConfig};
    use bytes::Buf;
    use opendal::{Operator, services::Memory};
    use std::sync::Arc;
    use std::sync::atomic::Ordering;
    use std::time::Duration;
    use studiofs_cache::{CachedStoreConfig, open_local_payload_backend};
    use studiofs_data::envelope::SFEC_MAGIC;
    use studiofs_data::object::{
        MAGIC as STFS_MAGIC, create_object_buffer, format_object_fragment_key,
        read_object_with_checksum,
    };
    use studiofs_data::store::{DataStoreConfig, DataStoreCryptoConfig};
    use studiofs_meta::schema::{CURRENT_FORMAT_VERSION, FormatInfo, MetadataConfig};
    use studiofs_meta::{EncryptionConfig, MetaFormat, RedbMetaEngine};
    use tempfile::TempDir;
    use tokio::runtime::Runtime;

    fn test_format_info(volume_suffix: &str) -> FormatInfo {
        let volume_name = format!("fetch-{volume_suffix}-{}", std::process::id());
        FormatInfo {
            format_version: CURRENT_FORMAT_VERSION,
            name: volume_name.clone(),
            uuid: format!("fetch-uuid-{volume_suffix}"),
            endpoint: "http://127.0.0.1:9000".into(),
            bucket: "studiofs-test".into(),
            access_key: "test".into(),
            secret_key: "test".into(),
            region: "us-east-1".into(),
            data_prefix: format!("{volume_name}/objects/"),
            metadata: MetadataConfig::default(),
            encryption: studiofs_meta::EncryptionConfig::new(
                [0xA5; studiofs_meta::ENCRYPTION_KEY_LENGTH],
            ),
            block_size: 4 * 1024 * 1024,
        }
    }

    fn make_unstarted_test_vfs(
        tmp: &TempDir,
        volume_suffix: &str,
    ) -> (Arc<Runtime>, Arc<StudioVfs>, Arc<RedbMetaEngine>) {
        let db_path = tmp.path().join("meta.redb");
        let meta = Arc::new(RedbMetaEngine::open(&db_path).expect("open RedbMetaEngine"));
        meta.init_root(0, 0).expect("init root");

        let format_info = test_format_info(volume_suffix);
        meta.set_format_info(&format_info).expect("set format info");
        let data_config = studiofs_data::store::DataStoreConfig::from(&format_info);

        let cache_dir = tmp.path().join("cache");
        let rt = Arc::new(Runtime::new().expect("runtime"));
        let _guard = rt.enter();
        let vfs = StudioVfs::new(
            meta.clone(),
            &data_config,
            cache_dir.to_str().expect("cache dir str"),
            64 * 1024 * 1024,
            32 * 1024 * 1024,
            VfsConfig::default()
                .try_into()
                .expect("default VFS config should validate"),
        )
        .expect("create vfs");
        (rt, vfs, meta)
    }

    fn make_encrypted_fetch_scheduler(
        tmp: &TempDir,
        volume_suffix: &str,
    ) -> (
        Arc<FetchScheduler>,
        Operator,
        Arc<CachedStore>,
        DataStoreConfig,
    ) {
        make_encrypted_fetch_scheduler_with_attempts(tmp, volume_suffix, 1)
    }

    fn make_encrypted_fetch_scheduler_with_attempts(
        tmp: &TempDir,
        volume_suffix: &str,
        fetch_max_attempts: u32,
    ) -> (
        Arc<FetchScheduler>,
        Operator,
        Arc<CachedStore>,
        DataStoreConfig,
    ) {
        let volume_name = format!("fetch-encrypted-{volume_suffix}");
        let config = DataStoreConfig {
            endpoint: "memory://".into(),
            bucket: "unit-test".into(),
            access_key: "access".into(),
            secret_key: "secret".into(),
            rotating_credentials: None,
            region: "us-east-1".into(),
            volume_name: volume_name.clone(),
            data_prefix: format!("{volume_name}/objects/"),
            volume_uuid: format!("fetch-encrypted-uuid-{volume_suffix}"),
            crypto: DataStoreCryptoConfig::from(EncryptionConfig::new([0x35; 32])),
        };
        let raw = Operator::new(Memory::default()).unwrap();
        let data_store = Arc::new(
            DataStore::with_operator_for_test(&config, raw.clone()).expect("test data store"),
        );
        let cache_root = tmp.path().join("fetch-cache");
        let opened = open_local_payload_backend(&cache_root, &config.volume_uuid)
            .expect("open local payload backend");
        let (cached_store, _upload_rx) =
            CachedStore::open(CachedStoreConfig::new(&cache_root), opened.backend)
                .expect("open cached store");
        let fetch_config = VfsConfig {
            fetch_max_attempts,
            prefetch_fetch_max_attempts: 1,
            fetch_request_timeout_secs: 5,
            fetch_retry_base_ms: 1,
            fetch_retry_max_ms: 1,
            fetch_prefetch_reserve: 0,
            fetch_prefetch_acquire_wait_ms: 50,
            ..VfsConfig::default()
        };
        let scheduler = Arc::new(FetchScheduler::new(
            data_store,
            cached_store.clone(),
            AimdConfig::fetch_default(),
            0,
            Arc::new(QosController::from_config(&fetch_config)),
            TransitMemoryBudget::new(64 * 1024 * 1024),
            &fetch_config,
        ));
        (scheduler, raw, cached_store, config)
    }

    fn fragment_key(config: &DataStoreConfig, object_id: u64, fragment_index: u8) -> String {
        format_object_fragment_key(
            &format!("{}/objects", config.volume_name),
            object_id,
            fragment_index,
        )
    }

    async fn put_encrypted_fragment(
        scheduler: &FetchScheduler,
        raw: &Operator,
        key: &str,
        payload: Bytes,
    ) -> Bytes {
        let stfs = create_object_buffer(payload).expect("create STFS object");
        assert!(stfs.chunk().starts_with(STFS_MAGIC));

        scheduler
            .data_store
            .put_by_key(key, stfs.clone())
            .await
            .expect("put encrypted fragment");
        let remote = raw.read(key).await.expect("read raw remote").to_bytes();
        assert!(remote.starts_with(SFEC_MAGIC));
        assert!(!remote.starts_with(STFS_MAGIC));
        remote
    }

    #[tokio::test]
    async fn fast_path_miss_rechecks_cache_when_taking_over_singleflight() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (scheduler, raw, cache, config) = make_encrypted_fetch_scheduler(&tmp, "takeover");
        let object_id = 43;
        let keys = [fragment_key(&config, object_id, 0)];
        let payload = Bytes::from_static(b"cached before handoff");
        put_encrypted_fragment(&scheduler, &raw, &keys[0], payload.clone()).await;

        let owner = scheduler.test_insert_inflight_fetch(object_id);
        let finish_owner = async {
            while owner.receiver_count() == 0 {
                tokio::task::yield_now().await;
            }
            // The previous owner populated the cache but was cancelled before handoff.
            cache.put(object_id, &payload, true).unwrap();
            scheduler.inflight.remove(&object_id).unwrap();
            owner.send(BroadcastResult::Failure).unwrap();
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(scheduler.fetch_block(object_id, &keys), finish_owner)
        })
        .await
        .expect("waiter should take over after the owner exits");

        assert_eq!(result.unwrap(), payload);
        assert!(!scheduler.inflight.contains_key(&object_id));
        assert_eq!(scheduler.metrics.s3_fetches.load(Ordering::Relaxed), 0);
        assert_eq!(scheduler.metrics.cache_hits.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn cancelling_fetch_during_cache_recheck_releases_singleflight_owner() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (scheduler, _raw, _cache, config) =
            make_encrypted_fetch_scheduler(&tmp, "cancel-cache-recheck");
        let available = scheduler.qos.foreground_local_io_available();
        scheduler
            .qos
            .forget_foreground_local_io_permits_for_test(available);

        let object_id = 42;
        let keys = [fragment_key(&config, object_id, 0)];
        let mut owner = Box::pin(scheduler.fetch_block_after_local_miss(object_id, &keys));
        assert!(futures::poll!(&mut owner).is_pending());
        let mut waiter = scheduler.inflight.get(&object_id).unwrap().subscribe();
        drop(owner);

        let mut snapshot = crate::vfs::RuntimeStatsSnapshot::default();
        scheduler.observations.export(&mut snapshot);
        assert_eq!(snapshot.cache.counters["probe_cancelled"].value, 1);
        assert!(!scheduler.inflight.contains_key(&object_id));
        assert!(matches!(waiter.try_recv(), Ok(BroadcastResult::Failure)));
    }

    #[tokio::test]
    async fn fetcher_cache_io_waits_for_a_local_io_slot() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (scheduler, _raw, cached_store, _config) =
            make_encrypted_fetch_scheduler(&tmp, "local-io-slot");
        let available = scheduler.qos.foreground_local_io_available();
        scheduler
            .qos
            .forget_foreground_local_io_permits_for_test(available);
        // With no slots left, neither call can reach the cache before the timeout.
        let pending = Duration::from_millis(100);
        let object_id = 0x3532;
        assert!(
            tokio::time::timeout(pending, scheduler.payload_store_get_async(object_id))
                .await
                .is_err()
        );
        assert!(
            tokio::time::timeout(
                pending,
                scheduler.payload_store_put_async(
                    object_id,
                    Bytes::from_static(b"cold"),
                    None,
                    FetchClass::Foreground,
                ),
            )
            .await
            .is_err()
        );
        assert!(cached_store.get(object_id).is_none());
    }

    #[tokio::test]
    async fn foreground_fetch_decrypts_one_remote_object_and_caches_plaintext_payload() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (scheduler, raw, cached_store, config) =
            make_encrypted_fetch_scheduler(&tmp, "foreground");
        let object_id = 0x3531;
        let key = fragment_key(&config, object_id, 0);
        let expected = Bytes::from_static(b"foreground plaintext payload");
        let remote = put_encrypted_fragment(&scheduler, &raw, &key, expected.clone()).await;

        let fetched = scheduler
            .fetch_block(object_id, std::slice::from_ref(&key))
            .await
            .expect("foreground fetch should decrypt through DataStore");

        assert_eq!(fetched, expected);
        assert_ne!(remote.as_ref(), expected.as_ref());
        assert_eq!(
            cached_store.get(object_id).expect("cache entry"),
            expected,
            "fetch cache should hold plaintext payload bytes, not the SFEC object"
        );
        assert_eq!(scheduler.metrics.s3_fetches.load(Ordering::Relaxed), 1);
        let (_, expected_xxh64) = read_object_with_checksum(
            studiofs_data::object::create_object_buffer(expected).unwrap(),
        )
        .unwrap();
        drop(scheduler);
        drop(cached_store);
        let layout =
            studiofs_cache::LocalPayloadLayout::from_cache_root(tmp.path().join("fetch-cache"));
        let index = studiofs_cache::runtime::CacheIndex::open(layout.redb_index_path).unwrap();
        assert_eq!(
            index.get_entry(object_id).unwrap().unwrap().xxh64,
            Some(expected_xxh64)
        );
    }

    #[tokio::test]
    async fn cache_hit_read_does_not_touch_encrypted_remote_object() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (scheduler, raw, cached_store, config) = make_encrypted_fetch_scheduler(&tmp, "cache");
        let object_id = 0x3532;
        let key = fragment_key(&config, object_id, 0);
        let cached = Bytes::from_static(b"warm plaintext payload");
        cached_store
            .put(object_id, cached.as_ref(), true)
            .expect("seed plaintext cache");
        raw.write(&key, Bytes::from_static(b"not an encrypted object"))
            .await
            .expect("seed corrupt remote object");

        let fetched = scheduler
            .fetch_block(object_id, std::slice::from_ref(&key))
            .await
            .expect("warm cache read should bypass remote decrypt");

        assert_eq!(fetched, cached);
        assert_eq!(scheduler.metrics.cache_hits.load(Ordering::Relaxed), 1);
        assert_eq!(scheduler.metrics.s3_fetches.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn prefetch_uses_same_decrypt_path_and_caches_plaintext_payload() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (scheduler, raw, cached_store, config) =
            make_encrypted_fetch_scheduler(&tmp, "prefetch");
        let object_id = 0x3533;
        let key = fragment_key(&config, object_id, 0);
        let expected = Bytes::from_static(b"prefetch plaintext payload");
        put_encrypted_fragment(&scheduler, &raw, &key, expected.clone()).await;

        let fetched = scheduler
            .fetch_block_prefetch(object_id, std::slice::from_ref(&key))
            .await
            .expect("prefetch should decrypt through DataStore");

        assert_eq!(fetched, expected);
        assert_eq!(
            cached_store.get(object_id).expect("prefetch cache entry"),
            expected
        );
        let m = &scheduler.observations;
        assert_eq!(m.prefetch_attempts.value(), 1);
        assert_eq!(m.foreground_attempts.value(), 0);
        assert_eq!(m.fill_bytes.value(), expected.len() as u64);
        assert_eq!(m.prefetch_unique_bytes.value(), 0);
        scheduler.consume_speculation(object_id, 8, 5);
        scheduler.consume_speculation(object_id, 0, 3);
        scheduler
            .fetch_block_prefetch(object_id, std::slice::from_ref(&key))
            .await
            .unwrap();
        scheduler.consume_speculation(object_id, 7, 5);
        assert_eq!(m.prefetch_loaded_bytes.value(), expected.len() as u64);
        assert_eq!(m.prefetch_unique_bytes.value(), 9);
        assert_eq!(m.prefetch_repeat_bytes.value(), 4);
        assert_eq!(m.eager_hits.value(), 1);
        assert_eq!(m.eager_misses.value(), 1);
        assert_eq!(m.recheck_misses.value(), 1);
        assert_eq!(scheduler.metrics.s3_fetches.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn one_release_wakes_foreground_behind_reserved_prefetch() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (mut scheduler, _raw, _cached_store, _config) =
            make_encrypted_fetch_scheduler(&tmp, "prefetch-foreground-wake");
        Arc::get_mut(&mut scheduler).unwrap().prefetch_reserve_slots = 1;
        scheduler.set_prefetch_wait_ms(100);
        let mut held = Vec::new();
        while let Some(permit) = scheduler.aimd.try_acquire() {
            held.push(permit);
        }
        assert!(held.len() > 1);

        let prefetch = scheduler.acquire_prefetch_permit();
        let foreground = scheduler.aimd.acquire();
        tokio::pin!(prefetch, foreground);
        assert!(futures::poll!(&mut prefetch).is_pending());
        assert!(futures::poll!(&mut foreground).is_pending());

        drop(held.pop().unwrap());
        assert!(futures::poll!(&mut prefetch).is_pending());
        let std::task::Poll::Ready(_permit) = futures::poll!(&mut foreground) else {
            panic!("the reserved slot must satisfy the foreground read on the first release");
        };
    }

    #[tokio::test(start_paused = true)]
    async fn prefetch_permit_respects_zero_wait_and_original_deadline() {
        use futures::FutureExt;

        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (mut scheduler, _raw, _cached_store, _config) =
            make_encrypted_fetch_scheduler(&tmp, "prefetch-permit-wait");
        Arc::get_mut(&mut scheduler).unwrap().prefetch_reserve_slots = 1;
        scheduler.set_prefetch_wait_ms(0);
        let mut held = Vec::new();
        while let Some(permit) = scheduler.aimd.try_acquire() {
            held.push(permit);
        }
        assert!(matches!(
            scheduler.acquire_prefetch_permit().now_or_never(),
            Some(None)
        ));

        scheduler.set_prefetch_wait_ms(100);
        let waiting = scheduler.acquire_prefetch_permit();
        tokio::pin!(waiting);
        assert!(futures::poll!(&mut waiting).is_pending());
        tokio::time::advance(Duration::from_millis(60)).await;
        drop(held.pop().unwrap());
        assert!(
            !scheduler.prefetch_admission_open(),
            "foreground reserve must remain free"
        );
        assert!(futures::poll!(&mut waiting).is_pending());
        tokio::time::advance(Duration::from_millis(40)).await;
        assert!(matches!(
            futures::poll!(&mut waiting),
            std::task::Poll::Ready(None)
        ));

        drop(held);
        scheduler.set_prefetch_wait_ms(0);
        assert!(matches!(
            scheduler.acquire_prefetch_permit().now_or_never(),
            Some(Some(_))
        ));
    }

    #[tokio::test]
    async fn skipped_prefetch_does_not_charge_download_budget() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (scheduler, _raw, _cached_store, _config) =
            make_encrypted_fetch_scheduler(&tmp, "prefetch-budget-skip");
        scheduler.data_store.set_payload_limits(Some(0), Some(1));
        let mut permits = Vec::new();
        while let Some(permit) = scheduler.aimd.try_acquire() {
            permits.push(permit);
        }
        assert!(!scheduler.prefetch_admission_open());

        assert!(matches!(
            scheduler
                .fetch_block_prefetch(0x3535, &["unreached".to_string()])
                .await,
            Err(FetchError::PrefetchSkipped)
        ));
        assert_eq!(scheduler.data_store.payload_limit_status().3, 0);
        drop(permits);
    }

    // Real time: on a paused clock, idle waits on blocking GET/decrypt auto-advance
    // into the 1 s request timeout before the post-GET budget wait is reached.
    #[tokio::test]
    async fn small_range_budget_covers_the_encrypted_frame_outside_request_timeout() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (mut scheduler, raw, _cached_store, config) =
            make_encrypted_fetch_scheduler(&tmp, "small-range-budget");
        let key = fragment_key(&config, 77, 0);
        let payload = Bytes::from(vec![42; 200_000]);
        put_encrypted_fragment(&scheduler, &raw, &key, payload.clone()).await;
        scheduler.data_store.set_payload_limits(None, Some(1));
        Arc::get_mut(&mut scheduler).unwrap().request_timeout = Duration::from_secs(1);
        let bytes = scheduler
            .fetch_block_range_after_local_miss(77, &[key], 0..4096)
            .await
            .unwrap();
        assert_eq!(bytes, payload.slice(..4096));
        assert!(scheduler.data_store.payload_limit_status().3 >= 1_600_000_000);
    }

    #[tokio::test]
    async fn full_download_budget_wait_is_outside_fetch_request_timeout() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (mut scheduler, raw, _cached_store, config) =
            make_encrypted_fetch_scheduler(&tmp, "full-download-budget-timeout");
        let object_id = 0x3536;
        let key = fragment_key(&config, object_id, 0);
        let expected = Bytes::from(vec![0x5a; 256 * 1024]);
        put_encrypted_fragment(&scheduler, &raw, &key, expected.clone()).await;
        scheduler.data_store.set_payload_limits(Some(0), Some(1));
        Arc::get_mut(&mut scheduler)
            .expect("test owns the scheduler")
            .request_timeout = Duration::from_secs(1);

        let fetched = scheduler
            .fetch_block(object_id, std::slice::from_ref(&key))
            .await
            .expect("post-GET budget wait is outside the request timeout");

        assert_eq!(fetched, expected);
        assert!(scheduler.data_store.payload_limit_status().3 >= 2_000_000_000);
    }

    #[tokio::test(start_paused = true)]
    async fn foreground_range_budget_waits_before_aimd_and_request_timeout() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (mut scheduler, raw, _cached_store, config) =
            make_encrypted_fetch_scheduler(&tmp, "range-download-budget-timeout");
        let object_id = 0x3537;
        let key = fragment_key(&config, object_id, 0);
        let expected = Bytes::from(vec![0x5a; 300 * 1024]);
        put_encrypted_fragment(&scheduler, &raw, &key, expected.clone()).await;
        scheduler.data_store.set_payload_limits(Some(0), Some(1));
        Arc::get_mut(&mut scheduler)
            .expect("test owns the scheduler")
            .request_timeout = Duration::from_secs(1);

        let reader = scheduler.clone();
        let task = tokio::spawn(async move {
            reader
                .fetch_block_range_after_local_miss(object_id, &[key], 0..256 * 1024)
                .await
        });
        tokio::task::yield_now().await;
        assert_eq!(
            scheduler.aimd.in_flight(),
            0,
            "budget wait must precede AIMD"
        );
        assert!(
            !task.is_finished(),
            "the foreground range should be waiting"
        );
        // Resume before the header reservation completes. A paused clock could
        // advance to the request timeout while a blocking worker decrypts frames.
        tokio::time::resume();

        assert_eq!(task.await.unwrap().unwrap(), expected.slice(..256 * 1024));
        assert_eq!(scheduler.metrics.retries.load(Ordering::Relaxed), 0);
        assert_eq!(scheduler.metrics.s3_errors.load(Ordering::Relaxed), 0);
        assert!(scheduler.data_store.payload_limit_status().3 >= 2_000_000_000);
    }

    #[tokio::test]
    async fn random_block_fetch_only_decrypts_requested_remote_object() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (scheduler, raw, cached_store, config) = make_encrypted_fetch_scheduler(&tmp, "random");
        let object_id = 0x3534;
        let requested_key = fragment_key(&config, object_id, 0);
        let unrelated_object_id = object_id + 1;
        let unrelated_key = fragment_key(&config, unrelated_object_id, 0);
        let expected = Bytes::from_static(b"random block plaintext payload");
        put_encrypted_fragment(&scheduler, &raw, &requested_key, expected.clone()).await;
        raw.write(
            &unrelated_key,
            Bytes::from_static(b"corrupt sibling ciphertext"),
        )
        .await
        .expect("seed corrupt adjacent block");

        let fetched = scheduler
            .fetch_block_after_local_miss(object_id, std::slice::from_ref(&requested_key))
            .await
            .expect("random read should fetch only the requested block object");

        assert_eq!(fetched, expected);
        assert_eq!(
            cached_store
                .get(object_id)
                .expect("random read cache entry"),
            expected
        );
        assert_eq!(scheduler.metrics.s3_fetches.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn partial_cache_hit_counts_only_requested_bytes() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (scheduler, _, cached_store, config) =
            make_encrypted_fetch_scheduler(&tmp, "partial-cache-hit");
        let object_id = 0x3539;
        let key = fragment_key(&config, object_id, 0);
        cached_store
            .put(object_id, b"cached payload", true)
            .unwrap();

        let payload = scheduler
            .fetch_block_range_after_local_miss(object_id, &[key], 2..5)
            .await
            .unwrap();

        assert_eq!(payload.as_ref(), b"che");
        assert_eq!(scheduler.metrics.cache_hits.load(Ordering::Relaxed), 1);
        assert_eq!(scheduler.metrics.cache_hit_bytes.load(Ordering::Relaxed), 3);
        assert_eq!(scheduler.metrics.s3_fetches.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn partial_fetch_reserves_only_one_fragment_budget() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (mut scheduler, raw, _, config) =
            make_encrypted_fetch_scheduler(&tmp, "partial-fragment-budget");
        Arc::get_mut(&mut scheduler).unwrap().transit_memory_budget =
            TransitMemoryBudget::new(CLOUD_FRAGMENT_SIZE);
        let object_id = 0x3540;
        let keys = vec![
            fragment_key(&config, object_id, 0),
            "unused-fragment-key".to_string(),
        ];
        let expected = Bytes::from_static(b"selected fragment");
        put_encrypted_fragment(&scheduler, &raw, &keys[0], expected.clone()).await;

        let payload = scheduler
            .fetch_block_range_after_local_miss(object_id, &keys, 0..8)
            .await
            .expect("one selected fragment fits the budget even with multiple keys");

        assert_eq!(payload, expected.slice(..8));
        assert_eq!(scheduler.metrics.s3_fetches.load(Ordering::Relaxed), 1);
        Arc::get_mut(&mut scheduler).unwrap().transit_memory_budget =
            TransitMemoryBudget::new(CLOUD_FRAGMENT_SIZE - 1);
        assert!(matches!(
            scheduler.fetch_block_range_after_local_miss(object_id, &keys, 0..8).await,
            Err(FetchError::TransitBudgetTooSmall { required_bytes, .. })
                if required_bytes == CLOUD_FRAGMENT_SIZE
        ));
    }

    #[tokio::test]
    async fn cold_small_range_fetches_only_requested_payload_and_does_not_cache_partial() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (scheduler, raw, cached_store, config) =
            make_encrypted_fetch_scheduler(&tmp, "cold-small-range");
        let object_id = 0x3538;
        let key = fragment_key(&config, object_id, 0);
        let expected = Bytes::from(
            (0..3 * 1024 * 1024)
                .map(|index| (index % 251) as u8)
                .collect::<Vec<_>>(),
        );
        let remote = put_encrypted_fragment(&scheduler, &raw, &key, expected.clone()).await;
        let range = (2 * 1024 * 1024 + 37) as u64..(2 * 1024 * 1024 + 101) as u64;

        // Stale observation after the original prefetched copy was evicted.
        scheduler
            .speculative
            .lock()
            .put(object_id, (expected.len() as u64, Default::default()));
        scheduler.has_speculative.store(true, Ordering::Relaxed);
        let fetched = scheduler
            .fetch_block_range_after_local_miss(
                object_id,
                std::slice::from_ref(&key),
                range.clone(),
            )
            .await
            .expect("cold partial fetch should authenticate the requested range");

        assert_eq!(
            fetched,
            expected.slice(range.start as usize..range.end as usize)
        );
        scheduler.consume_speculation(object_id, range.start, range.end - range.start);
        assert_eq!(scheduler.observations.prefetch_unique_bytes.value(), 0);
        assert!(cached_store.get(object_id).is_none());
        assert!(!scheduler.inflight.contains_key(&object_id));
        assert!(
            scheduler
                .metrics
                .encrypted_bytes_read
                .load(Ordering::Relaxed)
                < remote.len() as u64,
            "frame range read should transfer less ciphertext than the complete STFS object"
        );
    }

    #[tokio::test]
    async fn invalid_caller_ranges_fail_without_remote_attempt() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (scheduler, _, _, config) =
            make_encrypted_fetch_scheduler(&tmp, "invalid-caller-range");
        let object_id = 0x3541;
        let key = fragment_key(&config, object_id, 0);
        // Start, end pairs: reversed, empty, over MAX_PARTIAL_FETCH_SIZE (262144), crossing a 4 MiB fragment.
        for (start, end) in [(5u64, 2u64), (3, 3), (0, 262_145), (4_194_300, 4_194_308)] {
            let err = scheduler
                .fetch_block_range_after_local_miss(
                    object_id,
                    std::slice::from_ref(&key),
                    start..end,
                )
                .await
                .unwrap_err();
            assert!(matches!(
                err,
                FetchError::InvalidRange { object_id: 0x3541, start: s, end: e }
                    if s == start && e == end
            ));
        }
        assert_eq!(scheduler.metrics.s3_get_calls.load(Ordering::Relaxed), 0);
        assert_eq!(scheduler.metrics.s3_fetches.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn corrupt_or_swapped_encrypted_objects_fail_before_cache_population() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (scheduler, raw, cached_store, config) =
            make_encrypted_fetch_scheduler(&tmp, "integrity");
        let corrupt_object_id = 0x3535;
        let corrupt_key = fragment_key(&config, corrupt_object_id, 0);
        let mut corrupt_remote = put_encrypted_fragment(
            &scheduler,
            &raw,
            &corrupt_key,
            Bytes::from_static(b"corrupt me"),
        )
        .await
        .to_vec();
        if let Some(last_byte) = corrupt_remote.last_mut() {
            *last_byte ^= 0x55;
        }
        raw.write(&corrupt_key, Bytes::from(corrupt_remote))
            .await
            .expect("write corrupted ciphertext");

        let corrupt_error = scheduler
            .fetch_block(corrupt_object_id, std::slice::from_ref(&corrupt_key))
            .await
            .expect_err("corrupted encrypted object should fail");
        assert!(matches!(
            corrupt_error,
            FetchError::Exhausted {
                source: DataError::Crypto(_),
                ..
            }
        ));
        assert!(cached_store.get(corrupt_object_id).is_none());

        let source_object_id = 0x3536;
        let target_object_id = 0x3537;
        let source_key = fragment_key(&config, source_object_id, 0);
        let target_key = fragment_key(&config, target_object_id, 0);
        let swapped_ciphertext = put_encrypted_fragment(
            &scheduler,
            &raw,
            &source_key,
            Bytes::from_static(b"source plaintext"),
        )
        .await;
        raw.write(&target_key, swapped_ciphertext)
            .await
            .expect("swap ciphertext to wrong key");

        let swap_error = scheduler
            .fetch_block(target_object_id, std::slice::from_ref(&target_key))
            .await
            .expect_err("storage-key AAD should reject swapped ciphertext");
        assert!(matches!(
            swap_error,
            FetchError::Exhausted {
                source: DataError::Crypto(_),
                ..
            }
        ));
        assert!(cached_store.get(target_object_id).is_none());
    }

    #[tokio::test]
    async fn oversized_full_fetch_fails_without_cache_population() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (scheduler, raw, cached_store, config) =
            make_encrypted_fetch_scheduler(&tmp, "oversized-bound");
        let object_id = 0x3552;
        let key = fragment_key(&config, object_id, 0);
        let accepted = put_encrypted_fragment(
            &scheduler,
            &raw,
            &key,
            Bytes::from_static(b"oversized bound plaintext"),
        )
        .await
        .to_vec();
        let mut oversized = accepted.clone();
        oversized.resize(accepted.len() + 1024 * 1024, 0);
        raw.write(&key, Bytes::from(oversized))
            .await
            .expect("write oversized ciphertext");

        let error = scheduler
            .fetch_block(object_id, std::slice::from_ref(&key))
            .await
            .expect_err("oversized encrypted body should fail");
        assert!(
            matches!(
                &error,
                FetchError::Exhausted {
                    attempts: 1,
                    source: DataError::Crypto(_),
                }
            ),
            "unexpected error: {error:?}"
        );
        assert!(cached_store.get(object_id).is_none());
    }

    #[tokio::test]
    async fn crypto_fetch_failures_are_observed_without_retrying() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (scheduler, raw, cached_store, config) =
            make_encrypted_fetch_scheduler_with_attempts(&tmp, "crypto-non-retry", 3);
        let object_id = 0x3540;
        let key = fragment_key(&config, object_id, 0);
        let mut corrupt_remote = put_encrypted_fragment(
            &scheduler,
            &raw,
            &key,
            Bytes::from_static(b"deterministic decrypt failure"),
        )
        .await
        .to_vec();
        corrupt_remote[4] = 99;
        raw.write(&key, Bytes::from(corrupt_remote))
            .await
            .expect("replace remote with unsupported SFEC version");

        let err = scheduler
            .fetch_block(object_id, std::slice::from_ref(&key))
            .await
            .expect_err("unsupported SFEC version should fail deterministically");

        assert!(matches!(
            err,
            FetchError::Exhausted {
                attempts: 1,
                source: DataError::Crypto(studiofs_data::crypto::CryptoError::UnsupportedVersion(
                    99
                )),
            }
        ));
        assert_eq!(scheduler.metrics.s3_fetches.load(Ordering::Relaxed), 0);
        assert_eq!(scheduler.metrics.s3_errors.load(Ordering::Relaxed), 1);
        assert_eq!(scheduler.metrics.retries.load(Ordering::Relaxed), 0);
        assert_eq!(
            scheduler
                .metrics
                .encrypted_object_read_failures
                .load(Ordering::Relaxed),
            1
        );
        assert_eq!(
            scheduler
                .metrics
                .malformed_encrypted_objects
                .load(Ordering::Relaxed),
            1
        );
        assert!(cached_store.get(object_id).is_none());
    }

    #[tokio::test]
    async fn successful_fetch_records_encrypted_remote_read_counters() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (scheduler, raw, _cached_store, config) =
            make_encrypted_fetch_scheduler(&tmp, "encrypted-counters");
        let object_id = 0x3541;
        let key = fragment_key(&config, object_id, 0);
        let expected = Bytes::from_static(b"read counter plaintext");
        let remote = put_encrypted_fragment(&scheduler, &raw, &key, expected.clone()).await;

        let fetched = scheduler
            .fetch_block(object_id, std::slice::from_ref(&key))
            .await
            .expect("fetch should decrypt");

        assert_eq!(fetched, expected);
        assert_eq!(
            scheduler
                .metrics
                .encrypted_objects_read
                .load(Ordering::Relaxed),
            1
        );
        assert_eq!(
            scheduler
                .metrics
                .encrypted_bytes_read
                .load(Ordering::Relaxed),
            remote.len() as u64
        );
    }

    #[test]
    fn singleflight_waiter_uses_handoff_payload_without_cache_reread() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "singleflight-handoff-payload");

        rt.block_on(async {
            let scheduler = vfs.fetch_scheduler().clone();
            let object_id = 0xFA77;
            let keys = vec!["unused/test/key".to_string()];
            let (tx, _) = broadcast::channel(BROADCAST_CAPACITY);
            scheduler.inflight.insert(object_id, tx.clone());

            let io_calls_before = scheduler.metrics.local_cache_io_calls.load(Ordering::Relaxed);
            let joins_before = scheduler.metrics.singleflight_joins.load(Ordering::Relaxed);

            let task = tokio::spawn({
                let scheduler = scheduler.clone();
                let keys = keys.clone();
                async move { scheduler.fetch_block_after_local_miss(object_id, &keys).await }
            });

            tokio::time::timeout(Duration::from_secs(1), async {
                loop {
                    if scheduler.metrics.singleflight_joins.load(Ordering::Relaxed) > joins_before {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("fetch should join singleflight waiter");

            assert_eq!(
                scheduler.metrics.local_cache_io_calls.load(Ordering::Relaxed),
                io_calls_before,
                "confirmed local misses should not issue an eager whole-block cache get before waiting"
            );

            let _ = tx.send(BroadcastResult::Success(Bytes::from_static(
                b"payload-from-singleflight",
            )));

            let data = task
                .await
                .expect("fetch task should join cleanly")
                .expect("waiter should receive the singleflight payload");
            assert_eq!(data.as_ref(), b"payload-from-singleflight");
            assert_eq!(
                scheduler.metrics.local_cache_io_calls.load(Ordering::Relaxed),
                io_calls_before,
                "waiter should not spawn a blocking cache reread after singleflight notification"
            );
        });
    }

    #[test]
    fn fetch_block_after_local_miss_rechecks_cache_when_becoming_fetcher() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "recheck-cache-before-fetch");

        rt.block_on(async {
            let scheduler = vfs.fetch_scheduler().clone();
            let object_id = 0xFA88;
            let keys = vec!["unused/test/key".to_string()];
            let io_calls_before = scheduler
                .metrics
                .local_cache_io_calls
                .load(Ordering::Relaxed);

            vfs.local_payload_backend()
                .put(object_id, b"payload-from-cache", false)
                .expect("seed cache for fetcher recheck");

            let data = scheduler
                .fetch_block_after_local_miss(object_id, &keys)
                .await
                .expect("fetcher-side cache recheck should avoid remote fetch");
            let cache = vfs.runtime_stats_snapshot().cache.counters;
            assert_eq!(cache["recheck_hits"].value, 1);
            assert_eq!(cache["eager_hits"].value, 0);
            assert_eq!(cache["probe_hit_bytes"].value, data.len() as u64);
            assert_eq!(data.as_ref(), b"payload-from-cache");
            assert_eq!(
                scheduler
                    .metrics
                    .local_cache_io_calls
                    .load(Ordering::Relaxed),
                io_calls_before + 1,
                "fetcher should do exactly one cache get when rechecking after a confirmed miss"
            );
        });
    }

    #[test]
    fn single_fragment_fetch_budget_does_not_reserve_assembled_copy_headroom() {
        assert_eq!(fetch_transit_budget_bytes(1), CLOUD_FRAGMENT_SIZE);
        assert!(
            fetch_transit_budget_bytes(2) > 2 * CLOUD_FRAGMENT_SIZE,
            "multi-fragment fetches still need assembled payload plus fragment headroom"
        );
    }

    #[test]
    fn single_fragment_payload_validation_rejects_oversized_payload() {
        let object_id = 0x5151;
        let err =
            validate_single_fragment_payload_len(object_id, CLOUD_FRAGMENT_SIZE + 1).unwrap_err();

        assert!(matches!(
            err,
            FetchError::CorruptFragment {
                object_id: found,
                ..
            } if found == object_id
        ));
    }

    #[test]
    fn default_prefetch_admission_keeps_several_background_slots_available() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "default-prefetch-admission-slots");
        let scheduler = vfs.fetch_scheduler().clone();

        let mut permits = Vec::new();
        while let Some(permit) = scheduler.try_acquire_prefetch_permit() {
            permits.push(permit);
        }

        assert!(
            permits.len() >= 8,
            "default cold sequential prefetch should be able to fill the configured 8-worker pipeline, got {} permits",
            permits.len()
        );
    }

    const STFS_V3_BASELINE_FIXTURE: &[u8] =
        include_bytes!("../../studiofs-data/tests/fixtures/stfs-v3-mixed.bin");

    async fn put_sealed_stfs_object(
        config: &DataStoreConfig,
        raw: &Operator,
        key: &str,
        stfs_bytes: Bytes,
        frame_size: u32,
    ) -> Bytes {
        let cipher = studiofs_data::crypto::ObjectCipher::new(
            &studiofs_data::crypto::VolumeMasterKey::from_bytes(
                config.crypto.encryption.volume_master_key,
            ),
            &config.volume_uuid,
        )
        .expect("build test ObjectCipher");
        let sealed = cipher
            .encrypt_object(
                stfs_bytes,
                key,
                config.crypto.encryption.active_key_id,
                frame_size,
                1,
            )
            .expect("seal STFS object")
            .to_bytes();
        assert!(sealed.starts_with(SFEC_MAGIC));
        raw.write(key, sealed.clone())
            .await
            .expect("write sealed STFS object");
        sealed
    }

    #[tokio::test]
    async fn foreground_singleflight_and_prefetch_decode_v3_and_cache_plaintext() {
        use studiofs_data::compression::{EncodedFragment, compress_fragment};
        use studiofs_data::envelope::SMALL_SFEC_FRAME_SIZE;
        use studiofs_data::object::DEFAULT_V3_CHUNK_SIZE;
        use studiofs_meta::trash::CompressionPolicy;

        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (scheduler, raw, cached_store, config) =
            make_encrypted_fetch_scheduler(&tmp, "v3-full-fetch");

        // 1. Pinned STFS v3 baseline fixture sealed with 64 KiB SFEC frames (foreground + singleflight).
        let fixture_id = 0x7001;
        let fixture_key = fragment_key(&config, fixture_id, 0);
        let mut expected_fixture = vec![0x42u8; DEFAULT_V3_CHUNK_SIZE];
        expected_fixture.extend_from_slice(b"v3 raw tail chunk");
        let expected_fixture = Bytes::from(expected_fixture);
        let (_, expected_fixture_xxh64) =
            read_object_with_checksum(create_object_buffer(expected_fixture.clone()).unwrap())
                .unwrap();
        let sealed_fixture = put_sealed_stfs_object(
            &config,
            &raw,
            &fixture_key,
            Bytes::from_static(STFS_V3_BASELINE_FIXTURE),
            SMALL_SFEC_FRAME_SIZE as u32,
        )
        .await;

        let (r1, r2) = tokio::join!(
            scheduler.fetch_block(fixture_id, std::slice::from_ref(&fixture_key)),
            scheduler.fetch_block(fixture_id, std::slice::from_ref(&fixture_key)),
        );
        assert_eq!(r1.expect("first v3 fetch"), expected_fixture);
        assert_eq!(r2.expect("second v3 fetch"), expected_fixture);
        let cached_fixture = cached_store
            .get(fixture_id)
            .expect("v3 fixture should populate plaintext cache");
        assert_eq!(cached_fixture, expected_fixture);
        assert_ne!(cached_fixture.as_ref(), STFS_V3_BASELINE_FIXTURE);
        assert_ne!(cached_fixture.as_ref(), sealed_fixture.as_ref());

        // 2. Encoder-generated STFS v3 object fetched via prefetch path caches uncompressed plaintext.
        let gen_id = 0x7002;
        let gen_key = fragment_key(&config, gen_id, 0);
        let expected_gen = Bytes::from(
            b"def Xform \"shot_020_camera\" { double3 translate = (4.0, 5.0, 6.0) }\n".repeat(4096),
        );
        let (_, expected_gen_xxh64) =
            read_object_with_checksum(create_object_buffer(expected_gen.clone()).unwrap()).unwrap();
        let compressed = compress_fragment(expected_gen.clone(), CompressionPolicy::zstd_default())
            .await
            .expect("compress v3 fragment");
        let EncodedFragment::V3(v3_buf) = compressed.fragment else {
            panic!("expected v3 encoded fragment");
        };
        let v3_bytes = v3_buf.to_bytes();
        put_sealed_stfs_object(
            &config,
            &raw,
            &gen_key,
            v3_bytes.clone(),
            SMALL_SFEC_FRAME_SIZE as u32,
        )
        .await;

        let prefetched = scheduler
            .fetch_block_prefetch(gen_id, std::slice::from_ref(&gen_key))
            .await
            .expect("prefetch should decode v3 object");
        assert_eq!(prefetched, expected_gen);
        let cached_gen = cached_store
            .get(gen_id)
            .expect("prefetch should cache uncompressed plaintext");
        assert_eq!(cached_gen, expected_gen);
        assert_ne!(cached_gen.as_ref(), v3_bytes.as_ref());

        // Verify original uncompressed XXH64 was recorded in the cache index.
        drop(scheduler);
        drop(cached_store);
        let layout =
            studiofs_cache::LocalPayloadLayout::from_cache_root(tmp.path().join("fetch-cache"));
        let index = studiofs_cache::runtime::CacheIndex::open(layout.redb_index_path).unwrap();
        assert_eq!(
            index.get_entry(fixture_id).unwrap().unwrap().xxh64,
            Some(expected_fixture_xxh64)
        );
        assert_eq!(
            index.get_entry(gen_id).unwrap().unwrap().xxh64,
            Some(expected_gen_xxh64)
        );
    }

    #[tokio::test]
    async fn v3_forged_checksum_and_typed_decode_errors_are_distinct_from_transport() {
        use studiofs_data::compression::{EncodedFragment, compress_fragment};
        use studiofs_data::envelope::SMALL_SFEC_FRAME_SIZE;
        use studiofs_data::object::{
            CompressionCodec, DEFAULT_V3_CHUNK_LOG2, ObjectError, ObjectFlags, ObjectHeader,
            VERSION_V3,
        };
        use studiofs_meta::trash::CompressionPolicy;

        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (scheduler, raw, cached_store, config) =
            make_encrypted_fetch_scheduler(&tmp, "v3-errors");

        let payload = Bytes::from(
            b"def Xform \"forged_test\" { double3 scale = (1.0, 1.0, 1.0) }\n".repeat(4096),
        );
        let compressed = compress_fragment(payload, CompressionPolicy::zstd_default())
            .await
            .expect("compress v3");
        let EncodedFragment::V3(v3_buf) = compressed.fragment else {
            panic!("expected v3");
        };
        let valid_v3 = v3_buf.to_bytes();

        // 1. Forged with test key: SFEC frames authenticate, decompressed payload fails XXH64.
        let mut bad_checksum = valid_v3.to_vec();
        bad_checksum[16] ^= 0x01;
        let id_checksum = 0x7101;
        let key_checksum = fragment_key(&config, id_checksum, 0);
        put_sealed_stfs_object(
            &config,
            &raw,
            &key_checksum,
            Bytes::from(bad_checksum),
            SMALL_SFEC_FRAME_SIZE as u32,
        )
        .await;
        let err = scheduler
            .fetch_block(id_checksum, std::slice::from_ref(&key_checksum))
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                FetchError::Decode(ObjectError::ChecksumMismatch { .. })
            ),
            "forged checksum mismatch must stay typed corruption, got {err:?}"
        );
        assert!(cached_store.get(id_checksum).is_none());
        assert_eq!(scheduler.metrics.retries.load(Ordering::Relaxed), 0);

        // 2. Unknown codec stays typed FetchError::Decode(ObjectError::UnsupportedCodec(_)).
        let mut bad_codec = valid_v3.to_vec();
        bad_codec[24] = 77;
        let id_codec = 0x7102;
        let key_codec = fragment_key(&config, id_codec, 0);
        put_sealed_stfs_object(
            &config,
            &raw,
            &key_codec,
            Bytes::from(bad_codec),
            SMALL_SFEC_FRAME_SIZE as u32,
        )
        .await;
        let err = scheduler
            .fetch_block(id_codec, std::slice::from_ref(&key_codec))
            .await
            .unwrap_err();
        assert!(
            matches!(err, FetchError::Decode(ObjectError::UnsupportedCodec(77))),
            "unknown codec must be typed UnsupportedCodec, got {err:?}"
        );
        assert!(cached_store.get(id_codec).is_none());
        assert_eq!(scheduler.metrics.retries.load(Ordering::Relaxed), 0);

        // 3. Invalid chunk geometry stays typed FetchError::Decode(ObjectError::InvalidV3Format(_)).
        let mut bad_geom = valid_v3.to_vec();
        bad_geom[25] = 4;
        let id_geom = 0x7103;
        let key_geom = fragment_key(&config, id_geom, 0);
        put_sealed_stfs_object(
            &config,
            &raw,
            &key_geom,
            Bytes::from(bad_geom),
            SMALL_SFEC_FRAME_SIZE as u32,
        )
        .await;
        let err = scheduler
            .fetch_block(id_geom, std::slice::from_ref(&key_geom))
            .await
            .unwrap_err();
        assert!(
            matches!(err, FetchError::Decode(ObjectError::InvalidV3Format(_))),
            "bad chunk geometry must be typed InvalidV3Format, got {err:?}"
        );
        assert!(cached_store.get(id_geom).is_none());
        assert_eq!(scheduler.metrics.retries.load(Ordering::Relaxed), 0);

        // 4. Oversized declared original_size in authenticated v3 header is rejected before allocation.
        let oversized_header = ObjectHeader {
            magic: *STFS_MAGIC,
            version: VERSION_V3,
            flags: ObjectFlags::empty(),
            original_size: (CLOUD_FRAGMENT_SIZE + 1) as u32,
            compressed_size: 4,
            checksum: 0,
            reserved: [
                CompressionCodec::Zstd.to_byte(),
                DEFAULT_V3_CHUNK_LOG2,
                1,
                0,
                0,
                0,
            ],
        };
        let mut oversized = oversized_header.to_bytes().to_vec();
        oversized.extend_from_slice(&[0u8; 4]);
        let id_oversized = 0x7104;
        let key_oversized = fragment_key(&config, id_oversized, 0);
        put_sealed_stfs_object(
            &config,
            &raw,
            &key_oversized,
            Bytes::from(oversized),
            SMALL_SFEC_FRAME_SIZE as u32,
        )
        .await;
        let err = scheduler
            .fetch_block(id_oversized, std::slice::from_ref(&key_oversized))
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                FetchError::Decode(ObjectError::ObjectTooLarge(sz))
                    if sz == (CLOUD_FRAGMENT_SIZE + 1) as u64
            ),
            "oversized v3 original_size must be rejected as ObjectTooLarge, got {err:?}"
        );
        assert!(cached_store.get(id_oversized).is_none());
        assert_eq!(scheduler.metrics.retries.load(Ordering::Relaxed), 0);
    }
}
