//! Backend-neutral local inode/payload allocator window management, paired
//! namespace bootstrap retry, and quiescent payload watermark capture (SFS-1035).

use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use tracing::warn;

use crate::allocator_state::{AllocatorRecord, AllocatorStateV1, COUNTER_LIMIT, MAX_NAMESPACE};
use crate::engine::{MetaError, MetaInodes, MetaResult};
use crate::redb_engine::RedbMetaEngine;
use crate::shared_metadata::{
    PayloadUploadWatermark, RemoteCallContext, SharedAllocatorPort, SharedMetadataError,
};

use super::local_state::LOCAL_PG_CLIENT_SLOT_COUNTER;

pub(crate) const DEFAULT_ALLOCATOR_BOOTSTRAP_RETRY_MS: u64 = 1_000;
pub(crate) const MAX_ALLOCATOR_BOOTSTRAP_RETRY_SECS: u64 = 30;

/// Retry backoff state for paired `(inode, payload)` namespace bootstrap.
pub(crate) struct AllocatorBootstrapRetryState {
    pub(crate) next_attempt_at: Option<Instant>,
    pub(crate) retry_delay: Duration,
    pub(crate) attempt_in_flight: bool,
    pub(crate) retry_suppressed: bool,
}

impl Default for AllocatorBootstrapRetryState {
    fn default() -> Self {
        Self {
            next_attempt_at: None,
            retry_delay: Duration::from_millis(DEFAULT_ALLOCATOR_BOOTSTRAP_RETRY_MS),
            attempt_in_flight: false,
            retry_suppressed: false,
        }
    }
}

/// Single-flight retry controller for paired namespace bootstrap.
#[derive(Default)]
pub(crate) struct AllocatorBootstrapRetry(Mutex<AllocatorBootstrapRetryState>);

impl AllocatorBootstrapRetry {
    pub(crate) fn lock(&self) -> MutexGuard<'_, AllocatorBootstrapRetryState> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn reset(&self) {
        *self.lock() = AllocatorBootstrapRetryState::default();
    }

    pub(crate) fn bootstrap(
        &self,
        local: &RedbMetaEngine,
        runtime_state_missing: impl FnOnce() -> bool,
        bootstrap: impl FnOnce(MetaResult<Option<AllocatorStateV1>>) -> MetaResult<()>,
        observe_result: impl FnOnce(&MetaResult<()>),
        record_recovered: impl FnOnce(),
        finish_attempt: impl FnOnce(),
    ) -> AllocatorBootstrapOutcome {
        let local_state = local.read_allocator_state();
        if matches!(&local_state, Ok(Some(_))) {
            return self.finish(
                bootstrap(local_state),
                None,
                observe_result,
                record_recovered,
            );
        }
        if !runtime_state_missing() {
            self.reset();
            record_recovered();
            return AllocatorBootstrapOutcome::Recovered;
        }

        let delay = {
            let mut retry = self.lock();
            if retry.retry_suppressed {
                return AllocatorBootstrapOutcome::Failed;
            }
            if retry.attempt_in_flight
                || retry
                    .next_attempt_at
                    .is_some_and(|next_attempt_at| Instant::now() < next_attempt_at)
            {
                return AllocatorBootstrapOutcome::BackoffDeferred;
            }

            let delay = retry
                .retry_delay
                .max(Duration::from_millis(DEFAULT_ALLOCATOR_BOOTSTRAP_RETRY_MS));
            retry.retry_delay = delay;
            retry.attempt_in_flight = true;
            retry.next_attempt_at = None;
            delay
        };

        let _attempt = AllocatorBootstrapAttemptGuard {
            retry: self,
            finish_attempt: Some(finish_attempt),
        };
        self.finish(
            bootstrap(local_state),
            Some(delay),
            observe_result,
            record_recovered,
        )
    }

    fn finish(
        &self,
        result: MetaResult<()>,
        retry_delay: Option<Duration>,
        observe_result: impl FnOnce(&MetaResult<()>),
        record_recovered: impl FnOnce(),
    ) -> AllocatorBootstrapOutcome {
        observe_result(&result);
        let mut retry = self.lock();
        retry.attempt_in_flight = false;
        match result {
            Ok(()) => {
                *retry = AllocatorBootstrapRetryState::default();
                drop(retry);
                record_recovered();
                AllocatorBootstrapOutcome::Recovered
            }
            Err(error) => {
                retry.next_attempt_at = None;
                retry.retry_suppressed = true;
                if error.is_reachability_error()
                    && let Some(delay) = retry_delay
                {
                    retry.next_attempt_at = Some(Instant::now() + delay);
                    retry.retry_delay = next_allocator_bootstrap_retry_delay(delay);
                    retry.retry_suppressed = false;
                }
                AllocatorBootstrapOutcome::Failed
            }
        }
    }
}

struct AllocatorBootstrapAttemptGuard<'a, F: FnOnce()> {
    retry: &'a AllocatorBootstrapRetry,
    finish_attempt: Option<F>,
}

impl<F: FnOnce()> Drop for AllocatorBootstrapAttemptGuard<'_, F> {
    fn drop(&mut self) {
        self.retry.lock().attempt_in_flight = false;
        if let Some(finish_attempt) = self.finish_attempt.take() {
            finish_attempt();
        }
    }
}

/// Outcome of one non-blocking allocator bootstrap retry step.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AllocatorBootstrapOutcome {
    BackoffDeferred,
    Failed,
    Recovered,
}

/// Exponentially backs off allocator bootstrap retries with bounded jitter up to
/// [`MAX_ALLOCATOR_BOOTSTRAP_RETRY_SECS`].
pub(crate) fn next_allocator_bootstrap_retry_delay(current: Duration) -> Duration {
    let max_delay = Duration::from_secs(MAX_ALLOCATOR_BOOTSTRAP_RETRY_SECS);
    let exponential = current
        .max(Duration::from_millis(DEFAULT_ALLOCATOR_BOOTSTRAP_RETRY_MS))
        .checked_mul(2)
        .map_or(max_delay, |delay| delay.min(max_delay));
    let jitter_limit_ms =
        u64::try_from((exponential.as_millis() / 4).min(u128::from(u64::MAX))).unwrap_or(u64::MAX);
    if jitter_limit_ms == 0 {
        return exponential;
    }
    let jitter_ms = if exponential == max_delay {
        rand::random_range(1..=jitter_limit_ms)
    } else {
        rand::random_range(0..=jitter_limit_ms)
    };
    let jitter = Duration::from_millis(jitter_ms);
    if exponential == max_delay {
        exponential.saturating_sub(jitter)
    } else {
        exponential.saturating_add(jitter).min(max_delay)
    }
}

/// Process-local allocator state holding the active `(inode, payload)` namespaces,
/// in-memory reservation windows, and one-shot quiescent payload watermark capture.
#[derive(Default)]
pub(crate) struct AllocatorRuntime {
    pub(crate) state: Option<AllocatorStateV1>,
    pub(crate) inode_batch: Range<u64>,
    pub(crate) payload_batch: Range<u64>,
    /// Closed by the first payload ID handout or the first capture, so one engine
    /// captures at most once; reactivation never reopens it.
    pub(crate) payload_watermark_capture_closed: bool,
    /// `(namespace, counter)` captured from a quiescent state, awaiting publication.
    pub(crate) pending_payload_watermark: Option<(u32, u64)>,
}

impl AllocatorRuntime {
    pub(crate) fn activate(&mut self, state: AllocatorStateV1) {
        self.state = Some(state);
        self.inode_batch = 0..0;
        self.payload_batch = 0..0;
    }

    /// Captures `reserved_through` as the payload upload watermark when nothing
    /// below it can still be registered: no payload ID was handed out by this
    /// engine and the local upload ledger holds no unreplicated begin.
    pub(crate) fn capture_quiescent_payload_watermark(
        local: &RedbMetaEngine,
        runtime_lock: &Mutex<Self>,
    ) -> MetaResult<Option<u64>> {
        if !local.pending_local_upload_ledger(1)?.is_empty() {
            return Ok(None);
        }
        let mut runtime = runtime_lock
            .lock()
            .map_err(|_| MetaError::Storage("allocator runtime lock poisoned".to_string()))?;
        let Some(state) = runtime.state else {
            return Ok(None);
        };
        let through = state.payload.reserved_through();
        if runtime.payload_watermark_capture_closed || through == 0 {
            return Ok(None);
        }
        // A second caller could not prove its own payload store quiescent for this engine.
        runtime.payload_watermark_capture_closed = true;
        runtime.pending_payload_watermark = Some((state.payload.namespace(), through));
        Ok(Some(through))
    }

    pub(crate) fn pending_payload_watermark(
        runtime_lock: &Mutex<Self>,
    ) -> MetaResult<Option<(u32, u64)>> {
        runtime_lock
            .lock()
            .map(|runtime| runtime.pending_payload_watermark)
            .map_err(|_| MetaError::Storage("allocator runtime lock poisoned".to_string()))
    }

    pub(crate) fn clear_published_payload_watermark(
        runtime_lock: &Mutex<Self>,
        published: (u32, u64),
    ) -> MetaResult<()> {
        let mut runtime = runtime_lock
            .lock()
            .map_err(|_| MetaError::Storage("allocator runtime lock poisoned".to_string()))?;
        if runtime.pending_payload_watermark == Some(published) {
            runtime.pending_payload_watermark = None;
        }
        Ok(())
    }

    pub(crate) fn take_from_batch<T>(
        runtime: &mut Self,
        count: u64,
        inode: bool,
        build: impl FnOnce(AllocatorRecord, Range<u64>) -> MetaResult<T>,
    ) -> MetaResult<Option<T>> {
        let state = runtime
            .state
            .ok_or_else(|| MetaError::Storage("allocator namespace is unavailable".to_string()))?;
        let (first, end) =
            if inode {
                let batch = &runtime.inode_batch;
                let available = batch.end.saturating_sub(batch.start);
                if available < count {
                    return Ok(None);
                }
                let end = batch.start.checked_add(count).ok_or_else(|| {
                    MetaError::Storage("allocator batch range overflow".to_string())
                })?;
                (batch.start, end)
            } else {
                let batch = &runtime.payload_batch;
                let available = batch.end.saturating_sub(batch.start);
                if available < count {
                    return Ok(None);
                }
                let end = batch.start.checked_add(count).ok_or_else(|| {
                    MetaError::Storage("allocator batch range overflow".to_string())
                })?;
                (batch.start, end)
            };
        let record = if inode { state.inode } else { state.payload };
        let value = build(record, first..end)?;
        if inode {
            runtime.inode_batch.start = end;
        } else {
            runtime.payload_batch.start = end;
            runtime.payload_watermark_capture_closed = true;
        }
        Ok(Some(value))
    }

    pub(crate) fn take_ids_from_batch(
        runtime: &mut Self,
        count: u64,
        inode: bool,
    ) -> MetaResult<Option<Vec<u64>>> {
        Self::take_from_batch(runtime, count, inode, |record, range| {
            range
                .map(|counter| {
                    record
                        .id_at(counter)
                        .map_err(|error| MetaError::Storage(error.to_string()))
                })
                .collect()
        })
    }

    pub(crate) fn take_id_from_batch(
        runtime: &mut Self,
        count: u64,
        inode: bool,
    ) -> MetaResult<Option<u64>> {
        if count != 1 {
            return Err(MetaError::Storage(
                "allocator single-ID path requires count = 1".to_string(),
            ));
        }
        Self::take_from_batch(runtime, count, inode, |record, range| {
            let Some(counter) = range.into_iter().next() else {
                return Err(MetaError::Storage(
                    "allocator single-ID batch is empty".to_string(),
                ));
            };
            record
                .id_at(counter)
                .map_err(|error| MetaError::Storage(error.to_string()))
        })
    }

    /// Allocates `count` IDs from the local reservation window, refilling from
    /// local `redb` when the in-memory window is exhausted without touching the
    /// remote shared backend.
    #[expect(
        clippy::too_many_arguments,
        reason = "backend-neutral local allocator window refill updates headroom flags and lifecycle callback"
    )]
    pub(crate) fn allocate_with<T>(
        local: &RedbMetaEngine,
        runtime_lock: &Mutex<Self>,
        refill_lock: &Mutex<()>,
        volume_id: i64,
        inode_headroom: &AtomicBool,
        object_headroom: &AtomicBool,
        on_headroom_change: impl Fn(),
        count: u32,
        inode: bool,
        take: fn(&mut Self, u64, bool) -> MetaResult<Option<T>>,
    ) -> MetaResult<T> {
        let count = u64::from(count);
        {
            let mut runtime = runtime_lock
                .lock()
                .map_err(|_| MetaError::Storage("allocator runtime lock poisoned".to_string()))?;
            if let Some(value) = take(&mut runtime, count, inode)? {
                return Ok(value);
            }
        }

        let _refill_guard = refill_lock
            .lock()
            .map_err(|_| MetaError::Storage("allocator refill lock poisoned".to_string()))?;
        let (next_state, next_batch) = {
            let mut runtime = runtime_lock
                .lock()
                .map_err(|_| MetaError::Storage("allocator runtime lock poisoned".to_string()))?;
            if let Some(value) = take(&mut runtime, count, inode)? {
                return Ok(value);
            }
            let state = runtime.state.ok_or_else(|| {
                MetaError::Storage("allocator namespace is unavailable".to_string())
            })?;
            let record = if inode { state.inode } else { state.payload };
            // Counter exhaustion is terminal for this mount; namespace minting stays
            // bootstrap-only so foreground allocation never re-enters the shared backend.
            let (advanced, next_batch) = record.reserve(count).map_err(|error| {
                if inode {
                    inode_headroom.store(false, Ordering::Release);
                } else {
                    object_headroom.store(false, Ordering::Release);
                }
                on_headroom_change();
                warn!(
                    error = %error,
                    volume_id,
                    allocator = if inode { "inode" } else { "payload" },
                    allocator_state = "counter_exhausted",
                    "id_allocator_counter_exhausted"
                );
                MetaError::Storage(error.to_string())
            })?;
            let next_state = if inode {
                AllocatorStateV1::new(advanced, state.payload)
            } else {
                AllocatorStateV1::new(state.inode, advanced)
            }
            .map_err(|error| MetaError::Storage(error.to_string()))?;
            (next_state, next_batch)
        };

        local.replace_allocator_state(next_state)?;

        let reached_counter_limit = if inode {
            next_state.inode.reserved_through() == COUNTER_LIMIT
        } else {
            next_state.payload.reserved_through() == COUNTER_LIMIT
        };
        if reached_counter_limit {
            if inode {
                inode_headroom.store(false, Ordering::Release);
            } else {
                object_headroom.store(false, Ordering::Release);
            }
            on_headroom_change();
        }

        let mut runtime = runtime_lock
            .lock()
            .map_err(|_| MetaError::Storage("allocator runtime lock poisoned".to_string()))?;
        runtime.state = Some(next_state);
        if inode {
            runtime.inode_batch = next_batch;
        } else {
            runtime.payload_batch = next_batch;
        }
        take(&mut runtime, count, inode)?.ok_or_else(|| {
            MetaError::Storage("allocator batch refill did not provide requested IDs".to_string())
        })
    }
}

/// Loads the persisted per-client slot (`pgClientSlotPlusOne - 1`), if assigned.
pub(crate) fn load_persisted_client_slot(local: &RedbMetaEngine) -> MetaResult<Option<u64>> {
    let stored = local.get_counter(LOCAL_PG_CLIENT_SLOT_COUNTER)?;
    Ok(if stored == 0 { None } else { Some(stored - 1) })
}

/// Persists a per-client slot (`slot + 1`) under `pgClientSlotPlusOne`.
pub(crate) fn persist_client_slot(local: &RedbMetaEngine, slot: u64) -> MetaResult<()> {
    local.set_counter(
        LOCAL_PG_CLIENT_SLOT_COUNTER,
        slot.checked_add(1)
            .ok_or_else(|| MetaError::Storage("client slot overflow".to_string()))?,
    )
}

pub(crate) fn load_or_bootstrap_state(
    local: &RedbMetaEngine,
    local_state: MetaResult<Option<AllocatorStateV1>>,
    allow_remote_recovery: bool,
    mint: impl FnOnce() -> MetaResult<AllocatorStateV1>,
) -> (&'static str, MetaResult<AllocatorStateV1>) {
    let mint_and_persist = || {
        mint().and_then(|state| {
            local.replace_allocator_state(state)?;
            Ok(state)
        })
    };
    match local_state {
        Ok(Some(state)) => ("trusted", Ok(state)),
        Ok(None) if allow_remote_recovery => ("new", mint_and_persist()),
        Ok(None) => (
            "missing",
            Err(MetaError::Storage(
                "local allocator state is unavailable while remote bootstrap is deferred"
                    .to_string(),
            )),
        ),
        Err(_error) if allow_remote_recovery => ("untrustworthy", mint_and_persist()),
        Err(error) => ("untrustworthy", Err(error)),
    }
}

/// Mints a paired `(inode, payload)` [`AllocatorStateV1`] through [`SharedAllocatorPort`].
pub(crate) async fn mint_allocator_state_via_port(
    allocator_port: &dyn SharedAllocatorPort,
    volume_id: i64,
    ctx: &RemoteCallContext,
) -> MetaResult<AllocatorStateV1> {
    let pair = allocator_port
        .reserve_allocator_namespaces(volume_id, ctx)
        .await
        .map_err(SharedMetadataError::into_meta_error)?;
    if pair.inode_namespace == 0
        || pair.payload_namespace == 0
        || pair.inode_namespace > MAX_NAMESPACE
        || pair.payload_namespace > MAX_NAMESPACE
    {
        return Err(MetaError::Storage(
            "shared allocator namespace exhausted".to_string(),
        ));
    }
    AllocatorStateV1::new(
        AllocatorRecord::new(pair.inode_namespace, 0)
            .map_err(|error| MetaError::Storage(error.to_string()))?,
        AllocatorRecord::new(pair.payload_namespace, 0)
            .map_err(|error| MetaError::Storage(error.to_string()))?,
    )
    .map_err(|error| MetaError::Storage(error.to_string()))
}

/// Publishes a quiescent payload upload watermark monotonically through [`SharedAllocatorPort`].
pub(crate) async fn publish_payload_watermark_via_port(
    allocator_port: &dyn SharedAllocatorPort,
    volume_id: i64,
    watermark: PayloadUploadWatermark,
    ctx: &RemoteCallContext,
) -> MetaResult<u64> {
    allocator_port
        .advance_payload_upload_watermark(volume_id, watermark, ctx)
        .await
        .map_err(SharedMetadataError::into_meta_error)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_id_generation_does_not_consume_batch() {
        let state = AllocatorStateV1::new(
            AllocatorRecord::new(1, 0).expect("inode namespace"),
            AllocatorRecord::new(2, 0).expect("payload namespace"),
        )
        .expect("allocator state");
        let mut runtime = AllocatorRuntime {
            state: Some(state),
            inode_batch: COUNTER_LIMIT..COUNTER_LIMIT + 1,
            payload_batch: 0..0,
            ..AllocatorRuntime::default()
        };

        let result = AllocatorRuntime::take_ids_from_batch(&mut runtime, 1, true);

        assert!(result.is_err(), "counter at the exclusive limit must fail");
        assert_eq!(
            runtime.inode_batch.start, COUNTER_LIMIT,
            "failed ID generation must not consume the batch"
        );
    }

    #[test]
    fn single_id_take_returns_one_id_without_batch_vector() {
        let state = AllocatorStateV1::new(
            AllocatorRecord::new(3, 0).expect("inode namespace"),
            AllocatorRecord::new(4, 0).expect("payload namespace"),
        )
        .expect("allocator state");
        let mut runtime = AllocatorRuntime {
            state: Some(state),
            inode_batch: 0..1,
            payload_batch: 0..0,
            ..AllocatorRuntime::default()
        };

        let result = AllocatorRuntime::take_id_from_batch(&mut runtime, 1, true)
            .expect("single ID take")
            .expect("single ID");

        assert_eq!(result, state.inode.id_at(0).expect("first inode ID"));
        assert_eq!(runtime.inode_batch.start, 1);
    }

    #[test]
    fn single_id_take_rejects_multiple_count_without_consuming_batch() {
        let state = AllocatorStateV1::new(
            AllocatorRecord::new(5, 0).expect("inode namespace"),
            AllocatorRecord::new(6, 0).expect("payload namespace"),
        )
        .expect("allocator state");
        let mut runtime = AllocatorRuntime {
            state: Some(state),
            inode_batch: 0..2,
            payload_batch: 0..0,
            ..AllocatorRuntime::default()
        };

        let result = AllocatorRuntime::take_id_from_batch(&mut runtime, 2, true);

        assert!(
            result.is_err(),
            "single-ID path must reject multi-ID requests"
        );
        assert_eq!(runtime.inode_batch.start, 0);
    }
}
