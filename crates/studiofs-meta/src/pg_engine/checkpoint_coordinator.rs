//! PostgreSQL checkpoint worker: local source-cut capture and checkpoint
//! encoding. Lease sequencing, fenced publication, and outcome classification
//! are backend-neutral (`crate::shared_metadata::checkpoints::generation`) and
//! reach PostgreSQL through `SharedCheckpointPort`.

use super::PgMetaEngine;
use super::metadata_io::CheckpointFreshnessObservation;
use crate::compat::CheckpointDescriptor;
use crate::engine::{CheckpointEncoding, MetaError, MetaResult};
use crate::redb_engine::ServingCheckpointReadSnapshot;
pub(super) use crate::shared_metadata::checkpoints::generation::CheckpointCoordinatorState;
#[cfg(test)]
pub(super) use crate::shared_metadata::checkpoints::generation::MAX_CHECKPOINT_RETRY_SECS;
use crate::shared_metadata::checkpoints::generation::{
    self, CheckpointGeneration, checkpoint_source_cut_is_eligible,
    checkpoint_source_event_seq_if_clean, checkpoint_source_version_if_stable,
    next_checkpoint_retry_delay, reset_checkpoint_retry_state, should_wait_for_checkpoint_wakeup,
};
use crate::shared_metadata::{
    CheckpointPublishRequest, CheckpointPublishResponse, LeaseToken, RemoteCallContext,
    SharedCheckpointPort, SharedMetadataError,
};
use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, TryLockError, Weak};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;
use tracing::warn;

pub(super) const DEFAULT_CHECKPOINT_LEASE_SECS: u64 = 300;
pub(super) const DEFAULT_CHECKPOINT_RETRY_MS: u64 = 1_000;
const CHECKPOINT_LEASE_SECS_ENV_VAR: &str = "STUDIOFS_PG_CHECKPOINT_LEASE_SECS";
const CHECKPOINT_RETRY_MS_ENV_VAR: &str = "STUDIOFS_PG_CHECKPOINT_RETRY_MS";

pub(super) struct CheckpointSourceCut {
    version: i64,
    // Kept for cut diagnostics; publication no longer gates on the live event sequence.
    event_seq: u64,
    total_event_payload_bytes: i64,
    snapshot: ServingCheckpointReadSnapshot,
}

struct BuiltCheckpoint {
    metadata_format_version: u16,
    payload: Vec<u8>,
    checkpoint_sha256: [u8; 32],
    format_info: Vec<u8>,
}

/// A claimed checkpoint lease: its fencing token and backend-clock expiry.
#[derive(Clone, Copy)]
pub(super) struct CheckpointLease {
    pub(super) fencing_token: i64,
    pub(super) expires_at: DateTime<Utc>,
}

impl CheckpointLease {
    fn token(self, owner: &str) -> LeaseToken {
        LeaseToken {
            owner: owner.to_owned(),
            fencing_token: self.fencing_token,
            expires_at: self.expires_at,
        }
    }
}

/// Validates a checkpoint lease duration as positive PostgreSQL milliseconds.
pub(super) fn checkpoint_lease_millis(lease_for: Duration) -> MetaResult<i64> {
    let lease_ms = i64::try_from(lease_for.as_millis()).map_err(|_| {
        MetaError::Storage("checkpoint lease duration exceeds PostgreSQL BIGINT".to_string())
    })?;
    if lease_ms <= 0 {
        return Err(MetaError::Storage(
            "checkpoint lease duration must be positive".to_string(),
        ));
    }
    Ok(lease_ms)
}

fn observation_from_publication(
    response: CheckpointPublishResponse,
) -> CheckpointFreshnessObservation {
    let unsigned = |value: i64| u64::try_from(value).unwrap_or_default();
    let total = unsigned(response.total_event_payload_bytes);
    CheckpointFreshnessObservation {
        head_version: unsigned(response.head_version),
        checkpoint_version: unsigned(response.checkpoint_version),
        total_event_payload_bytes: total,
        format_info_present: response.format_info_present,
        event_payload_bytes: total.saturating_sub(unsigned(response.checkpoint_total_event_bytes)),
        checkpoint_age: Duration::from_millis(unsigned(response.checkpoint_age_ms)),
    }
}

impl PgMetaEngine {
    pub(super) fn default_checkpoint_lease_duration() -> Duration {
        Duration::from_secs(Self::env_positive_u64(
            CHECKPOINT_LEASE_SECS_ENV_VAR,
            DEFAULT_CHECKPOINT_LEASE_SECS,
        ))
    }

    pub(super) fn default_checkpoint_retry_interval() -> Duration {
        Self::env_duration_ms(CHECKPOINT_RETRY_MS_ENV_VAR, DEFAULT_CHECKPOINT_RETRY_MS)
    }

    pub(super) fn request_checkpoint_refresh(&self) {
        if self.checkpoint_coordinator_state.request() {
            self.background_workers.signal_checkpoint_wakeup();
        }
    }

    pub(super) fn start_background_checkpoint_coordinator(
        engine: Weak<Self>,
        shutdown: Arc<AtomicBool>,
        wakeup: Arc<(Mutex<bool>, Condvar)>,
        retry_interval: Duration,
        lease_duration: Duration,
    ) -> MetaResult<JoinHandle<()>> {
        std::thread::Builder::new()
            .name("pg-meta-chkpt".into())
            .spawn(move || {
                let mut retry_pending = false;
                let mut retry_delay = retry_interval;
                loop {
                    if shutdown.load(Ordering::Acquire) {
                        return;
                    }

                    let (wakeup_lock, wakeup_cv) = &*wakeup;
                    let mut wakeup_guard = wakeup_lock
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    let wait_duration = if retry_pending {
                        let delay = retry_delay;
                        retry_delay = next_checkpoint_retry_delay(retry_delay, retry_interval);
                        delay
                    } else {
                        Duration::from_secs(24 * 60 * 60)
                    };
                    let deadline = Instant::now() + wait_duration;
                    let mut timed_out = false;
                    while should_wait_for_checkpoint_wakeup(*wakeup_guard, retry_pending) {
                        if shutdown.load(Ordering::Acquire) {
                            return;
                        }
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        if remaining.is_zero() {
                            timed_out = true;
                            break;
                        }
                        let wait_result = wakeup_cv.wait_timeout(wakeup_guard, remaining);
                        match wait_result {
                            Ok((guard, timeout)) => {
                                wakeup_guard = guard;
                                if timeout.timed_out() {
                                    timed_out = true;
                                    break;
                                }
                            }
                            Err(poisoned) => {
                                wakeup_guard = poisoned.into_inner().0;
                            }
                        }
                        if retry_pending {
                            *wakeup_guard = false;
                        }
                    }
                    *wakeup_guard = false;
                    drop(wakeup_guard);

                    if shutdown.load(Ordering::Acquire) {
                        return;
                    }
                    let Some(engine) = engine.upgrade() else {
                        return;
                    };
                    let requested = engine.checkpoint_coordinator_state.take_request();
                    let retry_due =
                        timed_out && engine.checkpoint_freshness_diagnostics().refresh_needed;
                    if !requested && !retry_due {
                        reset_checkpoint_retry_state(
                            &mut retry_pending,
                            &mut retry_delay,
                            retry_interval,
                        );
                        continue;
                    }

                    match engine.run_checkpoint_refresh_once(lease_duration) {
                        Ok(true) => {
                            retry_pending = false;
                            retry_delay = retry_interval;
                        }
                        Ok(false) => {
                            engine.checkpoint_coordinator_state.request();
                            retry_pending = true;
                        }
                        Err(MetaError::WorkerShutdownCancelled) => break,
                        Err(error) => {
                            warn!(
                                error = %error,
                                volume_id = engine.volume_id,
                                backend = ?engine.backend.backend_kind(),
                                "shared metadata background checkpoint coordination did not complete"
                            );
                            engine.checkpoint_coordinator_state.request();
                            retry_pending = true;
                        }
                    }
                }
            })
            .map_err(|error| {
                MetaError::Storage(format!(
                    "failed to spawn pg-meta-checkpoint thread: {error}"
                ))
            })
    }

    pub(super) fn run_checkpoint_refresh_once(&self, lease_duration: Duration) -> MetaResult<bool> {
        let _cancellation = super::runtime::WorkerRemoteCancellationScope::enter();
        let _single_flight = self.lock_checkpoint_step(
            &self.checkpoint_single_flight,
            Instant::now() + self.command_timeout,
            "single-flight",
        )?;
        self.ensure_remote_format_validated()?;
        let Some(cut) = self.capture_checkpoint_source_cut()? else {
            return Ok(!self.checkpoint_freshness_diagnostics().refresh_needed);
        };
        let owner = self.current_client_id()?;
        let generation = generation::run_under_checkpoint_lease(
            || self.try_claim_checkpoint_lease(&owner, lease_duration),
            |lease| self.build_and_publish_checkpoint(&owner, *lease, cut),
            |lease| self.release_checkpoint_lease(&owner, *lease),
            || {
                self.background_workers
                    .poll_shutdown_ref()
                    .load(Ordering::Acquire)
            },
        )?;
        match generation {
            CheckpointGeneration::Ran(published) => Ok(published),
            CheckpointGeneration::LeaseHeld => {
                tracing::debug!(
                    volume_id = self.volume_id,
                    owner = %owner,
                    "checkpoint lease is currently held by another node; backing off"
                );
                Ok(self.refresh_checkpoint_freshness_after_coordination_miss())
            }
        }
    }

    pub(super) fn refresh_checkpoint_freshness_after_coordination_miss(&self) -> bool {
        self.observe_checkpoint_freshness()
            && !self.checkpoint_freshness_diagnostics().refresh_needed
    }

    pub(super) fn write_checkpoint_with_lease(&self) -> MetaResult<()> {
        self.run_checkpoint_refresh_once(Self::default_checkpoint_lease_duration())
            .map(|_| ())
    }

    pub(super) fn build_and_publish_checkpoint(
        &self,
        owner: &str,
        lease: CheckpointLease,
        cut: CheckpointSourceCut,
    ) -> MetaResult<bool> {
        let total_started = Instant::now();
        let build_started = Instant::now();
        let deadline = build_started + self.command_timeout;
        let check = || self.check_checkpoint_step(deadline);
        check()?;
        let CheckpointSourceCut {
            version,
            event_seq,
            total_event_payload_bytes,
            snapshot,
        } = cut;
        // The redb read transaction was captured with the source cut. Exporting
        // from it keeps the payload at that version while writes continue.
        let format_info = snapshot.format_info()?;
        let metadata_format_version = format_info.format_version;
        let format_info = serde_json::to_vec(&format_info).map_err(|error| {
            MetaError::Serialization(format!("format info encode failed: {error}"))
        })?;
        let payload = snapshot.export_serving_checkpoint_bytes_with_check(&check)?;
        drop(snapshot);
        let mut hash = Sha256::new();
        for chunk in payload.chunks(64 * 1024) {
            check()?;
            hash.update(chunk);
        }
        let checkpoint_sha256: [u8; 32] = hash.finalize().into();
        check()?;

        let checkpoint = BuiltCheckpoint {
            metadata_format_version,
            payload,
            checkpoint_sha256,
            format_info,
        };
        tracing::debug!(
            volume_id = self.volume_id,
            version,
            event_seq,
            "built checkpoint from captured source cut"
        );
        let payload_bytes = u64::try_from(checkpoint.payload.len()).unwrap_or(u64::MAX);
        let build_duration_us = elapsed_micros(build_started);
        let publish_started = Instant::now();
        let Some(observation) = self.publish_checkpoint_for_cut(
            owner,
            lease,
            version,
            total_event_payload_bytes,
            checkpoint,
        )?
        else {
            return Ok(self.refresh_checkpoint_freshness_after_coordination_miss());
        };
        let publish_duration_us = elapsed_micros(publish_started);
        let total_duration_us = elapsed_micros(total_started);

        self.record_checkpoint_freshness_observation(observation);
        self.record_checkpoint_performance(
            payload_bytes,
            build_duration_us,
            publish_duration_us,
            total_duration_us,
        );
        Ok(true)
    }

    pub(super) fn capture_checkpoint_source_cut(&self) -> MetaResult<Option<CheckpointSourceCut>> {
        let local_version_before = self.local_version.load(Ordering::Acquire);
        let freshness = self.read_remote_checkpoint_freshness()?;
        let deadline = Instant::now() + self.command_timeout;
        let _guard = self.lock_checkpoint_step(&self.replication_lock, deadline, "replication")?;
        let local_version = self.local_version.load(Ordering::Acquire);
        let Some(local_version) =
            checkpoint_source_version_if_stable(local_version_before, local_version)
        else {
            self.record_checkpoint_freshness_observation(freshness);
            return Ok(None);
        };
        let local_version_u64 = u64::try_from(local_version).map_err(|_| {
            MetaError::Storage("local metadata version must be nonnegative".to_string())
        })?;

        if !checkpoint_source_cut_is_eligible(&freshness, local_version_u64) {
            self.record_checkpoint_freshness_observation(freshness);
            return Ok(None);
        }
        let snapshot = self.local.begin_serving_checkpoint_snapshot()?;
        let Some(event_seq) = self.checkpoint_source_event_seq(&snapshot)? else {
            self.record_checkpoint_freshness_observation(freshness);
            return Ok(None);
        };
        let total_event_payload_bytes = i64::try_from(freshness.total_event_payload_bytes)
            .map_err(|_| {
                MetaError::Storage(
                    "checkpoint payload byte counter exceeds PostgreSQL BIGINT".to_string(),
                )
            })?;
        Ok(Some(CheckpointSourceCut {
            version: local_version,
            event_seq,
            total_event_payload_bytes,
            snapshot,
        }))
    }

    /// Return the local event position only when the captured serving snapshot
    /// has no local replication work that has not reached PostgreSQL yet.
    ///
    /// The in-memory pending state is updated after the redb mutation commits,
    /// so the durable event cursor closes the bookkeeping window between those
    /// operations. Read it from the same redb transaction that will be
    /// exported. Callers must hold `replication_lock`.
    pub(super) fn checkpoint_source_event_seq(
        &self,
        snapshot: &ServingCheckpointReadSnapshot,
    ) -> MetaResult<Option<u64>> {
        let pending_state = self.lock_checkpoint_step(
            &self.pending_state,
            Instant::now() + self.command_timeout,
            "pending state",
        )?;
        let next_event_seq = snapshot.get_counter(crate::schema::counters::NEXT_EVENT_SEQ)?;
        let flushed_event_seq = self.flushed_event_seq.load(Ordering::Acquire);
        Ok(checkpoint_source_event_seq_if_clean(
            *pending_state,
            next_event_seq,
            flushed_event_seq,
            self.inflight_replication_ops.load(Ordering::Acquire),
        ))
    }

    fn check_checkpoint_step(&self, deadline: Instant) -> MetaResult<()> {
        if self
            .background_workers
            .poll_shutdown_ref()
            .load(Ordering::Acquire)
        {
            return Err(MetaError::WorkerShutdownCancelled);
        }
        if Instant::now() >= deadline {
            return Err(MetaError::Timeout(
                "local checkpoint step exceeded command timeout".to_string(),
            ));
        }
        Ok(())
    }

    fn lock_checkpoint_step<'a, T>(
        &self,
        mutex: &'a Mutex<T>,
        deadline: Instant,
        name: &str,
    ) -> MetaResult<MutexGuard<'a, T>> {
        loop {
            self.check_checkpoint_step(deadline)?;
            match mutex.try_lock() {
                Ok(guard) => {
                    self.check_checkpoint_step(deadline)?;
                    return Ok(guard);
                }
                Err(TryLockError::Poisoned(_)) => {
                    return Err(MetaError::Storage(format!("pg {name} lock poisoned")));
                }
                Err(TryLockError::WouldBlock) => std::thread::park_timeout(
                    Duration::from_millis(5)
                        .min(deadline.saturating_duration_since(Instant::now())),
                ),
            }
        }
    }

    pub(super) fn try_claim_checkpoint_lease(
        &self,
        owner: &str,
        lease_for: Duration,
    ) -> MetaResult<Option<CheckpointLease>> {
        checkpoint_lease_millis(lease_for)?;
        let adapter = self.shared_adapter();
        let timeout = self.port_deadline_budget();
        let volume_id = self.volume_id;
        let owner = owner.to_owned();
        let result = self.run_async(async move {
            let ctx = RemoteCallContext::with_timeout(timeout, CancellationToken::new());
            adapter
                .claim_checkpoint_lease(volume_id, &owner, lease_for, &ctx)
                .await
                .map(|lease| {
                    lease.map(|lease| CheckpointLease {
                        fencing_token: lease.fencing_token,
                        expires_at: lease.expires_at,
                    })
                })
                .map_err(SharedMetadataError::into_meta_error)
        });
        self.record_remote_operation_result(result)
    }

    pub(super) fn release_checkpoint_lease(
        &self,
        owner: &str,
        lease: CheckpointLease,
    ) -> MetaResult<()> {
        let adapter = self.shared_adapter();
        let timeout = self.port_deadline_budget();
        let volume_id = self.volume_id;
        let lease = lease.token(owner);
        let result = self.run_async(async move {
            let ctx = RemoteCallContext::with_timeout(timeout, CancellationToken::new());
            adapter
                .release_checkpoint_lease(volume_id, &lease, &ctx)
                .await
                .map_err(SharedMetadataError::into_meta_error)
        });
        self.record_remote_operation_result(result)
    }

    fn publish_checkpoint_for_cut(
        &self,
        owner: &str,
        lease: CheckpointLease,
        version: i64,
        total_event_payload_bytes: i64,
        checkpoint: BuiltCheckpoint,
    ) -> MetaResult<Option<CheckpointFreshnessObservation>> {
        let adapter = self.shared_adapter();
        let volume_id = self.volume_id;
        let result = generation::publish_checkpoint_fenced(
            adapter as Arc<dyn SharedCheckpointPort>,
            |fence| CheckpointPublishRequest {
                volume_id,
                metadata_format_version: checkpoint.metadata_format_version,
                head_version: version,
                checkpoint_version: version,
                total_event_payload_bytes,
                checkpoint_bytes: Arc::new(checkpoint.payload),
                checkpoint_sha256: checkpoint.checkpoint_sha256,
                format_info_bytes: checkpoint.format_info,
                encoding: CheckpointEncoding {
                    format: CheckpointDescriptor::BASELINE.format as i16,
                    schema: CheckpointDescriptor::BASELINE.schema as i16,
                },
                fence,
                lease: lease.token(owner),
            },
            self.port_deadline_budget(),
            || self.acquire_publication_session(),
            |stale| self.force_refresh_publication_session(stale),
            |future| self.run_async(future),
        )
        .map(|response| response.map(observation_from_publication));
        self.record_remote_operation_result(result)
    }
}

fn elapsed_micros(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkpoint_local_shutdown_is_classified_as_cancelled() {
        let (_dir, engine) = crate::pg_engine::tests::temp_pg_engine_for_unit();
        engine.background_workers.signal_stop();

        let error = engine
            .check_checkpoint_step(Instant::now() + Duration::from_secs(1))
            .expect_err("shutdown must cancel local checkpoint work");
        assert_eq!(
            crate::engine::PgSyncFailure::from_error(&error),
            crate::engine::PgSyncFailure::Cancelled
        );
    }

    #[test]
    fn checkpoint_local_lock_wait_respects_deadline() {
        let (_dir, engine) = crate::pg_engine::tests::temp_pg_engine_for_unit();
        let _held = engine
            .replication_lock
            .lock()
            .expect("hold replication lock");
        let result = engine.lock_checkpoint_step(
            &engine.replication_lock,
            Instant::now() + Duration::from_millis(10),
            "replication",
        );
        assert!(matches!(result, Err(MetaError::Timeout(_))));
    }

    #[test]
    fn prepare_for_close_cancels_checkpoint_waiting_for_single_flight() {
        let (_dir, engine) = crate::pg_engine::tests::temp_pg_engine_for_unit();
        let engine = Arc::new(engine);
        let flight = engine
            .checkpoint_single_flight
            .lock()
            .expect("hold checkpoint flight");
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let worker_engine = Arc::clone(&engine);
        let handle = std::thread::spawn(move || {
            started_tx.send(()).expect("signal checkpoint start");
            let _ = worker_engine.run_checkpoint_refresh_once(Duration::from_secs(60));
        });
        engine
            .background_workers
            .install_handle(super::super::PgBackgroundWorker::Checkpoint, handle)
            .expect("install checkpoint");
        started_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("checkpoint should start");
        let result = engine
            .background_workers
            .shutdown(Duration::from_millis(200));
        drop(flight);
        engine
            .background_workers
            .shutdown(Duration::from_secs(1))
            .expect("finish checkpoint cleanup");
        assert!(
            result.is_ok(),
            "close must cancel a checkpoint blocked on single-flight: {result:?}"
        );
    }

    #[test]
    fn checkpoint_coordinator_stops_after_background_stop_signal() {
        let workers = super::super::PgBackgroundWorkers::new();
        let handle = PgMetaEngine::start_background_checkpoint_coordinator(
            std::sync::Weak::new(),
            workers.poll_shutdown(),
            workers.checkpoint_wakeup(),
            Duration::from_millis(1),
            Duration::from_millis(1),
        )
        .expect("checkpoint coordinator should start");

        workers.signal_stop();
        handle.join().expect("checkpoint coordinator should stop");
    }
}
