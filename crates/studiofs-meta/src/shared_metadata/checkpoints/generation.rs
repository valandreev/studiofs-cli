//! Backend-neutral checkpoint generation state machine.
//!
//! A generation attempt is: capture an eligible local source cut, claim the
//! single-flight checkpoint lease, build the checkpoint locally, publish it
//! under the publication and lease fences, and release the lease. The backend
//! supplies the atomic steps through
//! [`SharedCheckpointPort`](crate::shared_metadata::SharedCheckpointPort); this
//! module owns the ordering, retry, and outcome classification.
//!
//! A publication that the backend refused because a newer checkpoint already
//! exists or because the lease expired is reported as `None` (a coordination
//! miss), never as success.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::engine::MetaResult;
use crate::shared_metadata::error::{
    PublicationFenceReason, SharedMetadataError, SharedMetadataResult,
};
use crate::shared_metadata::ports::SharedCheckpointPort;
use crate::shared_metadata::replication::local_state::PendingReplicationState;
use crate::shared_metadata::replication::sessions::{ManagedSessionLease, StampError};
use crate::shared_metadata::types::{
    CheckpointPublishRequest, CheckpointPublishResponse, PublicationFence, RemoteCallContext,
};
use crate::version::{SHARED_VOLUME_FORMAT, SHARED_WRITE_REQUIREMENT};

use super::freshness::CheckpointFreshnessObservation;

/// Upper bound of the jittered checkpoint retry delay unless the base is larger.
pub(crate) const MAX_CHECKPOINT_RETRY_SECS: u64 = 30;

/// Coalesces freshness notifications until the coordinator consumes a request.
pub(crate) struct CheckpointCoordinatorState {
    requested: AtomicBool,
}

impl CheckpointCoordinatorState {
    pub(crate) fn new() -> Self {
        Self {
            requested: AtomicBool::new(false),
        }
    }

    /// Records a request; returns `true` only for the first unconsumed request.
    pub(crate) fn request(&self) -> bool {
        !self.requested.swap(true, Ordering::AcqRel)
    }

    pub(crate) fn take_request(&self) -> bool {
        self.requested.swap(false, Ordering::AcqRel)
    }

    pub(crate) fn clear(&self) {
        self.requested.store(false, Ordering::Release);
    }
}

/// Doubles the retry delay up to the cap, with bounded random jitter.
pub(crate) fn next_checkpoint_retry_delay(current: Duration, base: Duration) -> Duration {
    let max_delay = base.max(Duration::from_secs(MAX_CHECKPOINT_RETRY_SECS));
    let exponential = current
        .max(base)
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

pub(crate) fn reset_checkpoint_retry_state(
    retry_pending: &mut bool,
    retry_delay: &mut Duration,
    retry_interval: Duration,
) {
    *retry_pending = false;
    *retry_delay = retry_interval;
}

pub(crate) fn should_wait_for_checkpoint_wakeup(wakeup_set: bool, retry_pending: bool) -> bool {
    !wakeup_set || retry_pending
}

/// A source cut is usable only if the local version did not move while the
/// freshness observation was read.
pub(crate) fn checkpoint_source_version_if_stable(observed: i64, current: i64) -> Option<i64> {
    (observed == current).then_some(current)
}

/// The cut must match the observed head (so the byte baseline belongs to the
/// captured version) and must advance the published checkpoint, unless the
/// backend slot has no format info yet.
pub(crate) fn checkpoint_source_cut_is_eligible(
    freshness: &CheckpointFreshnessObservation,
    local_version: u64,
) -> bool {
    freshness.head_version == local_version
        && (freshness.checkpoint_version < local_version || !freshness.format_info_present)
}

/// Returns the local event position only when no local replication work is
/// pending, in flight, or unflushed.
pub(crate) fn checkpoint_source_event_seq_if_clean(
    pending_state: PendingReplicationState,
    next_event_seq: u64,
    flushed_event_seq: u64,
    inflight_replication_ops: u32,
) -> Option<u64> {
    let has_pending_state = pending_state.event_start.is_some() || pending_state.ops > 0;
    if has_pending_state || inflight_replication_ops > 0 || next_event_seq > flushed_event_seq {
        return None;
    }
    Some(next_event_seq)
}

/// Outcome of one lease-fenced checkpoint generation attempt.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CheckpointGeneration<T> {
    /// Another owner holds a live checkpoint lease; nothing was built.
    LeaseHeld,
    /// The build-and-publish step ran under the lease.
    Ran(T),
}

/// Runs `build_and_publish` while holding the checkpoint lease.
///
/// The lease is released afterwards whatever the step returned, unless the
/// worker is shutting down; an expired lease is still fenced by its token, so
/// a failed release only delays the next owner until expiry.
pub(crate) fn run_under_checkpoint_lease<L, T>(
    claim: impl FnOnce() -> MetaResult<Option<L>>,
    build_and_publish: impl FnOnce(&L) -> MetaResult<T>,
    release: impl FnOnce(&L) -> MetaResult<()>,
    shutting_down: impl FnOnce() -> bool,
) -> MetaResult<CheckpointGeneration<T>> {
    let Some(lease) = claim()? else {
        return Ok(CheckpointGeneration::LeaseHeld);
    };
    let result = build_and_publish(&lease);
    if !shutting_down()
        && let Err(error) = release(&lease)
    {
        warn!(
            error = %error,
            "checkpoint lease release failed; lease expiry will recover ownership"
        );
    }
    result.map(CheckpointGeneration::Ran)
}

/// Boxed remote step handed to the caller's async runner.
pub(crate) type CheckpointPublishFuture = Pin<
    Box<dyn Future<Output = MetaResult<SharedMetadataResult<CheckpointPublishResponse>>> + Send>,
>;

/// Publishes a built checkpoint through [`SharedCheckpointPort::publish_checkpoint`].
///
/// `build_request` receives the managed session's fence once; a retry replaces
/// only the fence, so the checkpoint payload is never copied. On
/// `SessionFenceLost` or `PolicyEpochStale` the session is force-refreshed and
/// the publication retried once. `CasConflict` (a newer checkpoint exists) and
/// `LeaseLost` (the checkpoint lease expired or was taken over) return
/// `Ok(None)`: nothing was published by this attempt.
pub(crate) fn publish_checkpoint_fenced<B, A, F, R>(
    port: Arc<dyn SharedCheckpointPort>,
    build_request: B,
    timeout: Duration,
    acquire_session: A,
    force_refresh_session: F,
    run_async: R,
) -> MetaResult<Option<CheckpointPublishResponse>>
where
    B: FnOnce(PublicationFence) -> CheckpointPublishRequest,
    A: FnOnce() -> MetaResult<ManagedSessionLease>,
    F: Fn(&ManagedSessionLease) -> MetaResult<ManagedSessionLease>,
    R: Fn(CheckpointPublishFuture) -> MetaResult<SharedMetadataResult<CheckpointPublishResponse>>,
{
    let fence = |session: &ManagedSessionLease| {
        session.to_publication_fence(
            SHARED_VOLUME_FORMAT.current,
            SHARED_WRITE_REQUIREMENT.current,
        )
    };
    let mut session = acquire_session()?;
    let mut request = Arc::new(build_request(fence(&session)?));
    let mut attempt = 0_u8;
    loop {
        let port = Arc::clone(&port);
        let attempt_request = Arc::clone(&request);
        let outcome = run_async(Box::pin(async move {
            let ctx = RemoteCallContext::with_timeout(timeout, CancellationToken::new());
            Ok(port.publish_checkpoint(&attempt_request, &ctx).await)
        }))?;
        match outcome {
            Ok(response) => return Ok(Some(response)),
            // Only a lost checkpoint lease is a missed turn; a lost client
            // session lease propagates.
            Err(
                SharedMetadataError::CasConflict { .. }
                | SharedMetadataError::LeaseLost {
                    lease_kind: "checkpoint",
                    ..
                },
            ) => {
                return Ok(None);
            }
            Err(SharedMetadataError::PublicationFenced(
                PublicationFenceReason::SessionFenceLost
                | PublicationFenceReason::PolicyEpochStale { .. },
            )) if attempt == 0 => {
                attempt += 1;
                session = force_refresh_session(&session)?;
                // The finished attempt dropped its clone, so this does not copy the payload.
                Arc::make_mut(&mut request).fence = fence(&session)?;
            }
            Err(SharedMetadataError::PublicationFenced(
                PublicationFenceReason::SessionFenceLost,
            )) => return Err(StampError::SessionInactive.into_meta_error()),
            Err(error) => return Err(error.into_meta_error()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::MetaError;

    #[test]
    fn checkpoint_source_cut_requires_matching_freshness_coordinates() {
        for (head, checkpoint, has_format_info, expected) in [
            (10, 9, true, true),
            (9, 8, true, false),
            (11, 8, true, false),
            (10, 10, true, false),
            (10, 11, true, false),
            (10, 10, false, true),
        ] {
            let freshness = CheckpointFreshnessObservation {
                head_version: head,
                checkpoint_version: checkpoint,
                total_event_payload_bytes: 0,
                format_info_present: has_format_info,
                event_payload_bytes: 0,
                checkpoint_age: Duration::ZERO,
            };
            assert_eq!(
                checkpoint_source_cut_is_eligible(&freshness, 10),
                expected,
                "head={head}, checkpoint={checkpoint}, has_format_info={has_format_info}"
            );
        }
    }

    #[test]
    fn request_state_can_be_rearmed_after_consumption() {
        let state = CheckpointCoordinatorState::new();
        assert!(state.request());
        assert!(state.take_request());
        assert!(state.request());
        state.clear();
        assert!(!state.take_request());
    }

    #[test]
    fn retry_pending_does_not_skip_the_retry_interval_for_a_set_wakeup() {
        assert!(should_wait_for_checkpoint_wakeup(true, true));
        assert!(!should_wait_for_checkpoint_wakeup(true, false));
        assert!(should_wait_for_checkpoint_wakeup(false, false));
    }

    #[test]
    fn checkpoint_retry_delay_backs_off_with_a_bounded_jitter() {
        let base = Duration::from_secs(1);
        let next = next_checkpoint_retry_delay(base, base);

        assert!(next >= Duration::from_secs(2));
        assert!(next <= Duration::from_millis(2_500));
        assert!(
            next_checkpoint_retry_delay(Duration::from_secs(30), base) < Duration::from_secs(30)
        );
    }

    #[test]
    fn checkpoint_retry_delay_handles_zero_and_large_base() {
        let next = next_checkpoint_retry_delay(Duration::ZERO, Duration::from_secs(1));
        assert!(next >= Duration::from_secs(2));
        assert!(next <= Duration::from_millis(2_500));

        let next = next_checkpoint_retry_delay(Duration::from_secs(60), Duration::from_secs(60));
        assert!(next >= Duration::from_secs(45));
        assert!(next < Duration::from_secs(60));
    }

    #[test]
    fn checkpoint_retry_state_resets_after_external_resolution() {
        let retry_interval = Duration::from_secs(1);
        let mut retry_pending = true;
        let mut retry_delay = Duration::from_secs(30);

        reset_checkpoint_retry_state(&mut retry_pending, &mut retry_delay, retry_interval);

        assert!(!retry_pending);
        assert_eq!(retry_delay, retry_interval);
    }

    #[test]
    fn checkpoint_source_event_position_requires_a_clean_local_tail() {
        let pending = PendingReplicationState::default();
        assert_eq!(
            checkpoint_source_event_seq_if_clean(pending, 7, 7, 0),
            Some(7)
        );

        assert_eq!(checkpoint_source_event_seq_if_clean(pending, 8, 7, 0), None);

        assert_eq!(checkpoint_source_event_seq_if_clean(pending, 7, 7, 1), None);

        let pending = PendingReplicationState {
            ops: 1,
            ..PendingReplicationState::default()
        };
        assert_eq!(checkpoint_source_event_seq_if_clean(pending, 7, 7, 0), None);
    }

    #[test]
    fn checkpoint_source_version_must_not_advance_during_freshness_read() {
        assert_eq!(checkpoint_source_version_if_stable(7, 7), Some(7));
        assert_eq!(checkpoint_source_version_if_stable(7, 8), None);
    }

    #[test]
    fn lease_held_by_another_owner_skips_build_and_release() {
        let outcome = run_under_checkpoint_lease::<u8, ()>(
            || Ok(None),
            |_| panic!("must not build without the lease"),
            |_| panic!("must not release an unclaimed lease"),
            || false,
        )
        .expect("contention is not an error");
        assert_eq!(outcome, CheckpointGeneration::LeaseHeld);
    }

    #[test]
    fn lease_is_released_after_a_failed_build_unless_shutting_down() {
        let released = std::cell::Cell::new(0);
        let error = run_under_checkpoint_lease::<u8, ()>(
            || Ok(Some(1)),
            |_| Err(MetaError::Serialization("export failed".into())),
            |_| {
                released.set(released.get() + 1);
                Ok(())
            },
            || false,
        )
        .expect_err("build failure is surfaced");
        assert!(matches!(error, MetaError::Serialization(_)));
        assert_eq!(released.get(), 1);

        let outcome = run_under_checkpoint_lease::<u8, u8>(
            || Ok(Some(1)),
            |_| Ok(7),
            |_| panic!("shutdown must not release through a closing pool"),
            || true,
        )
        .expect("published before shutdown");
        assert_eq!(outcome, CheckpointGeneration::Ran(7));
    }

    #[test]
    fn failed_release_keeps_the_publication_result() {
        let outcome = run_under_checkpoint_lease::<u8, bool>(
            || Ok(Some(1)),
            |_| Ok(true),
            |_| Err(MetaError::RemoteUnavailable("down".into())),
            || false,
        )
        .expect("release failure is only logged");
        assert_eq!(outcome, CheckpointGeneration::Ran(true));
    }
}
