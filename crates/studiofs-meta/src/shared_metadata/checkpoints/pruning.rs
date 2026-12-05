//! Backend-neutral event-log retention decisions and the maintenance-fenced
//! prune driver.
//!
//! # Replay-versus-prune invariant
//!
//! Pruning deletes complete batches at or below a safe target and advances the
//! durable prune floor in one atomic step. A backend must make every replay
//! page read observe the floor and the rows atomically: it validates
//! `cursor >= prune_floor` and returns rows that continue exactly from
//! `cursor + 1`, or fails with typed
//! [`RebootstrapRequired`](crate::shared_metadata::SharedMetadataError::RebootstrapRequired)
//! (cursor below the floor) or
//! [`ReplayGap`](crate::shared_metadata::SharedMetadataError::ReplayGap)
//! (structural hole). A concurrent prune therefore never yields a short page
//! that looks like success. PostgreSQL implements the exclusion with a shared
//! advisory lock for readers and an exclusive try-lock for the pruner; a
//! backend without advisory locks must provide the same atomicity, for example
//! by reading the floor and rows in one server-side script.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::compat::ClientCapabilities;
use crate::engine::{MetaError, MetaResult};
use crate::shared_metadata::error::{
    MaintenanceFenceReason, SharedMetadataError, SharedMetadataResult,
};
use crate::shared_metadata::ports::{SharedCheckpointPort, SharedVolumeBootstrapPort};
use crate::shared_metadata::types::{
    EventLogPruneRequest, EventLogPruneResponse, MaintenanceFence, RemoteCallContext,
};
use crate::version::SHARED_VOLUME_FORMAT;

/// Legacy deletion-claim format declared by maintenance actors of this binary.
pub(crate) const MAINTENANCE_DELETION_FORMAT: u16 = 6;

/// Sentinel for "no maintenance epoch cached yet".
pub(crate) const UNKNOWN_MAINTENANCE_EPOCH: u64 = u64::MAX;

pub(crate) fn nonnegative(value: i64, name: &str) -> MetaResult<i64> {
    if value < 0 {
        return Err(MetaError::Storage(format!("{name} must be nonnegative")));
    }
    Ok(value)
}

/// Reports whether the published checkpoint has no event-log history left to prune.
///
/// `progress` is `(checkpoint_version, current_floor)` of the published
/// baseline checkpoint slot, or `None` when no checkpoint is published.
pub(crate) fn should_skip_event_log_prune(progress: Option<(i64, i64)>) -> bool {
    progress.is_none_or(|(checkpoint_version, current_floor)| current_floor >= checkpoint_version)
}

/// Safe prune target: the published baseline checkpoint version, lowered to
/// the oldest retained snapshot source floor. It must never fall below the
/// current floor.
pub(crate) fn calculate_safe_prune_floor(
    checkpoint_version: i64,
    source_floor: Option<i64>,
    current_floor: i64,
) -> MetaResult<i64> {
    let checkpoint_version = nonnegative(checkpoint_version, "checkpoint version")?;
    let current_floor = nonnegative(current_floor, "event-log prune floor")?;
    let source_floor = source_floor
        .map(|floor| nonnegative(floor, "snapshot source prune floor"))
        .transpose()?;
    let safe_floor = checkpoint_version.min(source_floor.unwrap_or(checkpoint_version));
    if safe_floor < current_floor {
        return Err(MetaError::Storage(
            "event-log prune floor would move backwards".to_string(),
        ));
    }
    Ok(safe_floor)
}

/// Durable floor after one bounded delete: with eligible batches remaining it
/// advances only through the highest deleted batch (or stays put); otherwise
/// it reaches the safe target.
pub(crate) fn durable_prune_floor(
    current_floor: i64,
    max_deleted_batch: Option<i64>,
    has_remaining: bool,
    safe_floor: i64,
) -> i64 {
    if has_remaining {
        current_floor.max(max_deleted_batch.unwrap_or(current_floor))
    } else {
        safe_floor
    }
}

/// Builds the maintenance fence for `policy_epoch` from `actor`'s declared
/// maintenance capabilities.
pub(crate) fn maintenance_fence(policy_epoch: u64, actor: &ClientCapabilities) -> MaintenanceFence {
    MaintenanceFence {
        policy_epoch,
        capabilities: actor.maintain.iter().map(ToString::to_string).collect(),
        deletion_format: MAINTENANCE_DELETION_FORMAT,
        deletion_volume_format: SHARED_VOLUME_FORMAT.current,
    }
}

/// Runs one bounded, maintenance-fenced prune step through `checkpoint_port`.
///
/// Pruning is non-publication maintenance and needs no publication session.
/// The fence epoch comes from `cached_epoch` when known; otherwise, and once
/// after the backend reports a stale maintenance epoch, the current policy is
/// read through `bootstrap_port`. A second stale epoch, a missing capability,
/// or any other refusal is returned without deleting anything. A volume
/// without a policy row still sends the request with the unknown-epoch
/// sentinel: the backend answers its cheap "nothing to prune" check first and
/// its fence refuses any actual deletion. `new_ctx` gives every remote call
/// its own deadline.
pub(crate) async fn prune_event_log_fenced(
    checkpoint_port: &dyn SharedCheckpointPort,
    bootstrap_port: &dyn SharedVolumeBootstrapPort,
    volume_id: i64,
    max_batches: usize,
    actor: &ClientCapabilities,
    cached_epoch: &AtomicU64,
    new_ctx: impl Fn() -> RemoteCallContext,
) -> SharedMetadataResult<Option<EventLogPruneResponse>> {
    let mut refreshed = false;
    loop {
        let mut epoch = cached_epoch.load(Ordering::Acquire);
        if epoch == UNKNOWN_MAINTENANCE_EPOCH
            && let Some(policy) = bootstrap_port
                .read_volume_protocol(volume_id, &new_ctx())
                .await?
        {
            epoch = policy.epoch;
            cached_epoch.store(epoch, Ordering::Release);
        }
        let request = EventLogPruneRequest {
            volume_id,
            max_batches,
            fence: maintenance_fence(epoch, actor),
        };
        match checkpoint_port.prune_event_log(&request, &new_ctx()).await {
            Err(SharedMetadataError::MaintenanceFenced(
                MaintenanceFenceReason::PolicyEpochStale { .. },
            )) if !refreshed => {
                refreshed = true;
                cached_epoch.store(UNKNOWN_MAINTENANCE_EPOCH, Ordering::Release);
            }
            result => return result,
        }
    }
}
