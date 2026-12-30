//! Backend-neutral replication coordinator: flush orchestration, policy-epoch
//! publication negotiation & single-flight retry, frozen-target catch-up, and
//! bounded replay state machine.

use std::borrow::Cow;
use std::cell::Cell;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::engine::{
    MetaError, MetaInodes, MetaNamespace, MetaResult, PgSyncFailure, PgSyncLifecycle,
    PgSyncPageDiagnostics,
};
use crate::events::MetaEvent;
use crate::redb_engine::{PendingRecoveryDentry, RedbMetaEngine};
use crate::schema::{RegularFileOverlayState, UploadState};
use crate::shared_metadata::error::PublicationFenceReason;
use crate::shared_metadata::{
    EncodedEvent, EncodedEventBatch, PayloadUploadWatermark, PublishEventBatchRequest,
    PublishEventBatchResponse, RemoteCallContext, ReplayPage, ReplayPageRequest,
    SharedEventLogPort, SharedMetadataError,
};
use crate::types::{DirEntryValue, FileType, Ino, InodeAttr};
use crate::version::{SHARED_VOLUME_FORMAT, SHARED_WRITE_REQUIREMENT};

use super::batching::{publication_digest, split_projected_event_batches};
use super::local_state::{LocalEventRange, PendingReplicationState};
use super::remote_apply::{OverlayConflictSets, RemoteApplyCoordinator};
use super::sessions::ManagedSessionLease;

/// Maximum number of replay pages a startup session may apply while holding
/// `replication_lock`; a later poll resumes from the durable local cursor.
pub(crate) const MAX_STARTUP_CATCH_UP_PAGES: usize = 16;

/// Origin of a metadata synchronization attempt for diagnostics accounting.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum MetadataSyncSource {
    Manual,
    Notify,
    FallbackPoll,
}

/// Mutable progress state tracked across bounded replay pages.
#[derive(Default)]
pub(crate) struct SharedSyncProgressState {
    pub(crate) current_page: Option<PgSyncPageDiagnostics>,
    pub(crate) last_page: Option<PgSyncPageDiagnostics>,
    pub(crate) last_sync_error: Option<PgSyncFailure>,
    pub(crate) rebootstrap_required: bool,
    pub(crate) last_progress_log_at: Option<Instant>,
}

/// Immutable snapshot of [`SharedSyncProgressState`] for diagnostics reporting.
#[derive(Clone, Copy, Default)]
pub(crate) struct SharedSyncProgressSnapshot {
    pub(crate) current_page: Option<PgSyncPageDiagnostics>,
    pub(crate) last_page: Option<PgSyncPageDiagnostics>,
    pub(crate) last_sync_error: Option<PgSyncFailure>,
    pub(crate) rebootstrap_required: bool,
}

/// Returns `true` when either the background worker shutdown flag or an optional
/// caller cancellation flag has been raised.
pub(crate) fn replay_cancelled(
    worker_shutdown: &AtomicBool,
    caller_shutdown: Option<&AtomicBool>,
) -> bool {
    worker_shutdown.load(Ordering::Acquire)
        || caller_shutdown.is_some_and(|shutdown| shutdown.load(Ordering::Acquire))
}

/// Elapsed microseconds since `started`, saturating at `u64::MAX`.
pub(crate) fn elapsed_micros(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX)
}

/// Rejects a local replay cursor that falls strictly below the durable event-log
/// prune floor, instructing the caller to rebootstrap from a serving checkpoint.
pub(crate) fn validate_replay_cursor_against_floor(
    backend_label: &str,
    local_version: i64,
    retained_floor: i64,
    checkpoint_version: i64,
    target_version: i64,
) -> MetaResult<()> {
    if local_version < 0
        || retained_floor < 0
        || checkpoint_version < 0
        || target_version < 0
        || retained_floor > checkpoint_version
    {
        return Err(MetaError::Storage(format!(
            "{backend_label} replay state has invalid cursor ({local_version}), retention floor ({retained_floor}), checkpoint ({checkpoint_version}), or target ({target_version})"
        )));
    }
    if local_version < retained_floor {
        return Err(MetaError::RebootstrapRequired {
            local_version,
            retained_floor,
            checkpoint_version,
            target_version,
        });
    }
    Ok(())
}

pub(crate) fn frozen_sync_target_version(
    startup_target: &AtomicI64,
    remote_head: &AtomicI64,
    read_head: impl FnOnce() -> MetaResult<i64>,
    current_lifecycle: impl FnOnce() -> PgSyncLifecycle,
) -> MetaResult<i64> {
    let current_target = startup_target.load(Ordering::Acquire);
    if current_target >= 0 {
        return Ok(current_target);
    }

    let observed = read_head()?;
    remote_head.store(observed, Ordering::Release);
    if matches!(
        current_lifecycle(),
        PgSyncLifecycle::CatchingUp | PgSyncLifecycle::Degraded
    ) {
        return Ok(
            match startup_target.compare_exchange(-1, observed, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => observed,
                Err(existing) => existing,
            },
        );
    }
    Ok(observed)
}

pub(crate) fn is_volume_read_policy_rejection(error: &MetaError) -> bool {
    matches!(
        error,
        MetaError::UnsupportedFormatVersion { .. }
            | MetaError::UpgradeRequired { .. }
            | MetaError::NeedsMigration { .. }
            | MetaError::VolumeProtocolRejected(_)
            | MetaError::RepairRequired(_)
    )
}

pub(crate) enum MountPolicyUpdate<'a> {
    Observe { epoch: u64, writable: bool },
    WriteCompatible,
    ReadOnlyRecovery,
    Freeze(PgSyncLifecycle),
    RecordFailure(&'a MetaError),
}

pub(crate) fn revalidate_mount_policy(
    observe_head: bool,
    format_validated: &AtomicBool,
    read_policy: impl FnOnce() -> MetaResult<(i64, u64, MetaResult<()>)>,
    rebootstrap_required: impl FnOnce() -> bool,
    mut apply: impl FnMut(MountPolicyUpdate<'_>),
) -> MetaResult<Option<i64>> {
    if !observe_head && format_validated.load(Ordering::Acquire) {
        return Ok(None);
    }
    let (head, epoch, write_policy) = match read_policy() {
        Ok(policy) => policy,
        Err(error) => {
            if is_volume_read_policy_rejection(&error) {
                apply(MountPolicyUpdate::Freeze(PgSyncLifecycle::Degraded));
            }
            return Err(error);
        }
    };
    apply(MountPolicyUpdate::Observe {
        epoch,
        writable: write_policy.is_ok(),
    });
    match write_policy {
        Ok(()) => apply(MountPolicyUpdate::WriteCompatible),
        Err(error) => {
            if rebootstrap_required() {
                // A readable policy permits recovering the replay cursor while
                // the allocator stays fenced.
                apply(MountPolicyUpdate::ReadOnlyRecovery);
            } else {
                apply(MountPolicyUpdate::Freeze(
                    PgSyncLifecycle::ReadOnlyCompatible,
                ));
            }
            apply(MountPolicyUpdate::RecordFailure(&error));
        }
    }
    Ok(Some(head))
}

pub(crate) fn lifecycle_after_writable_policy(current: PgSyncLifecycle) -> PgSyncLifecycle {
    match current {
        PgSyncLifecycle::ReadOnlyCompatible => PgSyncLifecycle::CatchingUp,
        current => current,
    }
}

pub(crate) struct StartupReplay<'a> {
    pub(crate) replication_lock: &'a Mutex<()>,
    pub(crate) local_version: &'a AtomicI64,
    pub(crate) caller_shutdown: &'a AtomicBool,
    pub(crate) worker_shutdown: &'a AtomicBool,
}

pub(crate) fn run_startup_replay(
    scope: StartupReplay<'_>,
    validate_remote: impl FnOnce() -> MetaResult<()>,
    current_lifecycle: impl Fn() -> PgSyncLifecycle,
    frozen_target: impl Fn() -> MetaResult<i64>,
    pull_page_to_target: impl Fn(i64) -> MetaResult<bool>,
    import_checkpoint: impl FnOnce() -> MetaResult<bool>,
    reset_after_stall: impl FnOnce(),
) -> (MetaResult<bool>, bool) {
    let remote_operation_recorded = Cell::new(false);
    let result = (|| {
        validate_remote()?;
        let _guard = scope
            .replication_lock
            .lock()
            .map_err(|_| MetaError::Storage("pg replication lock poisoned".to_string()))?;
        if scope.caller_shutdown.load(Ordering::Acquire)
            || !matches!(
                current_lifecycle(),
                PgSyncLifecycle::CatchingUp | PgSyncLifecycle::Degraded
            )
        {
            return Ok(false);
        }

        // Keep target capture, snapshot transfer, and every page pull under
        // one lock so a concurrent NOTIFY sync cannot clear the target
        // mid-session. Page draining is bounded by the startup catch-up page budget.
        let target_version = match frozen_target() {
            Ok(target_version) => target_version,
            Err(error) => {
                remote_operation_recorded.set(true);
                return Err(error);
            }
        };
        let pull_page = |target_version| {
            let result = pull_page_to_target(target_version);
            if result.is_err() {
                remote_operation_recorded.set(true);
            }
            result
        };
        let drain_to_target = |target_version| {
            drain_startup_catch_up_pages(
                target_version,
                || scope.local_version.load(Ordering::Acquire),
                || {
                    !replay_cancelled(scope.worker_shutdown, Some(scope.caller_shutdown))
                        && matches!(
                            current_lifecycle(),
                            PgSyncLifecycle::CatchingUp | PgSyncLifecycle::Degraded
                        )
                },
                || pull_page(target_version),
            )
        };
        let changed = match drain_to_target(target_version) {
            Ok(changed) => changed,
            Err(
                rebootstrap_error @ (MetaError::RebootstrapRequired { .. }
                | MetaError::ReplayGap { .. }),
            ) => {
                let result =
                    rebootstrap_startup_target(rebootstrap_error, import_checkpoint, frozen_target);
                if result.is_err() {
                    remote_operation_recorded.set(true);
                }
                let target_version = result?;
                remote_operation_recorded.set(false);
                drain_to_target(target_version)?;
                true
            }
            Err(error) => return Err(error),
        };
        Ok(changed)
    })();
    let result = if result.is_ok() && current_lifecycle() == PgSyncLifecycle::Fatal {
        Err(MetaError::LifecycleFatal)
    } else {
        result
    };
    if matches!(result, Err(MetaError::CatchUpStalled { .. })) {
        reset_after_stall();
    }
    (result, remote_operation_recorded.get())
}

/// Drain bounded replay pages until the local cursor reaches a frozen target.
///
/// The continuation callback is checked before each page, so cancellation or
/// a lifecycle transition stops the session cleanly. A successful page must
/// advance the local cursor unless it reaches the target; otherwise the
/// helper returns [`MetaError::CatchUpStalled`] instead of spinning.
pub(crate) fn drain_startup_catch_up_pages(
    target_version: i64,
    mut local_version: impl FnMut() -> i64,
    mut should_continue: impl FnMut() -> bool,
    mut pull_page: impl FnMut() -> MetaResult<bool>,
) -> MetaResult<bool> {
    if target_version < 0 {
        return Err(MetaError::Storage(
            "shared startup catch-up target must not be negative".to_string(),
        ));
    }

    let mut changed = false;
    let mut pages = 0;
    let mut current = local_version();
    while current < target_version {
        if !should_continue() {
            return Ok(changed);
        }
        if pages >= MAX_STARTUP_CATCH_UP_PAGES {
            return Err(MetaError::CatchUpBudgetExceeded {
                local_version: current,
                target_version,
                pages,
            });
        }

        changed |= pull_page()?;
        pages += 1;
        let next = local_version();
        if next >= target_version {
            return Ok(changed);
        }
        if next <= current {
            return Err(MetaError::CatchUpStalled {
                local_version: next,
                target_version,
            });
        }
        current = next;
    }
    Ok(changed)
}

/// Require a serving snapshot to be imported before refreshing the catch-up target.
pub(crate) fn rebootstrap_startup_target(
    rebootstrap_error: MetaError,
    import_snapshot: impl FnOnce() -> MetaResult<bool>,
    frozen_target: impl FnOnce() -> MetaResult<i64>,
) -> MetaResult<i64> {
    if !import_snapshot()? {
        match &rebootstrap_error {
            MetaError::RebootstrapRequired {
                local_version,
                retained_floor,
                checkpoint_version,
                target_version,
            } => {
                tracing::warn!(
                    local_version = *local_version,
                    retained_floor = *retained_floor,
                    checkpoint_version = *checkpoint_version,
                    target_version = *target_version,
                    "serving snapshot import returned false during rebootstrap; checkpoint may not be newer than local cursor"
                );
            }
            MetaError::ReplayGap {
                local_version,
                first_available_version,
                target_version,
            } => {
                tracing::warn!(
                    local_version = *local_version,
                    first_available_version = *first_available_version,
                    target_version = *target_version,
                    "serving snapshot import returned false during replay-gap recovery"
                );
            }
            _ => {
                tracing::warn!(
                    "serving snapshot import returned false during unexpected metadata recovery"
                );
            }
        }
        return Err(rebootstrap_error);
    }
    frozen_target()
}

/// Gate for the poll loop's retained-trash sweep: only a `Live` engine (write
/// authority) sweeps, and at most once per `interval` since the last attempt.
/// An attempt counts even if the sweep errors, so failures wait for the next
/// interval rather than retrying in a loop.
pub(crate) fn retained_lifecycle_due(
    state_is_live: bool,
    last_run: Option<Instant>,
    now: Instant,
    interval: Duration,
) -> bool {
    state_is_live && last_run.is_none_or(|last| now.saturating_duration_since(last) >= interval)
}

/// Pulls one bounded replay page through [`SharedEventLogPort::read_event_page`].
pub(crate) async fn pull_event_page_via_port(
    event_log_port: &dyn SharedEventLogPort,
    request: &ReplayPageRequest,
    ctx: &RemoteCallContext,
) -> MetaResult<ReplayPage> {
    event_log_port
        .read_event_page(request, ctx)
        .await
        .map_err(SharedMetadataError::into_meta_error)
}

/// Whether restoring pending state also re-applies unflushed local events to serving state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PendingServingReplay {
    /// Serving state may have been rewritten from base: startup import or
    /// repair, or a replay page that reconciled serving keys.
    Replay,
    /// Only local journal progress changed since the local mutations wrote
    /// serving state themselves, as after a flush push or rejection.
    Skip,
}

/// How a pending-state restore decides on [`PendingServingReplay`].
#[derive(Clone, Copy)]
pub(crate) enum PendingServingReplayMode<'a> {
    Fixed(PendingServingReplay),
    /// Replay only when a pending event touches one of these inodes.
    UnlessTouching(&'a HashSet<Ino>),
}

impl PendingServingReplayMode<'_> {
    pub(crate) fn resolve(self, pending_events: &[MetaEvent]) -> PendingServingReplay {
        match self {
            Self::Fixed(serving_replay) => serving_replay,
            Self::UnlessTouching(inodes) if inodes.is_empty() => PendingServingReplay::Skip,
            Self::UnlessTouching(inodes) => {
                if pending_events
                    .iter()
                    .any(|event| event_touches_any_inode(event, inodes))
                {
                    PendingServingReplay::Replay
                } else {
                    PendingServingReplay::Skip
                }
            }
        }
    }
}

fn event_touches_any_inode(event: &MetaEvent, inodes: &HashSet<Ino>) -> bool {
    let mut keys = OverlayConflictSets::default();
    RemoteApplyCoordinator::add_event_overlay_conflicts(&mut keys, event);
    let entry_ino = match event {
        MetaEvent::AddEntry { entry, .. } | MetaEvent::RenameEntry { entry, .. } => Some(entry.ino),
        _ => None,
    };
    keys.attr_inodes
        .iter()
        .chain(&keys.block_inodes)
        .chain(&keys.remove_attr_inodes)
        .chain(&keys.symlink_inodes)
        .chain(&keys.xattr_inodes)
        .chain(entry_ino.iter())
        .any(|ino| inodes.contains(ino))
}

/// Unprocessed local journal events paired with their source sequence ranges.
pub(crate) struct SelectedLocalEvents<'a> {
    pub(crate) events: Cow<'a, [MetaEvent]>,
    pub(crate) ranges: Vec<LocalEventRange>,
}

/// Returns `true` if `seq` falls inside any sorted, non-overlapping range in `ranges`.
pub(crate) fn local_event_range_contains(ranges: &[LocalEventRange], seq: u64) -> bool {
    let index = ranges.partition_point(|range| range.start <= seq);
    index > 0 && seq < ranges[index - 1].end
}

pub(crate) fn attrs_match_repair_identity(left: &InodeAttr, right: &InodeAttr) -> bool {
    left.ino == right.ino
        && left.kind == right.kind
        && left.crtime == right.crtime
        && left.content_epoch == right.content_epoch
        && left.committed_size == right.committed_size
        && left.committed_content_epoch == right.committed_content_epoch
        && left.upload_state == right.upload_state
}

pub(crate) fn attrs_match_repair_candidate(current: &InodeAttr, candidate: &InodeAttr) -> bool {
    attrs_match_repair_identity(current, candidate)
        && (current.size == candidate.size || current.size == candidate.committed_size)
}

/// Peers never see a pending attr, so head can hold exactly the published state the row's
/// pending epoch was written over. That is the row's own base, not a conflicting identity.
pub(crate) fn attrs_are_repair_candidate_baseline(
    current: &InodeAttr,
    candidate: &InodeAttr,
) -> bool {
    current.ino == candidate.ino
        && current.kind == candidate.kind
        && current.crtime == candidate.crtime
        && current.upload_state == UploadState::Ready
        && candidate.is_upload_pending()
        && current.size == candidate.committed_size
        && current.committed_size == candidate.committed_size
        && current.content_epoch == candidate.committed_content_epoch
        && current.committed_content_epoch == candidate.committed_content_epoch
}

pub(crate) fn push_repaired_overlay_events(
    events: &mut Vec<MetaEvent>,
    attr: InodeAttr,
    overlay: RegularFileOverlayState,
    dentries: &[PendingRecoveryDentry],
) {
    let ino = attr.ino;
    events.push(MetaEvent::SetAttr { attr });
    for (parent, name) in dentries {
        events.push(MetaEvent::AddEntry {
            parent: *parent,
            name: name.clone(),
            entry: DirEntryValue {
                ino,
                kind: FileType::RegularFile,
            },
        });
    }
    events.push(MetaEvent::SetRegularFileOverlaySlices {
        ino,
        chunk_slices: overlay
            .chunks
            .into_iter()
            .map(|(chunk_id, chunk)| (chunk_id, chunk.slices.into_values().collect()))
            .collect(),
    });
}

pub(crate) fn restorable_recovery_dentries(
    local: &RedbMetaEngine,
    ino: Ino,
    dentries: &[PendingRecoveryDentry],
) -> MetaResult<Option<Vec<PendingRecoveryDentry>>> {
    let mut missing = Vec::new();
    for (parent, name) in dentries {
        let parent_attr = match local.get_attr(*parent) {
            Ok(attr) => attr,
            Err(MetaError::InodeNotFound(_)) => return Ok(None),
            Err(error) => return Err(error),
        };
        if parent_attr.kind != FileType::Directory {
            return Ok(None);
        }
        match local.lookup(*parent, name) {
            Ok(entry) if entry.ino == ino && entry.kind == FileType::RegularFile => {}
            Ok(_) => return Ok(None),
            Err(MetaError::EntryNotFound { .. }) => missing.push((*parent, name.clone())),
            Err(error) => return Err(error),
        }
    }
    Ok(Some(missing))
}

/// Returns `true` when the pending batch has exceeded either the idle-grace
/// window since the last mutation or the maximum flush interval since the first.
pub(crate) fn should_flush_due_interval(
    state: &PendingReplicationState,
    idle_grace: Duration,
    interval: Duration,
) -> bool {
    if state.ops == 0 {
        return false;
    }
    if let Some(t0) = state.last_mutation_at {
        return t0.elapsed() >= idle_grace;
    }
    if let Some(t0) = state.started_at {
        return t0.elapsed() >= interval;
    }
    true
}

/// Internal remote step result for [`publish_projected_event_batches_via_port`].
pub(crate) enum PublishRemoteOutcome {
    Published(PublishEventBatchResponse),
    NegotiationRejected(MetaError),
}

/// Publishes projected local events through [`SharedEventLogPort::publish_event_batch`],
/// enforcing:
/// 1. No `SetVolumeSettings` event is published via the batch event path.
/// 2. `publication_digest` retry identity for retained trash records.
/// 3. Replay-bounded batch splitting via `split_projected_event_batches` (never
///    splitting retained child-purge groups across `batch_version` boundaries).
/// 4. Local durability fence (`local.sync_local_metadata()`) before remote contact.
/// 5. Encoding negotiation (`events::ensure_publishable`) against the session's
///    validated policy epoch, with single-flight session refresh and one retry on
///    `SessionFenceLost` or `PolicyEpochStale`.
#[expect(
    clippy::too_many_arguments,
    reason = "backend-neutral publication coordinator accepts local store, event-log port, session callbacks, and async runner"
)]
pub(crate) fn publish_projected_event_batches_via_port<A, F, R, M>(
    local: &RedbMetaEngine,
    event_log_port: Arc<dyn SharedEventLogPort>,
    volume_id: i64,
    client_id: &str,
    client_timestamp_ms: i64,
    max_response_bytes: i64,
    command_timeout: Duration,
    events: Vec<MetaEvent>,
    event_seqs: Option<&[u64]>,
    payload_watermark: Option<PayloadUploadWatermark>,
    attachment_cut: Option<crate::shared_metadata::types::AttachmentCut>,
    oversized_event_span: &mut Option<std::ops::Range<usize>>,
    acquire_session: A,
    force_refresh_session: F,
    run_async: R,
    record_remote_result: M,
) -> MetaResult<PublishEventBatchResponse>
where
    A: FnOnce() -> MetaResult<ManagedSessionLease>,
    F: Fn(&ManagedSessionLease) -> MetaResult<ManagedSessionLease>,
    R: Fn(
        std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = MetaResult<
                            crate::shared_metadata::SharedMetadataResult<PublishRemoteOutcome>,
                        >,
                    > + Send,
            >,
        >,
    ) -> MetaResult<crate::shared_metadata::SharedMetadataResult<PublishRemoteOutcome>>,
    M: FnOnce(MetaResult<PublishEventBatchResponse>) -> MetaResult<PublishEventBatchResponse>,
{
    if events
        .iter()
        .any(|event| matches!(event, MetaEvent::SetVolumeSettings { .. }))
    {
        return Err(MetaError::Storage(
            "volume settings require the online authoritative compare-and-set".into(),
        ));
    }

    let pending_replacements = if event_seqs.is_some() {
        local.pending_base_replacement_seqs()?
    } else {
        std::collections::HashSet::new()
    };
    let upgrade_indices: std::collections::HashSet<usize> = event_seqs
        .filter(|seqs| !pending_replacements.is_empty() && seqs.len() == events.len())
        .map(|seqs| {
            events
                .iter()
                .zip(seqs.iter())
                .enumerate()
                .filter_map(|(idx, (event, &seq))| match event {
                    MetaEvent::PublishRegularFileBaseSlices { ino, .. }
                        if pending_replacements.contains(&(*ino, seq)) =>
                    {
                        Some(idx)
                    }
                    _ => None,
                })
                .collect()
        })
        .unwrap_or_default();

    // Sparse publication can merge or move a peer directory in one
    // batch and reuse its name in the next. A corrected postcard integer
    // can itself change a split. Recheck the cuts before sealing the
    // digest and dispatch record. Each pass must settle another prefix.
    let mut widths = if cfg!(feature = "test-byos")
        && attachment_cut.is_some()
        && event_seqs.is_some()
        && !local.attachment_progress()?.quarantined.is_empty()
    {
        Some(vec![events.len()])
    } else {
        None
    };
    let mut settled = 0;
    let mut events = events;
    let (batches, retained_publication_digest) = loop {
        if let Some(widths) = &widths {
            local.project_directory_links(&mut events, widths)?;
        }
        let digest = publication_digest(client_id, &events)?;
        let batches = split_projected_event_batches(
            events,
            client_id,
            max_response_bytes,
            oversized_event_span,
            attachment_cut.is_some(),
        )?;
        let Some(previous) = &mut widths else {
            break (batches, digest);
        };
        let actual: Vec<_> = batches.iter().map(|batch| batch.events.len()).collect();
        if *previous == actual {
            break (batches, digest);
        }
        let prefix = previous
            .iter()
            .zip(&actual)
            .take_while(|(a, b)| a == b)
            .count();
        if prefix < settled {
            return Err(MetaError::TargetChanged);
        }
        settled = prefix + 1;
        *previous = actual;
        events = batches
            .into_iter()
            .flat_map(|batch| batch.events.into_iter().map(|e| e.event))
            .collect();
    };

    // Publication fence: an unclean shutdown keeps only durable commits, so
    // make the published journal durable first. A recovered image then
    // holds every event peers can see and stays this client's authority.
    local.sync_local_metadata()?;

    // Local rejections (oversized event, failed fence) must win before the backend is contacted.
    let remote_result = (|| {
        let mut session = acquire_session()?;

        let mut attempt = 0_u8;
        loop {
            // A lease refresh across activation must rebuild the journal selection.
            if session.protocol().byos_activated() != attachment_cut.is_some() {
                return Err(MetaError::TargetChanged);
            }
            // Encodings are chosen per attempt: a refreshed session may carry a new policy.
            let batches = batches_for_protocol(&batches, &upgrade_indices, session.protocol())?;
            let publishable = crate::events::ensure_publishable(
                batches
                    .iter()
                    .flat_map(|batch| batch.events.iter().map(|ev| &ev.event)),
                session.protocol(),
            );
            let fence = session.to_publication_fence(
                SHARED_VOLUME_FORMAT.current,
                SHARED_WRITE_REQUIREMENT.current,
            )?;
            let port = Arc::clone(&event_log_port);
            let outcome = match publishable {
                Err(negotiation_error) => run_async(Box::pin(async move {
                    let ctx = RemoteCallContext::with_timeout(
                        command_timeout,
                        tokio_util::sync::CancellationToken::new(),
                    );
                    Ok(port
                        .validate_publication_session(volume_id, &fence, &ctx)
                        .await
                        .map(|()| PublishRemoteOutcome::NegotiationRejected(negotiation_error)))
                }))?,
                Ok(()) => {
                    if let (Some(cut), Some(seqs)) = (attachment_cut, event_seqs) {
                        local.prepare_sparse_dispatch(cut.head, &batches, seqs)?;
                    }
                    let request = PublishEventBatchRequest {
                        volume_id,
                        client_id: client_id.to_owned(),
                        client_timestamp_ms,
                        fence,
                        batches: batches.clone(),
                        retained_publication_digest,
                        attachment_cut,
                        payload_watermark,
                    };
                    run_async(Box::pin(async move {
                        let ctx = RemoteCallContext::with_timeout(
                            command_timeout,
                            tokio_util::sync::CancellationToken::new(),
                        );
                        Ok(port
                            .publish_event_batch(&request, &ctx)
                            .await
                            .map(PublishRemoteOutcome::Published))
                    }))?
                }
            };
            match outcome {
                Ok(PublishRemoteOutcome::Published(response)) => return Ok(response),
                Ok(PublishRemoteOutcome::NegotiationRejected(error)) => return Err(error),
                Err(SharedMetadataError::PublicationFenced(
                    PublicationFenceReason::SessionFenceLost
                    | PublicationFenceReason::PolicyEpochStale { .. },
                )) if attempt == 0 => {
                    attempt += 1;
                    session = force_refresh_session(&session)?;
                }
                Err(SharedMetadataError::PublicationFenced(
                    PublicationFenceReason::SessionFenceLost,
                )) => return Err(super::sessions::StampError::SessionInactive.into_meta_error()),
                Err(error) => return Err(error.into_meta_error()),
            }
        }
    })();

    record_remote_result(remote_result)
}

/// Upgrades journaled `PublishRegularFileBaseSlices` records in
/// `upgrade_indices` to `ReplaceRegularFileBaseSlices` (tag 23) when the
/// session policy's `read` set includes `CAP_EVENT_REPLACE_BASE_SLICES_V1`.
/// Otherwise keeps tag 8, which has identical payload and kind length, so
/// publication is never refused and batch byte accounting stays valid.
fn batches_for_protocol(
    batches: &[EncodedEventBatch],
    upgrade_indices: &std::collections::HashSet<usize>,
    protocol: &crate::volume_protocol::VolumeProtocol,
) -> MetaResult<Vec<EncodedEventBatch>> {
    let upgrade_active = !upgrade_indices.is_empty()
        && protocol
            .requirements
            .read
            .contains(crate::compat::CAP_EVENT_REPLACE_BASE_SLICES_V1);
    if !upgrade_active {
        return Ok(batches.to_vec());
    }
    let mut flat_idx = 0usize;
    batches
        .iter()
        .map(|batch| {
            let events = batch
                .events
                .iter()
                .map(|encoded| {
                    let idx = flat_idx;
                    flat_idx += 1;
                    if upgrade_indices.contains(&idx)
                        && let MetaEvent::PublishRegularFileBaseSlices { ino, chunk_slices } =
                            &encoded.event
                    {
                        let event = MetaEvent::ReplaceRegularFileBaseSlices {
                            ino: *ino,
                            chunk_slices: chunk_slices.clone(),
                        };
                        let payload = crate::events::encode_event(&event)?;
                        return Ok(EncodedEvent { event, payload });
                    }
                    Ok(encoded.clone())
                })
                .collect::<MetaResult<_>>()?;
            Ok(EncodedEventBatch {
                events,
                payload_bytes: batch.payload_bytes,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const INTERVAL: Duration = Duration::from_secs(60);

    #[test]
    fn retained_lifecycle_due_is_false_unless_live() {
        let base = Instant::now();
        assert!(!retained_lifecycle_due(false, None, base, INTERVAL));
        assert!(!retained_lifecycle_due(
            false,
            Some(base),
            base + INTERVAL * 2,
            INTERVAL
        ));
    }

    #[test]
    fn retained_lifecycle_due_runs_when_live_and_never_run() {
        assert!(retained_lifecycle_due(true, None, Instant::now(), INTERVAL));
    }

    #[test]
    fn retained_lifecycle_due_waits_inside_interval() {
        let base = Instant::now();
        assert!(!retained_lifecycle_due(true, Some(base), base, INTERVAL));
        assert!(!retained_lifecycle_due(
            true,
            Some(base),
            base + Duration::from_secs(59),
            INTERVAL
        ));
    }

    #[test]
    fn retained_lifecycle_due_runs_at_exact_interval_boundary() {
        let base = Instant::now();
        assert!(retained_lifecycle_due(
            true,
            Some(base),
            base + INTERVAL,
            INTERVAL
        ));
    }

    #[test]
    fn repair_candidate_matches_exact_attr() {
        let attr = InodeAttr::new_file(42, 1, 0, 0, 0o644);
        assert!(attrs_match_repair_candidate(&attr, &attr));
    }

    #[test]
    fn repair_candidate_matches_remote_projection_size() {
        let mut candidate = InodeAttr::new_file(42, 1, 0, 0, 0o644);
        candidate.size = 128;
        candidate.committed_size = 64;
        let mut remote_projection = candidate.clone();
        remote_projection.size = candidate.committed_size;

        assert!(attrs_match_repair_candidate(&remote_projection, &candidate));
    }

    #[test]
    fn repair_identity_ignores_namespace_metadata() {
        let left = InodeAttr::new_file(42, 1, 0, 0, 0o644);
        let mut right = left.clone();
        right.nlink = right.nlink.saturating_add(1);
        right.ctime = right.ctime.saturating_add(1);

        assert!(attrs_match_repair_identity(&left, &right));

        right.content_epoch = right.content_epoch.saturating_add(1);
        assert!(!attrs_match_repair_identity(&left, &right));
    }

    #[test]
    fn repaired_overlay_events_preserve_attr_before_slices() {
        let attr = InodeAttr::new_file(42, 1, 0, 0, 0o644);
        let mut events = Vec::new();

        push_repaired_overlay_events(
            &mut events,
            attr.clone(),
            RegularFileOverlayState {
                chunks: std::collections::BTreeMap::new(),
            },
            &[],
        );

        assert_eq!(events.len(), 2);
        assert!(matches!(
            &events[0],
            MetaEvent::SetAttr { attr: actual } if actual == &attr
        ));
        assert!(matches!(
            &events[1],
            MetaEvent::SetRegularFileOverlaySlices { ino: 42, chunk_slices }
                if chunk_slices.is_empty()
        ));
    }
}
