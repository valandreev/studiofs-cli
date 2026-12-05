//! Backend-neutral retained trash lifecycle sweeps, deferred orphan finalization,
//! and terminal conflict classification (SFS-1035).

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crate::engine::{
    CheckpointDescriptorFailure, DeferredDeleteRecord, MetaError, MetaRecovery, MetaResult,
};
use crate::events::MetaEvent;
use crate::redb_engine::{RedbMetaEngine, RetainedSettlement, UnackedChildPurges};
use crate::shared_metadata::{
    CompatibleCheckpointQuery, RemoteCallContext, ReplayPageRequest, SharedEventLogPort,
    SharedMetadataError, SharedRetainedAuthorityPort, SharedVolumeBootstrapPort,
    SharedVolumeSettingsPort,
};
use crate::snapshot::ServingCheckpoint;
use crate::trash::{
    MetaVolumeSettings, RETAINED_RECEIPT_XATTR, RetainedEntry, RetainedEntryState,
    RetainedPurgeReason, decode_retained_entry,
};
use crate::types::{FileType, Ino, InodeAttr};
use crate::version::{SERVING_CHECKPOINT_FORMAT, SERVING_CHECKPOINT_SCHEMA};

use super::local_state::LocalEventRange;
use super::remote_apply::RemoteApplyCoordinator;

/// Losing record indices and stale expiries returned by [`classify_losing_retained_terminal_records`].
pub(crate) type RetainedLosses = (Vec<usize>, Vec<(Ino, u64)>);

/// What one retained lifecycle sweep did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RetainedLifecycleSweep {
    /// Retained entries that expired into a local `PurgeRequested` record.
    pub expired: usize,
    /// Acknowledged purges whose `data` tree was unlinked locally.
    pub settled: usize,
    /// Acknowledged purges deferred by an open handle or a concurrent change.
    pub deferred: usize,
    /// Deferred orphans (acknowledged retained child purges with no open
    /// handle) finalized by this sweep.
    pub orphans_finalized: usize,
    /// Deferred orphans whose finalize failed this sweep (left for the next one).
    pub orphan_finalize_errors: usize,
}

/// Orphans retried per sweep, so one sweep stays bounded; the rest wait for
/// the next interval.
pub(crate) const ORPHAN_FINALIZE_BATCH: usize = 1_024;

/// The poll loop runs the sweep at most this often; expiry is whole-day.
pub(crate) const RETAINED_LIFECYCLE_INTERVAL: Duration = Duration::from_secs(60);

/// Selects up to `batch_limit` deferred orphan records with fair wrap-around
/// using `cursor`.
pub(crate) fn take_fair_orphan_batch(
    cursor: &AtomicU64,
    candidates: &[DeferredDeleteRecord],
    batch_limit: usize,
) -> Vec<DeferredDeleteRecord> {
    if candidates.is_empty() || batch_limit == 0 {
        return Vec::new();
    }
    let mut batch = Vec::with_capacity(candidates.len().min(batch_limit));
    let _ = cursor.try_update(Ordering::AcqRel, Ordering::Acquire, |last_visited| {
        let start = candidates.partition_point(|record| record.ino <= last_visited);
        let start = if start < candidates.len() { start } else { 0 };
        batch.clear();
        batch.extend(
            candidates[start..]
                .iter()
                .chain(candidates[..start].iter())
                .take(batch_limit)
                .cloned(),
        );
        batch.last().map(|record| record.ino)
    });
    batch
}

/// Finalizes up to `batch_limit` deferred orphan inodes that have no open handle.
pub(crate) fn finalize_deferred_orphans_batch<M>(
    local: &RedbMetaEngine,
    open_handle_inodes: &Mutex<HashMap<Ino, u32>>,
    retained_orphan_cursor: &AtomicU64,
    now_unix_secs: u64,
    batch_limit: usize,
    sweep: &mut RetainedLifecycleSweep,
    mutate_orphan: M,
) -> MetaResult<usize>
where
    M: Fn(Ino, i64, &mut UnackedChildPurges) -> MetaResult<crate::engine::OrphanInodeFinalization>,
{
    let open = open_handle_inodes
        .lock()
        .map_err(|_| MetaError::Storage("open handle registry poisoned".into()))?
        .keys()
        .copied()
        .collect::<HashSet<_>>();
    let mut candidates: Vec<_> = MetaRecovery::list_deferred_deletes(local)?
        .into_iter()
        .filter(|record| !open.contains(&record.ino))
        .collect();
    if !candidates.windows(2).all(|pair| pair[0].ino < pair[1].ino) {
        candidates.sort_by_key(|record| record.ino);
    }
    let batch = take_fair_orphan_batch(retained_orphan_cursor, &candidates, batch_limit);
    let visited = batch.len();
    let timestamp = i64::try_from(now_unix_secs).unwrap_or(i64::MAX);
    // One journal scan per pass, extended by each transaction's delta.
    let mut unacked = UnackedChildPurges::default();
    for record in batch {
        match mutate_orphan(record.ino, timestamp, &mut unacked) {
            Ok(crate::engine::OrphanInodeFinalization::Removed { .. }) => {
                sweep.orphans_finalized += 1;
            }
            Ok(_) => {}
            Err(error) => {
                sweep.orphan_finalize_errors += 1;
                tracing::warn!(
                    ino = record.ino,
                    %error,
                    "deferred orphan finalize failed; retrying next sweep"
                );
            }
        }
    }
    Ok(visited)
}

/// Applies one retained-trash lifecycle sweep given the authoritative shared
/// retained entries read from [`SharedRetainedAuthorityPort::list_retained_authority`].
#[expect(
    clippy::too_many_arguments,
    reason = "backend-neutral lifecycle sweep coordinates local state, open handles, and mutation callbacks"
)]
pub(crate) fn apply_retained_lifecycle_sweep<E, S, O>(
    local: &RedbMetaEngine,
    open_handle_inodes: &Mutex<HashMap<Ino, u32>>,
    retained_orphan_cursor: &AtomicU64,
    now_unix_secs: u64,
    shared_entries: Vec<RetainedEntry>,
    mutate_expire: E,
    mutate_settle: S,
    mutate_orphan: O,
) -> MetaResult<RetainedLifecycleSweep>
where
    E: Fn(Ino, u64) -> MetaResult<()>,
    S: Fn(Ino, &HashSet<Ino>) -> MetaResult<RetainedSettlement>,
    O: Fn(Ino, i64, &mut UnackedChildPurges) -> MetaResult<crate::engine::OrphanInodeFinalization>,
{
    let mut sweep = RetainedLifecycleSweep::default();
    let settings = local.volume_settings()?;
    let policy = settings.trash;
    if policy.existing_entry_days() == 0 {
        return Ok(sweep);
    }

    for shared in shared_entries {
        let receipt = shared.receipt;
        match shared.state {
            RetainedEntryState::Retained => {
                let local_entry = local.retained_entry(receipt)?;
                if local_entry.is_some_and(|entry| entry.state == RetainedEntryState::Retained)
                    && policy.is_expired(shared.deleted_at_unix_secs, now_unix_secs)
                {
                    mutate_expire(receipt, settings.revision)?;
                    sweep.expired += 1;
                }
            }
            RetainedEntryState::PurgeRequested { .. } => {
                let open = open_handle_inodes
                    .lock()
                    .map_err(|_| MetaError::Storage("open handle registry poisoned".into()))?
                    .keys()
                    .copied()
                    .collect::<HashSet<_>>();
                match mutate_settle(receipt, &open)? {
                    RetainedSettlement::Settled => sweep.settled += 1,
                    RetainedSettlement::Busy => sweep.deferred += 1,
                    RetainedSettlement::NotAcknowledged | RetainedSettlement::NothingToSettle => {}
                }
            }
            RetainedEntryState::Restored { .. } => {}
        }
    }

    finalize_deferred_orphans_batch(
        local,
        open_handle_inodes,
        retained_orphan_cursor,
        now_unix_secs,
        ORPHAN_FINALIZE_BATCH,
        &mut sweep,
        mutate_orphan,
    )?;
    Ok(sweep)
}

/// Reads shared regular-file `content_epoch` bounds at one validated checkpoint/head
/// cut through [`SharedVolumeBootstrapPort`] and [`SharedEventLogPort`].
pub(crate) async fn shared_retained_content_epochs_via_ports(
    bootstrap_port: &dyn SharedVolumeBootstrapPort,
    event_log_port: &dyn SharedEventLogPort,
    volume_id: i64,
    events: &[MetaEvent],
    max_batches: usize,
    max_response_bytes: usize,
    ctx: &RemoteCallContext,
) -> MetaResult<HashMap<Ino, u64>> {
    let inodes: HashSet<_> = events
        .iter()
        .filter_map(|event| match event {
            MetaEvent::SetAttr { attr } if attr.kind == FileType::RegularFile => Some(attr.ino),
            _ => None,
        })
        .collect();

    const MAX_ALTERNATIVE_CHECKPOINT_RETRIES: usize = 8;

    let (descriptor, checkpoint) = {
        let mut excluded: Vec<(i16, i16, i64)> = Vec::new();
        loop {
            let query = if excluded.len() < MAX_ALTERNATIVE_CHECKPOINT_RETRIES {
                CompatibleCheckpointQuery {
                    min_format: SERVING_CHECKPOINT_FORMAT.min_supported as i16,
                    max_format: ServingCheckpoint::FORMAT_VERSION,
                    min_schema: SERVING_CHECKPOINT_SCHEMA.min_supported as i16,
                    max_schema: ServingCheckpoint::SCHEMA_VERSION,
                    excluded: excluded.clone(),
                }
            } else {
                // Force baseline-only selection when alternative retry budget is exhausted.
                CompatibleCheckpointQuery {
                    min_format: 1,
                    max_format: 0,
                    min_schema: 1,
                    max_schema: 0,
                    excluded: Vec::new(),
                }
            };
            let compatible = bootstrap_port
                .read_compatible_checkpoint(volume_id, &query, ctx)
                .await
                .map_err(SharedMetadataError::into_meta_error)?;
            let descriptor = compatible.descriptor;
            match descriptor.validate_and_decode() {
                Err(
                    MetaError::InvalidCheckpointDescriptor {
                        reason:
                            CheckpointDescriptorFailure::Checksum
                            | CheckpointDescriptorFailure::CheckpointBytes
                            | CheckpointDescriptorFailure::EnvelopeIdentity,
                    }
                    | MetaError::UnsupportedCheckpointEncoding { .. },
                ) if descriptor.checkpoint_encoding.is_some() => {
                    if let Some(encoding) = descriptor.checkpoint_encoding {
                        let rejected = (
                            encoding.format,
                            encoding.schema,
                            descriptor.checkpoint_version,
                        );
                        if !excluded.contains(&rejected)
                            && excluded.len() < MAX_ALTERNATIVE_CHECKPOINT_RETRIES
                        {
                            excluded.push(rejected);
                            continue;
                        }
                    }
                    let baseline_query = CompatibleCheckpointQuery {
                        min_format: 1,
                        max_format: 0,
                        min_schema: 1,
                        max_schema: 0,
                        excluded: Vec::new(),
                    };
                    let baseline = bootstrap_port
                        .read_compatible_checkpoint(volume_id, &baseline_query, ctx)
                        .await
                        .map_err(SharedMetadataError::into_meta_error)?
                        .descriptor;
                    let checkpoint = baseline.validate_and_decode()?;
                    break (baseline, checkpoint);
                }
                result => break (descriptor, result?),
            }
        }
    };

    let mut epochs = HashMap::<Ino, u64>::new();
    for (ino, bytes) in checkpoint.inodes {
        if inodes.contains(&ino) {
            let attr: InodeAttr = postcard::from_bytes(&bytes)
                .map_err(|error| MetaError::Serialization(error.to_string()))?;
            epochs.insert(ino, attr.content_epoch);
        }
    }

    let mut cursor = descriptor.checkpoint_version;
    let head = descriptor.remote_head_version;
    while cursor < head {
        let request = ReplayPageRequest {
            volume_id,
            after_version: cursor,
            target_version: head,
            max_batches,
            max_response_bytes,
        };
        let page = event_log_port
            .read_event_page(&request, ctx)
            .await
            .map_err(SharedMetadataError::into_meta_error)?;
        let batches = RemoteApplyCoordinator::decode_replayed_rows(&page.rows, "")?;
        if batches.is_empty() {
            return Err(MetaError::ReplayGap {
                local_version: cursor,
                first_available_version: cursor,
                target_version: head,
            });
        }
        RemoteApplyCoordinator::validate_decoded_batch_continuity(cursor, &batches, head)?;
        for batch in batches {
            cursor = batch.batch_version;
            for event in batch.events {
                if let MetaEvent::SetAttr { attr } = event
                    && inodes.contains(&attr.ino)
                {
                    let epoch = epochs.entry(attr.ino).or_default();
                    *epoch = (*epoch).max(attr.content_epoch);
                }
            }
        }
    }

    Ok(epochs)
}

/// Maps a position in a selected-events slice back to its local journal sequence.
pub(crate) fn selected_local_event_seq(ranges: &[LocalEventRange], index: usize) -> Option<u64> {
    let mut offset = index as u64;
    for range in ranges {
        let len = range.end.saturating_sub(range.start);
        if offset < len {
            return range.start.checked_add(offset);
        }
        offset -= len;
    }
    None
}

/// Classifies local terminal receipt records and child purges that lost to a
/// shared authority outcome, reconciling local state and returning losing indices
/// and stale expiry `(receipt, settings_revision)` pairs.
#[expect(
    clippy::too_many_arguments,
    reason = "backend-neutral retained conflict classifier coordinates four read-only shared ports"
)]
pub(crate) async fn classify_losing_retained_terminal_records_via_ports(
    local: &RedbMetaEngine,
    flushed_event_seq: u64,
    volume_id: i64,
    events: &[MetaEvent],
    ranges: &[LocalEventRange],
    max_batches: usize,
    max_response_bytes: usize,
    retained_port: &dyn SharedRetainedAuthorityPort,
    settings_port: &dyn SharedVolumeSettingsPort,
    bootstrap_port: &dyn SharedVolumeBootstrapPort,
    event_log_port: &dyn SharedEventLogPort,
    ctx: &RemoteCallContext,
) -> MetaResult<RetainedLosses> {
    enum Candidate {
        Terminal {
            index: usize,
            entry: RetainedEntry,
        },
        ChildPurge {
            start: usize,
            end: usize,
            entry: RetainedEntry,
        },
    }
    impl Candidate {
        fn entry(&self) -> &RetainedEntry {
            match self {
                Self::Terminal { entry, .. } | Self::ChildPurge { entry, .. } => entry,
            }
        }
    }

    let mut candidates = Vec::new();
    for (index, event) in events.iter().enumerate() {
        if let MetaEvent::SetXattr {
            ino, name, value, ..
        } = event
            && name == RETAINED_RECEIPT_XATTR
        {
            let entry = decode_retained_entry(*ino, value)?;
            if entry.state != RetainedEntryState::Retained {
                candidates.push(Candidate::Terminal { index, entry });
            } else if let Some(span) = RedbMetaEngine::child_purge_event_span(events, index) {
                candidates.push(Candidate::ChildPurge {
                    start: index,
                    end: span.end,
                    entry,
                });
            }
        }
    }
    if candidates.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }

    let shared_revision = settings_port
        .read_volume_settings(volume_id, ctx)
        .await
        .map_err(SharedMetadataError::into_meta_error)?
        .revision;

    let mut receipts: Vec<Ino> = candidates
        .iter()
        .map(|candidate| candidate.entry().receipt)
        .collect();
    receipts.sort_unstable();
    receipts.dedup();

    let shared_entries = retained_port
        .read_retained_authority_receipts(volume_id, &receipts, ctx)
        .await
        .map_err(SharedMetadataError::into_meta_error)?;
    let shared: HashMap<Ino, RetainedEntry> = shared_entries
        .into_iter()
        .map(|entry| (entry.receipt, entry))
        .collect();

    let mut losing_set = BTreeSet::new();
    let mut stale_expiries = Vec::new();
    let mut losing_child_purges: HashMap<Ino, BTreeSet<u64>> = HashMap::new();
    for candidate in &candidates {
        if let Candidate::ChildPurge { start, end, entry } = candidate
            && shared
                .get(&entry.receipt)
                .is_some_and(|current| current.state != RetainedEntryState::Retained)
            && let (Some(first), Some(last)) = (
                selected_local_event_seq(ranges, *start),
                selected_local_event_seq(ranges, *end),
            )
            && last.checked_sub(first) == u64::try_from(end - start).ok()
        {
            losing_child_purges
                .entry(entry.receipt)
                .or_default()
                .insert(first);
        }
    }

    let mut reconciled_child_purge_receipts = HashSet::new();
    let needs_content_epochs = candidates.iter().any(|candidate| {
        matches!(candidate, Candidate::Terminal { .. })
            && shared
                .get(&candidate.entry().receipt)
                .is_some_and(|current| {
                    current != candidate.entry()
                        && matches!(current.state, RetainedEntryState::Restored { .. })
                })
    });
    let shared_content_epochs = if needs_content_epochs {
        shared_retained_content_epochs_via_ports(
            bootstrap_port,
            event_log_port,
            volume_id,
            events,
            max_batches,
            max_response_bytes,
            ctx,
        )
        .await?
    } else {
        HashMap::new()
    };

    for candidate in candidates {
        match candidate {
            Candidate::Terminal { index, entry } => {
                let Some(current) = shared.get(&entry.receipt) else {
                    continue;
                };
                if current.state != RetainedEntryState::Retained {
                    if current != &entry {
                        local.reconcile_losing_retained_restore(
                            &entry,
                            current,
                            flushed_event_seq,
                            &shared_content_epochs,
                        )?;
                        losing_set.insert(index);
                    }
                } else if let RetainedEntryState::PurgeRequested {
                    reason: RetainedPurgeReason::Expired { settings_revision },
                } = entry.state
                    && settings_revision != shared_revision
                {
                    losing_set.insert(index);
                    stale_expiries.push((entry.receipt, settings_revision));
                }
            }
            Candidate::ChildPurge { start, end, entry } => {
                let Some(current) = shared.get(&entry.receipt) else {
                    continue;
                };
                let Some(starts) = losing_child_purges.get(&entry.receipt) else {
                    continue;
                };
                if !starts.contains(&selected_local_event_seq(ranges, start).unwrap_or_default()) {
                    continue;
                }
                if reconciled_child_purge_receipts.insert(entry.receipt) {
                    local.reconcile_losing_retained_child_purges(
                        entry.receipt,
                        current,
                        flushed_event_seq,
                        &|seq| starts.contains(&seq),
                    )?;
                }
                losing_set.extend(start..=end);
            }
        }
    }
    Ok((losing_set.into_iter().collect(), stale_expiries))
}
