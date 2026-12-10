//! Backend-neutral retained trash lifecycle sweeps, deferred orphan finalization,
//! and terminal conflict classification (SFS-1035).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crate::engine::{DeferredDeleteRecord, MetaError, MetaRecovery, MetaResult};
use crate::events::MetaEvent;
use crate::redb_engine::{
    RedbMetaEngine, RetainedSettlement, SharedRetainedBaseGraph, SharedRetainedBaseIdentity,
    SharedRetainedFileState, UnackedChildPurges,
};
use crate::schema::{ChunkId, RegularFileBaseState, RegularFileChunkState, SliceRecord};
use crate::shared_metadata::checkpoints::selection::read_serving_checkpoint_via_port;
use crate::shared_metadata::{
    RemoteCallContext, ReplayPageRequest, SharedEventLogPort, SharedMetadataError,
    SharedRetainedAuthorityPort, SharedVolumeBootstrapPort, SharedVolumeSettingsPort,
};
use crate::trash::{
    MetaVolumeSettings, RETAINED_RECEIPT_XATTR, RetainedEntry, RetainedEntryState,
    RetainedPurgeReason, decode_retained_entry,
};
use crate::types::{FileType, Ino, InodeAttr};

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

/// Folds the shared checkpoint and event tail into per-inode retained state for
/// the regular files named by a losing restore. Base graphs follow replay's
/// rules, so a publication that does not cover the committed extent merges into
/// the current graph instead of replacing it.
#[derive(Default)]
pub(crate) struct SharedRetainedStateFold {
    inodes: HashSet<Ino>,
    epochs: HashMap<Ino, u64>,
    base_identities: HashMap<Ino, SharedRetainedBaseIdentity>,
    base_graphs: HashMap<Ino, BTreeMap<ChunkId, RegularFileChunkState>>,
}

impl SharedRetainedStateFold {
    /// Tracks the regular files whose `SetAttr` appears in `events`.
    pub(crate) fn for_local_events(events: &[MetaEvent]) -> Self {
        Self {
            inodes: events
                .iter()
                .filter_map(|event| match event {
                    MetaEvent::SetAttr { attr } if attr.kind == FileType::RegularFile => {
                        Some(attr.ino)
                    }
                    _ => None,
                })
                .collect(),
            ..Self::default()
        }
    }

    fn seed_checkpoint(
        &mut self,
        checkpoint: crate::snapshot::ServingCheckpoint,
    ) -> MetaResult<()> {
        for (ino, bytes) in checkpoint.inodes {
            if self.inodes.contains(&ino) {
                let attr: InodeAttr = postcard::from_bytes(&bytes)
                    .map_err(|error| MetaError::Serialization(error.to_string()))?;
                self.epochs.insert(ino, attr.content_epoch);
                self.base_identities
                    .insert(ino, SharedRetainedBaseIdentity::from_attr(&attr));
                if attr.kind == FileType::RegularFile {
                    self.base_graphs.entry(ino).or_default();
                }
            }
        }
        if self.inodes.is_empty() {
            return Ok(());
        }
        for (ino, bytes) in checkpoint.regular_file_base {
            if !self.inodes.contains(&ino) {
                continue;
            }
            let base_state: RegularFileBaseState = postcard::from_bytes(&bytes)
                .map_err(|error| MetaError::Serialization(error.to_string()))?;
            let chunks = self.base_graphs.entry(ino).or_default();
            for (chunk_id, chunk_state) in base_state.chunks {
                if !chunk_state.is_empty() {
                    chunks.insert(chunk_id, chunk_state);
                }
            }
        }
        Ok(())
    }

    /// Applies one published batch. Content epochs always advance; base graphs
    /// and identities change only while `track_base_graph` holds.
    pub(crate) fn apply_batch(
        &mut self,
        events: Vec<MetaEvent>,
        track_base_graph: bool,
    ) -> MetaResult<()> {
        let track_base_graph = track_base_graph && !self.inodes.is_empty();
        // Replay merges a publication that does not cover the committed extent
        // into the current base instead of replacing it; mirror that per batch.
        let partial_publish_indices = if track_base_graph {
            RemoteApplyCoordinator::partial_regular_file_publish_indices(&events)
        } else {
            HashSet::new()
        };
        let mut publish_index = 0;
        for event in events {
            let event_publish_index =
                if matches!(event, MetaEvent::PublishRegularFileBaseSlices { .. }) {
                    let index = publish_index;
                    publish_index += 1;
                    Some(index)
                } else {
                    None
                };
            if let MetaEvent::SetAttr { ref attr } = event
                && self.inodes.contains(&attr.ino)
            {
                let epoch = self.epochs.entry(attr.ino).or_default();
                *epoch = (*epoch).max(attr.content_epoch);
            }
            if !track_base_graph {
                continue;
            }
            if let Some((ino, chunk_slices)) = event.base_slices() {
                if self.inodes.contains(&ino) {
                    let is_partial = event_publish_index
                        .is_some_and(|index| partial_publish_indices.contains(&index));
                    // Every published batch is foreign to the shared base this
                    // reconstructs, as it is for a peer that replays it fresh.
                    RedbMetaEngine::apply_base_publish_to_graph(
                        self.base_graphs.entry(ino).or_default(),
                        chunk_slices,
                        is_partial,
                        false,
                    )?;
                }
                continue;
            }
            match event {
                MetaEvent::SetAttr { attr } if self.inodes.contains(&attr.ino) => {
                    self.base_identities
                        .insert(attr.ino, SharedRetainedBaseIdentity::from_attr(&attr));
                    if attr.kind == FileType::RegularFile {
                        self.base_graphs.entry(attr.ino).or_default();
                    }
                }
                MetaEvent::RenameEntry {
                    displaced_set_attr,
                    displaced_remove_attr_ino,
                    ..
                } => {
                    if let Some(attr) = displaced_set_attr.as_ref()
                        && self.inodes.contains(&attr.ino)
                    {
                        self.base_identities
                            .insert(attr.ino, SharedRetainedBaseIdentity::from_attr(attr));
                        if attr.kind == FileType::RegularFile {
                            self.base_graphs.entry(attr.ino).or_default();
                        }
                    }
                    if let Some(ino) = displaced_remove_attr_ino
                        && self.inodes.contains(&ino)
                    {
                        self.base_graphs.remove(&ino);
                        self.base_identities.remove(&ino);
                    }
                }
                MetaEvent::SetRegularFileOverlaySlices { ino, chunk_slices }
                    if self.inodes.contains(&ino) =>
                {
                    let chunks = self.base_graphs.entry(ino).or_default();
                    for (chunk_id, slices) in chunk_slices {
                        RedbMetaEngine::set_base_chunk_in_graph(chunks, chunk_id, &slices)?;
                    }
                }
                MetaEvent::RemoveRegularFileGraph { ino } if self.inodes.contains(&ino) => {
                    self.base_graphs.insert(ino, BTreeMap::new());
                }
                MetaEvent::RemoveAttr { ino } if self.inodes.contains(&ino) => {
                    self.base_graphs.remove(&ino);
                    self.base_identities.remove(&ino);
                }
                _ => {}
            }
        }
        Ok(())
    }

    pub(crate) fn finish(mut self) -> HashMap<Ino, SharedRetainedFileState> {
        let mut states = HashMap::new();
        for ino in std::mem::take(&mut self.inodes) {
            let epoch_entry = self.epochs.get(&ino).copied();
            let base_graph = self
                .base_graphs
                .remove(&ino)
                .map(|chunks| SharedRetainedBaseGraph {
                    required_base_content_identity: self.base_identities.get(&ino).copied(),
                    chunks: chunks
                        .into_iter()
                        .map(|(chunk_id, state)| {
                            let mut slices: Vec<SliceRecord> = state.slices.into_values().collect();
                            slices.sort_by_key(|slice| slice.order);
                            (chunk_id, slices)
                        })
                        .collect(),
                });
            if epoch_entry.is_some() || base_graph.is_some() {
                states.insert(
                    ino,
                    SharedRetainedFileState {
                        content_epoch: epoch_entry.unwrap_or_default(),
                        base_graph,
                    },
                );
            }
        }
        states
    }
}

/// Reads shared regular-file `content_epoch` bounds and optional base slice
/// graphs at one validated checkpoint/head cut through [`SharedVolumeBootstrapPort`]
/// and [`SharedEventLogPort`].
#[expect(
    clippy::too_many_arguments,
    reason = "backend-neutral retained state reader coordinates bootstrap and event-log ports"
)]
pub(crate) async fn shared_retained_file_states_via_ports(
    bootstrap_port: &dyn SharedVolumeBootstrapPort,
    event_log_port: &dyn SharedEventLogPort,
    volume_id: i64,
    local_version: i64,
    events: &[MetaEvent],
    max_batches: usize,
    max_response_bytes: usize,
    ctx: &RemoteCallContext,
) -> MetaResult<HashMap<Ino, SharedRetainedFileState>> {
    let mut fold = SharedRetainedStateFold::for_local_events(events);
    let (descriptor, checkpoint) =
        read_serving_checkpoint_via_port(bootstrap_port, volume_id, ctx).await?;
    fold.seed_checkpoint(checkpoint)?;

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
            fold.apply_batch(
                batch.events,
                descriptor.checkpoint_version <= local_version && cursor <= local_version,
            )?;
        }
    }
    Ok(fold.finish())
}

/// Reads shared regular-file `content_epoch` bounds at one validated checkpoint/head
/// cut through [`SharedVolumeBootstrapPort`] and [`SharedEventLogPort`].
#[cfg(test)]
pub(crate) async fn shared_retained_content_epochs_via_ports(
    bootstrap_port: &dyn SharedVolumeBootstrapPort,
    event_log_port: &dyn SharedEventLogPort,
    volume_id: i64,
    events: &[MetaEvent],
    max_batches: usize,
    max_response_bytes: usize,
    ctx: &RemoteCallContext,
) -> MetaResult<HashMap<Ino, u64>> {
    let states = shared_retained_file_states_via_ports(
        bootstrap_port,
        event_log_port,
        volume_id,
        0,
        events,
        max_batches,
        max_response_bytes,
        ctx,
    )
    .await?;
    Ok(states
        .into_iter()
        .map(|(ino, state)| (ino, state.content_epoch))
        .collect())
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
    local_version: i64,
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
    let needs_shared_file_states = candidates.iter().any(|candidate| {
        matches!(candidate, Candidate::Terminal { .. })
            && shared
                .get(&candidate.entry().receipt)
                .is_some_and(|current| {
                    current != candidate.entry()
                        && matches!(current.state, RetainedEntryState::Restored { .. })
                })
    });
    let shared_file_states = if needs_shared_file_states {
        shared_retained_file_states_via_ports(
            bootstrap_port,
            event_log_port,
            volume_id,
            local_version,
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
                            &shared_file_states,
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
