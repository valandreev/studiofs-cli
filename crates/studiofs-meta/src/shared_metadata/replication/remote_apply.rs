use super::local_state::{
    LOCAL_PG_REPAIR_SELF_REPLAY_END_COUNTER, LocalEventRange, merge_local_event_ranges,
    subtract_local_event_ranges,
};
use crate::engine::{MetaError, MetaResult};
use crate::events::{MetaEvent, decode_event_with_type};
use crate::redb_engine::layout::{
    REGULAR_FILE_BASE_TABLE, decode_dentry_key, encode_acl_rule_key, encode_dentry_key,
    encode_xattr_key,
};
use crate::redb_engine::{RedbMetaEngine, RedbWriteTransaction};
use crate::schema::{DEFAULT_CHUNK_SIZE, chunk_start_offset};
use crate::shared_metadata::ReplayedEventRow;
use crate::trash::decode_retained_entry;
use crate::types::*;
use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::time::{Duration, Instant};

mod journal_view;
use journal_view::ReplayJournal;

const REPLAY_LOCK_WAIT_SLICE: Duration = Duration::from_millis(10);

/// Every row in a persisted event batch must have the same client identity.
pub fn validate_event_batch_client(expected: Option<&str>, actual: Option<&str>) -> MetaResult<()> {
    if actual != expected {
        return Err(MetaError::Storage(
            "postgres event_log batch contains mixed client identities".to_string(),
        ));
    }
    Ok(())
}

#[cfg(test)]
thread_local! {
    pub(crate) static LOCAL_PROJECTION_TREE_WORK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static LOCAL_PROJECTION_OWNED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static LOCAL_PROJECTION_WORK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[derive(Clone, Copy, Default)]
struct RegularFileProjectionState {
    committed: bool,
    unready: bool,
    empty_draft: bool,
    published: bool,
}

impl RegularFileProjectionState {
    fn hidden(&self) -> bool {
        !self.published && (self.empty_draft || (!self.committed && self.unready))
    }
}

/// Final regular-file projection states of a local event window that projects
/// no remote-visible operation.
///
/// Such a window only holds events whose visibility depends on their inode
/// being hidden, or events that are never projected. A suffix therefore keeps
/// the window at zero visible operations when it hides no fewer inodes and its
/// own projectable events belong to hidden inodes, which lets the pending-state
/// tracker extend the window without decoding it again.
#[derive(Clone, Default)]
pub(crate) struct HiddenWindowProjection {
    states: HashMap<Ino, RegularFileProjectionState>,
}

impl HiddenWindowProjection {
    pub(crate) fn from_events(events: &[MetaEvent]) -> Self {
        let mut states = HashMap::new();
        for event in events {
            RemoteApplyCoordinator::update_local_projection_state(&mut states, event);
        }
        Self { states }
    }

    /// Folds `suffix` into the window when it provably adds no remote-visible
    /// operation and cannot let the window be acknowledged; returns `false`
    /// and leaves the window unchanged otherwise.
    pub(crate) fn extend_if_suffix_stays_hidden(&mut self, suffix: &[MetaEvent]) -> bool {
        let mut touched: HashMap<Ino, RegularFileProjectionState> = HashMap::new();
        for event in suffix {
            let Some(ino) = RemoteApplyCoordinator::projection_event_inode(event) else {
                continue;
            };
            let state = touched
                .entry(ino)
                .or_insert_with(|| self.states.get(&ino).copied().unwrap_or_default());
            RemoteApplyCoordinator::fold_local_projection_event(state, event);
        }
        // An inode that stops being hidden would expose its earlier events.
        if touched.iter().any(|(ino, state)| {
            self.states.get(ino).is_some_and(|old| old.hidden()) && !state.hidden()
        }) {
            return false;
        }
        let hidden_after = |ino: &Ino| {
            touched
                .get(ino)
                .or_else(|| self.states.get(ino))
                .is_some_and(RegularFileProjectionState::hidden)
        };
        let suffix_hidden = suffix.iter().enumerate().all(|(index, event)| {
            !RemoteApplyCoordinator::remote_event_is_projectable(event)
                || match event {
                    MetaEvent::SetAttr { attr } => {
                        attr.kind == FileType::RegularFile && hidden_after(&attr.ino)
                    }
                    MetaEvent::AddEntry { entry, .. } => {
                        entry.kind == FileType::RegularFile && hidden_after(&entry.ino)
                    }
                    MetaEvent::RenameEntry { .. } => {
                        RemoteApplyCoordinator::hidden_draft_rename_ino(suffix, index)
                            .is_some_and(|ino| hidden_after(&ino))
                    }
                    // A deletion can leave nothing to replay, so the window
                    // may be acknowledged; only a full projection decides that.
                    _ => false,
                }
        });
        if !suffix_hidden {
            return false;
        }
        self.states.extend(touched);
        true
    }
}

/// Projection summary of a local event window that projects at least one
/// remote-visible operation.
///
/// A suffix that leaves the hidden status of every inode unchanged cannot
/// change how the window's earlier events project, so the window's visible
/// operation count and eager-flush need grow by the suffix's own projection.
/// This keeps the pending-state tracker from decoding the whole window again
/// on every mutation while concurrent writers extend it.
#[derive(Clone)]
pub(crate) struct VisibleWindowProjection {
    states: HashMap<Ino, RegularFileProjectionState>,
    visible_ops: u32,
    needs_eager_flush: bool,
    /// Inode of the window's last event when it is a `SetAttr`, whose
    /// visibility depends on the event that follows it.
    trailing_set_attr: Option<Ino>,
}

impl VisibleWindowProjection {
    pub(crate) fn from_events(events: &[MetaEvent], projected: &ProjectedRemoteBatch) -> Self {
        let mut states = HashMap::new();
        for event in events {
            RemoteApplyCoordinator::update_local_projection_state(&mut states, event);
        }
        Self {
            states,
            visible_ops: projected.visible_ops,
            needs_eager_flush: projected.needs_eager_flush,
            trailing_set_attr: Self::trailing_set_attr(events),
        }
    }

    pub(crate) fn visible_ops(&self) -> u32 {
        self.visible_ops
    }

    pub(crate) fn needs_eager_flush(&self) -> bool {
        self.needs_eager_flush
    }

    fn trailing_set_attr(events: &[MetaEvent]) -> Option<Ino> {
        match events.last() {
            Some(MetaEvent::SetAttr { attr }) => Some(attr.ino),
            _ => None,
        }
    }

    /// Folds `suffix` into the window when the window's earlier events keep
    /// their projection; returns `false` and leaves the window unchanged
    /// otherwise, so the caller re-projects the whole window.
    pub(crate) fn extend(&mut self, suffix: &[MetaEvent]) -> bool {
        let mut touched: HashMap<Ino, RegularFileProjectionState> = HashMap::new();
        for event in suffix {
            let Some(ino) = RemoteApplyCoordinator::projection_event_inode(event) else {
                continue;
            };
            let state = touched
                .entry(ino)
                .or_insert_with(|| self.states.get(&ino).copied().unwrap_or_default());
            RemoteApplyCoordinator::fold_local_projection_event(state, event);
        }
        // A hidden status flip would change how earlier events project.
        if touched.iter().any(|(ino, state)| {
            self.states.get(ino).copied().unwrap_or_default().hidden() != state.hidden()
        }) {
            return false;
        }
        let hidden_after = |ino: &Ino| {
            touched
                .get(ino)
                .or_else(|| self.states.get(ino))
                .is_some_and(RegularFileProjectionState::hidden)
        };
        let hidden: HashSet<Ino> = suffix
            .iter()
            .enumerate()
            .filter_map(|(index, event)| match event {
                MetaEvent::AddEntry { entry, .. } => Some(entry.ino),
                MetaEvent::RenameEntry { .. } => {
                    RemoteApplyCoordinator::hidden_draft_rename_ino(suffix, index)
                }
                MetaEvent::RemoveAttr { ino } => Some(*ino),
                MetaEvent::SetAttr { attr } => Some(attr.ino),
                _ => None,
            })
            .filter(hidden_after)
            .collect();
        // The window's trailing `SetAttr` is hidden by a following hidden
        // regular-file `AddEntry` under it; only a full projection recounts it.
        if let (Some(parent_ino), Some(MetaEvent::AddEntry { parent, entry, .. })) =
            (self.trailing_set_attr, suffix.first())
            && *parent == parent_ino
            && entry.kind == FileType::RegularFile
            && hidden.contains(&entry.ino)
        {
            return false;
        }
        let projected = RemoteApplyCoordinator::project_local_events(suffix, &hidden, None);
        let suffix_ops = u32::try_from(projected.len()).unwrap_or(u32::MAX);
        self.needs_eager_flush |= RemoteApplyCoordinator::local_events_need_eager_flush(&projected);
        self.visible_ops = self.visible_ops.saturating_add(suffix_ops);
        self.states.extend(touched);
        self.trailing_set_attr = Self::trailing_set_attr(suffix);
        true
    }
}

#[derive(Clone, Default)]
pub(crate) struct OverlayConflictSets {
    pub(crate) block_inodes: HashSet<Ino>,
    pub(crate) attr_inodes: HashSet<Ino>,
    pub(crate) remove_attr_inodes: HashSet<Ino>,
    pub(crate) dentry_keys: HashSet<Vec<u8>>,
    pub(crate) symlink_inodes: HashSet<Ino>,
    pub(crate) xattr_inodes: HashSet<Ino>,
    pub(crate) xattr_keys: HashSet<Vec<u8>>,
    pub(crate) acl_keys: HashSet<Vec<u8>>,
}

pub(crate) struct RecentFlush {
    pub(crate) batch_version: i64,
    pub(crate) overlay: OverlayConflictSets,
}

pub(crate) struct DecodedReplayBatch {
    pub(crate) batch_version: i64,
    pub(crate) events: Vec<MetaEvent>,
    pub(crate) is_self_batch: bool,
}

pub(crate) struct RemoteApplyBatchOutcome {
    pub(crate) changed: bool,
    pub(crate) protected_overlay: OverlayConflictSets,
}

pub(crate) struct RemoteReplayApplyOutcome {
    pub(crate) changed: bool,
    pub(crate) max_version: i64,
    pub(crate) max_namespace_version: i64,
    pub(crate) flushed_event_seq: Option<u64>,
    /// Whether applying the page changed the local serving view, which the
    /// coherence contract makes observable as a journaled invalidation.
    pub(crate) serving_reconciled: bool,
    pub(crate) scratch_reconciliation: crate::redb_engine::ScratchReconciliationOutcome,
}

pub(crate) struct RemoteReplayApplyContext {
    pub(crate) last_seq: i64,
    pub(crate) current_namespace_version: i64,
    pub(crate) flushed_event_seq: u64,
    pub(crate) next_event_seq: u64,
    pub(crate) initial_overlay: OverlayConflictSets,
}

#[derive(Clone, Copy)]
pub(crate) struct RemoteReplayExecution<'a> {
    deadline: Instant,
    cancelled: &'a dyn Fn() -> bool,
}

impl<'a> RemoteReplayExecution<'a> {
    pub(crate) fn new(deadline: Instant, cancelled: &'a dyn Fn() -> bool) -> Self {
        Self {
            deadline,
            cancelled,
        }
    }

    pub(crate) fn check(&self) -> MetaResult<()> {
        if (self.cancelled)() {
            return Err(MetaError::CatchUpCancelled);
        }
        if Instant::now() >= self.deadline {
            return Err(MetaError::CatchUpDeadlineExceeded);
        }
        Ok(())
    }

    pub(crate) fn wait_for_lock_retry(&self) {
        std::thread::park_timeout(
            self.deadline
                .saturating_duration_since(Instant::now())
                .min(REPLAY_LOCK_WAIT_SLICE),
        );
    }
}

pub(crate) struct ProjectedRemoteBatch {
    pub(crate) events: Vec<MetaEvent>,
    pub(crate) visible_ops: u32,
    pub(crate) needs_eager_flush: bool,
    pub(crate) needs_local_replay: bool,
    pub(crate) overlay: OverlayConflictSets,
}

struct SelfBatchPrepareInput<'a> {
    batch_version: i64,
    batch_events: &'a [MetaEvent],
    pending_self_batches: &'a [Vec<MetaEvent>],
    local_events: &'a [MetaEvent],
    flushed_event_seq: u64,
    next_event_seq: u64,
}

pub(crate) struct RemoteApplyCoordinator<'a> {
    pub(crate) local: &'a RedbMetaEngine,
    local_event_ack_barrier: Option<u64>,
    local_event_overlay_exclusions: Vec<LocalEventRange>,
    published_prefixes: Vec<(i64, Vec<LocalEventRange>)>,
    published_ranges: Vec<LocalEventRange>,
    local_only_completed: Vec<LocalEventRange>,
}

impl<'a> RemoteApplyCoordinator<'a> {
    pub(crate) fn new(local: &'a RedbMetaEngine) -> Self {
        Self {
            local,
            local_event_ack_barrier: None,
            local_event_overlay_exclusions: Vec::new(),
            published_prefixes: Vec::new(),
            published_ranges: Vec::new(),
            local_only_completed: Vec::new(),
        }
    }

    /// Local journal ranges already committed to PG but not yet acknowledged.
    pub(crate) fn with_published_ranges(mut self, ranges: Vec<LocalEventRange>) -> Self {
        self.published_ranges = ranges;
        self
    }

    pub(crate) fn with_local_event_ack_barrier(mut self, barrier: Option<u64>) -> Self {
        self.local_event_ack_barrier = barrier;
        self
    }

    pub(crate) fn with_local_only_completed(mut self, ranges: Vec<LocalEventRange>) -> Self {
        self.local_only_completed = ranges;
        self
    }

    pub(crate) fn with_local_event_overlay_exclusions(
        mut self,
        ranges: Vec<LocalEventRange>,
    ) -> Self {
        self.local_event_overlay_exclusions = ranges;
        self
    }

    /// Published local prefixes keyed by PG batch version. Prefixes above the
    /// replayed version still represent local state the base view lacks.
    pub(crate) fn with_published_prefixes(
        mut self,
        prefixes: Vec<(i64, Vec<LocalEventRange>)>,
    ) -> Self {
        self.published_prefixes = prefixes;
        self
    }

    #[cfg(test)]
    pub(crate) fn project_remote_events(events: &[MetaEvent]) -> Vec<MetaEvent> {
        events
            .iter()
            .filter_map(Self::project_remote_event)
            .map(Cow::into_owned)
            .collect()
    }

    fn remote_event_is_projectable(event: &MetaEvent) -> bool {
        !matches!(
            event,
            MetaEvent::SetRegularFileOverlaySlices { .. }
                | MetaEvent::RemoveLocalEntry { .. }
                | MetaEvent::RemoveRegularFileGraph { .. }
                | MetaEvent::AddPendingDeletion { .. }
                | MetaEvent::RemovePendingDeletion { .. }
        )
    }

    fn project_remote_event(event: &MetaEvent) -> Option<Cow<'_, MetaEvent>> {
        #[cfg(test)]
        LOCAL_PROJECTION_WORK.with(|work| work.set(work.get() + 1));
        if !Self::remote_event_is_projectable(event) {
            return None;
        }
        match event {
            MetaEvent::SetAttr { attr }
                if attr.kind == FileType::RegularFile && attr.size != attr.committed_size =>
            {
                #[cfg(test)]
                LOCAL_PROJECTION_OWNED.with(|copies| copies.set(copies.get() + 1));
                let mut remote_attr = attr.clone();
                remote_attr.size = remote_attr.committed_size;
                Some(Cow::Owned(MetaEvent::SetAttr { attr: remote_attr }))
            }
            _ => Some(Cow::Borrowed(event)),
        }
    }

    pub(crate) fn project_local_batch(events: &[MetaEvent]) -> ProjectedRemoteBatch {
        Self::project_local_batch_inner(events, None)
    }

    pub(crate) fn project_local_batch_with_event_sources(
        events: &[MetaEvent],
        source_event_indices: &mut Vec<usize>,
    ) -> ProjectedRemoteBatch {
        Self::project_local_batch_inner(events, Some(source_event_indices))
    }

    fn project_local_batch_inner(
        events: &[MetaEvent],
        source_event_indices: Option<&mut Vec<usize>>,
    ) -> ProjectedRemoteBatch {
        let hidden_regular_inodes = Self::hidden_regular_inodes_for_local_events(events);
        let needs_local_replay =
            Self::local_events_need_serving_replay(events, &hidden_regular_inodes);
        // A restore's reconstruction names must not be acknowledged as hidden
        // suffixes before its complete fresh payload set has published.
        let deleted: HashSet<_> = events
            .iter()
            .filter_map(|event| match event {
                MetaEvent::RemoveAttr { ino } => Some(*ino),
                _ => None,
            })
            .collect();
        let hidden_namespace = events.iter().any(|event| match event {
            MetaEvent::AddEntry { entry, .. } | MetaEvent::RenameEntry { entry, .. } => {
                hidden_regular_inodes.contains(&entry.ino) && !deleted.contains(&entry.ino)
            }
            _ => false,
        });
        let pending_restore = hidden_namespace
            && events.iter().any(|event| {
                matches!(event, MetaEvent::SetXattr { ino, name, value, .. }
                if name == crate::trash::RETAINED_RECEIPT_XATTR
                    && decode_retained_entry(*ino, value).is_ok_and(|entry|
                        matches!(entry.state, crate::trash::RetainedEntryState::Restored { .. })))
            });
        let remote_events = if pending_restore {
            Vec::new()
        } else {
            Self::project_local_events(events, &hidden_regular_inodes, source_event_indices)
        };
        let visible_ops = u32::try_from(remote_events.len()).unwrap_or(u32::MAX);
        let needs_eager_flush = Self::local_events_need_eager_flush(&remote_events);
        let overlay = Self::overlay_conflicts_for_events(&remote_events);
        ProjectedRemoteBatch {
            events: remote_events,
            visible_ops,
            needs_eager_flush,
            needs_local_replay,
            overlay,
        }
    }

    fn hidden_regular_inodes_for_local_events(events: &[MetaEvent]) -> HashSet<Ino> {
        let mut states = HashMap::new();
        let mut hidden = HashSet::new();
        for event in events {
            Self::observe_local_projection_event(&mut states, &mut hidden, event);
        }
        hidden
    }

    fn observe_local_projection_event(
        states: &mut HashMap<Ino, RegularFileProjectionState>,
        hidden: &mut HashSet<Ino>,
        event: &MetaEvent,
    ) -> Option<Ino> {
        let (ino, is_hidden) = Self::update_local_projection_state(states, event)?;
        let changed = if is_hidden {
            hidden.insert(ino)
        } else {
            hidden.remove(&ino)
        };
        changed.then_some(ino)
    }

    /// Empty draft renamed by `events[index]` without displacing another inode.
    ///
    /// `rename_atomic` follows a regular file's `RenameEntry` with its
    /// `SetAttr`; a draft's names stay hidden with it, like its `AddEntry`.
    fn hidden_draft_rename_ino(events: &[MetaEvent], index: usize) -> Option<Ino> {
        match (events.get(index), events.get(index + 1)) {
            (
                Some(MetaEvent::RenameEntry {
                    entry,
                    displaced_set_attr,
                    displaced_remove_attr_ino,
                    ..
                }),
                Some(MetaEvent::SetAttr { attr }),
            ) if entry.kind == FileType::RegularFile
                && displaced_set_attr.is_none()
                && displaced_remove_attr_ino.is_none()
                && attr.ino == entry.ino
                && attr.is_unpublished_empty_draft() =>
            {
                Some(entry.ino)
            }
            _ => None,
        }
    }

    /// Inode whose regular-file projection state `event` updates, if any.
    fn projection_event_inode(event: &MetaEvent) -> Option<Ino> {
        match event {
            MetaEvent::SetAttr { attr } if attr.kind == FileType::RegularFile => Some(attr.ino),
            MetaEvent::SetRegularFileOverlaySlices { ino, .. }
            | MetaEvent::PublishRegularFileBaseSlices { ino, .. }
            | MetaEvent::ReplaceRegularFileBaseSlices { ino, .. } => Some(*ino),
            _ => None,
        }
    }

    /// Folds `event` into the projection state of its inode and returns the
    /// inode with its resulting hidden status.
    fn update_local_projection_state(
        states: &mut HashMap<Ino, RegularFileProjectionState>,
        event: &MetaEvent,
    ) -> Option<(Ino, bool)> {
        #[cfg(test)]
        LOCAL_PROJECTION_WORK.with(|work| work.set(work.get() + 1));
        let ino = Self::projection_event_inode(event)?;
        let state = states.entry(ino).or_default();
        Self::fold_local_projection_event(state, event);
        Some((ino, state.hidden()))
    }

    fn fold_local_projection_event(state: &mut RegularFileProjectionState, event: &MetaEvent) {
        match event {
            MetaEvent::SetAttr { attr } if attr.kind == FileType::RegularFile => {
                state.committed = attr.committed_content_epoch > 0;
                state.unready |= !Self::regular_file_attr_is_ready_for_serving(attr);
                // Latest attr wins: a draft rewritten and published in one window is no longer empty.
                state.empty_draft = attr.is_unpublished_empty_draft();
            }
            MetaEvent::SetRegularFileOverlaySlices { chunk_slices, .. } => {
                state.unready |= chunk_slices.iter().any(|(_, slices)| {
                    slices
                        .iter()
                        .any(|slice| slice.payload_state != PayloadRefState::Published)
                });
            }
            MetaEvent::PublishRegularFileBaseSlices { chunk_slices, .. }
            | MetaEvent::ReplaceRegularFileBaseSlices { chunk_slices, .. } => {
                state.published |= chunk_slices.is_empty()
                    || chunk_slices.iter().any(|(_, slices)| {
                        slices.iter().any(|slice| {
                            slice.payload_state == PayloadRefState::Published
                                && slice.payload.is_some()
                        })
                    });
            }
            _ => {}
        }
    }

    fn local_events_need_serving_replay(
        events: &[MetaEvent],
        hidden_regular_inodes: &HashSet<Ino>,
    ) -> bool {
        let deleted_hidden_regular_inodes = events
            .iter()
            .filter_map(|event| match event {
                MetaEvent::RemoveAttr { ino } if hidden_regular_inodes.contains(ino) => Some(*ino),
                _ => None,
            })
            .collect::<HashSet<_>>();
        events.iter().enumerate().any(|(index, event)| match event {
            MetaEvent::AddEntry { entry, .. } => {
                entry.kind == FileType::RegularFile
                    && hidden_regular_inodes.contains(&entry.ino)
                    && !deleted_hidden_regular_inodes.contains(&entry.ino)
            }
            MetaEvent::RenameEntry { .. } => Self::hidden_draft_rename_ino(events, index)
                .is_some_and(|ino| {
                    hidden_regular_inodes.contains(&ino)
                        && !deleted_hidden_regular_inodes.contains(&ino)
                }),
            MetaEvent::SetRegularFileOverlaySlices { ino, chunk_slices } => {
                !deleted_hidden_regular_inodes.contains(ino)
                    && chunk_slices.iter().any(|(_, slices)| {
                        slices.iter().any(|slice| {
                            slice.payload.is_some()
                                && slice.payload_state == PayloadRefState::LocalOnly
                        })
                    })
            }
            _ => false,
        })
    }

    fn project_local_events(
        events: &[MetaEvent],
        hidden_regular_inodes: &HashSet<Ino>,
        mut source_event_indices: Option<&mut Vec<usize>>,
    ) -> Vec<MetaEvent> {
        let mut out = Vec::with_capacity(events.len());
        for (index, event) in events.iter().enumerate() {
            if Self::remote_event_is_projectable(event)
                && Self::local_event_is_contextually_visible(events, index, hidden_regular_inodes)
                && let Some(event) = Self::project_remote_event(event)
            {
                if let Some(source_event_indices) = source_event_indices.as_mut() {
                    source_event_indices.push(index);
                }
                out.push(event.into_owned());
            }
        }
        out
    }

    fn local_event_is_contextually_visible(
        events: &[MetaEvent],
        index: usize,
        hidden: &HashSet<Ino>,
    ) -> bool {
        #[cfg(test)]
        LOCAL_PROJECTION_WORK.with(|work| work.set(work.get() + 1));
        match &events[index] {
            MetaEvent::AddEntry { entry, .. } if entry.kind == FileType::RegularFile => {
                !hidden.contains(&entry.ino)
            }
            MetaEvent::RenameEntry { .. } => Self::hidden_draft_rename_ino(events, index)
                .is_none_or(|ino| !hidden.contains(&ino)),
            MetaEvent::RemoveAttr { ino } => !hidden.contains(ino),
            MetaEvent::SetAttr { attr } => {
                !hidden.contains(&attr.ino)
                    && !matches!(events.get(index + 1),
                        Some(MetaEvent::AddEntry { parent, entry, .. })
                            if attr.ino == *parent && entry.kind == FileType::RegularFile
                                && hidden.contains(&entry.ino))
            }
            _ => true,
        }
    }

    // Publication passes projected events; local-only variants remain non-eager.
    fn local_events_need_eager_flush(events: &[MetaEvent]) -> bool {
        events.iter().any(|event| match event {
            MetaEvent::SetVolumeSettings { .. } => false,
            MetaEvent::SetAttr { attr } if attr.is_unpublished_empty_draft() => false,
            MetaEvent::SetRegularFileOverlaySlices { .. }
            | MetaEvent::RemoveRegularFileGraph { .. }
            | MetaEvent::AddPendingDeletion { .. }
            | MetaEvent::RemovePendingDeletion { .. } => false,
            MetaEvent::SetAttr { attr } if attr.kind == FileType::RegularFile => {
                attr.upload_state == UploadState::Ready
            }
            // Namespace and ordinary attribute changes are remote-visible, but
            // they do not need to bypass the shared PG group-commit window. An
            // explicit request_eager_flush() still provides the immediate
            // publication barrier for callers that require it.
            MetaEvent::SetAttr { .. }
            | MetaEvent::RemoveAttr { .. }
            | MetaEvent::AddEntry { .. }
            | MetaEvent::RemoveEntry { .. }
            | MetaEvent::RemoveLocalEntry { .. }
            | MetaEvent::RenameEntry { .. } => false,
            MetaEvent::PublishRegularFileBaseSlices { .. }
            | MetaEvent::ReplaceRegularFileBaseSlices { .. } => true,
            MetaEvent::SetSymlinkTarget { .. }
            | MetaEvent::SetXattr { .. }
            | MetaEvent::RemoveXattr { .. }
            | MetaEvent::SetAclRule { .. }
            | MetaEvent::RemoveAclRule { .. } => false,
        })
    }

    pub(crate) fn overlay_conflicts_for_events(events: &[MetaEvent]) -> OverlayConflictSets {
        let mut overlay = OverlayConflictSets::default();
        for event in events {
            Self::add_event_overlay_conflicts(&mut overlay, event);
        }
        overlay
    }

    fn overlay_conflicts_for_local_events(
        events: &[MetaEvent],
        event_start: u64,
        excluded_ranges: &[LocalEventRange],
        execution: Option<&RemoteReplayExecution<'_>>,
    ) -> MetaResult<OverlayConflictSets> {
        if excluded_ranges.is_empty() && execution.is_none() {
            return Ok(Self::overlay_conflicts_for_events(events));
        }
        let mut included = Self::local_event_inclusion(event_start, excluded_ranges);
        let mut overlay = OverlayConflictSets::default();
        for (index, event) in events.iter().enumerate() {
            if let Some(execution) = execution {
                execution.check()?;
            }
            if included(index) {
                Self::add_event_overlay_conflicts(&mut overlay, event);
            }
        }
        Ok(overlay)
    }

    /// Returns a predicate for ascending event indexes from `event_start`
    /// (event seqs start at 1) that is true outside sorted `excluded_ranges`.
    fn local_event_inclusion(
        event_start: u64,
        excluded_ranges: &[LocalEventRange],
    ) -> impl FnMut(usize) -> bool + '_ {
        let first_seq = event_start.max(1);
        let mut excluded_index = excluded_ranges.partition_point(|range| range.end <= first_seq);
        move |index| {
            let seq = first_seq.saturating_add(index as u64);
            while excluded_ranges
                .get(excluded_index)
                .is_some_and(|range| range.end <= seq)
            {
                excluded_index += 1;
            }
            excluded_ranges
                .get(excluded_index)
                .is_none_or(|range| range.start > seq)
        }
    }

    pub(crate) fn add_event_overlay_conflicts(
        overlay: &mut OverlayConflictSets,
        event: &MetaEvent,
    ) {
        match event {
            MetaEvent::SetVolumeSettings { .. } => {}
            MetaEvent::SetAttr { attr } => {
                overlay.attr_inodes.insert(attr.ino);
            }
            MetaEvent::RemoveAttr { ino } => {
                overlay.attr_inodes.insert(*ino);
                overlay.block_inodes.insert(*ino);
                overlay.symlink_inodes.insert(*ino);
                overlay.xattr_inodes.insert(*ino);
            }
            MetaEvent::AddEntry { parent, name, .. }
            | MetaEvent::RemoveEntry { parent, name }
            | MetaEvent::RemoveLocalEntry { parent, name } => {
                overlay.dentry_keys.insert(encode_dentry_key(*parent, name));
            }
            MetaEvent::RenameEntry {
                parent,
                name,
                new_parent,
                new_name,
                entry,
                displaced_set_attr,
                displaced_remove_attr_ino,
                moved_dir_attr,
                old_parent_attr: _,
                new_parent_attr: _,
            } => {
                overlay.dentry_keys.insert(encode_dentry_key(*parent, name));
                overlay
                    .dentry_keys
                    .insert(encode_dentry_key(*new_parent, new_name));
                overlay.attr_inodes.insert(entry.ino);
                if let Some(attr) = displaced_set_attr.as_ref() {
                    overlay.attr_inodes.insert(attr.ino);
                }
                if let Some(ino) = displaced_remove_attr_ino {
                    overlay.attr_inodes.insert(*ino);
                }
                if let Some(attr) = moved_dir_attr.as_ref() {
                    overlay.attr_inodes.insert(attr.ino);
                }
            }
            MetaEvent::SetRegularFileOverlaySlices { ino, .. }
            | MetaEvent::PublishRegularFileBaseSlices { ino, .. }
            | MetaEvent::ReplaceRegularFileBaseSlices { ino, .. }
            | MetaEvent::RemoveRegularFileGraph { ino } => {
                overlay.block_inodes.insert(*ino);
            }
            MetaEvent::SetSymlinkTarget { ino, .. } => {
                overlay.symlink_inodes.insert(*ino);
                overlay.attr_inodes.insert(*ino);
            }
            MetaEvent::SetXattr { ino, name, .. } | MetaEvent::RemoveXattr { ino, name } => {
                overlay.xattr_inodes.insert(*ino);
                overlay.xattr_keys.insert(encode_xattr_key(*ino, name));
            }
            MetaEvent::SetAclRule { ino, principal, .. }
            | MetaEvent::RemoveAclRule { ino, principal } => {
                overlay.attr_inodes.insert(*ino);
                overlay
                    .acl_keys
                    .insert(encode_acl_rule_key(*ino, principal));
            }
            MetaEvent::AddPendingDeletion { .. } | MetaEvent::RemovePendingDeletion { .. } => {}
        }
    }

    pub(crate) fn merge_overlay_conflicts(
        base: &OverlayConflictSets,
        extra: &OverlayConflictSets,
    ) -> OverlayConflictSets {
        let mut merged = base.clone();
        Self::extend_overlay_conflicts(&mut merged, extra);
        merged
    }

    fn extend_overlay_conflicts(base: &mut OverlayConflictSets, extra: &OverlayConflictSets) {
        base.block_inodes.extend(extra.block_inodes.iter().copied());
        base.attr_inodes.extend(extra.attr_inodes.iter().copied());
        base.remove_attr_inodes
            .extend(extra.remove_attr_inodes.iter().copied());
        base.dentry_keys.extend(extra.dentry_keys.iter().cloned());
        base.symlink_inodes
            .extend(extra.symlink_inodes.iter().copied());
        base.xattr_inodes.extend(extra.xattr_inodes.iter().copied());
        base.xattr_keys.extend(extra.xattr_keys.iter().cloned());
        base.acl_keys.extend(extra.acl_keys.iter().cloned());
    }

    pub(crate) fn collect_replay_reconcile_inodes(
        candidates: &mut HashSet<Ino>,
        batch_events: &[MetaEvent],
    ) {
        candidates.extend(Self::regular_file_serving_reconcile_inodes(batch_events));
    }

    pub(crate) fn collect_replay_reconcile_dentries(
        txn: &RedbWriteTransaction<'_>,
        candidates: &mut HashSet<Vec<u8>>,
        batch_events: &[MetaEvent],
    ) -> MetaResult<()> {
        candidates.extend(Self::overlay_conflicts_for_events(batch_events).dentry_keys);
        for event in batch_events {
            let (ino, displaced) = match event {
                MetaEvent::RenameEntry {
                    entry,
                    displaced_remove_attr_ino,
                    ..
                } => (entry.ino, *displaced_remove_attr_ino),
                MetaEvent::RemoveAttr { ino } => (*ino, None),
                _ => continue,
            };
            // Retaining an open inode or a cursor gap must not retain published
            // aliases; final reconciliation still protects pending local names.
            for candidate in std::iter::once(ino).chain(displaced) {
                candidates.extend(RedbMetaEngine::serving_dentry_keys_for_inode_in_txn(
                    txn, candidate,
                )?);
            }
        }
        Ok(())
    }

    // Foreign replay can transiently protect a regular file while repair-restored
    // local serving state is present. Once the matching self batch is acknowledged,
    // only a newer local suffix may keep that protection alive.
    fn clear_resolved_self_regular_file_protection(
        replay_protected_overlay: &mut OverlayConflictSets,
        current_overlay: &OverlayConflictSets,
        batch_events: &[MetaEvent],
    ) {
        for ino in Self::regular_file_serving_reconcile_inodes(batch_events) {
            if current_overlay.attr_inodes.contains(&ino)
                || current_overlay.block_inodes.contains(&ino)
                || current_overlay.remove_attr_inodes.contains(&ino)
            {
                continue;
            }
            replay_protected_overlay.attr_inodes.remove(&ino);
            replay_protected_overlay.block_inodes.remove(&ino);
            replay_protected_overlay.remove_attr_inodes.remove(&ino);
        }
    }

    // Replay protection lasts until the matching self batch is acknowledged. When that
    // acknowledgment already happened earlier in the page, no later self batch can clear
    // it, so only inodes a still-unacknowledged local suffix owns keep it. Final
    // reconciliation still re-checks live local regular-file state for the rest.
    fn regular_file_protection_owned_by_local_suffix(
        mut protected_overlay: OverlayConflictSets,
        local_suffix_overlay: &OverlayConflictSets,
    ) -> OverlayConflictSets {
        let owned_by_local_suffix = |ino: &Ino| {
            local_suffix_overlay.attr_inodes.contains(ino)
                || local_suffix_overlay.block_inodes.contains(ino)
                || local_suffix_overlay.remove_attr_inodes.contains(ino)
        };
        protected_overlay.attr_inodes.retain(owned_by_local_suffix);
        protected_overlay.block_inodes.retain(owned_by_local_suffix);
        protected_overlay
            .remove_attr_inodes
            .retain(owned_by_local_suffix);
        protected_overlay
    }

    pub(crate) fn event_has_aux_apply_effect(event: &MetaEvent) -> bool {
        match event {
            MetaEvent::SetVolumeSettings { .. } => true,
            MetaEvent::RemoveAttr { .. }
            | MetaEvent::RemoveRegularFileGraph { .. }
            | MetaEvent::PublishRegularFileBaseSlices { .. }
            | MetaEvent::ReplaceRegularFileBaseSlices { .. }
            | MetaEvent::SetSymlinkTarget { .. }
            | MetaEvent::SetXattr { .. }
            | MetaEvent::RemoveXattr { .. }
            | MetaEvent::SetAclRule { .. }
            | MetaEvent::RemoveAclRule { .. }
            | MetaEvent::AddPendingDeletion { .. }
            | MetaEvent::RemovePendingDeletion { .. } => true,
            MetaEvent::SetAttr { .. }
            | MetaEvent::SetRegularFileOverlaySlices { .. }
            | MetaEvent::AddEntry { .. }
            | MetaEvent::RemoveEntry { .. }
            | MetaEvent::RemoveLocalEntry { .. }
            | MetaEvent::RenameEntry { .. } => false,
        }
    }

    pub(crate) fn aux_event_conflicts_with_overlay(
        event: &MetaEvent,
        overlay: &OverlayConflictSets,
        removed_inodes: &HashSet<Ino>,
        removed_inodes_with_local_regular_file_state: &HashSet<Ino>,
    ) -> bool {
        match event {
            MetaEvent::SetVolumeSettings { .. } => false,
            MetaEvent::RemoveAttr { ino } => {
                if overlay.remove_attr_inodes.contains(ino) {
                    return true;
                }
                if overlay.block_inodes.contains(ino) {
                    return true;
                }
                if removed_inodes.contains(ino) {
                    return removed_inodes_with_local_regular_file_state.contains(ino);
                }
                overlay.attr_inodes.contains(ino)
                    || overlay.symlink_inodes.contains(ino)
                    || overlay.xattr_inodes.contains(ino)
            }
            MetaEvent::SetRegularFileOverlaySlices { .. } => false,
            MetaEvent::RemoveRegularFileGraph { ino } => {
                if removed_inodes.contains(ino) {
                    return false;
                }
                overlay.block_inodes.contains(ino)
            }
            MetaEvent::PublishRegularFileBaseSlices { ino, .. }
            | MetaEvent::ReplaceRegularFileBaseSlices { ino, .. } => {
                overlay.block_inodes.contains(ino)
            }
            MetaEvent::SetSymlinkTarget { ino, .. } => {
                overlay.block_inodes.contains(ino)
                    || overlay.attr_inodes.contains(ino)
                    || overlay.symlink_inodes.contains(ino)
            }
            MetaEvent::SetXattr { ino, name, .. } | MetaEvent::RemoveXattr { ino, name } => {
                overlay.block_inodes.contains(ino)
                    || overlay.attr_inodes.contains(ino)
                    || overlay.xattr_keys.contains(&encode_xattr_key(*ino, name))
            }
            MetaEvent::SetAclRule { ino, principal, .. }
            | MetaEvent::RemoveAclRule { ino, principal } => {
                overlay.attr_inodes.contains(ino)
                    || overlay
                        .acl_keys
                        .contains(&encode_acl_rule_key(*ino, principal))
            }
            MetaEvent::SetAttr { .. }
            | MetaEvent::AddEntry { .. }
            | MetaEvent::RemoveEntry { .. }
            | MetaEvent::RemoveLocalEntry { .. }
            | MetaEvent::RenameEntry { .. }
            | MetaEvent::AddPendingDeletion { .. }
            | MetaEvent::RemovePendingDeletion { .. } => false,
        }
    }

    fn set_attr_conflicts_with_overlay(ino: Ino, overlay: &OverlayConflictSets) -> bool {
        overlay.block_inodes.contains(&ino) || overlay.attr_inodes.contains(&ino)
    }

    pub(crate) fn serving_event_conflicts_with_overlay(
        event: &MetaEvent,
        overlay: &OverlayConflictSets,
        removed_inodes: &HashSet<Ino>,
        removed_inodes_with_local_regular_file_state: &HashSet<Ino>,
    ) -> bool {
        match event {
            MetaEvent::SetVolumeSettings { .. } => false,
            MetaEvent::SetAttr { attr } => Self::set_attr_conflicts_with_overlay(attr.ino, overlay),
            MetaEvent::RemoveAttr { ino } => {
                if overlay.remove_attr_inodes.contains(ino) {
                    return true;
                }
                if overlay.block_inodes.contains(ino) {
                    return true;
                }
                if removed_inodes.contains(ino) {
                    return removed_inodes_with_local_regular_file_state.contains(ino);
                }
                overlay.attr_inodes.contains(ino)
                    || overlay.symlink_inodes.contains(ino)
                    || overlay.xattr_inodes.contains(ino)
            }
            MetaEvent::AddEntry { parent, name, .. }
            | MetaEvent::RemoveEntry { parent, name }
            | MetaEvent::RemoveLocalEntry { parent, name } => overlay
                .dentry_keys
                .contains(&encode_dentry_key(*parent, name)),
            // Namespace reconciliation still runs when individual rename attrs are protected.
            MetaEvent::RenameEntry { .. } => false,
            MetaEvent::SetSymlinkTarget { ino, .. } => {
                overlay.block_inodes.contains(ino)
                    || overlay.attr_inodes.contains(ino)
                    || overlay.symlink_inodes.contains(ino)
            }
            MetaEvent::SetXattr { ino, name, .. } | MetaEvent::RemoveXattr { ino, name } => {
                overlay.block_inodes.contains(ino)
                    || overlay.attr_inodes.contains(ino)
                    || overlay.xattr_keys.contains(&encode_xattr_key(*ino, name))
            }
            MetaEvent::SetAclRule { ino, principal, .. }
            | MetaEvent::RemoveAclRule { ino, principal } => {
                overlay.attr_inodes.contains(ino)
                    || overlay
                        .acl_keys
                        .contains(&encode_acl_rule_key(*ino, principal))
            }
            MetaEvent::SetRegularFileOverlaySlices { .. } => false,
            MetaEvent::PublishRegularFileBaseSlices { ino, .. }
            | MetaEvent::ReplaceRegularFileBaseSlices { ino, .. } => {
                overlay.block_inodes.contains(ino)
            }
            MetaEvent::RemoveRegularFileGraph { .. }
            | MetaEvent::AddPendingDeletion { .. }
            | MetaEvent::RemovePendingDeletion { .. } => false,
        }
    }

    pub(crate) fn regular_file_serving_reconcile_inodes(events: &[MetaEvent]) -> HashSet<Ino> {
        events
            .iter()
            .filter_map(|event| {
                if let Some((ino, _)) = event.base_slices() {
                    return Some(ino);
                }
                match event {
                    MetaEvent::SetAttr { attr } if attr.kind == FileType::RegularFile => {
                        Some(attr.ino)
                    }
                    MetaEvent::RemoveAttr { ino } | MetaEvent::RemoveRegularFileGraph { ino } => {
                        Some(*ino)
                    }
                    MetaEvent::RenameEntry {
                        entry,
                        displaced_set_attr,
                        displaced_remove_attr_ino,
                        ..
                    } => {
                        // Directory replacement cannot displace a regular file. A missing
                        // base row alone must not trigger file cleanup for a directory.
                        displaced_set_attr
                            .as_ref()
                            .as_ref()
                            .filter(|attr| attr.kind == FileType::RegularFile)
                            .map(|attr| attr.ino)
                            .or_else(|| {
                                displaced_remove_attr_ino
                                    .filter(|_| entry.kind != FileType::Directory)
                            })
                    }
                    _ => None,
                }
            })
            .collect()
    }

    pub(crate) fn partial_regular_file_publish_indices(
        batch_events: &[MetaEvent],
    ) -> HashSet<usize> {
        // Index only Publish events so apply callers can filter unrelated events safely.
        let mut publish_index = 0;
        batch_events
            .iter()
            .enumerate()
            .filter_map(|(event_index, event)| {
                let MetaEvent::PublishRegularFileBaseSlices { ino, .. } = event else {
                    return None;
                };
                let index = publish_index;
                publish_index += 1;
                let ready_attr = batch_events[event_index + 1..]
                    .iter()
                    .take_while(|candidate| {
                        !matches!(
                            candidate,
                            MetaEvent::PublishRegularFileBaseSlices { ino: next_ino, .. }
                                | MetaEvent::ReplaceRegularFileBaseSlices { ino: next_ino, .. }
                                if next_ino == ino
                        )
                    })
                    .find_map(|candidate| match candidate {
                        MetaEvent::SetAttr { attr } if attr.ino == *ino => Some(attr),
                        _ => None,
                    });
                let partial = match ready_attr.filter(|attr| {
                    attr.kind == FileType::RegularFile
                        && attr.upload_state == UploadState::Ready
                        && attr.content_epoch == attr.committed_content_epoch
                        && attr.size == attr.committed_size
                }) {
                    Some(attr) if attr.committed_size == 0 => false,
                    Some(attr) => !Self::batch_publish_payload_covers_committed_extent(
                        std::slice::from_ref(event),
                        *ino,
                        attr.committed_size,
                    ),
                    None => true,
                };
                partial.then_some(index)
            })
            .collect()
    }

    fn removed_inodes_for_batch_in_txn(
        &self,
        txn: &RedbWriteTransaction<'_>,
        batch_events: &[MetaEvent],
    ) -> HashSet<Ino> {
        let mut removed = HashSet::new();
        for event in batch_events {
            match event {
                MetaEvent::RemoveEntry { parent, name }
                | MetaEvent::RemoveLocalEntry { parent, name } => {
                    if let Ok(Some(entry)) =
                        RedbMetaEngine::lookup_merged_in_write_txn(txn, *parent, name)
                    {
                        removed.insert(entry.ino);
                    }
                }
                MetaEvent::RemoveAttr { ino }
                | MetaEvent::RenameEntry {
                    displaced_remove_attr_ino: Some(ino),
                    ..
                } => {
                    removed.insert(*ino);
                }
                _ => {}
            }
        }
        removed
    }

    #[cfg(test)]
    pub(crate) fn local_regular_file_state_needs_foreign_protection(
        &self,
        ino: Ino,
    ) -> MetaResult<bool> {
        let txn = self.local.begin_write_txn()?;
        let result = self.local_regular_file_state_needs_foreign_protection_in_txn(&txn, ino);
        let _ = txn.abort();
        result
    }

    fn local_regular_file_state_needs_foreign_protection_in_txn(
        &self,
        txn: &RedbWriteTransaction<'_>,
        ino: Ino,
    ) -> MetaResult<bool> {
        self.local_regular_file_state_protection_in_txn(txn, ino, true)
    }

    fn local_regular_file_state_protection_in_txn(
        &self,
        txn: &RedbWriteTransaction<'_>,
        ino: Ino,
        protect_local_deletion: bool,
    ) -> MetaResult<bool> {
        if RedbMetaEngine::has_local_regular_file_overlay_in_write_txn(txn, ino)? {
            return Ok(true);
        }
        let Some(lifecycle) = RedbMetaEngine::get_inode_lifecycle_in_write_txn(txn, ino)? else {
            return Ok(false);
        };
        if protect_local_deletion && lifecycle.state == InodeLifecycleState::DeletedBeforePublish {
            return Ok(true);
        }
        if lifecycle.state == InodeLifecycleState::Published {
            return Ok(false);
        }
        let attr = match RedbMetaEngine::get_attr_merged_in_write_txn(txn, ino) {
            Ok(attr) => attr,
            Err(MetaError::InodeNotFound(_)) => return Ok(false),
            Err(err) => return Err(err),
        };
        let current_attr_is_committed_base = attr.kind == FileType::RegularFile
            && attr.upload_state == UploadState::Ready
            && attr.size == attr.committed_size
            && attr.content_epoch == attr.committed_content_epoch
            && (lifecycle.has_published_base
                || attr.committed_size > 0
                || attr.committed_content_epoch > 0);
        Ok(!current_attr_is_committed_base)
    }

    fn removed_inode_has_local_regular_file_state_to_preserve_in_txn(
        &self,
        txn: &RedbWriteTransaction<'_>,
        ino: Ino,
    ) -> MetaResult<bool> {
        // A peer removing the inode agrees with a local deletion; only live local state wins.
        self.local_regular_file_state_protection_in_txn(txn, ino, false)
    }

    #[cfg(test)]
    pub(crate) fn current_regular_file_overlay_conflicts_for_batch(
        &self,
        batch_events: &[MetaEvent],
    ) -> MetaResult<OverlayConflictSets> {
        let txn = self.local.begin_write_txn()?;
        let result =
            self.current_regular_file_overlay_conflicts_for_batch_in_txn(&txn, batch_events);
        let _ = txn.abort();
        result
    }

    fn current_regular_file_overlay_conflicts_for_batch_in_txn(
        &self,
        txn: &RedbWriteTransaction<'_>,
        batch_events: &[MetaEvent],
    ) -> MetaResult<OverlayConflictSets> {
        let mut overlay = OverlayConflictSets::default();
        let serving_ready_regular_files =
            self.serving_ready_regular_files_for_batch_in_txn(txn, batch_events)?;
        for event in batch_events {
            let ino = match event {
                MetaEvent::SetAttr { attr } if attr.kind == FileType::RegularFile => attr.ino,
                MetaEvent::RenameEntry {
                    displaced_set_attr, ..
                } => {
                    let Some(attr) = displaced_set_attr.as_ref() else {
                        continue;
                    };
                    if attr.kind != FileType::RegularFile {
                        continue;
                    }
                    attr.ino
                }
                MetaEvent::AddEntry {
                    parent,
                    name,
                    entry,
                } if entry.kind == FileType::RegularFile
                    && !serving_ready_regular_files.contains(&entry.ino)
                    && RedbMetaEngine::lookup_merged_in_write_txn(txn, *parent, name)
                        .is_ok_and(|entry| entry.is_some()) =>
                {
                    overlay.dentry_keys.insert(encode_dentry_key(*parent, name));
                    continue;
                }
                MetaEvent::PublishRegularFileBaseSlices { ino, .. }
                | MetaEvent::ReplaceRegularFileBaseSlices { ino, .. }
                | MetaEvent::RemoveRegularFileGraph { ino } => *ino,
                MetaEvent::RemoveEntry { parent, name }
                | MetaEvent::RemoveLocalEntry { parent, name } => {
                    let Ok(Some(entry)) =
                        RedbMetaEngine::lookup_merged_in_write_txn(txn, *parent, name)
                    else {
                        continue;
                    };
                    if self
                        .local_uploading_dentry_needs_foreign_protection_in_txn(txn, entry.ino)?
                    {
                        overlay.dentry_keys.insert(encode_dentry_key(*parent, name));
                    }
                    entry.ino
                }
                _ => continue,
            };
            if RedbMetaEngine::has_local_regular_file_overlay_in_write_txn(txn, ino)? {
                overlay.attr_inodes.insert(ino);
                overlay.block_inodes.insert(ino);
            } else if self.local_regular_file_state_needs_foreign_protection_in_txn(txn, ino)? {
                overlay.attr_inodes.insert(ino);
            }
        }
        Ok(overlay)
    }

    fn serving_ready_regular_files_for_batch_in_txn(
        &self,
        txn: &RedbWriteTransaction<'_>,
        batch_events: &[MetaEvent],
    ) -> MetaResult<HashSet<Ino>> {
        let mut ready = HashSet::new();
        for event in batch_events {
            let MetaEvent::SetAttr { attr } = event else {
                continue;
            };
            if Self::regular_file_attr_is_ready_for_serving(attr)
                && (attr.committed_size == 0
                    || Self::batch_publish_covers_committed_extent(
                        batch_events,
                        attr.ino,
                        attr.committed_size,
                    )
                    || RedbMetaEngine::get_base_attr_in_write_txn(txn, attr.ino)?.is_some_and(
                        |base_attr| Self::regular_file_attr_is_ready_for_serving(&base_attr),
                    ))
            {
                ready.insert(attr.ino);
            }
        }
        Ok(ready)
    }

    fn regular_file_attr_is_ready_for_serving(attr: &InodeAttr) -> bool {
        attr.kind == FileType::RegularFile
            && attr.upload_state == UploadState::Ready
            && attr.content_epoch == attr.committed_content_epoch
            && attr.size == attr.committed_size
    }

    fn local_uploading_dentry_needs_foreign_protection_in_txn(
        &self,
        txn: &RedbWriteTransaction<'_>,
        ino: Ino,
    ) -> MetaResult<bool> {
        let attr = match RedbMetaEngine::get_attr_merged_in_write_txn(txn, ino) {
            Ok(attr) => attr,
            Err(MetaError::InodeNotFound(_)) => return Ok(false),
            Err(err) => return Err(err),
        };
        Ok(attr.kind == FileType::RegularFile
            && attr.upload_state != UploadState::Ready
            && (attr.size <= attr.committed_size || attr.committed_size == 0)
            && RedbMetaEngine::has_local_regular_file_overlay_in_write_txn(txn, ino)?)
    }

    fn local_regular_file_namespace_is_unpublished_in_txn(
        txn: &RedbWriteTransaction<'_>,
        ino: Ino,
    ) -> MetaResult<bool> {
        Ok(
            RedbMetaEngine::get_inode_lifecycle_in_write_txn(txn, ino)?.is_some_and(|lifecycle| {
                !lifecycle.has_published_base
                    && lifecycle.state != InodeLifecycleState::DeletedBeforePublish
            }),
        )
    }

    fn grandfather_removed_local_regular_file_attrs_in_txn(
        &self,
        txn: &RedbWriteTransaction<'_>,
        inodes: &HashSet<Ino>,
        pending_restored_inodes: &HashSet<Ino>,
    ) -> MetaResult<Vec<MetaEvent>> {
        let mut events = Vec::new();
        for ino in inodes {
            let mut attr = match RedbMetaEngine::get_attr_merged_in_write_txn(txn, *ino) {
                Ok(attr) => attr,
                Err(MetaError::InodeNotFound(_)) => continue,
                Err(err) => return Err(err),
            };
            if attr.kind != FileType::RegularFile {
                continue;
            }
            // A pending restore owns a fresh generation which still needs its
            // normal uploader/finalizer; Ready here would permanently skip it.
            if !pending_restored_inodes.contains(ino) {
                attr.upload_state = UploadState::Ready;
            }
            events.push(MetaEvent::SetAttr { attr });
        }
        Ok(events)
    }

    pub(crate) fn batch_publish_covers_committed_extent(
        batch_events: &[MetaEvent],
        target_ino: Ino,
        committed_size: u64,
    ) -> bool {
        if committed_size == 0 {
            return false;
        }

        let mut ranges = Vec::new();
        for event in batch_events {
            let Some((ino, chunk_slices)) = event.base_slices() else {
                continue;
            };
            if ino != target_ino {
                continue;
            }
            for (chunk_id, slices) in chunk_slices {
                let chunk_start = chunk_start_offset(*chunk_id, DEFAULT_CHUNK_SIZE);
                for slice in slices {
                    let start = chunk_start.saturating_add(u64::from(slice.range.start));
                    let end = chunk_start
                        .saturating_add(u64::from(slice.range.end))
                        .min(committed_size);
                    if start < end {
                        ranges.push((start, end));
                    }
                }
            }
        }

        ranges.sort_unstable_by_key(|(start, end)| (*start, *end));
        let mut covered_until = 0;
        for (start, end) in ranges {
            if start > covered_until {
                return false;
            }
            covered_until = covered_until.max(end);
            if covered_until >= committed_size {
                return true;
            }
        }
        false
    }

    fn batch_publish_payload_covers_committed_extent(
        batch_events: &[MetaEvent],
        target_ino: Ino,
        committed_size: u64,
    ) -> bool {
        Self::batch_publish_payload_covers_range(batch_events, target_ino, 0, committed_size)
    }

    fn batch_publish_payload_covers_range(
        batch_events: &[MetaEvent],
        target_ino: Ino,
        required_start: u64,
        required_end: u64,
    ) -> bool {
        if required_end <= required_start {
            return false;
        }

        let mut ranges = Vec::new();
        for event in batch_events {
            let Some((ino, chunk_slices)) = event.base_slices() else {
                continue;
            };
            if ino != target_ino {
                continue;
            }
            for (chunk_id, slices) in chunk_slices {
                let chunk_start = chunk_start_offset(*chunk_id, DEFAULT_CHUNK_SIZE);
                for slice in slices {
                    if slice.payload.is_none() {
                        continue;
                    }
                    let start = chunk_start.saturating_add(u64::from(slice.range.start));
                    let end = chunk_start
                        .saturating_add(u64::from(slice.range.end))
                        .min(required_end);
                    let start = start.max(required_start);
                    if start < end {
                        ranges.push((start, end));
                    }
                }
            }
        }

        ranges.sort_unstable_by_key(|(start, end)| (*start, *end));
        let mut covered_until = required_start;
        for (start, end) in ranges {
            if start > covered_until {
                return false;
            }
            covered_until = covered_until.max(end);
            if covered_until >= required_end {
                return true;
            }
        }
        false
    }

    fn preserve_published_content_state_for_attr_only_events_in_txn(
        &self,
        txn: &RedbWriteTransaction<'_>,
        batch_events: &[MetaEvent],
    ) -> MetaResult<Vec<MetaEvent>> {
        let published_inodes: HashSet<Ino> = batch_events
            .iter()
            .filter_map(|event| event.base_slices().map(|(ino, _)| ino))
            .collect();
        let graph_event_inodes: HashSet<Ino> = batch_events
            .iter()
            .filter_map(|event| {
                event.base_slices().map(|(ino, _)| ino).or(match event {
                    MetaEvent::SetRegularFileOverlaySlices { ino, .. } => Some(*ino),
                    _ => None,
                })
            })
            .collect();
        if !batch_events.iter().any(|event| {
            matches!(
                event,
                MetaEvent::SetAttr { attr }
                    if attr.kind == FileType::RegularFile
                        && !graph_event_inodes.contains(&attr.ino)
            )
        }) {
            return Ok(batch_events.to_vec());
        }

        batch_events
            .iter()
            .map(|event| {
                let MetaEvent::SetAttr { attr } = event else {
                    return Ok(event.clone());
                };
                if attr.kind != FileType::RegularFile
                    || graph_event_inodes.contains(&attr.ino)
                    || published_inodes.contains(&attr.ino)
                {
                    return Ok(event.clone());
                }
                let Some(base_attr) = RedbMetaEngine::get_base_attr_in_write_txn(txn, attr.ino)?
                else {
                    return Ok(event.clone());
                };
                if base_attr.kind != FileType::RegularFile
                    || base_attr.upload_state != UploadState::Ready
                    || base_attr.content_epoch != base_attr.committed_content_epoch
                    || base_attr.size != base_attr.committed_size
                {
                    return Ok(event.clone());
                }
                if attr.upload_state == UploadState::Ready
                    && (attr.content_epoch > base_attr.content_epoch
                        || attr.committed_size >= base_attr.committed_size)
                {
                    return Ok(event.clone());
                }
                if base_attr.committed_size > 0 {
                    let object_backed =
                        RedbMetaEngine::lookup_regular_file_stored_slices_in_write_txn(
                            txn,
                            base_attr.ino,
                            0,
                            base_attr.committed_size,
                        )?
                        .iter()
                        .any(|span| span.payload.is_some());
                    if !object_backed {
                        return Ok(event.clone());
                    }
                }

                let incoming_is_newer_unpublished = attr.upload_state != UploadState::Ready
                    && attr.content_epoch > base_attr.content_epoch;
                let mut merged = if incoming_is_newer_unpublished {
                    attr.clone()
                } else {
                    base_attr.clone()
                };
                merged.committed_size = base_attr.committed_size;
                merged.committed_content_epoch = base_attr.committed_content_epoch;
                if !incoming_is_newer_unpublished {
                    merged.size = base_attr.size;
                    merged.content_epoch = base_attr.content_epoch;
                    merged.upload_state = base_attr.upload_state;
                }
                Ok(MetaEvent::SetAttr { attr: merged })
            })
            .collect()
    }

    fn protected_base_range_preserve_inodes_in_txn(
        &self,
        txn: &RedbWriteTransaction<'_>,
        batch_events: &[MetaEvent],
        protected_regular_file_inodes: &HashSet<Ino>,
    ) -> MetaResult<HashSet<Ino>> {
        let mut preserve_inodes = protected_regular_file_inodes.clone();
        for event in batch_events {
            let MetaEvent::SetAttr { attr } = event else {
                continue;
            };
            if attr.kind != FileType::RegularFile
                || !preserve_inodes.contains(&attr.ino)
                || attr.upload_state != UploadState::Ready
                || attr.content_epoch != attr.committed_content_epoch
                || attr.size != attr.committed_size
            {
                continue;
            }
            let current = match RedbMetaEngine::get_attr_merged_in_write_txn(txn, attr.ino) {
                Ok(current) => current,
                Err(MetaError::InodeNotFound(_)) => continue,
                Err(err) => return Err(err),
            };
            if current.kind != FileType::RegularFile
                || current.upload_state != UploadState::Ready
                || current.content_epoch != current.committed_content_epoch
                || current.size != current.committed_size
            {
                continue;
            }
            let remote_carries_complete_graph = Self::batch_publish_covers_committed_extent(
                batch_events,
                attr.ino,
                attr.committed_size,
            );
            let remote_payload_covers_complete_graph =
                Self::batch_publish_payload_covers_committed_extent(
                    batch_events,
                    attr.ino,
                    attr.committed_size,
                );
            let has_payload_publish = batch_events.iter().any(|event| {
                event.base_slices().is_some_and(|(ino, chunk_slices)| {
                    ino == attr.ino
                        && chunk_slices
                            .iter()
                            .flat_map(|(_, slices)| slices)
                            .any(|slice| slice.payload.is_some())
                })
            });
            let remote_should_replace_protected_graph = attr.committed_size
                < current.committed_size
                && (!has_payload_publish
                    || (remote_carries_complete_graph && remote_payload_covers_complete_graph))
                || (remote_carries_complete_graph
                    && remote_payload_covers_complete_graph
                    && (attr.committed_size > current.committed_size
                        || attr.content_epoch > current.content_epoch));
            if remote_should_replace_protected_graph
                || (attr.content_epoch == current.content_epoch
                    && (attr.mtime >= current.mtime || remote_carries_complete_graph))
            {
                tracing::debug!(
                    ino = attr.ino,
                    remote_committed_size = attr.committed_size,
                    current_committed_size = current.committed_size,
                    remote_content_epoch = attr.content_epoch,
                    current_content_epoch = current.content_epoch,
                    remote_mtime = attr.mtime,
                    current_mtime = current.mtime,
                    "ready foreign attr replaces protected committed base graph"
                );
                preserve_inodes.remove(&attr.ino);
            }
        }
        Ok(preserve_inodes)
    }

    fn protected_regular_file_attr_merges_in_txn(
        &self,
        txn: &RedbWriteTransaction<'_>,
        batch_events: &[MetaEvent],
        protected_regular_file_inodes: &HashSet<Ino>,
        base_range_preserve_inodes: &HashSet<Ino>,
    ) -> MetaResult<Vec<MetaEvent>> {
        let mut merged = Vec::new();
        let payload_publish_inodes: HashSet<Ino> = batch_events
            .iter()
            .filter_map(|event| {
                event.base_slices().and_then(|(ino, chunk_slices)| {
                    chunk_slices
                        .iter()
                        .flat_map(|(_, slices)| slices)
                        .any(|slice| slice.payload.is_some())
                        .then_some(ino)
                })
            })
            .collect();
        for event in batch_events {
            let MetaEvent::SetAttr { attr } = event else {
                continue;
            };
            if attr.kind != FileType::RegularFile
                || !protected_regular_file_inodes.contains(&attr.ino)
            {
                continue;
            }
            let current = match RedbMetaEngine::get_attr_merged_in_write_txn(txn, attr.ino) {
                Ok(current) => current,
                Err(MetaError::InodeNotFound(_)) => continue,
                Err(err) => return Err(err),
            };
            if current.kind != FileType::RegularFile || current.upload_state != UploadState::Ready {
                continue;
            }
            if current.size == current.committed_size
                && current.content_epoch == current.committed_content_epoch
                && attr.committed_size > current.committed_size
                && attr.mtime < current.mtime
                && attr.ctime < current.ctime
            {
                continue;
            }
            if attr.upload_state == UploadState::Ready
                && attr.content_epoch == attr.committed_content_epoch
                && attr.size == attr.committed_size
                && payload_publish_inodes.contains(&attr.ino)
                && !Self::batch_publish_covers_committed_extent(
                    batch_events,
                    attr.ino,
                    attr.committed_size,
                )
                && current.content_epoch == current.committed_content_epoch
                && current.content_epoch == attr.content_epoch
            {
                continue;
            }
            if attr.upload_state == UploadState::Ready
                && attr.content_epoch == attr.committed_content_epoch
                && attr.size == attr.committed_size
                && attr.committed_size < current.committed_size
                && (!base_range_preserve_inodes.contains(&attr.ino)
                    || Self::batch_publish_covers_committed_extent(
                        batch_events,
                        attr.ino,
                        attr.committed_size,
                    ))
            {
                merged.push(MetaEvent::SetAttr { attr: attr.clone() });
                continue;
            }
            let ready_complete_publish = attr.upload_state == UploadState::Ready
                && attr.content_epoch == attr.committed_content_epoch
                && attr.size == attr.committed_size
                && Self::batch_publish_covers_committed_extent(
                    batch_events,
                    attr.ino,
                    attr.committed_size,
                );
            if ready_complete_publish {
                if base_range_preserve_inodes.contains(&attr.ino) {
                    merged.push(MetaEvent::SetAttr { attr: attr.clone() });
                }
                continue;
            }
            if attr.content_epoch > current.content_epoch
                && !payload_publish_inodes.contains(&attr.ino)
            {
                continue;
            }
            let mut merged_attr = attr.clone();
            merged_attr.size = merged_attr.size.max(current.size);
            merged_attr.committed_size = merged_attr.committed_size.max(current.committed_size);
            merged_attr.content_epoch = merged_attr.content_epoch.max(current.content_epoch);
            merged_attr.committed_content_epoch = merged_attr
                .committed_content_epoch
                .max(current.committed_content_epoch);
            merged_attr.mtime = merged_attr.mtime.max(current.mtime);
            merged_attr.ctime = merged_attr.ctime.max(current.ctime);
            merged.push(MetaEvent::SetAttr { attr: merged_attr });
        }
        Ok(merged)
    }

    pub(crate) fn decode_replayed_batch(
        rows: &[ReplayedEventRow],
        start_idx: usize,
        client_id: &str,
    ) -> MetaResult<(i64, usize, Vec<MetaEvent>, bool)> {
        let batch_version = rows[start_idx].batch_version;
        let batch_client = Some(rows[start_idx].client_id.as_str());
        let is_self_batch = batch_client == Some(client_id);
        let mut idx = start_idx;
        let mut batch_events = Vec::new();

        while idx < rows.len() {
            let row = &rows[idx];
            if row.batch_version != batch_version {
                break;
            }
            validate_event_batch_client(batch_client, Some(row.client_id.as_str()))?;
            let event =
                decode_event_with_type(&row.event_type, &row.event_payload).map_err(|error| {
                    match error {
                        MetaError::Serialization(_) => MetaError::Serialization(format!(
                            "event_log payload decode failed (seq_id={}, batch_version={}, event_type={}): {error}",
                            row.seq_id, row.batch_version, row.event_type
                        )),
                        other => other,
                    }
                })?;
            batch_events.push(event);
            idx += 1;
        }

        Ok((batch_version, idx, batch_events, is_self_batch))
    }

    #[cfg(test)]
    pub(crate) fn apply_foreign_batch(
        &self,
        batch_events: &[MetaEvent],
        overlay: &OverlayConflictSets,
        base_protected_regular_file_inodes: &HashSet<Ino>,
    ) -> MetaResult<RemoteApplyBatchOutcome> {
        let txn = self.local.begin_write_txn()?;
        let pre_scratch = match self.local.capture_pre_mutation_scratch_context_in_txn(&txn) {
            Ok(pre) => pre,
            Err(error) => {
                let _ = txn.abort();
                return Err(error);
            }
        };
        let result = self.apply_foreign_batch_in_txn(
            &txn,
            batch_events,
            overlay,
            base_protected_regular_file_inodes,
            false,
        );
        match result {
            Ok(mut outcome) => {
                let scratch_outcome = self
                    .local
                    .reconcile_scratch_after_tracked_mutations_in_txn(&txn, &pre_scratch)?;
                outcome.changed |= scratch_outcome.changed;
                txn.commit()
                    .map_err(|error| MetaError::Storage(error.to_string()))?;
                self.local.finish_scratch_reconciliation(scratch_outcome)?;
                Ok(outcome)
            }
            Err(error) => {
                let _ = txn.abort();
                Err(error)
            }
        }
    }

    fn apply_foreign_batch_in_txn(
        &self,
        txn: &RedbWriteTransaction<'_>,
        batch_events: &[MetaEvent],
        overlay: &OverlayConflictSets,
        base_protected_regular_file_inodes: &HashSet<Ino>,
        replays_own_history: bool,
    ) -> MetaResult<RemoteApplyBatchOutcome> {
        let batch_events =
            self.preserve_published_content_state_for_attr_only_events_in_txn(txn, batch_events)?;
        let mut batch_events = batch_events;
        let stale_older_ready_inodes =
            self.stale_older_ready_regular_file_inodes_in_txn(txn, &batch_events)?;
        batch_events.retain(|event| {
            !Self::event_belongs_to_stale_older_ready_inode(event, &stale_older_ready_inodes)
        });
        let stale_older_updating_inodes =
            self.stale_older_updating_regular_file_inodes_in_txn(txn, &batch_events)?;
        batch_events.retain(|event| {
            !matches!(
                event,
                MetaEvent::SetAttr { attr }
                    if stale_older_updating_inodes.contains(&attr.ino)
            )
        });
        if batch_events.is_empty() {
            return Ok(RemoteApplyBatchOutcome {
                changed: false,
                protected_overlay: OverlayConflictSets::default(),
            });
        }
        let current_regular_file_conflicts =
            self.current_regular_file_overlay_conflicts_for_batch_in_txn(txn, &batch_events)?;
        let overlay = Self::merge_overlay_conflicts(overlay, &current_regular_file_conflicts);
        let mut protected_regular_file_inodes = base_protected_regular_file_inodes.clone();
        protected_regular_file_inodes
            .extend(current_regular_file_conflicts.block_inodes.iter().copied());
        let removed_inodes = self.removed_inodes_for_batch_in_txn(txn, &batch_events);
        let mut removed_inodes_with_local_regular_file_state = HashSet::new();
        for ino in &removed_inodes {
            if self.removed_inode_has_local_regular_file_state_to_preserve_in_txn(txn, *ino)? {
                removed_inodes_with_local_regular_file_state.insert(*ino);
            }
        }
        let pending_restored_inodes = if removed_inodes.is_empty() {
            HashSet::new()
        } else {
            RedbMetaEngine::pending_restored_inodes_in_txn(txn, &overlay.dentry_keys)?
        };
        removed_inodes_with_local_regular_file_state.extend(
            pending_restored_inodes
                .iter()
                .copied()
                .filter(|ino| removed_inodes.contains(ino)),
        );
        // A publication carries the sender's whole graph, and own history replays onto a rebuilt
        // base in PostgreSQL order, so it replaces base instead of merging as a partial update.
        let mut partial_publish_indices = if replays_own_history {
            HashSet::new()
        } else {
            Self::partial_regular_file_publish_indices(&batch_events)
        };
        let mut partial_publish_inodes = HashSet::new();
        let mut publish_index = 0;
        for event in &batch_events {
            if let MetaEvent::PublishRegularFileBaseSlices { ino, .. } = event {
                if partial_publish_indices.contains(&publish_index) {
                    partial_publish_inodes.insert(*ino);
                }
                publish_index += 1;
            }
        }
        let mut base_range_preserve_inodes = self.protected_base_range_preserve_inodes_in_txn(
            txn,
            &batch_events,
            &protected_regular_file_inodes,
        )?;
        if replays_own_history {
            base_range_preserve_inodes.clear();
            partial_publish_indices.clear();
            partial_publish_inodes.clear();
        }
        let mut stale_partial_ready_attr_inodes = HashSet::new();
        for event in &batch_events {
            let MetaEvent::SetAttr { attr } = event else {
                continue;
            };
            if !partial_publish_inodes.contains(&attr.ino)
                || attr.kind != FileType::RegularFile
                || attr.upload_state != UploadState::Ready
                || attr.content_epoch != attr.committed_content_epoch
                || attr.size != attr.committed_size
            {
                continue;
            }
            let current = match RedbMetaEngine::get_attr_merged_in_write_txn(txn, attr.ino) {
                Ok(current) => current,
                Err(MetaError::InodeNotFound(_)) => continue,
                Err(err) => return Err(err),
            };
            if current.upload_state == UploadState::Ready
                && current.content_epoch == current.committed_content_epoch
                && current.content_epoch == attr.content_epoch
                && !(attr.committed_size > current.committed_size
                    && Self::batch_publish_payload_covers_range(
                        &batch_events,
                        attr.ino,
                        current.committed_size,
                        attr.committed_size,
                    ))
            {
                stale_partial_ready_attr_inodes.insert(attr.ino);
            }
        }
        let protected_attr_merges = self.protected_regular_file_attr_merges_in_txn(
            txn,
            &batch_events,
            &protected_regular_file_inodes,
            &base_range_preserve_inodes,
        )?;
        RedbMetaEngine::apply_replica_events_to_base_in_txn(
            txn,
            batch_events.iter().filter(|event| {
                !matches!(
                    event,
                    MetaEvent::SetAttr { attr }
                        if stale_partial_ready_attr_inodes.contains(&attr.ino)
                )
            }),
            &base_range_preserve_inodes,
            &partial_publish_indices,
        )?;
        // Base must see the complete rename. Only prune the embedded serving writes,
        // leaving both names and the parent timestamp/link reconciliation intact.
        for event in &mut batch_events {
            if let MetaEvent::RenameEntry {
                displaced_set_attr,
                displaced_remove_attr_ino,
                moved_dir_attr,
                ..
            } = event
            {
                // An open handle pins the inode, but does not own clean attributes.
                for attr in [displaced_set_attr.as_mut(), moved_dir_attr.as_mut()] {
                    if attr.as_ref().is_some_and(|attr| {
                        Self::set_attr_conflicts_with_overlay(attr.ino, &overlay)
                    }) {
                        *attr = None;
                    }
                }
                if displaced_remove_attr_ino.is_some_and(|ino| {
                    Self::serving_event_conflicts_with_overlay(
                        &MetaEvent::RemoveAttr { ino },
                        &overlay,
                        &removed_inodes,
                        &removed_inodes_with_local_regular_file_state,
                    )
                }) {
                    *displaced_remove_attr_ino = None;
                }
            }
        }
        let serving_events = batch_events
            .iter()
            .filter(|event| {
                if let MetaEvent::SetAttr { attr } = event
                    && stale_partial_ready_attr_inodes.contains(&attr.ino)
                {
                    return false;
                }
                if let MetaEvent::SetAttr { attr } = event
                    && attr.kind == FileType::RegularFile
                    && protected_regular_file_inodes.contains(&attr.ino)
                    && !base_range_preserve_inodes.contains(&attr.ino)
                    && attr.upload_state == UploadState::Ready
                    && attr.content_epoch == attr.committed_content_epoch
                    && attr.size == attr.committed_size
                    && Self::batch_publish_covers_committed_extent(
                        &batch_events,
                        attr.ino,
                        attr.committed_size,
                    )
                {
                    return true;
                }
                event
                    .base_slices()
                    .is_some_and(|(ino, _)| protected_regular_file_inodes.contains(&ino))
                    || !Self::serving_event_conflicts_with_overlay(
                        event,
                        &overlay,
                        &removed_inodes,
                        &removed_inodes_with_local_regular_file_state,
                    )
            })
            .collect::<Vec<_>>();
        let applied_serving_state = !serving_events.is_empty();
        RedbMetaEngine::apply_replica_serving_state_in_txn(txn, &serving_events, false)?;
        if !protected_attr_merges.is_empty() {
            RedbMetaEngine::apply_replica_serving_state_in_txn(txn, &protected_attr_merges, false)?;
        }
        let grandfathered_attrs = self.grandfather_removed_local_regular_file_attrs_in_txn(
            txn,
            &removed_inodes_with_local_regular_file_state,
            &pending_restored_inodes,
        )?;
        if !grandfathered_attrs.is_empty() {
            RedbMetaEngine::apply_replica_serving_state_in_txn(txn, &grandfathered_attrs, false)?;
        }
        let mut aux_events = batch_events
            .iter()
            .filter(|event| {
                if matches!(event, MetaEvent::RemoveRegularFileGraph { ino }
                    if pending_restored_inodes.contains(ino))
                {
                    return false;
                }
                if !Self::event_has_aux_apply_effect(event) {
                    return false;
                }
                if event.base_slices().is_some_and(|(ino, _)| {
                    protected_regular_file_inodes.contains(&ino)
                        || partial_publish_inodes.contains(&ino)
                }) {
                    return false;
                }
                !Self::aux_event_conflicts_with_overlay(
                    event,
                    &overlay,
                    &removed_inodes,
                    &removed_inodes_with_local_regular_file_state,
                )
            })
            .peekable();
        let has_aux_events = aux_events.peek().is_some();
        RedbMetaEngine::apply_replica_aux_state_in_txn(txn, aux_events)?;
        Ok(RemoteApplyBatchOutcome {
            changed: applied_serving_state
                || !protected_attr_merges.is_empty()
                || has_aux_events
                || !grandfathered_attrs.is_empty(),
            protected_overlay: current_regular_file_conflicts,
        })
    }

    fn stale_older_ready_regular_file_inodes_in_txn(
        &self,
        txn: &RedbWriteTransaction<'_>,
        batch_events: &[MetaEvent],
    ) -> MetaResult<HashSet<Ino>> {
        let mut stale = HashSet::new();
        for event in batch_events {
            let MetaEvent::SetAttr { attr } = event else {
                continue;
            };
            if attr.kind != FileType::RegularFile
                || attr.upload_state != UploadState::Ready
                || attr.size != attr.committed_size
                || attr.content_epoch != attr.committed_content_epoch
            {
                continue;
            }
            let current = match RedbMetaEngine::get_attr_merged_in_write_txn(txn, attr.ino) {
                Ok(current) => current,
                Err(MetaError::InodeNotFound(_)) => continue,
                Err(err) => return Err(err),
            };
            if current.kind == FileType::RegularFile
                && current.upload_state == UploadState::Ready
                && current.size == current.committed_size
                && current.content_epoch == current.committed_content_epoch
                // Equal epochs from concurrent writers are ordered by PG, not timestamps.
                && attr.content_epoch < current.content_epoch
                && attr.committed_size > current.committed_size
                && attr.mtime < current.mtime
                && attr.ctime < current.ctime
                // The writer applies its own publication over replayed state, so peers must too.
                && !Self::committed_state_reached_base_in_txn(txn, &current)?
            {
                stale.insert(attr.ino);
            }
        }
        Ok(stale)
    }

    fn event_belongs_to_stale_older_ready_inode(
        event: &MetaEvent,
        stale_inodes: &HashSet<Ino>,
    ) -> bool {
        let ino = match event {
            MetaEvent::SetAttr { attr } => Some(attr.ino),
            MetaEvent::RemoveAttr { ino }
            | MetaEvent::SetRegularFileOverlaySlices { ino, .. }
            | MetaEvent::PublishRegularFileBaseSlices { ino, .. }
            | MetaEvent::ReplaceRegularFileBaseSlices { ino, .. }
            | MetaEvent::RemoveRegularFileGraph { ino } => Some(*ino),
            _ => None,
        };
        ino.is_some_and(|ino| stale_inodes.contains(&ino))
    }

    fn stale_older_updating_regular_file_inodes_in_txn(
        &self,
        txn: &RedbWriteTransaction<'_>,
        batch_events: &[MetaEvent],
    ) -> MetaResult<HashSet<Ino>> {
        let mut stale = HashSet::new();
        for event in batch_events {
            let MetaEvent::SetAttr { attr } = event else {
                continue;
            };
            if attr.kind != FileType::RegularFile || attr.upload_state == UploadState::Ready {
                continue;
            }
            let current = match RedbMetaEngine::get_attr_merged_in_write_txn(txn, attr.ino) {
                Ok(current) => current,
                Err(MetaError::InodeNotFound(_)) => continue,
                Err(err) => return Err(err),
            };
            if current.kind == FileType::RegularFile
                && current.upload_state == UploadState::Ready
                && current.size == current.committed_size
                && current.content_epoch == current.committed_content_epoch
                && attr.mtime < current.mtime
                && attr.ctime < current.ctime
                && attr.committed_size > current.committed_size
            {
                stale.insert(attr.ino);
            }
        }
        Ok(stale)
    }

    #[cfg(test)]
    pub(crate) fn apply_visible_self_batch(&self, batch_events: &[MetaEvent]) -> MetaResult<bool> {
        let txn = self.local.begin_write_txn()?;
        let result = self.apply_visible_self_batch_in_txn(
            &txn,
            batch_events,
            &HashSet::new(),
            &mut HashSet::new(),
        );
        match result {
            Ok(changed) => {
                txn.commit()
                    .map_err(|error| MetaError::Storage(error.to_string()))?;
                Ok(changed)
            }
            Err(error) => {
                let _ = txn.abort();
                Err(error)
            }
        }
    }

    fn apply_visible_self_batch_in_txn(
        &self,
        txn: &RedbWriteTransaction<'_>,
        batch_events: &[MetaEvent],
        superseded_publish_inodes: &HashSet<Ino>,
        reconcile_inodes: &mut HashSet<Ino>,
    ) -> MetaResult<bool> {
        if batch_events.is_empty() {
            return Ok(false);
        }

        let batch_events =
            self.preserve_published_content_state_for_attr_only_events_in_txn(txn, batch_events)?;
        let stale_self_updating_inodes =
            self.stale_self_updating_regular_file_inodes_in_txn(txn, &batch_events)?;
        let batch_events = batch_events
            .into_iter()
            .filter(|event| {
                !matches!(
                    event,
                    MetaEvent::SetAttr { attr }
                        if attr.upload_state != UploadState::Ready
                            && stale_self_updating_inodes.contains(&attr.ino)
                )
            })
            .collect::<Vec<_>>();
        let stale_self_publish_inodes = Self::stale_self_publish_inodes_in_txn(txn, &batch_events)?;
        let batch_events = batch_events
            .into_iter()
            .filter(|event| {
                let ino = if let Some((ino, _)) = event.base_slices() {
                    ino
                } else if let MetaEvent::SetAttr { attr } = event {
                    attr.ino
                } else {
                    return true;
                };
                !stale_self_publish_inodes.contains(&ino)
                    && !superseded_publish_inodes.contains(&ino)
            })
            .collect::<Vec<_>>();
        // Local publication does not write base attrs, so they stay behind serving until
        // the later publication replays; a later batch in this page re-adds its inodes.
        reconcile_inodes.retain(|ino| {
            !stale_self_publish_inodes.contains(ino) && !superseded_publish_inodes.contains(ino)
        });
        let partial_publish_indices = Self::partial_regular_file_publish_indices(&batch_events);
        let mut partial_publish_inodes = HashSet::new();
        let mut publish_index = 0;
        for event in &batch_events {
            if let MetaEvent::PublishRegularFileBaseSlices { ino, .. } = event {
                if partial_publish_indices.contains(&publish_index) {
                    partial_publish_inodes.insert(*ino);
                }
                publish_index += 1;
            }
        }
        // These events already changed the local serving view and reached the
        // mounted kernel through this client's own callbacks. Mirroring them into
        // base tables must not re-announce them: the echo would purge unchanged OS
        // cache data and, for writers or removed inodes, fail adapter admission and
        // degrade cache coherence. Serving reconciliation below keeps its intents.
        let empty_protected = HashSet::new();
        txn.without_invalidations(|| {
            RedbMetaEngine::apply_own_events_to_base_in_txn(
                txn,
                &batch_events,
                &empty_protected,
                &partial_publish_indices,
            )
        })?;
        let mut local_removals = crate::redb_engine::ReplayLocalJournal::default();
        let mut changed = RedbMetaEngine::reconcile_own_serving_renames_from_base_in_txn(
            txn,
            &batch_events,
            &mut local_removals,
        )?;
        let mut aux_events = batch_events
            .iter()
            .filter(|event| {
                Self::event_has_aux_apply_effect(event)
                    && !event
                        .base_slices()
                        .is_some_and(|(ino, _)| partial_publish_inodes.contains(&ino))
            })
            .peekable();
        if aux_events.peek().is_some() {
            txn.without_invalidations(|| {
                RedbMetaEngine::apply_replica_aux_state_in_txn(txn, aux_events)
            })?;
            changed = true;
        }

        Ok(changed)
    }

    /// Replay installs PostgreSQL state in base attrs and local publication does not, so
    /// a matching base means every client has this state and PostgreSQL order decides.
    fn committed_state_reached_base_in_txn(
        txn: &RedbWriteTransaction<'_>,
        current: &InodeAttr,
    ) -> MetaResult<bool> {
        Ok(
            RedbMetaEngine::get_base_attr_in_write_txn(txn, current.ino)?.is_some_and(|base| {
                (base.committed_content_epoch, base.committed_size)
                    == (current.committed_content_epoch, current.committed_size)
            }),
        )
    }

    /// Local publication writes the base graph before PostgreSQL echoes it, so
    /// a batch older than the unreplayed local committed state would rewind that graph.
    fn stale_self_publish_inodes_in_txn(
        txn: &RedbWriteTransaction<'_>,
        batch_events: &[MetaEvent],
    ) -> MetaResult<HashSet<Ino>> {
        let mut batch_epochs = HashMap::new();
        for event in batch_events {
            if let MetaEvent::SetAttr { attr } = event
                && attr.kind == FileType::RegularFile
                && attr.upload_state == UploadState::Ready
            {
                let epoch = batch_epochs.entry(attr.ino).or_insert((0, 0));
                *epoch = (attr.committed_content_epoch, attr.committed_size).max(*epoch);
            }
        }
        let mut stale = HashSet::new();
        for (ino, batch_epoch) in batch_epochs {
            match RedbMetaEngine::get_attr_merged_in_write_txn(txn, ino) {
                Ok(current)
                    if (current.committed_content_epoch, current.committed_size) > batch_epoch
                        && !Self::committed_state_reached_base_in_txn(txn, &current)? =>
                {
                    stale.insert(ino);
                }
                Ok(_) | Err(MetaError::InodeNotFound(_)) => {}
                Err(err) => return Err(err),
            }
        }
        Ok(stale)
    }

    fn stale_self_updating_regular_file_inodes_in_txn(
        &self,
        txn: &RedbWriteTransaction<'_>,
        batch_events: &[MetaEvent],
    ) -> MetaResult<HashSet<Ino>> {
        let mut stale = HashSet::new();
        for event in batch_events {
            let MetaEvent::SetAttr { attr } = event else {
                continue;
            };
            if attr.kind != FileType::RegularFile || attr.upload_state == UploadState::Ready {
                continue;
            }
            let current = match RedbMetaEngine::get_attr_merged_in_write_txn(txn, attr.ino) {
                Ok(current) => current,
                Err(MetaError::InodeNotFound(_)) => continue,
                Err(err) => return Err(err),
            };
            if current.kind == FileType::RegularFile
                && current.upload_state == UploadState::Ready
                && current.size == current.committed_size
                && current.content_epoch == current.committed_content_epoch
                && ((attr.mtime < current.mtime
                    && attr.ctime < current.ctime
                    && attr.committed_size > current.committed_size)
                    || (attr.committed_size >= current.committed_size
                        && attr.content_epoch == current.content_epoch
                        && attr.committed_content_epoch < current.committed_content_epoch))
            {
                stale.insert(attr.ino);
            }
        }
        Ok(stale)
    }

    pub(crate) fn overlay_conflicts_for_local_range(
        local: &RedbMetaEngine,
        start: u64,
        end: u64,
        excluded_ranges: &[LocalEventRange],
        execution: Option<&RemoteReplayExecution<'_>>,
    ) -> MetaResult<OverlayConflictSets> {
        if end <= start {
            return Ok(OverlayConflictSets::default());
        }

        let events = local.read_events_range_with_check(start, end, || {
            execution.map_or(Ok(()), RemoteReplayExecution::check)
        })?;
        Self::overlay_conflicts_for_local_events(&events, start, excluded_ranges, execution)
    }

    #[cfg(test)]
    pub(crate) fn acknowledge_local_prefix_from_self_batch(
        &self,
        batch_events: &[MetaEvent],
        flushed_event_seq: u64,
        next_event_seq: u64,
    ) -> MetaResult<Option<u64>> {
        if batch_events.is_empty() {
            return Ok(None);
        }

        let start = flushed_event_seq;
        let end = next_event_seq;
        if end <= start {
            return Ok(None);
        }

        let local_events = self.local.read_events_range(start, end)?;
        Ok(
            Self::matching_local_prefix(&local_events, batch_events, None)?
                .map(|consumed| start.max(1).saturating_add(consumed as u64)),
        )
    }

    /// After a self batch is acknowledged, base already reflects its xattr removals, so
    /// their tombstones only matter while an unacknowledged local event (published or not)
    /// could still repopulate the key.
    fn retire_acknowledged_xattr_tombstones_in_txn(
        txn: &RedbWriteTransaction<'_>,
        batch_events: &[MetaEvent],
        pending_start: u64,
        pending_events: &[MetaEvent],
        execution: Option<&RemoteReplayExecution<'_>>,
    ) -> MetaResult<()> {
        let mut keys = Vec::new();
        let mut inodes = Vec::new();
        for event in batch_events {
            match event {
                MetaEvent::RemoveXattr { ino, name } => keys.push(encode_xattr_key(*ino, name)),
                MetaEvent::RemoveAttr { ino } => inodes.push(*ino),
                _ => {}
            }
        }
        if keys.is_empty() && inodes.is_empty() {
            return Ok(());
        }
        // No exclusions: published-but-unreplayed events can still reach base.
        let pending = Self::overlay_conflicts_for_local_events(
            pending_events,
            pending_start,
            &[],
            execution,
        )?;
        keys.retain(|key| !pending.xattr_keys.contains(key));
        inodes.retain(|ino| !pending.xattr_inodes.contains(ino));
        RedbMetaEngine::retire_xattr_tombstones_in_txn(txn, &keys, &inodes)
    }

    /// Match the local prefix before replay changes its graph, reusing the journal scan
    /// to identify later local publications that still own the current base.
    fn prepare_self_batch_in_txn(
        &self,
        txn: &RedbWriteTransaction<'_>,
        input: &SelfBatchPrepareInput<'_>,
        execution: Option<&RemoteReplayExecution<'_>>,
    ) -> MetaResult<(Option<u64>, HashSet<Ino>)> {
        let SelfBatchPrepareInput {
            batch_version,
            batch_events,
            pending_self_batches,
            local_events,
            flushed_event_seq,
            next_event_seq,
        } = *input;
        if batch_events.is_empty() || next_event_seq <= flushed_event_seq {
            return Ok((None, HashSet::new()));
        }
        let start = flushed_event_seq.max(1);
        // After a restart the in-memory retirement is gone; only base proves a loss.
        let lost = super::batching::lost_terminal_records_in_txn(txn, local_events)?;
        let consumed = if pending_self_batches.is_empty() {
            Self::matching_local_prefix_omitting(local_events, batch_events, &lost, execution)?
        } else {
            let mut matched = None;
            for skip in 0..=pending_self_batches.len() {
                if let Some(execution) = execution {
                    execution.check()?;
                }
                if skip == pending_self_batches.len() {
                    matched = Self::matching_local_prefix_omitting(
                        local_events,
                        batch_events,
                        &lost,
                        execution,
                    )?;
                } else {
                    let tail_len: usize = pending_self_batches[skip..]
                        .iter()
                        .map(Vec::len)
                        .sum::<usize>()
                        .saturating_add(batch_events.len());
                    if local_events.len() < tail_len {
                        continue;
                    }
                    let mut combined = Vec::with_capacity(tail_len);
                    for prefix_batch in &pending_self_batches[skip..] {
                        combined.extend(prefix_batch.iter().cloned());
                    }
                    combined.extend(batch_events.iter().cloned());
                    matched = Self::matching_local_prefix_omitting(
                        local_events,
                        &combined,
                        &lost,
                        execution,
                    )?;
                }
                if matched.is_some() {
                    break;
                }
            }
            matched
        };
        let acknowledged = consumed.map(|consumed| start.saturating_add(consumed as u64));
        let boundary = acknowledged.or_else(|| {
            self.published_prefixes
                .iter()
                .find(|(version, _)| *version == batch_version)
                .and_then(|(_, ranges)| ranges.iter().map(|range| range.end).max())
        });
        let incoming: HashMap<_, _> = batch_events
            .iter()
            .filter_map(|event| event.base_slices())
            .collect();
        if incoming.is_empty() {
            return Ok((acknowledged, HashSet::new()));
        }
        let mut latest = HashMap::new();
        for (index, event) in local_events.iter().enumerate() {
            if let Some(execution) = execution {
                execution.check()?;
            }
            if boundary.is_none_or(|boundary| start.saturating_add(index as u64) >= boundary)
                && let Some((ino, chunk_slices)) = event.base_slices()
                && incoming.contains_key(&ino)
            {
                latest.insert(ino, chunk_slices);
            }
        }
        let mut superseded = HashSet::new();
        for (ino, latest_graph) in latest {
            let current = RedbMetaEngine::regular_file_chunk_rows_for_inode_in_write_txn(
                txn,
                REGULAR_FILE_BASE_TABLE,
                ino,
            )?;
            // With no boundary the latest journal publication may be this batch itself.
            if current.as_slice() == latest_graph
                && (boundary.is_some() || incoming.get(&ino) != Some(&latest_graph))
            {
                superseded.insert(ino);
            }
        }
        Ok((acknowledged, superseded))
    }

    pub(crate) fn matching_local_prefix(
        local_events: &[MetaEvent],
        batch_events: &[MetaEvent],
        execution: Option<&RemoteReplayExecution<'_>>,
    ) -> MetaResult<Option<usize>> {
        Self::matching_local_prefix_omitting(
            local_events,
            batch_events,
            &BTreeSet::new(),
            execution,
        )
    }

    /// `lost` holds local indices proven to have lost their shared outcome
    /// (see `retained::lost_terminal_records_in_txn`). No successful self batch
    /// can carry them, so they are never visible and never compared.
    pub(crate) fn matching_local_prefix_omitting(
        local_events: &[MetaEvent],
        batch_events: &[MetaEvent],
        lost: &BTreeSet<usize>,
        execution: Option<&RemoteReplayExecution<'_>>,
    ) -> MetaResult<Option<usize>> {
        if batch_events.is_empty() || local_events.len() < batch_events.len() {
            return Ok(None);
        }
        let mut states = HashMap::new();
        let mut hidden = HashSet::new();
        let mut dependencies: HashMap<Ino, Vec<usize>> = HashMap::new();
        let mut visible = BTreeSet::new();
        for (index, event) in local_events.iter().enumerate() {
            if let Some(execution) = execution {
                execution.check()?;
            }
            let dependent_ino = match event {
                MetaEvent::SetAttr { attr } => Some(attr.ino),
                MetaEvent::RemoveAttr { ino } => Some(*ino),
                MetaEvent::AddEntry { entry, .. } if entry.kind == FileType::RegularFile => {
                    Some(entry.ino)
                }
                MetaEvent::RenameEntry { entry, .. } if entry.kind == FileType::RegularFile => {
                    Some(entry.ino)
                }
                _ => None,
            };
            if let Some(ino) = dependent_ino {
                dependencies.entry(ino).or_default().push(index);
            }
            let parent_index = match (index.checked_sub(1), event) {
                (Some(previous), MetaEvent::AddEntry { parent, entry, .. })
                    if entry.kind == FileType::RegularFile =>
                {
                    let updates_parent = matches!(
                        &local_events[previous],
                        MetaEvent::SetAttr { attr } if attr.ino == *parent
                    );
                    if updates_parent {
                        dependencies.entry(entry.ino).or_default().push(previous);
                        Some(previous)
                    } else {
                        None
                    }
                }
                // A rename's draft status comes from the SetAttr that follows it.
                (Some(previous), MetaEvent::SetAttr { attr })
                    if matches!(
                        &local_events[previous],
                        MetaEvent::RenameEntry { entry, .. } if entry.ino == attr.ino
                    ) =>
                {
                    Some(previous)
                }
                _ => None,
            };
            let changed_ino = Self::observe_local_projection_event(&mut states, &mut hidden, event);
            let prefix = &local_events[..=index];
            // A lost record is never a dependent, so skipping it here is enough.
            let mut changed = !lost.contains(&index)
                && Self::update_prefix_event_visibility(prefix, index, &hidden, &mut visible);
            if let Some(previous) = parent_index {
                changed |=
                    Self::update_prefix_event_visibility(prefix, previous, &hidden, &mut visible);
            }
            // Each monotonic context fact arrives once, so an inode's hidden
            // state flips at most four times; old prefixes are never reprojected.
            if let Some(indices) = changed_ino.and_then(|ino| dependencies.get(&ino)) {
                for &dependent in indices {
                    // The current event was already checked above.
                    if dependent == index {
                        continue;
                    }
                    if let Some(execution) = execution {
                        execution.check()?;
                    }
                    changed |= Self::update_prefix_event_visibility(
                        prefix,
                        dependent,
                        &hidden,
                        &mut visible,
                    );
                }
            }
            if !changed || visible.len() != batch_events.len() {
                continue;
            }
            // ponytail: exact comparisons are bounded by the producer's response
            // byte cap; use a sequence index if that cap stops being practical.
            let mut matches = true;
            for (&source_index, remote_event) in visible.iter().zip(batch_events) {
                if let Some(execution) = execution {
                    execution.check()?;
                }
                #[cfg(test)]
                LOCAL_PROJECTION_WORK.with(|work| work.set(work.get() + 1));
                if !Self::project_remote_event(&local_events[source_index])
                    .as_deref()
                    .is_some_and(|projected| {
                        Self::events_match_for_self_ack(projected, remote_event)
                    })
                {
                    matches = false;
                    break;
                }
            }
            if matches {
                return Ok(Some(index + 1));
            }
        }
        Ok(None)
    }

    fn events_match_for_self_ack(local_event: &MetaEvent, remote_event: &MetaEvent) -> bool {
        if local_event == remote_event {
            return true;
        }
        matches!(
            (local_event.base_slices(), remote_event.base_slices()),
            (Some(local), Some(remote)) if local == remote
        )
    }

    fn update_prefix_event_visibility(
        events: &[MetaEvent],
        index: usize,
        hidden: &HashSet<Ino>,
        visible: &mut BTreeSet<usize>,
    ) -> bool {
        if !Self::remote_event_is_projectable(&events[index]) {
            return false;
        }
        #[cfg(test)]
        LOCAL_PROJECTION_TREE_WORK.with(|work| work.set(work.get() + 1));
        if Self::local_event_is_contextually_visible(events, index, hidden) {
            visible.insert(index)
        } else {
            visible.remove(&index)
        }
    }

    pub(crate) fn effective_replay_overlay(
        overlay: &OverlayConflictSets,
        recent_flush: Option<&RecentFlush>,
        batch_version: i64,
    ) -> OverlayConflictSets {
        if let Some(recent_flush) = recent_flush
            && batch_version < recent_flush.batch_version
        {
            return Self::merge_overlay_conflicts(overlay, &recent_flush.overlay);
        }
        overlay.clone()
    }

    pub(crate) fn protected_base_inodes_for_replay(
        recent_flush: Option<&RecentFlush>,
    ) -> Option<&HashSet<Ino>> {
        recent_flush.map(|recent_flush| &recent_flush.overlay.block_inodes)
    }

    pub(crate) fn reconcile_regular_file_serving_from_base_with_overlay(
        &self,
        inodes: &HashSet<Ino>,
        overlay: &OverlayConflictSets,
    ) -> MetaResult<bool> {
        if inodes.is_empty() {
            return Ok(false);
        }
        // Snapshot import protects all open inodes, including those with a base row.
        let candidates = inodes
            .difference(&overlay.remove_attr_inodes)
            .copied()
            .collect();
        let txn = self.local.begin_write_txn()?;
        let pre_scratch = self
            .local
            .capture_pre_mutation_scratch_context_in_txn(&txn)?;
        let changed = self.reconcile_regular_file_serving_from_base_with_overlay_in_txn(
            &txn,
            &candidates,
            overlay,
        )?;
        let scratch = self
            .local
            .reconcile_scratch_after_tracked_mutations_in_txn(&txn, &pre_scratch)?;
        txn.commit()?;
        self.local.finish_scratch_reconciliation(scratch)?;
        Ok(changed || scratch.changed)
    }

    fn reconcile_regular_file_serving_from_base_with_overlay_in_txn(
        &self,
        txn: &RedbWriteTransaction<'_>,
        inodes: &HashSet<Ino>,
        overlay: &OverlayConflictSets,
    ) -> MetaResult<bool> {
        if inodes.is_empty() {
            return Ok(false);
        }
        #[cfg(test)]
        RedbMetaEngine::record_regular_file_serving_reconcile_call_for_test();
        let mut ready_inodes = HashSet::new();
        for ino in inodes {
            if Self::set_attr_conflicts_with_overlay(*ino, overlay) {
                continue;
            }
            // A missing base row would remove the serving mirror. An open handle
            // pins that mirror, but must still see acknowledged link-count updates.
            if overlay.remove_attr_inodes.contains(ino)
                && RedbMetaEngine::get_base_attr_in_write_txn(txn, *ino)?.is_none()
            {
                continue;
            }
            if self.local_regular_file_state_needs_foreign_protection_in_txn(txn, *ino)? {
                continue;
            }
            ready_inodes.insert(*ino);
        }
        RedbMetaEngine::reconcile_regular_file_serving_from_base_with_protected_dentries_in_txn(
            txn,
            &ready_inodes,
            &overlay.dentry_keys,
        )
    }

    pub(crate) fn reconcile_serving_dentries_from_base_with_overlay(
        &self,
        dentry_keys: &HashSet<Vec<u8>>,
        overlay: &OverlayConflictSets,
    ) -> MetaResult<bool> {
        if dentry_keys.is_empty() {
            return Ok(false);
        }
        let txn = self.local.begin_write_txn()?;
        let pre_scratch = match self.local.capture_pre_mutation_scratch_context_in_txn(&txn) {
            Ok(pre) => pre,
            Err(error) => {
                let _ = txn.abort();
                return Err(error);
            }
        };
        match self.reconcile_serving_dentries_from_base_with_overlay_in_txn(
            &txn,
            dentry_keys,
            overlay,
        ) {
            Ok(changed) => {
                let scratch_outcome = self
                    .local
                    .reconcile_scratch_after_tracked_mutations_in_txn(&txn, &pre_scratch)?;
                txn.commit()
                    .map_err(|error| MetaError::Storage(error.to_string()))?;
                self.local.finish_scratch_reconciliation(scratch_outcome)?;
                Ok(changed || scratch_outcome.changed)
            }
            Err(error) => {
                let _ = txn.abort();
                Err(error)
            }
        }
    }

    fn reconcile_serving_dentries_from_base_with_overlay_in_txn(
        &self,
        txn: &RedbWriteTransaction<'_>,
        dentry_keys: &HashSet<Vec<u8>>,
        overlay: &OverlayConflictSets,
    ) -> MetaResult<bool> {
        if dentry_keys.is_empty() {
            return Ok(false);
        }
        let mut protected_dentry_keys = overlay.dentry_keys.clone();
        for key in dentry_keys {
            if protected_dentry_keys.contains(key) {
                continue;
            }
            let (parent, name) = decode_dentry_key(key)?;
            // Reconcile keys come from replayed events and name exactly one binding.
            let Some(entry) = RedbMetaEngine::lookup_merged_exact_in_write_txn(txn, parent, name)?
            else {
                continue;
            };
            if entry.kind == FileType::RegularFile
                && (RedbMetaEngine::has_local_regular_file_overlay_in_write_txn(txn, entry.ino)?
                    || Self::local_regular_file_namespace_is_unpublished_in_txn(txn, entry.ino)?)
            {
                protected_dentry_keys.insert(key.clone());
            }
        }
        RedbMetaEngine::reconcile_serving_dentries_from_base_in_txn(
            txn,
            dentry_keys,
            &protected_dentry_keys,
        )
    }

    pub(crate) fn apply_decoded_batches(
        &self,
        batches: Vec<DecodedReplayBatch>,
        recent_flush: Option<&RecentFlush>,
        context: RemoteReplayApplyContext,
    ) -> MetaResult<RemoteReplayApplyOutcome> {
        let txn = self.local.begin_write_txn()?;
        let result = self.apply_decoded_batches_in_txn(&txn, batches, recent_flush, context, None);
        match result {
            Ok(outcome) => {
                txn.commit()
                    .map_err(|error| MetaError::Storage(error.to_string()))?;
                self.local
                    .finish_scratch_reconciliation(outcome.scratch_reconciliation)?;
                Ok(outcome)
            }
            Err(error) => {
                let _ = txn.abort();
                Err(error)
            }
        }
    }

    pub(crate) fn apply_decoded_batches_in_txn(
        &self,
        txn: &RedbWriteTransaction<'_>,
        batches: Vec<DecodedReplayBatch>,
        recent_flush: Option<&RecentFlush>,
        mut context: RemoteReplayApplyContext,
        execution: Option<&RemoteReplayExecution<'_>>,
    ) -> MetaResult<RemoteReplayApplyOutcome> {
        if batches.is_empty() {
            return Ok(RemoteReplayApplyOutcome {
                changed: false,
                max_version: context.last_seq,
                max_namespace_version: context.current_namespace_version,
                flushed_event_seq: None,
                serving_reconciled: false,
                scratch_reconciliation: Default::default(),
            });
        }
        let pre_scratch = self
            .local
            .capture_pre_mutation_scratch_context_in_txn(txn)?;
        // The caller sampled these bounds before acquiring this write transaction.
        // A foreground namespace write can commit in between, so extend replay
        // protection from that captured boundary using this transaction's view.
        context.flushed_event_seq = context
            .flushed_event_seq
            .max(txn.get_counter(crate::schema::counters::LOCAL_PG_FLUSHED_EVENT_SEQ)?);
        let replay_next_event_seq = context
            .next_event_seq
            .max(txn.get_counter(crate::schema::counters::NEXT_EVENT_SEQ)?);
        let mut journal = ReplayJournal::new(
            context.flushed_event_seq.min(context.next_event_seq),
            replay_next_event_seq,
        );
        let appended_overlay = Self::overlay_conflicts_for_local_events(
            journal.range(
                txn,
                context.next_event_seq,
                replay_next_event_seq,
                execution,
            )?,
            context.next_event_seq,
            &self.local_event_overlay_exclusions,
            execution,
        )?;
        context.next_event_seq = replay_next_event_seq;
        let mut overlay = std::mem::take(&mut context.initial_overlay);
        Self::extend_overlay_conflicts(&mut overlay, &appended_overlay);
        // Self replay writes base and restores names without intents, because it
        // normally changes nothing the mount saw. A foreign batch can have hidden
        // one of those names in an earlier transaction, so compare and announce.
        let mut self_bindings_before = HashMap::new();
        let mut protected_local_bindings = HashMap::new();
        if !self.local_only_completed.is_empty() {
            let mut events = Vec::new();
            for range in &self.local_only_completed {
                events.extend_from_slice(journal.range(
                    txn,
                    range.start.max(context.flushed_event_seq),
                    range.end.min(replay_next_event_seq),
                    execution,
                )?);
            }
            let state = RedbMetaEngine::pending_local_namespace_bindings_in_txn(txn, &events)?;
            // Preserve only bindings still served locally, not canceled creates or old aliases.
            for (key, entry) in state.bindings {
                let (parent, name) = decode_dentry_key(&key)?;
                if entry.is_some()
                    && RedbMetaEngine::lookup_merged_exact_in_write_txn(txn, parent, name)? == entry
                {
                    protected_local_bindings.insert(key, entry);
                }
            }
        }
        // Served local-only names are local authority in every page, not only self pages.
        overlay
            .dentry_keys
            .extend(protected_local_bindings.keys().cloned());
        let mut applied_any = false;
        let mut max_version = context.last_seq;
        let mut max_namespace_version = context.current_namespace_version;
        let mut reconcile_inodes = HashSet::new();
        let mut reconcile_dentry_keys = HashSet::new();
        let mut replay_protected_overlay = OverlayConflictSets::default();
        let mut acknowledged_flushed_event_seq = None;
        let mut applied_self_batch = false;
        let mut directory_moves = HashMap::new();
        let mut overlay_is_dirty = false;
        let empty_protected_base_inodes = HashSet::new();
        // Inodes this client's own batches removed. Serving cleanup of their
        // rows is not a correction of other local state: a later pending
        // event on them already forces the pending replay.
        let self_removed_inodes: Option<HashSet<Ino>> =
            batches.iter().all(|batch| batch.is_self_batch).then(|| {
                batches
                    .iter()
                    .flat_map(|batch| &batch.events)
                    .filter_map(|event| match event {
                        MetaEvent::RemoveAttr { ino }
                        | MetaEvent::RemoveRegularFileGraph { ino } => Some(*ino),
                        _ => None,
                    })
                    .collect()
            });
        if let Some(inodes) = self_removed_inodes {
            txn.exempt_from_serving_corrections(inodes);
        }
        let repair_self_replay_end = txn.get_counter(LOCAL_PG_REPAIR_SELF_REPLAY_END_COUNTER)?;
        let mut pending_self = RedbMetaEngine::read_pending_self_replay_in_txn(txn)?;
        let initial_pending_self_empty = pending_self.batches.is_empty();
        if pending_self.cursor != context.flushed_event_seq {
            pending_self.cursor = context.flushed_event_seq;
            pending_self.batches.clear();
        }
        for batch in batches {
            if let Some(execution) = execution {
                execution.check()?;
            }
            // Raw events still match the local journal; appliers see the merged namespace.
            let events = RedbMetaEngine::canonicalize_replay_batch_in_txn(txn, &batch.events)?;
            for event in events.iter() {
                if let MetaEvent::RenameEntry {
                    new_parent,
                    new_name,
                    entry,
                    ..
                } = event
                    && entry.kind == FileType::Directory
                {
                    // A peer's source can be stale even for a same-parent rename.
                    directory_moves.insert(entry.ino, encode_dentry_key(*new_parent, new_name));
                }
            }
            let rewritten = matches!(events, Cow::Owned(_)).then_some(&events[..]);
            let mut touched_keys = HashSet::new();
            for events in std::iter::once(&batch.events[..]).chain(rewritten) {
                Self::collect_replay_reconcile_inodes(&mut reconcile_inodes, events);
                Self::collect_replay_reconcile_dentries(txn, &mut touched_keys, events)?;
            }
            // Hidden names outlive the journal cursor. Capture actual local
            // ownership after alias resolution and before this batch can erase it.
            for key in &touched_keys {
                if let Some(execution) = execution {
                    execution.check()?;
                }
                let (parent, name) = decode_dentry_key(key)?;
                let binding = RedbMetaEngine::lookup_merged_exact_in_write_txn(txn, parent, name)?;
                if batch.is_self_batch {
                    self_bindings_before
                        .entry(key.clone())
                        .or_insert_with(|| binding.clone());
                }
                if let Some(entry) = binding
                    && entry.kind == FileType::RegularFile
                    && Self::local_regular_file_namespace_is_unpublished_in_txn(txn, entry.ino)?
                {
                    overlay.dentry_keys.insert(key.clone());
                    protected_local_bindings.insert(key.clone(), Some(entry));
                }
            }
            reconcile_dentry_keys.extend(touched_keys);
            // The journal cannot reconstruct open handles or local-only bindings.
            let refresh_overlay = |journal: &ReplayJournal,
                                   overlay: &mut OverlayConflictSets,
                                   start|
             -> MetaResult<()> {
                let mut refreshed = Self::overlay_conflicts_for_local_events(
                    journal.range(txn, start, replay_next_event_seq, execution)?,
                    start,
                    &self.local_event_overlay_exclusions,
                    execution,
                )?;
                refreshed.remove_attr_inodes = std::mem::take(&mut overlay.remove_attr_inodes);
                refreshed
                    .dentry_keys
                    .extend(protected_local_bindings.keys().cloned());
                *overlay = refreshed;
                Ok(())
            };
            // Own events from before a redb repair replay onto serving and base rebuilt from
            // an older checkpoint, so they are ordered like any other client's history.
            let replay_as_self = batch.is_self_batch
                && u64::try_from(batch.batch_version)
                    .is_ok_and(|version| version > repair_self_replay_end);
            let prepared_self_batch = batch
                .is_self_batch
                .then(|| {
                    self.prepare_self_batch_in_txn(
                        txn,
                        &SelfBatchPrepareInput {
                            batch_version: batch.batch_version,
                            batch_events: &batch.events,
                            pending_self_batches: &pending_self.batches,
                            local_events: journal.range(
                                txn,
                                context.flushed_event_seq,
                                replay_next_event_seq,
                                execution,
                            )?,
                            flushed_event_seq: context.flushed_event_seq,
                            next_event_seq: context.next_event_seq,
                        },
                        execution,
                    )
                })
                .transpose()?;
            match &prepared_self_batch {
                Some((_, superseded_publish_inodes)) if replay_as_self => {
                    applied_any |= self.apply_visible_self_batch_in_txn(
                        txn,
                        &events,
                        superseded_publish_inodes,
                        &mut reconcile_inodes,
                    )?;
                    applied_self_batch = true;
                }
                _ => {
                    if !batch.is_self_batch {
                        let mut reconciled_child_purge = false;
                        for event in &batch.events {
                            if let MetaEvent::SetXattr {
                                ino, name, value, ..
                            } = event
                                && name == crate::trash::RETAINED_RECEIPT_XATTR
                                && let Ok(winner) = decode_retained_entry(*ino, value)
                                && winner.state != crate::trash::RetainedEntryState::Retained
                            {
                                reconciled_child_purge |=
                                    RedbMetaEngine::reconcile_losing_retained_child_purges_in_txn(
                                        txn,
                                        *ino,
                                        &winner,
                                        context.flushed_event_seq,
                                        // A published span is already in PG; its own self batch acknowledges it.
                                        &|seq| {
                                            !self
                                                .published_ranges
                                                .iter()
                                                .any(|range| range.start <= seq && seq < range.end)
                                        },
                                        false,
                                        &mut reconcile_dentry_keys,
                                        &mut reconcile_inodes,
                                    )?;
                            }
                        }
                        if reconciled_child_purge {
                            // Retiring a losing purge rewrites journal rows to inert events.
                            journal.invalidate();
                            refresh_overlay(&journal, &mut overlay, context.flushed_event_seq)?;
                        }
                    }
                    let effective_overlay =
                        Self::effective_replay_overlay(&overlay, recent_flush, batch.batch_version);
                    let protected_base_inodes =
                        Self::protected_base_inodes_for_replay(recent_flush)
                            .unwrap_or(&empty_protected_base_inodes);
                    let outcome = self.apply_foreign_batch_in_txn(
                        txn,
                        &events,
                        &effective_overlay,
                        protected_base_inodes,
                        batch.is_self_batch,
                    )?;
                    applied_any |= outcome.changed;
                    Self::extend_overlay_conflicts(
                        &mut replay_protected_overlay,
                        &Self::regular_file_protection_owned_by_local_suffix(
                            outcome.protected_overlay,
                            &effective_overlay,
                        ),
                    );
                }
            }
            let mut batch_acknowledged = false;
            if let Some((Some(next_flushed_event_seq), _)) = prepared_self_batch
                && self
                    .local_event_ack_barrier
                    .is_none_or(|barrier| next_flushed_event_seq <= barrier)
            {
                context.flushed_event_seq = next_flushed_event_seq;
                acknowledged_flushed_event_seq = Some(next_flushed_event_seq);
                pending_self.cursor = next_flushed_event_seq;
                pending_self.batches.clear();
                overlay_is_dirty = true;
                batch_acknowledged = true;
                Self::retire_acknowledged_xattr_tombstones_in_txn(
                    txn,
                    &batch.events,
                    next_flushed_event_seq,
                    journal.range(
                        txn,
                        next_flushed_event_seq,
                        replay_next_event_seq,
                        execution,
                    )?,
                    execution,
                )?;
            }
            if batch.events.iter().any(MetaEvent::is_namespace_mutation) {
                max_namespace_version = max_namespace_version.max(batch.batch_version);
            }
            max_version = batch.batch_version;
            if overlay_is_dirty {
                refresh_overlay(&journal, &mut overlay, context.flushed_event_seq)?;
                if batch.is_self_batch {
                    Self::clear_resolved_self_regular_file_protection(
                        &mut replay_protected_overlay,
                        &overlay,
                        &batch.events,
                    );
                }
                overlay_is_dirty = false;
            }
            if !batch_acknowledged {
                if !batch.is_self_batch
                    || !replay_as_self
                    || matches!(prepared_self_batch, Some((Some(_), _)))
                {
                    pending_self.batches.clear();
                } else if !batch.events.is_empty() {
                    const MAX_PENDING_SELF_REPLAY_BATCHES: usize = 64;
                    if pending_self.batches.len() >= MAX_PENDING_SELF_REPLAY_BATCHES {
                        pending_self.batches.remove(0);
                    }
                    pending_self.batches.push(batch.events);
                }
            }
        }
        if !initial_pending_self_empty || !pending_self.batches.is_empty() {
            RedbMetaEngine::write_pending_self_replay_in_txn(txn, &pending_self)?;
        }
        if let Some(execution) = execution {
            execution.check()?;
        }
        let mut final_overlay = Self::merge_overlay_conflicts(&overlay, &replay_protected_overlay);
        let pending_namespace = if applied_self_batch
            || (!directory_moves.is_empty()
                && (!overlay.dentry_keys.is_empty()
                    || self
                        .published_prefixes
                        .iter()
                        .any(|(version, _)| *version > max_version)))
        {
            // Published prefixes whose PG version has not replayed yet are
            // still local-only state for the base view, so rebase them too.
            let mut unreplayed = self
                .published_prefixes
                .iter()
                .filter(|(version, _)| *version > max_version)
                .flat_map(|(_, ranges)| ranges.iter().copied())
                .collect::<Vec<_>>();
            merge_local_event_ranges(&mut unreplayed);
            let exclusions =
                subtract_local_event_ranges(&self.local_event_overlay_exclusions, &unreplayed);
            let mut included = Self::local_event_inclusion(context.flushed_event_seq, &exclusions);
            let events = journal
                .into_suffix(txn, context.flushed_event_seq, execution)?
                .into_iter()
                .enumerate()
                .filter_map(|(index, event)| included(index).then_some(event))
                .collect::<Vec<_>>();
            let mut state = RedbMetaEngine::pending_local_namespace_bindings_in_txn(txn, &events)?;
            // Captured local-only bindings outrank older included events such as
            // an unreplayed rename source, even after their journal events are acked.
            state.bindings.extend(protected_local_bindings);
            // A rejected restore is not a pending move. Rebasing its destination
            // would hide the immutable winner even after the loser is retired.
            if !directory_moves.is_empty() {
                for index in super::batching::lost_terminal_records_in_txn(txn, &events)? {
                    if let MetaEvent::SetXattr {
                        ino, name, value, ..
                    } = &events[index]
                        && name == crate::trash::RETAINED_RECEIPT_XATTR
                        && let Ok(record) = decode_retained_entry(*ino, value)
                        && directory_moves.contains_key(&record.inode)
                        && let crate::trash::RetainedEntryState::Restored { parent, name } =
                            record.state
                    {
                        let key = encode_dentry_key(parent, &name);
                        if matches!(state.bindings.get(&key), Some(Some(entry)) if entry.ino == record.inode)
                        {
                            state.bindings.remove(&key);
                        }
                    }
                }
            }
            // A directory has one binding. A pending local rename owns that name
            // until its self batch is acknowledged, even on a foreign-only page.
            if !applied_self_batch {
                state.bindings.retain(|_, entry| {
                    entry
                        .as_ref()
                        .is_some_and(|entry| directory_moves.contains_key(&entry.ino))
                });
                state.removed_inodes.clear();
            }
            let mut hidden = Vec::new();
            for (key, entry) in &state.bindings {
                if let Some(entry) = entry
                    && let Some(destination) = directory_moves.get_mut(&entry.ino)
                    && *destination != *key
                {
                    let (parent, name) = decode_dentry_key(destination)?;
                    if RedbMetaEngine::lookup_merged_exact_in_write_txn(txn, parent, name)?.as_ref()
                        == Some(entry)
                    {
                        hidden.push(destination.clone());
                    }
                    // Rebase restores this local name, so it also owns the parent.
                    destination.clone_from(key);
                }
            }
            for key in hidden {
                state.bindings.entry(key).or_insert(None);
            }
            for key in state.bindings.keys() {
                if let Some(execution) = execution {
                    execution.check()?;
                }
                if !self_bindings_before.contains_key(key) {
                    let (parent, name) = decode_dentry_key(key)?;
                    self_bindings_before.insert(
                        key.clone(),
                        RedbMetaEngine::lookup_merged_exact_in_write_txn(txn, parent, name)?,
                    );
                }
            }
            final_overlay
                .dentry_keys
                .extend(state.bindings.keys().cloned());
            Some(state)
        } else {
            None
        };
        applied_any |= self.reconcile_regular_file_serving_from_base_with_overlay_in_txn(
            txn,
            &reconcile_inodes,
            &final_overlay,
        )?;
        applied_any |= self.reconcile_serving_dentries_from_base_with_overlay_in_txn(
            txn,
            &reconcile_dentry_keys,
            &final_overlay,
        )?;
        if let Some(pending_namespace) = &pending_namespace {
            // A self batch reaches base before its local prefix is necessarily
            // acknowledged, so restore the journal's final namespace state. Writing
            // it is silent because the foreground writes already announced it; the
            // comparison below announces what foreign replay changed in between.
            // The reducer only clears names still bound to removed inodes.
            applied_any |= txn.without_invalidations(|| {
                RedbMetaEngine::rebase_pending_local_namespace_in_txn(txn, pending_namespace)
            })?;
        }
        for (ino, destination) in directory_moves {
            if let Some(execution) = execution {
                execution.check()?;
            }
            let (parent, name) = decode_dentry_key(&destination)?;
            applied_any |=
                RedbMetaEngine::reconcile_directory_parent_in_txn(txn, ino, parent, name)?;
        }
        for (key, before) in &self_bindings_before {
            if let Some(execution) = execution {
                execution.check()?;
            }
            let (parent, name) = decode_dentry_key(key)?;
            let after = RedbMetaEngine::lookup_merged_exact_in_write_txn(txn, parent, name)?;
            if after != *before {
                let ino = before.as_ref().or(after.as_ref()).map(|entry| entry.ino);
                RedbMetaEngine::invalidate_serving_binding_in_txn(txn, parent, name, ino)?;
            }
        }
        let scratch_reconciliation = self
            .local
            .reconcile_scratch_after_tracked_mutations_in_txn(txn, &pre_scratch)?;
        applied_any |= scratch_reconciliation.changed;
        if let Some(execution) = execution {
            execution.check()?;
        }
        Ok(RemoteReplayApplyOutcome {
            changed: applied_any,
            max_version,
            max_namespace_version,
            flushed_event_seq: acknowledged_flushed_event_seq,
            serving_reconciled: txn.has_serving_corrections(),
            scratch_reconciliation,
        })
    }

    pub(crate) fn apply_replayed_rows(
        &self,
        rows: Vec<ReplayedEventRow>,
        recent_flush: Option<&RecentFlush>,
        client_id: &str,
        context: RemoteReplayApplyContext,
    ) -> MetaResult<RemoteReplayApplyOutcome> {
        let batches = Self::decode_replayed_rows(&rows, client_id)?;
        drop(rows);
        self.apply_decoded_batches(batches, recent_flush, context)
    }

    /// Validate one frozen checkpoint tail page before advancing the caller's cursor.
    pub(crate) fn validated_tail_cursor(
        cursor: i64,
        target: i64,
        rows: &[ReplayedEventRow],
    ) -> MetaResult<i64> {
        let batches = Self::decode_replayed_rows(rows, "")?;
        let last = batches.last().ok_or(MetaError::ReplayGap {
            local_version: cursor,
            first_available_version: cursor,
            target_version: target,
        })?;
        Self::validate_decoded_batch_continuity(cursor, &batches, target)?;
        Ok(last.batch_version)
    }

    pub(crate) fn decode_replayed_rows(
        rows: &[ReplayedEventRow],
        client_id: &str,
    ) -> MetaResult<Vec<DecodedReplayBatch>> {
        let mut batches = Vec::new();
        let mut idx = 0;
        while idx < rows.len() {
            let (batch_version, next_idx, events, is_self_batch) =
                Self::decode_replayed_batch(rows, idx, client_id)?;
            idx = next_idx;
            batches.push(DecodedReplayBatch {
                batch_version,
                events,
                is_self_batch,
            });
        }
        Ok(batches)
    }

    /// Rejects a decoded replay page that skips any batch after the local cursor.
    pub(crate) fn validate_decoded_batch_continuity(
        cursor_batch_version: i64,
        batches: &[DecodedReplayBatch],
        target_batch_version: i64,
    ) -> MetaResult<()> {
        let mut previous_batch_version = cursor_batch_version;
        for batch in batches {
            let expected_batch_version =
                previous_batch_version.checked_add(1).ok_or_else(|| {
                    MetaError::Storage("postgres metadata replay cursor exceeds BIGINT".to_string())
                })?;
            if batch.batch_version != expected_batch_version {
                return Err(MetaError::ReplayGap {
                    local_version: previous_batch_version,
                    first_available_version: batch.batch_version,
                    target_version: target_batch_version,
                });
            }
            previous_batch_version = batch.batch_version;
        }
        Ok(())
    }

    pub(crate) fn reconcile_recent_flush(
        &self,
        recent_flush: Option<&RecentFlush>,
        local_version: i64,
        overlay: &OverlayConflictSets,
    ) -> MetaResult<bool> {
        let Some(recent_flush) = recent_flush else {
            return Ok(false);
        };
        if local_version < recent_flush.batch_version {
            return Ok(false);
        }
        // Replay reconciles inode state transactionally; rename conflict keys can
        // also name a local inode whose attr was hidden from the published batch.
        self.reconcile_serving_dentries_from_base_with_overlay(
            &recent_flush.overlay.dentry_keys,
            overlay,
        )
    }
}
