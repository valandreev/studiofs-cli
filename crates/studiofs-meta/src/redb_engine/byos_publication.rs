//! Compute the effect of the pending journal against the replicated base.
//! The replication lock pins H. The backend must still compare H and R.
use super::*;
use crate::events::MetaEvent;
use crate::shared_metadata::byos::{Image, Slot, fold_slot_name};
use crate::shared_metadata::replication::local_state::{LocalEventRange, merge_local_event_ranges};

fn directory_links(children: usize) -> u32 {
    2u32.saturating_add(u32::try_from(children).unwrap_or(u32::MAX))
}

fn slot(parent: Ino, name: &[u8]) -> Slot {
    Slot {
        parent,
        name: fold_slot_name(name),
    }
}

fn excluded(path: &Slot) -> bool {
    path.parent == ROOT_INO
        && (matches!(
            path.name.as_slice(),
            b".studiofs-retained"
                | b".trash"
                | b".trashes"
                | b"$recycle.bin"
                | b".spotlight-v100"
                | b".fseventsd"
                | b".studiofs-runtime-stats"
        ) || path.name.starts_with(b".trash-"))
}

struct Namespace<'a> {
    tx: &'a WriteTransaction,
    moves: HashMap<Ino, Slot>,
}

impl Namespace<'_> {
    fn binding(&self, ino: Ino) -> MetaResult<Option<Slot>> {
        if let Some(moved) = self.moves.get(&ino) {
            return Ok(Some(moved.clone()));
        }
        let keys = RedbMetaEngine::dentry_keys_for_inode_in_write_index(
            self.tx,
            BASE_DENTRIES_BY_INODE_TABLE,
            ino,
        )?;
        match keys.as_slice() {
            [] => Ok(None),
            [key] => {
                let (parent, name) = decode_dentry_key(key)?;
                Ok(Some(slot(parent, name)))
            }
            _ => Err(MetaError::TargetChanged),
        }
    }

    fn ancestors(&self, roots: &[Slot]) -> MetaResult<BTreeMap<Slot, Ino>> {
        let mut protected = BTreeMap::new();
        for root in roots {
            let mut current = root.parent;
            for depth in 0..=1024 {
                if current == ROOT_INO {
                    break;
                }
                let binding = self.binding(current)?.ok_or(MetaError::TargetChanged)?;
                if depth == 1024 || excluded(&binding) {
                    return Err(MetaError::TargetChanged);
                }
                let parent = binding.parent;
                protected.insert(binding, current);
                current = parent;
            }
        }
        Ok(protected)
    }

    fn conflicts(&mut self, event: &MetaEvent, roots: &[Slot]) -> MetaResult<bool> {
        use MetaEvent::*;
        let ancestors = self.ancestors(roots)?;
        let protected = |ino| ancestors.values().any(|&i| i == ino);
        Ok(match event {
            AddEntry {
                parent,
                name,
                entry,
            } => {
                let to = slot(*parent, name);
                if roots.contains(&to) || ancestors.contains_key(&to) || protected(entry.ino) {
                    true
                } else {
                    if entry.kind == FileType::Directory {
                        self.moves.insert(entry.ino, to);
                    }
                    false
                }
            }
            RemoveEntry { parent, name } => {
                ancestors.contains_key(&slot(*parent, name)) || roots.contains(&slot(*parent, name))
            }
            RemoveAttr { ino } => protected(*ino) || *ino == ROOT_INO,
            RenameEntry {
                new_parent,
                new_name,
                entry,
                displaced_remove_attr_ino,
                displaced_set_attr,
                ..
            } => {
                let to = slot(*new_parent, new_name);
                if roots.contains(&to)
                    || ancestors.get(&to).is_some_and(|&ino| ino != entry.ino)
                    || displaced_remove_attr_ino.is_some_and(protected)
                    || displaced_set_attr
                        .as_ref()
                        .as_ref()
                        .is_some_and(|attr| protected(attr.ino))
                {
                    true
                } else if entry.kind == FileType::Directory {
                    self.moves.insert(entry.ino, to);
                    // A tracked move carries the attachment by inode. Reject
                    // cycles, missing parents and a move below an excluded root.
                    match self.ancestors(roots) {
                        Ok(_) => false,
                        Err(MetaError::TargetChanged) => true,
                        Err(error) => return Err(error),
                    }
                } else {
                    false
                }
            }
            _ => false,
        })
    }
}

// Resolve name-only removals at the shared cut. A local addition or
// rename supplying that name is joined through the slot itself. No writer
// ordering or adjacency is required to hold the child's inode and graph.
#[derive(Default)]
struct Dependencies {
    inodes: HashSet<Ino>,
    names: BTreeSet<Slot>,
    // Slot comparison folds case for reservations. Resolve each exact
    // removed binding separately so case siblings cannot mask each other.
    removed: HashMap<(Ino, Vec<u8>), Ino>,
}

#[derive(Default)]
struct Operands {
    children: Vec<Ino>,
    names: Vec<Slot>,
    parents: Vec<Ino>,
}

impl Dependencies {
    fn resolve_removals<'a>(
        &mut self,
        table: &impl ReadableTable<&'static [u8], &'static [u8]>,
        events: impl Iterator<Item = &'a MetaEvent>,
    ) -> MetaResult<()> {
        for event in events {
            if let MetaEvent::RemoveEntry { parent, name } = event
                && let Some(entry) =
                    RedbMetaEngine::lookup_exact_in_opened_dentry_table(table, *parent, name)?
            {
                self.removed.insert((*parent, name.clone()), entry.ino);
            }
        }
        Ok(())
    }

    fn operands(&self, event: &MetaEvent) -> Operands {
        use MetaEvent::*;
        let mut result = Operands::default();
        match event {
            AddEntry {
                parent,
                name,
                entry,
            } => {
                result.children.push(entry.ino);
                result.names.push(slot(*parent, name));
            }
            RemoveEntry { parent, name } | RemoveLocalEntry { parent, name } => {
                let binding = slot(*parent, name);
                result
                    .children
                    .extend(self.removed.get(&(*parent, name.clone())));
                result.names.push(binding);
            }
            RenameEntry {
                parent,
                name,
                new_parent,
                new_name,
                entry,
                displaced_remove_attr_ino,
                displaced_set_attr,
                moved_dir_attr,
                old_parent_attr,
                new_parent_attr,
            } => {
                result.children.push(entry.ino);
                result.children.extend(displaced_remove_attr_ino);
                result.children.extend(
                    displaced_set_attr
                        .iter()
                        .chain(moved_dir_attr.iter())
                        .map(|a| a.ino),
                );
                result
                    .names
                    .extend([slot(*parent, name), slot(*new_parent, new_name)]);
                result.parents.extend(
                    old_parent_attr
                        .iter()
                        .chain(new_parent_attr.iter())
                        .map(|a| a.ino),
                );
            }
            SetXattr {
                ino, name, value, ..
            } if name == crate::trash::RETAINED_RECEIPT_XATTR => {
                result.children.push(*ino);
                if let Ok(receipt) = crate::trash::decode_retained_entry(*ino, value) {
                    result.children.push(receipt.inode);
                }
            }
            _ => result.children.extend(event.primary_ino()),
        }
        result.parents.extend(result.names.iter().map(|s| s.parent));
        result
    }

    fn touches(&self, event: &MetaEvent) -> bool {
        let args = self.operands(event);
        args.children
            .iter()
            .chain(&args.parents)
            .any(|i| self.inodes.contains(i))
            || args.names.iter().any(|s| self.names.contains(s))
    }

    fn include(&mut self, event: &MetaEvent) {
        let args = self.operands(event);
        self.inodes.extend(args.children);
        self.names.extend(args.names);
    }
}

// Keep the journal records of one namespace mutation together. A parent's
// mtime does not by itself make that directory or its siblings depend on
// the losing operation. See append_create_events and append_rmdir_events.
#[derive(Default)]
struct Operations {
    pairs: Vec<(u64, u64)>,
    bookkeeping: HashSet<u64>,
    // A user xattr mutation journals one additional SetAttr for ctime.
    xattr_times: HashSet<u64>,
}

impl Operations {
    fn from_journal(journal: &[(u64, MetaEvent)]) -> Self {
        Self::from_rows(
            &journal
                .iter()
                .map(|(seq, event)| (*seq, event))
                .collect::<Vec<_>>(),
        )
    }

    fn from_rows(journal: &[(u64, &MetaEvent)]) -> Self {
        use MetaEvent::*;
        let mut groups = Self::default();
        let mut rest = journal;
        // Consume one complete writer pattern at a time. In particular a
        // draft's final RemoveAttr can never start a neighbouring rmdir.
        while let Some((start, _)) = rest.first() {
            if let [
                (_, SetXattr { ino, name, .. } | RemoveXattr { ino, name }),
                (seq, SetAttr { attr }),
                ..,
            ] = rest
                && start.checked_add(1) == Some(*seq)
                && attr.ino == *ino
                && attr.kind == FileType::Directory
                && !crate::tier::reserved(*ino, name)
                && name != crate::trash::RETAINED_RECEIPT_XATTR
            {
                groups.xattr_times.insert(*seq);
            }
            let (len, parent_offset) = match rest {
                [
                    (_, SetAttr { attr: child }),
                    (_, SetSymlinkTarget { ino, .. }),
                    (_, SetAttr { attr: p }),
                    (_, AddEntry { parent, entry, .. }),
                    ..,
                ] if child.ino == *ino && *ino == entry.ino && *parent == p.ino => (4, Some(2)),
                [
                    (_, SetAttr { attr: child }),
                    (_, SetAttr { attr: p }),
                    (_, AddEntry { parent, entry, .. }),
                    ..,
                ] if child.ino == entry.ino && *parent == p.ino => (3, Some(1)),
                [
                    (_, SetAttr { attr: child }),
                    (_, AddEntry { parent, entry, .. }),
                    (_, SetAttr { attr: p }),
                    ..,
                ] if child.ino == entry.ino && *parent == p.ino => (3, Some(2)),
                [
                    (_, SetAttr { attr: p }),
                    (_, RemoveAttr { ino }),
                    (_, RemoveEntry { parent, .. }),
                    ..,
                ] if p.kind == FileType::Directory && p.ino == *parent && *ino != *parent => {
                    (3, Some(0))
                }
                [
                    (_, RemoveEntry { parent, .. }),
                    (_, RemoveRegularFileGraph { ino }),
                    (_, RemoveAttr { ino: removed }),
                    (_, SetAttr { attr: p }),
                    ..,
                ] if ino == removed && *parent == p.ino => (4, Some(3)),
                [
                    (_, RemoveLocalEntry { .. }),
                    (_, RemoveRegularFileGraph { ino }),
                    (_, RemoveAttr { ino: removed }),
                    ..,
                ] if ino == removed => (3, None),
                [
                    (_, RemoveEntry { .. } | RemoveLocalEntry { .. }),
                    (_, PublishRegularFileBaseSlices { ino, .. }),
                    (_, SetAttr { attr }),
                    ..,
                ] if *ino == attr.ino => (3, None),
                [
                    (_, RemoveEntry { parent, .. }),
                    (_, SetAttr { attr: child }),
                    (_, SetAttr { attr: p }),
                    ..,
                ] if *parent == p.ino && child.ino != *parent => (3, Some(2)),
                // An empty draft replacing a published target journals
                // the displaced inode separately from its hidden rename.
                [
                    (_, RemoveEntry { parent, name }),
                    (_, RemoveAttr { .. }),
                    (_, SetAttr { attr: p }),
                    (
                        _,
                        RenameEntry {
                            new_parent,
                            new_name,
                            ..
                        },
                    ),
                    ..,
                ] if p.ino == *parent && parent == new_parent && name == new_name => (3, Some(2)),
                [(_, RenameEntry { entry, .. }), (_, SetAttr { attr }), ..]
                    if entry.ino == attr.ino && entry.kind != FileType::Directory =>
                {
                    (2, None)
                }
                _ => (1, None),
            };
            if rest[len - 1].0 - *start != len as u64 - 1 {
                rest = &rest[1..];
                continue;
            }
            if let Some(offset) = parent_offset {
                groups.bookkeeping.insert(rest[offset].0);
            }
            groups
                .pairs
                .extend(rest[..len].windows(2).map(|w| (w[0].0, w[1].0)));
            rest = &rest[len..];
        }
        groups
    }
}

impl RedbMetaEngine {
    // Mount classification covers scratch and discard rules. Recheck
    // reserved roots and ancestry independently in the committed namespace.
    pub(crate) fn tracked_attachment_path(&self, parent: Ino, name: &[u8]) -> MetaResult<bool> {
        let root = slot(parent, name);
        if excluded(&root) {
            return Ok(false);
        }
        let tx = self.begin_write_txn()?;
        let namespace = Namespace {
            tx: &tx,
            moves: HashMap::new(),
        };
        let tracked = match namespace.ancestors(&[root]) {
            Ok(_) => true,
            Err(MetaError::TargetChanged) => false,
            Err(error) => return Err(error),
        };
        tx.abort()?;
        Ok(tracked)
    }

    pub(crate) fn attachment_conflicts(
        &self,
        image: &Image,
        start: u64,
        end: u64,
        excluded: &[LocalEventRange],
        prior: &[LocalEventRange],
    ) -> MetaResult<Vec<LocalEventRange>> {
        let tx = self.begin_write_txn()?;
        let (seqs, events) =
            Self::read_events_range_in_write_txn_with_check(&tx, start, end, || Ok(()))?;
        let covers =
            |ranges: &[LocalEventRange], seq| ranges.iter().any(|r| r.start <= seq && seq < r.end);
        let journal: Vec<_> = seqs
            .into_iter()
            .zip(events)
            .filter(|(s, _)| !covers(excluded, *s))
            .collect();
        let groups = Operations::from_journal(&journal);
        let mut blocked = BTreeSet::new();
        let mut deps = Dependencies::default();
        deps.resolve_removals(
            &tx.open_table(BASE_DENTRIES_TABLE).map_err(recovery_error)?,
            journal.iter().map(|(_, event)| event),
        )?;
        for (seq, event) in &journal {
            if covers(prior, *seq) {
                blocked.insert(*seq);
                if !groups.bookkeeping.contains(seq) {
                    deps.include(event);
                }
            }
        }
        // An ordinary parent can disappear after a retirement. Hold work
        // under its obsolete identity without requiring that past path to
        // exist when validating an unrelated write. Active roots must resolve.
        let base = Namespace {
            tx: &tx,
            moves: HashMap::new(),
        };
        let mut slots = Vec::new();
        for (root, until) in image.publication_slots(&tx)? {
            if until <= start {
                continue;
            }
            match base.ancestors(std::slice::from_ref(&root)) {
                Ok(_) => slots.push((root, until)),
                Err(MetaError::TargetChanged) if until != u64::MAX => {
                    deps.inodes.insert(root.parent);
                }
                Err(error) => return Err(error),
            }
        }
        tx.abort()?;
        // Removing a losing operation may change a later merge. Recompute
        // against the original base until the selected subsequence is safe.
        loop {
            let previous = blocked.len();
            for (seq, event) in &journal {
                if deps.touches(event) {
                    blocked.insert(*seq);
                    deps.include(event);
                }
            }
            for &(member, cause) in &groups.pairs {
                if blocked.contains(&cause) || blocked.contains(&member) {
                    blocked.extend([member, cause]);
                }
            }
            for (seq, event) in &journal {
                if blocked.contains(seq) && !groups.bookkeeping.contains(seq) {
                    deps.include(event);
                }
            }
            let tx = self.begin_write_txn()?;
            let mut namespace = Namespace {
                tx: &tx,
                moves: HashMap::new(),
            };
            let (seqs, events): (Vec<_>, Vec<_>) = journal
                .iter()
                .filter(|(s, _)| !blocked.contains(s))
                .cloned()
                .unzip();
            let mut sources = super::namespace_merge::ReplaySources::default();
            let canonical = Self::canonicalize_with_sources(&tx, &events, Some(&mut sources))?;
            for (index, parent) in sources.merged {
                let MetaEvent::AddEntry { name, .. } = &events[index] else {
                    unreachable!()
                };
                let claim = slot(parent, name);
                if slots
                    .iter()
                    .any(|(root, until)| seqs[index] < *until && *root == claim)
                {
                    blocked.insert(seqs[index]);
                    deps.include(&events[index]);
                }
            }
            for (event, index) in canonical.iter().zip(sources.kept) {
                let seq = seqs[index];
                let roots: Vec<_> = slots
                    .iter()
                    .filter(|(_, until)| seq < *until)
                    .map(|(s, _)| s.clone())
                    .collect();
                if namespace.conflicts(event, &roots)? {
                    blocked.insert(seq);
                    deps.include(&events[index]);
                    deps.include(event);
                    break;
                }
            }
            // Alias updates during the simulation must never reach redb.
            tx.abort()?;
            if previous == blocked.len() {
                break;
            }
        }
        let mut ranges: Vec<_> = blocked
            .into_iter()
            .map(|start| LocalEventRange {
                start,
                end: start + 1,
            })
            .collect();
        merge_local_event_ranges(&mut ranges);
        Ok(ranges)
    }

    pub(crate) fn quarantine_touches(
        &self,
        held: &[LocalEventRange],
        captured: &HashSet<Ino>,
    ) -> MetaResult<bool> {
        let tx = self.begin_read_txn()?;
        let base = tx.open_table(BASE_DENTRIES_TABLE).map_err(recovery_error)?;
        let mut deps = Dependencies::default();
        let mut moved = HashSet::new();
        for range in held {
            let events = self.read_events_range(range.start, range.end)?;
            deps.resolve_removals(&base, events.iter())?;
            for event in &events {
                let args = deps.operands(event);
                if args
                    .children
                    .iter()
                    .chain(&args.parents)
                    .any(|i| captured.contains(i))
                {
                    return Ok(true);
                }
                // A changed binding affects its descendants. Parent bookkeeping
                // alone must never turn a completed sibling into a conflict.
                if !args.names.is_empty() {
                    moved.extend(args.children);
                }
            }
        }
        let mut visited = HashSet::new();
        let mut pending: Vec<_> = captured.iter().copied().collect();
        while let Some(ino) = pending.pop() {
            if ino == ROOT_INO || !visited.insert(ino) {
                continue;
            }
            for (parent, _) in self.entry_bindings_for_inode(ino)? {
                if moved.contains(&parent) {
                    return Ok(true);
                }
                pending.push(parent);
            }
        }
        Ok(false)
    }

    // Reconstruct the same writer groups used for conflict selection. A
    // held operation stays intact even when pruning removes its neighbours.
    pub(crate) fn held_parent_rows(&self, held: &[LocalEventRange]) -> MetaResult<Vec<(u64, Ino)>> {
        let mut parents = Vec::new();
        for range in held {
            let events = self.read_events_range(range.start, range.end)?;
            if events.len() as u64 != range.end - range.start {
                return Err(MetaError::TargetChanged);
            }
            let journal: Vec<_> = (range.start..range.end).zip(events).collect();
            let groups = Operations::from_journal(&journal);
            for (seq, event) in journal {
                if groups.bookkeeping.contains(&seq)
                    && let MetaEvent::SetAttr { attr } = event
                {
                    parents.push((seq, attr.ino));
                }
            }
        }
        Ok(parents)
    }

    // The peer edit may have reached base *before* the hold was detected,
    // or while a sibling's old parent snapshot still protected serving.
    // Recheck the journal in this transaction, including foreground edits
    // appended since the page was read. Never rebase a real local edit.
    pub(crate) fn reconcile_held_parents(
        tx: &RedbWriteTransaction<'_>,
        held: &[LocalEventRange],
        completed: &[LocalEventRange],
    ) -> MetaResult<()> {
        use crate::shared_metadata::replication::coordinator::local_event_range_contains;
        if held.is_empty() {
            return Ok(());
        }
        let start = tx
            .get_counter(crate::schema::counters::LOCAL_PG_FLUSHED_EVENT_SEQ)?
            .max(1);
        let (keys, events) = Self::read_events_range_in_write_txn_with_check(
            tx,
            start,
            Self::next_attachment_event(tx)?,
            || Ok(()),
        )?;
        let rows: Vec<_> = keys.into_iter().zip(&events).collect();
        let groups = Operations::from_rows(&rows);
        let mut edited = HashSet::new();
        let mut touches = HashMap::new();
        let mut parents = HashSet::new();
        let mut rebase = HashSet::new();
        for (seq, event) in rows {
            let private = local_event_range_contains(held, seq);
            let done = local_event_range_contains(completed, seq);
            match event {
                MetaEvent::SetAttr { attr } => {
                    if groups.bookkeeping.contains(&seq) {
                        if private {
                            rebase.insert(attr.ino);
                        }
                    } else if !done {
                        if groups.xattr_times.contains(&seq) {
                            touches.insert(attr.ino, attr.ctime);
                        } else {
                            edited.insert(attr.ino);
                        }
                    }
                }
                MetaEvent::RenameEntry {
                    entry,
                    parent,
                    new_parent,
                    ..
                } => {
                    // Pending replay can restore a displaced directory that is
                    // removed again on self-ack. Recount both ends, even when
                    // only one of them contains the original held name.
                    if entry.kind == FileType::Directory {
                        parents.extend([*parent, *new_parent]);
                    }
                    if private {
                        rebase.extend([*parent, *new_parent]);
                    }
                    if !done {
                        edited.insert(entry.ino);
                    }
                }
                _ => (),
            }
        }
        parents.extend(&rebase);
        for parent in parents {
            let current = match Self::get_attr_merged_in_write_txn(tx, parent) {
                Ok(attr) if attr.kind == FileType::Directory => attr,
                Ok(_) | Err(MetaError::InodeNotFound(_)) => continue,
                Err(e) => return Err(e),
            };
            let mut attr = if rebase.contains(&parent)
                && !edited.contains(&parent)
                && let Some(mut base) = Self::get_base_attr_in_write_txn(tx, parent)?
            {
                if let Some(&ctime) = touches.get(&parent) {
                    base.ctime = base.ctime.max(ctime);
                }
                base
            } else {
                current.clone()
            };
            let (children, _) = Self::merged_children_in_write_txn(tx, parent)?;
            attr.nlink = directory_links(
                children
                    .iter()
                    .filter(|child| child.kind == FileType::Directory)
                    .count(),
            );
            if attr != current {
                Self::set_inode_in_txn(tx, &attr)?;
                Self::invalidate_replica_inode(tx, parent, false)?;
            }
        }
        Ok(())
    }

    // The private view can also be missing a shared directory (for
    // example a held rmdir followed by a peer move). Reconstruct only
    // the directories in this projection at the pinned shared cut.
    pub(crate) fn project_directory_attributes(
        &self,
        events: &mut [MetaEvent],
        seqs: &[u64],
        selected: &[MetaEvent],
        ranges: &[LocalEventRange],
    ) -> MetaResult<()> {
        use MetaEvent::*;
        let tx = self.begin_read_txn()?;
        let inodes = tx.open_table(BASE_INODES_TABLE).map_err(recovery_error)?;
        // Recover group membership before regular-file projection hides
        // a draft's child rows and leaves a standalone parent snapshot.
        let journal: Vec<_> = ranges
            .iter()
            .flat_map(|r| r.start..r.end)
            .zip(selected)
            .collect();
        let groups = Operations::from_rows(&journal);
        enum Change {
            Edit,
            Children,
            Xattr,
            Move,
        }
        let mut projected = HashMap::<Ino, InodeAttr>::new();
        let mut correct = |attr: &mut InodeAttr, change: Change| -> MetaResult<()> {
            if attr.kind != FileType::Directory {
                return Ok(());
            }
            let prior = projected.get(&attr.ino);
            if !matches!(change, Change::Edit) {
                let previous = match prior {
                    Some(prior) => Some(prior.clone()),
                    None => Self::get_attr_from_opened_table(&inodes, attr.ino)?,
                };
                if let Some(mut shared) = previous {
                    // Queued namespace changes carry times and a move
                    // carries its destination. Neither changes ownership.
                    if matches!(change, Change::Move) {
                        shared.parent = attr.parent;
                    } else if matches!(change, Change::Children) {
                        shared.mtime = shared.mtime.max(attr.mtime);
                    }
                    shared.ctime = shared.ctime.max(attr.ctime);
                    *attr = shared;
                }
            }
            projected.insert(attr.ino, attr.clone());
            Ok(())
        };
        for (event, seq) in events.iter_mut().zip(seqs) {
            match event {
                SetAttr { attr } => correct(
                    attr,
                    if groups.bookkeeping.contains(seq) {
                        Change::Children
                    } else if groups.xattr_times.contains(seq) {
                        Change::Xattr
                    } else {
                        Change::Edit
                    },
                )?,
                RenameEntry {
                    old_parent_attr,
                    new_parent_attr,
                    moved_dir_attr,
                    displaced_set_attr,
                    ..
                } => {
                    for attr in old_parent_attr.iter_mut().chain(new_parent_attr.iter_mut()) {
                        correct(attr, Change::Children)?;
                    }
                    if let Some(attr) = moved_dir_attr.as_mut() {
                        // Keep the move's own time until replay resolves
                        // its identity. The raw inode may be a losing alias.
                        let moved_at = attr.ctime;
                        correct(attr, Change::Move)?;
                        attr.ctime = moved_at;
                    }
                    if let Some(attr) = displaced_set_attr.as_mut() {
                        correct(attr, Change::Edit)?;
                    }
                }
                _ => (),
            }
        }
        Ok(())
    }

    // Replay resolves aliases per batch. Use an aborted transaction to
    // advance the base bindings between batches, without touching serving
    // state or creating durable aliases. Within each batch use the actual
    // replay decisions, including dropped merges and rewritten inodes.
    fn projected_bindings(
        &self,
        events: &[MetaEvent],
        widths: &[usize],
    ) -> MetaResult<HashMap<usize, Option<MetaEvent>>> {
        use MetaEvent::*;
        let tx = self.begin_write_txn()?;
        let mut changes = HashMap::new();
        let mut start = 0;
        for &width in widths {
            let end = start + width;
            let batch = &events[start..end];
            let mut sources = super::namespace_merge::ReplaySources::default();
            let canonical = Self::canonicalize_with_sources(&tx, batch, Some(&mut sources))?;
            if end < events.len() {
                Self::apply_replica_events_to_base_in_txn(
                    &tx,
                    canonical.iter().filter(|event| {
                        matches!(
                            event,
                            AddEntry { .. }
                                | RemoveEntry { .. }
                                | RemoveAttr { .. }
                                | RenameEntry { .. }
                        )
                    }),
                    &HashSet::new(),
                    &HashSet::new(),
                )?;
            }
            if let std::borrow::Cow::Owned(rows) = canonical {
                let mut previous = 0;
                for (index, row) in sources.kept.into_iter().zip(rows) {
                    changes.extend((previous..index).map(|i| (start + i, None)));
                    if matches!(
                        row,
                        AddEntry { .. } | RemoveEntry { .. } | RenameEntry { .. }
                    ) {
                        changes.insert(start + index, Some(row));
                    }
                    previous = index + 1;
                }
                changes.extend((previous..width).map(|i| (start + i, None)));
            }
            start = end;
        }
        tx.abort()?;
        Ok(changes)
    }

    pub(crate) fn project_directory_links(
        &self,
        events: &mut [MetaEvent],
        widths: &[usize],
    ) -> MetaResult<()> {
        use MetaEvent::*;
        let rewritten = self.projected_bindings(events, widths)?;
        // Carry only preceding, surviving attributes across batch cuts.
        let mut canonical = HashMap::<Ino, InodeAttr>::new();
        let tx = self.begin_read_txn()?;
        let base = tx.open_table(BASE_DENTRIES_TABLE).map_err(recovery_error)?;
        enum Binding<'a> {
            Set(&'a [u8], &'a DirEntryValue),
            Source(&'a [u8], Ino),
            Remove(&'a [u8]),
        }
        let mut directories = HashMap::<Ino, HashMap<Vec<u8>, Ino>>::new();
        let mut links = |ino: Ino, change: Option<Binding<'_>>| -> MetaResult<u32> {
            use std::collections::hash_map::Entry;
            let names = match directories.entry(ino) {
                Entry::Vacant(slot) => slot.insert(
                    Self::readdir_from_opened_dentry_table(&base, ino)?
                        .into_iter()
                        .filter(|e| e.kind == FileType::Directory)
                        .map(|e| (e.name, e.ino))
                        .collect(),
                ),
                Entry::Occupied(slot) => slot.into_mut(),
            };
            match change {
                Some(Binding::Set(name, entry)) if entry.kind == FileType::Directory => {
                    names.insert(name.to_vec(), entry.ino);
                }
                Some(Binding::Source(name, ino)) if names.get(name) != Some(&ino) => {
                    // A stale or differently spelled source is removed by
                    // inode. Never remove an unrelated case sibling.
                    names.retain(|_, child| *child != ino);
                }
                Some(Binding::Remove(name) | Binding::Source(name, _) | Binding::Set(name, _)) => {
                    names.remove(name);
                }
                None => (),
            }
            Ok(directory_links(names.len()))
        };
        // Apply only this operation's namespace changes before projecting
        // its attributes. A peer can stop after any complete operation.
        let mut start = 0;
        while start < events.len() {
            let end = start
                + crate::shared_metadata::replication::batching::directory_group_len(
                    &events[start..],
                );
            let mut removed = None;
            for (offset, raw) in events[start..end].iter().enumerate() {
                let event = match rewritten.get(&(start + offset)) {
                    Some(None) => continue,
                    Some(Some(event)) => event,
                    None => raw,
                };
                match event {
                    AddEntry {
                        parent,
                        name,
                        entry,
                    } => {
                        links(*parent, Some(Binding::Set(name, entry)))?;
                    }
                    RemoveAttr { ino } => removed = Some(*ino),
                    RemoveEntry { parent, name } => {
                        // Replay retires the inode and then unconditionally
                        // unlinks this exact key, even after replacement.
                        // A dropped alias row never reaches either step.
                        if let Some(ino) = removed {
                            links(*parent, Some(Binding::Source(name, ino)))?;
                        }
                        links(*parent, Some(Binding::Remove(name)))?;
                    }
                    RenameEntry {
                        parent,
                        name,
                        new_parent,
                        new_name,
                        entry,
                        ..
                    } => {
                        links(*parent, Some(Binding::Source(name, entry.ino)))?;
                        links(*new_parent, Some(Binding::Set(new_name, entry)))?;
                    }
                    _ => (),
                }
            }
            let mut correct = |attr: &mut InodeAttr, moved: Option<Ino>| -> MetaResult<()> {
                if attr.kind == FileType::Directory {
                    let ino = moved.unwrap_or(attr.ino);
                    if moved.is_some() {
                        // Replay rewrites only a moved directory's identity.
                        // Keep the raw journal keys, but move the canonical
                        // owner's directory, including its existing children.
                        let previous = match canonical.get(&ino) {
                            Some(prior) => Some(prior.clone()),
                            _ => {
                                let inodes =
                                    tx.open_table(BASE_INODES_TABLE).map_err(recovery_error)?;
                                Self::get_attr_from_opened_table(&inodes, ino)?
                            }
                        };
                        if let Some(mut shared) = previous {
                            shared.ino = attr.ino;
                            shared.parent = attr.parent;
                            shared.ctime = shared.ctime.max(attr.ctime);
                            *attr = shared;
                        }
                    }
                    attr.nlink = links(ino, None)?;
                    canonical.insert(ino, attr.clone());
                }
                Ok(())
            };
            for (offset, event) in events[start..end].iter_mut().enumerate() {
                if matches!(rewritten.get(&(start + offset)), Some(None)) {
                    continue;
                }
                match event {
                    SetAttr { attr } => correct(attr, None)?,
                    RenameEntry {
                        old_parent_attr,
                        new_parent_attr,
                        moved_dir_attr,
                        displaced_set_attr,
                        ..
                    } => {
                        // Replay drops alias parent and displaced attributes.
                        // Only moved_dir_attr can be retargeted to another ino.
                        for attr in [old_parent_attr, new_parent_attr, displaced_set_attr] {
                            if let Some(attr) = attr.as_mut() {
                                correct(attr, None)?;
                            }
                        }
                        if let Some(attr) = moved_dir_attr.as_mut() {
                            let ino = match rewritten.get(&(start + offset)) {
                                Some(Some(RenameEntry {
                                    moved_dir_attr: resolved,
                                    ..
                                })) => resolved.as_ref().as_ref().map_or(attr.ino, |dir| dir.ino),
                                _ => attr.ino,
                            };
                            correct(attr, Some(ino))?;
                        }
                    }
                    _ => (),
                }
            }
            start = end;
        }
        Ok(())
    }

    pub(crate) fn next_attachment_event(tx: &WriteTransaction) -> MetaResult<u64> {
        Ok(tx
            .open_table(COUNTERS_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?
            .get(crate::schema::counters::NEXT_EVENT_SEQ)?
            .map_or(1, |v| v.value()))
    }
}

// Sparse acknowledgements matter only while a conflict pins the normal
// contiguous journal cursor. No ordinary volume creates this table.
const RECOVERY: TableDefinition<u8, &[u8]> = TableDefinition::new("byos_v1_recovery");
use crate::shared_metadata::replication::local_state::LocalEventProgress;

// At most one request can be outstanding under the replication lock.
// A compare-and-swap against H reserves H+1..H+n for exactly this request
// if it wins. Replay also verifies the publisher and encoded batch digest.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct Dispatch {
    pub(crate) version: i64,
    digest: [u8; 32],
    pub(crate) ranges: Vec<LocalEventRange>,
}

impl Dispatch {
    fn digest<'a>(events: impl Iterator<Item = &'a MetaEvent>) -> MetaResult<[u8; 32]> {
        use sha2::{Digest, Sha256};
        let mut digest = Sha256::new();
        for event in events {
            let bytes = crate::events::encode_event(event)?;
            digest.update((bytes.len() as u64).to_le_bytes());
            digest.update(bytes);
        }
        Ok(digest.finalize().into())
    }

    pub(crate) fn matches(&self, events: &[MetaEvent]) -> MetaResult<bool> {
        Ok(Self::digest(events.iter())? == self.digest)
    }
}

fn recovery_error(_: impl std::fmt::Display) -> MetaError {
    MetaError::Storage("cannot verify BYOS journal quarantine".into())
}

impl RedbMetaEngine {
    pub(crate) fn prepare_sparse_dispatch(
        &self,
        head: u64,
        batches: &[crate::shared_metadata::EncodedEventBatch],
        seqs: &[u64],
    ) -> MetaResult<()> {
        if self.attachment_progress()?.quarantined.is_empty() {
            return Ok(());
        }
        let mut keys = seqs.iter().copied();
        let mut proof = Vec::with_capacity(batches.len());
        let mut version = i64::try_from(head).map_err(recovery_error)?;
        for batch in batches {
            version = version.checked_add(1).ok_or(MetaError::TargetChanged)?;
            let mut ranges = Vec::new();
            for _ in &batch.events {
                let start = keys.next().ok_or(MetaError::TargetChanged)?;
                ranges.push(LocalEventRange {
                    start,
                    end: start + 1,
                });
            }
            merge_local_event_ranges(&mut ranges);
            proof.push(Dispatch {
                version,
                ranges,
                digest: Dispatch::digest(batch.events.iter().map(|e| &e.event))?,
            });
        }
        if keys.next().is_some() {
            return Err(MetaError::TargetChanged);
        }
        let bytes = postcard::to_stdvec(&proof).map_err(recovery_error)?;
        let tx = self.begin_write_txn()?;
        tx.open_table(RECOVERY)
            .map_err(recovery_error)?
            .insert(2, bytes.as_slice())?;
        tx.commit()?;
        self.sync_local_metadata()
    }

    pub(crate) fn dispatched_versions(&self) -> MetaResult<Vec<Dispatch>> {
        let tx = self.begin_read_txn()?;
        let table = tx.open_table(RECOVERY).map_err(recovery_error)?;
        let row = table.get(2)?.ok_or(MetaError::TargetChanged)?;
        postcard::from_bytes(row.value()).map_err(recovery_error)
    }

    pub(crate) fn sparse_dispatch(
        tx: &WriteTransaction,
        through: i64,
    ) -> MetaResult<Vec<Dispatch>> {
        let mut table = tx.open_table(RECOVERY).map_err(recovery_error)?;
        let Some(row) = table.get(2)? else {
            return Ok(Vec::new());
        };
        let proof: Vec<Dispatch> = postcard::from_bytes(row.value()).map_err(recovery_error)?;
        drop(row);
        if proof.last().is_some_and(|p| p.version <= through) {
            table.remove(2)?;
        }
        Ok(proof)
    }

    pub(crate) fn attachment_progress(&self) -> MetaResult<LocalEventProgress> {
        let mut progress = LocalEventProgress::default();
        if !cfg!(feature = "test-byos") {
            return Ok(progress);
        }
        let tx = self.begin_read_txn()?;
        let table = match tx.open_table(RECOVERY) {
            Ok(t) => t,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(progress),
            Err(e) => return Err(recovery_error(e)),
        };
        let row = table.get(0)?.ok_or(MetaError::TargetChanged)?;
        let (blocked, completed): (Vec<LocalEventRange>, Vec<LocalEventRange>) =
            postcard::from_bytes(row.value()).map_err(recovery_error)?;
        progress.rejected = blocked.clone();
        progress.held_parent_rows = self.held_parent_rows(&blocked)?;
        progress.quarantined = blocked;
        progress.completed = completed;
        if let Some(bytes) = table.get(1)? {
            progress.local_only_completed =
                postcard::from_bytes(bytes.value()).map_err(recovery_error)?;
        }
        Ok(progress)
    }

    pub(crate) fn save_attachment_progress(
        tx: &WriteTransaction,
        blocked: &[LocalEventRange],
        completed: &[LocalEventRange],
        local_only: &[LocalEventRange],
    ) -> MetaResult<()> {
        let bytes = postcard::to_stdvec(&(blocked, completed)).map_err(recovery_error)?;
        tx.open_table(RECOVERY)
            .map_err(recovery_error)?
            .insert(0, bytes.as_slice())?;
        let local = postcard::to_stdvec(local_only).map_err(recovery_error)?;
        tx.open_table(RECOVERY)
            .map_err(recovery_error)?
            .insert(1, local.as_slice())?;
        Ok(())
    }
}

#[cfg(test)]
#[test]
fn quarantine_operation_boundaries_do_not_join_unrelated_deletes() {
    use MetaEvent::*;
    let rows = vec![
        (
            1,
            RemoveLocalEntry {
                parent: 1,
                name: b"draft".to_vec(),
            },
        ),
        (2, RemoveRegularFileGraph { ino: 10 }),
        (3, RemoveAttr { ino: 10 }),
        (
            4,
            RemoveEntry {
                parent: 2,
                name: b"link".to_vec(),
            },
        ),
    ];
    let groups = Operations::from_journal(&rows);
    assert!(!groups.pairs.contains(&(3, 4)));
    assert!(groups.pairs.contains(&(1, 2)) && groups.pairs.contains(&(2, 3)));
}

#[cfg(test)]
#[test]
fn quarantine_rename_operands_cover_both_parents_and_displacement() {
    let deps = Dependencies::default();
    let rename = MetaEvent::RenameEntry {
        parent: 2,
        name: b"from".to_vec(),
        new_parent: 3,
        new_name: b"to".to_vec(),
        entry: DirEntryValue {
            ino: 4,
            kind: FileType::Directory,
        },
        displaced_set_attr: Box::new(Some(InodeAttr::new_file(5, 3, 0, 0, 0o600))),
        displaced_remove_attr_ino: Some(6),
        moved_dir_attr: Box::new(Some(InodeAttr::new_dir(4, 3, 0, 0, 0o700))),
        old_parent_attr: Box::new(Some(InodeAttr::new_dir(2, 1, 0, 0, 0o700))),
        new_parent_attr: Box::new(Some(InodeAttr::new_dir(3, 1, 0, 0, 0o700))),
    };
    let operands = deps.operands(&rename);
    assert_eq!(operands.names, [slot(2, b"from"), slot(3, b"to")]);
    assert_eq!(
        operands.children.into_iter().collect::<BTreeSet<_>>(),
        BTreeSet::from([4, 5, 6])
    );
    assert_eq!(
        operands.parents.into_iter().collect::<BTreeSet<_>>(),
        BTreeSet::from([2, 3])
    );
}
