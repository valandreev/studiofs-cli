//! Compute the effect of the pending journal against the replicated base.
//! The replication lock pins H. The backend must still compare H and R.
use super::*;
use crate::events::MetaEvent;
use crate::shared_metadata::byos::{Image, Slot, fold_slot_name};
use crate::shared_metadata::replication::local_state::{LocalEventRange, merge_local_event_ranges};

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

// Depend on the child, not the parent of an ordinary create. Otherwise
// quarantining one file would also quarantine every sibling.
#[derive(Default)]
struct Dependencies {
    inodes: HashSet<Ino>,
    names: BTreeSet<Slot>,
}

impl Dependencies {
    fn operands(event: &MetaEvent) -> (Option<Ino>, Vec<Slot>) {
        use MetaEvent::*;
        match event {
            AddEntry {
                parent,
                name,
                entry,
            } => (Some(entry.ino), vec![slot(*parent, name)]),
            RemoveEntry { parent, name } | RemoveLocalEntry { parent, name } => {
                (None, vec![slot(*parent, name)])
            }
            RenameEntry {
                parent,
                name,
                new_parent,
                new_name,
                entry,
                ..
            } => (
                Some(entry.ino),
                vec![slot(*parent, name), slot(*new_parent, new_name)],
            ),
            _ => (event.primary_ino(), vec![]),
        }
    }

    fn touches(&self, event: &MetaEvent) -> bool {
        if let MetaEvent::SetXattr {
            ino, name, value, ..
        } = event
            && name == crate::trash::RETAINED_RECEIPT_XATTR
            && let Ok(receipt) = crate::trash::decode_retained_entry(*ino, value)
            && self.inodes.contains(&receipt.inode)
        {
            return true;
        }
        let (ino, names) = Self::operands(event);
        ino.is_some_and(|i| self.inodes.contains(&i))
            || names
                .iter()
                .any(|s| self.names.contains(s) || self.inodes.contains(&s.parent))
    }

    fn include(&mut self, event: &MetaEvent) {
        let (ino, names) = Self::operands(event);
        self.inodes.extend(ino);
        self.names.extend(names);
        if let MetaEvent::RenameEntry {
            displaced_remove_attr_ino,
            displaced_set_attr,
            ..
        } = event
        {
            self.inodes.extend(displaced_remove_attr_ino);
            self.inodes.extend(displaced_set_attr.iter().map(|a| a.ino));
        }
    }
}

// Keep the journal records of one namespace mutation together. A parent's
// mtime does not by itself make that directory or its siblings depend on
// the losing operation. See append_create_events and append_rmdir_events.
#[derive(Default)]
struct Operations {
    pairs: Vec<(u64, u64)>,
    bookkeeping: HashSet<u64>,
}

impl Operations {
    fn from_journal(journal: &[(u64, MetaEvent)]) -> Self {
        use MetaEvent::*;
        let mut groups = Self::default();
        let mut rest = journal;
        // Consume one complete writer pattern at a time. In particular a
        // draft's final RemoveAttr can never start a neighbouring rmdir.
        while let Some((start, _)) = rest.first() {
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

fn recovery_error(_: impl std::fmt::Display) -> MetaError {
    MetaError::Storage("cannot verify BYOS journal quarantine".into())
}

impl RedbMetaEngine {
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
        progress.quarantined = blocked;
        progress.completed = completed;
        Ok(progress)
    }

    pub(crate) fn save_attachment_progress(
        tx: &WriteTransaction,
        blocked: &[LocalEventRange],
        completed: &[LocalEventRange],
    ) -> MetaResult<()> {
        let bytes = postcard::to_stdvec(&(blocked, completed)).map_err(recovery_error)?;
        tx.open_table(RECOVERY)
            .map_err(recovery_error)?
            .insert(0, bytes.as_slice())?;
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
