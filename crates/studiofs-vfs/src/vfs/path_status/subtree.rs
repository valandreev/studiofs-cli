//! Bounded, iterative diagnostics outside filesystem callbacks.
use super::*;
use studiofs_meta::schema::DirEntry;

/// Default number of visible names including the requested root.
pub const DEFAULT_SUBTREE_NODE_BUDGET: usize = 1_000_000;

/// A visible path component. Parent indices avoid copying every ancestor
/// into every result for deep trees. The root has no parent and an empty name.
#[derive(Debug, Serialize)]
pub struct SubtreeEntry {
    /// Index in the same result.
    pub parent: Option<usize>,
    /// Raw filename.
    pub name: Vec<u8>,
    /// Stable identifier, shared by hard links.
    pub ino: Ino,
    /// Symlinks retain their own type.
    pub kind: FileType,
    /// Publication or exclusion.
    pub status: PathSyncStatus,
    /// Per-inode amounts, repeated for aliases.
    pub bytes: PathByteCounts,
}

/// A single walk. State counts and amounts include tracked inodes once.
#[derive(Debug, Serialize)]
pub struct SubtreeStatus {
    /// One entry per visible path, including skipped roots.
    pub entries: Vec<SubtreeEntry>,
    /// Distinct inodes, including exclusions.
    pub unique_inodes: usize,
    /// Excluded inodes. Their descendants are outside the walk.
    pub skipped: usize,
    /// Tracked inodes with outstanding work.
    pub local: usize,
    /// Tracked inodes with publication proof.
    pub synced: usize,
    /// Tracked inodes with sticky failure.
    pub error: usize,
    /// Tracked inodes with missing evidence.
    pub unknown: usize,
    /// Aggregate verdict. Truncation always produces Unknown.
    pub state: PathSyncState,
    /// Sums per inode. Two files can count the same packed object in full.
    pub bytes: PathByteCounts,
    /// More entries existed than the budget allowed.
    pub truncated: bool,
}

fn zero() -> PathByteCounts {
    PathByteCounts {
        logical_bytes: Some(0),
        pending_bytes: Some(0),
        cached_bytes: Some(0),
        ..Default::default()
    }
}

impl SubtreeStatus {
    fn record(&mut self, status: PathSyncStatus, bytes: PathByteCounts) {
        self.unique_inodes += 1;
        if status.excluded_from_barrier() {
            self.skipped += 1;
            return;
        }
        match status.state {
            PathSyncState::Local => self.local += 1,
            PathSyncState::Synced => self.synced += 1,
            PathSyncState::Error => self.error += 1,
            PathSyncState::Unknown => self.unknown += 1,
        }
        let add = |a: Option<u64>, b: Option<u64>| a?.checked_add(b?);
        self.bytes.logical_bytes = add(self.bytes.logical_bytes, bytes.logical_bytes);
        self.bytes.pending_bytes = add(self.bytes.pending_bytes, bytes.pending_bytes);
        self.bytes.cached_bytes = add(self.bytes.cached_bytes, bytes.cached_bytes);
    }
}

impl StudioVfs {
    /// Inspect the local serving view without opening files or issuing read hints.
    pub async fn subtree_status(
        &self,
        root: Ino,
        budget: Option<usize>,
        cancel: &CancellationToken,
    ) -> VfsResult<SubtreeStatus> {
        self.walk_status(root, budget, cancel, true, |_, _| {})
            .await
            .map(|(status, _)| status)
    }

    pub(super) async fn walk_status(
        &self,
        root: Ino,
        budget: Option<usize>,
        cancel: &CancellationToken,
        collect_status: bool,
        mut capture: impl FnMut(Ino, &Observation),
    ) -> VfsResult<(SubtreeStatus, u64)> {
        let limit = budget.unwrap_or(DEFAULT_SUBTREE_NODE_BUDGET);
        let mut out = SubtreeStatus {
            entries: Vec::new(),
            unique_inodes: 0,
            skipped: 0,
            local: 0,
            synced: 0,
            error: 0,
            unknown: 0,
            state: PathSyncState::Unknown,
            bytes: zero(),
            truncated: limit == 0,
        };
        check_cancel(cancel)?;
        self.enforce_public_access(root, AccessLevel::ReadOnly)?;
        if limit == 0 {
            if self.ignored_entry_attr(root).is_none()
                && self.deferred_namespace_attr(root).is_none()
            {
                self.sync_meta().inode_sync_evidence(root, false)?;
            }
            return Ok((out, 0));
        }
        // The barrier waits for admitted creates before pinning the journal.
        // A status walk also includes the current uncommitted namespace.
        let mut deferred = HashMap::<Ino, Vec<DirEntry>>::new();
        if collect_status {
            let ns = self.state.namespace.deferred.inner.lock();
            for (key, &ino) in &ns.entries {
                if let Some(attr) = ns.attrs.get(&ino) {
                    deferred.entry(key.parent).or_default().push(DirEntry {
                        name: key.name.to_vec(),
                        ino,
                        kind: attr.kind,
                    });
                }
            }
        }
        let mut visible = 0;
        let view = self.sync_meta().path_snapshot()?;
        let mut first = HashMap::<Ino, usize>::new();
        let mut queue = std::collections::VecDeque::from([(None, root, Vec::new(), None)]);
        while let Some((parent, ino, name, kind)) = queue.pop_front() {
            check_cancel(cancel)?;
            let index = visible;
            visible += 1;
            if index % 256 == 255 {
                tokio::task::yield_now().await;
            }
            if let Some(&alias) = first.get(&ino) {
                if !collect_status {
                    continue;
                }
                let original = &out.entries[alias];
                out.entries.push(SubtreeEntry {
                    parent,
                    name,
                    ino,
                    kind: original.kind,
                    status: original.status,
                    bytes: original.bytes,
                });
                continue;
            }
            first.insert(ino, index);
            let mut pending = PendingBytes::default();
            let observation = self.observe_in_view(
                ino,
                collect_status.then_some(&mut pending),
                Some(view.as_ref()),
                parent.is_none(),
            );
            let kind = kind
                .or_else(|| observation.attr.as_ref().map(|a| a.kind))
                .ok_or(MetaError::InodeNotFound(ino))?;
            let status = if root == ROOT_INO
                && parent == Some(0)
                && (is_probable_trash_component(&name) || is_blocked_root_macos_metadata(&name))
            {
                PathSyncStatus {
                    state: PathSyncState::Local,
                    detail: Some(PathSyncDetail::LocalOnly),
                }
            } else {
                observation.status()
            };
            if !status.excluded_from_barrier() {
                capture(ino, &observation);
            }
            if collect_status {
                let bytes = self.count_inode_bytes(observation, pending);
                out.record(status, bytes);
                out.entries.push(SubtreeEntry {
                    parent,
                    name,
                    ino,
                    kind,
                    status,
                    bytes,
                });
            } else if status.excluded_from_barrier() {
                out.skipped += 1;
            }
            if kind != FileType::Directory || status.excluded_from_barrier() || out.truncated {
                continue;
            }
            let mut names = HashSet::new();
            let mut acl_error = None;
            let mut enqueue = |entry: DirEntry| {
                if cancel.is_cancelled() || out.truncated || acl_error.is_some() {
                    return false;
                }
                if (ino == ROOT_INO
                    && entry.name == super::super::retained_views::PRIVATE_STORE_NAME)
                    || names.contains(&entry.name)
                {
                    return true;
                }
                if entry.ino < FIRST_IGNORED_INO {
                    match self.acl_rule_for_inode(entry.ino) {
                        Ok(Some(AccessLevel::NoAccess)) => return true,
                        Err(error) => {
                            acl_error = Some(error);
                            return false;
                        }
                        Ok(_) => {}
                    }
                }
                if visible + queue.len() >= limit {
                    out.truncated = true;
                    return false;
                }
                names.insert(entry.name.clone());
                queue.push_back((Some(index), entry.ino, entry.name, Some(entry.kind)));
                true
            };
            view.visit_children(ino, &mut enqueue)?;
            for entry in deferred.remove(&ino).unwrap_or_default() {
                if !enqueue(entry) {
                    break;
                }
            }
            {
                let registry = self.state.metrics.ignored_entries.lock();
                for child in registry.children_by_parent.get(&ino).into_iter().flatten() {
                    if let Some(entry) = registry.by_ino.get(child)
                        && !enqueue(DirEntry {
                            name: entry.name.clone(),
                            ino: *child,
                            kind: entry.attr.kind,
                        })
                    {
                        break;
                    }
                }
            }
            if let Some(error) = acl_error {
                return Err(error);
            }
            tokio::task::yield_now().await;
        }
        check_cancel(cancel)?;
        out.state = if out.truncated {
            PathSyncState::Unknown
        } else if out.error > 0 {
            PathSyncState::Error
        } else if out.unknown > 0 {
            PathSyncState::Unknown
        } else if out.local > 0
            || out
                .entries
                .first()
                .is_some_and(|entry| entry.status.excluded_from_barrier())
        {
            PathSyncState::Local
        } else {
            PathSyncState::Synced
        };
        Ok((out, view.positions()?.0))
    }
}

fn check_cancel(cancel: &CancellationToken) -> VfsResult<()> {
    if cancel.is_cancelled() {
        return Err(std::io::Error::from(std::io::ErrorKind::Interrupted).into());
    }
    Ok(())
}
