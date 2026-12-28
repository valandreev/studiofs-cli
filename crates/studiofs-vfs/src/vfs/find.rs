//! Live, bounded metadata traversal for a caller-owned diagnostics worker.
use super::namespace::DeferredNamespaceKey;
use super::*;
use studiofs_meta::engine::{OrderedChild, PathReadSnapshot};

/// Options for a mount-relative traversal.
#[derive(Clone, Copy, Debug, Default)]
pub struct WalkOptions {
    /// Count visible paths including the root. The default and cap are one million.
    pub node_budget: Option<usize>,
    /// The root is at depth zero. Directories at the limit are never opened.
    pub max_depth: Option<u32>,
    #[cfg(test)]
    pub(super) batch_rows: Option<usize>,
}

/// An owned match. No redb or VFS guards survive into the sink.
pub struct WalkEntry {
    /// Raw slash-separated bytes. The selected root is `.`.
    pub rel_path: Vec<u8>,
    /// Visible metadata including the latest local writer state.
    pub attr: InodeAttr,
}

/// Counts paths before and after filtering. Truncation always means partial output.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct WalkSummary {
    pub visited: usize,
    pub matched: usize,
    pub truncated: bool,
}

const READ_ROWS: usize = 4096;
const READ_TIME: Duration = Duration::from_millis(50);
const MATCH_PATH_BYTES: usize = 1 << 20;

struct Directory {
    ino: Ino,
    path_len: usize,
    after: Vec<u8>,
}

#[derive(Default)]
struct Walk {
    // The selected directory may itself be below a moved or hidden ancestor.
    scope: Vec<(Vec<u8>, Ino)>,
    stack: Vec<Directory>,
    path: Vec<u8>,
    summary: WalkSummary,
    matches: Vec<WalkEntry>,
    path_bytes: usize,
}

impl Walk {
    fn visit(
        &mut self,
        name: &[u8],
        attr: InodeAttr,
        options: WalkOptions,
        predicate: &mut impl FnMut(&[u8], &[u8], u32, &InodeAttr) -> bool,
    ) {
        let budget = options
            .node_budget
            .unwrap_or(DEFAULT_SUBTREE_NODE_BUDGET)
            .min(DEFAULT_SUBTREE_NODE_BUDGET);
        if self.summary.visited >= budget {
            self.summary.truncated = true;
            return;
        }
        let depth = self.stack.len() as u32;
        let descend =
            attr.kind == FileType::Directory && options.max_depth.is_none_or(|d| depth < d);
        let ino = attr.ino;
        self.summary.visited += 1;
        let rel = if depth == 0 {
            b".".as_slice()
        } else {
            &self.path
        };
        if predicate(name, rel, depth, &attr) {
            self.summary.matched += 1;
            self.path_bytes += rel.len();
            self.matches.push(WalkEntry {
                rel_path: rel.to_vec(),
                attr,
            });
        }
        if descend {
            self.stack.push(Directory {
                ino,
                path_len: self.path.len(),
                after: Vec::new(),
            });
        }
    }
}

pub(super) fn excluded(parent: Ino, name: &[u8]) -> bool {
    parent == ROOT_INO
        && (is_probable_trash_component(name)
            || is_blocked_root_macos_metadata(name)
            || name == retained_views::PRIVATE_STORE_NAME
            || name == RUNTIME_STATS_FILE_NAME)
}

type Pending = (DeferredNamespaceKey, InodeAttr);

/// Tracked names win over deferred creates, which in turn win over scratch.
/// A tombstone suppresses only the tracked row.
fn merge_pending<'a>(
    stored: impl Iterator<Item = MetaResult<OrderedChild>> + 'a,
    pending: &'a [Pending],
    parent: Ino,
    after: &[u8],
) -> impl Iterator<Item = MetaResult<OrderedChild>> + 'a {
    let start = pending.partition_point(|(k, _)| (k.parent, k.name.as_ref()) <= (parent, after));
    let mut pending = pending[start..]
        .iter()
        .take_while(move |(k, _)| k.parent == parent)
        .peekable();
    let mut stored = stored.peekable();
    std::iter::from_fn(move || {
        let Some((key, attr)) = pending.peek().copied() else {
            return stored.next();
        };
        match stored.peek() {
            Some(Err(_)) => return stored.next(),
            Some(Ok(row)) if row.name.as_slice() < key.name.as_ref() => return stored.next(),
            Some(Ok(row)) if row.name.as_slice() == key.name.as_ref() => {
                if row.attr.is_some() && !row.scratch {
                    pending.next();
                    return stored.next();
                }
                stored.next();
            }
            _ => {}
        }
        pending.next();
        Some(Ok(OrderedChild {
            name: key.name.to_vec(),
            attr: Some(attr.clone()),
            scratch: false,
            access: None,
        }))
    })
}

/// One read generation. Never use ordinary lookup/getattr here: they populate
/// foreground caches and may retire a newer, drained writer incarnation.
struct WalkView<'a> {
    vfs: &'a StudioVfs,
    view: &'a dyn PathReadSnapshot,
    pending: &'a [Pending],
    cancel: &'a CancellationToken,
    trash: Vec<u8>,
}

impl WalkView<'_> {
    fn visible(
        &self,
        parent: Ino,
        name: &[u8],
        ino: Ino,
        access: Option<AccessLevel>,
    ) -> VfsResult<bool> {
        if ino >= FIRST_IGNORED_INO
            || access == Some(AccessLevel::NoAccess)
            || excluded(parent, name)
        {
            return Ok(false);
        }
        if parent == ROOT_INO {
            // The mount also finds its private store and active trash by
            // folded lookup. Do not suppress unrelated case-distinct entries.
            for reserved in [retained_views::PRIVATE_STORE_NAME, &self.trash] {
                if name.eq_ignore_ascii_case(reserved)
                    && self
                        .view
                        .walk_lookup(parent, reserved, &self.vfs.acl_principal, false)?
                        .attr
                        .is_some_and(|a| a.ino == ino)
                {
                    return Ok(false);
                }
            }
        }
        if ino != ROOT_INO {
            self.vfs.enforce_snapshot_mount_fence(ino)?;
        }
        Ok(true)
    }

    fn resolve(
        &self,
        parent: Ino,
        name: &[u8],
        exact: bool,
    ) -> VfsResult<Option<(Vec<u8>, InodeAttr)>> {
        self.vfs.check_walk_cancel(self.cancel)?;
        if excluded(parent, name) || self.vfs.ignored_entry_lookup(parent, name).is_some() {
            return Ok(None);
        }
        let pending = self
            .pending
            .binary_search_by(|(key, _)| (key.parent, key.name.as_ref()).cmp(&(parent, name)))
            .ok()
            .map(|i| &self.pending[i].1);
        let mut row = self.view.walk_lookup(
            parent,
            name,
            &self.vfs.acl_principal,
            exact || pending.is_some(),
        )?;
        if let Some(attr) = pending
            && (row.attr.is_none() || row.scratch)
        {
            row.attr = Some(attr.clone());
            row.scratch = false;
            row.access = None;
        }
        let Some(attr) = row.attr else {
            return Ok(None);
        };
        if !self.visible(parent, &row.name, attr.ino, row.access)? {
            return Ok(None);
        }
        Ok(Some((row.name, self.vfs.walk_attr(attr, row.scratch))))
    }

    fn start(&self, root: &[u8], walk: &mut Walk) -> VfsResult<InodeAttr> {
        let (_, mut attr) = self
            .resolve(ROOT_INO, b".", true)?
            .ok_or(MetaError::InodeNotFound(ROOT_INO))?;
        if root != b"." {
            for name in root.split(|&b| b == b'/') {
                if attr.kind != FileType::Directory {
                    return Err(VfsError::InvalidName("outside searchable namespace".into()));
                }
                let (stored, child) = self
                    .resolve(attr.ino, name, false)?
                    .ok_or_else(|| StudioVfs::ignored_entry_not_found(attr.ino, name))?;
                walk.scope.push((stored, child.ino));
                attr = child;
            }
        }
        Ok(attr)
    }

    fn still_bound(&self, parent: Ino, name: &[u8], ino: Ino) -> VfsResult<bool> {
        Ok(self
            .resolve(parent, name, true)?
            .is_some_and(|(_, attr)| attr.ino == ino && attr.kind == FileType::Directory))
    }

    /// Recheck every raw binding from the volume root in this transaction.
    /// An absent or denied edge prunes its branch. Storage, lifecycle and
    /// snapshot fence errors remain fatal, even when the fence denies access.
    fn resume(&self, walk: &mut Walk) -> VfsResult<()> {
        let mut parent = ROOT_INO;
        if !self.still_bound(parent, b".", ROOT_INO)? {
            walk.stack.clear();
            return Ok(());
        }
        for (name, ino) in &walk.scope {
            if !self.still_bound(parent, name, *ino)? {
                walk.stack.clear();
                return Ok(());
            }
            parent = *ino;
        }
        let mut keep = 1;
        for pair in walk.stack.windows(2) {
            // The parent's exclusive resume key is the child's original name.
            if !self.still_bound(pair[0].ino, &pair[0].after, pair[1].ino)? {
                break;
            }
            keep += 1;
        }
        walk.stack.truncate(keep);
        Ok(())
    }
}

impl StudioVfs {
    fn check_walk_cancel(&self, cancel: &CancellationToken) -> VfsResult<()> {
        if cancel.is_cancelled() || self.is_shutting_down() {
            return Err(io::Error::from(io::ErrorKind::Interrupted).into());
        }
        Ok(())
    }

    /// Synchronous, caller-owned work for a blocking diagnostics worker.
    /// Supply raw mount-relative components separated by '/'. The predicate
    /// receives basename, search-relative path, depth and serving attributes.
    /// The sink may block or fail. No snapshot or synchronous guard crosses it.
    pub fn walk_serving_view(
        &self,
        root: &[u8],
        options: WalkOptions,
        cancel: &CancellationToken,
        predicate: impl FnMut(&[u8], &[u8], u32, &InodeAttr) -> bool,
        mut sink: impl FnMut(&[WalkEntry]) -> VfsResult<()>,
    ) -> VfsResult<WalkSummary> {
        self.walk_scoped(root, options, cancel, predicate, |_, rows| sink(rows))
    }

    // Pass the exact stored scope from this walk, including folded ancestors.
    pub(super) fn walk_scoped(
        &self,
        root: &[u8],
        options: WalkOptions,
        cancel: &CancellationToken,
        mut predicate: impl FnMut(&[u8], &[u8], u32, &InodeAttr) -> bool,
        mut sink: impl FnMut(&[(Vec<u8>, Ino)], &[WalkEntry]) -> VfsResult<()>,
    ) -> VfsResult<WalkSummary> {
        self.check_walk_cancel(cancel)?;
        if root != b"." {
            for name in root.split(|&b| b == b'/') {
                validate_component(name)?;
            }
        }
        let mut walk = Walk::default();
        let limit = READ_ROWS;
        #[cfg(test)]
        let limit = options.batch_rows.unwrap_or(limit);
        loop {
            self.check_walk_cancel(cancel)?;
            self.walk_batch(root, &mut walk, options, cancel, &mut predicate, limit)?;
            self.check_walk_cancel(cancel)?;
            if !walk.matches.is_empty() {
                sink(&walk.scope, &walk.matches)?;
                walk.matches.clear();
                walk.path_bytes = 0;
            }
            self.check_walk_cancel(cancel)?;
            if walk.summary.truncated || walk.stack.is_empty() {
                return Ok(walk.summary);
            }
        }
    }

    fn walk_batch(
        &self,
        root: &[u8],
        walk: &mut Walk,
        options: WalkOptions,
        cancel: &CancellationToken,
        predicate: &mut impl FnMut(&[u8], &[u8], u32, &InodeAttr) -> bool,
        mut remaining: usize,
    ) -> VfsResult<()> {
        self.enforce_metadata_serving_lifecycle()?;
        // A closed lease is fatal even if this generation also hid the root.
        self.enforce_snapshot_mount_fence(ROOT_INO)?;
        // Settlement commits before retiring the pending name. Capture this
        // admission-bounded map first so a create cannot fall between views.
        let pending: Vec<_> = {
            let ns = self.state.namespace.deferred.inner.lock();
            ns.entries
                .iter()
                .filter_map(|(key, ino)| ns.attrs.get(ino).map(|a| (key.clone(), a.clone())))
                .collect()
        };
        let started = Instant::now();
        let view = self.sync_meta().path_snapshot()?;
        let batch = WalkView {
            vfs: self,
            view: &*view,
            pending: &pending,
            cancel,
            trash: self.native_trash_profile().root_name(),
        };
        if walk.summary.visited == 0 {
            let attr = batch.start(root, walk)?;
            let name = walk
                .scope
                .last()
                .map_or_else(|| b".".to_vec(), |(name, _)| name.clone());
            walk.visit(&name, attr, options, predicate);
            remaining -= 1;
            if remaining == 0 || started.elapsed() >= READ_TIME {
                return Ok(());
            }
        } else {
            batch.resume(walk)?;
        }
        'dirs: while let Some(dir) = walk.stack.last() {
            self.check_walk_cancel(cancel)?;
            let parent = dir.ino;
            let path_len = dir.path_len;
            let after = &dir.after;
            let stored = view.ordered_children(parent, after, &self.acl_principal)?;
            let children = merge_pending(stored, &pending, parent, after);
            for row in children {
                self.check_walk_cancel(cancel)?;
                let row = row?;
                let Some(dir) = walk.stack.last_mut() else {
                    break;
                };
                dir.after.clone_from(&row.name);
                remaining -= 1;
                let old_depth = walk.stack.len();
                if let Some(attr) = row.attr
                    && batch.visible(parent, &row.name, attr.ino, row.access)?
                {
                    walk.path.truncate(path_len);
                    if path_len != 0 {
                        walk.path.push(b'/');
                    }
                    walk.path.extend_from_slice(&row.name);
                    let attr = self.walk_attr(attr, row.scratch);
                    walk.visit(&row.name, attr, options, predicate);
                }
                if remaining == 0
                    || started.elapsed() >= READ_TIME
                    || walk.path_bytes >= MATCH_PATH_BYTES
                    || walk.summary.truncated
                {
                    return Ok(());
                }
                if walk.stack.len() > old_depth {
                    continue 'dirs;
                }
            }
            walk.stack.pop();
            if started.elapsed() >= READ_TIME {
                break;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod benchmark;
