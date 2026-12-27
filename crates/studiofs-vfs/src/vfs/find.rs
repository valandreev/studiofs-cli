//! Live, bounded metadata traversal for a caller-owned diagnostics worker.
use super::namespace::DeferredNamespaceKey;
use super::*;
use studiofs_meta::engine::OrderedChild;

/// Options for a mount-relative traversal.
#[derive(Clone, Copy, Debug, Default)]
pub struct WalkOptions {
    /// Count visible paths including the root. The default and cap are one million.
    pub node_budget: Option<usize>,
    /// The root is at depth zero. Directories at the limit are never opened.
    pub max_depth: Option<u32>,
    #[cfg(test)]
    batch_rows: Option<usize>,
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

fn check_cancel(cancel: &CancellationToken) -> VfsResult<()> {
    if cancel.is_cancelled() {
        return Err(io::Error::from(io::ErrorKind::Interrupted).into());
    }
    Ok(())
}

fn excluded(parent: Ino, name: &[u8]) -> bool {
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

impl StudioVfs {
    fn walk_root(&self, root: &[u8]) -> VfsResult<InodeAttr> {
        self.enforce_public_access(ROOT_INO, AccessLevel::ReadOnly)?;
        let mut attr = self.getattr_unchecked(ROOT_INO)?;
        if root == b"." {
            return Ok(attr);
        }
        for name in root.split(|&b| b == b'/') {
            validate_component(name)?;
            if attr.kind != FileType::Directory || excluded(attr.ino, name) {
                return Err(VfsError::InvalidName("outside searchable namespace".into()));
            }
            attr = self.lookup(attr.ino, name)?;
            if attr.ino >= FIRST_IGNORED_INO || self.is_trash_container_ino(attr.ino)? {
                return Err(MetaError::InodeNotFound(attr.ino).into());
            }
            self.enforce_public_access(attr.ino, AccessLevel::ReadOnly)?;
        }
        Ok(attr)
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
        mut predicate: impl FnMut(&[u8], &[u8], u32, &InodeAttr) -> bool,
        mut sink: impl FnMut(&[WalkEntry]) -> VfsResult<()>,
    ) -> VfsResult<WalkSummary> {
        check_cancel(cancel)?;
        let attr = self.walk_root(root)?;
        let name = root.rsplit(|&b| b == b'/').next().unwrap_or(root);
        let mut walk = Walk::default();
        walk.visit(name, attr, options, &mut predicate);
        // The search root has already consumed the first row.
        let mut rows = 1;
        let limit = READ_ROWS;
        #[cfg(test)]
        let limit = options.batch_rows.unwrap_or(limit);
        loop {
            check_cancel(cancel)?;
            if !walk.stack.is_empty() && rows < limit {
                self.walk_batch(&mut walk, options, cancel, &mut predicate, limit - rows)?;
            }
            check_cancel(cancel)?;
            if !walk.matches.is_empty() {
                sink(&walk.matches)?;
                walk.matches.clear();
                walk.path_bytes = 0;
            }
            check_cancel(cancel)?;
            if walk.summary.truncated || walk.stack.is_empty() {
                return Ok(walk.summary);
            }
            rows = 0;
        }
    }

    fn walk_batch(
        &self,
        walk: &mut Walk,
        options: WalkOptions,
        cancel: &CancellationToken,
        predicate: &mut impl FnMut(&[u8], &[u8], u32, &InodeAttr) -> bool,
        mut remaining: usize,
    ) -> VfsResult<()> {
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
        let mut resumed = walk.stack.len();
        // Only directories retained across a refresh need a new access check.
        // Fresh descendants have inherited a readable parent in this view.
        'dirs: while let Some(dir) = walk.stack.last() {
            check_cancel(cancel)?;
            let parent = dir.ino;
            let path_len = dir.path_len;
            if resumed != 0 && walk.stack.len() <= resumed {
                resumed -= 1;
                self.enforce_public_access(parent, AccessLevel::ReadOnly)?;
            }
            let after = &dir.after;
            let stored = view.ordered_children(parent, after, &self.acl_principal)?;
            let children = merge_pending(stored, &pending, parent, after);
            for row in children {
                check_cancel(cancel)?;
                let row = row?;
                let Some(dir) = walk.stack.last_mut() else {
                    break;
                };
                dir.after.clone_from(&row.name);
                remaining -= 1;
                let old_depth = walk.stack.len();
                if let Some(attr) = row.attr
                    && attr.ino < FIRST_IGNORED_INO
                    && row.access != Some(AccessLevel::NoAccess)
                    && !excluded(parent, &row.name)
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
