//! Only local, interned names are eligible for native invalidation.
use super::*;

/// The namespace transition at a projected directory.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProjectedChange {
    /// A previously hidden or missing root became visible.
    Added,
    /// A local refresh kept the binding visible.
    Modified,
    /// Detach or suspension hid the root.
    Removed,
}

/// A finite, provider-free cursor over paths relative to the projected root.
#[derive(Clone)]
pub struct ProjectedInvalidation {
    /// Stable root inode for this generation.
    pub root: Ino,
    /// Transition to report for this root.
    pub change: ProjectedChange,
    // Keep names alive without retaining the provider, credentials or VFS.
    nodes: Arc<Mutex<Nodes>>,
    after: Ino,
    last: Ino,
}

impl std::fmt::Debug for ProjectedInvalidation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProjectedInvalidation")
            .field("root", &self.root)
            .field("change", &self.change)
            .finish_non_exhaustive()
    }
}

impl ProjectedInvalidation {
    /// Whether the snapshot has names that have not been visited yet.
    pub fn has_more(&self) -> bool {
        self.after < self.last
    }

    /// Copy at most 256 names without resolving a live binding or looking
    /// up a provider. The empty relative path denotes the root. Inodes are
    /// allocated monotonically and interned nodes are never reassigned.
    pub fn next_page(&mut self, limit: usize) -> Vec<(Ino, String, FileType)> {
        use std::ops::Bound::{Excluded, Included};
        let page: Vec<_> = self
            .nodes
            .lock()
            .by_ino
            .range((Excluded(self.after), Included(self.last)))
            .take(limit.min(256))
            .map(|(&ino, node)| (ino, node.path.clone(), node.attr.kind))
            .collect();
        if let Some((ino, ..)) = page.last() {
            self.after = *ino;
        }
        page
    }
}

impl<P: Provider> Binding<P> {
    pub(super) fn notification(&self, change: ProjectedChange) -> ProjectedInvalidation {
        let last = self
            .nodes
            .lock()
            .by_ino
            .last_key_value()
            .map_or(self.root, |(&ino, _)| ino);
        ProjectedInvalidation {
            root: self.root,
            change,
            nodes: self.nodes.clone(),
            after: 0,
            last,
        }
    }
}
