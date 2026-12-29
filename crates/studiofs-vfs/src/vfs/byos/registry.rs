//! One immutable set of verified projections per cut. A change installs a new
//! set that shares the stable inode owners, so running operations keep theirs.
//! This only selects a binding. The projection still checks visibility and
//! authority on each operation.
use super::*;
use std::collections::{BTreeMap, HashSet};

type Owners = Arc<Mutex<HashMap<Ino, u64>>>;

pub(super) struct Membership {
    owners: Owners,
    generation: u64,
}

impl Membership {
    pub(super) fn record(&self, ino: Ino) {
        self.owners.lock().insert(ino, self.generation);
    }
}

pub(super) struct Registry<'a, P: Provider> {
    pub(super) vfs: &'a StudioVfs,
    pub(super) index: Arc<Index<P>>,
}

// Generations are never reused, so an inode of a removed binding cannot
// resolve to its replacement.
pub(super) struct Index<P: Provider> {
    views: BTreeMap<u64, Arc<Binding<P>>>,
    slots: HashMap<(Ino, Vec<u8>), u64>,
    owners: Owners,
}

impl<P: Provider> Default for Index<P> {
    fn default() -> Self {
        Self {
            views: BTreeMap::new(),
            slots: HashMap::new(),
            owners: Owners::default(),
        }
    }
}

impl<P: Provider> Index<P> {
    fn copy(&self) -> Self {
        Self {
            views: self.views.clone(),
            slots: self.slots.clone(),
            owners: self.owners.clone(),
        }
    }

    /// Next set with one more binding. The caller serializes changes.
    pub(super) fn with(&self, binding: Arc<Binding<P>>) -> VfsResult<Self> {
        let generation = binding.identity.generation;
        let slot = (binding.parent, key(binding.name.as_bytes()));
        let mut nodes = binding.nodes.lock();
        if binding.parent >= super::super::FIRST_IGNORED_INO
            || nodes.membership.is_some()
            || matches!(*binding.active.lock(), Lifecycle::Retired)
            || self
                .views
                .values()
                .next()
                .is_some_and(|view| view.volume != binding.volume)
        {
            return Err(io(ErrorKind::InvalidInput));
        }
        if self.slots.contains_key(&slot)
            || self.views.values().any(|view| {
                view.identity.generation == generation
                    || view.identity.attachment == binding.identity.attachment
            })
        {
            return Err(io(ErrorKind::AlreadyExists));
        }
        // Registration consumes the view, so nodes already handed out and
        // nodes interned later share the same stable owner index.
        self.owners
            .lock()
            .extend(nodes.by_ino.keys().map(|&ino| (ino, generation)));
        nodes.membership = Some(Membership {
            owners: self.owners.clone(),
            generation,
        });
        drop(nodes);
        let mut next = self.copy();
        next.slots.insert(slot, generation);
        next.views.insert(generation, binding);
        Ok(next)
    }

    /// Next set without a binding that the caller has already retired.
    pub(super) fn without(&self, generation: u64) -> Self {
        let mut next = self.copy();
        next.views.remove(&generation);
        next.slots.retain(|_, owner| *owner != generation);
        next.owners.lock().retain(|_, owner| *owner != generation);
        next
    }
}

impl<'a, P: Provider> Registry<'a, P> {
    #[cfg(test)]
    pub(super) fn new(views: Vec<Projection<'a, P>>) -> VfsResult<Self> {
        let vfs = views
            .first()
            .ok_or_else(|| io(ErrorKind::InvalidInput))?
            .vfs;
        let mut index = Index::default();
        for view in views {
            if !std::ptr::eq(view.vfs, vfs) {
                return Err(io(ErrorKind::InvalidInput));
            }
            index = index.with(view.binding)?;
        }
        Ok(Self {
            vfs,
            index: Arc::new(index),
        })
    }

    fn view(&self, generation: u64) -> Option<Projection<'a, P>> {
        Some(Projection {
            vfs: self.vfs,
            binding: self.index.views.get(&generation)?.clone(),
            immediate: false,
        })
    }

    pub(super) fn views(&self) -> impl Iterator<Item = Projection<'a, P>> + '_ {
        self.index
            .views
            .keys()
            .filter_map(|&generation| self.view(generation))
    }

    pub(super) fn owner(&self, ino: Ino) -> VfsResult<Projection<'a, P>> {
        let generation = self.index.owners.lock().get(&ino).copied();
        generation
            .and_then(|generation| self.view(generation))
            .ok_or_else(hidden)
    }

    pub(super) fn slot(&self, parent: Ino, name: &[u8]) -> Option<Projection<'a, P>> {
        let generation = self.index.slots.get(&(parent, key(name)))?;
        self.view(*generation).filter(|view| !view.retired())
    }
}

impl<P: Provider> Registry<'_, P> {
    #[cfg(test)]
    pub(super) fn local_entries(&self, parent: Ino) -> VfsResult<Vec<DirEntry>> {
        let mut entries = self.vfs.readdir(parent)?;
        self.append_roots(parent, &mut entries, &mut HashMap::new());
        Ok(entries)
    }

    pub(super) fn append_roots(
        &self,
        parent: Ino,
        entries: &mut Vec<DirEntry>,
        attrs: &mut HashMap<Ino, InodeAttr>,
    ) {
        // Preserve every ordinary spelling. Registration already guarantees
        // unique canonical slots among the roots themselves.
        let local: HashSet<_> = entries.iter().map(|e| key(&e.name)).collect();
        let before = entries.len();
        for view in self.views() {
            if view.parent == parent
                && !local.contains(&key(view.name.as_bytes()))
                && let Ok(node) = view.node(view.root)
                && view.epoch().is_ok()
            {
                attrs.insert(view.root, node.attr);
                entries.push(DirEntry {
                    name: view.name.as_bytes().to_vec(),
                    ino: view.root,
                    kind: FileType::Directory,
                });
            }
        }
        if entries.len() != before {
            entries.sort_by(|a, b| a.name.cmp(&b.name));
        }
    }

    pub(super) fn route(&self, op: policy::Operation<'_>) -> VfsResult<policy::Action> {
        use policy::{Action, Operation::*, Slot};
        // A virtual operand is decisive: only its owner can validate it,
        // and no mutation involving it can be dispatched locally.
        let (first, second) = match op {
            Flush(i) | Fsync(i) | Write(i) | Setattr(i) | Setxattr(i) | Removexattr(i)
            | Create(Slot(i, _)) | Mkdir(Slot(i, _)) | Symlink(Slot(i, _)) | Unlink(Slot(i, _))
            | Rmdir(Slot(i, _)) => (i, None),
            Link(i, Slot(j, _)) | Rename(Slot(i, _), Slot(j, _)) => (i, Some(j)),
        };
        if let Some(ino) = Some(first).into_iter().chain(second).find(|&i| contains(i)) {
            return self.owner(ino)?.route(op);
        }

        // A local source may still replace a different binding or its ancestor.
        for view in self.views() {
            view.route(op)?;
        }
        Ok(Action::Local)
    }
}
