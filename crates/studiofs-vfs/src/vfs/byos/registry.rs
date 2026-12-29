//! One immutable set of verified projections. This only selects a binding.
//! The projection still checks visibility and authority on each operation.
use super::*;
use std::collections::HashSet;

type Owners = Arc<Mutex<HashMap<Ino, usize>>>;

pub(super) struct Membership {
    owners: Owners,
    index: usize,
}

impl Membership {
    pub(super) fn record(&self, ino: Ino) {
        self.owners.lock().insert(ino, self.index);
    }
}

pub(super) struct Registry<'a, P: Provider> {
    pub(super) vfs: &'a StudioVfs,
    pub(super) index: Arc<Index<P>>,
}

pub(super) struct Index<P: Provider> {
    views: Vec<Arc<Binding<P>>>,
    slots: HashMap<(Ino, Vec<u8>), usize>,
    owners: Owners,
}

impl<'a, P: Provider> Registry<'a, P> {
    pub(super) fn new(views: Vec<Projection<'a, P>>) -> VfsResult<Self> {
        let mut slots = HashMap::new();
        let mut attachments = HashSet::new();
        let mut generations = HashSet::new();
        let owners = Owners::default();
        let first = views.first().ok_or_else(|| io(ErrorKind::InvalidInput))?;
        let vfs = first.vfs;
        for (index, view) in views.iter().enumerate() {
            if !std::ptr::eq(view.vfs, vfs)
                || view.volume != first.volume
                || view.parent >= super::super::FIRST_IGNORED_INO
                || view.nodes.lock().membership.is_some()
                || view.retired()
            {
                return Err(io(ErrorKind::InvalidInput));
            }
            if !attachments.insert(view.identity.attachment)
                || !generations.insert(view.identity.generation)
                || slots
                    .insert((view.parent, key(view.name.as_bytes())), index)
                    .is_some()
            {
                return Err(io(ErrorKind::AlreadyExists));
            }
        }
        for (index, view) in views.iter().enumerate() {
            // Registration consumes the views, so nodes already handed out
            // and nodes interned later share the same stable owner index.
            let mut nodes = view.nodes.lock();
            owners
                .lock()
                .extend(nodes.by_ino.keys().map(|&ino| (ino, index)));
            nodes.membership = Some(Membership {
                owners: owners.clone(),
                index,
            });
        }
        Ok(Self {
            vfs,
            index: Arc::new(Index {
                views: views.into_iter().map(|view| view.binding).collect(),
                slots,
                owners,
            }),
        })
    }

    fn view(&self, index: usize) -> Projection<'a, P> {
        Projection {
            vfs: self.vfs,
            binding: self.index.views[index].clone(),
            immediate: false,
        }
    }

    pub(super) fn views(&self) -> impl Iterator<Item = Projection<'a, P>> + '_ {
        (0..self.index.views.len()).map(|index| self.view(index))
    }

    pub(super) fn owner(&self, ino: Ino) -> VfsResult<Projection<'a, P>> {
        let index = self
            .index
            .owners
            .lock()
            .get(&ino)
            .copied()
            .ok_or_else(hidden)?;
        Ok(self.view(index))
    }

    pub(super) fn slot(&self, parent: Ino, name: &[u8]) -> Option<Projection<'a, P>> {
        let index = self.index.slots.get(&(parent, key(name)))?;
        let view = self.view(*index);
        (!view.retired()).then_some(view)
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

    #[cfg(test)]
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
