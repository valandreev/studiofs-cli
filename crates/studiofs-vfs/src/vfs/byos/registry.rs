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
    views: Vec<Projection<'a, P>>,
    slots: HashMap<(Ino, Vec<u8>), usize>,
    owners: Owners,
}

impl<'a, P: Provider> Registry<'a, P> {
    pub(super) fn new(mut views: Vec<Projection<'a, P>>) -> VfsResult<Self> {
        let mut slots = HashMap::new();
        let mut attachments = HashSet::new();
        let mut generations = HashSet::new();
        let owners = Owners::default();
        let scope = views.first().map(|p| (p.vfs, p.volume));
        for (index, view) in views.iter_mut().enumerate() {
            if !scope
                .is_some_and(|(vfs, volume)| std::ptr::eq(view.vfs, vfs) && view.volume == volume)
                || view.parent >= super::super::FIRST_IGNORED_INO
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
            // Registration consumes the views, so nodes already handed out
            // and nodes interned later share the same stable owner index.
            let nodes = view.nodes.get_mut();
            owners
                .lock()
                .extend(nodes.by_ino.keys().map(|&ino| (ino, index)));
            nodes.membership = Some(Membership {
                owners: owners.clone(),
                index,
            });
        }
        Ok(Self {
            views,
            slots,
            owners,
        })
    }

    pub(super) fn owner(&self, ino: Ino) -> VfsResult<&Projection<'a, P>> {
        let index = self.owners.lock().get(&ino).copied().ok_or_else(hidden)?;
        Ok(&self.views[index])
    }

    pub(super) fn slot(&self, parent: Ino, name: &[u8]) -> Option<&Projection<'a, P>> {
        let index = self.slots.get(&(parent, key(name)))?;
        let view = &self.views[*index];
        (!view.retired()).then_some(view)
    }
}

#[cfg(test)]
impl<P: Provider> Registry<'_, P> {
    pub(super) fn local_entries(&self, parent: Ino) -> VfsResult<Vec<DirEntry>> {
        let vfs = self.views.first().ok_or_else(hidden)?.vfs;
        let mut entries = vfs.readdir(parent)?;
        // Preserve every ordinary spelling. Registration already guarantees
        // unique canonical slots among the roots themselves.
        let local: HashSet<_> = entries.iter().map(|e| key(&e.name)).collect();
        for view in &self.views {
            if view.parent == parent
                && !local.contains(&key(view.name.as_bytes()))
                && view.epoch().is_ok()
            {
                entries.push(DirEntry {
                    name: view.name.as_bytes().to_vec(),
                    ino: view.root,
                    kind: FileType::Directory,
                });
            }
        }
        entries.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(entries)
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
        for view in &self.views {
            view.route(op)?;
        }
        Ok(Action::Local)
    }
}
