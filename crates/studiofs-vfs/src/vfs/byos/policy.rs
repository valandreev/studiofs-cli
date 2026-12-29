use super::*;
use crate::scratch_rules::ScratchClass;

#[derive(Clone, Copy)]
pub(super) struct Slot<'a>(pub(super) Ino, pub(super) &'a [u8]);

// All mutating operations are classified by their complete set of operands.
// Both names and resolved inode identities must be checked before dispatch.
#[cfg_attr(test, derive(Clone, Copy))]
pub(super) enum Operation<'a> {
    Write(Ino),
    Setattr(Ino),
    Setxattr(Ino),
    Removexattr(Ino),
    Create(Slot<'a>),
    Mkdir(Slot<'a>),
    Symlink(Slot<'a>),
    Link(Ino, Slot<'a>),
    Unlink(Slot<'a>),
    Rmdir(Slot<'a>),
    Rename(Slot<'a>, Slot<'a>),
    Flush(Ino),
    Fsync(Ino),
}
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Action {
    Local,
    Done,
}

fn readonly() -> VfsError {
    io(ErrorKind::ReadOnlyFilesystem)
}

pub(super) fn excluded(name: &[u8]) -> bool {
    let folded = key(name);
    matches!(
        folded.as_slice(),
        b".studiofs-retained"
            | b".trash"
            | b".trashes"
            | b"$recycle.bin"
            | b".spotlight-v100"
            | b".fseventsd"
    ) || folded.starts_with(b".trash-")
}

impl<P: Provider> Projection<'_, P> {
    pub(super) fn slot(&self, parent: Ino, name: &[u8]) -> bool {
        parent == self.parent && key(name) == key(self.name.as_bytes())
    }

    fn check_inode(&self, ino: Ino) -> VfsResult<()> {
        if contains(ino) {
            self.epoch()?;
            self.node(ino)?;
            return Err(readonly());
        }
        Ok(())
    }

    fn check_slot(&self, Slot(parent, name): Slot<'_>) -> VfsResult<()> {
        self.check_inode(parent)?;
        if self.slot(parent, name) && !self.retired() {
            self.check_parent()?;
            return Err(readonly());
        }
        Ok(())
    }

    // A newer local entry can be removed or moved away. Keep the active
    // slot reserved against creation and replacement even during a conflict.
    fn check_source(&self, slot: Slot<'_>) -> VfsResult<()> {
        let Slot(parent, name) = slot;
        if self.slot(parent, name) && !self.retired() {
            self.check_parent()?;
            if self.occupied()? {
                self.local_collision(name)?;
                return Ok(());
            }
        }
        self.check_slot(slot)
    }

    // Compare the current tracked ancestry, including equivalent spellings
    // and replacement targets. Never rely on an ACL-filtered listing.
    fn ancestor(&self, Slot(parent, name): Slot<'_>) -> VfsResult<bool> {
        if self.retired() {
            return Ok(false);
        }
        let mut current = self.parent;
        let meta = self.vfs.sync_meta();
        for _ in 0..1024 {
            if current == ROOT_INO {
                return Ok(false);
            }
            let attr = meta.get_attr(current)?;
            if attr.parent == parent {
                let protected = meta
                    .readdir(parent)?
                    .iter()
                    .any(|entry| entry.ino == current && key(&entry.name) == key(name));
                if protected {
                    self.check_parent()?;
                }
                return Ok(protected);
            }
            current = attr.parent;
        }
        Err(readonly())
    }

    fn safe_destination(&self, Slot(parent, name): Slot<'_>) -> VfsResult<bool> {
        if parent >= super::super::FIRST_IGNORED_INO
            || self.vfs.is_scratch_inode(parent)?
            || self.vfs.inode_is_in_private_store(parent)?
            || self.vfs.should_ignore_directory_path(parent, name)
            || self.vfs.should_ignore_regular_file_path(parent, name)
            || self.vfs.reject_private_store_path(parent, name).is_err()
            || self.vfs.classify_new_entry(parent, name, true)? != ScratchClass::Tracked
        {
            return Ok(false);
        }
        let Some(path) = self.vfs.resolve_tracked_directory_path(parent)? else {
            return Ok(false);
        };
        Ok(!excluded(if parent == ROOT_INO {
            name
        } else {
            path.split(|&b| b == b'/').next().unwrap_or_default()
        }))
    }

    pub(super) fn route(&self, op: Operation<'_>) -> VfsResult<Action> {
        use Operation::*;
        match op {
            Flush(ino) | Fsync(ino) if contains(ino) => {
                self.epoch()?;
                self.node(ino)?;
                return Ok(Action::Done);
            }
            Flush(_) | Fsync(_) => {}
            Write(ino) | Setattr(ino) | Setxattr(ino) | Removexattr(ino) => {
                self.check_inode(ino)?
            }
            Create(to) | Mkdir(to) | Symlink(to) => self.check_slot(to)?,
            Link(ino, to) => {
                self.check_inode(ino)?;
                self.check_slot(to)?;
            }
            Unlink(from) | Rmdir(from) => {
                self.check_source(from)?;
                if self.ancestor(from)? {
                    return Err(readonly());
                }
            }
            Rename(from, to) => {
                self.check_source(from)?;
                self.check_slot(to)?;
                if self.ancestor(to)? || (self.ancestor(from)? && !self.safe_destination(to)?) {
                    return Err(readonly());
                }
            }
        }
        Ok(Action::Local)
    }
}
