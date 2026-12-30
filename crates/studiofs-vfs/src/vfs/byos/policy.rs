use super::*;
use crate::scratch_rules::ScratchClass;

#[derive(Clone, Copy)]
pub(super) struct Slot<'a>(pub(super) Ino, pub(super) &'a [u8]);

// All mutating operations are classified by their complete set of operands.
// Both names and resolved inode identities must be checked before dispatch.
#[derive(Clone, Copy)]
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the shared access check refuses the remaining mutations as writes"
    )
)]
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
    folded == crate::vfs::RUNTIME_STATS_FILE_NAME || crate::vfs::reserved_projection_root(&folded)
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

    pub(super) fn check_slot(&self, slot: Slot<'_>) -> VfsResult<()> {
        if self.visible_slot(slot)? {
            return Err(readonly());
        }
        Ok(())
    }

    // Match ordinary lookup for hidden roots, without swallowing ACL errors.
    fn visible_slot(&self, Slot(parent, name): Slot<'_>) -> VfsResult<bool> {
        self.check_inode(parent)?;
        Ok(self.slot(parent, name) && !self.retired() && !self.parent_excluded()?)
    }

    // A newer local entry can be removed or moved away. Keep the active
    // slot reserved against creation and replacement even during a conflict.
    fn check_source(&self, slot: Slot<'_>) -> VfsResult<()> {
        if self.visible_slot(slot)? {
            if !self.occupied()? {
                return Err(readonly());
            }
            self.local_collision(slot.1)?;
        }
        Ok(())
    }

    // Compare the current tracked ancestry, including equivalent spellings
    // and replacement targets. Never rely on an ACL-filtered listing.
    fn ancestor(&self, Slot(parent, name): Slot<'_>) -> VfsResult<bool> {
        self.protects_ancestor(|current, owner| {
            Ok(owner == parent
                && self
                    .vfs
                    .sync_meta()
                    .readdir(parent)?
                    .iter()
                    .any(|entry| entry.ino == current && key(&entry.name) == key(name)))
        })
    }

    // A case-only rename can resolve both spellings to one protected
    // directory. An exact, different sibling must never get this exemption.
    fn same_ancestor(&self, from: Slot<'_>, to: Slot<'_>) -> VfsResult<bool> {
        if from.0 != to.0 || key(from.1) != key(to.1) {
            return Ok(false);
        }
        let meta = self.vfs.sync_meta();
        Ok(
            matches!((meta.lookup(from.0, from.1), meta.lookup(to.0, to.1)),
            (Ok(source), Ok(target)) if source.ino == target.ino),
        )
    }

    // Delete disposition can have only an open inode. Use the same unfiltered
    // ancestry as commit, even when a suspended root is hidden from readdir.
    pub(super) fn protects_ancestor(
        &self,
        matches: impl Fn(Ino, Ino) -> VfsResult<bool>,
    ) -> VfsResult<bool> {
        if self.retired() {
            return Ok(false);
        }
        let mut current = self.parent;
        let meta = self.vfs.sync_meta();
        for _ in 0..1024 {
            if current == ROOT_INO {
                return Ok(false);
            }
            let attr = match meta.get_attr(current) {
                // An excluded directory may already have been removed locally.
                Err(studiofs_meta::MetaError::InodeNotFound(ino)) if ino == self.parent => {
                    return Ok(false);
                }
                result => result?,
            };
            if matches(current, attr.parent)? {
                return Ok(!self.parent_excluded()?);
            }
            current = attr.parent;
        }
        Err(readonly())
    }

    pub(super) fn safe_destination(&self, Slot(parent, name): Slot<'_>) -> VfsResult<bool> {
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
                if self.visible_slot(to)?
                    || (self.ancestor(to)? && !self.same_ancestor(from, to)?)
                    || (self.ancestor(from)? && !self.safe_destination(to)?)
                {
                    return Err(readonly());
                }
            }
        }
        Ok(Action::Local)
    }
}
