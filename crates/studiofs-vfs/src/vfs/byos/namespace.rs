//! Shared namespace dispatch. Only the in-memory test fixture installs an index.
use super::*;
use futures::FutureExt;
use policy::{Operation, Slot};
use registry::{Index, Registry};

type Listing = (Vec<DirEntry>, HashMap<Ino, InodeAttr>);

#[derive(Default)]
pub(in crate::vfs) struct Namespace {
    pub(in crate::vfs) rename_commit: parking_lot::Mutex<()>,
    metadata: std::sync::OnceLock<Arc<dyn Dispatch>>,
    pub(in crate::vfs) files: std::sync::OnceLock<Files>,
}

pub(in crate::vfs) struct Files {
    pub(super) index: parking_lot::RwLock<Arc<Index<studiofs_data::store::byos::S3>>>,
    pub(super) cache: studiofs_cache::byos::RangeCache,
}

pub(in crate::vfs) trait Dispatch: Send + Sync {
    fn check_unlink(self: Arc<Self>, vfs: &StudioVfs, parent: Ino, name: &[u8]) -> VfsResult<()>;
    fn check_rmdir(self: Arc<Self>, vfs: &StudioVfs, parent: Ino, name: &[u8]) -> VfsResult<()>;
    fn check_rename(
        self: Arc<Self>,
        vfs: &StudioVfs,
        parent: Ino,
        name: &[u8],
        new_parent: Ino,
        new_name: &[u8],
    ) -> VfsResult<()>;
    fn check_destination(
        self: Arc<Self>,
        vfs: &StudioVfs,
        parent: Ino,
        name: &[u8],
    ) -> VfsResult<()>;
    fn lookup(
        self: Arc<Self>,
        vfs: &StudioVfs,
        parent: Ino,
        name: &[u8],
    ) -> Option<VfsResult<InodeAttr>>;
    fn getattr(self: Arc<Self>, vfs: &StudioVfs, ino: Ino) -> VfsResult<InodeAttr>;
    fn list(self: Arc<Self>, vfs: &StudioVfs, ino: Ino, attrs: bool) -> VfsResult<Listing>;
    fn append(
        self: Arc<Self>,
        vfs: &StudioVfs,
        parent: Ino,
        entries: &mut Vec<DirEntry>,
        attrs: &mut HashMap<Ino, InodeAttr>,
    );
}

impl StudioVfs {
    pub(in crate::vfs) fn projections(&self) -> Option<Arc<dyn Dispatch>> {
        if self.snapshot_roots.is_some() {
            return None;
        }
        if let Some(files) = self.byos.files.get() {
            return Some(files.index.read().clone());
        }
        self.byos.metadata.get().cloned()
    }

    /// Run the final policy check at a namespace commit boundary. Hold the guard
    /// through the local commit and its cache updates, and never across `.await`.
    pub(in crate::vfs) fn projection_commit_guard(
        &self,
        check: impl FnOnce(Arc<dyn Dispatch>) -> VfsResult<()>,
    ) -> VfsResult<Option<parking_lot::MutexGuard<'_, ()>>> {
        let Some(projections) = self.projections() else {
            return Ok(None);
        };
        let guard = self.byos.rename_commit.lock();
        check(projections)?;
        Ok(Some(guard))
    }
}

#[cfg(test)]
impl Registry<'_, super::tests::Fake> {
    pub(super) fn install_fixture(&self) {
        assert!(self.vfs.snapshot_roots.is_none());
        assert!(self.vfs.byos.metadata.set(self.index.clone()).is_ok());
    }
}

// Never block a synchronous metadata callback or start a provider runtime.
impl<P: Provider> Projection<'_, P> {
    pub(super) fn ready<T>(mut self, op: impl AsyncFnOnce(&Self) -> VfsResult<T>) -> VfsResult<T> {
        self.immediate = true;
        op(&self)
            .now_or_never()
            .unwrap_or(Err(VfsError::WouldBlock))
    }
}

impl<P: Provider> Dispatch for Index<P> {
    fn check_unlink(self: Arc<Self>, vfs: &StudioVfs, parent: Ino, name: &[u8]) -> VfsResult<()> {
        Registry { vfs, index: self }.route(Operation::Unlink(Slot(parent, name)))?;
        Ok(())
    }

    fn check_rmdir(self: Arc<Self>, vfs: &StudioVfs, parent: Ino, name: &[u8]) -> VfsResult<()> {
        Registry { vfs, index: self }.route(Operation::Rmdir(Slot(parent, name)))?;
        Ok(())
    }

    fn check_rename(
        self: Arc<Self>,
        vfs: &StudioVfs,
        parent: Ino,
        name: &[u8],
        new_parent: Ino,
        new_name: &[u8],
    ) -> VfsResult<()> {
        Registry { vfs, index: self }.route(Operation::Rename(
            Slot(parent, name),
            Slot(new_parent, new_name),
        ))?;
        Ok(())
    }

    fn check_destination(
        self: Arc<Self>,
        vfs: &StudioVfs,
        parent: Ino,
        name: &[u8],
    ) -> VfsResult<()> {
        if parent == ROOT_INO && policy::excluded(name) {
            return Ok(());
        }
        let registry = Registry { vfs, index: self };
        if let Some(view) = registry.slot(parent, name) {
            view.check_slot(policy::Slot(parent, name))?;
        }
        Ok(())
    }

    fn lookup(
        self: Arc<Self>,
        vfs: &StudioVfs,
        parent: Ino,
        name: &[u8],
    ) -> Option<VfsResult<InodeAttr>> {
        let registry = Registry { vfs, index: self };
        let view = if contains(parent) {
            match registry.owner(parent) {
                Ok(view) => view,
                Err(error) => return Some(Err(error)),
            }
        } else {
            if parent == ROOT_INO && policy::excluded(name) {
                return None;
            }
            registry.slot(parent, name)?
        };
        Some(view.ready(async |view| view.lookup(parent, name).await))
    }

    fn getattr(self: Arc<Self>, vfs: &StudioVfs, ino: Ino) -> VfsResult<InodeAttr> {
        let view = Registry { vfs, index: self }.owner(ino)?;
        view.ready(async |view| view.getattr(ino).await)
    }

    fn list(self: Arc<Self>, vfs: &StudioVfs, ino: Ino, attrs: bool) -> VfsResult<Listing> {
        let view = Registry { vfs, index: self }.owner(ino)?;
        view.ready(async |view| {
            view.run(async |epoch| {
                let dir = view.resolve(epoch, ino).await?;
                let inventory = view.list(epoch, &dir).await?;
                let mut entries = Vec::with_capacity(inventory.children.len());
                let mut attributes = HashMap::new();
                for (name, size) in &inventory.children {
                    let child = view.child(&dir, name, size.is_none())?;
                    entries.push(DirEntry {
                        name: name.as_bytes().to_vec(),
                        ino: child.attr.ino,
                        kind: child.attr.kind,
                    });
                    if attrs {
                        attributes.insert(child.attr.ino, view.attributes(epoch, child).await?);
                    }
                }
                Ok((entries, attributes))
            })
            .await
        })
    }

    fn append(
        self: Arc<Self>,
        vfs: &StudioVfs,
        parent: Ino,
        entries: &mut Vec<DirEntry>,
        attrs: &mut HashMap<Ino, InodeAttr>,
    ) {
        Registry { vfs, index: self }.append_roots(parent, entries, attrs);
    }
}
