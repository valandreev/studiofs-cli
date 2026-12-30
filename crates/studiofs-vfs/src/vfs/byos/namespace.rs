//! Shared namespace dispatch over the current set of bindings.
use super::*;
use policy::{Operation, Slot};
use registry::{Index, Registry};

pub(super) type Listing = (Vec<DirEntry>, HashMap<Ino, InodeAttr>);

pub(in crate::vfs) struct Namespace {
    pub(in crate::vfs) rename_commit: parking_lot::Mutex<()>,
    #[cfg(test)]
    metadata: std::sync::OnceLock<Arc<dyn Dispatch>>,
    pub(in crate::vfs) files: std::sync::OnceLock<Files>,
    pub(super) cold: cold::Loader,
    pub(super) control: live::Control,
}

impl Namespace {
    pub(in crate::vfs) fn new(cache_dir: &std::path::Path, cache_size: u64) -> Self {
        Self {
            rename_commit: parking_lot::Mutex::default(),
            #[cfg(test)]
            metadata: std::sync::OnceLock::new(),
            files: std::sync::OnceLock::new(),
            cold: cold::Loader::default(),
            control: live::Control::new(cache_dir, cache_size),
        }
    }
}

pub(in crate::vfs) struct Files {
    pub(super) index: parking_lot::RwLock<Arc<Index<studiofs_data::store::byos::S3>>>,
    pub(super) cache: studiofs_cache::byos::RangeCache,
}

pub(in crate::vfs) trait Dispatch: Send + Sync {
    fn check_access(
        self: Arc<Self>,
        vfs: &StudioVfs,
        ino: Ino,
        required: AccessLevel,
    ) -> VfsResult<()>;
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
        #[cfg(test)]
        return self.byos.metadata.get().cloned();
        #[cfg(not(test))]
        None
    }

    /// Check an adapter-local mutation before a shortcut can acknowledge it
    /// without calling the ordinary VFS write path.
    ///
    /// # Errors
    ///
    /// Visible external inodes are read-only. Hidden or stale ones stay hidden.
    pub fn reject_external_mutation(&self, ino: Ino) -> VfsResult<()> {
        if contains(ino) {
            self.enforce_projected_access(ino, AccessLevel::ReadWrite)?;
        }
        Ok(())
    }

    /// Inherited read access for an external inode. Any other request is refused
    /// here, because every ordinary mutation checks its operands first.
    pub(in crate::vfs) fn enforce_projected_access(
        &self,
        ino: Ino,
        required: AccessLevel,
    ) -> VfsResult<()> {
        let projections = self.projections().ok_or_else(hidden)?;
        projections.check_access(self, ino, required)
    }

    /// Run the final policy check at a namespace commit boundary. Hold the guard
    /// through the local commit and its cache updates, and never across `.await`.
    pub(in crate::vfs) fn projection_commit_guard(
        &self,
        check: impl FnOnce(Arc<dyn Dispatch>) -> VfsResult<()>,
    ) -> VfsResult<Option<parking_lot::MutexGuard<'_, ()>>> {
        if self.projections().is_none() && !self.external_attachments_enabled() {
            return Ok(None);
        }
        let guard = self.byos.rename_commit.lock();
        // A connect can reserve its slot while this waited for the lock.
        self.projections().map_or(Ok(()), check)?;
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

impl<P: Provider + 'static> Dispatch for Index<P> {
    fn check_access(
        self: Arc<Self>,
        vfs: &StudioVfs,
        ino: Ino,
        required: AccessLevel,
    ) -> VfsResult<()> {
        let view = Registry { vfs, index: self }.owner(ino)?;
        if required == AccessLevel::ReadWrite {
            view.route(Operation::Write(ino))?;
        }
        view.epoch()?;
        view.node(ino).map(drop)
    }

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
        let name = name.to_vec();
        Some(view.ready(async move |view| view.lookup(parent, &name).await))
    }

    fn getattr(self: Arc<Self>, vfs: &StudioVfs, ino: Ino) -> VfsResult<InodeAttr> {
        let view = Registry { vfs, index: self }.owner(ino)?;
        view.ready(async move |view| view.getattr(ino).await)
    }

    fn list(self: Arc<Self>, vfs: &StudioVfs, ino: Ino, attrs: bool) -> VfsResult<Listing> {
        let view = Registry { vfs, index: self }.owner(ino)?;
        view.ready(async move |view| view.entries(ino, attrs).await)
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
