//! Shared namespace dispatch over the current set of bindings.
use super::*;
use policy::{Operation, Slot};
use registry::{Index, Registry};

pub(super) type Listing = (Vec<DirEntry>, HashMap<Ino, InodeAttr>);

pub(in crate::vfs) struct Namespace {
    pub(in crate::vfs) rename_commit: parking_lot::Mutex<()>,
    #[cfg(any(test, feature = "test-utils"))]
    metadata: std::sync::OnceLock<Arc<dyn Dispatch>>,
    pub(in crate::vfs) files: std::sync::OnceLock<Files>,
    pub(super) cold: cold::Loader,
    pub(super) control: live::Control,
}

impl Namespace {
    pub(in crate::vfs) fn new(cache_dir: &std::path::Path, cache_size: u64) -> Self {
        Self {
            rename_commit: parking_lot::Mutex::default(),
            #[cfg(any(test, feature = "test-utils"))]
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
    #[cfg(feature = "test-utils")]
    fn notification(
        self: Arc<Self>,
        vfs: &StudioVfs,
        ino: Ino,
        change: ProjectedChange,
    ) -> VfsResult<ProjectedInvalidation>;
    fn check_access(
        self: Arc<Self>,
        vfs: &StudioVfs,
        ino: Ino,
        required: AccessLevel,
    ) -> VfsResult<()>;
    fn check_delete_ancestor(self: Arc<Self>, vfs: &StudioVfs, ino: Ino) -> VfsResult<()>;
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
        #[cfg(any(test, feature = "test-utils"))]
        return self.byos.metadata.get().cloned();
        #[cfg(not(any(test, feature = "test-utils")))]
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

    /// Capture an overwritten inode for adapter bookkeeping. Check both
    /// operands before lookup so even a cold external target stays local.
    /// The rename itself repeats the policy check at commit.
    ///
    /// # Errors
    ///
    /// Propagates namespace protection errors. A missing target is ordinary.
    pub fn lookup_rename_destination(
        &self,
        parent: Ino,
        name: &[u8],
        new_parent: Ino,
        new_name: &[u8],
    ) -> VfsResult<Option<InodeAttr>> {
        if parent == new_parent && name == new_name {
            return Ok(None);
        }
        self.reject_external_mutation(parent)?;
        self.reject_external_mutation(new_parent)?;
        if let Some(index) = self.projections() {
            index.check_rename(self, parent, name, new_parent, new_name)?;
        }
        Ok(self.lookup(new_parent, new_name).ok())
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
    #[cfg(feature = "test-utils")]
    fn notification(
        self: Arc<Self>,
        vfs: &StudioVfs,
        ino: Ino,
        change: ProjectedChange,
    ) -> VfsResult<ProjectedInvalidation> {
        Ok(Registry { vfs, index: self }
            .owner(ino)?
            .notification(change))
    }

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

    fn check_delete_ancestor(self: Arc<Self>, vfs: &StudioVfs, ino: Ino) -> VfsResult<()> {
        let registry = Registry { vfs, index: self };
        for view in registry.views() {
            if view.protects_ancestor(|current, _| Ok(current == ino))? {
                return Err(io(ErrorKind::ReadOnlyFilesystem));
            }
        }
        Ok(())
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

#[cfg(feature = "test-utils")]
mod bridge_fixture {
    use super::*;
    use studiofs_data::store::byos::{Entry, Page};

    // Exercise the real owner index and live policy in native callback tests.
    // No external store, credentials, payload reads or activation path.
    struct Local;

    impl Provider for Local {
        type Cursor = ();
        type Identity = ();

        async fn list_page(&self, directory: &str, _: Option<()>) -> Result<Page<()>, Error> {
            let mut entries = vec![Entry::File("clip".into(), 4)];
            if directory.is_empty() {
                entries.push(Entry::Directory("day".into()));
            }
            Ok(Page {
                entries,
                omitted_invalid: 0,
                invalid_names: Vec::new(),
                next: None,
            })
        }

        async fn stat(&self, _: &str) -> Result<Object<()>, Error> {
            Ok(Object {
                size: 4,
                identity: (),
            })
        }

        async fn read_range_if_match(
            &self,
            _: &(),
            _: std::ops::Range<u64>,
        ) -> Result<bytes::Bytes, Error> {
            Err(Error::AccessDenied)
        }
    }

    impl StudioVfs {
        /// Build a synthetic tree with nested files for paged adapter tests.
        ///
        /// # Panics
        /// Panics when the requested tree exceeds the projection limits.
        pub fn external_tree_for_test(
            &self,
            parent: Ino,
            n: usize,
            change: ProjectedChange,
        ) -> ProjectedInvalidation {
            let b = Binding::new(
                parent,
                "media",
                uuid::Uuid::nil(),
                Identity {
                    attachment: [7; 16],
                    generation: 7,
                },
                Local,
                Lifecycle::Live(Epoch::new(Arc::new(()))),
            )
            .unwrap();
            let mut nodes = b.nodes.lock();
            let d = nodes.intern(b.root, "day1".into(), true).unwrap().attr.ino;
            let mut folder = d;
            for i in 0..n {
                if i % 4096 == 0 {
                    folder = nodes
                        .intern(d, format!("day1/d{}", i / 4096), true)
                        .unwrap()
                        .attr
                        .ino;
                }
                nodes
                    .intern(folder, format!("day1/d{}/f{i}", i / 4096), false)
                    .unwrap();
            }
            drop(nodes);
            let p = Projection {
                vfs: self,
                binding: Arc::new(b),
                immediate: false,
            };
            if change == ProjectedChange::Removed {
                assert!(p.retire_transition(p.identity));
            }
            p.notification(change)
        }

        /// Capture the same provider-free cursor used for a native notification.
        ///
        /// # Errors
        /// Returns an error when the fixture does not own the inode.
        pub fn external_notification_for_test(
            &self,
            ino: Ino,
            change: ProjectedChange,
        ) -> VfsResult<ProjectedInvalidation> {
            self.byos
                .metadata
                .get()
                .ok_or_else(hidden)?
                .clone()
                .notification(self, ino, change)
        }

        /// Install a metadata-only `media` binding for native bridge tests.
        ///
        /// # Errors
        ///
        /// Returns an error if registration fails or a fixture already exists.
        pub fn install_external_fixture_for_test(&self, parent: Ino) -> VfsResult<Ino> {
            let binding = Binding::new(
                parent,
                "media",
                uuid::Uuid::nil(),
                Identity {
                    attachment: [1; 16],
                    generation: 1,
                },
                Local,
                Lifecycle::Live(Epoch::new(Arc::new(()))),
            )?;
            let root = binding.root;
            let index = Index::default().with(Arc::new(binding))?;
            self.byos
                .metadata
                .set(Arc::new(index))
                .map_err(|_| io(ErrorKind::AlreadyExists))?;
            Ok(root)
        }
    }

    #[cfg(test)]
    #[test]
    fn byos_bridge_fixture_exercises_live_namespace_policy() {
        super::super::tests::fixture(async |vfs, parent| {
            let root = vfs.install_external_fixture_for_test(parent).unwrap();
            assert_eq!(vfs.lookup(parent, b"media").unwrap().ino, root);
            let file = vfs.lookup(root, b"clip").unwrap().ino;
            assert_eq!(vfs.readdir_with_attrs(root).unwrap().len(), 2);
            for ino in [root, file] {
                super::super::tests::protected(vfs.reject_external_mutation(ino));
            }
        });
    }
}
