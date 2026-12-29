//! Shared namespace dispatch. Only the in-memory test fixture installs an index.
use super::*;
use futures::FutureExt;
use registry::{Index, Registry};

type Listing = (Vec<DirEntry>, HashMap<Ino, InodeAttr>);

#[derive(Default)]
pub(in crate::vfs) struct Namespace(std::sync::OnceLock<Arc<dyn Dispatch>>);

pub(in crate::vfs) trait Dispatch: Send + Sync {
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
        self.byos.0.get().cloned()
    }
}

#[cfg(test)]
impl Registry<'_, super::tests::Fake> {
    pub(super) fn install_fixture(&self) {
        assert!(self.vfs.snapshot_roots.is_none());
        assert!(self.vfs.byos.0.set(self.index.clone()).is_ok());
    }
}

// Never block a synchronous metadata callback or start a provider runtime.
impl<P: Provider> Projection<'_, P> {
    fn ready<T>(mut self, op: impl AsyncFnOnce(&Self) -> VfsResult<T>) -> VfsResult<T> {
        self.immediate = true;
        op(&self)
            .now_or_never()
            .unwrap_or(Err(VfsError::WouldBlock))
    }
}

impl<P: Provider> Dispatch for Index<P> {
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
