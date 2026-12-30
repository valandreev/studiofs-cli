//! Per-binding overlay of one external prefix. `live` installs bindings only
//! from a verified cut, on volumes whose policy admits them (ADR 0024).

use super::{AccessLevel, FileType, Ino, InodeAttr, ROOT_INO, StudioVfs, VfsError, VfsResult};
use cache::Cache;
use inventory::Inventory;
use parking_lot::Mutex;
use std::{
    collections::HashMap,
    io::ErrorKind,
    sync::{
        Arc,
        atomic::{AtomicU8, AtomicU64, Ordering},
    },
};
use studiofs_data::store::byos::{Error, Object, Provider};
use studiofs_meta::DirEntry;
use unicode_normalization::UnicodeNormalization;

mod cache;
mod cold;
mod inventory;
mod live;
pub use live::{ExternalAttachment, ExternalCredential, ExternalError, ExternalHealth};
mod namespace;
pub(super) use namespace::Namespace;
mod notifications;
pub use notifications::{ProjectedChange, ProjectedInvalidation};
mod policy;
mod read;
mod registry;
#[cfg(test)]
mod tests;

// Prefix 110. Tracked and scratch share the low 63 bits. Ignored allocation
// skips this interval, leaving the high sentinel range for runtime stats.
pub(super) const FIRST: Ino = 6 << 61;
pub(super) const END: Ino = 7 << 61;
pub(super) fn contains(ino: Ino) -> bool {
    (FIRST..END).contains(&ino)
}

fn allocate() -> VfsResult<Ino> {
    static NEXT: AtomicU64 = AtomicU64::new(FIRST);
    NEXT.try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
        (n < END).then_some(n + 1)
    })
    .map_err(|_| io(ErrorKind::StorageFull))
}

fn io(kind: ErrorKind) -> VfsError {
    std::io::Error::from(kind).into()
}
fn hidden() -> VfsError {
    io(ErrorKind::NotFound)
}
fn provider_error(error: Error) -> ErrorKind {
    match error {
        Error::ListingTooLarge => ErrorKind::FileTooLarge,
        Error::NotFound => ErrorKind::NotFound,
        Error::AccessDenied => ErrorKind::PermissionDenied,
        Error::RateLimited => ErrorKind::Other,
        Error::Transport => ErrorKind::NotConnected,
        _ => ErrorKind::InvalidData,
    }
}

#[cfg(test)]
thread_local! { static OCCUPANCY_FALLBACKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

// Use canonical equivalence as well as the volume fold. Never send the
// normalized spelling to the provider.
fn key(name: &[u8]) -> Vec<u8> {
    let normalized = String::from_utf8_lossy(name).nfc().collect::<String>();
    studiofs_meta::fold_dentry_name(normalized.as_bytes()).into_owned()
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Identity {
    attachment: [u8; 16],
    generation: u64,
}

#[derive(Clone)]
struct Node {
    // Shared across stat refreshes, scoped to this inode and binding.
    revalidation: Arc<Mutex<read::Revalidation>>,
    path: String,
    attr: InodeAttr,
}

#[derive(Default)]
struct Nodes {
    membership: Option<registry::Membership>,
    by_path: HashMap<(String, bool), Ino>,
    by_ino: std::collections::BTreeMap<Ino, Node>,
}
impl Nodes {
    fn intern(&mut self, parent: Ino, path: String, dir: bool) -> VfsResult<Node> {
        let key = (path.clone(), dir);
        if let Some(ino) = self.by_path.get(&key) {
            return Ok(self.by_ino[ino].clone());
        }
        // Stable identities are not cache entries. Refuse exhaustion instead
        // of reassigning a number that may still be held by an open handle.
        if self.by_ino.len() >= 65536 || path.len() > 1024 {
            return Err(io(ErrorKind::FileTooLarge));
        }
        let ino = allocate()?;
        let attr = if dir {
            InodeAttr::new_dir(ino, parent, 0, 0, 0o555)
        } else {
            InodeAttr::new_file(ino, parent, 0, 0, 0o444)
        };
        let node = Node {
            path,
            attr,
            revalidation: Arc::default(),
        };
        self.by_path.insert(key, ino);
        self.by_ino.insert(ino, node.clone());
        if let Some(member) = &self.membership {
            member.record(ino);
        }
        Ok(node)
    }
}

enum Lifecycle<I> {
    Live(Arc<Epoch<I>>),
    Suspended(Arc<()>),
    Retired,
}
impl<I> Lifecycle<I> {
    fn live(&self) -> VfsResult<&Arc<Epoch<I>>> {
        match self {
            Self::Live(epoch) => Ok(epoch),
            _ => Err(hidden()),
        }
    }
}

struct Epoch<I> {
    connection: Arc<()>,
    listings: Cache<Inventory>,
    stats: Cache<Object<I>>,
    omissions: Mutex<inventory::Diagnostics>,
}
impl<I> Epoch<I> {
    fn new(connection: Arc<()>) -> Arc<Self> {
        Arc::new(Self {
            connection,
            listings: Cache::default(),
            stats: Cache::default(),
            omissions: Mutex::default(),
        })
    }
}

// Last answer of the provider. Only operations that needed it record one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
enum Contact {
    Unverified,
    Ready,
    Rejected,
    Unreachable,
    Missing,
    Unsupported,
}

struct Report {
    contact: AtomicU8,
}

impl Report {
    fn new(contact: Contact) -> Self {
        Self {
            contact: AtomicU8::new(contact as u8),
        }
    }

    fn record(&self, contact: Contact) {
        self.contact.store(contact as u8, Ordering::Relaxed);
    }

    fn contact(&self) -> Contact {
        use Contact::*;
        let stored = self.contact.load(Ordering::Relaxed);
        [Unverified, Ready, Rejected, Unreachable, Missing]
            .into_iter()
            .find(|contact| *contact as u8 == stored)
            .unwrap_or(Unsupported)
    }

    // Missing, archived or restricted keys say nothing about access to
    // the prefix. Only a listing can establish a source-wide denial.
    fn object(&self, error: Option<&Error>) {
        match error {
            Some(
                Error::NotFound | Error::AccessDenied | Error::VersionChanged | Error::InvalidRange,
            ) => {}
            other => self.listing(other),
        }
    }

    fn listing(&self, error: Option<&Error>) {
        self.record(match error {
            None => Contact::Ready,
            Some(Error::NotFound) => Contact::Missing,
            Some(Error::AccessDenied) => Contact::Rejected,
            Some(Error::RateLimited | Error::Transport) => Contact::Unreachable,
            Some(_) => Contact::Unsupported,
        });
    }
}

struct Projection<'a, P: Provider> {
    vfs: &'a StudioVfs,
    binding: Arc<Binding<P>>,
    immediate: bool,
}

impl<P: Provider> std::ops::Deref for Projection<'_, P> {
    type Target = Binding<P>;
    fn deref(&self) -> &Self::Target {
        &self.binding
    }
}

// A VFS owns bindings. Only an operation borrows the VFS for local authority.
struct Binding<P: Provider> {
    volume: uuid::Uuid,
    parent: Ino,
    name: String,
    identity: Identity,
    root: Ino,
    provider: P,
    gate: studiofs_cache::byos::Attachment,
    nodes: Arc<Mutex<Nodes>>,
    active: Mutex<Lifecycle<P::Identity>>,
    report: Report,
}

impl<P: Provider> Binding<P> {
    fn new(
        parent: Ino,
        name: &str,
        volume: uuid::Uuid,
        identity: Identity,
        provider: P,
        active: Lifecycle<P::Identity>,
    ) -> VfsResult<Self> {
        super::validate_name(name.as_bytes())?;
        let mut nodes = Nodes::default();
        let root = nodes.intern(parent, String::new(), true)?.attr.ino;
        Ok(Self {
            volume,
            parent,
            name: name.into(),
            identity,
            root,
            provider,
            gate: studiofs_cache::byos::Attachment::new(
                volume,
                uuid::Uuid::from_bytes(identity.attachment),
                identity
                    .generation
                    .try_into()
                    .map_err(|_| io(ErrorKind::InvalidInput))?,
            ),
            nodes: Arc::new(Mutex::new(nodes)),
            active: Mutex::new(active),
            report: Report::new(Contact::Unverified),
        })
    }
}

impl<'a, P: Provider> Projection<'a, P> {
    #[cfg(test)]
    fn new(
        vfs: &'a StudioVfs,
        parent: Ino,
        name: &str,
        volume: uuid::Uuid,
        identity: Identity,
        provider: P,
    ) -> VfsResult<Self> {
        let live = Lifecycle::Live(Epoch::new(Arc::new(())));
        let binding = Binding::new(parent, name, volume, identity, provider, live)?;
        let view = Self {
            vfs,
            binding: Arc::new(binding),
            immediate: false,
        };
        view.invalidate_slot(ProjectedChange::Added);
        Ok(view)
    }

    // A local writer may be ahead of the verified cut. Check unfiltered
    // names, even when the conflicting child itself is ACL-hidden. Capture
    // pending names before redb, matching readdir settlement order.
    fn occupied(&self) -> VfsResult<bool> {
        let parent = self.parent;
        let expected = key(self.name.as_bytes());
        let matches = |name: &[u8]| key(name) == expected;
        let pending = self
            .vfs
            .state
            .namespace
            .deferred
            .inner
            .lock()
            .entries
            .keys()
            .any(|k| k.parent == parent && matches(&k.name));
        let ignored = self
            .vfs
            .state
            .metrics
            .ignored_entries
            .lock()
            .by_name
            .keys()
            .any(|(p, name)| *p == parent && matches(name));
        let meta = self.vfs.sync_meta();
        if pending || ignored {
            return Ok(true);
        }
        // A hit proves occupancy. An exact tombstone or visibility filter can
        // hide a live folded alias from lookup, even for ASCII. On a miss,
        // check both listings with the projection's canonical equivalence.
        match meta.lookup(parent, self.name.as_bytes()) {
            Ok(_) => return Ok(true),
            Err(studiofs_meta::MetaError::EntryNotFound { .. }) => {}
            Err(error) => return Err(error.into()),
        }
        #[cfg(test)]
        OCCUPANCY_FALLBACKS.with(|n| n.set(n.get() + 1));
        Ok(meta.readdir(parent)?.iter().any(|e| matches(&e.name))
            || meta
                .readdir_scratch(parent)?
                .iter()
                .any(|(name, _)| matches(name)))
    }

    // Ordinary lookup can fold case. During a collision only dispatch a
    // spelling actually listed by the local namespace, never an alias.
    fn local_collision(&self, name: &[u8]) -> VfsResult<InodeAttr> {
        let entry = self
            .vfs
            .readdir(self.parent)?
            .into_iter()
            .find(|entry| entry.name == name)
            .ok_or_else(hidden)?;
        let attr = self.vfs.lookup_local_component(self.parent, name)?;
        if attr.ino != entry.ino {
            return Err(hidden());
        }
        Ok(attr)
    }

    fn parent_excluded(&self) -> VfsResult<bool> {
        self.vfs
            .enforce_public_access(self.parent, AccessLevel::ReadOnly)?;
        let path = self
            .vfs
            .resolve_tracked_directory_path(self.parent)?
            .ok_or_else(hidden)?;
        let top = if self.parent == ROOT_INO {
            self.name.as_bytes()
        } else {
            path.split(|&b| b == b'/').next().unwrap_or_default()
        };
        Ok(policy::excluded(top))
    }

    fn check_parent(&self) -> VfsResult<()> {
        if self.parent_excluded()? {
            return Err(hidden());
        }
        Ok(())
    }

    fn access(&self) -> VfsResult<()> {
        self.check_parent()?;
        if self.occupied()? {
            return Err(hidden());
        }
        Ok(())
    }

    fn invalidate_slot(&self, change: ProjectedChange) {
        let name = self.name.as_bytes();
        self.vfs
            .bump_namespace_for_parents([self.parent, self.root]);
        self.vfs.dentry_cache_invalidate(self.parent, name);
        self.vfs
            .invalidate_attr_read_cache([self.parent, self.root]);
        if let Some(adapter) = self.vfs.kernel_invalidator() {
            adapter.inval_projected_directory(self.parent, name, self.notification(change));
        }
    }

    // Keep the namespace reserved while replay verifies the cut. Each resume
    // starts a different connection even if the descriptor stayed identical.
    fn suspend_transition(&self) -> (Arc<()>, bool) {
        let ticket = Arc::new(());
        let mut state = self.active.lock();
        let was_live = matches!(*state, Lifecycle::Live(_));
        if !matches!(*state, Lifecycle::Retired) {
            *state = Lifecycle::Suspended(ticket.clone());
        }
        (ticket, was_live)
    }

    #[cfg(test)]
    fn suspend(&self) -> Arc<()> {
        let (ticket, was_live) = self.suspend_transition();
        if was_live {
            self.invalidate_slot(ProjectedChange::Removed);
        }
        ticket
    }

    // Only the latest catch-up can certify the still-reserved slot.
    fn resume_transition(&self, ticket: &Arc<()>, id: Identity) -> bool {
        let mut state = self.active.lock();
        if self.identity != id
            || !matches!(&*state, Lifecycle::Suspended(current) if Arc::ptr_eq(current, ticket))
        {
            return false;
        }
        *state = Lifecycle::Live(Epoch::new(ticket.clone()));
        true
    }

    #[cfg(test)]
    fn resume_verified(&self, ticket: &Arc<()>, id: Identity) -> bool {
        let resumed = self.resume_transition(ticket, id);
        if resumed {
            self.invalidate_slot(ProjectedChange::Added);
        }
        resumed
    }

    fn retired(&self) -> bool {
        matches!(*self.active.lock(), Lifecycle::Retired)
    }

    fn epoch(&self) -> VfsResult<Arc<Epoch<P::Identity>>> {
        self.access()?;
        self.active.lock().live().cloned()
    }

    fn refresh(&self) -> VfsResult<()> {
        self.access()?;
        let mut state = self.active.lock();
        *state = Lifecycle::Live(Epoch::new(state.live()?.connection.clone()));
        drop(state);
        self.invalidate_slot(ProjectedChange::Modified);
        Ok(())
    }

    // Apply an already authorized retirement even if ACLs have since changed.
    fn retire_transition(&self, id: Identity) -> bool {
        let mut state = self.active.lock();
        if self.identity != id || matches!(*state, Lifecycle::Retired) {
            return false;
        }
        *state = Lifecycle::Retired;
        drop(state);
        self.gate.retire();
        true
    }

    #[cfg(test)]
    fn retire(&self, id: Identity) -> bool {
        let retired = self.retire_transition(id);
        if retired {
            self.invalidate_slot(ProjectedChange::Removed);
        }
        retired
    }

    #[cfg(test)]
    async fn reclaim_batch(
        &self,
        cache: &studiofs_cache::byos::RangeCache,
    ) -> std::io::Result<bool> {
        cache.reclaim_retired(&self.gate).await
    }

    async fn run<T>(&self, op: impl AsyncFn(&Epoch<P::Identity>) -> VfsResult<T>) -> VfsResult<T> {
        let mut epoch = self.epoch()?;
        let deadline = tokio::time::Instant::now() + super::REMOTE_OBJECT_IO_TIMEOUT;
        let request = async {
            loop {
                let result = op(&epoch).await;
                self.access()?;
                let state = self.active.lock();
                let live = state.live()?;
                if Arc::ptr_eq(&epoch, live) {
                    return result;
                }
                if !Arc::ptr_eq(&epoch.connection, &live.connection) {
                    return Err(hidden());
                }
                // The synchronous probe hands a miss to the bounded loader.
                // Even a loop of immediately-ready hits must obey the deadline.
                if self.immediate {
                    return Err(VfsError::WouldBlock);
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err(io(ErrorKind::TimedOut));
                }
                epoch = live.clone();
            }
        };
        if self.immediate {
            // Synchronous callers poll once, sometimes outside a runtime.
            request.await
        } else {
            // A local refresh cannot extend the provider deadline.
            let request = Box::pin(request);
            read::PROVIDER_IO
                .scope(false.into(), async {
                    tokio::time::timeout_at(deadline, request)
                        .await
                        .map_err(|_| {
                            if read::PROVIDER_IO.with(std::cell::Cell::get) {
                                self.report.record(Contact::Unreachable);
                            }
                            io(ErrorKind::TimedOut)
                        })?
                })
                .await
        }
    }

    fn node(&self, ino: Ino) -> VfsResult<Node> {
        self.nodes
            .lock()
            .by_ino
            .get(&ino)
            .cloned()
            .ok_or_else(hidden)
    }

    // Check again at each provider boundary. A request already handed to
    // the provider may finish after refresh or retirement.
    fn authorize_request(&self, epoch: &Epoch<P::Identity>) -> Result<(), ErrorKind> {
        self.vfs
            .enforce_public_access(self.parent, AccessLevel::ReadOnly)
            .map_err(|_| ErrorKind::NotFound)?;
        if self
            .active
            .lock()
            .live()
            .is_ok_and(|active| std::ptr::eq(active.as_ref(), epoch))
        {
            Ok(())
        } else {
            Err(ErrorKind::NotFound)
        }
    }

    async fn list(&self, epoch: &Epoch<P::Identity>, dir: &Node) -> VfsResult<Arc<Inventory>> {
        if dir.attr.kind != FileType::Directory {
            return Err(io(ErrorKind::NotADirectory));
        }
        if self.immediate && self.vfs.byos.files.get().is_some() {
            return epoch.listings.ready(dir.attr.ino);
        }
        epoch
            .listings
            .get(dir.attr.ino, async {
                // Keep both LIST and HEAD futures out of the nested lookup
                // state polled on native FUSE stacks. Only cache misses allocate.
                let mut inventory = Box::pin(read::provider_io(inventory::scan(
                    &self.provider,
                    &dir.path,
                    || self.authorize_request(epoch),
                    |error| self.report.listing(error),
                )))
                .await?;
                epoch.omissions.lock().record(&dir.path, &mut inventory);
                Ok(inventory)
            })
            .await
    }

    fn child(&self, parent: &Node, name: &str, dir: bool) -> VfsResult<Node> {
        let path = if parent.path.is_empty() {
            name.into()
        } else {
            format!("{}/{name}", parent.path)
        };
        self.nodes.lock().intern(parent.attr.ino, path, dir)
    }

    // Old inode requests cannot bypass a newly missing or ambiguous ancestor.
    async fn resolve(&self, epoch: &Epoch<P::Identity>, ino: Ino) -> VfsResult<Node> {
        let node = self.node(ino)?;
        let mut current = self.node(self.root)?;
        for name in node.path.split('/').filter(|n| !n.is_empty()) {
            let listing = self.list(epoch, &current).await?;
            let size = listing.children.get(name).ok_or_else(hidden)?;
            current = self.child(&current, name, size.is_none())?;
        }
        if current.attr.ino != ino {
            return Err(hidden());
        }
        Ok(node)
    }

    async fn stat(
        &self,
        epoch: &Epoch<P::Identity>,
        node: &Node,
    ) -> VfsResult<Arc<Object<P::Identity>>> {
        if self.immediate && self.vfs.byos.files.get().is_some() {
            return epoch.stats.ready(node.attr.ino);
        }
        epoch
            .stats
            .get(node.attr.ino, async {
                self.authorize_request(epoch)?;
                let object = Box::pin(read::provider_io(self.provider.stat(&node.path))).await;
                if matches!(object, Err(Error::NotFound | Error::AccessDenied))
                    && self
                        .active
                        .lock()
                        .live()
                        .is_ok_and(|live| std::ptr::eq(live.as_ref(), epoch))
                {
                    // Failed stats are never reused by Cache::flight. Also
                    // fence old disk hits if the next HEAD is stale.
                    node.revalidation.lock().reject();
                    if matches!(object, Err(Error::NotFound)) {
                        epoch.listings.invalidate(node.attr.parent);
                    }
                }
                self.report.object(object.as_ref().err());
                object.map_err(provider_error)
            })
            .await
    }

    async fn attributes(&self, epoch: &Epoch<P::Identity>, mut node: Node) -> VfsResult<InodeAttr> {
        if node.attr.kind == FileType::RegularFile {
            let size = self.stat(epoch, &node).await?.size;
            node.attr.size = size;
            node.attr.committed_size = size;
        }
        Ok(node.attr)
    }

    async fn file_stat(
        &self,
        epoch: &Epoch<P::Identity>,
        ino: Ino,
    ) -> VfsResult<Arc<Object<P::Identity>>> {
        let node = self.resolve(epoch, ino).await?;
        if node.attr.kind != FileType::RegularFile {
            return Err(io(ErrorKind::IsADirectory));
        }
        self.stat(epoch, &node).await
    }

    #[cfg(test)]
    async fn read_identity(&self, ino: Ino) -> VfsResult<(Identity, Arc<Object<P::Identity>>)> {
        self.run(async |epoch| Ok((self.identity, self.file_stat(epoch, ino).await?)))
            .await
    }

    async fn getattr(&self, ino: Ino) -> VfsResult<InodeAttr> {
        if !contains(ino) {
            return self.vfs.getattr(ino);
        }
        self.run(async |epoch| {
            self.attributes(epoch, self.resolve(epoch, ino).await?)
                .await
        })
        .await
    }

    async fn lookup(&self, parent: Ino, name: &[u8]) -> VfsResult<InodeAttr> {
        if self.slot(parent, name) {
            if self.retired() || self.parent_excluded()? {
                return self.vfs.lookup_local_component(parent, name);
            }
            if self.occupied()? {
                return self.local_collision(name);
            }
            if name != self.name.as_bytes() {
                return Err(hidden());
            }
            return self.getattr(self.root).await;
        }
        if !contains(parent) {
            return self.vfs.lookup_local_component(parent, name);
        }
        self.run(async |epoch| {
            super::validate_component(name)?;
            let dir = self.resolve(epoch, parent).await?;
            let listing = self.list(epoch, &dir).await?;
            let name = std::str::from_utf8(name).map_err(|_| hidden())?;
            let size = listing.children.get(name).ok_or_else(hidden)?;
            self.attributes(epoch, self.child(&dir, name, size.is_none())?)
                .await
        })
        .await
    }

    #[cfg(test)]
    fn local_entries(&self, parent: Ino) -> VfsResult<Vec<DirEntry>> {
        let mut entries = self.vfs.readdir(parent)?;
        if self.parent == parent
            && self.epoch().is_ok()
            && !entries.iter().any(|e| self.slot(parent, &e.name))
        {
            entries.push(DirEntry {
                name: self.name.as_bytes().to_vec(),
                ino: self.root,
                kind: FileType::Directory,
            });
            entries.sort_by(|a, b| a.name.cmp(&b.name));
        }
        Ok(entries)
    }

    // One listing request answers the entire directory. Sizes come from it
    // unless a warm stat is newer. Opening a file always conditions on a stat.
    async fn entries(&self, ino: Ino, attrs: bool) -> VfsResult<namespace::Listing> {
        self.run(async |epoch| {
            let dir = self.resolve(epoch, ino).await?;
            let inventory = self.list(epoch, &dir).await?;
            let mut entries = Vec::with_capacity(inventory.children.len());
            let mut attributes = HashMap::new();
            for (name, size) in &inventory.children {
                let mut attr = self.child(&dir, name, size.is_none())?.attr;
                entries.push(DirEntry {
                    name: name.as_bytes().to_vec(),
                    ino: attr.ino,
                    kind: attr.kind,
                });
                if attrs {
                    if let Some(size) = size {
                        let warm = epoch.stats.ready(attr.ino);
                        attr.size = warm.map_or(*size, |object| object.size);
                        attr.committed_size = attr.size;
                    }
                    attributes.insert(attr.ino, attr);
                }
            }
            Ok((entries, attributes))
        })
        .await
    }

    #[cfg(test)]
    async fn page(
        &self,
        ino: Ino,
        after: Option<&str>,
        limit: usize,
    ) -> VfsResult<(Vec<DirEntry>, inventory::Omissions)> {
        self.run(async |epoch| {
            let dir = self.resolve(epoch, ino).await?;
            let listing = self.list(epoch, &dir).await?;
            let mut entries = Vec::new();
            for (name, size) in listing
                .children
                .iter()
                .filter(|(n, _)| after.is_none_or(|a| n.as_str() > a))
                .take(limit.min(1024))
            {
                let attr = self.child(&dir, name, size.is_none())?.attr;
                entries.push(DirEntry {
                    name: name.as_bytes().to_vec(),
                    ino: attr.ino,
                    kind: attr.kind,
                });
            }
            Ok((entries, listing.omitted))
        })
        .await
    }
}
