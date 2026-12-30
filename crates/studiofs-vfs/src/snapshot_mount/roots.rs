//! Internal snapshot projection, admitted only with a durable catalog expectation.
use super::*;
use crate::snapshot_worker::{snapshot_slot_key, validate_snapshot_roots};
use crate::vfs::SNAPSHOT_ROOT_START;
use std::collections::BTreeMap;
use studiofs_meta::schema::{FileType, InodeAttr};
use studiofs_meta::snapshot::root_manifest::{ArtifactRoots, Root};
use studiofs_meta::{MetaEngineCore, MetaInodes};

// The tagged view and numeric bridge share one verified index.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Node {
    Ordinary(u64),
    Unavailable {
        attachment: [u8; 16],
        root: [u8; 16],
        generation: u64,
    },
}

impl Node {
    fn ordinary(self) -> VfsResult<u64> {
        match self {
            Self::Ordinary(ino) => Ok(ino),
            Self::Unavailable { .. } => {
                Err(std::io::Error::from(std::io::ErrorKind::NotConnected).into())
            }
        }
    }
}

pub(crate) struct Entry {
    pub(crate) name: Vec<u8>,
    pub(crate) kind: FileType,
    pub(crate) node: Node,
}

pub(crate) struct VerifiedSnapshot {
    pub(crate) mount: SnapshotMount,
}

#[derive(Default)]
pub(crate) struct RootIndex {
    slots: BTreeMap<u64, BTreeMap<Vec<u8>, usize>>,
    nodes: Vec<(Root, InodeAttr)>,
}

impl RootIndex {
    #[cfg(feature = "test-utils")]
    pub(crate) fn synthetic() -> Self {
        let root = Root {
            parent: 1,
            name: b"offline".to_vec(),
            attachment: [2; 16],
            root: [3; 16],
            generation: 1,
        };
        Self {
            slots: BTreeMap::from([(1, BTreeMap::from([(snapshot_slot_key(&root.name), 0)]))]),
            nodes: vec![(
                root,
                InodeAttr::new_dir(SNAPSHOT_ROOT_START, 1, 0, 0, 0o555),
            )],
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    pub(crate) fn get(&self, ino: u64) -> Option<&(Root, InodeAttr)> {
        self.nodes
            .get(usize::try_from(ino.checked_sub(SNAPSHOT_ROOT_START)?).ok()?)
    }

    pub(crate) fn lookup(&self, parent: u64, name: &[u8]) -> Option<&InodeAttr> {
        let i = *self.slots.get(&parent)?.get(&snapshot_slot_key(name))?;
        Some(&self.nodes[i].1)
    }

    pub(crate) fn children(&self, parent: u64) -> impl Iterator<Item = &(Root, InodeAttr)> {
        self.slots
            .get(&parent)
            .into_iter()
            .flat_map(|slots| slots.values())
            .map(|&i| &self.nodes[i])
    }

    fn node(&self, ino: u64) -> Node {
        self.get(ino)
            .map_or(Node::Ordinary(ino), |(root, _)| root.into())
    }
}

pub(super) enum Target {
    Native,
    Internal,
}

pub(super) fn verify(
    path: &Path,
    catalog: &SnapshotCatalogEntry,
    pin: &SnapshotCatalogRoots,
    target: Target,
) -> Result<RootIndex, SnapshotMountError> {
    let mut index = RootIndex::default();
    let expected = match pin {
        SnapshotCatalogRoots::Legacy => ArtifactRoots::Legacy,
        SnapshotCatalogRoots::Required { cut, proof } => {
            ArtifactRoots::Required { cut, proof: *proof }
        }
    };
    if let ArtifactRoots::Required { cut, .. } = expected
        && (cut.snapshot != catalog.snapshot_id
            || cut.head != catalog.cut.cut_version()
            || uuid::Uuid::parse_str(&catalog.volume.volume_uuid).ok()
                != Some(uuid::Uuid::from_bytes(cut.volume)))
    {
        return Err(SnapshotMountError::CacheIntegrity);
    }
    // Verify every admission, even if a runtime metadata handle is cached.
    let db =
        studiofs_meta::RedbMetaEngine::open_read_only(path).map_err(map_metadata_open_error)?;
    if let Some(manifest) = db
        .read_snapshot_roots(expected)
        .map_err(|_| SnapshotMountError::CacheIntegrity)?
    {
        validate_snapshot_roots(&db, &manifest).map_err(|_| SnapshotMountError::CacheIntegrity)?;
        // Presence is significant even for an explicitly empty manifest.
        if matches!(target, Target::Native) && !cfg!(feature = "test-byos") {
            return Err(SnapshotMountError::NativeRootsUnsupported);
        }
        for root in manifest.roots() {
            // Canonical manifest order is immutable for the lease. Never hash
            // or truncate identities, and never assume imported counters were bounded.
            let i = index.nodes.len();
            let ino = SNAPSHOT_ROOT_START
                .checked_add(i as u64)
                .filter(|&n| n < crate::vfs::SNAPSHOT_ROOT_END)
                .ok_or(SnapshotMountError::CacheIntegrity)?;
            let slot = snapshot_slot_key(&root.name);
            if root.parent >= crate::vfs::FIRST_IGNORED_INO
                || (root.parent == studiofs_meta::ROOT_INO
                    && crate::vfs::reserved_projection_root(&slot))
                || !matches!(db.get_attr(ino), Err(MetaError::InodeNotFound(_)))
                || !matches!(db.get_scratch_attr(ino), Err(MetaError::InodeNotFound(_)))
            {
                return Err(SnapshotMountError::CacheIntegrity);
            }
            index.slots.entry(root.parent).or_default().insert(slot, i);
            index.nodes.push((
                root.clone(),
                InodeAttr::new_dir(ino, root.parent, 0, 0, 0o555),
            ));
        }
    }
    // The VFS merges local scratch children after the ordinary redb listing.
    // Do not let a captured name shadow a child in that second namespace.
    for (&parent, slots) in &index.slots {
        if db
            .readdir_scratch(parent)
            .map_err(|_| SnapshotMountError::CacheIntegrity)?
            .iter()
            .any(|(name, _)| slots.contains_key(&snapshot_slot_key(name)))
        {
            return Err(SnapshotMountError::CacheIntegrity);
        }
    }
    Ok(index)
}

impl From<&Root> for Node {
    fn from(root: &Root) -> Self {
        Self::Unavailable {
            attachment: root.attachment,
            root: root.root,
            generation: root.generation,
        }
    }
}

impl SnapshotMountSession {
    pub(crate) async fn mount_with_roots(
        &self,
        id: &SnapshotId,
        owner: &str,
    ) -> Result<VerifiedSnapshot, SnapshotMountError> {
        self.admit(id, owner.to_owned(), Target::Internal).await
    }
}

pub(crate) struct View<'a> {
    snapshot: &'a VerifiedSnapshot,
    pub(super) vfs: Arc<StudioVfs>,
}

impl VerifiedSnapshot {
    pub(crate) fn open_view(
        &self,
        data: &studiofs_data::DataStoreConfig,
        cache: &str,
        size: u64,
        memory: u64,
        config: VfsConfigValidated,
    ) -> VfsResult<View<'_>> {
        Ok(View {
            snapshot: self,
            vfs: self.mount.open_vfs(data, cache, size, memory, config)?,
        })
    }
}

impl View<'_> {
    pub(crate) fn list(&self, parent: Node) -> VfsResult<Vec<Entry>> {
        let parent = parent.ordinary()?;
        Ok(self
            .vfs
            .readdir(parent)?
            .into_iter()
            .map(|e| Entry {
                name: e.name,
                kind: e.kind,
                node: self.snapshot.mount.roots.node(e.ino),
            })
            .collect())
    }

    pub(crate) fn lookup(&self, parent: Node, name: &[u8]) -> VfsResult<Node> {
        let attr = self.vfs.lookup(parent.ordinary()?, name)?;
        Ok(self.snapshot.mount.roots.node(attr.ino))
    }

    pub(crate) async fn read(&self, node: Node, offset: u64, size: u32) -> VfsResult<bytes::Bytes> {
        self.vfs.read(node.ordinary()?, offset, size).await
    }
}

/// Build a fixed local artifact for bridge tests. Only the writer sees the
/// mutable database. Admission reads back the persisted bytes against the pin.
#[cfg(feature = "test-utils")]
pub(crate) fn bridge_artifact(
    path: &Path,
) -> studiofs_meta::MetaResult<(Arc<studiofs_meta::RedbMetaEngine>, RootIndex)> {
    use studiofs_meta::snapshot::root_manifest::{Cut, Manifest};
    use studiofs_meta::snapshot::{
        SnapshotCreationState, SnapshotCut, SnapshotOrigin, SnapshotRetention,
    };
    use studiofs_meta::{MetaFsOps, RedbMetaEngine};

    let now = Timestamp::UNIX_EPOCH;
    let mut format = studiofs_meta::contract_harness::contract_format_info("bridge");
    format.uuid = uuid::Uuid::from_bytes([1; 16]).to_string();
    let volume = SnapshotVolumeContext::new(1, &format.name, &format.uuid).unwrap();
    let snapshot_id = SnapshotId::from_cut(&format.name, now).unwrap();
    let cut = SnapshotCut::new(1, 7, now).unwrap();
    let pin = Cut {
        snapshot: snapshot_id.clone(),
        volume: [1; 16],
        head: cut.cut_version(),
        revision: 1,
    };
    let manifest = Manifest::capture(
        pin.clone(),
        vec![Root {
            parent: 1,
            name: b"offline".to_vec(),
            attachment: [2; 16],
            root: [3; 16],
            generation: 1,
        }],
    )
    .unwrap();
    let proof = SnapshotSha256::from_bytes(Sha256::digest(manifest.encode().unwrap()).into());
    let db = RedbMetaEngine::open(path)?;
    db.set_format_info(&format)?;
    db.init_root(0, 0)?;
    db.create_file(1, b"ordinary", 0, 0, 0o644)?;
    for i in 0..128 {
        db.create_file(1, format!("page-{i:03}").as_bytes(), 0, 0, 0o644)?;
    }
    db.persist_snapshot_roots(&manifest)?;
    drop(db);

    let catalog = SnapshotCatalogEntry {
        snapshot_id,
        volume,
        cut,
        origin: SnapshotOrigin::Manual,
        lifecycle: SnapshotLifecycle::Ready,
        creation_state: SnapshotCreationState::Completed,
        retention: SnapshotRetention::manual(None).unwrap(),
        ready_at: Some(now),
        expires_at: None,
        artifact: None,
        failure: None,
    };
    let roots = verify(
        path,
        &catalog,
        &SnapshotCatalogRoots::Required { cut: pin, proof },
        Target::Internal,
    )
    .expect("verify synthetic snapshot artifact");
    Ok((Arc::new(RedbMetaEngine::open_read_only(path)?), roots))
}
