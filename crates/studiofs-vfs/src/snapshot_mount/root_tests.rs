use super::{SnapshotCatalogRoots, roots::Node};
use studiofs_meta::snapshot::root_manifest::{Cut, Manifest, Root};
use studiofs_meta::{MetaFormat, MetaFsOps, RedbMetaEngine};

struct Fixture {
    session: SnapshotMountSession,
    pin: Cut,
    proof: SnapshotSha256,
    ordinary: u64,
    config: DataStoreConfig,
}

fn fixture(path: &Path, names: &[&[u8]], legacy: bool) -> Fixture {
    fixture_with_metadata(path, names, legacy, |_| {})
}

fn fixture_with_metadata(
    path: &Path,
    names: &[&[u8]],
    legacy: bool,
    prepare: impl FnOnce(&RedbMetaEngine),
) -> Fixture {
    let now = "2026-08-14T09:00:00Z".parse::<Timestamp>().unwrap();
    let volume = volume(23, "00000000-0000-0000-0000-000000000023");
    let snapshot = snapshot_id(&volume.volume_name, now);
    let at = cut(23, now);
    let pin = Cut {
        snapshot: snapshot.clone(),
        volume: uuid::Uuid::parse_str(&volume.volume_uuid)
            .unwrap()
            .into_bytes(),
        head: at.cut_version(),
        revision: 9,
    };
    let roots = names
        .iter()
        .enumerate()
        .map(|(i, name)| Root {
            parent: 1,
            name: name.to_vec(),
            attachment: [2 + i as u8; 16],
            root: [22 + i as u8; 16],
            generation: 1 + i as u64,
        })
        .collect();
    let manifest = Manifest::capture(pin.clone(), roots).unwrap();
    let proof = digest(&manifest.encode().unwrap());
    valid_snapshot_bytes(path, "base", &volume);
    let db = RedbMetaEngine::open(path.join("base.redb")).unwrap();
    let config = DataStoreConfig::from(&db.get_format_info().unwrap());
    let ordinary = db.create_file(1, b"ordinary", 0, 0, 0o600).unwrap().ino;
    prepare(&db);
    if !legacy {
        db.persist_snapshot_roots(&manifest).unwrap();
    }
    drop(db);
    let bytes = fs::read(path.join("base.redb")).unwrap();
    let session = SnapshotMountSession::new_for_tests(path, now, volume.clone());
    let descriptor = artifact("snapshots/roots.redb", at, &bytes, digest(&bytes));
    session.set_catalog(catalog(
        SnapshotLifecycle::Ready,
        volume,
        snapshot,
        at,
        Some(descriptor),
    ));
    session.put_artifact(bytes);
    if !legacy {
        session.test_jobs.state.lock().pins.insert(
            pin.snapshot.clone(),
            SnapshotCatalogRoots::Required {
                cut: pin.clone(),
                proof,
            },
        );
    }
    Fixture {
        session,
        pin,
        proof,
        ordinary,
        config,
    }
}

impl Fixture {
    fn set_pin(&self, pin: SnapshotCatalogRoots) {
        self.session
            .test_jobs
            .state
            .lock()
            .pins
            .insert(self.pin.snapshot.clone(), pin);
    }
    fn required(&self) -> SnapshotCatalogRoots {
        SnapshotCatalogRoots::Required {
            cut: self.pin.clone(),
            proof: self.proof,
        }
    }
}

#[tokio::test]
async fn snapshot_placeholder_listing_lookup_and_unavailability() {
    let dir = studiofs_test_support::workspace_target_tempdir("snapshot-view-");
    let f = fixture(dir.path(), &["Café".as_bytes(), b"second"], false);
    let mount = f
        .session
        .mount_with_roots(&f.pin.snapshot, "aware")
        .await
        .unwrap();
    let view = mount
        .open_view(
            &f.config,
            dir.path().join("vfs").to_str().unwrap(),
            64 << 20,
            32 << 20,
            crate::VfsConfig::default().try_into().unwrap(),
        )
        .unwrap();
    let parent = Node::Ordinary(1);
    let entries = view.list(parent).unwrap();
    assert_eq!(
        view.lookup(parent, b"ordinary").unwrap(),
        Node::Ordinary(f.ordinary)
    );
    let first = entries
        .iter()
        .find(|e| e.name == "Café".as_bytes())
        .unwrap();
    assert_eq!(first.kind, studiofs_meta::schema::FileType::Directory);
    assert_eq!(
        first.node,
        Node::Unavailable {
            attachment: [2; 16],
            root: [22; 16],
            generation: 1
        }
    );
    assert_eq!(
        view.lookup(parent, "CAFE\u{301}".as_bytes()).unwrap(),
        first.node
    );
    assert_ne!(first.node, view.lookup(parent, b"second").unwrap());
    for err in [
        view.list(first.node).err().unwrap(),
        view.lookup(first.node, b"child").unwrap_err(),
        view.read(first.node, 0, 1).await.unwrap_err(),
    ] {
        assert!(
            matches!(err, crate::VfsError::Io(e) if e.kind() == std::io::ErrorKind::NotConnected)
        );
    }
    // Expiry between the ordinary listing and the parent access check.
    f.session.advance_clock(Duration::from_secs(3600));
    assert!(
        matches!(view.vfs.append_snapshot_roots(1, &mut Vec::new(), &mut Default::default()), Err(crate::VfsError::Meta(MetaError::AccessDenied { principal, .. })) if principal == "snapshot-mount-lease")
    );
    mount.mount.release().await.unwrap();
    assert!(view.lookup(parent, b"second").is_err());
    assert!(view.list(parent).is_err());
}

#[tokio::test]
async fn snapshot_placeholder_rechecks_warm_cache_and_catalog() {
    let dir = studiofs_test_support::workspace_target_tempdir("snapshot-view-");
    let f = fixture(dir.path(), &[b"external"], false);
    let good = f
        .session
        .mount_with_roots(&f.pin.snapshot, "good")
        .await
        .unwrap();
    let second = f
        .session
        .mount_with_roots(&f.pin.snapshot, "second")
        .await
        .unwrap();
    assert_eq!(f.session.download_count(), 1);
    assert!(!second.mount.is_closed());
    f.set_pin(SnapshotCatalogRoots::Required {
        cut: f.pin.clone(),
        proof: digest(b"wrong"),
    });
    assert!(matches!(
        f.session.mount(&f.pin.snapshot, "warm").await,
        Err(super::SnapshotMountError::CacheIntegrity)
    ));
    assert!(
        f.session
            .mount_with_roots(&f.pin.snapshot, "bad")
            .await
            .is_err()
    );
    f.set_pin(SnapshotCatalogRoots::Legacy);
    assert!(
        f.session
            .mount_with_roots(&f.pin.snapshot, "legacy")
            .await
            .is_err()
    );
    for cut in [
        Cut {
            head: f.pin.head + 1,
            ..f.pin.clone()
        },
        Cut {
            volume: [9; 16],
            ..f.pin.clone()
        },
        Cut {
            snapshot: SnapshotId::parse("vol.2026-12-07T10-00-01.000Z").unwrap(),
            ..f.pin.clone()
        },
        Cut {
            revision: f.pin.revision + 1,
            ..f.pin.clone()
        },
    ] {
        f.set_pin(SnapshotCatalogRoots::Required {
            cut,
            proof: f.proof,
        });
        assert!(matches!(
            f.session.mount(&f.pin.snapshot, "wrong-cut").await,
            Err(super::SnapshotMountError::CacheIntegrity)
        ));
    }
    assert_eq!(f.session.download_count(), 1);
    assert!(!good.mount.is_closed());
}

#[tokio::test]
async fn snapshot_placeholder_legacy_and_empty_preserve_ordinary() {
    for legacy in [true, false] {
        let dir = studiofs_test_support::workspace_target_tempdir("snapshot-view-");
        let f = fixture(dir.path(), &[], legacy);
        let mount = f
            .session
            .mount_with_roots(&f.pin.snapshot, "ordinary")
            .await
            .unwrap();
        let view = mount
            .open_view(
                &f.config,
                dir.path().join("vfs").to_str().unwrap(),
                64 << 20,
                32 << 20,
                crate::VfsConfig::default().try_into().unwrap(),
            )
            .unwrap();
        assert!(
            view.list(Node::Ordinary(1))
                .unwrap()
                .iter()
                .all(|e| matches!(e.node, Node::Ordinary(_)))
        );
        assert_eq!(
            view.lookup(Node::Ordinary(1), b"ordinary").unwrap(),
            Node::Ordinary(f.ordinary)
        );
        if legacy {
            let public = f
                .session
                .mount(&f.pin.snapshot, "ordinary-native")
                .await
                .unwrap();
            public.release().await.unwrap();
            f.set_pin(f.required());
            assert!(
                f.session
                    .mount_with_roots(&f.pin.snapshot, "missing")
                    .await
                    .is_err()
            );
        }
    }
}

#[tokio::test]
async fn snapshot_placeholder_rejects_equivalent_names() {
    for names in [
        vec![b"ORDINARY".as_slice()],
        vec![b"A".as_slice(), b"a".as_slice()],
    ] {
        let dir = studiofs_test_support::workspace_target_tempdir("snapshot-view-");
        let f = fixture(dir.path(), &names, false);
        assert!(
            f.session
                .mount_with_roots(&f.pin.snapshot, "conflict")
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn snapshot_placeholder_rejects_synthetic_ordinary_name() {
    let dir = studiofs_test_support::workspace_target_tempdir("snapshot-view-");
    let f = fixture(dir.path(), &[crate::RUNTIME_STATS_FILE_NAME], false);
    assert!(
        f.session
            .mount_with_roots(&f.pin.snapshot, "reserved")
            .await
            .is_err()
    );
}

#[tokio::test]
async fn snapshot_catalog_roots_public_rejects_unpinned_manifest() {
    let dir = studiofs_test_support::workspace_target_tempdir("snapshot-view-");
    let f = fixture(dir.path(), &[b"external"], false);
    f.set_pin(SnapshotCatalogRoots::Legacy);
    assert!(matches!(
        f.session.mount(&f.pin.snapshot, "public").await,
        Err(super::SnapshotMountError::CacheIntegrity)
    ));
}

#[cfg(feature = "test-byos")]
#[tokio::test]
async fn byos_native_snapshot_admits_only_verified_placeholders() {
    for names in [vec![], vec![b"external".as_slice()]] {
        let dir = studiofs_test_support::workspace_target_tempdir("snapshot-view-");
        let f = fixture(dir.path(), &names, false);
        let mount = f.session.mount(&f.pin.snapshot, "native").await.unwrap();
        assert_eq!(mount.roots.is_empty(), names.is_empty());
    }
}

#[cfg(not(feature = "test-byos"))]
#[tokio::test]
async fn snapshot_catalog_roots_public_requires_native_support_even_when_empty() {
    for names in [vec![], vec![b"external".as_slice()]] {
        let dir = studiofs_test_support::workspace_target_tempdir("snapshot-view-");
        let f = fixture(dir.path(), &names, false);
        let error = f
            .session
            .mount(&f.pin.snapshot, "public")
            .await
            .err()
            .expect("required roots must not be omitted");
        assert!(error.to_string().contains("native snapshot root mapping"));
    }
}

fn root_xattr_errors(vfs: &crate::StudioVfs, ino: u64) -> Vec<crate::VfsError> {
    let mut errors = vec![vfs.list_xattrs(ino).unwrap_err()];
    for name in [
        b"security.capability".as_slice(),
        b"user.studiofs.sync_state",
    ] {
        errors.extend([
            vfs.get_xattr(ino, name).unwrap_err(),
            vfs.get_xattr_size(ino, name).unwrap_err(),
            vfs.set_xattr(ino, name, b"value", 0).unwrap_err(),
            vfs.remove_xattr(ino, name).unwrap_err(),
        ]);
    }
    errors
}

#[tokio::test]
async fn snapshot_placeholder_native_vfs() {
    let dir = studiofs_test_support::workspace_target_tempdir("snapshot-native-");
    let f = fixture(dir.path(), &["Café".as_bytes(), b"second"], false);
    let mount = f
        .session
        .mount_with_roots(&f.pin.snapshot, "native-test")
        .await
        .unwrap();
    let view = mount
        .open_view(
            &f.config,
            dir.path().join("vfs").to_str().unwrap(),
            64 << 20,
            32 << 20,
            crate::VfsConfig::default().try_into().unwrap(),
        )
        .unwrap();
    let vfs = &view.vfs;
    let entries = vfs.readdir(1).unwrap();
    let ino = entries
        .iter()
        .find(|e| e.name == "Café".as_bytes())
        .expect("captured directory")
        .ino;
    assert!(!vfs.is_synthesized_ignored_ino(ino));
    assert!(vfs.should_bypass_bridge_entry_cache(ino));
    assert_eq!(ino, crate::vfs::SNAPSHOT_ROOT_START);
    assert_eq!(vfs.lookup(1, b"second").unwrap().ino, ino + 1);
    let resolver = vfs.namespace_resolver(crate::NamespacePathStyle::Windows);
    for _ in 0..2 {
        assert_eq!(resolver.resolve_path_for_mount(r"\Café").unwrap().ino, ino);
    }
    let attr = vfs.lookup(1, "CAFE\u{301}".as_bytes()).unwrap();
    assert_eq!(attr.ino, ino);
    assert_eq!(attr.parent, 1);
    assert_eq!(attr.kind, studiofs_meta::schema::FileType::Directory);
    assert_eq!(vfs.getattr(ino).unwrap(), attr);
    let batch = vfs.readdir_with_attrs(1).unwrap();
    assert!(
        batch
            .iter()
            .any(|e| e.entry.ino == ino && e.attr.as_ref() == Some(&attr))
    );
    assert_eq!(vfs.lookup(1, b"ordinary").unwrap().ino, f.ordinary);
    assert!(
        vfs.open_file(f.ordinary, crate::OpenFlags::RDWR, false)
            .is_err()
    );
    let fh = vfs
        .open_file(f.ordinary, crate::OpenFlags::RDONLY, false)
        .unwrap();
    assert_eq!(
        vfs.read_into_fh(fh, f.ordinary, 0, &mut [0]).await.unwrap(),
        0
    );
    vfs.release_fh(fh).await.unwrap();
    let reopened = mount
        .mount
        .open_vfs(
            &f.config,
            dir.path().join("reopened").to_str().unwrap(),
            64 << 20,
            32 << 20,
            crate::VfsConfig::default().try_into().unwrap(),
        )
        .unwrap();
    assert_eq!(reopened.lookup(1, "Café".as_bytes()).unwrap(), attr);
    assert_eq!(
        vfs.file_data_cache_participation(ino),
        crate::vfs::OsCacheParticipation::Disabled
    );
    assert_eq!(vfs.write_capability_observation(ino), None);
    for err in [
        vfs.check_snapshot_directory(ino).unwrap_err(),
        resolver.resolve_path_for_mount(r"\Café\child").unwrap_err(),
        vfs.lookup(ino, b"child").unwrap_err(),
        vfs.readlink(ino).unwrap_err(),
        vfs.directory_enumeration_observation(ino).err().unwrap(),
        vfs.open_file_with_known_attr(&attr, crate::OpenFlags::RDONLY, false)
            .unwrap_err(),
        vfs.readdir(ino).unwrap_err(),
        vfs.readdir_with_attrs(ino).err().unwrap(),
        vfs.open_file(ino, crate::OpenFlags::RDONLY, false)
            .unwrap_err(),
        vfs.read(ino, 0, 1).await.unwrap_err(),
        vfs.read_into(ino, 0, &mut [0]).await.unwrap_err(),
        vfs.read_into_fh(0, ino, 0, &mut [0]).await.unwrap_err(),
    ]
    .into_iter()
    .chain(root_xattr_errors(vfs.as_ref(), ino))
    {
        assert!(
            matches!(err,crate::VfsError::Io(ref e) if e.kind()==std::io::ErrorKind::NotConnected),
            "{err:?}"
        );
    }
    f.session.advance_clock(Duration::from_secs(3600));
    for err in [
        vfs.getattr(ino).unwrap_err(),
        vfs.check_snapshot_directory(1).unwrap_err(),
        vfs.directory_enumeration_observation(1).err().unwrap(),
        vfs.lookup(1, b"second").unwrap_err(),
        vfs.read(ino, 0, 1).await.unwrap_err(),
    ]
    .into_iter()
    .chain(root_xattr_errors(vfs.as_ref(), ino))
    {
        assert!(
            matches!(err,crate::VfsError::Meta(MetaError::AccessDenied{principal,..}) if principal=="snapshot-mount-lease")
        );
    }
}

#[tokio::test]
async fn snapshot_placeholder_native_rejects_tracked_collision() {
    native_collision(false).await;
}

#[tokio::test]
async fn snapshot_placeholder_native_rejects_scratch_collision() {
    native_collision(true).await;
}

async fn native_collision(scratch: bool) {
    let dir = studiofs_test_support::workspace_target_tempdir("snapshot-collision-");
    let f = fixture_with_metadata(dir.path(), &[b"captured"], false, |db| {
        let ino = 15_u64 << 60;
        if scratch {
            let attr = studiofs_meta::schema::InodeAttr::new_file(ino, 1, 0, 0, 0o600);
            studiofs_meta::MetaEngineCore::create_scratch_entry(db, 1, b"collision", &attr)
                .unwrap();
        } else {
            db.create_file_with_ino(ino, 1, b"collision", 0, 0, 0o600)
                .unwrap();
        }
    });
    assert!(matches!(
        f.session
            .mount_with_roots(&f.pin.snapshot, "collision")
            .await,
        Err(super::SnapshotMountError::CacheIntegrity)
    ));
}

#[tokio::test]
async fn snapshot_placeholder_native_denied_parent_hides_identity() {
    let dir = studiofs_test_support::workspace_target_tempdir("snapshot-acl-");
    let f = fixture_with_metadata(dir.path(), &[b"hidden"], false, |db| {
        studiofs_meta::MetaAcl::set_acl_rule(db, 1, "*", studiofs_meta::AccessLevel::NoAccess)
            .unwrap();
    });
    let mount = f
        .session
        .mount_with_roots(&f.pin.snapshot, "acl")
        .await
        .unwrap();
    let vfs = mount
        .mount
        .open_vfs(
            &f.config,
            dir.path().join("vfs").to_str().unwrap(),
            64 << 20,
            32 << 20,
            crate::VfsConfig::default().try_into().unwrap(),
        )
        .unwrap();
    assert!(vfs.readdir(1).unwrap().is_empty());
    let ino = crate::vfs::SNAPSHOT_ROOT_START;
    for err in [
        vfs.lookup(1, b"hidden").unwrap_err(),
        vfs.getattr(ino).unwrap_err(),
        vfs.read(ino, 0, 1).await.unwrap_err(),
    ]
    .into_iter()
    .chain(root_xattr_errors(vfs.as_ref(), ino))
    {
        assert!(matches!(
            err,
            crate::VfsError::Meta(MetaError::InodeNotFound(1))
        ));
    }
}

#[tokio::test]
async fn snapshot_placeholder_native_rejects_scratch_slot() {
    let dir = studiofs_test_support::workspace_target_tempdir("snapshot-slot-");
    let f = fixture_with_metadata(dir.path(), &[b"captured"], false, |db| {
        let attr = studiofs_meta::schema::InodeAttr::new_file(42, 1, 0, 0, 0o600);
        studiofs_meta::MetaEngineCore::create_scratch_entry(db, 1, b"CAPTURED", &attr).unwrap();
    });
    assert!(matches!(
        f.session.mount_with_roots(&f.pin.snapshot, "scratch").await,
        Err(super::SnapshotMountError::CacheIntegrity)
    ));
}

#[tokio::test]
async fn snapshot_placeholder_native_rejects_reserved_roots() {
    for name in [
        b".StudioFS-retained".as_slice(),
        b".Trash-1000",
        b"$Recycle.Bin",
    ] {
        let dir = studiofs_test_support::workspace_target_tempdir("snapshot-reserved-");
        let f = fixture(dir.path(), &[name], false);
        assert!(matches!(
            f.session
                .mount_with_roots(&f.pin.snapshot, "reserved")
                .await,
            Err(super::SnapshotMountError::CacheIntegrity)
        ));
    }
}
