use super::super::{FileType, ROOT_INO, VfsError, tests::make_unstarted_test_vfs};
use super::*;
use policy::{Action, Operation::*, Slot};
use std::sync::atomic::{AtomicUsize, Ordering};
use studiofs_data::store::byos::{Entry, Error, Object, Page};

#[derive(Default)]
struct Fake {
    calls: AtomicUsize,
    stats: AtomicUsize,
    hold: std::sync::atomic::AtomicBool,
    release: tokio::sync::Notify,
    uploaded: std::sync::atomic::AtomicBool,
}
impl Provider for Fake {
    type Cursor = usize;
    type Identity = String;
    async fn list_page(
        &self,
        directory: &str,
        cursor: Option<usize>,
    ) -> Result<Page<usize>, Error> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if self.hold.load(Ordering::Relaxed) {
            self.release.notified().await;
        }
        use Entry::{Directory as D, File as F};
        let (mut entries, next) = match (directory, cursor) {
            ("endless", _) => (vec![], Some(1)),
            ("oversized", _) => ((0..8193).map(|i| F(i.to_string(), 1)).collect(), None),
            ("", None) => (
                vec![
                    F("a".into(), 1),
                    F("é".into(), 1),
                    D("dual".into()),
                    F("bad?".into(), 2),
                ],
                Some(1),
            ),
            ("", Some(1)) => (vec![], Some(2)),
            ("", Some(2)) => (
                vec![
                    F("A".into(), 1),
                    F("e\u{301}".into(), 1),
                    F("dual".into(), 1),
                    F("z".into(), 4),
                    D("dir".into()),
                ],
                None,
            ),
            ("dir", None) => (vec![F("x".into(), 4)], None),
            _ => return Err(Error::Protocol),
        };
        if directory.is_empty() && next.is_none() && self.uploaded.load(Ordering::Relaxed) {
            entries.push(F("new".into(), 5));
            entries.push(F("DIR".into(), 5));
        }
        Ok(Page { entries, next })
    }
    async fn stat(&self, path: &str) -> Result<Object<String>, Error> {
        self.stats.fetch_add(1, Ordering::Relaxed);
        Ok(Object {
            size: 5,
            identity: path.into(),
        })
    }
    async fn read_range_if_match(
        &self,
        _: &String,
        _: std::ops::Range<u64>,
    ) -> Result<bytes::Bytes, Error> {
        unreachable!()
    }
}
fn fixture(test: impl AsyncFnOnce(&StudioVfs, Ino)) {
    let temp = studiofs_test_support::workspace_target_tempdir("byos-");
    let (rt, vfs, _meta) = make_unstarted_test_vfs(&temp, "byos");
    let _guard = rt.enter();
    rt.block_on(async {
        let parent = vfs.mkdir(ROOT_INO, b"parent", 0, 0, 0o755).unwrap().ino;
        test(&vfs, parent).await;
    });
}
fn view(vfs: &StudioVfs, parent: Ino) -> Projection<'_, Fake> {
    Projection::new(
        vfs,
        parent,
        "Mount",
        uuid::Uuid::nil(),
        Identity {
            attachment: [1; 16],
            generation: 1,
        },
        Fake::default(),
    )
    .unwrap()
}
#[test]
fn ignored_allocator_skips_projection() {
    fixture(async |vfs, parent| {
        vfs.state
            .metrics
            .next_ignored_ino
            .store(FIRST - 1, Ordering::Relaxed);
        let alloc = |name: &[u8]| {
            vfs.create_ignored_entry(parent, name, 0, 0, 0o755, FileType::Directory)
                .ino
        };
        assert_eq!(alloc(b"before"), FIRST - 1);
        assert_eq!(alloc(b"after"), END);
        assert!(!vfs.is_synthesized_ignored_ino(FIRST));
        let sentinel = super::super::runtime_stats_surface::RUNTIME_STATS_FILE_INO;
        vfs.state
            .metrics
            .next_ignored_ino
            .store(sentinel - 1, Ordering::Relaxed);
        assert_eq!(alloc(b"last"), sentinel - 1);
        assert_eq!(
            vfs.state.metrics.next_ignored_ino.load(Ordering::Relaxed),
            sentinel
        );
    });
}
#[test]
fn root_and_nested_lookup() {
    fixture(async |vfs, parent| {
        let view = view(vfs, parent);
        let root = view.lookup(parent, b"Mount").await.unwrap();
        assert!((FIRST..END).contains(&root.ino));
        let dir = view.lookup(root.ino, b"dir").await.unwrap();
        assert_eq!(view.lookup(dir.ino, b"x").await.unwrap().size, 5);
    });
}
#[test]
fn collisions_cross_pages() {
    fixture(async |vfs, parent| {
        let view = view(vfs, parent);
        let (page, listing) = view.page(view.root, None, 1).await.unwrap();
        assert_eq!(page[0].name, b"dir");
        let (page, _) = view.page(view.root, Some("dir"), 1).await.unwrap();
        assert_eq!(page[0].name, b"z");
        assert_eq!(
            listing,
            inventory::Omissions {
                invalid: 1,
                ambiguous: 4,
                file_and_directory: 2
            }
        );
        for name in ["dual", "a", "A", "bad?", "Z", "é", "e\u{301}"] {
            assert!(view.lookup(view.root, name.as_bytes()).await.is_err());
        }
        assert_eq!(view.provider.calls.load(Ordering::Relaxed), 3);
    });
}
#[test]
fn root_alias_refuses_removal() {
    fixture(async |vfs, parent| {
        let view = view(vfs, parent);
        assert!(
            matches!(view.route(Rmdir(Slot(parent,b"mOUNT"))),Err(VfsError::Io(e)) if e.kind()==std::io::ErrorKind::ReadOnlyFilesystem)
        );
    });
}
#[test]
fn repeated_scans_share_one_inventory() {
    fixture(async |vfs, parent| {
        let view = view(vfs, parent);
        let (a, b) = tokio::join!(view.page(view.root, None, 5), view.page(view.root, None, 5));
        assert_eq!(a.unwrap().0[0].ino, b.unwrap().0[0].ino);
        assert_eq!(view.provider.calls.load(Ordering::Relaxed), 3);
    });
}
#[test]
fn ancestor_cannot_be_removed() {
    fixture(async |vfs, parent| {
        let view = view(vfs, parent);
        assert!(
            matches!(view.route(Rmdir(Slot(ROOT_INO,b"parent"))),Err(VfsError::Io(e)) if e.kind()==std::io::ErrorKind::ReadOnlyFilesystem)
        );
    });
}

fn protected(result: VfsResult<Action>) {
    assert!(
        matches!(result,Err(VfsError::Io(ref e)) if e.kind()==ErrorKind::ReadOnlyFilesystem),
        "{result:?}"
    );
}

#[test]
fn all_mutations_and_read_only_sync() {
    fixture(async |vfs, parent| {
        let view = view(vfs, parent);
        let file = view.lookup(view.root, b"z").await.unwrap().ino;
        let local = Slot(parent, b"local");
        for ino in [view.root, file] {
            let external = Slot(ino, b"child");
            for op in [
                Write(ino),
                Setattr(ino),
                Setxattr(ino),
                Removexattr(ino),
                Create(external),
                Mkdir(external),
                Symlink(external),
                Link(ino, local),
                Link(parent, external),
                Rename(local, external),
                Rename(external, local),
                Rename(external, external),
                Unlink(external),
                Rmdir(external),
            ] {
                protected(view.route(op));
            }
            for op in [Flush(ino), Fsync(ino)] {
                assert_eq!(view.route(op).unwrap(), Action::Done)
            }
        }
        let root = Slot(parent, b"MOUNT");
        for op in [
            Create(root),
            Mkdir(root),
            Symlink(root),
            Unlink(root),
            Link(parent, root),
            Rename(root, local),
            Rename(local, root),
        ] {
            protected(view.route(op));
        }
        assert_eq!(view.route(Create(local)).unwrap(), Action::Local);
        assert_eq!(view.provider.calls.load(Ordering::Relaxed), 3);
    });
}

#[test]
fn ancestor_rename_checks_both_sides_and_follows_inode() {
    fixture(async |vfs, parent| {
        let view = view(vfs, parent);
        let ancestor = Slot(ROOT_INO, b"PARENT");
        let local = Slot(ROOT_INO, b"moved");
        for name in [
            b".Trash-1000".as_slice(),
            b".Trashes",
            b"$RECYCLE.BIN",
            b".fseventsd",
            b".Spotlight-V100",
        ] {
            protected(view.route(Rename(ancestor, Slot(ROOT_INO, name))));
        }
        protected(view.route(Rename(local, ancestor)));
        assert_eq!(view.route(Rename(ancestor, local)).unwrap(), Action::Local);
        vfs.rename(ROOT_INO, b"parent", ROOT_INO, b"moved", false)
            .unwrap();
        assert_eq!(view.lookup(parent, b"Mount").await.unwrap().ino, view.root);
        protected(view.route(Rmdir(local)));
        assert_eq!(view.provider.calls.load(Ordering::Relaxed), 0);
    });
}

#[test]
fn warm_access_and_retirement_are_bound_to_parent_and_generation() {
    fixture(async |vfs, parent| {
        let view = view(vfs, parent);
        vfs.set_acl_rule(parent, "*", AccessLevel::ReadOnly)
            .unwrap();
        let file = view.lookup(view.root, b"z").await.unwrap().ino;
        let (id, object) = view.read_identity(file).await.unwrap();
        assert_eq!(object.identity, "z");
        assert!(id == view.identity);
        assert_eq!(view.provider.stats.load(Ordering::Relaxed), 1);
        assert!(
            view.local_entries(parent)
                .unwrap()
                .iter()
                .any(|e| e.ino == view.root)
        );
        vfs.set_acl_rule(parent, "*", AccessLevel::NoAccess)
            .unwrap();
        assert!(view.lookup(parent, b"Mount").await.is_err());
        assert!(view.getattr(file).await.is_err());
        assert!(view.page(view.root, None, 1).await.is_err());
        assert!(view.read_identity(file).await.is_err());
        assert!(view.route(Flush(file)).is_err());
        assert!(view.refresh().is_err());
        assert_eq!(view.provider.stats.load(Ordering::Relaxed), 1);
        vfs.set_acl_rule(parent, "*", AccessLevel::ReadWrite)
            .unwrap();
        let replacement = Identity {
            attachment: [2; 16],
            generation: 2,
        };
        assert!(!view.retire(Identity {
            generation: 2,
            ..id
        }));
        assert!(!view.retire(Identity {
            attachment: [2; 16],
            ..id
        }));
        assert!(view.retire(id));
        assert!(view.read_identity(file).await.is_err());
        let next = Projection::new(
            vfs,
            parent,
            "Mount",
            uuid::Uuid::nil(),
            replacement,
            Fake::default(),
        )
        .unwrap();
        assert_ne!(view.root, next.root);
        assert_ne!(file, next.lookup(next.root, b"z").await.unwrap().ino);
        assert!(next.getattr(file).await.is_err());
    });
}

#[test]
fn refresh_reveals_upload_and_hides_previously_unambiguous_subtree() {
    fixture(async |vfs, parent| {
        let view = view(vfs, parent);
        let dir = view.lookup(view.root, b"dir").await.unwrap().ino;
        let child = view.lookup(dir, b"x").await.unwrap().ino;
        let stable = view.lookup(view.root, b"z").await.unwrap().ino;
        view.provider.uploaded.store(true, Ordering::Relaxed);
        assert!(view.lookup(view.root, b"new").await.is_err());
        view.refresh().unwrap();
        assert!(view.lookup(view.root, b"new").await.is_ok());
        assert!(view.getattr(child).await.is_err());
        assert_eq!(view.lookup(view.root, b"z").await.unwrap().ino, stable);
    });
}

#[test]
fn pending_list_is_shared_and_does_not_block_ordinary_io() {
    fixture(async |vfs, parent| {
        let view = view(vfs, parent);
        view.provider.hold.store(true, Ordering::Relaxed);
        let mut a = std::pin::pin!(view.page(view.root, None, 1));
        let mut b = std::pin::pin!(view.page(view.root, None, 1));
        assert!(futures::poll!(&mut a).is_pending());
        assert!(futures::poll!(&mut b).is_pending());
        assert_eq!(view.provider.calls.load(Ordering::Relaxed), 1);
        let local = vfs.mkdir(parent, b"local", 0, 0, 0o755).unwrap();
        assert_eq!(view.lookup(parent, b"local").await.unwrap().ino, local.ino);
        vfs.rmdir(parent, b"local").unwrap();
        view.refresh().unwrap();
        view.provider.hold.store(false, Ordering::Relaxed);
        view.provider.release.notify_one();
        assert!(a.await.is_err());
        assert!(b.await.is_err());
        assert!(view.page(view.root, None, 1).await.is_ok());
        assert_eq!(view.provider.calls.load(Ordering::Relaxed), 4);
    });
}

#[test]
fn late_acl_revocation_hides_pending_results() {
    fixture(async |vfs, parent| {
        let view = view(vfs, parent);
        view.provider.hold.store(true, Ordering::Relaxed);
        let mut pending = std::pin::pin!(view.page(view.root, None, 1));
        assert!(futures::poll!(&mut pending).is_pending());
        vfs.set_acl_rule(parent, "*", AccessLevel::NoAccess)
            .unwrap();
        view.provider.hold.store(false, Ordering::Relaxed);
        view.provider.release.notify_one();
        assert!(pending.await.is_err());
    });
}

#[test]
fn conflicting_local_alias_suspends_existing_view() {
    fixture(async |vfs, parent| {
        let view = view(vfs, parent);
        let id = view.lookup(view.root, b"z").await.unwrap().ino;
        let local = vfs.mkdir(parent, b"MOUNT", 0, 0, 0o755).unwrap();
        assert!(view.getattr(id).await.is_err());
        assert!(view.lookup(parent, b"Mount").await.is_err());
        assert_eq!(view.lookup(parent, b"MOUNT").await.unwrap().ino, local.ino);
        assert!(view.lookup(parent, b"mount").await.is_err());
        assert_eq!(
            view.route(Rmdir(Slot(parent, b"MOUNT"))).unwrap(),
            Action::Local
        );
        assert!(view.route(Rmdir(Slot(parent, b"Mount"))).is_err());
        assert!(
            view.local_entries(parent)
                .unwrap()
                .iter()
                .any(|e| e.ino == local.ino)
        );
    });
}

#[test]
fn ignore_rules_cannot_demote_a_binding_or_move_ancestor_to_scratch() {
    let temp = studiofs_test_support::workspace_target_tempdir("byos-rules-");
    let (rt, vfs, _meta) = make_unstarted_test_vfs(&temp, "byos-rules");
    let _guard = rt.enter();
    vfs.start().unwrap();
    rt.block_on(async {
        vfs.wait_for_ignore_rules_bootstrap().await;
        let parent = vfs.mkdir(ROOT_INO, b"parent", 0, 0, 0o755).unwrap().ino;
        let view = view(&vfs, parent);
        let rules = vfs.create(ROOT_INO, b"stage", 0, 0, 0o644).unwrap();
        let fh = vfs
            .open_file(rules.ino, super::super::OpenFlags::RDWR, true)
            .unwrap();
        vfs.write_fh(fh, rules.ino, 0, b"Mount/\nbuild/\n")
            .await
            .unwrap();
        vfs.fsync(rules.ino, false).await.unwrap();
        vfs.release_fh(fh).await.unwrap();
        let mut changes = vfs.subscribe_ignore_rules_changes();
        vfs.rename(ROOT_INO, b"stage", ROOT_INO, b".studiofsignore", false)
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), changes.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            vfs.classify_new_entry(parent, b"Mount", true).unwrap(),
            crate::scratch_rules::ScratchClass::Scratch
        );
        assert_eq!(view.lookup(parent, b"Mount").await.unwrap().ino, view.root);
        protected(view.route(Mkdir(Slot(parent, b"Mount"))));
        protected(view.route(Rename(Slot(ROOT_INO, b"parent"), Slot(ROOT_INO, b"build"))));
        let scratch = vfs.mkdir(ROOT_INO, b"build", 0, 0, 0o755).unwrap().ino;
        assert!(vfs.is_scratch_inode(scratch).unwrap());
        protected(view.route(Rename(Slot(ROOT_INO, b"parent"), Slot(scratch, b"child"))));
    });
}

#[test]
fn stalled_provider_times_out_and_can_retry() {
    fixture(async |vfs, parent| {
        let view = view(vfs, parent);
        view.provider.hold.store(true, Ordering::Relaxed);
        assert!(
            matches!(view.page(view.root,None,1).await,Err(VfsError::Io(e)) if e.kind()==ErrorKind::TimedOut)
        );
        view.provider.hold.store(false, Ordering::Relaxed);
        assert!(view.page(view.root, None, 1).await.is_ok());
    });
}

#[tokio::test(start_paused = true)]
async fn ttl_and_capacity_bound_cache() {
    let cache = Cache::default();
    assert_eq!(*cache.get(1, async { Ok(1) }).await.unwrap(), 1);
    assert_eq!(*cache.get(1, async { Ok(2) }).await.unwrap(), 1);
    tokio::time::advance(std::time::Duration::from_secs(5)).await;
    assert_eq!(*cache.get(1, async { Ok(2) }).await.unwrap(), 2);
    tokio::time::advance(std::time::Duration::from_millis(1)).await;
    for i in 2..=65 {
        cache.get(i, async { Ok(i) }).await.unwrap();
    }
    assert_eq!(*cache.get(1, async { Ok(3) }).await.unwrap(), 3);
}

#[test]
fn retirement_stops_followup_provider_requests() {
    fixture(async |vfs, parent| {
        let view = view(vfs, parent);
        view.provider.hold.store(true, Ordering::Relaxed);
        let mut pending = std::pin::pin!(view.lookup(view.root, b"z"));
        assert!(futures::poll!(&mut pending).is_pending());
        assert!(view.retire(view.identity));
        view.provider.hold.store(false, Ordering::Relaxed);
        view.provider.release.notify_one();
        assert!(pending.await.is_err());
        assert_eq!(view.provider.calls.load(Ordering::Relaxed), 1);
        assert_eq!(view.provider.stats.load(Ordering::Relaxed), 0);
    });
}

#[test]
fn private_store_alias_is_not_a_safe_ancestor_destination() {
    fixture(async |vfs, parent| {
        let view = view(vfs, parent);
        protected(view.route(Rename(
            Slot(ROOT_INO, b"parent"),
            Slot(ROOT_INO, b".StudioFS-Retained"),
        )));
    });
}

#[test]
fn no_access_hides_binding_on_destructive_ancestor_probe() {
    fixture(async |vfs, parent| {
        let view = view(vfs, parent);
        vfs.set_acl_rule(parent, "*", AccessLevel::NoAccess)
            .unwrap();
        assert!(matches!(
            view.route(Rmdir(Slot(ROOT_INO, b"parent"))),
            Err(VfsError::Meta(studiofs_meta::MetaError::InodeNotFound(_)))
        ));
    });
}

#[test]
fn exact_local_collision_keeps_local_lookup_and_removal() {
    fixture(async |vfs, parent| {
        let view = view(vfs, parent);
        let local = vfs.mkdir(parent, b"Mount", 0, 0, 0o755).unwrap();
        assert_eq!(view.lookup(parent, b"Mount").await.unwrap().ino, local.ino);
        assert!(view.getattr(view.root).await.is_err());
        let slot = Slot(parent, b"Mount");
        assert_eq!(view.route(Rmdir(slot)).unwrap(), Action::Local);
        assert_eq!(
            view.route(Rename(slot, Slot(parent, b"saved"))).unwrap(),
            Action::Local
        );
        protected(view.route(Mkdir(slot)));
        protected(view.route(Rmdir(Slot(ROOT_INO, b"parent"))));
        vfs.set_acl_rule(parent, "*", AccessLevel::NoAccess)
            .unwrap();
        assert!(view.lookup(parent, b"Mount").await.is_err());
        assert!(view.route(Rmdir(slot)).is_err());
    });
}

#[test]
fn retirement_releases_slot_and_ancestors_but_not_old_inodes() {
    fixture(async |vfs, parent| {
        let view = view(vfs, parent);
        assert!(view.retire(view.identity));
        assert_eq!(
            view.route(Mkdir(Slot(parent, b"Mount"))).unwrap(),
            Action::Local
        );
        let local = vfs.mkdir(parent, b"Mount", 0, 0, 0o755).unwrap();
        assert_eq!(view.lookup(parent, b"Mount").await.unwrap().ino, local.ino);
        assert_eq!(
            view.route(Rmdir(Slot(ROOT_INO, b"parent"))).unwrap(),
            Action::Local
        );
        assert!(view.route(Write(view.root)).is_err());
    });
}

#[test]
fn excluded_ancestor_alias_hides_warm_projection() {
    fixture(async |vfs, parent| {
        let view = view(vfs, parent);
        let child = view.lookup(view.root, b"z").await.unwrap();
        vfs.rename(ROOT_INO, b"parent", ROOT_INO, b".trash", false)
            .unwrap();
        assert!(view.getattr(child.ino).await.is_err());
        assert!(view.lookup(parent, b"Mount").await.is_err());
    });
}

#[tokio::test]
async fn saturated_cache_rejects_new_work_and_retries_transient_errors() {
    let cache = Cache::<usize>::default();
    let mut pending = Vec::new();
    for ino in 0..64 {
        let mut request = Box::pin(cache.get(ino, std::future::pending()));
        assert!(futures::poll!(&mut request).is_pending());
        pending.push(request);
    }
    assert!(matches!(
        cache.get(64, async { Ok(1) }).await,
        Err(VfsError::WouldBlock)
    ));
    drop(pending);
    assert!(
        cache
            .get(64, async { Err(ErrorKind::WouldBlock) })
            .await
            .is_err()
    );
    assert_eq!(*cache.get(64, async { Ok(2) }).await.unwrap(), 2);
}

#[test]
fn stable_inode_registry_refuses_exhaustion() {
    let mut nodes = Nodes::default();
    assert!(nodes.intern(1, "x".repeat(1025), false).is_err());
    let first = nodes.intern(1, "x".repeat(1024), false).unwrap();
    for n in 1..65536 {
        nodes.intern(1, n.to_string(), false).unwrap();
    }
    assert!(nodes.intern(1, "overflow".into(), false).is_err());
    assert_eq!(
        nodes.intern(1, first.path, false).unwrap().attr.ino,
        first.attr.ino
    );
}

#[tokio::test]
async fn bounded_scan_never_exposes_partial_inventory() {
    let fake = Fake::default();
    for path in ["endless", "oversized"] {
        assert!(matches!(
            inventory::scan(&fake, path, || Ok(())).await,
            Err(ErrorKind::FileTooLarge)
        ));
    }
    assert_eq!(fake.calls.load(Ordering::Relaxed), 257);
}

#[test]
fn binding_changes_invalidate_exact_parent_and_entry() {
    #[derive(Default)]
    struct Events {
        entries: Mutex<Vec<(Ino, Vec<u8>)>>,
        parents: Mutex<Vec<Ino>>,
    }
    impl crate::vfs::KernelInvalidator for Events {
        fn inval_inode(&self, _: Ino) {
            panic!("unexpected data invalidation")
        }
        fn inval_inode_attrs(&self, ino: Ino) {
            self.parents.lock().push(ino);
        }
        fn inval_entry(&self, parent: Ino, name: &[u8]) {
            self.entries.lock().push((parent, name.to_vec()));
        }
    }
    fixture(async |vfs, parent| {
        let events = Arc::new(Events::default());
        vfs.set_kernel_invalidator(events.clone());
        let before = vfs.directory_generation(parent);
        let p = view(vfs, parent);
        assert_eq!(vfs.directory_generation(parent), before + 1);
        assert!(!p.retire(Identity {
            generation: 2,
            ..p.identity
        }));
        assert!(p.retire(p.identity));
        assert!(!p.retire(p.identity));
        assert_eq!(vfs.directory_generation(parent), before + 2);
        assert_eq!(*events.parents.lock(), vec![parent; 2]);
        assert_eq!(*events.entries.lock(), vec![(parent, b"Mount".to_vec()); 2]);
    });
}

#[test]
fn late_reconnect_cannot_resume_a_newer_suspension() {
    fixture(async |vfs, parent| {
        let p = view(vfs, parent);
        let first = p.suspend();
        let second = p.suspend();
        assert!(!p.resume_verified(&first, p.identity));
        assert!(p.getattr(p.root).await.is_err());
        assert!(p.resume_verified(&second, p.identity));
        assert!(p.getattr(p.root).await.is_ok());
    });
}
