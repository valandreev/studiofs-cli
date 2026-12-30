use super::super::{FileType, ROOT_INO, VfsError, tests::make_unstarted_test_vfs};
use super::*;
use policy::{Action, Operation::*, Slot};
use std::sync::atomic::{AtomicUsize, Ordering};
use studiofs_data::store::byos::{Entry, Error, Object, Page};

#[derive(Default)]
pub(super) struct Fake {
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
            ("large_key", _) => (vec![F("x".repeat(1025), 1)], None),
            ("large_bytes", _) => (
                (0..2200)
                    .map(|i| F(format!("{i:04}{}", "x".repeat(996)), 1))
                    .collect(),
                None,
            ),
            ("endless", _) => (vec![], Some(1)),
            ("oversized", _) => ((0..8193).map(|i| F(i.to_string(), 1)).collect(), None),
            ("over_with_omissions", _) => ((0..8192).map(|i| F(i.to_string(), 1)).collect(), None),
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
        let omitted_invalid = match (directory, cursor) {
            ("", Some(1)) => 2,
            ("over_with_omissions", _) => 1,
            _ => 0,
        };
        Ok(Page {
            entries,
            omitted_invalid,
            invalid_names: Vec::new(),
            next,
        })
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
pub(super) fn fixture(test: impl AsyncFnOnce(&StudioVfs, Ino)) {
    let temp = studiofs_test_support::workspace_target_tempdir("byos-");
    let (rt, vfs, _meta) = make_unstarted_test_vfs(&temp, "byos");
    let _guard = rt.enter();
    rt.block_on(async {
        let parent = vfs.mkdir(ROOT_INO, b"parent", 0, 0, 0o755).unwrap().ino;
        test(&vfs, parent).await;
    });
}
fn binding<'a>(
    vfs: &'a StudioVfs,
    parent: Ino,
    name: &'a str,
    id: u8,
    generation: u64,
) -> Projection<'a, Fake> {
    Projection::new(
        vfs,
        parent,
        name,
        uuid::Uuid::nil(),
        Identity {
            attachment: [id; 16],
            generation,
        },
        Fake::default(),
    )
    .unwrap()
}

fn view(vfs: &StudioVfs, parent: Ino) -> Projection<'_, Fake> {
    binding(vfs, parent, "Mount", 1, 1)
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
        let start = 15_u64 << 60;
        vfs.state
            .metrics
            .next_ignored_ino
            .store(start - 1, Ordering::Relaxed);
        assert_eq!(alloc(b"before-snapshot"), start - 1);
        assert_eq!(alloc(b"after-snapshot"), start + (1 << 32));
        assert!(!vfs.is_synthesized_ignored_ino(start));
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
                invalid: 3,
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

pub(super) fn protected(result: VfsResult<impl std::fmt::Debug>) {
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
        assert!(a.await.is_ok());
        assert!(b.await.is_ok());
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
        Err(VfsError::Io(error)) if error.kind() == ErrorKind::Other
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
    for path in ["endless", "oversized", "over_with_omissions"] {
        assert!(matches!(
            inventory::scan(&fake, path, || Ok(()), |_| ()).await,
            Err(ErrorKind::FileTooLarge)
        ));
    }
    assert_eq!(fake.calls.load(Ordering::Relaxed), 258);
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
        let root_before = vfs.directory_generation(p.root);
        p.refresh().unwrap();
        assert!(vfs.directory_generation(p.root) > root_before);
        assert!(!p.retire(Identity {
            generation: 2,
            ..p.identity
        }));
        assert!(p.retire(p.identity));
        assert!(!p.retire(p.identity));
        assert_eq!(vfs.directory_generation(parent), before + 3);
        assert_eq!(
            *events.parents.lock(),
            vec![parent, p.root, parent, p.root, parent, p.root]
        );
        assert_eq!(*events.entries.lock(), vec![(parent, b"Mount".to_vec()); 3]);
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

#[test]
fn registry_routes_independent_roots_and_descendants() {
    fixture(async |vfs, parent| {
        let first = view(vfs, parent);
        let second = binding(vfs, parent, "Other", 2, 2);
        let roots = [first.root, second.root];
        let prior = second.lookup(second.root, b"z").await.unwrap().ino;
        let registry = registry::Registry::new(vec![first, second]).unwrap();
        let mut children = Vec::new();
        for (index, name) in ["Mount", "Other"].iter().enumerate() {
            let p = registry.slot(parent, name.as_bytes()).unwrap();
            assert_eq!(
                p.lookup(parent, name.as_bytes()).await.unwrap().ino,
                roots[index]
            );
            let owner = registry.owner(roots[index]).unwrap();
            let child = owner.lookup(roots[index], b"z").await.unwrap().ino;
            owner.refresh().unwrap();
            assert_eq!(owner.lookup(roots[index], b"z").await.unwrap().ino, child);
            let routed = registry.owner(child).unwrap();
            let (id, _) = routed.read_identity(child).await.unwrap();
            assert_eq!(id.attachment, [(index + 1) as u8; 16]);
            assert_eq!(id.generation, index as u64 + 1);
            children.push(child);
        }
        assert_ne!(children[0], children[1]);
        assert_eq!(children[1], prior);
        assert!(registry.owner(roots[0]).unwrap().node(children[1]).is_err());
        assert!(registry.owner(END - 1).is_err());
        assert!(registry.slot(parent, b"ordinary").is_none());
    });
}

#[test]
fn registry_rejects_duplicate_ids_generations_and_equivalent_slots() {
    fixture(async |vfs, parent| {
        for (name, id, generation) in [
            ("Other", 1, 1),
            ("Other", 1, 2),
            ("Other", 2, 1),
            ("MOUNT", 2, 2),
        ] {
            assert!(
                registry::Registry::new(vec![
                    view(vfs, parent),
                    binding(vfs, parent, name, id, generation)
                ])
                .is_err()
            );
        }
        assert!(
            registry::Registry::new(vec![
                binding(vfs, parent, "é", 1, 1),
                binding(vfs, parent, "e\u{301}", 2, 2)
            ])
            .is_err()
        );
    });
}

#[test]
fn registry_occupancy_enumerates_on_miss_but_skips_listing_on_hit() {
    fixture(async |vfs, parent| {
        let p = view(vfs, parent);
        for i in 0..32 {
            vfs.mkdir(parent, format!("other-{i}").as_bytes(), 0, 0, 0o755)
                .unwrap();
        }
        OCCUPANCY_FALLBACKS.set(0);
        assert!(!p.occupied().unwrap());
        assert_eq!(OCCUPANCY_FALLBACKS.get(), 1);
        OCCUPANCY_FALLBACKS.set(0);
        vfs.mkdir(parent, b"mOUNT", 0, 0, 0o755).unwrap();
        assert!(p.occupied().unwrap());
        assert_eq!(OCCUPANCY_FALLBACKS.get(), 0);
    });
}

#[test]
fn registry_same_spelling_is_scoped_by_parent_and_generation() {
    fixture(async |vfs, parent| {
        let other = vfs.mkdir(ROOT_INO, b"other", 0, 0, 0o755).unwrap().ino;
        let registry =
            registry::Registry::new(vec![view(vfs, parent), binding(vfs, other, "Mount", 2, 2)])
                .unwrap();
        let first = registry.slot(parent, b"MOUNT").unwrap();
        let second = registry.slot(other, b"Mount").unwrap();
        assert_ne!(first.root, second.root);
        for (dir, root) in [(parent, first.root), (other, second.root)] {
            let entries = registry.local_entries(dir).unwrap();
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].ino, root);
        }
        let old = first.lookup(first.root, b"z").await.unwrap().ino;
        assert!(first.retire(first.identity));
        assert!(registry.slot(parent, b"Mount").is_none());
        assert!(registry.owner(old).unwrap().getattr(old).await.is_err());
        assert!(second.getattr(second.root).await.is_ok());
        let replacement =
            registry::Registry::new(vec![binding(vfs, parent, "Mount", 3, 3)]).unwrap();
        let next = replacement.slot(parent, b"Mount").unwrap();
        assert_ne!(next.root, first.root);
        let new = next.lookup(next.root, b"z").await.unwrap().ino;
        assert_ne!(new, old);
        assert!(registry.local_entries(parent).unwrap().is_empty());
        assert_eq!(registry.local_entries(other).unwrap()[0].ino, second.root);
        assert_eq!(replacement.local_entries(parent).unwrap()[0].ino, next.root);
        assert!(registry.route(Fsync(old)).is_err());
        assert!(replacement.route(Fsync(old)).is_err());
        assert_eq!(replacement.route(Fsync(new)).unwrap(), Action::Done);
        assert!(replacement.owner(old).is_err());
    });
}

#[test]
fn registry_local_conflict_hides_only_the_affected_root() {
    fixture(async |vfs, parent| {
        let registry =
            registry::Registry::new(vec![view(vfs, parent), binding(vfs, parent, "é", 2, 2)])
                .unwrap();
        let first = registry.slot(parent, b"Mount").unwrap();
        let second = registry.slot(parent, "é".as_bytes()).unwrap();
        vfs.mkdir(parent, "e\u{301}".as_bytes(), 0, 0, 0o755)
            .unwrap();
        assert!(second.occupied().unwrap());
        assert!(second.getattr(second.root).await.is_err());
        assert!(first.getattr(first.root).await.is_ok());
        vfs.create_ignored_entry(parent, b"MOUNT", 0, 0, 0o755, FileType::Directory);
        assert!(first.occupied().unwrap());
        assert_eq!(first.provider.calls.load(Ordering::Relaxed), 0);
        assert_eq!(second.provider.calls.load(Ordering::Relaxed), 0);
    });
}

#[test]
fn registry_exact_tombstone_cannot_hide_a_live_local_alias() {
    let temp = studiofs_test_support::workspace_target_tempdir("byos-alias-");
    let (rt, vfs, meta) = make_unstarted_test_vfs(&temp, "byos-alias");
    rt.block_on(async {
        let parent = vfs.mkdir(ROOT_INO, b"parent", 0, 0, 0o755).unwrap().ino;
        let p = view(&vfs, parent);
        vfs.mkdir(parent, b"Mount", 0, 0, 0o755).unwrap();
        // Mirror the exact spelling in the fixture so removal leaves a tombstone.
        meta.apply_replica_events_to_base(&[studiofs_meta::MetaEvent::AddEntry {
            parent,
            name: b"Mount".to_vec(),
            entry: vfs.sync_meta().lookup(parent, b"Mount").unwrap(),
        }])
        .unwrap();
        vfs.rmdir(parent, b"Mount").unwrap();
        let local = vfs.mkdir(parent, b"MOUNT", 0, 0, 0o755).unwrap();
        assert!(matches!(
            vfs.sync_meta().lookup(parent, b"Mount"),
            Err(studiofs_meta::MetaError::EntryNotFound { .. })
        ));
        assert!(
            vfs.sync_meta()
                .readdir(parent)
                .unwrap()
                .iter()
                .any(|e| e.name == b"MOUNT" && e.ino == local.ino)
        );
        assert!(
            p.occupied().unwrap(),
            "listed local alias must reserve the slot"
        );
        assert!(p.getattr(p.root).await.is_err());
        assert!(p.lookup(parent, b"Mount").await.is_err());
        assert_eq!(p.lookup(parent, b"MOUNT").await.unwrap().ino, local.ino);
    });
}

#[test]
fn registry_scratch_aliases_reserve_folded_and_canonical_slots() {
    fixture(async |vfs, parent| {
        for (name, alias, ino) in [("Mount", "MOUNT", 100), ("é", "e\u{301}", 101)] {
            vfs.sync_meta()
                .create_scratch_entry(
                    parent,
                    alias.as_bytes(),
                    &InodeAttr::new_file(ino, parent, 0, 0, 0o644),
                )
                .unwrap();
            let p = binding(vfs, parent, name, ino as u8, ino);
            assert!(p.occupied().unwrap());
            assert!(p.getattr(p.root).await.is_err());
        }
    });
}

#[test]
fn registry_rejects_retired_roots_virtual_parents_and_mixed_volumes() {
    fixture(async |vfs, parent| {
        let retired = view(vfs, parent);
        assert!(retired.retire(retired.identity));
        assert!(registry::Registry::new(vec![retired]).is_err());
        let first = view(vfs, parent);
        let nested = binding(vfs, first.root, "Nested", 2, 2);
        assert!(registry::Registry::new(vec![first, nested]).is_err());
        let foreign = Projection::new(
            vfs,
            parent,
            "Other",
            uuid::Uuid::from_bytes([2; 16]),
            Identity {
                attachment: [2; 16],
                generation: 2,
            },
            Fake::default(),
        )
        .unwrap();
        assert!(registry::Registry::new(vec![view(vfs, parent), foreign]).is_err());
    });
}

#[test]
fn registry_merged_listing_preserves_ordinary_siblings() {
    fixture(async |vfs, parent| {
        let local = vfs.mkdir(parent, b"local", 0, 0, 0o755).unwrap().ino;
        let first = view(vfs, parent);
        let other = binding(vfs, parent, "Other", 2, 2);
        let roots = (first.root, other.root);
        let registry = registry::Registry::new(vec![other, first]).unwrap();
        let listing = || {
            registry
                .local_entries(parent)
                .unwrap()
                .into_iter()
                .map(|e| (e.name, e.ino))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            listing(),
            vec![
                (b"Mount".to_vec(), roots.0),
                (b"Other".to_vec(), roots.1),
                (b"local".to_vec(), local)
            ]
        );
        let alias = vfs.mkdir(parent, b"MOUNT", 0, 0, 0o755).unwrap().ino;
        assert_eq!(
            listing(),
            vec![
                (b"MOUNT".to_vec(), alias),
                (b"Other".to_vec(), roots.1),
                (b"local".to_vec(), local)
            ]
        );
        let other = registry.owner(roots.1).unwrap();
        assert!(other.retire(other.identity));
        assert_eq!(
            listing(),
            vec![(b"MOUNT".to_vec(), alias), (b"local".to_vec(), local)]
        );
    });
}

#[test]
fn registry_merged_routes_check_both_operands_and_owners() {
    fixture(async |vfs, parent| {
        let registry =
            registry::Registry::new(vec![view(vfs, parent), binding(vfs, parent, "Other", 2, 2)])
                .unwrap();
        let a = registry.slot(parent, b"Mount").unwrap();
        let b = registry.slot(parent, b"Other").unwrap();
        let left = a.lookup(a.root, b"z").await.unwrap().ino;
        let right = b.lookup(b.root, b"z").await.unwrap().ino;
        let local = Slot(parent, b"local");
        let target = Slot(parent, b"OTHER");
        let route = |op| registry.route(op);
        for ino in [left, right] {
            assert_eq!(route(Flush(ino)).unwrap(), Action::Done);
            assert_eq!(route(Fsync(ino)).unwrap(), Action::Done);
            protected(route(Write(ino)));
            protected(route(Link(ino, local)));
        }
        protected(route(Create(Slot(b.root, b"x"))));
        protected(route(Rename(local, Slot(b.root, b"z"))));
        protected(route(Link(parent, Slot(b.root, b"z"))));
        protected(route(Rename(Slot(a.root, b"z"), Slot(b.root, b"z"))));
        assert_eq!(route(Flush(parent)).unwrap(), Action::Local);
        protected(route(Rename(local, target)));
        protected(route(Link(parent, target)));
        protected(route(Rmdir(target)));
        assert_eq!(route(Create(local)).unwrap(), Action::Local);
        vfs.mkdir(parent, b"MOUNT", 0, 0, 0o755).unwrap();
        let alias = Slot(parent, b"MOUNT");
        assert_eq!(route(Rename(alias, local)).unwrap(), Action::Local);
        protected(route(Rename(alias, target)));
        assert!(a.retire(a.identity));
        assert!(route(Flush(left)).is_err());
        assert_eq!(route(Flush(right)).unwrap(), Action::Done);
        assert_eq!(route(Mkdir(alias)).unwrap(), Action::Local);
        protected(route(Rmdir(Slot(ROOT_INO, b"parent"))));
    });
}

#[test]
fn shared_namespace_routes_distinct_roots_and_retires_only_one() {
    fixture(async |vfs, parent| {
        let local = vfs.mkdir(parent, b"local", 0, 0, 0o755).unwrap().ino;
        assert!(vfs.lookup(parent, b"Mount").is_err());
        let first = view(vfs, parent);
        let second = binding(vfs, parent, "Other", 2, 2);
        let roots = [first.root, second.root];
        let registry = registry::Registry::new(vec![first, second]).unwrap();
        registry.install_fixture();
        let entries = vfs.readdir(parent).unwrap();
        assert_eq!(
            entries.iter().map(|e| e.ino).collect::<Vec<_>>(),
            [roots[0], roots[1], local]
        );
        let mut files = Vec::new();
        for entry in entries {
            let attr = vfs.lookup(parent, &entry.name).unwrap();
            assert_eq!(attr.ino, entry.ino);
            if attr.ino == local {
                continue;
            }
            assert_eq!(vfs.getattr(attr.ino).unwrap().mode, 0o555);
            let children = vfs.readdir_with_attrs(attr.ino).unwrap();
            assert_eq!(children.len(), 2);
            let file = vfs.lookup(attr.ino, b"z").unwrap();
            assert_eq!(children[1].attr.as_ref().unwrap().ino, file.ino);
            // The first listing answers sizes itself. A warm stat then wins.
            assert_eq!(children[1].attr.as_ref().unwrap().size, 4);
            let children = vfs.readdir_with_attrs(attr.ino).unwrap();
            assert_eq!(children[1].attr.as_ref().unwrap().size, 5);
            assert_eq!(vfs.getattr(file.ino).unwrap().mode, 0o444);
            let dir = vfs.lookup(attr.ino, b"dir").unwrap();
            assert_eq!(
                vfs.readdir(dir.ino).unwrap()[0].ino,
                vfs.lookup(dir.ino, b"x").unwrap().ino
            );
            protected(registry.route(Write(file.ino)));
            files.push(file.ino);
        }
        assert_ne!(files[0], files[1]);
        let first = registry.owner(roots[0]).unwrap();
        assert!(first.retire(first.identity));
        assert!(vfs.lookup(parent, b"Mount").is_err());
        assert!(vfs.getattr(files[0]).is_err());
        assert!(vfs.readdir(roots[0]).is_err());
        assert_eq!(vfs.getattr(files[1]).unwrap().ino, files[1]);
        let entries = vfs.readdir_with_attrs(parent).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].attr.as_ref().unwrap().ino, roots[1]);
    });
}

#[test]
fn shared_namespace_checks_warm_access_and_ordinary_collisions() {
    fixture(async |vfs, parent| {
        let first = view(vfs, parent);
        let root = first.root;
        let trash = binding(vfs, ROOT_INO, ".Trash-123", 2, 2);
        let blocked = trash.root;
        registry::Registry::new(vec![first, trash])
            .unwrap()
            .install_fixture();
        assert_eq!(vfs.lookup(parent, b"Mount").unwrap().ino, root);
        assert!(vfs.lookup(parent, b"MOUNT").is_err());
        assert!(vfs.lookup(ROOT_INO, b".Trash-123").is_err());
        assert!(
            !vfs.readdir(ROOT_INO)
                .unwrap()
                .iter()
                .any(|e| e.ino == blocked)
        );
        vfs.set_acl_rule(parent, "*", AccessLevel::ReadOnly)
            .unwrap();
        let file = vfs.lookup(root, b"z").unwrap().ino;
        vfs.set_acl_rule(parent, "*", AccessLevel::NoAccess)
            .unwrap();
        assert!(vfs.getattr(file).is_err());
        assert!(vfs.lookup(root, b"z").is_err());
        assert!(vfs.readdir(root).is_err());
        assert!(vfs.readdir(parent).unwrap().is_empty());
        vfs.set_acl_rule(parent, "*", AccessLevel::ReadWrite)
            .unwrap();
        protected(vfs.mkdir(parent, b"MOUNT", 0, 0, 0o755));
        assert_eq!(vfs.lookup(parent, b"Mount").unwrap().ino, root);
        assert_eq!(vfs.getattr(file).unwrap().ino, file);
        assert_eq!(vfs.readdir(parent).unwrap()[0].ino, root);
    });
}

#[test]
fn shared_namespace_preserves_preexisting_ordinary_collision() {
    fixture(async |vfs, parent| {
        let local = vfs.mkdir(parent, b"MOUNT", 0, 0, 0o755).unwrap().ino;
        let first = view(vfs, parent);
        let root = first.root;
        registry::Registry::new(vec![first])
            .unwrap()
            .install_fixture();
        assert_eq!(vfs.lookup(parent, b"MOUNT").unwrap().ino, local);
        assert!(vfs.lookup(parent, b"Mount").is_err());
        assert!(vfs.getattr(root).is_err());
        assert_eq!(vfs.readdir(parent).unwrap().len(), 1);
        assert!(vfs.rmdir(parent, b"Mount").is_err());
        protected(vfs.rename(parent, b"MOUNT", parent, b"Mount", true));
        vfs.rmdir(parent, b"MOUNT").unwrap();
        assert_eq!(vfs.lookup(parent, b"Mount").unwrap().ino, root);
    });
}

#[test]
fn shared_namespace_root_sources_are_read_only() {
    fixture(async |vfs, parent| {
        let first = view(vfs, parent);
        let root = first.root;
        registry::Registry::new(vec![first])
            .unwrap()
            .install_fixture();
        protected(vfs.rename(parent, b"Mount", parent, b"saved", false));
        protected(vfs.rmdir(parent, b"MOUNT"));
        assert_eq!(vfs.lookup(parent, b"Mount").unwrap().ino, root);
    });
}

#[test]
fn shared_namespace_unlink_respects_access_and_protects_binding() {
    fixture(async |vfs, parent| {
        registry::Registry::new(vec![view(vfs, parent)])
            .unwrap()
            .install_fixture();
        vfs.set_acl_rule(parent, "*", AccessLevel::ReadOnly)
            .unwrap();
        assert!(matches!(
            vfs.unlink(parent, b"Mount"),
            Err(VfsError::Meta(
                studiofs_meta::MetaError::AccessDenied { .. }
            ))
        ));
        vfs.set_acl_rule(parent, "*", AccessLevel::ReadWrite)
            .unwrap();
        protected(vfs.unlink(parent, b"mount"));
        protected(vfs.unlink(ROOT_INO, b"parent"));
    });
}

#[test]
fn shared_namespace_preserves_ancestor_on_removal() {
    fixture(async |vfs, parent| {
        registry::Registry::new(vec![view(vfs, parent)])
            .unwrap()
            .install_fixture();
        protected(vfs.rmdir(ROOT_INO, b"parent"));
        assert_eq!(vfs.lookup(ROOT_INO, b"parent").unwrap().ino, parent);
    });
}

#[test]
fn shared_namespace_ancestor_follows_only_safe_moves() {
    fixture(async |vfs, parent| {
        let first = view(vfs, parent);
        let root = first.root;
        registry::Registry::new(vec![first])
            .unwrap()
            .install_fixture();
        vfs.mkdir(ROOT_INO, b"other", 0, 0, 0o755).unwrap();
        protected(vfs.rename(ROOT_INO, b"other", ROOT_INO, b"parent", true));
        protected(vfs.rename(ROOT_INO, b"parent", ROOT_INO, b".Trashes", false));
        vfs.rename(ROOT_INO, b"parent", ROOT_INO, b"moved", false)
            .unwrap();
        assert_eq!(vfs.lookup(ROOT_INO, b"moved").unwrap().ino, parent);
        assert_eq!(vfs.lookup(parent, b"Mount").unwrap().ino, root);
        protected(vfs.rmdir(ROOT_INO, b"moved"));
        vfs.rmdir(ROOT_INO, b"other").unwrap();
    });
}

#[test]
fn shared_namespace_local_source_can_move_away_from_collision() {
    fixture(async |vfs, parent| {
        let local = vfs.create(parent, b"MOUNT", 0, 0, 0o644).unwrap();
        let first = view(vfs, parent);
        let root = first.root;
        registry::Registry::new(vec![first])
            .unwrap()
            .install_fixture();
        assert!(vfs.unlink(parent, b"Mount").is_err());
        assert!(
            vfs.rename(parent, b"Mount", parent, b"saved", false)
                .is_err()
        );
        vfs.rename(parent, b"MOUNT", parent, b"saved", false)
            .unwrap();
        assert_eq!(vfs.lookup(parent, b"saved").unwrap().ino, local.ino);
        vfs.unlink(parent, b"saved").unwrap();
        assert_eq!(vfs.lookup(parent, b"Mount").unwrap().ino, root);
    });
}

#[test]
fn shared_namespace_rejects_ordinary_root_claims() {
    fixture(async |vfs, parent| {
        let first = view(vfs, parent);
        let root = first.root;
        let registry = registry::Registry::new(vec![first]).unwrap();
        registry.install_fixture();
        let source = vfs.create(parent, b"source", 0, 0, 0o644).unwrap();
        protected(vfs.create(parent, b"Mount", 0, 0, 0o644));
        protected(vfs.link(source.ino, parent, b"mount"));
        protected(vfs.symlink(parent, b"MOUNT", b"source", 0, 0));
        protected(vfs.rename(parent, b"source", parent, b"Mount", true));
        assert_eq!(vfs.lookup(parent, b"source").unwrap().ino, source.ino);
        assert_eq!(vfs.lookup(parent, b"Mount").unwrap().ino, root);
        let first = registry.owner(root).unwrap();
        assert!(first.retire(first.identity));
        vfs.rename(parent, b"source", parent, b"Mount", true)
            .unwrap();
        assert_eq!(vfs.lookup(parent, b"Mount").unwrap().ino, source.ino);
    });
}

#[test]
fn shared_namespace_rejects_deferred_root_claims() {
    let temp = studiofs_test_support::workspace_target_tempdir("byos-");
    let (rt, vfs, _meta) = make_unstarted_test_vfs(&temp, "byos");
    let _guard = rt.enter();
    let first = view(&vfs, ROOT_INO);
    let root = first.root;
    registry::Registry::new(vec![first])
        .unwrap()
        .install_fixture();
    protected(vfs.create_with_deferred_metadata_admission(
        ROOT_INO,
        b"mount",
        0,
        0,
        0o644,
        rt.handle(),
    ));
    protected(vfs.mkdir_with_deferred_metadata_admission(
        ROOT_INO,
        b"Mount",
        0,
        0,
        0o755,
        rt.handle(),
    ));
    assert_eq!(vfs.lookup(ROOT_INO, b"Mount").unwrap().ino, root);
}

#[test]
fn shared_namespace_preserves_scratch_and_does_not_wait_for_listing() {
    fixture(async |vfs, parent| {
        let first = view(vfs, parent);
        let root = first.root;
        let second = binding(vfs, parent, "Other", 2, 2);
        let registry = registry::Registry::new(vec![first, second]).unwrap();
        registry.install_fixture();
        let owner = registry.owner(root).unwrap();
        owner.provider.hold.store(true, Ordering::Relaxed);
        assert!(matches!(vfs.readdir(root), Err(VfsError::WouldBlock)));
        assert!(vfs.lookup(parent, b"Other").is_ok());
        owner.provider.hold.store(false, Ordering::Relaxed);
        assert_eq!(vfs.readdir(root).unwrap().len(), 2);
        vfs.sync_meta()
            .create_scratch_entry(
                parent,
                b"MOUNT",
                &InodeAttr::new_file(100, parent, 0, 0, 0o644),
            )
            .unwrap();
        assert!(vfs.getattr(root).is_err());
        assert!(vfs.lookup(parent, b"Mount").is_err());
        assert_eq!(vfs.lookup(parent, b"MOUNT").unwrap().ino, 100);
        assert!(
            !vfs.readdir_with_attrs(parent)
                .unwrap()
                .iter()
                .any(|e| e.entry.ino == root)
        );
    });
}

#[test]
fn shared_namespace_cannot_redirect_an_indexed_binding() {
    fixture(async |vfs, parent| {
        let registry = registry::Registry::new(vec![view(vfs, parent)]).unwrap();
        registry.install_fixture();
        let owner = registry.slot(parent, b"Mount").unwrap();
        assert!(registry::Registry::new(vec![owner]).is_err());
    });
}

#[test]
fn shared_namespace_runtime_stats_has_no_projected_alias() {
    fixture(async |vfs, _| {
        let stats = binding(vfs, ROOT_INO, ".STUDIOFS-RUNTIME-STATS", 1, 1);
        let root = stats.root;
        registry::Registry::new(vec![stats])
            .unwrap()
            .install_fixture();
        assert_eq!(
            vfs.lookup(ROOT_INO, crate::vfs::RUNTIME_STATS_FILE_NAME)
                .unwrap()
                .ino,
            crate::vfs::RUNTIME_STATS_FILE_INO
        );
        assert!(vfs.getattr(root).is_err());
        assert!(vfs.readdir(root).is_err());
    });
}

#[test]
fn shared_namespace_review_plain_thread_needs_no_runtime() {
    fixture(async |vfs, parent| {
        registry::Registry::new(vec![view(vfs, parent)])
            .unwrap()
            .install_fixture();
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    assert!(tokio::runtime::Handle::try_current().is_err());
                    let root = vfs.lookup(parent, b"Mount").unwrap().ino;
                    let file = vfs.lookup(root, b"z").unwrap().ino;
                    assert_eq!(vfs.getattr(file).unwrap().size, 5);
                    assert_eq!(vfs.readdir(root).unwrap().len(), 2);
                    assert_eq!(vfs.readdir_with_attrs(root).unwrap()[1].entry.ino, file);
                })
                .join()
                .unwrap();
        });
    });
}

#[test]
fn shared_namespace_excluded_root_keeps_ordinary_rename() {
    fixture(async |vfs, _| {
        let first = binding(vfs, ROOT_INO, ".trash", 2, 2);
        registry::Registry::new(vec![first])
            .unwrap()
            .install_fixture();
        vfs.mkdir(ROOT_INO, b"other", 0, 0, 0o755).unwrap();
        vfs.rename(ROOT_INO, b"other", ROOT_INO, b".trash", false)
            .unwrap();
        vfs.rmdir(ROOT_INO, b".trash").unwrap();
    });
}

#[test]
fn shared_namespace_review_excluded_ancestor_preserves_local_child() {
    fixture(async |vfs, parent| {
        vfs.mkdir(ROOT_INO, b"other", 0, 0, 0o755).unwrap();
        let first = view(vfs, parent);
        let root = first.root;
        let local = vfs.mkdir(parent, b"Mount", 0, 0, 0o755).unwrap().ino;
        vfs.rename(ROOT_INO, b"parent", ROOT_INO, b".trash", false)
            .unwrap();
        assert_eq!(vfs.lookup(parent, b"Mount").unwrap().ino, local);
        registry::Registry::new(vec![first])
            .unwrap()
            .install_fixture();
        assert!(vfs.getattr(root).is_err());
        assert_eq!(vfs.lookup(parent, b"Mount").unwrap().ino, local);
        vfs.rename(parent, b"Mount", parent, b"saved", false)
            .unwrap();
        vfs.rename(parent, b"saved", parent, b"Mount", false)
            .unwrap();
        vfs.rmdir(parent, b"Mount").unwrap();
        vfs.rmdir(ROOT_INO, b".trash").unwrap();
        vfs.rmdir(ROOT_INO, b"other").unwrap();
    });
}

#[test]
fn shared_namespace_excluded_ancestor_allows_ordinary_creation() {
    fixture(async |vfs, parent| {
        let first = view(vfs, parent);
        let source = vfs.create(parent, b"source", 0, 0, 0o644).unwrap();
        vfs.rename(ROOT_INO, b"parent", ROOT_INO, b".trash", false)
            .unwrap();
        registry::Registry::new(vec![first])
            .unwrap()
            .install_fixture();

        let file = vfs.create(parent, b"Mount", 0, 0, 0o644).unwrap();
        assert!(matches!(
            vfs.mkdir(parent, b"mount", 0, 0, 0o755),
            Err(VfsError::Meta(studiofs_meta::MetaError::EntryExists { .. }))
        ));
        assert_eq!(vfs.lookup(parent, b"Mount").unwrap().ino, file.ino);
        vfs.unlink(parent, b"Mount").unwrap();

        vfs.mkdir(parent, b"mount", 0, 0, 0o755).unwrap();
        vfs.rmdir(parent, b"mount").unwrap();
        vfs.symlink(parent, b"MOUNT", b"source", 0, 0).unwrap();
        vfs.unlink(parent, b"MOUNT").unwrap();
        vfs.link(source.ino, parent, b"mOUNT").unwrap();
        assert_eq!(vfs.lookup(parent, b"mOUNT").unwrap().ino, source.ino);
    });
}

#[test]
fn shared_namespace_rename_rechecks_moved_destination_after_pending_create() {
    rename_after_destination_move(b".trash", true);
}

#[test]
fn shared_namespace_rename_allows_safe_destination_move_during_pending_create() {
    rename_after_destination_move(b"safe", false);
}

fn rename_after_destination_move(destination: &[u8], excluded: bool) {
    use studiofs_meta::{MetaInodes, MetaNamespace};
    let temp = studiofs_test_support::workspace_target_tempdir("byos-rename-");
    let (rt, vfs, meta) = make_unstarted_test_vfs(&temp, "byos-rename");
    let _guard = rt.enter();
    rt.block_on(async {
        let parent = vfs.mkdir(ROOT_INO, b"parent", 0, 0, 0o755).unwrap().ino;
        let base = vfs.mkdir(ROOT_INO, b"base", 0, 0, 0o755).unwrap().ino;
        let first = view(&vfs, parent);
        let root = first.root;
        registry::Registry::new(vec![first])
            .unwrap()
            .install_fixture();

        let draining = &vfs.state.namespace.deferred.draining;
        draining.store(true, Ordering::Release);
        let pending = vfs
            .mkdir_with_deferred_metadata_admission(base, b"pending", 0, 0, 0o755, rt.handle())
            .unwrap()
            .ino;
        assert!(matches!(
            meta.get_attr(pending),
            Err(studiofs_meta::MetaError::InodeNotFound(_))
        ));
        let mut rename =
            std::pin::pin!(vfs.rename_inner(ROOT_INO, b"parent", pending, b"moved", false));
        assert!(futures::poll!(rename.as_mut()).is_pending());
        vfs.rename(ROOT_INO, b"base", ROOT_INO, destination, false)
            .unwrap();
        assert_eq!(meta.lookup(ROOT_INO, destination).unwrap().ino, base);
        draining.store(false, Ordering::Release);
        vfs.schedule_deferred_namespace_metadata_drain(rt.handle());
        let result = tokio::time::timeout(std::time::Duration::from_secs(3), rename)
            .await
            .unwrap();
        assert_eq!(meta.lookup(base, b"pending").unwrap().ino, pending);
        if excluded {
            protected(result);
            assert_eq!(meta.lookup(ROOT_INO, b"parent").unwrap().ino, parent);
        } else {
            result.unwrap();
            assert_eq!(meta.lookup(pending, b"moved").unwrap().ino, parent);
        }
        assert_eq!(vfs.lookup(parent, b"Mount").unwrap().ino, root);
    });
}

pub(super) async fn install_byos_ignore_rules(vfs: &StudioVfs, rules_bytes: &[u8]) {
    vfs.wait_for_ignore_rules_bootstrap().await;
    let rules = vfs.create(ROOT_INO, b"rules.stage", 0, 0, 0o644).unwrap();
    let fh = vfs
        .open_file(rules.ino, super::super::OpenFlags::RDWR, true)
        .unwrap();
    vfs.write_fh(fh, rules.ino, 0, rules_bytes).await.unwrap();
    vfs.fsync(rules.ino, false).await.unwrap();
    vfs.release_fh(fh).await.unwrap();
    let mut changes = vfs.subscribe_ignore_rules_changes();
    vfs.rename(ROOT_INO, b"rules.stage", ROOT_INO, b".studiofsignore", true)
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), changes.recv())
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn shared_namespace_trash_retain_rechecks_moved_destination() {
    use studiofs_meta::trash::MetaVolumeSettings;
    use studiofs_meta::{MetaInodes, MetaNamespace};

    let temp = studiofs_test_support::workspace_target_tempdir("byos-trash-retain-dst-");
    let (rt, vfs, meta) = make_unstarted_test_vfs(&temp, "byos-trash-retain-dst");
    let _guard = rt.enter();
    rt.block_on(async {
        meta.compare_and_set_trash_days(0, 7).unwrap().unwrap();
        let parent = vfs.mkdir(ROOT_INO, b"parent", 0, 0, 0o755).unwrap().ino;
        let base = vfs.mkdir(ROOT_INO, b"base", 0, 0, 0o755).unwrap().ino;
        let first = view(&vfs, parent);
        let root = first.root;
        registry::Registry::new(vec![first])
            .unwrap()
            .install_fixture();

        let draining = &vfs.state.namespace.deferred.draining;
        draining.store(true, Ordering::Release);
        let pending = vfs
            .mkdir_with_deferred_metadata_admission(base, b"pending", 0, 0, 0o755, rt.handle())
            .unwrap()
            .ino;
        assert!(matches!(
            meta.get_attr(pending),
            Err(studiofs_meta::MetaError::InodeNotFound(_))
        ));
        let mut rename =
            std::pin::pin!(vfs.rename_inner(ROOT_INO, b"parent", pending, b"moved", false));
        assert!(futures::poll!(rename.as_mut()).is_pending());
        vfs.rename(ROOT_INO, b"base", ROOT_INO, b".Trash", false)
            .unwrap();
        draining.store(false, Ordering::Release);
        vfs.schedule_deferred_namespace_metadata_drain(rt.handle());
        let result = tokio::time::timeout(std::time::Duration::from_secs(3), rename)
            .await
            .unwrap();
        protected(result);
        assert_eq!(meta.lookup(ROOT_INO, b"parent").unwrap().ino, parent);
        assert_eq!(vfs.lookup(parent, b"Mount").unwrap().ino, root);
    });
}

#[test]
fn shared_namespace_trash_retain_rechecks_source_gaining_projection() {
    use studiofs_meta::MetaNamespace;
    use studiofs_meta::trash::MetaVolumeSettings;

    let temp = studiofs_test_support::workspace_target_tempdir("byos-trash-retain-src-");
    let (rt, vfs, meta) = make_unstarted_test_vfs(&temp, "byos-trash-retain-src");
    let _guard = rt.enter();
    rt.block_on(async {
        meta.compare_and_set_trash_days(0, 7).unwrap().unwrap();
        let parent = vfs.mkdir(ROOT_INO, b"parent", 0, 0, 0o755).unwrap().ino;
        let base = vfs.mkdir(ROOT_INO, b"base", 0, 0, 0o755).unwrap().ino;
        let trash = vfs.mkdir(ROOT_INO, b".Trash", 0, 0, 0o755).unwrap().ino;
        let first = view(&vfs, parent);
        let root = first.root;
        registry::Registry::new(vec![first])
            .unwrap()
            .install_fixture();

        let draining = &vfs.state.namespace.deferred.draining;
        draining.store(true, Ordering::Release);
        let _pending_child = vfs
            .mkdir_with_deferred_metadata_admission(base, b"child", 0, 0, 0o755, rt.handle())
            .unwrap()
            .ino;
        let mut rename = std::pin::pin!(vfs.rename_inner(ROOT_INO, b"base", trash, b"base", false));
        assert!(futures::poll!(rename.as_mut()).is_pending());
        vfs.rename(ROOT_INO, b"parent", base, b"parent", false)
            .unwrap();
        draining.store(false, Ordering::Release);
        vfs.schedule_deferred_namespace_metadata_drain(rt.handle());
        let result = tokio::time::timeout(std::time::Duration::from_secs(3), rename)
            .await
            .unwrap();
        protected(result);
        assert_eq!(meta.lookup(ROOT_INO, b"base").unwrap().ino, base);
        assert_eq!(meta.lookup(base, b"parent").unwrap().ino, parent);
        assert_eq!(vfs.lookup(parent, b"Mount").unwrap().ino, root);
    });
}

#[test]
fn shared_namespace_trash_retain_rechecks_source_after_destination_leaves_trash() {
    trash_after_source_and_destination_move(true);
}

#[test]
fn shared_namespace_trash_delete_rechecks_source_after_destination_leaves_trash() {
    trash_after_source_and_destination_move(false);
}

// The operation still removes its source after the trash parent became an ordinary
// directory, so a destination that is safe for a rename must not admit it.
fn trash_after_source_and_destination_move(retain: bool) {
    use studiofs_meta::MetaNamespace;
    use studiofs_meta::trash::MetaVolumeSettings;

    let temp = studiofs_test_support::workspace_target_tempdir("byos-trash-both-");
    let (rt, vfs, meta) = make_unstarted_test_vfs(&temp, "byos-trash-both");
    let _guard = rt.enter();
    rt.block_on(async {
        if retain {
            meta.compare_and_set_trash_days(0, 7).unwrap().unwrap();
        }
        let parent = vfs.mkdir(ROOT_INO, b"parent", 0, 0, 0o755).unwrap().ino;
        let keep = vfs.create(parent, b"keep", 0, 0, 0o644).unwrap().ino;
        let base = vfs.mkdir(ROOT_INO, b"base", 0, 0, 0o755).unwrap().ino;
        let trash = vfs.mkdir(ROOT_INO, b".Trash", 0, 0, 0o755).unwrap().ino;
        let first = view(&vfs, parent);
        let root = first.root;
        registry::Registry::new(vec![first])
            .unwrap()
            .install_fixture();

        let draining = &vfs.state.namespace.deferred.draining;
        draining.store(true, Ordering::Release);
        vfs.mkdir_with_deferred_metadata_admission(base, b"child", 0, 0, 0o755, rt.handle())
            .unwrap();
        let mut rename = std::pin::pin!(vfs.rename_inner(ROOT_INO, b"base", trash, b"base", false));
        assert!(futures::poll!(rename.as_mut()).is_pending());
        vfs.rename(ROOT_INO, b"parent", base, b"parent", false)
            .unwrap();
        vfs.rename(ROOT_INO, b".Trash", ROOT_INO, b"active", false)
            .unwrap();
        draining.store(false, Ordering::Release);
        vfs.schedule_deferred_namespace_metadata_drain(rt.handle());
        let result = tokio::time::timeout(std::time::Duration::from_secs(3), rename)
            .await
            .unwrap();
        protected(result);
        assert_eq!(meta.lookup(ROOT_INO, b"base").unwrap().ino, base);
        assert_eq!(meta.lookup(base, b"parent").unwrap().ino, parent);
        assert_eq!(meta.lookup(parent, b"keep").unwrap().ino, keep);
        assert_eq!(vfs.lookup(parent, b"Mount").unwrap().ino, root);
    });
}

#[test]
fn shared_namespace_trash_delete_rechecks_moved_destination_without_deleting_children() {
    use studiofs_meta::MetaNamespace;

    let temp = studiofs_test_support::workspace_target_tempdir("byos-trash-del-dst-");
    let (rt, vfs, meta) = make_unstarted_test_vfs(&temp, "byos-trash-del-dst");
    let _guard = rt.enter();
    rt.block_on(async {
        let parent = vfs.mkdir(ROOT_INO, b"parent", 0, 0, 0o755).unwrap().ino;
        let keep = vfs.create(parent, b"keep", 0, 0, 0o644).unwrap().ino;
        let base = vfs.mkdir(ROOT_INO, b"base", 0, 0, 0o755).unwrap().ino;
        let first = view(&vfs, parent);
        let root = first.root;
        registry::Registry::new(vec![first])
            .unwrap()
            .install_fixture();

        let draining = &vfs.state.namespace.deferred.draining;
        draining.store(true, Ordering::Release);
        let pending = vfs
            .mkdir_with_deferred_metadata_admission(base, b"pending", 0, 0, 0o755, rt.handle())
            .unwrap()
            .ino;
        let mut rename =
            std::pin::pin!(vfs.rename_inner(ROOT_INO, b"parent", pending, b"moved", false));
        assert!(futures::poll!(rename.as_mut()).is_pending());
        vfs.rename(ROOT_INO, b"base", ROOT_INO, b".Trash", false)
            .unwrap();
        draining.store(false, Ordering::Release);
        vfs.schedule_deferred_namespace_metadata_drain(rt.handle());
        let result = tokio::time::timeout(std::time::Duration::from_secs(3), rename)
            .await
            .unwrap();
        protected(result);
        assert_eq!(meta.lookup(ROOT_INO, b"parent").unwrap().ino, parent);
        assert_eq!(meta.lookup(parent, b"keep").unwrap().ino, keep);
        assert_eq!(vfs.lookup(parent, b"Mount").unwrap().ino, root);
    });
}

#[test]
fn shared_namespace_trash_delete_rechecks_source_gaining_projection() {
    use studiofs_meta::MetaNamespace;

    let temp = studiofs_test_support::workspace_target_tempdir("byos-trash-del-src-");
    let (rt, vfs, meta) = make_unstarted_test_vfs(&temp, "byos-trash-del-src");
    let _guard = rt.enter();
    rt.block_on(async {
        let parent = vfs.mkdir(ROOT_INO, b"parent", 0, 0, 0o755).unwrap().ino;
        let keep = vfs.create(parent, b"keep", 0, 0, 0o644).unwrap().ino;
        let base = vfs.mkdir(ROOT_INO, b"base", 0, 0, 0o755).unwrap().ino;
        let trash = vfs.mkdir(ROOT_INO, b".Trash", 0, 0, 0o755).unwrap().ino;
        let first = view(&vfs, parent);
        let root = first.root;
        registry::Registry::new(vec![first])
            .unwrap()
            .install_fixture();

        let draining = &vfs.state.namespace.deferred.draining;
        draining.store(true, Ordering::Release);
        let _pending_child = vfs
            .mkdir_with_deferred_metadata_admission(base, b"child", 0, 0, 0o755, rt.handle())
            .unwrap()
            .ino;
        let mut rename = std::pin::pin!(vfs.rename_inner(ROOT_INO, b"base", trash, b"base", false));
        assert!(futures::poll!(rename.as_mut()).is_pending());
        vfs.rename(ROOT_INO, b"parent", base, b"parent", false)
            .unwrap();
        draining.store(false, Ordering::Release);
        vfs.schedule_deferred_namespace_metadata_drain(rt.handle());
        let result = tokio::time::timeout(std::time::Duration::from_secs(3), rename)
            .await
            .unwrap();
        protected(result);
        assert_eq!(meta.lookup(ROOT_INO, b"base").unwrap().ino, base);
        assert_eq!(meta.lookup(base, b"parent").unwrap().ino, parent);
        assert_eq!(meta.lookup(parent, b"keep").unwrap().ino, keep);
        assert_eq!(vfs.lookup(parent, b"Mount").unwrap().ino, root);
    });
}

#[test]
fn shared_namespace_trash_restore_protects_projection_slot() {
    use super::super::FileSessionOperation;
    use studiofs_meta::MetaNamespace;
    use studiofs_meta::trash::MetaVolumeSettings;

    let temp = studiofs_test_support::workspace_target_tempdir("byos-trash-restore-");
    let (rt, vfs, meta) = make_unstarted_test_vfs(&temp, "byos-trash-restore");
    let _guard = rt.enter();
    rt.block_on(async {
        meta.compare_and_set_trash_days(0, 7).unwrap().unwrap();
        let parent = vfs.mkdir(ROOT_INO, b"parent", 0, 0, 0o755).unwrap().ino;
        let trash = vfs.mkdir(ROOT_INO, b".Trash", 0, 0, 0o755).unwrap().ino;
        let file = vfs.create(ROOT_INO, b"gone", 0, 0, 0o644).unwrap().ino;
        vfs.rename(ROOT_INO, b"gone", trash, b"gone", false)
            .unwrap();
        let receipt = vfs
            .visible_trash_receipts()
            .unwrap()
            .into_iter()
            .find(|&receipt| {
                meta.retained_entry(receipt)
                    .unwrap()
                    .is_some_and(|entry| entry.inode == file)
            })
            .unwrap();
        let first = view(&vfs, parent);
        let root = first.root;
        registry::Registry::new(vec![first])
            .unwrap()
            .install_fixture();

        protected(
            vfs.restore_retained_entry(meta.as_ref(), receipt, parent, b"Mount")
                .await,
        );
        assert_eq!(vfs.lookup(parent, b"Mount").unwrap().ino, root);
        // Restoring into an unrelated ordinary slot still works.
        vfs.restore_retained_entry(meta.as_ref(), receipt, parent, b"restored")
            .await
            .unwrap();
        assert_eq!(meta.lookup(parent, b"restored").unwrap().ino, file);
        assert_eq!(vfs.lookup(parent, b"Mount").unwrap().ino, root);
    });

    // Excluded parent becomes live after initial check while restore waits on source gates.
    let temp = studiofs_test_support::workspace_target_tempdir("byos-trash-restore-race-");
    let (rt, vfs, meta) = make_unstarted_test_vfs(&temp, "byos-trash-restore-race");
    let _guard = rt.enter();
    rt.block_on(async {
        meta.compare_and_set_trash_days(0, 7).unwrap().unwrap();
        let holder = vfs.mkdir(ROOT_INO, b".trash", 0, 0, 0o755).unwrap().ino;
        let parent = vfs.mkdir(holder, b"parent", 0, 0, 0o755).unwrap().ino;
        let trash = vfs.mkdir(ROOT_INO, b".Trashes", 0, 0, 0o755).unwrap().ino;
        let file = vfs.create(ROOT_INO, b"gone", 0, 0, 0o644).unwrap().ino;
        vfs.rename(ROOT_INO, b"gone", trash, b"gone", false)
            .unwrap();
        let receipt = vfs
            .visible_trash_receipts()
            .unwrap()
            .into_iter()
            .find(|&receipt| {
                meta.retained_entry(receipt)
                    .unwrap()
                    .is_some_and(|entry| entry.inode == file)
            })
            .unwrap();
        let first = view(&vfs, parent);
        let root = first.root;
        registry::Registry::new(vec![first])
            .unwrap()
            .install_fixture();

        let source_permit = vfs
            .state
            .file_session
            .enter_op(file, FileSessionOperation::Write)
            .await;
        let mut restore =
            std::pin::pin!(vfs.restore_retained_entry(meta.as_ref(), receipt, parent, b"Mount"));
        assert!(futures::poll!(restore.as_mut()).is_pending());
        vfs.rename(ROOT_INO, b".trash", ROOT_INO, b"active", false)
            .unwrap();
        drop(source_permit);
        let result = tokio::time::timeout(std::time::Duration::from_secs(3), restore)
            .await
            .unwrap();
        protected(result);
        assert!(meta.lookup(parent, b"Mount").is_err());
        assert_eq!(vfs.lookup(parent, b"Mount").unwrap().ino, root);
    });
}

#[test]
fn shared_namespace_scratch_demote_rechecks_source_gaining_projection() {
    use studiofs_meta::MetaNamespace;

    let temp = studiofs_test_support::workspace_target_tempdir("byos-scratch-demote-src-");
    let (rt, vfs, meta) = make_unstarted_test_vfs(&temp, "byos-scratch-demote-src");
    let _guard = rt.enter();
    vfs.start().unwrap();
    rt.block_on(async {
        install_byos_ignore_rules(&vfs, b"build/\n").await;
        let parent = vfs.mkdir(ROOT_INO, b"parent", 0, 0, 0o755).unwrap().ino;
        let base = vfs.mkdir(ROOT_INO, b"base", 0, 0, 0o755).unwrap().ino;
        let scratch = vfs.mkdir(ROOT_INO, b"build", 0, 0, 0o755).unwrap().ino;
        assert!(vfs.is_scratch_inode(scratch).unwrap());
        let first = view(&vfs, parent);
        let root = first.root;
        registry::Registry::new(vec![first])
            .unwrap()
            .install_fixture();

        let draining = &vfs.state.namespace.deferred.draining;
        draining.store(true, Ordering::Release);
        let _pending_child = vfs
            .mkdir_with_deferred_metadata_admission(base, b"child", 0, 0, 0o755, rt.handle())
            .unwrap()
            .ino;
        let mut rename =
            std::pin::pin!(vfs.rename_inner(ROOT_INO, b"base", scratch, b"base", false));
        assert!(futures::poll!(rename.as_mut()).is_pending());
        vfs.rename(ROOT_INO, b"parent", base, b"parent", false)
            .unwrap();
        draining.store(false, Ordering::Release);
        vfs.schedule_deferred_namespace_metadata_drain(rt.handle());
        let result = tokio::time::timeout(std::time::Duration::from_secs(3), rename)
            .await
            .unwrap();
        protected(result);
        assert!(!vfs.is_scratch_inode(parent).unwrap());
        assert_eq!(meta.lookup(ROOT_INO, b"base").unwrap().ino, base);
        assert_eq!(meta.lookup(base, b"parent").unwrap().ino, parent);
        assert_eq!(vfs.lookup(parent, b"Mount").unwrap().ino, root);
        vfs.shutdown(std::time::Duration::from_secs(3))
            .await
            .unwrap();
    });
}

#[test]
fn shared_namespace_scratch_demote_rechecks_destination_demoted_to_scratch() {
    use studiofs_meta::MetaNamespace;

    let temp = studiofs_test_support::workspace_target_tempdir("byos-scratch-demote-dst-");
    let (rt, vfs, meta) = make_unstarted_test_vfs(&temp, "byos-scratch-demote-dst");
    let _guard = rt.enter();
    vfs.start().unwrap();
    rt.block_on(async {
        install_byos_ignore_rules(&vfs, b"build/\n").await;
        let parent = vfs.mkdir(ROOT_INO, b"parent", 0, 0, 0o755).unwrap().ino;
        let base = vfs.mkdir(ROOT_INO, b"base", 0, 0, 0o755).unwrap().ino;
        let dest = vfs.mkdir(base, b"dest", 0, 0, 0o755).unwrap().ino;
        let scratch = vfs.mkdir(ROOT_INO, b"build", 0, 0, 0o755).unwrap().ino;
        assert!(vfs.is_scratch_inode(scratch).unwrap());
        let first = view(&vfs, parent);
        let root = first.root;
        registry::Registry::new(vec![first])
            .unwrap()
            .install_fixture();

        let draining = &vfs.state.namespace.deferred.draining;
        draining.store(true, Ordering::Release);
        let pending_moved = vfs
            .mkdir_with_deferred_metadata_admission(dest, b"moved", 0, 0, 0o755, rt.handle())
            .unwrap()
            .ino;
        let mut rename =
            std::pin::pin!(vfs.rename_inner(ROOT_INO, b"parent", dest, b"moved", true));
        assert!(futures::poll!(rename.as_mut()).is_pending());
        draining.store(false, Ordering::Release);
        vfs.schedule_deferred_namespace_metadata_drain(rt.handle());
        vfs.wait_for_deferred_namespace_create(pending_moved)
            .await
            .unwrap();
        vfs.rename(ROOT_INO, b"base", scratch, b"base", false)
            .unwrap();
        assert!(vfs.is_scratch_inode(dest).unwrap());
        let result = tokio::time::timeout(std::time::Duration::from_secs(3), rename)
            .await
            .unwrap();
        protected(result);
        assert!(!vfs.is_scratch_inode(parent).unwrap());
        assert_eq!(meta.lookup(ROOT_INO, b"parent").unwrap().ino, parent);
        assert_eq!(vfs.lookup(parent, b"Mount").unwrap().ino, root);
        vfs.shutdown(std::time::Duration::from_secs(3))
            .await
            .unwrap();
    });
}

#[test]
fn shared_namespace_scratch_promote_rechecks_replaced_projection_ancestor() {
    use studiofs_meta::MetaNamespace;

    let temp = studiofs_test_support::workspace_target_tempdir("byos-scratch-promote-");
    let (rt, vfs, meta) = make_unstarted_test_vfs(&temp, "byos-scratch-promote");
    let _guard = rt.enter();
    vfs.start().unwrap();
    rt.block_on(async {
        install_byos_ignore_rules(&vfs, b"build/\n").await;
        let parent = vfs.mkdir(ROOT_INO, b"parent", 0, 0, 0o755).unwrap().ino;
        let target = vfs.mkdir(ROOT_INO, b"target", 0, 0, 0o755).unwrap().ino;
        let scratch = vfs.mkdir(ROOT_INO, b"build", 0, 0, 0o755).unwrap().ino;
        let src = vfs.mkdir(scratch, b"src", 0, 0, 0o755).unwrap().ino;
        assert!(vfs.is_scratch_inode(src).unwrap());
        let first = view(&vfs, parent);
        let root = first.root;
        registry::Registry::new(vec![first])
            .unwrap()
            .install_fixture();

        let gate = vfs.retained_restore_gate.lock().await;
        let mut rename =
            std::pin::pin!(vfs.rename_inner(scratch, b"src", ROOT_INO, b"target", true));
        assert!(futures::poll!(rename.as_mut()).is_pending());
        vfs.rename(ROOT_INO, b"target", ROOT_INO, b"old", false)
            .unwrap();
        assert_eq!(meta.lookup(ROOT_INO, b"old").unwrap().ino, target);
        vfs.rename(ROOT_INO, b"parent", ROOT_INO, b"target", false)
            .unwrap();
        drop(gate);
        let result = tokio::time::timeout(std::time::Duration::from_secs(3), rename)
            .await
            .unwrap();
        protected(result);
        assert_eq!(meta.lookup(ROOT_INO, b"target").unwrap().ino, parent);
        assert_eq!(vfs.lookup(parent, b"Mount").unwrap().ino, root);
        vfs.shutdown(std::time::Duration::from_secs(3))
            .await
            .unwrap();
    });
}

#[test]
fn shared_namespace_rmdir_rechecks_unexcluded_projection_ancestor() {
    use super::super::FileSessionOperation;
    use studiofs_meta::MetaNamespace;

    let temp = studiofs_test_support::workspace_target_tempdir("byos-rmdir-unexclude-");
    let (rt, vfs, meta) = make_unstarted_test_vfs(&temp, "byos-rmdir-unexclude");
    let _guard = rt.enter();
    rt.block_on(async {
        let holder = vfs.mkdir(ROOT_INO, b".trash", 0, 0, 0o755).unwrap().ino;
        let parent = vfs.mkdir(holder, b"parent", 0, 0, 0o755).unwrap().ino;
        let first = view(&vfs, parent);
        let root = first.root;
        registry::Registry::new(vec![first])
            .unwrap()
            .install_fixture();

        let permit = vfs
            .state
            .file_session
            .enter_op(holder, FileSessionOperation::Delete)
            .await;
        let mut rmdir = std::pin::pin!(vfs.rmdir_inner(holder, b"parent"));
        assert!(futures::poll!(rmdir.as_mut()).is_pending());
        vfs.rename(ROOT_INO, b".trash", ROOT_INO, b"active", false)
            .unwrap();
        drop(permit);
        let result = tokio::time::timeout(std::time::Duration::from_secs(3), rmdir)
            .await
            .unwrap();
        protected(result);
        assert_eq!(meta.lookup(holder, b"parent").unwrap().ino, parent);
        assert_eq!(vfs.lookup(parent, b"Mount").unwrap().ino, root);
    });
}

#[test]
fn shared_namespace_unrelated_trash_and_scratch_moves_still_succeed() {
    use studiofs_meta::MetaNamespace;
    use studiofs_meta::trash::MetaVolumeSettings;

    let temp = studiofs_test_support::workspace_target_tempdir("byos-safe-trash-scratch-");
    let (rt, vfs, meta) = make_unstarted_test_vfs(&temp, "byos-safe-trash-scratch");
    let _guard = rt.enter();
    vfs.start().unwrap();
    rt.block_on(async {
        install_byos_ignore_rules(&vfs, b"build/\n").await;
        meta.compare_and_set_trash_days(0, 7).unwrap().unwrap();
        let parent = vfs.mkdir(ROOT_INO, b"parent", 0, 0, 0o755).unwrap().ino;
        let trash = vfs.mkdir(ROOT_INO, b".Trash", 0, 0, 0o755).unwrap().ino;
        let scratch = vfs.mkdir(ROOT_INO, b"build", 0, 0, 0o755).unwrap().ino;
        let first = view(&vfs, parent);
        let root = first.root;
        registry::Registry::new(vec![first])
            .unwrap()
            .install_fixture();

        let other = vfs.mkdir(ROOT_INO, b"other", 0, 0, 0o755).unwrap().ino;
        vfs.rename(ROOT_INO, b"other", scratch, b"other", false)
            .unwrap();
        assert!(vfs.is_scratch_inode(other).unwrap());
        vfs.rename(scratch, b"other", ROOT_INO, b"promoted", false)
            .unwrap();
        assert!(!vfs.is_scratch_inode(other).unwrap());
        assert_eq!(meta.lookup(ROOT_INO, b"promoted").unwrap().ino, other);

        vfs.rename(ROOT_INO, b"promoted", trash, b"promoted", false)
            .unwrap();
        assert!(meta.lookup(ROOT_INO, b"promoted").is_err());

        meta.compare_and_set_trash_days(1, 0).unwrap().unwrap();
        let temp_dir = vfs.mkdir(ROOT_INO, b"temp_dir", 0, 0, 0o755).unwrap().ino;
        let _child = vfs.create(temp_dir, b"child", 0, 0, 0o644).unwrap().ino;
        vfs.rename(ROOT_INO, b"temp_dir", trash, b"temp_dir", false)
            .unwrap();
        assert!(meta.lookup(ROOT_INO, b"temp_dir").is_err());

        let empty = vfs.mkdir(ROOT_INO, b"empty", 0, 0, 0o755).unwrap().ino;
        assert_eq!(meta.lookup(ROOT_INO, b"empty").unwrap().ino, empty);
        vfs.rmdir(ROOT_INO, b"empty").unwrap();
        assert_eq!(vfs.lookup(parent, b"Mount").unwrap().ino, root);

        vfs.shutdown(std::time::Duration::from_secs(3))
            .await
            .unwrap();
    });
}

#[tokio::test]
async fn inventory_key_and_scan_byte_limits() {
    let fake = Fake::default();
    for name in ["large_key", "large_bytes"] {
        assert!(
            matches!(
                inventory::scan(&fake, name, || Ok(()), |_| ()).await,
                Err(ErrorKind::FileTooLarge)
            ),
            "{name}"
        );
    }
}

#[test]
fn refresh_restarts_lookup_getattr_and_enumeration_on_one_new_flight() {
    fixture(async |vfs, parent| {
        let view = view(vfs, parent);
        let file = view.lookup(view.root, b"z").await.unwrap();
        view.refresh().unwrap();
        view.provider.hold.store(true, Ordering::Relaxed);
        let before = view.provider.calls.load(Ordering::Relaxed);
        let mut lookup = std::pin::pin!(view.lookup(view.root, b"new"));
        let mut attr = std::pin::pin!(view.getattr(file.ino));
        let mut list = std::pin::pin!(view.entries(view.root, true));
        assert!(futures::poll!(&mut lookup).is_pending());
        assert!(futures::poll!(&mut attr).is_pending());
        assert!(futures::poll!(&mut list).is_pending());
        view.refresh().unwrap();
        view.provider.uploaded.store(true, Ordering::Relaxed);
        view.provider.hold.store(false, Ordering::Relaxed);
        view.provider.release.notify_one();
        let (lookup, attr, list) = tokio::join!(lookup, attr, list);
        assert_eq!(file.ino, attr.unwrap().ino);
        let new = lookup.unwrap().ino;
        assert!(list.unwrap().0.iter().any(|e| e.ino == new));
        // One interrupted page, then the full three-page scan.
        assert_eq!(view.provider.calls.load(Ordering::Relaxed) - before, 4);
    });
}

#[test]
fn repeated_refresh_restarts_lookup_but_reconnect_fences_pending_lookup() {
    fixture(async |vfs, parent| {
        let view = view(vfs, parent);
        view.provider.hold.store(true, Ordering::Relaxed);
        let mut lookup = std::pin::pin!(view.lookup(view.root, b"z"));
        for _ in 0..2 {
            assert!(futures::poll!(&mut lookup).is_pending());
            view.refresh().unwrap();
            view.provider.release.notify_one();
        }
        view.provider.hold.store(false, Ordering::Relaxed);
        assert_eq!(lookup.await.unwrap().size, 5);
        assert_eq!(view.provider.calls.load(Ordering::Relaxed), 5);
        view.refresh().unwrap();
        view.provider.hold.store(true, Ordering::Relaxed);
        let mut pending = std::pin::pin!(view.lookup(view.root, b"z"));
        assert!(futures::poll!(&mut pending).is_pending());
        let ticket = view.suspend();
        assert!(view.resume_verified(&ticket, view.identity));
        view.provider.hold.store(false, Ordering::Relaxed);
        view.provider.release.notify_one();
        assert!(matches!(pending.await, Err(VfsError::Io(e)) if e.kind()==ErrorKind::NotFound));
        assert_eq!(view.provider.calls.load(Ordering::Relaxed), 6);
    });
}

#[derive(Default)]
struct Changes(Mutex<Vec<ProjectedInvalidation>>);
impl crate::KernelInvalidator for Changes {
    fn inval_inode(&self, _: Ino) {}
    fn inval_projected_directory(&self, _: Ino, _: &[u8], tree: ProjectedInvalidation) {
        self.0.lock().push(tree);
    }
}

#[test]
fn byos_projected_actions_follow_visibility() {
    fixture(async |vfs, parent| {
        let changes = Arc::new(Changes::default());
        vfs.set_kernel_invalidator(changes.clone());
        let p = view(vfs, parent);
        p.refresh().unwrap();
        let ticket = p.suspend();
        assert!(p.resume_verified(&ticket, p.identity));
        assert!(p.retire(p.identity));
        use ProjectedChange::*;
        assert_eq!(
            changes
                .0
                .lock()
                .iter()
                .map(|t| t.change)
                .collect::<Vec<_>>(),
            [Added, Modified, Removed, Added, Removed]
        );
    });
}

#[test]
fn byos_projected_pages_survive_detach_without_provider_or_newer_nodes() {
    fixture(async |vfs, parent| {
        let changes = Arc::new(Changes::default());
        vfs.set_kernel_invalidator(changes.clone());
        let p = view(vfs, parent);
        let dir = p.lookup(p.root, b"dir").await.unwrap();
        let file = p.lookup(dir.ino, b"x").await.unwrap();
        let calls = || {
            (
                p.provider.calls.load(Ordering::Relaxed),
                p.provider.stats.load(Ordering::Relaxed),
            )
        };
        let before = calls();
        p.refresh().unwrap();
        let mut refresh = changes.0.lock().pop().unwrap();
        let root = p.node(p.root).unwrap();
        for i in 0..8193 {
            p.child(&root, &format!("child-{i}"), false).unwrap();
        }
        let _ = p.suspend();
        assert!(p.retire(p.identity));
        let mut retired = changes.0.lock().pop().unwrap();
        assert_eq!(before, calls());
        drop(p);
        let mut first = refresh.next_page(1);
        assert_eq!(first.len(), 1);
        first.extend(refresh.next_page(16));
        assert_eq!(
            first[1..],
            [
                (dir.ino, "dir".into(), FileType::Directory),
                (file.ino, "dir/x".into(), file.kind)
            ]
        );
        assert!(refresh.next_page(1).is_empty());
        let mut seen = std::collections::HashSet::new();
        loop {
            let page = retired.next_page(usize::MAX);
            if page.is_empty() {
                break;
            }
            assert!(page.len() <= 256);
            for (ino, _, _) in page {
                assert!(seen.insert(ino));
            }
        }
        assert_eq!(seen.len(), 8196);
    });
}

#[test]
fn byos_projected_parent_already_deleted_is_not_a_failure() {
    fixture(async |vfs, parent| {
        let resolver = vfs.namespace_resolver(crate::NamespacePathStyle::Windows);
        let child = vfs.mkdir(parent, b"temporary", 0, 0, 0o755).unwrap().ino;
        assert!(resolver.projected_parent_path(child).unwrap().is_some());
        vfs.rmdir(parent, b"temporary").unwrap();
        assert_eq!(resolver.projected_parent_path(child).unwrap(), None);
    });
}

#[test]
fn byos_projected_inaccessible_parent_is_not_a_delivery_failure() {
    fixture(async |vfs, parent| {
        vfs.set_acl_rule(parent, "*", AccessLevel::NoAccess)
            .unwrap();
        let resolver = vfs.namespace_resolver(crate::NamespacePathStyle::Windows);
        assert_eq!(resolver.projected_parent_path(parent).unwrap(), None);
    });
}
