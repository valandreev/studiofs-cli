use super::*;
use crate::find::FindFilters;
use crate::vfs::tests::make_unstarted_test_vfs;
use studiofs_meta::MetaEngine;
use studiofs_meta::RedbMetaEngine;
use studiofs_meta::engine::{MetaFsOps, MetaInodes, MetaPayloadObjects};
use studiofs_meta::schema::counters::NEXT_EVENT_SEQ;

fn fixture() -> (
    tempfile::TempDir,
    Arc<tokio::runtime::Runtime>,
    Arc<StudioVfs>,
    Arc<RedbMetaEngine>,
) {
    let tmp = studiofs_test_support::workspace_target_tempdir("find-");
    let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "find");
    (tmp, rt, vfs, meta)
}

fn reference(vfs: &StudioVfs, ino: Ino, path: Vec<u8>, entries: &mut Vec<(Vec<u8>, InodeAttr)>) {
    let attr = vfs.getattr(ino).unwrap();
    let dir = attr.kind == FileType::Directory;
    entries.push((path.clone(), attr));
    if !dir {
        return;
    }
    let mut children = vfs.readdir(ino).unwrap();
    children.sort_by(|a, b| a.name.cmp(&b.name));
    for child in children {
        if ino == ROOT_INO && is_probable_trash_component(&child.name) {
            continue;
        }
        let mut rel = if path == b"." {
            vec![]
        } else {
            let mut p = path.clone();
            p.push(b'/');
            p
        };
        rel.extend_from_slice(&child.name);
        reference(vfs, child.ino, rel, entries);
    }
}

#[test]
fn serving_view_matches_mount_without_payload_demand() {
    let (_tmp, rt, vfs, meta) = fixture();
    let dirty = meta.create_file(ROOT_INO, b"middle", 0, 0, 0o644).unwrap();
    let renamed = meta.create_file(ROOT_INO, b"removed", 0, 0, 0o644).unwrap();
    for ino in [dirty.ino, renamed.ino] {
        assert!(
            meta.publish_regular_file_overlay_to_base_if_matches(ino, 0)
                .unwrap()
        );
    }
    let events = meta
        .read_events_range(1, meta.get_counter(NEXT_EVENT_SEQ).unwrap())
        .unwrap();
    meta.apply_replica_events_to_base(&events).unwrap();
    meta.rename(ROOT_INO, b"removed", ROOT_INO, b"overlay")
        .unwrap();
    meta.link(dirty.ino, ROOT_INO, b"alias").unwrap();
    meta.create_symlink(ROOT_INO, b"loop", b".", 0, 0).unwrap();
    let dir = meta.create_dir(ROOT_INO, b"a", 0, 0, 0o755).unwrap();
    let scratch = vfs
        .store_scratch_entry(b"scratch", InodeAttr::new_dir(0, dir.ino, 0, 0, 0o755))
        .unwrap();
    vfs.store_scratch_entry(b"hit", InodeAttr::new_file(0, scratch.ino, 0, 0, 0o644))
        .unwrap();
    let hidden = meta.create_dir(ROOT_INO, b"hidden", 0, 0, 0o755).unwrap();
    meta.create_file(hidden.ino, b"secret", 0, 0, 0o644)
        .unwrap();
    vfs.set_acl_rule(hidden.ino, "*", AccessLevel::NoAccess)
        .unwrap();
    vfs.mkdir(
        ROOT_INO,
        &vfs.native_trash_profile().root_name(),
        0,
        0,
        0o755,
    )
    .unwrap();
    meta.create_file(ROOT_INO, b"\xff", 0, 0, 0o644).unwrap();
    rt.block_on(vfs.write(dirty.ino, 0, b"unflushed")).unwrap();
    assert_eq!(vfs.peek_dirty_attr(dirty.ino).unwrap().size, 9);
    let pending = InodeAttr::new_file(meta.next_inode().unwrap(), ROOT_INO, 0, 0, 0o600);
    crate::vfs::tests::enqueue_deferred_namespace_create(&vfs, &pending, b"deferred");
    assert!(meta.get_attr(pending.ino).is_err());

    let backend = vfs.local_payload_backend();
    backend.put(801, b"abcd", true).unwrap();
    let mut attr = meta.get_attr(renamed.ino).unwrap();
    attr.size = 4;
    attr.content_epoch += 1;
    attr.upload_state = MetaUploadState::Uploading;
    let slice = SliceRecord::new(
        SliceId(0),
        SliceOrder(0),
        SliceRange::new(0, 4).unwrap(),
        PayloadRef::new_partial(801, 4),
    );
    meta.flush_regular_file_overlay_slices_with_attr(
        attr.ino,
        &[(ChunkId(0), vec![slice])],
        Some(&attr),
    )
    .unwrap();
    let composed = "Café.mov".as_bytes();
    let decomposed = "Cafe\u{301}.mov".as_bytes();
    let nfc = meta.create_file(ROOT_INO, composed, 0, 0, 0o644).unwrap();
    let nfd = meta.create_file(ROOT_INO, decomposed, 0, 0, 0o644).unwrap();
    assert_ne!(nfc.ino, nfd.ino);
    let before = backend.try_object_stats(801).unwrap();
    let reads = || {
        vfs.state
            .read
            .foreground_local_payload_reads
            .load(Ordering::Relaxed)
    };
    let initial_reads = reads();
    let capacity = vfs.prefetch_tx.capacity();
    let tracked = vfs.dir_prefetch.debug_tracked_dir_count();
    // Force a read renewal between canonically equivalent, byte-distinct keys.
    let matcher = FindFilters {
        name: Some("Café.mov".into()),
        ..Default::default()
    }
    .compile()
    .unwrap();
    let mut matches = Vec::new();
    vfs.walk_serving_view(
        b".",
        WalkOptions {
            batch_rows: Some(1),
            ..Default::default()
        },
        &CancellationToken::new(),
        |name, path, depth, attr| matcher.matches(name, path, depth, attr),
        |batch| {
            matches.extend(batch.iter().map(|e| (e.rel_path.clone(), e.attr.ino)));
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(
        matches,
        [(decomposed.to_vec(), nfd.ino), (composed.to_vec(), nfc.ino)]
    );
    // A writer can hold its session throughout a search. Join the actual
    // worker even on a timeout, after releasing the permit it might need.
    let (summary, actual) = rt.block_on(async {
        let session = vfs
            .state
            .file_session
            .enter_op(dirty.ino, FileSessionOperation::Write)
            .await;
        let reader = vfs.clone();
        let mut work = tokio::task::spawn_blocking(move || {
            let mut actual = Vec::new();
            let summary = reader
                .walk_serving_view(
                    b".",
                    WalkOptions::default(),
                    &CancellationToken::new(),
                    |_, _, _, _| {
                        assert!(crate::debug_lock_stack().is_empty());
                        true
                    },
                    |batch| {
                        assert!(crate::debug_lock_stack().is_empty());
                        actual.extend(batch.iter().map(|e| (e.rel_path.clone(), e.attr.clone())));
                        Ok(())
                    },
                )
                .unwrap();
            (summary, actual)
        });
        let result = tokio::time::timeout(Duration::from_secs(3), &mut work).await;
        drop(session);
        match result {
            Ok(joined) => joined.unwrap(),
            Err(_) => {
                work.await.unwrap();
                panic!("search blocked on an open writer");
            }
        }
    });
    assert_eq!(summary.visited, actual.len());
    assert_eq!(summary.matched, actual.len());
    assert!(!summary.truncated);
    assert_eq!(backend.try_object_stats(801).unwrap(), before);
    assert_eq!(reads(), initial_reads);
    assert_eq!(vfs.prefetch_tx.capacity(), capacity);
    assert_eq!(vfs.dir_prefetch.debug_tracked_dir_count(), tracked);
    assert_eq!(
        vfs.fetch_scheduler
            .metrics
            .s3_fetches
            .load(Ordering::Relaxed),
        0
    );
    assert!(meta.get_attr(pending.ino).is_err());
    let names: Vec<_> = actual.iter().map(|(p, _)| p.as_slice()).collect();
    assert_eq!(
        names,
        [
            b".".as_slice(),
            decomposed,
            composed,
            b"a",
            b"a/scratch",
            b"a/scratch/hit",
            b"alias",
            b"deferred",
            b"loop",
            b"middle",
            b"overlay",
            b"\xff"
        ]
    );
    assert_eq!(
        actual
            .iter()
            .filter(|(_, a)| a.ino == dirty.ino && a.size == 9)
            .count(),
        2
    );
    let mut expected = Vec::new();
    reference(&vfs, ROOT_INO, b".".to_vec(), &mut expected);
    assert_eq!(actual, expected);
}

#[test]
fn budget_counts_visible_paths_and_max_depth_prunes_nonmatches() {
    let (_tmp, _rt, vfs, meta) = fixture();
    let dir = meta.create_dir(ROOT_INO, b"a", 0, 0, 0o755).unwrap();
    meta.create_file(dir.ino, b"below", 0, 0, 0o600).unwrap();
    let file = meta.create_file(ROOT_INO, b"b", 0, 0, 0o600).unwrap();
    meta.link(file.ino, ROOT_INO, b"c").unwrap();
    let hidden = meta.create_file(ROOT_INO, b"d", 0, 0, 0o600).unwrap();
    vfs.set_acl_rule(hidden.ino, "*", AccessLevel::NoAccess)
        .unwrap();
    let matcher = FindFilters {
        name: Some("b*".into()),
        max_depth: Some(1),
        ..Default::default()
    }
    .compile()
    .unwrap();
    for limit in 0..=5 {
        let mut names = vec![];
        let stats = vfs
            .walk_serving_view(
                b".",
                WalkOptions {
                    node_budget: Some(limit),
                    max_depth: matcher.max_depth(),
                    ..Default::default()
                },
                &CancellationToken::new(),
                |name, path, depth, attr| {
                    assert!(depth <= 1);
                    matcher.matches(name, path, depth, attr)
                },
                |batch| {
                    names.extend(batch.iter().map(|e| e.rel_path.clone()));
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(stats.visited, limit.min(4));
        assert_eq!(stats.matched, usize::from(limit >= 3));
        assert_eq!(stats.truncated, limit < 4);
        assert_eq!(names.len(), stats.matched);
    }
    assert!(
        vfs.walk_serving_view(
            b"d",
            WalkOptions {
                node_budget: Some(0),
                ..Default::default()
            },
            &CancellationToken::new(),
            |_, _, _, _| true,
            |_| Ok(())
        )
        .is_err()
    );
}

#[test]
fn rename_between_batches_resumes_after_the_raw_name_without_replaying() {
    let (_tmp, _rt, vfs, meta) = fixture();
    for name in [b"a", b"b", b"c"] {
        meta.create_file(ROOT_INO, name, 0, 0, 0o600).unwrap();
    }
    let mut names = Vec::new();
    let mut changed = false;
    let summary = vfs
        .walk_serving_view(
            b".",
            WalkOptions {
                batch_rows: Some(1),
                ..Default::default()
            },
            &CancellationToken::new(),
            |_, _, _, _| true,
            |batch| {
                assert!(crate::debug_lock_stack().is_empty());
                names.extend(batch.iter().map(|e| e.rel_path.clone()));
                if !changed && names.last().is_some_and(|n| n == b"a") {
                    meta.rename(ROOT_INO, b"b", ROOT_INO, b"d").unwrap();
                    meta.create_file(ROOT_INO, b"0", 0, 0, 0o600).unwrap();
                    changed = true;
                }
                Ok(())
            },
        )
        .unwrap();
    assert!(changed);
    assert_eq!(names, [b".", b"a", b"c", b"d"]);
    assert_eq!(summary.visited, 4);
}

#[test]
fn cancellation_and_sink_errors_stop_before_more_work() {
    let (_tmp, _rt, vfs, meta) = fixture();
    for name in [b"a", b"b", b"c"] {
        meta.create_file(ROOT_INO, name, 0, 0, 0o600).unwrap();
    }
    let cancel = CancellationToken::new();
    let options = WalkOptions {
        batch_rows: Some(1),
        ..Default::default()
    };
    let mut calls = 0;
    let result = vfs.walk_serving_view(
        b".",
        options,
        &cancel,
        |_, _, _, _| {
            calls += 1;
            true
        },
        |_| {
            cancel.cancel();
            Ok(())
        },
    );
    assert!(matches!(result,Err(VfsError::Io(e)) if e.kind()==io::ErrorKind::Interrupted));
    assert_eq!(calls, 1);
    assert!(
        vfs.walk_serving_view(b".", options, &cancel, |_, _, _, _| panic!(), |_| panic!())
            .is_err()
    );
    let no_matches = CancellationToken::new();
    let result = vfs.walk_serving_view(
        b".",
        WalkOptions::default(),
        &no_matches,
        |_, _, _, _| {
            no_matches.cancel();
            false
        },
        |_| panic!("no matches to emit"),
    );
    assert!(matches!(result, Err(VfsError::Io(e)) if e.kind() == io::ErrorKind::Interrupted));
    let result = vfs.walk_serving_view(
        b".",
        options,
        &CancellationToken::new(),
        |_, _, _, _| true,
        |_| Err(io::Error::from(io::ErrorKind::BrokenPipe).into()),
    );
    assert!(matches!(result,Err(VfsError::Io(e)) if e.kind()==io::ErrorKind::BrokenPipe));
}

#[test]
fn root_scope_reports_link_and_rejects_traversal_and_virtual_paths() {
    let (_tmp, _rt, vfs, meta) = fixture();
    let link = meta.create_symlink(ROOT_INO, b"loop", b".", 0, 0).unwrap();
    let cancel = CancellationToken::new();
    let stats = vfs
        .walk_serving_view(
            b"loop",
            WalkOptions::default(),
            &cancel,
            |name, path, depth, a| {
                assert_eq!(
                    (name, path, depth, a.ino),
                    (b"loop".as_slice(), b".".as_slice(), 0, link.ino)
                );
                true
            },
            |_| Ok(()),
        )
        .unwrap();
    assert_eq!(stats.visited, 1);
    let raw = b"shot-\xff".as_slice();
    let selected = meta.create_dir(ROOT_INO, raw, 0, 0, 0o755).unwrap();
    for (root, ino) in [(b".".as_slice(), ROOT_INO), (raw, selected.ino)] {
        let stats = vfs
            .walk_serving_view(
                root,
                WalkOptions {
                    max_depth: Some(0),
                    ..Default::default()
                },
                &cancel,
                |name, path, depth, attr| {
                    assert_eq!(
                        (name, path, depth, attr.ino),
                        (root, b".".as_slice(), 0, ino)
                    );
                    true
                },
                |_| Ok(()),
            )
            .unwrap();
        assert_eq!(stats.visited, 1);
    }
    for invalid in [
        b"loop/loop".as_slice(),
        b"",
        b".Trashes/entry",
        b".studiofs-retained/entry",
        b".Spotlight-V100",
        b"../loop",
        b"/loop",
        b".Trash",
        b".studiofs-retained",
        RUNTIME_STATS_FILE_NAME,
    ] {
        assert!(
            vfs.walk_serving_view(
                invalid,
                WalkOptions::default(),
                &cancel,
                |_, _, _, _| true,
                |_| Ok(())
            )
            .is_err()
        );
    }
}

#[test]
fn node_budget_cannot_raise_the_mount_limit() {
    for node_budget in [
        None,
        Some(DEFAULT_SUBTREE_NODE_BUDGET + 1),
        Some(usize::MAX),
    ] {
        // Exercise the actual admission boundary without building a million-row tree.
        let mut walk = Walk::default();
        walk.summary.visited = DEFAULT_SUBTREE_NODE_BUDGET;
        walk.visit(
            b"extra",
            InodeAttr::new_file(10, ROOT_INO, 0, 0, 0o600),
            WalkOptions {
                node_budget,
                ..Default::default()
            },
            &mut |_, _, _, _| true,
        );
        assert!(walk.summary.truncated);
        assert_eq!(walk.summary.visited, DEFAULT_SUBTREE_NODE_BUDGET);
        assert!(walk.matches.is_empty());
    }
}
