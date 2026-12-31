use super::super::{
    OpenFlags,
    tests::{
        make_unstarted_test_vfs, mark_all_overlay_objects_uploaded, publish_current_file_graph,
    },
};
use super::{CAPACITY, DemandKey, LocalDemand, WINDOW};

use studiofs_meta::engine::MetaInodes;
use studiofs_meta::schema::ROOT_INO;

#[test]
fn demand_requires_accepted_handle_bytes_and_known_payload() {
    let tmp = studiofs_test_support::workspace_target_tempdir("demand-");
    let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "local-demand");
    rt.block_on(async {
        let ino = vfs
            .create(ROOT_INO, b"file", 1000, 1000, 0o644)
            .unwrap()
            .ino;
        let writer = vfs.open_file(ino, OpenFlags::RDWR, false).unwrap();
        let data = [6; 16384];
        assert!(vfs.local_demand.get().is_none());
        let demand = vfs.enable_local_demand();
        assert_eq!(vfs.write_fh(writer, ino, 0, &data).await.unwrap(), 16384);
        vfs.flush_fh(writer).await.unwrap();
        let (epoch, ids) = mark_all_overlay_objects_uploaded(&vfs, &meta, ino);
        let w = DemandKey::AcceptedWrite { ino, epoch };
        assert_eq!(demand.sample(w).unwrap().bytes, 16384);
        publish_current_file_graph(&meta, ino, epoch, &ids);
        vfs.cancel_pending_uploads_for_inode(ino);
        vfs.release_fh(writer).await.unwrap();
        let reader = vfs.open_file(ino, OpenFlags::RDONLY, false).unwrap();
        let key = DemandKey::BaseRead {
            ino,
            object: ids[0],
        };
        let stamp = meta.get_attr(ino).unwrap().atime;
        let mut out = [0; 4096];
        vfs.read_into(ino, 0, &mut out).await.unwrap();
        vfs.read(ino, 0, 4096).await.unwrap();
        assert!(demand.sample(key).is_none());
        for (count, offset) in [0, 4096, 0].into_iter().enumerate() {
            assert_eq!(
                vfs.read_into_fh(reader, ino, offset, &mut out)
                    .await
                    .unwrap(),
                4096
            );
            assert_eq!(out, [6; 4096]);
            let sample = demand.sample(key).unwrap();
            assert_eq!(sample.bytes, (count as u64 + 1) * 4096);
            assert_eq!(sample.revisits, u64::from(count == 2));
        }
        assert_eq!(
            vfs.read_into_fh(reader, ino, 16384, &mut out)
                .await
                .unwrap(),
            0
        );
        assert_eq!(demand.sample(key).unwrap().bytes, 12288);
        assert_eq!(meta.get_attr(ino).unwrap().atime, stamp);
        // A cached handle window has no immutable payload stamp. A hit must
        // not be credited to a guessed generation, even for the same inode.
        let handle = vfs.get_open_file(reader).unwrap();
        handle.replace_read_window(ino, 0, bytes::Bytes::copy_from_slice(&data), 0);
        assert_eq!(
            vfs.read_into_fh(reader, ino, 0, &mut out).await.unwrap(),
            4096
        );
        assert_eq!(demand.sample(key).unwrap().bytes, 12288);
        assert!(vfs.write_fh(reader, ino, 0, &data).await.is_err());
        assert!(
            demand
                .sample(DemandKey::AcceptedWrite {
                    ino,
                    epoch: epoch + 1
                })
                .is_none()
        );
        vfs.release_fh(reader).await.unwrap();
    });
}

#[test]
fn demand_bounds_scans_age_contention_and_restart() {
    let demand = LocalDemand::new();
    let key = DemandKey::BaseRead { ino: 1, object: 7 };
    assert!(demand.sample(key).is_none());
    demand.record(key, 0, 0);
    assert!(demand.sample(key).is_none());
    // One forward pass, with adjacent callbacks inside the same payload.
    for i in 0..1024 {
        demand.record(key, i * 4096, 4096);
    }
    let first = demand.sample(key).unwrap();
    assert_eq!((first.bytes, first.revisits), (4194304, 0));
    let start = {
        let held = demand.slot(key).lock();
        demand.record(key, 0, 4096);
        assert!(demand.sample(key).is_none());
        held.as_ref().unwrap().start
    };
    assert_eq!(demand.sample(key), Some(first));
    assert!(demand.lookup(key, start + WINDOW).is_none());
    assert!(
        demand
            .lookup(key, start - std::time::Duration::from_nanos(1))
            .is_none()
    );
    assert!(LocalDemand::new().sample(key).is_none());
    assert!(
        demand
            .sample(DemandKey::BaseRead { ino: 1, object: 8 })
            .is_none()
    );
    let other = DemandKey::AcceptedWrite { ino: 1, epoch: 7 };
    assert!(demand.sample(other).is_none());
    for object in 1..=4096 {
        let k = DemandKey::BaseRead { ino: 2, object };
        demand.record(k, 0, 128);
        assert_eq!(demand.sample(k).unwrap().revisits, 0);
    }
    assert_eq!(demand.slots.len(), CAPACITY);
    let retained = (1..=4096)
        .filter(|&object| {
            demand
                .sample(DemandKey::BaseRead { ino: 2, object })
                .is_some()
        })
        .count();
    assert!((1..=CAPACITY).contains(&retained));
}

#[test]
fn demand_excludes_read_only_snapshot_mounts() {
    let tmp = studiofs_test_support::workspace_target_tempdir("snapshot-demand-");
    let (rt, mut vfs, meta) = make_unstarted_test_vfs(&tmp, "snapshot-demand");
    let (ino, object) = rt.block_on(async {
        let ino = vfs
            .create(ROOT_INO, b"file", 1000, 1000, 0o644)
            .unwrap()
            .ino;
        vfs.write(ino, 0, b"resident").await.unwrap();
        vfs.flush(ino).await.unwrap();
        let (epoch, ids) = mark_all_overlay_objects_uploaded(&vfs, &meta, ino);
        publish_current_file_graph(&meta, ino, epoch, &ids);
        vfs.cancel_pending_uploads_for_inode(ino);
        (ino, ids[0])
    });
    // Isolate the snapshot role check with the same known resident base payload.
    std::sync::Arc::get_mut(&mut vfs).unwrap().read_only_mount = true;
    rt.block_on(async {
        let demand = vfs.enable_local_demand();
        let reader = vfs.open_file(ino, OpenFlags::RDONLY, false).unwrap();
        let mut out = [0; 8];
        assert_eq!(vfs.read_into_fh(reader, ino, 0, &mut out).await.unwrap(), 8);
        assert_eq!(&out, b"resident");
        assert!(demand.sample(DemandKey::BaseRead { ino, object }).is_none());
        vfs.release_fh(reader).await.unwrap();
    });
}
