use super::{
    OpenFlags,
    tests::{
        make_unstarted_test_vfs, mark_all_overlay_objects_uploaded, publish_current_file_graph,
    },
};

use std::time::Instant;

use studiofs_meta::schema::ROOT_INO;

#[test]
#[ignore = "local demand timing experiment"]
fn demand_callback_latency() {
    let tmp = studiofs_test_support::workspace_target_tempdir("demand-latency-");
    let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "demand-latency");
    rt.block_on(async {
        let ino = vfs
            .create(ROOT_INO, b"data", 1000, 1000, 0o644)
            .unwrap()
            .ino;
        let data = [7; 4096];
        vfs.write(ino, 0, &data).await.unwrap();
        vfs.flush(ino).await.unwrap();
        let (epoch, ids) = mark_all_overlay_objects_uploaded(&vfs, &meta, ino);
        publish_current_file_graph(&meta, ino, epoch, &ids);
        vfs.cancel_pending_uploads_for_inode(ino);
        let reader = vfs.open_file(ino, OpenFlags::RDONLY, false).unwrap();
        let dst = vfs.create(ROOT_INO, b"dst", 1000, 1000, 0o644).unwrap().ino;
        let writer = vfs.open_file(dst, OpenFlags::RDWR, false).unwrap();
        #[cfg(feature = "local-demand")]
        let enabled = std::env::var_os("STUDIOFS_TEST_LOCAL_DEMAND").is_some();
        #[cfg(feature = "local-demand")]
        if enabled {
            vfs.enable_local_demand();
        }
        #[cfg(feature = "shared-demand")]
        let publisher = if enabled && std::env::var_os("STUDIOFS_TEST_SHARED_DEMAND").is_some() {
            use super::demand::shared::{
                controller::Controller,
                tests::{postgres, valkey},
            };
            let volume = uuid::Uuid::new_v4();
            vfs.enable_local_demand().share(volume).unwrap();
            let vfs = vfs.clone();
            let (stop, mut stopped) = tokio::sync::oneshot::channel::<()>();
            let worker = tokio::spawn(async move {
                let (pg, task) = postgres().await;
                let mut sql = Controller::Postgres(&pg);
                sql.initialize().await.unwrap();
                let mut vk = Controller::Valkey(valkey().await);
                let r = vfs.enable_local_demand().share(volume).unwrap();
                let mut timer = tokio::time::interval(std::time::Duration::from_millis(250));
                timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                let mut count = 0;
                loop {
                    tokio::select! {
                        _=&mut stopped=>break,
                        _=timer.tick()=>{
                            sql.publish(r).await.unwrap();
                            vk.publish(r).await.unwrap();
                            count+=1;
                        }
                    }
                }
                drop(pg);
                task.await.unwrap();
                assert!(count > 0);
                eprintln!("paired publications={count}");
            });
            Some((stop, worker))
        } else {
            None
        };
        let mut out = [0; 4096];
        for write in [false, true] {
            let mut ns = Vec::with_capacity(5000);
            for i in 0..5500 {
                let start = Instant::now();
                let n = if write {
                    vfs.write_fh(writer, dst, 0, &data).await
                } else {
                    vfs.read_into_fh(reader, ino, 0, &mut out).await
                }
                .unwrap();
                let elapsed = start.elapsed().as_nanos();
                assert_eq!(n, 4096);
                if !write {
                    assert_eq!(out, data);
                }
                if i >= 500 {
                    ns.push(elapsed);
                }
            }
            #[cfg(feature = "local-demand")]
            if enabled && !write {
                let key = super::demand::DemandKey::BaseRead {
                    ino,
                    object: ids[0],
                };
                assert_eq!(
                    vfs.enable_local_demand().sample(key).unwrap().bytes,
                    5500 * 4096
                );
            }
            ns.sort_unstable();
            eprintln!(
                "write={write} 4KiB ns p50={} p95={} p99={}",
                ns[2499], ns[4749], ns[4949]
            );
        }
        #[cfg(feature = "shared-demand")]
        if let Some((stop, worker)) = publisher {
            stop.send(()).unwrap();
            worker.await.unwrap();
        }
        vfs.release_fh(reader).await.unwrap();
        vfs.release_fh(writer).await.unwrap();
    });
}
