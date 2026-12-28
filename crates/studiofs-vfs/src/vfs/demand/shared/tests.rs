use super::controller::Controller;
use crate::vfs::{
    OpenFlags,
    tests::{
        make_unstarted_test_vfs, mark_all_overlay_objects_uploaded, publish_current_file_graph,
    },
};
use std::time::Duration;
use studiofs_meta::{engine::MetaInodes, schema::ROOT_INO};

use super::*;
fn read(object: u64) -> RangeKey {
    RangeKey::Read {
        ino: 1,
        object,
        file: 0,
        payload: 0,
        len: 4096,
    }
}
#[test]
fn repeated_ranges_survive_a_single_large_scan() {
    let r = Reporter::new(Uuid::new_v4());
    let t = Instant::now();
    for _ in 0..4 {
        r.observe(read(1), t);
    }
    // 500 GiB in disjoint 4 MiB selected payloads.
    for i in 0..128000 {
        r.observe(
            RangeKey::Read {
                ino: u64::MAX,
                object: i,
                file: i << 22,
                payload: 0,
                len: 1 << 22,
            },
            t,
        );
    }
    let peer = r.snapshot(t, 100);
    assert_eq!(peer.rows.iter().flatten().count(), ROWS);
    let view = View {
        peers: vec![peer],
        stamp: 100,
        start: t,
    };
    let hot = view.at(read(1), t).unwrap();
    assert_eq!((hot.bytes, hot.revisits, hot.score), (16384, 3, 3));
    assert!(view.at(read(2), t).is_none());
    for row in view.peers[0]
        .rows
        .iter()
        .flatten()
        .filter(|x| x.key != read(1))
    {
        assert_eq!(view.at(row.key, t).unwrap().score, 0);
    }
    assert!(view.at(read(1), t + Duration::from_secs(30)).unwrap().score < hot.score);
    assert!(view.at(read(1), t + WINDOW).is_none());
    assert!(View { stamp: 99, ..view }.at(read(1), t).is_none());
}
fn port(name: &str) -> u16 {
    std::env::var(name).unwrap().parse().unwrap()
}
pub(in crate::vfs) async fn valkey() -> redis::aio::MultiplexedConnection {
    redis::Client::open(("127.0.0.1", port("DEMAND_VK_PORT")))
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap()
}
pub(in crate::vfs) async fn postgres() -> (tokio_postgres::Client, tokio::task::JoinHandle<()>) {
    let (client, conn) = tokio_postgres::Config::new()
        .host("127.0.0.1")
        .port(port("DEMAND_PG_PORT"))
        .user("postgres")
        .connect(tokio_postgres::NoTls)
        .await
        .unwrap();
    (client, tokio::spawn(async move { conn.await.unwrap() }))
}
#[test]
#[ignore = "requires disposable loopback DEMAND_PG_PORT and DEMAND_VK_PORT"]
fn shared_controllers() {
    let tmp = studiofs_test_support::workspace_target_tempdir("shared-demand-");
    let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "shared-demand");
    rt.block_on(async {
        let volume = Uuid::new_v4();
        let ino = vfs
            .create(ROOT_INO, b"resident", 1000, 1000, 0o644)
            .unwrap()
            .ino;
        let fh = vfs.open_file(ino, OpenFlags::RDWR, false).unwrap();
        let r = vfs.enable_local_demand().share(volume).unwrap();
        let data = [7; 8192];
        assert_eq!(vfs.write_fh(fh, ino, 0, &data).await.unwrap(), 8192);
        vfs.flush_fh(fh).await.unwrap();
        let (epoch, ids) = mark_all_overlay_objects_uploaded(&vfs, &meta, ino);
        publish_current_file_graph(&meta, ino, epoch, &ids);
        vfs.cancel_pending_uploads_for_inode(ino);
        vfs.release_fh(fh).await.unwrap();
        let reader = vfs.open_file(ino, OpenFlags::RDONLY, false).unwrap();
        let key = RangeKey::Read {
            ino,
            object: ids[0],
            file: 4096,
            payload: 4096,
            len: 4096,
        };
        let stamp = meta.get_attr(ino).unwrap().atime;
        let mut out = [0; 4096];
        vfs.read_into(ino, 4096, &mut out).await.unwrap();
        for _ in 0..3 {
            assert_eq!(
                vfs.read_into_fh(reader, ino, 4096, &mut out).await.unwrap(),
                4096
            );
            assert_eq!(out, [7; 4096]);
        }
        assert_eq!(meta.get_attr(ino).unwrap().atime, stamp);
        vfs.release_fh(reader).await.unwrap();
        let (pg, task) = postgres().await;
        let (pg2, task2) = postgres().await;
        for (mut c, mut reconnect) in [
            (Controller::Postgres(&pg), Controller::Postgres(&pg2)),
            (
                Controller::Valkey(valkey().await),
                Controller::Valkey(valkey().await),
            ),
        ] {
            c.initialize().await.unwrap();
            c.publish(&Reporter::new(volume)).await.unwrap();
            assert!(c.read(volume).await.unwrap().peers.is_empty());
            assert!(c.read(volume).await.unwrap().sample(key).is_none());
            let batch = c.prepare(r).await.unwrap().unwrap();
            assert!(c.commit(&batch).await.unwrap());
            assert!(!reconnect.commit(&batch).await.unwrap());
            let view = reconnect.read(volume).await.unwrap();
            let hit = view.sample(key).unwrap();
            assert_eq!((hit.bytes, hit.revisits), (12288, 2));
            assert_eq!(
                view.sample(RangeKey::Write {
                    session: r.session,
                    ino,
                    epoch,
                    file: 0,
                    len: 8192
                })
                .unwrap()
                .bytes,
                8192
            );
            let other = Reporter::new(volume);
            for i in 0..128000 {
                other.observe(
                    RangeKey::Read {
                        ino: u64::MAX,
                        object: i,
                        file: i << 22,
                        payload: 0,
                        len: 1 << 22,
                    },
                    Instant::now(),
                );
            }
            other.observe(key, Instant::now());
            other.observe(key, Instant::now());
            reconnect.publish(&other).await.unwrap();
            c.publish(r).await.unwrap();
            assert!(!c.commit(&batch).await.unwrap());
            let view = c.read(volume).await.unwrap();
            let hit = view.sample(key).unwrap();
            assert_eq!((hit.bytes, hit.revisits), (20480, 3));
            assert!(view.sample(read(99)).is_none());
            let scan = view
                .peers
                .iter()
                .flat_map(|p| p.rows.iter().flatten())
                .find(|x| matches!(x.key, RangeKey::Read { ino: u64::MAX, .. }))
                .unwrap();
            assert_eq!(view.sample(scan.key).unwrap().score, 0);
            for n in 2..PEERS {
                let extra = Reporter::new(volume);
                extra.observe(read(n as u64), Instant::now());
                c.publish(&extra).await.unwrap();
            }
            let overflow = Reporter::new(volume);
            overflow.observe(read(42), Instant::now());
            assert_eq!(c.publish(&overflow).await, Err(controller::Error::Busy));
            assert_eq!(c.read(volume).await.unwrap().peers.len(), PEERS);
            for skew in [-60000, 60000] {
                let mut bad = c.prepare(r).await.unwrap().unwrap();
                bad.stamp += skew;
                assert!(!c.commit(&bad).await.unwrap());
            }
        }
        drop((pg, pg2));
        task.await.unwrap();
        task2.await.unwrap();
    });
}

#[test]
fn a_write_cannot_displace_read_evidence() {
    let r = Reporter::new(Uuid::new_v4());
    let key = read(3);
    let bucket = |k| r.hash.hash_one(k) as usize % r.slots.len();
    let write = (0..100000)
        .map(|file| RangeKey::Write {
            session: r.session,
            ino: 1,
            epoch: 3,
            file,
            len: 4096,
        })
        .find(|k| bucket(*k) == bucket(key))
        .unwrap();
    let now = Instant::now();
    r.observe(key, now);
    r.observe(write, now);
    assert_eq!(r.snapshot(now, 0).rows.iter().flatten().count(), 2);
}
