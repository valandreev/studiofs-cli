//! Disposable loopback controllers and synthetic encrypted objects only.
use std::env;
use studiofs_data::{
    DataStore, DataStoreConfig,
    backup_source::{CopyError, copy_latest},
    object::format_object_fragment_keys,
};
use studiofs_meta::{
    PgMetaEngine, PgOpenOptions, RedbMetaEngine, engine::*, pg_engine::backup_source::BackupSource,
    schema::*, shared_metadata::lifecycle::crypto::validate_volume_crypto_provisioning,
    trash::CompressionPolicy, types::ROOT_INO,
};
#[test]
#[ignore = "requires dedicated disposable PostgreSQL and RustFS on loopback"]
fn backup_source_live_retirement() {
    run(false)
}
#[test]
#[ignore = "requires dedicated disposable Valkey and RustFS on loopback and studiofs-meta/redis"]
fn backup_source_live_valkey() {
    run(true)
}
fn run(valkey: bool) {
    let port = |name: &str| env::var(name).unwrap().parse::<u16>().unwrap();
    let pg = port("BACKUP_FIXTURE_PG_PORT");
    let s3 = port("BACKUP_FIXTURE_PORT");
    let dir = tempfile::tempdir_in(env::current_exe().unwrap().parent().unwrap()).unwrap();
    let state = tempfile::tempdir_in(dir.path()).unwrap();
    let db = dir.path().join("writer.redb");
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let mut info = FormatInfo::new(
        format!("backup-{}", uuid::Uuid::new_v4().simple()),
        uuid::Uuid::new_v4().to_string(),
        FormatInfoDataStore {
            bucket: "backup-fixture".into(),
            endpoint: format!("http://127.0.0.1:{s3}"),
            region: "us-east-1".into(),
            access_key: env::var("BACKUP_FIXTURE_ACCESS").unwrap(),
            secret_key: env::var("BACKUP_FIXTURE_SECRET").unwrap(),
        },
        4,
    )
    .unwrap();
    rt.block_on(async {
        let url = if valkey {
            format!("redis://127.0.0.1:{}", port("BACKUP_FIXTURE_VALKEY_PORT"))
        } else {
            format!("postgres://postgres@127.0.0.1:{pg}/postgres")
        };
        let dsn = studiofs_meta::prepare_shared_metadata_dsn(&url)
            .await
            .unwrap();
        let mut admin = studiofs_meta::open_shared_metadata_admin(&dsn)
            .await
            .unwrap();
        if valkey {
            admin.provision_schema().await.unwrap();
        }
        let crypto =
            validate_volume_crypto_provisioning(info.block_size, &info.encryption).unwrap();
        let id = admin
            .create_volume(&info.name, &info.uuid, info.encryption.enabled, &crypto)
            .await
            .unwrap();
        info.metadata = shared_metadata_config(&dsn, id);
        let seed = RedbMetaEngine::open(&db).unwrap();
        seed.set_format_info(&info).unwrap();
        seed.init_root(0, 0).unwrap();
        admin
            .seed_initial_metadata_state(
                id,
                &seed.export_serving_checkpoint_bytes().unwrap(),
                &serde_json::to_vec(&info).unwrap(),
            )
            .await
            .unwrap();
        admin.abort().await;
    });
    let writer = PgMetaEngine::open_with_options(
        &db,
        PgOpenOptions {
            background_poll: false,
            ..Default::default()
        },
    )
    .unwrap();
    let mut attr = writer
        .create_file(ROOT_INO, b"packed", 0, 0, 0o644)
        .unwrap();
    let store = DataStore::new(&DataStoreConfig::from(&info)).unwrap();
    let key = |id| format_object_fragment_keys(store.data_prefix(), id)[0].clone();
    let ids = writer.next_object_ids(64).unwrap();
    let mut publish = |epoch: u64| {
        attr = writer.get_attr(attr.ino).unwrap();
        attr.content_epoch = epoch;
        attr.size = 16;
        writer.set_attr(&attr).unwrap();
        let mut slices = Vec::new();
        for n in 0..2u32 {
            let tag = epoch * 10 + u64::from(n);
            let id = ids[tag as usize];
            let key = key(id);
            rt.block_on(async {
                let bytes = vec![tag as u8; 65536];
                let prepared = store
                    .prepare_payload_with_policy(
                        &key,
                        bytes.into(),
                        CompressionPolicy::zstd_default(),
                    )
                    .await
                    .unwrap();
                store.put_prepared_by_key(&key, prepared).await.unwrap();
            });
            let mut payload = PayloadRef::new_partial(id, 4);
            payload.offset = 128;
            let start = n * 8;
            slices.push(SliceRecord::new(
                SliceId(id),
                SliceOrder(id),
                SliceRange::new(start, start + 4).unwrap(),
                payload,
            ));
        }
        writer
            .flush_regular_file_overlay_slices(attr.ino, &[(ChunkId(0), slices)])
            .unwrap();
        for tag in [epoch * 10, epoch * 10 + 1] {
            let id = ids[tag as usize];
            assert!(
                writer
                    .mark_regular_file_overlay_object_uploaded_if_matches(attr.ino, epoch, id)
                    .unwrap()
            );
        }
        assert!(
            writer
                .publish_regular_file_overlay_to_base_if_matches(attr.ino, epoch)
                .unwrap()
        );
        writer.flush_metadata().unwrap();
    };
    publish(1);
    let mut source = rt
        .block_on(BackupSource::from_binding(info.clone(), state.path(), "*"))
        .unwrap();
    let path = [b"packed".to_vec()];
    let mut attempts = 0;
    let result = rt.block_on(copy_latest(&mut source, &path, || {
        attempts += 1;
        if attempts == 1 {
            std::thread::scope(|scope| {
                scope
                    .spawn(|| {
                        publish(2);
                        rt.block_on(store.delete_by_key(&key(ids[11]))).unwrap();
                    })
                    .join()
                    .unwrap()
            });
        }
        Ok(Vec::new())
    }));
    let (generation, bytes) = result.unwrap();
    assert_eq!(attempts, 2);
    assert_eq!(generation.epoch, 2);
    assert_eq!(
        bytes,
        [20, 20, 20, 20, 0, 0, 0, 0, 21, 21, 21, 21, 0, 0, 0, 0]
    );
    #[cfg(target_os = "linux")]
    let (mut target, output, _inventory) = {
        let output = tempfile::tempdir_in(dir.path()).unwrap();
        let inventory = tempfile::tempdir_in(dir.path()).unwrap();
        let mut target = studiofs_data::backup_target::Target::open(
            inventory.path(),
            output.path(),
            &generation.binding.volume,
            "*",
        )
        .unwrap();
        let cancel = std::sync::atomic::AtomicBool::new(false);
        assert_eq!(
            rt.block_on(target.sweep(&mut source, &cancel))
                .unwrap()
                .delivered,
            1
        );
        assert_eq!(target.committed(&path).unwrap(), Some(generation.clone()));
        assert_eq!(std::fs::read(output.path().join("packed")).unwrap(), bytes);
        (target, output, inventory)
    };
    rt.block_on(store.delete_by_key(&key(ids[21]))).unwrap();
    assert_eq!(
        rt.block_on(copy_latest(&mut source, &path, || Ok(Vec::new())))
            .unwrap_err(),
        CopyError::Missing
    );

    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::MetadataExt;
        assert!(rt.block_on(target.copy(&mut source, &path)).is_err());
        let saved = output.path().join("packed");
        assert_eq!(std::fs::read(&saved).unwrap(), bytes);
        let cancel = std::sync::atomic::AtomicBool::new(false);
        let idle = rt.block_on(target.poll(&mut source, &cancel)).unwrap();
        assert!(idle.complete);
        assert!(!idle.scanned);
        assert_eq!((idle.delivered, idle.deferred), (0, 0));
        publish(3);
        rt.block_on(store.delete_by_key(&key(ids[31]))).unwrap();
        let empty = writer.create_dir(ROOT_INO, b"empty", 0, 0, 0o755).unwrap();
        writer.flush_metadata().unwrap();
        let failed = rt.block_on(target.sweep(&mut source, &cancel)).unwrap();
        assert_eq!((failed.delivered, failed.deferred), (1, 1));
        assert_eq!(std::fs::read(&saved).unwrap(), bytes);
        assert!(output.path().join("empty").is_dir());
        drop(target);
        let mut target = studiofs_data::backup_target::Target::open(
            _inventory.path(),
            output.path(),
            &generation.binding.volume,
            "*",
        )
        .unwrap();
        assert_eq!(target.pending(10).unwrap().len(), 1);
        publish(4);
        assert_eq!(
            rt.block_on(target.sweep(&mut source, &cancel))
                .unwrap()
                .delivered,
            1
        );
        let bytes = [40, 40, 40, 40, 0, 0, 0, 0, 41, 41, 41, 41, 0, 0, 0, 0];
        assert_eq!(std::fs::read(&saved).unwrap(), bytes);
        publish(5);
        publish(6);
        rt.block_on(store.delete_by_key(&key(ids[51]))).unwrap();
        let delta = rt.block_on(target.poll(&mut source, &cancel)).unwrap();
        assert_eq!((delta.delivered, delta.deferred), (1, 0));
        assert!(!delta.scanned);
        let bytes = [60, 60, 60, 60, 0, 0, 0, 0, 61, 61, 61, 61, 0, 0, 0, 0];
        assert_eq!(std::fs::read(&saved).unwrap(), bytes);
        let ino = std::fs::metadata(&saved).unwrap().ino();
        rt.block_on(store.delete_by_key(&key(ids[61]))).unwrap();
        writer
            .rename(ROOT_INO, b"packed", ROOT_INO, b"moved")
            .unwrap();
        writer.flush_metadata().unwrap();
        assert_eq!(
            rt.block_on(target.sweep(&mut source, &cancel))
                .unwrap()
                .delivered,
            1
        );
        assert!(target.pending(10).unwrap().is_empty());
        assert!(!saved.exists());
        let moved = output.path().join("moved");
        assert_eq!(std::fs::metadata(&moved).unwrap().ino(), ino);
        assert_eq!(std::fs::read(&moved).unwrap(), bytes);
        writer.unlink(ROOT_INO, b"moved").unwrap();
        writer
            .set_acl_rule(empty.ino, "*", AccessLevel::NoAccess)
            .unwrap();
        writer.flush_metadata().unwrap();
        let cursor = target.cursor().unwrap();
        assert!(
            !rt.block_on(target.sweep(&mut source, &cancel))
                .unwrap()
                .complete
        );
        assert_eq!(target.cursor().unwrap(), cursor);
        assert!(moved.exists());
        writer.remove_acl_rule(empty.ino, "*").unwrap();
        writer.rmdir(ROOT_INO, b"empty").unwrap();
        writer.flush_metadata().unwrap();
        let top = writer.create_dir(ROOT_INO, b"top", 0, 0, 0o755).unwrap();
        writer.create_dir(top.ino, b"child", 0, 0, 0o755).unwrap();
        writer.flush_metadata().unwrap();
        assert_eq!(
            rt.block_on(target.sweep(&mut source, &cancel))
                .unwrap()
                .delivered,
            4
        );
        assert!(output.path().join("top/child").is_dir());
        writer.rmdir(top.ino, b"child").unwrap();
        writer.rmdir(ROOT_INO, b"top").unwrap();
        writer.flush_metadata().unwrap();
        let foreign = output.path().join("foreign");
        std::fs::write(&foreign, b"untouched").unwrap();
        let cursor = target.cursor().unwrap();
        use std::sync::atomic::Ordering;
        assert!(
            rt.block_on(target.sweep_observed(&mut source, &cancel, || {
                cancel.store(true, Ordering::Release)
            }))
            .is_err()
        );
        assert_eq!(target.cursor().unwrap(), cursor);
        assert!(output.path().join("top/child").is_dir());
        cancel.store(false, Ordering::Release);
        let peer_db = dir.path().join("peer.redb");
        let seed = RedbMetaEngine::open(&peer_db).unwrap();
        seed.set_format_info(&info).unwrap();
        seed.init_root(0, 0).unwrap();
        drop(seed);
        let peer = PgMetaEngine::open_with_options(
            &peer_db,
            PgOpenOptions {
                background_poll: false,
                ..Default::default()
            },
        )
        .unwrap();
        let mut changed = false;
        let stale = rt
            .block_on(target.sweep_observed(&mut source, &cancel, || {
                if !changed {
                    changed = true;
                    std::thread::scope(|scope| {
                        scope
                            .spawn(|| {
                                peer.create_dir(ROOT_INO, b"top", 0, 0, 0o755).unwrap();
                                peer.flush_metadata().unwrap();
                            })
                            .join()
                            .unwrap()
                    });
                }
            }))
            .unwrap();
        assert!(!stale.complete);
        assert!(output.path().join("top/child").is_dir());
        drop(source);
        let mut source = rt
            .block_on(BackupSource::from_binding(info, state.path(), "*"))
            .unwrap();
        let restarted = rt.block_on(target.poll(&mut source, &cancel)).unwrap();
        assert!(restarted.scanned);
        assert!(output.path().join("top").is_dir());
        assert!(!output.path().join("top/child").exists());
        peer.rmdir(ROOT_INO, b"top").unwrap();
        peer.flush_metadata().unwrap();
        let detached = dir.path().join("detached");
        std::fs::rename(output.path(), &detached).unwrap();
        let mut reports = 0;
        rt.block_on(target.follow(&mut source, &cancel, |result| {
            reports += 1;
            if reports == 1 {
                assert!(result.is_err());
                assert!(!output.path().exists());
                std::fs::rename(&detached, output.path()).unwrap();
            } else {
                assert_eq!(result.unwrap().delivered, 1);
                cancel.store(true, Ordering::Release);
            }
        }));
        assert_eq!(reports, 2);
        cancel.store(false, Ordering::Release);
        assert_eq!(std::fs::read(&foreign).unwrap(), b"untouched");
        assert!(!moved.exists());
        assert!(!output.path().join("empty").exists());
        assert_eq!(std::fs::read_dir(output.path()).unwrap().count(), 2);
        assert!(target.pending(10).unwrap().is_empty());
        rt.block_on(target.follow(&mut source, &cancel, |progress| {
            assert!(!progress.unwrap().scanned);
            cancel.store(true, Ordering::Release)
        }));
        assert!(cancel.load(Ordering::Acquire));
        cancel.store(false, Ordering::Release);
        let cursor = target.cursor().unwrap();
        for n in 0..129 {
            writer
                .create_dir(ROOT_INO, format!("page{n:03}").as_bytes(), 0, 0, 0o755)
                .unwrap();
        }
        writer.flush_metadata().unwrap();
        let mut pages = 0;
        assert!(
            rt.block_on(target.sweep_observed(&mut source, &cancel, || {
                pages += 1;
                if pages == 2 {
                    cancel.store(true, Ordering::Release)
                }
            }))
            .is_err()
        );
        assert_eq!(pages, 2);
        assert_eq!(target.cursor().unwrap(), cursor);
        assert!(target.pending(10).unwrap().is_empty());
        cancel.store(false, Ordering::Release);
        let batch = rt.block_on(target.poll(&mut source, &cancel)).unwrap();
        assert_eq!(batch.delivered, 128);
        assert_eq!(target.pending(10).unwrap().len(), 1);
        let tail = rt.block_on(target.poll(&mut source, &cancel)).unwrap();
        assert!(!tail.scanned);
        assert_eq!(tail.delivered, 1);
        for n in 0..129 {
            assert!(output.path().join(format!("page{n:03}")).is_dir());
        }
        let cursor = target.cursor().unwrap();
        let head = rt.block_on(source.reconcile()).unwrap() as u64;
        target.receive(cursor, head + 1, &[]).unwrap();
        assert!(rt.block_on(target.poll(&mut source, &cancel)).is_err());
        assert_eq!(std::fs::read_dir(output.path()).unwrap().count(), 131);
    }
}
