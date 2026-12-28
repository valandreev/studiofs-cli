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
    run(false, None)
}
#[test]
#[ignore = "requires dedicated disposable Valkey and RustFS on loopback and studiofs-meta/redis"]
fn backup_source_live_valkey() {
    run(true, None)
}
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
#[ignore = "requires disposable controllers, RustFS and BACKUP_FIXTURE_BINARY"]
fn backup_cli_live() {
    let binary = std::path::PathBuf::from(env::var_os("BACKUP_FIXTURE_BINARY").unwrap());
    for backend in [false, true] {
        run(backend, Some(&binary))
    }
}
fn run(valkey: bool, binary: Option<&std::path::Path>) {
    let port = |name: &str| env::var(name).unwrap().parse::<u16>().unwrap();
    let pg = port("BACKUP_FIXTURE_PG_PORT");
    let s3 = port("BACKUP_FIXTURE_PORT");
    let exe = env::current_exe().unwrap();
    let dir = tempfile::tempdir_in(binary.unwrap_or(&exe).parent().unwrap()).unwrap();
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
    let url = if valkey {
        format!("redis://127.0.0.1:{}", port("BACKUP_FIXTURE_VALKEY_PORT"))
    } else {
        format!("postgres://postgres@127.0.0.1:{pg}/postgres")
    };
    rt.block_on(async {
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
                // The CLI-only fourth generation holds the second GET in the
                // transfer limiter long enough to observe and interrupt staging.
                let slow = binary.is_some() && tag == 41;
                let bytes = vec![tag as u8; if slow { 1_048_576 } else { 65536 }];
                let prepared = store
                    .prepare_payload_with_policy(
                        &key,
                        bytes.into(),
                        if slow {
                            CompressionPolicy::off()
                        } else {
                            CompressionPolicy::zstd_default()
                        },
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
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    if let Some(binary) = binary {
        let parent = env::var_os("STUDIOFS_BACKUP_TEST_DIR")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|| dir.path().to_owned());
        let mirror = tempfile::tempdir_in(parent).unwrap();
        eprintln!(
            "native backup controller={}",
            if valkey { "valkey" } else { "postgres" }
        );
        process::exercise(binary, mirror.path(), &info.name, &url, |epoch| {
            publish(epoch);
            if epoch == 2 {
                rt.block_on(store.delete_by_key(&key(ids[21]))).unwrap();
            }
        });
        if env::var_os("BACKUP_FIXTURE_KEEP_MIRROR").is_some() {
            // Retain only published files. Always discard the discovered client.
            let output = tempfile::tempdir_in(mirror.path().parent().unwrap()).unwrap();
            std::fs::rename(mirror.path().join("mirror"), output.path().join("mirror")).unwrap();
            eprintln!("offline output {}", output.keep().display());
        }
        return;
    }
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
        // The payload is already unavailable. Attribute-only updates must
        // reuse the verified local bytes, even across a cold restart.
        let mut edited = writer
            .get_attr(generation.binding.chain.last().unwrap().1)
            .unwrap();
        for (execute, mtime) in [
            (true, edited.mtime),
            (true, 1_234_567_890),
            (false, 2_345_678_901),
        ] {
            edited.mode = if execute { 0o755 } else { 0o644 };
            edited.mtime = mtime;
            writer.set_attr(&edited).unwrap();
            writer.flush_metadata().unwrap();
            if !execute {
                drop(target);
                target = studiofs_data::backup_target::Target::open(
                    _inventory.path(),
                    output.path(),
                    &generation.binding.volume,
                    "*",
                )
                .unwrap();
            }
            let result = rt.block_on(target.poll(&mut source, &cancel)).unwrap();
            assert!(result.complete && result.deferred == 0);
            assert_eq!(result.scanned, !execute);
            assert!(target.pending(1).unwrap().is_empty());
            let meta = std::fs::metadata(&saved).unwrap();
            assert_eq!(meta.mode() & 0o777, if execute { 0o700 } else { 0o600 });
            assert_eq!(
                meta.mtime() * 1_000_000_000 + meta.mtime_nsec(),
                edited.mtime
            );
            assert_eq!(std::fs::read(&saved).unwrap(), bytes);
        }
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
        // The ownership marker is reserved only at the destination root.
        let marker = ".studiofs-backup";
        let root_marker = output.path().join(marker);
        let nonce = std::fs::read(&root_marker).unwrap();
        let outer = writer.create_dir(ROOT_INO, b"outer", 0, 0, 0o755).unwrap();
        let inner = writer
            .create_dir(outer.ino, marker.as_bytes(), 0, 0, 0o755)
            .unwrap();
        writer
            .rename(ROOT_INO, b"packed", inner.ino, marker.as_bytes())
            .unwrap();
        writer.flush_metadata().unwrap();
        let nested = output.path().join("outer").join(marker).join(marker);
        let scan = rt.block_on(target.sweep(&mut source, &cancel)).unwrap();
        assert!(scan.complete && scan.scanned);
        assert_eq!(std::fs::read(&nested).unwrap(), bytes);
        publish(5);
        publish(6);
        rt.block_on(store.delete_by_key(&key(ids[51]))).unwrap();
        let delta = rt.block_on(target.poll(&mut source, &cancel)).unwrap();
        assert_eq!((delta.delivered, delta.deferred), (1, 0));
        assert!(!delta.scanned);
        let bytes = [60, 60, 60, 60, 0, 0, 0, 0, 61, 61, 61, 61, 0, 0, 0, 0];
        assert_eq!(std::fs::read(&nested).unwrap(), bytes);
        drop(target);
        let mut target = studiofs_data::backup_target::Target::open(
            _inventory.path(),
            output.path(),
            &generation.binding.volume,
            "*",
        )
        .unwrap();
        let restart = rt.block_on(target.poll(&mut source, &cancel)).unwrap();
        assert!(restart.scanned && restart.complete);
        assert_eq!(restart.delivered, 0);
        assert_eq!(std::fs::read(&nested).unwrap(), bytes);
        writer
            .rename(inner.ino, marker.as_bytes(), ROOT_INO, b"packed")
            .unwrap();
        writer.flush_metadata().unwrap();
        rt.block_on(target.sweep(&mut source, &cancel)).unwrap();
        writer.rmdir(outer.ino, marker.as_bytes()).unwrap();
        writer.rmdir(ROOT_INO, b"outer").unwrap();
        writer.flush_metadata().unwrap();
        rt.block_on(target.sweep(&mut source, &cancel)).unwrap();
        assert!(!output.path().join("outer").exists());
        let before_conflict = target.cursor().unwrap();
        writer
            .create_dir(ROOT_INO, marker.as_bytes(), 0, 0, 0o755)
            .unwrap();
        writer.flush_metadata().unwrap();
        assert!(rt.block_on(target.sweep(&mut source, &cancel)).is_err());
        assert_eq!(target.cursor().unwrap(), before_conflict);
        assert_eq!(std::fs::read(&root_marker).unwrap(), nonce);
        writer.rmdir(ROOT_INO, marker.as_bytes()).unwrap();
        writer.flush_metadata().unwrap();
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

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod process {
    use serde_json::Value;
    use std::{
        io::{BufRead, BufReader},
        path::Path,
        process::{Child, Command, Stdio},
        sync::mpsc,
        time::{Duration, Instant},
    };
    struct Service(
        Child,
        mpsc::Receiver<String>,
        Option<std::thread::JoinHandle<()>>,
    );
    impl Drop for Service {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
            self.2.take().unwrap().join().unwrap();
        }
    }
    impl Service {
        fn start(cmd: &mut Command) -> Self {
            let mut child = cmd.stdout(Stdio::piped()).spawn().unwrap();
            let stream = child.stdout.take().unwrap();
            let (send, recv) = mpsc::channel();
            let reader = std::thread::spawn(move || {
                for line in BufReader::new(stream).lines() {
                    if send.send(line.unwrap()).is_err() {
                        break;
                    }
                }
            });
            Self(child, recv, Some(reader))
        }
        fn until(&self, accept: impl Fn(&Value) -> bool) -> Value {
            let end = Instant::now() + Duration::from_secs(60);
            loop {
                let line = self
                    .1
                    .recv_timeout(end.saturating_duration_since(Instant::now()))
                    .unwrap();
                for name in ["BACKUP_FIXTURE_ACCESS", "BACKUP_FIXTURE_SECRET"] {
                    assert!(!line.contains(&std::env::var(name).unwrap()));
                }
                assert!(!line.contains("://"));
                let value: Value = serde_json::from_str(&line).unwrap();
                if accept(&value) {
                    return value;
                }
            }
        }
        fn stop(mut self) {
            assert!(
                Command::new("kill")
                    .args(["-TERM", &self.0.id().to_string()])
                    .status()
                    .unwrap()
                    .success()
            );
            let stopped = self.until(|v| v["status"] == "stopped");
            assert_eq!(stopped["current_files"], 0);
            let end = Instant::now() + Duration::from_secs(15);
            while self.0.try_wait().unwrap().is_none() {
                assert!(Instant::now() < end);
                std::thread::yield_now()
            }
            assert!(self.0.wait().unwrap().success());
        }
    }
    pub fn exercise(
        binary: &Path,
        base: &Path,
        volume: &str,
        url: &str,
        mut publish: impl FnMut(u64),
    ) {
        use std::os::unix::fs::DirBuilderExt;
        let root = base.join("client");
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&root)
            .unwrap();
        let target = base.join("mirror");
        let home = tempfile::tempdir_in(binary.parent().unwrap()).unwrap();
        let cli = || {
            let mut cmd = Command::new(binary);
            cmd.env_clear()
                .env("HOME", home.path())
                .env("TMPDIR", std::env::temp_dir())
                .env("STUDIOFS_CLIENT_ROOT", &root)
                .stdin(Stdio::null())
                .stderr(Stdio::null());
            cmd
        };
        assert!(
            cli()
                .args(["discover", volume, "--meta", url])
                .output()
                .unwrap()
                .status
                .success()
        );
        let command = |rate: &str| {
            let mut cmd = cli();
            cmd.args(["backup", volume])
                .arg(&target)
                .args(["--download-mbps", rate]);
            cmd
        };
        let backup = || command("30");
        assert!(!backup().output().unwrap().status.success());
        assert!(!target.exists());
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&target)
            .unwrap();
        let file = target.join("packed");
        let first = Service::start(&mut backup());
        let good = first.until(|v| v["status"] == "current");
        assert_eq!(good["attribute_loss"], false);
        assert_eq!(good["pending_jobs"], 0);
        assert_eq!(good["delivered_cut"], good["source_cut"]);
        let expected = [10, 10, 10, 10, 0, 0, 0, 0, 11, 11, 11, 11, 0, 0, 0, 0];
        assert_eq!(std::fs::read(&file).unwrap(), expected);
        let saved = base.join("saved");
        std::fs::rename(&target, &saved).unwrap();
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&target)
            .unwrap();
        let outage = first.until(|v| v["status"] == "degraded" && v["target"] == "unavailable");
        assert!(!outage["error"].as_str().unwrap().is_empty());
        assert_eq!(std::fs::read_dir(&target).unwrap().count(), 0);
        assert_eq!(std::fs::read(saved.join("packed")).unwrap(), expected);
        first.stop();
        assert!(!backup().output().unwrap().status.success());
        std::fs::remove_dir(&target).unwrap();
        std::fs::rename(&saved, &target).unwrap();
        publish(2);
        let second = Service::start(&mut backup());
        let lag = second.until(|v| v["status"] == "degraded" && v["pending_files"] == 1);
        assert_eq!(lag["pending_bytes"], 16);
        assert!(lag["retries"].as_u64().unwrap() > 0);
        assert_eq!(lag["error"], "published payload missing");
        assert_eq!(lag["delivered_cut"], good["delivered_cut"]);
        assert!(lag["lag_versions"].as_u64().unwrap() > 0);
        assert_eq!(std::fs::read(&file).unwrap(), expected);
        publish(3);
        second.until(|v| v["status"] == "current" && v["lag_versions"] == 0);
        second.stop();
        assert!(
            !backup()
                .arg("--principal")
                .arg("other")
                .output()
                .unwrap()
                .status
                .success()
        );
        assert_eq!(
            std::fs::read(&file).unwrap(),
            [30, 30, 30, 30, 0, 0, 0, 0, 31, 31, 31, 31, 0, 0, 0, 0]
        );
        publish(4);
        let limited = Service::start(&mut command("1"));
        let writing = limited.until(|v| v["current_files"] == 1 && v["written_bytes"] == 8);
        assert_eq!(writing["current_bytes"], 16);
        assert_eq!(writing["pending_files"], 1);
        limited.stop();
        assert_eq!(
            std::fs::read(&file).unwrap(),
            [30, 30, 30, 30, 0, 0, 0, 0, 31, 31, 31, 31, 0, 0, 0, 0]
        );
        let resumed = Service::start(&mut backup());
        resumed.until(|v| v["status"] == "current");
        resumed.stop();
        assert_eq!(
            std::fs::read(&file).unwrap(),
            [40, 40, 40, 40, 0, 0, 0, 0, 41, 41, 41, 41, 0, 0, 0, 0]
        );
        assert_eq!(std::fs::read_dir(target).unwrap().count(), 2);
    }
}
