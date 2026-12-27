use super::*;

#[test]
#[ignore = "isolated PostgreSQL"]
fn backup_source_pg_replays_without_writer() {
    let dsn = pg_dsn().expect("isolated postgres");
    let volume = PgTestVolume::new(&dsn, "backup");
    let info = volume.format_info();
    let dir = tempfile::tempdir_in(std::env::current_exe().unwrap().parent().unwrap()).unwrap();
    let db = dir.path().join("writer");
    seed_local(&db, &info);
    let writer = PgMetaEngine::open_with_options(
        &db,
        PgOpenOptions {
            background_poll: false,
            ..Default::default()
        },
    )
    .unwrap();
    writer
        .create_dir(ROOT_INO, b"initial", 0, 0, 0o755)
        .unwrap();
    writer.flush_metadata().unwrap();
    writer.write_checkpoint_with_lease().unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let discovered = dir.path().join("discovered");
    let ordinary = dir.path().join("ordinary");
    seed_local(&ordinary, &info);
    assert!(
        rt.block_on(super::backup_source::BackupSource::open(
            &ordinary,
            dir.path(),
            "a"
        ))
        .is_err()
    );
    let (backend, id) =
        PgMetaEngine::shared_backend(&info, 1, Duration::from_secs(10), Duration::from_secs(10))
            .unwrap();
    let ctx = crate::shared_metadata::RemoteCallContext::with_timeout(
        Duration::from_secs(10),
        Default::default(),
    );
    let (checkpoint, _) = rt
        .block_on(
            crate::shared_metadata::checkpoints::selection::read_serving_checkpoint_via_port(
                backend.ports().as_ref(),
                id,
                &ctx,
            ),
        )
        .unwrap();
    RedbMetaEngine::open(&discovered)
        .unwrap()
        .initialize_discovered_checkpoint(
            &info,
            &checkpoint.checkpoint_bytes,
            checkpoint.checkpoint_version,
        )
        .unwrap();
    let private = tempfile::tempdir_in(dir.path()).unwrap();
    let open = |who: &str| {
        rt.block_on(super::backup_source::BackupSource::open(
            &discovered,
            private.path(),
            who,
        ))
    };
    let mut reader = open("a").unwrap();
    assert!(open("a").is_err());
    // Unix unlinks the open file immediately. Windows uses delete-on-close.
    #[cfg(unix)]
    assert_eq!(private.path().read_dir().unwrap().count(), 1);
    let before = rt.block_on(reader.reconcile()).unwrap();
    let rotate = |endpoint: &str| {
        let mut fresh = info.clone();
        fresh.endpoint = endpoint.to_owned();
        fresh.access_key = "fixture-rotation".into();
        let bytes = serde_json::to_vec(&fresh).unwrap();
        let id = volume.volume_id;
        run_async(with_pg_test_client(&dsn, |client| async move {
            client
                .execute(
                    "UPDATE metadata_state SET format_info=$1 WHERE vol=$2",
                    &[&bytes, &id],
                )
                .await
                .map_err(|e| MetaError::Storage(pg_err(e)))?;
            Ok(())
        }))
        .unwrap();
    };
    rotate("http://127.0.0.1:9011");
    assert_eq!(rt.block_on(reader.reconcile()).unwrap(), before);
    assert_eq!(reader.settings().unwrap().endpoint, "http://127.0.0.1:9011");
    assert!(reader.settings().unwrap().access_key == "fixture-rotation");
    rotate("ftp://invalid.test");
    assert!(rt.block_on(reader.reconcile()).is_err());
    assert!(reader.settings().is_err());
    rotate(&info.endpoint);
    assert_eq!(rt.block_on(reader.reconcile()).unwrap(), before);
    writer.create_dir(ROOT_INO, b"next", 0, 0, 0o755).unwrap();
    writer.flush_metadata().unwrap();
    let cut = rt.block_on(reader.reconcile()).unwrap();
    assert!(cut > before);
    assert!(reader.children(before, &[], b"", 1).is_err());
    let first = reader.children(cut, &[], b"", 1).unwrap();
    assert_eq!(first.entries[0].chain[0].0, b"initial");
    let second = reader
        .children(cut, &[], &first.resume.unwrap(), 2)
        .unwrap();
    assert_eq!(second.entries[0].chain[0].0, b"next");
    assert!(second.resume.is_none());
    let path = vec![b"file".to_vec()];
    let file = create_published_small_file(&writer, ROOT_INO, b"file", 81);
    writer.flush_metadata().unwrap();
    rt.block_on(reader.reconcile()).unwrap();
    let first = reader.file(&path).unwrap();
    assert_eq!(
        first.chunk(0).unwrap()[0]
            .payload
            .as_ref()
            .unwrap()
            .object_id,
        81
    );
    let old = first.generation().clone();
    set_file_state(&writer, file.ino, 64, 2);
    writer
        .stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(82, 64))
        .unwrap();
    writer.flush_metadata().unwrap();
    rt.block_on(reader.reconcile()).unwrap();
    assert_eq!(reader.file(&path).unwrap().generation(), &old);
    mark_overlay_objects_uploaded(&writer, file.ino, 2, &[82]);
    assert!(
        writer
            .publish_regular_file_overlay_to_base_if_matches(file.ino, 2)
            .unwrap()
    );
    writer.flush_metadata().unwrap();
    rt.block_on(reader.reconcile()).unwrap();
    assert_ne!(
        reader.file(&path).unwrap().generation().mapping,
        old.mapping
    );
    use crate::{engine::MetaAcl, schema::AccessLevel};
    writer
        .set_acl_rule(file.ino, "a", AccessLevel::NoAccess)
        .unwrap();
    writer.flush_metadata().unwrap();
    let restricted = rt.block_on(reader.reconcile()).unwrap();
    assert!(reader.file(&path).is_err());
    let allowed = reader.children(restricted, &[], b"", 10).unwrap();
    assert!(allowed.incomplete);
    assert_eq!(allowed.entries.len(), 2);
    assert_eq!(allowed.entries[1].chain[0].0, b"next");
    writer
        .set_acl_rule(ROOT_INO, "*", AccessLevel::NoAccess)
        .unwrap();
    writer.flush_metadata().unwrap();
    assert!(rt.block_on(reader.reconcile()).is_err());
    assert!(reader.settings().is_err());
    writer.remove_acl_rule(ROOT_INO, "*").unwrap();
    writer.flush_metadata().unwrap();
    drop(reader);
    assert!(open("b").is_err());
    let mut reader = open("a").unwrap();
    volume.update_uuid(&Uuid::new_v4().to_string());
    assert!(rt.block_on(reader.reconcile()).is_err());
    assert!(reader.settings().is_err());
}

#[test]
fn backup_source_rejects_writer_root() {
    let dir = tempfile::tempdir_in(std::env::current_exe().unwrap().parent().unwrap()).unwrap();
    let info = format_info("role", "uuid", "invalid", 1);
    seed_local(&dir.path().join("client.redb"), &info);
    assert!(super::backup_source::bind(dir.path(), &info, "*").is_err());
    assert!(!dir.path().join("backup-role").exists());
}

#[test]
fn backup_source_first_open_hides_unlocked_marker() {
    use super::backup_source::{bind, bind_with};
    let root = tempfile::tempdir_in(std::env::current_exe().unwrap().parent().unwrap()).unwrap();
    let info = format_info("role", "uuid", "invalid", 1);
    let marker = root.path().join("backup-role");
    // Pause the creator at the exact boundary where another opener can win the lock.
    let mut contender = None;
    let owner = bind_with(root.path(), &info, "a", || {
        if let Ok(file) = std::fs::File::open(&marker) {
            file.try_lock().unwrap();
            contender = Some(file);
        }
    });
    drop(contender);
    assert!(owner.is_ok());
    assert!(bind(root.path(), &info, "a").is_err());
    drop(owner);
    assert!(bind(root.path(), &info, "b").is_err());
    assert!(bind(root.path(), &info, "a").is_ok());
}

#[test]
fn backup_source_preserves_unproven_replica_and_rejects_empty_marker() {
    use super::backup_source::bind;
    let root = tempfile::tempdir_in(std::env::current_exe().unwrap().parent().unwrap()).unwrap();
    let info = format_info("role", "uuid", "invalid", 1);
    drop(bind(root.path(), &info, "a").unwrap());
    let stale = root.path().join("backup-replica-unproven");
    std::fs::create_dir(&stale).unwrap();
    let sentinel = stale.join("published.redb");
    std::fs::write(&sentinel, b"fixture").unwrap();
    drop(bind(root.path(), &info, "a").unwrap());
    assert_eq!(std::fs::read(sentinel).unwrap(), b"fixture");
    std::fs::write(root.path().join("backup-role"), []).unwrap();
    assert!(bind(root.path(), &info, "a").is_err());
}
