#[test]
fn last_payload_root_stays_local_across_snapshot_refresh() {
    let engine = temp_engine();
    engine.record_payload_root("local-cache").unwrap();
    let mut snapshot = engine.export_snapshot().unwrap();
    assert!(!snapshot.settings.iter().any(|(key, _)| key == "last_payload_root"));
    // An old binary may have copied every settings row into its snapshot.
    snapshot.settings.push(("last_payload_root".into(), b"foreign-cache".to_vec()));
    engine.import_remote_snapshot(&snapshot).unwrap();
    assert_eq!(engine.last_payload_root().unwrap().as_deref(), Some("local-cache"));
}

#[test]
fn test_format_info_roundtrip() {
    let engine = temp_engine();
    let info = test_format_info("updated-vol");
    engine.set_format_info(&info).unwrap();
    let loaded = engine.get_format_info().unwrap();
    assert_eq!(loaded.name, "updated-vol");
    assert_eq!(loaded.uuid, "updated-vol-uuid");
    assert_eq!(loaded.endpoint, "http://localhost:9000");
}

#[test]
fn opens_redb_4_1_database_without_studiofs_format_migration() {
    check_redb_fixture("4.1", None);
}

#[test]
fn opens_redb_4_3_database_without_studiofs_format_migration() {
    check_redb_fixture("4.3", Some(b"4.3.0"));
}

#[test]
fn local_adoption_keeps_local_dsn_and_s3_settings() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-adoption-dsn-");
    let database_path = temp.path().join("metadata.redb");
    let fixture_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/published-v0.2.4/local-cache.redb");
    studiofs_test_support::copy_file_contents(&fixture_path, &database_path).unwrap();
    let local_url = {
        let upgrading = RedbMetaEngine::open_for_format_upgrade(&database_path).unwrap();
        let local = upgrading.format_info_for_upgrade().unwrap();
        let local_url = local.metadata.postgres.as_ref().unwrap().url.clone();
        let mut shared = local.clone();
        shared.format_version = CURRENT_FORMAT_VERSION;
        shared.metadata.postgres.as_mut().unwrap().url = "postgres://creator-host/db".into();
        // S3 settings rotated in PostgreSQL while this cache was stopped.
        shared.endpoint = "http://rotated-endpoint:9000".into();
        shared.secret_key = "rotated-secret".into();
        let mut other_volume = shared.clone();
        other_volume.metadata.postgres.as_mut().unwrap().volume_id += 1;
        assert!(upgrading.upgrade_local_format6(&other_volume).is_err());
        upgrading.upgrade_local_format6(&shared).unwrap();
        local_url
    };
    let probed = RedbMetaEngine::read_format_info_readonly(&database_path).unwrap();
    assert_eq!(probed.format_version, CURRENT_FORMAT_VERSION);
    assert_eq!(probed.metadata.postgres.unwrap().url, local_url);
    assert_ne!(probed.endpoint, "http://rotated-endpoint:9000");
}

fn check_redb_fixture(version: &str, expected_writer_marker: Option<&[u8]>) {
    let temp = studiofs_test_support::workspace_target_tempdir("test-redb-compat-meta-");
    let database_path = temp.path().join("metadata.redb");
    let fixture_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(format!("tests/fixtures/redb-{version}-metadata.redb"));
    studiofs_test_support::copy_file_contents(&fixture_path, &database_path)
        .unwrap_or_else(|err| panic!("failed to copy fixture {}: {err}", fixture_path.display()));

    // Fixtures store format 5; only the explicit stopped-cache upgrade accepts them.
    {
        let upgrading = RedbMetaEngine::open_for_format_upgrade(&database_path).unwrap();
        let mut shared = upgrading.format_info_for_upgrade().unwrap();
        assert_eq!(shared.format_version, 5);
        shared.format_version = 6;
        upgrading.upgrade_local_format5(&shared).unwrap();
        shared.format_version = CURRENT_FORMAT_VERSION;
        upgrading.upgrade_local_format6(&shared).unwrap();
    }

    let probed = RedbMetaEngine::read_format_info_readonly(&database_path).unwrap();
    // Every metadata fixture derives from the original 4.1 volume, so the
    // identity is the same for each redb version.
    assert_eq!(probed.name, "redb-4.1-compat");
    assert_eq!(probed.format_version, CURRENT_FORMAT_VERSION);

    let engine = RedbMetaEngine::open(&database_path).unwrap();
    assert_eq!(
        engine.get_format_info().unwrap().format_version,
        CURRENT_FORMAT_VERSION
    );
    if let Some(marker) = expected_writer_marker {
        let read = engine.begin_read_txn().unwrap();
        let settings = read.open_table(SETTINGS_TABLE).unwrap();
        assert_eq!(
            settings
                .get("redb_compatibility_fixture_writer")
                .unwrap()
                .expect("fixture writer marker")
                .value(),
            marker
        );
    }
    assert!(
        engine
            .pending_uploaded_regular_file_recoveries()
            .unwrap()
            .is_empty()
    );
    let entry = engine.lookup(ROOT_INO, b"compat.txt").unwrap();
    assert_eq!(entry.kind, FileType::RegularFile);
    // Fixtures predate the case-folded dentry index; open must rebuild it.
    assert_eq!(engine.lookup(ROOT_INO, b"COMPAT.TXT").unwrap().ino, entry.ino);

    let created = engine
        .create_file(ROOT_INO, b"new_under_current_redb.txt", 1000, 1000, 0o644)
        .unwrap();
    assert_eq!(
        engine
            .lookup(ROOT_INO, b"new_under_current_redb.txt")
            .unwrap()
            .ino,
        created.ino
    );
    assert!(matches!(
        compact_local_storage_quiesced(&engine).result,
        LocalStorageCompactionResult::Compacted | LocalStorageCompactionResult::NoWork
    ));
    engine.prepare_for_close().unwrap();
    drop(engine);

    let reopened = RedbMetaEngine::open(&database_path).unwrap();
    assert_eq!(
        reopened.get_format_info().unwrap().format_version,
        CURRENT_FORMAT_VERSION
    );
    let reopened_entry = reopened.lookup(ROOT_INO, b"compat.txt").unwrap();
    assert_eq!(reopened_entry.kind, FileType::RegularFile);
    assert_eq!(reopened_entry.ino, entry.ino);
    assert_eq!(
        reopened
            .lookup(ROOT_INO, b"new_under_current_redb.txt")
            .unwrap()
            .ino,
        created.ino
    );
    reopened.prepare_for_close().unwrap();
}

#[test]
fn open_meta_engine_recovers_a_genuinely_unclean_redb_database() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-redb-unclean-");
    let unclean_path = temp.path().join("unclean.redb");
    let engine = RedbMetaEngine::open(&unclean_path).unwrap();
    engine.init_root(1000, 1000).unwrap();
    engine
        .set_format_info(&test_format_info("redb-unclean-compat"))
        .unwrap();
    engine
        .create_file(ROOT_INO, b"unclean.txt", 1000, 1000, 0o644)
        .unwrap();
    engine.prepare_for_close().unwrap();
    drop(engine);
    studiofs_test_support::mark_redb_repair_required(&unclean_path).unwrap();

    assert!(matches!(
        RedbMetaEngine::read_format_info_readonly(&unclean_path),
        Err(MetaError::RedbRepairRequired)
    ));

    let recovered = crate::open_meta_engine_with_options(
        &unclean_path,
        crate::MetaOpenOptions::default(),
    )
    .unwrap();
    assert_eq!(
        recovered.get_format_info().unwrap().format_version,
        CURRENT_FORMAT_VERSION
    );
    assert_eq!(
        recovered.lookup(ROOT_INO, b"unclean.txt").unwrap().kind,
        FileType::RegularFile
    );
    recovered.prepare_for_close().unwrap();
    drop(recovered);

    let probed = RedbMetaEngine::read_format_info_readonly(&unclean_path).unwrap();
    assert_eq!(probed.format_version, CURRENT_FORMAT_VERSION);
    assert_eq!(probed.name, "redb-unclean-compat");
}

#[test]
fn format_info_roundtrip_preserves_required_encryption_config() {
    let engine = temp_engine();
    let info = FormatInfo {
        format_version: CURRENT_FORMAT_VERSION,
        name: "encrypted-vol".into(),
        uuid: "encrypted-uuid".into(),
        endpoint: "http://localhost:9000".into(),
        bucket: "encrypted-bucket".into(),
        access_key: "studiofs".into(),
        secret_key: "studiofs123".into(),
        region: "".into(),
        data_prefix: "encrypted-volume/objects/".into(),
        metadata: MetadataConfig::default(),
        encryption: EncryptionConfig::new([0xA5; ENCRYPTION_KEY_LENGTH]),
        block_size: DEFAULT_BLOCK_SIZE,
    };

    engine.set_format_info(&info).unwrap();
    let loaded = engine.get_format_info().unwrap();

    assert_eq!(loaded.encryption.algorithm, EncryptionAlgorithm::XChaCha20Poly1305V1);
    assert_eq!(loaded.encryption.active_key_id, 1);
    assert_eq!(loaded.encryption.format_version, 1);
    assert_eq!(loaded.encryption.volume_master_key, [0xA5; ENCRYPTION_KEY_LENGTH]);
    assert!(loaded.encryption.enabled);
}

#[test]
fn format_info_deserialization_rejects_missing_encryption_config() {
    let json = serde_json::json!({
        "format_version": CURRENT_FORMAT_VERSION,
        "name": "legacy-plaintext",
        "uuid": "legacy-uuid",
        "endpoint": "http://localhost:9000",
        "bucket": "legacy-bucket",
        "access_key": "studiofs",
        "secret_key": "studiofs123",
        "region": "",
        "data_prefix": "legacy-volume/objects/",
        "metadata": {},
        "block_size": DEFAULT_BLOCK_SIZE
    });

    let err = serde_json::from_value::<FormatInfo>(json).unwrap_err();

    assert!(
        err.to_string().contains("encryption"),
        "missing encryption config must not deserialize as legacy plaintext: {err}"
    );
}

#[test]
fn format_info_decode_reports_unsupported_version_before_missing_encryption() {
    let legacy = serde_json::json!({
        "format_version": CURRENT_FORMAT_VERSION - 1,
        "name": "legacy-plaintext",
        "uuid": "legacy-uuid",
        "endpoint": "http://localhost:9000",
        "bucket": "legacy-bucket",
        "access_key": "studiofs",
        "secret_key": "studiofs123",
        "region": "",
        "data_prefix": "legacy-volume/objects/",
        "metadata": {},
        "block_size": DEFAULT_BLOCK_SIZE
    });

    let err =
        crate::decode_format_info(serde_json::to_vec(&legacy).unwrap().as_slice()).unwrap_err();

    assert!(matches!(
        err,
        MetaError::NeedsMigration { found } if found == CURRENT_FORMAT_VERSION - 1
    ));
}

#[test]
fn legacy_pg_sync_format_preserves_caches_and_recommends_matching_binary() {
    let legacy = serde_json::json!({
        "format_version": 4,
        "name": "legacy-pg-sync",
        "uuid": "legacy-pg-sync-uuid",
        "endpoint": "http://localhost:9000",
        "bucket": "legacy-bucket",
        "access_key": "studiofs",
        "secret_key": "studiofs123",
        "region": "",
        "data_prefix": "legacy-volume/objects/",
        "metadata": {},
        "block_size": DEFAULT_BLOCK_SIZE
    });

    let err = crate::decode_format_info(serde_json::to_vec(&legacy).unwrap().as_slice())
        .unwrap_err();

    assert!(matches!(
        err,
        MetaError::UnsupportedFormatVersion {
            found: 4,
            expected: CURRENT_FORMAT_VERSION
        }
    ));
    let message = err.to_string();
    assert!(message.contains("preserve local caches and backups"), "{message}");
    assert!(message.contains("matching StudioFS binary"), "{message}");
}

#[test]
fn incompatible_redb_open_rejects_before_creating_schema_tables() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("legacy-format.db");
    let db = redb::Database::create(&path).unwrap();
    let txn = db.begin_write().unwrap();
    {
        let mut table = txn.open_table(SETTINGS_TABLE).unwrap();
        table
            .insert("format", br#"{"format_version":4}"#.as_slice())
            .unwrap();
    }
    txn.commit().unwrap();
    drop(db);

    let result = RedbMetaEngine::open(&path);
    assert!(matches!(
        result,
        Err(MetaError::UnsupportedFormatVersion {
            found: 4,
            expected: CURRENT_FORMAT_VERSION
        })
    ));

    let db = redb::ReadOnlyDatabase::open(&path).unwrap();
    let txn = db.begin_read().unwrap();
    assert_eq!(txn.list_tables().unwrap().count(), 1);
}

#[test]
fn encryption_config_validation_rejects_disabled_or_unsupported_values() {
    let mut disabled = EncryptionConfig::new([0x11; ENCRYPTION_KEY_LENGTH]);
    disabled.enabled = false;
    assert!(matches!(
        disabled.validate(),
        Err(EncryptionContractError::Disabled)
    ));

    let mut unsupported_key = EncryptionConfig::new([0x22; ENCRYPTION_KEY_LENGTH]);
    unsupported_key.active_key_id = 2;
    assert!(matches!(
        unsupported_key.validate(),
        Err(EncryptionContractError::UnsupportedKeyId { found, expected })
            if found == 2 && expected == CURRENT_ENCRYPTION_KEY_ID
    ));

    let mut unsupported_format = EncryptionConfig::new([0x33; ENCRYPTION_KEY_LENGTH]);
    unsupported_format.format_version = 2;
    assert!(matches!(
        unsupported_format.validate(),
        Err(EncryptionContractError::UnsupportedFormatVersion { found, expected })
            if found == 2 && expected == CURRENT_ENCRYPTION_FORMAT_VERSION
    ));
}

#[test]
fn generated_encryption_config_and_format_info_use_fallible_contract() {
    let encryption = EncryptionConfig::generate().expect("generate encryption config");
    encryption.validate().expect("generated config is valid");

    let info = FormatInfo::new(
        "generated-vol".into(),
        "generated-uuid".into(),
        FormatInfoDataStore {
            endpoint: "http://localhost:9000".into(),
            bucket: "generated-bucket".into(),
            access_key: "studiofs".into(),
            secret_key: "studiofs123".into(),
            region: String::new(),
        },
        4,
    )
    .expect("generate format info");

    info.validate_format_contract()
        .expect("generated format info is valid");
    assert_ne!(info.encryption.volume_master_key, [0; ENCRYPTION_KEY_LENGTH]);
}

#[test]
fn encryption_config_deserialization_rejects_malformed_or_unsupported_json() {
    let short_key = serde_json::json!({
        "algorithm": "xchacha20poly1305-v1",
        "active_key_id": 1,
        "format_version": 1,
        "volume_master_key": [1, 2, 3],
        "enabled": true
    });
    assert!(serde_json::from_value::<EncryptionConfig>(short_key).is_err());

    let unsupported_algorithm = serde_json::json!({
        "algorithm": "aes-256-gcm",
        "active_key_id": 1,
        "format_version": 1,
        "volume_master_key": vec![0u8; ENCRYPTION_KEY_LENGTH],
        "enabled": true
    });
    assert!(serde_json::from_value::<EncryptionConfig>(unsupported_algorithm).is_err());
}

#[test]
fn test_read_format_info_readonly_roundtrip() {
    let dir = studiofs_test_support::workspace_target_tempdir("test-");
    let path = dir.path().join("probe.db");

    let engine = RedbMetaEngine::open(&path).unwrap();
    engine.init_root(1000, 1000).unwrap();
    let info = FormatInfo {
        format_version: CURRENT_FORMAT_VERSION,
        name: "probe-vol".into(),
        uuid: "probe-uuid".into(),
        endpoint: "http://localhost:9000".into(),
        bucket: "probe-bucket".into(),
        access_key: "studiofs".into(),
        secret_key: "studiofs123".into(),
        region: "".into(),
        data_prefix: "probe-volume/objects/".into(),
        metadata: MetadataConfig::default(),
        encryption: EncryptionConfig::new([0xA5; ENCRYPTION_KEY_LENGTH]),
        block_size: DEFAULT_BLOCK_SIZE,
    };
    engine.set_format_info(&info).unwrap();
    drop(engine);

    let loaded = RedbMetaEngine::read_format_info_readonly(&path).unwrap();
    assert_eq!(loaded.name, "probe-vol");
    assert_eq!(loaded.uuid, "probe-uuid");
}

#[test]
fn test_read_format_info_readonly_returns_not_formatted() {
    let dir = studiofs_test_support::workspace_target_tempdir("test-");
    let path = dir.path().join("probe-not-formatted.db");

    let engine = RedbMetaEngine::open(&path).unwrap();
    engine.init_root(1000, 1000).unwrap();
    drop(engine);

    let result = RedbMetaEngine::read_format_info_readonly(&path);
    assert!(matches!(result, Err(MetaError::NotFormatted)));
}

#[test]
fn test_read_format_info_readonly_reports_serialization_error() {
    let dir = studiofs_test_support::workspace_target_tempdir("test-");
    let path = dir.path().join("probe-invalid-format.db");

    let engine = RedbMetaEngine::open(&path).unwrap();
    let txn = engine.begin_write_txn().unwrap();
    {
        let mut table = txn.open_table(SETTINGS_TABLE).unwrap();
        table.insert("format", b"{not-json".as_slice()).unwrap();
    }
    txn.commit().unwrap();
    drop(engine);

    let result = RedbMetaEngine::read_format_info_readonly(&path);
    assert!(matches!(result, Err(MetaError::Serialization(_))));
}

#[test]
#[cfg(any(target_os = "linux", target_os = "macos", windows))]
fn redb_access_protocol_conflict_stops_writable_open_and_upgrade() {
    let dir = studiofs_test_support::workspace_target_tempdir("redb-protocol-");
    let path = dir.path().join("metadata.redb");
    let engine = RedbMetaEngine::open(&path).unwrap();
    engine.set_format_info(&test_format_info("locking")).unwrap();
    drop(engine);
    let before = std::fs::read(&path).unwrap();

    let _holder = studiofs_test_support::hold_foreign_redb_lock_protocol(&path).unwrap();
    for error in [
        RedbMetaEngine::read_format_info_readonly(&path).err(),
        RedbMetaEngine::open(&path).err(),
        RedbMetaEngine::open_for_format_upgrade(&path).err(),
    ] {
        assert!(
            matches!(error, Some(MetaError::RedbLockProtocolMismatch)),
            "all entry points must preserve the protocol mismatch"
        );
    }
    assert_eq!(std::fs::read(&path).unwrap(), before);
}

#[test]
#[cfg(any(target_os = "linux", target_os = "macos", windows))]
fn redb_access_writer_excludes_other_handles_then_snapshot_reopens() {
    let dir = studiofs_test_support::workspace_target_tempdir("redb-ownership-");
    let path = dir.path().join("metadata.redb");
    let writer = RedbMetaEngine::open(&path).unwrap();
    writer.init_root(0, 0).unwrap();
    writer.set_format_info(&test_format_info("locking")).unwrap();
    writer.sync_local_metadata().unwrap();

    #[cfg(not(windows))]
    let before = std::fs::read(&path).unwrap();
    assert!(matches!(RedbMetaEngine::open(&path), Err(MetaError::RedbDatabaseBusy)));
    assert!(matches!(crate::open_meta_engine(&path), Err(MetaError::RedbDatabaseBusy)));
    assert!(matches!(
        RedbMetaEngine::read_upgrade_and_cutover_state_readonly(&path),
        Err(MetaError::RedbDatabaseBusy)
    ));
    #[cfg(not(windows))]
    assert_eq!(std::fs::read(&path).unwrap(), before);

    drop(writer);
    let clean_bytes = std::fs::read(&path).unwrap();
    let snapshot = crate::open_read_only_snapshot_meta(&path).unwrap();
    let second_reader = crate::open_read_only_snapshot_meta(&path).unwrap();
    assert_eq!(snapshot.get_attr(ROOT_INO).unwrap().ino, ROOT_INO);
    assert_eq!(second_reader.get_format_info().unwrap().name, "locking");
    assert!(matches!(RedbMetaEngine::open(&path), Err(MetaError::RedbDatabaseBusy)));
    drop((snapshot, second_reader));
    assert_eq!(std::fs::read(&path).unwrap(), clean_bytes);
    assert_eq!(RedbMetaEngine::open(&path).unwrap().get_attr(ROOT_INO).unwrap().ino, ROOT_INO);
}

#[test]
#[cfg(any(target_os = "linux", target_os = "macos", windows))]
fn redb_access_redb_44_and_50_exclude_each_others_writers() {
    let dir = studiofs_test_support::workspace_target_tempdir("redb-mixed-versions-");
    let path = dir.path().join("metadata.redb");
    let old_writer = redb_44::Database::create(&path).unwrap();
    #[cfg(not(windows))]
    let before = std::fs::read(&path).unwrap();
    assert!(matches!(RedbMetaEngine::open(&path), Err(MetaError::RedbDatabaseBusy)));
    assert!(matches!(
        RedbMetaEngine::read_format_info_readonly(&path),
        Err(MetaError::RedbDatabaseBusy)
    ));
    #[cfg(not(windows))]
    assert_eq!(std::fs::read(&path).unwrap(), before);
    drop(old_writer);

    let new_writer = RedbMetaEngine::open(&path).unwrap();
    new_writer.set_format_info(&test_format_info("locking")).unwrap();
    new_writer.sync_local_metadata().unwrap();
    #[cfg(not(windows))]
    let before = std::fs::read(&path).unwrap();
    assert!(matches!(redb_44::Database::open(&path), Err(redb_44::DatabaseError::DatabaseAlreadyOpen)));
    assert!(matches!(redb_44::ReadOnlyDatabase::open(&path), Err(redb_44::DatabaseError::DatabaseAlreadyOpen)));
    #[cfg(not(windows))]
    assert_eq!(std::fs::read(&path).unwrap(), before);
    drop(new_writer);

    let old_reader = redb_44::ReadOnlyDatabase::open(&path).unwrap();
    assert!(matches!(
        RedbMetaEngine::read_format_info_readonly(&path),
        Err(MetaError::RedbLockProtocolMismatch)
    ));
    assert!(matches!(RedbMetaEngine::open(&path), Err(MetaError::RedbLockProtocolMismatch)));
    drop(old_reader);
    drop(redb_44::Database::open(&path).unwrap());
    assert_eq!(
        RedbMetaEngine::read_format_info_readonly(&path).unwrap().name,
        "locking"
    );
}

#[test]
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn redb_44_and_50_handles_conflict_across_processes() {
    // Unix record locks can be per process, so prove the conflicts with the prober in its own process.
    const CHILD_PROBE: &str = "STUDIOFS_TEST_REDB_FORMAT_PROBE";
    const CHILD_PATH: &str = "STUDIOFS_TEST_REDB_FORMAT_PATH";
    const PROBED: i32 = 43;
    if let (Some(probe), Some(path)) = (std::env::var_os(CHILD_PROBE), std::env::var_os(CHILD_PATH)) {
        match probe.to_str().unwrap() {
            "new-busy" => {
                assert!(matches!(RedbMetaEngine::open(&path), Err(MetaError::RedbDatabaseBusy)));
                assert!(matches!(
                    RedbMetaEngine::read_format_info_readonly(&path),
                    Err(MetaError::RedbDatabaseBusy)
                ));
            }
            "new-mismatch" => {
                assert!(matches!(RedbMetaEngine::open(&path), Err(MetaError::RedbLockProtocolMismatch)));
                assert!(matches!(
                    RedbMetaEngine::read_format_info_readonly(&path),
                    Err(MetaError::RedbLockProtocolMismatch)
                ));
            }
            "old-busy" => {
                assert!(matches!(redb_44::Database::open(&path), Err(redb_44::DatabaseError::DatabaseAlreadyOpen)));
                assert!(matches!(
                    redb_44::ReadOnlyDatabase::open(&path),
                    Err(redb_44::DatabaseError::DatabaseAlreadyOpen)
                ));
            }
            "old-reopen" => {
                drop(redb_44::ReadOnlyDatabase::open(&path).unwrap());
                drop(redb_44::Database::open(&path).unwrap());
            }
            other => panic!("unknown probe {other}"),
        }
        std::process::exit(PROBED);
    }

    let dir = studiofs_test_support::workspace_target_tempdir("redb-mixed-processes-");
    let path = dir.path().join("metadata.redb");
    let probe = |mode: &str| {
        let out = studiofs_test_support::output_within(
            std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "redb_engine::tests::redb_44_and_50_handles_conflict_across_processes",
                ])
                .env(CHILD_PROBE, mode)
                .env(CHILD_PATH, &path),
            std::time::Duration::from_secs(60),
        );
        assert_eq!(
            out.status.code(),
            Some(PROBED),
            "{mode} probe: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    };

    let old_writer = redb_44::Database::create(&path).unwrap();
    let before = std::fs::read(&path).unwrap();
    probe("new-busy");
    assert_eq!(std::fs::read(&path).unwrap(), before);
    drop(old_writer);

    let old_reader = redb_44::ReadOnlyDatabase::open(&path).unwrap();
    let before = std::fs::read(&path).unwrap();
    probe("new-mismatch");
    assert_eq!(std::fs::read(&path).unwrap(), before);
    drop(old_reader);

    let new_writer = RedbMetaEngine::open(&path).unwrap();
    new_writer.set_format_info(&test_format_info("locking")).unwrap();
    new_writer.sync_local_metadata().unwrap();
    let before = std::fs::read(&path).unwrap();
    probe("old-busy");
    assert_eq!(std::fs::read(&path).unwrap(), before);
    drop(new_writer);

    // Downgrade after a clean close: redb 4.4 opens the file, then redb 5 reopens it intact.
    probe("old-reopen");
    assert_eq!(
        RedbMetaEngine::read_format_info_readonly(&path).unwrap().name,
        "locking"
    );
}

#[test]
fn redb_access_interrupted_writer_requires_repair_from_a_writable_open() {
    const CHILD_PATH: &str = "STUDIOFS_TEST_REDB_INTERRUPTED_WRITER_PATH";
    const INTERRUPTED: i32 = 41;
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        let writer = RedbMetaEngine::open(path).unwrap();
        writer.init_root(0, 0).unwrap();
        writer.set_format_info(&test_format_info("locking")).unwrap();
        writer.sync_local_metadata().unwrap();
        // Exit after a durable commit without running redb's clean-close bookkeeping.
        std::process::exit(INTERRUPTED);
    }

    let dir = studiofs_test_support::workspace_target_tempdir("redb-interrupted-");
    let path = dir.path().join("metadata.redb");
    let exit = studiofs_test_support::output_within(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "redb_engine::tests::redb_access_interrupted_writer_requires_repair_from_a_writable_open",
            ])
            .env(CHILD_PATH, &path),
        std::time::Duration::from_secs(60),
    );
    assert_eq!(exit.status.code(), Some(INTERRUPTED));
    let before = std::fs::read(&path).unwrap();
    assert!(matches!(
        RedbMetaEngine::read_upgrade_and_cutover_state_readonly(&path),
        Err(MetaError::RedbRepairRequired)
    ));
    assert_eq!(std::fs::read(&path).unwrap(), before);

    let reopened = crate::open_meta_engine(&path).unwrap();
    assert_eq!(reopened.get_attr(ROOT_INO).unwrap().ino, ROOT_INO);
    drop(reopened);
    assert_eq!(
        RedbMetaEngine::read_format_info_readonly(&path).unwrap().name,
        "locking"
    );
}

#[test]
fn redb_access_invalid_redb_file_is_distinct_from_unsupported_format() {
    let dir = studiofs_test_support::workspace_target_tempdir("redb-diagnostics-");
    let path = dir.path().join("metadata.redb");
    std::fs::write(&path, b"damaged redb header").unwrap();
    let invalid = RedbMetaEngine::read_format_info_readonly(&path).unwrap_err();
    assert!(matches!(
        &invalid,
        MetaError::RedbOpen(source) if matches!(
            source.as_ref(),
            redb::DatabaseError::Storage(redb::StorageError::Io(error))
                if error.kind() == std::io::ErrorKind::InvalidData
        )
    ));
    assert!(invalid.to_string().contains("magic number mismatch"));
    assert!(matches!(RedbMetaEngine::open(&path), Err(MetaError::RedbOpen(_))));
    assert_eq!(std::fs::read(&path).unwrap(), b"damaged redb header");

    let unsupported = super::format::redb_open_error(redb::DatabaseError::UpgradeRequired(2));
    assert!(matches!(
        &unsupported,
        MetaError::RedbOpen(source)
            if matches!(source.as_ref(), redb::DatabaseError::UpgradeRequired(2))
    ));
    assert!(unsupported.to_string().contains("file format"));
}

#[cfg(unix)]
#[test]
fn private_state_database_is_private_on_creation_and_reopens_in_place() {
    use std::os::unix::fs::PermissionsExt;

    let dir = studiofs_test_support::workspace_target_tempdir("redb-mode-");
    let path = dir.path().join("local.db");
    let engine = RedbMetaEngine::open(&path).unwrap();
    engine.init_root(1000, 1000).unwrap();
    drop(engine);
    let mode = || std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(), 0o600);

    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
    let reopened = RedbMetaEngine::open(&path).unwrap();
    assert_eq!(reopened.get_attr(ROOT_INO).unwrap().ino, ROOT_INO);
    assert_eq!(mode(), 0o640);
}

#[test]
fn redb_access_writable_open_initializes_a_zero_byte_file_left_by_an_interrupted_create() {
    let dir = studiofs_test_support::workspace_target_tempdir("redb-zero-byte-");
    let path = dir.path().join("metadata.redb");
    std::fs::write(&path, b"").unwrap();
    // Read-only probes never initialize the file.
    assert!(matches!(
        RedbMetaEngine::read_format_info_readonly(&path),
        Err(MetaError::RedbOpen(_))
    ));
    assert!(matches!(
        RedbMetaEngine::open_for_format_upgrade(&path),
        Err(MetaError::RedbOpen(_))
    ));
    assert_eq!(std::fs::metadata(&path).unwrap().len(), 0);

    let engine = RedbMetaEngine::open(&path).unwrap();
    engine.init_root(0, 0).unwrap();
    assert_eq!(engine.get_attr(ROOT_INO).unwrap().ino, ROOT_INO);

    let via_entry_path = dir.path().join("metadata-entry.redb");
    std::fs::write(&via_entry_path, b"").unwrap();
    let entry_engine = crate::open_meta_engine(&via_entry_path).unwrap();
    entry_engine
        .set_format_info(&test_format_info("zero-byte"))
        .unwrap();
    assert_eq!(entry_engine.get_format_info().unwrap().name, "zero-byte");
}
