//! Exercise check-only through the real startup path, including log setup.
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use studiofs_cache::{
    open_local_payload_backend,
    runtime::{CacheIndex, detect_cache_backends},
};
use studiofs_meta::{
    CURRENT_FORMAT_VERSION, ChunkId, DEFAULT_BLOCK_SIZE, EncryptionConfig, FileType, FormatInfo,
    InodeAttr, MetaEngineCore, MetaFormat, MetaInodes, MetaRecovery, MetadataBackend,
    MetadataConfig, PayloadRef, PostgresConfig, ROOT_INO, RedbMetaEngine, SliceId, SliceOrder,
    SliceRange, SliceRecord, engine::PendingCreateRecord,
};
use studiofs_test_support::{mark_redb_repair_required, workspace_target_tempdir};

fn snapshot(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut tree = BTreeMap::new();
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            tree.extend(snapshot(&path));
            tree.insert(path, vec![]);
        } else {
            let bytes = match fs::read(&path) {
                Ok(bytes) => bytes,
                #[cfg(windows)]
                Err(error) if matches!(error.raw_os_error(), Some(32 | 33)) => Vec::new(),
                Err(error) => panic!("snapshot failed: {error}"),
            };
            let digest = Sha256::digest(bytes);
            tree.insert(path, digest.to_vec());
        }
    }
    tree
}

fn check(root: &Path, code: i32) -> Value {
    check_named(root, "vol", code)
}

fn check_named(root: &Path, name: &str, code: i32) -> Value {
    let before = snapshot(root);
    let output = studiofs_test_support::output_within(
        Command::new(env!("CARGO_BIN_EXE_studiofs"))
            .args(["fsck", name, "--check-only", "--json"])
            .env("STUDIOFS_CLIENT_ROOT", root)
            .env("STUDIOFS_DAEMON_LOG_DIR", root.join("logs"))
            .env("STUDIOFS_DAEMON_LOG_STEM", "sentinel"),
        std::time::Duration::from_secs(30),
    );
    assert_eq!(output.status.code(), Some(code), "{output:?}");
    assert!(output.stderr.is_empty());
    assert_eq!(snapshot(root), before);
    let json = String::from_utf8(output.stdout).unwrap();
    assert!(!json.contains("private") && !json.contains("127.0.0.1"));
    let report: Value = serde_json::from_str(&json).unwrap();
    assert_eq!(report["version"], 1);
    assert_eq!(
        report["outcome"],
        match code {
            0 => "clean",
            1 => "findings",
            _ => "incomplete",
        }
    );
    report
}

struct Fixture {
    root: tempfile::TempDir,
    db: PathBuf,
    index: PathBuf,
    listener: TcpListener,
    cache: PathBuf,
}

impl Fixture {
    fn new(inconsistent: bool) -> Self {
        Self::with_indexed_object(inconsistent, 401)
    }

    fn with_indexed_object(inconsistent: bool, object_id: u64) -> Self {
        let root = workspace_target_tempdir("fsck-check-");
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let dir = root.path().join("meta/vol");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("vol.db");
        let db = RedbMetaEngine::open(&path).unwrap();
        db.init_root(0, 0).unwrap();
        let uuid = uuid::Uuid::new_v4().to_string();
        let info = FormatInfo {
            format_version: CURRENT_FORMAT_VERSION,
            name: "vol".into(),
            uuid: uuid.clone(),
            endpoint: format!("http://{addr}"),
            bucket: "private-bucket".into(),
            access_key: "private-access".into(),
            secret_key: "private-secret".into(),
            region: "us-east-1".into(),
            data_prefix: "vol/objects/".into(),
            metadata: MetadataConfig {
                redis: None,
                backend: MetadataBackend::Postgres,
                remote: None,
                postgres: Some(PostgresConfig {
                    url: format!("postgresql://{addr}/private"),
                    volume_id: 1,
                }),
            },
            encryption: EncryptionConfig::new([0xA5; studiofs_meta::ENCRYPTION_KEY_LENGTH]),
            block_size: DEFAULT_BLOCK_SIZE,
        };
        db.set_format_info(&info).unwrap();
        let cache = dir.join("cache").join(&uuid);
        let opened = open_local_payload_backend(&cache, &uuid).unwrap();
        opened.backend.put(10, b"dirty", false).unwrap();
        opened.backend.sync_data().unwrap();
        if inconsistent {
            db.add_pending_create(&PendingCreateRecord {
                ino: 70,
                parent: ROOT_INO,
                name: b"private".to_vec(),
                kind: FileType::RegularFile,
                created_at: 1,
            })
            .unwrap();
            for ino in 100..140 {
                db.set_attr(&InodeAttr::new_file(ino, ROOT_INO, 0, 0, 0o644))
                    .unwrap();
            }
            let attr = InodeAttr::new_file(201, ROOT_INO, 0, 0, 0o644);
            db.create_scratch_entry(ROOT_INO, b"private.tmp", &attr)
                .unwrap();
            db.commit_scratch_overlay(
                attr.ino,
                &[(
                    ChunkId(0),
                    vec![SliceRecord::new(
                        SliceId(1),
                        SliceOrder(1),
                        SliceRange::new(0, 10).unwrap(),
                        PayloadRef::new_partial(402, 10),
                    )],
                )],
            )
            .unwrap();
            opened
                .backend
                .put_scratch_batch(&[studiofs_cache::local::LocalPayloadPut {
                    object_id,
                    data: bytes::Bytes::from_static(b"private"),
                    evictable: false,
                }])
                .unwrap();
        }
        let index = detect_cache_backends(&cache)
            .unwrap()
            .layout
            .redb_index_path;
        Self {
            root,
            db: path,
            index,
            listener,
            cache,
        }
    }
    fn check(&self, code: i32) -> Value {
        let report = check(self.root.path(), code);
        assert_eq!(
            self.listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        report
    }
}

#[test]
fn clean_shared_store_stays_local() {
    let report = Fixture::new(false).check(0);
    assert_eq!(report["findings"], serde_json::json!([]));
}

#[test]
fn findings_preserve_pending_work_and_limit_examples() {
    let f = Fixture::new(true);
    let index_before = CacheIndex::read_status(&f.index).unwrap();
    assert_eq!(index_before.1, 1);
    let report = f.check(1);
    assert_eq!(CacheIndex::read_status(&f.index).unwrap(), index_before);
    let rows = report["findings"].as_array().unwrap();
    for (kind, count) in [
        ("pending_create", 1),
        ("orphan_inode", 40),
        ("nlink_mismatch", 40),
        ("scratch_payload_without_entry", 1),
        ("scratch_entry_without_payload", 1),
    ] {
        let row = rows.iter().find(|r| r["kind"] == kind).unwrap();
        assert_eq!(row["count"], count);
        assert!(row["sample_ids"].as_array().unwrap().len() <= 8);
    }
    let db = RedbMetaEngine::open_read_only(&f.db).unwrap();
    assert_eq!(db.list_pending_creates().unwrap().len(), 1);
    assert_eq!(db.get_attr(100).unwrap().nlink, 1);
}

#[test]
fn unavailable_metadata_is_incomplete() {
    let f = Fixture::new(false);
    // Hold the lock without the metadata engine’s periodic durability writes.
    let writer = redb::Database::open(&f.db).unwrap();
    let report = f.check(3);
    assert_eq!(report["reason"], "metadata_busy");
    assert_eq!(report["coverage"]["metadata"], false);
    drop(writer);
    mark_redb_repair_required(&f.db).unwrap();
    assert_eq!(f.check(3)["reason"], "metadata_repair_required");
    fs::remove_file(&f.db).unwrap();
    assert_eq!(f.check(3)["reason"], "metadata_missing_or_unformatted");
}

#[test]
fn unavailable_index_preserves_metadata_findings() {
    let f = Fixture::new(true);
    let verify = |reason: &str| {
        let report = f.check(3);
        assert_eq!(report["reason"], reason);
        assert_eq!(report["coverage"]["metadata"], true);
        assert_eq!(report["coverage"]["payload"], false);
        assert!(
            report["findings"]
                .as_array()
                .unwrap()
                .iter()
                .any(|r| r["kind"] == "pending_create")
        );
    };
    let writer = CacheIndex::open(&f.index).unwrap();
    verify("index_busy");
    drop(writer);
    mark_redb_repair_required(&f.index).unwrap();
    verify("index_repair_required");
    fs::remove_file(&f.index).unwrap();
    verify("index_missing");
}

#[test]
fn rejects_repair_and_unqualified_json() {
    for args in [&["--check-only", "--repair"][..], &["--json"][..]] {
        let out = Command::new(env!("CARGO_BIN_EXE_studiofs"))
            .args(["fsck", "vol"])
            .args(args)
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(2));
        assert!(String::from_utf8_lossy(&out.stderr).contains("--check-only"));
    }
}

#[test]
fn unsupported_index_is_incomplete() {
    let f = Fixture::new(false);
    let db = redb::Database::open(&f.index).unwrap();
    let tx = db.begin_write().unwrap();
    tx.open_table(redb::TableDefinition::<&str, u64>::new("counters"))
        .unwrap()
        .insert("index_format_version", u64::MAX)
        .unwrap();
    tx.commit().unwrap();
    drop(db);
    let report = f.check(3);
    assert_eq!(report["reason"], "index_incompatible");
    assert_eq!(
        f.doctor(false)["local.storage"]["reason"],
        "index_incompatible"
    );
    assert_eq!(report["coverage"]["payload"], false);
}

#[test]
fn normal_modes_still_prompt_or_repair() {
    let f = Fixture::new(true);
    let db = RedbMetaEngine::open(&f.db).unwrap();
    let mut info = db.get_format_info().unwrap();
    info.metadata = MetadataConfig::default();
    db.set_format_info(&info).unwrap();
    drop(db);
    for repair in [false, true] {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_studiofs"));
        cmd.args(["fsck", "vol"])
            .env("STUDIOFS_CLIENT_ROOT", f.root.path())
            .env_remove("STUDIOFS_DAEMON_LOG_DIR");
        if repair {
            cmd.arg("--repair");
        }
        let out =
            studiofs_test_support::output_within(&mut cmd, std::time::Duration::from_secs(30));
        let text = String::from_utf8(out.stdout).unwrap();
        assert_eq!(
            text.contains("Repair all detected issues now?"),
            !repair,
            "{text}"
        );
        assert_eq!(text.contains("Running repair..."), repair, "{text}");
        assert!(
            text.contains(if repair {
                "Rescanning..."
            } else {
                "No repairs applied."
            }),
            "{text}"
        );
    }
}

#[test]
fn unresolved_client_root_still_returns_json() {
    let out = Command::new(env!("CARGO_BIN_EXE_studiofs"))
        .args(["fsck", "vol", "--check-only", "--json"])
        .env("STUDIOFS_CLIENT_ROOT", "")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(3));
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["outcome"], "incomplete");
    assert!(out.stderr.is_empty());
}

#[test]
fn text_report_uses_cache_override_without_prompting() {
    let f = Fixture::new(true);
    let custom = f.root.path().join("custom");
    fs::rename(f.root.path().join("meta/vol/cache"), &custom).unwrap();
    let before = snapshot(f.root.path());
    let out = studiofs_test_support::output_within(
        Command::new(env!("CARGO_BIN_EXE_studiofs"))
            .args(["fsck", "vol", "--check-only", "--cache-dir"])
            .arg(custom)
            .env("STUDIOFS_CLIENT_ROOT", f.root.path()),
        std::time::Duration::from_secs(30),
    );
    assert_eq!(out.status.code(), Some(1));
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(text.contains("scratch_payload_without_entry: 1"));
    assert!(!text.contains("Repair") && !text.contains("private"));
    assert_eq!(before, snapshot(f.root.path()));
}

#[test]
fn copied_volume_is_rejected_before_scanning() {
    let f = Fixture::new(false);
    let alias = f.root.path().join("meta/alias");
    fs::create_dir(&alias).unwrap();
    fs::copy(&f.db, alias.join("alias.db")).unwrap();
    fs::rename(f.cache.parent().unwrap(), alias.join("cache")).unwrap();
    let report = check_named(f.root.path(), "alias", 3);
    assert_eq!(report["reason"], "volume_name_mismatch");
    assert_eq!(
        report["coverage"],
        serde_json::json!({"metadata":false,"scratch":false,"payload":false})
    );
    assert_eq!(report["findings"], serde_json::json!([]));
}

#[test]
fn incompatible_metadata_is_incomplete() {
    use redb::ReadableTable;
    let f = Fixture::new(false);
    let db = redb::Database::open(&f.db).unwrap();
    let tx = db.begin_write().unwrap();
    {
        let mut settings = tx
            .open_table(redb::TableDefinition::<&str, &[u8]>::new("settings"))
            .unwrap();
        let mut header: Value =
            serde_json::from_slice(settings.get("format").unwrap().unwrap().value()).unwrap();
        header["format_version"] = (CURRENT_FORMAT_VERSION + 1).into();
        settings
            .insert("format", serde_json::to_vec(&header).unwrap().as_slice())
            .unwrap();
    }
    tx.commit().unwrap();
    drop(db);
    assert_eq!(f.check(3)["reason"], "metadata_incompatible");
    assert_eq!(
        f.doctor(false)["local.storage"]["reason"],
        "metadata_incompatible"
    );
}

// Unix returns ENOTDIR for a file in the shard path. Windows can report a missing path.
#[cfg(unix)]
#[test]
fn interrupted_payload_scan_keeps_only_completed_findings() {
    let f = Fixture::new(true);
    // Leave the scratch inode and its payload reference without a dentry.
    let db = redb::Database::open(&f.db).unwrap();
    let tx = db.begin_write().unwrap();
    tx.open_table(redb::TableDefinition::<&[u8], u64>::new("scratch_dentries"))
        .unwrap()
        .retain(|_, _| false)
        .unwrap();
    tx.commit().unwrap();
    drop(db);
    let path = detect_cache_backends(&f.cache)
        .unwrap()
        .layout
        .payload_object_path(402);
    // A regular file in place of a shard makes metadata lookup fail deterministically.
    let shard = path.parent().unwrap();
    fs::create_dir_all(shard.parent().unwrap()).unwrap();
    fs::write(shard, []).unwrap();
    let report = f.check(3);
    assert_eq!(report["reason"], "payload_unreadable");
    assert_eq!(
        report["coverage"],
        serde_json::json!({"metadata":true,"scratch":true,"payload":false})
    );
    let rows = report["findings"].as_array().unwrap();
    assert!(rows.iter().any(|r| r["kind"] == "pending_create"));
    assert!(rows.iter().any(|r| r["kind"] == "scratch_orphan_inode"));
    assert!(!rows.iter().any(|r| matches!(
        r["kind"].as_str(),
        Some("scratch_payload_without_entry" | "scratch_entry_without_payload")
    )));
}

#[cfg(target_os = "linux")]
#[test]
fn report_write_failure_is_incomplete() {
    let root = workspace_target_tempdir("fsck-output-");
    for json in [false, true] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_studiofs"));
        command.args(["fsck", "vol", "--check-only"]);
        if json {
            command.arg("--json");
        }
        let output = command
            .env("STUDIOFS_CLIENT_ROOT", root.path().join("missing"))
            .stdout(fs::File::options().write(true).open("/dev/full").unwrap())
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(3), "json={json}: {output:?}");
        assert_eq!(output.stderr, b"fsck: failed to write check-only report\n");
    }
}

#[test]
fn directory_cannot_satisfy_indexed_scratch_reference() {
    let f = Fixture::with_indexed_object(true, 402);
    let path = detect_cache_backends(&f.cache)
        .unwrap()
        .layout
        .payload_object_path(402);
    fs::remove_file(&path).unwrap();
    fs::create_dir(&path).unwrap();
    let report = f.check(1);
    assert_eq!(report["coverage"]["payload"], true);
    assert!(
        report["findings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["kind"] == "scratch_entry_without_payload"
                && row["sample_ids"] == serde_json::json!([402]))
    );
}

// Exercise Doctor against the same stores and integrity snapshots as check-only.
impl Fixture {
    fn doctor(&self, deep: bool) -> Value {
        self.doctor_at(deep, None)
    }

    fn doctor_at(&self, deep: bool, base: Option<&Path>) -> Value {
        let root = self.root.path();
        let before = snapshot(root);
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_studiofs"));
        cmd.args(["doctor", "vol", "--local-only", "--json"])
            .env("STUDIOFS_CLIENT_ROOT", root);
        if let Some(base) = base {
            cmd.arg("--cache-dir").arg(base);
        }
        if deep {
            cmd.arg("--deep");
        }
        let out =
            studiofs_test_support::output_within(&mut cmd, std::time::Duration::from_secs(15));
        assert_eq!(snapshot(root), before);
        assert_eq!(
            self.listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        assert!(out.stderr.is_empty());
        let body = String::from_utf8(out.stdout).unwrap();
        assert!(!body.contains("private") && !body.contains("127.0.0.1"));
        let report: Value = serde_json::from_str(&body).unwrap();
        let mut rows = serde_json::Map::new();
        for row in report["checks"].as_array().unwrap() {
            rows.insert(row["id"].as_str().unwrap().into(), row.clone());
        }
        Value::Object(rows)
    }
}

#[test]
fn doctor_dirty_and_clean_stopped_index() {
    let f = Fixture::new(false);
    let rows = f.doctor(false);
    let row = &rows["local.storage"];
    assert_eq!(row["reason"], "dirty_cache");
    assert_eq!(row["storage"]["dirty_bytes"], 5);
    assert_eq!(row["storage"]["dirty_objects"], 1);
    assert_eq!(row["storage"]["index_ready"], true);
    assert!(row["storage"]["pinned_bytes"].is_null());
    assert!(row["action"].as_str().unwrap().contains("unpublished"));
    assert_eq!(rows["local.consistency"]["status"], "skipped");
    assert!(rows["local.space"]["space"]["available_bytes"].is_u64());
    CacheIndex::open(&f.index)
        .unwrap()
        .mark_uploaded(10)
        .unwrap();
    let rows = f.doctor(true);
    assert_eq!(rows["local.storage"]["reason"], "index_ready");
    assert_eq!(rows["local.storage"]["storage"]["dirty_bytes"], 0);
    assert_eq!(rows["sync.outbound"]["status"], "unknown");
    assert_eq!(rows["local.consistency"]["reason"], "scan_clean");
}

#[test]
fn doctor_busy_and_recovery_do_not_claim_clean_shutdown() {
    let f = Fixture::new(false);
    // Hold the lock without the metadata engine’s periodic durability writes.
    let writer = redb::Database::open(&f.db).unwrap();
    let rows = f.doctor(true);
    assert_eq!(rows["local.storage"]["reason"], "metadata_busy");
    assert!(rows["local.storage"]["storage"]["dirty_bytes"].is_null());
    assert_eq!(rows["local.consistency"]["reason"], "scan_busy");
    drop(writer);
    mark_redb_repair_required(&f.db).unwrap();
    let rows = f.doctor(false);
    assert_eq!(rows["local.storage"]["reason"], "metadata_repair_required");
    assert_eq!(rows["local.storage"]["status"], "fail");
}

#[test]
fn doctor_incomplete_scan_preserves_findings_and_unknown_counts() {
    let f = Fixture::new(true);
    let writer = CacheIndex::open(&f.index).unwrap();
    assert_eq!(f.doctor(false)["local.storage"]["reason"], "index_busy");
    drop(writer);
    mark_redb_repair_required(&f.index).unwrap();
    assert_eq!(
        f.doctor(false)["local.storage"]["reason"],
        "index_repair_required"
    );
    fs::remove_file(&f.index).unwrap();
    let rows = f.doctor(true);
    assert_eq!(rows["local.storage"]["reason"], "index_missing");
    assert!(rows["local.storage"]["storage"]["pending_bytes"].is_null());
    let scan = &rows["local.consistency"]["scan"];
    assert_eq!(scan["outcome"], "incomplete");
    assert_eq!(scan["coverage"]["payload"], false);
    assert!(
        scan["findings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["kind"] == "pending_create")
    );
    fs::write(&f.index, b"private").unwrap();
    assert_eq!(
        f.doctor(false)["local.storage"]["reason"],
        "index_unreadable"
    );
}

#[test]
fn doctor_rejects_record_disagreeing_with_readable_header() {
    let f = Fixture::new(false);
    let mounts = f.root.path().join("mounts");
    fs::create_dir_all(&mounts).unwrap();
    let lock = fs::File::create(mounts.join("demo.lock")).unwrap();
    lock.try_lock().unwrap();
    let endpoint = if cfg!(windows) {
        serde_json::json!({"transport":"windows_named_pipe","name":"unused"})
    } else {
        serde_json::json!({"transport":"unix_socket","path":"unused"})
    };
    let session = serde_json::json!({"protocol_version":5,"session_id":"s","volume":"vol","volume_uuid":uuid::Uuid::new_v4().to_string(),
        "mount_point":"demo","pid":42,"cache_path":"cache","read_only":false,"started_unix_ms":1,"endpoint":endpoint,"auth_token":"private"});
    let record = serde_json::json!({"volume":"vol","mount_point":"demo","pid":42,"status":"live","diagnostics":session});
    fs::write(mounts.join("demo.json"), record.to_string()).unwrap();
    assert_eq!(
        f.doctor(false)["local.storage"]["reason"],
        "identity_mismatch"
    );
}

#[test]
fn doctor_skips_unverified_cache() {
    let f = Fixture::new(false);
    let db = redb::Database::open(&f.db).unwrap();
    let tx = db.begin_write().unwrap();
    tx.open_table(redb::TableDefinition::<&str, &[u8]>::new("settings"))
        .unwrap()
        .insert("last_payload_root", b"another-cache".as_slice())
        .unwrap();
    tx.commit().unwrap();
    drop(db);
    let rows = f.doctor(true);
    assert_eq!(rows["local.storage"]["reason"], "cache_mismatch");
    assert_eq!(rows["local.space"]["reason"], "space_unknown");
    assert_eq!(rows["local.consistency"]["reason"], "scan_busy");
}

fn record_cache(f: &Fixture, root: &Path) {
    let db = redb::Database::open(&f.db).unwrap();
    let tx = db.begin_write().unwrap();
    tx.open_table(redb::TableDefinition::<&str, &[u8]>::new("settings"))
        .unwrap()
        .insert(
            "last_payload_root",
            root.canonicalize().unwrap().to_str().unwrap().as_bytes(),
        )
        .unwrap();
    tx.commit().unwrap();
}

#[test]
fn doctor_recorded_custom_cache() {
    let f = Fixture::new(false);
    CacheIndex::open(&f.index)
        .unwrap()
        .mark_uploaded(10)
        .unwrap();
    let base = f.root.path().join("private-base");
    fs::create_dir(&base).unwrap();
    let root = base.join(f.cache.file_name().unwrap());
    fs::rename(&f.cache, &root).unwrap();
    // An existing, readable index alone cannot establish the association.
    let unrecorded = f.doctor_at(true, Some(&base));
    assert_eq!(unrecorded["local.storage"]["reason"], "cache_mismatch");
    assert_eq!(unrecorded["local.consistency"]["reason"], "scan_busy");
    record_cache(&f, &root);
    let wrong = f.doctor_at(true, Some(&f.root.path().join("wrong-base")));
    assert_eq!(wrong["local.storage"]["reason"], "cache_mismatch");
    assert_eq!(wrong["local.space"]["reason"], "space_unknown");
    assert_eq!(wrong["local.consistency"]["reason"], "scan_busy");
    assert_eq!(f.doctor(true)["local.storage"]["reason"], "cache_mismatch");
    let rows = f.doctor_at(true, Some(&base));
    assert_eq!(rows["local.storage"]["reason"], "index_ready");
    assert!(rows["local.space"]["space"]["available_bytes"].is_u64());
    assert_eq!(rows["local.consistency"]["reason"], "scan_clean");
}

#[test]
fn doctor_recorded_missing_cache() {
    let f = Fixture::new(true);
    record_cache(&f, &f.cache);
    fs::remove_dir_all(&f.cache).unwrap();
    let rows = f.doctor(true);
    assert_eq!(rows["local.storage"]["reason"], "index_missing");
    let scan = &rows["local.consistency"]["scan"];
    assert_eq!(scan["outcome"], "incomplete");
    assert_eq!(scan["coverage"]["scratch"], true);
    assert_eq!(scan["coverage"]["payload"], false);
    assert!(!scan["findings"].as_array().unwrap().is_empty());
}

#[cfg(unix)]
#[test]
fn doctor_rejects_redirected_cache() {
    let f = Fixture::new(false);
    let other = f.root.path().join("private-other");
    fs::rename(&f.cache, &other).unwrap();
    std::os::unix::fs::symlink(&other, &f.cache).unwrap();
    let rows = f.doctor(true);
    assert_eq!(rows["local.storage"]["reason"], "cache_mismatch");
    assert_eq!(rows["local.space"]["reason"], "space_unknown");
    assert_eq!(rows["local.consistency"]["reason"], "scan_busy");
}
