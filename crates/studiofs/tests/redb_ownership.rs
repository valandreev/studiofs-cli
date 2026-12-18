//! Process-level coverage of read-only CLI probes against local redb ownership.

#![cfg(any(target_os = "linux", target_os = "macos", windows))]

use std::path::Path;
use std::process::{Command, Output};
use std::time::Duration;

use studiofs_cache::open_local_payload_backend;
use studiofs_cache::runtime::detect_cache_backends;
use studiofs_meta::{
    CURRENT_FORMAT_VERSION, DEFAULT_BLOCK_SIZE, EncryptionConfig, FormatInfo, MetaFormat,
    MetaReplication, MetadataConfig, RedbMetaEngine,
};

/// A probe that blocked on a held lock would otherwise hang the test forever.
const CLI_DEADLINE: Duration = Duration::from_secs(60);

fn run_cli(root: &Path, args: &[&str]) -> Output {
    // ProjectDirs resolves both known folders under the isolated Windows profile.
    #[cfg(windows)]
    for folder in ["AppData/Roaming", "AppData/Local"] {
        std::fs::create_dir_all(root.join(folder)).unwrap();
    }
    studiofs_test_support::output_within(
        Command::new(env!("CARGO_BIN_EXE_studiofs"))
            .args(args)
            .current_dir(root)
            .env("STUDIOFS_CLIENT_ROOT", root)
            .env("HOME", root)
            .env("USERPROFILE", root)
            .env_remove("STUDIOFS_DAEMON_LOG_DIR")
            .env_remove("STUDIOFS_DAEMON_LOG_STEM"),
        CLI_DEADLINE,
    )
}

#[test]
fn redb_access_cli_probes_leave_cache_unchanged_and_surface_busy() {
    let dir = studiofs_test_support::workspace_target_tempdir("studiofs-redb-probe-");
    let root = dir.path();
    let meta_dir = root.join("meta").join("locking");
    let path = meta_dir.join("locking.db");
    let writer = RedbMetaEngine::open(&path).unwrap();
    writer.init_root(0, 0).unwrap();
    let uuid = uuid::Uuid::new_v4().to_string();
    writer
        .set_format_info(&FormatInfo {
            format_version: CURRENT_FORMAT_VERSION,
            name: "locking".into(),
            uuid: uuid.clone(),
            endpoint: "http://localhost:9000".into(),
            bucket: "testbucket".into(),
            access_key: "fixture".into(),
            secret_key: "fixture".into(),
            region: String::new(),
            data_prefix: "locking/objects/".into(),
            metadata: MetadataConfig::default(),
            encryption: EncryptionConfig::new([0xA5; 32]),
            block_size: DEFAULT_BLOCK_SIZE,
        })
        .unwrap();
    writer.sync_local_metadata().unwrap();

    let probes = [
        &["status", "locking", "--verbose"][..],
        &["compatibility", "locking"],
        &["mupdate", "locking", "--dry-run"],
    ];
    #[cfg(not(windows))]
    let before = std::fs::read(&path).unwrap();
    for args in probes {
        let output = run_cli(root, args);
        if args[0] == "status" {
            let report = String::from_utf8_lossy(&output.stdout);
            assert!(report.starts_with("Local durability: unknown"));
            assert!(report.contains("metadata busy"));
            assert!(!report.contains("synchronized"));
            assert!(!root.join("mounts").exists());
        }
        assert!(!output.status.success(), "{args:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("already open"), "{args:?}: {stderr}");
    }
    #[cfg(not(windows))]
    assert!(
        std::fs::read(&path).unwrap() == before,
        "busy probes changed metadata bytes"
    );
    drop(writer);

    let cache_path = meta_dir.join("cache").join(&uuid);
    let cache = open_local_payload_backend(&cache_path, &uuid).unwrap();
    cache.backend.put(10, b"dirty", false).unwrap();
    cache.backend.sync_data().unwrap();
    drop(cache);
    let index = detect_cache_backends(&cache_path)
        .unwrap()
        .layout
        .redb_index_path;
    let before_meta = std::fs::read(&path).unwrap();
    let before_index = std::fs::read(&index).unwrap();
    let had_mounts = root.join("mounts").exists();
    let mut metrics = studiofs_vfs::VfsWritePathObservabilitySnapshot {
        generated_unix_ms: u64::MAX,
        backend_tag: "secret_marker".into(),
        ..Default::default()
    };
    metrics.local_cache_io.execution_model = "secret_marker".into();
    std::fs::write(
        cache_path.join("write_path_observability.json"),
        serde_json::to_vec(&metrics).unwrap(),
    )
    .unwrap();
    let status = run_cli(root, probes[0]);
    assert!(
        status.status.success(),
        "{}",
        String::from_utf8_lossy(&status.stderr)
    );
    assert!(String::from_utf8_lossy(&status.stdout).contains("Pending uploads:    1"));

    let report = String::from_utf8_lossy(&status.stdout);
    assert!(report.contains("volume stopped"));
    assert!(report.contains("Compatibility (local only)"));
    assert!(!report.contains("localhost") && !report.contains("fixture"));
    assert!(!report.contains("synchronized"));
    assert_eq!(root.join("mounts").exists(), had_mounts);
    assert!(report.contains("Cached Write Path"));
    assert!(report.contains("Snapshot age:              unknown"));
    assert!(!report.contains("secret_marker"));

    // With no shared authority binding, both commands stop after their local probe.
    for args in &probes[1..] {
        let output = run_cli(root, args);
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("no shared metadata authority binding"),
            "{args:?}: {stderr}"
        );
    }
    assert!(
        std::fs::read(&path).unwrap() == before_meta,
        "local probes changed metadata bytes"
    );
    assert!(
        std::fs::read(&index).unwrap() == before_index,
        "status changed payload index bytes"
    );
}

#[test]
fn redb_access_verbose_status_does_not_report_damage_as_busy() {
    let dir = studiofs_test_support::workspace_target_tempdir("studiofs-redb-damage-");
    let metadata = dir.path().join("meta").join("locking");
    std::fs::create_dir_all(&metadata).unwrap();
    let path = metadata.join("locking.db");
    let before = b"damaged redb header";
    std::fs::write(&path, before).unwrap();

    let output = run_cli(dir.path(), &["status", "locking", "--verbose"]);
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("magic number mismatch"), "{stderr}");
    assert_eq!(std::fs::read(&path).unwrap(), before);
}

#[test]
fn status_missing_metadata_is_noncreating() {
    let dir = studiofs_test_support::workspace_target_tempdir("status-missing-");
    let output = studiofs_test_support::output_within(
        Command::new(env!("CARGO_BIN_EXE_studiofs"))
            .args(["status", "missing"])
            .env("STUDIOFS_CLIENT_ROOT", dir.path())
            .env("STUDIOFS_DAEMON_LOG_DIR", dir.path().join("logs"))
            .env("STUDIOFS_DAEMON_LOG_STEM", "fixture"),
        CLI_DEADLINE,
    );
    assert!(!dir.path().join("logs").exists());
    assert!(output.status.success());
    let report = String::from_utf8_lossy(&output.stdout);
    assert!(report.starts_with("Local durability: unknown"));
    assert!(
        report.contains("Next: local metadata not found, check the volume name and client root")
    );
    assert!(!report.contains("synchronized"));
    assert!(!dir.path().join("meta").exists());
    assert!(!dir.path().join("mounts").exists());
}
