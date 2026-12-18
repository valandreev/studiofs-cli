use std::{
    fs,
    path::Path,
    process::{Command, Output},
};

fn run(root: &Path, args: &[&str]) -> Output {
    studiofs_test_support::output_within(
        Command::new(env!("CARGO_BIN_EXE_studiofs"))
            .arg("doctor")
            .args(args)
            .env("STUDIOFS_CLIENT_ROOT", root)
            .env("STUDIOFS_DAEMON_LOG_DIR", root.join("logs"))
            .env("STUDIOFS_DAEMON_LOG_STEM", "secret_marker"),
        std::time::Duration::from_secs(15),
    )
}

#[test]
fn doctor_missing_root_is_untouched() {
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    let root = tmp.path().join("secret_marker");
    let now_ms = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    };
    let before = now_ms();
    let out = run(&root, &["demo", "--local-only", "--json"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stderr.is_empty());
    assert!(!root.exists());
    let body = String::from_utf8(out.stdout).unwrap();
    assert!(!body.contains("secret_marker"));
    let doc: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(doc["schema_version"], 1);
    let observed = u128::from(doc["observed_at_unix_ms"].as_u64().unwrap());
    assert!((before..=now_ms()).contains(&observed));
    assert_eq!(doc["result"], "fail");
    assert_eq!(doc["checks"][0]["id"], "local.volume_directory");
    assert_eq!(doc["checks"][2]["status"], "skipped");
    assert_eq!(doc["checks"][2]["reason"], "local_only");
}

#[test]
fn doctor_existing_directory_is_incomplete_and_unchanged() {
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    let root = tmp.path();
    let dir = root.join("meta/demo");
    fs::create_dir_all(&dir).unwrap();
    let file = dir.join("meta.redb");
    fs::write(&file, "secret_marker").unwrap();
    let out = run(root, &["demo"]);
    assert_eq!(out.status.code(), Some(3));
    let body = String::from_utf8(out.stdout).unwrap();
    assert!(body.contains("local.volume_directory") && body.contains("pass"));
    assert!(body.contains("observed_at_unix_ms="));
    assert!(body.contains("metadata_missing") && body.contains("pending_bytes=unknown"));
    assert!(body.contains("unknown") && !body.contains("secret_marker"));
    assert!(out.stderr.is_empty());
    assert_eq!(fs::read_to_string(file).unwrap(), "secret_marker");
    for path in [root, &root.join("meta"), &dir] {
        assert_eq!(fs::read_dir(path).unwrap().count(), 1);
    }
}

#[test]
fn doctor_help_and_invalid_invocations() {
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    let out = run(tmp.path(), &["--help"]);
    assert!(out.status.success());
    let help = String::from_utf8(out.stdout).unwrap();
    assert!(help.contains("--local-only") && help.contains("--json"));
    for args in [&[][..], &["../secret_marker"], &["demo", "--secret_marker"]] {
        let out = run(tmp.path(), args);
        assert_eq!(out.status.code(), Some(2));
        assert!(
            !String::from_utf8(out.stderr)
                .unwrap()
                .contains("secret_marker")
        );
    }
    assert_eq!(fs::read_dir(tmp.path()).unwrap().count(), 0);
}

#[test]
fn doctor_redacts_after_global_options() {
    for prefix in [
        &["--log-level", "info"][..],
        &["--log-level=info"],
        &["--test-FAKE_UNSAFE_MARKER"],
        &["--access-key=FAKE_UNSAFE_MARKER"],
    ] {
        let out = studiofs_test_support::output_within(
            Command::new(env!("CARGO_BIN_EXE_studiofs"))
                .args(prefix)
                .args(["doctor", "demo", "--secret_marker"]),
            std::time::Duration::from_secs(5),
        );
        assert_eq!(out.status.code(), Some(2));
        assert!(out.stdout.is_empty());
        assert_eq!(
            String::from_utf8(out.stderr).unwrap().trim(),
            "Invalid doctor arguments. See studiofs doctor --help"
        );
    }
}

#[cfg(target_os = "linux")]
#[test]
fn doctor_failed_streams_exit_two() {
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    for args in [&["--invalid"][..], &["demo", "--local-only"]] {
        let full = || {
            fs::OpenOptions::new()
                .write(true)
                .open("/dev/full")
                .unwrap()
        };
        let status = Command::new(env!("CARGO_BIN_EXE_studiofs"))
            .arg("doctor")
            .args(args)
            .env("STUDIOFS_CLIENT_ROOT", tmp.path())
            .stdout(full())
            .stderr(full())
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(2));
    }
}

#[test]
fn doctor_without_home_skips_account_lookup() {
    for home in [None, Some("")] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_studiofs"));
        command
            .args(["doctor", "demo", "--local-only", "--json"])
            .env_remove("STUDIOFS_CLIENT_ROOT")
            .env_remove("HOME")
            .env_remove("USERPROFILE");
        if let Some(value) = home {
            command.env("HOME", value).env("USERPROFILE", value);
        }
        let out =
            studiofs_test_support::output_within(&mut command, std::time::Duration::from_secs(5));
        let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(doc["checks"][0]["reason"], "root_unavailable");
        assert_eq!(out.status.code(), Some(3));
    }
}

#[test]
fn doctor_as_volume_preserves_parser_errors() {
    let out = studiofs_test_support::output_within(
        Command::new(env!("CARGO_BIN_EXE_studiofs")).args(["fsck", "doctor", "--invalid-option"]),
        std::time::Duration::from_secs(5),
    );
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("--invalid-option"));
}

#[test]
fn doctor_distinguishes_leftover_record_from_unreachable_owner() {
    let root = studiofs_test_support::workspace_target_tempdir("doctor-");
    let mounts = root.path().join("mounts");
    fs::create_dir_all(&mounts).unwrap();
    fs::create_dir_all(root.path().join("meta/demo")).unwrap();
    let record = mounts.join("demo.json");
    let bytes = br#"{"volume":"demo","mount_point":"demo","status":"failed","pid":42,"instance_id":"secret_marker"}"#;
    fs::write(&record, bytes).unwrap();
    let lock = fs::File::create(mounts.join("demo.lock")).unwrap();
    for reason in ["stale_record", "mount_failed"] {
        let out = run(root.path(), &["demo", "--json", "--local-only"]);
        let body = String::from_utf8(out.stdout).unwrap();
        assert!(body.contains(reason) && !body.contains("secret_marker"));
        assert_eq!(fs::read(&record).unwrap(), bytes);
        if reason == "stale_record" {
            lock.try_lock().unwrap();
        }
    }
}
