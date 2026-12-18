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
    let out = run(&root, &["demo", "--local-only", "--json"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stderr.is_empty());
    assert!(!root.exists());
    let body = String::from_utf8(out.stdout).unwrap();
    assert!(!body.contains("secret_marker"));
    let doc: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(doc["schema_version"], 1);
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
