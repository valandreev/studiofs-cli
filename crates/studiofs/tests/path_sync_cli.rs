//! Exercise read-only process startup without a mount or a metadata store.
use std::process::{Command, Output};

fn run(args: &[&str]) -> Output {
    let root = studiofs_test_support::workspace_target_tempdir("path-sync-");
    let output = studiofs_test_support::output_within(
        Command::new(env!("CARGO_BIN_EXE_studiofs"))
            .args(args)
            .env("STUDIOFS_CLIENT_ROOT", root.path()),
        std::time::Duration::from_secs(10),
    );
    assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
    output
}

#[test]
fn path_status_requires_a_mount() {
    let human = run(&["status", "demo", "--path", "shot"]);
    assert_eq!(human.status.code(), Some(3));
    assert_eq!(
        human.stderr,
        b"studiofs: volume is not mounted or the mount went away\n"
    );
    assert!(human.stdout.is_empty());

    let json = run(&[
        "status",
        "demo",
        "--path",
        "shot",
        "--recursive",
        "--all",
        "--json",
    ]);
    assert_eq!(json.status.code(), Some(3));
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&json.stdout).unwrap(),
        serde_json::json!({
            "schema_version":1,"error":"not_mounted","state":"unknown","pending_bytes":null,
            "logical_bytes":null,"cached_bytes":null,"cached_bytes_granularity":"object",
            "truncated":null,"skipped":null
        })
    );
}

#[test]
fn wait_requires_a_mount() {
    let output = run(&[
        "wait-synced",
        "shot",
        "--timeout",
        "3m",
        "--node-budget",
        "7",
        "--json",
    ]);
    assert_eq!(output.status.code(), Some(3));
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap(),
        serde_json::json!({
            "schema_version":1,"result":"not_mounted","remaining_inodes":null,"remaining_bytes":null,
            "metadata_gap":null,"skipped":null,"unflushed_handles":null,"reasons":["not_mounted"]
        })
    );
}

#[test]
fn path_flags_are_scoped_and_publication_help_is_explicit() {
    for args in [
        &["status", "demo", "--recursive"][..],
        &["status", "demo", "--json"],
        &["status", "demo", "--path", "x", "--verbose"],
        &["wait-synced", "x", "--flush"],
        &["wait-synced", "x", "--until", "uploaded"],
    ] {
        assert!(!run(args).status.success());
    }
    for command in ["status", "wait-synced"] {
        let help = String::from_utf8(run(&[command, "--help"]).stdout).unwrap();
        assert!(
            help.contains("peer") && help.contains("orderly unmount"),
            "{command}"
        );
    }
}

#[test]
fn wait_invalid_arguments_do_not_impersonate_a_timeout() {
    let output = run(&["wait-synced", "shot", "--json", "--timeout", "never"]);
    assert_eq!(output.status.code(), Some(1));
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["result"], "error");
    assert_eq!(value["reasons"], serde_json::json!(["invalid_arguments"]));
}

#[test]
fn invalid_relative_paths_never_select_a_mount() {
    for args in [
        &["status", "--path", "film"][..],
        &["status", "demo", "--path", "../film"],
    ] {
        assert_eq!(run(args).status.code(), Some(1));
    }
}

#[test]
fn help_explains_idle_expiry_and_renewal() {
    let output = run(&["wait-synced", "--help"]);
    let help = String::from_utf8(output.stdout).unwrap();
    assert!(help.contains("300 seconds of inactivity"));
    assert!(help.contains("renews") && help.contains("exit 1"));
}
