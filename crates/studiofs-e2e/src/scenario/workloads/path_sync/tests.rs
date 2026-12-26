use super::cli::valid_result;
use super::*;

#[test]
fn upload_and_late_ack_require_distinct_progress_on_the_same_capture() {
    let uploading = "waiting: 2 files, 41 bytes remaining, metadata gap 0, skipped 0 (uploading)";
    let finalized =
        "waiting: 2 files, 41 bytes remaining, metadata gap 7, skipped 0 (metadata_sync_pending)";
    let capture = Phase::Upload(2, 41);
    let ack = Phase::Metadata(2, 41);
    assert!(capture.gap(uploading).is_some());
    assert!(ack.gap(uploading).is_none());
    assert!(ack.gap(finalized).is_some());
    assert!(capture.gap(finalized).is_none());
    assert!(ack.gap(&finalized.replace("gap 7", "gap 0")).is_none());
    assert!(
        ack.gap(&finalized.replace("41 bytes", "40 bytes"))
            .is_none()
    );
    assert!(
        ack.gap(&finalized.replace("pending)", "pending, uploading)"))
            .is_none()
    );
    assert!(
        ack.gap(&finalized.replace("pending)", "pending, publishing_metadata)"))
            .is_none()
    );
    assert!(
        ack.gap(&finalized.replace("skipped 0", "skipped 1"))
            .is_none()
    );
}

#[test]
fn success_requires_complete_counts_and_timeout_requires_pending_upload() {
    let mut step = json!({"schema_version":1,"result":"synced","remaining_inodes":0,
        "remaining_bytes":0,"metadata_gap":0,"skipped":0,"unflushed_handles":0,"reasons":[]});
    assert!(valid_result(&step, 0));
    for key in [
        "remaining_inodes",
        "remaining_bytes",
        "metadata_gap",
        "skipped",
        "unflushed_handles",
    ] {
        step[key] = json!(1);
        assert!(!valid_result(&step, 0));
        step[key] = Value::Null;
        assert!(!valid_result(&step, 0));
        step[key] = json!(0);
    }
    step["result"] = json!("timeout");
    step["reasons"] = json!(["timeout"]);
    step["remaining_inodes"] = json!(2);
    step["remaining_bytes"] = json!(41);
    assert!(!valid_result(&step, 2));
    step["reasons"] = json!(["uploading", "timeout"]);
    assert!(valid_result(&step, 2));
    assert!(!valid_result(&step, 0));
    step["result"] = json!("not_mounted");
    assert!(!valid_result(&step, 3));
    step["reasons"] = json!(["uploading", "not_mounted"]);
    assert!(valid_result(&step, 3));
}

#[test]
fn recursive_status_requires_every_expected_name_and_length() {
    let mut tree = json!({"schema_version":1,"state":"synced","path":"shot","logical_bytes":5,
        "truncated":false,"skipped":0,"visible_entries":2,"unique_inodes":2,"omitted":0,
        "counts":{"synced":2,"local":0,"unknown":0,"error":0},
        "entries":[{"path":"shot","state":"synced","logical_bytes":0,"pending_bytes":0},
                   {"path":"shot/a","state":"synced","logical_bytes":5,"pending_bytes":0}]});
    let matches = |t: &Value| tree_matches(t, &[("shot", 0), ("shot/a", 5)], "synced");
    assert!(matches(&tree));
    tree["truncated"] = json!(true);
    assert!(!matches(&tree));
    tree["truncated"] = json!(false);
    tree["entries"][1]["path"] = json!("shot/b");
    assert!(!matches(&tree));
    tree["entries"][1]["path"] = json!("shot/a");
    tree["entries"][1]["logical_bytes"] = json!(4);
    assert!(!matches(&tree));
}

#[test]
fn evidence_requires_capture_and_accepts_restoration_after_mount_loss() {
    let tmp = studiofs_test_support::workspace_target_tempdir("path-sync-");
    let ctx = ScenarioContext {
        run_id: "contract".into(),
        seed: 1,
        sandbox: tmp.path().into(),
        scenario_dir: tmp.path().join("scenario"),
        client_controller_config: None,
    };
    let scenario = PathSync::Publication;
    scenario.setup(&ctx).unwrap();
    record(&ctx, "mount-lost", json!({"matched":true,"exit":3})).unwrap();
    assert!(scenario.validate(&ctx).is_err());
    scenario.setup(&ctx).unwrap();
    for phase in [
        "local-tree",
        "outage-timeout",
        "capture",
        "late-finalization",
        "published",
        "synced-tree",
        "peer-read",
        "peer-read",
        "rename-local",
        "rename-captured",
        "after-later-write",
        "rename-acknowledged",
        "rename-synced",
        "later-excluded",
        "before-unmount",
        "mount-lost",
    ] {
        record(&ctx, phase, json!({"matched":true, "metadata_gap":7})).unwrap();
    }
    record(&ctx, "started", json!("rustfs")).unwrap();
    assert!(
        scenario.validate(&ctx).is_err(),
        "missing renamed peer read"
    );
    let peer =
        crate::client::client_spec_for(tmp.path(), "demo", "client-b", tmp.path().join("peer"));
    let note = b"publication snapshot\n";
    fs::create_dir_all(peer.mount_point.join(TREE)).unwrap();
    fs::write(peer.mount_point.join(RENAMED), note).unwrap();
    verify_peer(&ctx, &peer, &[(RENAMED, note)]).unwrap();
    scenario.validate(&ctx).unwrap();
    let path = ctx.scenario_dir.join(EVIDENCE);
    let log = fs::read_to_string(&path).unwrap();
    let mut events = log
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    let after = events
        .iter_mut()
        .find(|v| v["phase"] == "after-later-write")
        .unwrap();
    after["evidence"]["metadata_gap"] = json!(8);
    fs::write(
        path,
        events
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n"),
    )
    .unwrap();
    assert!(scenario.validate(&ctx).is_err());
}

#[test]
fn only_the_native_attribute_probe_is_platform_gated() {
    assert_eq!(PathSync::Publication.unsupported_platform(), None);
    assert_eq!(
        PathSync::Xattrs.unsupported_platform().is_none(),
        cfg!(any(target_os = "linux", target_os = "macos"))
    );
}
