use super::*;

#[test]
fn space_reserve_rounds_up_and_rejects_invalid_samples() {
    let low = classify_space(10, 101);
    assert_eq!(low.reason, "low_space");
    assert!(low.action.contains("unpublished"));
    assert_eq!(classify_space(10, 100).status, Status::Pass);
    assert_eq!(classify_space(0, 0).status, Status::Unknown);
    assert_eq!(classify_space(2, 1).status, Status::Unknown);
}

#[cfg(unix)]
#[tokio::test]
async fn same_authenticated_health_drives_storage_and_sync() {
    use crate::diagnostics::DiagnosticsHealthSnapshot;
    use serde_json::{Value, json};
    use std::fs;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    // Use a short relative socket path even in a deep checkout.
    fs::create_dir_all("../../target").unwrap();
    let root = tempfile::tempdir_in("../../target").unwrap();
    let relative = std::path::Path::new("../../target").join(root.path().file_name().unwrap());
    let mounts = relative.join("mounts");
    fs::create_dir_all(&mounts).unwrap();
    fs::create_dir_all(relative.join("meta/demo")).unwrap();
    let pid = std::process::id();
    let path = mounts.join(format!("demo.{pid}.sock"));
    let socket = tokio::net::UnixListener::bind(&path).unwrap();
    let uuid = uuid::Uuid::new_v4().to_string();
    let cache = relative.join("meta/demo/cache").join(&uuid);
    fs::create_dir_all(&cache).unwrap();
    let session = json!({"session_id":"s","volume":"demo","volume_uuid":uuid,
       "protocol_version":5,"mount_point":"demo","pid":pid,"cache_path":cache,"started_unix_ms":1,
       "read_only":true,"endpoint":{"transport":"unix_socket","path":path},"auth_token":"private"});
    let record = json!({"pid":pid,"volume":"demo","mount_point":"demo","status":"live","diagnostics":session});
    fs::write(mounts.join("demo.json"), record.to_string()).unwrap();
    let lock = fs::File::create(mounts.join("demo.lock")).unwrap();
    lock.try_lock().unwrap();
    use studiofs_meta::schema::MetadataBackend;
    for (expected, stale, partial, dirty, mismatch) in [
        ("sample_not_fresh", true, true, Some(5), false),
        ("rebootstrap_required", false, true, Some(7), false),
        ("sync_blocked", false, true, None, false),
        ("sample_not_fresh", false, true, None, false),
        ("rebootstrap_required", false, false, Some(0), false),
        ("sync_blocked", false, false, Some(0), false),
        ("live_mount", false, false, Some(0), false),
        ("sample_not_fresh", false, true, Some(1), true),
    ] {
        let server = async {
            let mut peer = BufReader::new(socket.accept().await.unwrap().0);
            let generated_unix_ms = if stale {
                1
            } else {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis() as u64
            };
            let mut health = DiagnosticsHealthSnapshot {
                generated_unix_ms,
                ..Default::default()
            };
            health.upload.pending_uploads = 2;
            health.upload.pending_upload_bytes = 17;
            health.upload.pending_upload_bytes_complete = Some(!partial);
            health.synchronization.state.pg_sync.rebootstrap_required =
                stale || mismatch || expected == "rebootstrap_required";
            health.synchronization.state.pg_sync.backend = Some(MetadataBackend::Postgres);
            if expected == "sync_blocked" {
                health.synchronization.state.pg_sync.lifecycle =
                    studiofs_meta::PgSyncLifecycle::Fatal;
            }
            let mut health = json!(health);
            let write = &mut health["write_path"];
            if let Some(bytes) = dirty {
                write["dirty_pressure"]["total_dirty_bytes"] = json!(bytes);
            } else {
                write.as_object_mut().unwrap().remove("dirty_pressure");
            }
            for (kind, reply) in [
                (
                    "session_info",
                    json!({"type":"session_info","session":session}),
                ),
                ("health", json!({"type":"health","health":health})),
            ] {
                let mut line = String::new();
                peer.read_line(&mut line).await.unwrap();
                let request: Value = serde_json::from_str(&line).unwrap();
                assert!(request["type"] == kind && request["auth_token"] == "private");
                peer.get_mut()
                    .write_all(format!("{reply}\n").as_bytes())
                    .await
                    .unwrap();
            }
        };
        let client = async {
            let evidence = if mismatch {
                let reader = LocalEvidenceReader::new(
                    &relative,
                    "demo",
                    &uuid,
                    Some(MetadataBackend::RedbLocal),
                );
                live_sample(reader, &relative.join("meta/demo"), &uuid).await
            } else {
                probe(&relative, "demo", None, &OnceCell::new()).await
            };
            assert!(
                evidence.outbound.sync_health.is_some(),
                "missing authenticated Health sample"
            );
            evidence
        };
        let (
            Evidence {
                outbound: sync,
                storage,
                disk,
                ..
            },
            (),
        ) = tokio::time::timeout(std::time::Duration::from_secs(3), async {
            tokio::join!(client, server)
        })
        .await
        .unwrap();
        assert_eq!(disk.as_ref(), Some(&cache));
        let sample = sync.sync_health.unwrap();
        assert_eq!(sample.outbound, Outbound::Pending);
        assert_eq!(
            sample.validity == crate::diagnostics::model::Validity::Stale,
            stale
        );
        assert_eq!(storage.reason, expected);
        let row = serde_json::to_value(storage).unwrap();
        assert_eq!(row["storage"]["pending_uploads"], 2);
        assert_eq!(row["storage"]["dirty_bytes"], json!(dirty));
        if partial {
            if !stale {
                assert_eq!(sample.validity, Validity::Conflict);
            }
            assert_eq!(row["storage"]["pending_bytes_lower_bound"], 17);
            assert!(row["storage"]["pending_bytes"].is_null());
        } else {
            assert_eq!(row["storage"]["pending_bytes"], 17);
        }
        assert!(!row.to_string().contains("private"));
    }
    drop(socket);
    assert_eq!(
        probe(&relative, "demo", None, &OnceCell::new())
            .await
            .storage
            .reason,
        "mount_unreachable"
    );
}

#[test]
fn snapshot_owner_does_not_hide_regular_mount() {
    use std::fs;
    let root = studiofs_test_support::workspace_target_tempdir("doctor-records-");
    let mounts = root.path().join("mounts");
    fs::create_dir(&mounts).unwrap();
    let mut locks = Vec::new();
    for (point, cache) in [
        ("demo", "cache"),
        ("snapshot", "cache/snapshot-v2/mount-runtime/smount-1"),
    ] {
        let record = serde_json::json!({"volume":"demo","mount_point":point,"pid":42,"status":"live","cache_path":cache});
        fs::write(mounts.join(format!("{point}.json")), record.to_string()).unwrap();
        let lock = fs::File::create(mounts.join(format!("{point}.lock"))).unwrap();
        lock.try_lock().unwrap();
        locks.push(lock);
    }
    assert!(matches!(
        mount::discover(root.path(), "demo").0,
        Mount::Active(None)
    ));
}

#[tokio::test]
async fn expired_scanner_preserves_deadline_and_incomplete_coverage() {
    let local = Checks::default();
    local.dir.set(PathBuf::new()).unwrap();
    local.scan.set(true);
    let finding = local
        .consistency("../invalid", true, std::time::Instant::now())
        .await;
    assert_eq!(finding.status, Status::Unknown);
    assert_eq!(finding.reason, "scan_incomplete");
    let scan = finding.scan.unwrap();
    assert_eq!(scan.reason, Some("deadline"));
    assert!(!scan.coverage.metadata && !scan.coverage.scratch && !scan.coverage.payload);
}

#[test]
fn support_report_recorded_roots() {
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    let allowed = |record: &str| {
        let checks = Checks::default();
        checks.dir.set(tmp.path().join("root/meta/demo")).unwrap();
        checks
            .inventory
            .set(Inventory {
                volume: "demo".into(),
                owner: Mount::Absent,
                paths: vec![],
            })
            .unwrap();
        checks.recorded.set(record.into()).unwrap();
        super::super::support::destination(&tmp.path().join("out"), &checks, None).is_ok()
    };
    #[cfg(unix)]
    assert!(!allowed("/"));
    assert!(!allowed(""));
    assert!(!allowed("relative-cache"));
}

#[tokio::test]
async fn support_report_revalidates_inventory_before_staging() {
    use std::fs;
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    let root = tmp.path().join("root");
    let mounts = root.join("mounts");
    let output = tmp.path().join("output");
    fs::create_dir_all(&mounts).unwrap();
    fs::create_dir(&output).unwrap();
    let mut checks = Checks::default();
    checks.dir.set(root.join("meta/demo")).unwrap();
    let original = mounts.join("original.json");
    let snapshot = serde_json::json!({
        "snapshot_id": "old", "mount_point": root.join("z"), "cache_path": root.join("a")
    });
    fs::write(original, snapshot.to_string()).unwrap();
    checks.sample("demo", None).await;
    // Directory enumeration order is unspecified.
    checks.inventory.get_mut().unwrap().paths.reverse();
    let report = super::super::Report {
        schema_version: 1,
        observed_at_unix_ms: 0,
        local_only: true,
        elapsed_ms: 0,
        result: Status::Pass,
        checks: vec![],
    };
    let path = output.join("report");
    let save = || {
        super::super::support::destination(&path, &checks, None)
            .and_then(|destination| report.save(&destination))
    };
    save().unwrap();
    fs::remove_file(&path).unwrap();
    let record = mounts.join("snapshot.json");
    fs::write(
        &record,
        serde_json::json!({"snapshot_id":"s","mount_point":output}).to_string(),
    )
    .unwrap();
    assert!(save().is_err());
    fs::write(
        &record,
        serde_json::json!({"snapshot_id":"s","mount_point":root.join("elsewhere")}).to_string(),
    )
    .unwrap();
    assert!(save().is_err());
    fs::write(&record, "{").unwrap();
    assert!(save().is_err());
    assert_eq!(fs::read_dir(output).unwrap().count(), 0);
}

#[cfg(unix)]
#[tokio::test]
async fn support_report_swapped_before_save() {
    swapped_output(false).await;
}

#[cfg(unix)]
#[tokio::test]
async fn support_report_swapped_before_publish() {
    swapped_output(true).await;
}

#[cfg(unix)]
async fn swapped_output(during_save: bool) {
    use std::fs;
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    let root = tmp.path().join("root");
    let output = tmp.path().join("output");
    let moved = tmp.path().join("moved");
    fs::create_dir_all(root.join("mounts")).unwrap();
    fs::create_dir(&output).unwrap();
    let checks = Checks::default();
    checks.dir.set(root.join("meta/demo")).unwrap();
    checks.sample("demo", None).await;
    let report = super::super::Report {
        schema_version: 1,
        observed_at_unix_ms: 0,
        local_only: true,
        elapsed_ms: 0,
        result: Status::Pass,
        checks: vec![],
    };
    let destination =
        super::super::support::destination(&output.join("report"), &checks, None).unwrap();
    let swap = || {
        fs::rename(&output, &moved).unwrap();
        fs::create_dir(&output).unwrap();
    };
    let result = if during_save {
        report.save_with(
            &destination,
            || {},
            || {
                swap();
                let name = fs::read_dir(&moved)
                    .unwrap()
                    .next()
                    .unwrap()
                    .unwrap()
                    .file_name();
                fs::write(output.join(name), "sentinel").unwrap();
            },
        )
    } else {
        swap();
        report.save(&destination)
    };
    assert!(result.is_err());
    assert!(!output.join("report").exists());
    assert_eq!(fs::read_dir(moved).unwrap().count(), 0);
    let entries = fs::read_dir(output)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(entries.len(), usize::from(during_save));
    for entry in entries {
        assert_eq!(fs::read(entry.path()).unwrap(), b"sentinel");
    }
}

#[cfg(windows)]
#[tokio::test]
async fn support_report_windows_ancestor_swapped_before_staging() {
    use std::fs;

    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    let root = tmp.path().join("root");
    let ancestor = tmp.path().join("ancestor");
    let moved = tmp.path().join("moved");
    let replacement = tmp.path().join("replacement/output");
    fs::create_dir_all(root.join("mounts")).unwrap();
    fs::create_dir_all(ancestor.join("output")).unwrap();
    fs::create_dir_all(&replacement).unwrap();
    let checks = Checks::default();
    checks.dir.set(root.join("meta/demo")).unwrap();
    checks.sample("demo", None).await;
    let report = super::super::Report {
        schema_version: 1,
        observed_at_unix_ms: 0,
        local_only: true,
        elapsed_ms: 0,
        result: Status::Pass,
        checks: vec![],
    };
    let destination =
        super::super::support::destination(&ancestor.join("output/report"), &checks, None).unwrap();
    let mut staged_in_replacement = false;
    let result = report.save_with(
        &destination,
        || {
            // Replace a real ancestor of the canonical parent after verification.
            fs::rename(&ancestor, &moved).unwrap();
            assert!(
                std::process::Command::new("cmd.exe")
                    .current_dir(tmp.path())
                    .args(["/D", "/C", "mklink", "/J", "ancestor", "replacement"])
                    .output()
                    .unwrap()
                    .status
                    .success()
            );
        },
        || {
            staged_in_replacement = fs::read_dir(&replacement).unwrap().next().is_some();
        },
    );
    fs::remove_dir(&ancestor).unwrap();
    assert!(result.is_err());
    assert_eq!(fs::read_dir(moved.join("output")).unwrap().count(), 0);
    assert_eq!(fs::read_dir(replacement).unwrap().count(), 0);
    assert!(
        !staged_in_replacement,
        "report staged in replacement directory"
    );
}
