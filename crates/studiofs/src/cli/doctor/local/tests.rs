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
    for expected in [
        "sample_not_fresh",
        "rebootstrap_required",
        "sync_blocked",
        "live_mount",
    ] {
        let stale = expected == "sample_not_fresh";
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
            health.upload.pending_upload_bytes_complete = Some(!stale);
            health.synchronization.state.pg_sync.rebootstrap_required =
                stale || expected == "rebootstrap_required";
            if expected == "sync_blocked" {
                health.synchronization.state.pg_sync.lifecycle =
                    studiofs_meta::PgSyncLifecycle::Fatal;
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
            let evidence = probe(&relative, "demo").await;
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
        if stale {
            assert_eq!(row["storage"]["pending_bytes_lower_bound"], 17);
            assert!(row["storage"]["pending_bytes"].is_null());
        } else {
            assert_eq!(row["storage"]["pending_bytes"], 17);
        }
        assert!(!row.to_string().contains("private"));
    }
    drop(socket);
    assert_eq!(
        probe(&relative, "demo").await.storage.reason,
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
        mount::discover(root.path(), "demo"),
        Mount::Active(None)
    ));
}
