use super::*;
#[cfg(unix)]
use crate::diagnostics::collector::LocalEvidenceReader;
use crate::diagnostics::model::{Outbound, Source, Validity};
use studiofs_vfs::{VfsSyncSafetyReason as Reason, VfsSyncSafetyState as State};

#[test]
fn status_matches_doctor_shared_evidence() {
    let publishing: SyncHealth = serde_json::from_str(include_str!(
        "../../../diagnostics/model/fixtures/publishing.json"
    ))
    .unwrap();
    let missing: SyncHealth = serde_json::from_str(include_str!(
        "../../../diagnostics/model/fixtures/unknown.json"
    ))
    .unwrap();
    let report = render(&publishing, None, None);
    assert!(report.starts_with("Local durability: unknown"));
    assert!(report.contains("Shared publication (Valkey / Redis-compatible): pending"));
    assert!(report.contains("live, age 250 ms"));
    assert!(report.contains("metadata publication: pending"));
    assert!(report.contains("catch-up: caught up"));
    assert!(
        report
            .lines()
            .nth(2)
            .unwrap()
            .contains("keep the mount running")
    );
    let report = render(&missing, None, Some("metadata busy"));
    assert!(report.contains("Shared publication (unknown): unknown"));
    assert!(report.contains("missing, age unknown"));
    assert!(report.contains("metadata busy"));
    assert!(!report.contains("synchronized"));
}

#[test]
fn status_distinguishes_durability_upload_publication_and_recovery() {
    for backend in [MetadataBackend::Postgres, MetadataBackend::RedisCompatible] {
        let mut h = DiagnosticsHealthSnapshot {
            generated_unix_ms: 1000,
            ..Default::default()
        };
        h.synchronization.state.pg_sync.backend = Some(backend);
        h.synchronization.state.pg_sync.lifecycle = PgSyncLifecycle::Live;
        h.synchronization.state.pg_sync.source_connected = true;
        h.sync_safety.state = State::Syncing;
        h.sync_safety.generation = Some(5);
        h.sync_safety.reasons = vec![Reason::PublishingMetadata];
        h.write_path.vfs_write_path.write_bytes = 8;
        h.write_path.payload_store_sync_data.synced_bytes = 8;
        h.upload.stats.completed_uploads = 1;
        let report = |h: &DiagnosticsHealthSnapshot, now| {
            let sample = classify(Some(h), Some(backend), now);
            render(&sample, Some(h), None)
        };
        let text = report(&h, 1100);
        assert!(text.starts_with("Local durability: observed"));
        assert!(text.contains("accepted writes: observed"));
        assert!(text.contains("S3 completion: observed"));
        assert!(text.contains("metadata publication: pending"));
        assert!(text.contains(format_sync_backend(Some(backend))));
        h.write_path.drain_lag.local_sync_unsynced_bytes = 4;
        h.upload.stats.pending_retry_count = 1;
        h.synchronization.state.pg_sync.source_connected = false;
        let text = report(&h, 1101);
        for part in [
            "Local durability: pending",
            "upload: pending",
            "retrying",
            "offline",
            "check the connection",
        ] {
            assert!(text.contains(part), "{text}");
        }
        h.synchronization.state.pg_sync.lifecycle = PgSyncLifecycle::Degraded;
        h.sync_safety.reasons = vec![Reason::SyncFailed];
        let text = report(&h, 1102);
        assert!(
            text.contains("degraded")
                && text.contains("blocked")
                && text.contains("keep the cache")
        );
        h.sync_safety.reasons.clear();
        h.synchronization.state.pg_sync.source_connected = true;
        h.synchronization.state.pg_sync.lifecycle = PgSyncLifecycle::Live;
        h.upload.stats.pending_retry_count = 0;
        h.write_path.drain_lag.local_sync_unsynced_bytes = 0;
        h.sync_safety.state = State::Safe;
        let stale = report(&h, 3001);
        assert!(
            stale.contains("stale") && stale.contains("2001 ms") && !stale.contains("synchronized")
        );
        let recovered = report(&h, 1200);
        assert!(recovered.contains("synchronized at sample time"));
        assert!(!recovered.contains("degraded"));
        h.sync_safety.generation = None;
        assert!(!report(&h, 1200).contains("synchronized"));
    }
}

#[test]
fn status_missing_sample_never_certifies_publication() {
    let sample = classify(None, Some(MetadataBackend::Postgres), 100);
    assert_eq!(sample.source, Source::Missing);
    assert_eq!(sample.validity, Validity::Missing);
    assert_eq!(sample.outbound, Outbound::Unknown);
    for reason in ["metadata busy", "volume stopped", "local metadata missing"] {
        let text = render(&sample, None, Some(reason));
        assert!(text.lines().nth(2).unwrap().contains(reason));
        assert!(!text.contains("synchronized"));
    }
}

#[cfg(unix)]
#[tokio::test]
async fn status_busy_volume_reads_only_authenticated_health() {
    use crate::{
        cli::utils,
        diagnostics::{LocalDiagnosticsEndpoint, sample_discovery},
    };
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let tmp = tempfile::tempdir_in("../../target").unwrap();
    let root = std::path::Path::new("../../target").join(tmp.path().file_name().unwrap());
    let mounts = root.join("mounts");
    std::fs::create_dir(&mounts).unwrap();
    let mut d = sample_discovery(5);
    d.pid = std::process::id();
    d.volume_uuid = uuid::Uuid::new_v4().to_string();
    d.mount_point = "status".into();
    let socket = mounts.join(format!("status.{}.sock", d.pid));
    d.endpoint = LocalDiagnosticsEndpoint::UnixSocket {
        path: socket.to_string_lossy().into_owned(),
    };
    let record = utils::MountRecordInfo {
        pid: d.pid,
        volume: d.volume.clone(),
        mount_point: d.mount_point.clone(),
        status: utils::MountRecordStatus::Mounted,
        diagnostics: Some(d.clone()),
        ..Default::default()
    };
    std::fs::write(
        mounts.join("status.json"),
        serde_json::to_vec(&record).unwrap(),
    )
    .unwrap();
    let lock = std::fs::File::create(mounts.join("status.lock")).unwrap();
    lock.lock().unwrap();
    let listener = tokio::net::UnixListener::bind(socket).unwrap();
    let serve = async {
        let (stream, _) = listener.accept().await.unwrap();
        let mut stream = BufReader::new(stream);
        let mut h = DiagnosticsHealthSnapshot {
            generated_unix_ms: super::super::current_unix_ms(),
            ..Default::default()
        };
        h.synchronization.state.pg_sync.backend = Some(MetadataBackend::RedisCompatible);
        h.sync_safety.state = State::Safe;
        h.sync_safety.generation = Some(1);
        for (kind, reply) in [
            (
                "session_info",
                serde_json::json!({"type":"session_info","session":d}),
            ),
            ("health", serde_json::json!({"type":"health","health":h})),
        ] {
            let mut line = String::new();
            stream.read_line(&mut line).await.unwrap();
            let request: serde_json::Value = serde_json::from_str(&line).unwrap();
            assert_eq!(request["type"], kind);
            assert!(request["auth_token"] == d.auth_token);
            stream
                .get_mut()
                .write_all(format!("{reply}\n").as_bytes())
                .await
                .unwrap();
        }
    };
    let read = async {
        let (_, h) = LocalEvidenceReader::status_sample(&root, "demo", None)
            .await
            .unwrap();
        assert_eq!(h.sync_safety.generation, Some(1));
    };
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        tokio::join!(serve, read);
    })
    .await
    .unwrap();
    drop(listener);
    assert!(
        LocalEvidenceReader::status_sample(&root, "demo", None)
            .await
            .is_none()
    );
    assert!(
        LocalEvidenceReader::status_sample(&root, "other", None)
            .await
            .is_none()
    );
}

#[test]
fn mounted_status_preserves_replay_and_checkpoint_fields() {
    for (lifecycle, target, cursor) in [
        (PgSyncLifecycle::Live, None, "Local applied version: 7"),
        (
            PgSyncLifecycle::CatchingUp,
            Some(9),
            "Local applied/target: 7/9",
        ),
    ] {
        let mut h = DiagnosticsHealthSnapshot::default();
        let pg = &mut h.synchronization.state.pg_sync;
        pg.lifecycle = lifecycle;
        pg.local_applied_version = Some(7);
        pg.startup_target_version = target;
        pg.remote_head_version = Some(10);
        pg.source_connected = true;
        pg.checkpoint.checkpoint_version = Some(5);
        pg.checkpoint.last_checkpoint_payload_bytes = Some(42);
        pg.checkpoint.last_checkpoint_build_duration_us = Some(1000);
        pg.checkpoint.last_checkpoint_publish_duration_us = Some(2000);
        pg.checkpoint.last_checkpoint_total_duration_us = Some(3000);
        pg.current_page = Some(super::super::PgSyncPageDiagnostics {
            first_batch_version: Some(8),
            last_batch_version: Some(9),
            ..Default::default()
        });
        pg.last_page = Some(super::super::PgSyncPageDiagnostics {
            first_batch_version: Some(6),
            last_batch_version: Some(7),
            ..Default::default()
        });
        let report = render(&classify(Some(&h), None, 0), Some(&h), None);
        assert!(report.starts_with("Local durability:"));
        let lines: Vec<_> = report
            .lines()
            .skip(3)
            .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
            .collect();
        for field in [
            &format!("Lifecycle: {lifecycle:?}"),
            cursor,
            "Remote head: 10",
            "Source connected: yes",
            "Checkpoint version: 5",
            "Checkpoint payload: 42B",
            "Checkpoint timings: build=1.000ms, publish=2.000ms, total=3.000ms",
            "Current page: 8..9 (",
            "Last page: 6..7 (",
        ] {
            assert_eq!(
                lines.iter().filter(|line| line.starts_with(field)).count(),
                1,
                "{field} in {report}"
            );
        }
    }
}

#[test]
fn tier_presentation_health_round_trip() {
    let now = crate::diagnostics::now_unix_millis();
    let mut raw = serde_json::to_value(DiagnosticsHealthSnapshot::default()).unwrap();
    raw["generated_unix_ms"] = now.into();
    let sample: SyncHealth = serde_json::from_str(include_str!(
        "../../../diagnostics/model/fixtures/publishing.json"
    ))
    .unwrap();
    for (stamp, expected) in [
        (now, "observed restoring"),
        (now - 90000, "observed unknown"),
    ] {
        raw["tier"] = serde_json::json!({"sampled_unix_ms":stamp,"valid_until_unix_ms":stamp+60000,"desired":"hot","observed":"restoring","remote_bytes":0,"hot_bytes":120,"target_bytes":100,"pending_bytes":7,"reason":"budget","restore_expires_unix_ms":now+50000});
        let h: DiagnosticsHealthSnapshot = serde_json::from_value(raw.clone()).unwrap();
        let report = render(&sample, Some(&h), None);
        assert!(report.contains(expected), "{report}");
        if stamp == now {
            assert!(
                report.contains("over target by 20")
                    && report.contains("remote 0")
                    && report.contains("pending 7")
                    && report.contains("budget")
                    && report.contains(&(now + 50000).to_string()),
                "{report}"
            );
        } else {
            assert!(!report.contains("hot 120"));
        }
    }
}

#[test]
fn byos_status_exposes_only_attachment_metadata() {
    let mut value = serde_json::to_value(DiagnosticsHealthSnapshot::default()).unwrap();
    assert!(value.get("byos").is_none());
    let row = serde_json::json!({
        "path":"renders", "attachment_id":"00000000-0000-0000-0000-000000000001",
        "generation":42,"bucket":"fixture-bucket","prefix":"frames/",
        "credential_state":"missing","health":"unavailable","skipped_incompatible_names":13
    });
    let mut row = row;
    row["omission_examples"] = serde_json::json!(["invalid name: dir/bad%3F"]);
    row["omissions_partial"] = serde_json::json!(true);
    value["byos"] = serde_json::json!([row]);
    value["byos"][0]["private"] = serde_json::json!("fixture-marker");
    let health: DiagnosticsHealthSnapshot = serde_json::from_value(value).unwrap();
    assert_eq!(serde_json::to_value(&health).unwrap()["byos"][0], row);
    let text = render(&classify(Some(&health), None, 0), Some(&health), None);
    for part in [
        "BYOS",
        "renders",
        "00000000-0000-0000-0000-000000000001",
        "42",
        "invalid name: dir/bad%3F",
        "partial",
        "fixture-bucket",
        "frames/",
        "missing",
        "unavailable",
        "13",
    ] {
        assert!(text.contains(part), "{part}");
    }
    assert!(!text.contains("fixture-marker"));
}

#[test]
fn ordinary_live_mount_omits_byos_from_snapshots_and_status() {
    use crate::diagnostics::{
        DiagnosticsDataSource, LiveMountDiagnosticsSource, LiveMountRuntimeFingerprint,
    };
    use studiofs_vfs::contract_harness::ContractVfsFixture;

    let fixture = ContractVfsFixture::new("byos-absent").unwrap();
    let source = LiveMountDiagnosticsSource::new(
        fixture.core().format_info(),
        "/ordinary",
        fixture.cache_dir(),
        std::process::id(),
        false,
        LiveMountRuntimeFingerprint {
            bridge: "test".into(),
            cache_size: None,
            endpoint_override: None,
            snapshot_id: None,
            vfs_config: serde_json::Value::Null,
        },
        fixture.vfs(),
    );

    let wire = serde_json::to_value(source.health_snapshot()).unwrap();
    assert!(wire.get("byos").is_none());
    let runtime = serde_json::to_value(source.runtime_snapshot()).unwrap();
    assert!(runtime.get("byos").is_none());

    let health: DiagnosticsHealthSnapshot = serde_json::from_value(wire).unwrap();
    let sample = classify(Some(&health), None, health.generated_unix_ms);
    assert!(!render(&sample, Some(&health), None).contains("BYOS"));
}
