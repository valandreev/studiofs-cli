use super::*;
use model::{Outbound, Validity};
use studiofs_vfs::VfsSyncSafetyState;

fn reader(root: &Path) -> LocalEvidenceReader {
    LocalEvidenceReader::new(root, "demo", "uuid", Some(MetadataBackend::Postgres))
}

fn sample(time: u64, generation: u64, count: u64) -> serde_json::Value {
    let mut h = DiagnosticsHealthSnapshot {
        generated_unix_ms: time,
        ..Default::default()
    };
    h.sync_safety.state = VfsSyncSafetyState::Safe;
    h.sync_safety.generation = Some(generation);
    h.upload.completed_uploads = count;
    serde_json::to_value(h).unwrap()
}

#[test]
fn collector_counter_continuity() {
    let mut r = reader(Path::new("."));
    let mut d = sample_discovery(5);
    let first = r.observe(&d, sample(500, 5, 8), 500);
    assert_eq!(first.health.outbound, Outbound::Synchronized);
    assert_eq!(first.delta, Counters::default());
    assert_eq!(
        r.observe(&d, sample(0, 5, 8), 500).health.validity,
        Validity::Missing
    );
    assert_eq!(
        r.observe(&d, sample(0, 5, 8), 500).health.source,
        Source::Missing
    );
    let next = r.observe(&d, sample(510, 6, 10), 510);
    assert_eq!(next.delta.completed_uploads, Some(2));
    assert_eq!(
        r.observe(&d, sample(520, 7, 1), 520).health.validity,
        Validity::Reset
    );
    assert_eq!(
        r.observe(&d, sample(530, 6, 2), 530).health.validity,
        Validity::Reset
    );
    d.started_unix_ms = 535;
    let restart = r.observe(&d, sample(540, 7, 3), 540);
    assert_eq!(restart.health.validity, Validity::Restarted);
    assert_eq!(restart.delta, Counters::default());
    assert_eq!(
        r.observe(&d, sample(550, 7, 4), 550).health.validity,
        Validity::Fresh
    );
}

#[test]
fn collector_retained_failure_cannot_establish_current_health() {
    let mut r = reader(Path::new("."));
    let d = sample_discovery(5);
    r.observe(&d, sample(510, 5, 8), 510);
    let mut older = sample(500, 5, 8);
    older["synchronization"]["state"]["pg_sync"]["lifecycle"] = "fatal".into();
    let gauges = HealthGauges::read(&d, &older, r.backend);
    let health = r.observe(&d, older, 510).health;
    assert_eq!(health.validity, Validity::Retained);
    assert_eq!(health.outbound, Outbound::Unknown);
    assert!(gauges.blocked);
    assert!(!gauges.can_report_failure(health.validity));
}

#[test]
fn collector_older_missing_malformed_and_stale() {
    let mut r = reader(Path::new("."));
    let d = sample_discovery(5);
    let mut value = sample(500, 5, 1);
    value["upload"]
        .as_object_mut()
        .unwrap()
        .remove("completed_uploads");
    value.as_object_mut().unwrap().remove("sync_safety");
    let older = r.observe(&d, value, 500);
    assert_eq!(older.counters.completed_uploads, None);
    assert_eq!(older.health.outbound, Outbound::Unknown);
    let stale = r.observe(&d, sample(600, 8, 99), 2601);
    assert_eq!(stale.health.validity, Validity::Stale);
    assert_eq!(stale.health.age_ms, Some(2001));
    assert_eq!(stale.delta, Counters::default());
    let fresh = r.observe(&d, sample(2700, 6, 2), 2700);
    assert_eq!(fresh.health.validity, Validity::Fresh);
    assert_eq!(
        r.observe(&d, sample(100, 3, 3), 300).health.outbound,
        Outbound::Unknown
    );
    assert_eq!(
        r.observe(&d, serde_json::json!({}), 300).health.outbound,
        Outbound::Unknown
    );
}

#[test]
fn collector_stats_require_version_units_and_time() {
    let stats = |input: &str| {
        retained_stats(input, 350).map(|s| {
            assert_eq!(s.source, Source::Retained);
            assert_eq!(s.generated_unix_ms, 300);
            assert_eq!(s.age_ms, Some(50));
            s.value
        })
    };
    let input = "gauge system.generated_unix_ms ms 300\ncounter vfs_write.accepted_bytes bytes 8\n";
    assert_eq!(stats(input), None);
    let input = format!("gauge system.schema_version count 1\n{input}");
    assert_eq!(stats(&input).unwrap().accepted_bytes, Some(8));
    assert_eq!(
        stats(&input.replace("bytes 8", "count 8"))
            .unwrap()
            .accepted_bytes,
        None
    );
    assert_eq!(stats(&input.replace("count 1", "count 2")), None);
    assert_eq!(stats("gauge system.schema_version count 1"), None);
}

fn record(dir: &Path, point: &str, cache: &str) -> (fs::File, LocalDiagnosticsDiscovery) {
    let mut d = sample_discovery(5);
    d.read_only = true;
    d.pid = std::process::id();
    d.mount_point = point.into();
    d.cache_path = cache.into();
    let stem = utils::sanitize_mount_point(point);
    d.endpoint = endpoint_for(dir, &stem, d.pid);
    let r = utils::MountRecordInfo {
        pid: d.pid,
        volume: d.volume.clone(),
        mount_point: point.into(),
        cache_path: Some(cache.into()),
        status: utils::MountRecordStatus::Mounted,
        diagnostics: Some(d.clone()),
        ..Default::default()
    };
    let lock =
        fs::File::create(utils::mount_record_path_in_mounts_dir(dir, point, "lock")).unwrap();
    lock.lock().unwrap();
    fs::write(
        utils::mount_record_path_in_mounts_dir(dir, point, "json"),
        serde_json::to_vec(&r).unwrap(),
    )
    .unwrap();
    (lock, d)
}

#[tokio::test]
async fn collector_noncreating_locked_unique_live_only() {
    let root = tempfile::tempdir().unwrap();
    let r = reader(root.path());
    assert!(r.select().await.is_none());
    assert!(!r.mounts.exists());
    fs::create_dir(&r.mounts).unwrap();
    let (_snapshot, _) = record(
        &r.mounts,
        "A:",
        r"cache\snapshot-v2\mount-runtime\smount-42",
    );
    assert!(r.select().await.is_none());
    let (lock, d) = record(&r.mounts, "B:", "cache");
    assert_eq!(r.select().await, Some(d));
    let (other, _) = record(&r.mounts, "C:", "cache");
    assert!(r.select().await.is_none());
    drop((lock, other));
    assert!(r.select().await.is_none());
}

async fn receive<S: AsyncBufRead + Unpin>(r: &mut S) -> serde_json::Value {
    serde_json::from_str(&read_frame_line(r, 65536).await.ok().flatten().unwrap()).unwrap()
}

#[tokio::test]
async fn collector_authenticates_session_before_health_on_same_stream() {
    let d = sample_discovery(5);
    let (client, peer) = tokio::io::duplex(65536);
    let mut peer = BufReader::new(peer);
    let server = async {
        let req = receive(&mut peer).await;
        assert_eq!(req["type"], "session_info");
        assert!(req["auth_token"] == d.auth_token);
        let mut session = serde_json::to_value(&d).unwrap();
        session["volume_uuid"] = "different".into();
        let response = serde_json::json!({"type":"session_info","session":session});
        peer.get_mut()
            .write_all(format!("{response}\n").as_bytes())
            .await
            .unwrap();
        assert!(peer.fill_buf().await.unwrap().is_empty());
    };
    let (result, ()) = tokio::join!(exchange(client, &d, None, Duration::from_secs(1)), server);
    assert!(result.is_none());
}

#[tokio::test]
async fn collector_timeout_closes_stream_and_disconnect_ends_read() {
    let d = sample_discovery(5);
    let (client, peer) = tokio::io::duplex(65536);
    let mut peer = BufReader::new(peer);
    let result = tokio::time::timeout(
        Duration::from_secs(1),
        exchange(client, &d, None, Duration::from_millis(20)),
    )
    .await;
    assert!(matches!(result, Ok(None)));
    receive(&mut peer).await;
    assert!(peer.fill_buf().await.unwrap().is_empty());
    let (client, peer) = tokio::io::duplex(65536);
    drop(peer);
    assert!(
        exchange(client, &d, None, Duration::from_secs(1))
            .await
            .is_none()
    );
}

#[test]
fn collector_bounded_detail_is_distinct_from_expert_scan() {
    let request =
        serde_json::json!({"type":"runtime_summary","auth_token":"fixture","limit":10000});
    let request = serde_json::from_value::<DiagnosticsRequest>(request).expect("bounded request");
    let source = super::super::tests::static_source();
    let response = execute_request(
        request,
        "fixture",
        &source,
        &ControllerLeaseManager::default(),
        None,
        None,
    );
    let wire = serde_json::to_value(response).unwrap();
    assert_eq!(wire["type"], "runtime_summary");
    assert_eq!(wire["snapshot"]["schema_version"], 2);
    assert!(wire["snapshot"].get("zeroio").is_none());
    assert!(wire["snapshot"].get("scratch_status").is_none());
}

#[cfg(unix)]
#[tokio::test]
async fn collector_live_read_only_authenticated_poll_and_detail() {
    let root = tempfile::tempdir().unwrap();
    let mut reader = reader(root.path());
    fs::create_dir(&reader.mounts).unwrap();
    let (_lock, d) = record(&reader.mounts, "live", "cache");
    let LocalDiagnosticsEndpoint::UnixSocket { path } = &d.endpoint;
    let listener = UnixListener::bind(path).unwrap();
    let server = async {
        for (index, expected) in [
            "health",
            "runtime_summary",
            "runtime_summary",
            "runtime_summary",
            "runtime_summary",
        ]
        .into_iter()
        .enumerate()
        {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = BufReader::new(stream);
            let first = receive(&mut stream).await;
            assert_eq!(first["type"], "session_info");
            assert!(first["auth_token"] == d.auth_token);
            let session = serde_json::json!({"type":"session_info","session":d});
            stream
                .get_mut()
                .write_all(format!("{session}\n").as_bytes())
                .await
                .unwrap();
            let second = receive(&mut stream).await;
            assert!(second["auth_token"] == d.auth_token);
            assert_eq!(second["type"], expected);
            let now = now_unix_millis();
            let mut health = sample(now, 8, 1);
            let reply = if expected == "health" {
                serde_json::json!({"type":"health","health":health})
            } else {
                assert_eq!(second["limit"], EVENT_LIMIT);
                health["schema_version"] = 2.into();
                health["write_path"]["publisher_pid"] = if index == 2 {
                    d.pid.wrapping_add(1)
                } else {
                    d.pid
                }
                .into();
                if index == 4 {
                    health["write_path"]
                        .as_object_mut()
                        .unwrap()
                        .remove("publisher_pid");
                }
                if index == 3 {
                    health["generated_unix_ms"] = 0.into();
                }
                serde_json::json!({"type":"runtime_summary","snapshot":health,"events":[{"sequence":1,"generated_unix_ms":1,"subsystem":"startup","kind":"init"},{"sequence":2,"generated_unix_ms":now-8000,"subsystem":"upload","kind":"completed"}]})
            };
            stream
                .get_mut()
                .write_all(format!("{reply}\n").as_bytes())
                .await
                .unwrap();
        }
    };
    let read = async {
        let live = reader.health().await;
        assert_eq!(live.outbound, Outbound::Synchronized);
        let detail = reader.details(usize::MAX).await.unwrap();
        assert_eq!(detail.observation.health.validity, Validity::Fresh);
        assert_eq!(detail.events.len(), 1);
        assert!(detail.events[0].age_ms.unwrap() >= 8000);
        assert!(reader.details(usize::MAX).await.is_none());
        assert!(reader.details(usize::MAX).await.is_none());
        assert!(reader.details(usize::MAX).await.is_none());
    };
    tokio::time::timeout(Duration::from_secs(4), async { tokio::join!(read, server) })
        .await
        .unwrap();
}

#[tokio::test]
async fn collector_cancellation_drops_stream_and_caps_unterminated_frames() {
    let d = sample_discovery(5);
    let (client, peer) = tokio::io::duplex(4096);
    let mut peer = BufReader::new(peer);
    let mut pending = Box::pin(exchange(client, &d, Some(5), DEADLINE));
    tokio::select! {
        _=receive(&mut peer)=>{},
        _=&mut pending=>panic!("ended before cancellation")
    }
    drop(pending);
    assert!(
        tokio::time::timeout(DEADLINE, peer.fill_buf())
            .await
            .unwrap()
            .unwrap()
            .is_empty()
    );
    for data in [
        vec![b' '; FRAME_LIMIT],
        b"{}".to_vec(),
        b"{invalid}\n".to_vec(),
    ] {
        let (client, mut peer) = tokio::io::duplex(FRAME_LIMIT + 1);
        peer.write_all(&data).await.unwrap();
        if data.len() != FRAME_LIMIT {
            peer.shutdown().await.unwrap();
        }
        let response = tokio::time::timeout(
            DEADLINE,
            frame(
                &mut BufReader::new(client),
                DiagnosticsRequest::SessionInfo {
                    auth_token: String::new(),
                    max_protocol_version: None,
                },
            ),
        )
        .await;
        assert!(matches!(response, Ok(None)));
    }
}

#[test]
fn collector_retained_runtime_and_events_preserve_age_and_missing_counters() {
    let snapshot =
        br#"{"schema_version":2,"generated_unix_ms":40,"upload":{"completed_uploads":0}}"#;
    let reading = retained_runtime(snapshot, 100).unwrap();
    assert_eq!(reading.source, Source::Retained);
    assert_eq!(reading.age_ms, Some(60));
    assert_eq!(reading.value.completed_uploads, Some(0));
    assert_eq!(reading.value.completed_bytes, None);
    assert!(retained_runtime(br#"{"schema_version":3,"generated_unix_ms":40}"#, 100).is_none());
    assert!(retained_runtime(br#"{"generated_unix_ms":40}"#, 100).is_none());
    let event =
        serde_json::json!({"sequence":1,"generated_unix_ms":10,"subsystem":"io","kind":"flush"});
    let events = serde_json::to_vec(&[&event]).unwrap();
    assert_eq!(retained_events(&events, 100).unwrap()[0].age_ms, Some(90));
    assert!(
        retained_events(
            &serde_json::to_vec(&vec![event; EVENT_LIMIT + 1]).unwrap(),
            100
        )
        .is_none()
    );
    assert!(retained_events(b"[{}]", 100).is_none());
}

#[tokio::test]
async fn collector_rejects_unproven_or_changed_record_identity() {
    let root = tempfile::tempdir().unwrap();
    let r = reader(root.path());
    fs::create_dir(&r.mounts).unwrap();
    let (_lock, _) = record(&r.mounts, "live", "cache");
    let path = r.mounts.join("live.json");
    let original: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    for (key, bad) in [
        ("/volume", Value::from("other")),
        ("/pid", Value::from(0)),
        ("/status", Value::from("starting")),
        ("/diagnostics/protocol_version", Value::from(6)),
        ("/diagnostics/volume_uuid", Value::from("different")),
        ("/diagnostics/mount_point", Value::from("different")),
        ("/diagnostics/auth_token", Value::from("")),
        ("/diagnostics/session_id", Value::from("")),
    ] {
        let mut changed = original.clone();
        *changed.pointer_mut(key).unwrap() = bad;
        fs::write(&path, serde_json::to_vec(&changed).unwrap()).unwrap();
        assert!(r.select().await.is_none(), "{key}");
    }
    fs::write(&path, vec![b' '; RECORD_LIMIT as usize + 1]).unwrap();
    assert!(r.select().await.is_none());
    let mut marked = original;
    marked["diagnostics"]["snapshot_id"] = Value::from("snapshot");
    fs::write(&path, serde_json::to_vec(&marked).unwrap()).unwrap();
    assert!(r.select().await.is_none());
}

#[tokio::test]
async fn collector_record_filename_and_future_status() {
    let root = tempfile::tempdir().unwrap();
    let r = reader(root.path());
    fs::create_dir(&r.mounts).unwrap();
    let (_a, d) = record(&r.mounts, "live", "cache");
    let (_b, _) = record(&r.mounts, "other", "cache");
    let path = r.mounts.join("other.json");
    let mut raw: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    raw["volume"] = "other".into();
    raw["diagnostics"]["volume"] = "other".into();
    raw["diagnostics"]["volume_uuid"] = "another".into();
    raw["status"] = "future".into();
    fs::write(&path, raw.to_string()).unwrap();
    assert!(r.select().await == Some(d));
    fs::copy(r.mounts.join("live.json"), &path).unwrap();
    fs::remove_file(r.mounts.join("live.json")).unwrap();
    assert!(r.select().await.is_none());
}

#[test]
fn collector_incomplete_measurements_preclude_sync() {
    let d = sample_discovery(5);
    for field in ["async", "upload", "nested", "pending"] {
        let mut value = sample(500, 5, 8);
        match field {
            "async" => value["write_path"]["fuse_async_write_available"] = false.into(),
            "nested" => {
                value["write_path"]["upload"]["pending_upload_bytes_complete"] = false.into()
            }
            "upload" => value["upload"]["pending_upload_bytes_complete"] = false.into(),
            _ => value["write_path"]["fuse_async_write"]["pending_writes"] = 1.into(),
        }
        assert_ne!(
            reader(Path::new("."))
                .observe(&d, value, 500)
                .health
                .outbound,
            Outbound::Synchronized
        );
    }
}

#[tokio::test]
async fn collector_long_mount_uses_digest_filename() {
    let root = tempfile::tempdir().unwrap();
    let r = reader(root.path());
    fs::create_dir(&r.mounts).unwrap();
    let (_lock, d) = record(&r.mounts, &"deep/".repeat(80), "cache");
    assert!(r.select().await == Some(d));
}

#[test]
fn ipc_v6_locked_discovery_preserves_legacy_collection_and_new_calls() {
    use crate::diagnostics::tests::ipc_v6_source;
    use studiofs_vfs::contract_harness::ContractVfsFixture;
    let fixture = ContractVfsFixture::new("ipc-v6-collector").unwrap();
    let source = ipc_v6_source(&fixture);
    let session = source.session_info();
    let root = studiofs_test_support::workspace_target_tempdir("ipc-v6-mount-");
    let reader = LocalEvidenceReader::new(root.path(), &session.volume, &session.volume_uuid, None);
    let point = &session.mount_point;
    let (host, discovery) = LocalDiagnosticsHost::start_for_test(
        fixture.runtime().handle(),
        &reader.mounts,
        &utils::sanitize_mount_point(point),
        source,
    )
    .unwrap();
    let path = |ext| utils::mount_record_path_in_mounts_dir(&reader.mounts, point, ext);
    let lock = fs::File::create(path("lock")).unwrap();
    lock.lock().unwrap();
    let record = utils::MountRecordInfo {
        volume: session.volume.clone(),
        mount_point: point.clone(),
        pid: session.pid,
        status: utils::MountRecordStatus::Mounted,
        cache_path: Some(session.cache_path),
        diagnostics: Some(discovery.clone()),
        ..Default::default()
    };
    fs::write(path("json"), serde_json::to_vec(&record).unwrap()).unwrap();
    fixture.runtime().block_on(async {
        let selected = reader.select().await.unwrap();
        assert_eq!(selected.protocol_version, 5);
        let client = LocalDiagnosticsClient::new(selected);
        assert_eq!(client.session_info().await.unwrap().protocol_version, 5);
        assert!(reader.request(None).await.is_some());
        let (_, summary) = reader.request(Some(1)).await.unwrap();
        assert_eq!(summary["snapshot"]["schema_version"], 2);
        let root = || PathTarget::Start {
            path: ".",
            node_budget: None,
        };
        let page = client.path_status(root(), true).await.unwrap();
        assert!(!page.entries.is_empty());
        let step = client
            .wait_synced(root(), Some(Duration::from_millis(10)))
            .await
            .unwrap();
        let next = client
            .wait_synced(PathTarget::Resume(&step.token), Some(Duration::ZERO))
            .await
            .unwrap();
        assert!(next.token == step.token);
        assert_eq!(next.outcome, paths::WaitOutcome::Progress);
        let mut bad = discovery;
        bad.auth_token = "incorrect".into();
        let wrong = LocalDiagnosticsClient::new(bad);
        assert_eq!(
            wrong.wait_synced(root(), None).await.unwrap_err().code,
            "unauthorized"
        );
        host.stop().await;
    });
}
