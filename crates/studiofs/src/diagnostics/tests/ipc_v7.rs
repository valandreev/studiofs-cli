use super::*;
use serde_json::{Value, json};
use std::io;
use studiofs_meta::schema::ROOT_INO;
use studiofs_vfs::{contract_harness::ContractVfsFixture, find::FindFilters};

#[test]
fn negotiates_highest_common_version() {
    let source = static_source();
    for (offer, expected) in [
        (None, 5),
        (Some(5), 5),
        (Some(6), 6),
        (Some(7), 7),
        (Some(8), 8),
        (Some(9), 8),
    ] {
        let reply = execute_request(
            DiagnosticsRequest::SessionInfo {
                auth_token: "fixture".into(),
                max_protocol_version: offer,
            },
            "fixture",
            &source,
            &ControllerLeaseManager::default(),
            None,
            None,
        );
        let DiagnosticsResponse::SessionInfo { session } = reply else {
            panic!("missing session")
        };
        assert_eq!(session.protocol_version, expected, "offer {offer:?}");
    }
}

type Peer = BufReader<UnixStream>;

async fn write(peer: &mut Peer, discovery: &LocalDiagnosticsDiscovery, mut request: Value) {
    if request.get("auth_token").is_none() {
        request["auth_token"] = json!(discovery.auth_token);
    }
    let mut bytes = serde_json::to_vec(&request).unwrap();
    bytes.push(b'\n');
    peer.get_mut().write_all(&bytes).await.unwrap();
}

async fn reply(peer: &mut Peer) -> Value {
    let mut line = String::new();
    peer.read_line(&mut line).await.unwrap();
    assert!(line.ends_with('\n'), "missing complete response");
    assert!(line.len() <= MAX_DIAGNOSTICS_RESPONSE_FRAME_BYTES);
    serde_json::from_str(&line).unwrap()
}

async fn connect(d: &LocalDiagnosticsDiscovery, version: Option<u32>) -> Peer {
    assert_eq!(d.protocol_version, 5);
    let LocalDiagnosticsEndpoint::UnixSocket { path } = &d.endpoint;
    let mut peer = BufReader::new(connect_unix_with_retry(path).await.unwrap());
    let mut offer = json!({"type":"session_info"});
    if let Some(version) = version {
        offer["max_protocol_version"] = json!(version);
    }
    write(&mut peer, d, offer).await;
    let response = reply(&mut peer).await;
    assert_eq!(
        response["session"]["protocol_version"],
        version.unwrap_or(5)
    );
    peer
}

fn request(root: &[u8]) -> Value {
    json!({"type":"find","root":root,"filters":FindFilters::default(),"node_budget":null})
}

fn serve(fixture: &ContractVfsFixture, run: impl AsyncFnOnce(LocalDiagnosticsDiscovery)) {
    let dir = mounts_dir_temp();
    let (host, d) = LocalDiagnosticsHost::start_for_test(
        fixture.runtime().handle(),
        dir.path(),
        &Uuid::new_v4().to_string(),
        ipc_v6_source(fixture),
    )
    .unwrap();
    fixture.runtime().block_on(async {
        tokio::time::timeout(Duration::from_secs(10), run(d))
            .await
            .unwrap();
        host.stop().await;
    });
}

#[test]
fn released_offers_can_still_collect_and_use_status_and_wait_tokens() {
    let fixture = ContractVfsFixture::new("versions").unwrap();
    let file = fixture
        .vfs()
        .create(ROOT_INO, b"file", 0, 0, 0o644)
        .unwrap();
    serve(&fixture, async |d| {
        for offer in [None, Some(5), Some(6)] {
            let mut peer = connect(&d, offer).await;
            write(&mut peer, &d, json!({"type":"health"})).await;
            assert_eq!(reply(&mut peer).await["type"], "health");
            if offer == Some(6) {
                write(
                    &mut peer,
                    &d,
                    json!({"type":"path_status","path":"file","recursive":false}),
                )
                .await;
                assert_eq!(reply(&mut peer).await["entries"][0]["ino"], file.ino);
                write(
                    &mut peer,
                    &d,
                    json!({"type":"wait_synced","path":"file","step_timeout":1}),
                )
                .await;
                let first = reply(&mut peer).await;
                assert_eq!(first["outcome"], "progress");
                assert!(first["token"].is_string());
                write(
                    &mut peer,
                    &d,
                    json!({"type":"wait_synced","token":first["token"],"step_timeout":1}),
                )
                .await;
                let second = reply(&mut peer).await;
                assert_eq!(second["outcome"], "progress");
                assert!(second["token"] == first["token"]);
            }
            write(&mut peer, &d, request(b".")).await;
            assert_eq!(reply(&mut peer).await["code"], "unsupported");
        }
    });
}

#[test]
fn streams_raw_filtered_matches_and_partial_counts() {
    let fixture = ContractVfsFixture::new("find-raw").unwrap();
    let vfs = fixture.vfs();
    let dir = vfs.mkdir(ROOT_INO, b"d\xff", 0, 0, 0o755).unwrap();
    let raw = b"\xfe.exr";
    let file = vfs.create(dir.ino, raw, 0, 0, 0o644).unwrap();
    vfs.create(dir.ino, b"skip", 0, 0, 0o644).unwrap();
    let link = vfs.symlink(ROOT_INO, b"link", b"d\xff", 0, 0).unwrap();
    serve(&fixture, async |d| {
        let mut peer = connect(&d, Some(7)).await;
        let mut search = request(b"d\xff");
        search["filters"]["name"] = json!("*.exr");
        write(&mut peer, &d, search).await;
        let batch = reply(&mut peer).await;
        assert_eq!(batch["type"], "find_batch");
        assert_eq!(
            batch["entries"],
            json!([{"rel_path":raw,"inode":file.ino,"type":"f","size":0,"mtime_ns":file.mtime}])
        );
        assert_eq!(
            reply(&mut peer).await,
            json!({"type":"find_done","visited":3,"matched":1,"truncated":false})
        );
        let mut peer = connect(&d, Some(7)).await;
        write(&mut peer, &d, request(b"link")).await;
        let batch = reply(&mut peer).await;
        assert_eq!(batch["entries"][0]["inode"], link.ino);
        assert_eq!(batch["entries"][0]["type"], "l");
        assert_eq!(batch["entries"][0]["rel_path"], json!([46]));
        assert_eq!(reply(&mut peer).await["visited"], 1);
        for budget in [0, 1] {
            let mut peer = connect(&d, Some(7)).await;
            let mut search = request(b".");
            search["node_budget"] = json!(budget);
            write(&mut peer, &d, search).await;
            if budget == 1 {
                assert_eq!(reply(&mut peer).await["entries"][0]["type"], "d");
            }
            assert_eq!(
                reply(&mut peer).await,
                json!({"type":"find_done","visited":budget,"matched":budget,"truncated":true})
            );
        }
    });
}

#[test]
fn sync_state_filters_live_local_and_unconfirmed_paths_before_counting_matches() {
    use studiofs_meta::engine::{MetaFsOps, MetaInodes, MetaPayloadObjects};
    use studiofs_meta::schema::counters::NEXT_EVENT_SEQ;
    let fixture = ContractVfsFixture::new("find-state").unwrap();
    let meta = fixture.meta();
    let published = meta.create_file(ROOT_INO, b"a.exr", 0, 0, 0o644).unwrap();
    assert!(
        meta.publish_regular_file_overlay_to_base_if_matches(published.ino, 0)
            .unwrap()
    );
    let events = meta
        .read_events_range(1, meta.get_counter(NEXT_EVENT_SEQ).unwrap())
        .unwrap();
    meta.apply_replica_events_to_base(&events).unwrap();
    let vfs = fixture.vfs();
    let draft = vfs.create(ROOT_INO, b"b.exr", 0, 0, 0o644).unwrap();
    vfs.create(ROOT_INO, b"skip", 0, 0, 0o644).unwrap();
    serve(&fixture, async |d| {
        for (states, budget, expected) in [
            (
                json!(["local"]),
                4,
                vec![(draft.ino, "local", "pending_writes")],
            ),
            (json!(["synced"]), 4, vec![]),
            (
                json!(["local", "unknown", "local"]),
                4,
                vec![
                    (published.ino, "unknown", "status_unavailable"),
                    (draft.ino, "local", "pending_writes"),
                ],
            ),
            (json!(["local"]), 2, vec![]),
        ] {
            let mut peer = connect(&d, Some(7)).await;
            let mut search = request(b".");
            search["filters"]["name"] = json!("*.exr");
            search["filters"]["sync_states"] = states;
            search["node_budget"] = json!(budget);
            write(&mut peer, &d, search).await;
            let mut actual = Vec::new();
            loop {
                let frame = reply(&mut peer).await;
                if frame["type"] == "find_done" {
                    assert_eq!(
                        frame,
                        json!({"type":"find_done","visited":budget,"matched":expected.len(),"truncated":budget<4})
                    );
                    break;
                }
                assert_eq!(frame["type"], "find_batch");
                let entries = frame["entries"].as_array().unwrap();
                assert!(!entries.is_empty());
                for entry in entries {
                    assert!(entry.get("cached_bytes").is_none());
                    actual.push(json!([
                        entry["inode"],
                        entry["sync_state"],
                        entry["detail"]
                    ]));
                }
            }
            assert_eq!(json!(actual), json!(expected));
        }
    });
}

#[test]
fn rejects_escapes_excluded_roots_invalid_filters_and_bad_auth() {
    let fixture = ContractVfsFixture::new("find-escape").unwrap();
    fixture
        .vfs()
        .symlink(ROOT_INO, b"link", b".", 0, 0)
        .unwrap();
    serve(&fixture, async |d| {
        for root in [
            b"".as_slice(),
            b"/link",
            b"../link",
            b"missing/..",
            b"link/.",
            b"link//x",
            b"x\0",
            b"link/link",
            b".Trash",
            b".studiofs-retained/x",
            b".studiofs-runtime-stats",
            &[b'a'; 256],
        ] {
            let mut peer = connect(&d, Some(7)).await;
            write(&mut peer, &d, request(root)).await;
            let error = reply(&mut peer).await;
            assert_eq!(error["type"], "error");
            if root == b"missing/.." {
                assert_eq!(error["code"], "invalid_path");
            }
        }
        for (field, value) in [
            ("version", json!(2)),
            ("regex", json!("[")),
            ("sync_states", json!(["pending"])),
            ("marker-secret", json!(true)),
        ] {
            let mut peer = connect(&d, Some(7)).await;
            let mut search = request(b".");
            search["filters"][field] = value;
            write(&mut peer, &d, search).await;
            let error = reply(&mut peer).await;
            assert_eq!(error["code"], "invalid_request");
            assert!(!error.to_string().contains("marker-secret"));
        }
        let mut peer = connect(&d, Some(7)).await;
        let mut search = request(b".");
        search["auth_token"] = json!("marker-secret");
        write(&mut peer, &d, search).await;
        let error = reply(&mut peer).await;
        assert_eq!(error["code"], "unauthorized");
        assert!(!error.to_string().contains("marker-secret"));
    });
}

#[test]
fn stalled_streams_apply_backpressure_without_blocking_health_or_shutdown() {
    let fixture = ContractVfsFixture::new("find-busy").unwrap();
    let vfs = fixture.vfs();
    // More encoded bytes than a local socket can accept without a reader.
    let mut parent = ROOT_INO;
    for _ in 0..8 {
        parent = vfs.mkdir(parent, &[b'x'; 240], 0, 0, 0o755).unwrap().ino;
    }
    for i in 0..512 {
        vfs.create(parent, format!("file{i:03}").as_bytes(), 0, 0, 0o644)
            .unwrap();
    }
    let dir = mounts_dir_temp();
    let source = ipc_v6_source(&fixture);
    let (host, d) = LocalDiagnosticsHost::start_for_test(
        fixture.runtime().handle(),
        dir.path(),
        "busy",
        source.clone(),
    )
    .unwrap();
    fixture.runtime().block_on(async {
        tokio::time::timeout(Duration::from_secs(10), async {
            let stalled = async || {
                let mut peer = connect(&d, Some(7)).await;
                write(&mut peer, &d, request(b".")).await;
                assert!(!peer.fill_buf().await.unwrap().is_empty());
                peer
            };
            let first = stalled().await;
            let second = stalled().await;
            let mut third = connect(&d, Some(7)).await;
            write(&mut third, &d, request(b".")).await;
            assert_eq!(reply(&mut third).await["code"], "busy");
            LocalDiagnosticsClient::new(d.clone())
                .health()
                .await
                .unwrap();
            drop(first);
            // The peer closing must unblock the producer even with a full queue.
            drop(
                source
                    .path_diagnostics()
                    .unwrap()
                    .find_slots
                    .acquire()
                    .await
                    .unwrap(),
            );
            let mut recovered = connect(&d, Some(7)).await;
            let mut search = request(b".");
            search["node_budget"] = json!(0);
            write(&mut recovered, &d, search).await;
            assert_eq!(reply(&mut recovered).await["type"], "find_done");
            host.stop().await;
            assert!(source.path_diagnostics().unwrap().cancel.is_cancelled());
            assert_eq!(
                source
                    .path_diagnostics()
                    .unwrap()
                    .find_slots
                    .available_permits(),
                2
            );
            drop(second);
        })
        .await
        .unwrap();
    });
}

#[test]
fn shutdown_takes_precedence_over_saturated_find_slots() {
    let fixture = ContractVfsFixture::new("find-admission").unwrap();
    let paths = paths::PathDiagnostics::new(fixture.vfs());
    // Start at dispatch. Cancellation during a frame read would close the
    // connection before this already authenticated request reaches serve.
    let request = find::FindRequest {
        auth_token: String::new(),
        root: b".".to_vec(),
        filters: FindFilters::default(),
        node_budget: None,
    };
    fixture.runtime().block_on(async {
        tokio::time::timeout(Duration::from_secs(5), async {
            let (client, server) = UnixStream::pair().unwrap();
            paths.cancel.cancel();
            let _idle = paths
                .find_slots
                .acquire_many(find::MAX_SEARCHES as u32)
                .await
                .unwrap();
            {
                let (read, mut write) = server.into_split();
                find::serve(&paths, request, &mut BufReader::new(read), &mut write)
                    .await
                    .unwrap();
            }
            let error = read_response(&mut BufReader::new(client))
                .await
                .unwrap_err();
            assert_eq!(
                error.downcast_ref::<io::Error>().unwrap().kind(),
                io::ErrorKind::UnexpectedEof
            );
        })
        .await
        .unwrap();
    });
}

#[tokio::test]
async fn single_oversized_find_entry_is_rejected_over_a_socket() {
    let (mut peer, client) = UnixStream::pair().unwrap();
    let mut reader = BufReader::new(client);
    // The octets alone expand to four bytes each, before the JSON envelope.
    let mut bytes = br#"{"type":"find_batch","entries":[{"rel_path":["#.to_vec();
    bytes.extend_from_slice(&b"255,".repeat(MAX_DIAGNOSTICS_RESPONSE_FRAME_BYTES / 4));
    bytes.pop();
    bytes.extend_from_slice(br#"],"inode":1,"type":"f","size":0,"mtime_ns":0}]}"#);
    bytes.push(b'\n');
    tokio::time::timeout(Duration::from_secs(5), async {
        let (sent, reply) = tokio::join!(peer.write_all(&bytes), read_response(&mut reader));
        sent.unwrap();
        let error = reply.unwrap_err().to_string();
        assert!(error.contains("exceeded"));
        assert!(error.contains(&MAX_DIAGNOSTICS_RESPONSE_FRAME_BYTES.to_string()));
    })
    .await
    .unwrap();
}

#[test]
fn request_limit_counts_json_escapes_octets_and_newline() {
    let fixture = ContractVfsFixture::new("find-limits").unwrap();
    serve(&fixture, async |d| {
        for extra in [0, 1] {
            let mut peer = connect(&d, Some(7)).await;
            let mut search = request(&[255; 255]);
            search["filters"]["name"] = json!("\n\"".repeat(500));
            search["auth_token"] = json!(d.auth_token);
            let mut bytes = serde_json::to_vec(&search).unwrap();
            bytes.resize(65535 + extra, b' ');
            bytes.push(b'\n');
            peer.get_mut().write_all(&bytes).await.unwrap();
            assert_eq!(
                reply(&mut peer).await["code"],
                if extra == 0 {
                    "find_failed"
                } else {
                    "request_too_large"
                }
            );
        }
    });
}

#[tokio::test]
async fn unterminated_done_is_not_a_complete_frame() {
    let mut peer = br#"{"type":"find_done","visited":1,"matched":0,"truncated":false}"#.as_slice();
    assert!(
        matches!(read_frame_line(&mut peer, 1024).await, Err(FrameReadError::Io(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof)
    );
}

async fn consume(
    d: LocalDiagnosticsDiscovery,
    output: &mut Vec<Vec<u8>>,
) -> Result<find::FindStats> {
    LocalDiagnosticsClient::new(d)
        .find(
            b".".to_vec(),
            FindQuery::new(FindFilters::default(), None)?,
            async |entries| {
                output.extend(entries.into_iter().map(|entry| entry.rel_path));
                Ok(())
            },
        )
        .await
}

#[tokio::test]
async fn client_requires_done_and_never_offers_find_to_older_servers() {
    let dir = mounts_dir_temp();
    for version in [5, 6, 7] {
        let mut session = static_source().session_info();
        session.protocol_version = version;
        session.pid = std::process::id();
        let d = discovery_from_source(
            session.clone(),
            endpoint_for(dir.path(), &Uuid::new_v4().to_string(), session.pid),
        );
        let path = bind_unix_listener_path(&d.endpoint).unwrap();
        let listener = UnixListener::bind(&path).unwrap();
        let server = async {
            let (stream, _) = listener.accept().await.unwrap();
            let mut peer = BufReader::new(stream);
            let offer = reply(&mut peer).await;
            assert_eq!(offer["type"], "session_info");
            assert_eq!(offer["max_protocol_version"], 7);
            let mut bytes =
                serde_json::to_vec(&DiagnosticsResponse::SessionInfo { session }).unwrap();
            bytes.push(b'\n');
            peer.get_mut().write_all(&bytes).await.unwrap();
            if version == 7 {
                assert_eq!(reply(&mut peer).await["type"], "find");
                peer.get_mut().write_all(b"{\"type\":\"find_batch\",\"entries\":[{\"rel_path\":[255],\"inode\":1,\"type\":\"f\",\"size\":0,\"mtime_ns\":0}]}\n").await.unwrap();
            } else {
                assert!(peer.fill_buf().await.unwrap().is_empty());
            }
        };
        let mut output = Vec::new();
        let (_, result) = tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(server, consume(d.clone(), &mut output))
        })
        .await
        .unwrap();
        let error = result.unwrap_err();
        if version == 7 {
            assert_eq!(output, vec![vec![255]]);
            assert_eq!(
                error.downcast_ref::<io::Error>().unwrap().kind(),
                io::ErrorKind::UnexpectedEof
            );
        } else {
            assert!(error.to_string().contains("protocol v7"));
            assert!(output.is_empty());
        }
        fs::remove_file(path).unwrap();
    }
}

#[test]
fn client_streams_disjoint_batches_in_order() {
    let fixture = ContractVfsFixture::new("find-order").unwrap();
    let mut expected = vec![b".".to_vec()];
    for i in 0..260 {
        let name = format!("{i:03}").into_bytes();
        fixture.vfs().create(ROOT_INO, &name, 0, 0, 0o644).unwrap();
        expected.push(name);
    }
    serve(&fixture, async |d| {
        let mut output = Vec::new();
        let stats = consume(d, &mut output).await.unwrap();
        assert_eq!(stats.visited, 261);
        assert_eq!(stats.matched, 261);
        assert!(!stats.truncated);
        assert_eq!(expected, output);
    });
}

/// Run with STUDIOFS_V033_BIN pointing to a build of the published v0.3.3 tag.
#[test]
#[ignore = "requires the released v0.3.3 client binary"]
fn released_binary_status_and_wait_against_v7() {
    let binary = std::env::var_os("STUDIOFS_V033_BIN").expect("released binary");
    let fixture = ContractVfsFixture::new("v033-compat").unwrap();
    fixture
        .vfs()
        .create(ROOT_INO, b"frame", 0, 0, 0o644)
        .unwrap();
    let root = mounts_dir_temp();
    let dir = root.path().join("mounts");
    let (host, d) = LocalDiagnosticsHost::start_for_test(
        fixture.runtime().handle(),
        &dir,
        &utils::sanitize_mount_point("/shot"),
        ipc_v6_source(&fixture),
    )
    .unwrap();
    let record = |ext| utils::mount_record_path_in_mounts_dir(&dir, "/shot", ext);
    let lock = fs::File::create(record("lock")).unwrap();
    lock.lock().unwrap();
    fs::write(
        record("json"),
        serde_json::to_vec(&json!({
            "pid":d.pid, "volume":d.volume, "mount_point":d.mount_point, "status":"mounted",
            "diagnostics":d,
        }))
        .unwrap(),
    )
    .unwrap();
    let invoke = |args: &[&str]| {
        studiofs_test_support::output_within(
            std::process::Command::new(&binary)
                .args(args)
                .env("STUDIOFS_CLIENT_ROOT", root.path()),
            Duration::from_secs(10),
        )
    };
    assert!(
        String::from_utf8(invoke(&["--version"]).stdout)
            .unwrap()
            .contains("0.3.3")
    );
    let status = invoke(&["status", "--path", "/shot", "--recursive", "--json"]);
    assert_eq!(status.status.code(), Some(0));
    assert_eq!(
        serde_json::from_slice::<Value>(&status.stdout).unwrap()["visible_entries"],
        2
    );
    let wait = invoke(&["wait-synced", "/shot", "--node-budget", "1", "--json"]);
    assert_eq!(wait.status.code(), Some(5));
    assert_eq!(
        serde_json::from_slice::<Value>(&wait.stdout).unwrap()["result"],
        "truncated"
    );
    fixture.runtime().block_on(host.stop());
}

mod tier;

fn byos_connect_request(path: &str) -> ByosOperation {
    ByosOperation::Connect {
        path: path.into(),
        endpoint: "http://127.0.0.1:9".into(),
        region: String::new(),
        bucket: "fixture-bucket".into(),
        prefix: String::new(),
        access_key: "fixture-access".into(),
        secret_key: "fixture-secret".into(),
    }
}

#[test]
fn byos_gate_authenticates_and_never_echoes_input() {
    let fixture = ContractVfsFixture::new("byos-gate").unwrap();
    serve(&fixture, async |d| {
        for operation in [
            ByosOperation::Check,
            byos_connect_request("fixture-slot"),
            ByosOperation::Refresh {
                path: "fixture-slot".into(),
            },
            ByosOperation::Disconnect {
                path: "fixture-slot".into(),
            },
        ] {
            let operation = serde_json::to_value(&operation).unwrap();
            let request = json!({"type":"byos","request":operation});
            for (version, field, expected) in [
                (7, None, "unsupported"),
                (8, Some("auth_token"), "unauthorized"),
                (8, Some("credentials"), "invalid_request"),
                (8, None, "feature_unavailable"),
            ] {
                let mut peer = connect(&d, Some(version)).await;
                let mut frame = request.clone();
                if let Some(field) = field {
                    frame[field] = json!("fixture-marker");
                }
                write(&mut peer, &d, frame).await;
                let response = reply(&mut peer).await;
                assert_eq!(response["code"], expected);
                assert!(!response.to_string().contains("fixture"));
            }
        }
        let error = LocalDiagnosticsClient::new(d.clone())
            .byos(ByosOperation::Check)
            .await
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<DiagnosticsClientError>(),
            Some(&ByosFailure::NotEnabled.error())
        );
        LocalDiagnosticsClient::new(d).health().await.unwrap();
    });
}

#[tokio::test]
async fn byos_client_sends_input_only_after_negotiation_and_renders_local_text() {
    let dir = mounts_dir_temp();
    let row = json!({
        "path":"slot","attachment_id":Uuid::nil(),"generation":3,"bucket":"b","prefix":"",
        "credential_state":"present","health":"healthy","skipped_incompatible_names":0
    });
    for (version, answer, expected) in [
        (5, None, Err(ByosFailure::NotEnabled)),
        (6, None, Err(ByosFailure::NotEnabled)),
        (7, None, Err(ByosFailure::NotEnabled)),
        (
            8,
            Some(json!({"type":"error","code":"occupied","message":"fixture-marker"})),
            Err(ByosFailure::Occupied),
        ),
        (
            8,
            Some(json!({"type":"error","code":"fixture-code","message":"fixture-marker"})),
            Err(ByosFailure::Unavailable),
        ),
        // The mount may have committed before the reply was lost.
        (8, None, Err(ByosFailure::Unknown)),
        (8, Some(json!({"type":"byos","attachment":row})), Ok(3)),
    ] {
        let mut session = static_source().session_info();
        session.protocol_version = version;
        session.pid = std::process::id();
        let d = discovery_from_source(
            session.clone(),
            endpoint_for(
                &dir.path().join("missing"),
                &Uuid::new_v4().to_string(),
                session.pid,
            ),
        );
        let path = bind_unix_listener_path(&d.endpoint).unwrap();
        let listener = UnixListener::bind(&path).unwrap();
        let server = async {
            let (stream, _) = listener.accept().await.unwrap();
            let mut peer = BufReader::new(stream);
            let offer = reply(&mut peer).await;
            assert_eq!(offer["type"], "session_info");
            assert_eq!(offer["max_protocol_version"], 8);
            write(
                &mut peer,
                &d,
                json!({"type":"session_info","session": session}),
            )
            .await;
            if version < 8 {
                assert!(peer.fill_buf().await.unwrap().is_empty());
                return;
            }
            let request = reply(&mut peer).await;
            assert!(request["auth_token"] == d.auth_token.as_str());
            assert_eq!(request["request"]["operation"], "connect");
            assert_eq!(request["request"]["path"], "slot");
            if let Some(answer) = answer {
                write(&mut peer, &d, answer).await;
            }
        };
        let client = LocalDiagnosticsClient::new(d.clone());
        let (_, result) = tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(server, client.byos(byos_connect_request("slot")))
        })
        .await
        .unwrap();
        match (result, expected) {
            (Ok(row), Ok(generation)) => assert_eq!(row.unwrap().generation, generation),
            (Err(error), Err(failure)) => {
                let expected = failure.error();
                assert_eq!(
                    error.downcast_ref::<DiagnosticsClientError>(),
                    Some(&expected)
                );
                assert!(!format!("{error:?}").contains("fixture"));
            }
            other => panic!("{:?}", other.1),
        }
        fs::remove_file(path).unwrap();
    }
}
