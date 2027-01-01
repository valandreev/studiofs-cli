use super::*;
use crate::cli::utils::{MountRecordInfo, MountRecordStatus, mount_record_path_in_mounts_dir};
use serde_json::{Value, json};
use std::{fs, path::Path, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[cfg(unix)]
use crate::diagnostics::{
    DiagnosticsHealthSnapshot, LocalDiagnosticsDiscovery, LocalDiagnosticsEndpoint,
    sample_discovery,
};
#[cfg(unix)]
use std::time::{SystemTime, UNIX_EPOCH};
#[cfg(unix)]
use studiofs_vfs::VfsSyncSafetyState;
#[cfg(unix)]
use tokio::io::{AsyncBufReadExt, BufReader};

const STATUS: &str = "/api/v1/status";
#[cfg(unix)]
const UUID: &str = "6f0c0f0e-5c0e-4a53-9d53-2f6d3c0f9a11";

#[cfg(unix)]
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn known_volume(root: &Path, name: &str) {
    let dir = root.join("meta").join(name);
    fs::create_dir_all(&dir).unwrap();
    // Not a database. The bridge must never need to open it.
    fs::write(dir.join(format!("{name}.db")), b"fixture").unwrap();
}

struct Response {
    status: u16,
    head: String,
    text: String,
    body: Value,
}

async fn send(address: SocketAddr, request: String) -> Response {
    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut bytes = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), stream.read_to_end(&mut bytes))
        .await
        .expect("bounded response")
        .unwrap();
    let text = String::from_utf8(bytes).unwrap();
    let (head, body) = text.split_once("\r\n\r\n").unwrap();
    Response {
        status: head.split(' ').nth(1).unwrap().parse().unwrap(),
        head: head.to_ascii_lowercase(),
        text: body.to_owned(),
        body: serde_json::from_str(body).unwrap_or_default(),
    }
}

async fn request(address: SocketAddr, method: &str, path: &str, headers: &str) -> Response {
    send(
        address,
        format!("{method} {path} HTTP/1.1\r\nHost: {address}\r\n{headers}\r\n"),
    )
    .await
}

async fn status(root: &Path) -> Value {
    let server = LocalStatusServer::start(root.to_owned(), 0).await.unwrap();
    let response = request(server.address(), "GET", STATUS, "").await;
    server.stop().await;
    assert_eq!(response.status, 200, "{}", response.body);
    response.body
}

fn volume<'a>(body: &'a Value, name: &str) -> &'a Value {
    body["volumes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["name"] == name)
        .unwrap_or_else(|| panic!("{name} missing from {body}"))
}

fn record(root: &Path, name: &str, point: &str, status: MountRecordStatus) -> fs::File {
    let mounts = root.join("mounts");
    fs::create_dir_all(&mounts).unwrap();
    let lock = fs::File::create(mount_record_path_in_mounts_dir(&mounts, point, "lock")).unwrap();
    lock.lock().unwrap();
    let record = MountRecordInfo {
        pid: std::process::id(),
        volume: name.into(),
        mount_point: point.into(),
        cache_path: Some("cache".into()),
        status,
        ..Default::default()
    };
    fs::write(
        mount_record_path_in_mounts_dir(&mounts, point, "json"),
        serde_json::to_vec(&record).unwrap(),
    )
    .unwrap();
    lock
}

#[tokio::test]
async fn dashboard_lists_known_volumes_without_any_mount() {
    let root = tempfile::tempdir().unwrap();
    let empty = status(root.path()).await;
    assert_eq!(empty["api_version"], 1);
    assert_eq!(empty["discovery_complete"], true);
    assert_eq!(empty["volumes"], json!([]));
    assert_eq!(fs::read_dir(root.path()).unwrap().count(), 0, "read-only");

    known_volume(root.path(), "beta");
    known_volume(root.path(), "alpha");
    fs::create_dir_all(root.path().join("meta/leftover")).unwrap();
    let body = status(root.path()).await;
    let names: Vec<_> = body["volumes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["alpha", "beta"]);
    let alpha = volume(&body, "alpha");
    assert_eq!(alpha["state"], "disconnected");
    for key in [
        "mount",
        "sync",
        "metadata",
        "cache",
        "transfer",
        "recent_events",
    ] {
        assert!(alpha.as_object().unwrap().contains_key(key), "{key}");
        assert!(alpha[key].is_null(), "{key}");
    }
}

#[tokio::test]
async fn dashboard_never_treats_unavailable_diagnostics_as_healthy() {
    let root = tempfile::tempdir().unwrap();
    for name in ["stale", "failed", "twice", "future"] {
        known_volume(root.path(), name);
    }
    let _starting = record(root.path(), "starting", "A:", MountRecordStatus::Starting);
    let _silent = record(root.path(), "silent", "B:", MountRecordStatus::Live);
    let _degraded = record(root.path(), "degraded", "C:", MountRecordStatus::Degraded);
    let _failed = record(root.path(), "failed", "D:", MountRecordStatus::Failed);
    drop(record(root.path(), "stale", "E:", MountRecordStatus::Live));
    let _one = record(root.path(), "twice", "F:", MountRecordStatus::Live);
    let _two = record(root.path(), "twice", "G:", MountRecordStatus::Live);
    let _future = record(root.path(), "future", "H:", MountRecordStatus::Live);
    let path = root.path().join("mounts/h.json");
    let text = fs::read_to_string(&path).unwrap();
    fs::write(&path, text.replace("\"live\"", "\"later\"")).unwrap();
    // A snapshot mount is separate from the live volume.
    let _snapshot = record(root.path(), "stale", "I:", MountRecordStatus::Live);
    let path = root.path().join("mounts/i.json");
    let mut snapshot: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    snapshot["snapshot_id"] = "one".into();
    fs::write(&path, snapshot.to_string()).unwrap();

    let body = status(root.path()).await;
    for (name, state, reason) in [
        ("starting", "starting", "mount_starting"),
        ("silent", "unknown", "diagnostics_unavailable"),
        ("degraded", "unknown", "diagnostics_unavailable"),
        ("failed", "failed", "mount_failed"),
        ("stale", "disconnected", "stale_record"),
        ("twice", "unknown", "multiple_mounts"),
        ("future", "unknown", "unrecognized_status"),
    ] {
        let v = volume(&body, name);
        assert_eq!(
            (&v["state"], &v["reason"]),
            (&state.into(), &reason.into()),
            "{name}"
        );
        assert!(v["sync"].is_null() && v["cache"].is_null() && v["uuid"].is_null());
    }
    assert_eq!(volume(&body, "starting")["mount"]["mount_point"], "A:");
    assert_eq!(body["discovery_complete"], true);
}

#[tokio::test]
async fn dashboard_unattributed_active_record_prevents_disconnected_claims() {
    let root = tempfile::tempdir().unwrap();
    known_volume(root.path(), "alpha");
    let lock = record(root.path(), "alpha", "A:", MountRecordStatus::Live);
    fs::write(root.path().join("mounts/a.json"), b"{broken").unwrap();
    let body = status(root.path()).await;
    assert_eq!(body["discovery_complete"], false);
    assert_eq!(volume(&body, "alpha")["state"], "unknown");
    assert_eq!(volume(&body, "alpha")["reason"], "discovery_incomplete");
    // Without an owner the same file is only a leftover.
    drop(lock);
    let body = status(root.path()).await;
    assert_eq!(body["discovery_complete"], true);
    assert_eq!(volume(&body, "alpha")["state"], "disconnected");
}

#[tokio::test]
async fn dashboard_rejects_invalid_mount_identity() {
    for (point, state) in [
        ("", MountRecordStatus::Starting),
        ("B:", MountRecordStatus::Failed),
    ] {
        let root = tempfile::tempdir().unwrap();
        known_volume(root.path(), "alpha");
        let _lock = record(root.path(), "alpha", "A:", state);
        let path = root.path().join("mounts/a.json");
        let mut raw: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        raw["mount_point"] = point.into();
        fs::write(path, raw.to_string()).unwrap();
        let body = status(root.path()).await;
        assert_eq!(body["discovery_complete"], false);
        assert_eq!(volume(&body, "alpha")["reason"], "discovery_incomplete");
    }
}

#[tokio::test]
async fn dashboard_indeterminate_lock_is_incomplete() {
    let root = tempfile::tempdir().unwrap();
    known_volume(root.path(), "alpha");
    known_volume(root.path(), "other");
    drop(record(root.path(), "alpha", "A:", MountRecordStatus::Live));
    let lock = root.path().join("mounts/a.lock");
    fs::remove_file(&lock).unwrap();
    fs::create_dir(lock).unwrap();
    let body = status(root.path()).await;
    assert_eq!(body["discovery_complete"], false);
    assert_eq!(volume(&body, "alpha")["reason"], "discovery_incomplete");
    assert_eq!(volume(&body, "other")["state"], "disconnected");
}

#[tokio::test]
async fn dashboard_discovery_failure_is_an_error_not_an_empty_list() {
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("meta"), b"not a directory").unwrap();
    let server = LocalStatusServer::start(root.path().into(), 0)
        .await
        .unwrap();
    let response = request(server.address(), "GET", STATUS, "").await;
    assert_eq!(response.status, 503);
    assert_eq!(
        response.body,
        json!({"api_version": 1, "error": "discovery_unavailable"})
    );
    server.stop().await;
}

#[tokio::test]
async fn dashboard_is_loopback_read_only_and_same_origin() {
    let root = tempfile::tempdir().unwrap();
    let server = LocalStatusServer::start(root.path().into(), 0)
        .await
        .unwrap();
    let address = server.address();
    assert_eq!(address.ip(), std::net::Ipv4Addr::LOCALHOST);

    let origin = format!("Origin: http://{address}\r\nSec-Fetch-Site: same-origin\r\n");
    let ok = request(address, "GET", STATUS, &origin).await;
    assert_eq!(ok.status, 200);
    assert!(!ok.head.contains("access-control-"));
    for header in [
        "content-type: application/json",
        "cache-control: no-store",
        "x-content-type-options: nosniff",
        "cross-origin-resource-policy: same-origin",
    ] {
        assert!(ok.head.contains(header), "{header}");
    }
    let head = request(address, "HEAD", STATUS, "").await;
    assert_eq!((head.status, head.body), (200, Value::Null));

    for method in ["POST", "PUT", "PATCH", "DELETE", "OPTIONS"] {
        let r = request(address, method, STATUS, "Content-Length: 0\r\n").await;
        assert_eq!(r.status, 405, "{method}");
        assert!(r.head.contains("allow: get, head"));
        assert!(!r.head.contains("access-control-"));
    }
    let other = request(address, "GET", "/other", "").await;
    assert_eq!(
        (other.status, &other.body["error"]),
        (404, &json!("not_found"))
    );
    for bad in [
        "Origin: http://evil.example\r\n",
        "Origin: null\r\n",
        "Origin: http://localhost:1\r\n",
        "Sec-Fetch-Site: cross-site\r\n",
        "Sec-Fetch-Site: same-site\r\n",
    ] {
        let r = request(address, "GET", STATUS, bad).await;
        assert_eq!(r.status, 403, "{bad}");
        assert_eq!(r.body["error"], "cross_origin");
    }
    let port = address.port();
    let named = send(
        address,
        format!("GET {STATUS} HTTP/1.1\r\nHost: localhost:{port}\r\n\r\n"),
    )
    .await;
    assert_eq!(named.status, 200);
    // A rebound DNS name reaches loopback but keeps its own Host.
    for (target, host) in [
        (STATUS.to_owned(), format!("Host: evil.example:{port}\r\n")),
        (STATUS.to_owned(), "Host: 127.0.0.1:1\r\n".to_owned()),
        (STATUS.to_owned(), String::new()),
        (
            format!("http://evil.example{STATUS}"),
            format!("Host: {address}\r\n"),
        ),
    ] {
        let r = send(address, format!("GET {target} HTTP/1.1\r\n{host}\r\n")).await;
        assert_eq!(r.status, 403, "{target} {host}");
        assert_eq!(r.body["error"], "forbidden_host");
    }
    server.stop().await;
    assert!(tokio::net::TcpStream::connect(address).await.is_err());
}

#[tokio::test]
async fn dashboard_page_is_served_locally_without_collecting() {
    let root = tempfile::tempdir().unwrap();
    // Discovery fails here, so a page that collected a report could not load.
    fs::write(root.path().join("meta"), b"not a directory").unwrap();
    let server = LocalStatusServer::start(root.path().into(), 0)
        .await
        .unwrap();
    let address = server.address();
    for (path, content_type, marker) in [
        ("/", "text/html; charset=utf-8", "<!doctype html>"),
        ("/dashboard.css", "text/css; charset=utf-8", ":root"),
        (
            "/dashboard.mjs",
            "text/javascript; charset=utf-8",
            "/api/v1/status",
        ),
    ] {
        let page = request(address, "GET", path, "Sec-Fetch-Site: none\r\n").await;
        assert_eq!(page.status, 200, "{path}");
        assert!(page.text.contains(marker), "{path}");
        for header in [
            &format!("content-type: {content_type}"),
            "cache-control: no-store",
            "x-content-type-options: nosniff",
            "content-security-policy: default-src 'none'; script-src 'self'; style-src 'self'; \
             connect-src 'self'; img-src data:; base-uri 'none'; form-action 'none'; \
             frame-ancestors 'none'",
        ] {
            assert!(page.head.contains(header), "{path}: {header}");
        }
        assert!(!page.head.contains("access-control-"));
        // Everything the page loads comes from this listener.
        // The SVG namespace is a name that browsers never request.
        let text = page.text.replace("\"http://www.w3.org/2000/svg\"", "");
        assert!(
            !text.contains("http://") && !text.contains("https://"),
            "{path}"
        );
        let head = request(address, "HEAD", path, "").await;
        assert_eq!((head.status, head.text.as_str()), (200, ""));
        let post = request(address, "POST", path, "Content-Length: 0\r\n").await;
        assert_eq!(post.status, 405, "{path}");
        let foreign = request(address, "GET", path, "Origin: http://evil.example\r\n").await;
        assert_eq!(foreign.status, 403, "{path}");
        let rebound = send(
            address,
            format!("GET {path} HTTP/1.1\r\nHost: evil.example\r\n\r\n"),
        )
        .await;
        assert_eq!(rebound.status, 403, "{path}");
    }
    server.stop().await;
}

/// The UI checks render this file, so its shape must match a real report.
#[cfg(unix)]
fn assert_same_keys(path: &str, fixture: &Value, actual: &Value) {
    let (Some(fixture), Some(actual)) = (fixture.as_object(), actual.as_object()) else {
        return;
    };
    let keys = |map: &serde_json::Map<String, Value>| {
        map.keys()
            .cloned()
            .collect::<std::collections::BTreeSet<_>>()
    };
    assert_eq!(keys(fixture), keys(actual), "{path}");
    for (key, value) in fixture {
        assert_same_keys(&format!("{path}.{key}"), value, &actual[key]);
    }
}

#[cfg(unix)]
struct Mount {
    _lock: fs::File,
    discovery: LocalDiagnosticsDiscovery,
    listener: tokio::net::UnixListener,
}

#[cfg(unix)]
fn mount(root: &Path, name: &str, point: &str, status: MountRecordStatus) -> Mount {
    mount_with_uuid(root, name, point, status, UUID)
}

#[cfg(unix)]
fn mount_with_uuid(
    root: &Path,
    name: &str,
    point: &str,
    status: MountRecordStatus,
    uuid: &str,
) -> Mount {
    let lock = record(root, name, point, status);
    let mounts = root.join("mounts");
    let mut discovery = sample_discovery(5);
    discovery.volume = name.into();
    discovery.volume_uuid = uuid.into();
    discovery.mount_point = point.into();
    discovery.pid = std::process::id();
    let cache = root.join("meta").join(name).join("cache").join(uuid);
    fs::create_dir_all(&cache).unwrap();
    discovery.cache_path = cache.to_str().unwrap().into();
    discovery.auth_token = "ipc-secret".into();
    discovery.endpoint = crate::diagnostics::test_endpoint(&mounts, point, std::process::id());
    let path = mount_record_path_in_mounts_dir(&mounts, point, "json");
    let mut raw: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    raw["cache_path"] = discovery.cache_path.clone().into();
    raw["diagnostics"] = serde_json::to_value(&discovery).unwrap();
    fs::write(path, raw.to_string()).unwrap();
    let LocalDiagnosticsEndpoint::UnixSocket { path } = &discovery.endpoint;
    let listener = tokio::net::UnixListener::bind(path).unwrap();
    Mount {
        _lock: lock,
        discovery,
        listener,
    }
}

#[cfg(unix)]
fn health() -> Value {
    let mut h = DiagnosticsHealthSnapshot {
        generated_unix_ms: now(),
        ..Default::default()
    };
    h.sync_safety.state = VfsSyncSafetyState::Safe;
    h.sync_safety.generation = Some(7);
    h.write_path.snapshot.publisher_pid = std::process::id();
    h.write_path.snapshot.local_cache = Some(studiofs_vfs::VfsLocalCacheBytes {
        used_bytes: 100,
        dirty_bytes: 30,
        evictable_bytes: 60,
    });
    let pg = &mut h.synchronization.state.pg_sync;
    pg.backend = Some(studiofs_meta::schema::MetadataBackend::Postgres);
    pg.lifecycle = studiofs_meta::PgSyncLifecycle::Live;
    pg.source_connected = true;
    pg.local_applied_version = Some(9);
    pg.remote_head_version = Some(9);
    let mut value = serde_json::to_value(h).unwrap();
    value["schema_version"] = 2.into();
    value
}

/// Answers authenticated requests and returns how many connections arrived.
#[cfg(unix)]
async fn serve(mount: &Mount, legacy: bool, mut sample: Value, done: impl Future) -> usize {
    let mut connections = 0;
    tokio::pin!(done);
    loop {
        let stream = tokio::select! {
            _ = &mut done => return connections,
            accepted = mount.listener.accept() => accepted.unwrap().0,
        };
        connections += 1;
        let mut stream = BufReader::new(stream);
        let mut line = String::new();
        while stream.read_line(&mut line).await.unwrap() != 0 {
            let request: Value = serde_json::from_str(&line).unwrap();
            line.clear();
            assert_eq!(request["auth_token"], "ipc-secret");
            sample["generated_unix_ms"] = (now() - sample["age"].as_u64().unwrap_or(0)).into();
            let reply = match request["type"].as_str().unwrap() {
                "session_info" => json!({"type": "session_info", "session": mount.discovery}),
                "health" => json!({"type": "health", "health": sample}),
                // v5 producers before the bounded summary close on this tag.
                "runtime_summary" if legacy => break,
                "runtime_summary" => json!({
                    "type": "runtime_summary",
                    "snapshot": sample,
                    "events": [{
                        "sequence": 3, "generated_unix_ms": now(),
                        "subsystem": "zeroio", "kind": "publish_failed",
                    }],
                }),
                other => panic!("unexpected request {other}"),
            };
            stream
                .get_mut()
                .write_all(format!("{reply}\n").as_bytes())
                .await
                .unwrap();
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn dashboard_reports_live_mount_without_secrets_and_coalesces_polls() {
    let root = tempfile::tempdir().unwrap();
    known_volume(root.path(), "demo");
    known_volume(root.path(), "idle");
    let mount = mount(root.path(), "demo", "live", MountRecordStatus::Live);
    let mut sample = health();
    sample["upload"]["pending_uploads"] = 2.into();
    sample["upload"]["pending_upload_bytes"] = 4096.into();
    sample["upload"]["pending_upload_bytes_complete"] = false.into();
    sample["upload"]
        .as_object_mut()
        .unwrap()
        .remove("completed_uploads");
    let server = LocalStatusServer::start(root.path().into(), 0)
        .await
        .unwrap();
    let address = server.address();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let client = async {
        let get = || request(address, "GET", STATUS, "");
        let (a, b, c, d) = tokio::join!(get(), get(), get(), get());
        tx.send(()).unwrap();
        for other in [b, c, d] {
            assert_eq!(other.body, a.body);
        }
        a.body
    };
    let (connections, body) = tokio::join!(serve(&mount, false, sample, rx), client);
    assert_eq!(connections, 1, "concurrent polls share one IPC sample");
    server.stop().await;

    let v = volume(&body, "demo");
    assert_eq!(v["state"], "unknown");
    assert_eq!(v["reason"], "sample_not_fresh");
    assert_eq!(v["sync"]["validity"], "conflict");
    assert_eq!(v["uuid"], UUID);
    assert_eq!(v["mount"]["mount_point"], "live");
    assert_eq!(v["mount"]["read_only"], false);
    assert_eq!(v["sync"]["schema_version"], 1);
    assert_eq!(v["sync"]["outbound"], "pending");
    assert_eq!(v["transfer"]["pending_uploads"], 2);
    assert_eq!(v["transfer"]["pending_upload_bytes"], 4096);
    assert_eq!(v["transfer"]["pending_upload_bytes_complete"], false);
    assert!(
        v["transfer"]["completed_uploads"].is_null(),
        "missing is not zero"
    );
    assert_eq!(v["metadata"]["remote_head_version"], 9);
    assert!(v["cache"]["disk_total_bytes"].as_u64().unwrap() > 0);
    assert!(!body.to_string().contains(root.path().to_str().unwrap()));
    assert_eq!(v["recent_events"][0]["kind"], "publish_failed");
    assert_eq!(volume(&body, "idle")["state"], "disconnected");
    let text = body.to_string();
    for private in [
        "ipc-secret",
        "auth_token",
        "cache_path",
        ".sock",
        "session-123",
    ] {
        assert!(!text.contains(private), "{private}");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn dashboard_degraded_evidence_and_older_hosts() {
    for (case, state) in [
        ("healthy", "mounted"),
        ("record", "degraded"),
        ("record_conflict", "degraded"),
        ("offline", "degraded"),
        ("incomplete", "unknown"),
        ("offline_conflict", "degraded"),
        ("degraded_conflict", "degraded"),
        ("fatal_conflict", "degraded"),
        ("no_safety", "mounted"),
        ("foreign_pid", "unknown"),
        ("stale", "unknown"),
    ] {
        let root = tempfile::tempdir().unwrap();
        let recorded = if matches!(case, "record" | "record_conflict") {
            MountRecordStatus::Degraded
        } else {
            MountRecordStatus::Live
        };
        let mount = mount(root.path(), "demo", "live", recorded);
        let mut sample = health();
        if case.ends_with("_conflict") || case == "incomplete" {
            sample["upload"]["pending_upload_bytes_complete"] = false.into();
        }
        let pg = &mut sample["synchronization"]["state"]["pg_sync"];
        match case {
            "offline" => {
                pg["source_connected"] = false.into();
                pg["last_sync_error"] = "remote_unavailable".into();
            }
            "offline_conflict" => pg["source_connected"] = false.into(),
            "degraded_conflict" => pg["lifecycle"] = "degraded".into(),
            "fatal_conflict" => pg["lifecycle"] = "fatal".into(),
            "no_safety" => {
                sample.as_object_mut().unwrap().remove("sync_safety");
            }
            // The fixture host answers with this sample age.
            "stale" => {
                pg["lifecycle"] = "fatal".into();
                sample["age"] = 5_000.into();
            }
            "foreign_pid" => {
                sample["write_path"]["publisher_pid"] = (std::process::id() + 1).into();
            }
            _ => {}
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        let client = async {
            let body = status(root.path()).await;
            tx.send(()).unwrap();
            body
        };
        let (_, body) = tokio::join!(serve(&mount, true, sample, rx), client);
        let v = volume(&body, "demo");
        assert_eq!(v["state"], state, "{case}: {v}");
        assert!(
            v["recent_events"].is_null(),
            "older host has no event summary"
        );
        match case {
            "offline" => assert_eq!(v["metadata"]["last_error"], "remote_unavailable"),
            "incomplete" => {
                assert_eq!(v["reason"], "sample_not_fresh");
                assert_eq!(v["sync"]["validity"], "conflict");
            }
            "healthy" => {
                assert_eq!(v["sync"]["outbound"], "synchronized");
                // This host omits the coverage marker, which is not false.
                assert!(v["transfer"]["pending_upload_bytes_complete"].is_null());
                let fixture: Value =
                    serde_json::from_str(include_str!("web/report.fixture.json")).unwrap();
                assert_same_keys("report", &fixture, &body);
                assert_same_keys("volume", &fixture["volumes"][0], v);
            }
            "no_safety" => assert_eq!(v["sync"]["outbound"], "unknown"),
            "stale" => {
                assert_eq!(v["reason"], "sample_not_fresh");
                assert_eq!(v["sync"]["validity"], "stale");
                assert_eq!(v["sync"]["outbound"], "unknown");
            }
            "foreign_pid" => assert_eq!(v["reason"], "diagnostics_unavailable"),
            _ => {}
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn dashboard_reports_live_metrics_for_both_shared_backends() {
    for backend in ["postgres", "redis_compatible"] {
        let root = tempfile::tempdir().unwrap();
        let mount = mount(root.path(), "demo", "live", MountRecordStatus::Live);
        let mut sample = health();
        let pg = &mut sample["synchronization"]["state"]["pg_sync"];
        pg["backend"] = backend.into();
        pg["remote_head_version"] = 12.into();
        pg["last_successful_sync_unix_ms"] = 1_797_999_999_000_u64.into();
        sample["ingress"]["prefetch_queue_depth"] = 5.into();
        sample["write_path"]["fetch"]["s3_get_calls"] = 4.into();
        sample["write_path"]["fetch"]["s3_get_total_ms"] = 50.5.into();
        let mut older = sample.clone();
        // A mount without these readings, or one that could not read its index.
        older["write_path"]
            .as_object_mut()
            .unwrap()
            .remove("local_cache");
        older["write_path"]["fetch"]
            .as_object_mut()
            .unwrap()
            .remove("s3_get_calls");
        for (sample, known) in [(sample, true), (older, false)] {
            let (tx, rx) = tokio::sync::oneshot::channel();
            let client = async {
                let body = status(root.path()).await;
                tx.send(()).unwrap();
                body
            };
            let (_, body) = tokio::join!(serve(&mount, false, sample, rx), client);
            let v = volume(&body, "demo");
            assert_eq!(v["sync"]["backend"], backend);
            assert_eq!(v["sync"]["inbound"], "catching_up");
            assert_eq!(v["metadata"]["local_applied_version"], 9);
            assert_eq!(v["metadata"]["remote_head_version"], 12);
            assert_eq!(
                v["metadata"]["last_successful_sync_unix_ms"],
                1_797_999_999_000_u64
            );
            assert_eq!(v["transfer"]["queued_prefetches"], 5);
            assert_eq!(v["transfer"]["download_attempt_ms"], 50.5);
            let read = |group: &str, key: &str| v[group][key].as_u64();
            let expected = |value| known.then_some(value);
            assert_eq!(read("cache", "used_bytes"), expected(100));
            assert_eq!(read("cache", "stored_dirty_bytes"), expected(30));
            assert_eq!(read("cache", "evictable_bytes"), expected(60));
            assert_eq!(read("cache", "pinned_bytes"), expected(40));
            assert_eq!(read("transfer", "download_attempts"), expected(4));
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn dashboard_hung_mount_is_bounded_and_does_not_hide_others() {
    let root = tempfile::tempdir().unwrap();
    known_volume(root.path(), "idle");
    // Listener exists but nobody accepts or replies.
    let _hung = mount(root.path(), "hung", "live", MountRecordStatus::Live);
    let started = std::time::Instant::now();
    let body = status(root.path()).await;
    assert!(started.elapsed() < Duration::from_secs(4));
    assert_eq!(volume(&body, "hung")["state"], "unknown");
    assert_eq!(volume(&body, "idle")["state"], "disconnected");
}

#[tokio::test]
#[cfg(unix)]
async fn tier_presentation_local_ipc() {
    let root = tempfile::tempdir().unwrap();
    known_volume(root.path(), "idle");
    let owner = mount(root.path(), "demo", "live", MountRecordStatus::Live);
    let mut sample = health();
    let t = now();
    sample["tier"] = json!({"desired":"cold","observed":"mixed","sampled_unix_ms":t,"valid_until_unix_ms":t+60000,
        "target_bytes":100,"hot_bytes":120,"pending_bytes":0,"unknown_bytes":null,"reason":"budget","private":"must-never-leak"});
    let (tx, rx) = tokio::sync::oneshot::channel();
    let (_, body) = tokio::join!(serve(&owner, false, sample, rx), async {
        let b = status(root.path()).await;
        tx.send(()).unwrap();
        b
    });
    let v = volume(&body, "demo");
    assert_eq!(v["tier"]["observed"], "mixed", "{v}");
    assert_eq!(v["tier"]["pending_bytes"], 0);
    assert_eq!(v["tier"]["hot_bytes"], 120);
    assert!(v["tier"]["unknown_bytes"].is_null());
    assert!(volume(&body, "idle")["tier"].is_null());
    assert!(!body.to_string().contains("must-never-leak"));
}

#[cfg(unix)]
#[tokio::test]
async fn aggregate_discovery_work() {
    use crate::diagnostics::collector::{DISCOVERY_WORK, LocalEvidenceReader};
    let root = tempfile::tempdir().unwrap();
    let a = mount(root.path(), "alpha", "one", MountRecordStatus::Live);
    let b = mount_with_uuid(
        root.path(),
        "beta",
        "two",
        MountRecordStatus::Live,
        "6f0c0f0e-5c0e-4a53-9d53-2f6d3c0f9a12",
    );
    let (stop_a, done_a) = tokio::sync::oneshot::channel();
    let (stop_b, done_b) = tokio::sync::oneshot::channel();
    let poll = async {
        let mut left = LocalEvidenceReader::new(root.path(), "alpha", "", None);
        let mut right = LocalEvidenceReader::new(root.path(), "beta", "", None);
        let pid = std::process::id();
        DISCOVERY_WORK.set((0, 0));
        let mut work = Vec::new();
        for _ in 0..2 {
            let cycle = crate::diagnostics::collector::DiscoveryCycle::default();
            let (a, b) = tokio::join!(
                left.tray_health(pid, &cycle),
                right.tray_health(pid, &cycle)
            );
            assert!(a.is_some() && b.is_some());
            work.push(DISCOVERY_WORK.take());
        }
        let report = status::Collector::new(root.path().into())
            .collect()
            .await
            .unwrap();
        let body = serde_json::to_value(report).unwrap();
        for name in ["alpha", "beta"] {
            assert_eq!(volume(&body, name)["sync"]["backend"], "postgres");
        }
        work.push(DISCOVERY_WORK.take());
        stop_a.send(()).unwrap();
        stop_b.send(()).unwrap();
        work
    };
    let (a, b, work) = tokio::join!(
        serve(&a, false, health(), done_a),
        serve(&b, false, health(), done_b),
        poll
    );
    assert_eq!((a, b), (3, 3));
    // Independent scans cost (6,12), (4,8), (4,8) respectively.
    assert_eq!(work, [(5, 10), (3, 6), (3, 6)]);
}
