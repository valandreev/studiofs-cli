use super::*;
use crate::diagnostics::{LocalDiagnosticsEndpoint, sample_discovery, test_endpoint};
use serde_json::{Value, json};
use std::fs;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixListener;

// One owner record and a scripted server. No filesystem mount or services.
struct Mount {
    root: tempfile::TempDir,
    point: PathBuf,
    listener: UnixListener,
    session: Value,
    lock: fs::File,
}

impl Mount {
    fn new() -> Self {
        Self::with_point(None)
    }

    fn with_point(point: Option<PathBuf>) -> Self {
        let root = studiofs_test_support::workspace_target_tempdir("path-sync-");
        let dir = root.path().join("mounts");
        fs::create_dir(&dir).unwrap();
        let mut discovery = sample_discovery(5);
        discovery.pid = std::process::id();
        let point = point.unwrap_or_else(|| root.path().join("shot"));
        discovery.mount_point = point.to_str().unwrap().into();
        discovery.endpoint = test_endpoint(&dir, &discovery.mount_point, discovery.pid);
        let LocalDiagnosticsEndpoint::UnixSocket { path } = &discovery.endpoint;
        fs::create_dir_all(Path::new(path).parent().unwrap()).unwrap();
        let listener = UnixListener::bind(path).unwrap();
        let record_path =
            |ext| utils::mount_record_path_in_mounts_dir(&dir, &discovery.mount_point, ext);
        let lock = fs::File::create(record_path("lock")).unwrap();
        lock.lock().unwrap();
        let mut session = json!(discovery);
        session["protocol_version"] = 6.into();
        let record = json!({"pid": discovery.pid, "volume":"demo", "status":"degraded",
            "mount_point":point, "diagnostics":discovery});
        fs::write(record_path("json"), serde_json::to_vec(&record).unwrap()).unwrap();
        Self {
            root,
            point,
            listener,
            session,
            lock,
        }
    }

    async fn serve(&self, replies: Vec<Value>) {
        for reply in replies {
            let (stream, _) = self.listener.accept().await.unwrap();
            let mut stream = BufReader::new(stream);
            let mut line = String::new();
            stream.read_line(&mut line).await.unwrap();
            let offer: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(offer["max_protocol_version"], 7);
            let hello = json!({"type":"session_info","session":self.session});
            stream
                .write_all(format!("{hello}\n").as_bytes())
                .await
                .unwrap();
            line.clear();
            stream.read_line(&mut line).await.unwrap();
            if self.session["protocol_version"] == 5 {
                assert!(line.is_empty());
                continue;
            }
            let mut request: Value = serde_json::from_str(&line).unwrap();
            request.as_object_mut().unwrap().remove("auth_token");
            assert_eq!(request["type"], reply["request"]["type"]);
            for (key, value) in reply["request"].as_object().unwrap() {
                assert_eq!(request[key], *value, "{key}");
            }
            if let Some(max_ms) = reply["max_step_ms"].as_u64() {
                assert!(
                    request["step_timeout"]
                        .as_u64()
                        .is_some_and(|ms| ms > 0 && ms <= max_ms),
                    "capture should leave time for the progress response"
                );
            }
            if reply["disconnect"] == true {
                continue;
            }
            if reply["unmount"] == true {
                self.lock.unlock().unwrap();
            }
            if reply["silent"] == true {
                assert!(stream.fill_buf().await.unwrap().is_empty());
                continue;
            }
            stream
                .write_all(format!("{}\n", reply["response"]).as_bytes())
                .await
                .unwrap();
        }
    }
}

impl Drop for Mount {
    fn drop(&mut self) {
        let _ = fs::remove_file(self.listener.local_addr().unwrap().as_pathname().unwrap());
    }
}

impl Mount {
    async fn invoke(&self, query: Query<'_>, replies: Vec<Value>) -> (i32, String, String) {
        let (mut out, mut err) = (vec![], vec![]);
        let run = query.run(self.root.path(), &mut out, &mut err);
        let (code, ()) = tokio::time::timeout(Duration::from_secs(4), async {
            tokio::join!(run, self.serve(replies))
        })
        .await
        .expect("command must finish the scripted exchange");
        (
            code.unwrap(),
            String::from_utf8(out).unwrap(),
            String::from_utf8(err).unwrap(),
        )
    }

    fn wait(&self) -> WaitArgs {
        WaitArgs {
            path: self.point.join("film"),
            timeout: Some(Duration::from_secs(2)),
            json: true,
            node_budget: Some(75),
        }
    }
}

fn status(path: &Path, recursive: bool, all: bool, json: bool) -> Query<'_> {
    Query::Status {
        volume: (!path.is_absolute()).then_some("demo"),
        path,
        recursive,
        all,
        json,
    }
}

fn entry(kind: &str, state: &str, detail: Option<&str>, pending: u64) -> Value {
    let size = if kind == "RegularFile" { 8 } else { 0 };
    json!({"parent":null,"name":[],"ino":1,"kind":kind,"status":{"state":state,"detail":detail},
        "bytes":{"logical_bytes":size,"cached_bytes":size*2,"pending_bytes":pending,"cached_bytes_granularity":"object"}})
}

fn page(entries: Vec<Value>, aggregate: &Value, offset: usize, next: Option<&str>) -> Value {
    json!({"type":"path_status","offset":offset,"entries":entries,"aggregate":aggregate,"next_cursor":next})
}

#[tokio::test]
async fn file_directory_and_unknown_golden() {
    let m = Mount::new();
    for (kind, state, detail, pending, expected) in [
        (
            "RegularFile",
            "local",
            Some("uploading"),
            8,
            "film  local (uploading)  logical 8  pending 8  cached 16 (object)\n",
        ),
        (
            "Directory",
            "synced",
            None,
            0,
            "film  synced  logical 0  pending 0  cached 0 (object)\n",
        ),
        (
            "RegularFile",
            "unknown",
            Some("status_unavailable"),
            0,
            "film  unknown (status_unavailable)  logical 8  pending unknown  cached 16 (object)\n",
        ),
    ] {
        let e = entry(kind, state, detail, pending);
        let aggregate = json!({"visible_entries":1,"unique_inodes":1,"skipped":0,"state":state,"bytes":e["bytes"],
            "local":usize::from(state=="local"),"synced":usize::from(state=="synced"),"error":0,"unknown":usize::from(state=="unknown"),"truncated":false});
        let reply = json!({"request":{"type":"path_status","path":"film","recursive":false},"response":page(vec![e.clone()],&aggregate,0,None)});
        let (code, text, _) = m
            .invoke(
                status(Path::new("film"), false, false, false),
                vec![reply.clone()],
            )
            .await;
        assert_eq!(code, 0);
        assert_eq!(text, expected);
        let (code, text, _) = m
            .invoke(
                status(&m.point.join("film"), false, false, true),
                vec![reply],
            )
            .await;
        assert_eq!(code, 0);
        assert_eq!(
            serde_json::from_str::<Value>(&text).unwrap(),
            json!({
                "schema_version":1,"path":"film","state":state,"detail":detail,"truncated":false,"skipped":0,
                "logical_bytes":e["bytes"]["logical_bytes"],"cached_bytes":e["bytes"]["cached_bytes"],
                "pending_bytes":(state!="unknown").then_some(pending),"cached_bytes_granularity":"object"
            })
        );
    }
}

#[tokio::test]
async fn stalled_path_status_never_reports_a_partial_success() {
    let m = Mount::new();
    let root = entry("Directory", "synced", None, 0);
    let aggregate = json!({"visible_entries":2,"unique_inodes":2,"skipped":0,"state":"synced",
        "bytes":root["bytes"],"local":0,"synced":2,"error":0,"unknown":0,"truncated":false});
    for (recursive, replies) in [
        (
            false,
            vec![json!({"request":{"type":"path_status","recursive":false},"silent":true})],
        ),
        (
            true,
            vec![
                json!({"request":{"type":"path_status","recursive":true},"response":page(vec![root],&aggregate,0,Some("more"))}),
                json!({"request":{"type":"path_status","cursor":"more"},"silent":true}),
            ],
        ),
    ] {
        let (code, out, _) = m
            .invoke(status(&m.point, recursive, false, true), replies)
            .await;
        assert_eq!(code, 1);
        assert_eq!(
            serde_json::from_str::<Value>(&out).unwrap(),
            json!({
                "schema_version":1,"error":"status_unavailable","state":"unknown",
                "logical_bytes":null,"pending_bytes":null,"cached_bytes":null,
                "cached_bytes_granularity":"object","skipped":null,"truncated":null
            })
        );
    }
}

#[tokio::test]
async fn recursive_pages_preserve_parents_and_bound_the_listing() {
    let m = Mount::new();
    let root = entry("Directory", "synced", None, 0);
    let mut folder = root.clone();
    folder["parent"] = 0.into();
    folder["name"] = json!(b"sub");
    let mut files = vec![];
    for n in 0..21 {
        let mut file = entry("RegularFile", "local", Some("uploading"), 8);
        file["parent"] = 1.into();
        file["name"] = json!(format!("f{n}").into_bytes());
        files.push(file);
    }
    let aggregate = json!({"visible_entries":23,"unique_inodes":23,"skipped":0,"state":"local",
        "bytes":{"logical_bytes":168,"pending_bytes":168,"cached_bytes":336,"cached_bytes_granularity":"object"},
        "local":21,"synced":2,"error":0,"unknown":0,"truncated":false});
    let replies = vec![
        json!({"request":{"type":"path_status","path":".","recursive":true},"response":page(vec![root,folder],&aggregate,0,Some("more"))}),
        json!({"request":{"type":"path_status","cursor":"more","path":null,"recursive":false},"response":page(files,&aggregate,2,None)}),
    ];
    let (code, human, _) = m
        .invoke(status(&m.point, true, false, false), replies.clone())
        .await;
    assert_eq!(code, 0);
    assert!(human.starts_with(".  local  logical 168  pending 168  cached 336 (object)\nentries 23  unique inodes 23  local 21  synced 2  error 0  unknown 0  skipped 0  truncated false\n"));
    assert_eq!(human.matches("sub/f").count(), 20);
    assert!(human.ends_with("1 more non-synced entry (use --all)\n"));
    for all in [false, true] {
        let (code, out, _) = m
            .invoke(status(&m.point, true, all, true), replies.clone())
            .await;
        assert_eq!(code, 0);
        let value: Value = serde_json::from_str(&out).unwrap();
        assert_eq!(
            value["counts"],
            json!({"local":21,"synced":2,"error":0,"unknown":0})
        );
        assert_eq!(value["omitted"], if all { 0 } else { 1 });
        assert_eq!(
            value["entries"].as_array().unwrap().len(),
            if all { 23 } else { 20 }
        );
        assert_eq!(value["entries"][if all { 2 } else { 0 }]["path"], "sub/f0");
        assert_eq!(value["cached_bytes"], 336);
    }
}

#[tokio::test]
async fn recursive_truncation_and_skipped_golden() {
    let m = Mount::new();
    let root = entry("Directory", "local", Some("local-only"), 0);
    let aggregate = json!({"visible_entries":1,"unique_inodes":1,"skipped":1,"state":"unknown","bytes":root["bytes"],
        "local":0,"synced":0,"error":0,"unknown":0,"truncated":true});
    let reply = json!({"request":{"type":"path_status","path":"film","recursive":true},"response":page(vec![root],&aggregate,0,None)});
    let (code, out, _) = m
        .invoke(
            status(Path::new("film"), true, false, false),
            vec![reply.clone()],
        )
        .await;
    assert_eq!(code, 0);
    assert_eq!(
        out,
        "film  unknown  logical 0  pending unknown  cached 0 (object)\nentries 1  unique inodes 1  local 0  synced 0  error 0  unknown 0  skipped 1  truncated true\nfilm  local (local-only)  logical 0  pending 0  cached 0 (object)\n"
    );
    let (_, out, _) = m
        .invoke(status(Path::new("film"), true, false, true), vec![reply])
        .await;
    let value: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(value["truncated"], true);
    assert_eq!(value["skipped"], 1);
    assert_eq!(value["state"], "unknown");
    assert_eq!(value["pending_bytes"], Value::Null);
    assert_eq!(value["entries"][0]["detail"], "local-only");
}

fn first() -> Value {
    json!({"type":"wait_synced","path":"film","node_budget":75,"token":null})
}
fn next() -> Value {
    json!({"type":"wait_synced","token":"snapshot","node_budget":null,"path":null})
}
fn step(outcome: &str) -> Value {
    let (n, bytes, reasons) = match outcome {
        "synced" => (0, Some(0), vec![]),
        "error" => (1, Some(8), vec!["sync_failed"]),
        "truncated" => (0, None, vec![]),
        _ => (1, None, vec!["uploading", "status_unavailable"]),
    };
    json!({"type":"wait_synced","token":"snapshot","outcome":outcome,"remaining_inodes":n,
        "remaining_bytes":bytes,"metadata_gap":0,"skipped":2,"unflushed_handles":1,"reasons":reasons})
}

#[tokio::test]
async fn wait_resumes_once_captured_and_keeps_stdout_clean() {
    let m = Mount::new();
    let (code, out, err) = m
        .invoke(
            Query::Wait(&m.wait()),
            vec![
                json!({"request":first(),"response":step("progress")}),
                json!({"request":next(),"response":step("progress")}),
                json!({"request":next(),"response":step("synced")}),
            ],
        )
        .await;
    assert_eq!(code, 0);
    assert_eq!(
        serde_json::from_str::<Value>(&out).unwrap(),
        json!({
            "schema_version":1,"result":"synced","remaining_inodes":0,"remaining_bytes":0,"metadata_gap":0,
            "skipped":2,"unflushed_handles":1,"reasons":[]
        })
    );
    assert_eq!(err.matches("warning").count(), 1);
    assert!(err.contains("unflushed") && err.contains("1 file,") && err.contains("unknown bytes"));
    assert!(err.contains("uploading") && err.contains("status_unavailable"));
}

#[tokio::test]
async fn terminal_outcomes_and_expired_token() {
    let m = Mount::new();
    for (reply, exit, result) in [
        (step("error"), 4, "error"),
        (step("truncated"), 5, "truncated"),
        (
            json!({"type":"error","code":"unknown_or_expired_token","message":"expired"}),
            1,
            "error",
        ),
        (
            json!({"type":"error","code":"mount_gone","message":"gone"}),
            3,
            "not_mounted",
        ),
    ] {
        let (code, out, _) = m
            .invoke(
                Query::Wait(&m.wait()),
                vec![json!({"request":first(),"response":reply})],
            )
            .await;
        assert_eq!(code, exit);
        assert_eq!(
            serde_json::from_str::<Value>(&out).unwrap()["result"],
            result
        );
    }
}

#[tokio::test]
async fn silent_mount_hits_overall_deadline_without_progress() {
    let m = Mount::new();
    let mut args = m.wait();
    args.timeout = Some(Duration::from_millis(250));
    let (code, out, _) = m
        .invoke(
            Query::Wait(&args),
            vec![json!({"request":first(),"silent":true})],
        )
        .await;
    assert_eq!(code, 2);
    let value: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(value["result"], "timeout");
    assert!(value["remaining_inodes"].is_null());
}

#[tokio::test]
async fn disappearing_mount_never_succeeds() {
    for end in [
        json!({"request":next(),"disconnect":true}),
        json!({"request":next(),"unmount":true,"response":step("synced")}),
    ] {
        let m = Mount::new();
        let (code, out, _) = m
            .invoke(
                Query::Wait(&m.wait()),
                vec![json!({"request":first(),"response":step("progress")}), end],
            )
            .await;
        assert_eq!(code, 3);
        assert_eq!(
            serde_json::from_str::<Value>(&out).unwrap()["result"],
            "not_mounted"
        );
    }
}

#[tokio::test]
async fn v5_mount_rejects_both_commands_before_path_request() {
    let mut m = Mount::new();
    m.session["protocol_version"] = 5.into();
    for query in [Query::Wait(&m.wait()), status(&m.point, false, false, true)] {
        let (code, out, _) = m.invoke(query, vec![json!({})]).await;
        assert_eq!(code, 1);
        assert!(out.contains("unsupported"));
    }
}

#[tokio::test]
async fn frozen_continuation_preserves_progress_at_deadline() {
    let m = Mount::new();
    let mut args = m.wait();
    args.timeout = Some(Duration::from_millis(300));
    let (code, out, err) = m
        .invoke(
            Query::Wait(&args),
            vec![
                json!({"request":first(),"max_step_ms":250,"response":step("progress")}),
                json!({"request":next(),"silent":true}),
            ],
        )
        .await;
    assert_eq!(code, 2);
    let value: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(value["result"], "timeout");
    assert_eq!(value["remaining_inodes"], 1);
    assert_eq!(value["metadata_gap"], 0);
    assert_eq!(
        value["reasons"],
        json!(["uploading", "status_unavailable", "timeout"])
    );
    assert!(err.contains("unflushed"));
}

#[tokio::test]
async fn long_active_wait_resumes_without_a_fixed_lifetime_warning() {
    let m = Mount::new();
    let mut args = m.wait();
    args.timeout = Some(Duration::from_secs(600));
    let (code, out, err) = m
        .invoke(
            Query::Wait(&args),
            vec![
                json!({"request":first(),"response":step("progress")}),
                json!({"request":next(),"response":step("synced")}),
            ],
        )
        .await;
    assert_eq!(code, 0);
    assert_eq!(
        serde_json::from_str::<Value>(&out).unwrap()["result"],
        "synced"
    );
    assert!(err.contains("unflushed"));
    assert!(!err.contains("expires"));
}

#[tokio::test]
async fn idle_snapshot_expiry_is_terminal_even_with_longer_timeout() {
    let m = Mount::new();
    let mut args = m.wait();
    args.timeout = Some(Duration::from_secs(600));
    let replies = vec![
        json!({"request":first(),"response":step("progress")}),
        json!({"request":next(),"response":{"type":"error","code":"unknown_or_expired_token","message":"expired"}}),
    ];
    let (code, out, err) = m.invoke(Query::Wait(&args), replies.clone()).await;
    assert_eq!(code, 1);
    let value: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(value["result"], "error");
    assert_eq!(
        value["reasons"],
        json!([
            "uploading",
            "status_unavailable",
            "unknown_or_expired_token"
        ])
    );
    assert!(!err.contains("expires active"));
    args.json = false;
    let (code, out, err) = m.invoke(Query::Wait(&args), replies).await;
    assert_eq!(code, 1);
    assert!(out.is_empty());
    assert!(err.contains("expired") && !err.contains("expires active"));
}

#[tokio::test]
async fn capture_step_timeout_is_a_timeout_without_recapture() {
    let m = Mount::new();
    let (code,out,_)=m.invoke(Query::Wait(&m.wait()),vec![
        json!({"request":first(),"response":{"type":"error","code":"step_timeout","message":"capture exceeded step"}})
    ]).await;
    assert_eq!(code, 2);
    let value: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(value["result"], "timeout");
    assert_eq!(value["reasons"], json!(["step_timeout"]));
}

#[tokio::test]
async fn relative_wait_resolves_against_working_directory_and_warns_on_immediate_success() {
    let m = Mount::with_point(Some(std::env::current_dir().unwrap()));
    let mut args = m.wait();
    args.path = PathBuf::from("./film");
    args.json = false;
    args.timeout = None;
    let (code, out, err) = m
        .invoke(
            Query::Wait(&args),
            vec![json!({"request":first(),"response":step("synced")})],
        )
        .await;
    assert_eq!(code, 0);
    assert_eq!(out, "synced (skipped 2)\n");
    assert_eq!(
        err,
        "warning: 1 open handle with unflushed data excluded from the snapshot\n"
    );
}

#[tokio::test]
async fn changed_continuation_cannot_finish_as_synced() {
    let m = Mount::new();
    let mut changed = step("synced");
    changed["token"] = "different".into();
    let (code, out, _) = m
        .invoke(
            Query::Wait(&m.wait()),
            vec![
                json!({"request":first(),"response":step("progress")}),
                json!({"request":next(),"response":changed}),
            ],
        )
        .await;
    assert_eq!(code, 1);
    assert_eq!(
        serde_json::from_str::<Value>(&out).unwrap()["result"],
        "error"
    );
}

#[tokio::test]
async fn tier_presentation_cold_is_synced() {
    let m = Mount::new();
    let mut e = entry("RegularFile", "synced", None, 0);
    let now = crate::diagnostics::now_unix_millis();
    e["tier"] = json!({"desired":"cold","observed":"cold","sampled_unix_ms":now,"valid_until_unix_ms":now+60000,"remote_bytes":0});
    let aggregate = json!({"visible_entries":1,"unique_inodes":1,"skipped":0,"state":"synced","bytes":e["bytes"],"local":0,"synced":1,"error":0,"unknown":0,"truncated":false});
    let reply = json!({"request":{"type":"path_status","path":"film","recursive":false},"response":page(vec![e],&aggregate,0,None)});
    for json in [true, false] {
        let (code, text, _) = m
            .invoke(
                status(Path::new("film"), false, false, json),
                vec![reply.clone()],
            )
            .await;
        assert_eq!(code, 0);
        if json {
            let v: Value = serde_json::from_str(&text).unwrap();
            assert_eq!(v["state"], "synced");
            assert_eq!(v["tier"]["observed"], "cold");
            assert_eq!(v["tier"]["remote_bytes"], 0);
        } else {
            assert!(
                text.contains("synced") && text.contains("desired cold, observed cold"),
                "{text}"
            );
        }
    }
}
