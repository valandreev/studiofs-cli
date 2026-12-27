//! Read-only process startup and exit codes with an isolated client root.
use std::process::{Command, Output};
use std::time::Duration;

fn run(args: &[&str]) -> Output {
    let root = studiofs_test_support::workspace_target_tempdir("find-cli-");
    let output = studiofs_test_support::output_within(
        Command::new(env!("CARGO_BIN_EXE_studiofs"))
            .arg("find")
            .args(args)
            .env("STUDIOFS_CLIENT_ROOT", root.path()),
        Duration::from_secs(10),
    );
    assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
    output
}

#[test]
fn find_help_describes_targets_formats_and_completion() {
    let help = run(&["--help"]);
    assert!(help.status.success());
    let help = String::from_utf8(help.stdout).unwrap();
    for topic in [
        "<volume>",
        "./",
        "--name",
        "--iname",
        "--path",
        "--regex",
        "--type",
        "--sync-state",
        "local|synced|error|unknown",
        "detail",
        "--min-size",
        "--max-size",
        "--newer-than",
        "--older-than",
        "--mindepth",
        "--maxdepth",
        "--node-budget",
        "--relative",
        "--print0",
        "--jsonl",
        "stats",
        "truncated",
        "busy",
    ] {
        assert!(help.contains(topic), "missing {topic}");
    }
}

#[test]
fn invalid_find_arguments_are_private_and_never_exit_two() {
    for args in [
        &[][..],
        &["shots", "--bad-marker-secret"],
        &["shots", "--json", "--print0"],
        &["shots", "--jsonl", "--json"],
        &["shots", "--type", "x"],
        &["shots", "--mindepth", "-1"],
        &["shots", "--node-budget", "nan"],
        &["shots", "--mindepth", "3", "--maxdepth", "1"],
        &["shots", "--max-size", "-1"],
        &["shots", "--min-size", "3KiB", "--max-size", "2K"],
        &["shots", "--older-than", "1s", "--newer-than", "1s"],
        &["shots", "--newer-than", "2020-01-01T00:00:00+24:00"],
        &["shots", "--regex", "(marker-secret"],
        &["shots", "--iname", "["],
        &["shots", "--path", "a\\"],
        &["shots", "--sync-state", "pending"],
        &["shots", "--sync-state", "Synced"],
        &["shots", "--sync-state", "local,error"],
        &["shots", "--cached"],
        &["shots", "--remote-only"],
        &["shots", "/escape"],
        &["shots", "a/../b"],
        &["./shots", "a"],
        &[".."],
        &["/shots/../x"],
        &["shots", &"x".repeat(256)],
    ] {
        let output = run(args);
        assert_eq!(output.status.code(), Some(1), "{args:?}");
        assert!(output.stdout.is_empty());
        assert!(
            !String::from_utf8(output.stderr)
                .unwrap()
                .contains("marker-secret")
        );
    }
}

#[test]
fn missing_find_mount_never_creates_state_or_claims_success() {
    for args in [
        &["shots"][..],
        &["./shots", "--json"],
        &["shots", "seq01", "--jsonl"],
        &[".", "--print0"],
    ] {
        let output = run(args);
        assert_eq!(output.status.code(), Some(3));
        assert!(output.stdout.is_empty());
        assert!(!output.stderr.is_empty());
    }
}

#[cfg(target_os = "linux")]
mod socket {
    use super::*;
    use serde_json::{Value, json};
    use std::fs::{self, File};
    use std::os::fd::AsRawFd;
    use std::os::unix::ffi::OsStrExt;
    use std::path::PathBuf;
    use std::process::Stdio;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixListener;

    // Keep the socket under target even when the checkout exceeds sun_path.
    struct Mount {
        _dir: tempfile::TempDir,
        _root: File,
        lock: File,
        root: PathBuf,
        listener: UnixListener,
        session: Value,
    }

    impl Mount {
        fn new() -> Self {
            let dir = studiofs_test_support::workspace_target_tempdir("find-owner-");
            let handle = File::open(dir.path()).unwrap();
            let pid = std::process::id();
            let root = PathBuf::from(format!("/proc/{pid}/fd/{}", handle.as_raw_fd()));
            let mounts = root.join("mounts");
            fs::create_dir(&mounts).unwrap();
            let socket = mounts.join(format!("render_seq.{pid}.sock"));
            let listener = UnixListener::bind(&socket).unwrap();
            let lock = File::create(mounts.join("render_seq.lock")).unwrap();
            lock.lock().unwrap();
            let mut session = json!({
                "protocol_version":5,"session_id":"test-session","volume":"shots","volume_uuid":"volume-id",
                "bridge":"test","mount_point":"/render/seq","pid":pid,"cache_path":"test-cache",
                "read_only":false,"started_unix_ms":1,"auth_token":"test-only",
                "endpoint":{"transport":"unix_socket","path":socket},
            });
            let record = json!({"pid":pid,"mount_point":"/render/seq","volume":"shots","status":"mounted","diagnostics":session});
            fs::write(mounts.join("render_seq.json"), record.to_string()).unwrap();
            session["protocol_version"] = json!(7);
            Self {
                _dir: dir,
                _root: handle,
                lock,
                root,
                listener,
                session,
            }
        }

        async fn invoke(
            &self,
            args: &[&std::ffi::OsStr],
            messages: &[Value],
            action: &str,
        ) -> (Value, Output) {
            let mut child = Command::new(env!("CARGO_BIN_EXE_studiofs"))
                .arg("find")
                .args(args)
                .env("STUDIOFS_CLIENT_ROOT", &self.root)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            if action == "pipe" {
                drop(child.stdout.take());
            }
            let exchange = async {
                let (stream, _) = self.listener.accept().await.unwrap();
                let mut peer = BufReader::new(stream);
                let mut line = String::new();
                peer.read_line(&mut line).await.unwrap();
                let offer: Value = serde_json::from_str(&line).unwrap();
                assert_eq!(offer["max_protocol_version"], 7);
                let hello = json!({"type":"session_info","session":self.session});
                peer.write_all(format!("{hello}\n").as_bytes())
                    .await
                    .unwrap();
                line.clear();
                peer.read_line(&mut line).await.unwrap();
                let mut request = Value::Null;
                if self.session["protocol_version"] == 7 {
                    request = serde_json::from_str(&line).unwrap();
                    assert_eq!(request["type"], "find");
                } else {
                    assert!(line.is_empty());
                }
                if action == "unmount" {
                    self.lock.unlock().unwrap();
                }
                for message in messages {
                    peer.write_all(format!("{message}\n").as_bytes())
                        .await
                        .unwrap();
                }
                if action == "interrupt" {
                    assert!(
                        Command::new("kill")
                            .args(["-INT", &child.id().to_string()])
                            .status()
                            .unwrap()
                            .success()
                    );
                }
                // For malformed batches, keep the peer open without FindDone.
                // The client must reject the batch and close the stream first.
                if matches!(action, "interrupt" | "pipe" | "reject") {
                    assert!(peer.fill_buf().await.unwrap().is_empty());
                }
                drop(peer);
                while child.try_wait().unwrap().is_none() {
                    tokio::task::yield_now().await;
                }
                request
            };
            let Ok(request) = tokio::time::timeout(Duration::from_secs(5), exchange).await else {
                let _ = child.kill();
                let _ = child.wait();
                panic!("find did not complete its exchange");
            };
            (request, child.wait_with_output().unwrap())
        }

        async fn run(&self, args: &[&str], messages: &[Value], action: &str) -> (Value, Output) {
            self.invoke(
                &args.iter().map(std::ffi::OsStr::new).collect::<Vec<_>>(),
                messages,
                action,
            )
            .await
        }
    }

    fn batch() -> Value {
        json!({"type":"find_batch","entries":[{"rel_path":[46],"inode":1,"type":"d","size":0,"mtime_ns":0},
            {"rel_path":[255,10,34,92],"inode":2,"type":"f","size":17,"mtime_ns":-1}]})
    }

    fn done(partial: bool) -> Value {
        json!({"type":"find_done","visited":3,"matched":2,"truncated":partial})
    }

    #[tokio::test]
    async fn sync_state_repeats_and_only_annotates_structured_entries() {
        for state in ["local", "synced", "error", "unknown"] {
            assert_eq!(
                run(&["shots", "--sync-state", state]).status.code(),
                Some(3)
            );
        }
        let m = Mount::new();
        let mut annotated = batch();
        annotated["entries"][0]["sync_state"] = json!("synced");
        annotated["entries"][1]["sync_state"] = json!("error");
        annotated["entries"][1]["detail"] = json!("sync_failed");
        for format in ["--json", "--jsonl", "--print0"] {
            let (request, out) = m
                .run(
                    &[
                        "shots",
                        "--relative",
                        "--sync-state",
                        "error",
                        "--sync-state",
                        "synced",
                        format,
                    ],
                    &[annotated.clone(), done(false)],
                    "",
                )
                .await;
            assert_eq!(
                request["filters"]["sync_states"],
                json!(["error", "synced"])
            );
            assert_eq!(out.status.code(), Some(0));
            if format == "--print0" {
                assert_eq!(out.stdout, b".\0\xff\n\"\\\0");
                continue;
            }
            let mut lines = serde_json::Deserializer::from_slice(&out.stdout)
                .into_iter::<Value>()
                .map(Result::unwrap)
                .collect::<Vec<_>>();
            let (entries, stats) = if format == "--json" {
                (
                    lines[0]["entries"].as_array().unwrap().clone(),
                    lines[0]["stats"].clone(),
                )
            } else {
                let stats = lines.pop().unwrap();
                assert_eq!(stats["event"], "stats");
                (lines, stats)
            };
            assert_eq!(entries[0]["sync_state"], "synced");
            assert!(entries[0].get("detail").is_none());
            assert_eq!(entries[1]["sync_state"], "error");
            assert_eq!(entries[1]["detail"], "sync_failed");
            assert!(entries[1].get("cached_bytes").is_none());
            assert!(stats.get("sync_state").is_none());
            assert_eq!(stats["matched"], 2);
        }
    }

    #[tokio::test]
    async fn sync_state_missing_or_unselected_is_not_a_successful_match() {
        let m = Mount::new();
        for state in [Value::Null, json!("unknown")] {
            let mut bad = batch();
            bad["entries"][0]["sync_state"] = state;
            bad["entries"][1]["sync_state"] = json!("synced");
            let (_, out) = m
                .run(
                    &["shots", "--sync-state", "synced", "--json"],
                    &[bad],
                    "reject",
                )
                .await;
            assert_eq!(out.status.code(), Some(1));
            assert!(out.stdout.is_empty());
        }
    }

    #[tokio::test]
    async fn native_and_nul_preserve_raw_bytes_and_subpath() {
        let m = Mount::new();
        let raw = std::ffi::OsStr::from_bytes(b"/render//seq/./a\xfe/");
        let (request, out) = m.invoke(&[raw], &[batch(), done(false)], "").await;
        assert_eq!(request["root"], json!([97, 254]));
        assert_eq!(out.status.code(), Some(0));
        assert_eq!(
            out.stdout,
            b"/render/seq/a\xfe\n/render/seq/a\xfe/\xff\n\"\\\n"
        );
        assert!(out.stderr.is_empty());
        let (request, out) = m
            .run(
                &["shots", "a/b", "--relative", "--print0"],
                &[batch(), done(false)],
                "",
            )
            .await;
        assert_eq!(request["root"], json!(b"a/b"));
        assert_eq!(out.status.code(), Some(0));
        assert_eq!(out.stdout, b".\0\xff\n\"\\\0");
    }

    #[tokio::test]
    async fn structured_output_is_reversible_and_marks_truncation() {
        let m = Mount::new();
        let (request, out) = m
            .run(&["shots", "--json"], &[batch(), done(false)], "")
            .await;
        assert!(request["filters"].get("sync_states").is_none());
        assert_eq!(out.status.code(), Some(0));
        let doc: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(doc["schema_version"], 1);
        assert_eq!(
            doc["stats"],
            json!({"visited":3,"matched":2,"truncated":false})
        );
        assert_eq!(
            doc["entries"][0],
            json!({"path":"/render/seq","rel_path":".","inode":1,"type":"d","size":0,"mtime":{"ns":0,"rfc3339":"1970-01-01T00:00:00Z"}})
        );
        let file = &doc["entries"][1];
        assert_eq!(file["path_bytes"], json!(b"/render/seq/\xff\n\"\\"));
        assert_eq!(file["rel_path_bytes"], json!([255, 10, 34, 92]));
        assert_eq!(file["rel_path"], "�\n\"\\");
        assert_eq!(
            file["mtime"],
            json!({"ns":-1,"rfc3339":"1969-12-31T23:59:59.999999999Z"})
        );
        for format in ["--jsonl", "--json", "--print0"] {
            let (_, out) = m
                .run(&["shots", format, "--relative"], &[batch(), done(true)], "")
                .await;
            assert_eq!(out.status.code(), Some(5));
            assert!(String::from_utf8(out.stderr).unwrap().contains("truncated"));
            if format == "--jsonl" {
                let lines = serde_json::Deserializer::from_slice(&out.stdout)
                    .into_iter::<Value>()
                    .map(Result::unwrap)
                    .collect::<Vec<_>>();
                assert_eq!(lines.len(), 3);
                assert_eq!(lines[0]["event"], "entry");
                assert!(lines[0].get("sync_state").is_none());
                assert!(lines[0].get("detail").is_none());
                assert_eq!(lines[1]["schema_version"], 1);
                assert_eq!(lines[1]["type"], "f");
                assert_eq!(lines[1]["path_bytes"], json!([255, 10, 34, 92]));
                assert_eq!(
                    lines[2],
                    json!({"schema_version":1,"event":"stats","visited":3,"matched":2,"truncated":true})
                );
            } else if format == "--json" {
                assert_eq!(
                    serde_json::from_slice::<Value>(&out.stdout).unwrap()["stats"]["truncated"],
                    true
                );
            }
        }
    }

    #[tokio::test]
    async fn partial_stream_and_server_failures_never_claim_completion() {
        let mut m = Mount::new();
        for format in ["--jsonl", "--json"] {
            let (_, out) = m.run(&["shots", format], &[batch()], "").await;
            assert!(!out.status.success());
            if format == "--json" {
                assert!(out.stdout.is_empty());
            } else {
                let text = String::from_utf8(out.stdout).unwrap();
                assert_eq!(text.lines().count(), 2);
                assert!(!text.contains("stats"));
            }
        }
        for (code, expected) in [
            ("busy", 6),
            ("find_failed", 1),
            ("mount_gone", 3),
            ("unauthorized", 1),
        ] {
            let (_, out) = m
                .run(
                    &["shots", "--jsonl"],
                    &[json!({"type":"error","code":code,"message":"marker-secret"})],
                    "",
                )
                .await;
            assert_eq!(out.status.code(), Some(expected));
            assert!(out.stdout.is_empty());
            assert!(
                !String::from_utf8(out.stderr)
                    .unwrap()
                    .contains("marker-secret")
            );
        }
        m.session["protocol_version"] = json!(6);
        let (_, out) = m.run(&["shots"], &[], "").await;
        assert_eq!(out.status.code(), Some(1));
        assert!(String::from_utf8(out.stderr).unwrap().contains("v7"));
    }

    #[tokio::test]
    async fn interrupts_broken_stdout_and_lost_mount_close_the_stream() {
        let m = Mount::new();
        let (_, out) = m.run(&["shots", "--jsonl"], &[], "interrupt").await;
        assert!(!out.status.success());
        assert!(out.stdout.is_empty());
        let (_, out) = m.run(&["shots", "--print0"], &[batch()], "pipe").await;
        assert_eq!(out.status.code(), Some(0));
        assert!(out.stderr.is_empty());
        let (_, out) = m
            .run(&["shots", "--jsonl"], &[batch(), done(false)], "unmount")
            .await;
        assert_eq!(out.status.code(), Some(3));
        assert!(!String::from_utf8(out.stdout).unwrap().contains("stats"));
    }

    #[tokio::test]
    async fn sends_absolute_times_and_all_shared_predicates_and_accepts_no_matches() {
        let m = Mount::new();
        let empty = json!({"type":"find_done","visited":2,"matched":0,"truncated":false});
        let (req, out) = m
            .run(
                &[
                    "shots",
                    "./seq//take",
                    "--type",
                    "f",
                    "--type",
                    "l",
                    "--name",
                    "a*",
                    "--iname",
                    "*.EXR",
                    "--path",
                    "**/*.exr",
                    "--regex",
                    r#"a"b"#,
                    "--mindepth",
                    "1",
                    "--maxdepth",
                    "8",
                    "--newer-than",
                    "1d",
                    "--older-than",
                    "1h",
                    "--min-size",
                    "3KiB",
                    "--max-size",
                    "4M",
                    "--node-budget",
                    "2345",
                    "--jsonl",
                ],
                &[empty],
                "",
            )
            .await;
        assert_eq!(out.status.code(), Some(0));
        assert_eq!(req["root"], json!(b"seq/take"));
        assert_eq!(req["node_budget"], 2345);
        let f = &req["filters"];
        assert_eq!(f["version"], 1);
        assert_eq!(f["name"], "a*");
        assert_eq!(f["iname"], "*.EXR");
        assert_eq!(f["path"], "**/*.exr");
        assert_eq!(f["regex"], r#"a"b"#);
        assert_eq!(f["types"], json!(["RegularFile", "Symlink"]));
        assert_eq!(f["min_size"], 3072);
        assert_eq!(f["max_size"], 4000000);
        assert_eq!(f["min_depth"], 1);
        assert_eq!(f["max_depth"], 8);
        assert_eq!(
            f["older_than_ns"].as_i64().unwrap() - f["newer_than_ns"].as_i64().unwrap(),
            82_800_000_000_000
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&out.stdout).unwrap(),
            json!({"schema_version":1,"event":"stats","visited":2,"matched":0,"truncated":false})
        );
    }

    #[tokio::test]
    async fn rejects_invalid_paths_from_peer_instead_of_emitting_an_escape() {
        let m = Mount::new();
        for rel in [b"../outside".as_slice(), b"/outside", b"x\0y", b"a//b"] {
            let mut message = batch();
            message["entries"][1]["rel_path"] = json!(rel);
            let (_, out) = m.run(&["shots", "--json"], &[message], "reject").await;
            assert_eq!(out.status.code(), Some(1));
            assert!(out.stdout.is_empty());
        }
    }

    #[tokio::test]
    async fn long_root_survives_but_oversize_octets_and_escaped_filters_never_connect() {
        let m = Mount::new();
        let root = vec!["z".repeat(240); 20].join("/");
        let empty = json!({"type":"find_done","visited":1,"matched":0,"truncated":false});
        let (req, out) = m.run(&["shots", &root], &[empty], "").await;
        assert_eq!(out.status.code(), Some(0));
        assert_eq!(req["root"], json!(root.as_bytes()));
        let expanded = vec!["z".repeat(240); 70].join("/");
        let escaped = "\n".repeat(16384);
        for args in [
            &["shots", expanded.as_str()][..],
            &["shots", "--name", &escaped, "--path", &escaped],
        ] {
            let output = studiofs_test_support::output_within(
                Command::new(env!("CARGO_BIN_EXE_studiofs"))
                    .arg("find")
                    .args(args)
                    .env("STUDIOFS_CLIENT_ROOT", &m.root),
                Duration::from_secs(5),
            );
            assert_eq!(output.status.code(), Some(1));
            assert!(output.stdout.is_empty());
            assert!(String::from_utf8(output.stderr).unwrap().contains("64 KiB"));
        }
        let listener = m.listener.into_std().unwrap();
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }
}
