//! Integration tests for `studiofs doctor` diagnostics, exit codes, and redacted support reports.

use std::{
    fs,
    path::Path,
    process::{Command, Output},
};

fn run(root: &Path, args: &[&str]) -> Output {
    studiofs_test_support::output_within(
        Command::new(env!("CARGO_BIN_EXE_studiofs"))
            .arg("doctor")
            .env("NO_PROXY", "*")
            .env("no_proxy", "*")
            .env("XDG_CONFIG_HOME", root)
            .args(args)
            .env("STUDIOFS_CLIENT_ROOT", root)
            .env("STUDIOFS_DAEMON_LOG_DIR", root.join("logs"))
            .env("STUDIOFS_DAEMON_LOG_STEM", "secret_marker"),
        std::time::Duration::from_secs(15),
    )
}

#[test]
fn doctor_missing_root_is_untouched() {
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    let root = tmp.path().join("secret_marker");
    let now_ms = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    };
    let before = now_ms();
    let out = run(&root, &["demo", "--local-only", "--json"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stderr.is_empty());
    assert!(!root.exists());
    let body = String::from_utf8(out.stdout).unwrap();
    assert!(!body.contains("secret_marker"));
    let doc: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(doc["schema_version"], 1);
    let observed = u128::from(doc["observed_at_unix_ms"].as_u64().unwrap());
    assert!((before..=now_ms()).contains(&observed));
    assert_eq!(doc["result"], "fail");
    assert_eq!(doc["checks"][0]["id"], "local.volume_directory");
    assert_eq!(doc["checks"][2]["status"], "skipped");
    assert_eq!(doc["checks"][2]["reason"], "local_only");
}

#[test]
fn doctor_existing_directory_is_incomplete_and_unchanged() {
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    let root = tmp.path();
    let dir = root.join("meta/demo");
    fs::create_dir_all(&dir).unwrap();
    let file = dir.join("meta.redb");
    fs::write(&file, "secret_marker").unwrap();
    let out = run(root, &["demo"]);
    let body = String::from_utf8(out.stdout).unwrap();
    let exit = if body.contains("[fail] platform.driver") {
        1
    } else {
        3
    };
    assert_eq!(out.status.code(), Some(exit));
    assert!(body.contains("local.volume_directory") && body.contains("pass"));
    assert!(body.contains("observed_at_unix_ms="));
    assert!(body.contains("metadata_missing") && body.contains("pending_bytes=unknown"));
    assert!(body.contains("unknown") && !body.contains("secret_marker"));
    assert!(out.stderr.is_empty());
    assert_eq!(fs::read_to_string(file).unwrap(), "secret_marker");
    for path in [root, &root.join("meta"), &dir] {
        assert_eq!(fs::read_dir(path).unwrap().count(), 1);
    }
}

#[test]
fn doctor_help_and_invalid_invocations() {
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    let out = run(tmp.path(), &["--help"]);
    assert!(out.status.success());
    let help = String::from_utf8(out.stdout).unwrap();
    assert!(help.contains("--local-only") && help.contains("--json"));
    for args in [&[][..], &["../secret_marker"], &["demo", "--secret_marker"]] {
        let out = run(tmp.path(), args);
        assert_eq!(out.status.code(), Some(2));
        assert!(
            !String::from_utf8(out.stderr)
                .unwrap()
                .contains("secret_marker")
        );
    }
    assert_eq!(fs::read_dir(tmp.path()).unwrap().count(), 0);
}

#[test]
fn doctor_redacts_after_global_options() {
    for prefix in [
        &["--log-level", "info"][..],
        &["--log-level=info"],
        &["--test-FAKE_UNSAFE_MARKER"],
        &["--access-key=FAKE_UNSAFE_MARKER"],
    ] {
        let out = studiofs_test_support::output_within(
            Command::new(env!("CARGO_BIN_EXE_studiofs"))
                .args(prefix)
                .args(["doctor", "demo", "--secret_marker"]),
            std::time::Duration::from_secs(5),
        );
        assert_eq!(out.status.code(), Some(2));
        assert!(out.stdout.is_empty());
        assert_eq!(
            String::from_utf8(out.stderr).unwrap().trim(),
            "Invalid doctor arguments. See studiofs doctor --help"
        );
    }
}

#[cfg(target_os = "linux")]
#[test]
fn doctor_failed_streams_exit_two() {
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    for args in [&["--invalid"][..], &["demo", "--local-only"]] {
        let full = || {
            fs::OpenOptions::new()
                .write(true)
                .open("/dev/full")
                .unwrap()
        };
        let status = Command::new(env!("CARGO_BIN_EXE_studiofs"))
            .arg("doctor")
            .args(args)
            .env("STUDIOFS_CLIENT_ROOT", tmp.path())
            .stdout(full())
            .stderr(full())
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(2));
    }
}

#[test]
fn doctor_without_home_skips_account_lookup() {
    for home in [None, Some("")] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_studiofs"));
        command
            .args(["doctor", "demo", "--local-only", "--json"])
            .env_remove("STUDIOFS_CLIENT_ROOT")
            .env_remove("HOME")
            .env_remove("USERPROFILE");
        if let Some(value) = home {
            command.env("HOME", value).env("USERPROFILE", value);
        }
        let out =
            studiofs_test_support::output_within(&mut command, std::time::Duration::from_secs(5));
        let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(doc["checks"][0]["reason"], "root_unavailable");
        let exit = if doc["checks"][4]["status"] == "fail" {
            1
        } else {
            3
        };
        assert_eq!(out.status.code(), Some(exit));
    }
}

#[test]
fn doctor_as_volume_preserves_parser_errors() {
    let out = studiofs_test_support::output_within(
        Command::new(env!("CARGO_BIN_EXE_studiofs")).args(["fsck", "doctor", "--invalid-option"]),
        std::time::Duration::from_secs(5),
    );
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("--invalid-option"));
}

#[test]
fn doctor_distinguishes_leftover_record_from_unreachable_owner() {
    let root = studiofs_test_support::workspace_target_tempdir("doctor-");
    let mounts = root.path().join("mounts");
    fs::create_dir_all(&mounts).unwrap();
    fs::create_dir_all(root.path().join("meta/demo")).unwrap();
    let record = mounts.join("demo.json");
    let bytes = br#"{"volume":"demo","mount_point":"demo","status":"failed","pid":42,"instance_id":"secret_marker"}"#;
    fs::write(&record, bytes).unwrap();
    let lock = fs::File::create(mounts.join("demo.lock")).unwrap();
    for reason in ["stale_record", "mount_failed"] {
        let out = run(root.path(), &["demo", "--json", "--local-only"]);
        let body = String::from_utf8(out.stdout).unwrap();
        assert!(body.contains(reason) && !body.contains("secret_marker"));
        assert_eq!(fs::read(&record).unwrap(), bytes);
        if reason == "stale_record" {
            lock.try_lock().unwrap();
        }
    }
}

#[test]
fn doctor_distinguishes_missing_configuration_and_inspects_driver() {
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    let out = run(tmp.path(), &["demo", "--json"]);
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let rows = &doc["checks"];
    assert_eq!(rows[2]["reason"], "configuration_unavailable");
    assert_eq!(rows[3]["reason"], "configuration_unavailable");
    assert_ne!(rows[4]["reason"], "unavailable");
}

fn fixture(root: &Path, info: &studiofs_meta::FormatInfo) {
    use studiofs_meta::{MetaFormat, RedbMetaEngine};
    let dir = root.join("meta/demo");
    fs::create_dir_all(&dir).unwrap();
    let db = RedbMetaEngine::open(dir.join("demo.db")).unwrap();
    db.set_format_info(info).unwrap();
}

fn sample(endpoint: String) -> studiofs_meta::FormatInfo {
    studiofs_meta::FormatInfo::new(
        "demo".into(),
        uuid::Uuid::new_v4().to_string(),
        studiofs_meta::schema::FormatInfoDataStore {
            endpoint,
            bucket: "private-bucket".into(),
            access_key: "private-access".into(),
            secret_key: "private-secret".into(),
            region: "us-east-1".into(),
        },
        4,
    )
    .unwrap()
}

#[tokio::test]
async fn doctor_only_heads_configured_bucket_and_marker() {
    check_heads(false).await;
}

#[tokio::test]
async fn doctor_bare_loopback_heads() {
    check_heads(true).await;
}

async fn check_heads(bare: bool) {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    let http = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    http.set_nonblocking(true).unwrap();
    let unused = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    unused.set_nonblocking(true).unwrap();
    let address = http.local_addr().unwrap();
    let mut info = sample(if bare {
        address.to_string()
    } else {
        format!("http://{address}")
    });
    if !bare {
        info.region.clear();
    }
    info.metadata.postgres = Some(studiofs_meta::PostgresConfig {
        url: format!("postgres://{}", unused.local_addr().unwrap()),
        volume_id: 1,
    });
    info.metadata.redis = Some(studiofs_meta::schema::RedisConfig {
        url: format!("redis://{}", unused.local_addr().unwrap()),
        volume_id: 1,
        key_prefix: "sfs:v1".into(),
    });
    fixture(tmp.path(), &info);
    let offline = run(tmp.path(), &["demo", "--local-only", "--json"]);
    assert!(offline.stderr.is_empty());
    assert_eq!(
        http.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    let http = TcpListener::from_std(http).unwrap();
    let root = tmp.path().to_owned();
    let process = tokio::task::spawn_blocking(move || run(&root, &["demo", "--json"]));
    let server = async {
        let mut paths = Vec::new();
        loop {
            let (mut socket, _) = http.accept().await.unwrap();
            let mut bytes = Vec::new();
            while !bytes.ends_with(b"\r\n\r\n") {
                bytes.push(socket.read_u8().await.unwrap());
                assert!(bytes.len() < 16384);
            }
            let line = String::from_utf8(bytes).unwrap();
            assert!(line.lines().any(|header| {
                header.to_ascii_lowercase().starts_with("authorization:")
                    && header.contains("/us-east-1/s3/aws4_request")
            }));
            paths.push(line.lines().next().unwrap().to_string());
            let status = if paths.len() == 1 {
                "200 OK"
            } else {
                "404 Not Found"
            };
            socket
                .write_all(
                    format!("HTTP/1.1 {status}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n")
                        .as_bytes(),
                )
                .await
                .unwrap();
            if paths.len() == 2 {
                return paths;
            }
        }
    };
    let (out, paths) = tokio::join!(
        process,
        tokio::time::timeout(std::time::Duration::from_secs(6), server)
    );
    let out = out.unwrap();
    assert!(out.stderr.is_empty());
    let body = String::from_utf8(out.stdout).unwrap();
    assert!(!body.contains("private-") && !body.contains("127.0.0.1"));
    let doc: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(doc["checks"][2]["reason"], "local_metadata");
    assert_eq!(doc["checks"][3]["reason"], "marker_missing");
    assert_eq!(
        paths.unwrap(),
        [
            "HEAD /private-bucket HTTP/1.1",
            "HEAD /private-bucket/demo/.studiofs-volume HTTP/1.1"
        ]
    );
    assert_eq!(
        unused.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[cfg(target_os = "linux")]
#[test]
fn doctor_reports_missing_mount_helper() {
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    let reports = studiofs_test_support::workspace_target_tempdir("doctor-");
    let path = reports.path().join("private-file.json");
    let out = studiofs_test_support::output_within(
        Command::new(env!("CARGO_BIN_EXE_studiofs"))
            .args(["doctor", "demo", "--local-only", "--report"])
            .arg(&path)
            .env("STUDIOFS_CLIENT_ROOT", tmp.path())
            .env("PATH", tmp.path()),
        std::time::Duration::from_secs(15),
    );
    let doc: serde_json::Value = read_support(&out, &path);
    assert_eq!(doc["checks"][4]["reason"], "mount_helper_missing");
}

#[tokio::test]
async fn doctor_only_contacts_selected_metadata_and_redacts_rejection() {
    use studiofs_meta::MetadataBackend;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut mismatches = Vec::new();
    for (backend, code, reason) in [
        (
            MetadataBackend::Postgres,
            "password",
            "authentication_failed",
        ),
        (MetadataBackend::Postgres, "3D000", "metadata_missing"),
        (MetadataBackend::Postgres, "28P01", "authentication_failed"),
        (MetadataBackend::Postgres, "42501", "permission_denied"),
        (MetadataBackend::Postgres, "42P01", "metadata_incompatible"),
        (MetadataBackend::Postgres, "57014", "service_timeout"),
        (MetadataBackend::Postgres, "tls", "tls_failed"),
        (
            MetadataBackend::RedisCompatible,
            "WRONGPASS",
            "authentication_failed",
        ),
    ] {
        let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
        let reports = studiofs_test_support::workspace_target_tempdir("doctor-");
        let path = reports.path().join("private-file.json");
        let destination = path.clone();
        let selected = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let other = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        other.set_nonblocking(true).unwrap();
        let address = |kind| {
            if backend == kind {
                selected.local_addr().unwrap()
            } else {
                other.local_addr().unwrap()
            }
        };
        let mut info = sample(String::new());
        info.metadata.backend = backend;
        info.metadata.postgres = Some(studiofs_meta::PostgresConfig {
            url: format!(
                "postgres://user{}@{}/postgres?sslmode={}",
                if code == "password" {
                    ""
                } else {
                    ":private-key"
                },
                address(MetadataBackend::Postgres),
                if code == "tls" { "require" } else { "disable" }
            ),
            volume_id: 1,
        });
        info.metadata.redis = Some(studiofs_meta::schema::RedisConfig {
            url: format!(
                "redis://:private-key@{}",
                address(MetadataBackend::RedisCompatible)
            ),
            volume_id: 1,
            key_prefix: "sfs:v1".into(),
        });
        fixture(tmp.path(), &info);
        let root = tmp.path().to_owned();
        let server = async {
            let (mut stream, _) = selected.accept().await.unwrap();
            let mut buf = [0; 1024];
            assert!(stream.read(&mut buf).await.unwrap() > 0);
            if backend == MetadataBackend::Postgres {
                if code == "password" {
                    stream.write_all(b"R\0\0\0\x08\0\0\0\x03").await.unwrap();
                    return;
                }
                if code == "tls" {
                    stream.write_all(b"N").await.unwrap();
                    return;
                }
                let fields = format!(
                    "SFATAL\0C{code}\0Mprivate-error {{\"events\":[{{\"token\":\"secret_marker\",\"path\":\"/private-user/private-file\"}}]}}\0\0"
                );
                stream.write_u8(b'E').await.unwrap();
                stream.write_u32((fields.len() + 4) as u32).await.unwrap();
                stream.write_all(fields.as_bytes()).await.unwrap();
            } else {
                stream
                    .write_all(b"-WRONGPASS private-error\r\n+OK\r\n+OK\r\n")
                    .await
                    .unwrap();
            }
        };
        let (out, served) = tokio::join!(
            tokio::task::spawn_blocking(move || run(
                &root,
                &["demo", "--report", destination.to_str().unwrap()]
            )),
            tokio::time::timeout(std::time::Duration::from_secs(4), server)
        );
        served.unwrap();
        let out = out.unwrap();
        assert!(out.stderr.is_empty());
        let doc = read_support(&out, &path);
        assert_eq!(
            selected.into_std().unwrap().accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        if doc["checks"][2]["reason"] != reason {
            mismatches.push((code, doc["checks"][2]["reason"].clone()));
        }
        assert_eq!(
            other.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }
    assert!(mismatches.is_empty(), "{mismatches:?}");
}

#[tokio::test]
async fn doctor_silent_services() {
    use studiofs_meta::MetadataBackend;
    use tokio::io::AsyncReadExt;
    let mut mismatches = Vec::new();
    for backend in [
        MetadataBackend::Postgres,
        MetadataBackend::RedisCompatible,
        MetadataBackend::RedbLocal,
    ] {
        let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let s3 = backend == MetadataBackend::RedbLocal;
        let mut info = sample(if s3 {
            format!("http://{addr}")
        } else {
            String::new()
        });
        info.metadata.backend = backend;
        info.metadata.postgres = Some(studiofs_meta::PostgresConfig {
            url: format!("postgres://user@{addr}/postgres?sslmode=disable"),
            volume_id: 1,
        });
        info.metadata.redis = Some(studiofs_meta::schema::RedisConfig {
            url: format!("redis://{addr}"),
            volume_id: 1,
            key_prefix: "sfs:v1".into(),
        });
        fixture(tmp.path(), &info);
        let root = tmp.path().to_owned();
        let server = async {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            socket.read_to_end(&mut request).await.unwrap();
            assert!(!request.is_empty());
        };
        let (out, served) = tokio::join!(
            tokio::task::spawn_blocking(move || run(&root, &["demo", "--json"])),
            tokio::time::timeout(std::time::Duration::from_secs(5), server)
        );
        served.unwrap();
        let doc: serde_json::Value = serde_json::from_slice(&out.unwrap().stdout).unwrap();
        let reason = &doc["checks"][if s3 { 3 } else { 2 }]["reason"];
        if reason != "service_timeout" {
            mismatches.push((backend, reason.clone()));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:?}");
}

#[tokio::test]
async fn doctor_proxy_head_never_follows_redirects() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    for (status, reason) in [
        (307, "s3_endpoint"),
        (401, "authentication_failed"),
        (403, "object_denied"),
    ] {
        let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
        let reports = studiofs_test_support::workspace_target_tempdir("doctor-");
        let path = reports.path().join("private-file.json");
        let destination = path.clone();
        let proxy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = proxy.local_addr().unwrap();
        let origin = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        origin.set_nonblocking(true).unwrap();
        let endpoint = format!("http://{}", origin.local_addr().unwrap());
        fixture(tmp.path(), &sample(endpoint.clone()));
        let root = tmp.path().to_owned();
        let process = tokio::task::spawn_blocking(move || {
            studiofs_test_support::output_within(
                Command::new(env!("CARGO_BIN_EXE_studiofs"))
                    .args(["doctor", "demo", "--report"])
                    .arg(destination)
                    .env("STUDIOFS_CLIENT_ROOT", root)
                    .env("HTTP_PROXY", format!("http://{addr}"))
                    .env("http_proxy", format!("http://{addr}"))
                    .env_remove("NO_PROXY")
                    .env_remove("no_proxy")
                    .env_remove("REQUEST_METHOD"),
                std::time::Duration::from_secs(8),
            )
        });
        let server = async {
            let paths = if status == 403 {
                &["", "/demo/.studiofs-volume"][..]
            } else {
                &[""][..]
            };
            for path in paths {
                let (mut socket, _) = proxy.accept().await.unwrap();
                let mut lines = BufReader::new(&mut socket).lines();
                assert_eq!(
                    lines.next_line().await.unwrap().unwrap(),
                    format!("HEAD {endpoint}/private-bucket{path} HTTP/1.1")
                );
                while !lines.next_line().await.unwrap().unwrap().is_empty() {}
                let response = format!(
                    "HTTP/1.1 {status} Error\r\nLocation: {endpoint}/private-file?X-Amz-Signature=secret_marker\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
                );
                socket.write_all(response.as_bytes()).await.unwrap();
            }
        };
        let (out, served) = tokio::join!(
            process,
            tokio::time::timeout(std::time::Duration::from_secs(4), server)
        );
        let doc: serde_json::Value = read_support(&out.unwrap(), &path);
        assert_eq!(doc["checks"][3]["reason"], reason);
        served.unwrap();
        assert_eq!(
            origin.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }
}

#[cfg(target_os = "linux")]
#[test]
fn doctor_checks_saved_linux_settings_read_only() {
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    let dir = tmp.path().join("studiofs");
    fs::create_dir(&dir).unwrap();
    let path = dir.join("config.toml");
    fs::write(&path, "allow_other = 'invalid'").unwrap();
    let out = run(tmp.path(), &["demo", "--local-only", "--json"]);
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc["checks"][4]["reason"], "settings_unavailable");
    assert_eq!(
        fs::read_to_string(&path).unwrap(),
        "allow_other = 'invalid'"
    );
    for enabled in [true, false] {
        let saved = format!("allow_other = {enabled}");
        fs::write(&path, &saved).unwrap();
        let out = run(tmp.path(), &["demo", "--local-only", "--json"]);
        let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        let reason = &doc["checks"][4]["reason"];
        assert_ne!(reason, "settings_unavailable");
        assert_eq!(
            reason == "allow_other_denied",
            enabled && studiofs_linux_fuse::check_allow_other_permitted().is_err()
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), saved);
    }
}

fn valkey_layout() -> String {
    use studiofs_meta::redis_engine::{
        keyspace::{LayoutComponentRecord, RedisLayoutComponent},
        lua_library::studiofs_meta_v1_checksum,
    };
    let mut reply = format!("*{}\r\n", RedisLayoutComponent::ALL.len() * 2);
    for component in RedisLayoutComponent::ALL {
        let record = LayoutComponentRecord {
            version: component.expected_version(),
            checksum: if component == RedisLayoutComponent::RedisLuaLibrary {
                studiofs_meta_v1_checksum()
            } else {
                "0123456789abcdef".into()
            },
            applied_at_ms: 1,
        };
        reply.push_str(&format!(
            "+{}\r\n+{}\r\n",
            component.as_str(),
            record.encode()
        ));
    }
    reply
}

#[tokio::test]
async fn doctor_valkey_read_evidence() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let mut results = Vec::new();
    for (case, expected) in [
        ("NOAUTH", "authentication_failed"),
        ("WRONGPASS", "authentication_failed"),
        ("NOPERM", "permission_denied"),
        ("layout", "metadata_missing"),
        ("denied", "permission_denied"),
        ("volume", "metadata_missing"),
        ("partial", "metadata_durability_unknown"),
        ("persistence", "metadata_durability_unknown"),
        ("appendfsync", "metadata_durability_unknown"),
        ("no-appendfsync-on-rewrite", "metadata_durability_unknown"),
        ("disabled", "metadata_unsupported"),
        ("complete", "metadata_readable"),
        ("readonly", "metadata_read_only"),
        ("unsupported", "metadata_unsupported"),
    ] {
        let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut info = sample(String::new());
        info.metadata.backend = studiofs_meta::MetadataBackend::RedisCompatible;
        info.metadata.redis = Some(studiofs_meta::schema::RedisConfig {
            url: format!("redis://{}", listener.local_addr().unwrap()),
            volume_id: 1,
            key_prefix: "sfs:v1".into(),
        });
        fixture(tmp.path(), &info);
        let root = tmp.path().to_owned();
        let server = async {
            let (socket, _) = listener.accept().await.unwrap();
            let (read, mut write) = socket.into_split();
            let mut lines = BufReader::new(read).lines();
            while let Some(line) = lines.next_line().await.unwrap() {
                let count = line[1..].parse::<usize>().unwrap();
                let mut args = Vec::new();
                for _ in 0..count {
                    lines.next_line().await.unwrap().unwrap();
                    args.push(lines.next_line().await.unwrap().unwrap());
                }
                let reply = match args[0].as_str() {
                    "CLIENT" => "+OK\r\n".into(),
                    "INFO" if args[1] == "server" => match case {
                        "NOAUTH" | "NOPERM" | "WRONGPASS" => format!("-{case} private-error\r\n"),
                        "unsupported" => "+valkey_version:1.0.0\r\n".into(),
                        _ => {
                            let facts = "valkey_version:9.2.1\r\nredis_mode:standalone\r\n";
                            format!("${}\r\n{facts}\r\n", facts.len())
                        }
                    },
                    "INFO" if args[1] == "memory" && case != "readonly" => {
                        "+maxmemory_policy:noeviction\r\n".into()
                    }
                    "INFO" | "CONFIG" if case == "partial" => "-NOPERM private-error\r\n".into(),
                    "INFO" if args[1] == "persistence" && case != "persistence" => {
                        format!("+aof_enabled:{}\r\n", u8::from(case != "disabled"))
                    }
                    "CONFIG" if args[2] == "appendfsync" && case != args[2] => {
                        "*2\r\n+appendfsync\r\n+always\r\n".into()
                    }
                    "CONFIG" if args[2] == "no-appendfsync-on-rewrite" && case != args[2] => {
                        "*2\r\n+no-appendfsync-on-rewrite\r\n+no\r\n".into()
                    }
                    "INFO" | "CONFIG" => "-NOPERM private-error\r\n".into(),
                    "HGETALL" if case == "layout" => "*0\r\n".into(),
                    "HGETALL" if case == "denied" => "-NOPERM private-error\r\n".into(),
                    "HGETALL" => valkey_layout(),
                    "HMGET" if case == "volume" => "*4\r\n$-1\r\n$-1\r\n$-1\r\n$-1\r\n".into(),
                    "HMGET" => format!(
                        "*4\r\n+demo\r\n+{}\r\n+active\r\n+{}\r\n",
                        info.uuid, info.format_version
                    ),
                    _ => panic!("unexpected command"),
                };
                write.write_all(reply.as_bytes()).await.unwrap();
            }
        };
        let (out, served) = tokio::join!(
            tokio::task::spawn_blocking(move || run(&root, &["demo", "--json"])),
            tokio::time::timeout(std::time::Duration::from_secs(5), server)
        );
        served.unwrap();
        let out = out.unwrap();
        assert!(out.stderr.is_empty());
        let body = String::from_utf8(out.stdout).unwrap();
        assert!(!body.contains("private-") && !body.contains("127.0.0.1"));
        let doc: serde_json::Value = serde_json::from_str(&body).unwrap();
        if doc["checks"][2]["reason"] != expected {
            results.push((case, doc["checks"][2]["reason"].clone()));
        }
    }
    assert!(results.is_empty(), "{results:?}");
}

#[tokio::test]
async fn doctor_postgres_startup_disconnect_and_locked_configuration() {
    use studiofs_meta::{MetadataBackend, PostgresConfig, RedbMetaEngine};
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let mut info = sample(String::new());
    info.metadata.backend = MetadataBackend::Postgres;
    info.metadata.postgres = Some(PostgresConfig {
        url: format!(
            "postgres://user@{}/postgres?sslmode=disable",
            listener.local_addr().unwrap()
        ),
        volume_id: 1,
    });
    fixture(tmp.path(), &info);
    let root = tmp.path().to_owned();
    let report = move || {
        let out = run(&root, &["demo", "--json"]);
        serde_json::from_slice::<serde_json::Value>(&out.stdout).unwrap()
    };
    let writer = RedbMetaEngine::open(tmp.path().join("meta/demo/demo.db")).unwrap();
    let doc = report();
    for index in [2, 3] {
        assert_eq!(doc["checks"][index]["reason"], "configuration_unavailable");
    }
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    drop(writer);

    // Close during startup instead of relying on the OS to refuse a port promptly.
    let listener = tokio::net::TcpListener::from_std(listener).unwrap();
    let server = async {
        drop(listener.accept().await.unwrap());
    };
    let (doc, served) = tokio::join!(
        tokio::task::spawn_blocking(report),
        tokio::time::timeout(std::time::Duration::from_secs(5), server)
    );
    served.unwrap();
    assert_eq!(doc.unwrap()["checks"][2]["reason"], "connection_failed");
}

#[test]
fn support_report_is_explicit_and_uses_the_same_collection() {
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    let root = tmp.path().join("secret_marker");
    let path = tmp.path().join("secret_marker.json");
    let ordinary = run(&root, &["secret_marker", "--local-only"]);
    assert_eq!(ordinary.status.code(), Some(1));
    assert_eq!(fs::read_dir(tmp.path()).unwrap().count(), 0);
    let out = run(
        &root,
        &[
            "secret_marker",
            "--local-only",
            "--json",
            "--report",
            path.to_str().unwrap(),
        ],
    );
    assert_eq!(out.status.code(), Some(1));
    let stdout: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let bytes = fs::read(path).unwrap();
    let saved: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    for field in [
        "schema_version",
        "observed_at_unix_ms",
        "elapsed_ms",
        "local_only",
        "result",
    ] {
        assert_eq!(saved[field], stdout[field]);
    }
    for (i, row) in stdout["checks"].as_array().unwrap().iter().enumerate() {
        for field in ["id", "status", "severity", "reason", "action", "elapsed_ms"] {
            assert_eq!(saved["checks"][i][field], row[field]);
        }
    }
    assert_eq!(saved["coverage"], "incomplete");
    assert!(
        saved["sanitization"]
            .as_str()
            .unwrap()
            .contains("credentials")
    );
    assert!(String::from_utf8_lossy(&out.stderr).contains("Nothing was sent"));
    assert_private(&out, &bytes);
    assert!(!root.exists());
}

fn assert_private(out: &Output, file: &[u8]) {
    for stream in [&out.stdout[..], &out.stderr, file] {
        let text = String::from_utf8_lossy(stream);
        for marker in [
            "private-",
            "secret_marker",
            "127.0.0.1",
            "postgres://",
            "redis://",
            "X-Amz-Signature",
            "sample_ids",
        ] {
            assert!(!text.contains(marker));
        }
    }
}

#[test]
fn support_report_readable_with_incomplete_scan() {
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    let root = tmp.path().join("private-root");
    let path = tmp.path().join("private-file.json");
    let info = sample("https://private-host/private-file?X-Amz-Signature=secret_marker".into());
    fixture(&root, &info);
    let out = run(
        &root,
        &[
            "demo",
            "--local-only",
            "--deep",
            "--report",
            path.to_str().unwrap(),
        ],
    );
    let file = fs::read(path).unwrap();
    assert_private(&out, &file);
    assert!(!String::from_utf8_lossy(&file).contains(&info.uuid));
    let doc: serde_json::Value = serde_json::from_slice(&file).unwrap();
    assert_eq!(doc["checks"][5]["reason"], "index_missing");
    assert_eq!(doc["checks"][7]["scan"]["coverage"]["payload"], false);
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(
        text.contains("incomplete")
            && text.contains("credentials")
            && text.contains("Nothing was sent")
    );
    for row in doc["checks"].as_array().unwrap() {
        for field in ["reason", "action"] {
            assert!(text.contains(row[field].as_str().unwrap()));
        }
    }
    assert!(out.stderr.is_empty());
}

#[test]
fn support_report_rejects_unsafe_destinations() {
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    let root = tmp.path().join("private-root");
    let cache = tmp.path().join("private-cache");
    fs::create_dir_all(root.join("meta")).unwrap();
    fs::create_dir(&cache).unwrap();
    let file = tmp.path().join("private-existing");
    fs::write(&file, "original").unwrap();
    let reject = |path: &Path| {
        let out = run(
            &root,
            &[
                "demo",
                "--local-only",
                "--cache-dir",
                cache.to_str().unwrap(),
                "--report",
                path.to_str().unwrap(),
            ],
        );
        assert_eq!(out.status.code(), Some(2));
        assert_private(&out, &[]);
        assert!(String::from_utf8_lossy(&out.stderr).contains("cannot save report"));
        assert!(String::from_utf8_lossy(&out.stdout).contains("local.volume_directory"));
    };
    reject(&file);
    // Refusing to replace the existing file must also remove the staged report.
    assert_eq!(fs::read_dir(tmp.path()).unwrap().count(), 3);
    reject(tmp.path());
    reject(&tmp.path().join("private-missing/report"));
    reject(&root.join("meta/report"));
    reject(&cache.join("report"));
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        let link = tmp.path().join("private-link");
        symlink(&root, &link).unwrap();
        reject(&link.join("report"));
        let dangling = tmp.path().join("private-dangling");
        symlink(root.join("report"), &dangling).unwrap();
        reject(&dangling);
        assert!(dangling.is_symlink());
    }
    assert_eq!(fs::read(file).unwrap(), b"original");
    assert_eq!(fs::read_dir(&root).unwrap().count(), 1);
    assert_eq!(fs::read_dir(root.join("meta")).unwrap().count(), 0);
    assert_eq!(fs::read_dir(cache).unwrap().count(), 0);
}

#[cfg(target_os = "linux")]
#[test]
fn support_report_mid_write_failure_leaves_no_file() {
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    // Force a short write followed by EFBIG, with stdout/stderr still on pipes.
    let out = studiofs_test_support::output_within(
        Command::new("/bin/sh")
            .args([
                "-c",
                r#"trap '' XFSZ && ulimit -f 1 && exec "$@" "#,
                "sh",
                env!("CARGO_BIN_EXE_studiofs"),
                "doctor",
                "demo",
                "--local-only",
                "--report",
                "private-output",
            ])
            .current_dir(tmp.path())
            .env("STUDIOFS_CLIENT_ROOT", tmp.path().join("private-root")),
        std::time::Duration::from_secs(15),
    );
    assert_eq!(out.status.code(), Some(2));
    assert_private(&out, &[]);
    assert!(String::from_utf8_lossy(&out.stderr).contains("cannot save report"));
    assert!(
        String::from_utf8_lossy(&out.stderr)
            .contains("Check the original directory for a complete report before retrying")
    );
    assert_eq!(fs::read_dir(tmp.path()).unwrap().count(), 0);
}

fn read_support(out: &Output, path: &Path) -> serde_json::Value {
    let file = fs::read(path).unwrap();
    assert_private(out, &file);
    let doc: serde_json::Value = serde_json::from_slice(&file).unwrap();
    let text = String::from_utf8_lossy(&out.stdout);
    for check in doc["checks"].as_array().unwrap() {
        assert!(text.contains(check["reason"].as_str().unwrap()));
        assert!(text.contains(check["action"].as_str().unwrap()));
    }
    doc
}

#[test]
fn support_report_protects_recorded_cache_without_override() {
    use studiofs_meta::engine::MetaEngineCore;
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    let root = tmp.path().join("private-root");
    let info = sample(String::new());
    fixture(&root, &info);
    let cache = tmp.path().join("private-cache").join(&info.uuid);
    fs::create_dir_all(cache.join("payload")).unwrap();
    let db = studiofs_meta::RedbMetaEngine::open(root.join("meta/demo/demo.db")).unwrap();
    db.record_payload_root(cache.canonicalize().unwrap().to_str().unwrap())
        .unwrap();
    drop(db);
    let path = cache.join("payload/private-output");
    let out = run(
        &root,
        &["demo", "--local-only", "--report", path.to_str().unwrap()],
    );
    assert_private(&out, &[]);
    assert!(!path.exists());
    assert_eq!(out.status.code(), Some(2));
}

#[cfg(unix)]
#[test]
fn support_report_rejects_redirected_parent() {
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    let root = tmp.path().join("private-root");
    let link = tmp.path().join("private-link");
    std::os::unix::fs::symlink(tmp.path(), &link).unwrap();
    let path = link.join("private-output");
    let out = run(
        &root,
        &["demo", "--local-only", "--report", path.to_str().unwrap()],
    );
    assert_private(&out, &[]);
    assert!(!path.exists());
    assert_eq!(out.status.code(), Some(2));
}

#[test]
fn support_report_protects_locked_mount_and_cache_without_health() {
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    let home = tmp.path().canonicalize().unwrap();
    let root = home.join("client");
    let records = root.join("mounts");
    let mount = home.join("volume");
    let cache = home.join("custom");
    let safe = home.join("volume-other");
    for dir in [
        &records,
        &root.join("meta/demo"),
        &mount.join("docs"),
        &cache.join("data"),
        &safe,
    ] {
        fs::create_dir_all(dir).unwrap();
    }
    let stem = mount
        .to_str()
        .unwrap()
        .trim_start_matches(r"\\?\")
        .replace(['/', '\\', ':'], "_")
        .trim_matches('_')
        .to_lowercase();
    let lock = fs::File::create(records.join(format!("{stem}.lock"))).unwrap();
    lock.lock().unwrap();
    fs::write(records.join(format!("{stem}.json")), serde_json::json!({
        "volume":"demo","mount_point":mount,"cache_path":cache,"pid":std::process::id(),"status":"live"
    }).to_string()).unwrap();
    let save = |dir: &Path| {
        let dest = dir.join("report.json");
        let out = run(
            &root,
            &[
                "demo",
                "--local-only",
                "--json",
                "--report",
                dest.to_str().unwrap(),
            ],
        );
        assert!(String::from_utf8_lossy(&out.stdout).contains("mount_unreachable"));
        (out.status.code() == Some(2), dest.exists())
    };
    assert_eq!(save(&safe), (false, true));
    assert_eq!(
        [save(&mount.join("docs")), save(&cache.join("data"))],
        [(true, false); 2]
    );
    let check = |record: Option<&Path>, dir: &Path| {
        fs::write(records.join(format!("{stem}.json")), serde_json::json!({
            "volume":"demo","mount_point":mount,"cache_path":record,"pid":std::process::id(),"status":"live"
        }).to_string()).unwrap();
        let result = save(dir);
        if result.1 {
            fs::remove_file(dir.join("report.json")).unwrap();
        }
        result
    };
    let ambiguous = [
        check(Some(Path::new("custom")), &cache.join("data")),
        check(Some(&safe.join("../custom")), &cache.join("data")),
        check(None, &cache.join("data")),
    ];
    assert_eq!(ambiguous, [(true, false); 3]);
    #[cfg(unix)]
    {
        let alias = home.join("alias");
        std::os::unix::fs::symlink(&cache, &alias).unwrap();
        assert_eq!(check(Some(&alias), &alias.join("data")), (true, false));
        assert_eq!(check(Some(&cache), &alias.join("data")), (true, false));
    }
}

#[cfg(unix)]
#[test]
fn support_report_physical_cache_and_unknown_sibling() {
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    let home = tmp.path().canonicalize().unwrap();
    let root = home.join("client");
    let records = root.join("mounts");
    let mount = home.join("mount");
    let uuid = "6f348fb3-2b88-4c92-9318-bfa513fecfd9";
    let physical = home.join("physical");
    let payload = physical.join(uuid).join("payload");
    let alias = home.join("alias");
    for dir in [&records, &root.join("meta/demo"), &mount, &payload] {
        fs::create_dir_all(dir).unwrap();
    }
    std::os::unix::fs::symlink(&physical, &alias).unwrap();
    let stem = mount
        .to_str()
        .unwrap()
        .replace('/', "_")
        .trim_matches('_')
        .to_lowercase();
    let lock = fs::File::create(records.join(format!("{stem}.lock"))).unwrap();
    lock.lock().unwrap();
    let save = |volume: &str, status: &str, cache: Option<&Path>, dir: &Path| {
        fs::write(records.join(format!("{stem}.json")), serde_json::json!({
            "volume":volume,"mount_point":mount,"cache_path":cache,"pid":std::process::id(),"status":status
        }).to_string()).unwrap();
        let dest = dir.join(format!("{status}-{volume}.json"));
        let out = run(
            &root,
            &[
                "demo",
                "--local-only",
                "--json",
                "--report",
                dest.to_str().unwrap(),
            ],
        );
        (out.status.code() == Some(2), dest.exists())
    };
    let cache = alias.join(uuid);
    assert_eq!(save("demo", "live", Some(&cache), &physical), (false, true));
    let denied = [
        save("demo", "live", Some(&cache), &payload),
        save("other", "starting", None, &payload),
        save("other", "failed", None, &payload),
    ];
    drop(lock);
    assert_eq!(save("other", "failed", None, &physical), (false, true));
    assert_eq!(denied, [(true, false); 3]);
}

#[cfg(target_os = "linux")]
#[test]
fn support_report_rejects_redirected_uuid_cache() {
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    let home = tmp.path().canonicalize().unwrap();
    let root = home.join("client");
    let physical = home.join("physical");
    let alias = home.join("base").join(uuid::Uuid::new_v4().to_string());
    for dir in [
        root.join("meta/demo"),
        home.join("base"),
        physical.join("index"),
        physical.join("payload"),
    ] {
        fs::create_dir_all(dir).unwrap();
    }
    std::os::unix::fs::symlink(&physical, &alias).unwrap();
    let index = physical.join("index/cache.redb");
    fs::write(&index, b"sentinel").unwrap();
    let save = |path: &Path| {
        let out = run(
            &root,
            &["demo", "--local-only", "--report", path.to_str().unwrap()],
        );
        (out.status.code(), path.exists())
    };
    assert!(save(&home.join("outside.json")).1);
    assert_eq!(
        save(&physical.join("payload/report.json")),
        (Some(2), false)
    );
    assert_eq!(fs::read(index).unwrap(), b"sentinel");
    let mount = home.join("mount");
    let records = root.join("mounts");
    fs::create_dir_all(&mount).unwrap();
    fs::create_dir_all(&records).unwrap();
    let stem = mount
        .to_str()
        .unwrap()
        .replace('/', "_")
        .trim_matches('_')
        .to_lowercase();
    let lock = fs::File::create(records.join(format!("{stem}.lock"))).unwrap();
    lock.lock().unwrap();
    fs::write(records.join(format!("{stem}.json")), serde_json::json!({
        "volume":"demo","mount_point":mount,"cache_path":alias,"pid":std::process::id(),"status":"live"
    }).to_string()).unwrap();
    let real_index = home.join("real-index");
    fs::rename(physical.join("index"), &real_index).unwrap();
    std::os::unix::fs::symlink(real_index, physical.join("index")).unwrap();
    assert!(save(&home.join("clean.json")).1);
    assert_eq!(
        save(&physical.join("payload/report.json")),
        (Some(2), false)
    );
}

#[test]
fn support_report_rejects_incomplete_mount_discovery() {
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    let root = tmp.path().join("client");
    fs::create_dir_all(root.join("mounts")).unwrap();
    fs::write(root.join("mounts/invalid.json"), "{").unwrap();
    let path = tmp.path().join("report.json");
    let out = run(
        &root,
        &["demo", "--local-only", "--report", path.to_str().unwrap()],
    );
    assert_eq!(out.status.code(), Some(2));
    assert!(!path.exists());
}

#[cfg(unix)]
#[test]
fn support_report_searchable_ancestor() {
    use std::os::unix::fs::PermissionsExt;
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    let root = tmp.path().join("root");
    fs::create_dir_all(root.join("meta/demo")).unwrap();
    let top = tmp.path().join("parent");
    let dir = top.join("private");
    fs::create_dir_all(&dir).unwrap();
    let ordinary = run(&root, &["demo", "--local-only"]);
    let file = dir.join("CON.json");
    fs::set_permissions(&top, fs::Permissions::from_mode(0o111)).unwrap();
    let out = run(
        &root,
        &["demo", "--local-only", "--report", file.to_str().unwrap()],
    );
    fs::set_permissions(&top, fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(out.status, ordinary.status);
    assert!(!String::from_utf8_lossy(&out.stderr).contains("cannot save report"));
    assert!(file.is_file());
}
