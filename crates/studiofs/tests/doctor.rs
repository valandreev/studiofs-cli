use std::{
    fs,
    path::Path,
    process::{Command, Output},
};

fn run(root: &Path, args: &[&str]) -> Output {
    studiofs_test_support::output_within(
        Command::new(env!("CARGO_BIN_EXE_studiofs"))
            .arg("doctor")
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
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    let tmp = studiofs_test_support::workspace_target_tempdir("doctor-");
    let http = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    http.set_nonblocking(true).unwrap();
    let unused = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    unused.set_nonblocking(true).unwrap();
    let mut info = sample(format!("http://{}", http.local_addr().unwrap()));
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
    let out = studiofs_test_support::output_within(
        Command::new(env!("CARGO_BIN_EXE_studiofs"))
            .args(["doctor", "demo", "--local-only", "--json"])
            .env("STUDIOFS_CLIENT_ROOT", tmp.path())
            .env("PATH", tmp.path()),
        std::time::Duration::from_secs(15),
    );
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc["checks"][4]["reason"], "mount_helper_missing");
}

#[tokio::test]
async fn doctor_only_contacts_selected_metadata_and_redacts_rejection() {
    use studiofs_meta::MetadataBackend;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    for (backend, code, reason) in [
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
                "postgres://user:private-key@{}/postgres?sslmode={}",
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
                if code == "tls" {
                    stream.write_all(b"N").await.unwrap();
                    return;
                }
                let fields = format!("SFATAL\0C{code}\0Mprivate-error\0\0");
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
            tokio::task::spawn_blocking(move || run(&root, &["demo", "--json"])),
            tokio::time::timeout(std::time::Duration::from_secs(4), server)
        );
        served.unwrap();
        let out = out.unwrap();
        assert!(out.stderr.is_empty());
        let body = String::from_utf8(out.stdout).unwrap();
        assert!(!body.contains("private-") && !body.contains("127.0.0.1"));
        let doc: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(doc["checks"][2]["reason"], reason, "{backend:?} {code}");
        assert_eq!(
            other.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }
}
