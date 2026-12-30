//! Linux forward upgrade and offline publication across explicit activation.
//! Use checksum-verified published binaries and disposable loopback services.
#![cfg(all(target_os = "linux", feature = "test-byos"))]

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};
use studiofs_meta::{
    RedbMetaEngine, connect_shared_metadata_admin, contract_harness::attachments,
    engine::MetaFormat,
};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use url::Url;

fn env(key: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| panic!("missing fixture variable {key}"))
}

fn wait(label: &str, mut ready: impl FnMut() -> bool) {
    let until = Instant::now() + Duration::from_secs(120);
    while !ready() {
        assert!(Instant::now() < until, "timed out waiting for {label}");
        std::thread::park_timeout(Duration::from_millis(200));
    }
    eprintln!("observed {label}");
}

// Only the old writer's metadata connections go through this link. Dropping
// the forwarding tasks closes existing connections as well as new ones.
async fn link(
    dsn: &str,
) -> (
    String,
    tokio::sync::watch::Sender<bool>,
    tokio::task::JoinHandle<()>,
) {
    let mut url = Url::parse(dsn).unwrap();
    assert_eq!(url.host_str(), Some("127.0.0.1"));
    let port = url.port().unwrap();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    url.set_port(Some(listener.local_addr().unwrap().port()))
        .unwrap();
    let (tx, mut rx) = tokio::sync::watch::channel(true);
    let handle = tokio::spawn(async move {
        let mut connections = JoinSet::new();
        loop {
            tokio::select! {
                change=rx.changed()=>{
                    connections.shutdown().await;
                    if change.is_err(){break}
                }
                Ok((mut local,_))=listener.accept()=>{
                    if *rx.borrow() {
                        connections.spawn(async move {
                            if let Ok(mut remote)=TcpStream::connect(("127.0.0.1",port)).await {
                                let _=tokio::io::copy_bidirectional(&mut local,&mut remote).await;
                            }
                        });
                    }
                }
                Some(_)=connections.join_next()=>{}
            }
        }
    });
    (url.to_string(), tx, handle)
}

struct Client<'a> {
    root: PathBuf,
    name: &'a str,
    exe: &'a Path,
    mounted: bool,
}
impl<'a> Client<'a> {
    fn new(root: PathBuf, name: &'a str, exe: &'a Path) -> Self {
        fs::create_dir_all(root.join("mnt")).unwrap();
        Self {
            root,
            name,
            exe,
            mounted: false,
        }
    }
    fn cmd(&self) -> Command {
        let mut cmd = Command::new(self.exe);
        cmd.env("STUDIOFS_CLIENT_ROOT", self.root.join("client"))
            .env("STUDIOFS_E2E_DISABLE_DASHBOARD", "1")
            .env("STUDIOFS_PG_CHECKPOINT_MAX_VERSION_LAG", "1")
            .env("STUDIOFS_PG_SYNC_POLL_SECS", "1")
            .stdin(Stdio::null());
        cmd
    }
    fn run(&self, args: &[&str]) -> Output {
        self.cmd().args(args).output().unwrap()
    }
    fn expect(&self, args: &[&str]) {
        assert!(self.run(args).status.success(), "{} failed", args[0]);
    }
    fn mount_attempt(&mut self) -> Output {
        let result = self.run(&[
            "mount",
            self.name,
            self.root.join("mnt").to_str().unwrap(),
            "--detach",
            "--cache-dir",
            self.root.join("cache").to_str().unwrap(),
        ]);
        self.mounted = result.status.success();
        result
    }
    fn mount(&mut self) {
        assert!(self.mount_attempt().status.success(), "mount failed");
    }
    fn path(&self) -> PathBuf {
        self.root.join("mnt").join(self.name)
    }
    fn stop(&mut self) {
        if self.mounted {
            self.expect(&["umount", self.path().to_str().unwrap()]);
            self.mounted = false;
        }
    }
    fn status(&self) -> String {
        String::from_utf8_lossy(&self.run(&["status", self.name, "--verbose"]).stdout)
            .to_lowercase()
    }
    fn attach(&self, name: &str, endpoint: &str, bucket: &str) {
        let mut child = self
            .cmd()
            .args([
                "byos-connect",
                self.path().join(name).to_str().unwrap(),
                "--endpoint",
                endpoint,
                "--bucket",
                bucket,
                "--prefix",
                "external",
                "--credentials-file",
                "-",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        writeln!(
            child.stdin.take().unwrap(),
            "{}\n{}",
            env("STUDIOFS_S3_ACCESS_KEY"),
            env("STUDIOFS_S3_SECRET_KEY")
        )
        .unwrap();
        assert!(
            child.wait().unwrap().success(),
            "connect before stale publication"
        );
    }
}
impl Drop for Client<'_> {
    fn drop(&mut self) {
        if self.mounted {
            let _ = self.run(&["umount", self.path().to_str().unwrap()]);
        }
    }
}

fn database(dir: &Path) -> Option<PathBuf> {
    fs::read_dir(dir).ok()?.flatten().find_map(|entry| {
        let path = entry.path();
        if path.is_dir() {
            database(&path)
        } else if path.extension()?.to_str()? == "db"
            && RedbMetaEngine::open(&path).ok()?.get_format_info().is_ok()
        {
            Some(path)
        } else {
            None
        }
    })
}

fn contract(version: &str, server: &str) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let legacy = PathBuf::from(env("SFS1178_PUBLISHED")).join(format!("v{version}/bin/studiofs"));
    let current = Path::new(env!("CARGO_BIN_EXE_studiofs"));
    let report = Command::new(&legacy).arg("--version").output().unwrap();
    assert_eq!(
        String::from_utf8_lossy(&report.stdout).trim(),
        format!("studiofs {version}")
    );
    let dsn = env(server);
    let endpoint = env("STUDIOFS_S3_ENDPOINT");
    let bucket = env("STUDIOFS_S3_BUCKET");
    for value in [&endpoint, &dsn] {
        assert_eq!(Url::parse(value).unwrap().host_str(), Some("127.0.0.1"));
    }
    let dsn = if server == "ATTACHMENTS_PG_URL" {
        runtime
            .block_on(studiofs_meta::ensure_studiofs_database(&dsn))
            .expect("fixture database")
            .metadata_dsn
    } else {
        dsn
    };
    let (proxied, online, task) = runtime.block_on(link(&dsn));
    let tmp = studiofs_test_support::workspace_target_tempdir("byos-fence-");
    let name = format!("fence-{}", uuid::Uuid::new_v4().simple());
    let mut a = Client::new(tmp.path().join("a"), &name, &legacy);
    let mut b = Client::new(tmp.path().join("b"), &name, &legacy);
    a.expect(&[
        "init",
        &name,
        "--endpoint",
        &endpoint,
        "--bucket",
        &bucket,
        "--access-key",
        &env("STUDIOFS_S3_ACCESS_KEY"),
        "--secret-key",
        &env("STUDIOFS_S3_SECRET_KEY"),
        "--meta",
        &dsn,
    ]);
    let db = database(&a.root.join("client")).unwrap();
    let format = RedbMetaEngine::open(&db)
        .unwrap()
        .get_format_info()
        .unwrap();
    let id = format.metadata.shared_volume_id().unwrap();
    let mut admin = runtime
        .block_on(connect_shared_metadata_admin(&dsn))
        .unwrap();
    let head = |admin: &mut studiofs_meta::SharedMetadataAdminConnection| {
        runtime
            .block_on(admin.backend.collect_cutover_shared_state(id))
            .unwrap()
            .1
            .remote_head_version
    };
    a.mount();
    fs::write(a.path().join("seed"), b"original").unwrap();
    wait("published checkpoint", || {
        runtime
            .block_on(attachments::attachment_checkpoint_published(&dsn, &format))
            .unwrap()
    });
    b.expect(&["discover", &name, "--meta", &proxied]);
    b.mount();
    wait("old peer read", || {
        fs::read(b.path().join("seed")).is_ok_and(|v| v == b"original")
    });
    a.stop();
    a.exe = current;
    a.mount();
    assert_eq!(fs::read(a.path().join("seed")).unwrap(), b"original");
    fs::write(b.path().join("old"), b"peer").unwrap();
    wait("old peer write after upgrade", || {
        fs::read(a.path().join("old")).is_ok_and(|v| v == b"peer")
    });
    fs::rename(a.path().join("old"), a.path().join("moved")).unwrap();
    wait("upgraded rename", || b.path().join("moved").exists());
    b.stop();
    b.mount();
    fs::remove_file(b.path().join("moved")).unwrap();
    wait("old peer delete after remount", || {
        !a.path().join("moved").exists()
    });
    // Both namespace operations are journalled by the published client.
    // The future attachment reservations are invisible to this writer.
    fs::write(a.path().join(".studiofsignore"), b"sink.tmp/\n").unwrap();
    for dir in ["photos", "src"] {
        fs::create_dir(a.path().join(dir)).unwrap();
        fs::write(a.path().join(dir).join("file"), b"preserve").unwrap();
    }
    wait("peer observes tracked payloads", || {
        ["photos/file", "src/file"]
            .iter()
            .all(|file| fs::read(b.path().join(file)).is_ok_and(|bytes| bytes == b"preserve"))
            && fs::read(b.path().join(".studiofsignore")).is_ok_and(|bytes| bytes == b"sink.tmp/\n")
    });
    a.stop();
    online.send(false).unwrap();
    wait("expired writer lease", || {
        runtime
            .block_on(admin.backend.read_client_sessions(id))
            .unwrap()
            .iter()
            .all(|s| !s.active)
    });
    let before = head(&mut admin);
    fs::create_dir(b.path().join("sink.tmp")).unwrap();
    fs::rename(b.path().join("photos"), b.path().join("sink.tmp/photos")).unwrap();
    fs::rename(b.path().join("src"), b.path().join("held")).unwrap();
    assert_eq!(
        fs::read(b.path().join("sink.tmp/photos/file")).unwrap(),
        b"preserve"
    );
    fs::create_dir(b.path().join("pending")).unwrap();
    let bytes = vec![0x5a_u8; 131072];
    fs::write(b.path().join("pending/local"), &bytes).unwrap();
    fs::write(b.path().join("sibling"), b"recover").unwrap();
    assert_eq!(fs::read(b.path().join("pending/local")).unwrap(), bytes);
    runtime
        .block_on(attachments::activate_attachments(&dsn, &format))
        .unwrap();
    a.mount();
    for name in ["photos/reserved", "held", "pending"] {
        a.attach(name, &endpoint, &bucket);
    }
    assert_eq!(before, head(&mut admin));
    online.send(true).unwrap();
    wait("legacy publication fence", || {
        let status = b.status();
        status.contains("upgrade required")
            || status.contains("upgrade_required")
            || status
                .lines()
                .any(|l| l.contains("write authority") && l.contains("read-only"))
    });
    assert_eq!(before, head(&mut admin));
    assert!(!a.path().join("sibling").exists());
    assert_eq!(fs::read(b.path().join("pending/local")).unwrap(), bytes);
    b.stop();
    // A detached launcher hides the child diagnostic. Run the old
    // mount in the foreground and bound the wait in case it is admitted.
    let mut child = b
        .cmd()
        .args([
            "mount",
            b.name,
            b.path().to_str().unwrap(),
            "--cache-dir",
            b.root.join("cache").to_str().unwrap(),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let until = Instant::now() + Duration::from_secs(30);
    while child.try_wait().unwrap().is_none() {
        if Instant::now() >= until {
            let _ = b.run(&["umount", b.path().to_str().unwrap()]);
            let _ = child.kill();
            let _ = child.wait();
            panic!("incompatible mount did not refuse admission");
        }
        std::thread::park_timeout(Duration::from_millis(100));
    }
    let refusal = child.wait_with_output().unwrap();
    assert!(!refusal.status.success(), "old client admitted");
    let refusal_text = [refusal.stdout, refusal.stderr].concat();
    let reason = String::from_utf8_lossy(&refusal_text).to_ascii_lowercase();
    let refused = reason.contains("upgrade")
        || reason.contains("capabilit")
        || reason.contains("byos.namespace");
    assert!(
        refused,
        "old client failed without an upgrade or capability refusal"
    );
    assert_eq!(before, head(&mut admin));
    b.exe = current;
    b.mount();
    wait("explicit quarantine", || b.status().contains("quarantined"));
    assert_eq!(fs::read(b.path().join("pending/local")).unwrap(), bytes);
    wait("independent recovery", || {
        fs::read(a.path().join("sibling")).is_ok_and(|v| v == b"recover")
    });
    use std::os::unix::fs::PermissionsExt;
    let mode = |p: PathBuf| fs::metadata(p).unwrap().permissions().mode() & 0o777;
    fs::set_permissions(a.path(), fs::Permissions::from_mode(0o700)).unwrap();
    fs::create_dir(a.path().join("peer-marker")).unwrap();
    wait("peer mutation after chmod", || {
        b.path().join("peer-marker").exists()
    });
    fs::create_dir(b.path().join("writer-marker")).unwrap();
    wait("writer mutation after chmod", || {
        a.path().join("writer-marker").exists()
    });
    a.stop();
    a.mount();
    assert_eq!(mode(a.path()), 0o700, "held parent reverted peer chmod");
    assert_eq!(fs::read(a.path().join("photos/file")).unwrap(), b"preserve");
    assert_eq!(fs::read(a.path().join("src/file")).unwrap(), b"preserve");
    assert_eq!(
        fs::read(b.path().join("sink.tmp/photos/file")).unwrap(),
        b"preserve"
    );
    assert!(!a.path().join("sink.tmp").exists());
    assert!(!a.path().join("pending/local").exists());
    let barrier = |file: &str| {
        b.run(&[
            "wait-synced",
            b.path().join(file).to_str().unwrap(),
            "--timeout",
            "4s",
            "--json",
        ])
    };
    let independent = barrier("sibling");
    let held = barrier("pending/local");
    if !independent.status.success() {
        let report =
            serde_json::from_slice::<serde_json::Value>(&independent.stdout).unwrap_or_default();
        panic!(
            "published sibling did not sync, status {}, reasons {}, gap {}",
            independent.status, report["reasons"], report["metadata_gap"]
        );
    }
    assert!(
        !held.status.success() && String::from_utf8_lossy(&held.stdout).contains("byos_quarantine"),
        "held path missing explicit reason"
    );
    for result in [held, barrier("held/file")] {
        let report: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        assert!(!result.status.success() && report.to_string().contains("byos_quarantine"));
        assert_eq!(report["remaining_inodes"], 1);
    }
    let root = barrier(".");
    assert!(
        !root.status.success() && String::from_utf8_lossy(&root.stdout).contains("byos_quarantine"),
        "root barrier lost the held work"
    );
    wait("volume safety shows quarantine", || {
        let report = b.run(&["doctor", b.name, "--local-only", "--json"]);
        let Ok(report) = serde_json::from_slice::<serde_json::Value>(&report.stdout) else {
            return false;
        };
        report["checks"].as_array().is_some_and(|checks| {
            checks.iter().any(|check| {
                let health = &check["sync_health"];
                health["verdict"] != "safe"
                    && health["outbound"] != "synchronized"
                    && health["reasons"]
                        .as_array()
                        .is_some_and(|reasons| reasons.iter().any(|r| r == "byos_quarantine"))
            })
        })
    });
    let text = b.run(&[
        "wait-synced",
        b.path().join("pending/local").to_str().unwrap(),
        "--timeout",
        "4s",
    ]);
    assert!(
        String::from_utf8_lossy(&text.stderr).contains("BYOS"),
        "human diagnostic did not name the conflict"
    );
    b.stop();
    a.stop();
    runtime.block_on(admin.backend.abort());
    drop(online);
    runtime.block_on(task).unwrap();
}

macro_rules! case {
    ($name:ident,$version:literal,$server:literal)=>{
        #[test]
        #[ignore="requires published binaries, disposable metadata and S3 fixtures, and Linux FUSE"]
        fn $name(){contract($version,$server);}
    }
}
case!(postgres_030, "0.3.0", "ATTACHMENTS_PG_URL");
case!(postgres_035, "0.3.5", "ATTACHMENTS_PG_URL");
case!(valkey_030, "0.3.0", "ATTACHMENTS_VALKEY_URL");
case!(valkey_035, "0.3.5", "ATTACHMENTS_VALKEY_URL");
