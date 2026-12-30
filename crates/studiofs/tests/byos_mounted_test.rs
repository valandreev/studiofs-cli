//! Hot connect and disconnect through the real CLI and two FUSE mounts.
//! Needs a debug build with activation, disposable metadata servers, a
//! disposable S3 bucket and fusermount3:
//!   cargo test -p studiofs --features test-byos --test byos_mounted_test -- --ignored

#![cfg(all(target_os = "linux", feature = "test-byos"))]

#[path = "byos_mounted/projection.rs"]
mod projection;

use opendal::services::S3;
use std::io::Write;
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};
use studiofs_meta::{RedbMetaEngine, contract_harness::attachments, engine::MetaFormat};
use uuid::Uuid;

#[path = "byos_mounted/cwd.rs"]
mod cwd;

#[path = "byos_mounted/reads.rs"]
mod reads;

const CONVERGENCE: Duration = Duration::from_secs(60);

fn required_env(key: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| panic!("{key} is required for the mounted BYOS test"))
}

fn text(output: &Output) -> String {
    let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
    text.push_str(&String::from_utf8_lossy(&output.stderr));
    text
}

fn eventually(what: &str, mut check: impl FnMut() -> bool) {
    let deadline = Instant::now() + CONVERGENCE;
    while !check() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Forwards bytes to the S3 server until it is cut off.
struct Link {
    endpoint: String,
    open: Arc<AtomicBool>,
    peers: Arc<Mutex<Vec<TcpStream>>>,
    stalled: Arc<Mutex<Option<std::sync::mpsc::Sender<TcpStream>>>>,
}

impl Link {
    fn new(target: &str) -> Self {
        let target = target.trim_start_matches("http://").trim_end_matches('/');
        let (target, listener) = (
            target.to_owned(),
            TcpListener::bind("127.0.0.1:0").expect("bind the link"),
        );
        let link = Self {
            endpoint: format!("http://{}", listener.local_addr().expect("link address")),
            open: Arc::new(AtomicBool::new(true)),
            peers: Arc::default(),
            stalled: Arc::default(),
        };
        let stalled = link.stalled.clone();
        let (open, peers) = (link.open.clone(), link.peers.clone());
        std::thread::spawn(move || {
            for client in listener.incoming().flatten() {
                if !open.load(Ordering::SeqCst) {
                    if let Some(channel) = &*stalled.lock().unwrap() {
                        let _ = channel.send(client);
                    }
                    continue;
                }
                let server = TcpStream::connect(&target).expect("reach the S3 server");
                let copy = |stream: &TcpStream| stream.try_clone().expect("clone a stream");
                peers
                    .lock()
                    .expect("peer list")
                    .extend([copy(&client), copy(&server)]);
                for (mut from, mut to) in [(copy(&client), copy(&server)), (server, client)] {
                    std::thread::spawn(move || {
                        let _ = std::io::copy(&mut from, &mut to);
                        let _ = to.shutdown(Shutdown::Write);
                    });
                }
            }
        });
        link
    }

    fn cut(&self) {
        self.open.store(false, Ordering::SeqCst);
        for peer in self.peers.lock().expect("peer list").drain(..) {
            let _ = peer.shutdown(Shutdown::Both);
        }
    }
}

/// One CLI client. Unmounts even when an assertion fails.
struct Client {
    root: PathBuf,
    volume: String,
    mounted: bool,
}

impl Client {
    fn new(root: PathBuf, volume: &str) -> Self {
        std::fs::create_dir_all(root.join("mnt")).expect("create the mount parent");
        Self {
            root,
            volume: volume.to_owned(),
            mounted: false,
        }
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_studiofs"));
        command
            .env("STUDIOFS_CLIENT_ROOT", self.root.join("client"))
            .env("STUDIOFS_E2E_DISABLE_DASHBOARD", "1")
            .env("STUDIOFS_PG_CHECKPOINT_MAX_VERSION_LAG", "1")
            .stdin(Stdio::null());
        command
    }

    fn run(&self, args: &[&str]) -> Output {
        self.command().args(args).output().expect("run studiofs")
    }

    fn expect(&self, args: &[&str]) -> String {
        let output = self.run(args);
        let text = text(&output);
        assert!(output.status.success(), "{} failed: {text}", args[0]);
        text
    }

    fn mount(&mut self) {
        let parent = self.root.join("mnt");
        let cache = self.root.join("cache");
        self.mounted = true;
        self.expect(&[
            "mount",
            &self.volume,
            parent.to_str().unwrap(),
            "--detach",
            "--cache-dir",
            cache.to_str().unwrap(),
        ]);
    }

    fn umount(&mut self) {
        if std::mem::take(&mut self.mounted) {
            let path = self.path("");
            let _ = self.run(&["umount", path.trim_end_matches('/')]);
        }
    }

    fn path(&self, name: &str) -> String {
        let root = self.root.join("mnt").join(&self.volume);
        root.join(name).to_str().unwrap().to_owned()
    }

    fn connect(&self, name: &str, source: &Source, secret: &str) -> Output {
        let mut child = self
            .command()
            .args(["byos-connect", &self.path(name)])
            .args(["--endpoint", &source.endpoint, "--bucket", &source.bucket])
            .args(["--prefix", &source.prefix, "--credentials-file", "-"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("run byos-connect");
        let mut stdin = child.stdin.take().expect("piped stdin");
        // A refusal before credentials are read closes the pipe.
        let _ = writeln!(stdin, "{}\n{secret}", source.access);
        drop(stdin);
        child.wait_with_output().expect("wait for byos-connect")
    }

    fn status(&self) -> String {
        self.expect(&["status", &self.volume])
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        self.umount();
    }
}

struct Source {
    endpoint: String,
    bucket: String,
    prefix: String,
    access: String,
}

fn files_under(root: &Path, visit: &mut impl FnMut(&Path)) {
    for entry in std::fs::read_dir(root).into_iter().flatten().flatten() {
        let kind = entry.file_type().expect("file type");
        if kind.is_dir() {
            files_under(&entry.path(), visit);
        } else if kind.is_file() {
            visit(&entry.path());
        }
    }
}

fn initialized_pair(root: &Path, volume: &str, metadata: &str) -> (Client, Client) {
    let endpoint = required_env("STUDIOFS_S3_ENDPOINT");
    let bucket = required_env("STUDIOFS_S3_BUCKET");
    let access = required_env("STUDIOFS_S3_ACCESS_KEY");
    let secret = required_env("STUDIOFS_S3_SECRET_KEY");
    let a = Client::new(root.join("a"), volume);
    let b = Client::new(root.join("b"), volume);
    a.expect(&[
        "init",
        volume,
        "--endpoint",
        &endpoint,
        "--bucket",
        &bucket,
        "--access-key",
        &access,
        "--secret-key",
        &secret,
        "--meta",
        metadata,
    ]);

    (a, b)
}

fn activated_pair(
    root: &Path,
    volume: &str,
    metadata: &str,
    runtime: &tokio::runtime::Runtime,
    source: &Source,
) -> (Client, Client) {
    let (mut a, mut b) = initialized_pair(root, volume, metadata);
    let secret = required_env("STUDIOFS_S3_SECRET_KEY");
    let mut databases = Vec::new();
    files_under(&a.root.join("client"), &mut |path| {
        if path.extension().is_some_and(|ext| ext == "db") {
            databases.push(path.to_owned());
        }
    });
    let format = databases
        .iter()
        .find_map(|path| RedbMetaEngine::open(path).ok()?.get_format_info().ok())
        .expect("the client database names the shared volume");

    // An ordinary volume refuses before the source or the keys matter.
    a.mount();
    let refused = a.connect("footage", source, &secret);
    assert!(!refused.status.success());
    assert!(text(&refused).contains("not enabled"), "{}", text(&refused));
    // Activation needs a checkpoint, and only a mount publishes the first one.
    std::fs::create_dir(a.path("tree")).expect("create a future attachment parent");
    std::fs::create_dir(a.path("neighbour")).expect("create a neighbour");

    eventually("the mount publishes a checkpoint", || {
        runtime
            .block_on(attachments::attachment_checkpoint_published(
                metadata, &format,
            ))
            .expect("inspect the disposable volume")
    });
    a.umount();
    runtime
        .block_on(attachments::activate_attachments(metadata, &format))
        .expect("activate the disposable volume");

    b.expect(&["discover", volume, "--meta", metadata]);
    a.mount();
    b.mount();
    (a, b)
}

fn mounted_contract(metadata: &str) {
    let temp = studiofs_test_support::workspace_target_tempdir("byos-mounted-");
    let volume = format!("byos-{}", Uuid::new_v4().simple());
    let (endpoint, bucket) = (
        required_env("STUDIOFS_S3_ENDPOINT"),
        required_env("STUDIOFS_S3_BUCKET"),
    );
    let (access, secret) = (
        required_env("STUDIOFS_S3_ACCESS_KEY"),
        required_env("STUDIOFS_S3_SECRET_KEY"),
    );
    let runtime = tokio::runtime::Runtime::new().expect("build a runtime");

    let link = Link::new(&endpoint);
    let source = Source {
        endpoint: link.endpoint.clone(),
        bucket: bucket.clone(),
        prefix: format!("source-{volume}/"),
        access: access.clone(),
    };
    let objects = studiofs_data::http::s3_operator(
        S3::default()
            .endpoint(&endpoint)
            .region("us-east-1")
            .bucket(&bucket)
            .root(&source.prefix)
            .access_key_id(&access)
            .secret_access_key(&secret),
    )
    .expect("configure the fixture source");
    let clip: Vec<u8> = (0..3_000_000_u32).map(|n| (n % 251) as u8).collect();
    runtime.block_on(async {
        objects.write("clip.mov", clip.clone()).await.expect("put");
        objects.write("day1/note.txt", "take 4").await.expect("put");
    });

    let (mut a, mut b) = activated_pair(temp.path(), &volume, metadata, &runtime, &source);
    std::fs::write(a.path("neighbour/kept.txt"), "kept").expect("write a neighbour");

    // Refusals leave the path free and no attachment behind.
    let wrong = a.connect("footage", &source, "wrong-secret-marker");
    assert!(!wrong.status.success());
    let occupied = a.connect("neighbour", &source, &secret);
    assert!(
        text(&occupied).contains("already exists"),
        "{}",
        text(&occupied)
    );
    for output in [&wrong, &occupied] {
        assert!(!text(output).contains(&secret) && !text(output).contains("wrong-secret"));
    }
    assert!(!Path::new(&a.path("footage")).exists());
    assert!(!a.status().contains("BYOS"));

    let connected = a.connect("footage", &source, &secret);
    assert!(connected.status.success(), "{}", text(&connected));
    assert!(!text(&connected).contains(&secret));
    // The other mount converges without a remount and reads real bytes.
    eventually("the peer sees the attachment", || {
        std::fs::read(b.path("footage/day1/note.txt")).is_ok_and(|bytes| bytes == b"take 4")
    });
    for client in [&a, &b] {
        assert_eq!(
            std::fs::read(client.path("footage/clip.mov")).unwrap(),
            clip
        );
        let mut names: Vec<_> = std::fs::read_dir(client.path("footage"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        names.sort();
        assert_eq!(names, ["clip.mov", "day1"]);
        for denied in [
            std::fs::write(client.path("footage/new.txt"), "x"),
            std::fs::remove_file(client.path("footage/clip.mov")),
            std::fs::rename(client.path("footage/clip.mov"), client.path("stolen")),
        ] {
            // The kernel may refuse by mode bits before the mount is asked.
            let code = denied.unwrap_err().raw_os_error();
            assert!(matches!(code, Some(libc::EROFS | libc::EACCES)), "{code:?}");
        }
        for denied in [
            std::fs::remove_dir(client.path("footage")),
            std::fs::rename(client.path("footage"), client.path("moved")),
        ] {
            assert_eq!(denied.unwrap_err().raw_os_error(), Some(libc::EROFS));
        }
        let status = client.status();
        for shown in [
            "BYOS",
            "footage",
            source.prefix.trim_end_matches('/'),
            "credentials=present",
        ] {
            assert!(status.contains(shown), "missing {shown}: {status}");
        }
        assert!(!status.contains(&secret) && !status.contains(&access));
    }

    projection::ancestors(&a, &source, &secret);
    projection::exercise(&a, &b, &runtime, &objects, &link);
    // The source is gone. Any peer can still disconnect it.
    link.cut();
    let started = Instant::now();
    b.expect(&["byos-disconnect", &b.path("footage")]);
    assert!(started.elapsed() < Duration::from_secs(20));
    // Linux may keep a cached name for its one second lifetime.
    for client in [&a, &b] {
        eventually("the attachment disappears", || {
            !Path::new(&client.path("footage")).exists()
        });
    }
    assert!(
        !a.run(&["byos-disconnect", &a.path("footage")])
            .status
            .success()
    );
    for client in [&a, &b] {
        assert!(!client.status().contains("BYOS"));
        eventually("the neighbour stays", || {
            std::fs::read(client.path("neighbour/kept.txt")).is_ok_and(|bytes| bytes == b"kept")
        });
    }
    let original = runtime
        .block_on(objects.read("clip.mov"))
        .expect("original");
    assert_eq!(original.to_vec(), clip);

    a.umount();
    b.umount();
    // The volume's own key equals the source key here and init stores it, so
    // only the logs and the refused secret are meaningful.
    files_under(temp.path(), &mut |path| {
        let bytes = std::fs::read(path).unwrap_or_default();
        let has = |needle: &str| bytes.windows(needle.len()).any(|w| w == needle.as_bytes());
        assert!(!has("wrong-secret-marker"), "refused secret in {path:?}");
        if path.to_string_lossy().contains("/logs/") {
            assert!(!has(&secret), "secret in {path:?}");
        }
    });
    runtime
        .block_on(async { objects.delete_with("/").recursive(true).await })
        .expect("remove the fixture source");
}

#[test]
#[ignore = "requires disposable PostgreSQL and S3 servers and fusermount3"]
fn two_mounts_connect_and_disconnect_over_postgres() {
    mounted_contract(&postgres_dsn());
}

fn postgres_dsn() -> String {
    let raw = required_env("STUDIOFS_TEST_PG_DSN");
    tokio::runtime::Runtime::new()
        .expect("build a runtime")
        .block_on(studiofs_meta::ensure_studiofs_database(&raw))
        .unwrap_or_else(|_| panic!("connect to the PostgreSQL test service"))
        .metadata_dsn
}

#[test]
#[ignore = "requires disposable Valkey and S3 servers and fusermount3"]
fn two_mounts_connect_and_disconnect_over_valkey() {
    mounted_contract(&required_env("STUDIOFS_TEST_REDIS_URL"));
}

#[path = "byos_mounted/replacement.rs"]
mod replacement;
