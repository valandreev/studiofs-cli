//! Keep a real process in the directory without changing the test runner's cwd.
use super::*;
use std::fs::{self, File, Permissions};
use std::io::Read;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, PermissionsExt};

const WITNESS: &str = "STUDIOFS_TEST_CWD_WITNESS";

fn runtime(client: &Client) -> serde_json::Value {
    let output = client.run(&[
        "internal",
        "diagnostics-attach",
        client.path("").trim_end_matches('/'),
    ]);
    assert!(output.status.success(), "failed to query live FUSE metrics");
    let mut data: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    data["runtime_snapshot"].take()
}

fn notifications(client: &Client) -> u64 {
    let data = runtime(client);
    let fuse = &data["write_path"]["fuse_invalidation"];
    assert_eq!(fuse["notify_failures"], 0, "failed kernel notification");
    fuse["notify_latency_count"].as_u64().unwrap()
}

// A published idle snapshot can predate work that is queued or in flight.
// LINK waits for an attribute invalidation receipt on the same FIFO. Use a
// fresh inode outside the observed directory so it cannot coalesce with an
// older request or reconnect a dropped dentry by looking up its path.
fn after_notification(client: &Client, before: u64) {
    eventually("notification before the marker", || {
        notifications(client) > before
    });
    let marker = PathBuf::from(client.path(&format!("marker-{}", Uuid::new_v4())));
    let link = marker.with_extension("link");
    let _held = File::create_new(&marker).unwrap();
    let start = Instant::now();
    fs::hard_link(&marker, &link).unwrap();
    // SessionState::link can also return success after its two-second
    // receipt timeout, with zero attribute TTL. Reject that fallback.
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "inconclusive FUSE receipt"
    );
    // The worker publishes failures for preceding jobs before taking LINK.
    notifications(client);
    fs::remove_file(link).unwrap();
    fs::remove_file(marker).unwrap();
}

// The metadata view can become visible before the invalidation pass has
// handed its work to the adapter. Wait for that pass before queuing LINK.
fn after_peer_apply(client: &Client, before: u64) {
    let applied = runtime(client)["synchronization"]["state"]["pg_sync"]["local_applied_version"]
        .as_u64()
        .unwrap();
    eventually("peer invalidation pass", || {
        runtime(client)["coherence"]["applied_boundary"]
            .as_u64()
            .is_some_and(|n| n >= applied)
    });
    after_notification(client, before);
}

// Command::spawn enters the directory before returning. The child holds that
// dentry until the parent has observed the change and the FUSE receipt.
struct Witness(std::process::Child);

impl Drop for Witness {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn hold(path: &str, git: bool) -> Witness {
    Witness(
        Command::new(std::env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "cwd::ordinary_peer_keeps_working_directory",
                "--nocapture",
            ])
            .env(WITNESS, if git { "git" } else { "cwd" })
            .current_dir(path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    )
}

fn check(mut witness: Witness) -> bool {
    let child = &mut witness.0;
    child.stdin.take().unwrap().write_all(b"!").unwrap();
    let deadline = Instant::now() + CONVERGENCE;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            let mut output = String::new();
            child
                .stdout
                .take()
                .unwrap()
                .read_to_string(&mut output)
                .unwrap();
            return status.success() && output.contains("cwd verified");
        }
        assert!(Instant::now() < deadline, "cwd witness timed out");
        std::thread::park_timeout(Duration::from_millis(20));
    }
}

#[test]
#[ignore = "requires disposable Valkey, S3, git and fusermount3"]
fn ordinary_peer_keeps_working_directory() {
    if let Some(mode) = std::env::var_os(WITNESS) {
        std::io::stdin().read_exact(&mut [0]).unwrap();
        let cwd = std::env::current_dir();
        let git = mode != "git"
            || Command::new("git")
                .args(["status", "--porcelain"])
                .output()
                .unwrap()
                .status
                .success();
        eprintln!(
            "getcwd={:?} git_ok={git}",
            cwd.as_ref().err().map(|e| e.kind())
        );
        assert!(cwd.is_ok() && git);
        println!("cwd verified");
        return;
    }
    let temp = studiofs_test_support::workspace_target_tempdir("ordinary-cwd-");
    let volume = format!("ordinary-{}", Uuid::new_v4().simple());
    let metadata = required_env("STUDIOFS_TEST_REDIS_URL");
    let (mut a, mut b) = initialized_pair(temp.path(), &volume, &metadata);
    b.expect(&["discover", &volume, "--meta", &metadata]);
    a.mount();
    b.mount();
    fs::create_dir(a.path("repo")).unwrap();
    let file = "repo/held";
    fs::write(a.path(file), b"held").unwrap();
    eventually("peer sees file", || Path::new(&b.path(file)).is_file());
    let held = File::open(b.path(file)).unwrap();
    let fd = format!("/proc/self/fd/{}", held.as_raw_fd());
    let original = fs::read_link(&fd).unwrap();
    let mode = (held.metadata().unwrap().mode() & 0o777) ^ 0o040;
    let before = notifications(&b);
    fs::set_permissions(a.path(file), Permissions::from_mode(mode)).unwrap();
    eventually("peer chmod through retained descriptor", || {
        held.metadata().unwrap().mode() & 0o777 == mode
    });
    after_peer_apply(&b, before);
    let visible = fs::read_link(&fd).unwrap() == original;
    eprintln!("retained fd visible={visible}");

    let repo = b.path("repo");
    assert!(
        Command::new("git")
            .args(["init", "-q"])
            .current_dir(&repo)
            .status()
            .unwrap()
            .success()
    );
    let directory = File::open(&repo).unwrap();
    let dirfd = format!("/proc/self/fd/{}", directory.as_raw_fd());
    let witness = hold(&repo, true);
    let before = notifications(&b);
    fs::write(a.path("repo/peer"), b"peer").unwrap();
    // Do not look the directory up by name: that can reconnect a dropped dentry.
    eventually("peer entry via held directory", || {
        fs::read_dir(&dirfd)
            .unwrap()
            .flatten()
            .any(|e| e.file_name() == "peer")
    });
    after_peer_apply(&b, before);
    let cwd = check(witness);
    assert!(visible && cwd, "retained file={visible}, cwd and git={cwd}");
}

pub(super) fn refresh(client: &Client, path: &str) {
    let witness = hold(path, false);
    let before = notifications(client);
    client.expect(&["byos-refresh", path]);
    after_notification(client, before);
    assert!(check(witness), "refresh dropped a live attachment root");
}
