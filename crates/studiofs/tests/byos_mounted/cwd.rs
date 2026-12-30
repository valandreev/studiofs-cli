//! Keep a real process in the directory without changing the test runner's cwd.
use super::*;
use std::fs::{self, File, Permissions};
use std::io::Read;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, PermissionsExt};

const WITNESS: &str = "STUDIOFS_TEST_CWD_WITNESS";

fn notifications(client: &Client) -> Option<u64> {
    let output = client.run(&[
        "internal",
        "diagnostics-attach",
        client.path("").trim_end_matches('/'),
    ]);
    assert!(output.status.success(), "failed to query live FUSE metrics");
    let data: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let fuse = &data["runtime_snapshot"]["write_path"]["fuse_invalidation"];
    if fuse["queue_depth"] == 0 && fuse["notification_in_flight"] == false {
        return Some(
            fuse["notify_latency_count"].as_u64().unwrap()
                - fuse["notify_failures"].as_u64().unwrap(),
        );
    }
    None
}

fn baseline(client: &Client) -> u64 {
    let mut n = None;
    eventually("idle notification worker", || {
        n = notifications(client);
        n.is_some()
    });
    n.unwrap()
}

fn after_notification(client: &Client, before: u64) {
    eventually("kernel notification completed after peer apply", || {
        notifications(client).is_some_and(|n| n > before)
    });
}

// Command::spawn enters the directory before returning. The child holds that
// dentry until the parent has observed the change and the idle FUSE worker.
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
    let before = baseline(&b);
    fs::set_permissions(a.path(file), Permissions::from_mode(mode)).unwrap();
    eventually("peer chmod through retained descriptor", || {
        held.metadata().unwrap().mode() & 0o777 == mode
    });
    after_notification(&b, before);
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
    let before = baseline(&b);
    fs::write(a.path("repo/peer"), b"peer").unwrap();
    // Do not look the directory up by name: that can reconnect a dropped dentry.
    eventually("peer entry via held directory", || {
        fs::read_dir(&dirfd)
            .unwrap()
            .flatten()
            .any(|e| e.file_name() == "peer")
    });
    after_notification(&b, before);
    let cwd = check(witness);
    assert!(visible && cwd, "retained file={visible}, cwd and git={cwd}");
}

pub(super) fn refresh(client: &Client, path: &str) {
    let witness = hold(path, false);
    let before = baseline(client);
    client.expect(&["byos-refresh", path]);
    after_notification(client, before);
    assert!(check(witness), "refresh dropped a live attachment root");
}
