use super::*;
use serde_json::Value;
use std::net::TcpListener;

const FIXTURE_ROOT: &str = "STUDIOFS_TEST_DASHBOARD_ROOT";
const FIXTURE_PORT: &str = "STUDIOFS_TEST_DASHBOARD_PORT";
const FIXTURE_VERSION: &str = "STUDIOFS_TEST_DASHBOARD_VERSION";
const FIXTURE_IDLE_MS: &str = "STUDIOFS_TEST_DASHBOARD_IDLE_MS";
const FIXTURE_CALLER: &str = "STUDIOFS_TEST_DASHBOARD_CALLER";
const LONG: Duration = Duration::from_secs(120);

#[cfg(unix)]
#[test]
fn private_state_dashboard_lock_preserves_existing_directory() {
    use std::os::unix::fs::PermissionsExt;

    let root = Root::new();
    let paths = root.paths();
    fs::create_dir(&paths.dir).unwrap();
    fs::set_permissions(&paths.dir, fs::Permissions::from_mode(0o750)).unwrap();
    let lock = paths.open_lock("service.lock").unwrap();
    assert_eq!(lock.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    assert_eq!(
        fs::metadata(paths.dir).unwrap().permissions().mode() & 0o777,
        0o750
    );
}

/// Child process of the other tests. Does nothing in an ordinary test run.
#[test]
fn dashboard_service_fixture() {
    let Some(root) = std::env::var_os(FIXTURE_ROOT) else {
        return;
    };
    let var = |name| std::env::var(name).unwrap();
    serve_root(
        Path::new(&root),
        var(FIXTURE_PORT).parse().unwrap(),
        &var(FIXTURE_VERSION),
        Duration::from_millis(var(FIXTURE_IDLE_MS).parse().unwrap()),
    )
    .unwrap();
}

/// Starts or reuses a service that runs in a process of this test binary.
fn launch_at(
    root: &Path,
    port: u16,
    version: &str,
    idle: Duration,
    any_version: bool,
) -> Result<Dashboard> {
    Launcher {
        paths: Paths::new(root),
        version,
        any_version,
        port,
        start: || {
            let mut command = Command::new(std::env::current_exe()?);
            command
                .args([
                    "--exact",
                    "cli::dashboard::tests::dashboard_service_fixture",
                ])
                .env(FIXTURE_ROOT, root)
                .env(FIXTURE_PORT, port.to_string())
                .env(FIXTURE_VERSION, version)
                .env(FIXTURE_IDLE_MS, idle.as_millis().to_string())
                .stdin(Stdio::null())
                .stdout(Stdio::null());
            spawn_detached(&mut command)
        },
    }
    .launch()
}

struct Root(tempfile::TempDir);

impl Root {
    fn new() -> Self {
        Self(studiofs_test_support::workspace_target_tempdir(
            "dashboard-",
        ))
    }

    fn path(&self) -> &Path {
        self.0.path()
    }

    fn paths(&self) -> Paths {
        Paths::new(self.path())
    }

    fn launch_with(&self, port: u16, version: &str, idle: Duration) -> Result<Dashboard> {
        self.launcher(port, version, idle, false)
    }

    fn launch_for_mount(&self, version: &str) -> Result<Dashboard> {
        self.launcher(0, version, LONG, true)
    }

    fn launcher(
        &self,
        port: u16,
        version: &str,
        idle: Duration,
        any_version: bool,
    ) -> Result<Dashboard> {
        launch_at(self.path(), port, version, idle, any_version)
    }

    fn launch(&self) -> Dashboard {
        self.launch_with(0, "1.0.0", LONG).unwrap()
    }

    fn service(&self) -> Service {
        self.paths().service().expect("published service")
    }

    fn wait_stopped(&self) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while lock_held(&self.paths().record) == Some(true) {
            assert!(Instant::now() < deadline, "the service did not stop");
            thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        let _ = self.paths().retire();
        if !thread::panicking() {
            self.wait_stopped();
        }
    }
}

fn get(port: u16, path: &str) -> String {
    let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\r\n"
    )
    .unwrap();
    let mut reply = String::new();
    stream.read_to_string(&mut reply).unwrap();
    let (head, body) = reply.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");
    body.to_owned()
}

fn status(port: u16) -> Value {
    serde_json::from_str(&get(port, STATUS_PATH)).unwrap()
}

#[test]
fn dashboard_repeated_launches_share_one_service_for_all_volumes() {
    let root = Root::new();
    // No volume exists yet, and concurrent launches agree on one process.
    let ports: Vec<_> = thread::scope(|scope| {
        let launches: Vec<_> = (0..4).map(|_| scope.spawn(|| root.launch().port)).collect();
        launches.into_iter().map(|l| l.join().unwrap()).collect()
    });
    assert!(ports.iter().all(|port| *port == ports[0]), "{ports:?}");
    let first = root.service();
    // The address that launchers open is the page itself, with its assets.
    let page = get(first.port, "/");
    assert!(page.contains("<title>StudioFS Dashboard</title>"), "{page}");
    for asset in ["/dashboard.css", "/dashboard.mjs"] {
        assert!(page.contains(asset), "{asset}");
        assert!(!get(first.port, asset).is_empty(), "{asset}");
    }
    assert_eq!(status(first.port)["volumes"], serde_json::json!([]));

    for name in ["archive", "projects", "media"] {
        let dir = root.path().join("meta").join(name);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join(format!("{name}.db")), b"fixture").unwrap();
    }
    let mounts = root.path().join("mounts");
    fs::create_dir_all(&mounts).unwrap();
    let mut owners = Vec::new();
    for name in ["projects", "media"] {
        let point = format!("/mnt/{name}");
        let path = |ext| utils::mount_record_path_in_mounts_dir(&mounts, &point, ext);
        let lock = File::create(path("lock")).unwrap();
        lock.lock().unwrap();
        owners.push(lock);
        let record = utils::MountRecordInfo {
            pid: std::process::id(),
            volume: name.into(),
            mount_point: point.clone(),
            status: utils::MountRecordStatus::Starting,
            ..Default::default()
        };
        fs::write(path("json"), serde_json::to_vec(&record).unwrap()).unwrap();
    }

    let again = root.launch();
    assert_eq!((again.port, again.moved), (first.port, false));
    assert_eq!(root.service().instance, first.instance);
    // The report is reused for up to a second.
    let deadline = Instant::now() + Duration::from_secs(5);
    let states = loop {
        let report = status(again.port);
        let states: Vec<_> = report["volumes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| format!("{} {}", v["name"], v["state"]).replace('"', ""))
            .collect();
        if !states.is_empty() || Instant::now() >= deadline {
            break states;
        }
        thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(
        states,
        [
            "archive disconnected",
            "media starting",
            "projects starting"
        ]
    );
}

#[test]
fn dashboard_uses_a_free_port_when_the_usual_one_is_taken() {
    let foreign = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let taken = foreign.local_addr().unwrap().port();
    let root = Root::new();
    let dashboard = root.launch_with(taken, "1.0.0", LONG).unwrap();
    assert!(dashboard.moved);
    assert_ne!(dashboard.port, taken);
    assert!(status(dashboard.port)["volumes"].is_array());
    // A later launch finds the service at its actual port.
    let again = root.launch_with(taken, "1.0.0", LONG).unwrap();
    assert_eq!((again.port, again.moved), (dashboard.port, false));
}

#[test]
fn dashboard_ignores_the_record_of_a_dead_service() {
    let root = Root::new();
    let foreign = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let stale = Service {
        instance: "dead".into(),
        pid: 4242,
        port: foreign.local_addr().unwrap().port(),
        version: "1.0.0".into(),
    };
    fs::create_dir_all(root.paths().dir).unwrap();
    utils::write_json_file_atomically(&root.paths().record, &stale).unwrap();
    assert_ne!(root.launch().port, stale.port);
    assert_ne!(root.service().instance, "dead");
}

#[test]
fn dashboard_replaces_a_service_from_another_version() {
    let root = Root::new();
    root.launch();
    let old = root.service();
    let started = Instant::now();
    root.launch_with(0, "1.0.1", LONG).unwrap();
    let new = root.service();
    assert_eq!(new.version, "1.0.1");
    assert_ne!(new.pid, old.pid);
    assert!(!answers(old.port), "the previous service must stop");
    assert!(started.elapsed() < ANSWER_GRACE, "no wait for a timeout");
}

#[test]
fn dashboard_mount_keeps_a_working_service_of_another_version() {
    let root = Root::new();
    root.launch();
    let first = root.service();
    for version in ["1.0.1", "0.9.0"] {
        assert_eq!(root.launch_for_mount(version).unwrap().port, first.port);
        assert_eq!(root.service().instance, first.instance);
    }
    // A command or tray action still brings its own version.
    root.launch_with(0, "1.0.1", LONG).unwrap();
    assert_eq!(root.service().version, "1.0.1");
}

#[test]
fn dashboard_replaces_an_unresponsive_service() {
    let root = Root::new();
    fs::create_dir_all(root.paths().dir).unwrap();
    // Accepts connections in the backlog but never answers.
    let hung = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let lock = root.paths().open_lock("service.lock").unwrap();
    lock.lock().unwrap();
    let record = Service {
        instance: "hung".into(),
        pid: 4242,
        port: hung.local_addr().unwrap().port(),
        version: "1.0.0".into(),
    };
    utils::write_json_file_atomically(&root.paths().record, &record).unwrap();
    thread::scope(|scope| {
        let launch = scope.spawn(|| root.launch());
        let deadline = Instant::now() + LAUNCH_DEADLINE;
        while root.paths().record.exists() {
            assert!(Instant::now() < deadline, "the record was not withdrawn");
            thread::sleep(Duration::from_millis(20));
        }
        drop(lock);
        assert_ne!(launch.join().unwrap().port, record.port);
    });
}

#[test]
fn dashboard_unused_service_exits_and_can_start_again() {
    let root = Root::new();
    root.launch_with(0, "1.0.0", Duration::from_millis(200))
        .unwrap();
    root.wait_stopped();
    assert!(!root.paths().record.exists());
    root.launch();
}

/// Holds the lifecycle lock of a mount, as its process does until it exits.
fn active_mount(root: &Root, name: &str) -> File {
    let mounts = root.path().join("mounts");
    fs::create_dir_all(&mounts).unwrap();
    let lock = File::create(mounts.join(format!("{name}.lock"))).unwrap();
    lock.lock().unwrap();
    lock
}

#[test]
fn dashboard_stays_until_the_last_mount_ends() {
    let root = Root::new();
    let first = active_mount(&root, "projects");
    let second = active_mount(&root, "media");
    root.launch_with(0, "1.0.0", Duration::from_millis(200))
        .unwrap();
    let service = root.service();
    // Longer than several idle periods, without any request.
    let stays = || {
        let until = Instant::now() + 4 * SERVICE_TICK;
        while Instant::now() < until {
            assert_eq!(lock_held(&root.paths().record), Some(true));
            thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(root.service().instance, service.instance);
    };
    stays();
    drop(first);
    stays();
    drop(second);
    // The lock files remain, but nobody holds them.
    root.wait_stopped();
    assert!(!root.paths().record.exists());
}

#[test]
fn dashboard_counts_a_mount_it_cannot_check() {
    let root = Root::new();
    let mounts = root.path().join("mounts");
    assert!(!any_mount_active(&mounts), "no volume was ever mounted");
    let lock = active_mount(&root, "projects");
    assert!(any_mount_active(&mounts));
    drop(lock);
    fs::write(mounts.join("projects.json"), "{}").unwrap();
    assert!(!any_mount_active(&mounts), "a record is only a leftover");
    // Not a file, so its owner cannot be determined.
    fs::create_dir(mounts.join("media.lock")).unwrap();
    assert!(any_mount_active(&mounts));
}

#[test]
fn dashboard_concurrent_mounts_share_and_restore_one_service() {
    let root = Root::new();
    let (root, check) = (&root, Duration::from_millis(50));
    let wait = |what: &str, done: &dyn Fn() -> bool| {
        let deadline = Instant::now() + LAUNCH_DEADLINE;
        while !done() {
            assert!(Instant::now() < deadline, "{what}");
            thread::sleep(Duration::from_millis(20));
        }
    };
    let launches = std::sync::atomic::AtomicUsize::new(0);
    let launches = &launches;
    thread::scope(|scope| {
        let mut mounts = Vec::new();
        for _ in 0..3 {
            let (mounted, unmounted) = mpsc::channel();
            mounts.push(mounted);
            scope.spawn(move || {
                keep(&unmounted, &root.paths(), check, || {
                    let dashboard = root.launch_for_mount("1.0.0");
                    launches.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    dashboard
                });
            });
        }
        wait("every mount has a dashboard", &|| {
            launches.load(std::sync::atomic::Ordering::SeqCst) >= 3
        });
        let first = root.service();
        assert!(answers(first.port));

        // One mount ends and the service stops with it.
        mounts.pop();
        root.paths().retire().unwrap();
        wait("another mount starts it again", &|| {
            root.paths()
                .service()
                .is_some_and(|s| s.instance != first.instance && answers(s.port))
        });
        // The end of the last mounts leaves the service to its idle period.
        mounts.clear();
    });
    assert!(answers(root.service().port));
}

#[test]
fn dashboard_failure_ends_with_the_mount() {
    let root = Root::new();
    let (mounted, unmounted) = mpsc::channel();
    let (failed, failures) = mpsc::channel();
    let paths = root.paths();
    let keeper = thread::spawn(move || {
        keep(&unmounted, &paths, Duration::from_millis(10), || {
            let _ = failed.send(());
            anyhow::bail!("no free port")
        });
    });
    // It is tried again, and only for as long as the volume is mounted.
    for _ in 0..3 {
        failures.recv_timeout(Duration::from_secs(10)).unwrap();
    }
    drop(mounted);
    keeper.join().unwrap();
}

/// libfuse leaves such a socket to its unmount helper, which acts once every
/// copy is closed.
#[cfg(unix)]
#[test]
fn dashboard_service_holds_no_descriptor_of_its_starter() {
    use std::os::{fd::AsRawFd, unix::net::UnixStream};
    let root = Root::new();
    let (mut helper, mount) = UnixStream::pair().unwrap();
    // macOS refuses this once the other end is closed.
    helper
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    // SAFETY: clears a flag of a descriptor that this test owns.
    assert_eq!(
        unsafe { libc::fcntl(mount.as_raw_fd(), libc::F_SETFD, 0) },
        0
    );
    root.launch();
    drop(mount);
    assert_eq!(helper.read(&mut [0]).expect("the service keeps it open"), 0);
    assert!(answers(root.service().port));
}

/// Child processes of the next test: a script that runs a mount, and the mount,
/// which starts the service and ends. Does nothing in an ordinary test run.
#[test]
fn dashboard_caller_fixture() {
    let root = || std::env::var_os(FIXTURE_ROOT).unwrap();
    match std::env::var(FIXTURE_CALLER).as_deref() {
        Ok("script") => assert!(
            caller("mount", Path::new(&root()))
                .status()
                .unwrap()
                .success()
        ),
        Ok("mount") => {
            launch_at(Path::new(&root()), 0, "1.0.0", LONG, true).unwrap();
        }
        _ => {}
    }
}

fn caller(role: &str, root: &Path) -> Command {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "cli::dashboard::tests::dashboard_caller_fixture"])
        .env(FIXTURE_CALLER, role)
        .env(FIXTURE_ROOT, root)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    command
}

/// Whoever captures the output of a script waits until every copy of the pipe
/// is closed. The service outlives the mount and must not hold one.
#[test]
fn dashboard_does_not_hold_the_output_of_a_script_that_ran_a_mount() {
    let root = Root::new();
    let mut script = caller("script", root.path())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut output = script.stdout.take().unwrap();
    let (ended, end) = mpsc::channel();
    thread::spawn(move || {
        let _ = ended.send(output.read_to_end(&mut Vec::new()));
    });
    assert!(script.wait().unwrap().success());
    let end = end.recv_timeout(Duration::from_secs(10));
    assert!(answers(root.service().port), "the service stays");
    end.expect("the service holds the output of the script")
        .unwrap();
}

#[test]
fn dashboard_reports_a_service_that_cannot_start() {
    let root = Root::new();
    let error = Launcher {
        paths: root.paths(),
        version: "1.0.0",
        any_version: false,
        port: 0,
        // Rejected by the test harness, so this child exits with an error.
        start: || {
            spawn_detached(
                Command::new(std::env::current_exe()?)
                    .arg("--not-an-option")
                    .stdout(Stdio::null())
                    .stderr(Stdio::null()),
            )
        },
    }
    .launch()
    .unwrap_err();
    assert!(
        error.to_string().contains("stopped during startup"),
        "{error}"
    );
}

#[test]
fn dashboard_prints_the_local_url_when_no_browser_opens() {
    let output = |moved, result: Result<()>| {
        let mut out = Vec::new();
        let dashboard = Dashboard { port: 4321, moved };
        let open = |url: &str| {
            assert_eq!(url, "http://127.0.0.1:4321/");
            result
        };
        present(&dashboard, open, &mut out).unwrap();
        String::from_utf8(out).unwrap()
    };
    let url = "StudioFS dashboard: http://127.0.0.1:4321/\n";
    assert_eq!(output(false, Ok(())), url);
    let failed = output(false, Err(anyhow::anyhow!("no graphical session")));
    assert!(failed.starts_with(url), "{failed}");
    assert!(failed.contains("Could not open a browser: no graphical session"));
    assert!(output(true, Ok(())).contains("Port 11515 is not available"));
}

#[cfg(unix)]
#[test]
fn dashboard_browser_failure_is_detected() {
    browser::run(&mut Command::new("true")).unwrap();
    assert!(browser::run(&mut Command::new("false")).is_err());
    assert!(browser::run(&mut Command::new("studiofs-no-such-opener")).is_err());
}

#[test]
fn dashboard_command_takes_no_volume() {
    assert!(crate::cli::parse_for_test(&["dashboard"]).is_ok());
    assert!(crate::cli::parse_for_test(&["dashboard", "projects"]).is_err());
    assert!(crate::cli::parse_for_test(&["dashboard", "--host", "0.0.0.0"]).is_err());
}
