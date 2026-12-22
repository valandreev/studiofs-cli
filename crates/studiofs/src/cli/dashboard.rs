//! `studiofs dashboard`: start or reuse the one dashboard of this client root.
//!
//! A detached process owns the HTTP bridge, so that it outlives the terminal
//! or mount that started it. Mounts start it without a browser and it stays
//! while any of them is active. `<client-root>/dashboard` coordinates:
//!
//! - `service.lock` is held while a process serves. The OS releases it after a crash.
//! - `service.json` names the serving process and its port. The process exits
//!   once the file no longer names it, which is how a launcher replaces an
//!   unresponsive service. A command or tray action also replaces one from
//!   another version; a mount does not.
//! - `launch.lock` serializes launchers with each other and with an idle exit.
use super::utils;
use crate::{
    dashboard::{LocalStatusServer, STATUS_PATH},
    diagnostics::collector::records::{any_mount_active, lock_held, read_record},
};
use anyhow::{Context, Result};
use clap::Args;
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    net::{Ipv4Addr, SocketAddr, TcpStream},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

pub(crate) mod browser;
#[cfg(windows)]
mod detached;
#[cfg(test)]
mod tests;

#[cfg(windows)]
pub(crate) use detached::Child;
#[cfg(unix)]
pub(crate) use std::process::Child;

/// Outside the ephemeral ranges, so the address usually survives a restart.
const DEFAULT_PORT: u16 = 11515;
const VERSION: &str = env!("STUDIOFS_BUILD_VERSION");
/// Only a visible page polls. A tab hidden for a working day must still find
/// its service when it is shown again.
const IDLE_EXIT: Duration = Duration::from_secs(8 * 60 * 60);
const SERVICE_TICK: Duration = Duration::from_millis(500);
/// How often the service looks for mounts, and a mount for the service.
const MOUNT_CHECK: Duration = Duration::from_secs(60);
/// Test drivers create many client roots and check them for open files.
const E2E_DISABLE_ENV: &str = "STUDIOFS_E2E_DISABLE_DASHBOARD";
const LAUNCH_POLL: Duration = Duration::from_millis(50);
/// A running service that does not answer for this long is replaced.
const ANSWER_GRACE: Duration = Duration::from_secs(5);
/// Bounds each launch phase: the launch lock, a replacement and a start.
const LAUNCH_DEADLINE: Duration = Duration::from_secs(15);
const PROBE_TIMEOUT: Duration = Duration::from_secs(1);

/// Open the local dashboard for all volumes known to this computer
///
/// Starts the read-only dashboard, or reuses the running one, and opens it in
/// your browser. It listens only on this computer, needs no password and works
/// without a mounted volume.
#[derive(Debug, Args)]
pub(crate) struct DashboardArgs {}

impl DashboardArgs {
    pub(crate) fn dispatch(&self) -> Result<()> {
        let dashboard = launch(false)?;
        present(&dashboard, browser::open, &mut io::stdout().lock())
    }
}

/// The tray has no terminal, so its problems go to its log.
pub(crate) fn open_from_tray() {
    match launch(false) {
        Ok(dashboard) => {
            tracing::info!(url = %dashboard.url(), "opening the dashboard");
            if let Err(error) = browser::open(&dashboard.url()) {
                tracing::warn!(url = %dashboard.url(), error = %error, "could not open a browser for the dashboard");
            }
        }
        Err(error) => tracing::warn!(error = %format!("{error:#}"), "could not open the dashboard"),
    }
}

/// Whether mounts may start processes that outlive them.
pub(crate) fn started_by_mounts() -> bool {
    std::env::var(E2E_DISABLE_ENV).as_deref() != Ok("1")
}

/// Called once a mount is attached. Returns at once and reports problems only
/// in the log. `mounted` disconnects when the mount ends.
pub(crate) fn keep_while_mounted(mounted: mpsc::Receiver<()>) {
    if !started_by_mounts() {
        return;
    }
    let root = match utils::get_client_root() {
        Ok(root) => root,
        Err(error) => {
            tracing::warn!(error = %format!("{error:#}"), "could not start the dashboard");
            return;
        }
    };
    // Not joined: a slow launch must not delay the unmount. The thread owns
    // nothing of the mount.
    let keeper = thread::Builder::new()
        .name("studiofs-dashboard".into())
        // Mounts of different versions must not take the service from each other.
        .spawn(move || keep(&mounted, &Paths::new(&root), MOUNT_CHECK, || launch(true)));
    if let Err(error) = keeper {
        tracing::warn!(%error, "could not start the dashboard");
    }
}

/// Starts or reuses the service, then starts it again whenever none is left.
/// A service manager can stop it together with the mount that started it.
fn keep(
    mounted: &mpsc::Receiver<()>,
    paths: &Paths,
    check: Duration,
    launch: impl Fn() -> Result<Dashboard>,
) {
    let mut warned = false;
    loop {
        match launch() {
            Ok(dashboard) => {
                tracing::info!(url = %dashboard.url(), "dashboard available");
                warned = false;
            }
            // A lasting problem must not fill the log of the mount.
            Err(error) if !warned => {
                tracing::warn!(error = %format!("{error:#}"), "could not start the dashboard; the mount is not affected");
                warned = true;
            }
            Err(_) => {}
        }
        loop {
            match mounted.recv_timeout(check) {
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => return,
            }
            if lock_held(&paths.record) == Some(false) {
                break;
            }
        }
    }
}

fn present(
    dashboard: &Dashboard,
    open: impl FnOnce(&str) -> Result<()>,
    out: &mut impl Write,
) -> Result<()> {
    let url = dashboard.url();
    writeln!(out, "StudioFS dashboard: {url}")?;
    if dashboard.moved {
        writeln!(
            out,
            "Port {DEFAULT_PORT} is not available, so the dashboard uses port {}.",
            dashboard.port
        )?;
    }
    if let Err(error) = open(&url) {
        writeln!(
            out,
            "Could not open a browser: {error:#}\nOpen the address above on this computer."
        )?;
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
struct Dashboard {
    port: u16,
    /// This launch started the service, but not on its usual port.
    moved: bool,
}

impl Dashboard {
    fn url(&self) -> String {
        format!("http://127.0.0.1:{}/", self.port)
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct Service {
    instance: String,
    pid: u32,
    port: u16,
    version: String,
}

fn launch(any_version: bool) -> Result<Dashboard> {
    let root = utils::get_client_root()?;
    Launcher {
        paths: Paths::new(&root),
        version: VERSION,
        any_version,
        port: DEFAULT_PORT,
        start: || start_background(&root, "dashboard-service", "dashboard"),
    }
    .launch()
}

pub(crate) fn serve() -> Result<()> {
    serve_root(&utils::get_client_root()?, DEFAULT_PORT, VERSION, IDLE_EXIT)
}

struct Paths {
    dir: PathBuf,
    record: PathBuf,
}

impl Paths {
    fn new(root: &Path) -> Self {
        let dir = root.join("dashboard");
        Self {
            record: dir.join("service.json"),
            dir,
        }
    }

    fn service(&self) -> Option<Service> {
        serde_json::from_value(read_record(&self.record)?).ok()
    }

    fn retire(&self) -> io::Result<()> {
        match fs::remove_file(&self.record) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
            _ => Ok(()),
        }
    }

    fn open_lock(&self, name: &str) -> io::Result<File> {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.dir.join(name))
    }
}

struct Launcher<'a, Start> {
    paths: Paths,
    version: &'a str,
    /// Keep a service of another version if it answers.
    any_version: bool,
    port: u16,
    start: Start,
}

impl<Start: FnOnce() -> Result<Child>> Launcher<'_, Start> {
    fn launch(self) -> Result<Dashboard> {
        let paths = &self.paths;
        fs::create_dir_all(&paths.dir)
            .with_context(|| format!("create dashboard directory '{}'", paths.dir.display()))?;
        let _launch = self.lock()?;
        if let Some(service) = self.running()? {
            return Ok(Dashboard {
                port: service.port,
                moved: false,
            });
        }
        let mut child = (self.start)().context("start the dashboard process")?;
        let deadline = Instant::now() + LAUNCH_DEADLINE;
        loop {
            if let Some(service) = paths.service()
                && service.pid == child.id()
                && answers(service.port)
            {
                // The starter can outlive the service and must not keep it as a
                // zombie. Unlike `thread::spawn`, a failure here does not panic.
                let _ = thread::Builder::new().spawn(move || child.wait());
                return Ok(Dashboard {
                    port: service.port,
                    moved: service.port != self.port,
                });
            }
            if let Some(status) = child.try_wait()? {
                anyhow::bail!(
                    "the dashboard process stopped during startup ({status}). See the dashboard log in the StudioFS logs directory"
                );
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                anyhow::bail!("the dashboard did not start in time. Try again");
            }
            thread::sleep(LAUNCH_POLL);
        }
    }

    fn lock(&self) -> Result<File> {
        let lock = self.paths.open_lock("launch.lock")?;
        let deadline = Instant::now() + LAUNCH_DEADLINE;
        loop {
            match lock.try_lock() {
                Ok(()) => return Ok(lock),
                Err(fs::TryLockError::WouldBlock) if Instant::now() < deadline => {
                    thread::sleep(LAUNCH_POLL);
                }
                Err(fs::TryLockError::WouldBlock) => {
                    anyhow::bail!("another dashboard launch is still in progress. Try again")
                }
                Err(fs::TryLockError::Error(error)) => {
                    return Err(error).context("lock the dashboard launch");
                }
            }
        }
    }

    /// `None` once no process serves this client root. A record alone proves
    /// nothing: only the lock shows that its process is still running.
    fn running(&self) -> Result<Option<Service>> {
        let paths = &self.paths;
        let started = Instant::now();
        let mut pid = None;
        loop {
            match lock_held(&paths.record) {
                Some(false) => return Ok(None),
                Some(true) => {}
                None => anyhow::bail!(
                    "cannot tell whether the dashboard is running: '{}' is not accessible",
                    paths.record.with_extension("lock").display()
                ),
            }
            let service = paths.service();
            pid = service.as_ref().map(|service| service.pid).or(pid);
            let other_version = match service {
                Some(service) if !self.any_version && service.version != self.version => true,
                Some(service) if answers(service.port) => return Ok(Some(service)),
                _ => false,
            };
            if other_version || started.elapsed() >= ANSWER_GRACE {
                paths.retire().context("replace the running dashboard")?;
            }
            if started.elapsed() >= LAUNCH_DEADLINE {
                let pid = pid.map_or_else(String::new, |pid| format!(" (PID {pid})"));
                anyhow::bail!(
                    "the running dashboard process{pid} does not respond and did not stop. End that process and try again"
                );
            }
            thread::sleep(LAUNCH_POLL);
        }
    }
}

/// Any other method is refused without collecting a report, so one slow mount
/// cannot make a healthy service look unresponsive.
fn answers(port: u16) -> bool {
    let reply = || -> io::Result<Vec<u8>> {
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
        let mut stream = TcpStream::connect_timeout(&address, PROBE_TIMEOUT)?;
        stream.set_read_timeout(Some(PROBE_TIMEOUT))?;
        stream.set_write_timeout(Some(PROBE_TIMEOUT))?;
        write!(
            stream,
            "OPTIONS {STATUS_PATH} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n"
        )?;
        let mut reply = Vec::new();
        stream.take(4096).read_to_end(&mut reply)?;
        Ok(reply)
    };
    reply().is_ok_and(|reply| String::from_utf8_lossy(&reply).contains("\"api_version\""))
}

/// Runs an internal command in a process that outlives this one. `log` names its
/// log file.
pub(crate) fn start_background(root: &Path, action: &str, log: &str) -> Result<Child> {
    let mut command = Command::new(std::env::current_exe()?);
    command
        .args(["internal", action])
        .env(utils::CLIENT_ROOT_ENV, root)
        // A detached mount has its own log settings in the environment.
        .env("STUDIOFS_DAEMON_LOG_STEM", log)
        .env("STUDIOFS_DAEMON_LOG_DIR", root.join("logs"))
        // An inherited directory inside a volume would block its unmount.
        .current_dir(root)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    spawn_detached(&mut command)
}

pub(crate) fn spawn_detached(command: &mut Command) -> Result<Child> {
    #[cfg(unix)]
    {
        close_descriptors_on_exec().context("keep open files out of the dashboard process")?;
        super::mount::detach_process(command)?;
        Ok(command.spawn()?)
    }
    #[cfg(windows)]
    Ok(detached::spawn(command)?)
}

/// The service outlives its starter and must not keep anything of it open.
/// libfuse leaves the socket of its unmount helper inheritable: while a copy is
/// open, the volume of a killed mount stays attached.
#[cfg(unix)]
fn close_descriptors_on_exec() -> io::Result<()> {
    let open = if cfg!(target_os = "linux") {
        "/proc/self/fd"
    } else {
        "/dev/fd"
    };
    for entry in fs::read_dir(open)? {
        let name = entry?.file_name();
        let Some(fd) = name.to_str().and_then(|name| name.parse::<i32>().ok()) else {
            continue;
        };
        if fd > libc::STDERR_FILENO {
            // SAFETY: changes one flag. A descriptor closed since the listing
            // only gives an error.
            unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) };
        }
    }
    Ok(())
}

fn serve_root(root: &Path, port: u16, version: &str, idle_exit: Duration) -> Result<()> {
    let paths = Paths::new(root);
    fs::create_dir_all(&paths.dir)?;
    let lock = paths.open_lock("service.lock")?;
    anyhow::ensure!(
        utils::acquire_lock_file_after_probes(&lock, thread::sleep)?,
        "a dashboard is already running for this client root"
    );
    paths.retire()?;
    crate::runtime_bridge::block_on(async {
        let server = match LocalStatusServer::start(root.to_owned(), port).await {
            Ok(server) => server,
            Err(error) => {
                tracing::warn!(port, %error, "dashboard port is not available; using a free one");
                LocalStatusServer::start(root.to_owned(), 0).await?
            }
        };
        let service = Service {
            instance: uuid::Uuid::new_v4().to_string(),
            pid: std::process::id(),
            port: server.address().port(),
            version: version.to_owned(),
        };
        utils::write_json_file_atomically(&paths.record, &service)?;
        tracing::info!(address = %server.address(), "dashboard started");
        let mounts = utils::mounts_dir_in_client_root(root);
        let mount_check = MOUNT_CHECK.min(idle_exit);
        let mut mounts_checked = Instant::now();
        // Held until the service lock is free, so that no launcher can pick up
        // a service that has just decided to exit.
        let _launch = loop {
            tokio::time::sleep(SERVICE_TICK).await;
            if paths
                .service()
                .is_none_or(|current| current.instance != service.instance)
            {
                tracing::info!("dashboard replaced");
                break None;
            }
            // The idle period starts when the last mount ends.
            if mounts_checked.elapsed() >= mount_check {
                mounts_checked = Instant::now();
                if any_mount_active(&mounts) {
                    server.keep_alive();
                }
            }
            if server.idle_for() >= idle_exit {
                let launch = paths.open_lock("launch.lock")?;
                // A mount that attaches after this check waits for the launch
                // lock and then starts a new service.
                if launch.try_lock().is_ok()
                    && server.idle_for() >= idle_exit
                    && !any_mount_active(&mounts)
                {
                    tracing::info!("dashboard not in use; stopping");
                    paths.retire()?;
                    break Some(launch);
                }
            }
        };
        server.stop().await;
        drop(lock);
        Ok(())
    })
}
