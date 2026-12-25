//! The one process that shows the icon for all mounts of this client root.
//!
//! Every mount asks for it once its native mount is attached. It belongs to no
//! mount, so the first one can end or crash while the icon stays. It holds
//! `<client-root>/tray/icon.lock` and exits after the last mount.
use crate::{
    cli::{
        CommandExit,
        dashboard::{Child, start_background, started_by_mounts},
        utils,
    },
    diagnostics::collector::{
        is_snapshot,
        records::{lock_held, read_record},
    },
};
use anyhow::{Context, Result};
use serde_json::Value;
use std::{
    fs::{self, File},
    io,
    path::{Path, PathBuf},
    sync::mpsc,
    thread,
    time::Duration,
};

/// How often a mount looks for the helper. A service manager can stop the helper
/// together with the mount that started it.
const HELPER_CHECK: Duration = Duration::from_secs(60);

/// The helper cannot show an icon in this session, so a mount must not try again.
/// Not 1: a crash, a lost desktop and the Windows Task Manager can also give that.
pub(super) const NO_DESKTOP: CommandExit = CommandExit {
    code: 69,
    label: "no desktop for the tray icon",
};

/// Called once a mount is attached. Returns at once and reports problems only
/// in the log. `mounted` disconnects when the mount ends.
pub(crate) fn keep_while_mounted(mounted: mpsc::Receiver<()>) {
    if !started_by_mounts() {
        return;
    }
    let root = match utils::get_client_root() {
        Ok(root) => root,
        Err(error) => {
            tracing::warn!(error = %format!("{error:#}"), "could not start the tray icon");
            return;
        }
    };
    // Not joined: the thread owns nothing of the mount and must not delay it.
    let keeper = thread::Builder::new()
        .name("studiofs-tray".into())
        .spawn(move || {
            keep(&mounted, &lock_path(&root), HELPER_CHECK, || {
                start_background(&root, "tray", "tray")
            });
        });
    if let Err(error) = keeper {
        tracing::warn!(%error, "could not start the tray icon");
    }
}

fn keep(
    mounted: &mpsc::Receiver<()>,
    lock: &Path,
    check: Duration,
    start: impl Fn() -> Result<Child>,
) {
    let mut helper: Option<Child> = None;
    loop {
        // Several mounts can start one at the same time. All but one exit at once.
        if helper.is_none() && lock_held(lock) == Some(false) {
            match start() {
                Ok(child) => helper = Some(child),
                Err(error) => {
                    tracing::warn!(error = %format!("{error:#}"), "could not start the tray icon; the mount is not affected");
                    return;
                }
            }
        }
        match mounted.recv_timeout(check) {
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => return,
        }
        match helper.as_mut().map(Child::try_wait) {
            None | Some(Ok(None)) => {}
            // Finished, crashed, killed or disconnected from its desktop.
            Some(Ok(Some(status))) if status.code() != Some(NO_DESKTOP.code.into()) => {
                helper = None;
            }
            Some(result) => {
                tracing::debug!(?result, "no tray icon; the mount is not affected");
                return;
            }
        }
    }
}

fn lock_path(root: &Path) -> PathBuf {
    root.join("tray").join(lock_name())
}

#[cfg(not(windows))]
fn lock_name() -> String {
    "icon.lock".into()
}

/// A mount outside the desktop session, for example of a scheduled task, must not
/// take the icon away from the desktop.
#[cfg(windows)]
fn lock_name() -> String {
    use windows::Win32::System::RemoteDesktop::ProcessIdToSessionId;
    let mut session = 0;
    // SAFETY: `session` outlives the call.
    match unsafe { ProcessIdToSessionId(std::process::id(), &raw mut session) } {
        Ok(()) => format!("icon-{session}.lock"),
        Err(_) => "icon.lock".into(),
    }
}

/// The right to show the icon.
pub(super) struct Ownership {
    lock: File,
    mounts: PathBuf,
}

impl Ownership {
    /// `None` while another helper shows the icon.
    pub(super) fn acquire(root: &Path) -> Result<Option<Self>> {
        let path = lock_path(root);
        let dir = path.parent().unwrap_or(root);
        utils::create_private_dir_all(dir)
            .with_context(|| format!("create tray directory '{}'", dir.display()))?;
        let lock = utils::open_private_lock(&path)
            .with_context(|| format!("open tray lock '{}'", path.display()))?;
        let ownership = Self {
            lock,
            mounts: utils::mounts_dir_in_client_root(root),
        };
        Ok(ownership.lock()?.then_some(ownership))
    }

    fn lock(&self) -> Result<bool> {
        utils::acquire_lock_file_after_probes(&self.lock, thread::sleep)
    }

    /// Call after the last mount, with the icon removed. True if a mount started
    /// meanwhile and this helper must show the icon again.
    ///
    /// A mount holds its own lock before it looks at this one. So it either sees
    /// this lock free and starts a helper, or is found here.
    pub(super) fn retain(&self) -> Result<bool> {
        self.lock.unlock()?;
        Ok(!active_mounts(&self.mounts).is_empty() && self.lock()?)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct ActiveMount {
    lock: PathBuf,
    /// Volume and process, unless the record is not readable.
    pub(super) owner: Option<(String, u32)>,
    pub(super) starting: bool,
}

/// Every mount holds its lifecycle lock until it exits. What cannot be read
/// counts as active. Snapshot mounts accept no changes and have no icon.
pub(super) fn active_mounts(mounts: &Path) -> Vec<ActiveMount> {
    let unknown = |lock: &Path| ActiveMount {
        lock: lock.into(),
        owner: None,
        starting: false,
    };
    let entries = match fs::read_dir(mounts) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Vec::new(),
        Err(_) => return vec![unknown(mounts)],
    };
    entries
        .filter_map(|entry| {
            let Ok(entry) = entry else {
                return Some(unknown(mounts));
            };
            let lock = entry.path();
            if lock.extension().is_none_or(|extension| extension != "lock")
                || lock_held(&lock) == Some(false)
            {
                return None;
            }
            let Some(raw) = read_record(&lock.with_extension("json")) else {
                return Some(unknown(&lock));
            };
            if is_snapshot(&raw) || is_snapshot(&raw["diagnostics"]) {
                return None;
            }
            // Newer clients can add lifecycle states.
            let Some(record) = serde_json::from_value::<utils::MountRecordInfo<Value>>(raw)
                .ok()
                .filter(|record| utils::validate_volume_name(&record.volume).is_ok())
            else {
                return Some(unknown(&lock));
            };
            Some(ActiveMount {
                lock,
                starting: record.status == serde_json::json!(utils::MountRecordStatus::Starting),
                owner: Some((record.volume, record.pid)),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        process::{Command, Stdio},
        sync::atomic::{AtomicUsize, Ordering},
        time::Instant,
    };

    const LONG: Duration = Duration::from_secs(20);
    const FIXTURE_EXIT: &str = "STUDIOFS_TEST_TRAY_HELPER_EXIT";

    struct Root(tempfile::TempDir);

    impl Root {
        fn new() -> Self {
            Self(studiofs_test_support::workspace_target_tempdir("tray-"))
        }

        fn path(&self) -> &Path {
            self.0.path()
        }

        fn active(&self) -> Vec<String> {
            let mut names: Vec<_> = active_mounts(&self.path().join("mounts"))
                .into_iter()
                .map(|mount| mount.owner.map_or("unknown".into(), |(volume, _)| volume))
                .collect();
            names.sort();
            names
        }

        /// Holds the lifecycle lock of a mount, as its process does until it exits.
        fn mount(&self, volume: &str) -> File {
            self.mount_with(&utils::MountRecordInfo {
                pid: 1,
                volume: volume.into(),
                mount_point: format!("/mnt/{volume}"),
                status: utils::MountRecordStatus::Live,
                ..Default::default()
            })
        }

        fn mount_with(&self, record: &utils::MountRecordInfo) -> File {
            let mounts = self.path().join("mounts");
            fs::create_dir_all(&mounts).unwrap();
            let path =
                |ext| utils::mount_record_path_in_mounts_dir(&mounts, &record.mount_point, ext);
            let lock = File::create(path("lock")).unwrap();
            lock.lock().unwrap();
            fs::write(path("json"), serde_json::to_vec(record).unwrap()).unwrap();
            lock
        }
    }

    #[cfg(unix)]
    #[test]
    fn private_state_tray_creates_private_client_directories_and_lock() {
        use std::os::unix::fs::PermissionsExt;

        let temp = Root::new();
        let root = temp.path().join("client");
        let _ownership = Ownership::acquire(&root).unwrap().unwrap();
        let mode = |path: &Path| fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!((mode(&root), mode(&root.join("tray"))), (0o700, 0o700));
        assert_eq!(mode(&lock_path(&root)), 0o600);
    }

    /// Like the exit of the mount process. A child that another test starts at this
    /// moment can hold a copy of the file, so closing it is not enough.
    fn unmount(lock: &File) {
        lock.unlock().unwrap();
    }

    fn wait(what: &str, done: impl Fn() -> bool) {
        let deadline = Instant::now() + LONG;
        while !done() {
            assert!(Instant::now() < deadline, "{what}");
            thread::sleep(Duration::from_millis(5));
        }
    }

    /// The lifecycle of a helper, with a counter in place of the icon.
    fn helper(root: &Path, icons: &AtomicUsize, most: &AtomicUsize) -> bool {
        let Some(ownership) = Ownership::acquire(root).unwrap() else {
            return false;
        };
        loop {
            most.fetch_max(icons.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
            while !active_mounts(&root.join("mounts")).is_empty() {
                thread::sleep(Duration::from_millis(5));
            }
            icons.fetch_sub(1, Ordering::SeqCst);
            if !ownership.retain().unwrap() {
                return true;
            }
        }
    }

    #[test]
    fn simultaneous_mounts_share_one_icon_that_survives_the_first() {
        let root = Root::new();
        let (icons, most) = (AtomicUsize::new(0), AtomicUsize::new(0));
        let mounts = [root.mount("first"), root.mount("second")];
        thread::scope(|scope| {
            let helpers: Vec<_> = (0..4)
                .map(|_| scope.spawn(|| helper(root.path(), &icons, &most)))
                .collect();
            wait("only one helper stays", || {
                helpers.iter().filter(|helper| helper.is_finished()).count() == 3
            });
            assert_eq!(icons.load(Ordering::SeqCst), 1);

            // The first mount ends or crashes: the system releases its lock.
            unmount(&mounts[0]);
            assert_eq!(root.active(), ["second"]);
            assert!(Ownership::acquire(root.path()).unwrap().is_none());
            assert_eq!(icons.load(Ordering::SeqCst), 1);

            unmount(&mounts[1]);
            let owners = helpers
                .into_iter()
                .map(|helper| helper.join().unwrap())
                .filter(|owner| *owner)
                .count();
            assert_eq!(owners, 1);
        });
        assert_eq!(icons.load(Ordering::SeqCst), 0);
        assert_eq!(most.load(Ordering::SeqCst), 1);
        // The lock is free for the next mount.
        assert!(Ownership::acquire(root.path()).unwrap().is_some());
    }

    #[test]
    fn a_mount_that_starts_during_the_last_unmount_keeps_an_icon() {
        let root = Root::new();
        let last = root.mount("last");
        let ownership = Ownership::acquire(root.path()).unwrap().unwrap();
        unmount(&last);
        assert!(root.active().is_empty());
        // This mount still sees the helper and starts none.
        let next = root.mount("next");
        assert_eq!(lock_held(&lock_path(root.path())), Some(true));
        assert!(ownership.retain().unwrap(), "the helper must stay");
        assert_eq!(lock_held(&lock_path(root.path())), Some(true));

        unmount(&next);
        assert!(!ownership.retain().unwrap());
        assert_eq!(lock_held(&lock_path(root.path())), Some(false));

        // If the new mount was faster, its helper has the icon.
        let _mount = root.mount("next");
        let _other = Ownership::acquire(root.path()).unwrap().unwrap();
        assert!(!ownership.lock().unwrap());
    }

    #[test]
    fn only_owned_volume_mounts_are_active() {
        let root = Root::new();
        assert!(root.active().is_empty(), "no volume was ever mounted");
        let kept = root.mount("projects");
        unmount(&root.mount("disconnected"));
        let _snapshot = root.mount_with(&utils::MountRecordInfo {
            volume: "old-state".into(),
            mount_point: "/mnt/old-state".into(),
            cache_path: Some("/client/snapshot-v2/mount-runtime/smount-1/cache".into()),
            ..Default::default()
        });
        assert_eq!(root.active(), ["projects"]);
        unmount(&kept);
        assert!(root.active().is_empty());

        // An owner without a readable record is not an unmount.
        let mounts = root.path().join("mounts");
        let unread = File::create(mounts.join("media.lock")).unwrap();
        unread.lock().unwrap();
        fs::write(mounts.join("media.json"), "{").unwrap();
        assert_eq!(root.active(), ["unknown"]);
    }

    #[test]
    fn a_mount_is_starting_until_its_record_says_otherwise() {
        let root = Root::new();
        let mut record = utils::MountRecordInfo {
            pid: 7,
            volume: "projects".into(),
            mount_point: "/mnt/projects".into(),
            ..Default::default()
        };
        for (status, starting) in [
            (utils::MountRecordStatus::Starting, true),
            (utils::MountRecordStatus::Mounted, false),
            (utils::MountRecordStatus::Failed, false),
        ] {
            record.status = status;
            let _lock = root.mount_with(&record);
            let mounts = active_mounts(&root.path().join("mounts"));
            assert_eq!(mounts.len(), 1);
            assert_eq!(mounts[0].owner, Some(("projects".into(), 7)));
            assert_eq!(mounts[0].starting, starting, "{status}");
        }
    }

    /// Child process of the next tests. Does nothing in an ordinary test run.
    #[test]
    fn helper_exit_fixture() {
        match std::env::var(FIXTURE_EXIT).as_deref() {
            Ok("never") => thread::sleep(LONG),
            Ok(code) => std::process::exit(code.parse().unwrap()),
            Err(_) => {}
        }
    }

    /// This test program in the role of a helper, started as the real one.
    fn fixture(exit: &str) -> Result<Child> {
        let mut command = Command::new(std::env::current_exe()?);
        command
            .args(["--exact", "tray::service::tests::helper_exit_fixture"])
            .env(FIXTURE_EXIT, exit)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        crate::cli::dashboard::spawn_detached(&mut command)
    }

    fn killed_helper() -> Result<Child> {
        let mut child = fixture("never")?;
        child.kill()?;
        Ok(child)
    }

    /// Without this, a fixture that does not run would look like a success.
    #[test]
    fn helper_exit_codes_reach_the_mount() {
        for code in [0, 1, 69, 101] {
            let status = fixture(&code.to_string()).unwrap().wait().unwrap();
            assert_eq!(status.code(), Some(code));
        }
        let killed = killed_helper().unwrap().wait().unwrap();
        assert_eq!(killed.code(), cfg!(windows).then_some(1));
    }

    /// Counts the starts of helpers while a volume is mounted.
    fn starts(root: &Root, start: fn() -> Result<Child>, enough: usize) -> usize {
        let (mounted, unmounted) = mpsc::channel();
        let count = AtomicUsize::new(0);
        thread::scope(|scope| {
            let count = &count;
            let keeper = scope.spawn(move || {
                let lock = lock_path(root.path());
                keep(&unmounted, &lock, Duration::from_millis(20), || {
                    count.fetch_add(1, Ordering::SeqCst);
                    start()
                });
            });
            wait("the keeper starts enough helpers or gives up", || {
                count.load(Ordering::SeqCst) >= enough || keeper.is_finished()
            });
            drop(mounted);
        });
        count.into_inner()
    }

    #[test]
    fn a_mount_replaces_an_ended_helper_until_it_ends_itself() {
        let root = Root::new();
        assert!(starts(&root, || fixture("0"), 3) >= 3, "finished");
        assert!(starts(&root, || fixture("1"), 3) >= 3, "disconnected");
        assert!(starts(&root, || fixture("101"), 3) >= 3, "panicked");
        assert!(starts(&root, killed_helper, 3) >= 3, "killed");
    }

    #[test]
    fn a_mount_without_a_desktop_tries_once() {
        let root = Root::new();
        assert_eq!(starts(&root, || fixture("69"), 2), 1);
        assert_eq!(starts(&root, || anyhow::bail!("no such program"), 2), 1);
    }

    #[test]
    fn a_mount_reuses_the_helper_of_another() {
        let root = Root::new();
        let _owner = Ownership::acquire(root.path()).unwrap().unwrap();
        // One look at the lock, because the mount has already ended.
        let (_, unmounted) = mpsc::channel();
        keep(&unmounted, &lock_path(root.path()), HELPER_CHECK, || {
            panic!("a helper already runs")
        });
    }
}
