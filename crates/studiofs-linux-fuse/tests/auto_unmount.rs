//! Mounted Linux FUSE regression for SFS-1162: a SIGKILLed mount must
//! auto-unmount without leaving a stale `ENOTCONN` mount point behind, and a
//! fresh mount on the same path must succeed without manual `fusermount3`.
//!
//! Run on a Linux host with `/dev/fuse` and `fusermount3`:
//!   cargo test -p studiofs-linux-fuse --test auto_unmount -- --ignored --nocapture --test-threads=1

#![cfg(target_os = "linux")]

use std::ffi::OsString;
use std::fs;
use std::io;
use std::os::unix::ffi::OsStringExt as _;
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const CHILD_MOUNT_ENV: &str = "STUDIOFS_AUTO_UNMOUNT_CHILD_MOUNT_POINT";
const MOUNT_READY_TIMEOUT: Duration = Duration::from_secs(15);
const AUTO_UNMOUNT_TIMEOUT: Duration = Duration::from_secs(5);
const CLEAN_EXIT_TIMEOUT: Duration = Duration::from_secs(15);
const POLL_INTERVAL: Duration = Duration::from_millis(25);

fn decode_mountinfo_path(value: &[u8]) -> PathBuf {
    let mut decoded = Vec::with_capacity(value.len());
    let mut index = 0;
    while index < value.len() {
        if value[index] == b'\\' && index + 3 < value.len() {
            let octal = &value[index + 1..index + 4];
            if octal.iter().all(|byte| matches!(byte, b'0'..=b'7')) {
                let byte = octal
                    .iter()
                    .fold(0u8, |acc, digit| (acc << 3) + (digit - b'0'));
                decoded.push(byte);
                index += 4;
                continue;
            }
        }
        decoded.push(value[index]);
        index += 1;
    }
    PathBuf::from(OsString::from_vec(decoded))
}

fn mountinfo_contains(path: &Path) -> io::Result<bool> {
    let bytes = fs::read("/proc/self/mountinfo")?;
    Ok(bytes.split(|byte| *byte == b'\n').any(|line| {
        let Some(encoded_mount_point) = line
            .split(|byte| *byte == b' ')
            .filter(|field| !field.is_empty())
            .nth(4)
        else {
            return false;
        };
        decode_mountinfo_path(encoded_mount_point)
            .components()
            .eq(path.components())
    }))
}

fn wait_for_mountinfo_state(
    path: &Path,
    expected_mounted: bool,
    timeout: Duration,
    mut child: Option<&mut Child>,
) -> Result<(), String> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(child_proc) = child.as_deref_mut()
            && let Some(status) = child_proc
                .try_wait()
                .map_err(|err| format!("poll child mount process: {err}"))?
        {
            return Err(format!(
                "mount child exited early with {status} while waiting for mounted={expected_mounted}"
            ));
        }
        let mounted =
            mountinfo_contains(path).map_err(|err| format!("read /proc/self/mountinfo: {err}"))?;
        if mounted == expected_mounted {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "timed out after {} ms waiting for {} mounted={expected_mounted} in /proc/self/mountinfo",
                timeout.as_millis(),
                path.display()
            ));
        }
        std::thread::sleep(POLL_INTERVAL);
    }
}

fn wait_for_child_exit(
    child: &mut Child,
    timeout: Duration,
) -> Result<std::process::ExitStatus, String> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child
            .try_wait()
            .map_err(|err| format!("poll child exit: {err}"))?
        {
            return Ok(status);
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Err(format!(
                "child process did not exit within {} ms",
                timeout.as_millis()
            ));
        }
        std::thread::sleep(POLL_INTERVAL);
    }
}

/// Cleans up a child mount process if a test assertion fails before exit.
struct ChildGuard {
    child: Option<Child>,
}

impl ChildGuard {
    fn new(child: Child) -> Self {
        Self { child: Some(child) }
    }

    fn as_mut(&mut self) -> &mut Child {
        self.child.as_mut().expect("child guard still owns child")
    }

    fn id(&self) -> u32 {
        self.child
            .as_ref()
            .expect("child guard still owns child")
            .id()
    }

    fn wait_exit(&mut self, timeout: Duration) -> Result<std::process::ExitStatus, String> {
        let mut child = self.child.take().expect("child guard still owns child");
        wait_for_child_exit(&mut child, timeout)
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take()
            && child.try_wait().ok().flatten().is_none()
        {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// Cleans up any stale mount left behind if an assertion fails.
struct MountTestCleanup {
    mount_point: PathBuf,
}

impl MountTestCleanup {
    fn new(mount_point: PathBuf) -> Self {
        Self { mount_point }
    }
}

impl Drop for MountTestCleanup {
    fn drop(&mut self) {
        if mountinfo_contains(&self.mount_point).unwrap_or(false) {
            let _ = Command::new("fusermount3")
                .args(["-u", "-z", "--"])
                .arg(&self.mount_point)
                .status();
        }
    }
}

fn spawn_mount_child(test_name: &str, mount_point: &Path) -> Child {
    let exe = std::env::current_exe().expect("resolve current test executable");
    let mut cmd = Command::new(exe);
    cmd.args(["--exact", test_name, "--ignored", "--nocapture"])
        .env(CHILD_MOUNT_ENV, mount_point)
        .stdin(Stdio::null())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit());
    // SAFETY: `setsid` is async-signal-safe and isolates the mount child in its
    // own process group, matching `studiofs-e2e` and `--detach` daemons.
    unsafe {
        cmd.pre_exec(|| {
            if libc::setsid() == -1 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    cmd.spawn().expect("spawn Linux FUSE mount child")
}

/// Inspect any `studiofs-auto-unmount` watchdog child of `daemon_pid` and verify
/// it closed all inherited descriptors (no `/dev/fuse`, `_FUSE_COMMFD`, or `redb`
/// leaks) and detached its working directory to `/`.
fn assert_watchdog_fd_and_cwd_hygiene(daemon_pid: u32) {
    let Ok(proc_entries) = fs::read_dir("/proc") else {
        return;
    };
    for entry in proc_entries.flatten() {
        let name = entry.file_name();
        let Some(pid_str) = name.to_str() else {
            continue;
        };
        if !pid_str.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        let Ok(cmdline) = fs::read(entry.path().join("cmdline")) else {
            continue;
        };
        if !cmdline.starts_with(b"studiofs-auto-unmount\0") {
            continue;
        }
        let Ok(stat) = fs::read_to_string(entry.path().join("stat")) else {
            continue;
        };
        let Some(after_comm) = stat.rsplit_once(')') else {
            continue;
        };
        let ppid = after_comm
            .1
            .split_whitespace()
            .nth(1)
            .and_then(|field| field.parse::<u32>().ok());
        if ppid != Some(daemon_pid) {
            continue;
        }
        let cwd = fs::read_link(entry.path().join("cwd")).expect("read watchdog cwd");
        assert_eq!(cwd, Path::new("/"), "watchdog cwd must be /");
        let mut fds: Vec<String> = fs::read_dir(entry.path().join("fd"))
            .expect("list watchdog fds")
            .flatten()
            .map(|fd_entry| {
                let fd_num = fd_entry.file_name().to_string_lossy().into_owned();
                let target = fs::read_link(fd_entry.path())
                    .map(|p| p.display().to_string())
                    .unwrap_or_default();
                format!("{fd_num}->{target}")
            })
            .collect();
        fds.sort();
        assert_eq!(
            fds.len(),
            3,
            "watchdog must hold only stdin pipe and /dev/null stdout/stderr, found: {fds:?}"
        );
        assert!(
            fds.iter()
                .all(|entry| !entry.contains("/dev/fuse") && !entry.contains("socket:")),
            "watchdog must not inherit /dev/fuse or _FUSE_COMMFD: {fds:?}"
        );
    }
}

fn run_mount_child(mount_point: PathBuf) {
    let fixture =
        studiofs_vfs::contract_harness::ContractVfsFixture::new("linux-fuse-auto-unmount")
            .expect("create VFS fixture");
    fixture.start().expect("start VFS fixture");
    let request = studiofs_linux_fuse::LinuxFuseMountRequest::new(
        fixture.vfs(),
        fixture.runtime().handle().clone(),
        mount_point,
        "sfs1162-auto-unmount",
        false,
    );
    studiofs_linux_fuse::mount_with_request(request).expect("serve Linux FUSE mount");
}

#[test]
#[ignore = "requires /dev/fuse and fusermount3 on a Linux host"]
fn mounted_sigkill_auto_unmounts_and_allows_remount() {
    if let Some(mount_point) = std::env::var_os(CHILD_MOUNT_ENV) {
        run_mount_child(PathBuf::from(mount_point));
        return;
    }

    let temp = studiofs_test_support::workspace_target_tempdir("sfs1162-auto-unmount-");
    let mount_point = temp.path().join("mnt");
    fs::create_dir_all(&mount_point).expect("create mount point");
    let mount_point = fs::canonicalize(&mount_point).expect("canonicalize mount point");
    let _cleanup = MountTestCleanup::new(mount_point.clone());

    let mut child1 = ChildGuard::new(spawn_mount_child(
        "mounted_sigkill_auto_unmounts_and_allows_remount",
        &mount_point,
    ));
    wait_for_mountinfo_state(
        &mount_point,
        true,
        MOUNT_READY_TIMEOUT,
        Some(child1.as_mut()),
    )
    .expect("initial mount should appear in /proc/self/mountinfo");
    assert_watchdog_fd_and_cwd_hygiene(child1.id());

    // Exercise mounted I/O and prime kernel root attributes before SIGKILL.
    let probe = mount_point.join("before-kill.txt");
    fs::write(&probe, b"before-sigkill").expect("write through initial mount");
    assert_eq!(
        fs::read(&probe).expect("read through initial mount"),
        b"before-sigkill"
    );

    let child1_pid = i32::try_from(child1.id()).expect("child1 pid fits pid_t");
    // Kill the mount child's entire process group with SIGKILL, matching `ChildJob::force_kill`.
    // SAFETY: `-child1_pid` targets the isolated process group created by `setsid`.
    let kill_res = unsafe { libc::kill(-child1_pid, libc::SIGKILL) };
    assert_eq!(
        kill_res,
        0,
        "SIGKILL to mount process group failed: {}",
        io::Error::last_os_error()
    );
    let status1 = child1
        .wait_exit(CLEAN_EXIT_TIMEOUT)
        .expect("killed mount child should exit");
    assert!(
        !status1.success(),
        "killed mount child must not exit with success: {status1}"
    );

    wait_for_mountinfo_state(&mount_point, false, AUTO_UNMOUNT_TIMEOUT, None).expect(
        "SIGKILLed mount must disappear from /proc/self/mountinfo without manual fusermount3",
    );

    // Verify the mount point is now an ordinary accessible directory (not ENOTCONN).
    let entries: Vec<_> = fs::read_dir(&mount_point)
        .expect("mount point must be accessible without ENOTCONN after auto-unmount")
        .collect::<Result<_, _>>()
        .expect("read underlying mount directory entries");
    assert!(
        entries.is_empty(),
        "underlying mount directory should be empty after auto-unmount"
    );

    // Mount a fresh session on the exact same path without manual fusermount3.
    let mut child2 = ChildGuard::new(spawn_mount_child(
        "mounted_sigkill_auto_unmounts_and_allows_remount",
        &mount_point,
    ));
    wait_for_mountinfo_state(
        &mount_point,
        true,
        MOUNT_READY_TIMEOUT,
        Some(child2.as_mut()),
    )
    .expect("remount on the same path should appear in /proc/self/mountinfo");

    let remount_probe = mount_point.join("after-remount.txt");
    fs::write(&remount_probe, b"fresh-mount-ok").expect("write through fresh mount");
    assert_eq!(
        fs::read(&remount_probe).expect("read through fresh mount"),
        b"fresh-mount-ok"
    );

    let child2_pid = i32::try_from(child2.id()).expect("child2 pid fits pid_t");
    // SAFETY: `child2_pid` is a live child process owned by this test.
    let term_res = unsafe { libc::kill(child2_pid, libc::SIGTERM) };
    assert_eq!(
        term_res,
        0,
        "SIGTERM to second mount child failed: {}",
        io::Error::last_os_error()
    );
    let status2 = child2
        .wait_exit(CLEAN_EXIT_TIMEOUT)
        .expect("second mount child should exit cleanly on SIGTERM");
    assert!(
        status2.success(),
        "second mount child should exit 0 on SIGTERM: {status2}"
    );
    wait_for_mountinfo_state(&mount_point, false, AUTO_UNMOUNT_TIMEOUT, None)
        .expect("cleanly stopped second mount should disappear from /proc/self/mountinfo");
}

#[test]
#[ignore = "requires /dev/fuse and fusermount3 on a Linux host"]
fn mounted_sigkill_with_open_handle_and_spaced_path_auto_unmounts() {
    use std::io::Read as _;

    if let Some(mount_point) = std::env::var_os(CHILD_MOUNT_ENV) {
        run_mount_child(PathBuf::from(mount_point));
        return;
    }

    let temp = studiofs_test_support::workspace_target_tempdir("sfs1162-open-handle-");
    let mount_point = temp.path().join("mnt with spaces");
    fs::create_dir_all(&mount_point).expect("create spaced mount point");
    let mount_point = fs::canonicalize(&mount_point).expect("canonicalize spaced mount point");
    let _cleanup = MountTestCleanup::new(mount_point.clone());

    let mut child1 = ChildGuard::new(spawn_mount_child(
        "mounted_sigkill_with_open_handle_and_spaced_path_auto_unmounts",
        &mount_point,
    ));
    wait_for_mountinfo_state(
        &mount_point,
        true,
        MOUNT_READY_TIMEOUT,
        Some(child1.as_mut()),
    )
    .expect("initial mount should appear in /proc/self/mountinfo");

    let held_path = mount_point.join("held.txt");
    fs::write(&held_path, b"open-across-kill").expect("write held file");
    let mut held_file = fs::File::open(&held_path).expect("open held file");

    let child1_pid = i32::try_from(child1.id()).expect("child1 pid fits pid_t");
    // SAFETY: `child1_pid` is a live child process owned by this test.
    assert_eq!(unsafe { libc::kill(child1_pid, libc::SIGKILL) }, 0);
    let status1 = child1
        .wait_exit(CLEAN_EXIT_TIMEOUT)
        .expect("killed mount child should exit");
    assert!(!status1.success());

    // Lazy auto-unmount must still detach the mount point while a handle is open.
    wait_for_mountinfo_state(&mount_point, false, AUTO_UNMOUNT_TIMEOUT, None)
        .expect("SIGKILLed mount with open handle must detach from /proc/self/mountinfo");

    let mut buf = Vec::new();
    let stale_err = held_file
        .read_to_end(&mut buf)
        .expect_err("open handle from killed mount must fail");
    assert_eq!(
        stale_err.raw_os_error(),
        Some(libc::ENOTCONN),
        "expected ENOTCONN on handle from killed mount, got: {stale_err}"
    );
    drop(held_file);

    // Fresh mount on the same spaced path must succeed without manual fusermount3.
    let mut child2 = ChildGuard::new(spawn_mount_child(
        "mounted_sigkill_with_open_handle_and_spaced_path_auto_unmounts",
        &mount_point,
    ));
    wait_for_mountinfo_state(
        &mount_point,
        true,
        MOUNT_READY_TIMEOUT,
        Some(child2.as_mut()),
    )
    .expect("remount on spaced path should appear in /proc/self/mountinfo");

    fs::write(mount_point.join("fresh.txt"), b"ok").expect("write through remount");
    let child2_pid = i32::try_from(child2.id()).expect("child2 pid fits pid_t");
    // SAFETY: `child2_pid` is a live child process owned by this test.
    assert_eq!(unsafe { libc::kill(child2_pid, libc::SIGTERM) }, 0);
    assert!(
        child2
            .wait_exit(CLEAN_EXIT_TIMEOUT)
            .expect("second mount child should exit cleanly")
            .success()
    );
    wait_for_mountinfo_state(&mount_point, false, AUTO_UNMOUNT_TIMEOUT, None)
        .expect("second mount should disappear from /proc/self/mountinfo");
}
