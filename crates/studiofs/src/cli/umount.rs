//! `studiofs umount` — unmount a previously mounted filesystem volume.

use anyhow::Result;
use clap::Args;

#[cfg(unix)]
use anyhow::{Context, anyhow};

use super::utils::MountRecordInfo;

type ReadRecordFn = fn(&str) -> Result<MountRecordInfo>;
type RemovePidFn = fn(&str) -> Result<()>;
type IsRunningFn = fn(u32) -> bool;
type IsMountActiveFn = fn(&str) -> Result<bool>;

#[derive(Debug, Args)]
#[command(about = "Unmount a previously mounted filesystem volume")]
#[command(after_help = "\
EXAMPLES:
  studiofs umount Z:
  studiofs umount /mnt/studio
")]
pub(crate) struct UmountArgs {
    /// Mount point to unmount (e.g. Z: on Windows, /mnt/studio on Linux/macOS)
    mount_point: String,
}

impl UmountArgs {
    pub(crate) fn dispatch(self) -> anyhow::Result<()> {
        run(&self.mount_point)
    }
}

fn run_with(
    mount_point: &str,
    read_record: ReadRecordFn,
    remove_pid_file: RemovePidFn,
    is_process_running: IsRunningFn,
    is_mount_active: IsMountActiveFn,
) -> Result<()> {
    let record = read_record(mount_point)?;
    let (pid, mp, volume) = (record.pid, &record.mount_point, &record.volume);

    if !is_mount_active(mount_point)? {
        remove_pid_file(mount_point)?;
        println!(
            "Mount for '{}' has no active lifecycle lock. Cleaned up stale state (recorded PID {}).",
            mp, pid
        );
        return Ok(());
    }

    if !is_process_running(pid) {
        if !is_mount_active(mount_point)? {
            remove_pid_file(mount_point)?;
            println!("Mount for '{mp}' exited during unmount preflight. Cleaned up stale state.");
            return Ok(());
        }
        anyhow::bail!(
            "Mount for '{}' is still lock-held, but the recorded PID {} is not running or cannot be accessed. Refusing to terminate an unrelated process. Check process permissions; retry from an elevated terminal if the mount was started elevated.",
            mp,
            pid
        );
    }

    println!(
        "Unmounting volume '{}' from '{}' (PID: {}) …",
        volume, mp, pid
    );

    #[cfg(windows)]
    unmount_windows(mount_point, pid, is_mount_active)?;
    #[cfg(unix)]
    unmount_unix(mount_point, &record, read_record, is_mount_active)?;

    remove_record_after_unmount(
        mount_point,
        pid,
        is_mount_active,
        remove_pid_file,
        std::time::Duration::from_secs(2),
    )?;

    println!("✓ Successfully unmounted '{}'", mount_point);
    Ok(())
}

pub fn run(mount_point: &str) -> Result<()> {
    let mount_point = super::utils::normalize_mount_point(mount_point);
    run_with(
        &mount_point,
        super::utils::read_mount_record,
        super::utils::remove_inactive_pid_file,
        super::utils::is_process_running,
        super::utils::mount_is_active,
    )
}

/// Process exit can precede lifecycle lock release. The remover also acquires
/// the lock to protect a new mount that starts after the last check.
fn remove_record_after_unmount(
    mount_point: &str,
    pid: u32,
    is_mount_active: IsMountActiveFn,
    remove_pid_file: RemovePidFn,
    timeout: std::time::Duration,
) -> Result<()> {
    use std::time::{Duration, Instant};

    let deadline = Instant::now() + timeout;
    loop {
        if !is_mount_active(mount_point)? {
            return remove_pid_file(mount_point);
        }
        if Instant::now() >= deadline {
            anyhow::bail!(
                "mount process {pid} did not release the lifecycle lock; leaving mount record intact"
            );
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

// ─── Windows ─────────────────────────────────────────────────────────────────

#[cfg(windows)]
fn unmount_windows(mount_point: &str, pid: u32, is_mount_active: IsMountActiveFn) -> Result<()> {
    unmount_windows_with_timeout(mount_point, pid, 15_000, is_mount_active)
}

#[cfg(windows)]
fn unmount_windows_with_timeout(
    mount_point: &str,
    pid: u32,
    exit_timeout_ms: u32,
    is_mount_active: IsMountActiveFn,
) -> Result<()> {
    use anyhow::Context;
    use std::os::windows::io::{AsHandle, AsRawHandle, FromRawHandle, OwnedHandle};

    unsafe extern "system" {
        fn OpenProcess(access: u32, inherit: i32, pid: u32) -> *mut core::ffi::c_void;
        fn OpenEventW(access: u32, inherit: i32, name: *const u16) -> *mut core::ffi::c_void;
        fn SetEvent(event: *mut core::ffi::c_void) -> i32;
    }
    const SYNCHRONIZE: u32 = 0x00100000;
    const PROCESS_TERMINATE: u32 = 0x0001;
    const EVENT_MODIFY_STATE: u32 = 0x0002;
    const ERROR_INVALID_PARAMETER: i32 = 87;
    const ERROR_FILE_NOT_FOUND: i32 = 2;
    // A just-terminated process can take longer than a short graceful budget to be signalled.
    const TERMINATION_CONFIRM_TIMEOUT_MS: u32 = 5_000;

    // SAFETY: OpenProcess accepts the access mask and PID; null is checked before ownership.
    let process = unsafe { OpenProcess(SYNCHRONIZE | PROCESS_TERMINATE, 0, pid) };
    if process.is_null() {
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() == Some(ERROR_INVALID_PARAMETER) {
            return Ok(());
        }
        return Err(error).with_context(|| format!("could not open mount process {pid}; check process permissions and retry from an elevated terminal if the mount was started elevated"));
    }
    // SAFETY: OpenProcess returned a valid, uniquely owned kernel handle.
    let process = unsafe { OwnedHandle::from_raw_handle(process) };
    // The open handle pins the PID; if the lock is already free, the mount exited and the PID
    // may belong to an unrelated process, so never signal or terminate it.
    if !is_mount_active(mount_point)? {
        return Ok(());
    }
    let wide: Vec<u16> = super::utils::shutdown_event_name(mount_point)
        .encode_utf16()
        .chain(std::iter::once(0))
        .collect();
    // SAFETY: The NUL-terminated UTF-16 name remains alive for the call.
    let event = unsafe { OpenEventW(EVENT_MODIFY_STATE, 0, wide.as_ptr()) };
    if event.is_null() {
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() != Some(ERROR_FILE_NOT_FOUND) {
            return Err(error).context("could not open shutdown event");
        }
        tracing::warn!("could not open shutdown event — will attempt process termination");
    } else {
        // SAFETY: OpenEventW returned a valid, uniquely owned kernel handle.
        let event = unsafe { OwnedHandle::from_raw_handle(event) };
        // SAFETY: The owned event handle is open and has modify access.
        if unsafe { SetEvent(event.as_raw_handle()) } == 0 {
            return Err(std::io::Error::last_os_error())
                .context("could not signal mount shutdown event");
        }
    }

    if wait_for_windows_process_exit(process.as_handle(), exit_timeout_ms)? {
        return Ok(());
    }
    tracing::warn!(
        exit_timeout_ms,
        "mount process did not exit before timeout — force-killing"
    );
    terminate_windows_process(process.as_handle()).context("could not terminate mount process")?;
    if !wait_for_windows_process_exit(process.as_handle(), TERMINATION_CONFIRM_TIMEOUT_MS)
        .context("could not confirm terminated mount process exit")?
    {
        anyhow::bail!(
            "mount process {pid} did not exit within {TERMINATION_CONFIRM_TIMEOUT_MS} ms after termination; leaving mount record intact"
        );
    }
    Ok(())
}

#[cfg(windows)]
fn wait_for_windows_process_exit(
    process: std::os::windows::io::BorrowedHandle<'_>,
    timeout_ms: u32,
) -> Result<bool> {
    use anyhow::Context;
    use std::os::windows::io::AsRawHandle;
    unsafe extern "system" {
        fn WaitForSingleObject(handle: *mut core::ffi::c_void, timeout: u32) -> u32;
    }
    const WAIT_OBJECT_0: u32 = 0;
    const WAIT_TIMEOUT: u32 = 258;
    const WAIT_FAILED: u32 = u32::MAX;

    // SAFETY: The borrowed process handle remains open for the wait; Windows validates access.
    match unsafe { WaitForSingleObject(process.as_raw_handle(), timeout_ms) } {
        WAIT_OBJECT_0 => Ok(true),
        WAIT_TIMEOUT => Ok(false),
        WAIT_FAILED => {
            Err(std::io::Error::last_os_error()).context("could not wait for mount process")
        }
        result => anyhow::bail!("unexpected process wait result: {result:#x}"),
    }
}

#[cfg(windows)]
fn terminate_windows_process(
    process: std::os::windows::io::BorrowedHandle<'_>,
) -> std::io::Result<()> {
    use std::os::windows::io::AsRawHandle;
    unsafe extern "system" {
        fn TerminateProcess(process: *mut core::ffi::c_void, exit_code: u32) -> i32;
        fn WaitForSingleObject(handle: *mut core::ffi::c_void, timeout: u32) -> u32;
    }
    // SAFETY: The borrowed handle remains open; Windows validates the requested access.
    if unsafe { TerminateProcess(process.as_raw_handle(), 1) } == 0 {
        let error = std::io::Error::last_os_error();
        // Exit can win the race after the graceful wait times out.
        // SAFETY: The borrowed process handle remains open for this nonblocking wait.
        if unsafe { WaitForSingleObject(process.as_raw_handle(), 0) } != 0 {
            return Err(error);
        }
    }
    Ok(())
}

// ─── Unix ────────────────────────────────────────────────────────────────────

#[cfg(unix)]
type UnixDetachFn = fn(&str, std::time::Duration) -> Result<()>;

#[cfg(unix)]
#[derive(Clone, Copy)]
struct UnixUnmountTiming {
    detach_timeout: std::time::Duration,
    timeout: std::time::Duration,
    poll_interval: std::time::Duration,
}

#[cfg(unix)]
const CHILD_REAP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

#[cfg(unix)]
pub(crate) fn reap_child_with_timeout(
    child: &mut std::process::Child,
    timeout: std::time::Duration,
) -> bool {
    use std::time::Instant;

    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(_)) => return true,
            Ok(None) if Instant::now() >= deadline => return false,
            Ok(None) => std::thread::sleep(std::time::Duration::from_millis(25)),
            Err(_) => return false,
        }
    }
}

#[cfg(unix)]
fn unmount_unix(
    mount_point: &str,
    record: &MountRecordInfo,
    read_record: ReadRecordFn,
    is_mount_active: IsMountActiveFn,
) -> Result<()> {
    use std::time::Duration;

    unmount_unix_with_detach(
        mount_point,
        record,
        read_record,
        is_mount_active,
        super::utils::send_unix_signal,
        detach_unix_mount,
        UnixUnmountTiming {
            detach_timeout: Duration::from_secs(10),
            timeout: Duration::from_secs(15),
            poll_interval: Duration::from_millis(200),
        },
    )
}

#[cfg(target_os = "linux")]
fn detach_unix_mount(mount_point: &str, timeout: std::time::Duration) -> Result<()> {
    use anyhow::Context;
    use std::ffi::CString;
    use std::process::{Command, Stdio};
    use std::time::Instant;

    let c_mount_point = CString::new(mount_point)
        .map_err(|_| anyhow!("mount point contains an embedded NUL: {mount_point:?}"))?;
    // SAFETY: `c_mount_point` is a valid NUL-terminated path string.
    if unsafe { libc::umount2(c_mount_point.as_ptr(), libc::MNT_DETACH) } == 0 {
        return Ok(());
    }
    let err = std::io::Error::last_os_error();
    if matches!(err.raw_os_error(), Some(libc::EINVAL | libc::ENOENT)) {
        return Ok(());
    }

    for bin in ["fusermount3", "fusermount"] {
        let mut child = match Command::new(bin)
            .arg("-u")
            .arg(mount_point)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
        {
            Ok(child) => child,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error).with_context(|| format!("start {bin} -u")),
        };
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = child
                .try_wait()
                .with_context(|| format!("wait for {bin} -u"))?
            {
                return if status.success() {
                    Ok(())
                } else {
                    Err(anyhow!("{bin} -u exited with status {status}"))
                };
            }
            if Instant::now() > deadline {
                let _ = child.kill();
                let _ = reap_child_with_timeout(&mut child, CHILD_REAP_TIMEOUT);
                anyhow::bail!("{bin} -u did not finish within {}s", timeout.as_secs());
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
    }

    Err(err).context("detach FUSE mount with umount2; fusermount not found")
}

#[cfg(target_os = "macos")]
fn detach_unix_mount(mount_point: &str, timeout: std::time::Duration) -> Result<()> {
    detach_unix_mount_with(mount_point, timeout, run_macos_unmount_command)
}

#[cfg(target_os = "macos")]
fn detach_unix_mount_with(
    mount_point: &str,
    timeout: std::time::Duration,
    run: impl FnOnce(&str, &str, &[&str], std::time::Duration) -> Result<()>,
) -> Result<()> {
    run(mount_point, "/sbin/umount", &["-f"], timeout)
}

#[cfg(target_os = "macos")]
fn run_macos_unmount_command(
    mount_point: &str,
    program: &str,
    args: &[&str],
    timeout: std::time::Duration,
) -> Result<()> {
    use anyhow::Context;
    use std::process::{Command, Stdio};
    use std::time::Instant;

    let mut child = Command::new(program)
        .args(args)
        .arg(mount_point)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .with_context(|| format!("start {program} {}", args.join(" ")))?;
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child
            .try_wait()
            .with_context(|| format!("wait for {program} {}", args.join(" ")))?
        {
            if status.success() {
                return Ok(());
            }
            anyhow::bail!(
                "{program} {} {mount_point} exited with status {status}",
                args.join(" ")
            );
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = reap_child_with_timeout(&mut child, CHILD_REAP_TIMEOUT);
            anyhow::bail!(
                "{program} {} {mount_point} did not finish within {} ms",
                args.join(" "),
                timeout.as_millis()
            );
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
}

#[cfg(all(unix, not(target_os = "linux"), not(target_os = "macos")))]
fn detach_unix_mount(_mount_point: &str, _timeout: std::time::Duration) -> Result<()> {
    Ok(())
}

#[cfg(unix)]
fn unmount_unix_with_detach(
    mount_point: &str,
    record: &MountRecordInfo,
    read_record: impl Fn(&str) -> Result<MountRecordInfo>,
    is_mount_active: IsMountActiveFn,
    mut signal: impl FnMut(u32, libc::c_int) -> std::io::Result<()>,
    detach: UnixDetachFn,
    timing: UnixUnmountTiming,
) -> Result<()> {
    use std::time::Instant;

    let pid = record.pid;
    // A remount can hold the same lock with a different owner. Legacy records
    // match only another record with the same PID and no instance ID.
    let original_mount_active = || -> Result<bool> {
        if !is_mount_active(mount_point)? {
            return Ok(false);
        }
        let current = match read_record(mount_point) {
            Ok(current) => current,
            // The mount removes its record just before dropping its lock.
            // Stop signaling and let remove_record_after_unmount await release.
            Err(error)
                if error
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) =>
            {
                return Ok(false);
            }
            Err(error) => return Err(error).context("cannot verify mount owner"),
        };
        if current.pid != pid || current.instance_id != record.instance_id {
            anyhow::bail!("mount owner changed at '{mount_point}', stopping unmount of PID {pid}");
        }
        Ok(true)
    };

    // Detach acts on the path, which a new mount may have claimed since preflight.
    if !original_mount_active()? {
        return Ok(());
    }
    detach(mount_point, timing.detach_timeout)?;
    // Detach can outlive the mount process. Its PID may already have been reused.
    if !original_mount_active()? {
        return Ok(());
    }

    // Send SIGTERM after detaching the kernel mount so the FUSE background
    // thread can return naturally instead of unmounting from inside shutdown.
    if let Err(err) = signal(pid, libc::SIGTERM) {
        if err.raw_os_error() == Some(libc::ESRCH) {
            return Ok(()); // already gone
        }
        return Err(anyhow!("failed to send SIGTERM to PID {}: {}", pid, err));
    }

    // A successfully exited child can remain visible to kill(pid, 0) as a
    // zombie until its parent reaps it. The mountpoint state is the contract
    // this command owns, so stop once it is no longer active.
    let deadline = Instant::now() + timing.timeout;
    loop {
        std::thread::sleep(timing.poll_interval);
        if !original_mount_active()? {
            break;
        }
        if let Err(err) = signal(pid, 0) {
            if err.raw_os_error() == Some(libc::ESRCH) {
                break; // gone
            }
            return Err(err).with_context(|| format!("failed to probe mount process {pid}"));
        }
        if Instant::now() >= deadline {
            if !original_mount_active()? {
                break;
            }
            tracing::warn!("mount process did not exit within 15 s — sending SIGKILL");
            if let Err(err) = signal(pid, libc::SIGKILL)
                && err.raw_os_error() != Some(libc::ESRCH)
            {
                return Err(err).with_context(|| format!("failed to send SIGKILL to PID {pid}"));
            }
            break;
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::anyhow;
    use std::sync::{Mutex, OnceLock};

    #[derive(Default)]
    struct TestPidState {
        value: Option<(u32, String, String)>,
        removed: bool,
    }

    static TEST_PID_STATE: OnceLock<Mutex<TestPidState>> = OnceLock::new();
    static TEST_PID_LOCK: Mutex<()> = Mutex::new(());
    #[cfg(unix)]
    static TEST_UNIX_SIGNALS: OnceLock<Mutex<Vec<libc::c_int>>> = OnceLock::new();
    #[cfg(unix)]
    static TEST_UNIX_EVENTS: OnceLock<Mutex<Vec<&'static str>>> = OnceLock::new();
    #[cfg(unix)]
    static TEST_UNIX_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

    fn pid_state() -> std::sync::MutexGuard<'static, TestPidState> {
        TEST_PID_STATE
            .get_or_init(|| Mutex::new(TestPidState::default()))
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn pid_test_lock() -> std::sync::MutexGuard<'static, ()> {
        TEST_PID_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    #[cfg(unix)]
    fn unmount_unix_with(
        mount_point: &str,
        pid: u32,
        is_mount_active: IsMountActiveFn,
        signal: impl FnMut(u32, libc::c_int) -> std::io::Result<()>,
        timeout: std::time::Duration,
        poll_interval: std::time::Duration,
    ) -> Result<()> {
        unmount_unix_with_detach(
            mount_point,
            &record_for(pid, None),
            |_| Ok(record_for(pid, None)),
            is_mount_active,
            signal,
            |_mount_point, _timeout| Ok(()),
            UnixUnmountTiming {
                detach_timeout: std::time::Duration::ZERO,
                timeout,
                poll_interval,
            },
        )
    }

    fn record_for(pid: u32, instance_id: Option<&str>) -> MountRecordInfo {
        serde_json::from_value(serde_json::json!({"pid": pid, "instance_id": instance_id})).unwrap()
    }

    fn test_read_pid_file(mount_point: &str) -> Result<MountRecordInfo> {
        let state = pid_state();
        state
            .value
            .clone()
            .map(|(pid, mount_point, volume)| MountRecordInfo {
                mount_point,
                volume,
                ..record_for(pid, None)
            })
            .ok_or_else(|| anyhow!("No mount found for '{mount_point}'. Is it mounted?"))
    }

    fn test_remove_pid_file(_mount_point: &str) -> Result<()> {
        let mut state = pid_state();
        state.value = None;
        state.removed = true;
        Ok(())
    }

    fn test_process_running(_pid: u32) -> bool {
        true
    }

    fn test_mount_not_active(_mount_point: &str) -> Result<bool> {
        Ok(false)
    }

    fn test_mount_active_once(_mount_point: &str) -> Result<bool> {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static CHECKS: AtomicUsize = AtomicUsize::new(0);
        Ok(CHECKS.fetch_add(1, Ordering::SeqCst) == 0)
    }

    #[test]
    fn process_exit_during_preflight_rechecks_the_lifecycle_lock() {
        let _guard = pid_test_lock();
        let mp = "__test_preflight_exit__";
        *pid_state() = TestPidState {
            value: Some((u32::MAX, mp.into(), "test".into())),
            removed: false,
        };
        let result = run_with(
            mp,
            test_read_pid_file,
            test_remove_pid_file,
            |_| false,
            test_mount_active_once,
        );
        assert!(result.is_ok(), "{result:?}");
        assert!(pid_state().removed);
    }

    #[test]
    fn record_removal_errors_are_reported() {
        let _guard = pid_test_lock();
        let mp = "__test_remove_failure__";
        *pid_state() = TestPidState {
            value: Some((u32::MAX, mp.into(), "test".into())),
            removed: false,
        };
        let result = run_with(
            mp,
            test_read_pid_file,
            |_| Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied).into()),
            test_process_running,
            test_mount_not_active,
        );
        assert!(result.is_err());
        assert!(pid_state().value.is_some());
    }

    #[cfg(any(unix, windows))]
    fn test_mount_active(_mount_point: &str) -> Result<bool> {
        Ok(true)
    }

    #[cfg(unix)]
    fn unix_signal_log() -> &'static Mutex<Vec<libc::c_int>> {
        TEST_UNIX_SIGNALS.get_or_init(|| Mutex::new(Vec::new()))
    }

    #[cfg(unix)]
    fn unix_test_lock() -> std::sync::MutexGuard<'static, ()> {
        TEST_UNIX_LOCK
            .get_or_init(|| Mutex::new(()))
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    #[cfg(unix)]
    fn record_unix_signal(_pid: u32, signal: libc::c_int) -> std::io::Result<()> {
        unix_signal_log().lock().unwrap().push(signal);
        unix_event_log().lock().unwrap().push("signal");
        Ok(())
    }

    #[cfg(unix)]
    fn unix_event_log() -> &'static Mutex<Vec<&'static str>> {
        TEST_UNIX_EVENTS.get_or_init(|| Mutex::new(Vec::new()))
    }

    #[cfg(unix)]
    fn record_unix_detach(_mount_point: &str, _timeout: std::time::Duration) -> Result<()> {
        unix_event_log().lock().unwrap().push("detach");
        Ok(())
    }

    /// `umount` on a mount point with no persisted mount record should return an error.
    #[test]
    fn umount_no_pid_file() {
        // Use a mount point that is almost certainly not mounted.
        let result = run("__nonexistent_test_mount_point_42__");
        assert!(result.is_err());
        let msg = format!("{}", result.unwrap_err());
        assert!(
            msg.contains("No mount found") || msg.contains("Is it mounted?"),
            "unexpected error: {msg}"
        );
    }

    #[test]
    fn umount_parses_mount_point() {
        let cli = crate::cli::parse_for_test(&["umount", "Z:"]).unwrap();
        match cli.command {
            crate::cli::Commands::Umount(UmountArgs { mount_point }) => {
                assert_eq!(mount_point, "Z:");
            }
            other => panic!("expected Umount, got {other:?}"),
        }
    }

    #[test]
    fn umount_unix_path() {
        let cli = crate::cli::parse_for_test(&["umount", "/mnt/studio"]).unwrap();
        match cli.command {
            crate::cli::Commands::Umount(UmountArgs { mount_point }) => {
                assert_eq!(mount_point, "/mnt/studio");
            }
            other => panic!("expected Umount, got {other:?}"),
        }
    }

    #[test]
    fn umount_requires_mount_point() {
        let result = crate::cli::parse_for_test(&["umount"]);
        assert!(result.is_err());
    }

    /// If a mount record exists but no process still holds the lifecycle lock, `umount` should
    /// clean it up without trusting the recorded PID.
    #[test]
    fn umount_stale_pid_file_cleanup() {
        let _guard = pid_test_lock();
        let mp = "__test_stale_umount__";
        {
            let mut state = pid_state();
            state.value = Some((0xFFFF_FFFE, mp.to_string(), "fakevol".to_string()));
            state.removed = false;
        }

        // Should succeed (prints "no longer running" and cleans up).
        let result = run_with(
            mp,
            test_read_pid_file,
            test_remove_pid_file,
            test_process_running,
            test_mount_not_active,
        );
        assert!(
            result.is_ok(),
            "umount of stale PID should succeed: {result:?}"
        );

        let state = pid_state();
        assert!(state.removed, "PID file should have been removed");
        assert!(state.value.is_none(), "PID state should be cleared");
    }

    #[cfg(unix)]
    #[test]
    fn unix_unmount_refuses_replacement_before_detach() {
        use std::time::Duration;

        let result = unmount_unix_with_detach(
            "/mnt/studiofs-test",
            &record_for(12345, Some("original")),
            |_| Ok(record_for(12345, Some("replacement"))),
            test_mount_active,
            |_, _| panic!("must not signal a replacement mount"),
            |_, _| panic!("must not detach a replacement mount"),
            UnixUnmountTiming {
                detach_timeout: Duration::ZERO,
                timeout: Duration::ZERO,
                poll_interval: Duration::ZERO,
            },
        );
        assert!(result.unwrap_err().to_string().contains("owner changed"));
    }

    #[cfg(unix)]
    #[test]
    fn unix_unmount_refuses_replacement_after_detach() {
        assert_replacement_is_preserved(54321, Some("original"), false);
    }

    #[cfg(unix)]
    #[test]
    fn unix_unmount_refuses_reused_pid_before_escalation() {
        assert_replacement_is_preserved(12345, Some("replacement"), true);
    }

    #[cfg(unix)]
    fn assert_replacement_is_preserved(pid: u32, instance: Option<&str>, during_probe: bool) {
        use std::time::Duration;

        let _guard = unix_test_lock();
        unix_signal_log().lock().unwrap().clear();
        unix_event_log().lock().unwrap().clear();
        let original = record_for(12345, Some("original"));
        let result = unmount_unix_with_detach(
            "/mnt/studiofs-test",
            &original,
            |_| {
                let replaced = if during_probe {
                    unix_signal_log().lock().unwrap().contains(&0)
                } else {
                    unix_event_log().lock().unwrap().contains(&"detach")
                };
                if replaced {
                    Ok(record_for(pid, instance))
                } else {
                    Ok(original.clone())
                }
            },
            test_mount_active,
            record_unix_signal,
            record_unix_detach,
            UnixUnmountTiming {
                detach_timeout: Duration::ZERO,
                timeout: Duration::ZERO,
                poll_interval: Duration::ZERO,
            },
        );
        let signals = unix_signal_log().lock().unwrap().clone();
        let expected: &[i32] = if during_probe {
            &[libc::SIGTERM, 0]
        } else {
            &[]
        };
        assert_eq!(signals, expected);
        assert!(result.unwrap_err().to_string().contains("owner changed"));
    }

    #[cfg(unix)]
    #[test]
    fn unix_unmount_missing_record_defers_to_lock_cleanup() {
        use std::time::Duration;

        unmount_unix_with_detach(
            "/mnt/studiofs-test",
            &record_for(12345, Some("original")),
            |_| Err(std::io::Error::from(std::io::ErrorKind::NotFound).into()),
            test_mount_active,
            |_, _| panic!("cannot signal without a record"),
            |_, _| Ok(()),
            UnixUnmountTiming {
                detach_timeout: Duration::ZERO,
                timeout: Duration::ZERO,
                poll_interval: Duration::ZERO,
            },
        )
        .unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn unix_unmount_sigkill_distinguishes_denial_from_exit() {
        use std::time::Duration;

        for errno in [libc::EPERM, libc::ESRCH] {
            let mut signals = Vec::new();
            let result = unmount_unix_with(
                "/mnt/studiofs-test",
                12345,
                test_mount_active,
                |pid, signal| {
                    assert_eq!(pid, 12345);
                    signals.push(signal);
                    if signal == libc::SIGKILL {
                        return Err(std::io::Error::from_raw_os_error(errno));
                    }
                    Ok(())
                },
                Duration::ZERO,
                Duration::ZERO,
            );
            assert_eq!(signals, [libc::SIGTERM, 0, libc::SIGKILL]);
            if errno == libc::ESRCH {
                result.unwrap();
            } else {
                let error = result.unwrap_err().downcast::<std::io::Error>().unwrap();
                assert_eq!(error.raw_os_error(), Some(libc::EPERM));
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn unix_unmount_returns_once_mountpoint_is_inactive() {
        use std::time::Duration;

        let _guard = unix_test_lock();
        unix_signal_log().lock().unwrap().clear();

        let result = unmount_unix_with(
            "/mnt/studiofs-test",
            12345,
            test_mount_not_active,
            record_unix_signal,
            Duration::ZERO,
            Duration::ZERO,
        );

        assert!(
            result.is_ok(),
            "inactive mountpoint should finish graceful unix unmount: {result:?}"
        );
        assert!(unix_signal_log().lock().unwrap().is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn unix_unmount_probe_permission_denied_is_not_exit() {
        use std::time::Duration;

        let error = unmount_unix_with(
            "/mnt/studiofs-test",
            12345,
            test_mount_active,
            |_, signal| match signal {
                libc::SIGTERM => Ok(()),
                0 => Err(std::io::Error::from_raw_os_error(libc::EPERM)),
                _ => panic!("unexpected escalation"),
            },
            Duration::ZERO,
            Duration::ZERO,
        )
        .unwrap_err();
        assert_eq!(
            error
                .downcast_ref::<std::io::Error>()
                .unwrap()
                .raw_os_error(),
            Some(libc::EPERM)
        );
    }

    #[cfg(unix)]
    #[test]
    fn unix_unmount_esrch_requires_lock_release_before_record_removal() {
        use std::time::Duration;

        let _guard = pid_test_lock();
        let mp = "/mnt/studiofs-test";
        *pid_state() = TestPidState {
            value: Some((12345, mp.into(), "test".into())),
            removed: false,
        };
        unmount_unix_with(
            mp,
            12345,
            test_mount_active,
            |_, signal| match signal {
                libc::SIGTERM => Ok(()),
                0 => Err(std::io::Error::from_raw_os_error(libc::ESRCH)),
                _ => panic!("unexpected escalation"),
            },
            Duration::ZERO,
            Duration::ZERO,
        )
        .unwrap();
        let cleanup = |active| {
            remove_record_after_unmount(mp, 12345, active, test_remove_pid_file, Duration::ZERO)
        };
        assert!(cleanup(test_mount_active).is_err());
        assert!(!pid_state().removed);
        cleanup(test_mount_not_active).unwrap();
        assert!(pid_state().removed);
    }

    #[cfg(unix)]
    #[test]
    fn unix_unmount_skips_escalation_when_lock_released_during_probe() {
        use std::time::Duration;

        let _guard = unix_test_lock();
        unix_signal_log().lock().unwrap().clear();
        unmount_unix_with(
            "/mnt/studiofs-test",
            12345,
            |_| Ok(!unix_signal_log().lock().unwrap().contains(&0)),
            record_unix_signal,
            Duration::ZERO,
            Duration::ZERO,
        )
        .unwrap();
        assert_eq!(*unix_signal_log().lock().unwrap(), [libc::SIGTERM, 0]);
    }

    #[cfg(unix)]
    #[test]
    fn unix_unmount_reports_timeout_when_lifecycle_lock_stays_active() {
        use std::time::Duration;

        let _guard = unix_test_lock();
        unix_signal_log().lock().unwrap().clear();

        let result = unmount_unix_with(
            "/mnt/studiofs-test",
            12345,
            test_mount_active,
            record_unix_signal,
            Duration::ZERO,
            Duration::ZERO,
        );

        result.unwrap();
        let error = remove_record_after_unmount(
            "/mnt/studiofs-test",
            12345,
            test_mount_active,
            |_| panic!("must retain record while locked"),
            Duration::ZERO,
        )
        .unwrap_err();
        assert!(error.to_string().contains("leaving mount record intact"));
        assert_eq!(
            *unix_signal_log().lock().unwrap(),
            vec![libc::SIGTERM, 0, libc::SIGKILL],
            "timeout path should probe once and send SIGKILL"
        );
    }

    #[cfg(unix)]
    #[test]
    fn unix_unmount_detaches_mount_before_signaling_mount_process() {
        use std::time::Duration;

        let _guard = unix_test_lock();
        unix_event_log().lock().unwrap().clear();
        unix_signal_log().lock().unwrap().clear();

        let result = unmount_unix_with_detach(
            "/mnt/studiofs-test",
            &record_for(12345, None),
            |_| Ok(record_for(12345, None)),
            |_| {
                unix_event_log().lock().unwrap().push("check lock");
                Ok(unix_signal_log().lock().unwrap().is_empty())
            },
            record_unix_signal,
            record_unix_detach,
            UnixUnmountTiming {
                detach_timeout: Duration::ZERO,
                timeout: Duration::ZERO,
                poll_interval: Duration::ZERO,
            },
        );

        assert!(
            result.is_ok(),
            "external detach before SIGTERM should complete graceful unmount: {result:?}"
        );
        assert_eq!(
            *unix_event_log().lock().unwrap(),
            vec!["check lock", "detach", "check lock", "signal", "check lock"],
            "the lifecycle lock must be checked before and after detach"
        );
    }

    #[cfg(unix)]
    #[test]
    fn child_reap_timeout_is_bounded() {
        use std::process::Command;
        use std::time::{Duration, Instant};

        let mut child = Command::new("sleep")
            .arg("30")
            .spawn()
            .expect("start long-lived child");
        let started = Instant::now();

        let reaped = reap_child_with_timeout(&mut child, Duration::ZERO);

        assert!(
            !reaped,
            "running child should not be reaped with zero timeout"
        );
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "bounded reap exceeded its zero-timeout budget"
        );
        let _ = child.kill();
        let _ = child.wait();
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_unmount_detach_requests_a_forced_native_unmount() {
        use std::sync::Mutex;
        use std::time::Duration;

        type UnmountCall = (String, String, Vec<String>, Duration);

        let call: Mutex<Option<UnmountCall>> = Mutex::new(None);
        let result = detach_unix_mount_with(
            "/Volumes/studiofs/test-volume",
            Duration::from_secs(7),
            |mount_point, program, args, timeout| {
                *call.lock().unwrap() = Some((
                    mount_point.to_owned(),
                    program.to_owned(),
                    args.iter().map(|arg| (*arg).to_owned()).collect(),
                    timeout,
                ));
                Ok(())
            },
        );

        assert!(
            result.is_ok(),
            "forced native unmount should be requested: {result:?}"
        );
        assert_eq!(
            *call.lock().unwrap(),
            Some((
                "/Volumes/studiofs/test-volume".to_owned(),
                "/sbin/umount".to_owned(),
                vec!["-f".to_owned()],
                Duration::from_secs(7),
            ))
        );
    }

    #[cfg(windows)]
    mod windows_tests {
        use super::*;
        use std::os::windows::{
            io::{AsHandle, FromRawHandle, OwnedHandle},
            process::CommandExt,
        };
        use std::process::{Child, Command, Stdio};

        struct TestChild(Child);

        impl Drop for TestChild {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }

        #[test]
        fn termination_accepts_a_process_that_exited_at_the_timeout_boundary() {
            let mut child = TestChild(
                Command::new("cmd.exe")
                    .args(["/C", "exit", "0"])
                    .creation_flags(0x08000000)
                    .spawn()
                    .unwrap(),
            );
            assert!(child.0.wait().unwrap().success());
            assert!(terminate_windows_process(child.0.as_handle()).is_ok());
        }

        #[test]
        fn termination_denial_for_a_live_process_is_reported() {
            unsafe extern "system" {
                fn OpenProcess(access: u32, inherit: i32, pid: u32) -> *mut core::ffi::c_void;
            }
            let mp = format!("umount-{}", uuid::Uuid::new_v4());
            let (mut child, _event) = waiting_child(&mp);
            // SAFETY: Open the live child with SYNCHRONIZE access only; check before ownership.
            let handle = unsafe { OpenProcess(0x00100000, 0, child.0.id()) };
            assert!(!handle.is_null(), "{}", std::io::Error::last_os_error());
            // SAFETY: OpenProcess returned a valid, uniquely owned kernel handle.
            let handle = unsafe { OwnedHandle::from_raw_handle(handle) };
            let error = terminate_windows_process(handle.as_handle()).unwrap_err();
            assert_eq!(error.raw_os_error(), Some(5));
            assert!(child.0.try_wait().unwrap().is_none());
        }

        #[test]
        fn exited_pid_does_not_remove_a_record_whose_lock_is_still_held() {
            let _guard = pid_test_lock();
            let mp = "__test_held_lock_after_exit__";
            *pid_state() = TestPidState {
                value: Some((u32::MAX, mp.into(), "test".into())),
                removed: false,
            };
            let result = run_with(
                mp,
                test_read_pid_file,
                test_remove_pid_file,
                test_process_running,
                test_mount_active,
            );
            assert!(result.is_err());
            assert!(!pid_state().removed);
        }

        fn kernel_object(mount_point: &str, mutex: bool) -> OwnedHandle {
            unsafe extern "system" {
                fn CreateEventW(
                    attrs: *const core::ffi::c_void,
                    manual: i32,
                    initial: i32,
                    name: *const u16,
                ) -> *mut core::ffi::c_void;
                fn CreateMutexW(
                    attrs: *const core::ffi::c_void,
                    owner: i32,
                    name: *const u16,
                ) -> *mut core::ffi::c_void;
            }
            let wide: Vec<u16> = crate::cli::utils::shutdown_event_name(mount_point)
                .encode_utf16()
                .chain(Some(0))
                .collect();
            // SAFETY: The name is NUL-terminated and null attributes select default security.
            let handle = unsafe {
                if mutex {
                    CreateMutexW(std::ptr::null(), 0, wide.as_ptr())
                } else {
                    CreateEventW(std::ptr::null(), 1, 0, wide.as_ptr())
                }
            };
            assert!(!handle.is_null(), "{}", std::io::Error::last_os_error());
            // SAFETY: Creation succeeded and this is the sole owner of the returned handle.
            unsafe { OwnedHandle::from_raw_handle(handle) }
        }

        fn waiting_child(mount_point: &str) -> (TestChild, OwnedHandle) {
            let event = kernel_object(mount_point, false);
            let child = Command::new("powershell.exe")
                .args(["-NoProfile", "-NonInteractive", "-Command",
                    "$ErrorActionPreference = 'Stop'; try { $event = [System.Threading.EventWaitHandle]::OpenExisting($env:STUDIOFS_TEST_SHUTDOWN_EVENT); if (-not $event.WaitOne(30000)) { exit 2 } } catch { exit 3 }"])
                .env("STUDIOFS_TEST_SHUTDOWN_EVENT", crate::cli::utils::shutdown_event_name(mount_point))
                .creation_flags(0x08000000) // CREATE_NO_WINDOW
                .stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null())
                .spawn().map(TestChild).unwrap();
            (child, event)
        }

        #[test]
        fn graceful_exit_removes_record_after_child_exits() {
            let _guard = pid_test_lock();
            let mp = format!("umount-{}", uuid::Uuid::new_v4());
            let (mut child, _event) = waiting_child(&mp);
            *pid_state() = TestPidState {
                value: Some((child.0.id(), mp.clone(), "test".into())),
                removed: false,
            };
            let result = run_with(
                &mp,
                test_read_pid_file,
                test_remove_pid_file,
                test_process_running,
                |_| {
                    Ok(crate::cli::utils::is_process_running(
                        pid_state().value.as_ref().unwrap().0,
                    ))
                },
            );
            let exited = child.0.try_wait().unwrap();
            assert!(result.is_ok(), "{result:?}");
            assert!(
                exited.unwrap().success(),
                "child must exit through the shutdown event"
            );
            assert!(pid_state().removed);
        }

        #[test]
        fn native_event_error_keeps_record_and_child_running() {
            let _guard = pid_test_lock();
            let mp = format!("umount-{}", uuid::Uuid::new_v4());
            let (mut child, _event) = waiting_child(&format!("{mp}-child"));
            // A different kernel object under the shutdown name makes OpenEventW fail.
            let _mutex = kernel_object(&mp, true);
            *pid_state() = TestPidState {
                value: Some((child.0.id(), mp.clone(), "test".into())),
                removed: false,
            };
            let result = run_with(
                &mp,
                test_read_pid_file,
                test_remove_pid_file,
                test_process_running,
                test_mount_active,
            );
            let still_running = child.0.try_wait().unwrap().is_none();
            let error = result.unwrap_err();
            assert_eq!(
                error
                    .downcast_ref::<std::io::Error>()
                    .unwrap()
                    .raw_os_error(),
                Some(6)
            );
            assert!(still_running);
            assert!(!pid_state().removed);
        }

        #[test]
        fn missing_event_forces_termination_and_confirms_exit() {
            let mp = format!("umount-{}", uuid::Uuid::new_v4());
            let (mut child, _event) = waiting_child(&format!("{mp}-child"));
            let result = unmount_windows_with_timeout(&mp, child.0.id(), 100, test_mount_active);
            let exited = child.0.try_wait().unwrap();
            assert!(result.is_ok(), "{result:?}");
            assert_eq!(exited.unwrap().code(), Some(1));
        }

        #[test]
        fn nonexistent_process_is_already_gone() {
            assert!(unmount_windows("__test_gone_umount__", u32::MAX, test_mount_active).is_ok());
        }

        #[test]
        fn denied_process_open_is_reported() {
            // The System process (PID 4) refuses PROCESS_TERMINATE to user-mode callers. An
            // inactive lock makes an unexpectedly successful open return before any signal or kill.
            let error =
                unmount_windows_with_timeout("__test_denied_open__", 4, 100, test_mount_not_active)
                    .unwrap_err();
            assert_eq!(
                error
                    .downcast_ref::<std::io::Error>()
                    .unwrap()
                    .raw_os_error(),
                Some(5)
            );
        }

        #[test]
        fn failed_process_wait_is_reported() {
            unsafe extern "system" {
                fn OpenProcess(access: u32, inherit: i32, pid: u32) -> *mut core::ffi::c_void;
            }
            let mp = format!("umount-{}", uuid::Uuid::new_v4());
            let (child, _event) = waiting_child(&mp);
            // SAFETY: PROCESS_QUERY_LIMITED_INFORMATION without SYNCHRONIZE; null is checked.
            let handle = unsafe { OpenProcess(0x1000, 0, child.0.id()) };
            assert!(!handle.is_null(), "{}", std::io::Error::last_os_error());
            // SAFETY: OpenProcess returned a valid, uniquely owned kernel handle.
            let handle = unsafe { OwnedHandle::from_raw_handle(handle) };
            let error = wait_for_windows_process_exit(handle.as_handle(), 0).unwrap_err();
            assert_eq!(
                error
                    .downcast_ref::<std::io::Error>()
                    .unwrap()
                    .raw_os_error(),
                Some(5)
            );
        }

        #[test]
        fn released_lock_after_open_leaves_reused_pid_running() {
            let mp = format!("umount-{}", uuid::Uuid::new_v4());
            let (mut child, _event) = waiting_child(&mp);
            let result =
                unmount_windows_with_timeout(&mp, child.0.id(), 100, test_mount_not_active);
            assert!(result.is_ok(), "{result:?}");
            assert!(child.0.try_wait().unwrap().is_none());
        }

        fn test_mount_releases_after_exit(_mount_point: &str) -> Result<bool> {
            use std::sync::atomic::{AtomicUsize, Ordering};
            static CHECKS: AtomicUsize = AtomicUsize::new(0);
            // Held for preflight and the first post-exit check, then released.
            Ok(CHECKS.fetch_add(1, Ordering::SeqCst) < 2)
        }

        #[test]
        fn delayed_lock_release_after_exit_still_removes_record() {
            let _guard = pid_test_lock();
            let mp = "__test_delayed_lock_release__";
            *pid_state() = TestPidState {
                value: Some((u32::MAX, mp.into(), "test".into())),
                removed: false,
            };
            let result = run_with(
                mp,
                test_read_pid_file,
                test_remove_pid_file,
                test_process_running,
                test_mount_releases_after_exit,
            );
            assert!(result.is_ok(), "{result:?}");
            assert!(pid_state().removed);
        }
    }
}
