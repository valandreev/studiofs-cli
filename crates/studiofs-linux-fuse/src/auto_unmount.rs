//! Fallback auto-unmount watchdog for `fusermount3 < 3.15.0` without `allow_other`.
//!
//! Upstream libfuse versions before 3.15.0 (including Ubuntu 24.04's 3.14.0 and
//! Rocky Linux 9's 3.10.x) suffer from libfuse/libfuse#586: when a non-root FUSE
//! daemon dies without `-o allow_other`, setuid-root `fusermount3` probes
//! `open(mountpoint, O_RDONLY)` as `euid == 0`, receives `EACCES` instead of
//! `ENOTCONN`, and exits without unmounting.
//!
//! When `fusermount3` is affected and the mount is unprivileged without
//! `allow_other`, StudioFS spawns a minimal detached `/bin/sh` watchdog in its
//! own session. On clean unmount, `Session::drop` writes `disarm\n` to the
//! control pipe and reaps the watchdog. On unclean death (`SIGKILL`), the kernel
//! closes `/dev/fuse` before the control pipe (placed at a higher fd), the
//! watchdog sees EOF, verifies that this mount's `(mount_id, dev_id)` is still
//! present in `/proc/self/mountinfo` and that opening the mount point as the
//! owning user fails, and runs `fusermount3 -u -z -q -- <mountpoint>`.

use std::ffi::{CString, OsStr, OsString};
use std::fs;
use std::io;
use std::os::fd::{AsRawFd as _, FromRawFd as _, OwnedFd};
use std::os::raw::{c_char, c_int};
use std::os::unix::ffi::{OsStrExt as _, OsStringExt as _};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use tracing::{debug, warn};

/// First libfuse3 release containing the upstream fix for libfuse/libfuse#586.
const FUSERMOUNT3_AUTO_UNMOUNT_FIX_VERSION: (u32, u32, u32) = (3, 15, 0);
const WATCHDOG_SHELL_PATH: &str = "/bin/sh";
const WATCHDOG_DISARM_TIMEOUT: Duration = Duration::from_secs(2);
const WATCHDOG_REAP_POLL_INTERVAL: Duration = Duration::from_millis(5);

/// POSIX `/bin/sh` script executed by the detached fallback watchdog.
///
/// Positional arguments:
/// - `$1`: resolved absolute path to `fusermount3`
/// - `$2`: canonical absolute path to the mount point
/// - `$3`: kernel `mount_id` from `/proc/self/mountinfo` (empty if unavailable)
/// - `$4`: kernel `major:minor` device id from `/proc/self/mountinfo`
const WATCHDOG_SCRIPT: &str = r#"msg=
if IFS= read -r msg && [ "$msg" = disarm ]; then
    exit 0
fi
if [ -n "$3" ] && [ -n "$4" ]; then
    found=0
    while IFS=' ' read -r mid _ppid dev _rest; do
        if [ "$mid" = "$3" ] && [ "$dev" = "$4" ]; then
            found=1
            break
        fi
    done < /proc/self/mountinfo
    [ "$found" = 1 ] || exit 0
fi
if (: < "$2") 2>/dev/null; then
    exit 0
fi
exec "$1" -u -z -q -- "$2"
"#;

unsafe extern "C" {
    fn studiofs_linux_fuse_spawn_auto_unmount_watchdog(
        fuse_fd: c_int,
        sh_path: *const c_char,
        argv: *const *mut c_char,
        envp: *const *mut c_char,
        out_pid: *mut libc::pid_t,
        out_ctrl_fd: *mut c_int,
    ) -> c_int;
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct MountIdentity {
    mount_id: String,
    dev_id: String,
}

/// Detached child process that lazily unmounts a killed FUSE mount on
/// `fusermount3 < 3.15.0` when `allow_other` is not enabled.
pub(crate) struct AutoUnmountWatchdog {
    pid: Option<libc::pid_t>,
    ctrl_fd: Option<OwnedFd>,
}

impl AutoUnmountWatchdog {
    /// Spawns the fallback watchdog when the active host `fusermount3` needs it.
    pub(crate) fn spawn_if_needed(
        fuse_fd: c_int,
        mount_point: &Path,
        allow_other: bool,
    ) -> io::Result<Option<Self>> {
        // SAFETY: `geteuid` has no preconditions.
        let euid = unsafe { libc::geteuid() };
        if euid == 0 || allow_other {
            return Ok(None);
        }
        let Some(fusermount3_path) =
            resolve_fusermount3_in_path(std::env::var_os("PATH").as_deref())
        else {
            return Ok(None);
        };
        let version = detect_fusermount3_version(&fusermount3_path);
        if !fusermount3_needs_fallback_watchdog(euid, allow_other, version) {
            debug!(
                ?version,
                "native fusermount3 supports unprivileged auto_unmount without allow_other"
            );
            return Ok(None);
        }
        let identity = fs::read("/proc/self/mountinfo")
            .ok()
            .and_then(|bytes| find_mount_identity_in_mountinfo(&bytes, mount_point));
        debug!(
            ?version,
            ?identity,
            mount_point = %mount_point.display(),
            "spawning Linux FUSE auto-unmount fallback watchdog"
        );
        let watchdog = Self::spawn(fuse_fd, &fusermount3_path, mount_point, identity.as_ref())?;
        Ok(Some(watchdog))
    }

    fn spawn(
        fuse_fd: c_int,
        fusermount3_path: &Path,
        mount_point: &Path,
        identity: Option<&MountIdentity>,
    ) -> io::Result<Self> {
        let sh_path = CString::new(WATCHDOG_SHELL_PATH)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid shell path"))?;
        let mount_id = identity.map_or("", |id| id.mount_id.as_str());
        let dev_id = identity.map_or("", |id| id.dev_id.as_str());

        let argv_strings = [
            CString::new("studiofs-auto-unmount")
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid argv[0]"))?,
            CString::new("-c")
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid -c arg"))?,
            CString::new(WATCHDOG_SCRIPT)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid script"))?,
            CString::new("studiofs-auto-unmount")
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid $0"))?,
            path_to_cstring(fusermount3_path, "fusermount3 path")?,
            path_to_cstring(mount_point, "mount point path")?,
            CString::new(mount_id)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid mount id"))?,
            CString::new(dev_id)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid dev id"))?,
        ];
        let mut argv: Vec<*mut c_char> = argv_strings
            .iter()
            .map(|value| value.as_ptr().cast_mut())
            .collect();
        argv.push(std::ptr::null_mut());

        // Keep a minimal clean environment so test/case markers (e.g. xfstests)
        // or secrets are never inherited by the detached watchdog.
        let env_strings = [CString::new("PATH=/usr/bin:/bin")
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid PATH env"))?];
        let mut envp: Vec<*mut c_char> = env_strings
            .iter()
            .map(|value| value.as_ptr().cast_mut())
            .collect();
        envp.push(std::ptr::null_mut());

        let mut pid: libc::pid_t = 0;
        let mut ctrl_fd: c_int = -1;
        // SAFETY: all pointers in `sh_path`, `argv`, and `envp` are valid
        // NUL-terminated strings kept alive across this call, and `pid` and
        // `ctrl_fd` are valid writable out-parameters.
        let rc = unsafe {
            studiofs_linux_fuse_spawn_auto_unmount_watchdog(
                fuse_fd,
                sh_path.as_ptr(),
                argv.as_ptr(),
                envp.as_ptr(),
                &mut pid,
                &mut ctrl_fd,
            )
        };
        if rc != 0 {
            return Err(io::Error::from_raw_os_error(rc));
        }
        // SAFETY: `studiofs_linux_fuse_spawn_auto_unmount_watchdog` returned 0
        // and transferred sole ownership of the valid `ctrl_fd` pipe descriptor.
        let ctrl_fd = unsafe { OwnedFd::from_raw_fd(ctrl_fd) };
        Ok(Self {
            pid: Some(pid),
            ctrl_fd: Some(ctrl_fd),
        })
    }

    /// Tells the watchdog to exit cleanly without touching the mount point,
    /// then waits briefly to reap the direct child process.
    pub(crate) fn disarm_and_reap(&mut self) {
        if let Some(ctrl_fd) = self.ctrl_fd.take() {
            write_all_best_effort(ctrl_fd.as_raw_fd(), b"disarm\n");
            drop(ctrl_fd);
        }
        let Some(pid) = self.pid.take() else {
            return;
        };
        reap_child_bounded(pid, WATCHDOG_DISARM_TIMEOUT);
    }
}

impl Drop for AutoUnmountWatchdog {
    fn drop(&mut self) {
        self.disarm_and_reap();
    }
}

fn path_to_cstring(path: &Path, label: &str) -> io::Result<CString> {
    CString::new(path.as_os_str().as_bytes()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{label} contains an interior NUL byte"),
        )
    })
}

fn write_all_best_effort(fd: c_int, mut bytes: &[u8]) {
    while !bytes.is_empty() {
        // SAFETY: `fd` is owned by the caller and `bytes` is a valid slice.
        let written = unsafe { libc::write(fd, bytes.as_ptr().cast(), bytes.len()) };
        if written > 0 {
            let count = usize::try_from(written).unwrap_or(bytes.len());
            bytes = &bytes[count.min(bytes.len())..];
        } else if written < 0 && io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
            continue;
        } else {
            break;
        }
    }
}

fn reap_child_bounded(pid: libc::pid_t, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    let mut status: c_int = 0;
    loop {
        // SAFETY: `pid` is a direct child owned by `AutoUnmountWatchdog`.
        let waited = unsafe { libc::waitpid(pid, &mut status, libc::WNOHANG) };
        if waited == pid {
            return;
        }
        if waited < 0 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            return;
        }
        if Instant::now() >= deadline {
            warn!(
                pid,
                "Linux FUSE auto-unmount fallback watchdog did not exit after disarm; terminating"
            );
            // SAFETY: `pid` is still a live direct child owned by this process.
            unsafe {
                let _ = libc::kill(pid, libc::SIGKILL);
                while libc::waitpid(pid, &mut status, 0) < 0
                    && io::Error::last_os_error().raw_os_error() == Some(libc::EINTR)
                {
                }
            }
            return;
        }
        std::thread::sleep(WATCHDOG_REAP_POLL_INTERVAL);
    }
}

fn resolve_fusermount3_in_path(path_var: Option<&OsStr>) -> Option<PathBuf> {
    let path_var = path_var?;
    for dir in std::env::split_paths(path_var) {
        let candidate = dir.join("fusermount3");
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

fn detect_fusermount3_version(fusermount3_path: &Path) -> Option<(u32, u32, u32)> {
    let output = Command::new(fusermount3_path)
        .arg("-V")
        .stdin(Stdio::null())
        .output()
        .ok()?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    parse_fusermount3_version(&stdout).or_else(|| {
        let stderr = String::from_utf8_lossy(&output.stderr);
        parse_fusermount3_version(&stderr)
    })
}

fn parse_fusermount3_version(output: &str) -> Option<(u32, u32, u32)> {
    for token in output.split_whitespace() {
        let mut parts = token.split('.');
        let major = parts.next()?.parse::<u32>().ok();
        let minor = parts.next().and_then(|part| part.parse::<u32>().ok());
        let patch = parts.next().and_then(|part| {
            let digits = part
                .split(|ch: char| !ch.is_ascii_digit())
                .next()
                .unwrap_or("");
            digits.parse::<u32>().ok()
        });
        if let (Some(major), Some(minor)) = (major, minor) {
            return Some((major, minor, patch.unwrap_or(0)));
        }
    }
    None
}

fn fusermount3_needs_fallback_watchdog(
    euid: u32,
    allow_other: bool,
    version: Option<(u32, u32, u32)>,
) -> bool {
    if euid == 0 || allow_other {
        return false;
    }
    version.is_none_or(|ver| ver < FUSERMOUNT3_AUTO_UNMOUNT_FIX_VERSION)
}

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

fn find_mount_identity_in_mountinfo(mountinfo: &[u8], mount_point: &Path) -> Option<MountIdentity> {
    let mut matched = None;
    for line in mountinfo.split(|byte| *byte == b'\n') {
        let fields: Vec<&[u8]> = line
            .split(|byte| *byte == b' ')
            .filter(|field| !field.is_empty())
            .collect();
        if fields.len() < 8 {
            continue;
        }
        let Some(separator_index) = fields.iter().position(|field| *field == b"-") else {
            continue;
        };
        let Some(fs_type) = fields.get(separator_index + 1) else {
            continue;
        };
        if !fs_type.starts_with(b"fuse") {
            continue;
        }
        let decoded_mount = decode_mountinfo_path(fields[4]);
        if !decoded_mount.components().eq(mount_point.components()) {
            continue;
        }
        let Ok(mount_id) = std::str::from_utf8(fields[0]) else {
            continue;
        };
        let Ok(dev_id) = std::str::from_utf8(fields[2]) else {
            continue;
        };
        matched = Some(MountIdentity {
            mount_id: mount_id.to_owned(),
            dev_id: dev_id.to_owned(),
        });
    }
    matched
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt as _;

    #[test]
    fn parse_fusermount3_version_handles_release_and_prerelease_strings() {
        assert_eq!(
            parse_fusermount3_version("fusermount3 version: 3.14.0\n"),
            Some((3, 14, 0))
        );
        assert_eq!(
            parse_fusermount3_version("fusermount3 version: 3.10.2"),
            Some((3, 10, 2))
        );
        assert_eq!(
            parse_fusermount3_version("fusermount3 version: 3.15.0-rc1\n"),
            Some((3, 15, 0))
        );
        assert_eq!(
            parse_fusermount3_version("fusermount3 version: 3.17.4"),
            Some((3, 17, 4))
        );
        assert_eq!(parse_fusermount3_version(""), None);
        assert_eq!(
            parse_fusermount3_version("fusermount3 version: unknown"),
            None
        );
    }

    #[test]
    fn fallback_watchdog_policy_matches_libfuse_586_boundary() {
        assert!(fusermount3_needs_fallback_watchdog(
            1000,
            false,
            Some((3, 10, 2))
        ));
        assert!(fusermount3_needs_fallback_watchdog(
            1000,
            false,
            Some((3, 14, 0))
        ));
        assert!(fusermount3_needs_fallback_watchdog(
            1000,
            false,
            Some((3, 14, 99))
        ));
        assert!(fusermount3_needs_fallback_watchdog(1000, false, None));

        assert!(!fusermount3_needs_fallback_watchdog(
            1000,
            false,
            Some((3, 15, 0))
        ));
        assert!(!fusermount3_needs_fallback_watchdog(
            1000,
            false,
            Some((3, 17, 4))
        ));
        assert!(!fusermount3_needs_fallback_watchdog(
            1000,
            true,
            Some((3, 14, 0))
        ));
        assert!(!fusermount3_needs_fallback_watchdog(
            0,
            false,
            Some((3, 14, 0))
        ));
    }

    #[test]
    fn mountinfo_identity_matches_exact_fuse_mount_and_escaped_paths() {
        let mountinfo = b"\
80 1 8:1 / / rw,relatime shared:1 - ext4 /dev/sda1 rw\n\
455 80 0:127 / /tmp/my\\040mount rw,nosuid,nodev - fuse.studiofs vol1 rw,user_id=1000\n\
456 455 0:128 / /tmp/my\\040mount rw,nosuid,nodev - fuse.studiofs vol2 rw,user_id=1000\n\
457 80 0:129 / /tmp/other rw,relatime - tmpfs tmpfs rw\n";

        assert_eq!(
            find_mount_identity_in_mountinfo(mountinfo, Path::new("/tmp/my mount")),
            Some(MountIdentity {
                mount_id: "456".to_owned(),
                dev_id: "0:128".to_owned(),
            })
        );
        assert_eq!(
            find_mount_identity_in_mountinfo(mountinfo, Path::new("/tmp/other")),
            None
        );
        assert_eq!(
            find_mount_identity_in_mountinfo(mountinfo, Path::new("/tmp/missing")),
            None
        );
    }

    fn write_fake_fusermount3(dir: &Path, marker_file: &Path) -> PathBuf {
        let script_path = dir.join("fake-fusermount3");
        let script = format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\n",
            marker_file.display()
        );
        fs::write(&script_path, script).expect("write fake fusermount3");
        fs::set_permissions(&script_path, fs::Permissions::from_mode(0o755))
            .expect("chmod fake fusermount3");
        script_path
    }

    fn wait_for_file(path: &Path, timeout: Duration) -> Option<String> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Ok(contents) = fs::read_to_string(path)
                && !contents.is_empty()
            {
                return Some(contents);
            }
            if Instant::now() >= deadline {
                return None;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn watchdog_disarms_cleanly_without_running_unmount_command() {
        let temp = studiofs_test_support::workspace_target_tempdir("watchdog-disarm-");
        let marker = temp.path().join("invoked.txt");
        let fake_bin = write_fake_fusermount3(temp.path(), &marker);
        let missing_mount = temp.path().join("absent-mount");

        let mut watchdog =
            AutoUnmountWatchdog::spawn(-1, &fake_bin, &missing_mount, None).expect("spawn");
        watchdog.disarm_and_reap();

        assert!(
            !marker.exists(),
            "disarmed watchdog must not invoke fusermount3"
        );
    }

    #[test]
    fn watchdog_runs_unmount_command_when_control_pipe_closes_without_disarm() {
        let temp = studiofs_test_support::workspace_target_tempdir("watchdog-eof-");
        let marker = temp.path().join("invoked.txt");
        let fake_bin = write_fake_fusermount3(temp.path(), &marker);
        let dead_mount = temp.path().join("dead mount with spaces");

        let mut watchdog =
            AutoUnmountWatchdog::spawn(-1, &fake_bin, &dead_mount, None).expect("spawn");
        // Simulate SIGKILL closing the parent's control fd without writing "disarm\n".
        drop(watchdog.ctrl_fd.take());
        let pid = watchdog.pid.take().expect("watchdog pid");
        reap_child_bounded(pid, Duration::from_secs(5));

        let recorded = wait_for_file(&marker, Duration::from_secs(2))
            .expect("watchdog should invoke fusermount3 after abrupt control-pipe EOF");
        let args: Vec<&str> = recorded.lines().collect();
        assert_eq!(
            args,
            vec!["-u", "-z", "-q", "--", &dead_mount.display().to_string()]
        );
    }

    #[test]
    fn watchdog_skips_unmount_when_mountpoint_is_accessible() {
        let temp = studiofs_test_support::workspace_target_tempdir("watchdog-live-");
        let marker = temp.path().join("invoked.txt");
        let fake_bin = write_fake_fusermount3(temp.path(), &marker);
        let live_dir = temp.path().join("accessible-dir");
        fs::create_dir_all(&live_dir).expect("create accessible dir");

        let mut watchdog =
            AutoUnmountWatchdog::spawn(-1, &fake_bin, &live_dir, None).expect("spawn");
        drop(watchdog.ctrl_fd.take());
        let pid = watchdog.pid.take().expect("watchdog pid");
        reap_child_bounded(pid, Duration::from_secs(5));

        assert!(
            !marker.exists(),
            "watchdog must not unmount an accessible directory"
        );
    }
}
