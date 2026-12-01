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
/// - `$3`: required kernel `mount_id` from `/proc/self/mountinfo`
/// - `$4`: required kernel `major:minor` device id from `/proc/self/mountinfo`
/// - `$5`: required mount point field exactly as escaped in `/proc/self/mountinfo`
///
/// The captured mount must still be the topmost (last listed) mount at `$5`,
/// so a moved mount or a replacement stacked on the path is never detached.
const WATCHDOG_SCRIPT: &str = r#"msg=
if IFS= read -r msg && [ "$msg" = disarm ]; then
    exit 0
fi
if [ -z "$3" ] || [ -z "$4" ] || [ -z "$5" ]; then
    exit 0
fi
top=
while IFS=' ' read -r mid _ppid dev _root mnt _rest; do
    if [ "$mnt" = "$5" ]; then
        top="$mid $dev"
    fi
done < /proc/self/mountinfo
[ "$top" = "$3 $4" ] || exit 0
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
    #[cfg(test)]
    fn studiofs_linux_fuse_close_fds_via_proc_for_test(min_fd: c_int) -> c_int;
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct MountIdentity {
    mount_id: String,
    dev_id: String,
    /// Mount point field as escaped by the kernel in `/proc/self/mountinfo`.
    mount_field: String,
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
        let mountinfo = fs::read("/proc/self/mountinfo")?;
        let identity =
            find_mount_identity_in_mountinfo(&mountinfo, mount_point).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    format!(
                        "no mounted FUSE entry for {} in /proc/self/mountinfo",
                        mount_point.display()
                    ),
                )
            })?;
        debug!(
            ?version,
            ?identity,
            mount_point = %mount_point.display(),
            "spawning Linux FUSE auto-unmount fallback watchdog"
        );
        let watchdog = Self::spawn(fuse_fd, &fusermount3_path, mount_point, &identity)?;
        Ok(Some(watchdog))
    }

    fn spawn(
        fuse_fd: c_int,
        fusermount3_path: &Path,
        mount_point: &Path,
        identity: &MountIdentity,
    ) -> io::Result<Self> {
        if !fusermount3_path.is_absolute() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "fusermount3 path must be absolute",
            ));
        }
        if identity.mount_id.is_empty()
            || identity.dev_id.is_empty()
            || identity.mount_field.is_empty()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "mount identity must include non-empty mount_id, dev_id and mount point",
            ));
        }
        let sh_path = CString::new(WATCHDOG_SHELL_PATH)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid shell path"))?;
        let mount_id = identity.mount_id.as_str();
        let dev_id = identity.dev_id.as_str();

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
            CString::new(identity.mount_field.as_str()).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "invalid mount point field")
            })?,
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

fn is_executable_file(path: &Path) -> bool {
    let Ok(metadata) = fs::metadata(path) else {
        return false;
    };
    if !metadata.is_file() {
        return false;
    }
    let Ok(c_path) = CString::new(path.as_os_str().as_bytes()) else {
        return false;
    };
    // AT_EACCESS checks the effective IDs that execve will use, not the real IDs.
    // SAFETY: `c_path` is a valid NUL-terminated path string.
    unsafe {
        libc::faccessat(
            libc::AT_FDCWD,
            c_path.as_ptr(),
            libc::X_OK,
            libc::AT_EACCESS,
        ) == 0
    }
}

fn resolve_fusermount3_in_path(path_var: Option<&OsStr>) -> Option<PathBuf> {
    let path_var = path_var?;
    for dir in std::env::split_paths(path_var) {
        if !dir.is_absolute() {
            continue;
        }
        let candidate = dir.join("fusermount3");
        if is_executable_file(&candidate) {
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
        let Ok(mount_field) = std::str::from_utf8(fields[4]) else {
            continue;
        };
        matched = Some(MountIdentity {
            mount_id: mount_id.to_owned(),
            dev_id: dev_id.to_owned(),
            mount_field: mount_field.to_owned(),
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
                mount_field: "/tmp/my\\040mount".to_owned(),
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

    /// Returns the last mountinfo entry: nothing is listed after it, so it is
    /// guaranteed to be the topmost mount at its mount point.
    fn live_mount_identity_from_proc() -> MountIdentity {
        let mountinfo = fs::read("/proc/self/mountinfo").expect("read /proc/self/mountinfo");
        for line in mountinfo.split(|byte| *byte == b'\n').rev() {
            let fields: Vec<&[u8]> = line
                .split(|byte| *byte == b' ')
                .filter(|field| !field.is_empty())
                .collect();
            if fields.len() >= 5
                && let (Ok(mount_id), Ok(dev_id), Ok(mount_field)) = (
                    std::str::from_utf8(fields[0]),
                    std::str::from_utf8(fields[2]),
                    std::str::from_utf8(fields[4]),
                )
                && !mount_id.is_empty()
                && !dev_id.is_empty()
                && !mount_field.is_empty()
            {
                return MountIdentity {
                    mount_id: mount_id.to_owned(),
                    dev_id: dev_id.to_owned(),
                    mount_field: mount_field.to_owned(),
                };
            }
        }
        panic!("expected at least one mount entry in /proc/self/mountinfo");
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
    fn resolve_fusermount3_in_path_skips_non_executable_and_relative_entries() {
        let temp = studiofs_test_support::workspace_target_tempdir("resolve-fusermount3-");
        let nonexec_dir = temp.path().join("nonexec");
        let dir_shadow = temp.path().join("dir-shadow");
        let exec_dir = temp.path().join("exec");
        fs::create_dir_all(&nonexec_dir).expect("create nonexec dir");
        fs::create_dir_all(dir_shadow.join("fusermount3")).expect("create dir shadow");
        fs::create_dir_all(&exec_dir).expect("create exec dir");

        let nonexec_file = nonexec_dir.join("fusermount3");
        fs::write(&nonexec_file, "#!/bin/sh\nexit 0\n").expect("write nonexec shadow");
        fs::set_permissions(&nonexec_file, fs::Permissions::from_mode(0o644))
            .expect("chmod nonexec shadow");

        let exec_file = exec_dir.join("fusermount3");
        fs::write(&exec_file, "#!/bin/sh\nexit 0\n").expect("write exec fusermount3");
        fs::set_permissions(&exec_file, fs::Permissions::from_mode(0o755))
            .expect("chmod exec fusermount3");

        let rel_dir = std::env::current_dir()
            .ok()
            .and_then(|cwd| exec_dir.strip_prefix(&cwd).ok().map(Path::to_path_buf))
            .unwrap_or_else(|| PathBuf::from("relative-bin"));

        let relative_only =
            std::env::join_paths([Path::new(""), Path::new("."), rel_dir.as_path()])
                .expect("join relative PATH");
        assert_eq!(
            resolve_fusermount3_in_path(Some(relative_only.as_os_str())),
            None,
            "relative PATH entries must not be selected"
        );

        let mixed = std::env::join_paths([
            Path::new(""),
            rel_dir.as_path(),
            nonexec_dir.as_path(),
            dir_shadow.as_path(),
            exec_dir.as_path(),
        ])
        .expect("join mixed PATH");
        let resolved = resolve_fusermount3_in_path(Some(mixed.as_os_str()))
            .expect("should resolve executable fusermount3 after skipping invalid entries");
        assert_eq!(resolved, exec_file);
        assert!(resolved.is_absolute());
    }

    #[test]
    fn watchdog_script_refuses_cleanup_without_mount_identity() {
        let temp = studiofs_test_support::workspace_target_tempdir("watchdog-no-id-");
        let marker = temp.path().join("invoked.txt");
        let fake_bin = write_fake_fusermount3(temp.path(), &marker);
        let dead_mount = temp.path().join("absent-mount");

        for (mount_id, dev_id, mount_field) in [
            ("", "", ""),
            ("123", "", "/"),
            ("", "0:42", "/"),
            ("123", "0:42", ""),
        ] {
            let status = Command::new(WATCHDOG_SHELL_PATH)
                .arg("-c")
                .arg(WATCHDOG_SCRIPT)
                .arg("studiofs-auto-unmount")
                .arg(&fake_bin)
                .arg(&dead_mount)
                .arg(mount_id)
                .arg(dev_id)
                .arg(mount_field)
                .stdin(Stdio::null())
                .status()
                .expect("run watchdog script");
            assert!(
                status.success(),
                "script should exit 0 when identity is missing"
            );
            assert!(
                !marker.exists(),
                "script must refuse cleanup when mount_id={mount_id:?}, dev_id={dev_id:?}, or mount_field={mount_field:?} is empty"
            );
        }
    }

    #[test]
    fn watchdog_spawn_rejects_empty_identity_and_relative_helper() {
        let temp = studiofs_test_support::workspace_target_tempdir("watchdog-invalid-");
        let marker = temp.path().join("invoked.txt");
        let fake_bin = write_fake_fusermount3(temp.path(), &marker);
        let dead_mount = temp.path().join("absent-mount");
        let live_id = live_mount_identity_from_proc();

        let empty_mid = MountIdentity {
            mount_id: String::new(),
            ..live_id.clone()
        };
        let err = AutoUnmountWatchdog::spawn(-1, &fake_bin, &dead_mount, &empty_mid)
            .err()
            .expect("empty mount_id must fail");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

        let empty_dev = MountIdentity {
            dev_id: String::new(),
            ..live_id.clone()
        };
        let err = AutoUnmountWatchdog::spawn(-1, &fake_bin, &dead_mount, &empty_dev)
            .err()
            .expect("empty dev_id must fail");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

        let empty_field = MountIdentity {
            mount_field: String::new(),
            ..live_id.clone()
        };
        let err = AutoUnmountWatchdog::spawn(-1, &fake_bin, &dead_mount, &empty_field)
            .err()
            .expect("empty mount_field must fail");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

        let err = AutoUnmountWatchdog::spawn(
            -1,
            Path::new("relative/fusermount3"),
            &dead_mount,
            &live_id,
        )
        .err()
        .expect("relative fusermount3 path must fail");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn watchdog_spawn_fails_when_ctrl_fd_cannot_be_placed_above_fuse_fd() {
        let temp = studiofs_test_support::workspace_target_tempdir("watchdog-fd-order-");
        let marker = temp.path().join("invoked.txt");
        let fake_bin = write_fake_fusermount3(temp.path(), &marker);
        let dead_mount = temp.path().join("absent-mount");
        let live_id = live_mount_identity_from_proc();

        let err = AutoUnmountWatchdog::spawn(c_int::MAX, &fake_bin, &dead_mount, &live_id)
            .err()
            .expect("INT_MAX fuse_fd must fail rather than weakening fd ordering");
        assert_eq!(err.raw_os_error(), Some(libc::EINVAL));

        let mut rl = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: `rl` is a valid writable `rlimit` struct.
        if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut rl) } == 0
            && rl.rlim_cur != libc::RLIM_INFINITY
            && let Ok(limit_fd) = c_int::try_from(rl.rlim_cur)
        {
            let err = AutoUnmountWatchdog::spawn(limit_fd, &fake_bin, &dead_mount, &live_id)
                .err()
                .expect("F_DUPFD_CLOEXEC above RLIMIT_NOFILE must fail");
            assert!(
                matches!(err.raw_os_error(), Some(libc::EINVAL | libc::EMFILE)),
                "expected EINVAL or EMFILE, got {err}"
            );
        }
        assert!(
            !marker.exists(),
            "failed watchdog spawn must not invoke fusermount3"
        );
    }

    #[test]
    fn close_fds_via_proc_closes_descriptors_above_threshold() {
        let mut pipe_fds: [c_int; 2] = [-1, -1];
        // SAFETY: `pipe_fds` is a valid 2-element array.
        assert_eq!(
            unsafe { libc::pipe2(pipe_fds.as_mut_ptr(), libc::O_CLOEXEC) },
            0
        );
        // SAFETY: `pipe2` returned valid descriptors.
        let keep_fd = unsafe { OwnedFd::from_raw_fd(pipe_fds[0]) };
        // SAFETY: `pipe2` returned valid descriptors.
        let close_src = unsafe { OwnedFd::from_raw_fd(pipe_fds[1]) };

        let mut rl = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: `rl` is a valid writable `rlimit` struct.
        let high_target = if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut rl) } == 0
            && rl.rlim_cur != libc::RLIM_INFINITY
            && rl.rlim_cur > 65_600
        {
            65_600
        } else {
            (keep_fd.as_raw_fd().max(close_src.as_raw_fd()) + 32).max(64)
        };
        let min_fd = keep_fd.as_raw_fd() + 1;

        // SAFETY: child executes only async-signal-safe syscalls and `_exit`.
        let pid = unsafe { libc::fork() };
        assert!(pid >= 0, "fork failed: {}", io::Error::last_os_error());
        if pid == 0 {
            // SAFETY: child owns inherited copies of `close_src` and `keep_fd`.
            unsafe {
                let high_fd =
                    libc::fcntl(close_src.as_raw_fd(), libc::F_DUPFD_CLOEXEC, high_target);
                if high_fd < high_target {
                    libc::_exit(2);
                }
                let rc = studiofs_linux_fuse_close_fds_via_proc_for_test(min_fd);
                if rc != 0 {
                    libc::_exit(3);
                }
                if libc::fcntl(keep_fd.as_raw_fd(), libc::F_GETFD) < 0 {
                    libc::_exit(4);
                }
                if libc::fcntl(high_fd, libc::F_GETFD) != -1 {
                    libc::_exit(5);
                }
                libc::_exit(0);
            }
        }

        let mut status: c_int = 0;
        // SAFETY: `pid` is a direct child of this test.
        let waited = unsafe {
            let mut res;
            loop {
                res = libc::waitpid(pid, &mut status, 0);
                if res >= 0 || io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
                    break;
                }
            }
            res
        };
        assert_eq!(waited, pid);
        assert!(
            libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0,
            "proc fd-close child failed with raw status {status}"
        );
    }

    #[test]
    fn watchdog_disarms_cleanly_without_running_unmount_command() {
        let temp = studiofs_test_support::workspace_target_tempdir("watchdog-disarm-");
        let marker = temp.path().join("invoked.txt");
        let fake_bin = write_fake_fusermount3(temp.path(), &marker);
        let missing_mount = temp.path().join("absent-mount");
        let live_id = live_mount_identity_from_proc();

        let mut watchdog =
            AutoUnmountWatchdog::spawn(-1, &fake_bin, &missing_mount, &live_id).expect("spawn");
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
        let live_id = live_mount_identity_from_proc();

        let mut watchdog =
            AutoUnmountWatchdog::spawn(-1, &fake_bin, &dead_mount, &live_id).expect("spawn");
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
    fn watchdog_skips_unmount_when_identity_is_absent_from_mountinfo() {
        let temp = studiofs_test_support::workspace_target_tempdir("watchdog-stale-id-");
        let marker = temp.path().join("invoked.txt");
        let fake_bin = write_fake_fusermount3(temp.path(), &marker);
        let dead_mount = temp.path().join("absent-mount");
        let absent_id = MountIdentity {
            mount_id: "999999999".to_owned(),
            dev_id: "999:999".to_owned(),
            mount_field: "/".to_owned(),
        };

        let mut watchdog =
            AutoUnmountWatchdog::spawn(-1, &fake_bin, &dead_mount, &absent_id).expect("spawn");
        drop(watchdog.ctrl_fd.take());
        let pid = watchdog.pid.take().expect("watchdog pid");
        reap_child_bounded(pid, Duration::from_secs(5));

        assert!(
            !marker.exists(),
            "watchdog must not invoke fusermount3 when captured mount identity is no longer in /proc/self/mountinfo"
        );
    }

    #[test]
    fn watchdog_skips_unmount_when_captured_mount_is_not_topmost_at_path() {
        let temp = studiofs_test_support::workspace_target_tempdir("watchdog-moved-");
        let marker = temp.path().join("invoked.txt");
        let fake_bin = write_fake_fusermount3(temp.path(), &marker);
        let dead_mount = temp.path().join("absent-mount");
        // The captured mount still exists in /proc/self/mountinfo, but not at
        // the recorded mount point (e.g. moved elsewhere or replaced).
        let moved_id = MountIdentity {
            mount_field: "/studiofs-no-such-mount-point".to_owned(),
            ..live_mount_identity_from_proc()
        };

        let mut watchdog =
            AutoUnmountWatchdog::spawn(-1, &fake_bin, &dead_mount, &moved_id).expect("spawn");
        drop(watchdog.ctrl_fd.take());
        let pid = watchdog.pid.take().expect("watchdog pid");
        reap_child_bounded(pid, Duration::from_secs(5));

        assert!(
            !marker.exists(),
            "watchdog must not detach a path whose topmost mount is not the captured mount"
        );
    }

    #[test]
    fn watchdog_skips_unmount_when_mountpoint_is_accessible() {
        let temp = studiofs_test_support::workspace_target_tempdir("watchdog-live-");
        let marker = temp.path().join("invoked.txt");
        let fake_bin = write_fake_fusermount3(temp.path(), &marker);
        let live_dir = temp.path().join("accessible-dir");
        fs::create_dir_all(&live_dir).expect("create accessible dir");
        let live_id = live_mount_identity_from_proc();

        let mut watchdog =
            AutoUnmountWatchdog::spawn(-1, &fake_bin, &live_dir, &live_id).expect("spawn");
        drop(watchdog.ctrl_fd.take());
        let pid = watchdog.pid.take().expect("watchdog pid");
        reap_child_bounded(pid, Duration::from_secs(5));

        assert!(
            !marker.exists(),
            "watchdog must not unmount an accessible directory"
        );
    }
}
