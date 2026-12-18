use super::{Finding, Status};

pub(super) async fn driver() -> Finding {
    tokio::task::spawn_blocking(inspect)
        .await
        .unwrap_or_else(|_| Finding::unavailable("Driver inspection could not finish."))
}

#[cfg(target_os = "linux")]
fn inspect() -> Finding {
    use studiofs_linux_fuse::AllowOtherPermission;
    unsafe extern "C" {
        fn fuse_version() -> libc::c_int;
    }
    // SAFETY: the linked libfuse3 exports this argument-free version query.
    if unsafe { fuse_version() } < 302 || studiofs_linux_fuse::check_worker_configuration().is_err()
    {
        return Finding::new(
            Status::Fail,
            "fuse_incompatible",
            "Linux libfuse3 or worker settings are incompatible.",
            "Check the archive ABI and clear the worker override. Explicit limits require a 3.12+ build.",
        );
    }
    let permission = match crate::cli::settings::doctor_allow_other() {
        Ok(false) => AllowOtherPermission::Permitted,
        Ok(true) => match studiofs_linux_fuse::inspect_allow_other() {
            Ok(permission) => permission,
            Err(_) => {
                return Finding::new(
                    Status::Fail,
                    "allow_other_denied",
                    "Linux FUSE does not permit the saved allow_other setting.",
                    "Disable allow_other or ask the administrator to review user_allow_other in /etc/fuse.conf.",
                );
            }
        },
        Err(_) => {
            return Finding::new(
                Status::Unknown,
                "settings_unavailable",
                "Cannot verify saved Linux mount settings.",
                "Check HOME, XDG_CONFIG_HOME and the StudioFS configuration file.",
            );
        }
    };
    linux_runtime(permission, std::env::var_os("PATH"))
}

#[cfg(target_os = "linux")]
fn linux_runtime(
    permission: studiofs_linux_fuse::AllowOtherPermission,
    paths: Option<std::ffi::OsString>,
) -> Finding {
    use std::{
        ffi::CString,
        fs,
        os::unix::{
            ffi::OsStrExt,
            fs::{FileTypeExt, MetadataExt, OpenOptionsExt},
        },
    };
    let helper = paths.and_then(|paths| {
        std::env::split_paths(&paths).find_map(|dir| {
            let path = dir.join("fusermount3");
            let meta = fs::metadata(&path).ok()?;
            let path = CString::new(path.as_os_str().as_bytes()).ok()?;
            // SAFETY: the path is NUL-terminated and valid throughout the call.
            (meta.is_file() && unsafe { libc::access(path.as_ptr(), libc::X_OK) } == 0)
                .then_some(meta)
        })
    });
    let Some(helper) = helper else {
        return Finding::new(
            Status::Fail,
            "mount_helper_missing",
            "Linux fusermount3 is missing or not executable.",
            "Check PATH and the distribution FUSE runtime package.",
        );
    };
    let device = "/dev/fuse";
    let access = fs::metadata(device).and_then(|meta| {
        if !meta.file_type().is_char_device()
            || libc::major(meta.rdev()) != 10
            || libc::minor(meta.rdev()) != 229
        {
            return Err(std::io::ErrorKind::NotFound.into());
        }
        fs::OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW)
            .open(device)
    });
    if let Err(error) = access {
        return match error.kind() {
            std::io::ErrorKind::PermissionDenied => Finding::new(
                Status::Fail,
                "fuse_denied",
                "Linux denied access to /dev/fuse.",
                "Check device permissions and container device policy.",
            ),
            std::io::ErrorKind::NotFound => Finding::new(
                Status::Fail,
                "fuse_missing",
                "Linux FUSE device is absent or invalid.",
                "Check kernel FUSE support and device exposure.",
            ),
            _ => Finding::new(
                Status::Unknown,
                "fuse_unavailable",
                "Linux FUSE device could not be opened.",
                "Review kernel and device availability.",
            ),
        };
    }
    let status = fs::read_to_string("/proc/self/status").unwrap_or_default();
    if !mount_privileges(&status, helper.uid(), helper.mode()) {
        return Finding::new(
            Status::Unknown,
            "mount_permission_unknown",
            "Linux FUSE is present but helper privileges are unconfirmed.",
            "Review fusermount3 packaging and container mount policy.",
        );
    }
    // Deferred configuration cannot rule out a definite helper or device failure.
    if permission == studiofs_linux_fuse::AllowOtherPermission::Deferred {
        return Finding::new(
            Status::Unknown,
            "allow_other_unknown",
            "Only fusermount3 may be able to read the FUSE configuration.",
            "Ask the administrator to verify user_allow_other in /etc/fuse.conf.",
        );
    }
    Finding::new(
        Status::Pass,
        "fuse_ready",
        "Linux libfuse3, fusermount3 and device access checks passed.",
        "Verify the intended mount directory and sandbox policy separately. No mount was attempted.",
    )
}

#[cfg(target_os = "macos")]
fn inspect() -> Finding {
    use std::ffi::CStr;
    // SAFETY: these are static C strings and access only tests permissions.
    let executable = |path: &CStr| unsafe { libc::access(path.as_ptr(), libc::X_OK) == 0 };
    let selector = std::env::var("STUDIOFS_MOUNT_BACKEND").unwrap_or_default();
    match selector.trim().to_ascii_lowercase().as_str() {
        "fskit" if !studiofs_macfuse::FSKIT_AVAILABLE => Finding::new(
            Status::Fail,
            "fskit_unavailable",
            "This macOS build lacks MFMount support.",
            "Select legacy macFUSE or use a build with FSKit support.",
        ),
        "fskit" if !executable(c"/Volumes") => Finding::new(
            Status::Fail,
            "fskit_mount_root",
            "macOS FSKit cannot traverse /Volumes.",
            "Check permissions on the required mount root.",
        ),
        "fskit" => Finding::new(
            Status::Unknown,
            "fskit_permissions",
            "macOS FSKit is linked. Extension approval cannot be confirmed.",
            "Verify macFUSE extension approval and access to the mount directory in macOS settings.",
        ),
        "" | "legacy" | "macfuse" => {
            if !executable(c"/Library/Filesystems/macfuse.fs/Contents/Resources/mount_macfuse") {
                return Finding::new(
                    Status::Fail,
                    "macfuse_missing",
                    "macOS legacy macFUSE mount helper is missing or not executable.",
                    "Review the macFUSE installation and system extension approval.",
                );
            }
            if !studiofs_macfuse::low_level::allow_other_permitted() {
                return Finding::new(
                    Status::Warning,
                    "macfuse_restricted",
                    "macOS legacy macFUSE cannot confirm allow_other permission.",
                    "Check extension approval and group policy. Other users may be unable to access this mount.",
                );
            }
            Finding::new(
                Status::Pass,
                "macfuse_ready",
                "macOS legacy macFUSE helper and allow_other permission detected.",
                "Verify extension approval and the mount directory separately.",
            )
        }
        _ => Finding::new(
            Status::Fail,
            "backend_unsupported",
            "Unsupported macOS mount backend.",
            "Select macfuse or fskit with STUDIOFS_MOUNT_BACKEND.",
        ),
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
fn inspect() -> Finding {
    Finding::new(
        Status::Unknown,
        "unsupported_platform",
        "No driver check for this platform.",
        "Review the supported platforms.",
    )
}

#[cfg(windows)]
fn inspect() -> Finding {
    if studiofs_winfsp::ensure_winfsp_runtime_loaded().is_err() {
        return Finding::new(
            Status::Fail,
            "winfsp_unavailable",
            "Windows could not load the WinFsp runtime.",
            "Check the WinFsp installation and DLL architecture.",
        );
    }
    match winfsp_version() {
        Some((2, 1..)) => Finding::new(
            Status::Pass,
            "winfsp_ready",
            "Windows loaded a WinFsp 2.x runtime with the 2.1 interface or later.",
            "Kernel driver access and drive availability were not tested.",
        ),
        Some((0..=1, _) | (2, 0)) => Finding::new(
            Status::Fail,
            "winfsp_incompatible",
            "Windows loaded an older WinFsp runtime.",
            "Review the WinFsp 2.1 runtime requirement.",
        ),
        _ => Finding::new(
            Status::Unknown,
            "winfsp_version_unknown",
            "Windows loaded WinFsp but compatibility could not be verified.",
            "Check the installed DLL version against the WinFsp 2.1 interface.",
        ),
    }
}

#[cfg(windows)]
fn winfsp_version() -> Option<(u32, u32)> {
    use windows::{
        Win32::{
            Storage::FileSystem::{
                GetFileVersionInfoSizeW, GetFileVersionInfoW, VS_FIXEDFILEINFO, VerQueryValueW,
            },
            System::LibraryLoader::{GetModuleFileNameW, GetModuleHandleW},
        },
        core::{PCWSTR, w},
    };
    let module = match std::env::consts::ARCH {
        "x86_64" => w!("winfsp-x64.dll"),
        "aarch64" => w!("winfsp-a64.dll"),
        "x86" => w!("winfsp-x86.dll"),
        _ => return None,
    };
    // SAFETY: the bridge keeps the loaded DLL alive. The path buffer is
    // NUL-terminated and the fixed version record is copied before data drops.
    unsafe {
        let handle = GetModuleHandleW(module).ok()?;
        let mut path = vec![0u16; 32768];
        let n = GetModuleFileNameW(Some(handle), &mut path) as usize;
        if n == 0 || n >= path.len() {
            return None;
        }
        let path = PCWSTR(path.as_ptr());
        let size = GetFileVersionInfoSizeW(path, None);
        if size == 0 || size > 1024 * 1024 {
            return None;
        }
        let mut data = vec![0u8; size as usize];
        GetFileVersionInfoW(path, None, size, data.as_mut_ptr().cast()).ok()?;
        let mut ptr = std::ptr::null_mut();
        let mut len = 0;
        if !VerQueryValueW(data.as_ptr().cast(), w!("\\"), &mut ptr, &mut len).as_bool()
            || ptr.is_null()
            || (len as usize) < size_of::<VS_FIXEDFILEINFO>()
        {
            return None;
        }
        let version = ptr
            .cast::<VS_FIXEDFILEINFO>()
            .read_unaligned()
            .dwFileVersionMS;
        Some((version >> 16, version & 0xffff))
    }
}

#[cfg(target_os = "linux")]
fn mount_privileges(status: &str, uid: u32, mode: u32) -> bool {
    let field = |name: &str| {
        status
            .lines()
            .find_map(|s| s.strip_prefix(name))
            .map(str::trim)
    };
    const CAP_SYS_ADMIN: u64 = 1 << 21;
    let has_admin = |name| {
        field(name)
            .and_then(|s| u64::from_str_radix(s, 16).ok())
            .is_some_and(|caps| caps & CAP_SYS_ADMIN != 0)
    };
    has_admin("CapEff:")
        || (uid == 0
            && mode & 0o4000 != 0
            && field("NoNewPrivs:") == Some("0")
            && has_admin("CapBnd:"))
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn doctor_helper_privileges() {
    let base = "CapEff: 0\nNoNewPrivs: 0\n";
    let allowed = format!("{base}CapBnd: 200000");
    assert!(mount_privileges(&allowed, 0, 0o4755));
    assert!(mount_privileges("CapEff: 200000", 1000, 0o755));
    assert!(!mount_privileges(&allowed, 1000, 0o4755));
    assert!(!mount_privileges(&allowed, 0, 0o755));
    assert!(!mount_privileges(
        &allowed.replace("Privs: 0", "Privs: 1"),
        0,
        0o4755
    ));
    for mask in ["0", "invalid", ""] {
        assert!(!mount_privileges(
            &format!("{base}CapBnd: {mask}"),
            0,
            0o4755
        ));
    }
    assert!(!mount_privileges(base, 0, 0o4755));
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn doctor_deferred_allow_other_does_not_hide_missing_helper() {
    let result = linux_runtime(studiofs_linux_fuse::AllowOtherPermission::Deferred, None);
    assert_eq!(result.status, Status::Fail);
    assert_eq!(result.reason, "mount_helper_missing");
}
