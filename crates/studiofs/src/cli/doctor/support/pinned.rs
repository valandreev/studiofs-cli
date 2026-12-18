//! Keep every mutation relative to the validated directory even if another
//! filesystem covers its path between verification and a syscall.
use std::{
    ffi::{CString, OsStr},
    fs::File,
    io,
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::{ffi::OsStrExt, fs::OpenOptionsExt},
    },
    path::Path,
};

pub(super) fn open(path: &Path) -> io::Result<File> {
    #[cfg(target_os = "linux")]
    let access = libc::O_PATH;
    #[cfg(target_os = "macos")]
    let access = libc::O_SEARCH;
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    let access = 0;
    File::options()
        .read(true)
        .custom_flags(access | libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(path)
}

pub(super) struct Stage<'a> {
    directory: &'a File,
    name: CString,
    cleanup: bool,
}

pub(super) fn create(directory: &File) -> io::Result<(File, Stage<'_>)> {
    let name = CString::new(format!(".studiofs-{}", uuid::Uuid::new_v4()))?;
    // SAFETY: the directory and single-component C string stay live, and
    // O_CREAT receives the required promoted mode argument.
    let fd = unsafe {
        libc::openat(
            directory.as_raw_fd(),
            name.as_ptr(),
            libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_WRONLY | libc::O_CLOEXEC,
            0o600 as libc::c_uint,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: openat returned a new owned descriptor.
    let file = unsafe { File::from_raw_fd(fd) };
    Ok((
        file,
        Stage {
            directory,
            name,
            cleanup: true,
        },
    ))
}

impl Stage<'_> {
    pub(super) fn publish(mut self, name: &OsStr) -> io::Result<()> {
        let fd = self.directory.as_raw_fd();
        let target = CString::new(name.as_bytes())?;
        let from = self.name.as_ptr();
        let to = target.as_ptr();
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            // SAFETY: both names are live, NUL-terminated basenames relative
            // to the borrowed descriptor. Exclusive rename needs no hard links.
            let result = unsafe {
                #[cfg(target_os = "linux")]
                {
                    libc::syscall(
                        libc::SYS_renameat2,
                        fd,
                        from,
                        fd,
                        to,
                        libc::RENAME_NOREPLACE,
                    )
                }
                #[cfg(target_os = "macos")]
                {
                    libc::renameatx_np(fd, from, fd, to, libc::RENAME_EXCL)
                }
            };
            if result == 0 {
                self.cleanup = false;
                return Ok(());
            }
            let error = io::Error::last_os_error();
            if !rename_unsupported(error.raw_os_error()) {
                return Err(error);
            }
        }
        // SAFETY: same live descriptor and basenames. linkat refuses existing entries.
        if unsafe { libc::linkat(fd, from, fd, to, 0) } != 0 {
            return Err(io::Error::last_os_error());
        }
        self.remove()
    }

    fn remove(&mut self) -> io::Result<()> {
        // SAFETY: the directory and staging basename are owned or borrowed by self.
        if unsafe { libc::unlinkat(self.directory.as_raw_fd(), self.name.as_ptr(), 0) } != 0 {
            return Err(io::Error::last_os_error());
        }
        self.cleanup = false;
        Ok(())
    }
}

impl Drop for Stage<'_> {
    fn drop(&mut self) {
        if self.cleanup {
            let _ = self.remove();
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn rename_unsupported(errno: Option<i32>) -> bool {
    // ENOTSUP aliases EOPNOTSUPP on Linux but is distinct on macOS.
    matches!(errno, Some(libc::ENOSYS | libc::EINVAL | libc::EOPNOTSUPP))
        || errno == Some(libc::ENOTSUP)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn support_report_exclusive_rename_fallback() {
    for errno in [libc::ENOSYS, libc::EINVAL, libc::EOPNOTSUPP, libc::ENOTSUP] {
        assert!(rename_unsupported(Some(errno)), "{errno}");
    }
    for errno in [libc::EEXIST, libc::EACCES, libc::EPERM] {
        assert!(!rename_unsupported(Some(errno)), "{errno}");
    }
}
