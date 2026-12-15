//! Compare the locked installation with the image that supplied our build version.
//! Reopening current_exe() would follow a replacement made before the first open.

use same_file::Handle;

#[cfg(target_os = "linux")]
pub(super) fn matches(guard: &Handle) -> bool {
    Handle::from_path("/proc/self/exe").is_ok_and(|image| image == *guard)
}

#[cfg(windows)]
pub(super) fn matches(guard: &Handle) -> bool {
    use std::{ffi::c_void, os::windows::io::AsRawHandle};
    use windows::Win32::{
        Foundation::{CloseHandle, HANDLE},
        System::{
            LibraryLoader::GetModuleHandleW,
            Memory::{
                CreateFileMappingW, FILE_MAP_READ, MapViewOfFile, PAGE_READONLY, UnmapViewOfFile,
            },
        },
    };

    // ponytail: Native NT API (phnt/ntmmapi.h), since loader paths can outlive a rename.
    #[link(name = "ntdll")]
    unsafe extern "system" {
        fn NtAreMappedFilesTheSame(image: *mut c_void, data: *mut c_void) -> i32;
    }

    // SAFETY: NULL selects the main image. The guard owns the file throughout.
    // Compare its read-only data view while mapped, then release both resources.
    unsafe {
        let Ok(image) = GetModuleHandleW(None) else {
            return false;
        };
        let file = HANDLE(guard.as_file().as_raw_handle());
        let Ok(mapping) = CreateFileMappingW(file, None, PAGE_READONLY, 0, 0, None) else {
            return false;
        };
        let view = MapViewOfFile(mapping, FILE_MAP_READ, 0, 0, 1);
        let _ = CloseHandle(mapping);
        if view.Value.is_null() {
            return false;
        }
        let same = NtAreMappedFilesTheSame(image.0, view.Value) == 0;
        let _ = UnmapViewOfFile(view);
        same
    }
}

#[cfg(target_os = "macos")]
pub(super) fn matches(guard: &Handle) -> bool {
    use std::os::unix::fs::MetadataExt;

    // XNU bsd/sys/proc_info.h: proc_regionwithpathinfo. libc exposes only the vnode part.
    const PROC_PIDREGIONPATHINFO: i32 = 8;
    #[repr(C)]
    struct Region {
        // proc_regioninfo fields preceding pri_address and pri_size.
        unused: [u64; 10],
        address: u64,
        size: u64,
        vnode: libc::vnode_info_path,
    }

    let Ok(file) = guard.as_file().metadata() else {
        return false;
    };
    // Query the vnode backing this function's code in the main executable.
    let pc = matches as *const () as u64;
    let len = size_of::<Region>() as i32;
    // SAFETY: Region contains only integers and arrays. The kernel writes at most
    // len bytes to our zero-initialized buffer, and we require the complete record.
    let mut region: Region = unsafe { std::mem::zeroed() };
    let read = unsafe {
        libc::proc_pidinfo(
            libc::getpid(),
            PROC_PIDREGIONPATHINFO,
            pc,
            (&raw mut region).cast(),
            len,
        )
    };
    let stat = region.vnode.vip_vi.vi_stat;
    read == len
        && pc.wrapping_sub(region.address) < region.size
        && stat.vst_ino != 0
        && stat.vst_ino == file.ino()
        && stat.vst_dev as u64 == file.dev()
}

#[cfg(not(any(windows, target_os = "linux", target_os = "macos")))]
pub(super) fn matches(_: &Handle) -> bool {
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::upgrade::install;

    #[test]
    fn running_image_rejects_an_identical_copy_at_the_same_path() {
        let exe = std::env::current_exe().unwrap();
        if exe.file_name().unwrap() == "image-fixture.exe" {
            let bytes = std::fs::read(&exe).unwrap();
            let guard = Handle::from_file(install::exclusive(&exe).unwrap()).unwrap();
            assert!(matches(&guard));
            install::replace(&exe, &bytes, &semver::Version::new(2, 0, 0)).unwrap();
            drop(guard);
            let replacement = Handle::from_file(install::exclusive(&exe).unwrap()).unwrap();
            assert!(!matches(&replacement));
            return;
        }
        let dir = studiofs_test_support::workspace_target_tempdir("upgrade-image-");
        let copy = dir.path().join("image-fixture.exe");
        std::fs::copy(exe, &copy).unwrap();
        let status = std::process::Command::new(copy)
            .arg("running_image_rejects_an_identical_copy_at_the_same_path")
            .status()
            .unwrap();
        assert!(status.success());
    }
}
