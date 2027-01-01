//! Synchronous NTFS operations for the headless backup destination.
#![cfg(windows)]
use std::{
    fs::File,
    io,
    mem::{offset_of, size_of, size_of_val},
    os::windows::{
        fs::MetadataExt,
        io::{AsRawHandle, FromRawHandle},
    },
    ptr::{null, null_mut},
};
use windows_sys::{
    Wdk::{Foundation::OBJECT_ATTRIBUTES, Storage::FileSystem as nt},
    Win32::{Foundation::*, Storage::FileSystem::*, System::IO::IO_STATUS_BLOCK},
};
mod security;
pub use security::{DIRECTORY, EXECUTABLE, PRIVATE, permissions, set_executable};

fn refused() -> io::Error {
    io::ErrorKind::PermissionDenied.into()
}
fn handle(f: &File) -> HANDLE {
    f.as_raw_handle()
}
fn ok(result: i32) -> io::Result<()> {
    if result == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}
fn status(code: i32) -> io::Result<()> {
    if code == 0 {
        return Ok(());
    }
    // SAFETY: pure NTSTATUS conversion.
    Err(io::Error::from_raw_os_error(
        unsafe { RtlNtStatusToDosError(code) } as i32,
    ))
}

pub fn validate(name: &str) -> io::Result<()> {
    let base = name
        .split('.')
        .next()
        .unwrap_or_default()
        .trim_end_matches(' ')
        .to_ascii_uppercase();
    if name.is_empty()
        || name.encode_utf16().count() > 255
        || name.ends_with([' ', '.'])
        || name.chars().any(|c| c < ' ' || r#"<>:"/\|?*"#.contains(c))
        || matches!(
            base.as_str(),
            "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
        )
        || base
            .strip_prefix("COM")
            .or_else(|| base.strip_prefix("LPT"))
            .is_some_and(|x| {
                matches!(
                    x,
                    "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
                )
            })
    {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Access {
    Ancestor,
    Directory,
    PrivateDirectory,
    Read,
    CreateFile,
    CreateDirectory,
    Marker,
    NewMarker,
    Inventory,
}

pub fn open(parent: &File, name: &str, access: Access) -> io::Result<File> {
    use Access::*;
    validate(name)?;
    let (rights, share, disp, kind) = match access {
        Ancestor => (0x1200a0, 3, nt::FILE_OPEN, nt::FILE_DIRECTORY_FILE),
        Directory => (0x1201ff, 3, nt::FILE_OPEN, nt::FILE_DIRECTORY_FILE),
        PrivateDirectory => (0x1201ff, 3, nt::FILE_OPEN_IF, nt::FILE_DIRECTORY_FILE),
        Read => (FILE_GENERIC_READ | DELETE, 7, nt::FILE_OPEN, 0),
        CreateFile => (
            PRIVATE | WRITE_DAC,
            7,
            nt::FILE_CREATE,
            nt::FILE_NON_DIRECTORY_FILE,
        ),
        CreateDirectory => (DIRECTORY, 7, nt::FILE_CREATE, nt::FILE_DIRECTORY_FILE),
        Marker | NewMarker | Inventory => (
            PRIVATE,
            0,
            match access {
                Marker => nt::FILE_OPEN,
                NewMarker => nt::FILE_CREATE,
                _ => nt::FILE_OPEN_IF,
            },
            nt::FILE_NON_DIRECTORY_FILE,
        ),
    };
    let mut wide: Vec<_> = name.encode_utf16().collect();
    let len = size_of_val(wide.as_slice()) as u16;
    let us = UNICODE_STRING {
        Length: len,
        MaximumLength: len,
        Buffer: wide.as_mut_ptr(),
    };
    let mut security = security::Security::new()?;
    let sd = security.descriptor(if kind == nt::FILE_DIRECTORY_FILE {
        DIRECTORY
    } else {
        PRIVATE
    })?;
    let oa = OBJECT_ATTRIBUTES {
        Length: size_of::<OBJECT_ATTRIBUTES>() as u32,
        RootDirectory: handle(parent),
        ObjectName: &us,
        Attributes: 0x40,
        SecurityDescriptor: if disp == nt::FILE_OPEN { null() } else { &sd },
        ..Default::default()
    };
    let mut raw = null_mut();
    // SAFETY: all counted buffers, security data and parent remain live through
    // synchronous open. Success transfers exactly one new handle to File.
    let f = unsafe {
        status(nt::NtCreateFile(
            &mut raw,
            rights,
            &oa,
            &mut IO_STATUS_BLOCK::default(),
            null(),
            0,
            share,
            disp,
            kind | nt::FILE_OPEN_REPARSE_POINT | nt::FILE_SYNCHRONOUS_IO_NONALERT,
            null(),
            0,
        ))?;
        File::from_raw_handle(raw)
    };
    let meta = f.metadata()?;
    if meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 || !exact(&f, &wide)? {
        return Err(refused());
    }
    if !meta.is_dir() && !single_link(&f)? {
        return Err(refused());
    }
    if access != Ancestor {
        let mask = permissions(&f)?;
        if !(if meta.is_dir() {
            mask == DIRECTORY
        } else {
            mask == PRIVATE || (access == Read && mask == EXECUTABLE)
        }) {
            return Err(refused());
        }
    }
    Ok(f)
}

// FileNameInfo yields the normalized long name, excluding 8.3 and case aliases.
fn exact(f: &File, name: &[u16]) -> io::Result<bool> {
    let mut buf = vec![0u32; 16386];
    // SAFETY: the aligned output starts with a byte length and UTF-16 tail.
    unsafe {
        ok(GetFileInformationByHandleEx(
            handle(f),
            FileNameInfo,
            buf.as_mut_ptr().cast(),
            size_of_val(buf.as_slice()) as u32,
        ))?;
        let n = buf[0] as usize;
        if !n.is_multiple_of(2) || n > (buf.len() - 1) * 4 {
            return Err(refused());
        }
        let path = std::slice::from_raw_parts(buf[1..].as_ptr().cast::<u16>(), n / 2);
        Ok(path.rsplit(|c| *c == 92).next() == Some(name))
    }
}

pub fn identity(f: &File) -> io::Result<(u64, [u8; 16])> {
    let mut info = FILE_ID_INFO::default();
    // SAFETY: FileIdInfo writes exactly FILE_ID_INFO.
    unsafe {
        ok(GetFileInformationByHandleEx(
            handle(f),
            FileIdInfo,
            (&raw mut info).cast(),
            size_of_val(&info) as u32,
        ))?
    };
    Ok((info.VolumeSerialNumber, info.FileId.Identifier))
}

pub fn rename(file: &File, parent: &File, name: &str, replace: bool) -> io::Result<()> {
    validate(name)?;
    let wide: Vec<_> = name.encode_utf16().collect();
    let bytes = size_of_val(wide.as_slice());
    let size = (offset_of!(nt::FILE_RENAME_INFORMATION, FileName) + bytes)
        .max(size_of::<nt::FILE_RENAME_INFORMATION>());
    let mut buffer = vec![0usize; size.div_ceil(size_of::<usize>())];
    let info = buffer.as_mut_ptr().cast::<nt::FILE_RENAME_INFORMATION>();
    // SAFETY: pointer-aligned buffer covers header and full counted tail.
    unsafe {
        (*info).Anonymous.ReplaceIfExists = replace;
        (*info).RootDirectory = handle(parent);
        (*info).FileNameLength = bytes as u32;
        (&raw mut (*info).FileName)
            .cast::<u16>()
            .copy_from_nonoverlapping(wide.as_ptr(), wide.len());
        status(nt::NtSetInformationFile(
            handle(file),
            &mut IO_STATUS_BLOCK::default(),
            info.cast(),
            size as u32,
            nt::FileRenameInformation,
        ))
    }
}
pub fn dispose(file: &File) -> io::Result<()> {
    let info = FILE_DISPOSITION_INFO { DeleteFile: true };
    // SAFETY: class matches the live disposition buffer.
    unsafe {
        ok(SetFileInformationByHandle(
            handle(file),
            FileDispositionInfo,
            (&raw const info).cast(),
            size_of_val(&info) as u32,
        ))
    }
}

pub fn require_local_drive(letter: u8) -> io::Result<()> {
    let root = [u16::from(letter), 58, 92, 0];
    // SAFETY: root is a NUL-terminated drive root. Reject mapped drives
    // before opening a component. The volume GUID and NTFS checks follow.
    match unsafe { GetDriveTypeW(root.as_ptr()) } {
        2 | 3 => Ok(()),
        _ => Err(refused()),
    }
}

fn check_volume(fs: &[u16; 16], flags: u32) -> io::Result<()> {
    if fs[..5] != [78, 84, 70, 83, 0] {
        return Err(refused());
    }
    if flags & 0x80000 != 0 {
        return Err(io::ErrorKind::ReadOnlyFilesystem.into());
    }
    Ok(())
}
#[test]
fn ntfs_read_only_volume() {
    let mut fs = [0u16; 16];
    fs[..4].copy_from_slice(&[78, 84, 70, 83]);
    assert_eq!(
        check_volume(&fs, 0x80000).unwrap_err().kind(),
        io::ErrorKind::ReadOnlyFilesystem
    );
}
pub fn available(dir: &File) -> io::Result<u64> {
    volume_space(dir, false)
}
/// A DOS drive can name a subtree. Its apparent root must resolve to
/// the volume itself so the caller cannot skip any real ancestor.
pub fn require_volume_root(dir: &File) -> io::Result<()> {
    volume_space(dir, true).map(|_| ())
}
fn volume_space(dir: &File, require_root: bool) -> io::Result<u64> {
    let mut fs = [0u16; 16];
    let mut flags = 0;
    let mut path = vec![0u16; 32768];
    let mut bytes = 0;
    // SAFETY: all writable lengths match their buffers; request a volume GUID
    // path so a mapped share cannot be mistaken for a local NTFS volume.
    unsafe {
        ok(GetVolumeInformationByHandleW(
            handle(dir),
            null_mut(),
            0,
            null_mut(),
            null_mut(),
            &mut flags,
            fs.as_mut_ptr(),
            16,
        ))?;
        check_volume(&fs, flags)?;
        let n = GetFinalPathNameByHandleW(
            handle(dir),
            path.as_mut_ptr(),
            path.len() as u32,
            VOLUME_NAME_GUID,
        ) as usize;
        if n == 0 || n >= path.len() {
            return Err(refused());
        }
        if require_root {
            let full = String::from_utf16(&path[..n]).map_err(|_| refused())?;
            if !full.starts_with(r"\\?\Volume{")
                || full.split_once('}').map(|(_, tail)| tail) != Some("\\")
            {
                return Err(refused());
            }
        }
        ok(GetDiskFreeSpaceExW(
            path.as_ptr(),
            &mut bytes,
            null_mut(),
            null_mut(),
        ))?;
    }
    Ok(bytes)
}

pub fn empty(dir: &File) -> io::Result<bool> {
    let mut buf = vec![0u64; 8192];
    let mut class = FileIdBothDirectoryRestartInfo;
    loop {
        // SAFETY: aligned initialized storage. Validate offsets and variable names
        // before examining any entry.
        unsafe {
            if GetFileInformationByHandleEx(
                handle(dir),
                class,
                buf.as_mut_ptr().cast(),
                size_of_val(buf.as_slice()) as u32,
            ) == 0
            {
                let e = io::Error::last_os_error();
                return if e.raw_os_error() == Some(18) {
                    Ok(true)
                } else {
                    Err(e)
                };
            }
            class = FileIdBothDirectoryInfo;
            let mut rest = buf.as_slice();
            loop {
                let len = size_of_val(rest);
                if len < size_of::<FILE_ID_BOTH_DIR_INFO>() {
                    return Err(refused());
                }
                let p = rest.as_ptr().cast::<FILE_ID_BOTH_DIR_INFO>();
                let bytes = (*p).FileNameLength as usize;
                if bytes > len - offset_of!(FILE_ID_BOTH_DIR_INFO, FileName)
                    || !bytes.is_multiple_of(2)
                {
                    return Err(refused());
                }
                let name =
                    std::slice::from_raw_parts((&raw const (*p).FileName).cast::<u16>(), bytes / 2);
                if !matches!(name, [46] | [46, 46]) {
                    return Ok(false);
                }
                let next = (*p).NextEntryOffset as usize;
                if next == 0 {
                    break;
                }
                if !next.is_multiple_of(8) || next >= len {
                    return Err(refused());
                }
                rest = &rest[next / 8..];
            }
        }
    }
}

pub fn single_link(file: &File) -> io::Result<bool> {
    let raw = handle(file);
    let mut info = FILE_STANDARD_INFO::default();
    // SAFETY: class and output type match.
    unsafe {
        ok(GetFileInformationByHandleEx(
            raw,
            FileStandardInfo,
            (&raw mut info).cast(),
            size_of_val(&info) as u32,
        ))?
    };
    Ok(info.NumberOfLinks == 1)
}
