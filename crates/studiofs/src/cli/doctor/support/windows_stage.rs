//! Keep report mutations anchored to the directory validated by the caller.
use std::{
    ffi::OsStr,
    fs::File,
    io,
    mem::{offset_of, size_of},
    os::windows::{
        ffi::OsStrExt,
        io::{AsRawHandle, FromRawHandle},
    },
};
use windows::{
    Wdk::{
        Foundation::OBJECT_ATTRIBUTES,
        Storage::FileSystem::{
            FILE_CREATE, FILE_DISPOSITION_INFORMATION, FILE_NON_DIRECTORY_FILE,
            FILE_RENAME_INFORMATION, FILE_SYNCHRONOUS_IO_NONALERT, FileDispositionInformation,
            FileRenameInformation, NtCreateFile, NtSetInformationFile,
        },
    },
    Win32::{
        Foundation::{HANDLE, UNICODE_STRING},
        Storage::FileSystem::{DELETE, FILE_ATTRIBUTE_NORMAL, FILE_GENERIC_WRITE, FILE_SHARE_MODE},
        System::IO::IO_STATUS_BLOCK,
    },
    core::PWSTR,
};

pub(super) struct Stage<'a> {
    pub(super) file: File,
    directory: &'a same_file::Handle,
    published: bool,
}

fn root(directory: &same_file::Handle) -> HANDLE {
    HANDLE(directory.as_file().as_raw_handle())
}

pub(super) fn create(directory: &same_file::Handle) -> io::Result<Stage<'_>> {
    let mut name: Vec<_> = format!(".studiofs-{}", uuid::Uuid::new_v4())
        .encode_utf16()
        .collect();
    let bytes =
        u16::try_from(size_of_val(name.as_slice())).map_err(|_| io::ErrorKind::InvalidInput)?;
    let object_name = UNICODE_STRING {
        Length: bytes,
        MaximumLength: bytes,
        Buffer: PWSTR(name.as_mut_ptr()),
    };
    let attributes = OBJECT_ATTRIBUTES {
        Length: size_of::<OBJECT_ATTRIBUTES>() as u32,
        RootDirectory: root(directory),
        ObjectName: &object_name,
        ..Default::default()
    };
    let mut handle = HANDLE::default();
    // SAFETY: The directory, counted UTF-16 name and output buffers remain
    // live through the synchronous call. FILE_CREATE excludes existing names.
    unsafe {
        NtCreateFile(
            &mut handle,
            FILE_GENERIC_WRITE | DELETE,
            &attributes,
            &mut IO_STATUS_BLOCK::default(),
            None,
            FILE_ATTRIBUTE_NORMAL,
            FILE_SHARE_MODE(0),
            FILE_CREATE,
            FILE_NON_DIRECTORY_FILE | FILE_SYNCHRONOUS_IO_NONALERT,
            None,
            0,
        )
        .ok()?;
    }
    // SAFETY: Successful creation transfers a fresh handle to this sole owner.
    let file = unsafe { File::from_raw_handle(handle.0) };
    Ok(Stage {
        file,
        directory,
        published: false,
    })
}

impl Stage<'_> {
    pub(super) fn publish(mut self, name: &OsStr) -> io::Result<()> {
        if name.is_empty()
            || name == "."
            || name == ".."
            || name
                .as_encoded_bytes()
                .iter()
                .any(|b| matches!(*b, 0 | b'/' | b':' | b'\\'))
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let name: Vec<_> = name.encode_wide().collect();
        let bytes =
            u16::try_from(size_of_val(name.as_slice())).map_err(|_| io::ErrorKind::InvalidInput)?;
        let length = (offset_of!(FILE_RENAME_INFORMATION, FileName) + usize::from(bytes))
            .max(size_of::<FILE_RENAME_INFORMATION>());
        // Allocate aligned storage for the header and its variable-length tail.
        // Zero flags leave ReplaceIfExists disabled.
        let mut buffer = vec![0usize; length.div_ceil(size_of::<usize>())];
        let info = buffer.as_mut_ptr().cast::<FILE_RENAME_INFORMATION>();
        // SAFETY: The allocation is pointer-aligned and covers the entire
        // counted name. Both handles and buffers outlive the synchronous call.
        unsafe {
            (*info).RootDirectory = root(self.directory);
            (*info).FileNameLength = u32::from(bytes);
            (&raw mut (*info).FileName)
                .cast::<u16>()
                .copy_from_nonoverlapping(name.as_ptr(), name.len());
            NtSetInformationFile(
                HANDLE(self.file.as_raw_handle()),
                &mut IO_STATUS_BLOCK::default(),
                info.cast(),
                length as u32,
                FileRenameInformation,
            )
            .ok()?;
        }
        self.published = true;
        Ok(())
    }
}

impl Drop for Stage<'_> {
    fn drop(&mut self) {
        if !self.published {
            let disposition = FILE_DISPOSITION_INFORMATION { DeleteFile: true };
            // SAFETY: The exclusive file remains open with DELETE access until
            // after this synchronous request, when File closes the handle.
            unsafe {
                let _ = NtSetInformationFile(
                    HANDLE(self.file.as_raw_handle()),
                    &mut IO_STATUS_BLOCK::default(),
                    (&raw const disposition).cast(),
                    size_of::<FILE_DISPOSITION_INFORMATION>() as u32,
                    FileDispositionInformation,
                );
            }
        }
    }
}
