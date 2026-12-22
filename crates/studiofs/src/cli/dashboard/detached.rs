//! Start a Windows process that inherits no handle of this one.
//!
//! `std::process::Command` lets a child inherit every inheritable handle. That
//! includes handles this process never used, such as the captured output of a
//! script that runs a mount. Its reader would wait until the service exits.
use std::{
    ffi::OsString,
    io,
    os::windows::{
        ffi::OsStrExt,
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
        process::ExitStatusExt,
    },
    process::{Command, ExitStatus},
};
use windows::{
    Win32::{
        Foundation::{CloseHandle, HANDLE, WAIT_OBJECT_0, WAIT_TIMEOUT},
        System::Threading::{
            CREATE_NEW_PROCESS_GROUP, CREATE_UNICODE_ENVIRONMENT, CreateProcessW, DETACHED_PROCESS,
            GetExitCodeProcess, INFINITE, PROCESS_INFORMATION, STARTUPINFOW, TerminateProcess,
            WaitForSingleObject,
        },
    },
    core::{HSTRING, PCWSTR, PWSTR},
};

/// The part of `std::process::Child` that the launcher needs. `Command` cannot
/// turn inheritance off in stable Rust, and a `Child` cannot be built by hand.
pub(super) struct Child {
    process: OwnedHandle,
    id: u32,
}

impl Child {
    pub(super) fn id(&self) -> u32 {
        self.id
    }

    pub(super) fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        self.wait_for(0)
    }

    pub(super) fn wait(&mut self) -> io::Result<ExitStatus> {
        self.wait_for(INFINITE)?
            .ok_or_else(|| io::ErrorKind::TimedOut.into())
    }

    pub(super) fn kill(&mut self) -> io::Result<()> {
        // SAFETY: the owned process handle is open and has full access.
        Ok(unsafe { TerminateProcess(self.handle(), 1) }?)
    }

    fn handle(&self) -> HANDLE {
        HANDLE(self.process.as_raw_handle())
    }

    fn wait_for(&self, milliseconds: u32) -> io::Result<Option<ExitStatus>> {
        // SAFETY: the owned process handle stays open during the wait.
        match unsafe { WaitForSingleObject(self.handle(), milliseconds) } {
            WAIT_OBJECT_0 => {
                let mut code = 0;
                // SAFETY: the handle is open and `code` outlives the call.
                unsafe { GetExitCodeProcess(self.handle(), &raw mut code) }?;
                Ok(Some(ExitStatus::from_raw(code)))
            }
            WAIT_TIMEOUT => Ok(None),
            _ => Err(io::Error::last_os_error()),
        }
    }
}

/// Uses the program, arguments, environment and directory of `command`. The
/// process gets no console and no standard streams, whatever `command` says.
pub(super) fn spawn(command: &Command) -> io::Result<Child> {
    let program = command.get_program();
    let mut line = OsString::new();
    for part in std::iter::once(program).chain(command.get_args()) {
        // ponytail: enough for our own fixed arguments; escape them if one ever
        // has a quote or ends with a backslash.
        let bytes = part.as_encoded_bytes();
        if bytes.contains(&b'"') || bytes.ends_with(b"\\") {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        for piece in ["\"".as_ref(), part, "\" ".as_ref()] {
            line.push(piece);
        }
    }
    let mut line: Vec<u16> = line.encode_wide().chain([0]).collect();
    let environment = environment(command);
    let directory = command
        .get_current_dir()
        .map(|directory| HSTRING::from(directory.as_os_str()));
    let startup = STARTUPINFOW {
        cb: size_of::<STARTUPINFOW>() as u32,
        ..Default::default()
    };
    let mut started = PROCESS_INFORMATION::default();
    // SAFETY: every string and the environment block are NUL-terminated and
    // outlive the call, and the command line is writable as required.
    unsafe {
        CreateProcessW(
            &HSTRING::from(program),
            Some(PWSTR(line.as_mut_ptr())),
            None,
            None,
            false,
            DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP | CREATE_UNICODE_ENVIRONMENT,
            Some(environment.as_ptr().cast()),
            directory
                .as_ref()
                .map_or(PCWSTR::null(), |directory| PCWSTR(directory.as_ptr())),
            &raw const startup,
            &raw mut started,
        )?;
        let _ = CloseHandle(started.hThread);
        Ok(Child {
            process: OwnedHandle::from_raw_handle(started.hProcess.0),
            id: started.dwProcessId,
        })
    }
}

/// `name=value` entries sorted by name, each and the whole block ended by a NUL.
fn environment(command: &Command) -> Vec<u16> {
    let changed: Vec<_> = command.get_envs().collect();
    let mut entries: Vec<(OsString, OsString)> = std::env::vars_os()
        .filter(|(name, _)| {
            !changed
                .iter()
                .any(|(change, _)| change.eq_ignore_ascii_case(name))
        })
        .chain(
            changed
                .iter()
                .filter_map(|(name, value)| Some((name.into(), value.as_ref()?.into()))),
        )
        .collect();
    entries.sort_by_key(|(name, _)| name.to_ascii_uppercase());
    let mut block = Vec::new();
    for (name, value) in &entries {
        block.extend(name.encode_wide());
        block.push(u16::from(b'='));
        block.extend(value.encode_wide());
        block.push(0);
    }
    block.push(0);
    block
}
