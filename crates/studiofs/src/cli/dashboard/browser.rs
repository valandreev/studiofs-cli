//! Hand a local URL to the default browser of the desktop session.
use anyhow::Result;

#[cfg(windows)]
pub(super) fn open(url: &str) -> Result<()> {
    use windows::{
        Win32::UI::{Shell::ShellExecuteW, WindowsAndMessaging::SW_SHOWNORMAL},
        core::{HSTRING, PCWSTR, w},
    };
    // SAFETY: both strings are NUL-terminated and outlive the call.
    let result = unsafe {
        ShellExecuteW(
            None,
            w!("open"),
            &HSTRING::from(url),
            PCWSTR::null(),
            PCWSTR::null(),
            SW_SHOWNORMAL,
        )
    };
    // The API reports failure as a value of at most 32, not as a handle.
    let code = result.0 as isize;
    anyhow::ensure!(code > 32, "Windows returned error {code}");
    Ok(())
}

/// Whether this process can open a browser at all. Other systems tell only when
/// they try.
#[cfg(not(any(windows, target_os = "macos")))]
pub(crate) fn available() -> bool {
    ["DISPLAY", "WAYLAND_DISPLAY", "BROWSER"]
        .iter()
        .any(|name| std::env::var_os(name).is_some_and(|value| !value.is_empty()))
}

#[cfg(target_os = "macos")]
pub(super) fn open(url: &str) -> Result<()> {
    run(std::process::Command::new("/usr/bin/open").arg(url))
}

#[cfg(not(any(windows, target_os = "macos")))]
pub(super) fn open(url: &str) -> Result<()> {
    // Without a session xdg-open would run a text browser in this terminal.
    anyhow::ensure!(available(), "no graphical session");
    let mut command = std::process::Command::new("xdg-open");
    command.arg(url);
    crate::cli::mount::detach_process(&mut command)?;
    run(&mut command)
}

#[cfg(not(windows))]
pub(super) fn run(command: &mut std::process::Command) -> Result<()> {
    use anyhow::Context;
    use std::{
        process::Stdio,
        thread,
        time::{Duration, Instant},
    };
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .with_context(|| format!("run {}", command.get_program().to_string_lossy()))?;
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait()? {
            anyhow::ensure!(
                status.success(),
                "{} failed ({status})",
                command.get_program().to_string_lossy()
            );
            return Ok(());
        }
        thread::sleep(Duration::from_millis(20));
    }
    // Some openers stay in the foreground until the browser itself closes.
    thread::spawn(move || child.wait());
    Ok(())
}
