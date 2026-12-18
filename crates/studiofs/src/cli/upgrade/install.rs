use anyhow::{Context, Result};
use std::{
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
};

pub(super) fn resolve_exe(exe: PathBuf) -> std::io::Result<PathBuf> {
    if fs::symlink_metadata(&exe)?.file_type().is_symlink() {
        fs::canonicalize(exe)
    } else {
        Ok(exe)
    }
}

// Lock the executable itself so aliases and different client roots share the guard.
// A mount retains its shared handle until dispatch (including teardown) returns.
pub(crate) fn mount_guard(exe: &Path) -> Result<File> {
    let file = File::open(exe)?;
    file.try_lock_shared()
        .context("Cannot start a mount while StudioFS is being updated")?;
    Ok(file)
}

pub(super) fn exclusive(exe: &Path) -> Result<File> {
    let file = File::open(exe)?;
    file.try_lock().context("StudioFS binary is in use. Unmount volumes using this executable and finish other updates before retrying")?;
    Ok(file)
}

#[cfg(test)]
pub(super) fn replace(exe: &Path, binary: &[u8], version: &semver::Version) -> Result<()> {
    replace_checked(exe, binary, version, |_| Ok(()))
}

const INSTALL_HINT: &str = "Cannot install StudioFS. Check write permissions in the executable directory and close other StudioFS processes";

fn stage_replacement(exe: &Path, binary: &[u8]) -> Result<tempfile::TempPath> {
    let dir = exe.parent().context("Missing installation directory")?;
    // Use an ordinary file: Windows must not retain FILE_ATTRIBUTE_TEMPORARY after rename.
    let mut stage = tempfile::Builder::new().make_in(dir, |path| File::create_new(path))?;
    stage.write_all(binary)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(exe)?.permissions().mode() & 0o777;
        stage
            .as_file()
            .set_permissions(fs::Permissions::from_mode(mode))?;
    }
    stage.as_file().sync_all()?;
    Ok(stage.into_temp_path())
}

pub(super) fn replace_checked(
    exe: &Path,
    binary: &[u8],
    version: &semver::Version,
    validate: impl FnOnce(&Path) -> Result<()>,
) -> Result<()> {
    let stage = stage_replacement(exe, binary).context(INSTALL_HINT)?;
    validate(&stage)?;
    #[cfg(windows)]
    {
        swap(exe, stage, version)?;
    }
    #[cfg(unix)]
    {
        let _ = version;
        // Same-directory rename is atomic. A failure leaves the original in place.
        fs::rename(&stage, exe).context(INSTALL_HINT)?;
    }
    Ok(())
}

#[cfg(any(windows, test))]
fn backup(exe: &Path, version: &semver::Version) -> std::path::PathBuf {
    exe.with_added_extension(format!("studiofs-update-{version}.old"))
}

#[cfg(any(windows, test))]
fn swap(exe: &Path, stage: tempfile::TempPath, version: &semver::Version) -> Result<()> {
    let old = link_previous(exe, version)?;
    #[cfg(all(test, windows))]
    if exe
        .file_name()
        .is_some_and(|name| name == "interrupted-update.exe")
    {
        // Exit at the actual switch boundary, without unwinding or cleanup.
        std::process::exit(73);
    }
    if let Err(error) = fs::rename(&stage, exe) {
        let _ = fs::remove_file(old);
        return Err(error)
            .with_context(|| format!("{INSTALL_HINT}. The previous executable is unchanged"));
    }
    Ok(())
}

// The only rename replaces the live entry. A crash before it leaves two
// names for the old binary, and a crash after it leaves both versions runnable.
#[cfg(any(windows, test))]
fn link_previous(exe: &Path, version: &semver::Version) -> Result<PathBuf> {
    let old = backup(exe, version);
    fs::hard_link(exe, &old).with_context(|| {
        format!(
            "Cannot create backup at {}. If it already exists, inspect it before retrying",
            old.display()
        )
    })?;
    Ok(old)
}

#[cfg(windows)]
pub(crate) fn cleanup() {
    // Only the installed target version may retire its own predecessor.
    if let (Ok(exe), Ok(version)) = (
        std::env::current_exe().and_then(resolve_exe),
        semver::Version::parse(env!("CARGO_PKG_VERSION")),
    ) {
        let _ = fs::remove_file(backup(&exe, &version));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn replacement_preserves_link_and_executable_mode_but_drops_special_bits() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let dir = studiofs_test_support::workspace_target_tempdir("upgrade-link-");
        let exe = dir.path().join("studiofs");
        let link = dir.path().join("alias");
        fs::write(&exe, b"previous").unwrap();
        fs::set_permissions(&exe, fs::Permissions::from_mode(0o6755)).unwrap();
        symlink("studiofs", &link).unwrap();
        replace(
            &resolve_exe(link.clone()).unwrap(),
            b"new",
            &semver::Version::new(1, 2, 3),
        )
        .unwrap();
        assert!(link.is_symlink());
        assert_eq!(fs::read(&exe).unwrap(), b"new");
        assert_eq!(
            fs::metadata(exe).unwrap().permissions().mode() & 0o7777,
            0o755
        );
    }

    #[test]
    fn installation_errors_keep_guidance_without_masking_probe_failures() {
        let dir = studiofs_test_support::workspace_target_tempdir("upgrade-guidance-");
        let version = semver::Version::new(1, 2, 3);
        let exe = dir.path().join("studiofs");
        fs::write(&exe, b"installed").unwrap();
        let probe = replace_checked(&exe, b"new", &version, |_| {
            anyhow::bail!("Wrong libfuse3 ABI")
        })
        .unwrap_err();
        assert_eq!(probe.to_string(), "Wrong libfuse3 ABI");
        assert_eq!(fs::read(&exe).unwrap(), b"installed");

        // A file in place of the staging directory fails even when run as root.
        let stage = replace(&exe.join("child"), b"new", &version).unwrap_err();
        assert!(stage.to_string().contains("write permissions"), "{stage:#}");
        assert_eq!(fs::read(exe).unwrap(), b"installed");
    }

    #[test]
    fn swap_refuses_existing_backup() {
        let dir = studiofs_test_support::workspace_target_tempdir("upgrade-backup-");
        let exe = dir.path().join("studiofs.exe");
        let version = semver::Version::new(1, 2, 3);
        let old = backup(&exe, &version);
        fs::write(&exe, b"installed").unwrap();
        fs::write(&old, b"previous").unwrap();
        let stage = tempfile::NamedTempFile::new_in(dir.path())
            .unwrap()
            .into_temp_path();
        assert!(
            swap(&exe, stage, &version)
                .unwrap_err()
                .to_string()
                .contains("already exists")
        );
        assert_eq!(fs::read(exe).unwrap(), b"installed");
        assert_eq!(fs::read(old).unwrap(), b"previous");
    }

    #[test]
    fn failed_windows_replace_keeps_previous_binary() {
        let dir = studiofs_test_support::workspace_target_tempdir("upgrade-rollback-");
        let exe = dir.path().join("studiofs.exe");
        fs::write(&exe, b"previous").unwrap();
        let version = semver::Version::new(1, 2, 3);
        let stage = tempfile::NamedTempFile::new_in(dir.path())
            .unwrap()
            .into_temp_path();
        fs::remove_file(&stage).unwrap();
        let error = swap(&exe, stage, &version).unwrap_err();
        assert_eq!(fs::read(&exe).unwrap(), b"previous");
        assert!(error.to_string().contains("unchanged"));
        assert!(!backup(&exe, &version).exists());
    }

    #[cfg(windows)]
    #[test]
    fn interruption_after_backup_keeps_entry_point_runnable() {
        let running = std::env::current_exe().unwrap();
        let version = semver::Version::new(1, 2, 3);
        if running.file_name().unwrap() == "interrupted-update.exe" {
            if !backup(&running, &version).exists() {
                let _guard = exclusive(&running).unwrap();
                replace(&running, b"unlaunchable replacement", &version).unwrap();
                panic!("the interruption hook did not run");
            }
            return;
        }
        let dir = studiofs_test_support::workspace_target_tempdir("upgrade-interrupted-");
        let exe = dir.path().join("interrupted-update.exe");
        fs::copy(&running, &exe).unwrap();
        let launch = || {
            std::process::Command::new(&exe)
                .arg("interruption_after_backup_keeps_entry_point_runnable")
                .output()
                .unwrap()
                .status
        };
        assert_eq!(launch().code(), Some(73));
        assert!(same_file::is_same_file(&exe, backup(&exe, &version)).unwrap());
        assert!(launch().success());
    }

    #[test]
    fn running_mount_excludes_update_until_teardown() {
        let dir = studiofs_test_support::workspace_target_tempdir("upgrade-lock-");
        let exe = dir.path().join("studiofs.exe");
        fs::write(&exe, b"mounted").unwrap();
        let guard = mount_guard(&exe).unwrap();
        assert!(exclusive(&exe).unwrap_err().to_string().contains("Unmount"));
        drop(guard);
        let _update = exclusive(&exe).unwrap();
        assert!(mount_guard(&exe).is_err());
    }

    #[cfg(windows)]
    #[test]
    fn running_executable_can_swap_and_restart() {
        let running = std::env::current_exe().unwrap();
        let version = semver::Version::parse(env!("CARGO_PKG_VERSION")).unwrap();
        // Re-execute this test only in a disposable copy, with the same runnable
        // bytes as the replacement. A second invocation exercises cleanup.
        if running.file_name().unwrap() == "studiofs-update-fixture.exe" {
            if backup(&running, &version).exists() {
                cleanup();
            } else {
                let bytes = fs::read(&running).unwrap();
                let _guard = exclusive(&running).unwrap();
                replace(&running, &bytes, &version).unwrap();
            }
            return;
        }
        let dir = studiofs_test_support::workspace_target_tempdir("upgrade-restart-");
        let exe = dir.path().join("studiofs-update-fixture.exe");
        fs::copy(running, &exe).unwrap();
        for expected_backup in [true, false] {
            let child = std::process::Command::new(&exe)
                .arg("running_executable_can_swap_and_restart")
                .output()
                .unwrap();
            assert!(
                child.status.success(),
                "{}",
                String::from_utf8_lossy(&child.stdout)
            );
            assert_eq!(backup(&exe, &version).exists(), expected_backup);
        }
    }
}
