//! CLI failure paths need no controller, native bridge or user profile.
#![cfg(any(windows, target_os = "linux"))]
#[test]
fn backup_cli_missing_discovery() {
    let exe = std::path::Path::new(env!("CARGO_BIN_EXE_studiofs"));
    let fixture = tempfile::tempdir_in(exe.parent().unwrap()).unwrap();
    let target = fixture.path().join("output");
    let result = std::process::Command::new(exe)
        .env_clear()
        .env("HOME", fixture.path())
        .env("STUDIOFS_CLIENT_ROOT", fixture.path().join("client"))
        .args(["backup", "test"])
        .arg(&target)
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("discover"));
    assert!(!target.exists());
}

#[cfg(windows)]
#[test]
fn backup_cli_headless_keeps_upgrade_sentinel() {
    let exe = std::path::Path::new(env!("CARGO_BIN_EXE_studiofs"));
    let dir = tempfile::tempdir_in(exe.parent().unwrap()).unwrap();
    let copy = dir.path().join("studiofs.exe");
    std::fs::copy(exe, &copy).unwrap();
    let old =
        copy.with_added_extension(format!("studiofs-update-{}.old", env!("CARGO_PKG_VERSION")));
    std::fs::write(&old, b"keep").unwrap();
    for args in [
        &["backup", "--help"][..],
        &["backup", "test", "missing"][..],
    ] {
        let output = std::process::Command::new(&copy)
            .current_dir(dir.path())
            .env_clear()
            .env("TEMP", dir.path())
            .env("TMP", dir.path())
            .env("STUDIOFS_CLIENT_ROOT", dir.path().join("client"))
            .args(args)
            .output()
            .unwrap();
        assert_eq!(output.status.success(), args.len() == 2);
        assert!(
            !String::from_utf8_lossy(&output.stderr)
                .to_ascii_lowercase()
                .contains("winfsp")
        );
        assert_eq!(std::fs::read(&old).unwrap(), b"keep");
    }
}
