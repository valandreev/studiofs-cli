//! CLI failure paths need no controller, native bridge or user profile.
#![cfg(any(target_os = "linux", target_os = "macos"))]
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

#[cfg(target_os = "macos")]
#[test]
fn backup_cli_rejects_unsafe_apfs_before_source_open() {
    use std::os::unix::fs::PermissionsExt;
    let exe = std::path::Path::new(env!("CARGO_BIN_EXE_studiofs"));
    let fixture = tempfile::tempdir_in(exe.parent().unwrap()).unwrap();
    let client = fixture.path().join("client");
    let target = fixture.path().join("output");
    let meta = client.join("meta/test");
    std::fs::create_dir_all(&meta).unwrap();
    std::fs::set_permissions(&client, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::write(meta.join("test.db"), b"not a database").unwrap();
    std::fs::create_dir(&target).unwrap();
    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o755)).unwrap();
    let result = std::process::Command::new(exe)
        .env_clear()
        .env("HOME", fixture.path())
        .env("STUDIOFS_CLIENT_ROOT", &client)
        .args(["backup", "test"])
        .arg(&target)
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("ownership enabled"));
    assert!(!client.join("backup").exists());
    assert!(std::fs::read_dir(target).unwrap().next().is_none());
}
