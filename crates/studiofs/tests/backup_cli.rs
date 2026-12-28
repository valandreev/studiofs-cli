//! CLI failure paths need no controller, native bridge or user profile.
#![cfg(target_os = "linux")]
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
