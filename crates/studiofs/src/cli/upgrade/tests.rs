use super::*;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{Cursor, Write},
};

const WINDOWS: &str = "x86_64-pc-windows-msvc";
const LINUX: &str = "aarch64-unknown-linux-gnu";
const NEW: &[u8] = b"replacement binary";

#[test]
fn platform_packages_match_published_names() {
    for (os, arch, suffix) in [
        ("windows", "x86_64", "x86_64-pc-windows.zip"),
        ("windows", "aarch64", "aarch64-pc-windows.zip"),
        ("linux", "x86_64", "x86_64-linux-gnu.tar.gz"),
        ("linux", "aarch64", "aarch64-linux-gnu.tar.gz"),
        ("macos", "aarch64", "aarch64-apple-darwin.tar.gz"),
    ] {
        assert_eq!(
            package::name(&Version::new(1, 2, 3), package::target(os, arch).unwrap()),
            format!("studiofs-1.2.3-{suffix}")
        );
    }
    assert!(package::target("macos", "x86_64").is_err());
    assert!(package::target("windows", "x86").is_err());
}

#[test]
fn legacy_volume_fails_at_parse_time() {
    for args in [
        &["upgrade", "vol"][..],
        &["upgrade", "vol", "--dry-run"],
        &["upgrade", "--dry-run", "vol"],
        &["upgrade", "--check", "vol"],
    ] {
        let error = super::super::parse_for_test(args)
            .err()
            .expect("legacy syntax was accepted");
        assert!(
            error.to_string().contains("studiofs mupdate <volume>"),
            "{error}"
        );
        assert_ne!(error.exit_code(), 0);
    }
    for args in [&["upgrade"][..], &["upgrade", "--check"]] {
        assert!(super::super::parse_for_test(args).is_ok());
    }
}

fn releases(name: &str) -> Vec<u8> {
    let release = |tag: &str, draft: bool, prerelease: bool, file: &str| {
        json!({
            "tag_name": tag, "draft": draft, "prerelease": prerelease,
            "assets": [{"name":file,"browser_download_url":"https://example.org/untrusted"}, {"name":format!("{file}.sha256")}]
        })
    };
    serde_json::to_vec(&[
        release("v3.0.0", true, false, "ignore"),
        release("v2.0.0", false, true, "ignore"),
        release("v1.11.0-rc.1", false, false, "ignore"),
        release("v1.12.0+local", false, false, "ignore"),
        release("v1.9.0", false, false, "ignore"),
        release("v1.10.0", false, false, name),
    ])
    .unwrap()
}

#[test]
fn check_and_non_newer_versions_never_fetch_assets() {
    let dir = studiofs_test_support::workspace_target_tempdir("upgrade-check-");
    let exe = dir.path().join("studiofs.exe");
    for (version, check) in [("1.9.0", true), ("1.10.0+local", false), ("2.0.0", false)] {
        if !check {
            fs::write(&exe, b"installed").unwrap();
        }
        let mut calls = 0;
        update(
            &Version::parse(version).unwrap(),
            WINDOWS,
            check,
            &exe,
            |url, _| {
                assert!(
                    url.starts_with(
                        "https://api.github.com/repos/valandreev/studiofs-cli/releases?"
                    )
                );
                calls += 1;
                Ok(releases("studiofs-1.10.0-x86_64-pc-windows.zip"))
            },
        )
        .unwrap();
        assert_eq!(calls, 1);
        assert_eq!(exe.exists(), !check);
    }
}

#[test]
fn stale_release_decision_cannot_replace_a_newer_installation() {
    const CHILD: &str = "STUDIOFS_TEST_UPGRADE_HANDOFF";
    if std::env::var_os(CHILD).is_some() {
        let exe = Path::new("studiofs.exe");
        assert_eq!(fs::read(exe).unwrap(), b"1.9.0");
        let _guard = install::exclusive(exe).unwrap();
        install::replace(exe, b"2.0.0", &Version::new(2, 0, 0)).unwrap();
        return;
    }
    let dir = studiofs_test_support::workspace_target_tempdir("upgrade-handoff-");
    let exe = dir.path().join("studiofs.exe");
    fs::write(&exe, b"1.9.0").unwrap();
    let error = update(&Version::new(1, 9, 0), WINDOWS, false, &exe, |url, _| {
        assert!(
            url.starts_with("https://api.github.com/"),
            "stale updater downloaded an asset"
        );
        let child = std::process::Command::new(std::env::current_exe()?)
            .current_dir(dir.path())
            .env(CHILD, "1")
            .arg("stale_release_decision_cannot_replace_a_newer_installation")
            .output()?;
        assert!(
            child.status.success(),
            "{}",
            String::from_utf8_lossy(&child.stdout)
        );
        assert_eq!(fs::read(&exe)?, b"2.0.0");
        Ok(releases("studiofs-1.10.0-x86_64-pc-windows.zip"))
    })
    .unwrap_err();
    assert_eq!(fs::read(&exe).unwrap(), b"2.0.0");
    assert!(
        error
            .to_string()
            .contains("installation changed during upgrade"),
        "{error:#}"
    );

    // The stale process can also reach its first open after the winner has exited.
    let error = update(&Version::new(1, 9, 0), WINDOWS, false, &exe, |url, _| {
        assert!(
            url.starts_with("https://api.github.com/"),
            "stale updater downloaded an asset"
        );
        Ok(releases("studiofs-1.10.0-x86_64-pc-windows.zip"))
    })
    .unwrap_err();
    assert_eq!(fs::read(&exe).unwrap(), b"2.0.0");
    assert_eq!(
        error.to_string(),
        "installation changed during upgrade; rerun studiofs upgrade"
    );
}

fn archive(target: &str, manifest_target: &str) -> Vec<u8> {
    fixture(target, manifest_target, "")
}

fn fixture(target: &str, manifest_target: &str, fault: &str) -> Vec<u8> {
    let mut info = json!({
        "version":"1.10.0", "target":manifest_target, "binary_sha256":hex::encode(Sha256::digest(NEW))
    });
    if target.contains("-linux-gnu") && fault != "missing-linux" {
        let variants: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../../tools/release/linux-packages.json"
        ))
        .unwrap();
        info["linux"] =
            variants[if target.ends_with("-fuse4") { "4" } else { "3" }]["linux"].clone();
        if fault == "wrong-linux" {
            info["linux"]["glibc_min"] = json!("2.99");
        }
    }
    match fault {
        "version" => info["version"] = json!("1.9.0"),
        "digest" => info["binary_sha256"] = json!("0".repeat(64)),
        _ => {}
    }
    let info = serde_json::to_vec(&info).unwrap();
    if target == WINDOWS {
        let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
        for (file, bytes) in [("studiofs.exe", NEW), ("BUILD-INFO.json", &info)] {
            if fault == "link" && file == "studiofs.exe" {
                zip.add_symlink(
                    format!("studiofs-1.10.0-x86_64-pc-windows/{file}"),
                    "other",
                    zip::write::SimpleFileOptions::default(),
                )
                .unwrap();
                continue;
            }
            zip.start_file(
                format!("studiofs-1.10.0-x86_64-pc-windows/{file}"),
                zip::write::SimpleFileOptions::default(),
            )
            .unwrap();
            zip.write_all(bytes).unwrap();
        }
        zip.finish().unwrap().into_inner()
    } else {
        let mut tar = tar::Builder::new(flate2::write::GzEncoder::new(
            Vec::new(),
            flate2::Compression::fast(),
        ));
        let archive_name = package::name(&Version::new(1, 10, 0), target);
        let root = archive_name.trim_end_matches(".tar.gz");
        for (file, bytes) in [("studiofs", NEW), ("BUILD-INFO.json", &info)] {
            let mut header = tar::Header::new_ustar();
            if fault == "link" && file == "studiofs" {
                header.set_entry_type(tar::EntryType::Symlink);
                header.set_link_name("other").unwrap();
            }
            header.set_size(bytes.len() as u64);
            header.set_cksum();
            if fault == "duplicate" && file == "studiofs" {
                tar.append_data(&mut header, format!("{root}/studiofs"), bytes)
                    .unwrap();
            }
            tar.append_data(&mut header, format!("{root}/{file}"), bytes)
                .unwrap();
        }
        tar.into_inner().unwrap().finish().unwrap()
    }
}

#[test]
fn verified_release_replaces_only_the_selected_binary() {
    for target in [WINDOWS, "aarch64-apple-darwin"] {
        let dir = studiofs_test_support::workspace_target_tempdir("upgrade-install-");
        let exe = dir.path().join("studiofs.exe");
        fs::write(&exe, b"old").unwrap();
        let version = Version::new(1, 10, 0);
        let name = package::name(&version, target);
        let base =
            format!("https://github.com/valandreev/studiofs-cli/releases/download/v1.10.0/{name}");
        let bytes = archive(target, target);
        update_with_image(
            &Version::new(1, 9, 0),
            target,
            false,
            &exe,
            |_| true,
            |url, _| {
                if url.starts_with("https://api.github.com/") {
                    return Ok(releases(&name));
                }
                if url == format!("{base}.sha256") {
                    return Ok(
                        format!("{}  {name}\n", hex::encode(Sha256::digest(&bytes))).into_bytes()
                    );
                }
                assert_eq!(url, base);
                Ok(bytes.clone())
            },
        )
        .unwrap();
        assert_eq!(fs::read(&exe).unwrap(), NEW);
        #[cfg(windows)]
        assert_eq!(
            fs::read(exe.with_added_extension("studiofs-update-1.10.0.old")).unwrap(),
            b"old"
        );
    }
}

#[test]
fn checksum_and_identity_failures_leave_original_untouched() {
    let dir = studiofs_test_support::workspace_target_tempdir("upgrade-reject-");
    let exe = dir.path().join("studiofs.exe");
    fs::write(&exe, b"old").unwrap();
    let name = "studiofs-1.10.0-x86_64-pc-windows.zip";
    let bytes = archive(WINDOWS, LINUX);
    for (digest, message) in [
        (Sha256::digest(b"wrong"), "SHA-256"),
        (Sha256::digest(&bytes), "Wrong StudioFS"),
    ] {
        let error = update_with_image(
            &Version::new(1, 9, 0),
            WINDOWS,
            false,
            &exe,
            |_| true,
            |url, _| {
                if url.starts_with("https://api.github.com/") {
                    return Ok(releases(name));
                }
                if url.ends_with(".sha256") {
                    return Ok(format!("{}  {name}\n", hex::encode(digest)).into_bytes());
                }
                Ok(bytes.clone())
            },
        )
        .unwrap_err();
        assert_eq!(fs::read(&exe).unwrap(), b"old");
        assert!(format!("{error:#}").contains(message), "{error:#}");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }
}

#[test]
fn redirects_are_limited_to_github_asset_storage() {
    let allowed = |url: &str| asset_redirect(&url.parse().unwrap());
    assert!(allowed(
        "https://release-assets.githubusercontent.com/github-production-release-asset/123/a"
    ));
    assert!(!allowed(
        "https://objects.githubusercontent.com.evil.test/github-production-release-asset/123/a"
    ));
    assert!(!allowed(
        "http://objects.githubusercontent.com/github-production-release-asset/123/a"
    ));
    assert!(!allowed("https://objects.githubusercontent.com/unrelated"));
}

#[test]
fn dirty_build_only_upgrades_to_a_newer_stable_version() {
    let dir = studiofs_test_support::workspace_target_tempdir("upgrade-dirty-");
    let exe = dir.path().join("studiofs.exe");
    fs::write(&exe, b"dirty").unwrap();
    let current = build_version("0.3.0-dev.0-dirty (e918776b8)").unwrap();
    assert_eq!(current.to_string(), "0.3.0-dev.0-dirty");
    for stable in ["0.2.8", "0.3.0"] {
        let mut calls = 0;
        let result = update(&current, WINDOWS, false, &exe, |_, _| {
            calls += 1;
            Ok(serde_json::to_vec(&[json!({"tag_name":format!("v{stable}"),"draft":false,"prerelease":false,"assets":[]})]).unwrap())
        });
        assert_eq!(calls, 1);
        if stable == "0.2.8" {
            result.unwrap();
        } else {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("Release v0.3.0 is missing")
            );
        }
    }
}

#[test]
fn release_pagination_is_bounded() {
    let page = serde_json::to_vec(&vec![
        json!({"tag_name":"v1.0.0+local","draft":false,"prerelease":false,"assets":[]});
        100
    ])
    .unwrap();
    let mut calls = 0;
    let error = update(
        &Version::new(0, 2, 8),
        WINDOWS,
        true,
        std::path::Path::new("unused"),
        |_, _| {
            calls += 1;
            assert!(calls <= 10);
            Ok(page.clone())
        },
    )
    .unwrap_err();
    assert_eq!(calls, 10);
    assert!(error.to_string().contains("No stable"));
}

#[test]
fn rejects_invalid_manifest_and_archive_members() {
    let version = Version::new(1, 10, 0);
    for (target, fault, expected) in [
        (WINDOWS, "version", "Wrong StudioFS version"),
        (LINUX, "wrong-linux", "Wrong or missing Linux"),
        (LINUX, "digest", "executable SHA-256 mismatch"),
        (WINDOWS, "link", "Invalid ZIP member"),
        (LINUX, "link", "Invalid or duplicate tar member"),
        (LINUX, "duplicate", "Invalid or duplicate tar member"),
    ] {
        let bytes = fixture(target, target, fault);
        let checksum = format!(
            "{}  {}",
            hex::encode(Sha256::digest(&bytes)),
            package::name(&version, target)
        );
        let error = package::verify(&bytes, checksum.as_bytes(), &version, target).unwrap_err();
        assert!(
            error.to_string().contains(expected),
            "{target} {fault}: {error:#}"
        );
    }
}

#[test]
fn linux_rejects_unqualified_manifest() {
    let version = Version::new(1, 10, 0);
    let bytes = fixture(LINUX, LINUX, "missing-linux");
    let checksum = format!(
        "{}  {}",
        hex::encode(Sha256::digest(&bytes)),
        package::name(&version, LINUX)
    );
    assert!(package::verify(&bytes, checksum.as_bytes(), &version, LINUX).is_err());
}

#[test]
fn linux_abi4_never_falls_back_to_legacy_asset() {
    let dir = studiofs_test_support::workspace_target_tempdir("upgrade-fuse4-");
    let exe = dir.path().join("studiofs");
    fs::write(&exe, b"installed").unwrap();
    let err = update_with_image(
        &Version::new(1, 9, 0),
        "aarch64-unknown-linux-gnu-fuse4",
        false,
        &exe,
        |_| true,
        |url, _| {
            assert!(url.starts_with("https://api.github.com/"));
            Ok(releases("studiofs-1.10.0-aarch64-linux-gnu.tar.gz"))
        },
    )
    .unwrap_err();
    assert!(err.to_string().contains("aarch64-linux-gnu-fuse4.tar.gz"));
    assert_eq!(fs::read(exe).unwrap(), b"installed");
}

#[cfg(target_os = "linux")]
#[test]
fn linux_invalid_elf_is_never_installed() {
    use std::os::unix::fs::PermissionsExt;
    let dir = studiofs_test_support::workspace_target_tempdir("upgrade-elf-");
    let exe = dir.path().join("studiofs");
    fs::write(&exe, b"#!/bin/sh\nexit 0\n").unwrap();
    fs::set_permissions(&exe, fs::Permissions::from_mode(0o755)).unwrap();
    let bytes = archive(LINUX, LINUX);
    let name = package::name(&Version::new(1, 10, 0), LINUX);
    let result = update_with_image(
        &Version::new(1, 9, 0),
        LINUX,
        false,
        &exe,
        |_| true,
        |url, _| {
            if url.starts_with("https://api.github.com/") {
                return Ok(releases(&name));
            }
            if url.ends_with(".sha256") {
                return Ok(format!("{}  {name}", hex::encode(Sha256::digest(&bytes))).into_bytes());
            }
            Ok(bytes.clone())
        },
    );
    assert!(result.is_err());
    assert!(std::process::Command::new(&exe).status().unwrap().success());
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[cfg(target_os = "linux")]
fn transition_target(exe: &Path) -> Result<String> {
    package::native_target(exe)
}

#[cfg(target_os = "linux")]
include!("../../../../../tools/release/linux_transition.rs");

#[test]
fn linux_verified_archives_bind_both_variants_to_the_same_rust_triple() {
    let version = Version::new(1, 10, 0);
    for target in [LINUX, "aarch64-unknown-linux-gnu-fuse4"] {
        let bytes = archive(target, LINUX);
        let checksum = format!(
            "{}  {}",
            hex::encode(Sha256::digest(&bytes)),
            package::name(&version, target)
        );
        assert_eq!(
            package::verify(&bytes, checksum.as_bytes(), &version, target).unwrap(),
            NEW
        );
    }
}
