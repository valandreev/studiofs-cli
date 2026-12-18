use super::{MAX_PACKAGE, read_limited};
use anyhow::{Context, Result, bail, ensure};
use semver::Version;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::io::{Cursor, Read};

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
pub(super) use linux::{native_target, probe};

pub(super) fn target(os: &str, arch: &str) -> Result<&'static str> {
    Ok(match (os, arch) {
        ("windows", "x86_64") => "x86_64-pc-windows-msvc",
        ("windows", "aarch64") => "aarch64-pc-windows-msvc",
        ("linux", "x86_64") => "x86_64-unknown-linux-gnu",
        ("linux", "aarch64") => "aarch64-unknown-linux-gnu",
        ("macos", "aarch64") => "aarch64-apple-darwin",
        _ => bail!("Unsupported StudioFS update platform: {os}/{arch}"),
    })
}

pub(super) fn name(version: &Version, target: &str) -> String {
    let suffix = target.trim_end_matches("-msvc").replace("-unknown-", "-");
    let extension = if target.ends_with("-msvc") {
        "zip"
    } else {
        "tar.gz"
    };
    format!("studiofs-{version}-{suffix}.{extension}")
}

#[derive(Deserialize)]
struct BuildInfo {
    version: String,
    target: String,
    binary_sha256: String,
    linux: Option<serde_json::Value>,
}

pub(super) fn verify(
    archive: &[u8],
    checksum: &[u8],
    version: &Version,
    target: &str,
) -> Result<Vec<u8>> {
    let filename = name(version, target);
    let expected = format!("{}  {filename}", hex::encode(Sha256::digest(archive)));
    ensure!(
        std::str::from_utf8(checksum)?.trim_end() == expected,
        "SHA-256 checksum or package name mismatch"
    );
    // Read only the two regular files we need. Never unpack archive paths onto disk.
    let (binary, info) = if let Some(root) = filename.strip_suffix(".zip") {
        let mut zip = zip::ZipArchive::new(Cursor::new(archive))?;
        let mut member = |name: &str, limit| -> Result<Vec<u8>> {
            let file = zip
                .by_name(&format!("{root}/{name}"))
                .with_context(|| format!("Missing {name} in ZIP"))?;
            ensure!(
                file.is_file() && !file.is_symlink(),
                "Invalid ZIP member {name}"
            );
            read_limited(file, limit)
        };
        (
            member("studiofs.exe", MAX_PACKAGE)?,
            member("BUILD-INFO.json", 65536)?,
        )
    } else {
        let root = filename.trim_end_matches(".tar.gz");
        let binary_path = format!("{root}/studiofs");
        let info_path = format!("{root}/BUILD-INFO.json");
        let mut tar =
            tar::Archive::new(flate2::read::GzDecoder::new(archive).take(MAX_PACKAGE * 2));
        let mut binary = None;
        let mut info = None;
        for entry in tar.entries()? {
            let entry = entry?;
            let (slot, limit) = match entry.path_bytes().as_ref() {
                path if path == binary_path.as_bytes() => (&mut binary, MAX_PACKAGE),
                path if path == info_path.as_bytes() => (&mut info, 65536),
                _ => continue,
            };
            ensure!(
                entry.header().entry_type().is_file() && slot.is_none(),
                "Invalid or duplicate tar member"
            );
            *slot = Some(read_limited(entry, limit)?);
        }
        (
            binary.context("Missing studiofs in tar")?,
            info.context("Missing BUILD-INFO.json in tar")?,
        )
    };
    let info: BuildInfo = serde_json::from_slice(&info)?;
    ensure!(
        info.version == version.to_string() && info.target == target.trim_end_matches("-fuse4"),
        "Wrong StudioFS version or target"
    );
    ensure!(
        !binary.is_empty() && info.binary_sha256 == hex::encode(Sha256::digest(&binary)),
        "StudioFS executable SHA-256 mismatch"
    );
    if target.contains("-linux-gnu") {
        ensure!(
            info.linux.as_ref() == Some(&linux_requirements(target)?),
            "Wrong or missing Linux FUSE ABI or glibc requirements"
        );
    }
    Ok(binary)
}

#[derive(Deserialize)]
struct LinuxVariant {
    suffix: String,
    linux: serde_json::Value,
}

fn linux_variants() -> Result<impl Iterator<Item = LinuxVariant>> {
    let variants: std::collections::BTreeMap<String, LinuxVariant> = serde_json::from_str(
        include_str!("../../../../../tools/release/linux-packages.json"),
    )?;
    Ok(variants.into_values())
}

fn linux_requirements(target: &str) -> Result<serde_json::Value> {
    let variant = linux_variants()?
        .find(|variant| target.ends_with(&format!("-linux-gnu{}", variant.suffix)))
        .context("Unknown Linux package variant")?;
    Ok(variant.linux)
}
