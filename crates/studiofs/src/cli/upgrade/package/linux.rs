//! Linux package selection follows the working executable's NEEDED entry.
//! Reading the installed image also handles systems with both ABIs installed.
use anyhow::{Context, Result, bail, ensure};
use semver::Version;
use std::{path::Path, process::Command};

fn elf(path: &Path) -> Result<String> {
    let output = Command::new("/usr/bin/readelf")
        .env("LC_ALL", "C")
        .args(["-h", "-d", "-V", "-W", "--"])
        .arg(path)
        .output()
        .context("Install binutils to check Linux package compatibility")?;
    ensure!(output.status.success(), "Invalid StudioFS ELF executable");
    Ok(String::from_utf8(output.stdout)?)
}

fn fuse_suffix(elf: &str) -> Result<String> {
    let mut libs = elf
        .lines()
        .filter(|line| line.contains("(NEEDED)") && line.contains("[libfuse"));
    let lib = libs.next().context("Missing libfuse3 dependency")?;
    ensure!(libs.next().is_none(), "Ambiguous libfuse3 dependencies");
    let soname = lib
        .split_whitespace()
        .last()
        .and_then(|name| name.strip_prefix('[')?.strip_suffix(']'))
        .context("Invalid libfuse3 dependency")?;
    let variant = super::linux_variants()?
        .find(|variant| variant.linux["fuse_soname"] == soname)
        .context("Unsupported libfuse3 ABI. Install the matching StudioFS Linux package")?;
    Ok(variant.suffix)
}

pub(in crate::cli::upgrade) fn native_target(exe: &Path) -> Result<String> {
    let target = super::target("linux", std::env::consts::ARCH)?;
    Ok(format!("{target}{}", fuse_suffix(&elf(exe)?)?))
}

fn version_tuple(value: &str) -> Result<(u32, u32, u32)> {
    let mut parts = value.split('.').map(|part| {
        ensure!(
            part.bytes().all(|b| b.is_ascii_digit()),
            "Invalid Linux version {value}"
        );
        Ok(part.parse::<u32>()?)
    });
    let version = (
        parts.next().context("Missing major")??,
        parts.next().context("Missing minor")??,
        parts.next().transpose()?.unwrap_or(0),
    );
    ensure!(parts.next().is_none(), "Invalid Linux version {value}");
    Ok(version)
}

fn check_elf(elf: &str, target: &str) -> Result<serde_json::Value> {
    let machine = match target.split('-').next() {
        Some("x86_64") => "Advanced Micro Devices X86-64",
        Some("aarch64") => "AArch64",
        _ => bail!("Unsupported Linux architecture"),
    };
    ensure!(
        elf.lines().any(|line| line
            .trim_start()
            .strip_prefix("Machine:")
            .is_some_and(|v| v.trim() == machine)),
        "Wrong Linux executable architecture"
    );
    let suffix = fuse_suffix(elf)?;
    ensure!(
        target.ends_with(&format!("-linux-gnu{suffix}")),
        "Wrong libfuse3 ABI for this installation"
    );
    let requirements = super::linux_requirements(target)?;
    for (prefix, key) in [("GLIBC_", "glibc_min"), ("FUSE_", "fuse_min")] {
        let limit = version_tuple(
            requirements[key]
                .as_str()
                .context("Missing Linux minimum")?,
        )?;
        let mut found = false;
        for name in elf
            .split("Name: ")
            .skip(1)
            .filter_map(|line| line.split_whitespace().next()?.strip_prefix(prefix))
        {
            ensure!(
                version_tuple(name)? <= limit,
                "Unsupported {prefix}{name} requirement. Download the matching Linux archive"
            );
            found = true;
        }
        ensure!(found, "Missing {prefix} symbol requirements");
    }
    Ok(requirements)
}

pub(in crate::cli::upgrade) fn probe(path: &Path, target: &str, version: &Version) -> Result<()> {
    let requirements = check_elf(&elf(path)?, target)?;
    let host = Command::new("/usr/bin/getconf")
        .arg("GNU_LIBC_VERSION")
        .output()
        .context("Cannot determine the host glibc version")?;
    let host = String::from_utf8(host.stdout)?;
    let glibc = host
        .trim()
        .strip_prefix("glibc ")
        .context("Expected GNU libc")?;
    let minimum = requirements["glibc_min"]
        .as_str()
        .context("Missing glibc minimum")?;
    ensure!(
        version_tuple(glibc)? >= version_tuple(minimum)?,
        "This package requires glibc {minimum} or newer. Keep the installed version"
    );
    // Force resolution of even lazily bound symbols before the atomic rename.
    let output = Command::new(path)
        .arg("--version")
        .env("LD_BIND_NOW", "1")
        .output()
        .context(
            "Cannot start staged StudioFS. Check executable permissions and Linux architecture",
        )?;
    ensure!(
        output.status.success(),
        "StudioFS cannot start. Check glibc and libfuse3 libraries and symbol versions. The installation is unchanged"
    );
    ensure!(
        String::from_utf8(output.stdout)?.trim() == format!("studiofs {version}"),
        "Wrong StudioFS executable version"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn linux_elf_abi_and_symbol_contract() {
        for arch in ["x86_64", "aarch64"] {
            let machine = if arch == "x86_64" {
                "Advanced Micro Devices X86-64"
            } else {
                "AArch64"
            };
            for (abi, suffix, glibc, fuse) in
                [(3, "", "2.34", "3.0"), (4, "-fuse4", "2.43", "3.12")]
            {
                let target = format!("{arch}-unknown-linux-gnu{suffix}");
                let header = format!(
                    "Machine: {machine}\n(NEEDED) Shared library: [libfuse3.so.{abi}]\nName: GLIBC_{glibc}\nName: FUSE_{fuse}"
                );
                assert_eq!(fuse_suffix(&header).unwrap(), suffix);
                check_elf(&header, &target).unwrap();
                for bad in [
                    format!("{header}\nName: GLIBC_+2.1"),
                    format!("{header}\nName: FUSE_PRIVATE"),
                    format!("{header}\nName: GLIBC_2.1.1.1"),
                    header.replace(machine, "unknown"),
                    header.replace("(NEEDED)", ""),
                    header.replace(&format!("so.{abi}"), if abi == 3 { "so.4" } else { "so.3" }),
                    header.replace(glibc, "2.99"),
                    header.replace(&format!("FUSE_{fuse}"), "FUSE_3.99"),
                    header.replace("FUSE_", "OTHER_"),
                ] {
                    assert!(check_elf(&bad, &target).is_err(), "{bad}");
                }
            }
        }
    }
}
