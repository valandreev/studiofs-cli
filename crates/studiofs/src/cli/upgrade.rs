//! Self-update only. Volume migration lives in mupdate.
mod image;
mod install;
mod package;

use anyhow::{Context, Result, bail, ensure};
use semver::Version;
use serde::Deserialize;
use std::{io::Read, path::Path, time::Duration};

const REPO: &str = "valandreev/studiofs-cli";
const MAX_PACKAGE: u64 = 256 * 1024 * 1024;

#[derive(clap::Args, Debug)]
pub struct UpgradeArgs {
    /// Report the latest stable version without downloading or installing a package.
    #[arg(long)]
    check: bool,
    #[arg(hide = true, trailing_var_arg = true, num_args = 1.., allow_hyphen_values = true, value_parser = reject_volume)]
    volume: Vec<String>,
}

fn reject_volume(_: &str) -> Result<String, String> {
    Err(
        "Use `studiofs mupdate <volume> --dry-run` for volume migration and feature cutover."
            .into(),
    )
}

impl UpgradeArgs {
    pub fn dispatch(self) -> Result<()> {
        ensure!(
            !cfg!(all(target_os = "linux", not(target_env = "gnu"))),
            "Only GNU/Linux packages are available"
        );
        let current = build_version(env!("STUDIOFS_BUILD_VERSION"))?;
        let exe = install::resolve_exe(std::env::current_exe()?)
            .context("Cannot locate the installed StudioFS binary")?;
        #[cfg(target_os = "linux")]
        let target = &package::native_target(&exe)?;
        #[cfg(not(target_os = "linux"))]
        let target = package::target(std::env::consts::OS, std::env::consts::ARCH)?;
        let client = github_client()?;
        update(&current, target, self.check, &exe, |url, limit| {
            let response = client
                .get(url)
                .send()
                .map_err(|e| e.without_url())
                .context("Cannot reach GitHub Releases. Check network access and retry")?;
            ensure!(
                response.status().is_success(),
                "GitHub release unavailable (HTTP {})",
                response.status()
            );
            read_limited(response, limit).context("Failed to download the GitHub release")
        })
    }
}

// Development builds append the commit in parentheses after their SemVer.
fn build_version(value: &str) -> Result<Version> {
    Version::parse(
        value
            .split_whitespace()
            .next()
            .context("Missing StudioFS build version")?,
    )
    .context("Invalid StudioFS build version")
}

fn github_client() -> Result<reqwest::blocking::Client> {
    // The private roots configured for volume storage do not authorize updates.
    let tls = rustls::ClientConfig::builder_with_provider(
        rustls::crypto::ring::default_provider().into(),
    )
    .with_safe_default_protocol_versions()?
    .with_root_certificates(rustls::RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    })
    .with_no_client_auth();
    Ok(reqwest::blocking::Client::builder()
        .tls_backend_preconfigured(tls)
        .user_agent(concat!("studiofs/", env!("CARGO_PKG_VERSION")))
        .https_only(true)
        .referer(false)
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(120))
        .redirect(reqwest::redirect::Policy::custom(|attempt| {
            if attempt.previous().len() == 1
                && attempt.previous()[0].host_str() == Some("github.com")
                && asset_redirect(attempt.url())
            {
                attempt.follow()
            } else {
                attempt.stop()
            }
        }))
        .build()?)
}

fn asset_redirect(url: &url::Url) -> bool {
    url.scheme() == "https"
        && url.port().is_none()
        && url.username().is_empty()
        && url.password().is_none()
        && matches!(
            url.host_str(),
            Some("release-assets.githubusercontent.com" | "objects.githubusercontent.com")
        )
        && url.path().starts_with("/github-production-release-asset/")
}

fn read_limited(reader: impl Read, limit: u64) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    reader
        .take(limit.saturating_add(1))
        .read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() as u64 <= limit,
        "Release data exceeds the size limit"
    );
    Ok(bytes)
}

#[derive(Deserialize)]
struct Release {
    tag_name: String,
    draft: bool,
    prerelease: bool,
    assets: Vec<Asset>,
}

#[derive(Deserialize)]
struct Asset {
    name: String,
}

fn fingerprint(mut file: &std::fs::File) -> Result<[u8; 32]> {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    let mut buffer = vec![0; 64 * 1024];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        digest.update(&buffer[..read]);
    }
    Ok(digest.finalize().into())
}

fn update(
    current: &Version,
    target: &str,
    check: bool,
    exe: &Path,
    fetch: impl FnMut(&str, u64) -> Result<Vec<u8>>,
) -> Result<()> {
    update_with_image(current, target, check, exe, image::matches, fetch)
}

fn update_with_image(
    current: &Version,
    target: &str,
    check: bool,
    exe: &Path,
    matches_image: impl FnOnce(&same_file::Handle) -> bool,
    mut fetch: impl FnMut(&str, u64) -> Result<Vec<u8>>,
) -> Result<()> {
    let original = if check {
        None
    } else {
        Some(fingerprint(&std::fs::File::open(exe)?)?)
    };
    println!("Current StudioFS version: {current}");
    let mut latest: Option<(Version, Release)> = None;
    for page in 1..=10 {
        let url = format!("https://api.github.com/repos/{REPO}/releases?per_page=100&page={page}");
        let releases: Vec<Release> = serde_json::from_slice(&fetch(&url, 16 * 1024 * 1024)?)
            .context("Invalid GitHub Releases response")?;
        let last = releases.len() < 100;
        for release in releases {
            if release.draft || release.prerelease {
                continue;
            }
            let Some(version) = release
                .tag_name
                .strip_prefix('v')
                .and_then(|tag| Version::parse(tag).ok())
            else {
                continue;
            };
            if version.pre.is_empty()
                && version.build.is_empty()
                && latest
                    .as_ref()
                    .is_none_or(|(v, _)| version.cmp_precedence(v).is_gt())
            {
                latest = Some((version, release));
            }
        }
        if last {
            break;
        }
    }
    let Some((version, release)) = latest else {
        bail!("No stable StudioFS release available on GitHub");
    };
    if !version.cmp_precedence(current).is_gt() {
        println!("StudioFS is up to date (latest stable: {version}).");
        return Ok(());
    }
    println!("Target StudioFS version: {version}");
    let name = package::name(&version, target);
    let checksum = format!("{name}.sha256");
    for required in [&name, &checksum] {
        ensure!(
            release.assets.iter().any(|asset| &asset.name == required),
            "Release v{version} is missing {required}"
        );
    }
    if check {
        return Ok(());
    }
    let guard = same_file::Handle::from_file(install::exclusive(exe)?)?;
    // A competing updater can replace the path between open and try_lock.
    // Read through the locked handle: Windows locks exclude other readers.
    ensure!(
        guard == same_file::Handle::from_path(exe)?
            && Some(fingerprint(guard.as_file())?) == original
            && matches_image(&guard),
        "installation changed during upgrade; rerun studiofs upgrade"
    );
    // Construct both URLs from the same validated version, never from API-provided links.
    let base = format!("https://github.com/{REPO}/releases/download/v{version}");
    let digest = fetch(&format!("{base}/{checksum}"), 1024)?;
    let archive = fetch(&format!("{base}/{name}"), MAX_PACKAGE)?;
    let binary = package::verify(&archive, &digest, &version, target)
        .context("StudioFS package verification failed. The installation is unchanged")?;
    install::replace_checked(exe, &binary, &version, |_stage| {
        #[cfg(target_os = "linux")]
        if target.contains("-linux-gnu") {
            package::probe(_stage, target, &version)?;
        }
        Ok(())
    }).context("Cannot install StudioFS. Check write permissions in the executable directory and close other StudioFS processes")?;
    println!("Installed StudioFS {version}.");
    Ok(())
}

#[cfg(windows)]
pub(super) use install::cleanup;
pub(super) use install::mount_guard;

#[cfg(test)]
mod tests;
