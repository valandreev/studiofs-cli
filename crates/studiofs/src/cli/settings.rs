//! `studiofs settings` — configure global defaults for mounts.

use std::path::{Path, PathBuf};
use std::time::Duration;

use clap::Args;
use serde::{Deserialize, Serialize};
use studiofs_vfs::VfsConfigRaw;

use super::runtime_tuning::{PublicRuntimeTuningArgs, runtime_tuning_summary_lines};

const CONFIG_FILE_NAME: &str = "config.toml";
pub(crate) const DEFAULT_CACHE_SIZE: &str = "100GB";

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct StudioFsConfig {
    pub mount_point: Option<String>,
    pub cache_dir: Option<String>,
    pub cache_size: Option<String>,
    /// Default for `studiofs mount --allow-other` (Linux only).
    pub allow_other: Option<bool>,
    #[serde(default)]
    pub vfs: VfsConfigRaw,
}

#[derive(Debug, Args, Default)]
#[command(about = "Manage defaults for `studiofs mount`.")]
#[command(after_help = "\
Examples:
  Persist default mount + cache settings for quick mount commands:
    studiofs settings --mount-point /mnt/studio
    studiofs settings --cache-dir ~/.cache/studiofs --cache-size 1TB
    studiofs settings --allow-other          (Linux; --allow-other=false resets)
    studiofs settings --read-buffer 4GB --readahead 256 --prefetch 192 --upload-limit 100 --download-limit 200")]
pub struct SettingsArgs {
    /// Default mount point used by `studiofs mount` when omitted.
    #[arg(long)]
    pub mount_point: Option<String>,

    /// Default cache directory used by `studiofs mount` when `--cache-dir` is omitted.
    #[arg(long)]
    pub cache_dir: Option<PathBuf>,

    /// Default max disk cache size used by `studiofs mount` when omitted.
    #[arg(long)]
    pub cache_size: Option<String>,

    /// Default for `studiofs mount --allow-other` on Linux.
    ///
    /// Non-root mounts also need `user_allow_other` in /etc/fuse.conf.
    #[arg(
        long,
        value_name = "BOOL",
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "true"
    )]
    pub allow_other: Option<bool>,

    #[command(flatten, next_help_heading = "Runtime IO")]
    pub runtime_tuning: PublicRuntimeTuningArgs,
}

impl SettingsArgs {
    pub(crate) fn dispatch(self) -> anyhow::Result<()> {
        run(self)
    }
}

fn config_file_path() -> anyhow::Result<PathBuf> {
    let project_dirs = directories::ProjectDirs::from("", "", "studiofs")
        .ok_or_else(|| anyhow::anyhow!("could not resolve user config directory"))?;

    Ok(project_dirs.config_dir().to_path_buf())
}

fn config_toml_path() -> anyhow::Result<PathBuf> {
    Ok(config_file_path()?.join(CONFIG_FILE_NAME))
}

pub fn load_studiofs_config() -> anyhow::Result<StudioFsConfig> {
    load_studiofs_config_from_path(&config_toml_path()?)
}

fn read_studiofs_config_from_path(path: &Path) -> anyhow::Result<StudioFsConfig> {
    if !path.exists() {
        return Ok(StudioFsConfig::default());
    }

    let bytes = std::fs::read_to_string(path).map_err(|e| {
        anyhow::anyhow!(
            "failed to read config file '{}': {e}",
            path.to_string_lossy()
        )
    })?;

    toml::from_str(&bytes)
        .map_err(|e| anyhow::anyhow!("failed to parse config file '{}': {e}", path.display()))
}

// Avoid directories' account lookup fallback when HOME is absent in offline mode.
#[cfg(target_os = "linux")]
pub(super) fn doctor_allow_other() -> anyhow::Result<bool> {
    let base = std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
        .or_else(|| {
            std::env::var_os("HOME")
                .filter(|v| !v.is_empty())
                .map(|home| PathBuf::from(home).join(".config"))
        })
        .ok_or_else(|| anyhow::anyhow!("no local config root"))?;
    let config = load_studiofs_config_from_path(&base.join("studiofs").join(CONFIG_FILE_NAME))?;
    Ok(config.allow_other.unwrap_or(false))
}

fn load_studiofs_config_from_path(path: &Path) -> anyhow::Result<StudioFsConfig> {
    let mut config = read_studiofs_config_from_path(path)?;
    strip_removed_public_settings(&mut config);
    anyhow::ensure!(
        config
            .vfs
            .upload_limit
            .is_none_or(|value| value <= 1_000_000)
            && config
                .vfs
                .download_limit
                .is_none_or(|value| value <= 1_000_000),
        "payload limits must be between 0 and 1000000 Mbps"
    );
    Ok(config)
}

fn save_studiofs_config_to_path(path: &Path, config: &StudioFsConfig) -> anyhow::Result<()> {
    use std::io::Write;

    if let Some(parent) = path.parent() {
        super::utils::create_private_dir_all(parent)?;
    }

    let content = toml::to_string_pretty(config).map_err(|e| {
        anyhow::anyhow!("failed to serialize config file '{}': {e}", path.display())
    })?;
    super::utils::private_file_options()
        .create(true)
        .truncate(true)
        .open(path)?
        .write_all(content.as_bytes())?;
    Ok(())
}

fn strip_removed_public_settings(config: &mut StudioFsConfig) -> bool {
    config.vfs.upload_delay_ms.take().is_some()
}

#[cfg(windows)]
fn ensure_mount_point_exists(mount_point: &str) -> anyhow::Result<()> {
    if super::utils::is_drive_root(mount_point) {
        return Ok(());
    }

    anyhow::bail!(
        "Setting a mount-point directory is not supported on Windows.\n\
         Specify a drive letter (for example, Z:) when mounting."
    )
}

#[cfg(not(windows))]
fn ensure_mount_point_exists(mount_point: &str) -> anyhow::Result<()> {
    std::fs::create_dir_all(mount_point)?;
    Ok(())
}

pub fn run(args: SettingsArgs) -> anyhow::Result<()> {
    let upload = args.runtime_tuning.upload_limit;
    let download = args.runtime_tuning.download_limit;
    run_with_config_path(args, &config_toml_path()?)?;
    if upload.is_some() || download.is_some() {
        push_payload_limits_to_running_mounts(upload, download)?;
    }
    Ok(())
}

fn run_with_config_path(args: SettingsArgs, config_path: &Path) -> anyhow::Result<()> {
    let mut config = read_studiofs_config_from_path(config_path)?;
    let mut changed = strip_removed_public_settings(&mut config);

    if let Some(mount_point) = args.mount_point {
        let mount_point = mount_point.trim().to_string();
        if let Err(err) = ensure_mount_point_exists(&mount_point) {
            if cfg!(windows) {
                println!("  (warning) ignoring --mount-point on Windows: {err}");
            } else {
                return Err(err);
            }
        } else {
            config.mount_point = Some(mount_point);
            changed = true;
        }
    }

    if let Some(cache_dir) = args.cache_dir {
        std::fs::create_dir_all(&cache_dir)?;
        let cache_dir = cache_dir
            .into_os_string()
            .into_string()
            .map_err(|_| anyhow::anyhow!("cache-dir must be valid UTF-8 to be stored in config"))?;
        config.cache_dir = Some(cache_dir);
        changed = true;
    }

    if let Some(cache_size) = args.cache_size {
        let cache_size = cache_size.trim().to_string();
        if !cache_size.is_empty() {
            config.cache_size = Some(cache_size);
            changed = true;
        }
    }

    if let Some(allow_other) = args.allow_other {
        config.allow_other = Some(allow_other);
        changed = true;
    }

    if args.runtime_tuning.has_any() {
        args.runtime_tuning.apply_to_vfs_config(&mut config.vfs)?;
        changed = true;
    }

    if changed {
        save_studiofs_config_to_path(config_path, &config)?;
        println!("✓ Updated studiofs settings");
        println!("  Saved to {}", config_path.display());
    }

    println!("Current studiofs settings:");
    println!(
        "  mount-point: {}",
        config.mount_point.unwrap_or_else(|| "<unset>".to_string())
    );
    println!(
        "  cache-dir: {}",
        config.cache_dir.unwrap_or_else(|| "<unset>".to_string())
    );
    println!(
        "  cache-size: {}",
        config
            .cache_size
            .unwrap_or_else(|| DEFAULT_CACHE_SIZE.to_string())
    );
    println!("  cache-policy: auto (derived from cache-size at mount time)");
    println!(
        "  allow-other: {} (Linux mounts)",
        if config.allow_other.unwrap_or(false) {
            "on"
        } else {
            "off"
        }
    );
    for line in runtime_tuning_summary_lines(&config.vfs) {
        println!("{line}");
    }

    if !changed {
        println!("  (no changes requested)");
    }

    Ok(())
}

fn push_payload_limits_to_running_mounts(
    upload_mbps: Option<u64>,
    download_mbps: Option<u64>,
) -> anyhow::Result<()> {
    let sessions = match crate::diagnostics::discover_local_sessions() {
        Ok(sessions) => sessions,
        Err(error) => {
            anyhow::bail!("Settings saved to TOML, but running-mount discovery failed: {error}");
        }
    };
    if sessions.is_empty() {
        println!(
            "  Live payload limits: no running mounts discovered; saved limits apply to the next mount"
        );
        return Ok(());
    }
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            anyhow::bail!("Settings saved to TOML, but diagnostics runtime failed: {error}");
        }
    };
    let (updated, failed) = runtime.block_on(async {
        let mut updated = 0usize;
        let mut failed = 0usize;
        for discovery in sessions {
            let mount_point = discovery.mount_point.clone();
            let client = crate::diagnostics::LocalDiagnosticsClient::new(discovery);
            let result = async {
                let lease = client
                    .acquire_controller("studiofs settings", Duration::from_secs(1))
                    .await?;
                client
                    .set_payload_limits(&lease.lease_id, upload_mbps, download_mbps)
                    .await
            }
            .await;
            match result {
                Ok((upload, download)) => {
                    updated += 1;
                    println!("  Live payload limits updated on {mount_point}: upload={upload} Mbps, download={download} Mbps");
                }
                Err(error) => {
                    failed += 1;
                    println!("  (warning) live payload limit update failed on {mount_point}: {error}");
                }
            }
        }
        (updated, failed)
    });
    println!("  Live payload limits: {updated} mount(s) updated, {failed} failed");
    check_live_update_outcome(updated, failed)
}

fn check_live_update_outcome(updated: usize, failed: usize) -> anyhow::Result<()> {
    anyhow::ensure!(
        updated > 0 || failed == 0,
        "Settings saved to TOML, but all live mount updates failed"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::error::ErrorKind;

    #[test]
    fn payload_limit_live_outcome_reports_all_failed_with_saved_toml() {
        assert!(check_live_update_outcome(0, 0).is_ok());
        assert!(check_live_update_outcome(1, 1).is_ok());
        let error = check_live_update_outcome(0, 2).unwrap_err().to_string();
        assert!(error.contains("saved to TOML"));
        assert!(error.contains("all live mount updates failed"));
    }

    #[test]
    fn payload_limit_rejects_excessive_cli_and_toml_values() {
        assert!(crate::cli::parse_for_test(&["settings", "--upload-limit", "1000001"]).is_err());
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(&path, "[vfs]\nupload_limit = 1000001\n").unwrap();
        assert!(load_studiofs_config_from_path(&path).is_err());
    }

    #[test]
    fn settings_parses_mount_point() {
        let cli =
            crate::cli::parse_for_test(&["settings", "--mount-point", "/mnt/studio"]).unwrap();
        match cli.command {
            crate::cli::Commands::Settings(SettingsArgs { mount_point, .. }) => {
                assert_eq!(mount_point.unwrap(), "/mnt/studio");
            }
            other => panic!("expected Settings, got {other:?}"),
        }
    }

    #[test]
    fn settings_parses_cache_options() {
        let cli = crate::cli::parse_for_test(&[
            "settings",
            "--cache-dir",
            "/tmp/studio-cache",
            "--cache-size",
            "100GB",
        ])
        .unwrap();
        match cli.command {
            crate::cli::Commands::Settings(SettingsArgs {
                cache_dir,
                cache_size,
                ..
            }) => {
                assert_eq!(cache_dir.unwrap(), PathBuf::from("/tmp/studio-cache"));
                assert_eq!(cache_size.unwrap(), "100GB");
            }
            other => panic!("expected Settings, got {other:?}"),
        }
    }

    #[test]
    fn settings_accepts_public_runtime_tuning_flags() {
        crate::cli::parse_for_test(&[
            "settings",
            "--read-buffer",
            "4GB",
            "--readahead",
            "256",
            "--prefetch",
            "192",
            "--upload-limit",
            "17",
            "--download-limit",
            "29",
        ])
        .expect("new public runtime tuning flags should parse");
    }

    #[cfg(unix)]
    #[test]
    fn private_state_settings_preserve_custom_directories() {
        use std::os::unix::fs::PermissionsExt;

        let temp = studiofs_test_support::workspace_target_tempdir("settings-");
        let config_dir = temp.path().join("studiofs");
        let config = config_dir.join(CONFIG_FILE_NAME);
        let cache = temp.path().join("shared-cache");
        let mount = temp.path().join("mount");
        for dir in [&cache, &mount] {
            std::fs::create_dir(dir).unwrap();
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o750)).unwrap();
        }
        run_with_config_path(
            SettingsArgs {
                cache_dir: Some(cache.clone()),
                mount_point: Some(mount.to_str().unwrap().into()),
                ..SettingsArgs::default()
            },
            &config,
        )
        .unwrap();
        let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!((mode(&cache), mode(&mount)), (0o750, 0o750));
        assert_eq!((mode(&config_dir), mode(&config)), (0o700, 0o600));
    }

    #[test]
    fn settings_persists_payload_limits_in_toml() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let config_path = temp.path().join("config.toml");

        run_with_config_path(
            SettingsArgs {
                runtime_tuning: PublicRuntimeTuningArgs {
                    upload_limit: Some(17),
                    download_limit: Some(29),
                    ..PublicRuntimeTuningArgs::default()
                },
                ..SettingsArgs::default()
            },
            &config_path,
        )
        .expect("persist payload limits");

        let saved = load_studiofs_config_from_path(&config_path).expect("load config");
        assert_eq!(saved.vfs.upload_limit, Some(17));
        assert_eq!(saved.vfs.download_limit, Some(29));
    }

    #[test]
    fn settings_parses_allow_other_toggle() {
        for (argv, expected) in [
            (&["settings", "--allow-other"][..], Some(true)),
            (&["settings", "--allow-other=false"][..], Some(false)),
            (&["settings"][..], None),
        ] {
            let cli = crate::cli::parse_for_test(argv).unwrap();
            match cli.command {
                crate::cli::Commands::Settings(SettingsArgs { allow_other, .. }) => {
                    assert_eq!(allow_other, expected, "{argv:?}");
                }
                other => panic!("expected Settings, got {other:?}"),
            }
        }
    }

    #[test]
    fn settings_run_persists_and_reads_allow_other() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let config_path = temp.path().join("config.toml");

        run_with_config_path(
            SettingsArgs {
                allow_other: Some(true),
                ..SettingsArgs::default()
            },
            &config_path,
        )
        .expect("enable allow_other");
        assert_eq!(
            load_studiofs_config_from_path(&config_path)
                .expect("load config")
                .allow_other,
            Some(true)
        );

        run_with_config_path(SettingsArgs::default(), &config_path).expect("no-op settings");
        assert_eq!(
            load_studiofs_config_from_path(&config_path)
                .expect("load config")
                .allow_other,
            Some(true),
            "unrelated settings runs must keep the saved default"
        );

        run_with_config_path(
            SettingsArgs {
                allow_other: Some(false),
                ..SettingsArgs::default()
            },
            &config_path,
        )
        .expect("disable allow_other");
        assert_eq!(
            load_studiofs_config_from_path(&config_path)
                .expect("load config")
                .allow_other,
            Some(false)
        );
    }

    #[test]
    fn settings_rejects_writeback_delay_flag() {
        let err = match crate::cli::parse_for_test(&["settings", "--writeback-delay", "1500"]) {
            Ok(_) => panic!("expected unknown argument for removed writeback-delay flag"),
            Err(err) => err,
        };
        assert_eq!(err.kind(), ErrorKind::UnknownArgument);
        assert!(err.to_string().contains("--writeback-delay"));
    }

    #[test]
    fn settings_rejects_zero_readahead() {
        let err = match crate::cli::parse_for_test(&["settings", "--readahead", "0"]) {
            Ok(_) => panic!("zero readahead should be rejected"),
            Err(err) => err,
        };
        assert_eq!(err.kind(), ErrorKind::ValueValidation);
        assert!(err.to_string().contains("--readahead"));
    }

    #[test]
    fn settings_rejects_zero_prefetch() {
        let err = match crate::cli::parse_for_test(&["settings", "--prefetch", "0"]) {
            Ok(_) => panic!("zero prefetch should be rejected"),
            Err(err) => err,
        };
        assert_eq!(err.kind(), ErrorKind::ValueValidation);
        assert!(err.to_string().contains("--prefetch"));
    }

    #[test]
    fn settings_rejects_cache_safety_mode_flag() {
        let err = match crate::cli::parse_for_test(&["settings", "--cache-safety-mode", "durable"])
        {
            Ok(_) => panic!("expected unknown argument for removed cache-safety-mode flag"),
            Err(err) => err,
        };
        assert_eq!(err.kind(), ErrorKind::UnknownArgument);
        assert!(err.to_string().contains("--cache-safety-mode"));
    }

    #[test]
    fn settings_rejects_slab_flush_interval_flag() {
        let err = match crate::cli::parse_for_test(&["settings", "--slab-flush-interval", "100"]) {
            Ok(_) => panic!("expected unknown argument for removed slab-flush-interval flag"),
            Err(err) => err,
        };
        assert_eq!(err.kind(), ErrorKind::UnknownArgument);
        assert!(err.to_string().contains("--slab-flush-interval"));
    }

    #[test]
    fn settings_run_rewrites_legacy_removed_fields_without_explicit_changes() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let config_path = temp.path().join("config.toml");
        std::fs::write(
            &config_path,
            "cache_size = \"50GB\"\n[vfs]\nupload_delay_ms = 1500\n",
        )
        .expect("write config");

        run_with_config_path(SettingsArgs::default(), &config_path).expect("run settings");

        let saved = std::fs::read_to_string(&config_path).expect("read config");
        assert!(saved.contains("cache_size = \"50GB\""));
        assert!(
            !saved.contains("upload_delay_ms"),
            "legacy upload_delay_ms should be removed from persisted settings"
        );
    }
}
