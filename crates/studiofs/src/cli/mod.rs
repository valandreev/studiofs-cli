//! CLI command modules and clap parser tree.

use clap::{Parser, Subcommand};

pub(crate) const WRITE_PATH_OBSERVABILITY_FILE: &str = "write_path_observability.json";

#[cfg(any(windows, target_os = "linux", target_os = "macos"))]
mod backup;
pub mod bench;
pub(crate) mod benchmark_engine;
mod byos;
pub mod cache_layout;
pub mod compatibility;
pub mod compression;
pub(crate) mod dashboard;
pub mod destroy;
pub mod discovery;
mod doctor;
pub mod dump_load;
mod find;
pub mod fsck;
pub mod init;
pub mod internal;
pub mod janitor;
pub mod mount;
#[cfg(unix)]
pub mod mount_profile;
#[cfg(not(unix))]
pub mod mount_profile_stub;
pub mod mounted_runtime;
pub mod mupdate;
mod tier;
#[cfg(not(unix))]
pub use self::mount_profile_stub as mount_profile;
#[cfg(unix)]
pub mod benchmark_profile;
#[cfg(not(unix))]
pub mod benchmark_profile_stub;
pub mod mount_profile_types;
pub mod operator_test;
mod path_sync;
pub mod perf;
#[cfg(test)]
mod pg_test_schema;
pub mod quota;
pub mod runtime_tuning;
pub mod scratch;
pub mod settings;
pub mod smount;
pub mod snapshot;
pub mod status;
pub mod test;
#[cfg(not(unix))]
pub use self::benchmark_profile_stub as benchmark_profile;
pub mod benchmark_profile_common;
pub mod benchmark_profile_types;
pub mod trash;
pub mod umeta;
pub mod umount;
pub mod upgrade;
pub mod utils;
mod volume_settings;
#[cfg(windows)]
pub mod winfsp_bootstrap;

#[derive(Parser)]
#[command(name = "studiofs")]
#[command(version = env!("STUDIOFS_BUILD_VERSION"))]
#[command(about = "Mount S3-compatible storage as a local filesystem")]
#[command(long_about = "\
StudioFS — a high-performance, cross-platform virtual filesystem backed by \
S3-compatible cloud storage for file data and PostgreSQL for shared metadata. \
It combines the scalability of object storage with multi-tier caching (memory + \
disk) and a distributed metadata backend for multi-client mounts.

Supported platforms:
  • Windows  (via WinFSP)
  • Linux    (via libfuse3)
  • macOS    (via macFUSE)

Supported S3 backends:
  AWS S3, MinIO, Google Cloud Storage, Wasabi, Backblaze B2, and any S3-compatible service.")]
#[command(after_help = "\
EXAMPLES:
  Initialize a new volume with RustFS + PostgreSQL:
    studiofs init myvolume --endpoint http://127.0.0.1:9000 \\
      --bucket mybucket --access-key studiofs --secret-key studiofs123 \\
      --meta postgres://studiofs:studiofs@127.0.0.1:5432

  Discover the same volume on another machine/client:
    studiofs discover myvolume \\
      --meta postgres://studiofs:studiofs@127.0.0.1:5432

  --meta URL schemes:
    postgres:// or postgresql://   PostgreSQL metadata server (supported)
    redis:// or rediss://          Redis-compatible metadata server (init, discover and
                                   admin commands; mount, dump and load not yet supported)

  Mount on Windows (drive letter):
    studiofs mount myvolume Z:

  Mount in background (daemon mode):
    studiofs mount myvolume Z: -d

  Mount on macOS (directory):
    studiofs mount myvolume /mnt/studio --cache-size 500GB

  Unmount:
    studiofs umount Z:
    studiofs umount /mnt/studio

  Create and recover a whole-volume snapshot:
    studiofs snapshot myvolume create --ttl 7d
    studiofs snapshot myvolume list
    studiofs smount myvolume <snapshot-id> Z:

  Check volume status:
    studiofs status myvolume

  Open the local dashboard for all volumes:
    studiofs dashboard

  Check what this client can do with a volume (read-only):
    studiofs compatibility myvolume

  Run janitor in dry-run mode:
    studiofs janitor myvolume --dry-run

  Run metadata fsck:
    studiofs fsck myvolume --check-only --json
    studiofs fsck myvolume
    studiofs fsck myvolume --repair

LOCAL-FIRST OPERATOR MODEL:
  Primary mount knobs:
    --cache-dir
    --cache-size
    --read-buffer
    --readahead
    --prefetch
  Metadata-cache internals stay on strong built-in defaults.
  Additional STUDIOFS_* env overrides are transitional/developer-oriented.
  Use `studiofs status <name>` to inspect runtime usage/dirty/evictable bytes,
  layout readiness, and reconcile signals.

  Enable debug logging:
    studiofs --log-level debug mount myvolume Z:
")]
pub(crate) struct Cli {
    /// Log level (trace, debug, info, warn, error)
    #[arg(long, default_value = "info", global = true)]
    pub(crate) log_level: String,

    #[command(subcommand)]
    command: Commands,
}

pub(crate) fn argument_error_exit() -> Option<i32> {
    use clap::CommandFactory;
    use std::io::Write;
    let command = Cli::command();
    let mut args = std::env::args_os().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--log-level" {
            args.next();
        } else if arg == "byos-connect" || arg == "byos-disconnect" || arg == "byos-refresh" {
            let _ = writeln!(
                std::io::stderr(),
                "Invalid {arg} arguments. See studiofs {arg} --help",
                arg = arg.to_string_lossy()
            );
            return Some(2);
        } else if arg == "backup" {
            let _ = writeln!(
                std::io::stderr(),
                "Invalid backup arguments. See studiofs backup --help"
            );
            return Some(2);
        } else if arg == "doctor" {
            let _ = writeln!(
                std::io::stderr(),
                "Invalid doctor arguments. See studiofs doctor --help"
            );
            return Some(2);
        } else if arg == "find" {
            let _ = writeln!(
                std::io::stderr(),
                "Invalid find arguments. See studiofs find --help"
            );
            return Some(1);
        } else if arg == "wait-synced" {
            // Reserve exit 2 for real timeouts, including with malformed durations.
            let json = args
                .take_while(|arg| arg != "--")
                .any(|arg| arg == "--json");
            return Some(path_sync::invalid_wait_arguments(json));
        } else if arg
            .to_str()
            .is_some_and(|name| command.find_subcommand(name).is_some())
        {
            // Subsequent arguments can include a volume named like a command.
            return None;
        }
    }
    None
}

impl Cli {
    pub(crate) fn read_only_exit(&self) -> anyhow::Result<Option<i32>> {
        match &self.command {
            Commands::ByosConnect(args) => args.execute().map(Some),
            Commands::ByosDisconnect(args) => args.disconnect().map(Some),
            Commands::ByosRefresh(args) => args.refresh().map(Some),
            Commands::Tier(args) => args.execute().map(Some),
            Commands::Find(args) => args.execute().map(Some),
            Commands::Status(args) => args.execute().map(Some),
            Commands::WaitSynced(args) => path_sync::Query::Wait(args).execute().map(Some),
            Commands::Dashboard(args) => args.dispatch().map(|()| Some(0)),
            Commands::Doctor(args) => Ok(Some(args.execute())),
            Commands::Fsck(args) if args.check_only => args.check().map(Some),
            _ => Ok(None),
        }
    }

    #[cfg(any(windows, target_os = "linux", target_os = "macos"))]
    pub(crate) fn is_backup(&self) -> bool {
        matches!(self.command, Commands::Backup(_))
    }

    pub(crate) fn log_level(&self) -> &str {
        match &self.command {
            Commands::Snapshot(args) => args.log_level_override().unwrap_or(&self.log_level),
            _ => &self.log_level,
        }
    }

    pub(crate) fn dispatch(self) -> anyhow::Result<()> {
        #[cfg(windows)]
        if !matches!(&self.command, Commands::Upgrade(_) | Commands::Backup(_)) {
            upgrade::cleanup();
        }
        let _mount_guard = matches!(&self.command, Commands::Mount(_) | Commands::Smount(_))
            .then(|| upgrade::mount_guard(&std::env::current_exe()?))
            .transpose()?;
        self.command.dispatch()
    }
}

#[derive(Debug)]
pub(crate) struct CommandExit {
    pub(crate) code: u8,
    pub(crate) label: &'static str,
}

impl std::fmt::Display for CommandExit {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.label)
    }
}

impl std::error::Error for CommandExit {}

#[derive(Subcommand, Debug)]
enum Commands {
    Bench(bench::BenchArgs),
    Devbench(bench::DevbenchArgs),
    Init(init::InitArgs),
    /// Migrate a stopped volume or manage a metadata feature cutover
    Mupdate(mupdate::MupdateArgs),
    /// Check for or install a stable StudioFS binary release
    Upgrade(upgrade::UpgradeArgs),
    /// Read-only compatibility report for a volume: versions, operations, sessions and local pending work
    Compatibility(compatibility::CompatibilityArgs),
    /// Show or change the shared trash retention period in whole days
    TrashDays(trash::TrashDaysArgs),
    /// Show or change the shared logical byte quota
    Quota(quota::QuotaArgs),
    /// Show or change the shared remote payload compression policy
    Compression(compression::CompressionArgs),
    /// Update mutable shared S3 volume settings
    Umeta(umeta::UmetaArgs),
    Discover(discovery::DiscoverArgs),
    #[cfg(any(windows, target_os = "linux", target_os = "macos"))]
    Backup(backup::BackupArgs),
    Mount(mount::MountArgs),
    Smount(smount::SmountArgs),
    Umount(umount::UmountArgs),
    Perf(perf::PerfArgs),
    Scratch(scratch::ScratchArgs),
    /// Show an external S3 prefix read-only at a new path of a live mount
    ByosConnect(byos::ByosConnectArgs),
    /// Remove an external attachment; external objects stay unchanged
    ByosDisconnect(byos::ByosPathArgs),
    /// Clear cached listings and file metadata for one attachment on this mount
    ByosRefresh(byos::ByosPathArgs),
    Dashboard(dashboard::DashboardArgs),
    /// Diagnose a volume without mounting or repairing it
    Doctor(doctor::DoctorArgs),
    Tier(tier::TierArgs),
    Find(find::FindArgs),
    Status(status::StatusArgs),
    WaitSynced(path_sync::WaitArgs),
    Settings(settings::SettingsArgs),
    Snapshot(snapshot::SnapshotArgs),
    Janitor(janitor::JanitorArgs),
    Fsck(fsck::FsckArgs),
    Destroy(destroy::DestroyArgs),
    Dump(dump_load::DumpArgs),
    Load(dump_load::LoadArgs),
    Test(test::TestArgs),
    Internal(internal::InternalArgs),
}

impl Commands {
    fn dispatch(self) -> anyhow::Result<()> {
        match self {
            Self::Bench(args) => args.dispatch(),
            Self::Devbench(args) => args.dispatch(),
            Self::Init(args) => args.dispatch(),
            Self::Mupdate(args) => args.dispatch(),
            Self::Upgrade(args) => args.dispatch(),
            Self::Compatibility(args) => args.dispatch(),
            Self::TrashDays(args) => args.dispatch(),
            Self::Quota(args) => args.dispatch(),
            Self::Compression(args) => args.dispatch(),
            Self::Umeta(args) => args.dispatch(),
            Self::Discover(args) => args.dispatch(),
            #[cfg(any(windows, target_os = "linux", target_os = "macos"))]
            Self::Backup(args) => args.dispatch(),
            Self::Mount(args) => args.dispatch(),
            Self::Smount(args) => args.dispatch(),
            Self::Umount(args) => args.dispatch(),
            Self::Perf(args) => args.dispatch(),
            Self::Scratch(args) => args.dispatch(),
            Self::Dashboard(args) => args.dispatch(),
            Self::Doctor(_) => anyhow::bail!("doctor requires read-only startup"),
            Self::Tier(_) => anyhow::bail!("tier requires diagnostics startup"),
            Self::Find(_) => anyhow::bail!("find requires read-only startup"),
            Self::ByosConnect(_) | Self::ByosDisconnect(_) | Self::ByosRefresh(_) => {
                anyhow::bail!("BYOS requires diagnostics startup")
            }
            Self::Status(_) | Self::WaitSynced(_) => {
                anyhow::bail!("status and wait-synced require read-only startup")
            }
            Self::Settings(args) => args.dispatch(),
            Self::Snapshot(args) => args.dispatch(),
            Self::Janitor(args) => args.dispatch(),
            Self::Fsck(args) => args.dispatch(),
            Self::Destroy(args) => args.dispatch(),
            Self::Dump(args) => args.dispatch(),
            Self::Load(args) => args.dispatch(),
            Self::Test(args) => args.dispatch(),
            Self::Internal(args) => args.dispatch(),
        }
    }
}

#[cfg(test)]
pub(crate) fn parse_for_test(args: &[&str]) -> Result<Cli, clap::Error> {
    Cli::try_parse_from(std::iter::once("studiofs").chain(args.iter().copied()))
}

#[cfg(test)]
fn assert_no_direct_io_in_command(cmd: &clap::Command) {
    for arg in cmd.get_arguments() {
        let name = arg.get_id().as_str();
        assert!(
            !name.starts_with("direct-io") && name != "direct_io",
            "command '{}' exposes a direct-I/O CLI flag '{}'; \
             this mode has been permanently removed (SFS-121)",
            cmd.get_name(),
            name
        );
    }
    for subcmd in cmd.get_subcommands() {
        assert_no_direct_io_in_command(subcmd);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn byos_refresh_takes_only_a_mounted_path() {
        assert!(parse_for_test(&["byos-refresh", "/m/slot"]).is_ok());
        assert!(parse_for_test(&["byos-refresh"]).is_err());
        assert!(parse_for_test(&["byos-refresh", "/m/slot", "--secret-key", "s"]).is_err());
    }

    #[test]
    fn byos_arguments_match_init_and_keep_disconnect_credential_free() {
        let source = [
            "byos-connect",
            "/m/slot",
            "--endpoint",
            "http://e",
            "--bucket",
            "b",
        ];
        let connect = |extra: &[&str]| parse_for_test(&[&source[..], extra].concat());
        let keys = ["--access-key", "a", "--secret-key", "s"];
        assert!(connect(&[]).is_ok());
        assert!(connect(&["--region", "r", "--prefix", "p"]).is_ok());
        assert!(connect(&keys).is_ok());
        assert!(connect(&["--credentials-file", "-"]).is_ok());
        assert!(connect(&keys[..2]).is_err());
        assert!(connect(&keys[2..]).is_err());
        assert!(connect(&[&keys[..], &["--credentials-file", "-"]].concat()).is_err());
        assert!(parse_for_test(&["byos-connect", "/m/slot"]).is_err());

        assert!(parse_for_test(&["byos-disconnect", "/m/slot"]).is_ok());
        assert!(parse_for_test(&["byos-disconnect"]).is_err());
        assert!(parse_for_test(&["byos-disconnect", "/m/slot", "--secret-key", "s"]).is_err());
    }

    #[test]
    fn log_level_propagates_to_mount() {
        let cli = parse_for_test(&["--log-level", "debug", "mount", "vol", "Z:"]).unwrap();
        assert_eq!(cli.log_level, "debug");
    }

    #[test]
    fn log_level_propagates_to_umount() {
        let cli = parse_for_test(&["--log-level", "trace", "umount", "Z:"]).unwrap();
        assert_eq!(cli.log_level, "trace");
    }

    #[test]
    fn snapshot_log_level_works_before_and_after_the_operation() {
        for args in [
            &["--log-level", "trace", "snapshot", "vol", "list"][..],
            &["snapshot", "--log-level", "trace", "vol", "list"],
            &["snapshot", "vol", "--log-level", "trace", "list"],
            &["snapshot", "vol", "list", "--log-level", "trace"],
            &[
                "snapshot",
                "vol",
                "policy",
                "set",
                "--daily-at",
                "02:30",
                "--retention",
                "7d",
                "--log-level",
                "trace",
            ],
        ] {
            let cli = parse_for_test(args).unwrap_or_else(|error| panic!("{args:?}: {error}"));
            assert_eq!(cli.log_level(), "trace", "{args:?}");
        }
    }

    #[test]
    fn scratch_promote_parses_path_and_optional_volume() {
        for args in [
            &["scratch", "promote", "/mnt/studio/renders/tmp"][..],
            &["scratch", "promote", "--volume", "myvol", "renders/tmp"],
            &["scratch", "promote", "renders/tmp", "--volume", "myvol"],
        ] {
            let cli = parse_for_test(args).unwrap_or_else(|error| panic!("{args:?}: {error}"));
            assert!(matches!(cli.command, Commands::Scratch(_)), "{args:?}");
        }
    }

    #[test]
    fn test_command_parses_mount_and_report() {
        let cli =
            parse_for_test(&["test", "Z:", "--report", "reports\\studiofs-test.json"]).unwrap();
        match cli.command {
            Commands::Test(test::TestArgs { mount, report }) => {
                assert_eq!(mount, std::path::PathBuf::from("Z:"));
                assert_eq!(
                    report,
                    std::path::PathBuf::from("reports\\studiofs-test.json")
                );
            }
            other => panic!("expected Test command, got {other:?}"),
        }
    }

    #[test]
    fn devbench_command_parses_workload_flags() {
        let cli = parse_for_test(&[
            "devbench",
            "Z:\\",
            "--block-size",
            "4MB",
            "--big-file-size",
            "2GB",
            "--small-file-size",
            "128KB",
            "--small-file-count",
            "2000",
            "--threads",
            "8",
            "--json-output",
            "reports/bench.json",
        ])
        .unwrap();

        match cli.command {
            Commands::Devbench(bench::DevbenchArgs {
                mountpoint,
                profile,
                block_size,
                big_file_size,
                small_file_size,
                small_file_count,
                threads,
                json_output,
            }) => {
                assert_eq!(mountpoint, std::path::PathBuf::from("Z:\\"));
                assert_eq!(profile, None);
                assert_eq!(block_size, "4MB");
                assert_eq!(big_file_size, "2GB");
                assert_eq!(small_file_size, "128KB");
                assert_eq!(small_file_count, 2000);
                assert_eq!(threads, 8);
                assert_eq!(
                    json_output,
                    Some(std::path::PathBuf::from("reports/bench.json"))
                );
            }
            other => panic!("expected Devbench command, got {other:?}"),
        }
    }

    #[test]
    fn devbench_command_parses_write_path_gate_profile() {
        let cli = parse_for_test(&["devbench", "Z:\\", "--profile", "write-path-gate"]).unwrap();

        match cli.command {
            Commands::Devbench(bench::DevbenchArgs { profile, .. }) => {
                assert_eq!(profile, Some(bench::DevbenchProfile::WritePathGate));
            }
            other => panic!("expected Devbench command, got {other:?}"),
        }
    }

    #[test]
    fn bench_command_parses_public_mountpoint_only() {
        let cli = parse_for_test(&["bench", "Z:\\"]).unwrap();

        match cli.command {
            Commands::Bench(bench::BenchArgs {
                mountpoint,
                json_output,
            }) => {
                assert_eq!(mountpoint, std::path::PathBuf::from("Z:\\"));
                assert!(json_output.is_none());
            }
            other => panic!("expected Bench command, got {other:?}"),
        }
    }

    #[test]
    fn bench_command_parses_public_mountpoint_and_optional_report() {
        let cli = parse_for_test(&["bench", "Z:\\", "--report", "reports/bench.json"]).unwrap();

        match cli.command {
            Commands::Bench(bench::BenchArgs {
                mountpoint,
                json_output,
            }) => {
                assert_eq!(mountpoint, std::path::PathBuf::from("Z:\\"));
                assert_eq!(
                    json_output,
                    Some(std::path::PathBuf::from("reports/bench.json"))
                );
            }
            other => panic!("expected Bench command, got {other:?}"),
        }
    }

    #[test]
    fn bench_command_rejects_devbench_workload_flags() {
        let err = match parse_for_test(&["bench", "Z:\\", "--block-size", "4MB"]) {
            Ok(_) => panic!("expected bench to reject devbench workload flags"),
            Err(err) => err,
        };

        assert_eq!(err.kind(), clap::error::ErrorKind::UnknownArgument);
    }

    #[test]
    fn test_cache_command_is_removed() {
        let err = match parse_for_test(&["test-cache", "target/studiofs-cache-bench"]) {
            Ok(_) => panic!("expected removed test-cache command to be rejected"),
            Err(err) => err,
        };

        assert_eq!(err.kind(), clap::error::ErrorKind::InvalidSubcommand);
    }

    #[test]
    fn devbench_command_rejects_zero_threads_during_parse() {
        let err = match parse_for_test(&["devbench", "Z:\\", "--threads", "0"]) {
            Ok(_) => panic!("expected devbench to reject zero threads"),
            Err(err) => err,
        };

        assert_eq!(err.kind(), clap::error::ErrorKind::ValueValidation);
        let message = err.to_string();
        assert!(message.contains("invalid value '0' for '--threads"));
        assert!(!message.contains("--threads must be"));
    }

    #[test]
    fn devbench_command_rejects_zero_small_file_count_during_parse() {
        let err = match parse_for_test(&["devbench", "Z:\\", "--small-file-count", "0"]) {
            Ok(_) => panic!("expected devbench to reject zero small-file count"),
            Err(err) => err,
        };

        assert_eq!(err.kind(), clap::error::ErrorKind::ValueValidation);
    }

    #[test]
    fn perf_command_parses_sampling_and_output_flags() {
        let cli = parse_for_test(&[
            "perf",
            "Z:",
            "--interval",
            "250",
            "--count",
            "2",
            "--section",
            "bridge",
            "--section",
            "vfs-read",
            "--verbosity",
            "verbose",
            "--json-lines",
        ])
        .unwrap();

        match cli.command {
            Commands::Perf(perf::PerfArgs {
                mountpoint,
                interval,
                count,
                schema,
                sections,
                verbosity,
                json,
                json_lines,
            }) => {
                assert_eq!(mountpoint, Some(std::path::PathBuf::from("Z:")));
                assert_eq!(interval, 250);
                assert_eq!(count, Some(2));
                assert!(!schema);
                assert_eq!(sections, vec!["bridge", "vfs-read"]);
                assert_eq!(verbosity, perf::PerfVerbosity::Verbose);
                assert!(!json);
                assert!(json_lines);
            }
            other => panic!("expected Perf command, got {other:?}"),
        }
    }

    #[test]
    fn perf_command_parses_schema_and_json_flags() {
        let cli = parse_for_test(&["perf", "--schema", "--json"]).unwrap();

        match cli.command {
            Commands::Perf(perf::PerfArgs {
                mountpoint,
                schema,
                json,
                json_lines,
                ..
            }) => {
                assert_eq!(mountpoint, None);
                assert!(schema);
                assert!(json);
                assert!(!json_lines);
            }
            other => panic!("expected Perf command, got {other:?}"),
        }
    }

    #[test]
    fn no_direct_io_flag_in_any_subcommand() {
        let cmd = Cli::command();
        assert_no_direct_io_in_command(&cmd);
    }
}

#[cfg(any(windows, target_os = "linux", target_os = "macos"))]
#[test]
fn backup_cli_args() {
    use clap::Parser;
    assert!(Cli::try_parse_from(["studiofs", "backup", "vol", "/mirror"]).is_ok());
    assert!(
        Cli::try_parse_from([
            "studiofs",
            "backup",
            "vol",
            "/mirror",
            "--download-mbps",
            "0"
        ])
        .is_err()
    );
}
