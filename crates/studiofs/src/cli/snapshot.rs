//! `studiofs snapshot` — Snapshot v2 operations through the shared remote snapshot backend.

use anyhow::{Context, Result, anyhow};
use clap::error::{ContextKind, ContextValue};
use clap::{ArgMatches, Command};
use clap::{Args, FromArgMatches, Subcommand};
use jiff::civil::Time;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::Runtime;
use tokio_util::sync::CancellationToken;

use studiofs_data::{DataStore, DataStoreConfig};
use studiofs_meta::shared_metadata::lifecycle::snapshot_policy::RemoteSnapshotBackend;
use studiofs_meta::snapshot::{
    SnapshotCatalogEntry, SnapshotDailyPolicy, SnapshotId, SnapshotLifecycle, SnapshotOrigin,
    SnapshotRetention, SnapshotVolumeContext, SnapshotVolumeIdentityHint,
};
use studiofs_meta::snapshot_ports::SnapshotPolicyStore;
use studiofs_meta::{FormatInfo, MetadataBackend, RedbMetaEngine};
use studiofs_vfs::{
    DataStoreSnapshotArtifactStore, DataStoreSnapshotPayloadReader, SnapshotWorker,
    SnapshotWorkerConfig, SystemSnapshotClock,
};

#[derive(Debug)]
pub(crate) struct SnapshotArgs {
    volume_name: String,
    command: SnapshotCommand,
    log_level_override: Option<String>,
}

#[derive(Debug, Args)]
struct SnapshotRawArgs {
    /// Name of the volume to operate on.
    #[arg(value_name = "VOLUME_NAME", allow_hyphen_values = true)]
    volume_name: String,
    #[arg(
        value_name = "COMMAND_ARGUMENT",
        num_args = 0..,
        allow_hyphen_values = true,
        trailing_var_arg = true
    )]
    command_arguments: Vec<String>,
}

#[derive(Debug, Subcommand)]
enum SnapshotCommand {
    /// Create a manual snapshot and wait until its artifact is Ready.
    Create(CreateArgs),
    /// List snapshots for the named volume.
    List,
    /// Inspect one snapshot by its identifier.
    Inspect(InspectArgs),
    /// Request idempotent deletion of one snapshot.
    Delete(DeleteArgs),
    /// Configure, inspect, or cancel the daily automatic snapshot policy.
    Policy(PolicyArgs),
}

impl clap::Args for SnapshotArgs {
    fn augment_args(command: Command) -> Command {
        <SnapshotRawArgs as clap::Args>::augment_args(command)
            .about("Create and recover whole-volume Snapshot v2 views")
            .override_usage("studiofs snapshot <VOLUME_NAME> [OPTIONS] <COMMAND>")
            .disable_help_flag(true)
            .override_help(snapshot_command_schema().render_help().to_string())
    }

    fn augment_args_for_update(command: Command) -> Command {
        Self::augment_args(command)
    }
}

impl FromArgMatches for SnapshotArgs {
    fn from_arg_matches(matches: &ArgMatches) -> std::result::Result<Self, clap::Error> {
        let raw = SnapshotRawArgs::from_arg_matches(matches)?;
        let mut command_arguments = raw.command_arguments;
        // Clap reserves first-token subcommand names; parse this command's tail separately.
        // A leading flag is never a volume name: let the schema show help or reject it.
        if raw.volume_name.starts_with('-') {
            command_arguments.insert(0, raw.volume_name.clone());
        }
        let schema = snapshot_command_schema();
        let is_command_name = schema
            .get_subcommands()
            .any(|command| command.get_name() == raw.volume_name);
        let matches = schema
            .try_get_matches_from(
                std::iter::once("studiofs snapshot <VOLUME_NAME>")
                    .chain(command_arguments.iter().map(String::as_str)),
            )
            .map_err(|mut error| {
                // Old syntax (`snapshot list`) parses the command as the volume name.
                if is_command_name && error.kind() != clap::error::ErrorKind::DisplayHelp {
                    error.insert(
                        ContextKind::Suggested,
                        ContextValue::StyledStrs(vec![
                            format!(
                                "the volume name comes first: studiofs snapshot <VOLUME_NAME> {}",
                                raw.volume_name
                            )
                            .into(),
                        ]),
                    );
                }
                error
            })?;
        let command = SnapshotCommand::from_arg_matches(&matches)?;
        Ok(Self {
            volume_name: raw.volume_name,
            command,
            log_level_override: matches.get_one::<String>("log_level").cloned(),
        })
    }

    fn update_from_arg_matches(
        &mut self,
        matches: &ArgMatches,
    ) -> std::result::Result<(), clap::Error> {
        *self = Self::from_arg_matches(matches)?;
        Ok(())
    }
}

fn snapshot_command_schema() -> Command {
    SnapshotCommand::augment_subcommands(
        Command::new("studiofs")
            .bin_name("studiofs snapshot <VOLUME_NAME>")
            .about("Create and recover whole-volume Snapshot v2 views for the named volume")
            .arg(
                clap::Arg::new("log_level")
                    .long("log-level")
                    .value_name("LOG_LEVEL")
                    .help("Log level (trace, debug, info, warn, error)")
                    .global(true),
            )
            .subcommand_required(true),
    )
}

#[derive(Debug, Args)]
struct CreateArgs {
    /// Retention beginning when the snapshot becomes Ready (for example 7d).
    #[arg(long, value_parser = parse_duration)]
    ttl: Option<Duration>,
}

#[derive(Debug, Args)]
struct InspectArgs {
    snapshot_id: SnapshotId,
}

#[derive(Debug, Args)]
struct DeleteArgs {
    snapshot_id: SnapshotId,
}

#[derive(Debug, Args)]
struct PolicyArgs {
    #[command(subcommand)]
    command: PolicyCommand,
}

#[derive(Debug, Subcommand)]
enum PolicyCommand {
    /// Enable or replace the one daily automatic snapshot policy.
    Set(PolicySetArgs),
    /// Show the active daily policy.
    Show,
    /// Cancel future automatic snapshot claims.
    Cancel,
}

#[derive(Debug, Args)]
struct PolicySetArgs {
    /// Local wall-clock schedule in the form HH:MM.
    #[arg(long, value_parser = parse_daily_at)]
    daily_at: Time,
    /// IANA timezone name. Defaults to UTC and is persisted explicitly.
    #[arg(long, value_parser = parse_timezone)]
    timezone: Option<String>,
    /// Automatic retention beginning when the snapshot becomes Ready.
    #[arg(long, value_parser = parse_duration)]
    retention: Duration,
}

impl SnapshotArgs {
    pub(super) fn log_level_override(&self) -> Option<&str> {
        self.log_level_override.as_deref()
    }

    pub(crate) fn dispatch(self) -> Result<()> {
        let client_root = crate::cli::utils::get_client_root()?;
        let volume = resolve_volume(&client_root, &self.volume_name)?;
        let runtime = runtime()?;
        match self.command {
            SnapshotCommand::Create(args) => create_snapshot(&volume, args.ttl, &runtime),
            SnapshotCommand::List => list_snapshots(&volume, &runtime),
            SnapshotCommand::Inspect(args) => inspect_snapshot(&volume, args.snapshot_id, &runtime),
            SnapshotCommand::Delete(args) => delete_snapshot(&volume, args.snapshot_id),
            SnapshotCommand::Policy(args) => match args.command {
                PolicyCommand::Set(args) => set_policy(&volume, args, &runtime),
                PolicyCommand::Show => show_policy(&volume, &runtime),
                PolicyCommand::Cancel => cancel_policy(&volume, &runtime),
            },
        }
    }
}

pub(super) struct ResolvedVolume {
    meta_dir: PathBuf,
    pub(super) format_info: FormatInfo,
    pub(super) engine: Arc<dyn RemoteSnapshotBackend>,
    pub(super) context: SnapshotVolumeContext,
}

pub(super) fn resolve_volume(client_root: &Path, volume_name: &str) -> Result<ResolvedVolume> {
    let meta_dir = crate::cli::utils::default_meta_dir_in_client_root(client_root, volume_name)
        .map_err(|error| {
            anyhow!("{error}; usage: studiofs snapshot <VOLUME_NAME> [OPTIONS] <COMMAND>")
        })?;
    let path = meta_dir.join(format!("{volume_name}.db"));
    if !path.is_file() {
        return Err(anyhow!(
            "no local metadata found for snapshot volume '{volume_name}'; initialize or discover this volume first; usage: studiofs snapshot <VOLUME_NAME> [OPTIONS] <COMMAND>"
        ));
    }
    let (mut info, preserve_mounted_endpoint) = local_snapshot_identity(&path, volume_name)?;
    let (volume_id, shared) = studiofs_meta::read_remote_snapshot_format_info(&info)
        .map_err(|error| snapshot_context_error(&path, error))?;
    // Without a published shared format the local S3 settings are the newest ones.
    if let Some(shared) = shared {
        if shared.uuid != info.uuid || shared.name != info.name {
            return Err(snapshot_context_error(
                &path,
                "shared volume identity does not match local metadata",
            ));
        }
        apply_shared_s3_settings(&mut info, shared, preserve_mounted_endpoint);
    }
    let hint = SnapshotVolumeIdentityHint::new(volume_id, info.name.clone(), info.uuid.clone())
        .map_err(|error| {
            snapshot_context_error(&path, format!("local volume identity is invalid: {error}"))
        })?;
    let engine = studiofs_meta::open_remote_snapshot_backend(&info)
        .map_err(|error| snapshot_context_error(&path, error))?;
    let context = engine
        .validate_snapshot_volume_context(&hint)
        .map_err(|error| {
            snapshot_context_error(
                &path,
                format!("shared volume identity validation failed: {error}"),
            )
        })?;
    Ok(ResolvedVolume {
        meta_dir,
        format_info: info,
        engine,
        context,
    })
}

fn apply_shared_s3_settings(info: &mut FormatInfo, shared: FormatInfo, preserve_endpoint: bool) {
    if !preserve_endpoint {
        info.endpoint = shared.endpoint;
    }
    info.bucket = shared.bucket;
    info.access_key = shared.access_key;
    info.secret_key = shared.secret_key;
    info.region = shared.region;
}

pub(super) fn diagnostics_unavailable() -> anyhow::Error {
    anyhow!(
        "mounted volume metadata service is unavailable; restart the live mount with current diagnostics support or unmount it and retry"
    )
}

/// Returns the local identity and whether the endpoint came from a running mount.
pub(super) fn local_snapshot_identity(
    path: &Path,
    volume_name: &str,
) -> Result<(FormatInfo, bool)> {
    let mounted = mounted_format_info(volume_name)?;
    let preserve_mounted_endpoint = mounted.is_some();
    let info = match mounted {
        Some(info) => info,
        None => RedbMetaEngine::read_format_info_readonly(path).map_err(|error| {
            if matches!(error, studiofs_meta::MetaError::RedbDatabaseBusy) {
                return diagnostics_unavailable();
            }
            snapshot_context_error(
                path,
                format!("local metadata is corrupt or unsupported: {error}"),
            )
        })?,
    };
    if super::utils::validate_local_volume(volume_name, &info).is_err() {
        return Err(snapshot_context_error(
            path,
            "local volume identity does not match the requested volume name or has an invalid ID",
        ));
    }
    Ok((info, preserve_mounted_endpoint))
}

pub(super) fn mounted_format_info(volume_name: &str) -> Result<Option<FormatInfo>> {
    let Some(discovery) = super::utils::live_mount_discovery(volume_name)? else {
        return Ok(None);
    };
    let expected_uuid = discovery.volume_uuid.clone();
    let info = crate::runtime_bridge::block_on(async move {
        crate::diagnostics::LocalDiagnosticsClient::new(discovery)
            .snapshot_format_info()
            .await
    })
    .map_err(|_| diagnostics_unavailable())?;
    if info.name != volume_name || info.uuid != expected_uuid {
        return Err(anyhow!(
            "mounted volume metadata identity does not match the active mount"
        ));
    }
    Ok(Some(info))
}

fn runtime() -> Result<Runtime> {
    Runtime::new().context("create snapshot command runtime")
}

fn create_snapshot(
    volume: &ResolvedVolume,
    ttl: Option<Duration>,
    runtime: &Runtime,
) -> Result<()> {
    let retention = SnapshotRetention::manual(ttl).map_err(|error| anyhow!(error.to_string()))?;
    let entry = volume
        .engine
        .create_snapshot_v2(SnapshotOrigin::Manual, retention)
        .map_err(|error| anyhow!("could not register the manual snapshot: {error}"))?;
    println!("Creating manual snapshot {}...", entry.snapshot_id);
    let worker = build_worker(volume)?;
    let cancel = CancellationToken::new();
    let signal_cancel = cancel.clone();
    let cancellation_requested = cancel.clone();
    let snapshot_id = entry.snapshot_id;
    let ready = runtime.block_on(async {
        let signal_task = tokio::spawn(async move {
            if tokio::signal::ctrl_c().await.is_ok() {
                signal_cancel.cancel();
            }
        });
        let result = worker.claim_or_follow(snapshot_id.clone(), cancel).await;
        signal_task.abort();
        let _ = signal_task.await;
        result
    });
    match ready {
        Ok(entry) => {
            println!("Snapshot {} is Ready.", entry.snapshot_id);
            print_catalog(&entry);
            Ok(())
        }
        Err(error) => {
            if cancellation_requested.is_cancelled() {
                return Err(anyhow!(
                    "snapshot creation interrupted. Registration '{}' remains active; track it with 'studiofs snapshot {:?} inspect {}'",
                    snapshot_id,
                    volume.context.volume_name,
                    snapshot_id
                ));
            }
            let failure = snapshot_jobs(volume)
                .ok()
                .and_then(|jobs| runtime.block_on(jobs.load_catalog(&snapshot_id)).ok())
                .and_then(|entry| entry.failure);
            Err(anyhow!(
                "snapshot {} did not become Ready: {}",
                snapshot_id,
                failure.unwrap_or_else(|| error.to_string())
            ))
        }
    }
}

fn list_snapshots(volume: &ResolvedVolume, runtime: &Runtime) -> Result<()> {
    let jobs = snapshot_jobs(volume)?;
    let entries = runtime.block_on(jobs.list_catalog());
    let entries = entries.map_err(|error| anyhow!("could not list snapshots: {error}"))?;
    if entries.is_empty() {
        println!("No snapshots for {}.", volume.context.volume_name);
    } else {
        for entry in entries {
            print_catalog(&entry);
        }
    }
    Ok(())
}

fn inspect_snapshot(
    volume: &ResolvedVolume,
    snapshot_id: SnapshotId,
    runtime: &Runtime,
) -> Result<()> {
    let entry = load_catalog(volume, &snapshot_id, runtime)?;
    print_catalog(&entry);
    Ok(())
}

fn delete_snapshot(volume: &ResolvedVolume, snapshot_id: SnapshotId) -> Result<()> {
    let entry = volume
        .engine
        .delete_snapshot_v2(&snapshot_id)
        .map_err(|error| anyhow!("could not request snapshot deletion: {error}"))?;
    println!(
        "Snapshot {} is {}.",
        entry.snapshot_id,
        lifecycle_name(entry.lifecycle)
    );
    println!("Existing mounts may continue until their leases drain.");
    Ok(())
}

/// A mounted evaluator needs a shared policy store.
fn ensure_daily_policy_runs(backend: MetadataBackend) -> Result<()> {
    if backend == MetadataBackend::RedbLocal {
        return Err(anyhow!(
            "daily snapshot policies require shared metadata, so the policy was not changed"
        ));
    }
    Ok(())
}

fn set_policy(volume: &ResolvedVolume, args: PolicySetArgs, runtime: &Runtime) -> Result<()> {
    ensure_daily_policy_runs(volume.format_info.metadata.backend)?;
    let timezone = args
        .timezone
        .unwrap_or_else(|| SnapshotDailyPolicy::DEFAULT_TIMEZONE.to_string());
    let policy = SnapshotDailyPolicy::new(args.daily_at, timezone, args.retention)
        .map_err(|error| anyhow!("invalid snapshot policy: {error}"))?;
    let store: Arc<dyn SnapshotPolicyStore> = volume.engine.clone();
    let current = runtime
        .block_on(store.load_policy())
        .map_err(|error| anyhow!("could not load snapshot policy: {error}"))?;
    let expected_generation = current.as_ref().map(|record| record.generation);
    let record = runtime
        .block_on(store.set_policy(&policy, expected_generation))
        .map_err(|error| anyhow!("could not save snapshot policy: {error}"))?;
    println!(
        "Daily snapshots enabled at {} {} with {} retention (generation {}).",
        record.policy.daily_at(),
        record.policy.timezone(),
        format_retention(record.policy.retention()),
        record.generation
    );
    Ok(())
}

fn show_policy(volume: &ResolvedVolume, runtime: &Runtime) -> Result<()> {
    let store: Arc<dyn SnapshotPolicyStore> = volume.engine.clone();
    match runtime
        .block_on(store.load_policy())
        .map_err(|error| anyhow!("could not load snapshot policy: {error}"))?
    {
        Some(record) => {
            if !runtime
                .block_on(store.policy_is_confirmed(record.generation))
                .map_err(|error| anyhow!("could not check policy activation: {error}"))?
            {
                println!(
                    "Warning: this schedule is inactive. Run `policy set` on a supporting client to confirm it, or `policy cancel` to remove it."
                );
            }
            println!(
                "Daily snapshots: {} {}\nRetention: {}\nGeneration: {}",
                record.policy.daily_at(),
                record.policy.timezone(),
                format_retention(record.policy.retention()),
                record.generation
            );
        }
        None => println!("Daily snapshots: disabled"),
    }
    Ok(())
}

fn cancel_policy(volume: &ResolvedVolume, runtime: &Runtime) -> Result<()> {
    let store: Arc<dyn SnapshotPolicyStore> = volume.engine.clone();
    let Some(record) = runtime
        .block_on(store.load_policy())
        .map_err(|error| anyhow!("could not load snapshot policy: {error}"))?
    else {
        println!("Daily snapshots are already disabled.");
        return Ok(());
    };
    runtime
        .block_on(store.cancel_policy(record.generation))
        .map_err(|error| anyhow!("could not cancel snapshot policy: {error}"))?;
    println!("Daily snapshot policy canceled. Existing snapshots are unaffected.");
    Ok(())
}

fn build_worker(volume: &ResolvedVolume) -> Result<Arc<SnapshotWorker>> {
    let jobs = snapshot_jobs(volume)?;
    let sources = volume.engine.clone();
    let data_store = Arc::new(
        DataStore::new(&DataStoreConfig::from(&volume.format_info))
            .map_err(|error| anyhow!("snapshot object storage is unavailable: {error}"))?,
    );
    let artifacts = Arc::new(
        DataStoreSnapshotArtifactStore::new(data_store.clone(), volume.context.clone()).map_err(
            |error| anyhow!("snapshot artifact storage configuration is invalid: {error}"),
        )?,
    );
    let payloads = Arc::new(
        DataStoreSnapshotPayloadReader::new(data_store, volume.context.clone()).map_err(
            |error| anyhow!("snapshot payload storage configuration is invalid: {error}"),
        )?,
    );
    let worker_id =
        studiofs_meta::snapshot_ports::SnapshotWorkerId::new(format!("cli-{}", std::process::id()))
            .map_err(|error| anyhow!("snapshot worker identity is invalid: {error}"))?;
    let materializer_root = volume
        .meta_dir
        .join("cache")
        .join("snapshot-v2")
        .join("materializer");
    SnapshotWorker::new(
        volume.context.clone(),
        worker_id,
        jobs,
        sources,
        payloads,
        artifacts,
        Arc::new(SystemSnapshotClock),
        SnapshotWorkerConfig::new(materializer_root),
    )
    .map(Arc::new)
    .map_err(|error| anyhow!("snapshot worker configuration is invalid: {error}"))
}

fn snapshot_jobs(
    volume: &ResolvedVolume,
) -> Result<Arc<dyn studiofs_meta::snapshot_ports::SnapshotJobStore>> {
    Ok(volume.engine.clone())
}

fn load_catalog(
    volume: &ResolvedVolume,
    snapshot_id: &SnapshotId,
    runtime: &Runtime,
) -> Result<SnapshotCatalogEntry> {
    let entry = runtime
        .block_on(snapshot_jobs(volume)?.load_catalog(snapshot_id))
        .map_err(|error| anyhow!("could not load snapshot: {error}"))?;
    if entry.volume != volume.context {
        return Err(anyhow!("snapshot belongs to a different volume"));
    }
    Ok(entry)
}

fn print_catalog(entry: &SnapshotCatalogEntry) {
    let checksum = entry
        .artifact
        .as_ref()
        .map(|artifact| artifact.sha256.to_hex())
        .unwrap_or_else(|| "-".to_string());
    println!(
        "{} origin={} captured_at={} cut_version={} state={} creation={} ready_at={} expires_at={} checksum={} last_error={}",
        entry.snapshot_id,
        origin_name(entry.origin),
        studiofs_meta::snapshot::format_timestamp(entry.cut.captured_at()),
        entry.cut.cut_version(),
        lifecycle_name(entry.lifecycle),
        entry.creation_state.as_str(),
        entry.ready_at.map_or_else(
            || "-".to_string(),
            studiofs_meta::snapshot::format_timestamp
        ),
        entry.expires_at.map_or_else(
            || "-".to_string(),
            studiofs_meta::snapshot::format_timestamp
        ),
        checksum,
        format_catalog_error(entry.failure.as_deref())
    );
}

fn format_catalog_error(error: Option<&str>) -> String {
    let Some(error) = error else {
        return "-".to_string();
    };
    if error.chars().all(|character| {
        !character.is_whitespace()
            && !character.is_control()
            && character != '"'
            && character != '\\'
    }) {
        error.to_string()
    } else {
        format!("{error:?}")
    }
}

fn origin_name(origin: SnapshotOrigin) -> &'static str {
    match origin {
        SnapshotOrigin::Manual => "manual",
        SnapshotOrigin::Automatic => "automatic",
    }
}

fn lifecycle_name(lifecycle: SnapshotLifecycle) -> &'static str {
    match lifecycle {
        SnapshotLifecycle::Creating => "Creating",
        SnapshotLifecycle::Ready => "Ready",
        SnapshotLifecycle::Failed => "Failed",
        SnapshotLifecycle::Deleting => "Deleting",
        SnapshotLifecycle::Deleted => "Deleted",
    }
}

fn format_duration(duration: Duration) -> String {
    let seconds = duration.as_secs();
    if seconds == 0 {
        return "0s".to_string();
    }
    if seconds.is_multiple_of(7 * 24 * 60 * 60) {
        format!("{}w", seconds / (7 * 24 * 60 * 60))
    } else if seconds.is_multiple_of(24 * 60 * 60) {
        format!("{}d", seconds / (24 * 60 * 60))
    } else if seconds.is_multiple_of(60 * 60) {
        format!("{}h", seconds / (60 * 60))
    } else if seconds.is_multiple_of(60) {
        format!("{}m", seconds / 60)
    } else {
        format!("{seconds}s")
    }
}

fn format_retention(retention: SnapshotRetention) -> String {
    retention
        .ttl()
        .map(format_duration)
        .unwrap_or_else(|| "infinite".to_string())
}

fn parse_daily_at(value: &str) -> Result<Time, String> {
    if value.len() != 5
        || value.as_bytes()[2] != b':'
        || !value
            .bytes()
            .enumerate()
            .all(|(index, byte)| index == 2 || byte.is_ascii_digit())
    {
        return Err("expected a local time in HH:MM format".to_string());
    }
    Time::strptime("%H:%M", value).map_err(|_| "expected a local time in HH:MM format".to_string())
}

fn parse_timezone(value: &str) -> Result<String, String> {
    SnapshotDailyPolicy::new(Time::MIN, value, Duration::from_secs(1))
        .map(|_| value.to_string())
        .map_err(|_| "expected a valid IANA timezone name".to_string())
}

fn parse_duration(value: &str) -> Result<Duration, String> {
    let split_at = value
        .find(|character: char| !character.is_ascii_digit())
        .ok_or_else(|| "expected a duration such as 30m, 7d, or 1w".to_string())?;
    let (number, suffix) = value.split_at(split_at);
    if number.is_empty() {
        return Err("expected a duration such as 30m, 7d, or 1w".to_string());
    }
    let amount = number
        .parse::<u64>()
        .map_err(|_| "duration value is out of range".to_string())?;
    let multiplier = match suffix {
        "s" => 1,
        "m" => 60,
        "h" => 60 * 60,
        "d" => 24 * 60 * 60,
        "w" => 7 * 24 * 60 * 60,
        _ => return Err("duration suffix must be s, m, h, d, or w".to_string()),
    };
    let seconds = amount
        .checked_mul(multiplier)
        .ok_or_else(|| "duration value is out of range".to_string())?;
    if seconds == 0 {
        return Err("duration must be greater than zero".to_string());
    }
    Ok(Duration::from_secs(seconds))
}

fn snapshot_context_error(path: &Path, error: impl std::fmt::Display) -> anyhow::Error {
    anyhow!(
        "snapshot volume context at '{}' is unavailable: {error}; initialize or rediscover the named volume; usage: studiofs snapshot <VOLUME_NAME> [OPTIONS] <COMMAND>",
        path.display()
    )
}

#[cfg(test)]
mod tests {
    use super::super::parse_for_test;
    use super::{
        SnapshotCommand, apply_shared_s3_settings, ensure_daily_policy_runs, format_catalog_error,
        format_duration, resolve_volume,
    };
    use std::fs;
    use std::time::Duration;
    use studiofs_meta::{
        CURRENT_FORMAT_VERSION, EncryptionConfig, FormatInfo, MetadataBackend, MetadataConfig,
        PostgresConfig,
    };

    fn snapshot_format(endpoint: &str, bucket: &str) -> FormatInfo {
        FormatInfo {
            format_version: CURRENT_FORMAT_VERSION,
            name: "volume".into(),
            uuid: "uuid".into(),
            endpoint: endpoint.into(),
            bucket: bucket.into(),
            access_key: "access".into(),
            secret_key: "secret".into(),
            region: "region".into(),
            data_prefix: "volume/objects/".into(),
            metadata: MetadataConfig {
                redis: None,
                backend: MetadataBackend::Postgres,
                remote: None,
                postgres: Some(PostgresConfig {
                    url: "postgres://localhost/db".into(),
                    volume_id: 1,
                }),
            },
            encryption: EncryptionConfig::new([0; 32]),
            block_size: 4096,
        }
    }

    #[test]
    fn snapshot_refresh_preserves_mounted_endpoint_but_uses_shared_other_s3_fields() {
        let mut mounted = snapshot_format("http://local-endpoint", "old-bucket");
        let mut shared = snapshot_format("https://shared", "new-bucket");
        shared.access_key = "new-access".into();
        shared.secret_key = "new-secret".into();
        shared.region = "eu-central-1".into();
        apply_shared_s3_settings(&mut mounted, shared, true);
        assert_eq!(mounted.endpoint, "http://local-endpoint");
        assert_eq!(mounted.bucket, "new-bucket");
        assert_eq!(mounted.access_key, "new-access");
        assert_eq!(mounted.secret_key, "new-secret");
        assert_eq!(mounted.region, "eu-central-1");

        let mut unmounted = snapshot_format("http://stale-local", "old-bucket");
        apply_shared_s3_settings(
            &mut unmounted,
            snapshot_format("https://shared", "new-bucket"),
            false,
        );
        assert_eq!(unmounted.endpoint, "https://shared");
    }

    #[test]
    fn invalid_volume_names_fail_before_reading_metadata() {
        let root = studiofs_test_support::workspace_target_tempdir("snapshot-named-volume-");
        for volume_name in ["", "..", "junk:", "junk.", "../outside", "slash/name"] {
            let error = resolve_volume(root.path(), volume_name)
                .err()
                .expect("reject invalid name");
            assert!(error.to_string().contains("invalid volume name"));
            assert!(
                error
                    .to_string()
                    .contains("studiofs snapshot <VOLUME_NAME> [OPTIONS] <COMMAND>")
            );
        }
        assert!(!root.path().join("meta").exists());
    }

    #[test]
    fn unknown_named_volume_does_not_read_other_volumes() {
        let root = studiofs_test_support::workspace_target_tempdir("snapshot-named-volume-");
        for volume_name in ["alpha", "beta"] {
            let dir = root.path().join("meta").join(volume_name);
            fs::create_dir_all(&dir).expect("create unrelated volume directory");
            fs::write(
                dir.join(format!("{volume_name}.db")),
                b"corrupt unrelated metadata",
            )
            .unwrap();
        }
        let error = resolve_volume(root.path(), "unknown")
            .err()
            .expect("missing named volume");
        assert!(
            error
                .to_string()
                .contains("no local metadata found for snapshot volume 'unknown'")
        );
        assert!(!error.to_string().contains("corrupt"));
        assert!(
            error
                .to_string()
                .contains("initialize or discover this volume")
        );
        assert!(
            error
                .to_string()
                .contains("studiofs snapshot <VOLUME_NAME> [OPTIONS] <COMMAND>")
        );
    }

    #[test]
    fn snapshot_context_guidance_is_backend_neutral() {
        let error =
            super::snapshot_context_error(std::path::Path::new("volume.db"), "invalid identity");
        assert!(
            error
                .to_string()
                .contains("initialize or rediscover the named volume")
        );
    }

    #[test]
    fn snapshot_runtime_is_distinct_from_read_only_live_cache() {
        let root = std::path::Path::new("custom-cache");
        let runtime = root.join("snapshot-v2/mount-runtime");
        assert!(crate::cli::utils::is_snapshot_runtime(
            &runtime.join("smount-123-owner")
        ));
        assert!(!crate::cli::utils::is_snapshot_runtime(
            &runtime.join("volume-uuid")
        ));
        assert!(!crate::cli::utils::is_snapshot_runtime(
            &root.join("smount-123-owner")
        ));
    }

    #[test]
    fn snapshot_busy_database_without_discovery_reports_diagnostics() {
        let root = studiofs_test_support::workspace_target_tempdir("snapshot-busy-");
        let db = root.path().join("meta/busy-volume/busy-volume.db");
        fs::create_dir_all(db.parent().unwrap()).unwrap();
        let _owner = studiofs_meta::RedbMetaEngine::open(&db).unwrap();
        let Err(error) = resolve_volume(root.path(), "busy-volume") else {
            panic!("a busy volume requires authenticated discovery");
        };
        let message = error.to_string();
        assert!(message.contains("diagnostics") && message.contains("retry"));
        assert!(!message.contains("redb") && !message.contains("corrupt"));
    }

    #[test]
    fn corrupt_database_for_valid_volume_remains_an_error() {
        let root = studiofs_test_support::workspace_target_tempdir("snapshot-candidate-");
        let db_path = root.path().join("meta").join("valid").join("valid.db");
        fs::create_dir_all(db_path.parent().unwrap()).expect("create volume metadata directory");
        fs::write(&db_path, b"not a redb database").expect("write corrupt database");

        let error = match resolve_volume(root.path(), "valid") {
            Err(error) => error,
            Ok(_) => panic!("corrupt metadata for a valid candidate must fail closed"),
        };
        assert!(
            error.to_string().contains("corrupt or unsupported"),
            "unexpected error: {error:#}"
        );
    }

    #[test]
    fn snapshot_parser_accepts_the_canonical_forms() {
        for args in [
            &["snapshot", "production", "create"][..],
            &["snapshot", "production", "create", "--ttl", "7d"],
            &["snapshot", "production", "list"],
            &[
                "snapshot",
                "production",
                "inspect",
                "production.2026-08-11T20-58-31.482Z",
            ],
            &[
                "snapshot",
                "production",
                "delete",
                "production.2026-08-11T20-58-31.482Z",
            ],
            &[
                "snapshot",
                "production",
                "policy",
                "set",
                "--daily-at",
                "02:30",
                "--retention",
                "7d",
            ],
            &["snapshot", "production", "policy", "show"],
            &["snapshot", "production", "policy", "cancel"],
            &[
                "smount",
                "production",
                "production.2026-08-11T20-58-31.482Z",
                "Z:",
            ],
        ] {
            parse_for_test(args).unwrap_or_else(|error| panic!("{args:?}: {error}"));
        }
    }

    #[test]
    fn snapshot_parser_accepts_reserved_and_unicode_volume_names() {
        for volume_name in [
            "create",
            "list",
            "inspect",
            "delete",
            "policy",
            "help",
            "команда обсяг",
        ] {
            let super::super::Commands::Snapshot(parsed) =
                parse_for_test(&["snapshot", volume_name, "list"])
                    .expect("parse named snapshot command")
                    .command
            else {
                panic!("expected snapshot command");
            };
            assert_eq!(parsed.volume_name, volume_name);
            assert!(matches!(parsed.command, SnapshotCommand::List));
        }
    }

    #[test]
    fn snapshot_help_shows_the_required_volume_and_policy_commands() {
        let help = parse_for_test(&["snapshot", "--help"])
            .err()
            .expect("snapshot help should exit during parsing");
        assert_eq!(help.kind(), clap::error::ErrorKind::DisplayHelp);
        assert!(
            help.to_string()
                .contains("studiofs snapshot <VOLUME_NAME> [OPTIONS] <COMMAND>")
        );
        assert!(help.to_string().contains("policy"));
        assert!(!help.to_string().contains("PostgreSQL"));

        let nested_help = parse_for_test(&["snapshot", "volume", "policy", "--help"])
            .err()
            .expect("policy help should exit during parsing");
        assert_eq!(nested_help.kind(), clap::error::ErrorKind::DisplayHelp);
        assert!(nested_help.to_string().contains("set"));
        assert!(nested_help.to_string().contains("show"));

        for args in [&["snapshot", "-h"][..], &["snapshot", "--help", "list"]] {
            let help = parse_for_test(args).err().expect("help should exit");
            assert_eq!(help.kind(), clap::error::ErrorKind::DisplayHelp, "{args:?}");
        }
    }

    #[test]
    fn snapshot_parser_rejects_flags_in_the_volume_position() {
        for args in [
            &["snapshot", "--unknown-flag", "list"][..],
            &["snapshot", "--ttl", "7d", "create"],
        ] {
            let error = parse_for_test(args).err().expect("flag is not a volume");
            assert_eq!(
                error.kind(),
                clap::error::ErrorKind::UnknownArgument,
                "{args:?}"
            );
        }
        assert!(parse_for_test(&["snapshot"]).is_err());
    }

    #[test]
    fn old_snapshot_syntax_explains_that_the_volume_comes_first() {
        for (args, command) in [
            (&["snapshot", "list"][..], "list"),
            (&["snapshot", "inspect", "abc"], "inspect"),
            (&["snapshot", "policy", "show"], "policy"),
        ] {
            let error = parse_for_test(args).err().expect("old syntax is rejected");
            assert!(
                error.to_string().contains(&format!(
                    "the volume name comes first: studiofs snapshot <VOLUME_NAME> {command}"
                )),
                "{args:?}: {error}"
            );
        }
        let error = parse_for_test(&["snapshot", "production", "inspect"])
            .err()
            .expect("missing snapshot id");
        assert!(!error.to_string().contains("the volume name comes first"));
    }

    #[test]
    fn snapshot_parser_rejects_forbidden_or_noncanonical_forms() {
        for args in [
            &["snapshot", "create"][..],
            &["snapshot", "create", "--ttl", "7d"],
            &["snapshot", "list"],
            &["snapshot", "inspect", "production.2026-08-11T20-58-31.482Z"],
            &["snapshot", "delete", "production.2026-08-11T20-58-31.482Z"],
            &["snapshot", "policy", "show"],
            &["snapshot", "policy", "cancel"],
            &[
                "snapshot",
                "policy",
                "set",
                "--daily-at",
                "02:30",
                "--retention",
                "7d",
            ],
            &["snapshot", "create", "production"][..],
            &["snapshot", "production", "create", "--root-inode", "1"],
            &[
                "snapshot",
                "production",
                "policy",
                "set",
                "--at",
                "02:30",
                "--retention",
                "7d",
            ],
            &[
                "snapshot",
                "production",
                "policy",
                "set",
                "--daily-at",
                "02:30",
                "--ttl",
                "7d",
            ],
            &["snapshot", "production", "policy", "restart"],
            &["smount", "production", "snapshot-id", "Z:", "--read-only"],
            &["smount", "production", "snapshot-id", "Z:", "--writable"],
        ] {
            assert!(
                parse_for_test(args).is_err(),
                "accepted forbidden form: {args:?}"
            );
        }
    }

    #[test]
    fn snapshot_parser_rejects_invalid_time_syntax_timezones_and_durations() {
        assert!(
            parse_for_test(&[
                "snapshot",
                "production",
                "policy",
                "set",
                "--daily-at",
                "2:30",
                "--retention",
                "7d"
            ])
            .is_err()
        );
        assert!(
            parse_for_test(&[
                "snapshot",
                "production",
                "policy",
                "set",
                "--daily-at",
                "02:30",
                "--retention",
                "0d"
            ])
            .is_err()
        );
        assert!(
            parse_for_test(&[
                "snapshot",
                "production",
                "policy",
                "set",
                "--daily-at",
                "02:30",
                "--timezone",
                "Not/AZone",
                "--retention",
                "7d"
            ])
            .is_err()
        );
        for value in ["d", "-5d"] {
            assert!(
                parse_for_test(&["snapshot", "production", "create", "--ttl", value,]).is_err(),
                "accepted malformed duration: {value}"
            );
        }
    }

    #[test]
    fn daily_policy_is_refused_only_where_no_client_evaluates_it() {
        ensure_daily_policy_runs(MetadataBackend::RedisCompatible)
            .expect("Valkey evaluates policies");
        assert!(ensure_daily_policy_runs(MetadataBackend::RedbLocal).is_err());
        ensure_daily_policy_runs(MetadataBackend::Postgres).expect("PostgreSQL evaluates policies");
    }

    #[test]
    fn format_duration_zero_is_seconds() {
        assert_eq!(format_duration(Duration::ZERO), "0s");
    }

    #[test]
    fn format_duration_uses_the_largest_exact_unit() {
        assert_eq!(
            format_duration(Duration::from_secs(14 * 24 * 60 * 60)),
            "2w"
        );
        assert_eq!(format_duration(Duration::from_secs(25 * 60 * 60)), "25h");
        assert_eq!(format_duration(Duration::from_secs(90 * 60)), "90m");
        assert_eq!(format_duration(Duration::from_secs(45)), "45s");
    }

    #[test]
    fn format_catalog_error_quotes_unescaped_text() {
        assert_eq!(format_catalog_error(None), "-");
        assert_eq!(format_catalog_error(Some("timeout")), "timeout");
        assert_eq!(
            format_catalog_error(Some("connection reset by peer")),
            "\"connection reset by peer\""
        );
        assert_eq!(
            format_catalog_error(Some("quoted \"error\"")),
            "\"quoted \\\"error\\\"\""
        );
    }
}
