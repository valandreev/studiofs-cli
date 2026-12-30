//! Explicit, retryable schema migration and format upgrade for a stopped local
//! volume cache.

use super::compatibility;
use anyhow::{Context, bail};
use clap::{Args, ValueEnum};
use std::collections::BTreeSet;
use std::time::Duration;
use studiofs_meta::RedbMetaEngine;
use studiofs_meta::compat::{ClientCapabilities, Operation, VolumeRequirements};
use studiofs_meta::schema::{FormatInfo, MetadataBackend};
use studiofs_meta::shared_metadata::admin::SchemaAction;
use studiofs_meta::volume_protocol::{
    CapabilityRole, CutoverBlocker, CutoverDryRunReport, CutoverPhase, CutoverRequest,
    OfflineClientPolicy,
};

const BACKUP_GUIDANCE: &str = "Before upgrading: stop every mount and janitor of every volume in this PostgreSQL database, back up the database (for example with pg_dump), and run `studiofs dump` with the version that last opened each volume. Schema migrations are database-wide and never move back.";
const REDIS_RECHECK: &str = "Cannot confirm Valkey metadata. Check the binding, layout and library with `studiofs mupdate <volume> --dry-run` before retrying.";

#[derive(ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum CliCutoverPhase {
    Expand,
    Migrate,
    Activate,
    Deactivate,
    Contract,
}

impl From<CliCutoverPhase> for CutoverPhase {
    fn from(value: CliCutoverPhase) -> Self {
        match value {
            CliCutoverPhase::Expand => Self::Expand,
            CliCutoverPhase::Migrate => Self::Migrate,
            CliCutoverPhase::Activate => Self::Activate,
            CliCutoverPhase::Deactivate => Self::Deactivate,
            CliCutoverPhase::Contract => Self::Contract,
        }
    }
}

#[derive(ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum CliCapabilityRole {
    Read,
    Write,
    Maintain,
}

impl From<CliCapabilityRole> for CapabilityRole {
    fn from(value: CliCapabilityRole) -> Self {
        match value {
            CliCapabilityRole::Read => Self::Read,
            CliCapabilityRole::Write => Self::Write,
            CliCapabilityRole::Maintain => Self::Maintain,
        }
    }
}

#[derive(Args, Debug)]
pub struct MupdateArgs {
    /// Locally discovered volume; stop all its mounts and janitors first (except for `--feature ... --dry-run`).
    pub name: String,
    /// Report the schema migrations, format upgrade, or feature cutover readiness without changing anything.
    #[arg(long)]
    pub dry_run: bool,
    /// Re-apply the 0.2.5 baseline schema to restore dropped objects; allowed only while no later schema migration is recorded.
    #[arg(long)]
    pub repair_schema: bool,
    /// Cache directory used by mount, when set with its --cache-dir option.
    #[arg(long)]
    pub cache_dir: Option<std::path::PathBuf>,
    /// Feature capability name for an explicit Expand-Migrate-Activate-Contract cutover.
    #[arg(long, requires = "phase", conflicts_with = "repair_schema")]
    pub feature: Option<String>,
    /// Cutover phase (`expand`, `migrate`, `activate`, `deactivate`, `contract`).
    #[arg(
        long,
        value_enum,
        requires = "feature",
        conflicts_with = "repair_schema"
    )]
    pub phase: Option<CliCutoverPhase>,
    /// Capability role(s) (`read`, `write`, `maintain`) when activating a feature.
    #[arg(long = "role", value_enum, requires = "feature")]
    pub roles: Vec<CliCapabilityRole>,
    /// Explicit write_requirement override for feature activation or deactivation.
    #[arg(long, requires = "feature")]
    pub write_requirement: Option<u16>,
    /// Explicitly accept fencing offline clients that may hold unknown unpublished local work.
    #[arg(long, requires = "feature")]
    pub accept_offline_clients: bool,
    /// Expected policy epoch for optimistic concurrency when applying a feature cutover.
    #[arg(long, requires = "feature")]
    pub expected_epoch: Option<u64>,
    /// Upgrade only the stopped local metadata database.
    #[cfg(feature = "test-successor")]
    #[arg(long, conflicts_with_all = ["repair_schema", "dry_run", "feature"])]
    pub local_only: bool,
}

impl MupdateArgs {
    pub fn dispatch(self) -> anyhow::Result<()> {
        let cutover = self.feature.clone().zip(self.phase);
        // A cutover dry run only reads, so it may inspect a mounted volume.
        if !(cutover.is_some() && self.dry_run)
            && super::utils::active_mount_record_for_volume(&self.name)?.is_some()
        {
            bail!("Unmount this volume before running mupdate.");
        }
        let path =
            super::utils::get_default_meta_dir(&self.name)?.join(format!("{}.db", self.name));
        if !path.try_exists()? {
            bail!(
                "Local volume metadata is missing; run mupdate where this volume already has a stopped cache."
            );
        }
        if let Some((feature, phase)) = cutover {
            return self.dispatch_feature_cutover(&path, feature, phase.into());
        }
        #[cfg(feature = "test-successor")]
        if self.local_only {
            let local = RedbMetaEngine::open_for_format_upgrade(&path).context(
                "Cannot own local metadata; stop every process using this volume and retry",
            )?;
            let format = local.format_info_for_upgrade()?;
            if format.name != self.name {
                bail!("Local volume name does not match its header; metadata was not changed.");
            }
            local.upgrade_local_revision()?;
            return Ok(());
        }
        let runtime = tokio::runtime::Runtime::new()?;
        if self.dry_run {
            // Read-only: the exclusive open below creates missing tables and commits.
            let local = compatibility::read_volume_facts(
                Some(&self.name),
                &path,
                self.cache_dir.as_deref(),
            )?;
            let binding = shared_binding(&local.format, &self.name)?;
            let report = runtime
                .block_on(async {
                    tokio::time::timeout(
                        Duration::from_secs(45),
                        dry_run_report(&local, binding, self.repair_schema),
                    )
                    .await
                })
                .context("Schema preflight timed out; nothing was changed")?
                .context("Schema preflight failed; nothing was changed")?;
            print!("{report}");
            if binding.redis.is_none() {
                println!("{BACKUP_GUIDANCE}");
            }
            return Ok(());
        }
        // A healthy Valkey volume needs only a shared lock. Keep the existing
        // exclusive PostgreSQL adoption path, including redb crash recovery.
        let stopped = match RedbMetaEngine::open_read_only(&path) {
            Ok(local)
                if local.format_info_for_upgrade()?.metadata.backend
                    == MetadataBackend::RedisCompatible =>
            {
                Some(local)
            }
            Ok(_) | Err(studiofs_meta::MetaError::RedbRepairRequired) => None,
            Err(error) => return Err(error.into()),
        };
        let local = match stopped {
            Some(local) => local,
            None => RedbMetaEngine::open_for_format_upgrade(&path).context(
                "Cannot own local metadata; stop every process using this volume and retry",
            )?,
        };
        let format = local.format_info_for_upgrade()?;
        let binding = shared_binding(&format, &self.name)?;
        if binding.redis.is_some() {
            let message = runtime.block_on(async {
                tokio::time::timeout(
                    Duration::from_secs(45),
                    update_redis(&format, binding, self.repair_schema),
                )
                .await
                .context(REDIS_RECHECK)?
            })?;
            println!("{message}");
            return Ok(());
        }
        let layout = studiofs_cache::runtime::LocalPayloadLayout::from_cache_root(
            compatibility::selected_cache_root(&path, self.cache_dir.as_deref(), &format.uuid)?,
        );
        let uuid = &format.uuid;
        let repair_schema = self.repair_schema;
        let shared = runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(45), async {
                let mut admin = binding.open_admin().await?;
                let result = async {
                    for step in admin.migrate_schema(repair_schema).await? {
                        println!("Applied schema migration {step}.");
                    }
                    if format.format_version == 5 {
                        admin.upgrade_shared_format5(binding.volume_id, uuid).await?;
                    }
                    Ok::<_, anyhow::Error>(admin.upgrade_shared_format6(binding.volume_id, uuid).await?)
                }
                .await;
                admin.abort().await;
                result
            }).await.context("Upgrade timed out; retry the same command to complete safely")?
        }).context("Shared upgrade did not complete locally. Committed schema migrations stay applied and a failed one is rolled back. Stop all volume mounts and janitors, verify database connectivity and schema privileges, then retry this command. Accepted local data is preserved.")?;
        finish_local_upgrade(&local, &format, &shared, &layout.redb_index_path)
            .context("Shared format is upgraded; local completion failed. Keep this cache and retry mupdate; do not reinitialize or clear it")?;
        println!(
            "Volume '{}' now uses format {}. Repeat mupdate on every other stopped cache before remounting.",
            self.name, shared.format_version
        );
        Ok(())
    }

    fn dispatch_feature_cutover(
        self,
        path: &std::path::Path,
        feature: String,
        phase: CutoverPhase,
    ) -> anyhow::Result<()> {
        // Exclude a mount from the fresh counter read through the remote
        // transition. A stopped mount record alone does not exclude a reopen.
        let stopped = RedbMetaEngine::open_read_only(path)
            .context("Cannot inspect the stopped local metadata. Nothing was changed")?;
        let (format, state) = stopped.upgrade_and_cutover_state()?;
        super::utils::validate_local_volume(&self.name, &format)?;
        let (format, local_state, unsafe_cache) = if matches!(
            phase,
            CutoverPhase::Activate | CutoverPhase::Contract
        ) {
            let root =
                compatibility::selected_cache_root(path, self.cache_dir.as_deref(), &format.uuid)?;
            let record = stopped.last_payload_root().ok().flatten();
            if !cache_matches(record.as_deref(), &root) {
                bail!(
                    "Cannot verify the last writable mount's payload cache. Pass the --cache-dir the last mount used, or mount once with this release and unmount cleanly."
                );
            }
            let facts = compatibility::read_cache_facts(&root, format, state, Default::default())?;
            let unsafe_cache = !cache_ready(&facts);
            (facts.format, facts.state, unsafe_cache)
        } else {
            (format, state, false)
        };
        let binding = shared_binding(&format, &self.name)?;
        let roles: BTreeSet<CapabilityRole> = self.roles.into_iter().map(Into::into).collect();
        let request = CutoverRequest {
            feature,
            phase,
            roles,
            write_requirement: self.write_requirement,
            offline_client_policy: if self.accept_offline_clients {
                OfflineClientPolicy::AcceptFence
            } else {
                OfflineClientPolicy::BlockUnknownWork
            },
        };
        let actor = ClientCapabilities::for_backend(format.metadata.backend);
        let runtime = tokio::runtime::Runtime::new()?;
        if self.dry_run {
            let mut report = runtime
                .block_on(async {
                    tokio::time::timeout(Duration::from_secs(45), async {
                        let mut admin = binding.open_admin().await?;
                        let result = admin
                            .inspect_feature_cutover(
                                binding.volume_id,
                                &format.uuid,
                                &request,
                                &actor,
                                &local_state,
                            )
                            .await;
                        admin.abort().await;
                        Ok::<_, anyhow::Error>(result?)
                    })
                    .await
                })
                .context("Feature cutover dry-run timed out; nothing was changed")?
                .context("Feature cutover dry-run failed; nothing was changed")?;
            if unsafe_cache {
                report.blockers.push(CutoverBlocker::UnsafeLocalCache);
            }
            print!("{}", format_cutover_report(&report, true));
            return Ok(());
        }
        if unsafe_cache {
            bail!("{}", CutoverBlocker::UnsafeLocalCache);
        }
        let expected_epoch = self.expected_epoch;
        let actor_id = cutover_actor_id(&request);
        let report = runtime
            .block_on(async {
                tokio::time::timeout(Duration::from_secs(45), async {
                    let mut admin = binding.open_admin().await?;
                    let result = admin
                        .execute_feature_cutover(
                            binding.volume_id,
                            &format.uuid,
                            expected_epoch,
                            &request,
                            &actor,
                            &actor_id,
                            &local_state,
                        )
                        .await;
                    admin.abort().await;
                    Ok::<_, anyhow::Error>(result?)
                })
                .await
            })
            .context("Feature cutover timed out")?
            .context(
                "Feature cutover outcome is unknown; run it with --dry-run to read the current epoch and state before retrying",
            )?;
        print!("{}", format_cutover_report(&report, false));
        Ok(())
    }
}

pub(super) fn cache_matches(record: Option<&str>, selected: &std::path::Path) -> bool {
    use super::mounted_runtime::normalize_path_for_compare;
    let Some(record) = record.and_then(|s| normalize_path_for_compare(std::path::Path::new(s)))
    else {
        return false;
    };
    selected
        .canonicalize()
        .ok()
        .and_then(|path| normalize_path_for_compare(&path))
        .as_ref()
        == Some(&record)
}

fn cache_ready(local: &compatibility::LocalFacts) -> bool {
    local.state.local_version.is_some() && local.cache == Some((0, 0)) && local.staging_clear
}

async fn update_redis(
    header: &FormatInfo,
    binding: SharedBinding<'_>,
    repair: bool,
) -> anyhow::Result<&'static str> {
    let mut admin = binding
        .open_admin()
        .await
        .map_err(|_| anyhow::anyhow!(REDIS_RECHECK))?;
    let result = async {
        let shared =
            compatibility::read_shared_facts(admin.as_mut(), binding.volume_id, header, repair)
                .await?;
        if redis_action(header, &shared, repair)? == SchemaAction::None {
            return Ok("Valkey volume already uses format 7. Nothing was changed.");
        }
        admin
            .migrate_schema(true)
            .await
            .map_err(|_| anyhow::anyhow!(REDIS_RECHECK))?;
        let after =
            compatibility::read_shared_facts(admin.as_mut(), binding.volume_id, header, false)
                .await?;
        redis_action(header, &after, false)?;
        Ok("Valkey registry recovery verified. Volume format remains 7.")
    }
    .await;
    admin.abort().await;
    result
}

fn redis_action(
    local: &FormatInfo,
    shared: &compatibility::SharedFacts,
    repair: bool,
) -> anyhow::Result<SchemaAction> {
    if local.format_version != 7 || shared.shared_format != Some(7) {
        bail!("Valkey requires local and shared format 7. No format transition is supported.");
    }
    if shared.action == SchemaAction::Explicit && !repair {
        bail!(
            "Valkey registry missing. Verify the backup and run `studiofs mupdate <volume> --repair-schema --dry-run` before explicit recovery."
        );
    }
    let compatibility::SharedPolicy::Read { policy, .. } = &shared.policy else {
        bail!(REDIS_RECHECK);
    };
    if let Some(detail) = policy.write_requirement_refusal_detail() {
        bail!("{detail}: upgrade StudioFS to a release that supports this volume before retrying.");
    }
    let backend = MetadataBackend::RedisCompatible;
    policy
        .check_operations_with_client(
            &ClientCapabilities::for_backend(backend),
            VolumeRequirements::baseline_for(backend),
            Some(policy.requirements.checkpoint),
            &Default::default(),
            &[
                Operation::Bootstrap,
                Operation::Replay,
                Operation::Publication,
            ],
        )
        .map_err(|_| anyhow::anyhow!(REDIS_RECHECK))?;
    match shared.action {
        SchemaAction::None | SchemaAction::Explicit => Ok(shared.action),
        _ => bail!(REDIS_RECHECK),
    }
}

/// Audit actor stored in `volume_protocol_history`: the cutover command without secrets.
fn cutover_actor_id(request: &CutoverRequest) -> String {
    let mut actor = format!(
        "studiofs mupdate --feature {} --phase {}",
        request.feature,
        request.phase.as_str()
    );
    for role in &request.roles {
        actor.push_str(match role {
            CapabilityRole::Read => " --role read",
            CapabilityRole::Write => " --role write",
            CapabilityRole::Maintain => " --role maintain",
        });
    }
    if let Some(write_requirement) = request.write_requirement {
        actor.push_str(&format!(" --write-requirement {write_requirement}"));
    }
    if request.offline_client_policy == OfflineClientPolicy::AcceptFence {
        actor.push_str(" --accept-offline-clients");
    }
    actor
}

fn format_cutover_report(report: &CutoverDryRunReport, dry_run: bool) -> String {
    let mut out = String::new();
    if dry_run {
        out.push_str("Dry run: nothing was changed.\n");
    } else {
        out.push_str("Feature cutover applied.\n");
    }
    out.push_str(&format!(
        "Feature: {} (phase: {})\nEpoch: {} -> {}\nRollback boundary: {}\n",
        report.feature,
        report.phase.as_str(),
        report.current_epoch,
        report.next_epoch,
        report.rollback_boundary
    ));
    out.push_str(&format!(
        "Sessions: {} eligible active, {} blocking active, {} expired unsupported, {} stale-epoch active\n",
        report.sessions.eligible_active.len(),
        report.sessions.blocking_active.len(),
        report.sessions.expired_unsupported.len(),
        report.sessions.stale_epoch_active.len()
    ));
    if report.blockers.is_empty() {
        out.push_str("Blockers: none\n");
    } else {
        out.push_str("Blockers:\n");
        for blocker in &report.blockers {
            out.push_str(&format!("  - {blocker}\n"));
        }
    }
    out
}

fn finish_local_upgrade(
    local: &RedbMetaEngine,
    previous: &FormatInfo,
    shared: &FormatInfo,
    index_path: &std::path::Path,
) -> anyhow::Result<()> {
    if index_path.try_exists()? {
        studiofs_cache::runtime::CacheIndex::upgrade_existing(index_path)?;
    } else {
        // Opening the cache later migrates the index; say so instead of implying it ran.
        println!(
            "No payload index at {}; if mount uses another --cache-dir, it upgrades there on first open.",
            index_path.display()
        );
    }
    if previous.format_version == 5 {
        let mut intermediate = shared.clone();
        intermediate.format_version = 6;
        local.upgrade_local_format5(&intermediate)?;
    }
    local.upgrade_local_format6(shared)?;
    Ok(())
}

/// Shared-metadata connection of a local volume, backend-neutral. `url` may carry
/// credentials and must not be printed.
#[derive(Clone, Copy)]
pub(super) struct SharedBinding<'a> {
    pub(super) url: &'a str,
    pub(super) volume_id: i64,
    /// The Redis binding, whose key prefix scopes the admin session.
    redis: Option<&'a studiofs_meta::schema::RedisConfig>,
}

impl SharedBinding<'_> {
    /// Opens an admin session in the volume's own namespace (its Redis key prefix).
    pub(super) async fn open_admin(
        self,
    ) -> studiofs_meta::MetaResult<
        Box<dyn studiofs_meta::shared_metadata::admin::SharedMetadataAdminBackend>,
    > {
        match self.redis {
            Some(redis) => studiofs_meta::open_redis_volume_admin(redis).await,
            None => studiofs_meta::open_shared_metadata_admin(self.url).await,
        }
    }
}

pub(super) fn shared_binding<'a>(
    format: &'a FormatInfo,
    name: &str,
) -> anyhow::Result<SharedBinding<'a>> {
    if format.name != name {
        bail!("Local volume name does not match its header; metadata was not changed.");
    }
    let no_binding = "This volume has no shared metadata authority binding";
    let url = format.metadata.shared_metadata_url().context(no_binding)?;
    let volume_id = format.metadata.shared_volume_id().context(no_binding)?;
    if volume_id <= 0
        || format.uuid.is_empty()
        || url.trim().is_empty()
        || (format.metadata.backend == MetadataBackend::RedisCompatible)
            != format.metadata.redis.is_some()
    {
        bail!("Invalid shared metadata binding. Check the stopped cache.");
    }
    Ok(SharedBinding {
        url,
        volume_id,
        redis: format.metadata.redis.as_ref(),
    })
}

async fn dry_run_report(
    local: &compatibility::LocalFacts,
    binding: SharedBinding<'_>,
    repair_schema: bool,
) -> anyhow::Result<String> {
    let mut admin = binding.open_admin().await?;
    let shared = compatibility::read_shared_facts(
        admin.as_mut(),
        binding.volume_id,
        &local.format,
        repair_schema,
    )
    .await;
    admin.abort().await;
    let shared = shared?;
    let probe = match binding.redis {
        Some(redis) => Some(compatibility::probe_redis_server(&redis.url).await),
        None => None,
    };
    Ok(render_dry_run(
        local,
        &shared,
        probe.as_ref(),
        repair_schema,
    ))
}

pub(super) fn render_dry_run(
    local: &compatibility::LocalFacts,
    shared: &compatibility::SharedFacts,
    probe: Option<&compatibility::RedisServerProbe>,
    repair_schema: bool,
) -> String {
    let mut report = String::from("Dry run: nothing was changed.\nSchema components:\n");
    for row in &shared.recorded {
        report.push_str(&format!("  {} = {}\n", row.component, row.version));
    }
    if shared.recorded.is_empty() {
        report.push_str("  none recorded\n");
    }
    report.push_str("Schema migrations to apply:\n");
    for step in &shared.pending {
        report.push_str(&format!("  {step}\n"));
    }
    if shared.pending.is_empty() {
        report.push_str("  none\n");
    }
    let shared_format = shared
        .shared_format
        .map_or_else(|| "missing".to_owned(), |v| v.to_string());
    if local.format.metadata.backend == MetadataBackend::RedisCompatible {
        let decision = match redis_action(&local.format, shared, repair_schema) {
            Ok(SchemaAction::None) => "already current, no writes".to_owned(),
            Ok(_) => "recover the missing registry and verify it, keep format 7".to_owned(),
            Err(error) => format!("blocked: {error}"),
        };
        report.push_str(&format!(
            "Volume format: local {}, shared {}; {decision}.\n",
            local.format.format_version, shared_format
        ));
    } else {
        report.push_str(&format!(
            "Volume format: local {}, shared {}; mupdate writes {}.\n",
            local.format.format_version,
            shared_format,
            studiofs_meta::schema::CURRENT_FORMAT_VERSION
        ));
    }
    report.push_str(&compatibility::format_report(
        &ClientCapabilities::for_backend(local.format.metadata.backend),
        env!("STUDIOFS_BUILD_VERSION"),
        local,
        shared,
        probe,
    ));
    report
}

#[cfg(test)]
mod tests {
    use super::MupdateArgs;

    fn parse(args: &[&str]) -> Option<MupdateArgs> {
        match super::super::parse_for_test(args).ok()?.command {
            super::super::Commands::Mupdate(args) => Some(args),
            _ => None,
        }
    }

    #[test]
    fn mupdate_requires_exactly_one_volume() {
        assert!(super::super::parse_for_test(&["mupdate", "volume"]).is_ok());
        assert!(super::super::parse_for_test(&["mupdate"]).is_err());
        assert!(super::super::parse_for_test(&["mupdate", "one", "two"]).is_err());
    }

    #[test]
    fn dry_run_is_an_opt_in_flag() {
        assert!(!parse(&["mupdate", "volume"]).unwrap().dry_run);
        assert!(parse(&["mupdate", "volume", "--dry-run"]).unwrap().dry_run);
        assert!(!parse(&["mupdate", "volume"]).unwrap().repair_schema);
        assert!(
            parse(&["mupdate", "volume", "--repair-schema"])
                .unwrap()
                .repair_schema
        );
    }

    #[cfg(feature = "test-successor")]
    #[test]
    fn local_only_flag_conflicts_with_remote_flags() {
        assert!(!parse(&["mupdate", "volume"]).unwrap().local_only);
        assert!(
            parse(&["mupdate", "volume", "--local-only"])
                .unwrap()
                .local_only
        );
        assert!(
            super::super::parse_for_test(&["mupdate", "volume", "--local-only", "--dry-run"])
                .is_err()
        );
        assert!(
            super::super::parse_for_test(&["mupdate", "volume", "--local-only", "--repair-schema"])
                .is_err()
        );
    }

    #[test]
    fn feature_cutover_flags_parse_and_require_each_other() {
        assert!(
            super::super::parse_for_test(&["mupdate", "volume", "--feature", "metadata.v1"])
                .is_err()
        );
        assert!(
            super::super::parse_for_test(&["mupdate", "volume", "--phase", "activate"]).is_err()
        );
        let parsed = parse(&[
            "mupdate",
            "volume",
            "--feature",
            "metadata.v1",
            "--phase",
            "activate",
            "--role",
            "read",
            "--role",
            "write",
            "--write-requirement",
            "2",
            "--accept-offline-clients",
            "--expected-epoch",
            "3",
            "--dry-run",
        ])
        .unwrap();
        assert_eq!(parsed.feature.as_deref(), Some("metadata.v1"));
        assert_eq!(parsed.phase, Some(super::CliCutoverPhase::Activate));
        assert_eq!(
            parsed.roles,
            vec![
                super::CliCapabilityRole::Read,
                super::CliCapabilityRole::Write
            ]
        );
        assert_eq!(parsed.write_requirement, Some(2));
        assert!(parsed.accept_offline_clients);
        assert_eq!(parsed.expected_epoch, Some(3));
        assert!(parsed.dry_run);
    }

    #[test]
    fn cutover_actor_id_records_phase_roles_and_offline_acceptance() {
        use studiofs_meta::volume_protocol::{
            CapabilityRole, CutoverPhase, CutoverRequest, OfflineClientPolicy,
        };
        let request = CutoverRequest {
            feature: "metadata.v1".to_owned(),
            phase: CutoverPhase::Activate,
            roles: [CapabilityRole::Read, CapabilityRole::Write].into(),
            write_requirement: Some(2),
            offline_client_policy: OfflineClientPolicy::AcceptFence,
        };
        assert_eq!(
            super::cutover_actor_id(&request),
            "studiofs mupdate --feature metadata.v1 --phase activate --role read --role write --write-requirement 2 --accept-offline-clients"
        );
    }

    #[test]
    fn cutover_reads_local_redb_unpublished_work_and_lag() {
        use std::collections::BTreeSet;
        use studiofs_meta::compat::ClientCapabilities;
        use studiofs_meta::engine::{MetaFormat, MetaFsOps, MetaInodes};
        use studiofs_meta::schema::{
            FormatInfo, FormatInfoDataStore, MetadataBackend, PostgresConfig,
        };
        use studiofs_meta::volume_protocol::{
            CapabilityRole, CutoverBlocker, CutoverPhase, CutoverRequest, CutoverSharedState,
            FeatureState, OfflineClientPolicy, VolumeProtocol, evaluate_cutover_readiness,
        };
        use studiofs_meta::{ROOT_INO, RedbMetaEngine};

        let dir = studiofs_test_support::workspace_target_tempdir("upgrade-cutover-local-");
        let db_path = dir.path().join("cutover.db");
        let mut info = FormatInfo::new(
            "cutover-test".to_owned(),
            uuid::Uuid::new_v4().to_string(),
            FormatInfoDataStore {
                endpoint: "http://127.0.0.1:9000".to_owned(),
                bucket: "bucket".to_owned(),
                access_key: "ak".to_owned(),
                secret_key: "sk".to_owned(),
                region: "us-east-1".to_owned(),
            },
            1,
        )
        .expect("format info");
        info.metadata.postgres = Some(PostgresConfig {
            url: "postgres://user:pass@127.0.0.1:5432/db".to_owned(),
            volume_id: 1,
        });
        info.metadata.backend = MetadataBackend::Postgres;

        let engine = RedbMetaEngine::open(&db_path).expect("open redb");
        engine.set_format_info(&info).expect("set format info");
        engine.init_root(0, 0).expect("init root");
        // Append one local unpublished event and leave local version behind remote head.
        engine
            .create_dir(ROOT_INO, b"pending-dir", 0, 0, 0o755)
            .expect("create local dir");
        let next_event_seq = engine
            .get_counter(studiofs_meta::schema::counters::NEXT_EVENT_SEQ)
            .expect("next event seq");
        drop(engine);

        let (_read_info, dirty_local) =
            RedbMetaEngine::read_upgrade_and_cutover_state_readonly(&db_path)
                .expect("read cutover local state");
        assert!(dirty_local.unpublished_events > 0);
        assert_eq!(dirty_local.local_version, Some(0));

        let feature = "metadata.cli_cutover.v1";
        let mut actor = ClientCapabilities::current();
        actor.read.insert(feature);
        let mut current = VolumeProtocol::baseline();
        current
            .requirements
            .features
            .insert(feature.to_owned(), FeatureState::Compatible);
        let req = CutoverRequest {
            feature: feature.to_owned(),
            phase: CutoverPhase::Activate,
            roles: BTreeSet::from([CapabilityRole::Read]),
            write_requirement: None,
            offline_client_policy: OfflineClientPolicy::BlockUnknownWork,
        };
        let shared = CutoverSharedState {
            remote_head_version: 3,
            checkpoint_version: 3,
            checkpoint_ready: true,
            available_checkpoints: vec![current.requirements.checkpoint],
            snapshot_or_gc_active: false,
            active_maintenance_detail: None,
        };

        let dirty_report =
            evaluate_cutover_readiness(&current, &req, &actor, &[], &dirty_local, &shared);
        assert!(!dirty_report.is_ready());
        assert!(dirty_report.blockers.iter().any(|b| matches!(
            b,
            CutoverBlocker::DirtyUnpublishedLocalWork {
                unpublished_events
            } if *unpublished_events > 0
        )));
        assert!(dirty_report.blockers.iter().any(|b| matches!(
            b,
            CutoverBlocker::ReplicationLag {
                local_version: 0,
                remote_head_version: 3
            }
        )));

        // Mark all local events flushed and local version caught up to remote head.
        let engine = RedbMetaEngine::open(&db_path).expect("reopen redb");
        engine
            .set_counter(
                studiofs_meta::schema::counters::LOCAL_PG_FLUSHED_EVENT_SEQ,
                next_event_seq,
            )
            .expect("ack local event");
        engine
            .set_counter(studiofs_meta::pg_engine::LOCAL_PG_VERSION_COUNTER, 3)
            .expect("catch up local version");
        drop(engine);

        let (_read_info, clean_local) =
            RedbMetaEngine::read_upgrade_and_cutover_state_readonly(&db_path)
                .expect("read clean cutover local state");
        assert_eq!(clean_local.unpublished_events, 0);
        assert_eq!(clean_local.local_version, Some(3));

        let clean_report =
            evaluate_cutover_readiness(&current, &req, &actor, &[], &clean_local, &shared);
        assert!(clean_report.is_ready(), "{:?}", clean_report.blockers);
    }

    #[test]
    fn redis_volume_binds_the_neutral_url() {
        use super::shared_binding;
        use studiofs_meta::schema::{FormatInfo, FormatInfoDataStore, shared_metadata_config};

        let mut format = FormatInfo::new(
            "redis-test".to_owned(),
            uuid::Uuid::new_v4().to_string(),
            FormatInfoDataStore {
                endpoint: "http://127.0.0.1:9000".to_owned(),
                bucket: "bucket".to_owned(),
                access_key: "ak".to_owned(),
                secret_key: "sk".to_owned(),
                region: "us-east-1".to_owned(),
            },
            1,
        )
        .expect("format info");
        format.metadata = shared_metadata_config("redis://:SECRETPW@cache:6379/0", 9);

        let binding = shared_binding(&format, "redis-test").expect("redis binding");
        assert_eq!(binding.url, "redis://:SECRETPW@cache:6379/0");
        assert_eq!(binding.volume_id, 9);
        assert!(shared_binding(&format, "other-name").is_err());

        // A volume outside the default keyspace keeps its own prefix.
        if let Some(redis) = format.metadata.redis.as_mut() {
            redis.key_prefix = "sfs:tenant-a".to_owned();
        }
        let binding = shared_binding(&format, "redis-test").expect("custom-prefix binding");
        assert_eq!(
            binding.redis.map(|redis| redis.key_prefix.as_str()),
            Some("sfs:tenant-a")
        );
    }

    fn valkey_facts() -> (
        super::compatibility::LocalFacts,
        super::compatibility::SharedFacts,
    ) {
        use crate::cli::compatibility::{LocalFacts, SharedFacts, SharedPolicy};
        use studiofs_meta::schema::{FormatInfo, FormatInfoDataStore, shared_metadata_config};
        use studiofs_meta::volume_protocol::CutoverLocalState;

        let mut format = FormatInfo::new(
            "redis-dry".to_owned(),
            uuid::Uuid::new_v4().to_string(),
            FormatInfoDataStore {
                endpoint: "http://127.0.0.1:9000".to_owned(),
                bucket: "bucket".to_owned(),
                access_key: "ak".to_owned(),
                secret_key: "sk".to_owned(),
                region: "us-east-1".to_owned(),
            },
            1,
        )
        .expect("format info");
        format.format_version = studiofs_meta::schema::CURRENT_FORMAT_VERSION;
        format.metadata = shared_metadata_config("redis://:SECRETPW@cache:6379/0", 9);
        let local = LocalFacts {
            format,
            state: CutoverLocalState::default(),
            cache: None,
            staging_clear: false,
            last_cache: None,
            stores: std::collections::BTreeMap::new(),
        };
        let shared = SharedFacts {
            action: super::SchemaAction::Explicit,
            recorded: Vec::new(),
            pending: vec!["studiofs_meta_v1 layout".to_owned()],
            schema_newer: None,
            shared_format: Some(studiofs_meta::schema::CURRENT_FORMAT_VERSION),
            remote_head: None,
            policy: SharedPolicy::NotRead,
            sessions: None,
        };

        (local, shared)
    }

    #[cfg(feature = "test-successor")]
    #[test]
    fn mupdate_valkey_accepts_running_binary_read_capability() {
        use studiofs_meta::test_successor::SET_USER_XATTR_CAPABILITY;
        use studiofs_meta::volume_protocol::{FeatureState, VolumeProtocol};

        let (local, mut shared) = valkey_facts();
        let mut policy = VolumeProtocol::baseline();
        policy
            .requirements
            .read
            .insert(SET_USER_XATTR_CAPABILITY.into());
        policy
            .requirements
            .features
            .insert(SET_USER_XATTR_CAPABILITY.into(), FeatureState::Required);
        shared.policy = super::compatibility::SharedPolicy::Read {
            policy,
            checkpoints: vec![],
        };
        for (action, repair, expected) in [
            (
                super::SchemaAction::None,
                false,
                "already current, no writes",
            ),
            (
                super::SchemaAction::Explicit,
                true,
                "recover the missing registry",
            ),
        ] {
            shared.action = action;
            assert_eq!(
                super::redis_action(&local.format, &shared, repair).unwrap(),
                action
            );
            assert!(super::render_dry_run(&local, &shared, None, repair).contains(expected));
        }
    }

    #[test]
    fn mupdate_valkey_explains_newer_write_requirement() {
        let (local, mut shared) = valkey_facts();
        let mut policy = studiofs_meta::volume_protocol::VolumeProtocol::baseline();
        let newer = studiofs_meta::version::SHARED_WRITE_REQUIREMENT.current + 1;
        policy.write_requirement = newer;
        shared.policy = super::compatibility::SharedPolicy::Read {
            policy,
            checkpoints: vec![],
        };
        for repair in [false, true] {
            shared.action = if repair {
                super::SchemaAction::Explicit
            } else {
                super::SchemaAction::None
            };
            let error = super::redis_action(&local.format, &shared, repair)
                .unwrap_err()
                .to_string();
            assert!(
                error.contains(&format!("write_requirement_newer ({newer})"))
                    && error.contains("upgrade"),
                "{error}"
            );
            let report = super::render_dry_run(&local, &shared, None, repair);
            assert!(report.contains(&format!("blocked: {error}")));
            assert!(!report.contains("SECRETPW"));
        }
    }

    #[test]
    fn mupdate_valkey_format_and_recovery_require_positive_evidence() {
        use super::render_dry_run;
        use crate::cli::compatibility::SharedPolicy;

        let (local, mut shared) = valkey_facts();
        let report = render_dry_run(&local, &shared, None, false);
        assert!(
            report.contains("Schema migrations to apply:\n  studiofs_meta_v1 layout\n"),
            "{report}"
        );
        assert!(
            report.contains("blocked: Valkey registry missing"),
            "{report}"
        );
        assert!(!report.contains("stay applied"), "{report}");
        assert!(!report.contains("mupdate writes"), "{report}");
        assert!(!report.contains("compatible_rw"), "{report}");
        assert!(!report.contains("SECRETPW"), "{report}");
        assert!(super::redis_action(&local.format, &shared, true).is_err());
        shared.policy = SharedPolicy::Read {
            policy: studiofs_meta::volume_protocol::VolumeProtocol::baseline(),
            checkpoints: Vec::new(),
        };
        assert_eq!(
            super::redis_action(&local.format, &shared, true).unwrap(),
            super::SchemaAction::Explicit
        );
        shared.pending.clear();
        shared.action = super::SchemaAction::None;
        assert!(
            render_dry_run(&local, &shared, None, false).contains("already current, no writes")
        );
        assert!(super::compatibility::verify_volume_uuid(&local.format.uuid, "wrong").is_err());
        for format in [None, Some(5), Some(6), Some(8)] {
            shared.shared_format = format;
            assert!(super::redis_action(&local.format, &shared, true).is_err());
        }
        let mut local = local;
        shared.shared_format = Some(7);
        local.format.format_version = 6;
        assert!(super::redis_action(&local.format, &shared, true).is_err());
    }

    #[test]
    fn cutover_checks_last_writable_cache_before_inspecting_clean_default() {
        use studiofs_cache::runtime::LocalPayloadLayout;
        use studiofs_meta::RedbMetaEngine;
        use studiofs_meta::engine::{MetaEngineCore, MetaFormat};
        let dir = studiofs_test_support::workspace_target_tempdir("cache-binding-");
        let path = dir.path().join("volume.db");
        let engine = RedbMetaEngine::open(&path).unwrap();
        let info = studiofs_meta::schema::FormatInfo::new(
            "volume".into(),
            uuid::Uuid::new_v4().to_string(),
            studiofs_meta::schema::FormatInfoDataStore {
                endpoint: "http://localhost".into(),
                bucket: "test".into(),
                access_key: String::new(),
                secret_key: String::new(),
                region: "local".into(),
            },
            1,
        )
        .unwrap();
        engine.set_format_info(&info).unwrap();
        let default = dir.path().join("cache").join(&info.uuid);
        let custom = dir.path().join("custom").join(&info.uuid);
        for root in [&default, &custom] {
            let layout = LocalPayloadLayout::from_cache_root(root);
            layout.provision().unwrap();
            drop(studiofs_cache::runtime::CacheIndex::open(&layout.redb_index_path).unwrap());
        }
        assert!(engine.last_payload_root().unwrap().is_none());
        drop(engine);
        let check = |phase, dry_run| {
            let mut args = parse(&["mupdate", "volume"]).unwrap();
            args.dry_run = dry_run;
            args.cache_dir = Some(dir.path().join("cache"));
            let error = args
                .dispatch_feature_cutover(&path, "metadata.v1".into(), phase)
                .unwrap_err();
            assert!(error.to_string().contains("--cache-dir"), "{error}");
        };
        check(super::CutoverPhase::Activate, false);
        let engine = RedbMetaEngine::open(&path).unwrap();
        engine
            .record_payload_root(custom.canonicalize().unwrap().to_str().unwrap())
            .unwrap();
        drop(engine);
        let stage = LocalPayloadLayout::from_cache_root(&custom).upload_stage_objects_dir;
        std::fs::create_dir_all(&stage).unwrap();
        std::fs::write(stage.join("pending"), b"dirty").unwrap();
        check(super::CutoverPhase::Contract, true);
        check(super::CutoverPhase::Activate, false);
        let stopped = RedbMetaEngine::open_read_only(&path).unwrap();
        let root = stopped.last_payload_root().unwrap();
        assert!(super::cache_matches(root.as_deref(), &custom));
        assert!(!super::cache_matches(Some(""), &custom));
        std::fs::remove_file(stage.join("pending")).unwrap();
        let (format, state) = stopped.upgrade_and_cutover_state().unwrap();
        let facts =
            super::compatibility::read_cache_facts(&custom, format, state, Default::default())
                .unwrap();
        assert_eq!(facts.cache, Some((0, 0)));
        assert!(facts.staging_clear);
    }

    #[test]
    fn mupdate_irreversible_cutover_requires_clean_payload_evidence() {
        use studiofs_meta::volume_protocol::CutoverLocalState;
        let mut local = super::compatibility::LocalFacts {
            format: studiofs_meta::schema::FormatInfo::new(
                "test".into(),
                uuid::Uuid::new_v4().to_string(),
                studiofs_meta::schema::FormatInfoDataStore {
                    endpoint: "http://localhost".into(),
                    bucket: "test".into(),
                    access_key: String::new(),
                    secret_key: String::new(),
                    region: "local".into(),
                },
                1,
            )
            .unwrap(),
            state: CutoverLocalState::default(),
            cache: None,
            staging_clear: false,
            last_cache: None,
            stores: Default::default(),
        };
        local.state.local_version = Some(0);
        local.staging_clear = true;
        for cache in [None, Some((1, 0)), Some((0, 1))] {
            local.cache = cache;
            assert!(!super::cache_ready(&local));
        }
        local.cache = Some((0, 0));
        assert!(super::cache_ready(&local));
        local.staging_clear = false;
        assert!(!super::cache_ready(&local));
        local.staging_clear = true;
        local.state.local_version = None;
        assert!(!super::cache_ready(&local));
    }
}
