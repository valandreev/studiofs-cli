//! `studiofs compatibility <volume>`: a read-only report of what this client can
//! do with a volume. `studiofs mupdate <volume> --dry-run` appends the same
//! report, and `studiofs status` prints its local-only lines. Local redb is
//! opened read-only, but a mount on this computer holds its lock, so the report
//! needs a stopped local cache. No DSN, key or other secret is printed.

use anyhow::{Context, anyhow, bail};
use clap::Args;
use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;
use studiofs_cache::runtime::{CacheIndex, CacheIndexError, LocalPayloadLayout};
use studiofs_meta::client_sessions::ClientSession;
use studiofs_meta::compat::{
    CheckpointDescriptor, ClientCapabilities, Compatibility, CompatibilityDecision, Operation,
    ReasonCode, VolumeRequirements,
};
use studiofs_meta::redis_transport::{
    RedisAdmission, RedisEndpoint, RedisPool, RedisPoolConfig, RedisServerFacts, RedisServerKind,
    RedisTransportError, RedisTransportResult, evaluate_admission,
};
use studiofs_meta::schema::{CURRENT_FORMAT_VERSION, FormatInfo, MetadataBackend};
use studiofs_meta::shared_metadata::admin::{
    SchemaAction, SchemaComponentRecord, SharedMetadataAdminBackend,
};
use studiofs_meta::version::{LOCAL_METADATA_LAYOUT, SHARED_WRITE_REQUIREMENT};
use studiofs_meta::volume_protocol::{
    CutoverLocalState, ProtocolRejection, VolumeProtocol, missing_capabilities_for_session,
};
use studiofs_meta::{MetaError, RedbMetaEngine};
use tokio_util::sync::CancellationToken;

const SESSION_ACTION: &str = "upgrade or unmount that client";
const UNPUBLISHED_ACTION: &str = "do not reinitialize or clear this cache; mount it with a compatible release so it publishes, or keep it until upgraded";
const SCHEMA_HISTORY_ACTION: &str = "preserve the cache and have an administrator verify schema history or the Valkey registry and library";
const LAST_CACHE_ACTION: &str =
    "pass the --cache-dir the last mount used, or mount once with this release and unmount cleanly";
const KEEP_CACHE_ACTION: &str = "keep a compatible binary and preserve the cache";
const UNKNOWN_ACTION: &str = "check that this cache points at the right PostgreSQL database and volume; run `studiofs discover` to list the volumes there";
const MISSING_POLICY_ACTION: &str = "mounts refuse this volume; do not reinitialize it or clear any cache; restore the metadata backup or ask for support";
const SCHEMA_ACTION: &str = "back up the metadata, then run `studiofs mupdate <volume> --dry-run` to preview the pending schema migrations";
const MOUNTED_HERE: &str = "This volume is mounted on this computer, and the mount holds its local metadata lock. The mount already enforces compatibility. Unmount it to run this report, or run the report on another computer. Nothing was changed.";

#[derive(Args, Debug)]
pub struct CompatibilityArgs {
    /// Locally discovered volume with a stopped local cache on this computer.
    pub name: String,
    /// Cache directory used by mount, when set with --cache-dir.
    #[arg(long)]
    pub cache_dir: Option<std::path::PathBuf>,
}

/// Local redb facts from read-only snapshots.
pub(crate) struct LocalFacts {
    pub(crate) format: FormatInfo,
    pub(crate) state: CutoverLocalState,
    /// Dirty bytes and pending uploads from one read-only index transaction.
    pub(crate) cache: Option<(u64, usize)>,
    pub(crate) staging_clear: bool,
    /// Whether this is the last writable mount's cache; `None` when not recorded.
    pub(crate) last_cache: Option<bool>,
    /// Local store identities by `VersionIdentity::name`, as `evaluate` expects;
    /// empty for a cache whose volume format still needs `studiofs mupdate`.
    pub(crate) stores: BTreeMap<String, u16>,
}

/// Stored volume policy as the report sees it.
pub(crate) enum SharedPolicy {
    /// Not read: schema migrations are pending, or the volume format needs adoption.
    NotRead,
    /// Current-format volume without a stored policy; mounts refuse it.
    Missing,
    /// Written by a newer StudioFS; the text names versions only.
    Newer(String),
    Read {
        policy: VolumeProtocol,
        /// Serving checkpoint encodings a bootstrap can choose from.
        checkpoints: Vec<CheckpointDescriptor>,
    },
}

/// Shared PostgreSQL facts from one bounded block.
pub(crate) struct SharedFacts {
    pub(crate) recorded: Vec<SchemaComponentRecord>,
    /// Display names of the schema migration steps an upgrade would apply.
    pub(crate) pending: Vec<String>,
    pub(crate) action: SchemaAction,
    /// A schema component newer than this binary maintains; versions only.
    pub(crate) schema_newer: Option<String>,
    /// `None` when the volume has no shared row.
    pub(crate) shared_format: Option<u16>,
    pub(crate) remote_head: Option<i64>,
    pub(crate) policy: SharedPolicy,
    /// `None` when not read: schema migrations pending, or the read failed.
    pub(crate) sessions: Option<Vec<ClientSession>>,
}

// Publication leaves both levels of shard directories behind. Share one
// entry budget across the tree and never follow links or descend further.
fn upload_stage_clear(root: &Path, budget: usize) -> bool {
    fn visit(dir: &Path, depth: u8, remaining: &mut usize) -> std::io::Result<bool> {
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            if depth == 0 || *remaining == 0 || !entry.file_type()?.is_dir() {
                return Ok(false);
            }
            *remaining -= 1;
            if !visit(&entry.path(), depth - 1, remaining)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    let mut remaining = budget;
    visit(root, 2, &mut remaining).unwrap_or(false)
}

#[cfg(test)]
fn read_local_facts(path: &Path, cache_dir: Option<&Path>) -> anyhow::Result<LocalFacts> {
    read_volume_facts(None, path, cache_dir)
}

pub(super) fn read_volume_facts(
    name: Option<&str>,
    path: &Path,
    cache_dir: Option<&Path>,
) -> anyhow::Result<LocalFacts> {
    let (format, state) = RedbMetaEngine::read_upgrade_and_cutover_state_readonly(path)
        .context("Cannot read local metadata. Nothing was changed")?;
    super::utils::validate_local_volume(name.unwrap_or(&format.name), &format)?;
    // The layout reader decodes strictly and refuses formats 5/6; their
    // report comes from the volume format instead.
    let stores = if format.format_version == CURRENT_FORMAT_VERSION {
        let layout = RedbMetaEngine::read_local_revision(path)
            .context("Cannot read the local metadata layout; nothing was changed")?;
        BTreeMap::from([(LOCAL_METADATA_LAYOUT.name.to_owned(), layout)])
    } else {
        BTreeMap::new()
    };
    let root = selected_cache_root(path, cache_dir, &format.uuid)?;
    let mut facts = read_cache_facts(&root, format, state, stores)?;
    facts.last_cache = RedbMetaEngine::read_last_payload_root(path)
        .ok()
        .flatten()
        .filter(|record| !record.is_empty())
        .map(|record| super::mupdate::cache_matches(Some(&record), &root));
    Ok(facts)
}

pub(super) fn selected_cache_root(
    path: &Path,
    cache_dir: Option<&Path>,
    uuid: &str,
) -> anyhow::Result<std::path::PathBuf> {
    if !studiofs_data::store::is_valid_volume_marker_uuid(uuid) {
        bail!("Invalid volume ID for the local cache.");
    }
    let settings = super::settings::load_studiofs_config()?;
    Ok(
        super::mount::resolve_cache_dir_for_mount(&settings, cache_dir)
            .unwrap_or_else(|| path.with_file_name("cache"))
            .join(uuid),
    )
}

pub(super) fn read_cache_facts(
    root: &Path,
    format: FormatInfo,
    state: CutoverLocalState,
    mut stores: BTreeMap<String, u16>,
) -> anyhow::Result<LocalFacts> {
    let layout = LocalPayloadLayout::from_cache_root(root);
    let cache = match CacheIndex::read_status(&layout.redb_index_path) {
        Ok((stats, pending)) => Some((stats.dirty_bytes, pending)),
        Err(CacheIndexError::UnsupportedFormat { found, .. }) => {
            stores.insert(
                studiofs_meta::compat::LOCAL_PAYLOAD_INDEX_FORMAT
                    .name
                    .to_owned(),
                u16::try_from(found).unwrap_or(u16::MAX),
            );
            None
        }
        Err(_) => None,
    };
    let staging_clear = upload_stage_clear(&layout.upload_stage_objects_dir, 4096)
        && matches!(
            layout
                .cache_root
                .join("runtime/zeroio-active-session")
                .try_exists(),
            Ok(false)
        );
    Ok(LocalFacts {
        format,
        state,
        stores,
        cache,
        staging_clear,
        last_cache: None,
    })
}

pub(super) fn verify_volume_uuid(local: &str, remote: &str) -> anyhow::Result<()> {
    if local.is_empty() || remote != local {
        bail!(
            "Shared volume UUID does not match this cache. Check the local binding before retrying."
        );
    }
    Ok(())
}

/// Reads the shared side of the report. `repair_schema` matches `mupdate --repair-schema`.
/// Refuses when the shared id no longer identifies the local volume.
pub(crate) async fn read_shared_facts(
    admin: &mut dyn SharedMetadataAdminBackend,
    volume: i64,
    local: &FormatInfo,
    repair_schema: bool,
) -> anyhow::Result<SharedFacts> {
    let (recorded, pending, action, schema_newer) = match admin.schema_status(repair_schema).await {
        Ok(status) => (status.recorded, status.pending, status.action, None),
        Err(MetaError::UpgradeRequired { reason }) => (
            Vec::new(),
            Vec::new(),
            SchemaAction::Blocked,
            Some(reason.to_string()),
        ),
        Err(MetaError::RepairRequired(_)) => (Vec::new(), Vec::new(), SchemaAction::Blocked, None),
        Err(error) => return Err(error.into()),
    };
    // Backend error text may echo connection data; keep only the operation.
    let head = admin
        .read_volume_head(volume)
        .await
        .map_err(|_| anyhow!("reading the shared volume format failed"))?;
    if let Some(head) = &head {
        verify_volume_uuid(&local.uuid, &head.uuid)?;
    }
    let (shared_format, remote_head) = match head {
        Some(head) => (head.format, Some(head.head_version)),
        None => (None, None),
    };
    let schema_ready = matches!(action, SchemaAction::None | SchemaAction::Automatic);
    // Valkey policy is independently readable even during explicit recovery
    // of an absent registry. Check it before permitting a registry write.
    let inspect_policy = schema_ready
        || (local.metadata.backend == MetadataBackend::RedisCompatible
            && action == SchemaAction::Explicit
            && repair_schema);
    let policy = if !inspect_policy || shared_format != Some(CURRENT_FORMAT_VERSION) {
        SharedPolicy::NotRead
    } else {
        match admin.collect_cutover_shared_state(volume).await {
            Ok((policy, state)) => SharedPolicy::Read {
                policy,
                checkpoints: state.available_checkpoints,
            },
            Err(MetaError::VolumeProtocolRejected(ProtocolRejection::Missing)) => {
                SharedPolicy::Missing
            }
            Err(MetaError::UpgradeRequired { reason }) => SharedPolicy::Newer(reason.to_string()),
            Err(_) => bail!("reading the volume protocol failed"),
        }
    };
    let sessions = if schema_ready {
        admin.read_client_sessions(volume).await.ok()
    } else {
        None
    };
    Ok(SharedFacts {
        recorded,
        pending,
        action,
        schema_newer,
        shared_format,
        remote_head,
        policy,
        sessions,
    })
}

fn or_unknown<T: ToString>(value: Option<T>) -> String {
    value.map_or_else(|| "unknown".to_owned(), |value| value.to_string())
}

fn add_action(actions: &mut Vec<String>, action: &str) {
    if !actions.iter().any(|known| known == action) {
        actions.push(action.to_owned());
    }
}

/// A refusal that stops the whole volume before any operation is evaluated.
struct VolumeRefusal {
    overall: &'static str,
    reason: String,
    action: &'static str,
}

fn volume_refusal(local: &LocalFacts, shared: &SharedFacts) -> Option<VolumeRefusal> {
    let upgrade = ReasonCode::SchemaComponentNewer.action();
    if shared.shared_format.is_none() {
        return Some(VolumeRefusal {
            overall: "unknown",
            reason: "shared volume metadata is missing".to_owned(),
            action: UNKNOWN_ACTION,
        });
    }
    if let Some(reason) = &shared.schema_newer {
        return Some(VolumeRefusal {
            overall: Compatibility::UpgradeRequired.as_str(),
            reason: reason.clone(),
            action: upgrade,
        });
    }
    if shared.action == SchemaAction::Blocked {
        return Some(VolumeRefusal {
            overall: "unknown",
            reason: "schema_history_unverified".to_owned(),
            action: SCHEMA_HISTORY_ACTION,
        });
    }
    // Only explicit migrations can prevent policy inspection.
    if shared.shared_format == Some(CURRENT_FORMAT_VERSION)
        && shared.action == SchemaAction::Explicit
    {
        return Some(VolumeRefusal {
            overall: "unknown",
            reason: "schema_migrations_pending".to_owned(),
            action: SCHEMA_ACTION,
        });
    }
    match &shared.policy {
        SharedPolicy::Newer(reason) => {
            return Some(VolumeRefusal {
                overall: Compatibility::UpgradeRequired.as_str(),
                reason: reason.clone(),
                action: upgrade,
            });
        }
        SharedPolicy::Missing => {
            return Some(VolumeRefusal {
                overall: Compatibility::Incompatible.as_str(),
                reason: "volume_policy_missing".to_owned(),
                action: MISSING_POLICY_ACTION,
            });
        }
        SharedPolicy::NotRead | SharedPolicy::Read { .. } => {}
    }
    // Shared adoption runs first; this cache still has the 0.2.x header.
    let local_format = local.format.format_version;
    if shared.shared_format == Some(CURRENT_FORMAT_VERSION) && local_format < CURRENT_FORMAT_VERSION
    {
        return Some(VolumeRefusal {
            overall: Compatibility::NeedsMigration.as_str(),
            reason: format!("local_format_outdated (format {local_format})"),
            action: ReasonCode::VolumeFormatNeedsMigration.action(),
        });
    }
    None
}

/// Mount bootstraps from any serving checkpoint it can decode, so the report
/// prefers a candidate that allows bootstrap.
fn decide(
    client: &ClientCapabilities,
    backend: MetadataBackend,
    policy: &VolumeProtocol,
    format: u16,
    checkpoints: &[CheckpointDescriptor],
    local: &BTreeMap<String, u16>,
) -> CompatibilityDecision {
    let decide_with = |checkpoint| {
        policy.compatibility_decision(
            client,
            VolumeRequirements {
                format,
                ..VolumeRequirements::baseline_for(backend)
            },
            checkpoint,
            local,
        )
    };
    let mut candidates = checkpoints
        .iter()
        .map(|checkpoint| decide_with(Some(*checkpoint)));
    let first = candidates.next();
    match first {
        None => decide_with(None),
        Some(first) if first.allows(Operation::Bootstrap) => first,
        Some(first) => candidates
            .find(|decision| decision.allows(Operation::Bootstrap))
            .unwrap_or(first),
    }
}

#[derive(Clone, Copy)]
enum Target {
    OldestSupported,
    Rollback028,
}

/// Readiness is stricter than this client's ability to mount. Only require
/// ordinary reader/writer operations from the oldest supported release.
fn rolling_upgrade(
    target: Target,
    local: &LocalFacts,
    shared: &SharedFacts,
    overall: &str,
    reason: Option<&str>,
    redis: Option<&RedisServerProbe>,
) -> (&'static str, String, &'static str) {
    let blocked = |reason: &str, action| ("blocked", reason.to_owned(), action);
    let unknown = |reason: &str, action| ("unknown", reason.to_owned(), action);
    // A pre-baseline volume is adopted by 0.2.5 first; mupdate cannot do it.
    if shared.action == SchemaAction::Explicit && overall != Compatibility::NeedsMigration.as_str()
    {
        return blocked("schema_migrations_pending", SCHEMA_ACTION);
    }
    let backend = local.format.metadata.backend;
    let mut redis_unchecked = false;
    if backend == MetadataBackend::RedisCompatible {
        let action = "restore Redis server write admission and retry";
        match redis {
            Some(Ok((_, Ok(RedisAdmission::ReadWrite)))) => {}
            Some(Ok((_, Ok(RedisAdmission::ReadOnly { .. })))) => {
                return blocked("redis_server_read_only", action);
            }
            // Missing identity, mode or version also produces Unsupported.
            Some(Ok((facts, Err(RedisTransportError::Unsupported { .. }))))
                if facts.kind != RedisServerKind::Unknown
                    && facts.mode.as_deref().is_some_and(|mode| {
                        !mode.eq_ignore_ascii_case("standalone") || facts.version.is_some()
                    }) =>
            {
                return blocked("redis_server_unsupported", action);
            }
            Some(Err(RedisTransportError::Unsupported { .. })) => {
                return blocked("redis_server_unsupported", action);
            }
            _ => redis_unchecked = true,
        }
    }
    if overall == "unknown" {
        let reason = reason.unwrap_or("volume_policy_unchecked");
        return unknown(
            reason,
            if reason == "schema_history_unverified" {
                SCHEMA_HISTORY_ACTION
            } else {
                UNKNOWN_ACTION
            },
        );
    }
    if overall != Compatibility::CompatibleRw.as_str() {
        return blocked(
            reason.unwrap_or("client_incompatible"),
            match target {
                Target::OldestSupported => {
                    "resolve the reported compatibility refusal before upgrading"
                }
                Target::Rollback028 => KEEP_CACHE_ACTION,
            },
        );
    }
    let (
        Some(format),
        SharedPolicy::Read {
            policy,
            checkpoints,
        },
    ) = (shared.shared_format, &shared.policy)
    else {
        return unknown("volume_policy_unchecked", UNKNOWN_ACTION);
    };
    let (client, profile) = match target {
        Target::OldestSupported => (
            ClientCapabilities::oldest_supported(backend),
            if backend == MetadataBackend::RedisCompatible {
                "0.2.7"
            } else {
                "0.2.5"
            },
        ),
        Target::Rollback028 => {
            if local.format.format_version != 7 || format != 7 || policy.write_requirement != 1 {
                return blocked("rollback_boundary_crossed", KEEP_CACHE_ACTION);
            }
            if !local.stores.contains_key(LOCAL_METADATA_LAYOUT.name) {
                return unknown(
                    "local_revision_unchecked",
                    "verify the stopped local metadata layout",
                );
            }
            (ClientCapabilities::rollback_to_028(backend), "0.2.8")
        }
    };
    let decision = decide(&client, backend, policy, format, checkpoints, &local.stores);
    if let Some(refusal) = decision.reason {
        return blocked(
            &format!(
                "{profile}: {} ({})",
                refusal.reason.as_str(),
                refusal.subject
            ),
            KEEP_CACHE_ACTION,
        );
    }
    if local.state.unpublished_events > 0 {
        return blocked("unpublished_events", UNPUBLISHED_ACTION);
    }
    // Evidence from another cache says nothing about the one that was mounted.
    if local.last_cache == Some(false) {
        return blocked("cache_not_last_used", LAST_CACHE_ACTION);
    }
    if local.cache.is_some_and(|counts| counts != (0, 0)) {
        return blocked("dirty_cache", UNPUBLISHED_ACTION);
    }
    let Some(sessions) = &shared.sessions else {
        return unknown(
            "sessions_unchecked",
            "restore access to client sessions and retry",
        );
    };
    if sessions.iter().any(|session| {
        session.active && !missing_capabilities_for_session(session, policy).is_empty()
    }) {
        return blocked("active_session_incompatible", SESSION_ACTION);
    }
    if redis_unchecked {
        return unknown(
            "redis_admission_unchecked",
            "verify Redis server access and retry",
        );
    }
    if checkpoints.is_empty() {
        return unknown(
            "compatible_checkpoint_missing",
            "publish a compatible serving checkpoint and retry",
        );
    }
    if local.state.local_version.is_none() || shared.remote_head.is_none() {
        return unknown(
            "metadata_counters_unchecked",
            "verify the metadata counters and retry",
        );
    }
    if local.cache.is_none() {
        return unknown(
            "cache_counters_unchecked",
            "keep the cache and retry with the stopped mount's --cache-dir",
        );
    }
    if !local.staging_clear {
        return unknown(
            "staged_payloads_unchecked",
            "keep the cache and verify staged payloads with a compatible client",
        );
    }
    // Before the first 0.3.0 mount no record exists, so only rollback needs it.
    if matches!(target, Target::Rollback028) && local.last_cache.is_none() {
        return unknown("last_cache_unverified", LAST_CACHE_ACTION);
    }
    (
        "ready",
        format!("{profile} supports read/write and this cache is clean"),
        match target {
            Target::OldestSupported => "upgrade one client at a time",
            Target::Rollback028 => "replace only the binary and remount the same cache",
        },
    )
}

/// Renders the report from already-read facts. Pure: it prints numbers and the
/// typed policy, never connection data or keys.
pub(crate) fn format_report(
    client: &ClientCapabilities,
    build: &str,
    local: &LocalFacts,
    shared: &SharedFacts,
    redis: Option<&RedisServerProbe>,
) -> String {
    let mut lines = Vec::new();
    let mut actions = Vec::new();
    let baseline = VolumeProtocol::baseline();
    let (effective, checkpoints) = match &shared.policy {
        SharedPolicy::Read {
            policy,
            checkpoints,
        } => (policy, checkpoints.as_slice()),
        _ => (&baseline, &[][..]),
    };
    // A client that publishes below the policy's write requirement is fenced, even
    // though the capability evaluator does not know that rule.
    let write_refusal = effective.write_requirement_refusal_detail();
    let refusal = volume_refusal(local, shared);
    let decision = match (&refusal, shared.shared_format) {
        (None, Some(format)) => Some(decide(
            client,
            local.format.metadata.backend,
            effective,
            format,
            checkpoints,
            &local.stores,
        )),
        _ => None,
    };

    // Operation -> (reason and subject, action) for every blocked operation.
    let mut blocked: Vec<(Operation, String, &'static str)> = Vec::new();
    if let Some(decision) = &decision {
        for operation in Operation::ALL {
            if let Some(refusal) = decision.refusal(operation) {
                let detail = format!("{} ({})", refusal.reason.as_str(), refusal.subject);
                blocked.push((operation, detail, refusal.reason.action()));
            } else if operation == Operation::Publication
                && let Some(detail) = &write_refusal
            {
                // Same upgrade action as a missing write capability.
                blocked.push((
                    operation,
                    detail.clone(),
                    ReasonCode::WriteCapabilityMissing.action(),
                ));
            }
        }
    }
    for (_, _, action) in &blocked {
        add_action(&mut actions, action);
    }

    let (overall, overall_reason) = match (&refusal, &decision) {
        (Some(refusal), _) => {
            add_action(&mut actions, refusal.action);
            (refusal.overall, Some(refusal.reason.clone()))
        }
        (None, Some(decision)) => match (&decision.reason, &write_refusal) {
            (Some(refusal), _) => (
                decision.compatibility.as_str(),
                Some(format!("{} ({})", refusal.reason.as_str(), refusal.subject)),
            ),
            (None, Some(detail)) => (Compatibility::CompatibleRo.as_str(), Some(detail.clone())),
            (None, None) => (decision.compatibility.as_str(), None),
        },
        (None, None) => ("unknown", None),
    };

    lines.push("Client".to_owned());
    lines.push(format!("  Build:              {build}"));
    lines.push(format!(
        "  Volume format:      {}..={}",
        client.volume_format.min_supported, client.volume_format.current
    ));
    lines.push(format!(
        "  Write requirement:  up to {}",
        SHARED_WRITE_REQUIREMENT.current
    ));

    lines.push("Volume".to_owned());
    lines.push(format!(
        "  Local format:       {}",
        local.format.format_version
    ));
    lines.push(format!(
        "  Shared format:      {}",
        or_unknown(shared.shared_format)
    ));
    let policy_text = match &shared.policy {
        SharedPolicy::Read { .. } => format!(
            "epoch {}, write requirement {} (publishes up to {})",
            effective.epoch, effective.write_requirement, SHARED_WRITE_REQUIREMENT.current
        ),
        SharedPolicy::Missing => "missing".to_owned(),
        SharedPolicy::Newer(_) => "written by a newer StudioFS".to_owned(),
        SharedPolicy::NotRead
            if shared.action == SchemaAction::Explicit
                && shared.shared_format == Some(CURRENT_FORMAT_VERSION) =>
        {
            format!(
                "not read; {} schema migration(s) pending, run `studiofs mupdate <volume> --dry-run`",
                shared.pending.len()
            )
        }
        SharedPolicy::NotRead
            if shared
                .shared_format
                .is_some_and(|f| f < CURRENT_FORMAT_VERSION) =>
        {
            format!(
                "none yet; {}",
                ReasonCode::VolumeFormatNeedsMigration.action()
            )
        }
        SharedPolicy::NotRead => "not read".to_owned(),
    };
    lines.push(format!("  Policy:             {policy_text}"));

    lines.push("Operations".to_owned());
    for operation in Operation::ALL {
        let state = match (&decision, blocked.iter().find(|(op, ..)| *op == operation)) {
            (None, _) => "not evaluated; see Overall".to_owned(),
            (Some(_), None) => "allowed".to_owned(),
            (Some(_), Some((_, detail, action))) => format!("blocked: {detail} — {action}"),
        };
        lines.push(format!("  {:<12} {state}", operation.as_str()));
    }

    lines.push("Sessions".to_owned());
    match &shared.sessions {
        None => lines.push("  not read".to_owned()),
        Some(sessions) => {
            let active = sessions.iter().filter(|session| session.active).count();
            lines.push(format!(
                "  active {active}, expired {}",
                sessions.len() - active
            ));
            for session in sessions {
                let short_id = &session.session_id.to_string()[..8];
                let head = format!(
                    "  {short_id} build {} epoch {}",
                    session.build, session.policy_epoch
                );
                if !session.active {
                    lines.push(format!("{head}: expired"));
                    continue;
                }
                let missing = missing_capabilities_for_session(session, effective);
                let stale =
                    session.policy_epoch < i64::try_from(effective.epoch).unwrap_or(i64::MAX);
                if !missing.is_empty() {
                    lines.push(format!(
                        "{head}: missing capabilities: {} — {SESSION_ACTION}",
                        missing.join(", ")
                    ));
                    add_action(&mut actions, SESSION_ACTION);
                } else if stale {
                    // A capable client adopts the new epoch when it renews its lease.
                    lines.push(format!(
                        "{head}: stale epoch (current {}); refreshes on its next heartbeat",
                        effective.epoch
                    ));
                } else {
                    lines.push(format!("{head}: ok"));
                }
            }
        }
    }

    lines.push("Local".to_owned());
    lines.push(format!(
        "  Layout:             {}",
        or_unknown(local.stores.get(LOCAL_METADATA_LAYOUT.name))
    ));
    lines.push(format!(
        "  Unpublished events: {}",
        local.state.unpublished_events
    ));
    lines.push(format!(
        "  Local version:      {} (shared head {})",
        or_unknown(local.state.local_version),
        or_unknown(shared.remote_head)
    ));
    lines.push(format!(
        "  Dirty bytes:        {}",
        or_unknown(local.cache.map(|(bytes, _)| bytes))
    ));
    lines.push(format!(
        "  Pending uploads:    {}",
        or_unknown(local.cache.map(|(_, pending)| pending))
    ));
    if local.state.unpublished_events > 0 {
        lines.push(
            "  Unsafe pending:     yes; these changes are not on the shared volume yet".to_owned(),
        );
        add_action(&mut actions, UNPUBLISHED_ACTION);
    }

    lines.push(format!("Overall: {overall}"));
    if let Some(reason) = &overall_reason {
        lines.push(format!("  reason: {reason}"));
    }
    let (state, reason, action) = rolling_upgrade(
        Target::OldestSupported,
        local,
        shared,
        overall,
        overall_reason.as_deref(),
        redis,
    );
    lines.push(format!("Rolling upgrade: {state}"));
    lines.push(format!("  reason: {reason}"));
    lines.push(format!("  action: {action}"));
    lines.push(format!(
        "Schema action: {}",
        match shared.action {
            SchemaAction::None => "none",
            SchemaAction::Automatic => "automatic expansion on writable mount",
            SchemaAction::Explicit => "explicit mupdate required",
            SchemaAction::Blocked => "blocked",
        }
    ));
    let (state, reason, action) = rolling_upgrade(
        Target::Rollback028,
        local,
        shared,
        overall,
        overall_reason.as_deref(),
        redis,
    );
    lines.push(format!("Rollback to 0.2.8: {state}"));
    lines.push(format!("  reason: {reason}"));
    lines.push(format!("  action: {action}"));
    lines.push("Actions".to_owned());
    if actions.is_empty() {
        lines.push("  none".to_owned());
    }
    for action in &actions {
        lines.push(format!("  - {action}"));
    }
    lines.join("\n") + "\n"
}

/// Local-only lines for `studiofs status`: no PostgreSQL or object-store call.
pub(crate) fn format_local_status(
    client: &ClientCapabilities,
    volume: &str,
    local_format: u16,
    unpublished_events: u64,
) -> Vec<String> {
    let range = client.volume_format;
    let format = if range.supports(local_format) {
        format!(
            "{local_format} (this client supports {}..={})",
            range.min_supported, range.current
        )
    } else {
        format!(
            "{local_format} (outside this client's range {}..={})",
            range.min_supported, range.current
        )
    };
    vec![
        format!("  Volume format:       {format}"),
        format!("  Unpublished events:  {unpublished_events}"),
        format!("  Shared check:        run `studiofs compatibility {volume}`"),
    ]
}

/// Probed server facts plus the mount admission verdict derived from them.
pub(crate) type RedisServerProbe =
    RedisTransportResult<(RedisServerFacts, RedisTransportResult<RedisAdmission>)>;

/// One bounded, non-admitting probe of the volume's Redis server. Never
/// called from `studiofs status` or the mounted I/O path.
pub(super) async fn probe_redis_server(url: &str) -> RedisServerProbe {
    let endpoint = RedisEndpoint::parse(url)?;
    let pool = RedisPool::lazy(endpoint.clone(), RedisPoolConfig::default())?;
    let facts = pool.probe_facts(&CancellationToken::new()).await?;
    let admission = evaluate_admission(&facts, &endpoint);
    Ok((facts, admission))
}

/// Redis server health lines. Prints no endpoint, DSN or server error text:
/// failures are reported by category with the action to take.
pub(crate) fn format_redis_server(probe: &RedisServerProbe) -> Vec<String> {
    // Server-supplied text (config values, reasons, ACL user) must not inject
    // terminal control sequences into the report.
    redis_server_lines(probe)
        .into_iter()
        .map(|line| {
            line.chars()
                .map(|c| if c.is_control() { '?' } else { c })
                .collect()
        })
        .collect()
}

fn redis_server_lines(probe: &RedisServerProbe) -> Vec<String> {
    let mut lines = vec!["Redis server".to_owned()];
    let (facts, admission) = match probe {
        Ok(probed) => probed,
        Err(error) => {
            // The server answered but refused a required probe (for example INFO).
            let (status, admission) = match error {
                RedisTransportError::Unsupported { .. } => (
                    "reachable".to_owned(),
                    format!("refused; {}", redis_failure(error)),
                ),
                _ => (redis_failure(error), "not evaluated".to_owned()),
            };
            lines.push(format!("  Status:           {status}"));
            lines.push(format!("  Admission:        {admission}"));
            return lines;
        }
    };
    let server = match (facts.kind, facts.version) {
        (RedisServerKind::Unknown, _) => "unknown (not Redis OSS or Valkey)".to_owned(),
        (kind, version) => {
            let name = if kind == RedisServerKind::Valkey {
                "Valkey"
            } else {
                "Redis OSS"
            };
            let version = version.map_or_else(
                || "version unknown".to_owned(),
                |(major, minor, patch)| format!("{major}.{minor}.{patch}"),
            );
            format!("{name} {version}")
        }
    };
    lines.push(format!("  Server:           {server}"));
    if facts.kind == RedisServerKind::Unknown {
        // The probe skips the optional INFO/CONFIG reads for an unknown server.
        lines.push("  AOF:              not probed".to_owned());
        lines.push("  maxmemory-policy: not probed".to_owned());
        lines.push("  Memory:           not probed".to_owned());
    } else {
        let aof = match facts.aof_enabled {
            Some(true) => "enabled",
            Some(false) => "disabled",
            None => "unknown (not readable)",
        };
        let fsync = facts.appendfsync.as_deref().unwrap_or("unknown");
        lines.push(format!("  AOF:              {aof}, appendfsync {fsync}"));
        lines.push(format!(
            "  maxmemory-policy: {}",
            facts.maxmemory_policy.as_deref().unwrap_or("unknown")
        ));
        let used = facts
            .used_memory
            .map_or_else(|| "unknown".to_owned(), super::utils::format_bytes);
        let max = match facts.maxmemory {
            Some(0) => "no limit".to_owned(),
            Some(max) => super::utils::format_bytes(max),
            None => "unknown".to_owned(),
        };
        lines.push(format!("  Memory:           {used} used / {max} max"));
    }
    lines.push(match admission {
        Ok(RedisAdmission::ReadWrite) => "  Admission:        read-write".to_owned(),
        Ok(RedisAdmission::ReadOnly { reason }) => {
            format!("  Admission:        read-only; {reason}")
        }
        Err(error) => format!("  Admission:        refused; {}", redis_failure(error)),
    });
    lines
}

/// Categorized, secret-free text for a failed probe.
fn redis_failure(error: &RedisTransportError) -> String {
    match error {
        // Every InvalidEndpoint message is a fixed string with no URL, host or password.
        RedisTransportError::InvalidEndpoint(reason) => {
            format!("invalid Redis endpoint in this volume's binding: {reason}")
        }
        // LOADING, BUSY and TRYAGAIN replies are classed as Unavailable too.
        RedisTransportError::Unavailable { .. } | RedisTransportError::Cancelled => {
            "unavailable or still loading; check that the server is running and reachable \
             from this computer, then retry"
                .to_owned()
        }
        RedisTransportError::Authentication { user, .. } => format!(
            "authentication refused for ACL user {user}; check the credentials in the volume binding"
        ),
        RedisTransportError::Unsupported { reason, .. } => reason.clone(),
        RedisTransportError::NotDispatched(inner) => redis_failure(inner),
        RedisTransportError::Server { .. } | RedisTransportError::NotDurable { .. } => {
            "the server returned an error to the health probe".to_owned()
        }
    }
}

impl CompatibilityArgs {
    pub(crate) fn dispatch(self) -> anyhow::Result<()> {
        let path =
            super::utils::get_default_meta_dir(&self.name)?.join(format!("{}.db", self.name));
        if !path.try_exists()? {
            bail!(
                "Local volume metadata is missing; run compatibility where this volume already has a local cache."
            );
        }
        if super::utils::active_mount_record_for_volume(&self.name)?.is_some() {
            bail!(MOUNTED_HERE);
        }
        let local = read_volume_facts(Some(&self.name), &path, self.cache_dir.as_deref())?;
        let binding = super::mupdate::shared_binding(&local.format, &self.name)?;
        let local = &local;
        let runtime = tokio::runtime::Runtime::new()?;
        // Printed first so a refused or unreachable server is explained even
        // when the shared report below cannot connect.
        let probe = local.format.metadata.redis.as_ref().map(|redis| {
            let probe = runtime.block_on(probe_redis_server(&redis.url));
            println!("{}\n", format_redis_server(&probe).join("\n"));
            probe
        });
        let report = runtime
            .block_on(async {
                tokio::time::timeout(Duration::from_secs(45), async {
                    let mut admin = binding.open_admin().await?;
                    let shared =
                        read_shared_facts(admin.as_mut(), binding.volume_id, &local.format, false)
                            .await;
                    admin.abort().await;
                    Ok::<_, anyhow::Error>(format_report(
                        &ClientCapabilities::for_backend(local.format.metadata.backend),
                        env!("STUDIOFS_BUILD_VERSION"),
                        local,
                        &shared?,
                        probe.as_ref(),
                    ))
                })
                .await
            })
            .context("Compatibility check timed out; nothing was changed")?
            .context("Compatibility check failed; nothing was changed")?;
        print!("{report}");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use studiofs_meta::client_sessions::SessionCapabilities;
    use studiofs_meta::schema::{FormatInfoDataStore, PostgresConfig};
    use studiofs_meta::version::POSTGRES_PAYLOAD_GC_SCHEMA;
    use studiofs_meta::volume_protocol::FeatureState;

    const FUTURE_WRITER: &str = "table.future_writer.v1";

    fn baseline_checkpoint() -> CheckpointDescriptor {
        VolumeRequirements::baseline()
            .checkpoint
            .expect("baseline checkpoint")
    }

    /// Local facts whose header carries a DSN password and S3 keys, so every
    /// report test also proves they never reach the output.
    fn local_facts(format_version: u16, state: CutoverLocalState) -> LocalFacts {
        let mut format = FormatInfo::new(
            "secret-test".to_owned(),
            uuid::Uuid::new_v4().to_string(),
            FormatInfoDataStore {
                endpoint: "http://127.0.0.1:9000".to_owned(),
                bucket: "bucket".to_owned(),
                access_key: "AKIASECRETACCESS".to_owned(),
                secret_key: "S3SECRETKEYVALUE".to_owned(),
                region: "us-east-1".to_owned(),
            },
            1,
        )
        .expect("format info");
        format.format_version = format_version;
        format.metadata.backend = MetadataBackend::Postgres;
        format.metadata.postgres = Some(PostgresConfig {
            url: "postgres://studiofs:DSNPASSWORD@127.0.0.1:5432/db".to_owned(),
            volume_id: 1,
        });
        let stores = if format_version == CURRENT_FORMAT_VERSION {
            BTreeMap::from([(
                LOCAL_METADATA_LAYOUT.name.to_owned(),
                LOCAL_METADATA_LAYOUT.current,
            )])
        } else {
            BTreeMap::new()
        };
        LocalFacts {
            format,
            state,
            stores,
            cache: Some((0, 0)),
            staging_clear: true,
            last_cache: Some(true),
        }
    }

    fn report(local: &LocalFacts, shared: &SharedFacts) -> String {
        let client = ClientCapabilities::for_backend(local.format.metadata.backend);
        let probe = (local.format.metadata.backend == MetadataBackend::RedisCompatible)
            .then(|| evaluated(redis_facts()));
        let report = format_report(&client, "0.2.5", local, shared, probe.as_ref());
        for secret in [
            "DSNPASSWORD",
            "S3SECRETKEYVALUE",
            "AKIASECRETACCESS",
            "postgres://",
        ] {
            assert!(!report.contains(secret), "{secret} leaked:\n{report}");
        }
        report
    }

    fn healthy_shared() -> SharedFacts {
        SharedFacts {
            recorded: vec![SchemaComponentRecord {
                component: POSTGRES_PAYLOAD_GC_SCHEMA.name.to_owned(),
                version: i32::from(POSTGRES_PAYLOAD_GC_SCHEMA.current),
            }],
            action: SchemaAction::None,
            pending: Vec::new(),
            schema_newer: None,
            shared_format: Some(CURRENT_FORMAT_VERSION),
            remote_head: Some(10),
            policy: SharedPolicy::Read {
                policy: VolumeProtocol::baseline(),
                checkpoints: vec![baseline_checkpoint()],
            },
            sessions: Some(Vec::new()),
        }
    }

    fn read_policy(policy: VolumeProtocol, checkpoints: Vec<CheckpointDescriptor>) -> SharedPolicy {
        SharedPolicy::Read {
            policy,
            checkpoints,
        }
    }

    fn session(id: &str, policy_epoch: i64, active: bool) -> ClientSession {
        let client = ClientCapabilities::current();
        let now = jiff::Timestamp::now();
        ClientSession {
            session_id: uuid::Uuid::parse_str(id).unwrap(),
            build: "0.2.5".to_owned(),
            capabilities: SessionCapabilities {
                volume_format_min: 7,
                volume_format_max: 7,
                write_requirement_max: 1,
                read: client.read.iter().map(|name| (*name).to_owned()).collect(),
                write: client.write.iter().map(|name| (*name).to_owned()).collect(),
                maintain: client
                    .maintain
                    .iter()
                    .map(|name| (*name).to_owned())
                    .collect(),
            },
            policy_epoch,
            fencing_token: 1,
            heartbeat_at: now,
            lease_expires_at: now + jiff::SignedDuration::from_secs(60),
            active,
        }
    }

    /// Policy whose write set names a capability neither this client nor the
    /// sessions declare.
    fn blocked_shared() -> SharedFacts {
        let mut policy = VolumeProtocol::baseline();
        policy.epoch = 3;
        policy.requirements.write.insert(FUTURE_WRITER.to_owned());
        policy
            .requirements
            .features
            .insert(FUTURE_WRITER.to_owned(), FeatureState::Required);
        SharedFacts {
            policy: read_policy(policy, vec![baseline_checkpoint()]),
            sessions: Some(vec![
                session("3f2a9c1e-0000-4000-8000-000000000001", 1, true),
                session("5b7d0a42-0000-4000-8000-000000000002", 2, false),
            ]),
            ..healthy_shared()
        }
    }

    #[test]
    fn compatibility_report_checks_oldest_supported_profile_without_sessions() {
        use studiofs_meta::compat::CAP_EVENT_REPLACE_BASE_SLICES_V1 as TAG_23;
        let mut local = local_facts(
            CURRENT_FORMAT_VERSION,
            CutoverLocalState {
                local_version: Some(10),
                unpublished_events: 0,
            },
        );
        for (backend, profile) in [
            (MetadataBackend::Postgres, "0.2.5"),
            (MetadataBackend::RedisCompatible, "0.2.7"),
        ] {
            local.format.metadata.backend = backend;
            let mut shared = healthy_shared();
            let clean = report(&local, &shared);
            assert!(
                clean.contains(&format!("Rolling upgrade: ready\n  reason: {profile}")),
                "{clean}"
            );
            let mut policy = VolumeProtocol::baseline();
            policy.requirements.read.insert(TAG_23.to_owned());
            policy
                .requirements
                .features
                .insert(TAG_23.to_owned(), FeatureState::Required);
            shared.policy = read_policy(policy, vec![baseline_checkpoint()]);
            let text = report(&local, &shared);
            assert!(text.contains("Rollback to 0.2.8: ready"), "{text}");
            assert!(text.contains("Overall: compatible_rw"), "{text}");
            if backend == MetadataBackend::Postgres {
                assert!(
                    text.contains("Rolling upgrade: blocked\n  reason: 0.2.5: event_kind_unknown"),
                    "{text}"
                );
            } else {
                assert!(text.contains("Rolling upgrade: ready"), "{text}");
            }
        }
    }

    #[test]
    fn compatibility_report_reads_only_selected_stopped_cache() {
        use studiofs_meta::MetaFormat;
        let dir = studiofs_test_support::workspace_target_tempdir("compat-cache-");
        let path = dir.path().join("volume.db");
        let format = local_facts(CURRENT_FORMAT_VERSION, CutoverLocalState::default()).format;
        RedbMetaEngine::open(&path)
            .unwrap()
            .set_format_info(&format)
            .unwrap();
        let cache = dir.path().join("custom");
        let layout = LocalPayloadLayout::from_cache_root(cache.join(&format.uuid));
        let inspect = || read_local_facts(&path, Some(&cache)).unwrap();
        assert_eq!(inspect().cache, None);
        assert!(!cache.exists());
        layout.provision().unwrap();
        drop(CacheIndex::open(&layout.redb_index_path).unwrap());
        let facts = inspect();
        assert_eq!(facts.cache, Some((0, 0)));
        assert!(facts.staging_clear);
        let shard = layout.upload_stage_objects_dir.join("ab/cd");
        std::fs::create_dir_all(&shard).unwrap();
        assert!(inspect().staging_clear);
        std::fs::write(shard.join("payload"), b"pending").unwrap();
        assert!(!inspect().staging_clear);
        assert!(shard.exists());
    }

    #[test]
    fn rollback_to_028_requires_the_last_writable_cache_in_both_reports() {
        use studiofs_meta::{MetaFormat, engine::MetaEngineCore};
        let dir = studiofs_test_support::workspace_target_tempdir("rollback-cache-");
        let path = dir.path().join("volume.db");
        let format = local_facts(CURRENT_FORMAT_VERSION, CutoverLocalState::default()).format;
        let engine = RedbMetaEngine::open(&path).unwrap();
        engine.set_format_info(&format).unwrap();
        drop(engine);
        let [clean, dirty] = ["clean", "dirty"].map(|name| {
            let cache = dir.path().join(name);
            let layout = LocalPayloadLayout::from_cache_root(cache.join(&format.uuid));
            layout.provision().unwrap();
            drop(CacheIndex::open(&layout.redb_index_path).unwrap());
            (cache, layout)
        });
        std::fs::create_dir_all(&dirty.1.upload_stage_objects_dir).unwrap();
        std::fs::write(dirty.1.upload_stage_objects_dir.join("pending"), b"x").unwrap();
        let verify = |cache: &Path, rolling: &str, rollback: &str| {
            let local = read_local_facts(&path, Some(cache)).unwrap();
            let shared = healthy_shared();
            for text in [
                report(&local, &shared),
                super::super::mupdate::render_dry_run(&local, &shared, None, false),
            ] {
                assert!(
                    text.contains(&format!("Rolling upgrade: {rolling}")),
                    "{text}"
                );
                assert!(
                    text.contains(&format!("Rollback to 0.2.8: {rollback}")),
                    "{text}"
                );
            }
        };
        let record = |cache: &Path| {
            let root = cache.join(&format.uuid).canonicalize().unwrap();
            RedbMetaEngine::open(&path)
                .unwrap()
                .record_payload_root(root.to_str().unwrap())
                .unwrap();
        };
        verify(
            &clean.0,
            "ready",
            "unknown\n  reason: last_cache_unverified",
        );
        record(&dirty.0);
        let other = "blocked\n  reason: cache_not_last_used";
        verify(&clean.0, other, other);
        let staged = "unknown\n  reason: staged_payloads_unchecked";
        verify(&dirty.0, staged, staged);
        record(&clean.0);
        verify(&clean.0, "ready", "ready");
    }

    #[test]
    fn compatibility_report_bounds_empty_upload_shards_across_branches() {
        let dir = studiofs_test_support::workspace_target_tempdir("compat-shards-");
        for shard in ["ab/cd", "ef/01"] {
            std::fs::create_dir_all(dir.path().join(shard)).unwrap();
        }
        let mut local = local_facts(
            CURRENT_FORMAT_VERSION,
            CutoverLocalState {
                local_version: Some(10),
                unpublished_events: 0,
            },
        );
        local.staging_clear = upload_stage_clear(dir.path(), 4);
        assert!(report(&local, &healthy_shared()).contains("Rolling upgrade: ready"));
        local.staging_clear = upload_stage_clear(dir.path(), 3);
        assert!(
            report(&local, &healthy_shared())
                .contains("Rolling upgrade: unknown\n  reason: staged_payloads_unchecked")
        );
    }

    #[test]
    fn rollback_to_028_requires_known_local_and_shared_state() {
        let mut local = local_facts(
            7,
            CutoverLocalState {
                local_version: Some(10),
                unpublished_events: 0,
            },
        );
        let mut shared = healthy_shared();
        local.stores.clear();
        assert!(report(&local, &shared).contains("Rollback to 0.2.8: unknown"));
        local.stores.insert(LOCAL_METADATA_LAYOUT.name.into(), 7);
        assert!(report(&local, &shared).contains("Rollback to 0.2.8: blocked"));
        local.stores.insert(LOCAL_METADATA_LAYOUT.name.into(), 6);
        shared.action = SchemaAction::Blocked;
        let text = report(&local, &shared);
        for target in ["Rolling upgrade", "Rollback to 0.2.8"] {
            assert!(text.contains(&format!("{target}: unknown\n  reason: schema_history_unverified\n  action: {SCHEMA_HISTORY_ACTION}")), "{text}");
        }
        assert!(text.contains(&format!("  - {SCHEMA_HISTORY_ACTION}")));
        assert!(!text.contains(UNKNOWN_ACTION));
        shared.action = SchemaAction::None;
        let mut policy = VolumeProtocol::baseline();
        policy.write_requirement = 2;
        shared.policy = read_policy(policy, vec![baseline_checkpoint()]);
        assert!(report(&local, &shared).contains("Rollback to 0.2.8: blocked"));
        shared.policy = read_policy(VolumeProtocol::baseline(), vec![]);
        assert!(report(&local, &shared).contains("Rollback to 0.2.8: unknown"));
    }

    #[test]
    fn compatibility_report_checks_schema_cache_and_missing_evidence() {
        let mut local = local_facts(
            CURRENT_FORMAT_VERSION,
            CutoverLocalState {
                local_version: Some(10),
                unpublished_events: 0,
            },
        );
        let mut shared = healthy_shared();
        shared.pending.push("core".into());
        shared.action = SchemaAction::Automatic;
        let automatic = report(&local, &shared);
        assert!(
            automatic.contains("Rolling upgrade: ready")
                && automatic.contains("Schema action: automatic"),
            "{automatic}"
        );
        shared.action = SchemaAction::Explicit;
        shared.policy = SharedPolicy::NotRead;
        let text = report(&local, &shared);
        assert!(
            text.contains("Overall: unknown")
                && text.contains("Rolling upgrade: blocked\n  reason: schema_migrations_pending")
                && text.contains("publication  not evaluated"),
            "{text}"
        );
        let mut shared = healthy_shared();
        for (cache, staging, reason) in [
            (None, true, "unknown\n  reason: cache_counters_unchecked"),
            (Some((1, 0)), true, "blocked\n  reason: dirty_cache"),
            (Some((0, 1)), true, "blocked\n  reason: dirty_cache"),
            (
                Some((0, 0)),
                false,
                "unknown\n  reason: staged_payloads_unchecked",
            ),
        ] {
            local.cache = cache;
            local.staging_clear = staging;
            let text = report(&local, &shared);
            assert!(
                text.contains(&format!("Rolling upgrade: {reason}"))
                    && text.contains(&format!("Rollback to 0.2.8: {reason}")),
                "{text}"
            );
        }
        local.staging_clear = true;
        local.state.unpublished_events = 1;
        assert!(report(&local, &shared).contains("blocked\n  reason: unpublished_events"));
        local.state.unpublished_events = 0;
        shared.sessions = None;
        assert!(report(&local, &shared).contains("unknown\n  reason: sessions_unchecked"));
        shared.sessions = Some(vec![]);
        shared.policy = read_policy(VolumeProtocol::baseline(), vec![]);
        assert!(
            report(&local, &shared).contains("unknown\n  reason: compatible_checkpoint_missing")
        );
        local.stores.insert(
            studiofs_meta::compat::LOCAL_PAYLOAD_INDEX_FORMAT
                .name
                .to_owned(),
            3,
        );
        assert!(
            report(&local, &shared)
                .contains("Overall: upgrade_required\n  reason: local_format_newer")
        );
    }

    #[test]
    fn compatibility_report_distinguishes_maintenance_and_write_refusals() {
        let local = local_facts(
            CURRENT_FORMAT_VERSION,
            CutoverLocalState {
                local_version: Some(10),
                unpublished_events: 0,
            },
        );
        let mut shared = healthy_shared();
        let mut policy = VolumeProtocol::baseline();
        policy
            .requirements
            .maintain
            .insert("maintenance.future".into());
        policy
            .requirements
            .features
            .insert("maintenance.future".into(), FeatureState::Required);
        shared.policy = read_policy(policy.clone(), vec![baseline_checkpoint()]);
        let text = report(&local, &shared);
        assert!(
            text.contains("Overall: compatible_rw")
                && text.contains("maintenance  blocked")
                && text.contains("Rolling upgrade: ready"),
            "{text}"
        );
        policy.write_requirement = studiofs_meta::version::SHARED_WRITE_REQUIREMENT.current + 1;
        shared.policy = read_policy(policy, vec![baseline_checkpoint()]);
        let text = report(&local, &shared);
        assert!(
            text.contains("Overall: compatible_ro\n  reason: write_requirement_newer")
                && text.contains("Rolling upgrade: blocked"),
            "{text}"
        );
    }

    #[test]
    fn compatibility_report_marks_a_healthy_volume_read_write() {
        let report = report(
            &local_facts(CURRENT_FORMAT_VERSION, CutoverLocalState::default()),
            &healthy_shared(),
        );
        assert!(report.contains("Overall: compatible_rw"), "{report}");
        assert!(report.contains("  publication  allowed"), "{report}");
        assert!(report.contains("Actions\n  none"), "{report}");
    }

    #[test]
    fn compatibility_report_evaluates_a_redis_volume_policy() {
        let mut local = local_facts(CURRENT_FORMAT_VERSION, CutoverLocalState::default());
        local.format.metadata.backend = MetadataBackend::RedisCompatible;
        let shared = SharedFacts {
            recorded: studiofs_meta::compat::shared_schema_components(
                MetadataBackend::RedisCompatible,
            )
            .iter()
            .map(|component| SchemaComponentRecord {
                component: component.name.to_owned(),
                version: i32::from(component.current),
            })
            .collect(),
            ..healthy_shared()
        };
        let report = report(&local, &shared);
        assert!(report.contains("Overall: compatible_rw"), "{report}");
        assert!(report.contains("  publication  allowed"), "{report}");
    }

    fn check_recovery_commands(text: &str, historical: bool) {
        let mut count = 0;
        for command in text.split('`').skip(1).step_by(2) {
            let Some(args) = command.strip_prefix("studiofs ") else {
                continue;
            };
            if !args.starts_with("mupdate") && !args.starts_with("upgrade") {
                continue;
            }
            count += 1;
            let args = args.replace("<volume>", "example");
            let argv: Vec<_> = args.split_whitespace().collect();
            let parsed = super::super::parse_for_test(&argv);
            if historical {
                assert!(text.contains("0.2.5 binary"), "{text}");
                assert_eq!(argv, ["upgrade", "example", "--dry-run"]);
                // The current CLI must reject the published 0.2.5 syntax.
                assert!(parsed.is_err());
            } else {
                let super::super::Commands::Mupdate(args) = parsed.unwrap().command else {
                    panic!("wrong recovery command: {command}");
                };
                assert_eq!(args.name, "example");
                assert!(args.dry_run);
            }
        }
        assert!(count > 0, "{text}");
    }

    #[test]
    fn metadata_recovery_actions_parse_as_dry_runs() {
        for reason in [
            ReasonCode::SchemaComponentMissing,
            ReasonCode::SchemaComponentOutdated,
            ReasonCode::LocalFormatOutdated,
        ] {
            check_recovery_commands(reason.action(), false);
        }
        check_recovery_commands(&MetaError::NeedsMigration { found: 6 }.to_string(), true);
        check_recovery_commands(&MetaError::LocalAdoptionPending.to_string(), false);
        check_recovery_commands(
            &MetaError::SchemaMigrationPending {
                component: "core",
                version: 2,
                name: "example",
                phase: "backfill",
            }
            .to_string(),
            false,
        );
        check_recovery_commands(
            &studiofs_meta::UpgradeRequiredReason::LocalRedbUpgradePending.to_string(),
            false,
        );
    }

    #[test]
    fn compatibility_report_keeps_redis_volume_unknown_while_schema_is_pending() {
        let mut local = local_facts(CURRENT_FORMAT_VERSION, CutoverLocalState::default());
        local.format.metadata.backend = MetadataBackend::RedisCompatible;
        let shared = SharedFacts {
            action: SchemaAction::Explicit,
            pending: vec!["studiofs_meta_v1 layout".to_owned()],
            policy: SharedPolicy::NotRead,
            ..healthy_shared()
        };
        let report = report(&local, &shared);
        assert!(
            report.contains("Overall: unknown\n  reason: schema_migrations_pending"),
            "{report}"
        );
        assert!(!report.contains("compatible_rw"), "{report}");
        assert!(report.contains("  publication  not evaluated"), "{report}");
        assert!(report.contains(SCHEMA_ACTION), "{report}");
        check_recovery_commands(&report, false);
    }

    #[test]
    fn compatibility_report_explains_blocked_publication_session_and_local_work() {
        let local = local_facts(
            CURRENT_FORMAT_VERSION,
            CutoverLocalState {
                unpublished_events: 2,
                local_version: Some(8),
            },
        );
        let report = report(&local, &blocked_shared());
        let layout = LOCAL_METADATA_LAYOUT.current;
        let expected = format!(
            "\
Client
  Build:              0.2.5
  Volume format:      7..=7
  Write requirement:  up to 2
Volume
  Local format:       7
  Shared format:      7
  Policy:             epoch 3, write requirement 1 (publishes up to 2)
Operations
  bootstrap    allowed
  replay       allowed
  publication  blocked: write_capability_missing (table.future_writer.v1) — upgrade StudioFS to a release that supports this volume
  checkpoint   blocked: write_capability_missing (table.future_writer.v1) — upgrade StudioFS to a release that supports this volume
  maintenance  allowed
Sessions
  active 1, expired 1
  3f2a9c1e build 0.2.5 epoch 1: missing capabilities: write:table.future_writer.v1 — upgrade or unmount that client
  5b7d0a42 build 0.2.5 epoch 2: expired
Local
  Layout:             {layout}
  Unpublished events: 2
  Local version:      8 (shared head 10)
  Dirty bytes:        0
  Pending uploads:    0
  Unsafe pending:     yes; these changes are not on the shared volume yet
Overall: compatible_ro
  reason: write_capability_missing (table.future_writer.v1)
Rolling upgrade: blocked
  reason: write_capability_missing (table.future_writer.v1)
  action: resolve the reported compatibility refusal before upgrading
Schema action: none
Rollback to 0.2.8: blocked
  reason: write_capability_missing (table.future_writer.v1)
  action: keep a compatible binary and preserve the cache
Actions
  - upgrade StudioFS to a release that supports this volume
  - upgrade or unmount that client
  - do not reinitialize or clear this cache; mount it with a compatible release so it publishes, or keep it until upgraded
"
        );
        assert_eq!(report, expected);
    }

    #[test]
    fn compatibility_report_lets_a_capable_stale_session_refresh_itself() {
        let mut policy = VolumeProtocol::baseline();
        policy.epoch = 3;
        let shared = SharedFacts {
            policy: read_policy(policy, vec![baseline_checkpoint()]),
            sessions: Some(vec![session(
                "3f2a9c1e-0000-4000-8000-000000000001",
                1,
                true,
            )]),
            ..healthy_shared()
        };
        let report = report(
            &local_facts(CURRENT_FORMAT_VERSION, CutoverLocalState::default()),
            &shared,
        );
        assert!(
            report.contains("epoch 1: stale epoch (current 3); refreshes on its next heartbeat"),
            "{report}"
        );
        assert!(report.contains("Actions\n  none"), "{report}");
    }

    #[test]
    fn compatibility_report_refuses_bootstrap_only_when_no_checkpoint_decodes() {
        let newer = CheckpointDescriptor {
            format: u16::MAX,
            schema: u16::MAX,
        };
        let local = local_facts(CURRENT_FORMAT_VERSION, CutoverLocalState::default());
        let mut shared = healthy_shared();
        shared.policy = read_policy(
            VolumeProtocol::baseline(),
            vec![newer, baseline_checkpoint()],
        );
        let text = report(&local, &shared);
        assert!(text.contains("  bootstrap    allowed"), "{text}");
        shared.policy = read_policy(VolumeProtocol::baseline(), vec![newer]);
        let text = report(&local, &shared);
        assert!(
            text.contains("  bootstrap    blocked: checkpoint_format_newer"),
            "{text}"
        );
        assert!(text.contains("Overall: upgrade_required"), "{text}");
    }

    #[test]
    fn compatibility_report_asks_for_upgrade_before_adopting_format_five_or_six() {
        for format in [5, 6] {
            let shared = SharedFacts {
                recorded: Vec::new(),
                shared_format: Some(format),
                action: SchemaAction::Explicit,
                pending: vec!["baseline".to_owned()],
                policy: SharedPolicy::NotRead,
                ..healthy_shared()
            };
            let text = report(&local_facts(format, CutoverLocalState::default()), &shared);
            check_recovery_commands(&text, true);
            assert!(
                text.contains("Overall: needs_migration\n  reason: volume_format_needs_migration"),
                "{text}"
            );
            assert!(
                text.contains(ReasonCode::VolumeFormatNeedsMigration.action()),
                "{text}"
            );
        }
    }

    #[test]
    fn compatibility_report_asks_this_cache_to_upgrade_after_shared_adoption() {
        let text = report(
            &local_facts(6, CutoverLocalState::default()),
            &healthy_shared(),
        );
        assert!(
            text.contains("Overall: needs_migration\n  reason: local_format_outdated (format 6)"),
            "{text}"
        );
        assert!(
            text.contains(ReasonCode::VolumeFormatNeedsMigration.action()),
            "{text}"
        );
    }

    #[test]
    fn compatibility_report_names_newer_missing_and_unknown_volumes() {
        let local = local_facts(CURRENT_FORMAT_VERSION, CutoverLocalState::default());
        let newer = SharedFacts {
            policy: SharedPolicy::Newer("volume write requirement is 9".to_owned()),
            ..healthy_shared()
        };
        let text = report(&local, &newer);
        assert!(
            text.contains("Overall: upgrade_required\n  reason: volume write requirement is 9"),
            "{text}"
        );
        assert!(
            text.contains("  bootstrap    not evaluated; see Overall"),
            "{text}"
        );

        let schema_newer = SharedFacts {
            schema_newer: Some("schema component `core` is newer".to_owned()),
            policy: SharedPolicy::NotRead,
            ..healthy_shared()
        };
        let text = report(&local, &schema_newer);
        assert!(text.contains("Overall: upgrade_required"), "{text}");

        let missing = SharedFacts {
            policy: SharedPolicy::Missing,
            ..healthy_shared()
        };
        let text = report(&local, &missing);
        assert!(
            text.contains("Overall: incompatible\n  reason: volume_policy_missing"),
            "{text}"
        );
        assert!(text.contains(MISSING_POLICY_ACTION), "{text}");

        let unknown = SharedFacts {
            shared_format: None,
            remote_head: None,
            policy: SharedPolicy::NotRead,
            ..healthy_shared()
        };
        let text = report(&local, &unknown);
        assert!(text.contains("Overall: unknown"), "{text}");
        assert!(text.contains(UNKNOWN_ACTION), "{text}");
    }

    /// The published 0.2.4 cache is format 6, which the strict layout reader refuses.
    #[test]
    fn read_local_facts_accepts_a_published_format_six_cache() {
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../studiofs-meta/tests/fixtures/published-v0.2.4/local-cache.redb");
        let dir = studiofs_test_support::workspace_target_tempdir("compatibility-format6-");
        let path = dir.path().join("cache.redb");
        studiofs_test_support::copy_file_contents(&fixture, &path).expect("copy fixture");
        let local = read_local_facts(&path, None).expect("format-6 cache is readable");
        assert_eq!(local.format.format_version, 6);
        assert!(local.stores.is_empty());
        let shared = SharedFacts {
            shared_format: Some(6),
            policy: SharedPolicy::NotRead,
            ..healthy_shared()
        };
        let text = report(&local, &shared);
        assert!(text.contains("Overall: needs_migration"), "{text}");
    }

    #[test]
    fn compatibility_subcommand_parses_one_volume() {
        let parsed =
            super::super::parse_for_test(&["compatibility", "volume", "--cache-dir", "cache"])
                .unwrap();
        match parsed.command {
            super::super::Commands::Compatibility(args) => {
                assert_eq!(args.name, "volume");
                assert_eq!(args.cache_dir.as_deref(), Some(Path::new("cache")));
            }
            other => panic!("expected Compatibility command, got {other:?}"),
        }
        assert!(super::super::parse_for_test(&["compatibility"]).is_err());
        assert!(super::super::parse_for_test(&["compatibility", "one", "two"]).is_err());
    }

    fn redis_lines(probe: &RedisServerProbe) -> String {
        let text = format_redis_server(probe).join("\n");
        for secret in ["REDISPASSWORD", "redis://", "rediss://", "10.0.0.7"] {
            assert!(!text.contains(secret), "{secret} leaked:\n{text}");
        }
        text
    }

    fn redis_facts() -> RedisServerFacts {
        RedisServerFacts {
            kind: RedisServerKind::Valkey,
            version: Some((9, 2, 1)),
            mode: Some("standalone".to_owned()),
            aof_enabled: Some(true),
            appendfsync: Some("always".to_owned()),
            no_appendfsync_on_rewrite: Some("no".to_owned()),
            maxmemory_policy: Some("noeviction".to_owned()),
            used_memory: Some(3 * 1024 * 1024),
            maxmemory: Some(512 * 1024 * 1024),
        }
    }

    fn evaluated(facts: RedisServerFacts) -> RedisServerProbe {
        let endpoint = RedisEndpoint::parse("redis://studiofs:REDISPASSWORD@10.0.0.7:6379/0")
            .expect("test endpoint parses");
        let admission = evaluate_admission(&facts, &endpoint);
        Ok((facts, admission))
    }

    fn redis_rolling_report(probe: Option<&RedisServerProbe>, unpublished_events: u64) -> String {
        let mut local = local_facts(
            CURRENT_FORMAT_VERSION,
            CutoverLocalState {
                local_version: Some(10),
                unpublished_events,
            },
        );
        local.format.metadata.backend = MetadataBackend::RedisCompatible;
        let client = ClientCapabilities::for_backend(local.format.metadata.backend);
        let report = format_report(&client, "0.3.0", &local, &healthy_shared(), probe);
        assert!(!report.contains("redis://") && !report.contains("REDISPASSWORD"));
        report
    }

    #[test]
    fn compatibility_report_requires_redis_write_admission() {
        let ready = evaluated(redis_facts());
        let read_only = evaluated(RedisServerFacts {
            maxmemory_policy: None,
            ..redis_facts()
        });
        let refused = evaluated(RedisServerFacts {
            aof_enabled: Some(false),
            ..redis_facts()
        });
        let unidentified = evaluated(RedisServerFacts {
            kind: RedisServerKind::Unknown,
            ..redis_facts()
        });
        for (probe, expected) in [
            (Some(&ready), "ready"),
            (
                Some(&read_only),
                "blocked\n  reason: redis_server_read_only",
            ),
            (
                Some(&refused),
                "blocked\n  reason: redis_server_unsupported",
            ),
            (
                Some(&unidentified),
                "unknown\n  reason: redis_admission_unchecked",
            ),
            (None, "unknown\n  reason: redis_admission_unchecked"),
        ] {
            let text = redis_rolling_report(probe, 0);
            assert!(
                text.contains(&format!("Rolling upgrade: {expected}")),
                "{text}"
            );
        }
        assert!(redis_rolling_report(None, 1).contains("blocked\n  reason: unpublished_events"));
    }

    #[test]
    fn redis_server_report_shows_a_healthy_server() {
        let text = redis_lines(&evaluated(redis_facts()));
        assert_eq!(
            text,
            "Redis server\n  \
             Server:           Valkey 9.2.1\n  \
             AOF:              enabled, appendfsync always\n  \
             maxmemory-policy: noeviction\n  \
             Memory:           3.0MiB used / 512.0MiB max\n  \
             Admission:        read-write"
        );
    }

    #[test]
    fn redis_server_report_replaces_control_characters_from_the_server() {
        let text = redis_lines(&evaluated(RedisServerFacts {
            appendfsync: Some("always\u{1b}[2J\nAdmission: read-write".to_owned()),
            ..redis_facts()
        }));
        assert!(!text.contains('\u{1b}'), "{text}");
        assert!(
            text.contains("appendfsync always?[2J?Admission: read-write"),
            "{text}"
        );
    }

    #[test]
    fn redis_server_report_explains_a_misconfigured_server() {
        let text = redis_lines(&evaluated(RedisServerFacts {
            aof_enabled: Some(false),
            maxmemory_policy: Some("allkeys-lru".to_owned()),
            maxmemory: Some(0),
            ..redis_facts()
        }));
        assert!(text.contains("AOF:              disabled"), "{text}");
        assert!(text.contains("maxmemory-policy: allkeys-lru"), "{text}");
        assert!(text.contains("/ no limit max"), "{text}");
        assert!(
            text.contains("Admission:        refused; AOF is disabled; set appendonly yes"),
            "{text}"
        );

        let text = redis_lines(&evaluated(RedisServerFacts {
            maxmemory_policy: Some("allkeys-lru".to_owned()),
            ..redis_facts()
        }));
        assert!(
            text.contains(
                "refused; maxmemory-policy is allkeys-lru; set maxmemory-policy noeviction"
            ),
            "{text}"
        );
    }

    #[test]
    fn redis_server_report_categorizes_an_unreachable_server() {
        let unreachable: RedisServerProbe = Err(RedisTransportError::NotDispatched(Box::new(
            RedisTransportError::Unavailable {
                endpoint: "redis://studiofs@10.0.0.7:6379/0".to_owned(),
                detail: studiofs_meta::shared_metadata::error::RedactedBackendMessage::new(
                    "connection refused by 10.0.0.7",
                ),
            },
        )));
        assert!(redis_rolling_report(Some(&unreachable), 0).contains("Rolling upgrade: unknown"));
        let text = redis_lines(&unreachable);
        assert_eq!(
            text,
            "Redis server\n  \
             Status:           unavailable or still loading; check that the server is running and reachable from this computer, then retry\n  \
             Admission:        not evaluated"
        );

        let ca_file: RedisServerProbe = Err(RedisTransportError::InvalidEndpoint(
            "tls_ca_file is missing, unreadable, or holds no valid PEM certificate".to_owned(),
        ));
        assert!(
            redis_lines(&ca_file).contains("binding: tls_ca_file is missing"),
            "{}",
            redis_lines(&ca_file)
        );

        let auth: RedisServerProbe = Err(RedisTransportError::Authentication {
            endpoint: "redis://studiofs@10.0.0.7:6379/0".to_owned(),
            user: "studiofs".to_owned(),
        });
        assert!(redis_rolling_report(Some(&auth), 0).contains("Rolling upgrade: unknown"));
        assert!(redis_lines(&auth).contains("authentication refused for ACL user studiofs"));
    }

    #[test]
    fn redis_server_report_refuses_admission_when_info_is_blocked() {
        let blocked: RedisServerProbe = Err(RedisTransportError::Unsupported {
            endpoint: "redis://studiofs@10.0.0.7:6379/0".to_owned(),
            reason: "cannot identify server: grant INFO to the ACL user".to_owned(),
        });
        assert!(redis_rolling_report(Some(&blocked), 0).contains("Rolling upgrade: blocked"));
        assert_eq!(
            redis_lines(&blocked),
            "Redis server\n  \
             Status:           reachable\n  \
             Admission:        refused; cannot identify server: grant INFO to the ACL user"
        );
    }

    #[test]
    fn redis_server_report_marks_unknown_server_facts_not_probed() {
        let text = redis_lines(&evaluated(RedisServerFacts {
            kind: RedisServerKind::Unknown,
            version: None,
            aof_enabled: None,
            appendfsync: None,
            maxmemory_policy: None,
            used_memory: None,
            maxmemory: None,
            ..redis_facts()
        }));
        assert!(text.contains("AOF:              not probed"), "{text}");
        assert!(text.contains("maxmemory-policy: not probed"), "{text}");
        assert!(
            text.contains("Admission:        refused; cannot identify"),
            "{text}"
        );
    }

    #[test]
    fn status_local_compatibility_lines_point_at_the_shared_check() {
        let client = ClientCapabilities::current();
        let supported = format_local_status(&client, "vol", 7, 2);
        assert_eq!(
            supported,
            [
                "  Volume format:       7 (this client supports 7..=7)",
                "  Unpublished events:  2",
                "  Shared check:        run `studiofs compatibility vol`",
            ]
        );
        let outside = format_local_status(&client, "vol", 5, 0);
        assert!(
            outside[0].contains("outside this client's range 7..=7"),
            "{outside:?}"
        );
    }
}
