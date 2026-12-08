//! Redis implementation of the backend-neutral CLI administration port
//! [`SharedMetadataAdminBackend`](crate::shared_metadata::admin::SharedMetadataAdminBackend) (SFS-1048).
//!
//! Each method delegates to an existing Redis engine helper. Operations with no
//! helper yet, such as dump/load, fail closed with a typed [`MetaError::Storage`](crate::engine::MetaError::Storage)
//! that names the gap instead of inventing protocol.
//!
//! Volume creation spans three trait calls on one session: `create_volume`
//! allocates the ID and keeps the pending init here, then
//! `seed_initial_metadata_state` initializes the volume under that ID.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use crate::client_sessions::ClientSession;
use crate::compat::ClientCapabilities;
use crate::engine::{BootstrapCheckpointDescriptor, CheckpointEncoding, MetaError, MetaResult};
use crate::schema::FormatInfo;
use crate::shared_metadata::admin::{
    AdminFuture, DESTROY_CLAIM_TTL, DestroyTarget, SchemaComponentRecord, SharedAdminError,
    SharedMetadataAdminBackend, SharedSchemaStatus, SharedVolumeExport, SharedVolumeHead,
    SharedVolumeRestore, VolumeDestroyStart,
};
use crate::shared_metadata::error::{SharedMetadataError, SharedMetadataResult};
use crate::shared_metadata::lifecycle::crypto::{
    VolumeCryptoKeyRecord, VolumeIdentityProvisioning,
};
use crate::shared_metadata::lifecycle::volume_settings::VolumeSettingsChange;
use crate::shared_metadata::ports::SharedSessionPort;
use crate::shared_metadata::replication::remote_apply::RemoteApplyCoordinator;
use crate::shared_metadata::types::{
    CheckpointPublishRequest, CompatibleCheckpointQuery, LeaseToken, RemoteCallContext,
    ReplayPageRequest,
};
use crate::snapshot::ServingCheckpoint;
use crate::trash::{CompressionPolicy, VolumeSettings};
use crate::version::{
    BASELINE_SERVING_CHECKPOINT_FORMAT, BASELINE_SERVING_CHECKPOINT_SCHEMA,
    SERVING_CHECKPOINT_FORMAT, SERVING_CHECKPOINT_SCHEMA, SHARED_VOLUME_FORMAT,
};
use crate::volume_protocol::{
    CutoverDryRunReport, CutoverLocalState, CutoverRequest, CutoverSharedState, VolumeProtocol,
};

use super::binding::connect_redis_adapter;
use super::bootstrap::{
    VolumeInitRecovery, initialize_volume, install_layout_and_library,
    recover_volume_init_by_identity, validate_layout_and_library,
};
use super::checkpoint::{
    MAX_CHECKPOINT_CHUNKS, claim_checkpoint_lease, publish_checkpoint, read_compatible_checkpoint,
    release_checkpoint_lease,
};
use super::diagnostics::RedisDiagnosticsRecorder;
use super::keyspace::{GlobalKeys, LayoutComponentRecord, VolumeKeys};
use super::lua_library::{
    BeginDestroyReply, DestroyClaimMode, DestroyFence, begin_destroy_cmd,
    decode_begin_destroy_reply, decode_destroy_claim_reply, decode_finish_destroy_reply,
    decode_release_volume_identity_reply, destroy_claim_cmd, finish_destroy_cmd,
    release_volume_identity_cmd,
};
use super::replay::{read_event_page, read_head_state};
use super::settings::{
    HashFields, bytes_of, execute_durable, execute_fcall, integrity, query, read_hash,
};
use super::shared_adapter::RedisEventLogAdapter;
use super::transport::{RedisCommandTransport, query_typed};
use super::volume_admin::{AdminSession, RedisVolumeAdminBackend};

/// Bound on one admin round trip; the CLI enforces its own overall deadline.
const ADMIN_CALL_TIMEOUT: Duration = Duration::from_secs(30);
/// Checkpoint lease held only while the head-0 checkpoint is published.
const SEED_CHECKPOINT_LEASE_TTL: Duration = Duration::from_secs(60);
const OP_CREATE: &str = "create volume";
const OP_SEED: &str = "seed initial metadata state";
/// Replay tail page limits, matching the PostgreSQL discovery path.
const REPLAY_PAGE_BATCHES: usize = 64;
const REPLAY_PAGE_BYTES: usize = 8 * 1024 * 1024;
/// Step name reported for the explicit layout and library install.
const INSTALL_STEP: &str = "install_layout_and_library";

const OP_PING: &str = "ping redis";
const OP_VOLUME_LOOKUP: &str = "lookup volume name";
const OP_DISCOVER: &str = "read discovery checkpoint";
const OP_DELETE: &str = "delete volume identity";
const OP_RECLAIM: &str = "reclaim abandoned volume init";
const OP_SCHEMA: &str = "read layout registry";

/// Shared Redis admin session for one CLI step.
///
/// `Debug` omits the adapter: its transport endpoint carries credentials.
pub struct RedisMetadataAdminBackend {
    adapter: Arc<RedisEventLogAdapter>,
    /// Endpoint this session is connected to; a seeded binding must name it.
    /// May carry credentials: never printed.
    url: String,
    /// The volume created by this session and not yet seeded (SFS-1048).
    pending: Option<PendingVolumeInit>,
    /// The full destroy this session claimed (SFS-1169).
    destroy: Option<ActiveDestroy>,
}

/// A full destroy's claim token and the format the operator confirmed. Holds
/// S3 credentials, so it intentionally has no `Debug` derive.
struct ActiveDestroy {
    volume_id: i64,
    token: String,
    target: DestroyTarget,
}

/// Owned copy of one `create_volume` request, consumed by the seed step.
///
/// Holds key material, so it intentionally has no `Debug` derive.
struct PendingVolumeInit {
    volume_id: i64,
    name: String,
    uuid: String,
    block_size: u32,
    encryption_enabled: bool,
    encryption_format_version: u16,
    key_id: u32,
    key_algorithm: &'static str,
    key_material: Vec<u8>,
    key_state: &'static str,
}

impl std::fmt::Debug for RedisMetadataAdminBackend {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RedisMetadataAdminBackend")
            .finish_non_exhaustive()
    }
}

impl RedisMetadataAdminBackend {
    /// Connects to a Redis-compatible metadata URL under `key_prefix`.
    ///
    /// Errors never echo the URL.
    pub async fn connect(url: &str, key_prefix: &str) -> MetaResult<Self> {
        Ok(Self {
            adapter: connect_redis_adapter(url, key_prefix).await?,
            url: url.to_owned(),
            pending: None,
            destroy: None,
        })
    }

    fn claimed_destroy(&self, volume_id: i64) -> Option<&ActiveDestroy> {
        self.destroy
            .as_ref()
            .filter(|destroy| destroy.volume_id == volume_id)
    }

    #[cfg(test)]
    fn from_adapter(adapter: Arc<RedisEventLogAdapter>) -> Self {
        Self {
            adapter,
            url: "redis://127.0.0.1:6379/0".to_owned(),
            pending: None,
            destroy: None,
        }
    }
}

fn admin_ctx() -> RemoteCallContext {
    RemoteCallContext::with_timeout(ADMIN_CALL_TIMEOUT, CancellationToken::new())
}

/// Fails closed for an operation with no Redis helper yet.
fn gap(operation: &str) -> MetaError {
    MetaError::Storage(format!(
        "{operation} is not supported for Redis-backed volumes yet (SFS-1048 gap)"
    ))
}

fn dump_gap() -> MetaError {
    MetaError::Storage(
        "metadata dump/load for Redis-backed volumes is not supported yet (SFS-1165)".to_owned(),
    )
}

/// Reads one `HGET` field as text, `None` when absent.
async fn hget_text(
    adapter: &RedisEventLogAdapter,
    key: &str,
    field: &str,
    operation: &'static str,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<Option<String>> {
    let mut cmd = redis::cmd("HGET");
    cmd.arg(key).arg(field);
    let raw = query(adapter.transport(), &cmd, operation, ctx).await?;
    Ok(bytes_of(&raw).map(|bytes| String::from_utf8_lossy(&bytes).into_owned()))
}

async fn check_reachable(adapter: &RedisEventLogAdapter) -> MetaResult<()> {
    let ctx = admin_ctx();
    let cmd = redis::cmd("PING");
    let reply: String = query_typed(adapter.transport(), &cmd, OP_PING, &ctx).await?;
    if reply != "PONG" {
        return Err(MetaError::Storage(
            "redis health probe returned an unexpected reply".to_owned(),
        ));
    }
    Ok(())
}

async fn volume_name_exists(adapter: &RedisEventLogAdapter, name: &str) -> MetaResult<bool> {
    let ctx = admin_ctx();
    let globals = adapter.global_keys();
    // A missing registry hash reports 0, so an uninstalled schema reads as absent.
    let mut cmd = redis::cmd("HEXISTS");
    cmd.arg(&globals.vol_names).arg(name);
    let exists: i64 = query_typed(adapter.transport(), &cmd, OP_VOLUME_LOOKUP, &ctx).await?;
    Ok(exists != 0)
}

/// Reads the layout registry as schema component records.
async fn recorded_components(
    adapter: &RedisEventLogAdapter,
    global: &GlobalKeys,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<Vec<SchemaComponentRecord>> {
    let fields: HashFields = read_hash(adapter.transport(), &global.layout, OP_SCHEMA, ctx).await?;
    fields
        .into_iter()
        .map(|(name, value)| {
            let component = String::from_utf8(name)
                .map_err(|_| integrity(OP_SCHEMA, "layout component name is not UTF-8"))?;
            let record = std::str::from_utf8(&value)
                .ok()
                .and_then(LayoutComponentRecord::parse)
                .ok_or_else(|| integrity(OP_SCHEMA, "layout component record is malformed"))?;
            let version = i32::try_from(record.version)
                .map_err(|_| integrity(OP_SCHEMA, "layout component version out of range"))?;
            Ok(SchemaComponentRecord { component, version })
        })
        .collect()
}

async fn schema_status(adapter: &RedisEventLogAdapter) -> MetaResult<SharedSchemaStatus> {
    let ctx = admin_ctx();
    let global = adapter.global_keys();
    let recorded = recorded_components(adapter, &global, &ctx).await?;
    if recorded.is_empty() {
        // Absent layout: the explicit install is the single pending step.
        return Ok(SharedSchemaStatus {
            recorded,
            pending: vec![INSTALL_STEP.to_owned()],
        });
    }
    // A present but different or partial layout fails closed here.
    validate_layout_and_library(adapter.transport(), &global, &ctx).await?;
    Ok(SharedSchemaStatus {
        recorded,
        pending: Vec::new(),
    })
}

async fn migrate_schema(adapter: &RedisEventLogAdapter) -> MetaResult<Vec<String>> {
    let ctx = admin_ctx();
    let global = adapter.global_keys();
    if recorded_components(adapter, &global, &ctx)
        .await?
        .is_empty()
    {
        install_layout_and_library(adapter.transport(), &global, &ctx).await?;
        return Ok(vec![INSTALL_STEP.to_owned()]);
    }
    // Any recorded layout must already validate; a different version is never rewritten.
    validate_layout_and_library(adapter.transport(), &global, &ctx).await?;
    Ok(Vec::new())
}

async fn read_discovery_checkpoint(
    adapter: &RedisEventLogAdapter,
    name: &str,
) -> Result<BootstrapCheckpointDescriptor, SharedAdminError> {
    let ctx = admin_ctx();
    let globals = adapter.global_keys();
    let volume_text = hget_text(adapter, &globals.vol_names, name, OP_DISCOVER, &ctx)
        .await
        .map_err(|error| SharedAdminError::Meta(error.into()))?
        .ok_or_else(|| SharedAdminError::VolumeNameNotFound {
            name: name.to_owned(),
        })?;
    let volume_id: i64 = volume_text.parse().map_err(|_| {
        SharedAdminError::Meta(MetaError::Storage(
            "volume name index holds a malformed volume ID".to_owned(),
        ))
    })?;
    let keys = adapter
        .volume_keys(volume_id)
        .map_err(|error| SharedAdminError::Meta(error.into()))?;
    let query_spec = CompatibleCheckpointQuery {
        min_format: SERVING_CHECKPOINT_FORMAT.min_supported as i16,
        max_format: ServingCheckpoint::FORMAT_VERSION,
        min_schema: SERVING_CHECKPOINT_SCHEMA.min_supported as i16,
        max_schema: ServingCheckpoint::SCHEMA_VERSION,
        excluded: Vec::new(),
    };
    let descriptor = read_compatible_checkpoint(adapter.transport(), &keys, &query_spec, &ctx)
        .await
        .map_err(|error| SharedAdminError::Meta(error.into()))?
        .descriptor;

    // Replay the frozen tail with the same continuity rules as the PostgreSQL path.
    let diagnostics = RedisDiagnosticsRecorder::default();
    let target = descriptor.remote_head_version;
    let mut cursor = descriptor.checkpoint_version;
    while cursor < target {
        let request = ReplayPageRequest {
            volume_id,
            after_version: cursor,
            target_version: target,
            max_batches: REPLAY_PAGE_BATCHES,
            max_response_bytes: REPLAY_PAGE_BYTES,
        };
        let page = read_event_page(adapter.transport(), &keys, &request, &diagnostics, &ctx)
            .await
            .map_err(|error| SharedAdminError::Meta(error.into()))?;
        let batches = RemoteApplyCoordinator::decode_replayed_rows(&page.rows, "")
            .map_err(SharedAdminError::Meta)?;
        let Some(last) = batches.last() else {
            return Err(SharedAdminError::Meta(MetaError::ReplayGap {
                local_version: cursor,
                first_available_version: cursor,
                target_version: target,
            }));
        };
        RemoteApplyCoordinator::validate_decoded_batch_continuity(cursor, &batches, target)
            .map_err(SharedAdminError::Meta)?;
        cursor = last.batch_version;
    }
    Ok(descriptor)
}

/// Keys per `UNLINK`, matching the keyspace protocol's destroy batches.
const UNLINK_BATCH_KEYS: usize = 64;

/// One `chk:index` entry; `gen` is the generation, both numbers are decimal strings.
#[derive(serde::Deserialize)]
struct IndexedManifest {
    #[serde(rename = "gen")]
    generation: String,
    chunks: String,
}

/// One `chk:staging` entry; its hash field already names the generation.
#[derive(serde::Deserialize)]
struct StagedManifest {
    chunks: String,
}

fn corrupt_checkpoint_index(field: &str) -> MetaError {
    MetaError::Storage(format!(
        "volume checkpoint {field} is corrupt; refusing to delete"
    ))
}

fn text_field(bytes: Vec<u8>) -> MetaResult<String> {
    String::from_utf8(bytes).map_err(|_| corrupt_checkpoint_index("field"))
}

/// Records `count` chunks for `generation`, keeping the largest count seen so a
/// conflicting record never leaves chunks behind.
fn note_generation(
    generations: &mut BTreeMap<u64, u64>,
    generation: &str,
    count: &str,
) -> MetaResult<()> {
    let generation = generation
        .parse::<u64>()
        .map_err(|_| corrupt_checkpoint_index("generation"))?;
    let count = count
        .parse::<u64>()
        .map_err(|_| corrupt_checkpoint_index("chunk count"))?;
    if count > u64::try_from(MAX_CHECKPOINT_CHUNKS).unwrap_or(u64::MAX) {
        return Err(corrupt_checkpoint_index("chunk count"));
    }
    let slot = generations.entry(generation).or_default();
    *slot = (*slot).max(count);
    Ok(())
}

/// Lists the dynamic keys that `unlink_volume_keys` never removes: every chunk of
/// each generation the volume's checkpoint hashes name, and each snapshot's proof
/// hash. Reads only this volume's hashes, never `KEYS` or `SCAN`.
async fn dynamic_volume_keys(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    ctx: &RemoteCallContext,
) -> MetaResult<Vec<String>> {
    let mut generations = BTreeMap::new();
    for (_, value) in read_hash(transport, &keys.chk_index, OP_DELETE, ctx).await? {
        let manifest: IndexedManifest =
            serde_json::from_slice(&value).map_err(|_| corrupt_checkpoint_index("index entry"))?;
        note_generation(&mut generations, &manifest.generation, &manifest.chunks)?;
    }
    for (generation, value) in read_hash(transport, &keys.chk_staging, OP_DELETE, ctx).await? {
        let manifest: StagedManifest = serde_json::from_slice(&value)
            .map_err(|_| corrupt_checkpoint_index("staging entry"))?;
        note_generation(&mut generations, &text_field(generation)?, &manifest.chunks)?;
    }
    for (generation, value) in read_hash(transport, &keys.chk_reap, OP_DELETE, ctx).await? {
        // Reap entries are "<chunk_count>:<next_idx>".
        let entry = text_field(value)?;
        let count = entry.split(':').next().unwrap_or_default();
        note_generation(&mut generations, &text_field(generation)?, count)?;
    }
    let mut dynamic = Vec::new();
    for (generation, count) in generations {
        dynamic.extend((0..count).map(|index| keys.checkpoint_blob_key(generation, index)));
    }
    for (snapshot_id, _) in read_hash(transport, &keys.snap_cat, OP_DELETE, ctx).await? {
        dynamic.push(keys.snapshot_proofs_key(&text_field(snapshot_id)?));
    }
    Ok(dynamic)
}

async fn unlink_in_batches(
    transport: &dyn RedisCommandTransport,
    keys: &[String],
    ctx: &RemoteCallContext,
) -> MetaResult<()> {
    for batch in keys.chunks(UNLINK_BATCH_KEYS) {
        let mut cmd = redis::cmd("UNLINK");
        for key in batch {
            cmd.arg(key);
        }
        execute_durable(transport, &cmd, OP_DELETE, ctx).await?;
    }
    Ok(())
}

/// Deletes one volume by the fenced, resumable destroy of the keyspace protocol
/// (section 2.3): verify the identity, fence the volume with `sfs_begin_destroy`
/// (refused while a client session lease is live), unlink its dynamic and static
/// keys, release its global identity, and unlink `meta` and `format_info` last.
///
/// Every step is safe to repeat. The global identity is released only after the
/// bulk unlink succeeded, and `format_info` outlives the release, so a retry can
/// always verify what it deletes. A retry after a lost release reply finds the
/// registry entries absent and finishes, even once a replacement volume took
/// the name; a UUID entry naming another volume refuses.
///
/// Without a full destroy's claim (`destroy` is `None`), only an abandoned init
/// is deleted: the reclaim-mode fence refuses anything else.
async fn delete_volume(
    adapter: &RedisEventLogAdapter,
    volume_id: i64,
    destroy: Option<&ActiveDestroy>,
) -> MetaResult<u64> {
    let authority = destroy.map(|destroy| DestroyAuthority {
        target: &destroy.target,
        claim: &destroy.token,
        mode: DestroyClaimMode::Renew,
    });
    let fenced = verify_and_fence(adapter, volume_id, authority).await?;
    unlink_fenced_volume(
        adapter,
        volume_id,
        fenced,
        authority.map_or("", |a| a.claim),
    )
    .await
}

/// The unlink tail of [`delete_volume`] for a volume [`verify_and_fence`] fenced.
/// `claim` is the full destroy's claim token, `""` without one.
async fn unlink_fenced_volume(
    adapter: &RedisEventLogAdapter,
    volume_id: i64,
    fenced: FencedVolume,
    claim: &str,
) -> MetaResult<u64> {
    let ctx = admin_ctx();
    let transport = adapter.transport();
    let keys = adapter.volume_keys(volume_id)?;
    let globals = adapter.global_keys();
    let FencedVolume {
        format,
        release_owner,
        ..
    } = fenced;

    // Enumerated after the fence, so no new checkpoint or proof key can appear.
    let dynamic = dynamic_volume_keys(transport, &keys, &ctx).await?;
    unlink_in_batches(transport, &dynamic, &ctx).await?;
    let last = [keys.meta.as_str(), keys.format_info.as_str()];
    let bulk: Vec<String> = keys
        .all_volume_keys()
        .into_iter()
        .filter(|key| !last.contains(key))
        .map(str::to_owned)
        .collect();
    unlink_in_batches(transport, &bulk, &ctx).await?;
    if let Some(owner) = release_owner {
        let release = release_volume_identity_cmd(
            globals.volume_identity_keys(),
            volume_id,
            &format.name,
            &format.uuid,
            &owner,
            claim,
        );
        decode_release_volume_identity_reply(
            execute_fcall(transport, &release, OP_DELETE, &ctx).await?,
        )?;
    }
    let finish = finish_destroy_cmd(last, claim);
    decode_finish_destroy_reply(execute_fcall(transport, &finish, OP_DELETE, &ctx).await?)?;
    Ok(1)
}

/// [`SharedMetadataAdminBackend::begin_volume_destroy`] for Redis.
async fn begin_volume_destroy(
    adapter: &RedisEventLogAdapter,
    volume_id: i64,
    target: &DestroyTarget,
    claim: &str,
) -> MetaResult<VolumeDestroyStart> {
    let authority = DestroyAuthority {
        target,
        claim,
        mode: DestroyClaimMode::Claim,
    };
    let fenced = match verify_and_fence(adapter, volume_id, Some(authority)).await {
        Err(MetaError::NotFormatted) => return Ok(VolumeDestroyStart::RemoteGone),
        result => result?,
    };
    if !fenced.active {
        // Never activated, so it never served a payload: no writer can act on it,
        // and a rolled-back init already removed `format_info`, which a later
        // `delete_volume` would need. Remove the leftovers now.
        unlink_fenced_volume(adapter, volume_id, fenced, "").await?;
        return Ok(VolumeDestroyStart::RemoteGone);
    }
    Ok(if fenced.release_owner.is_some() {
        VolumeDestroyStart::OwnsPayload
    } else {
        VolumeDestroyStart::PayloadNotOwned
    })
}

/// [`SharedMetadataAdminBackend::read_volume_destroy_target`] for Redis: reads only.
async fn read_volume_destroy_target(
    adapter: &RedisEventLogAdapter,
    volume_id: i64,
    uuid: &str,
) -> MetaResult<Option<DestroyTarget>> {
    let ctx = admin_ctx();
    let keys = adapter.volume_keys(volume_id)?;
    let Some((stored, format)) = read_stored_format(adapter, &keys, &ctx).await? else {
        return match missing_format_error(adapter, &keys, volume_id, Some(uuid), &ctx).await? {
            MetaError::NotFormatted => Ok(None),
            error => Err(error),
        };
    };
    if format.uuid != uuid {
        return Err(MetaError::UuidMismatch {
            local: uuid.to_owned(),
            remote: format.uuid,
        });
    }
    Ok(Some(DestroyTarget::new(format, stored)))
}

/// Extends a live destroy claim held by `token`.
async fn renew_destroy_claim(
    adapter: &RedisEventLogAdapter,
    volume_id: i64,
    token: &str,
) -> MetaResult<()> {
    let ctx = admin_ctx();
    let renew = destroy_claim_cmd(
        &adapter.global_keys().vol_init_owner,
        volume_id,
        token,
        destroy_claim_ttl_ms(),
        DestroyClaimMode::Renew,
    );
    decode_destroy_claim_reply(execute_fcall(adapter.transport(), &renew, OP_DELETE, &ctx).await?)?;
    Ok(())
}

fn destroy_claim_ttl_ms() -> u64 {
    u64::try_from(DESTROY_CLAIM_TTL.as_millis()).unwrap_or(u64::MAX)
}

/// Reads the stored `format_info` bytes and their decoded form, `None` when absent.
async fn read_stored_format(
    adapter: &RedisEventLogAdapter,
    keys: &VolumeKeys,
    ctx: &RemoteCallContext,
) -> MetaResult<Option<(Vec<u8>, FormatInfo)>> {
    let mut get = redis::cmd("GET");
    get.arg(&keys.format_info);
    let Some(bytes) = bytes_of(&query(adapter.transport(), &get, OP_DELETE, ctx).await?) else {
        return Ok(None);
    };
    // Never echo the format bytes: they carry S3 credentials.
    let format = serde_json::from_slice(&bytes)
        .map_err(|_| MetaError::Storage("stored volume format is not valid JSON".to_owned()))?;
    Ok(Some((bytes, format)))
}

/// A full destroy's claim and the format its operator confirmed.
#[derive(Clone, Copy)]
struct DestroyAuthority<'a> {
    target: &'a DestroyTarget,
    claim: &'a str,
    /// `Claim` when the destroy starts, `Renew` when it finishes, so a destroy
    /// whose claim lapsed or was taken over never deletes anything.
    mode: DestroyClaimMode,
}

/// A volume whose identity was verified and that no writer can change any more.
struct FencedVolume {
    format: FormatInfo,
    /// Init owner to present when releasing the global identity; `None` once the
    /// registry no longer names this volume (released, or rolled back).
    release_owner: Option<String>,
    /// Whether the volume was activated (and is now fenced); `false` for an init
    /// that never activated or was rolled back here.
    active: bool,
}

/// Verifies the stored identity of `volume_id` against the global registry (and,
/// for a full destroy, against the confirmed format before anything is
/// written), recovers a staged init, and fences an active volume with
/// `sfs_begin_destroy`: under the destroy claim with `authority`, else only as
/// an abandoned init (reclaim mode). Repeatable: a volume already fenced by the
/// same claim replies `ok` with zero writes.
async fn verify_and_fence(
    adapter: &RedisEventLogAdapter,
    volume_id: i64,
    authority: Option<DestroyAuthority<'_>>,
) -> MetaResult<FencedVolume> {
    let ctx = admin_ctx();
    let transport = adapter.transport();
    let keys = adapter.volume_keys(volume_id)?;
    let globals = adapter.global_keys();

    let expected_uuid = authority.map(|a| a.target.format().uuid.as_str());
    let Some((format_bytes, format)) = read_stored_format(adapter, &keys, &ctx).await? else {
        return Err(missing_format_error(adapter, &keys, volume_id, expected_uuid, &ctx).await?);
    };
    if let Some(authority) = authority {
        if format.uuid != authority.target.format().uuid {
            return Err(MetaError::UuidMismatch {
                local: authority.target.format().uuid.clone(),
                remote: format.uuid,
            });
        }
        // `studiofs umeta` may have changed the S3 binding since it was shown.
        if format_bytes != authority.target.stored_bytes() {
            return Err(MetaError::Storage(
                "the volume's stored S3 binding changed after it was shown; nothing was deleted, rerun destroy".to_owned(),
            ));
        }
    }

    let owner = hget_text(
        adapter,
        &globals.vol_init_owner,
        &volume_id.to_string(),
        OP_DELETE,
        &ctx,
    )
    .await?;
    let name_id = hget_text(adapter, &globals.vol_names, &format.name, OP_DELETE, &ctx).await?;
    let uuid_id = hget_text(adapter, &globals.vol_uuids, &format.uuid, OP_DELETE, &ctx).await?;
    let id_text = volume_id.to_string();
    // Volume keys are per ID and IDs are never reused: once our owner and UUID
    // entries are released, a name entry for another ID is a replacement volume
    // our unlink cannot touch, so the destroy finishes without releasing it.
    let name_id = name_id.filter(|id| *id == id_text || owner.is_some() || uuid_id.is_some());
    let names_elsewhere = [name_id.as_deref(), uuid_id.as_deref()]
        .into_iter()
        .flatten()
        .any(|id| id != id_text);
    let registry_present = owner.is_some() || name_id.is_some() || uuid_id.is_some();
    // The release script re-checks owner, name, and UUID atomically; this call only
    // selects the owner it must present.
    let mut release_owner = owner.filter(|_| {
        name_id.as_deref() == Some(id_text.as_str()) && uuid_id.as_deref() == Some(id_text.as_str())
    });
    if names_elsewhere || (registry_present && release_owner.is_none()) {
        return Err(MetaError::Storage(format!(
            "volume {volume_id} identity does not match its global registry entries; refusing to delete"
        )));
    }

    // Without `meta` no studiofs_meta_v1 writer can act on the volume, except a
    // staged init: its token can still activate it. The token is read before
    // `meta`: without a token nothing can activate any more (activation needs it,
    // and no new stage lands while `format_info` exists), so the later `EXISTS`
    // sees every activation. With a token, recovery aborts it atomically or
    // reports the activation that won; the fence below then covers it.
    let staged = hget_text(adapter, &keys.settings, "init_token", OP_DELETE, &ctx).await?;
    let active = if staged.is_some() {
        match recover_volume_init_by_identity(
            transport,
            adapter.prefix(),
            volume_id,
            &format.name,
            &format.uuid,
            &ctx,
        )
        .await?
        {
            VolumeInitRecovery::Active(_) => true,
            // Recovery released the reservation it found, if any.
            VolumeInitRecovery::RolledBack | VolumeInitRecovery::NotReserved => {
                release_owner = None;
                false
            }
        }
    } else {
        let mut exists = redis::cmd("EXISTS");
        exists.arg(&keys.meta);
        query_typed::<i64>(transport, &exists, OP_DELETE, &ctx).await? != 0
    };
    if active {
        let mode = match authority {
            Some(authority) => {
                let claim = destroy_claim_cmd(
                    &globals.vol_init_owner,
                    volume_id,
                    authority.claim,
                    destroy_claim_ttl_ms(),
                    authority.mode,
                );
                decode_destroy_claim_reply(
                    execute_fcall(transport, &claim, OP_DELETE, &ctx).await?,
                )?;
                DestroyFence::Destroy {
                    expected_format: authority.target.stored_bytes(),
                    claim: authority.claim,
                }
            }
            None => DestroyFence::Reclaim {
                min_age_ms: reclaim_min_age_ms(),
            },
        };
        let fence = begin_destroy_cmd(
            [
                keys.meta.as_str(),
                keys.sess_exp.as_str(),
                keys.settings.as_str(),
                keys.format_info.as_str(),
            ],
            volume_id,
            &format.name,
            &format.uuid,
            mode,
        );
        let reply =
            decode_begin_destroy_reply(execute_fcall(transport, &fence, OP_DELETE, &ctx).await?)?;
        if reply == BeginDestroyReply::Seeded {
            return Err(MetaError::Storage(format!(
                "volume {volume_id} is not an abandoned initialization; only `studiofs destroy` deletes it"
            )));
        }
    }

    Ok(FencedVolume {
        format,
        release_owner,
        active,
    })
}

/// The error for a volume without `format_info`: [`MetaError::NotFormatted`] when
/// a destroy of the expected UUID verifiably finished its last unlink (no `meta`,
/// no init owner, no UUID entry naming this ID), so the caller can tell the user
/// that only local cleanup is left. Anything else cannot be verified.
async fn missing_format_error(
    adapter: &RedisEventLogAdapter,
    keys: &VolumeKeys,
    volume_id: i64,
    expected_uuid: Option<&str>,
    ctx: &RemoteCallContext,
) -> MetaResult<MetaError> {
    let unverifiable = MetaError::Storage(format!(
        "volume {volume_id} has no stored format; its identity cannot be verified"
    ));
    let Some(uuid) = expected_uuid else {
        return Ok(unverifiable);
    };
    let mut exists = redis::cmd("EXISTS");
    exists.arg(&keys.meta);
    if query_typed::<i64>(adapter.transport(), &exists, OP_DELETE, ctx).await? != 0 {
        return Ok(unverifiable);
    }
    let globals = adapter.global_keys();
    let id_text = volume_id.to_string();
    let owner = hget_text(adapter, &globals.vol_init_owner, &id_text, OP_DELETE, ctx).await?;
    let uuid_id = hget_text(adapter, &globals.vol_uuids, uuid, OP_DELETE, ctx).await?;
    if owner.is_some() || uuid_id.as_deref() == Some(id_text.as_str()) {
        return Ok(unverifiable);
    }
    Ok(MetaError::NotFormatted)
}

/// How old, by server time, an unfinished init must be before a later `init`
/// reclaims it. Every init step is one admin call bounded by
/// [`ADMIN_CALL_TIMEOUT`], so an init that is still running stays far younger.
const RECLAIM_MIN_AGE: Duration = Duration::from_secs(300);

/// Removes the registration of `name` when an interrupted `init` left it
/// unfinished, and reports whether it did (SFS-1048).
///
/// Every decision that a concurrent init could invalidate is made atomically by
/// the server:
/// - With `meta`, the reclaim-mode `sfs_begin_destroy` fences the volume only if
///   its head is still 0, its checkpoint is unpublished, no session lease is
///   live, and its stage is at least [`RECLAIM_MIN_AGE`] old. A volume seeded in
///   the meantime is reported as `false` with nothing written.
/// - Without `meta`, the reservation must be [`RECLAIM_MIN_AGE`] old; then
///   [`recover_volume_init_by_identity`] fences any staging (so a delayed activation fails)
///   and releases the reservation only for its recorded owner, name, and UUID.
///   If the attempt activated meanwhile, recovery reports it active and nothing
///   is removed.
fn reclaim_min_age_ms() -> u64 {
    u64::try_from(RECLAIM_MIN_AGE.as_millis()).unwrap_or(u64::MAX)
}

async fn reclaim_abandoned_init(adapter: &RedisEventLogAdapter, name: &str) -> MetaResult<bool> {
    let ctx = admin_ctx();
    let min_age_ms = reclaim_min_age_ms();
    let globals = adapter.global_keys();
    let Some(id_text) = hget_text(adapter, &globals.vol_names, name, OP_RECLAIM, &ctx).await?
    else {
        return Ok(false);
    };
    let volume_id = id_text
        .parse::<i64>()
        .map_err(|_| MetaError::Storage("volume name index is corrupt".to_owned()))?;
    let keys = adapter.volume_keys(volume_id)?;
    let meta = read_hash(adapter.transport(), &keys.meta, OP_RECLAIM, &ctx).await?;
    if meta.is_empty() {
        return reclaim_reservation(adapter, name, volume_id, min_age_ms, &ctx).await;
    }
    let field = |field: &str| meta.get(field.as_bytes()).map(Vec::as_slice);
    let (Some(stored_name), Some(uuid)) = (field("name"), field("uuid")) else {
        return Ok(false);
    };
    if stored_name != name.as_bytes() {
        return Ok(false);
    }
    // The fence decides atomically: a seeded volume, or one a full destroy
    // fenced, even after this read, replies `seeded` with nothing written.
    let uuid = String::from_utf8_lossy(uuid).into_owned();
    let fence = begin_destroy_cmd(
        [
            keys.meta.as_str(),
            keys.sess_exp.as_str(),
            keys.settings.as_str(),
            keys.format_info.as_str(),
        ],
        volume_id,
        name,
        &uuid,
        DestroyFence::Reclaim { min_age_ms },
    );
    let reply = decode_begin_destroy_reply(
        execute_fcall(adapter.transport(), &fence, OP_RECLAIM, &ctx).await?,
    )?;
    if reply == BeginDestroyReply::Seeded {
        return Ok(false);
    }
    delete_volume(adapter, volume_id, None).await?;
    Ok(true)
}

/// Reclaims a reservation whose init never activated (see [`reclaim_abandoned_init`]).
async fn reclaim_reservation(
    adapter: &RedisEventLogAdapter,
    name: &str,
    volume_id: i64,
    min_age_ms: u64,
    ctx: &RemoteCallContext,
) -> MetaResult<bool> {
    let id = volume_id.to_string();
    let mut hmget = redis::cmd("HMGET");
    hmget
        .arg(&adapter.global_keys().vol_init_owner)
        .arg(&id)
        .arg(format!("uuid:{id}"))
        .arg(format!("at:{id}"));
    let (owner, uuid, reserved_at): (Option<String>, Option<String>, Option<u64>) =
        query_typed(adapter.transport(), &hmget, OP_RECLAIM, ctx).await?;
    // A reservation without its UUID and time cannot be proven abandoned.
    let (Some(_), Some(uuid), Some(reserved_at)) = (owner, uuid, reserved_at) else {
        return Ok(false);
    };
    let (seconds, micros): (u64, u64) =
        query_typed(adapter.transport(), &redis::cmd("TIME"), OP_RECLAIM, ctx).await?;
    let now_ms = seconds.saturating_mul(1000).saturating_add(micros / 1000);
    if now_ms.saturating_sub(reserved_at) < min_age_ms {
        return Err(MetaError::Storage(format!(
            "an initialization of volume {name} started recently and may still be running; retry after it finishes or fails"
        )));
    }
    let recovery = recover_volume_init_by_identity(
        adapter.transport(),
        adapter.prefix(),
        volume_id,
        name,
        &uuid,
        ctx,
    )
    .await?;
    Ok(matches!(recovery, VolumeInitRecovery::RolledBack))
}

/// Allocates the next volume ID with `INCR`, the only write `create_volume` makes.
/// IDs are never reused, so an unknown `INCR` outcome only wastes one ID.
async fn allocate_volume_id(adapter: &RedisEventLogAdapter) -> MetaResult<i64> {
    let mut cmd = redis::cmd("INCR");
    cmd.arg(&adapter.global_keys().vol_next_id);
    Ok(query_typed(adapter.transport(), &cmd, OP_CREATE, &admin_ctx()).await?)
}

/// Hint appended to every seed failure that leaves Redis state behind. A new
/// `studiofs init` cannot resume it (new ID and UUID), but it reclaims the
/// unfinished registration first; see [`reclaim_abandoned_init`].
const UNRESUMABLE_HINT: &str = "Re-run `studiofs init` with the same name after 5 minutes: it removes this unfinished registration once no client session lease is live, then creates the volume again.";

/// Initializes the pending volume under `volume_id` and publishes `checkpoint`
/// as its head-0 serving checkpoint.
///
/// Refusals before any Redis write: the ID must match the pending init, and
/// `format_info` must name the same volume, UUID, and Redis binding.
///
/// Resumable within this admin session (SFS-1048): an already active volume is
/// reused only when its stored format names this same pending identity, and then
/// only the head-0 checkpoint is published again.
async fn seed_initial_state(
    adapter: &Arc<RedisEventLogAdapter>,
    url: &str,
    pending: Option<&PendingVolumeInit>,
    volume_id: i64,
    checkpoint: &[u8],
    format_info_bytes: &[u8],
) -> MetaResult<()> {
    let pending = pending
        .filter(|pending| pending.volume_id == volume_id)
        .ok_or_else(|| {
            MetaError::Storage(format!(
                "no pending Redis volume initialization for volume {volume_id}"
            ))
        })?;
    let format = crate::decode_format_info(format_info_bytes)?;
    if !names_pending_volume(&format, pending, adapter.prefix().as_str())
        || format
            .metadata
            .redis
            .as_ref()
            .is_none_or(|redis| redis.url != url)
    {
        return Err(MetaError::Storage(format!(
            "format info does not match the pending Redis volume {volume_id}"
        )));
    }
    let ctx = admin_ctx();
    let keys = adapter.volume_keys(volume_id)?;
    let keys = if volume_is_active(adapter, &keys, &ctx).await? {
        let stored = stored_format(adapter, &keys, &ctx).await?;
        if !names_pending_volume(&stored, pending, adapter.prefix().as_str()) {
            return Err(MetaError::Storage(format!(
                "volume {volume_id} is already active with a different identity; refusing to seed it"
            )));
        }
        keys
    } else {
        activate_pending_volume(adapter, pending, &format, &ctx).await?
    };
    publish_head_zero_checkpoint(adapter, &keys, volume_id, format_info_bytes, checkpoint, &ctx)
        .await
        .map_err(|error| {
            MetaError::Storage(format!(
                "volume {} (ID {volume_id}) is active but its head-0 checkpoint publish is unconfirmed ({error}); the name stays registered. {UNRESUMABLE_HINT}",
                pending.name
            ))
        })
}

/// True when `format` names the pending volume's name, UUID, and Redis binding.
fn names_pending_volume(
    format: &FormatInfo,
    pending: &PendingVolumeInit,
    key_prefix: &str,
) -> bool {
    format.name == pending.name
        && format.uuid == pending.uuid
        && format.metadata.redis.as_ref().is_some_and(|redis| {
            redis.volume_id == pending.volume_id && redis.key_prefix == key_prefix
        })
}

async fn volume_is_active(
    adapter: &RedisEventLogAdapter,
    keys: &VolumeKeys,
    ctx: &RemoteCallContext,
) -> MetaResult<bool> {
    let mut exists = redis::cmd("EXISTS");
    exists.arg(&keys.meta);
    Ok(query_typed::<i64>(adapter.transport(), &exists, OP_SEED, ctx).await? != 0)
}

/// Reads and decodes the stored `format_info` of an active volume.
async fn stored_format(
    adapter: &RedisEventLogAdapter,
    keys: &VolumeKeys,
    ctx: &RemoteCallContext,
) -> MetaResult<FormatInfo> {
    let mut get = redis::cmd("GET");
    get.arg(&keys.format_info);
    let bytes =
        bytes_of(&query(adapter.transport(), &get, OP_SEED, ctx).await?).ok_or_else(|| {
            MetaError::Storage(
                "active volume has no stored format info; refusing to seed it".to_owned(),
            )
        })?;
    crate::decode_format_info(&bytes)
}

/// Activates the pending volume with `initialize_volume`. An unknown outcome gets
/// one `recover_volume_init` pass; anything it cannot settle is reported.
async fn activate_pending_volume(
    adapter: &RedisEventLogAdapter,
    pending: &PendingVolumeInit,
    format: &FormatInfo,
    ctx: &RemoteCallContext,
) -> MetaResult<VolumeKeys> {
    let identity = VolumeIdentityProvisioning {
        block_size: pending.block_size,
        encryption_enabled: pending.encryption_enabled,
        encryption_format_version: pending.encryption_format_version,
        active_key: VolumeCryptoKeyRecord {
            key_id: pending.key_id,
            algorithm: pending.key_algorithm,
            key_material: &pending.key_material,
            state: pending.key_state,
        },
    };
    let volume_id = pending.volume_id;
    let initialized = initialize_volume(
        adapter.transport(),
        adapter.prefix(),
        volume_id,
        format,
        &VolumeSettings::default(),
        &identity,
        ctx,
    )
    .await;
    let error = match initialized {
        Ok(keys) => return Ok(keys),
        Err(error) => error,
    };
    // Any failure can leave the reservation or staging behind (an unknown
    // outcome, or a failed best-effort release), so settle it once here; a new
    // `init` allocates another ID and could never claim the stranded name.
    let unknown_outcome = matches!(error, SharedMetadataError::RepairRequired { .. });
    match recover_volume_init_by_identity(
        adapter.transport(),
        adapter.prefix(),
        volume_id,
        &format.name,
        &format.uuid,
        ctx,
    )
    .await
    {
        Ok(VolumeInitRecovery::Active(keys)) => Ok(*keys),
        Ok(VolumeInitRecovery::RolledBack) => Err(MetaError::Storage(format!(
            "volume {} (ID {volume_id}) initialization did not commit and was rolled back; nothing is active and its name is released. Re-running `studiofs init` creates a new volume.",
            pending.name
        ))),
        Ok(VolumeInitRecovery::NotReserved) if !unknown_outcome => Err(error.into()),
        Ok(VolumeInitRecovery::NotReserved) | Err(_) => Err(MetaError::Storage(format!(
            "volume {} (ID {volume_id}) initialization outcome is unresolved and its name may stay registered. {UNRESUMABLE_HINT}",
            pending.name
        ))),
    }
}

/// Publishes the head-0 checkpoint under a registered publication session and
/// a checkpoint lease, the same fences the mounted publisher uses.
async fn publish_head_zero_checkpoint(
    adapter: &Arc<RedisEventLogAdapter>,
    keys: &VolumeKeys,
    volume_id: i64,
    format_info_bytes: &[u8],
    checkpoint: &[u8],
    ctx: &RemoteCallContext,
) -> MetaResult<()> {
    let backend = RedisVolumeAdminBackend::over(Arc::clone(adapter));
    let session = backend.open_session(volume_id, ctx).await?;
    let published = publish_under_session(
        adapter,
        keys,
        volume_id,
        &session,
        format_info_bytes,
        checkpoint,
        ctx,
    )
    .await;
    backend.close_session(&session, ctx).await;
    published
}

async fn publish_under_session(
    adapter: &Arc<RedisEventLogAdapter>,
    keys: &VolumeKeys,
    volume_id: i64,
    session: &AdminSession,
    format_info_bytes: &[u8],
    checkpoint: &[u8],
    ctx: &RemoteCallContext,
) -> MetaResult<()> {
    let transport = adapter.transport();
    let lease: LeaseToken = claim_checkpoint_lease(transport, keys, &session.owner, SEED_CHECKPOINT_LEASE_TTL, ctx)
        .await?
        .ok_or_else(|| {
            MetaError::Storage(
                "the checkpoint lease is held by another publisher; the head-0 checkpoint was not published"
                    .to_owned(),
            )
        })?;
    let request = CheckpointPublishRequest {
        volume_id,
        metadata_format_version: SHARED_VOLUME_FORMAT.current,
        head_version: 0,
        checkpoint_version: 0,
        total_event_payload_bytes: 0,
        checkpoint_bytes: Arc::new(checkpoint.to_vec()),
        checkpoint_sha256: Sha256::digest(checkpoint).into(),
        format_info_bytes: format_info_bytes.to_vec(),
        encoding: CheckpointEncoding {
            format: i16::try_from(BASELINE_SERVING_CHECKPOINT_FORMAT).unwrap_or(i16::MAX),
            schema: i16::try_from(BASELINE_SERVING_CHECKPOINT_SCHEMA).unwrap_or(i16::MAX),
        },
        fence: session.fence.clone(),
        lease: lease.clone(),
    };
    let published = publish_checkpoint(transport, keys, &request, ctx).await;
    // Release is best-effort, as in the mounted publisher: a failed release only delays expiry.
    let _ = release_checkpoint_lease(transport, keys, &lease, ctx).await;
    published?;
    Ok(())
}

async fn read_volume_head(
    adapter: &RedisEventLogAdapter,
    volume_id: i64,
) -> MetaResult<Option<SharedVolumeHead>> {
    let ctx = admin_ctx();
    let keys = adapter.volume_keys(volume_id)?;
    match read_head_state(adapter.transport(), &keys, &ctx).await {
        Ok(state) => Ok(Some(SharedVolumeHead {
            format: Some(state.metadata_format_version),
            head_version: state.head_version,
        })),
        Err(SharedMetadataError::NotFound { .. }) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

async fn read_client_sessions(
    adapter: &RedisEventLogAdapter,
    volume_id: i64,
) -> MetaResult<Vec<ClientSession>> {
    let ctx = admin_ctx();
    Ok(SharedSessionPort::list_sessions(adapter, volume_id, &ctx).await?)
}

impl SharedMetadataAdminBackend for RedisMetadataAdminBackend {
    fn check_reachable(&mut self) -> AdminFuture<'_, MetaResult<()>> {
        Box::pin(async move { check_reachable(&self.adapter).await })
    }

    /// Installs the layout registry and `studiofs_meta_v1` library explicitly.
    fn provision_schema(&mut self) -> AdminFuture<'_, MetaResult<()>> {
        Box::pin(async move {
            let ctx = admin_ctx();
            install_layout_and_library(self.adapter.transport(), &self.adapter.global_keys(), &ctx)
                .await?;
            Ok(())
        })
    }

    fn volume_name_exists<'a>(&'a mut self, name: &'a str) -> AdminFuture<'a, MetaResult<bool>> {
        Box::pin(async move { volume_name_exists(&self.adapter, name).await })
    }

    /// Allocates the volume ID with `INCR` and keeps the pending init in this
    /// session; nothing else is written until the seed step.
    fn create_volume<'a>(
        &'a mut self,
        name: &'a str,
        uuid: &'a str,
        encryption_enabled: bool,
        identity: &'a VolumeIdentityProvisioning<'a>,
    ) -> AdminFuture<'a, MetaResult<i64>> {
        Box::pin(async move {
            if encryption_enabled != identity.encryption_enabled {
                return Err(MetaError::Storage(
                    "volume encryption flag disagrees with its provisioning".to_owned(),
                ));
            }
            let volume_id = allocate_volume_id(&self.adapter).await?;
            self.pending = Some(PendingVolumeInit {
                volume_id,
                name: name.to_owned(),
                uuid: uuid.to_owned(),
                block_size: identity.block_size,
                encryption_enabled,
                encryption_format_version: identity.encryption_format_version,
                key_id: identity.active_key.key_id,
                key_algorithm: identity.active_key.algorithm,
                key_material: identity.active_key.key_material.to_vec(),
                key_state: identity.active_key.state,
            });
            Ok(volume_id)
        })
    }

    fn reclaim_abandoned_init<'a>(
        &'a mut self,
        name: &'a str,
    ) -> AdminFuture<'a, MetaResult<bool>> {
        Box::pin(async move { reclaim_abandoned_init(&self.adapter, name).await })
    }

    /// Initializes the pending volume atomically and publishes `checkpoint` at head 0.
    fn seed_initial_metadata_state<'a>(
        &'a mut self,
        volume_id: i64,
        checkpoint: &'a [u8],
        format_info: &'a [u8],
    ) -> AdminFuture<'a, MetaResult<()>> {
        Box::pin(async move {
            seed_initial_state(
                &self.adapter,
                &self.url,
                self.pending.as_ref(),
                volume_id,
                checkpoint,
                format_info,
            )
            .await
        })
    }

    /// Applies the initial compression and trash policy through the settings CAS
    /// at revision 0, the revision `initialize_volume` stages.
    fn set_initial_volume_settings<'a>(
        &'a mut self,
        volume_id: i64,
        compression: CompressionPolicy,
        trash_days: u32,
        client_id: &'a str,
        now_ms: i64,
    ) -> AdminFuture<'a, MetaResult<Option<VolumeSettings>>> {
        Box::pin(async move {
            RedisVolumeAdminBackend::over(Arc::clone(&self.adapter))
                .apply_change(
                    volume_id,
                    Some(0),
                    VolumeSettingsChange::Initial {
                        compression,
                        trash_days,
                    },
                    client_id,
                    now_ms,
                )
                .await
        })
    }

    fn read_discovery_checkpoint<'a>(
        &'a mut self,
        name: &'a str,
    ) -> AdminFuture<'a, Result<BootstrapCheckpointDescriptor, SharedAdminError>> {
        Box::pin(async move { read_discovery_checkpoint(&self.adapter, name).await })
    }

    fn read_volume_destroy_target<'a>(
        &'a mut self,
        volume_id: i64,
        uuid: &'a str,
    ) -> AdminFuture<'a, MetaResult<Option<DestroyTarget>>> {
        Box::pin(async move { read_volume_destroy_target(&self.adapter, volume_id, uuid).await })
    }

    /// Takes a fresh random claim token on the first call; a repeated call
    /// reuses it, so a retry after a lost reply is idempotent.
    fn begin_volume_destroy<'a>(
        &'a mut self,
        volume_id: i64,
        target: &'a DestroyTarget,
    ) -> AdminFuture<'a, MetaResult<VolumeDestroyStart>> {
        Box::pin(async move {
            let token = match self.destroy.take() {
                Some(destroy) if destroy.volume_id == volume_id => destroy.token,
                _ => uuid::Uuid::new_v4().to_string(),
            };
            let start = begin_volume_destroy(&self.adapter, volume_id, target, &token).await;
            self.destroy = Some(ActiveDestroy {
                volume_id,
                token,
                target: target.clone(),
            });
            start
        })
    }

    fn renew_destroy_claim(&mut self, volume_id: i64) -> AdminFuture<'_, MetaResult<()>> {
        Box::pin(async move {
            let destroy = self.claimed_destroy(volume_id).ok_or_else(|| {
                MetaError::Storage(format!("no destroy claim on volume {volume_id} to renew"))
            })?;
            renew_destroy_claim(&self.adapter, volume_id, &destroy.token).await
        })
    }

    /// With this session's destroy claim, the final unlink and the identity
    /// release require that claim; without it, only an abandoned init is deleted.
    fn delete_volume(&mut self, volume_id: i64) -> AdminFuture<'_, MetaResult<u64>> {
        Box::pin(async move {
            delete_volume(&self.adapter, volume_id, self.claimed_destroy(volume_id)).await
        })
    }

    fn export_volume(
        &mut self,
        _volume_id: i64,
    ) -> AdminFuture<'_, Result<SharedVolumeExport, SharedAdminError>> {
        Box::pin(async move { Err(SharedAdminError::Meta(dump_gap())) })
    }

    fn restore_volume<'a>(
        &'a mut self,
        _restore: SharedVolumeRestore<'a>,
    ) -> AdminFuture<'a, Result<i64, SharedAdminError>> {
        Box::pin(async move { Err(SharedAdminError::Meta(dump_gap())) })
    }

    /// `repair_baseline` has no separate Redis meaning: the explicit install is
    /// the only repair, and it already runs for an absent layout.
    fn schema_status(
        &mut self,
        _repair_baseline: bool,
    ) -> AdminFuture<'_, MetaResult<SharedSchemaStatus>> {
        Box::pin(async move { schema_status(&self.adapter).await })
    }

    fn migrate_schema(
        &mut self,
        _repair_baseline: bool,
    ) -> AdminFuture<'_, MetaResult<Vec<String>>> {
        Box::pin(async move { migrate_schema(&self.adapter).await })
    }

    fn read_volume_head(
        &mut self,
        volume_id: i64,
    ) -> AdminFuture<'_, MetaResult<Option<SharedVolumeHead>>> {
        Box::pin(async move { read_volume_head(&self.adapter, volume_id).await })
    }

    /// Unsupported: cutover shared-state collection needs a checkpoint-encoding
    /// listing and maintenance wiring that Redis does not expose yet.
    fn collect_cutover_shared_state(
        &mut self,
        _volume_id: i64,
    ) -> AdminFuture<'_, MetaResult<(VolumeProtocol, CutoverSharedState)>> {
        Box::pin(async move { Err(gap("collecting cutover shared state")) })
    }

    fn read_client_sessions(
        &mut self,
        volume_id: i64,
    ) -> AdminFuture<'_, MetaResult<Vec<ClientSession>>> {
        Box::pin(async move { read_client_sessions(&self.adapter, volume_id).await })
    }

    fn upgrade_shared_format5<'a>(
        &'a mut self,
        _volume_id: i64,
        _expected_uuid: &'a str,
    ) -> AdminFuture<'a, MetaResult<()>> {
        Box::pin(async move { Err(gap("the format 5 to 6 upgrade")) })
    }

    fn upgrade_shared_format6<'a>(
        &'a mut self,
        _volume_id: i64,
        _expected_uuid: &'a str,
    ) -> AdminFuture<'a, MetaResult<FormatInfo>> {
        Box::pin(async move { Err(gap("the format 6 upgrade")) })
    }

    fn inspect_feature_cutover<'a>(
        &'a mut self,
        _volume_id: i64,
        _request: &'a CutoverRequest,
        _actor: &'a ClientCapabilities,
        _local: &'a CutoverLocalState,
    ) -> AdminFuture<'a, MetaResult<CutoverDryRunReport>> {
        Box::pin(async move { Err(gap("a feature cutover dry run")) })
    }

    fn execute_feature_cutover<'a>(
        &'a mut self,
        _volume_id: i64,
        _expected_epoch: Option<u64>,
        _request: &'a CutoverRequest,
        _actor: &'a ClientCapabilities,
        _actor_id: &'a str,
        _local: &'a CutoverLocalState,
    ) -> AdminFuture<'a, MetaResult<CutoverDryRunReport>> {
        Box::pin(async move { Err(gap("a feature cutover")) })
    }

    fn remote_metadata_size(&mut self, _volume_id: i64) -> AdminFuture<'_, MetaResult<u64>> {
        Box::pin(async move { Err(gap("reading the remote metadata size")) })
    }

    fn abort(self: Box<Self>) -> AdminFuture<'static, ()> {
        Box::pin(async move { drop(self) })
    }

    fn close(self: Box<Self>) -> AdminFuture<'static, MetaResult<()>> {
        Box::pin(async move {
            drop(self);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use redis::{Arg, Value};

    use super::*;
    use crate::redis_engine::keyspace::RedisKeyPrefix;
    use crate::redis_engine::transport::{RedisCommandTransport, RedisTransportFuture};
    use crate::redis_transport::{DurableWriteOutcome, RedisAdmission};
    use crate::schema::{FormatInfo, FormatInfoDataStore};
    use crate::shared_metadata::admin::{
        SharedCounterView, SharedEventView, SharedMetadataStateView, SharedVolumeRestore,
        SharedVolumeRestoreRows,
    };
    use crate::shared_metadata::lifecycle::crypto::validate_volume_crypto_provisioning;
    use crate::volume_protocol::VolumeProtocol;
    use crate::{
        CURRENT_FORMAT_VERSION, DEFAULT_BLOCK_SIZE, ENCRYPTION_KEY_LENGTH, EncryptionConfig,
    };

    /// Replays scripted query replies in order, recording each command line.
    /// An unscripted query or any write panics, so a test proves no further I/O ran.
    struct Scripted {
        replies: Mutex<VecDeque<Value>>,
        /// Replies for `FCALL` and durable writes, in call order.
        writes: Mutex<VecDeque<Value>>,
        commands: Mutex<Vec<String>>,
    }

    impl Scripted {
        /// Records one command line and pops its scripted reply from `queue`.
        fn reply(&self, cmd: &redis::Cmd, queue: &Mutex<VecDeque<Value>>) -> Value {
            let line = command_line(cmd);
            self.commands.lock().unwrap().push(line.clone());
            queue
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| panic!("unexpected command: {line}"))
        }
    }

    fn command_line(cmd: &redis::Cmd) -> String {
        cmd.args_iter()
            .filter_map(|arg| match arg {
                Arg::Simple(bytes) => Some(String::from_utf8_lossy(bytes).into_owned()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join(" ")
    }

    impl RedisCommandTransport for Scripted {
        fn admission(&self) -> RedisAdmission {
            RedisAdmission::ReadWrite
        }

        fn query_value<'a>(
            &'a self,
            cmd: &'a redis::Cmd,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, Value> {
            let reply = self.reply(cmd, &self.replies);
            Box::pin(async move { Ok(reply) })
        }

        fn execute_fcall_waitaof<'a>(
            &'a self,
            cmd: &'a redis::Cmd,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, (Value, DurableWriteOutcome)> {
            let reply = self.reply(cmd, &self.writes);
            let outcome = DurableWriteOutcome {
                numlocal: 1,
                numreplicas: 0,
            };
            Box::pin(async move { Ok((reply, outcome)) })
        }

        fn execute_durable_write<'a>(
            &'a self,
            cmd: &'a redis::Cmd,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, (Value, DurableWriteOutcome)> {
            let reply = self.reply(cmd, &self.writes);
            let outcome = DurableWriteOutcome {
                numlocal: 1,
                numreplicas: 0,
            };
            Box::pin(async move { Ok((reply, outcome)) })
        }

        fn execute_waitaof<'a>(
            &'a self,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, DurableWriteOutcome> {
            panic!("unexpected WAITAOF")
        }

        fn reprove_admission<'a>(
            &'a self,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, RedisAdmission> {
            panic!("unexpected admission probe")
        }
    }

    fn scripted_backend(replies: Vec<Value>) -> (RedisMetadataAdminBackend, Arc<Scripted>) {
        scripted_backend_with_writes(replies, Vec::new())
    }

    fn scripted_backend_with_writes(
        replies: Vec<Value>,
        writes: Vec<Value>,
    ) -> (RedisMetadataAdminBackend, Arc<Scripted>) {
        let scripted = Arc::new(Scripted {
            replies: Mutex::new(replies.into()),
            writes: Mutex::new(writes.into()),
            commands: Mutex::new(Vec::new()),
        });
        let adapter = Arc::new(RedisEventLogAdapter::new(
            Arc::clone(&scripted) as Arc<dyn RedisCommandTransport>,
            RedisKeyPrefix::default_v1(),
        ));
        (RedisMetadataAdminBackend::from_adapter(adapter), scripted)
    }

    fn bulk(text: &str) -> Value {
        Value::BulkString(text.as_bytes().to_vec())
    }

    struct NoRows;

    impl SharedVolumeRestoreRows for NoRows {
        fn counters(&self) -> Box<dyn ExactSizeIterator<Item = SharedCounterView<'_>> + Send + '_> {
            Box::new(std::iter::empty())
        }

        fn events(&self) -> Box<dyn ExactSizeIterator<Item = SharedEventView<'_>> + Send + '_> {
            Box::new(std::iter::empty())
        }
    }

    #[tokio::test]
    async fn export_and_restore_fail_closed_without_redis_io() {
        let (mut backend, scripted) = scripted_backend(Vec::new());

        let export = SharedMetadataAdminBackend::export_volume(&mut backend, 1).await;
        let Err(SharedAdminError::Meta(MetaError::Storage(message))) = export else {
            panic!("export must fail closed with a storage gap error");
        };
        assert!(message.contains("SFS-1165"), "{message}");

        let protocol = VolumeProtocol::baseline();
        let restore = SharedVolumeRestore {
            name: "v",
            uuid: "u-1",
            block_size: 4096,
            state: SharedMetadataStateView {
                format_version: 6,
                head_version: 0,
                checkpoint_version: 0,
                checkpoint: &[],
                checkpoint_sha256: &[],
                format_info: &[],
                publication_state: "published",
                generation: 1,
            },
            volume_protocol: &protocol,
            rows: &NoRows,
            lease_renew_interval: Duration::ZERO,
        };
        let restored = SharedMetadataAdminBackend::restore_volume(&mut backend, restore).await;
        let Err(SharedAdminError::Meta(MetaError::Storage(message))) = restored else {
            panic!("restore must fail closed with a storage gap error");
        };
        assert!(message.contains("SFS-1165"), "{message}");

        assert!(scripted.commands.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn delete_volume_refuses_identity_mismatch_before_release_or_unlink() {
        let format = FormatInfo::new(
            "v".to_owned(),
            "u-1".to_owned(),
            FormatInfoDataStore {
                endpoint: "https://s3.example.com".to_owned(),
                bucket: "bucket".to_owned(),
                access_key: "ak".to_owned(),
                secret_key: "sk-delete-secret".to_owned(),
                region: "us-east-1".to_owned(),
            },
            4,
        )
        .expect("format info");
        let format_json = serde_json::to_vec(&format).expect("format json");
        // Replies: format_info GET, owner HGET, name HGET (wrong ID), uuid HGET.
        let (mut backend, scripted) = scripted_backend(vec![
            Value::BulkString(format_json),
            bulk("owner-token"),
            bulk("2"),
            bulk("1"),
        ]);

        let error = SharedMetadataAdminBackend::delete_volume(&mut backend, 1)
            .await
            .expect_err("identity mismatch must refuse deletion");
        let rendered = error.to_string();
        assert!(rendered.contains("does not match"), "{rendered}");
        assert!(!rendered.contains("sk-delete-secret"), "{rendered}");
        // Only the four identity reads ran: no release FCALL and no unlink.
        assert_eq!(scripted.commands.lock().unwrap().len(), 4);
    }

    fn sample_identity(encryption: &EncryptionConfig) -> VolumeIdentityProvisioning<'_> {
        validate_volume_crypto_provisioning(DEFAULT_BLOCK_SIZE, encryption).expect("provisioning")
    }

    fn sample_format(volume_id: i64, secret_key: &str) -> FormatInfo {
        FormatInfo {
            format_version: CURRENT_FORMAT_VERSION,
            name: "v".to_owned(),
            uuid: "u-1".to_owned(),
            endpoint: "https://s3.example.com".to_owned(),
            bucket: "bucket".to_owned(),
            access_key: "ak".to_owned(),
            secret_key: secret_key.to_owned(),
            region: "us-east-1".to_owned(),
            data_prefix: "v/objects/".to_owned(),
            metadata: crate::schema::shared_metadata_config("redis://127.0.0.1:6379/0", volume_id),
            encryption: EncryptionConfig::new([7; ENCRYPTION_KEY_LENGTH]),
            block_size: DEFAULT_BLOCK_SIZE,
        }
    }

    #[tokio::test]
    async fn create_volume_allocates_the_id_with_incr_and_writes_nothing_else() {
        let (mut backend, scripted) = scripted_backend(vec![Value::Int(41)]);
        let encryption = EncryptionConfig::new([7; ENCRYPTION_KEY_LENGTH]);
        let identity = sample_identity(&encryption);

        let volume_id = SharedMetadataAdminBackend::create_volume(
            &mut backend,
            "v",
            "u-1",
            encryption.enabled,
            &identity,
        )
        .await
        .expect("volume id");

        assert_eq!(volume_id, 41);
        let incr = format!(
            "INCR {}",
            GlobalKeys::new(&RedisKeyPrefix::default_v1()).vol_next_id
        );
        assert_eq!(*scripted.commands.lock().unwrap(), vec![incr]);
    }

    #[tokio::test]
    async fn seed_refuses_a_mismatched_volume_id_without_redis_writes() {
        let (mut backend, scripted) = scripted_backend(vec![Value::Int(41)]);
        let encryption = EncryptionConfig::new([7; ENCRYPTION_KEY_LENGTH]);
        let identity = sample_identity(&encryption);
        SharedMetadataAdminBackend::create_volume(
            &mut backend,
            "v",
            "u-1",
            encryption.enabled,
            &identity,
        )
        .await
        .expect("volume id");
        let format_bytes =
            serde_json::to_vec(&sample_format(42, "sk-seed-secret")).expect("format json");

        let error = SharedMetadataAdminBackend::seed_initial_metadata_state(
            &mut backend,
            42,
            b"checkpoint",
            &format_bytes,
        )
        .await
        .expect_err("a volume ID other than the pending one must be refused");

        let rendered = error.to_string();
        assert!(rendered.contains("no pending Redis volume"), "{rendered}");
        assert!(!rendered.contains("sk-seed-secret"), "{rendered}");
        // Only the create-step INCR ran; the refused seed made no Redis call.
        assert_eq!(scripted.commands.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn seed_refuses_a_format_bound_to_another_redis_url_without_redis_writes() {
        let (mut backend, scripted) = scripted_backend(vec![Value::Int(41)]);
        let encryption = EncryptionConfig::new([7; ENCRYPTION_KEY_LENGTH]);
        let identity = sample_identity(&encryption);
        let volume_id = SharedMetadataAdminBackend::create_volume(
            &mut backend,
            "v",
            "u-1",
            encryption.enabled,
            &identity,
        )
        .await
        .expect("volume id");
        let mut format = sample_format(volume_id, "sk-seed-secret");
        format.name = "v".to_owned();
        format.uuid = "u-1".to_owned();
        format.metadata.redis.as_mut().expect("redis binding").url =
            "redis://other.example.invalid:6379/0".to_owned();
        let format_bytes = serde_json::to_vec(&format).expect("format json");

        let error = SharedMetadataAdminBackend::seed_initial_metadata_state(
            &mut backend,
            volume_id,
            b"checkpoint",
            &format_bytes,
        )
        .await
        .expect_err("a format bound to another server must be refused");

        let rendered = error.to_string();
        assert!(
            rendered.contains("does not match the pending"),
            "{rendered}"
        );
        assert!(!rendered.contains("other.example.invalid"), "{rendered}");
        assert_eq!(scripted.commands.lock().unwrap().len(), 1);
    }

    /// Seeds an already active volume whose stored format is `stored`; the first
    /// protocol read is the publish path, so `initialize_volume` must not run.
    async fn seed_over_active_volume(stored: &FormatInfo) -> (MetaResult<()>, Arc<Scripted>) {
        let encryption = EncryptionConfig::new([7; ENCRYPTION_KEY_LENGTH]);
        let identity = sample_identity(&encryption);
        let stored_bytes = serde_json::to_vec(stored).expect("format json");
        let (mut backend, scripted) = scripted_backend_with_writes(
            vec![
                Value::Int(41),                          // create: INCR
                Value::Int(1),                           // seed: EXISTS meta, already active
                Value::BulkString(stored_bytes.clone()), // stored format_info
                Value::BulkString(b"0".to_vec()),        // publish: meta publication_epoch
                Value::Nil, // publish: session list read, empty (after register)
            ],
            vec![Value::Nil], // publish: session register FCALL, refused by the script
        );
        SharedMetadataAdminBackend::create_volume(
            &mut backend,
            "v",
            "u-1",
            encryption.enabled,
            &identity,
        )
        .await
        .expect("volume id");
        let format_bytes = serde_json::to_vec(&sample_format(41, "sk-seed-secret")).expect("json");
        let result = SharedMetadataAdminBackend::seed_initial_metadata_state(
            &mut backend,
            41,
            b"checkpoint",
            &format_bytes,
        )
        .await;
        (result, scripted)
    }

    #[tokio::test]
    async fn seed_resumes_an_active_matching_volume_by_publishing_only() {
        let (result, scripted) = seed_over_active_volume(&sample_format(41, "sk-stored")).await;

        assert!(
            result.is_err(),
            "the refused session FCALL ends the publish"
        );
        let keys = VolumeKeys::new(&RedisKeyPrefix::default_v1(), 41).expect("keys");
        // No initialize_volume: the only write is the publish's session FCALL, and
        // no command follows it, so no reservation or staging ran.
        let commands = scripted.commands.lock().unwrap().clone();
        assert_eq!(
            commands[..4],
            [
                format!(
                    "INCR {}",
                    GlobalKeys::new(&RedisKeyPrefix::default_v1()).vol_next_id
                ),
                format!("EXISTS {}", keys.meta),
                format!("GET {}", keys.format_info),
                format!("HGET {} publication_epoch", keys.meta),
            ]
        );
        // The publish path opens its session next; no initialize FCALL may appear.
        assert!(
            commands[4].starts_with("FCALL sfs_register_session "),
            "{commands:?}"
        );
        for init_fcall in [
            "sfs_reserve_volume_identity",
            "sfs_stage_volume_init",
            "sfs_activate_volume",
        ] {
            assert!(
                !commands.iter().any(|line| line.contains(init_fcall)),
                "{commands:?}"
            );
        }
    }

    #[tokio::test]
    async fn seed_refuses_an_active_volume_with_a_different_identity_without_writes() {
        let mut other = sample_format(41, "sk-stored");
        other.uuid = "u-other".to_owned();

        let (result, scripted) = seed_over_active_volume(&other).await;

        let rendered = result
            .expect_err("a different active identity must be refused")
            .to_string();
        assert!(rendered.contains("different identity"), "{rendered}");
        assert!(!rendered.contains("sk-stored"), "{rendered}");
        // Only the create INCR and the seed's EXISTS and GET ran; nothing was written.
        assert_eq!(scripted.commands.lock().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn delete_volume_unlinks_only_its_own_dynamic_checkpoint_and_proof_keys() {
        let prefix = RedisKeyPrefix::default_v1();
        let keys = VolumeKeys::new(&prefix, 1).expect("keys");
        let format_bytes = serde_json::to_vec(&sample_format(1, "sk-delete-secret")).expect("json");
        let (mut backend, scripted) = scripted_backend_with_writes(
            vec![
                Value::BulkString(format_bytes),
                bulk("owner-token"),
                bulk("1"),
                bulk("1"),
                Value::Nil,    // HGET settings init_token: nothing staged
                Value::Int(1), // EXISTS meta: the volume is fenced first
                // chk:index: generation 3 with two chunks.
                Value::Array(vec![
                    bulk("4:1"),
                    bulk(r#"{"gen":"3","chunks":"2","format":"4","schema":"1"}"#),
                ]),
                // chk:staging: generation 4 with one chunk.
                Value::Array(vec![bulk("4"), bulk(r#"{"chunks":"1"}"#)]),
                // chk:reap: generation 5, one chunk, next index 0.
                Value::Array(vec![bulk("5"), bulk("1:0")]),
                // snap:cat: one snapshot.
                Value::Array(vec![bulk("snap-a"), bulk("{}")]),
            ],
            vec![
                Value::Array(vec![bulk("ok")]), // reclaim-mode fence FCALL (no claim)
                Value::Int(5),                  // dynamic UNLINK
                Value::Int(0),                  // static UNLINK, without meta and format_info
                Value::Array(vec![bulk("ok")]), // release FCALL
                Value::Array(vec![bulk("ok")]), // finish FCALL: meta and format_info
            ],
        );

        let deleted = SharedMetadataAdminBackend::delete_volume(&mut backend, 1)
            .await
            .expect("delete");

        assert_eq!(deleted, 1);
        let commands = scripted.commands.lock().unwrap().clone();
        assert_eq!(commands.len(), 15, "{commands:?}");
        assert!(
            commands[6].starts_with("FCALL sfs_begin_destroy ")
                && commands[6].contains(" reclaim "),
            "without a destroy claim only an abandoned init is deleted: {commands:?}"
        );
        let dynamic = [
            keys.checkpoint_blob_key(3, 0),
            keys.checkpoint_blob_key(3, 1),
            keys.checkpoint_blob_key(4, 0),
            keys.checkpoint_blob_key(5, 0),
            keys.snapshot_proofs_key("snap-a"),
        ];
        assert_eq!(commands[11], format!("UNLINK {}", dynamic.join(" ")));
        // The bulk unlink keeps meta and format_info so a retry can verify identity.
        let bulk: Vec<&str> = commands[12].split_whitespace().collect();
        assert_eq!(bulk[0], "UNLINK");
        assert!(bulk.contains(&keys.settings.as_str()), "{bulk:?}");
        assert!(!bulk.contains(&keys.meta.as_str()) && !bulk.contains(&keys.format_info.as_str()));
        // The identity is released only after the bulk unlink succeeded.
        assert!(commands[13].starts_with("FCALL sfs_release_volume_identity "));
        assert_eq!(commands[14], finish_line(&keys, ""));
        assert!(!commands.iter().any(|line| line.contains("{v:2}")));
    }

    #[tokio::test]
    async fn delete_volume_aborts_a_staged_init_before_unlinking() {
        let format_bytes = serde_json::to_vec(&sample_format(1, "sk-delete-secret")).expect("json");
        // No meta yet, but a staged init token that could still activate.
        let (mut backend, scripted) = scripted_backend_with_writes(
            vec![
                Value::BulkString(format_bytes),
                bulk("tok"), // HGET vol:init_owner 1
                bulk("1"),   // HGET vol:names
                bulk("1"),   // HGET vol:uuids
                bulk("tok"), // HGET settings init_token: staged, so no EXISTS
                bulk("tok"), // recover: HGET vol:init_owner 1
                bulk("tok"), // recover: HGET settings init_token
                Value::Nil,
                Value::Nil,
                Value::Nil,
                Value::Nil,
            ],
            vec![
                Value::Array(vec![bulk("aborted")]), // atomic abort of the staged token
                Value::Array(vec![bulk("ok")]),      // recovery releases the reservation
                Value::Int(1),                       // static UNLINK
                Value::Array(vec![bulk("ok")]),      // finish FCALL
            ],
        );

        SharedMetadataAdminBackend::delete_volume(&mut backend, 1)
            .await
            .expect("delete");

        let commands = scripted.commands.lock().unwrap().clone();
        let count = |needle: &str| commands.iter().filter(|line| line.contains(needle)).count();
        assert_eq!(count("sfs_abort_volume_init"), 1, "{commands:?}");
        assert_eq!(count("sfs_release_volume_identity"), 1, "{commands:?}");
        assert_eq!(count("sfs_begin_destroy"), 0, "{commands:?}");
        let abort = commands
            .iter()
            .position(|line| line.contains("sfs_abort_volume_init"))
            .expect("abort");
        let first_unlink = commands
            .iter()
            .position(|line| line.starts_with("UNLINK "))
            .expect("unlink");
        assert!(abort < first_unlink, "{commands:?}");
    }

    #[tokio::test]
    async fn delete_volume_retry_after_a_lost_release_reply_finishes_the_unlink() {
        let prefix = RedisKeyPrefix::default_v1();
        let keys = VolumeKeys::new(&prefix, 1).expect("keys");
        let format_bytes = serde_json::to_vec(&sample_format(1, "sk-delete-secret")).expect("json");
        // The release ran before the reply was lost: every registry entry is absent,
        // and the fenced volume still holds meta and format_info.
        let (mut backend, scripted) = scripted_backend_with_writes(
            vec![
                Value::BulkString(format_bytes),
                Value::Nil,
                Value::Nil,
                Value::Nil,
                Value::Nil,    // HGET settings init_token
                Value::Int(1), // EXISTS meta (state destroying)
                Value::Nil,
                Value::Nil,
                Value::Array(vec![bulk("5"), bulk("1:0")]),
                Value::Nil,
            ],
            vec![
                Value::Array(vec![bulk("ok")]), // idempotent destroy fence
                Value::Int(1),
                Value::Int(0),
                Value::Array(vec![bulk("ok")]), // finish FCALL
            ],
        );

        SharedMetadataAdminBackend::delete_volume(&mut backend, 1)
            .await
            .expect("retry finishes the delete");

        let commands = scripted.commands.lock().unwrap().clone();
        assert!(
            !commands
                .iter()
                .any(|line| line.contains("sfs_release_volume_identity")),
            "{commands:?}"
        );
        let n = commands.len();
        assert_eq!(
            commands[n - 3],
            format!("UNLINK {}", keys.checkpoint_blob_key(5, 0))
        );
        assert_eq!(commands[n - 1], finish_line(&keys, ""));
    }

    /// The `sfs_finish_destroy` command line for volume 1 and `claim`.
    fn finish_line(keys: &VolumeKeys, claim: &str) -> String {
        format!(
            "FCALL sfs_finish_destroy 2 {} {} {claim}",
            keys.meta, keys.format_info
        )
    }

    /// The confirmed destroy target for stored `format_bytes`.
    fn target(format_bytes: &[u8]) -> DestroyTarget {
        DestroyTarget::new(
            serde_json::from_slice(format_bytes).expect("format"),
            format_bytes.to_vec(),
        )
    }

    fn ok() -> Value {
        Value::Array(vec![bulk("ok")])
    }

    fn refused(code: &str) -> Value {
        Value::Array(vec![bulk("err"), bulk(code)])
    }

    /// Reads `begin_volume_destroy` issues for an active volume before its fence.
    fn active_volume_reads(format_bytes: Vec<u8>) -> Vec<Value> {
        vec![
            Value::BulkString(format_bytes),
            bulk("owner-token"), // HGET vol:init_owner 1
            bulk("1"),           // HGET vol:names
            bulk("1"),           // HGET vol:uuids
            Value::Nil,          // HGET settings init_token: nothing staged
            Value::Int(1),       // EXISTS meta
        ]
    }

    #[tokio::test]
    async fn begin_volume_destroy_fences_without_deleting_and_owns_the_payload() {
        let format_bytes = serde_json::to_vec(&sample_format(1, "sk-delete-secret")).expect("json");
        let target = target(&format_bytes);
        let (mut backend, scripted) =
            scripted_backend_with_writes(active_volume_reads(format_bytes), vec![ok(), ok()]);

        let start = SharedMetadataAdminBackend::begin_volume_destroy(&mut backend, 1, &target)
            .await
            .expect("fence");

        assert!(
            matches!(start, VolumeDestroyStart::OwnsPayload),
            "{start:?}"
        );
        let commands = scripted.commands.lock().unwrap().clone();
        assert_eq!(commands.len(), 8, "{commands:?}");
        // The claim is taken before the fence, which carries the claim token
        // and the exact confirmed format bytes.
        assert!(
            commands[6].starts_with("FCALL sfs_destroy_claim 1 sfs:v1:{global}:vol:init_owner 1 ")
        );
        assert!(commands[6].ends_with(" 120000 claim"), "{commands:?}");
        let token = commands[6].split_whitespace().nth(5).expect("token");
        assert!(commands[7].starts_with("FCALL sfs_begin_destroy 4 "));
        assert!(commands[7].contains(" destroy 0 ") && commands[7].ends_with(token));
        assert!(!commands.iter().any(|line| line.starts_with("UNLINK")));
    }

    #[tokio::test]
    async fn begin_volume_destroy_refuses_a_live_session_before_any_deletion() {
        let format_bytes = serde_json::to_vec(&sample_format(1, "sk-delete-secret")).expect("json");
        let target = target(&format_bytes);
        let (mut backend, scripted) = scripted_backend_with_writes(
            active_volume_reads(format_bytes),
            vec![
                ok(),
                Value::Array(vec![bulk("err"), bulk("VOLUME_SESSIONS_LIVE"), bulk("1")]),
            ],
        );

        let error = SharedMetadataAdminBackend::begin_volume_destroy(&mut backend, 1, &target)
            .await
            .expect_err("a live session must refuse the destroy");

        let rendered = error.to_string();
        assert!(rendered.contains("live client session"), "{rendered}");
        let commands = scripted.commands.lock().unwrap().clone();
        assert!(!commands.iter().any(|line| line.starts_with("UNLINK")));
        assert!(!commands.iter().any(|line| line.contains("release")));
    }

    #[tokio::test]
    async fn begin_volume_destroy_refuses_a_recreated_volume_before_any_write() {
        let format_bytes = serde_json::to_vec(&sample_format(1, "sk-delete-secret")).expect("json");
        let mut old = sample_format(1, "sk-delete-secret");
        old.uuid = "u-old-local".to_owned();
        let old = target(&serde_json::to_vec(&old).expect("json"));
        let (mut backend, scripted) = scripted_backend(vec![Value::BulkString(format_bytes)]);

        let error = SharedMetadataAdminBackend::begin_volume_destroy(&mut backend, 1, &old)
            .await
            .expect_err("a UUID mismatch must refuse");

        assert!(
            matches!(&error, MetaError::UuidMismatch { local, remote }
                if local == "u-old-local" && remote == "u-1"),
            "{error}"
        );
        assert!(!error.to_string().contains("sk-delete-secret"));
        // Only the format read ran: no fence and no deletion.
        assert_eq!(scripted.commands.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn begin_volume_destroy_retry_after_release_keeps_the_payload_prefix() {
        let format_bytes = serde_json::to_vec(&sample_format(1, "sk-delete-secret")).expect("json");
        // An earlier run deleted S3 data and released the identity; the fenced
        // volume still holds meta and format_info, and replacement volume 2 now
        // owns the name and its `<name>/` prefix.
        let target = target(&format_bytes);
        let (mut backend, scripted) = scripted_backend_with_writes(
            replaced_name_reads(format_bytes),
            vec![ok(), ok()], // claim, idempotent fence
        );

        let start = SharedMetadataAdminBackend::begin_volume_destroy(&mut backend, 1, &target)
            .await
            .expect("retry fence");

        assert!(
            matches!(start, VolumeDestroyStart::PayloadNotOwned),
            "a released name must not delete the S3 prefix: {start:?}"
        );
        assert_eq!(scripted.commands.lock().unwrap().len(), 8);
    }

    #[tokio::test]
    async fn begin_volume_destroy_refuses_a_uuid_registered_to_another_volume() {
        let format_bytes = serde_json::to_vec(&sample_format(1, "sk-delete-secret")).expect("json");
        // Replies: format_info GET, owner HGET, name HGET, uuid HGET (volume 2).
        let target = target(&format_bytes);
        let (mut backend, scripted) = scripted_backend(vec![
            Value::BulkString(format_bytes),
            Value::Nil,
            Value::Nil,
            bulk("2"),
        ]);

        let error = SharedMetadataAdminBackend::begin_volume_destroy(&mut backend, 1, &target)
            .await
            .expect_err("a UUID registered to another volume must refuse");

        assert!(error.to_string().contains("does not match"), "{error}");
        assert_eq!(scripted.commands.lock().unwrap().len(), 4);
    }

    /// Retry reads after the identity was released and volume 2 took the name.
    fn replaced_name_reads(format_bytes: Vec<u8>) -> Vec<Value> {
        vec![
            Value::BulkString(format_bytes),
            Value::Nil,    // HGET vol:init_owner 1: released
            bulk("2"),     // HGET vol:names: the replacement
            Value::Nil,    // HGET vol:uuids: released
            Value::Nil,    // HGET settings init_token
            Value::Int(1), // EXISTS meta (state destroying)
        ]
    }

    #[tokio::test]
    async fn destroy_retry_after_name_reuse_skips_the_payload_and_finishes_the_unlink() {
        let prefix = RedisKeyPrefix::default_v1();
        let keys = VolumeKeys::new(&prefix, 1).expect("keys");
        let format_bytes = serde_json::to_vec(&sample_format(1, "sk-delete-secret")).expect("json");
        let target = target(&format_bytes);
        let mut reads = replaced_name_reads(format_bytes.clone());
        reads.extend(replaced_name_reads(format_bytes));
        reads.extend([Value::Nil, Value::Nil, Value::Nil, Value::Nil]); // dynamic key hashes
        let (mut backend, scripted) = scripted_backend_with_writes(
            reads,
            vec![
                ok(),          // begin: claim
                ok(),          // begin: idempotent fence
                ok(),          // delete: claim renewal
                ok(),          // delete: idempotent fence
                Value::Int(0), // static UNLINK
                ok(),          // finish FCALL
            ],
        );

        let start = SharedMetadataAdminBackend::begin_volume_destroy(&mut backend, 1, &target)
            .await
            .expect("fence");
        SharedMetadataAdminBackend::delete_volume(&mut backend, 1)
            .await
            .expect("the retry finishes");

        // The CLI deletes `<name>/` only when the fence reports ownership.
        assert!(
            matches!(start, VolumeDestroyStart::PayloadNotOwned),
            "{start:?}"
        );
        let commands = scripted.commands.lock().unwrap().clone();
        assert!(
            !commands.iter().any(|line| line.contains("release")),
            "{commands:?}"
        );
        assert!(
            !commands.iter().any(|line| line.contains("{v:2}")),
            "{commands:?}"
        );
        let token = commands[6].split_whitespace().nth(5).expect("token");
        assert!(commands[14].contains(" renew"), "{commands:?}");
        assert_eq!(commands.last().expect("finish"), &finish_line(&keys, token));
    }

    #[tokio::test]
    async fn delete_volume_retry_after_a_partial_bulk_unlink_releases_and_finishes() {
        let prefix = RedisKeyPrefix::default_v1();
        let keys = VolumeKeys::new(&prefix, 1).expect("keys");
        let format_bytes = serde_json::to_vec(&sample_format(1, "sk-delete-secret")).expect("json");
        // An earlier run unlinked some static keys (settings among them) and stopped
        // before releasing the identity.
        let (mut backend, scripted) = scripted_backend_with_writes(
            vec![
                Value::BulkString(format_bytes),
                bulk("owner-token"),
                bulk("1"),
                bulk("1"),
                Value::Nil,    // HGET settings init_token: settings already unlinked
                Value::Int(1), // EXISTS meta (state destroying)
                Value::Nil,
                Value::Nil,
                Value::Nil,
                Value::Nil,
            ],
            vec![
                Value::Array(vec![bulk("ok")]), // idempotent destroy fence
                Value::Int(3),                  // static UNLINK of the remaining keys
                Value::Array(vec![bulk("ok")]), // release FCALL
                Value::Array(vec![bulk("ok")]), // finish FCALL
            ],
        );

        SharedMetadataAdminBackend::delete_volume(&mut backend, 1)
            .await
            .expect("the retry finishes");

        let commands = scripted.commands.lock().unwrap().clone();
        let n = commands.len();
        assert!(commands[n - 3].starts_with("UNLINK "), "{commands:?}");
        assert!(
            commands[n - 2].starts_with("FCALL sfs_release_volume_identity ")
                && commands[n - 2].contains("owner-token"),
            "{commands:?}"
        );
        assert_eq!(commands[n - 1], finish_line(&keys, ""));
    }

    #[tokio::test]
    async fn begin_volume_destroy_reports_a_finished_remote_delete_as_gone() {
        // The last UNLINK removed meta and format_info before local cleanup ran.
        let (mut backend, scripted) = scripted_backend(vec![
            Value::Nil,    // GET format_info
            Value::Int(0), // EXISTS meta
            Value::Nil,    // HGET vol:init_owner 1
            Value::Nil,    // HGET vol:uuids u-1
        ]);

        let target = target(&serde_json::to_vec(&sample_format(1, "sk")).expect("json"));
        let start = SharedMetadataAdminBackend::begin_volume_destroy(&mut backend, 1, &target)
            .await
            .expect("nothing remote is left to destroy");

        assert!(matches!(start, VolumeDestroyStart::RemoteGone), "{start:?}");
        assert_eq!(scripted.commands.lock().unwrap().len(), 4);
    }

    #[tokio::test]
    async fn begin_volume_destroy_rolls_back_a_staged_init_and_reports_it_gone() {
        let prefix = RedisKeyPrefix::default_v1();
        let keys = VolumeKeys::new(&prefix, 1).expect("keys");
        let format_bytes = serde_json::to_vec(&sample_format(1, "sk-delete-secret")).expect("json");
        let target = target(&format_bytes);
        // No meta yet, but a staged init token that could still activate.
        let (mut backend, scripted) = scripted_backend_with_writes(
            vec![
                Value::BulkString(format_bytes),
                bulk("tok"), // HGET vol:init_owner 1
                bulk("1"),   // HGET vol:names
                bulk("1"),   // HGET vol:uuids
                bulk("tok"), // HGET settings init_token: staged
                bulk("tok"), // recover: HGET vol:init_owner 1
                bulk("tok"), // recover: HGET settings init_token
                Value::Nil,  // dynamic key hashes
                Value::Nil,
                Value::Nil,
                Value::Nil,
            ],
            vec![
                Value::Array(vec![bulk("aborted")]), // abort removes format_info
                Value::Array(vec![bulk("ok")]),      // recovery releases the reservation
                Value::Int(1),                       // static UNLINK (settings fence field)
                Value::Array(vec![bulk("ok")]),      // finish FCALL
            ],
        );

        let start = SharedMetadataAdminBackend::begin_volume_destroy(&mut backend, 1, &target)
            .await
            .expect("rollback");

        // The CLI skips S3 and delete_volume, which would find no format_info.
        assert!(matches!(start, VolumeDestroyStart::RemoteGone), "{start:?}");
        let commands = scripted.commands.lock().unwrap().clone();
        assert!(
            !commands.iter().any(
                |line| line.contains("sfs_begin_destroy") || line.contains("sfs_destroy_claim")
            )
        );
        assert_eq!(commands.last().expect("finish"), &finish_line(&keys, ""));
    }

    #[tokio::test]
    async fn begin_volume_destroy_without_format_but_with_registry_entries_refuses() {
        let (mut backend, _) = scripted_backend(vec![
            Value::Nil,    // GET format_info
            Value::Int(0), // EXISTS meta
            Value::Nil,    // HGET vol:init_owner 1
            bulk("1"),     // HGET vol:uuids u-1: still registered to this volume
        ]);

        let target = target(&serde_json::to_vec(&sample_format(1, "sk")).expect("json"));
        let error = SharedMetadataAdminBackend::begin_volume_destroy(&mut backend, 1, &target)
            .await
            .expect_err("an inconsistent registry must refuse");

        assert!(
            matches!(&error, MetaError::Storage(message) if message.contains("no stored format")),
            "{error}"
        );
    }

    #[tokio::test]
    async fn reclaim_racing_a_full_destroy_fence_writes_nothing_and_keeps_the_name() {
        // Reclaim read volume 1 as an active, unseeded init; then a full destroy
        // claimed and fenced it. The reclaim-mode fence sees `destroy_claim`
        // atomically and replies `seeded`, so reclaim stops with nothing written.
        let (mut backend, scripted) = scripted_backend_with_writes(
            vec![
                bulk("1"), // HGET vol:names v
                Value::Array(vec![
                    bulk("name"),
                    bulk("v"),
                    bulk("uuid"),
                    bulk("u-1"),
                    bulk("state"),
                    bulk("active"),
                    bulk("version"),
                    bulk("0"),
                ]),
            ],
            vec![Value::Array(vec![bulk("seeded")])],
        );

        let reclaimed = SharedMetadataAdminBackend::reclaim_abandoned_init(&mut backend, "v")
            .await
            .expect("reclaim");

        assert!(!reclaimed, "a destroy in progress must keep the name");
        let commands = scripted.commands.lock().unwrap().clone();
        assert_eq!(commands.len(), 3, "{commands:?}");
        assert!(
            commands[2].starts_with("FCALL sfs_begin_destroy 4 ")
                && commands[2].contains(" reclaim ")
        );
        assert!(
            !commands
                .iter()
                .any(|line| line.starts_with("UNLINK") || line.contains("release"))
        );
    }

    #[tokio::test]
    async fn begin_volume_destroy_refuses_a_changed_storage_binding_with_zero_writes() {
        let stored = serde_json::to_vec(&sample_format(1, "sk-delete-secret")).expect("json");
        let mut shown = sample_format(1, "sk-delete-secret");
        shown.bucket = "shown-bucket".to_owned();
        let shown = target(&serde_json::to_vec(&shown).expect("json"));
        let (mut backend, scripted) = scripted_backend(vec![Value::BulkString(stored)]);

        let error = SharedMetadataAdminBackend::begin_volume_destroy(&mut backend, 1, &shown)
            .await
            .expect_err("a changed binding must refuse");

        let rendered = error.to_string();
        assert!(rendered.contains("S3 binding changed"), "{rendered}");
        assert!(!rendered.contains("sk-delete-secret"), "{rendered}");
        // Only the format read ran: no claim, no fence.
        assert_eq!(scripted.commands.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn begin_volume_destroy_reports_a_binding_changed_inside_the_fence() {
        // `umeta` committed between the reads and the fence: the fence compares
        // the stored bytes atomically and refuses with nothing written.
        let format_bytes = serde_json::to_vec(&sample_format(1, "sk")).expect("json");
        let target = target(&format_bytes);
        let (mut backend, _) = scripted_backend_with_writes(
            active_volume_reads(format_bytes),
            vec![ok(), refused("STORAGE_BINDING_CHANGED")],
        );

        let error = SharedMetadataAdminBackend::begin_volume_destroy(&mut backend, 1, &target)
            .await
            .expect_err("the fence must refuse");

        assert!(error.to_string().contains("S3 binding changed"), "{error}");
    }

    #[tokio::test]
    async fn second_destroy_with_a_live_foreign_claim_refuses_before_the_fence() {
        let format_bytes = serde_json::to_vec(&sample_format(1, "sk")).expect("json");
        let target = target(&format_bytes);
        let (mut backend, scripted) = scripted_backend_with_writes(
            active_volume_reads(format_bytes),
            vec![refused("DESTROY_IN_PROGRESS")],
        );

        let error = SharedMetadataAdminBackend::begin_volume_destroy(&mut backend, 1, &target)
            .await
            .expect_err("a live foreign claim must refuse");

        assert!(error.to_string().contains("another destroy"), "{error}");
        let commands = scripted.commands.lock().unwrap().clone();
        assert_eq!(commands.len(), 7, "{commands:?}");
        assert!(
            !commands
                .iter()
                .any(|line| line.contains("sfs_begin_destroy"))
        );
    }

    #[tokio::test]
    async fn repeated_begin_reuses_the_claim_token() {
        let format_bytes = serde_json::to_vec(&sample_format(1, "sk")).expect("json");
        let target = target(&format_bytes);
        let mut reads = active_volume_reads(format_bytes.clone());
        reads.extend(active_volume_reads(format_bytes));
        let (mut backend, scripted) =
            scripted_backend_with_writes(reads, vec![ok(), ok(), ok(), ok()]);

        for _ in 0..2 {
            SharedMetadataAdminBackend::begin_volume_destroy(&mut backend, 1, &target)
                .await
                .expect("fence");
        }

        let commands = scripted.commands.lock().unwrap().clone();
        assert_eq!(
            commands[6], commands[14],
            "same claim command: {commands:?}"
        );
        assert_eq!(
            commands[7], commands[15],
            "same fence command: {commands:?}"
        );
    }

    #[tokio::test]
    async fn claimed_delete_refuses_a_release_without_a_valid_claim() {
        let format_bytes = serde_json::to_vec(&sample_format(1, "sk")).expect("json");
        let target = target(&format_bytes);
        let mut reads = active_volume_reads(format_bytes.clone());
        reads.extend(active_volume_reads(format_bytes));
        reads.extend([Value::Nil, Value::Nil, Value::Nil, Value::Nil]); // dynamic key hashes
        let (mut backend, scripted) = scripted_backend_with_writes(
            reads,
            vec![
                ok(),          // begin: claim
                ok(),          // begin: fence
                ok(),          // delete: renewal
                ok(),          // delete: idempotent fence
                Value::Int(0), // static UNLINK
                refused("DESTROY_CLAIM_LOST"),
            ],
        );
        SharedMetadataAdminBackend::begin_volume_destroy(&mut backend, 1, &target)
            .await
            .expect("fence");

        let error = SharedMetadataAdminBackend::delete_volume(&mut backend, 1)
            .await
            .expect_err("a lapsed claim must not release the name");

        assert!(error.to_string().contains("destroy claim"), "{error}");
        let commands = scripted.commands.lock().unwrap().clone();
        let token = commands[6].split_whitespace().nth(5).expect("token");
        let release = commands.last().expect("release");
        assert!(
            release.starts_with("FCALL sfs_release_volume_identity ") && release.ends_with(token)
        );
        assert!(
            !commands
                .iter()
                .any(|line| line.contains("sfs_finish_destroy"))
        );
    }

    #[tokio::test]
    async fn claimed_delete_with_a_lapsed_claim_unlinks_nothing() {
        let format_bytes = serde_json::to_vec(&sample_format(1, "sk")).expect("json");
        let target = target(&format_bytes);
        let mut reads = active_volume_reads(format_bytes.clone());
        reads.extend(active_volume_reads(format_bytes));
        let (mut backend, scripted) =
            scripted_backend_with_writes(reads, vec![ok(), ok(), refused("DESTROY_CLAIM_LOST")]);
        SharedMetadataAdminBackend::begin_volume_destroy(&mut backend, 1, &target)
            .await
            .expect("fence");

        SharedMetadataAdminBackend::delete_volume(&mut backend, 1)
            .await
            .expect_err("a lapsed claim must refuse");

        let commands = scripted.commands.lock().unwrap().clone();
        assert!(
            commands.last().expect("renew").ends_with(" renew"),
            "{commands:?}"
        );
        assert!(!commands.iter().any(|line| line.starts_with("UNLINK")));
    }

    #[tokio::test]
    async fn unclaimed_delete_of_a_seeded_volume_refuses() {
        let format_bytes = serde_json::to_vec(&sample_format(1, "sk")).expect("json");
        let (mut backend, scripted) = scripted_backend_with_writes(
            active_volume_reads(format_bytes),
            vec![Value::Array(vec![bulk("seeded")])],
        );

        let error = SharedMetadataAdminBackend::delete_volume(&mut backend, 1)
            .await
            .expect_err("only `studiofs destroy` deletes a seeded volume");

        assert!(error.to_string().contains("not an abandoned"), "{error}");
        let commands = scripted.commands.lock().unwrap().clone();
        assert!(!commands.iter().any(|line| line.starts_with("UNLINK")));
    }

    #[tokio::test]
    async fn renewal_needs_this_sessions_claim_and_renews_it() {
        let format_bytes = serde_json::to_vec(&sample_format(1, "sk")).expect("json");
        let target = target(&format_bytes);
        let (mut backend, scripted) =
            scripted_backend_with_writes(active_volume_reads(format_bytes), vec![ok(), ok(), ok()]);

        SharedMetadataAdminBackend::renew_destroy_claim(&mut backend, 1)
            .await
            .expect_err("no claim yet");
        assert!(scripted.commands.lock().unwrap().is_empty());

        SharedMetadataAdminBackend::begin_volume_destroy(&mut backend, 1, &target)
            .await
            .expect("fence");
        SharedMetadataAdminBackend::renew_destroy_claim(&mut backend, 1)
            .await
            .expect("renew");

        let commands = scripted.commands.lock().unwrap().clone();
        let claim = commands[6].strip_suffix(" claim").expect("claim mode");
        assert_eq!(commands[8], format!("{claim} renew"));
    }

    #[tokio::test]
    async fn read_volume_destroy_target_reads_only() {
        let format_bytes = serde_json::to_vec(&sample_format(1, "sk-delete-secret")).expect("json");
        let (mut backend, scripted) =
            scripted_backend(vec![Value::BulkString(format_bytes.clone())]);

        let target = SharedMetadataAdminBackend::read_volume_destroy_target(&mut backend, 1, "u-1")
            .await
            .expect("read")
            .expect("present");

        assert_eq!(target.stored_bytes(), format_bytes.as_slice());
        assert_eq!(target.format().bucket, "bucket");
        assert!(!format!("{target:?}").contains("sk-delete-secret"));
        let commands = scripted.commands.lock().unwrap().clone();
        assert_eq!(
            commands,
            vec![format!(
                "GET {}",
                VolumeKeys::new(&RedisKeyPrefix::default_v1(), 1)
                    .expect("keys")
                    .format_info
            )]
        );
    }

    #[test]
    fn debug_never_prints_the_connection_url() {
        let (backend, _) = scripted_backend(Vec::new());
        assert_eq!(format!("{backend:?}"), "RedisMetadataAdminBackend { .. }");
    }
}
