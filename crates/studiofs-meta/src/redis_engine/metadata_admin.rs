//! Redis implementation of the backend-neutral CLI administration port
//! [`SharedMetadataAdminBackend`](crate::shared_metadata::admin::SharedMetadataAdminBackend).
//!
//! Each method delegates to an existing Redis engine helper. Operations with no
//! helper yet fail closed with a typed [`MetaError::Storage`](crate::engine::MetaError::Storage)
//! that names the gap instead of inventing protocol. Dump and load
//! read and write the backend-neutral dump content; see `export_volume` and
//! `restore_volume` below.
//!
//! Volume creation spans three trait calls on one session: `create_volume`
//! allocates the ID and keeps the pending init here, then
//! `seed_initial_metadata_state` initializes the volume under that ID.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::shared_metadata::byos::{
    Image, Protection, Stream,
    archive::{Pair, refused, registration},
};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use crate::client_sessions::ClientSession;
use crate::compat::ClientCapabilities;
use crate::engine::{BootstrapCheckpointDescriptor, CheckpointEncoding, MetaError, MetaResult};
use crate::events::decode_event_with_type;
use crate::schema::FormatInfo;
use crate::schema::{MetadataBackend, PayloadRefState, RegularFileBaseState};
use crate::shared_metadata::admin::{
    ALLOCATOR_COUNTERS, AdminFuture, DestroyTarget, RestoreTargetStateKind, SchemaAction,
    SchemaComponentRecord, SharedAdminError, SharedCounterRecord, SharedEventRecord,
    SharedMetadataAdminBackend, SharedMetadataStateRecord, SharedSchemaStatus, SharedVolumeExport,
    SharedVolumeHead, SharedVolumeRecord, SharedVolumeRestore, VolumeDestroyStart,
    rebind_shared_volume_id,
};
use crate::shared_metadata::error::{SharedMetadataError, SharedMetadataResult};
use crate::shared_metadata::lifecycle::crypto::{
    VolumeCryptoKeyRecord, VolumeIdentityProvisioning, validate_volume_crypto_provisioning,
};
use crate::shared_metadata::lifecycle::trash_authority::advance_volume_settings_from_event;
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
    BeginDestroyReply, DestroyFence, LuaRestoreBegin, LuaRestoredEvent, LuaRetainedUpsert,
    begin_destroy_cmd, decode_begin_destroy_reply, decode_release_volume_identity_reply,
    decode_restore_begin_reply, decode_restore_event_page_reply, decode_restore_reachability_reply,
    release_volume_identity_cmd, restore_event_page_cmd, restore_reachability_cmd,
    restore_volume_begin_cmd,
};
use super::publish::fold_inode_objects;
use super::replay::{read_event_page, read_head_state};
use super::retained::{retained_authority_upserts, seed_chunks, send_seed_chunk};
use super::settings::{
    HashFields, bytes_of, execute_durable, execute_fcall, integrity, query, read_hash,
};
use super::shared_adapter::RedisEventLogAdapter;
use super::transport::{RedisCommandTransport, query_typed};
use super::volume_admin::{AdminSession, RedisVolumeAdminBackend};
use super::wire_bytes::{
    MAX_CLIENT_ID_BYTES, MAX_EVENTS_PER_PUBLISHED_BATCH, MAX_PUBLISH_BATCH_BYTES,
};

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
    /// The volume created by this session and not yet seeded.
    pending: Option<PendingVolumeInit>,
    /// The full destroy this session fenced.
    destroy: Option<ActiveDestroy>,
}

/// A full destroy's volume and the format the operator confirmed. Holds S3
/// credentials, so it intentionally has no `Debug` derive.
struct ActiveDestroy {
    volume_id: i64,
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

    fn active_destroy(&self, volume_id: i64) -> Option<&DestroyTarget> {
        self.destroy
            .as_ref()
            .filter(|destroy| destroy.volume_id == volume_id)
            .map(|destroy| &destroy.target)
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
        // A stopped volume can recover a missing registry only with its
        // matching server-wide library. Never install or replace code here.
        super::bootstrap::ensure_library_loaded(adapter.transport(), &ctx).await?;
        return Ok(SharedSchemaStatus {
            recorded,
            action: SchemaAction::Explicit,
            pending: vec![INSTALL_STEP.to_owned()],
        });
    }
    // A present but different or partial layout fails closed here.
    validate_layout_and_library(adapter.transport(), &global, &ctx).await?;
    Ok(SharedSchemaStatus {
        recorded,
        action: SchemaAction::None,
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
    validate_layout_and_library(adapter.transport(), &globals, &ctx)
        .await
        .map_err(admin_meta)?;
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
    let head = read_head_state(adapter.transport(), &keys, &ctx)
        .await
        .map_err(admin_meta)?;
    let policy = head.policy.ok_or(MetaError::VolumeProtocolRejected(
        crate::volume_protocol::ProtocolRejection::Missing,
    ))?;
    policy.check_mount_reads(MetadataBackend::RedisCompatible)?;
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
        cursor = RemoteApplyCoordinator::validated_tail_cursor(cursor, target, &page.rows)
            .map_err(SharedAdminError::Meta)?;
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

/// Reads and validates a volume's BYOS extension state after fencing, returning
/// its state key and every active or retired per-attachment credential key.
/// Returns `Ok(None)` when the extension key is absent and enforces the 80 MiB
/// cap atomically in Valkey via `EVAL_RO` before transferring any value bytes.
async fn byos_teardown_keys(
    transport: &dyn RedisCommandTransport,
    prefix: &super::keyspace::RedisKeyPrefix,
    keys: &VolumeKeys,
    volume_id: i64,
    volume_uuid: &str,
    ctx: &RemoteCallContext,
) -> MetaResult<Option<(String, Vec<String>)>> {
    let state_key = super::byos::state_key(prefix, volume_id);
    let present: bool = query_typed(
        transport,
        redis::cmd("EXISTS").arg(&state_key),
        OP_DELETE,
        ctx,
    )
    .await?;
    if !present {
        return Ok(None);
    }
    let volume = uuid::Uuid::parse_str(volume_uuid)
        .map(|uuid| *uuid.as_bytes())
        .map_err(|_| {
            MetaError::Storage(
                "volume BYOS extension has invalid volume UUID; refusing to delete".to_owned(),
            )
        })?;
    let mut probe = redis::cmd("EVAL_RO");
    probe
        .arg(include_str!("lua/byos_v1.lua"))
        .arg(4)
        .arg(&keys.meta)
        .arg(&keys.proto)
        .arg(&keys.sess_data)
        .arg(&state_key)
        .arg("teardown")
        .arg(volume_uuid);
    let (status, head, bytes): (i64, u64, Option<Vec<u8>>) =
        query_typed(transport, &probe, OP_DELETE, ctx).await?;
    if status != 0 {
        return Err(MetaError::Storage(
            "volume BYOS extension state is corrupt; refusing to delete".to_owned(),
        ));
    }
    let Some(bytes) = bytes else {
        return Ok(None);
    };
    let image = super::byos::decode(volume, head, &bytes)
        .and_then(|stream| stream.current())
        .map_err(|_| {
            MetaError::Storage(
                "volume BYOS extension state is corrupt; refusing to delete".to_owned(),
            )
        })?;
    let credentials = image
        .attachment_ids()
        .into_iter()
        .map(|id| super::byos::credential_key(&state_key, id))
        .collect();
    Ok(Some((state_key, credentials)))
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
/// Without a full destroy's confirmed format (`target` is `None`), only an
/// abandoned init is deleted: the reclaim-mode fence refuses anything else.
async fn delete_volume(
    adapter: &RedisEventLogAdapter,
    volume_id: i64,
    target: Option<&DestroyTarget>,
) -> MetaResult<u64> {
    let fenced = verify_and_fence(adapter, volume_id, target).await?;
    unlink_fenced_volume(adapter, volume_id, fenced).await
}

/// The unlink tail of [`delete_volume`] for a volume [`verify_and_fence`] fenced.
/// `meta` and `format_info` go last, by a plain `UNLINK`: a staged init's token
/// was already aborted (or its activation fenced) by [`verify_and_fence`], so
/// this never removes the `format_info` of an init that can still activate.
async fn unlink_fenced_volume(
    adapter: &RedisEventLogAdapter,
    volume_id: i64,
    fenced: FencedVolume,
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

    // Enumerated after the fence, so no new checkpoint, proof or BYOS key can appear.
    let mut dynamic = dynamic_volume_keys(transport, &keys, &ctx).await?;
    let byos_state = byos_teardown_keys(
        transport,
        adapter.prefix(),
        &keys,
        volume_id,
        &format.uuid,
        &ctx,
    )
    .await?
    .map(|(state_key, credentials)| {
        dynamic.extend(credentials);
        state_key
    });
    unlink_in_batches(transport, &dynamic, &ctx).await?;
    let last = [keys.meta.as_str(), keys.format_info.as_str()];
    let mut bulk: Vec<String> = keys
        .all_volume_keys()
        .into_iter()
        .filter(|key| !last.contains(key))
        .map(str::to_owned)
        .collect();
    if let Some(state_key) = byos_state {
        bulk.push(state_key);
    }
    unlink_in_batches(transport, &bulk, &ctx).await?;
    if let Some(owner) = release_owner {
        let release = release_volume_identity_cmd(
            globals.volume_identity_keys(),
            volume_id,
            &format.name,
            &format.uuid,
            &owner,
        );
        decode_release_volume_identity_reply(
            execute_fcall(transport, &release, OP_DELETE, &ctx).await?,
        )?;
    }
    let last: Vec<String> = last.iter().map(|key| (*key).to_owned()).collect();
    unlink_in_batches(transport, &last, &ctx).await?;
    Ok(1)
}

/// [`SharedMetadataAdminBackend::begin_volume_destroy`] for Redis.
async fn begin_volume_destroy(
    adapter: &RedisEventLogAdapter,
    volume_id: i64,
    target: &DestroyTarget,
) -> MetaResult<VolumeDestroyStart> {
    let fenced = match verify_and_fence(adapter, volume_id, Some(target)).await {
        Err(MetaError::NotFormatted) => return Ok(VolumeDestroyStart::RemoteGone),
        result => result?,
    };
    if !fenced.active {
        // Never activated, so it never served a payload: no writer can act on it,
        // and a rolled-back init already removed `format_info`, which a later
        // `delete_volume` would need. Remove the leftovers now.
        unlink_fenced_volume(adapter, volume_id, fenced).await?;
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
    let Some(stored) = read_stored_format(adapter, &keys, &ctx).await? else {
        return match missing_format_error(adapter, &keys, volume_id, Some(uuid), &ctx).await? {
            MetaError::NotFormatted => Ok(None),
            error => Err(error),
        };
    };
    if stored.format().uuid != uuid {
        return Err(MetaError::UuidMismatch {
            local: uuid.to_owned(),
            remote: stored.format().uuid.clone(),
        });
    }
    Ok(Some(stored))
}

/// Reads and decodes the stored `format_info`, `None` when absent.
async fn read_stored_format(
    adapter: &RedisEventLogAdapter,
    keys: &VolumeKeys,
    ctx: &RemoteCallContext,
) -> MetaResult<Option<DestroyTarget>> {
    let mut get = redis::cmd("GET");
    get.arg(&keys.format_info);
    bytes_of(&query(adapter.transport(), &get, OP_DELETE, ctx).await?)
        .map(DestroyTarget::from_stored)
        .transpose()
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
/// for a full destroy, against the confirmed `target` format before anything is
/// written), recovers a staged init, and fences an active volume with
/// `sfs_begin_destroy`: as a full destroy with `target`, else only as an
/// abandoned init (reclaim mode). Repeatable: a volume already fenced by a full
/// destroy replies `ok` with zero writes.
async fn verify_and_fence(
    adapter: &RedisEventLogAdapter,
    volume_id: i64,
    target: Option<&DestroyTarget>,
) -> MetaResult<FencedVolume> {
    let ctx = admin_ctx();
    let transport = adapter.transport();
    let keys = adapter.volume_keys(volume_id)?;

    let expected_uuid = target.map(|target| target.format().uuid.as_str());
    let Some(stored) = read_stored_format(adapter, &keys, &ctx).await? else {
        return Err(missing_format_error(adapter, &keys, volume_id, expected_uuid, &ctx).await?);
    };
    if let Some(target) = target {
        if stored.format().uuid != target.format().uuid {
            return Err(MetaError::UuidMismatch {
                local: target.format().uuid.clone(),
                remote: stored.format().uuid.clone(),
            });
        }
        // `studiofs umeta` may have changed the S3 binding since it was shown.
        if stored.stored_bytes() != target.stored_bytes() {
            return Err(MetaError::Storage(
                "the volume's stored S3 binding changed after it was shown; nothing was deleted, rerun destroy".to_owned(),
            ));
        }
    }
    let format = stored.format().clone();

    let mut release_owner = read_release_owner(adapter, volume_id, &format, &ctx).await?;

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
        let mode = match target {
            Some(target) => DestroyFence::Destroy {
                expected_format: target.stored_bytes(),
            },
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
        // Re-read once fenced: a reclaim that fenced this volume first may have
        // released the identity meanwhile, and no release can start afterwards
        // except by a destroy of this same volume, so ownership is decided on
        // post-fence state.
        release_owner = read_release_owner(adapter, volume_id, &format, &ctx).await?;
    }

    Ok(FencedVolume {
        format,
        release_owner,
        active,
    })
}

/// The init owner a release of `volume_id`'s global identity must present, or
/// `None` once the registry no longer names it. Refuses when the registry names
/// another volume for its name or UUID, or is partially present.
async fn read_release_owner(
    adapter: &RedisEventLogAdapter,
    volume_id: i64,
    format: &FormatInfo,
    ctx: &RemoteCallContext,
) -> MetaResult<Option<String>> {
    let globals = adapter.global_keys();
    let owner = hget_text(
        adapter,
        &globals.vol_init_owner,
        &volume_id.to_string(),
        OP_DELETE,
        ctx,
    )
    .await?;
    let name_id = hget_text(adapter, &globals.vol_names, &format.name, OP_DELETE, ctx).await?;
    let uuid_id = hget_text(adapter, &globals.vol_uuids, &format.uuid, OP_DELETE, ctx).await?;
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
    let release_owner = owner.filter(|_| {
        name_id.as_deref() == Some(id_text.as_str()) && uuid_id.as_deref() == Some(id_text.as_str())
    });
    if names_elsewhere || (registry_present && release_owner.is_none()) {
        return Err(MetaError::Storage(format!(
            "volume {volume_id} identity does not match its global registry entries; refusing to delete"
        )));
    }
    Ok(release_owner)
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
/// unfinished, and reports whether it did.
///
/// Every decision that a concurrent init could invalidate is made atomically by
/// the server:
/// - With `meta`, the reclaim-mode `sfs_begin_destroy` fences the volume only if
///   its checkpoint is unpublished, no session lease is live, and its stage is
///   at least [`RECLAIM_MIN_AGE`] old; the head may have moved, as an
///   interrupted `load` leaves it at the restored tail. A volume seeded in the
///   meantime is reported as `false` with nothing written.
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
/// Resumable within this admin session: an already active volume is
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
        activate_pending_volume(adapter, pending, &format, &VolumeSettings::default(), &ctx).await?
    };
    let seed = SeedCheckpoint {
        volume_id,
        head_version: 0,
        checkpoint_version: 0,
        encoding: BASELINE_CHECKPOINT_ENCODING,
        checkpoint,
        format_info: format_info_bytes,
    };
    publish_seed_checkpoint(adapter, &keys, &seed, &ctx)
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
    settings: &VolumeSettings,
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
        settings,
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

/// The baseline `4:1` serving checkpoint encoding, the slot `meta` mirrors.
const BASELINE_CHECKPOINT_ENCODING: CheckpointEncoding = CheckpointEncoding {
    format: BASELINE_SERVING_CHECKPOINT_FORMAT as i16,
    schema: BASELINE_SERVING_CHECKPOINT_SCHEMA as i16,
};

/// A checkpoint an admin step publishes: the head-0 checkpoint of `init`, or
/// the restored checkpoint of `load`.
struct SeedCheckpoint<'a> {
    volume_id: i64,
    head_version: i64,
    checkpoint_version: i64,
    encoding: CheckpointEncoding,
    checkpoint: &'a [u8],
    format_info: &'a [u8],
}

/// Publishes `seed` under a registered publication session and a checkpoint
/// lease, the same fences the mounted publisher uses.
async fn publish_seed_checkpoint(
    adapter: &Arc<RedisEventLogAdapter>,
    keys: &VolumeKeys,
    seed: &SeedCheckpoint<'_>,
    ctx: &RemoteCallContext,
) -> MetaResult<()> {
    let backend = RedisVolumeAdminBackend::over(Arc::clone(adapter));
    let session = backend.open_session(seed.volume_id, ctx).await?;
    let published = publish_under_session(adapter, keys, &session, seed, ctx).await;
    backend.close_session(&session, ctx).await;
    published
}

async fn publish_under_session(
    adapter: &Arc<RedisEventLogAdapter>,
    keys: &VolumeKeys,
    session: &AdminSession,
    seed: &SeedCheckpoint<'_>,
    ctx: &RemoteCallContext,
) -> MetaResult<()> {
    let transport = adapter.transport();
    let lease: LeaseToken = claim_checkpoint_lease(
        transport,
        keys,
        &session.owner,
        SEED_CHECKPOINT_LEASE_TTL,
        ctx,
    )
    .await?
    .ok_or_else(|| {
        MetaError::Storage(
            "the checkpoint lease is held by another publisher; the checkpoint was not published"
                .to_owned(),
        )
    })?;
    let request = CheckpointPublishRequest {
        volume_id: seed.volume_id,
        metadata_format_version: SHARED_VOLUME_FORMAT.current,
        head_version: seed.head_version,
        checkpoint_version: seed.checkpoint_version,
        // A restored tail's bytes all count as after the checkpoint.
        total_event_payload_bytes: 0,
        checkpoint_bytes: Arc::new(seed.checkpoint.to_vec()),
        checkpoint_sha256: Sha256::digest(seed.checkpoint).into(),
        format_info_bytes: seed.format_info.to_vec(),
        encoding: seed.encoding,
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
    // The compatibility report needs the actual format and identity even if
    // policy decoding will subsequently refuse this volume.
    use super::settings::{field_str, field_u64};
    const OP: &str = "read_volume_head";
    let fields = read_hash(adapter.transport(), &keys.meta, OP, &ctx).await?;
    if fields.is_empty() {
        return Ok(None);
    }
    let format = u16::try_from(field_u64(&fields, "metadata_format_version", OP)?)
        .map_err(|_| integrity(OP, "metadata format is out of range"))?;
    let head_version = i64::try_from(field_u64(&fields, "version", OP)?)
        .map_err(|_| integrity(OP, "head version is out of range"))?;
    Ok(Some(SharedVolumeHead {
        format: Some(format),
        head_version,
        uuid: field_str(&fields, "uuid", OP)?.to_owned(),
    }))
}

/// Refuses when `volume_id` holds no volume or a volume other than `expected`,
/// for example after a stale local binding.
async fn verify_volume_uuid(
    adapter: &RedisEventLogAdapter,
    volume_id: i64,
    expected: &str,
) -> MetaResult<()> {
    let remote = match adapter.fetch_volume_uuid(volume_id, &admin_ctx()).await {
        Err(SharedMetadataError::NotFound { .. }) => String::new(),
        other => other?,
    };
    if remote != expected {
        return Err(MetaError::UuidMismatch {
            local: expected.to_owned(),
            remote,
        });
    }
    Ok(())
}

async fn read_client_sessions(
    adapter: &RedisEventLogAdapter,
    volume_id: i64,
) -> MetaResult<Vec<ClientSession>> {
    let ctx = admin_ctx();
    Ok(SharedSessionPort::list_sessions(adapter, volume_id, &ctx).await?)
}

const OP_EXPORT: &str = "export volume";
const OP_RESTORE: &str = "restore volume";
/// Audit actor of the policy a load installs.
const RESTORE_ACTOR: &str = "studiofs load";

fn admin_meta(error: SharedMetadataError) -> SharedAdminError {
    SharedAdminError::Meta(error.into())
}

/// Snapshot v2 catalog entries that are not `deleted`, as PostgreSQL counts
/// `snapshot_catalog` rows: a `deleting` entry may still pin payload.
fn live_catalog_entries(catalog: HashFields) -> SharedMetadataResult<u64> {
    let mut live = 0;
    for entry in catalog.values() {
        let lifecycle = serde_json::from_slice::<serde_json::Value>(entry)
            .ok()
            .and_then(|entry| entry.get("lifecycle")?.as_str().map(str::to_owned))
            .ok_or_else(|| integrity(OP_EXPORT, "snapshot catalog entry is malformed"))?;
        if lifecycle != "deleted" {
            live += 1;
        }
    }
    Ok(live)
}

fn portable_protocol(policy: Option<VolumeProtocol>) -> VolumeProtocol {
    // The unactivated v1 registry has no proto hash. read_head_state
    // synthesizes an epoch-zero baseline for live fencing. Portable dumps
    // and PostgreSQL require a positive initial epoch. Never rewrite the
    // source registry or normalize a non-baseline policy.
    let baseline = VolumeProtocol::baseline_for(MetadataBackend::RedisCompatible);
    let mut volume_protocol = policy.unwrap_or_else(|| baseline.clone());
    if volume_protocol.epoch == 0
        && volume_protocol.write_requirement == baseline.write_requirement
        && volume_protocol.requirements == baseline.requirements
    {
        volume_protocol.epoch = baseline.epoch;
    }
    volume_protocol
}

/// Reads a dump of one Redis volume (`studiofs dump`).
///
/// Redis has no multi-key read snapshot, so the export pins and downloads the
/// published baseline checkpoint, pages the tail up to the head that pin saw,
/// and finally re-reads the head and allocator counters: a writer that moved
/// either, a newer checkpoint, or a policy change fails the export instead of producing a torn dump. The
/// snapshot catalog is counted after that re-read, because a snapshot capture
/// does not move the head.
/// `dump` refuses live client sessions before and after it calls this.
async fn export_volume(
    adapter: &RedisEventLogAdapter,
    volume_id: i64,
) -> Result<SharedVolumeExport, SharedAdminError> {
    Ok(export_inner(adapter, volume_id, None).await?.0)
}

async fn export_inner(
    adapter: &RedisEventLogAdapter,
    volume_id: i64,
    permit: Option<&Protection>,
) -> Result<(SharedVolumeExport, Option<Pair>), SharedAdminError> {
    let ctx = admin_ctx();
    let transport = adapter.transport();
    let keys = adapter.volume_keys(volume_id).map_err(admin_meta)?;
    let head = match read_head_state(transport, &keys, &ctx).await {
        Err(SharedMetadataError::NotFound { .. }) => {
            return Err(SharedAdminError::VolumeNotFound { volume: volume_id });
        }
        other => other.map_err(admin_meta)?,
    };
    if !head.checkpoint_published {
        return Err(SharedAdminError::CheckpointNotPublished {
            volume: volume_id,
            state: "pending".to_owned(),
        });
    }
    let baseline = CompatibleCheckpointQuery {
        min_format: BASELINE_CHECKPOINT_ENCODING.format,
        max_format: BASELINE_CHECKPOINT_ENCODING.format,
        min_schema: BASELINE_CHECKPOINT_ENCODING.schema,
        max_schema: BASELINE_CHECKPOINT_ENCODING.schema,
        excluded: Vec::new(),
    };
    let descriptor = read_compatible_checkpoint(transport, &keys, &baseline, &ctx)
        .await
        .map_err(admin_meta)?
        .descriptor;

    let diagnostics = RedisDiagnosticsRecorder::default();
    let target = descriptor.remote_head_version;
    let mut events = Vec::new();
    let mut cursor = descriptor.checkpoint_version;
    while cursor < target {
        let request = ReplayPageRequest {
            volume_id,
            after_version: cursor,
            target_version: target,
            max_batches: REPLAY_PAGE_BATCHES,
            max_response_bytes: REPLAY_PAGE_BYTES,
        };
        let page = read_event_page(transport, &keys, &request, &diagnostics, &ctx)
            .await
            .map_err(admin_meta)?;
        let Some(last) = page.last_batch_version else {
            return Err(SharedAdminError::Meta(MetaError::ReplayGap {
                local_version: cursor,
                first_available_version: cursor,
                target_version: target,
            }));
        };
        events.extend(page.rows.into_iter().map(|row| SharedEventRecord {
            batch_version: row.batch_version,
            event_type: row.event_type,
            event_payload: row.event_payload,
            client_id: (!row.client_id.is_empty()).then_some(row.client_id),
            // A load from a dump without timestamps writes 0.
            client_timestamp: row.client_timestamp.filter(|timestamp| *timestamp != 0),
        }));
        cursor = last;
    }

    let stored: HashFields = read_hash(transport, &keys.counters, OP_EXPORT, &ctx)
        .await
        .map_err(admin_meta)?;
    let mut counters = Vec::with_capacity(ALLOCATOR_COUNTERS.len());
    for name in ALLOCATOR_COUNTERS {
        // Preserve absence for the shared initial-volume check. Inventing a
        // next value here could make an incomplete registration look fresh.
        let Some(raw) = stored.get(name.as_bytes()) else {
            continue;
        };
        let last = std::str::from_utf8(raw)
            .ok()
            .and_then(|text| text.parse::<i64>().ok())
            .filter(|last| (0..1 << 53).contains(last))
            .ok_or_else(|| admin_meta(integrity(OP_EXPORT, "allocator counter is malformed")))?;
        counters.push(SharedCounterRecord {
            name: name.to_owned(),
            value: last + 1,
        });
    }
    let schema_revisions = recorded_components(adapter, &adapter.global_keys(), &ctx)
        .await
        .map_err(admin_meta)?
        .into_iter()
        .map(|record| (record.component, record.version))
        .collect();

    // Sample the whole extension between ordinary head and allocator reads.
    // It changes atomically even when the ordinary head does not advance.
    let state_key = super::byos::state_key(adapter.prefix(), volume_id);
    let present: bool = query_typed(
        transport,
        redis::cmd("EXISTS").arg(&state_key),
        OP_EXPORT,
        &ctx,
    )
    .await
    .map_err(admin_meta)?;
    let encoded = if present {
        permit.ok_or_else(refused)?;
        let mut probe = redis::cmd("EVAL_RO");
        probe
            .arg(include_str!("lua/byos_v1.lua"))
            .arg(4)
            .arg(&keys.meta)
            .arg(&keys.proto)
            .arg(&keys.sess_data)
            .arg(&state_key)
            .arg("read")
            .arg(crate::decode_format_info(&descriptor.format_info_bytes)?.uuid);
        let (status, h, bytes): (i64, i64, Option<Vec<u8>>) =
            query_typed(transport, &probe, OP_EXPORT, &ctx)
                .await
                .map_err(admin_meta)?;
        if status != 0 || h != target || bytes.is_none() {
            return Err(refused());
        }
        bytes
    } else {
        None
    };
    let after = read_head_state(transport, &keys, &ctx)
        .await
        .map_err(admin_meta)?;
    // `sfs_reserve_counter` moves the allocator counters without moving the
    // head, so they are compared on their own.
    let counters_after: HashFields = read_hash(transport, &keys.counters, OP_EXPORT, &ctx)
        .await
        .map_err(admin_meta)?;
    if after.head_version != target
        || after.checkpoint_version != descriptor.checkpoint_version
        || after.policy != head.policy
        || ALLOCATOR_COUNTERS
            .iter()
            .any(|name| stored.get(name.as_bytes()) != counters_after.get(name.as_bytes()))
    {
        return Err(SharedAdminError::Meta(MetaError::Storage(format!(
            "volume {volume_id} changed while it was dumped; stop every client and retry"
        ))));
    }
    // Read last: a snapshot capture adds catalog entries without moving the
    // head, so one taken during the export must still be counted. Capture
    // needs no client session (`studiofs snapshot create` runs without a
    // mount), so the session gate cannot fence it. One taken after this read
    // cuts at or after the exported head and pins only objects that head
    // references, exactly like a capture right after the dump returns: no
    // dump-time check could see either, and the dump stays a consistent copy.
    let snapshot_entries = live_catalog_entries(
        read_hash(transport, &keys.snap_cat, OP_EXPORT, &ctx)
            .await
            .map_err(admin_meta)?,
    )
    .map_err(admin_meta)?;
    let format = crate::decode_format_info(&descriptor.format_info_bytes)?;
    let block_size = i32::try_from(format.block_size)
        .map_err(|_| MetaError::Storage("stored block size is out of range".to_owned()))?;
    let export = SharedVolumeExport {
        volume: SharedVolumeRecord {
            volume_id,
            name: format.name,
            uuid: format.uuid,
            block_size,
        },
        state: SharedMetadataStateRecord {
            format_version: i16::try_from(descriptor.metadata_format_version).map_err(|_| {
                MetaError::Storage("stored volume format is out of range".to_owned())
            })?,
            head_version: target,
            checkpoint_version: descriptor.checkpoint_version,
            checkpoint: descriptor.checkpoint_bytes,
            checkpoint_sha256: descriptor.checkpoint_sha256,
            format_info: descriptor.format_info_bytes,
            publication_state: descriptor.publication_state,
            generation: descriptor.publication_generation,
        },
        volume_protocol: portable_protocol(head.policy),
        schema_revisions,
        counters,
        events,
        snapshot_entries,
    };
    let pair = encoded
        .map(|bytes| {
            let (volume, h) = registration(&export.volume.uuid, target)?;
            let image = super::byos::decode(volume, h, &bytes)
                .and_then(|stream| stream.current())
                .map_err(|_| refused())?;
            Pair::capture(&export, &image)
        })
        .transpose()?;
    Ok((export, pair))
}

/// Key families of an existing volume that a load cannot reproduce, in the
/// order and with the kinds PostgreSQL reports.
fn restore_guard_families(keys: &VolumeKeys) -> [(RestoreTargetStateKind, &'static str, &str); 6] {
    [
        (
            RestoreTargetStateKind::SnapshotV2,
            "snap:cat",
            &keys.snap_cat,
        ),
        (
            RestoreTargetStateKind::SnapshotV2,
            "snap:policy",
            &keys.snap_policy,
        ),
        (
            RestoreTargetStateKind::Accounting,
            "snap:reach:batches",
            &keys.snap_reach_batches,
        ),
        (
            RestoreTargetStateKind::Accounting,
            "gc:uploads",
            &keys.gc_uploads,
        ),
        (RestoreTargetStateKind::Accounting, "gc:cand", &keys.gc_cand),
        (
            RestoreTargetStateKind::TrashAuthority,
            "trash:auth",
            &keys.trash_auth,
        ),
    ]
}

/// Refuses a load whose name or UUID is already registered in the target.
///
/// A load always creates a new volume (Redis volume IDs are never reused), so
/// the only conflict is an existing volume. One that holds state a dump cannot
/// reproduce is reported with the same kinds as PostgreSQL; any other one must
/// be destroyed first.
async fn refuse_registered_target(
    adapter: &RedisEventLogAdapter,
    name: &str,
    uuid: &str,
    ctx: &RemoteCallContext,
) -> Result<(), SharedAdminError> {
    let globals = adapter.global_keys();
    let by_uuid = hget_text(adapter, &globals.vol_uuids, uuid, OP_RESTORE, ctx)
        .await
        .map_err(admin_meta)?;
    let by_name = hget_text(adapter, &globals.vol_names, name, OP_RESTORE, ctx)
        .await
        .map_err(admin_meta)?;
    let Some(existing) = by_uuid.or(by_name) else {
        return Ok(());
    };
    if let Ok(volume_id) = existing.parse::<i64>() {
        let keys = adapter.volume_keys(volume_id).map_err(admin_meta)?;
        let mut blocking: Option<(RestoreTargetStateKind, Vec<&'static str>)> = None;
        for (kind, family, key) in restore_guard_families(&keys) {
            let mut exists = redis::cmd("EXISTS");
            exists.arg(key);
            let present: i64 = query_typed(adapter.transport(), &exists, OP_RESTORE, ctx)
                .await
                .map_err(admin_meta)?;
            match &mut blocking {
                _ if present == 0 => {}
                Some((first, tables)) if *first == kind => tables.push(family),
                Some(_) => {}
                None => blocking = Some((kind, vec![family])),
            }
        }
        if let Some((kind, tables)) = blocking {
            return Err(SharedAdminError::RestoreTargetHasState { kind, tables });
        }
    }
    Err(SharedAdminError::Meta(MetaError::Storage(format!(
        "the target already has a volume named {name} or with its UUID; destroy it or load into another keyspace"
    ))))
}

/// Most object references one `sfs_restore_reachability` call seeds (Lua `MAX_EVENTS`).
const RESTORE_REACHABILITY_PAGE: usize = MAX_EVENTS_PER_PUBLISHED_BATCH;

/// What a load derives from the dump's checkpoint and tail at its head.
struct RestoredState {
    /// The checkpoint's settings, superseded by later settings events, as
    /// PostgreSQL's `seed_retained_authority` derives them.
    settings: VolumeSettings,
    /// Published object IDs per inode, folded with the publication rule, in
    /// `sfs_restore_reachability` pages.
    reachability_pages: Vec<Vec<(u64, Vec<u64>)>>,
}

fn restored_state(restore: &SharedVolumeRestore<'_>) -> MetaResult<RestoredState> {
    let checkpoint = ServingCheckpoint::decode(restore.state.checkpoint).map_err(|error| {
        MetaError::Serialization(format!("serving checkpoint decode failed: {error}"))
    })?;
    let mut references: BTreeMap<u64, BTreeSet<u64>> = BTreeMap::new();
    for (inode, bytes) in &checkpoint.regular_file_base {
        let base: RegularFileBaseState = postcard::from_bytes(bytes).map_err(|error| {
            MetaError::Serialization(format!("checkpoint file graph decode failed: {error}"))
        })?;
        let objects = base
            .chunks
            .values()
            .flat_map(|chunk| chunk.slices.values())
            .filter(|slice| slice.payload_state == PayloadRefState::Published)
            .filter_map(|slice| slice.payload.as_ref().map(|payload| payload.object_id))
            .collect();
        references.insert(*inode, objects);
    }
    let mut settings = checkpoint.volume_settings;
    for event in restore.rows.events() {
        if event.batch_version > restore.state.checkpoint_version {
            let event = decode_event_with_type(event.event_type, event.event_payload)?;
            advance_volume_settings_from_event(&mut settings, &event)?;
            fold_inode_objects(&mut references, &event);
        }
    }
    let mut reachability_pages: Vec<Vec<(u64, Vec<u64>)>> = Vec::new();
    let mut room = 0;
    for (inode, objects) in references {
        let objects: Vec<u64> = objects.into_iter().collect();
        // A large file's list continues on the next page; the script appends.
        let mut rest = objects.as_slice();
        while !rest.is_empty() {
            if room == 0 {
                reachability_pages.push(Vec::new());
                room = RESTORE_REACHABILITY_PAGE;
            }
            let (head, tail) = rest.split_at(rest.len().min(room));
            room -= head.len();
            if let Some(page) = reachability_pages.last_mut() {
                page.push((inode, head.to_vec()));
            }
            rest = tail;
        }
    }
    Ok(RestoredState {
        settings,
        reachability_pages,
    })
}

/// The tail after the checkpoint as script arguments, cut into pages of whole
/// batches within the publication caps. A batch above a cap is refused here,
/// before any Redis write: splitting it would break its atomicity.
fn restore_pages<'a>(
    restore: &SharedVolumeRestore<'a>,
) -> MetaResult<Vec<Vec<LuaRestoredEvent<'a>>>> {
    let mut pages: Vec<Vec<LuaRestoredEvent<'a>>> = Vec::new();
    let mut batch: Vec<LuaRestoredEvent<'a>> = Vec::new();
    let mut batch_bytes = 0;
    let (mut page_events, mut page_bytes) = (0, 0);
    let mut flush = |batch: &mut Vec<LuaRestoredEvent<'a>>, batch_bytes: usize| {
        if batch.len() > MAX_EVENTS_PER_PUBLISHED_BATCH || batch_bytes > MAX_PUBLISH_BATCH_BYTES {
            let version = batch.first().map_or(0, |event| event.batch_version);
            return Err(MetaError::Storage(format!(
                "the dump's batch at version {version} holds {} events and {batch_bytes} payload                  bytes; Redis accepts at most {MAX_EVENTS_PER_PUBLISHED_BATCH} events and                  {MAX_PUBLISH_BATCH_BYTES} bytes per batch, so this dump cannot load into Redis",
                batch.len()
            )));
        }
        let full = page_events + batch.len() > MAX_EVENTS_PER_PUBLISHED_BATCH
            || page_bytes + batch_bytes > MAX_PUBLISH_BATCH_BYTES;
        if pages.is_empty() || full {
            pages.push(Vec::new());
            (page_events, page_bytes) = (0, 0);
        }
        page_events += batch.len();
        page_bytes += batch_bytes;
        pages
            .last_mut()
            .into_iter()
            .for_each(|page| page.append(batch));
        Ok(())
    };
    for event in restore.rows.events() {
        if event.batch_version <= restore.state.checkpoint_version {
            continue;
        }
        let client_id = event.client_id.unwrap_or_default();
        if client_id.len() > MAX_CLIENT_ID_BYTES {
            return Err(MetaError::Storage(format!(
                "Redis restore client ID exceeds {MAX_CLIENT_ID_BYTES} bytes at batch version {}",
                event.batch_version
            )));
        }
        let batch_version = u64::try_from(event.batch_version)
            .map_err(|_| MetaError::Storage("negative event batch version".to_owned()))?;
        if batch
            .last()
            .is_some_and(|last| last.batch_version != batch_version)
        {
            flush(&mut batch, batch_bytes)?;
            batch_bytes = 0;
        }
        let event_type =
            u16::from(decode_event_with_type(event.event_type, event.event_payload)?.wire_tag());
        batch_bytes += event.event_payload.len();
        batch.push(LuaRestoredEvent {
            batch_version,
            event_type,
            payload: event.event_payload,
            client_id,
            client_timestamp_ms: event
                .client_timestamp
                .and_then(|timestamp| u64::try_from(timestamp).ok())
                .unwrap_or(0),
        });
    }
    if !batch.is_empty() {
        flush(&mut batch, batch_bytes)?;
    }
    Ok(pages)
}

/// The last value the dump's allocator counter `name` issued: the dump holds
/// the next value to issue, Redis stores the last issued. A negative counter
/// is refused, never coerced.
fn last_issued(restore: &SharedVolumeRestore<'_>, name: &'static str) -> MetaResult<u64> {
    let next = restore.allocator_counter(name)?.unwrap_or(0);
    let last = next.saturating_sub(1);
    // Redis Lua accepts unsigned integers strictly below 2^53. Refuse
    // before registration, while the restore is still entirely local.
    if last >= 1 << 53 {
        return Err(MetaError::Storage(
            "dump allocator exceeds the Redis counter range".into(),
        ));
    }
    Ok(last)
}

/// Loads a dump into a new Redis volume (`studiofs load`).
///
/// Everything that can be checked offline is checked before the first write.
/// The writes then run in an order that keeps the volume undiscoverable until
/// the last step: initialize it with the dumped identity, crypto key and
/// settings; install policy, allocator counters and head
/// (`sfs_restore_volume_begin`); append the tail (`sfs_restore_event_page`);
/// seed trash authority; publish the checkpoint. A failure before the publish
/// leaves an unpublished volume that a rerun reclaims after five minutes, the
/// same way `studiofs init` reclaims an interrupted init.
async fn restore_volume(
    adapter: &Arc<RedisEventLogAdapter>,
    restore: SharedVolumeRestore<'_>,
) -> Result<i64, SharedAdminError> {
    restore_inner(adapter, restore, None).await
}

async fn restore_inner(
    adapter: &Arc<RedisEventLogAdapter>,
    restore: SharedVolumeRestore<'_>,
    extension: Option<(&Pair, &Protection)>,
) -> Result<i64, SharedAdminError> {
    // Reject mismatches and limits before reserving any target identity.
    let extension = extension
        .map(|(pair, _)| {
            let checkpoint =
                Image::restore(pair.cut, &pair.verify(restore)?).map_err(|_| refused())?;
            super::byos::encode(&Stream {
                checkpoint,
                head: pair.cut,
                tail: vec![],
            })
            .map_err(|_| refused())
        })
        .transpose()?;
    let ctx = admin_ctx();
    let transport = adapter.transport();
    let state = restore.state;
    let prefix = adapter.prefix().as_str();
    if ServingCheckpoint::published_encoding(state.checkpoint)? != BASELINE_CHECKPOINT_ENCODING {
        return Err(SharedAdminError::Meta(MetaError::Storage(
            "a Redis load needs the dump's checkpoint in the baseline encoding".to_owned(),
        )));
    }
    restore.validated_format()?;
    restore.validate_allocators()?;
    // Validates the rebound binding before any write; the ID is set later.
    rebind_shared_volume_id(state.format_info, 0, Some(prefix))?;
    let RestoredState {
        settings,
        reachability_pages,
    } = restored_state(&restore)?;
    let pages = restore_pages(&restore)?;
    // Projected before any write: the whole checkpoint and tail are folded
    // here, outside the admin-session lease the writes below must renew.
    let events = restore
        .rows
        .events()
        .map(|event| (event.batch_version, event.event_type, event.event_payload));
    let upserts = retained_authority_upserts(state.checkpoint, state.checkpoint_version, events)
        .map_err(admin_meta)?;
    let protocol = restore.volume_protocol;
    let begin = LuaRestoreBegin {
        volume_uuid: restore.uuid.to_owned(),
        checkpoint_version: u64::try_from(state.checkpoint_version)
            .map_err(|_| MetaError::Storage("negative checkpoint version".to_owned()))?,
        policy_epoch: protocol.epoch,
        write_requirement: protocol.write_requirement,
        requirements_json: protocol.encode_requirements()?,
        actor: RESTORE_ACTOR.to_owned(),
        last_client_slot: last_issued(&restore, ALLOCATOR_COUNTERS[0])?,
        last_allocator_namespace: last_issued(&restore, ALLOCATOR_COUNTERS[1])?,
    };

    install_layout_and_library(transport, &adapter.global_keys(), &ctx)
        .await
        .map_err(admin_meta)?;
    reclaim_abandoned_init(adapter, restore.name).await?;
    refuse_registered_target(adapter, restore.name, restore.uuid, &ctx).await?;

    let volume_id = allocate_volume_id(adapter).await?;
    let format_bytes = rebind_shared_volume_id(state.format_info, volume_id, Some(prefix))?;
    let format = crate::decode_format_info(&format_bytes)?;
    let identity = validate_volume_crypto_provisioning(format.block_size, &format.encryption)
        .map_err(|error| MetaError::Storage(error.to_string()))?;
    let pending = PendingVolumeInit {
        volume_id,
        name: format.name.clone(),
        uuid: format.uuid.clone(),
        block_size: identity.block_size,
        encryption_enabled: identity.encryption_enabled,
        encryption_format_version: identity.encryption_format_version,
        key_id: identity.active_key.key_id,
        key_algorithm: identity.active_key.algorithm,
        key_material: identity.active_key.key_material.to_vec(),
        key_state: identity.active_key.state,
    };
    let keys = activate_pending_volume(adapter, &pending, &format, &settings, &ctx).await?;

    let reply = execute_fcall(
        transport,
        &restore_volume_begin_cmd(keys.restore_volume_begin_keys(), &begin),
        OP_RESTORE,
        &admin_ctx(),
    )
    .await
    .map_err(admin_meta)?;
    decode_restore_begin_reply(reply).map_err(admin_meta)?;

    // From here a live admin session keeps the reclaim fence of a concurrent
    // `load` or `init` of the same name off this volume. It opens after
    // `sfs_restore_volume_begin`, which needs an empty session table and sets
    // the policy epoch the session registers at. Before it opens, the reclaim
    // fence still needs the stage to be `RECLAIM_MIN_AGE` old, so only a load
    // stalled that long can be fenced, and it then fails closed: every later
    // restore call and the session registration refuse a fenced volume.
    let backend = RedisVolumeAdminBackend::over(Arc::clone(adapter));
    let mut session = backend.open_session(volume_id, &admin_ctx()).await?;
    let restored = RestoreWrites {
        adapter,
        backend: &backend,
        keys: &keys,
        restore: &restore,
        extension: extension.as_deref(),
        renew_interval: restore.lease_renew_interval,
    }
    .run(
        &mut session,
        &pages,
        &upserts,
        &reachability_pages,
        begin.checkpoint_version,
        &format_bytes,
    )
    .await;
    backend.close_session(&session, &admin_ctx()).await;
    restored?;
    Ok(volume_id)
}

/// The restore writes that run under the load's admin session.
struct RestoreWrites<'a> {
    adapter: &'a Arc<RedisEventLogAdapter>,
    backend: &'a RedisVolumeAdminBackend,
    keys: &'a VolumeKeys,
    restore: &'a SharedVolumeRestore<'a>,
    extension: Option<&'a [u8]>,
    renew_interval: Duration,
}

impl RestoreWrites<'_> {
    /// Appends the tail, seeds trash authority and reachability, then
    /// publishes the checkpoint, renewing the session between calls.
    async fn run(
        &self,
        session: &mut AdminSession,
        pages: &[Vec<LuaRestoredEvent<'_>>],
        upserts: &[LuaRetainedUpsert],
        reachability_pages: &[Vec<(u64, Vec<u64>)>],
        checkpoint_version: u64,
        format_bytes: &[u8],
    ) -> Result<(), SharedAdminError> {
        let transport = self.adapter.transport();
        let state = self.restore.state;
        let uuid = self.restore.uuid;
        let mut renewed_at = Instant::now();
        let mut head = checkpoint_version;
        for page in pages {
            self.renew_if_due(session, &mut renewed_at).await?;
            let cmd = restore_event_page_cmd(self.keys.restore_event_page_keys(), uuid, head, page);
            let reply = execute_fcall(transport, &cmd, OP_RESTORE, &admin_ctx())
                .await
                .map_err(admin_meta)?;
            head = decode_restore_event_page_reply(reply).map_err(admin_meta)?;
        }
        if i64::try_from(head).ok() != Some(state.head_version) {
            return Err(SharedAdminError::Meta(MetaError::Storage(format!(
                "the restored tail ends at version {head}, not at the dumped head {}",
                state.head_version
            ))));
        }

        for chunk in seed_chunks(upserts) {
            self.renew_if_due(session, &mut renewed_at).await?;
            send_seed_chunk(transport, self.keys, chunk, &admin_ctx())
                .await
                .map_err(admin_meta)?;
        }
        for page in reachability_pages {
            self.renew_if_due(session, &mut renewed_at).await?;
            let cmd = restore_reachability_cmd(self.keys.restore_reachability_keys(), uuid, page);
            let reply = execute_fcall(transport, &cmd, OP_RESTORE, &admin_ctx())
                .await
                .map_err(admin_meta)?;
            decode_restore_reachability_reply(reply).map_err(admin_meta)?;
        }

        // The ordinary restore stays undiscoverable until checkpoint publication.
        // Stage a credential-free extension under the same pending identity.
        if let Some(bytes) = self.extension {
            let key = super::byos::state_key(self.adapter.prefix(), session.volume_id);
            let mut cmd = redis::cmd("EVAL");
            cmd.arg(include_str!("lua/byos_v1.lua"))
                .arg(4)
                .arg(&self.keys.meta)
                .arg(&self.keys.proto)
                .arg(&self.keys.sess_data)
                .arg(key)
                .arg("stage")
                .arg(uuid)
                .arg(state.head_version)
                .arg("")
                .arg(bytes);
            let reply = execute_durable(transport, &cmd, OP_RESTORE, &admin_ctx())
                .await
                .map_err(admin_meta)?;
            let (status, _, _): (i64, u64, Option<Vec<u8>>) =
                redis::from_redis_value(reply).map_err(|_| refused())?;
            if status != 0 {
                return Err(refused());
            }
        }
        // Publishing needs a fresh lease: it fences on the session token.
        self.backend.renew_session(session, &admin_ctx()).await?;
        let seed = SeedCheckpoint {
            volume_id: session.volume_id,
            head_version: state.head_version,
            checkpoint_version: state.checkpoint_version,
            encoding: BASELINE_CHECKPOINT_ENCODING,
            checkpoint: state.checkpoint,
            format_info: format_bytes,
        };
        publish_under_session(self.adapter, self.keys, session, &seed, &admin_ctx()).await?;
        Ok(())
    }

    async fn renew_if_due(
        &self,
        session: &mut AdminSession,
        renewed_at: &mut Instant,
    ) -> MetaResult<()> {
        if renewed_at.elapsed() >= self.renew_interval {
            self.backend.renew_session(session, &admin_ctx()).await?;
            *renewed_at = Instant::now();
        }
        Ok(())
    }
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

    /// Remembers `target`, so this session's `delete_volume` re-verifies the
    /// same confirmed format with the full-destroy fence.
    fn begin_volume_destroy<'a>(
        &'a mut self,
        volume_id: i64,
        target: &'a DestroyTarget,
    ) -> AdminFuture<'a, MetaResult<VolumeDestroyStart>> {
        Box::pin(async move {
            self.destroy = Some(ActiveDestroy {
                volume_id,
                target: target.clone(),
            });
            begin_volume_destroy(&self.adapter, volume_id, target).await
        })
    }

    /// After this session's `begin_volume_destroy`, deletes under the same
    /// confirmed format; without it, only an abandoned init is deleted.
    fn delete_volume(&mut self, volume_id: i64) -> AdminFuture<'_, MetaResult<u64>> {
        Box::pin(async move {
            delete_volume(&self.adapter, volume_id, self.active_destroy(volume_id)).await
        })
    }

    fn export_volume(
        &mut self,
        volume_id: i64,
    ) -> AdminFuture<'_, Result<SharedVolumeExport, SharedAdminError>> {
        Box::pin(async move { export_volume(&self.adapter, volume_id).await })
    }

    fn restore_volume<'a>(
        &'a mut self,
        restore: SharedVolumeRestore<'a>,
    ) -> AdminFuture<'a, Result<i64, SharedAdminError>> {
        Box::pin(async move { restore_volume(&self.adapter, restore).await })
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

    fn collect_cutover_shared_state(
        &mut self,
        volume_id: i64,
    ) -> AdminFuture<'_, MetaResult<(VolumeProtocol, CutoverSharedState)>> {
        Box::pin(async move {
            Ok(
                super::cutover::collect_cutover_shared_state(
                    &self.adapter,
                    volume_id,
                    &admin_ctx(),
                )
                .await?,
            )
        })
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
        volume_id: i64,
        volume_uuid: &'a str,
        request: &'a CutoverRequest,
        actor: &'a ClientCapabilities,
        local: &'a CutoverLocalState,
    ) -> AdminFuture<'a, MetaResult<CutoverDryRunReport>> {
        Box::pin(async move {
            verify_volume_uuid(&self.adapter, volume_id, volume_uuid).await?;
            Ok(super::cutover::inspect_feature_cutover(
                &self.adapter,
                volume_id,
                request,
                actor,
                local,
                &admin_ctx(),
            )
            .await?)
        })
    }

    fn execute_feature_cutover<'a>(
        &'a mut self,
        volume_id: i64,
        volume_uuid: &'a str,
        expected_epoch: Option<u64>,
        request: &'a CutoverRequest,
        actor: &'a ClientCapabilities,
        actor_id: &'a str,
        local: &'a CutoverLocalState,
    ) -> AdminFuture<'a, MetaResult<CutoverDryRunReport>> {
        Box::pin(async move {
            // The script re-checks the UUID before it writes.
            verify_volume_uuid(&self.adapter, volume_id, volume_uuid).await?;
            Ok(super::cutover::execute_feature_cutover(
                &self.adapter,
                volume_id,
                volume_uuid,
                expected_epoch,
                request,
                actor,
                actor_id,
                local,
                &admin_ctx(),
            )
            .await?)
        })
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

#[cfg(all(test, feature = "postgres"))]
impl RedisMetadataAdminBackend {
    pub(crate) async fn restore_pair(
        &self,
        export: &SharedVolumeExport,
        pair: &Pair,
        permit: &Protection,
    ) -> Result<i64, SharedAdminError> {
        restore_inner(
            &self.adapter,
            crate::shared_metadata::byos::archive::Rows(export).restore(),
            Some((pair, permit)),
        )
        .await
    }
    pub(crate) async fn export_pair(
        &self,
        id: i64,
        permit: &Protection,
    ) -> Result<(SharedVolumeExport, Option<Pair>), SharedAdminError> {
        export_inner(&self.adapter, id, Some(permit)).await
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

    #[test]
    fn portable_protocol_only_normalizes_the_unactivated_baseline() {
        let baseline = VolumeProtocol::baseline_for(MetadataBackend::RedisCompatible);
        let mut policy = baseline.clone();
        policy.epoch = 0;
        assert_eq!(portable_protocol(Some(policy.clone())), baseline);
        policy.write_requirement += 1;
        assert_eq!(portable_protocol(Some(policy.clone())), policy);
        policy.write_requirement = baseline.write_requirement;
        policy.requirements.features.clear();
        assert_eq!(portable_protocol(Some(policy.clone())), policy);
        let mut activated = baseline;
        activated.epoch += 1;
        assert_eq!(portable_protocol(Some(activated.clone())), activated);
    }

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

    /// Events as `(batch_version, kind, payload)`.
    struct EventRows<'a>(Vec<(i64, &'static str, Vec<u8>)>, Option<&'a str>);

    impl SharedVolumeRestoreRows for EventRows<'_> {
        fn counters(&self) -> Box<dyn ExactSizeIterator<Item = SharedCounterView<'_>> + Send + '_> {
            Box::new(std::iter::empty())
        }

        fn events(&self) -> Box<dyn ExactSizeIterator<Item = SharedEventView<'_>> + Send + '_> {
            Box::new(
                self.0
                    .iter()
                    .map(|(batch_version, kind, payload)| SharedEventView {
                        batch_version: *batch_version,
                        event_type: kind,
                        event_payload: payload,
                        client_id: self.1,
                        client_timestamp: None,
                    }),
            )
        }
    }

    fn restore_of<'a>(
        protocol: &'a VolumeProtocol,
        rows: &'a dyn SharedVolumeRestoreRows,
        checkpoint_version: i64,
    ) -> SharedVolumeRestore<'a> {
        SharedVolumeRestore {
            name: "v",
            uuid: "u-1",
            block_size: 4096,
            state: SharedMetadataStateView {
                format_version: 6,
                head_version: 0,
                checkpoint_version,
                checkpoint: &[],
                checkpoint_sha256: &[],
                format_info: &[],
                publication_state: "published",
                generation: 1,
            },
            volume_protocol: protocol,
            rows,
            lease_renew_interval: Duration::ZERO,
        }
    }

    #[tokio::test]
    async fn restore_refuses_an_undecodable_dump_before_redis_io() {
        let (mut backend, scripted) = scripted_backend(Vec::new());
        let protocol = VolumeProtocol::baseline();
        let restored = SharedMetadataAdminBackend::restore_volume(
            &mut backend,
            restore_of(&protocol, &NoRows, 0),
        )
        .await;
        assert!(restored.is_err(), "an empty checkpoint must be refused");
        assert!(scripted.commands.lock().unwrap().is_empty());
    }

    #[test]
    fn restore_pages_check_client_id_bytes_only_for_replayed_events() {
        let protocol = VolumeProtocol::baseline();
        let event = crate::events::MetaEvent::SetVolumeSettings {
            settings: VolumeSettings::default(),
        };
        let payload = crate::events::encode_event(&event).unwrap();
        let id = "é".repeat(MAX_CLIENT_ID_BYTES / 2);
        let rows = EventRows(vec![(1, event.kind(), payload.clone())], Some(&id));
        let pages = restore_pages(&restore_of(&protocol, &rows, 0)).unwrap();
        assert_eq!(pages[0][0].client_id, id);

        let longer = format!("{id}a");
        let rows = EventRows(vec![(1, event.kind(), payload)], Some(&longer));
        assert!(
            restore_pages(&restore_of(&protocol, &rows, 1))
                .unwrap()
                .is_empty()
        );
        assert!(matches!(
            restore_pages(&restore_of(&protocol, &rows, 0)),
            Err(MetaError::Storage(message)) if message.contains("client ID") && !message.contains(&longer)
        ));
    }

    #[test]
    fn restore_pages_skip_the_checkpoint_and_keep_batches_whole() {
        let event = crate::events::MetaEvent::SetVolumeSettings {
            settings: VolumeSettings::default(),
        };
        let payload = crate::events::encode_event(&event).unwrap();
        let kind = event.kind();
        let mut rows = vec![(1, kind, payload.clone())];
        rows.extend((0..3_000).map(|_| (2, kind, payload.clone())));
        rows.extend((0..2_000).map(|_| (3, kind, payload.clone())));
        let rows = EventRows(rows, None);
        let protocol = VolumeProtocol::baseline();

        let pages = restore_pages(&restore_of(&protocol, &rows, 1)).unwrap();

        // 3000 + 2000 exceeds one page's 4096 events, and no batch is split.
        let shape: Vec<_> = pages
            .iter()
            .map(|page| {
                let versions: std::collections::BTreeSet<_> =
                    page.iter().map(|event| event.batch_version).collect();
                (page.len(), versions.into_iter().collect::<Vec<_>>())
            })
            .collect();
        assert_eq!(shape, vec![(3_000, vec![2]), (2_000, vec![3])]);
        assert!(pages[0][0].event_type > 0);
    }

    /// A PostgreSQL batch above Redis's per-batch caps cannot be split without
    /// breaking its atomicity, so the load refuses it before any Redis write.
    #[test]
    fn restore_pages_refuse_a_batch_above_the_redis_caps() {
        let event = crate::events::MetaEvent::SetVolumeSettings {
            settings: VolumeSettings::default(),
        };
        let payload = crate::events::encode_event(&event).unwrap();
        let kind = event.kind();
        let mut rows = vec![(1, kind, payload.clone())];
        rows.extend((0..=MAX_EVENTS_PER_PUBLISHED_BATCH).map(|_| (2, kind, payload.clone())));
        let rows = EventRows(rows, None);
        let protocol = VolumeProtocol::baseline();

        let error = restore_pages(&restore_of(&protocol, &rows, 0)).unwrap_err();

        let message = error.to_string();
        assert!(message.contains("batch at version 2"), "{message}");
        assert!(message.contains("at most 4096 events"), "{message}");
    }

    struct CounterRows(i64);

    impl SharedVolumeRestoreRows for CounterRows {
        fn counters(&self) -> Box<dyn ExactSizeIterator<Item = SharedCounterView<'_>> + Send + '_> {
            Box::new(std::iter::once(SharedCounterView {
                name: ALLOCATOR_COUNTERS[0],
                value: self.0,
            }))
        }

        fn events(&self) -> Box<dyn ExactSizeIterator<Item = SharedEventView<'_>> + Send + '_> {
            Box::new(std::iter::empty())
        }
    }

    #[test]
    fn recovery_missing_namespace_is_not_a_fresh_allocation() {
        let protocol = VolumeProtocol::baseline();
        let restore = restore_of(&protocol, &CounterRows(8), 1);
        assert!(last_issued(&restore, ALLOCATOR_COUNTERS[1]).is_err());
    }

    #[test]
    fn a_negative_allocator_counter_is_refused_not_reset() {
        let protocol = VolumeProtocol::baseline();
        let restore_with = |value| {
            let rows = CounterRows(value);
            last_issued(&restore_of(&protocol, &rows, 0), ALLOCATOR_COUNTERS[0])
                .map_err(|error| error.to_string())
        };

        assert_eq!(restore_with(8), Ok(7));
        assert!(restore_with((1 << 53) + 1).is_err());
        assert_eq!(restore_with(0), Ok(0));
        let refused = restore_with(-1).unwrap_err();
        assert!(
            refused.contains("next_client_slot is negative"),
            "{refused}"
        );
    }

    /// The Janitor protects only objects in `snap:refcnt`, so a load must seed
    /// every object the restored head references: the checkpoint's published
    /// objects, folded with the tail exactly as publication folds it.
    #[test]
    fn restored_reachability_is_the_heads_published_objects() {
        use crate::schema::{
            ChunkId, PayloadRef, RegularFileChunkState, SliceId, SliceOrder, SliceRange,
            SliceRecord,
        };

        let slice = |object_id: u64, payload_state| SliceRecord {
            slice_id: SliceId(object_id),
            order: SliceOrder(1),
            range: SliceRange { start: 0, end: 4 },
            payload: Some(PayloadRef::new_full(object_id, 4)),
            payload_state,
        };
        let base = |slices: Vec<SliceRecord>| {
            let chunk = RegularFileChunkState {
                slices: slices
                    .into_iter()
                    .map(|slice| (slice.slice_id, slice))
                    .collect(),
                ..RegularFileChunkState::default()
            };
            let mut state = RegularFileBaseState::default();
            state.chunks.insert(ChunkId(1), chunk);
            postcard::to_stdvec(&state).unwrap()
        };
        // Inode 5 keeps its published object (its replacement at version 1 is
        // inside the checkpoint), the tail removes 6, and 7 is a large file
        // whose list spans two reachability pages.
        let large: Vec<u64> = (1_000..1_000 + RESTORE_REACHABILITY_PAGE as u64).collect();
        let checkpoint = ServingCheckpoint {
            regular_file_base: vec![
                (
                    5,
                    base(vec![
                        slice(50, PayloadRefState::Published),
                        slice(51, PayloadRefState::Uploaded),
                    ]),
                ),
                (6, base(vec![slice(60, PayloadRefState::Published)])),
                (
                    7,
                    base(
                        large
                            .iter()
                            .map(|object| slice(*object, PayloadRefState::Published))
                            .collect(),
                    ),
                ),
            ],
            ..ServingCheckpoint::default()
        };
        let checkpoint = postcard::to_stdvec(&checkpoint).unwrap();
        let replace = crate::events::MetaEvent::PublishRegularFileBaseSlices {
            ino: 5,
            chunk_slices: vec![(ChunkId(1), vec![slice(52, PayloadRefState::Published)])],
        };
        let remove = crate::events::MetaEvent::RemoveAttr { ino: 6 };
        let mut rows = Vec::new();
        for (version, event) in [(1, &replace), (2, &remove)] {
            rows.push((
                version,
                event.kind(),
                crate::events::encode_event(event).unwrap(),
            ));
        }
        let rows = EventRows(rows, None);
        let protocol = VolumeProtocol::baseline();
        let restore = restore_of(&protocol, &rows, 1);
        let restore = SharedVolumeRestore {
            state: SharedMetadataStateView {
                checkpoint: &checkpoint,
                ..restore.state
            },
            ..restore
        };

        let pages = restored_state(&restore).unwrap().reachability_pages;

        let split = RESTORE_REACHABILITY_PAGE - 1;
        assert_eq!(
            pages,
            vec![
                vec![(5, vec![50]), (7, large[..split].to_vec())],
                vec![(7, large[split..].to_vec())],
            ]
        );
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
                Value::Nil,          // HGET settings init_token: nothing staged
                Value::Int(1),       // EXISTS meta: the volume is fenced first
                bulk("owner-token"), // post-fence registry re-read
                bulk("1"),
                bulk("1"),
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
                // byos:v1: absent on an ordinary volume.
                Value::Int(0),
            ],
            vec![
                Value::Array(vec![bulk("ok")]), // reclaim-mode fence FCALL
                Value::Int(5),                  // dynamic UNLINK
                Value::Int(0),                  // static UNLINK, without meta and format_info
                Value::Array(vec![bulk("ok")]), // release FCALL
                Value::Int(2),                  // final UNLINK of meta and format_info
            ],
        );

        let deleted = SharedMetadataAdminBackend::delete_volume(&mut backend, 1)
            .await
            .expect("delete");

        assert_eq!(deleted, 1);
        let commands = scripted.commands.lock().unwrap().clone();
        assert_eq!(commands.len(), 19, "{commands:?}");
        assert!(
            commands[6].starts_with("FCALL sfs_begin_destroy ")
                && commands[6].contains(" reclaim "),
            "without a confirmed target only an abandoned init is deleted: {commands:?}"
        );
        let dynamic = [
            keys.checkpoint_blob_key(3, 0),
            keys.checkpoint_blob_key(3, 1),
            keys.checkpoint_blob_key(4, 0),
            keys.checkpoint_blob_key(5, 0),
            keys.snapshot_proofs_key("snap-a"),
        ];
        assert_eq!(commands[15], format!("UNLINK {}", dynamic.join(" ")));
        // The bulk unlink keeps meta and format_info so a retry can verify identity.
        let bulk: Vec<&str> = commands[16].split_whitespace().collect();
        assert_eq!(bulk[0], "UNLINK");
        assert!(bulk.contains(&keys.settings.as_str()), "{bulk:?}");
        assert!(!bulk.contains(&keys.meta.as_str()) && !bulk.contains(&keys.format_info.as_str()));
        // The identity is released only after the bulk unlink succeeded.
        assert!(commands[17].starts_with("FCALL sfs_release_volume_identity "));
        assert_eq!(commands[18], final_unlink(&keys));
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
                Value::Int(0), // EXISTS byos:v1
            ],
            vec![
                Value::Array(vec![bulk("aborted")]), // atomic abort of the staged token
                Value::Array(vec![bulk("ok")]),      // recovery releases the reservation
                Value::Int(1),                       // static UNLINK
                Value::Int(1),                       // final UNLINK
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
                Value::Nil,    // post-fence registry re-read: still released
                Value::Nil,
                Value::Nil,
                Value::Nil,
                Value::Nil,
                Value::Array(vec![bulk("5"), bulk("1:0")]),
                Value::Nil,
                Value::Int(0), // EXISTS byos:v1
            ],
            vec![
                Value::Array(vec![bulk("ok")]), // idempotent destroy fence
                Value::Int(1),
                Value::Int(0),
                Value::Int(2), // final UNLINK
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
        assert_eq!(commands[n - 1], final_unlink(&keys));
    }

    /// The last unlink of a destroy: `meta` and `format_info`.
    fn final_unlink(keys: &VolumeKeys) -> String {
        format!("UNLINK {} {}", keys.meta, keys.format_info)
    }

    /// The confirmed destroy target for stored `format_bytes`.
    fn target(format_bytes: &[u8]) -> DestroyTarget {
        DestroyTarget::from_stored(format_bytes.to_vec()).expect("format")
    }

    #[test]
    fn destroy_target_derives_its_format_from_the_stored_bytes() {
        let bytes = serde_json::to_vec(&sample_format(1, "sk-delete-secret")).expect("json");
        let target = DestroyTarget::from_stored(bytes.clone()).expect("decode");
        assert_eq!(target.stored_bytes(), bytes.as_slice());
        assert_eq!(target.format().bucket, "bucket");
        assert_eq!(target.format().uuid, "u-1");

        let error = DestroyTarget::from_stored(b"{\"secret_key\":\"sk-leak\"".to_vec())
            .expect_err("invalid bytes must refuse");
        assert!(!error.to_string().contains("sk-leak"), "{error}");
    }

    fn ok() -> Value {
        Value::Array(vec![bulk("ok")])
    }

    fn refused(code: &str) -> Value {
        Value::Array(vec![bulk("err"), bulk(code)])
    }

    /// Reads `begin_volume_destroy` issues for an active volume, before and
    /// after its fence.
    fn active_volume_reads(format_bytes: Vec<u8>) -> Vec<Value> {
        vec![
            Value::BulkString(format_bytes),
            bulk("owner-token"), // HGET vol:init_owner 1
            bulk("1"),           // HGET vol:names
            bulk("1"),           // HGET vol:uuids
            Value::Nil,          // HGET settings init_token: nothing staged
            Value::Int(1),       // EXISTS meta
            bulk("owner-token"), // post-fence re-read: vol:init_owner 1
            bulk("1"),           // vol:names
            bulk("1"),           // vol:uuids
        ]
    }

    #[tokio::test]
    async fn begin_volume_destroy_fences_without_deleting_and_owns_the_payload() {
        let format_bytes = serde_json::to_vec(&sample_format(1, "sk-delete-secret")).expect("json");
        let target = target(&format_bytes);
        let (mut backend, scripted) =
            scripted_backend_with_writes(active_volume_reads(format_bytes.clone()), vec![ok()]);

        let start = SharedMetadataAdminBackend::begin_volume_destroy(&mut backend, 1, &target)
            .await
            .expect("fence");

        assert!(
            matches!(start, VolumeDestroyStart::OwnsPayload),
            "{start:?}"
        );
        let commands = scripted.commands.lock().unwrap().clone();
        assert_eq!(commands.len(), 10, "{commands:?}");
        // The fence carries the exact confirmed format bytes and no claim.
        assert!(commands[6].starts_with("FCALL sfs_begin_destroy 4 "));
        let format_text = String::from_utf8(format_bytes).expect("utf8");
        assert!(
            commands[6].ends_with(&format!(" destroy 0 {format_text}")),
            "{commands:?}"
        );
        // Ownership is decided on registry state read after the fence.
        assert!(commands[7..].iter().all(|line| line.starts_with("HGET ")));
        assert!(!commands.iter().any(|line| line.starts_with("UNLINK")));
    }

    #[tokio::test]
    async fn begin_volume_destroy_refuses_a_live_session_before_any_deletion() {
        let format_bytes = serde_json::to_vec(&sample_format(1, "sk-delete-secret")).expect("json");
        let target = target(&format_bytes);
        let (mut backend, scripted) = scripted_backend_with_writes(
            active_volume_reads(format_bytes),
            vec![Value::Array(vec![
                bulk("err"),
                bulk("VOLUME_SESSIONS_LIVE"),
                bulk("1"),
            ])],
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
            vec![ok()], // idempotent fence
        );

        let start = SharedMetadataAdminBackend::begin_volume_destroy(&mut backend, 1, &target)
            .await
            .expect("retry fence");

        assert!(
            matches!(start, VolumeDestroyStart::PayloadNotOwned),
            "a released name must not delete the S3 prefix: {start:?}"
        );
        assert_eq!(scripted.commands.lock().unwrap().len(), 10);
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
            Value::Nil,    // post-fence re-read: still released
            bulk("2"),
            Value::Nil,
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
        reads.extend([
            Value::Nil,
            Value::Nil,
            Value::Nil,
            Value::Nil,
            Value::Int(0),
        ]); // dynamic key hashes + EXISTS byos:v1
        let (mut backend, scripted) = scripted_backend_with_writes(
            reads,
            vec![
                ok(),          // begin: idempotent fence
                ok(),          // delete: idempotent fence
                Value::Int(0), // static UNLINK
                Value::Int(2), // final UNLINK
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
        // The delete re-runs the full-destroy fence with the confirmed format.
        assert!(commands[16].contains(" destroy 0 "), "{commands:?}");
        assert_eq!(commands.last().expect("final unlink"), &final_unlink(&keys));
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
                Value::Nil,          // HGET settings init_token: settings already unlinked
                Value::Int(1),       // EXISTS meta (state destroying)
                bulk("owner-token"), // post-fence registry re-read
                bulk("1"),
                bulk("1"),
                Value::Nil,
                Value::Nil,
                Value::Nil,
                Value::Nil,
                Value::Int(0), // EXISTS byos:v1
            ],
            vec![
                Value::Array(vec![bulk("ok")]), // idempotent destroy fence
                Value::Int(3),                  // static UNLINK of the remaining keys
                Value::Array(vec![bulk("ok")]), // release FCALL
                Value::Int(2),                  // final UNLINK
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
                && commands[n - 2].ends_with(" owner-token"),
            "{commands:?}"
        );
        assert_eq!(commands[n - 1], final_unlink(&keys));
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
                Value::Int(0), // EXISTS byos:v1
            ],
            vec![
                Value::Array(vec![bulk("aborted")]), // abort removes format_info
                Value::Array(vec![bulk("ok")]),      // recovery releases the reservation
                Value::Int(1),                       // static UNLINK (settings fence field)
                Value::Int(0),                       // final UNLINK
            ],
        );

        let start = SharedMetadataAdminBackend::begin_volume_destroy(&mut backend, 1, &target)
            .await
            .expect("rollback");

        // The CLI skips S3 and delete_volume, which would find no format_info.
        assert!(matches!(start, VolumeDestroyStart::RemoteGone), "{start:?}");
        let commands = scripted.commands.lock().unwrap().clone();
        assert!(
            !commands
                .iter()
                .any(|line| line.contains("sfs_begin_destroy"))
        );
        assert_eq!(commands.last().expect("final unlink"), &final_unlink(&keys));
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
        // fenced it. The reclaim-mode fence sees `destroying_by = destroy`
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
        // Only the format read ran: no fence.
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
            vec![refused("STORAGE_BINDING_CHANGED")],
        );

        let error = SharedMetadataAdminBackend::begin_volume_destroy(&mut backend, 1, &target)
            .await
            .expect_err("the fence must refuse");

        assert!(error.to_string().contains("S3 binding changed"), "{error}");
    }

    #[tokio::test]
    async fn begin_volume_destroy_decides_ownership_on_the_post_fence_registry() {
        // The pre-fence reads still saw the identity registered, but a reclaim
        // that fenced first released it before this destroy's fence landed; the
        // post-fence re-read finds it gone, so no payload ownership is claimed.
        let format_bytes = serde_json::to_vec(&sample_format(1, "sk")).expect("json");
        let target = target(&format_bytes);
        let mut reads = active_volume_reads(format_bytes);
        reads.truncate(6);
        reads.extend([Value::Nil, Value::Nil, Value::Nil]);
        let (mut backend, _) = scripted_backend_with_writes(reads, vec![ok()]);

        let start = SharedMetadataAdminBackend::begin_volume_destroy(&mut backend, 1, &target)
            .await
            .expect("fence");

        assert!(
            matches!(start, VolumeDestroyStart::PayloadNotOwned),
            "{start:?}"
        );
    }

    #[tokio::test]
    async fn concurrent_destroys_of_one_volume_both_fence_without_a_claim() {
        // Two sessions destroy volume 1 at once: the second fence is idempotent,
        // both own the volume's payload, and neither refuses.
        let format_bytes = serde_json::to_vec(&sample_format(1, "sk")).expect("json");
        let target = target(&format_bytes);
        for _ in 0..2 {
            let (mut backend, scripted) =
                scripted_backend_with_writes(active_volume_reads(format_bytes.clone()), vec![ok()]);
            let start = SharedMetadataAdminBackend::begin_volume_destroy(&mut backend, 1, &target)
                .await
                .expect("fence");
            assert!(
                matches!(start, VolumeDestroyStart::OwnsPayload),
                "{start:?}"
            );
            let commands = scripted.commands.lock().unwrap().clone();
            assert!(
                !commands.iter().any(|line| line.contains("claim")),
                "{commands:?}"
            );
        }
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

    #[tokio::test]
    async fn delete_volume_unlinks_byos_credentials_before_state_and_identity_release() {
        use crate::shared_metadata::byos::{
            Operation, Request,
            tests::{attach, start},
        };

        let prefix = RedisKeyPrefix::default_v1();
        let keys = VolumeKeys::new(&prefix, 1).expect("keys");
        let volume_uuid = uuid::Uuid::from_bytes(start().volume).to_string();
        let mut format = sample_format(1, "sk-delete-secret");
        format.uuid = volume_uuid;
        let format_bytes = serde_json::to_vec(&format).expect("json");

        // Build a valid BYOS stream with one retired attachment in the checkpoint
        // and one active attachment replayed from the tail.
        let mut checkpoint = Image::empty(start());
        let first = attach();
        let first_record = checkpoint.prepare(&first).expect("prepare first");
        let retired_id = first_record.identity;
        checkpoint.advance(&first_record).expect("advance first");
        let retire = Request {
            id: [8; 16],
            expected: checkpoint.cut,
            op: Operation::Retire(retired_id),
            ..first.clone()
        };
        let retire_record = checkpoint.prepare(&retire).expect("prepare retire");
        checkpoint.advance(&retire_record).expect("advance retire");
        let second = Request {
            id: [9; 16],
            expected: checkpoint.cut,
            ..first
        };
        let second_record = checkpoint.prepare(&second).expect("prepare second");
        let active_id = second_record.identity;
        let mut head = checkpoint.cut;
        head.revision = second_record.revision;
        let stream = Stream {
            checkpoint,
            head,
            tail: vec![second_record.wire().expect("wire")],
        };
        let encoded = super::super::byos::encode(&stream).expect("encode");
        let state_key = super::super::byos::state_key(&prefix, 1);
        let mut expected_credentials = [
            super::super::byos::credential_key(&state_key, retired_id.attachment),
            super::super::byos::credential_key(&state_key, active_id.attachment),
        ];
        expected_credentials.sort();

        let (mut backend, scripted) = scripted_backend_with_writes(
            vec![
                Value::BulkString(format_bytes),
                bulk("owner-token"),
                bulk("1"),
                bulk("1"),
                Value::Nil,          // HGET settings init_token
                Value::Int(1),       // EXISTS meta
                bulk("owner-token"), // post-fence registry re-read
                bulk("1"),
                bulk("1"),
                Value::Nil,    // chk:index
                Value::Nil,    // chk:staging
                Value::Nil,    // chk:reap
                Value::Nil,    // snap:cat
                Value::Int(1), // EXISTS byos:v1
                Value::Array(vec![
                    Value::Int(0),
                    Value::Int(4),
                    Value::BulkString(encoded),
                ]),
            ],
            vec![
                Value::Array(vec![bulk("ok")]), // reclaim-mode fence FCALL
                Value::Int(2),                  // dynamic UNLINK (BYOS credentials)
                Value::Int(1),                  // static UNLINK (includes byos:v1)
                Value::Array(vec![bulk("ok")]), // release FCALL
                Value::Int(2),                  // final UNLINK (meta + format_info)
            ],
        );

        SharedMetadataAdminBackend::delete_volume(&mut backend, 1)
            .await
            .expect("delete");

        let commands = scripted.commands.lock().unwrap().clone();
        assert!(
            commands
                .iter()
                .any(|line| line.starts_with("EVAL_RO ") && line.contains(&state_key)),
            "BYOS teardown must read via bounded EVAL_RO: {commands:?}"
        );
        assert!(
            !commands
                .iter()
                .any(|line| line == &format!("GET {state_key}")),
            "BYOS teardown must not issue unbounded GET on {state_key}: {commands:?}"
        );
        let cred_unlink = format!("UNLINK {}", expected_credentials.join(" "));
        let cred_pos = commands
            .iter()
            .position(|line| line == &cred_unlink)
            .unwrap_or_else(|| panic!("missing credential unlink {cred_unlink:?} in {commands:?}"));
        let bulk_pos = commands
            .iter()
            .position(|line| {
                line.starts_with("UNLINK ") && line.contains(&state_key) && line != &cred_unlink
            })
            .unwrap_or_else(|| panic!("missing state unlink for {state_key} in {commands:?}"));
        let release_pos = commands
            .iter()
            .position(|line| line.starts_with("FCALL sfs_release_volume_identity "))
            .expect("release");
        let final_pos = commands
            .iter()
            .position(|line| line == &final_unlink(&keys))
            .expect("final unlink");
        assert!(
            cred_pos < bulk_pos,
            "credentials must unlink before {state_key}: {commands:?}"
        );
        assert!(
            bulk_pos < release_pos,
            "{state_key} must unlink before identity release: {commands:?}"
        );
        assert!(
            release_pos < final_pos,
            "identity release must precede final unlink: {commands:?}"
        );
    }

    #[tokio::test]
    async fn delete_volume_refuses_corrupt_byos_state_before_unlink_or_release() {
        let mut format = sample_format(1, "sk-delete-secret");
        format.uuid = "01010101-0101-0101-0101-010101010101".to_owned();
        let format_bytes = serde_json::to_vec(&format).expect("json");
        let (mut backend, scripted) = scripted_backend_with_writes(
            vec![
                Value::BulkString(format_bytes),
                bulk("owner-token"),
                bulk("1"),
                bulk("1"),
                Value::Nil,          // HGET settings init_token
                Value::Int(1),       // EXISTS meta
                bulk("owner-token"), // post-fence registry re-read
                bulk("1"),
                bulk("1"),
                Value::Nil,                                                   // chk:index
                Value::Nil,                                                   // chk:staging
                Value::Nil,                                                   // chk:reap
                Value::Nil,                                                   // snap:cat
                Value::Int(1),                                                // EXISTS byos:v1
                Value::Array(vec![Value::Int(1), Value::Int(0), Value::Nil]), // EVAL_RO corrupt/oversized
            ],
            vec![Value::Array(vec![bulk("ok")])],
        );

        let error = SharedMetadataAdminBackend::delete_volume(&mut backend, 1)
            .await
            .expect_err("corrupt BYOS state must refuse delete");

        assert!(error.to_string().contains("corrupt"), "{error}");
        let commands = scripted.commands.lock().unwrap().clone();
        assert!(
            !commands
                .iter()
                .any(|line| line.starts_with("UNLINK")
                    || line.contains("sfs_release_volume_identity")),
            "corrupt BYOS state must not unlink or release identity: {commands:?}"
        );
    }

    #[tokio::test]
    async fn reclaim_abandoned_init_unlinks_staged_byos_extension() {
        use crate::shared_metadata::byos::tests::start;

        let prefix = RedisKeyPrefix::default_v1();
        let volume_uuid = uuid::Uuid::from_bytes(start().volume).to_string();
        let mut format = sample_format(1, "sk-delete-secret");
        format.uuid = volume_uuid.clone();
        let format_bytes = serde_json::to_vec(&format).expect("json");
        let encoded = super::super::byos::encode(&Stream {
            checkpoint: Image::empty(start()),
            head: start(),
            tail: vec![],
        })
        .expect("encode");
        let state_key = super::super::byos::state_key(&prefix, 1);

        let (mut backend, scripted) = scripted_backend_with_writes(
            vec![
                bulk("1"), // HGET vol:names v
                Value::Array(vec![
                    bulk("name"),
                    bulk("v"),
                    bulk("uuid"),
                    bulk(&volume_uuid),
                    bulk("state"),
                    bulk("active"),
                    bulk("version"),
                    bulk("4"),
                ]),
                Value::BulkString(format_bytes),
                bulk("owner-token"),
                bulk("1"),
                bulk("1"),
                Value::Nil,          // HGET settings init_token
                Value::Int(1),       // EXISTS meta
                bulk("owner-token"), // post-fence registry re-read
                bulk("1"),
                bulk("1"),
                Value::Nil,    // chk:index
                Value::Nil,    // chk:staging
                Value::Nil,    // chk:reap
                Value::Nil,    // snap:cat
                Value::Int(1), // EXISTS byos:v1
                Value::Array(vec![
                    Value::Int(0),
                    Value::Int(4),
                    Value::BulkString(encoded),
                ]),
            ],
            vec![
                Value::Array(vec![bulk("ok")]), // reclaim fence
                Value::Array(vec![bulk("ok")]), // delete_volume idempotent reclaim fence
                Value::Int(1),                  // static UNLINK (includes byos:v1)
                Value::Array(vec![bulk("ok")]), // release FCALL
                Value::Int(2),                  // final UNLINK
            ],
        );

        let reclaimed = SharedMetadataAdminBackend::reclaim_abandoned_init(&mut backend, "v")
            .await
            .expect("reclaim");

        assert!(reclaimed);
        let commands = scripted.commands.lock().unwrap().clone();
        let bulk_pos = commands
            .iter()
            .position(|line| line.starts_with("UNLINK ") && line.contains(&state_key))
            .unwrap_or_else(|| panic!("reclaim must unlink {state_key}: {commands:?}"));
        let release_pos = commands
            .iter()
            .position(|line| line.starts_with("FCALL sfs_release_volume_identity "))
            .expect("release");
        assert!(bulk_pos < release_pos, "{commands:?}");
    }

    #[test]
    fn debug_never_prints_the_connection_url() {
        let (backend, _) = scripted_backend(Vec::new());
        assert_eq!(format!("{backend:?}"), "RedisMetadataAdminBackend { .. }");
    }
}
