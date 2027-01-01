//! Chunked, lease-fenced serving checkpoints and replay-safe pruning.
//!
//! A serving checkpoint is uploaded as immutable chunks of at most 1 MiB into a
//! *staging generation* (`chk:staging`, `chk:parts`, `chk:blob:<gen>:<idx>`)
//! and becomes visible only through the atomic `chk:index` switch in
//! `sfs_commit_checkpoint`. A crash at any point before that switch leaves the
//! published checkpoint untouched; the next `sfs_begin_checkpoint` retires the
//! orphaned generation to `chk:reap`, and [`reap_retired_checkpoints`](crate::redis_engine::checkpoint::reap_retired_checkpoints) reclaims
//! it in bounded `UNLINK` steps.
//!
//! Readers select and pin a generation atomically (`sfs_pin_checkpoint`), so a
//! retired generation is never reclaimed while a pinned reader downloads it.
//! Server memory stays bounded by the 1 MiB chunk size: no command carries or
//! returns more than one chunk.
//!
//! Event-log pruning (`sfs_prune_event_log`) is bounded by the published
//! baseline checkpoint version and by retained Snapshot v2 source floors and
//! cuts, and deletes batches and advances the durable floor in one script, so a
//! concurrent replay page observes either the batches or the advanced floor.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::time::Duration;

use futures::{StreamExt, TryStreamExt};
use jiff::Timestamp;
use redis::{Cmd, Value};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::engine::{BootstrapCheckpointDescriptor, CheckpointEncoding};
use crate::shared_metadata::error::{
    RedactedBackendMessage, SharedMetadataError, SharedMetadataResult,
};
use crate::shared_metadata::ports::{SharedCheckpointPort, SharedMetadataFuture};
use crate::shared_metadata::types::{
    CheckpointPublishRequest, CheckpointPublishResponse, CompatibleCheckpointQuery,
    CompatibleCheckpointResult, EventLogPruneRequest, EventLogPruneResponse, LeaseToken,
    PublicationFence, RemoteCallContext,
};

use super::bootstrap::prune_event_log_step;
use super::keyspace::VolumeKeys;
use super::lua_library::{
    ArgList, FN_BEGIN_CHECKPOINT, FN_CHECKPOINT_COMMIT_STATUS, FN_CLAIM_CHECKPOINT_LEASE,
    FN_COMMIT_CHECKPOINT, FN_PIN_CHECKPOINT, FN_PUT_CHECKPOINT_CHUNK, FN_REAP_CHECKPOINT,
    FN_RELEASE_CHECKPOINT_LEASE, FN_UNPIN_CHECKPOINT, exact, fcall, field_flag, field_i64,
    field_u64, malformed, push_fence, refusal, split, text_of,
};
use super::publish::{AOF_CONFIRM_TTL, ensure_aof_barrier};
use super::settings::{bytes_of, execute_fcall, query, storage};
use super::shared_adapter::RedisEventLogAdapter;
use super::transport::RedisCommandTransport;

/// Maximum bytes of one stored checkpoint chunk (`chk:blob:<gen>:<idx>`).
pub const CHECKPOINT_CHUNK_BYTES: usize = 1 << 20;
/// Maximum chunks of one checkpoint generation (64 GiB of serialized state).
pub const MAX_CHECKPOINT_CHUNKS: usize = 65_536;
/// Chunk uploads kept in flight per publication.
pub const CHUNK_UPLOAD_CONCURRENCY: usize = 8;
/// Maximum chunks unlinked by one `sfs_reap_checkpoint` step.
pub const MAX_REAP_CHUNKS: usize = 64;
/// Reader pin lease held while a checkpoint generation is downloaded.
pub const READER_PIN_TTL: Duration = Duration::from_secs(15 * 60);
/// Maximum excluded candidates the selection script accepts; beyond it the
/// reader falls back to the baseline encoding, as PostgreSQL does.
pub const MAX_EXCLUDED_CHECKPOINTS: usize = 8;
/// Longest checkpoint publisher lease accepted by [`claim_checkpoint_lease`].
pub const MAX_CHECKPOINT_LEASE_TTL: Duration = Duration::from_secs(24 * 60 * 60);
/// Reap steps attempted before uploading and after a successful publication.
const POST_PUBLISH_REAP_STEPS: usize = 8;
/// Maximum `chk:reap` entries one reclamation pass reads.
const MAX_REAP_QUEUE_PAGE: usize = 64;
/// Pin attempts when a pinned chunk is unexpectedly missing.
const MAX_PIN_ATTEMPTS: usize = 3;

const OP_CLAIM: &str = "claim_checkpoint_lease";
const OP_RELEASE: &str = "release_checkpoint_lease";
const OP_PUBLISH: &str = "publish_checkpoint";
const OP_BEGIN: &str = "begin_checkpoint";
const OP_PUT: &str = "put_checkpoint_chunk";
const OP_COMMIT: &str = "commit_checkpoint";
const OP_PIN: &str = "pin_checkpoint";
const OP_UNPIN: &str = "unpin_checkpoint";
const OP_READ: &str = "read_compatible_checkpoint";
const OP_REAP: &str = "reap_checkpoint";
const OP_PRUNE: &str = "prune_event_log";

/// Lowercase hex of a SHA-256 digest.
fn sha256_hex(digest: &[u8]) -> String {
    use std::fmt::Write as _;
    digest
        .iter()
        .fold(String::with_capacity(digest.len() * 2), |mut out, byte| {
            let _ = write!(out, "{byte:02x}");
            out
        })
}

fn decode_sha256_hex(text: &str) -> Option<Vec<u8>> {
    if text.len() != 64 || !text.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    (0..32)
        .map(|index| u8::from_str_radix(text.get(index * 2..index * 2 + 2)?, 16).ok())
        .collect()
}

/// Converts a lease TTL to milliseconds, rejecting zero and anything above
/// `max` before any write, so a returned expiry always converts to a timestamp.
pub(super) fn ttl_millis(
    ttl: Duration,
    max: Duration,
    operation: &'static str,
) -> SharedMetadataResult<u64> {
    if ttl > max {
        return Err(storage(operation, "lease ttl is out of range"));
    }
    // A nonzero TTL below 1 ms truncates to 0 ms, which the server rejects.
    u64::try_from(ttl.as_millis())
        .ok()
        .filter(|millis| *millis > 0)
        .ok_or_else(|| storage(operation, "lease ttl is out of range"))
}

pub(super) fn timestamp(millis: i64, operation: &'static str) -> SharedMetadataResult<Timestamp> {
    Timestamp::from_millisecond(millis)
        .map_err(|_| malformed(operation, "lease expiry is out of range"))
}

/// Number of 1 MiB chunks for a checkpoint of `len` bytes.
#[must_use]
pub const fn chunk_count(len: usize) -> usize {
    len.div_ceil(CHECKPOINT_CHUNK_BYTES)
}

// ---------------------------------------------------------------------------
// Command builders and reply decoders
// ---------------------------------------------------------------------------

/// Arguments of `sfs_begin_checkpoint`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LuaBeginCheckpoint {
    /// Publication fence verified atomically with staging.
    pub fence: PublicationFence,
    /// Checkpoint lease owner.
    pub lease_owner: String,
    /// Checkpoint lease fencing token.
    pub lease_token: i64,
    /// Declared checkpoint byte format.
    pub format: u16,
    /// Declared serving-state schema.
    pub schema: u16,
    /// Event-log version represented by the checkpoint.
    pub checkpoint_version: u64,
    /// Cumulative event payload bytes through `checkpoint_version`.
    pub total_event_payload_bytes: u64,
    /// Serialized checkpoint length in bytes.
    pub byte_len: u64,
    /// Number of chunks (`ceil(byte_len / 1 MiB)`).
    pub chunks: u64,
    /// Lowercase hex SHA-256 of the serialized checkpoint.
    pub sha256_hex: String,
}

/// Reply of `sfs_commit_checkpoint`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LuaCommitCheckpointReply {
    /// Published checkpoint version.
    pub checkpoint_version: i64,
    /// Per-encoding monotonic publication generation.
    pub publication_generation: i64,
    /// Head version observed in the same atomic step.
    pub head_version: i64,
    /// Cumulative event payload bytes on the volume.
    pub total_event_payload_bytes: i64,
    /// Cumulative event payload bytes covered by the checkpoint.
    pub checkpoint_total_event_bytes: i64,
    /// Whether the volume holds a `FormatInfo` record.
    pub format_info_present: bool,
    /// Storage generation that became visible.
    pub generation: u64,
}

/// Reply of `sfs_pin_checkpoint`: the pinned generation and its descriptor.
#[derive(Clone, PartialEq, Eq)]
pub struct LuaPinnedCheckpoint {
    /// Alternate encoding, or `None` for the baseline slot.
    pub encoding: Option<CheckpointEncoding>,
    /// Pinned storage generation.
    pub generation: u64,
    /// Checkpoint version.
    pub checkpoint_version: i64,
    /// Number of stored chunks.
    pub chunks: u64,
    /// Serialized checkpoint length in bytes.
    pub byte_len: u64,
    /// Lowercase hex SHA-256 of the serialized checkpoint.
    pub sha256_hex: String,
    /// Per-encoding publication generation.
    pub publication_generation: i64,
    /// Head version observed in the same atomic step.
    pub head_version: i64,
    /// Durable event-log prune floor observed in the same atomic step.
    pub event_log_prune_floor: i64,
    /// Immutable volume UUID.
    pub volume_uuid: String,
    /// Numeric volume identifier.
    pub volume_id: i64,
    /// Shared metadata format version.
    pub metadata_format_version: u16,
    /// Raw `FormatInfo` JSON (credential-bearing; never logged).
    pub format_info_bytes: Vec<u8>,
}

impl std::fmt::Debug for LuaPinnedCheckpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LuaPinnedCheckpoint")
            .field("encoding", &self.encoding)
            .field("generation", &self.generation)
            .field("checkpoint_version", &self.checkpoint_version)
            .field("chunks", &self.chunks)
            .field("byte_len", &self.byte_len)
            .field("publication_generation", &self.publication_generation)
            .field("head_version", &self.head_version)
            .field("event_log_prune_floor", &self.event_log_prune_floor)
            .field("volume_id", &self.volume_id)
            .field("format_info_bytes", &"<redacted>")
            .finish_non_exhaustive()
    }
}

/// Outcome of one `sfs_reap_checkpoint` step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LuaReapReply {
    /// Chunks were unlinked; `remaining` chunks of the generation are left.
    Reaped {
        /// Chunks of the generation still to reclaim.
        remaining: u64,
    },
    /// A live reader pin protects the generation; nothing was written.
    Pinned,
    /// `chk:index` or `chk:active` still references the generation; nothing was written.
    Referenced,
    /// The generation is no longer queued for reclamation.
    Gone,
}

/// Builds `FCALL sfs_claim_checkpoint_lease` (2 keys).
#[must_use]
pub fn claim_checkpoint_lease_cmd(keys: [&str; 2], owner: &str, ttl_ms: u64) -> Cmd {
    let mut args = ArgList::default();
    args.text(owner).number(ttl_ms);
    fcall(FN_CLAIM_CHECKPOINT_LEASE, &keys, args)
}

/// Builds `FCALL sfs_release_checkpoint_lease` (1 key).
#[must_use]
pub fn release_checkpoint_lease_cmd(keys: [&str; 1], owner: &str, fencing_token: i64) -> Cmd {
    let mut args = ArgList::default();
    args.text(owner).number(fencing_token);
    fcall(FN_RELEASE_CHECKPOINT_LEASE, &keys, args)
}

/// Builds `FCALL sfs_begin_checkpoint` (8 keys).
#[must_use]
pub fn begin_checkpoint_cmd(keys: [&str; 8], request: &LuaBeginCheckpoint) -> Cmd {
    let mut args = ArgList::default();
    push_fence(&mut args, &request.fence);
    args.text(&request.lease_owner)
        .number(request.lease_token)
        .number(request.format)
        .number(request.schema)
        .number(request.checkpoint_version)
        .number(request.total_event_payload_bytes)
        .number(request.byte_len)
        .number(request.chunks)
        .text(&request.sha256_hex);
    fcall(FN_BEGIN_CHECKPOINT, &keys, args)
}

/// Builds `FCALL sfs_put_checkpoint_chunk` (3 keys plus the chunk key).
#[must_use]
pub fn put_checkpoint_chunk_cmd(
    keys: [&str; 3],
    blob_key: &str,
    lease: &LeaseToken,
    generation: u64,
    index: u64,
    bytes: &[u8],
) -> Cmd {
    let mut args = ArgList::default();
    args.text(&lease.owner)
        .number(lease.fencing_token)
        .number(generation)
        .number(index)
        .bytes(bytes);
    fcall(
        FN_PUT_CHECKPOINT_CHUNK,
        &[keys[0], keys[1], keys[2], blob_key],
        args,
    )
}

/// Builds `FCALL sfs_commit_checkpoint` (9 keys).
#[must_use]
pub fn commit_checkpoint_cmd(
    keys: [&str; 9],
    fence: &PublicationFence,
    lease: &LeaseToken,
    generation: u64,
) -> Cmd {
    let mut args = ArgList::default();
    push_fence(&mut args, fence);
    args.text(&lease.owner)
        .number(lease.fencing_token)
        .number(generation);
    fcall(FN_COMMIT_CHECKPOINT, &keys, args)
}

/// Builds `FCALL sfs_pin_checkpoint` (4 keys).
///
/// More than [`MAX_EXCLUDED_CHECKPOINTS`] exclusions select the baseline only.
#[must_use]
pub fn pin_checkpoint_cmd(
    keys: [&str; 4],
    reader: &str,
    ttl_ms: u64,
    query: &CompatibleCheckpointQuery,
) -> Cmd {
    let mut args = ArgList::default();
    args.text(reader).number(ttl_ms);
    let baseline_only = query.excluded.len() > MAX_EXCLUDED_CHECKPOINTS
        || query.min_format < 0
        || query.min_schema < 0
        || query.max_format < query.min_format
        || query.max_schema < query.min_schema;
    if baseline_only {
        // An empty range admits no alternate, so selection falls back to the baseline.
        args.number(1).number(0).number(1).number(0).number(0);
    } else {
        args.number(query.min_format)
            .number(query.max_format)
            .number(query.min_schema)
            .number(query.max_schema)
            .number(query.excluded.len());
        for (format, schema, version) in &query.excluded {
            args.number(format.max(&0))
                .number(schema.max(&0))
                .number(version.max(&0));
        }
    }
    fcall(FN_PIN_CHECKPOINT, &keys, args)
}

/// Builds `FCALL sfs_unpin_checkpoint` (1 key).
#[must_use]
pub fn unpin_checkpoint_cmd(keys: [&str; 1], generation: u64, reader: &str) -> Cmd {
    let mut args = ArgList::default();
    args.number(generation).text(reader);
    fcall(FN_UNPIN_CHECKPOINT, &keys, args)
}

/// Builds `FCALL sfs_reap_checkpoint` (4 keys plus 1..=64 chunk keys).
#[must_use]
pub fn reap_checkpoint_cmd(
    keys: [&str; 4],
    blob_keys: &[String],
    generation: u64,
    start: u64,
) -> Cmd {
    let mut all: Vec<&str> = keys.to_vec();
    all.extend(blob_keys.iter().map(String::as_str));
    let mut args = ArgList::default();
    args.number(generation).number(start);
    fcall(FN_REAP_CHECKPOINT, &all, args)
}

/// Decodes `sfs_claim_checkpoint_lease`: `Some((token, expires_at_ms))` or
/// `None` when another owner holds a live lease.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_claim_checkpoint_lease_reply(
    value: Value,
) -> SharedMetadataResult<Option<(i64, i64)>> {
    let (tag, fields) = split(value, OP_CLAIM)?;
    match tag.as_str() {
        "ok" => {
            exact(&fields, 2, OP_CLAIM)?;
            Ok(Some((
                field_i64(&fields, 0, OP_CLAIM)?,
                field_i64(&fields, 1, OP_CLAIM)?,
            )))
        }
        "busy" => {
            exact(&fields, 0, OP_CLAIM)?;
            Ok(None)
        }
        "err" => Err(refusal(OP_CLAIM, &fields)),
        _ => Err(malformed(OP_CLAIM, "unknown reply tag")),
    }
}

/// Decodes `sfs_release_checkpoint_lease`: whether the lease matched and was released.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_release_checkpoint_lease_reply(value: Value) -> SharedMetadataResult<bool> {
    let (tag, fields) = split(value, OP_RELEASE)?;
    match tag.as_str() {
        "ok" => {
            exact(&fields, 1, OP_RELEASE)?;
            field_flag(&fields, 0, OP_RELEASE)
        }
        "err" => Err(refusal(OP_RELEASE, &fields)),
        _ => Err(malformed(OP_RELEASE, "unknown reply tag")),
    }
}

/// Decodes `sfs_begin_checkpoint`: `(generation, retired_orphans)`.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_begin_checkpoint_reply(value: Value) -> SharedMetadataResult<(u64, u64)> {
    let (tag, fields) = split(value, OP_BEGIN)?;
    match tag.as_str() {
        "ok" => {
            exact(&fields, 2, OP_BEGIN)?;
            Ok((
                field_u64(&fields, 0, OP_BEGIN)?,
                field_u64(&fields, 1, OP_BEGIN)?,
            ))
        }
        "err" => Err(refusal(OP_BEGIN, &fields)),
        _ => Err(malformed(OP_BEGIN, "unknown reply tag")),
    }
}

/// Decodes `sfs_put_checkpoint_chunk`: distinct chunks received so far.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_put_checkpoint_chunk_reply(value: Value) -> SharedMetadataResult<u64> {
    let (tag, fields) = split(value, OP_PUT)?;
    match tag.as_str() {
        "ok" => {
            exact(&fields, 1, OP_PUT)?;
            field_u64(&fields, 0, OP_PUT)
        }
        "err" => Err(refusal(OP_PUT, &fields)),
        _ => Err(malformed(OP_PUT, "unknown reply tag")),
    }
}

/// Decodes `sfs_commit_checkpoint`.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_commit_checkpoint_reply(
    value: Value,
) -> SharedMetadataResult<LuaCommitCheckpointReply> {
    let (tag, fields) = split(value, OP_COMMIT)?;
    match tag.as_str() {
        "ok" => {
            exact(&fields, 7, OP_COMMIT)?;
            Ok(LuaCommitCheckpointReply {
                checkpoint_version: field_i64(&fields, 0, OP_COMMIT)?,
                publication_generation: field_i64(&fields, 1, OP_COMMIT)?,
                head_version: field_i64(&fields, 2, OP_COMMIT)?,
                total_event_payload_bytes: field_i64(&fields, 3, OP_COMMIT)?,
                checkpoint_total_event_bytes: field_i64(&fields, 4, OP_COMMIT)?,
                format_info_present: field_flag(&fields, 5, OP_COMMIT)?,
                generation: field_u64(&fields, 6, OP_COMMIT)?,
            })
        }
        "err" => Err(refusal(OP_COMMIT, &fields)),
        _ => Err(malformed(OP_COMMIT, "unknown reply tag")),
    }
}

/// Decodes `sfs_pin_checkpoint`.
///
/// # Errors
///
/// Returns the mapped refusal (including
/// [`SharedMetadataError::NeedCompatibleCheckpoint`]) or an integrity error.
pub fn decode_pin_checkpoint_reply(value: Value) -> SharedMetadataResult<LuaPinnedCheckpoint> {
    let (tag, fields) = split(value, OP_PIN)?;
    match tag.as_str() {
        "ok" => {
            exact(&fields, 14, OP_PIN)?;
            let format = field_i64(&fields, 0, OP_PIN)?;
            let schema = field_i64(&fields, 1, OP_PIN)?;
            let encoding = match (format, schema) {
                (-1, -1) => None,
                (format, schema) => Some(CheckpointEncoding {
                    format: i16::try_from(format)
                        .map_err(|_| malformed(OP_PIN, "checkpoint format out of range"))?,
                    schema: i16::try_from(schema)
                        .map_err(|_| malformed(OP_PIN, "checkpoint schema out of range"))?,
                }),
            };
            let text = |index: usize| {
                fields
                    .get(index)
                    .and_then(text_of)
                    .ok_or_else(|| malformed(OP_PIN, "reply field is not text"))
            };
            Ok(LuaPinnedCheckpoint {
                encoding,
                generation: field_u64(&fields, 2, OP_PIN)?,
                checkpoint_version: field_i64(&fields, 3, OP_PIN)?,
                chunks: field_u64(&fields, 4, OP_PIN)?,
                byte_len: field_u64(&fields, 5, OP_PIN)?,
                sha256_hex: text(6)?,
                publication_generation: field_i64(&fields, 7, OP_PIN)?,
                head_version: field_i64(&fields, 8, OP_PIN)?,
                event_log_prune_floor: field_i64(&fields, 9, OP_PIN)?,
                volume_uuid: text(10)?,
                volume_id: field_i64(&fields, 11, OP_PIN)?,
                metadata_format_version: u16::try_from(field_u64(&fields, 12, OP_PIN)?)
                    .map_err(|_| malformed(OP_PIN, "metadata format version out of range"))?,
                format_info_bytes: fields
                    .get(13)
                    .and_then(bytes_of)
                    .ok_or_else(|| malformed(OP_PIN, "format info is not a bulk string"))?,
            })
        }
        "err" => Err(refusal(OP_PIN, &fields)),
        _ => Err(malformed(OP_PIN, "unknown reply tag")),
    }
}

/// Decodes `sfs_reap_checkpoint`.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_reap_checkpoint_reply(value: Value) -> SharedMetadataResult<LuaReapReply> {
    let (tag, fields) = split(value, OP_REAP)?;
    match tag.as_str() {
        "ok" => {
            exact(&fields, 1, OP_REAP)?;
            Ok(LuaReapReply::Reaped {
                remaining: field_u64(&fields, 0, OP_REAP)?,
            })
        }
        "pinned" => Ok(LuaReapReply::Pinned),
        "referenced" => Ok(LuaReapReply::Referenced),
        "gone" => Ok(LuaReapReply::Gone),
        "err" => Err(refusal(OP_REAP, &fields)),
        _ => Err(malformed(OP_REAP, "unknown reply tag")),
    }
}

// ---------------------------------------------------------------------------
// Operations
// ---------------------------------------------------------------------------

/// Claims or renews the single-flight checkpoint publisher lease on the server clock.
///
/// The same owner renewing a live lease keeps its fencing token; a takeover
/// after expiry (or by the same owner after expiry) increments it.
///
/// # Errors
///
/// - [`SharedMetadataError::Storage`] for a zero or oversized `ttl`.
/// - [`SharedMetadataError::NotFound`] when the volume is missing or inactive.
/// - Transport errors.
pub async fn claim_checkpoint_lease(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    owner: &str,
    ttl: Duration,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<Option<LeaseToken>> {
    if owner.is_empty() {
        return Err(storage(OP_CLAIM, "lease owner must not be empty"));
    }
    let ttl_ms = ttl_millis(ttl, MAX_CHECKPOINT_LEASE_TTL, OP_CLAIM)?;
    let cmd = claim_checkpoint_lease_cmd(keys.claim_checkpoint_lease_keys(), owner, ttl_ms);
    let reply = execute_fcall(transport, &cmd, OP_CLAIM, ctx).await?;
    decode_claim_checkpoint_lease_reply(reply)?
        .map(|(fencing_token, expires_at_ms)| {
            Ok(LeaseToken {
                owner: owner.to_owned(),
                fencing_token,
                expires_at: timestamp(expires_at_ms, OP_CLAIM)?,
            })
        })
        .transpose()
}

/// Expires the checkpoint lease when `owner` and `fencing_token` still match;
/// a mismatch is a no-op, as in PostgreSQL.
///
/// # Errors
///
/// Transport errors.
pub async fn release_checkpoint_lease(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    lease: &LeaseToken,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<()> {
    let cmd = release_checkpoint_lease_cmd(
        keys.release_checkpoint_lease_keys(),
        &lease.owner,
        lease.fencing_token,
    );
    let reply = execute_fcall(transport, &cmd, OP_RELEASE, ctx).await?;
    decode_release_checkpoint_lease_reply(reply).map(|_| ())
}

/// Publishes a serving checkpoint as fenced 1 MiB chunks and one atomic index switch.
///
/// The publication fence and checkpoint lease are verified when the generation
/// is staged, on every chunk (lease), and again atomically with the switch.
/// A version that does not advance the published version of the same
/// encoding is refused with [`SharedMetadataError::LeaseLost`], matching
/// PostgreSQL. After success, retired generations are reclaimed best-effort.
///
/// # Errors
///
/// - [`SharedMetadataError::Storage`] for empty, oversized, or digest-mismatched
///   bytes, a negative version, or an invalid encoding.
/// - [`SharedMetadataError::PublicationFenced`] or
///   [`SharedMetadataError::LeaseLost`] when a fence fails.
/// - Transport errors; an ambiguous commit is resolved by reading `chk:index`.
pub async fn publish_checkpoint(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    request: &CheckpointPublishRequest,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<CheckpointPublishResponse> {
    let bytes = request.checkpoint_bytes.as_slice();
    let chunks = chunk_count(bytes.len());
    if bytes.is_empty() || chunks > MAX_CHECKPOINT_CHUNKS {
        return Err(storage(OP_PUBLISH, "checkpoint size is out of range"));
    }
    let digest: [u8; 32] = Sha256::digest(bytes).into();
    if digest != request.checkpoint_sha256 {
        return Err(storage(
            OP_PUBLISH,
            "checkpoint digest does not match bytes",
        ));
    }
    let (Ok(format), Ok(schema)) = (
        u16::try_from(request.encoding.format),
        u16::try_from(request.encoding.schema),
    ) else {
        return Err(storage(OP_PUBLISH, "checkpoint encoding is out of range"));
    };
    let (Ok(checkpoint_version), Ok(total_event_payload_bytes)) = (
        u64::try_from(request.checkpoint_version),
        u64::try_from(request.total_event_payload_bytes),
    ) else {
        return Err(storage(OP_PUBLISH, "checkpoint version is out of range"));
    };
    let begin = LuaBeginCheckpoint {
        fence: request.fence.clone(),
        lease_owner: request.lease.owner.clone(),
        lease_token: request.lease.fencing_token,
        format,
        schema,
        checkpoint_version,
        total_event_payload_bytes,
        byte_len: bytes.len() as u64,
        chunks: chunks as u64,
        sha256_hex: sha256_hex(&digest),
    };
    let reply = execute_fcall(
        transport,
        &begin_checkpoint_cmd(keys.begin_checkpoint_keys(), &begin),
        OP_BEGIN,
        ctx,
    )
    .await?;
    let (generation, _orphans) = decode_begin_checkpoint_reply(reply)?;
    // Reclaim retired and orphaned generations before adding new chunks, so an
    // abandoned upload cannot hold the memory this publication needs. Bounded
    // and best-effort: a failure here never blocks the publication.
    let _ = reap_retired_checkpoints(transport, keys, POST_PUBLISH_REAP_STEPS, ctx).await;

    // Any failed chunk aborts the publication; the staged generation stays
    // invisible and the next begin retires it for reaping.
    let uploads: Vec<_> = bytes
        .chunks(CHECKPOINT_CHUNK_BYTES)
        .enumerate()
        .map(|(index, chunk)| {
            put_chunk(
                transport,
                keys,
                &request.lease,
                generation,
                index as u64,
                chunk,
                ctx,
            )
        })
        .collect();
    futures::stream::iter(uploads)
        .buffer_unordered(CHUNK_UPLOAD_CONCURRENCY)
        .try_collect::<Vec<()>>()
        .await?;

    let commit = commit_checkpoint_cmd(
        keys.commit_checkpoint_keys(),
        &request.fence,
        &request.lease,
        generation,
    );
    let committed = match execute_fcall(transport, &commit, OP_COMMIT, ctx)
        .await
        .and_then(decode_commit_checkpoint_reply)
    {
        Ok(committed) => committed,
        // Any failure may hide an applied switch (a lost reply, or a server
        // error after writes that Lua does not roll back), so always check
        // `chk:index`. A structured refusal simply finds the generation absent.
        Err(error) => {
            match resolve_ambiguous_commit(transport, keys, format, schema, generation, ctx).await {
                Ok(CheckpointCommitStatus::Committed(committed)) => {
                    // The switch was observed in server memory only; a newer
                    // write confirmed by `WAITAOF` proves it is on disk too.
                    ensure_aof_barrier(transport, keys, Some(&request.fence), AOF_CONFIRM_TTL, ctx)
                        .await?;
                    committed
                }
                // The switch began but did not finish: never acknowledge it.
                // The next sfs_begin_checkpoint repairs the remaining state,
                // and reaping refuses every generation chk:index references.
                Ok(CheckpointCommitStatus::Partial) => {
                    return Err(SharedMetadataError::RepairRequired {
                        detail: RedactedBackendMessage::new(
                            "checkpoint commit was partially applied",
                        ),
                    });
                }
                Ok(CheckpointCommitStatus::Absent) | Err(_) => return Err(error),
            }
        }
    };
    if committed.generation != generation {
        return Err(malformed(OP_COMMIT, "committed generation does not match"));
    }
    // Reclamation is storage hygiene; its failure never fails the publication.
    let _ = reap_retired_checkpoints(transport, keys, POST_PUBLISH_REAP_STEPS, ctx).await;
    Ok(CheckpointPublishResponse {
        checkpoint_version: committed.checkpoint_version,
        publication_generation: committed.publication_generation,
        head_version: committed.head_version,
        total_event_payload_bytes: committed.total_event_payload_bytes,
        checkpoint_total_event_bytes: committed.checkpoint_total_event_bytes,
        checkpoint_age_ms: 0,
        format_info_present: committed.format_info_present,
    })
}

/// Uploads one fenced chunk of a staged generation.
async fn put_chunk(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    lease: &LeaseToken,
    generation: u64,
    index: u64,
    chunk: &[u8],
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<()> {
    let blob = keys.checkpoint_blob_key(generation, index);
    let cmd = put_checkpoint_chunk_cmd(
        keys.put_checkpoint_chunk_keys(),
        &blob,
        lease,
        generation,
        index,
        chunk,
    );
    let reply = execute_fcall(transport, &cmd, OP_PUT, ctx).await?;
    decode_put_checkpoint_chunk_reply(reply).map(|_| ())
}

/// Builds `FCALL_RO sfs_checkpoint_commit_status` (6 keys).
#[must_use]
pub fn checkpoint_commit_status_cmd(
    keys: [&str; 6],
    format: u16,
    schema: u16,
    generation: u64,
) -> Cmd {
    let mut cmd = redis::cmd("FCALL_RO");
    cmd.arg(FN_CHECKPOINT_COMMIT_STATUS).arg(keys.len());
    for key in keys {
        cmd.arg(key);
    }
    cmd.arg(format).arg(schema).arg(generation);
    cmd
}

/// Atomic classification of an interrupted checkpoint commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointCommitStatus {
    /// Every write of the commit is present.
    Committed(LuaCommitCheckpointReply),
    /// `chk:index` does not reference the generation: nothing became visible.
    Absent,
    /// The switch started but did not finish; never acknowledged as success.
    Partial,
}

/// Decodes `sfs_checkpoint_commit_status` for `generation`.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_checkpoint_commit_status_reply(
    value: Value,
    generation: u64,
) -> SharedMetadataResult<CheckpointCommitStatus> {
    let (tag, fields) = split(value, OP_COMMIT)?;
    match tag.as_str() {
        "committed" => {
            exact(&fields, 6, OP_COMMIT)?;
            Ok(CheckpointCommitStatus::Committed(
                LuaCommitCheckpointReply {
                    checkpoint_version: field_i64(&fields, 0, OP_COMMIT)?,
                    publication_generation: field_i64(&fields, 1, OP_COMMIT)?,
                    head_version: field_i64(&fields, 2, OP_COMMIT)?,
                    total_event_payload_bytes: field_i64(&fields, 3, OP_COMMIT)?,
                    checkpoint_total_event_bytes: field_i64(&fields, 4, OP_COMMIT)?,
                    format_info_present: field_flag(&fields, 5, OP_COMMIT)?,
                    generation,
                },
            ))
        }
        "absent" => {
            exact(&fields, 0, OP_COMMIT)?;
            Ok(CheckpointCommitStatus::Absent)
        }
        "partial" => {
            exact(&fields, 0, OP_COMMIT)?;
            Ok(CheckpointCommitStatus::Partial)
        }
        "err" => Err(refusal(OP_COMMIT, &fields)),
        _ => Err(malformed(OP_COMMIT, "unknown reply tag")),
    }
}

/// Classifies an unknown commit outcome atomically on the server: success only
/// when every write of the commit for `generation` is present.
async fn resolve_ambiguous_commit(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    format: u16,
    schema: u16,
    generation: u64,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<CheckpointCommitStatus> {
    let cmd = checkpoint_commit_status_cmd(
        keys.checkpoint_commit_status_keys(),
        format,
        schema,
        generation,
    );
    decode_checkpoint_commit_status_reply(query(transport, &cmd, OP_COMMIT, ctx).await?, generation)
}

/// Selects, pins, and downloads the newest compatible published checkpoint.
///
/// Selection, the head version, and the prune floor are observed in one atomic
/// script. The pinned generation cannot be reclaimed until the pin expires or is
/// released, so the download never mixes generations. Digest and payload
/// decoding are left to `BootstrapCheckpointDescriptor::validate_and_decode`.
///
/// # Errors
///
/// - [`SharedMetadataError::NeedCompatibleCheckpoint`] when no published
///   checkpoint covers the prune floor.
/// - [`SharedMetadataError::Integrity`] for malformed or inconsistent chunks.
/// - Transport errors.
pub async fn read_compatible_checkpoint(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    query_spec: &CompatibleCheckpointQuery,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<CompatibleCheckpointResult> {
    let reader = Uuid::new_v4().simple().to_string();
    let ttl_ms = ttl_millis(READER_PIN_TTL, READER_PIN_TTL, OP_PIN)?;
    let pin = pin_checkpoint_cmd(keys.pin_checkpoint_keys(), &reader, ttl_ms, query_spec);
    for _ in 0..MAX_PIN_ATTEMPTS {
        let pinned =
            decode_pin_checkpoint_reply(execute_fcall(transport, &pin, OP_PIN, ctx).await?)?;
        let downloaded = download_pinned(transport, keys, &pinned, ctx).await;
        let unpin = unpin_checkpoint_cmd(keys.unpin_checkpoint_keys(), pinned.generation, &reader);
        // A lost unpin only delays reclamation until the pin expires.
        let _ = execute_fcall(transport, &unpin, OP_UNPIN, ctx).await;
        let Some(checkpoint_bytes) = downloaded? else {
            continue;
        };
        let checkpoint_sha256 = decode_sha256_hex(&pinned.sha256_hex)
            .ok_or_else(|| malformed(OP_READ, "checkpoint digest is malformed"))?;
        return Ok(CompatibleCheckpointResult {
            event_log_prune_floor: pinned.event_log_prune_floor,
            descriptor: BootstrapCheckpointDescriptor {
                volume_id: pinned.volume_id,
                volume_uuid: pinned.volume_uuid,
                format_info_bytes: pinned.format_info_bytes,
                metadata_format_version: pinned.metadata_format_version,
                remote_head_version: pinned.head_version,
                checkpoint_version: pinned.checkpoint_version,
                checkpoint_encoding: pinned.encoding,
                checkpoint_bytes,
                checkpoint_sha256,
                publication_state: "published".to_owned(),
                publication_generation: pinned.publication_generation,
            },
        });
    }
    Err(malformed(
        OP_READ,
        "pinned checkpoint chunks were repeatedly unavailable",
    ))
}

/// Downloads every chunk of a pinned generation; `Ok(None)` when a chunk is missing.
async fn download_pinned(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    pinned: &LuaPinnedCheckpoint,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<Option<Vec<u8>>> {
    download_generation(
        transport,
        keys,
        pinned.generation,
        pinned.chunks,
        pinned.byte_len,
        ctx,
    )
    .await
}

fn into_checkpoint_chunk(reply: Value) -> Option<Vec<u8>> {
    match reply {
        Value::BulkString(bytes) => Some(bytes),
        Value::SimpleString(text) => Some(text.into_bytes()),
        _ => None,
    }
}

/// Downloads every chunk of one published generation, verifying each chunk's
/// length. `Ok(None)` when a chunk is missing. The caller must hold a reader pin
/// or a source pin that keeps the generation from being reaped.
pub(super) async fn download_generation(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    generation: u64,
    chunks: u64,
    byte_len: u64,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<Option<Vec<u8>>> {
    let (Ok(len), Ok(chunks)) = (usize::try_from(byte_len), usize::try_from(chunks)) else {
        return Err(malformed(OP_READ, "checkpoint size is out of range"));
    };
    if len == 0 || chunks > MAX_CHECKPOINT_CHUNKS || chunk_count(len) != chunks {
        return Err(malformed(
            OP_READ,
            "checkpoint chunk layout is inconsistent",
        ));
    }
    let mut out = Vec::with_capacity(len);
    for index in 0..chunks as u64 {
        let mut get = redis::cmd("GET");
        get.arg(keys.checkpoint_blob_key(generation, index));
        let reply = query(transport, &get, OP_READ, ctx).await?;
        if matches!(reply, Value::Nil) {
            return Ok(None);
        }
        let chunk = into_checkpoint_chunk(reply)
            .ok_or_else(|| malformed(OP_READ, "chunk is not a bulk string"))?;
        let expected = if index + 1 == chunks as u64 {
            len - (chunks - 1) * CHECKPOINT_CHUNK_BYTES
        } else {
            CHECKPOINT_CHUNK_BYTES
        };
        if chunk.len() != expected {
            return Err(malformed(
                OP_READ,
                "checkpoint chunk length is inconsistent",
            ));
        }
        out.extend_from_slice(&chunk);
    }
    Ok(Some(out))
}

/// Summary of a bounded checkpoint reclamation pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CheckpointReapSummary {
    /// `sfs_reap_checkpoint` calls issued.
    pub steps: usize,
    /// Chunk keys unlinked.
    pub chunks_unlinked: u64,
    /// Generations skipped because a live reader pin protects them.
    pub pinned_generations: usize,
    /// Queued generations skipped because `chk:index` or `chk:active` references them.
    pub referenced_generations: usize,
    /// Whether `chk:reap` still holds entries after the pass (observed with
    /// `HLEN` once the pass ends), including pinned or referenced generations.
    pub more_remaining: bool,
}

/// Reclaims retired and orphaned checkpoint generations in at most `max_steps`
/// bounded steps of up to 64 chunks each, skipping pinned generations.
///
/// # Errors
///
/// Transport errors and integrity errors for malformed `chk:reap` entries.
pub async fn reap_retired_checkpoints(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    max_steps: usize,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<CheckpointReapSummary> {
    let mut summary = CheckpointReapSummary::default();
    if max_steps == 0 {
        summary.more_remaining = reap_queue_len(transport, keys, ctx).await? > 0;
        return Ok(summary);
    }
    // Read a bounded page of the queue: the pass never materializes it whole.
    let page = max_steps.min(MAX_REAP_QUEUE_PAGE);
    let mut sample = redis::cmd("HRANDFIELD");
    sample.arg(&keys.chk_reap).arg(page);
    let fields: Vec<Vec<u8>> = match query(transport, &sample, OP_REAP, ctx).await? {
        Value::Nil => Vec::new(),
        Value::Array(items) => items
            .iter()
            .map(|item| {
                bytes_of(item).ok_or_else(|| malformed(OP_REAP, "chk:reap field is not bulk"))
            })
            .collect::<SharedMetadataResult<_>>()?,
        _ => return Err(malformed(OP_REAP, "chk:reap sample is not an array")),
    };
    if fields.is_empty() {
        // HRANDFIELD returns no field only for an empty queue.
        return Ok(summary);
    }
    let mut hmget = redis::cmd("HMGET");
    hmget.arg(&keys.chk_reap);
    for field in &fields {
        hmget.arg(field.as_slice());
    }
    let Value::Array(values) = query(transport, &hmget, OP_REAP, ctx).await? else {
        return Err(malformed(OP_REAP, "chk:reap values are not an array"));
    };
    if values.len() != fields.len() {
        return Err(malformed(OP_REAP, "chk:reap values do not match fields"));
    }
    let queued = fields
        .into_iter()
        .zip(values)
        .filter_map(|(field, value)| bytes_of(&value).map(|entry| (field, entry)));
    'queue: for (raw_gen, raw_entry) in queued {
        let parse = |bytes: &[u8]| -> Option<u64> { std::str::from_utf8(bytes).ok()?.parse().ok() };
        let generation = parse(&raw_gen)
            .ok_or_else(|| malformed(OP_REAP, "chk:reap generation is malformed"))?;
        let entry = std::str::from_utf8(&raw_entry)
            .ok()
            .and_then(|text| text.split_once(':'))
            .and_then(|(chunks, next)| Some((parse(chunks.as_bytes())?, parse(next.as_bytes())?)))
            .ok_or_else(|| malformed(OP_REAP, "chk:reap entry is malformed"))?;
        let (chunks, mut next) = entry;
        loop {
            if summary.steps >= max_steps {
                break 'queue;
            }
            let count = (chunks.saturating_sub(next)).min(MAX_REAP_CHUNKS as u64);
            if count == 0 {
                break;
            }
            let blobs: Vec<String> = (next..next + count)
                .map(|index| keys.checkpoint_blob_key(generation, index))
                .collect();
            let cmd = reap_checkpoint_cmd(keys.reap_checkpoint_keys(), &blobs, generation, next);
            summary.steps += 1;
            match decode_reap_checkpoint_reply(execute_fcall(transport, &cmd, OP_REAP, ctx).await?)?
            {
                LuaReapReply::Reaped { remaining } => {
                    summary.chunks_unlinked += count;
                    next += count;
                    if remaining == 0 {
                        break;
                    }
                }
                LuaReapReply::Referenced => {
                    summary.referenced_generations += 1;
                    break;
                }
                LuaReapReply::Pinned => {
                    summary.pinned_generations += 1;
                    break;
                }
                LuaReapReply::Gone => break,
            }
        }
    }
    summary.more_remaining = reap_queue_len(transport, keys, ctx).await? > 0;
    Ok(summary)
}

/// Number of generations still queued in `chk:reap` (`HLEN`, O(1)).
async fn reap_queue_len(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<i64> {
    let mut hlen = redis::cmd("HLEN");
    hlen.arg(&keys.chk_reap);
    match query(transport, &hlen, OP_REAP, ctx).await? {
        Value::Int(len) => Ok(len),
        _ => Err(malformed(OP_REAP, "chk:reap length is not an integer")),
    }
}

/// Runs one maintenance-fenced prune step and maps it onto the port response.
///
/// Returns `Ok(None)` when nothing is eligible (the script wrote nothing).
///
/// # Errors
///
/// - [`SharedMetadataError::MaintenanceFenced`] for a stale epoch or missing capability.
/// - Transport errors.
pub async fn prune_event_log(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    request: &EventLogPruneRequest,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<Option<EventLogPruneResponse>> {
    let capabilities: Vec<String> = request.fence.capabilities.iter().cloned().collect();
    let maintenance_epoch = if request.fence.policy_epoch
        == crate::shared_metadata::checkpoints::pruning::UNKNOWN_MAINTENANCE_EPOCH
    {
        0
    } else {
        request.fence.policy_epoch
    };
    let reply = prune_event_log_step(
        transport,
        keys,
        maintenance_epoch,
        request.max_batches,
        &capabilities,
        ctx,
    )
    .await?;
    if !reply.advanced {
        return Ok(None);
    }
    let (Ok(pruned_rows), Ok(total_pruned_rows)) = (
        u64::try_from(reply.pruned_rows),
        u64::try_from(reply.total_pruned_rows),
    ) else {
        return Err(malformed(OP_PRUNE, "pruned row count out of range"));
    };
    Ok(Some(EventLogPruneResponse {
        pruned_rows,
        total_pruned_rows,
        new_prune_floor: reply.event_log_prune_floor,
        safe_target_floor: reply.safe_target_floor,
        more_remaining: reply.event_log_prune_floor < reply.safe_target_floor,
    }))
}

// ---------------------------------------------------------------------------
// Adapter integration
// ---------------------------------------------------------------------------

impl RedisEventLogAdapter {
    /// Selects, pins, and downloads the newest compatible published checkpoint
    /// together with the head version and prune floor observed atomically.
    ///
    /// # Errors
    ///
    /// See [`read_compatible_checkpoint`].
    pub async fn read_compatible_checkpoint(
        &self,
        volume_id: i64,
        query: &CompatibleCheckpointQuery,
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<CompatibleCheckpointResult> {
        let keys = self.volume_keys(volume_id)?;
        read_compatible_checkpoint(self.transport(), &keys, query, ctx).await
    }

    /// Reclaims retired and orphaned checkpoint generations in bounded steps.
    ///
    /// # Errors
    ///
    /// See [`reap_retired_checkpoints`].
    pub async fn reap_retired_checkpoints(
        &self,
        volume_id: i64,
        max_steps: usize,
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<CheckpointReapSummary> {
        let keys = self.volume_keys(volume_id)?;
        reap_retired_checkpoints(self.transport(), &keys, max_steps, ctx).await
    }
}

impl SharedCheckpointPort for RedisEventLogAdapter {
    fn claim_checkpoint_lease<'a>(
        &'a self,
        volume_id: i64,
        owner: &'a str,
        ttl: Duration,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Option<LeaseToken>> {
        Box::pin(async move {
            let keys = self.volume_keys(volume_id)?;
            claim_checkpoint_lease(self.transport(), &keys, owner, ttl, ctx).await
        })
    }

    fn release_checkpoint_lease<'a>(
        &'a self,
        volume_id: i64,
        lease: &'a LeaseToken,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, ()> {
        Box::pin(async move {
            let keys = self.volume_keys(volume_id)?;
            release_checkpoint_lease(self.transport(), &keys, lease, ctx).await
        })
    }

    fn publish_checkpoint<'a>(
        &'a self,
        request: &'a CheckpointPublishRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, CheckpointPublishResponse> {
        Box::pin(async move {
            let keys = self.volume_keys(request.volume_id)?;
            publish_checkpoint(self.transport(), &keys, request, ctx).await
        })
    }

    fn prune_event_log<'a>(
        &'a self,
        request: &'a EventLogPruneRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Option<EventLogPruneResponse>> {
        Box::pin(async move {
            let keys = self.volume_keys(request.volume_id)?;
            prune_event_log(self.transport(), &keys, request, ctx).await
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Arc;
    use std::time::Duration;

    use jiff::Timestamp;
    use redis::{Arg, Value};
    use sha2::{Digest, Sha256};
    use tokio_util::sync::CancellationToken;
    use uuid::Uuid;

    use super::*;
    use crate::redis_engine::keyspace::RedisKeyPrefix;
    use crate::redis_engine::lua_library::FN_PRUNE_EVENT_LOG;
    use crate::redis_engine::lua_library::{FN_RENEW_SESSION, FN_TOUCH_AOF_BARRIER};
    use crate::redis_engine::publish::test_support::{
        ScriptedTransport, Step, array, bulk, command_args, durable, refusal, unavailable, unit_ok,
    };
    use crate::shared_metadata::error::SharedMetadataError;
    use crate::shared_metadata::types::MaintenanceFence;

    const NIL_UUID: &str = "00000000-0000-0000-0000-000000000000";
    const CHUNK: usize = CHECKPOINT_CHUNK_BYTES;

    fn keys() -> VolumeKeys {
        VolumeKeys::new(&RedisKeyPrefix::default_v1(), 7).expect("valid volume id")
    }

    fn ctx() -> RemoteCallContext {
        RemoteCallContext::with_timeout(Duration::from_secs(30), CancellationToken::new())
    }

    fn fence() -> PublicationFence {
        PublicationFence {
            expected_format_version: 7,
            write_requirement: 1,
            policy_epoch: 3,
            session_id: Uuid::nil(),
            session_owner: "owner-a".to_owned(),
            session_fencing_token: 5,
        }
    }

    fn lease(token: i64) -> LeaseToken {
        LeaseToken {
            owner: "publisher".to_owned(),
            fencing_token: token,
            expires_at: Timestamp::from_millisecond(1_700_000_000_000).expect("timestamp in range"),
        }
    }

    fn strings(items: &[&str]) -> Vec<String> {
        items.iter().map(|item| (*item).to_owned()).collect()
    }

    fn digest(bytes: &[u8]) -> [u8; 32] {
        Sha256::digest(bytes).into()
    }

    /// Raw argument bytes, preserving non-UTF-8 payloads.
    fn raw_args(cmd: &redis::Cmd) -> Vec<Vec<u8>> {
        cmd.args_iter()
            .map(|arg| match arg {
                Arg::Simple(bytes) => bytes.to_vec(),
                _ => Vec::new(),
            })
            .collect()
    }

    fn int(value: i64) -> Value {
        Value::Int(value)
    }

    fn step_fcall(function: &'static str, reply: Value) -> Step {
        Step::Fcall {
            function,
            reply: Ok((reply, durable(1))),
        }
    }

    fn step_query(command: &'static str, reply: Value) -> Step {
        Step::Query {
            command,
            reply: Ok(reply),
        }
    }

    fn begin_ok() -> Value {
        array(vec![bulk("ok"), int(4), int(0)])
    }

    fn put_ok() -> Value {
        array(vec![bulk("ok"), int(1)])
    }

    fn commit_ok() -> Value {
        array(vec![
            bulk("ok"),
            int(12),
            int(2),
            int(12),
            int(999),
            int(999),
            int(1),
            int(4),
        ])
    }

    fn unpin_ok() -> Value {
        array(vec![bulk("ok"), int(1)])
    }

    /// Fourteen-field `sfs_pin_checkpoint` success reply for generation 4, version 12.
    fn pin_ok(format: i64, schema: i64, chunks: i64, byte_len: i64, sha_hex: &str) -> Value {
        array(vec![
            bulk("ok"),
            int(format),
            int(schema),
            int(4),
            int(12),
            int(chunks),
            int(byte_len),
            bulk(sha_hex),
            int(2),
            int(12),
            int(3),
            bulk("uuid-7"),
            int(7),
            int(7),
            bulk("{\"fmt\":1}"),
        ])
    }

    fn publish_request(bytes: Vec<u8>, sha: [u8; 32]) -> CheckpointPublishRequest {
        CheckpointPublishRequest {
            volume_id: 7,
            metadata_format_version: 7,
            head_version: 12,
            checkpoint_version: 12,
            total_event_payload_bytes: 999,
            checkpoint_bytes: Arc::new(bytes),
            checkpoint_sha256: sha,
            format_info_bytes: b"{\"fmt\":1}".to_vec(),
            encoding: CheckpointEncoding {
                format: 5,
                schema: 1,
            },
            fence: fence(),
            lease: lease(4),
        }
    }

    /// Two-and-a-half-chunk payload: begin, three puts, commit.
    fn three_chunk_payload() -> Vec<u8> {
        vec![7u8; 2 * CHUNK + CHUNK / 2]
    }

    /// Begin plus three successful chunk uploads for a three-chunk payload.
    fn status_committed() -> Value {
        array(vec![
            bulk("committed"),
            int(12),
            int(2),
            int(12),
            int(999),
            int(999),
            int(1),
        ])
    }

    fn staged_three_chunks() -> Vec<Step> {
        // Begin, the bounded pre-upload reclamation pass (empty queue), then chunks.
        let mut steps = vec![
            step_fcall(FN_BEGIN_CHECKPOINT, begin_ok()),
            step_query("HRANDFIELD", array(Vec::new())),
        ];
        steps.extend((0..3).map(|_| step_fcall(FN_PUT_CHECKPOINT_CHUNK, put_ok())));
        steps
    }

    #[test]
    fn chunk_count_maps_boundaries_to_one_mib_chunks() {
        assert_eq!(chunk_count(0), 0);
        assert_eq!(chunk_count(1), 1);
        assert_eq!(chunk_count(CHUNK), 1);
        assert_eq!(chunk_count(CHUNK + 1), 2);
        let thirty_gib = 30_usize << 30;
        assert_eq!(chunk_count(thirty_gib), 30_720);
        assert!(chunk_count(thirty_gib) <= MAX_CHECKPOINT_CHUNKS);
    }

    #[test]
    fn sha256_hex_round_trips_and_decode_rejects_malformed_text() {
        let digest = digest(b"abc");
        let hex = sha256_hex(&digest);
        assert_eq!(
            hex,
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(decode_sha256_hex(&hex), Some(digest.to_vec()));

        assert_eq!(decode_sha256_hex(&hex[..62]), None, "too short");
        assert_eq!(decode_sha256_hex(&format!("{hex}00")), None, "too long");
        let non_hex = format!("g{}", &hex[1..]);
        assert_eq!(decode_sha256_hex(&non_hex), None, "non-hex digit");
    }

    #[test]
    fn claim_and_begin_command_args_carry_owner_ttl_and_fence_layout() {
        let claim = claim_checkpoint_lease_cmd(["meta", "chk:lease"], "owner-a", 15_000);
        assert_eq!(
            command_args(&claim),
            strings(&[
                "FCALL",
                FN_CLAIM_CHECKPOINT_LEASE,
                "2",
                "meta",
                "chk:lease",
                "owner-a",
                "15000",
            ])
        );

        let begin = LuaBeginCheckpoint {
            fence: fence(),
            lease_owner: "publisher".to_owned(),
            lease_token: 4,
            format: 2,
            schema: 1,
            checkpoint_version: 12,
            total_event_payload_bytes: 999,
            byte_len: 2_621_440,
            chunks: 3,
            sha256_hex: "ab".repeat(32),
        };
        let cmd = begin_checkpoint_cmd(["k0", "k1", "k2", "k3", "k4", "k5", "k6", "k7"], &begin);
        assert_eq!(
            command_args(&cmd),
            strings(&[
                "FCALL",
                FN_BEGIN_CHECKPOINT,
                "8",
                "k0",
                "k1",
                "k2",
                "k3",
                "k4",
                "k5",
                "k6",
                "k7",
                "7",
                "1",
                "3",
                NIL_UUID,
                "owner-a",
                "5",
                "publisher",
                "4",
                "2",
                "1",
                "12",
                "999",
                "2621440",
                "3",
                &"ab".repeat(32),
            ])
        );
    }

    #[test]
    fn put_chunk_command_adds_blob_key_fourth_and_raw_bytes_last() {
        let bytes = [0xff_u8, 0x00, b'a'];
        let cmd = put_checkpoint_chunk_cmd(
            ["chk:lease", "chk:staging", "chk:parts"],
            "blob-key",
            &lease(4),
            9,
            2,
            &bytes,
        );
        let raw = raw_args(&cmd);
        assert_eq!(raw.len(), 12, "FCALL, name, numkeys, 4 keys, 4 args, bytes");
        let text: Vec<String> = raw[..11]
            .iter()
            .map(|arg| String::from_utf8_lossy(arg).into_owned())
            .collect();
        assert_eq!(
            text,
            strings(&[
                "FCALL",
                FN_PUT_CHECKPOINT_CHUNK,
                "4",
                "chk:lease",
                "chk:staging",
                "chk:parts",
                "blob-key",
                "publisher",
                "4",
                "9",
                "2",
            ])
        );
        assert_eq!(raw[11], bytes.to_vec());
    }

    #[test]
    fn pin_command_sends_range_and_excluded_candidates() {
        let query = CompatibleCheckpointQuery {
            min_format: 2,
            max_format: 5,
            min_schema: 1,
            max_schema: 3,
            excluded: vec![(4, 1, 7), (2, 1, 6)],
        };
        let cmd = pin_checkpoint_cmd(
            ["meta", "chk:index", "chk:readers", "format_info"],
            "reader-1",
            900_000,
            &query,
        );
        assert_eq!(
            command_args(&cmd),
            strings(&[
                "FCALL",
                FN_PIN_CHECKPOINT,
                "4",
                "meta",
                "chk:index",
                "chk:readers",
                "format_info",
                "reader-1",
                "900000",
                "2",
                "5",
                "1",
                "3",
                "2",
                "4",
                "1",
                "7",
                "2",
                "1",
                "6",
            ])
        );
    }

    #[test]
    fn pin_command_falls_back_to_baseline_on_excess_exclusions_or_inverted_range() {
        let baseline_tail = strings(&["1", "0", "1", "0", "0"]);
        let overflow = CompatibleCheckpointQuery {
            min_format: 1,
            max_format: 5,
            min_schema: 1,
            max_schema: 5,
            excluded: (0..=MAX_EXCLUDED_CHECKPOINTS)
                .map(|index| (1, 1, index as i64))
                .collect(),
        };
        let inverted = CompatibleCheckpointQuery {
            min_format: 5,
            max_format: 2,
            min_schema: 1,
            max_schema: 1,
            excluded: Vec::new(),
        };
        for query in [overflow, inverted] {
            let cmd = pin_checkpoint_cmd(
                ["meta", "chk:index", "chk:readers", "format_info"],
                "reader-1",
                900_000,
                &query,
            );
            let mut expected = strings(&[
                "FCALL",
                FN_PIN_CHECKPOINT,
                "4",
                "meta",
                "chk:index",
                "chk:readers",
                "format_info",
                "reader-1",
                "900000",
            ]);
            expected.extend(baseline_tail.iter().cloned());
            assert_eq!(command_args(&cmd), expected);
        }
    }

    #[test]
    fn unpin_and_reap_command_key_counts_follow_blob_list() {
        let unpin = unpin_checkpoint_cmd(["chk:readers"], 5, "reader-1");
        assert_eq!(
            command_args(&unpin),
            strings(&[
                "FCALL",
                FN_UNPIN_CHECKPOINT,
                "1",
                "chk:readers",
                "5",
                "reader-1"
            ])
        );

        let blobs = strings(&["b0", "b1", "b2"]);
        let reap = reap_checkpoint_cmd(
            ["chk:active", "chk:reap", "chk:readers", "chk:index"],
            &blobs,
            5,
            2,
        );
        let args = command_args(&reap);
        // FCALL, name, numkeys, 4 state keys, 3 blob keys, generation, start.
        assert_eq!(args.len(), 3 + 4 + blobs.len() + 2);
        assert_eq!(args[2], (4 + blobs.len()).to_string());
        assert_eq!(args[7..10], blobs[..]);
        assert_eq!(args[10..], strings(&["5", "2"])[..]);
    }

    #[test]
    fn claim_decoder_maps_ok_busy_and_lease_lost() {
        assert_eq!(
            decode_claim_checkpoint_lease_reply(array(vec![
                bulk("ok"),
                int(2),
                int(1_700_000_000_000),
            ]))
            .expect("ok decodes"),
            Some((2, 1_700_000_000_000))
        );
        assert_eq!(
            decode_claim_checkpoint_lease_reply(array(vec![bulk("busy")])).expect("busy decodes"),
            None
        );
        let error = decode_claim_checkpoint_lease_reply(refusal("CHECKPOINT_LEASE_LOST", &[]))
            .expect_err("lost lease is an error");
        assert!(matches!(
            error,
            SharedMetadataError::LeaseLost {
                lease_kind: "checkpoint",
                ..
            }
        ));
    }

    #[test]
    fn begin_and_commit_decoders_read_fixed_layouts_and_reject_wrong_arity() {
        assert_eq!(
            decode_begin_checkpoint_reply(begin_ok()).expect("begin ok"),
            (4, 0)
        );
        let superseded =
            decode_begin_checkpoint_reply(refusal("CHECKPOINT_SUPERSEDED", &["12", "12"]))
                .expect_err("superseded begin");
        assert!(matches!(
            superseded,
            SharedMetadataError::LeaseLost {
                lease_kind: "checkpoint",
                ..
            }
        ));

        let committed = decode_commit_checkpoint_reply(array(vec![
            bulk("ok"),
            int(12),
            int(2),
            int(12),
            int(999),
            int(998),
            int(1),
            int(4),
        ]))
        .expect("commit ok");
        assert_eq!(
            committed,
            LuaCommitCheckpointReply {
                checkpoint_version: 12,
                publication_generation: 2,
                head_version: 12,
                total_event_payload_bytes: 999,
                checkpoint_total_event_bytes: 998,
                format_info_present: true,
                generation: 4,
            }
        );

        let short = decode_commit_checkpoint_reply(array(vec![
            bulk("ok"),
            int(12),
            int(2),
            int(12),
            int(999),
            int(998),
            int(1),
        ]))
        .expect_err("six fields is malformed");
        assert!(matches!(short, SharedMetadataError::Integrity { .. }));
    }

    #[test]
    fn pin_decoder_maps_baseline_alternate_and_refusals() {
        let sha = sha256_hex(&digest(b"payload"));
        let baseline =
            decode_pin_checkpoint_reply(pin_ok(-1, -1, 3, 2_621_440, &sha)).expect("baseline pin");
        assert_eq!(baseline.encoding, None);
        assert_eq!(baseline.generation, 4);
        assert_eq!(baseline.checkpoint_version, 12);
        assert_eq!(baseline.chunks, 3);
        assert_eq!(baseline.byte_len, 2_621_440);
        assert_eq!(baseline.sha256_hex, sha);
        assert_eq!(baseline.event_log_prune_floor, 3);
        assert_eq!(baseline.volume_id, 7);
        assert_eq!(baseline.metadata_format_version, 7);
        assert_eq!(baseline.format_info_bytes, b"{\"fmt\":1}".to_vec());

        let alternate =
            decode_pin_checkpoint_reply(pin_ok(5, 1, 3, 2_621_440, &sha)).expect("alternate pin");
        assert_eq!(
            alternate.encoding,
            Some(CheckpointEncoding {
                format: 5,
                schema: 1,
            })
        );

        let need = decode_pin_checkpoint_reply(refusal("NEED_COMPATIBLE_CHECKPOINT", &["9"]))
            .expect_err("no compatible checkpoint");
        assert!(matches!(
            need,
            SharedMetadataError::NeedCompatibleCheckpoint { replay_floor: 9 }
        ));
    }

    #[test]
    fn reap_decoder_maps_ok_pinned_gone_and_wrong_arity() {
        assert_eq!(
            decode_reap_checkpoint_reply(array(vec![bulk("ok"), int(0)])).expect("ok"),
            LuaReapReply::Reaped { remaining: 0 }
        );
        assert_eq!(
            decode_reap_checkpoint_reply(array(vec![bulk("pinned")])).expect("pinned"),
            LuaReapReply::Pinned
        );
        assert_eq!(
            decode_reap_checkpoint_reply(array(vec![bulk("gone")])).expect("gone"),
            LuaReapReply::Gone
        );
        let malformed = decode_reap_checkpoint_reply(array(vec![bulk("ok"), int(0), int(1)]))
            .expect_err("extra field");
        assert!(matches!(malformed, SharedMetadataError::Integrity { .. }));
    }

    #[tokio::test]
    async fn publish_checkpoint_streams_three_chunks_commits_and_reaps() {
        let bytes = three_chunk_payload();
        let sha = digest(&bytes);
        let mut steps = staged_three_chunks();
        steps.push(step_fcall(FN_COMMIT_CHECKPOINT, commit_ok()));
        steps.push(step_query("HRANDFIELD", array(Vec::new())));
        let transport = ScriptedTransport::new(steps);

        let response =
            publish_checkpoint(&transport, &keys(), &publish_request(bytes, sha), &ctx())
                .await
                .expect("publication succeeds");

        assert_eq!(response.checkpoint_version, 12);
        assert_eq!(response.publication_generation, 2);
        assert_eq!(response.head_version, 12);
        assert_eq!(response.total_event_payload_bytes, 999);
        assert_eq!(response.checkpoint_total_event_bytes, 999);
        assert_eq!(response.checkpoint_age_ms, 0);
        assert!(response.format_info_present);
        assert_eq!(transport.remaining(), 0, "every scripted step consumed");
    }

    #[tokio::test]
    async fn claim_rejects_zero_sub_millisecond_and_oversized_ttl_without_transport_calls() {
        for ttl in [
            Duration::ZERO,
            Duration::from_micros(999),
            MAX_CHECKPOINT_LEASE_TTL + Duration::from_millis(1),
        ] {
            let transport = ScriptedTransport::new(Vec::new());
            let error = claim_checkpoint_lease(&transport, &keys(), "owner", ttl, &ctx())
                .await
                .expect_err("ttl is out of range");
            assert!(
                matches!(error, SharedMetadataError::Storage { .. }),
                "{ttl:?} -> {error:?}"
            );
            assert_eq!(transport.remaining(), 0);
        }
    }

    #[tokio::test]
    async fn reap_reports_remaining_queue_from_hlen_after_the_pass() {
        // Exactly one queued generation, reaped completely: nothing remains.
        let transport = ScriptedTransport::new(vec![
            step_query("HRANDFIELD", array(vec![bulk("9")])),
            step_query("HMGET", array(vec![bulk("2:0")])),
            step_fcall(FN_REAP_CHECKPOINT, array(vec![bulk("ok"), int(0)])),
            step_query("HLEN", int(0)),
        ]);
        let summary = reap_retired_checkpoints(&transport, &keys(), 1, &ctx())
            .await
            .expect("reap pass");
        assert_eq!(summary.chunks_unlinked, 2);
        assert!(
            !summary.more_remaining,
            "a fully drained queue reports no work"
        );
        assert_eq!(transport.remaining(), 0);

        // A pinned generation stays queued, so work remains.
        let transport = ScriptedTransport::new(vec![
            step_query("HRANDFIELD", array(vec![bulk("9")])),
            step_query("HMGET", array(vec![bulk("2:0")])),
            step_fcall(FN_REAP_CHECKPOINT, array(vec![bulk("pinned")])),
            step_query("HLEN", int(1)),
        ]);
        let summary = reap_retired_checkpoints(&transport, &keys(), 4, &ctx())
            .await
            .expect("reap pass");
        assert_eq!(summary.pinned_generations, 1);
        assert!(summary.more_remaining);

        // A zero-step pass still reports a nonempty queue.
        let transport = ScriptedTransport::new(vec![step_query("HLEN", int(3))]);
        let summary = reap_retired_checkpoints(&transport, &keys(), 0, &ctx())
            .await
            .expect("zero-step pass");
        assert_eq!(summary.steps, 0);
        assert!(summary.more_remaining);
    }

    #[tokio::test]
    async fn publish_checkpoint_rejects_digest_mismatch_without_transport_calls() {
        let transport = ScriptedTransport::new(Vec::new());
        let error = publish_checkpoint(
            &transport,
            &keys(),
            &publish_request(vec![1, 2, 3], [0; 32]),
            &ctx(),
        )
        .await
        .expect_err("digest mismatch");
        assert!(matches!(error, SharedMetadataError::Storage { .. }));
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn publish_checkpoint_reconciles_unknown_commit_from_chk_index() {
        let bytes = three_chunk_payload();
        // Original SHA-256 of the three-chunk fixture, independent of the publisher.
        let sha = [
            0x87, 0xb5, 0xe9, 0x7c, 0x23, 0x33, 0x58, 0x9d, 0xf9, 0x96, 0xd3, 0xe2, 0x54, 0xab,
            0x9c, 0x13, 0xf5, 0xf9, 0xb8, 0x19, 0x0c, 0x40, 0x53, 0x99, 0x85, 0x21, 0xb9, 0x69,
            0xd6, 0xbb, 0x0f, 0xa2,
        ];
        let mut steps = staged_three_chunks();
        steps.push(Step::Fcall {
            function: FN_COMMIT_CHECKPOINT,
            reply: Err(unavailable()),
        });
        steps.push(step_query("FCALL_RO", status_committed()));
        // The reconciled switch is re-proven durable by a newer WAITAOF write.
        steps.push(Step::Fcall {
            function: FN_RENEW_SESSION,
            reply: Ok((refusal("SESSION_FENCE_LOST", &[]), durable(1))),
        });
        steps.push(Step::Fcall {
            function: FN_TOUCH_AOF_BARRIER,
            reply: Ok((unit_ok(), durable(1))),
        });
        steps.push(step_query("HRANDFIELD", array(Vec::new())));
        let transport = ScriptedTransport::new(steps);

        let response =
            publish_checkpoint(&transport, &keys(), &publish_request(bytes, sha), &ctx())
                .await
                .expect("reconciled from chk:index");

        assert_eq!(response.checkpoint_version, 12);
        assert_eq!(response.publication_generation, 2);
        assert_eq!(response.head_version, 12);
        assert_eq!(response.total_event_payload_bytes, 999);
        assert_eq!(response.checkpoint_total_event_bytes, 999);
        assert!(response.format_info_present);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn publish_checkpoint_fails_when_reconciled_commit_cannot_be_proven_durable() {
        let bytes = three_chunk_payload();
        let sha = digest(&bytes);
        let mut steps = staged_three_chunks();
        steps.push(Step::Fcall {
            function: FN_COMMIT_CHECKPOINT,
            reply: Err(unavailable()),
        });
        steps.push(step_query("FCALL_RO", status_committed()));
        steps.push(Step::Fcall {
            function: FN_RENEW_SESSION,
            reply: Err(unavailable()),
        });
        let transport = ScriptedTransport::new(steps);

        let error = publish_checkpoint(&transport, &keys(), &publish_request(bytes, sha), &ctx())
            .await
            .expect_err("an unproven reconciled commit is not acknowledged");
        assert!(matches!(error, SharedMetadataError::Unavailable { .. }));
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn publish_checkpoint_reconciles_server_error_after_switch() {
        // A Redis server error maps to Storage, but Lua does not roll back, so
        // the switch may already be visible: reconciliation must still run.
        let bytes = three_chunk_payload();
        let sha = digest(&bytes);
        let mut steps = staged_three_chunks();
        steps.push(step_fcall(
            FN_COMMIT_CHECKPOINT,
            refusal("UNKNOWN_SERVER_STATE", &[]),
        ));
        steps.push(step_query("FCALL_RO", status_committed()));
        steps.push(Step::Fcall {
            function: FN_RENEW_SESSION,
            reply: Ok((refusal("SESSION_FENCE_LOST", &[]), durable(1))),
        });
        steps.push(Step::Fcall {
            function: FN_TOUCH_AOF_BARRIER,
            reply: Ok((unit_ok(), durable(1))),
        });
        steps.push(step_query("HRANDFIELD", array(Vec::new())));
        let transport = ScriptedTransport::new(steps);

        let response =
            publish_checkpoint(&transport, &keys(), &publish_request(bytes, sha), &ctx())
                .await
                .expect("switch observed and proven durable");
        assert_eq!(response.publication_generation, 2);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn publish_checkpoint_returns_original_error_when_commit_is_absent() {
        let bytes = three_chunk_payload();
        let sha = digest(&bytes);
        let mut steps = staged_three_chunks();
        steps.push(Step::Fcall {
            function: FN_COMMIT_CHECKPOINT,
            reply: Err(unavailable()),
        });
        steps.push(step_query("FCALL_RO", array(vec![bulk("absent")])));
        let transport = ScriptedTransport::new(steps);

        let error = publish_checkpoint(&transport, &keys(), &publish_request(bytes, sha), &ctx())
            .await
            .expect_err("unconfirmed commit");
        assert!(matches!(error, SharedMetadataError::Unavailable { .. }));
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn publish_checkpoint_never_acknowledges_a_partial_commit() {
        // chk:index already references the generation, but the switch did not
        // finish: no barrier, no success, a typed repair error instead.
        let bytes = three_chunk_payload();
        let sha = digest(&bytes);
        let mut steps = staged_three_chunks();
        steps.push(step_fcall(
            FN_COMMIT_CHECKPOINT,
            refusal("UNKNOWN_SERVER_STATE", &[]),
        ));
        steps.push(step_query("FCALL_RO", array(vec![bulk("partial")])));
        let transport = ScriptedTransport::new(steps);

        let error = publish_checkpoint(&transport, &keys(), &publish_request(bytes, sha), &ctx())
            .await
            .expect_err("partial commit is not success");
        assert!(matches!(error, SharedMetadataError::RepairRequired { .. }));
        assert_eq!(transport.remaining(), 0);
    }

    #[test]
    fn checkpoint_owned_chunk_reuses_reply_storage() {
        for reply in [
            Value::BulkString(b"part".to_vec()),
            Value::SimpleString("part".to_owned()),
        ] {
            let ptr = match &reply {
                Value::BulkString(bytes) => bytes.as_ptr(),
                Value::SimpleString(text) => text.as_ptr(),
                _ => unreachable!(),
            };
            let bytes = into_checkpoint_chunk(reply).unwrap();
            assert_eq!(bytes, b"part");
            assert_eq!(bytes.as_ptr(), ptr);
        }
    }

    #[tokio::test]
    async fn checkpoint_owned_chunk_assembles_exact_mixed_parts() {
        let first: Vec<u8> = (0..CHUNK).map(|i| (i % 251) as u8).collect();
        let mut expected = first.clone();
        expected.extend_from_slice(b"tail");
        let transport = ScriptedTransport::new(vec![
            step_query("GET", Value::BulkString(first)),
            step_query("GET", Value::SimpleString("tail".to_owned())),
        ]);
        let bytes = download_generation(&transport, &keys(), 2, 2, expected.len() as u64, &ctx())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(bytes, expected);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn read_compatible_checkpoint_downloads_chunks_then_unpins() {
        let first = vec![1u8; CHUNK];
        let second = vec![2u8; 3];
        let full = [first.clone(), second.clone()].concat();
        let sha_hex = sha256_hex(&digest(&full));
        let transport = ScriptedTransport::new(vec![
            step_fcall(
                FN_PIN_CHECKPOINT,
                pin_ok(-1, -1, 2, full.len() as i64, &sha_hex),
            ),
            step_query("GET", Value::BulkString(first)),
            step_query("GET", Value::BulkString(second)),
            step_fcall(FN_UNPIN_CHECKPOINT, unpin_ok()),
        ]);
        let query = CompatibleCheckpointQuery {
            min_format: 1,
            max_format: 5,
            min_schema: 1,
            max_schema: 1,
            excluded: Vec::new(),
        };

        let result = read_compatible_checkpoint(&transport, &keys(), &query, &ctx())
            .await
            .expect("read succeeds");

        assert_eq!(result.event_log_prune_floor, 3);
        let descriptor = result.descriptor;
        assert_eq!(descriptor.checkpoint_bytes, full);
        assert_eq!(descriptor.checkpoint_sha256, digest(&full).to_vec());
        assert_eq!(descriptor.publication_state, "published");
        assert_eq!(descriptor.publication_generation, 2);
        assert_eq!(descriptor.checkpoint_version, 12);
        assert_eq!(descriptor.remote_head_version, 12);
        assert_eq!(descriptor.checkpoint_encoding, None);
        assert_eq!(descriptor.volume_id, 7);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn read_compatible_checkpoint_repins_after_missing_chunk() {
        let first = vec![1u8; CHUNK];
        let second = vec![2u8; 3];
        let full = [first.clone(), second.clone()].concat();
        let sha_hex = sha256_hex(&digest(&full));
        let transport = ScriptedTransport::new(vec![
            step_fcall(
                FN_PIN_CHECKPOINT,
                pin_ok(-1, -1, 2, full.len() as i64, &sha_hex),
            ),
            step_query("GET", Value::Nil),
            step_fcall(FN_UNPIN_CHECKPOINT, unpin_ok()),
            step_fcall(
                FN_PIN_CHECKPOINT,
                pin_ok(-1, -1, 2, full.len() as i64, &sha_hex),
            ),
            step_query("GET", Value::BulkString(first)),
            step_query("GET", Value::BulkString(second)),
            step_fcall(FN_UNPIN_CHECKPOINT, unpin_ok()),
        ]);
        let query = CompatibleCheckpointQuery {
            min_format: 1,
            max_format: 5,
            min_schema: 1,
            max_schema: 1,
            excluded: Vec::new(),
        };

        let result = read_compatible_checkpoint(&transport, &keys(), &query, &ctx())
            .await
            .expect("second attempt succeeds");

        assert_eq!(result.descriptor.checkpoint_bytes, full);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn prune_event_log_maps_noop_and_advanced_replies() {
        let request = EventLogPruneRequest {
            volume_id: 7,
            max_batches: 64,
            fence: MaintenanceFence {
                policy_epoch: 3,
                capabilities: BTreeSet::from(["payload_gc_v2".to_owned()]),
                deletion_format: 1,
                deletion_volume_format: 1,
            },
        };

        let noop = ScriptedTransport::new(vec![step_fcall(
            FN_PRUNE_EVENT_LOG,
            array(vec![bulk("ok"), int(0), int(3), int(5), int(40), int(0)]),
        )]);
        assert_eq!(
            prune_event_log(&noop, &keys(), &request, &ctx())
                .await
                .expect("noop prune"),
            None
        );
        assert_eq!(noop.remaining(), 0);

        let behind = ScriptedTransport::new(vec![step_fcall(
            FN_PRUNE_EVENT_LOG,
            array(vec![bulk("ok"), int(2), int(4), int(5), int(42), int(1)]),
        )]);
        let advanced = prune_event_log(&behind, &keys(), &request, &ctx())
            .await
            .expect("advanced prune")
            .expect("advanced response");
        assert_eq!(advanced.pruned_rows, 2);
        assert_eq!(advanced.total_pruned_rows, 42);
        assert_eq!(advanced.new_prune_floor, 4);
        assert_eq!(advanced.safe_target_floor, 5);
        assert!(advanced.more_remaining, "floor 4 is behind safe target 5");

        let caught_up = ScriptedTransport::new(vec![step_fcall(
            FN_PRUNE_EVENT_LOG,
            array(vec![bulk("ok"), int(2), int(5), int(5), int(42), int(1)]),
        )]);
        let done = prune_event_log(&caught_up, &keys(), &request, &ctx())
            .await
            .expect("caught-up prune")
            .expect("advanced response");
        assert!(!done.more_remaining, "floor equals safe target");
    }
}
