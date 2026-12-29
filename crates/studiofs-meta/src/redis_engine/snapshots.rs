//! Redis Snapshot v2 catalog, creation jobs, cut capture, and payload proofs.
//!
//! This module is the wire layer: it builds the `studiofs_meta_v1` snapshot
//! `FCALL`s, decodes their replies strictly, and runs them through the shared
//! transport. Snapshot capture uses the same validators in an EVAL script.
//! Each commit validates before it writes,
//! with `WAITAOF` confirmation through `execute_fcall`. The job lease is the
//! generic fenced lease (`fenced_lease_grant` / `fenced_lease_is_held`) applied
//! to a JSON job record, so no second lease algorithm exists.
//!
//! [`backend::RedisSnapshotBackend`](crate::redis_engine::snapshots::backend::RedisSnapshotBackend) adapts these operations to the port traits
//! and the detached `RemoteSnapshotBackend` handle. Cleanup and mount leases are
//! in `snapshot_leases`, and automatic policies are in `snapshot_policy`.

pub mod backend;
pub(super) mod roots;

#[cfg(test)]
mod root_tests;

#[cfg(test)]
mod tests;

use std::time::Duration;

use redis::{Cmd, Value};
use serde::{Deserialize, Serialize};

use crate::shared_metadata::error::SharedMetadataResult;
use crate::shared_metadata::types::RemoteCallContext;

use super::checkpoint::ttl_millis;
use super::keyspace::VolumeKeys;
use super::lua_library::{ArgList, exact, fcall, field_i64, malformed, refusal, split, text_of};
use super::settings::{execute_fcall, query, storage};
use super::transport::RedisCommandTransport;

/// Longest snapshot job or cleanup lease the Lua fenced-lease policy accepts.
pub const MAX_SNAPSHOT_LEASE: Duration = Duration::from_secs(24 * 60 * 60);
/// Payload proofs written per `sfs_put_snapshot_proofs` call (mirrors Lua).
pub const MAX_PROOFS_PER_CALL: usize = 256;
/// Catalog entries returned per `sfs_snap_catalog_page` call (mirrors Lua).
pub const MAX_CATALOG_PAGE: u32 = 256;

const FN_CAPTURE: &str = "sfs_snap_capture_cut";
const FN_CLAIM: &str = "sfs_snap_job_claim";
const FN_RENEW: &str = "sfs_snap_job_renew";
const FN_RELEASE: &str = "sfs_snap_job_release";
const FN_RETRY: &str = "sfs_snap_job_retry_wait";
const FN_FAIL: &str = "sfs_snap_job_fail";
const FN_PUBLISH: &str = "sfs_snap_job_publish_ready";
const FN_PROOFS: &str = "sfs_put_snapshot_proofs";
const FN_DELETE: &str = "sfs_snap_delete";
const FN_READ: &str = "sfs_snap_catalog_read";
const FN_PAGE: &str = "sfs_snap_catalog_page";

/// Domain refusals the snapshot scripts raise. Other `err` codes take the
/// shared refusal mapping, and unknown codes fail closed as integrity errors.
const DOMAIN_REFUSALS: [&str; 6] = [
    "SNAPSHOT_ID_TAKEN",
    "SNAPSHOT_NO_CHECKPOINT",
    "SNAPSHOT_NOT_FOUND",
    "SNAP_NOT_HELD",
    "SNAPSHOT_STATE",
    "SNAP_TOKEN_EXHAUSTED",
];

pub(crate) const OP_CAPTURE: &str = "create_snapshot_v2";
pub(crate) const OP_CLAIM: &str = "claim_snapshot_job";
pub(crate) const OP_RENEW: &str = "renew_snapshot_job";
pub(crate) const OP_RELEASE: &str = "release_snapshot_job";
pub(crate) const OP_RETRY: &str = "mark_snapshot_retry_wait";
pub(crate) const OP_FAIL: &str = "mark_snapshot_failed";
pub(crate) const OP_PUBLISH: &str = "publish_snapshot_ready";
pub(crate) const OP_PROOFS: &str = "put_snapshot_payload_proofs";
pub(crate) const OP_DELETE: &str = "delete_snapshot_v2";
pub(crate) const OP_READ: &str = "load_snapshot_catalog";
pub(crate) const OP_PAGE: &str = "list_snapshot_catalog";

/// A script result: a success payload, or a domain refusal code such as
/// `SNAP_NOT_HELD`. A refusal writes nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SnapOutcome<T> {
    /// The script succeeded or reported an idempotent duplicate.
    Done(T),
    /// The script refused with this stable code.
    Refused(String),
}

/// Reply of `sfs_snap_capture_cut`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CaptureOutcome {
    /// A new catalog row, creation job, and source pin were written.
    Created {
        /// Server `TIME` of the capture, in milliseconds.
        captured_ms: i64,
        /// Captured `meta.version`.
        cut_version: i64,
        /// Published baseline checkpoint version the source starts from.
        checkpoint_version: i64,
    },
    /// An identical retry found the same snapshot id already captured.
    Existing(CatalogRecord),
}

/// Reply of `sfs_snap_job_claim`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaimOutcome {
    /// The caller holds the job lease at `fencing_token` until `expires_ms`.
    Claimed {
        /// Claimed snapshot identity.
        snapshot_id: String,
        /// Fencing token of this grant.
        fencing_token: i64,
        /// Lease expiry on the server clock, in milliseconds.
        expires_ms: i64,
    },
    /// No job is currently claimable.
    Idle,
    /// The requested job is live, terminal, or no longer creating.
    Follow,
}

/// One catalog projection read from the snapshot hashes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogRows {
    /// Catalog record.
    pub catalog: CatalogRecord,
    /// Creation job record, if one exists.
    pub job: Option<JobRecord>,
    /// Published artifact descriptor, if one exists.
    pub artifact: Option<ArtifactRecord>,
}

/// Stored `snap:cat` document. Numbers are decimal strings, as Lua writes them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogRecord {
    /// `manual` or `automatic`.
    pub origin: String,
    /// Captured `meta.version`, decimal.
    pub cut: String,
    /// Capture time, milliseconds, decimal.
    pub captured_ms: String,
    /// Catalog lifecycle name.
    pub lifecycle: String,
    /// Retention in seconds, when finite.
    pub retention_secs: Option<String>,
    /// Ready time in milliseconds, when published.
    pub ready_ms: Option<String>,
    /// Expiry in milliseconds, when finite and published.
    pub expires_ms: Option<String>,
    /// Stable failure code, when failed or deleted by request.
    pub failure_code: Option<String>,
    /// Redacted failure message.
    pub failure_msg: Option<String>,
}

/// Stored `snap:jobs` document; the fenced lease is (`owner`, `token`, `expires_ms`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobRecord {
    /// Creation state name.
    pub state: String,
    /// Current holder, empty when unclaimed or released.
    pub owner: String,
    /// Fencing token, decimal; `0` when never leased.
    pub token: String,
    /// Lease expiry in milliseconds, decimal.
    pub expires_ms: String,
    /// Retry attempts, decimal.
    pub retry_count: String,
    /// Earliest next retry in milliseconds, when waiting.
    pub next_retry_ms: Option<String>,
    /// Stable failure code.
    pub failure_code: Option<String>,
    /// Redacted failure message.
    pub failure_msg: Option<String>,
}

/// Stored `snap:art` descriptor. The object key is never an attempt key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactRecord {
    /// Final immutable object key.
    pub object_key: String,
    /// Artifact envelope format version, decimal.
    pub format_version: String,
    /// Artifact schema version, decimal.
    pub schema_version: String,
    /// Lowercase hex SHA-256 of the artifact.
    pub sha256: String,
    /// Artifact byte length, decimal.
    pub byte_length: String,
    /// Captured cut, decimal; must equal the catalog cut.
    pub cut: String,
    /// Verification time in milliseconds, decimal.
    pub verified_ms: String,
}

/// Stored `snap:src` descriptor of the baseline generation a cut captured.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceRecord {
    /// Published checkpoint generation (`chk:blob:<gen>:<idx>` keys).
    #[serde(rename = "gen")]
    pub generation: String,
    /// Checkpoint version the baseline represents, decimal.
    pub chk_version: String,
    /// Chunk count, decimal.
    pub chunks: String,
    /// Checkpoint byte length, decimal.
    pub byte_len: String,
    /// Lowercase hex SHA-256 of the checkpoint bytes.
    pub sha256: String,
    /// Encoding `format:schema` of the baseline.
    pub enc: String,
    /// Captured cut, decimal.
    pub cut: String,
}

/// One payload proof row for `sfs_put_snapshot_proofs`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProofRow {
    /// Immutable payload object identity.
    pub object_id: u64,
    /// Byte offset within the object.
    pub offset: u64,
    /// Verified byte length, at least 1.
    pub length: u32,
    /// Lowercase hex SHA-256 of the verified range.
    pub sha256_hex: String,
}

// ---------------------------------------------------------------------------
// Commands
// ---------------------------------------------------------------------------

/// Builds `FCALL sfs_snap_capture_cut` (9 keys).
#[must_use]
pub fn capture_cmd(keys: [&str; 9], snapshot_id: &str, origin: &str, retention_secs: u64) -> Cmd {
    let mut args = ArgList::default();
    args.text(snapshot_id).text(origin).number(retention_secs);
    fcall(FN_CAPTURE, &keys, args)
}

/// Builds `FCALL sfs_snap_job_claim` (4 keys). An empty `want` claims the next job.
#[must_use]
pub fn claim_cmd(keys: [&str; 4], want: &str, owner: &str, ttl_ms: u64) -> Cmd {
    let mut args = ArgList::default();
    args.text(want).text(owner).number(ttl_ms);
    fcall(FN_CLAIM, &keys, args)
}

/// Builds `FCALL sfs_snap_job_renew` (3 keys).
#[must_use]
pub fn renew_cmd(keys: [&str; 3], snapshot_id: &str, owner: &str, token: i64, ttl_ms: u64) -> Cmd {
    let mut args = ArgList::default();
    args.text(snapshot_id)
        .text(owner)
        .number(token)
        .number(ttl_ms);
    fcall(FN_RENEW, &keys, args)
}

/// Builds `FCALL sfs_snap_job_release` (3 keys).
#[must_use]
pub fn release_cmd(keys: [&str; 3], snapshot_id: &str, owner: &str, token: i64) -> Cmd {
    let mut args = ArgList::default();
    args.text(snapshot_id).text(owner).number(token);
    fcall(FN_RELEASE, &keys, args)
}

/// Builds `FCALL sfs_snap_job_retry_wait` (3 keys).
#[must_use]
pub fn retry_wait_cmd(
    keys: [&str; 3],
    snapshot_id: &str,
    owner: &str,
    token: i64,
    retry_count: u32,
    next_retry_ms: u64,
    failure: (&str, &str),
) -> Cmd {
    let mut args = ArgList::default();
    args.text(snapshot_id)
        .text(owner)
        .number(token)
        .number(retry_count)
        .number(next_retry_ms)
        .text(failure.0)
        .text(failure.1);
    fcall(FN_RETRY, &keys, args)
}

/// Builds `FCALL sfs_snap_job_fail` (4 keys).
#[must_use]
pub fn fail_cmd(
    keys: [&str; 4],
    snapshot_id: &str,
    owner: &str,
    token: i64,
    failure: (&str, &str),
) -> Cmd {
    let mut args = ArgList::default();
    args.text(snapshot_id)
        .text(owner)
        .number(token)
        .text(failure.0)
        .text(failure.1);
    fcall(FN_FAIL, &keys, args)
}

/// Builds `FCALL sfs_snap_job_publish_ready` (8 keys).
#[must_use]
pub fn publish_ready_cmd(
    keys: [&str; 8],
    snapshot_id: &str,
    owner: &str,
    token: i64,
    artifact_json: &str,
) -> Cmd {
    let mut args = ArgList::default();
    args.text(snapshot_id)
        .text(owner)
        .number(token)
        .text(artifact_json);
    fcall(FN_PUBLISH, &keys, args)
}

/// Builds `FCALL sfs_put_snapshot_proofs` (4 keys: meta, catalog, jobs, proofs hash).
#[must_use]
pub fn put_proofs_cmd(
    keys: [&str; 4],
    snapshot_id: &str,
    owner: &str,
    token: i64,
    rows: &[ProofRow],
) -> Cmd {
    let mut args = ArgList::default();
    args.text(snapshot_id)
        .text(owner)
        .number(token)
        .number(rows.len());
    for row in rows {
        args.text(&row.object_id.to_string())
            .number(row.offset)
            .number(row.length)
            .text(&row.sha256_hex);
    }
    fcall(FN_PROOFS, &keys, args)
}

/// Builds `FCALL sfs_snap_delete` (6 keys) with the maintenance capabilities.
#[must_use]
pub fn delete_cmd(keys: [&str; 6], snapshot_id: &str, caps: &[String]) -> Cmd {
    let mut args = ArgList::default();
    args.text(snapshot_id);
    super::snapshot_leases::push_caps(&mut args, caps);
    fcall(FN_DELETE, &keys, args)
}

/// Builds the read-only `FCALL sfs_snap_catalog_read` (4 keys).
#[must_use]
pub fn read_catalog_cmd(keys: [&str; 4], snapshot_id: &str) -> Cmd {
    let mut args = ArgList::default();
    args.text(snapshot_id);
    fcall(FN_READ, &keys, args)
}

/// Builds the read-only `FCALL sfs_snap_catalog_page` (4 keys).
#[must_use]
pub fn catalog_page_cmd(keys: [&str; 4], cursor: &str, count: u32) -> Cmd {
    let mut args = ArgList::default();
    args.text(cursor).number(count);
    fcall(FN_PAGE, &keys, args)
}

// ---------------------------------------------------------------------------
// Reply decoding
// ---------------------------------------------------------------------------

enum Reply {
    Done(String, Vec<Value>),
    Refused(String),
}

fn split_reply(value: Value, operation: &'static str) -> SharedMetadataResult<Reply> {
    let (tag, fields) = split(value, operation)?;
    if tag != "err" {
        return Ok(Reply::Done(tag, fields));
    }
    let code = fields.first().and_then(text_of).unwrap_or_default();
    if DOMAIN_REFUSALS.contains(&code.as_str()) {
        return Ok(Reply::Refused(code));
    }
    Err(refusal(operation, &fields))
}

fn field_text(
    fields: &[Value],
    index: usize,
    operation: &'static str,
) -> SharedMetadataResult<String> {
    fields
        .get(index)
        .and_then(text_of)
        .ok_or_else(|| malformed(operation, "reply field is missing or not text"))
}

fn parse_record<T: serde::de::DeserializeOwned>(
    raw: &str,
    operation: &'static str,
) -> SharedMetadataResult<T> {
    serde_json::from_str(raw).map_err(|_| malformed(operation, "snapshot record is malformed"))
}

fn parse_int(text: &str, operation: &'static str) -> SharedMetadataResult<i64> {
    text.parse::<i64>()
        .map_err(|_| malformed(operation, "snapshot reply integer is malformed"))
}

/// Decodes `sfs_snap_capture_cut`: `ok captured cut checkpoint_version`, `dup cat`, or a refusal.
///
/// # Errors
///
/// Returns the mapped refusal for an unrecognized `err`, or
/// [`SharedMetadataError::Integrity`](crate::shared_metadata::error::SharedMetadataError::Integrity) for a malformed reply.
pub fn decode_capture_reply(value: Value) -> SharedMetadataResult<SnapOutcome<CaptureOutcome>> {
    Ok(match split_reply(value, OP_CAPTURE)? {
        Reply::Refused(code) => SnapOutcome::Refused(code),
        Reply::Done(tag, fields) => match tag.as_str() {
            "ok" => {
                exact(&fields, 3, OP_CAPTURE)?;
                SnapOutcome::Done(CaptureOutcome::Created {
                    captured_ms: parse_int(&field_text(&fields, 0, OP_CAPTURE)?, OP_CAPTURE)?,
                    cut_version: parse_int(&field_text(&fields, 1, OP_CAPTURE)?, OP_CAPTURE)?,
                    checkpoint_version: parse_int(
                        &field_text(&fields, 2, OP_CAPTURE)?,
                        OP_CAPTURE,
                    )?,
                })
            }
            "dup" => {
                exact(&fields, 1, OP_CAPTURE)?;
                let raw = field_text(&fields, 0, OP_CAPTURE)?;
                SnapOutcome::Done(CaptureOutcome::Existing(parse_record(&raw, OP_CAPTURE)?))
            }
            _ => return Err(malformed(OP_CAPTURE, "unknown reply tag")),
        },
    })
}

/// Decodes `sfs_snap_job_claim`: `ok id token expires`, `none`, or `follow`.
///
/// # Errors
///
/// Returns the mapped refusal or [`SharedMetadataError::Integrity`](crate::shared_metadata::error::SharedMetadataError::Integrity).
pub fn decode_claim_reply(value: Value) -> SharedMetadataResult<SnapOutcome<ClaimOutcome>> {
    Ok(match split_reply(value, OP_CLAIM)? {
        Reply::Refused(code) => SnapOutcome::Refused(code),
        Reply::Done(tag, fields) => match tag.as_str() {
            "ok" => {
                exact(&fields, 3, OP_CLAIM)?;
                SnapOutcome::Done(ClaimOutcome::Claimed {
                    snapshot_id: field_text(&fields, 0, OP_CLAIM)?,
                    fencing_token: parse_int(&field_text(&fields, 1, OP_CLAIM)?, OP_CLAIM)?,
                    expires_ms: parse_int(&field_text(&fields, 2, OP_CLAIM)?, OP_CLAIM)?,
                })
            }
            "none" => {
                exact(&fields, 0, OP_CLAIM)?;
                SnapOutcome::Done(ClaimOutcome::Idle)
            }
            "follow" => {
                exact(&fields, 0, OP_CLAIM)?;
                SnapOutcome::Done(ClaimOutcome::Follow)
            }
            _ => return Err(malformed(OP_CLAIM, "unknown reply tag")),
        },
    })
}

/// Decodes `sfs_snap_job_renew`: `ok expires`.
///
/// # Errors
///
/// Returns the mapped refusal or [`SharedMetadataError::Integrity`](crate::shared_metadata::error::SharedMetadataError::Integrity).
pub fn decode_renew_reply(value: Value) -> SharedMetadataResult<SnapOutcome<i64>> {
    decode_single_int(value, OP_RENEW)
}

fn decode_single_int(
    value: Value,
    operation: &'static str,
) -> SharedMetadataResult<SnapOutcome<i64>> {
    Ok(match split_reply(value, operation)? {
        Reply::Refused(code) => SnapOutcome::Refused(code),
        Reply::Done(tag, fields) if tag == "ok" => {
            exact(&fields, 1, operation)?;
            SnapOutcome::Done(parse_int(&field_text(&fields, 0, operation)?, operation)?)
        }
        Reply::Done(..) => return Err(malformed(operation, "unknown reply tag")),
    })
}

/// Decodes a script whose only success reply is `ok` (release, retry, fail,
/// publish, delete, and proofs, which return an extra count that callers ignore).
///
/// # Errors
///
/// Returns the mapped refusal or [`SharedMetadataError::Integrity`](crate::shared_metadata::error::SharedMetadataError::Integrity).
pub fn decode_ok_reply(
    value: Value,
    operation: &'static str,
) -> SharedMetadataResult<SnapOutcome<()>> {
    Ok(match split_reply(value, operation)? {
        Reply::Refused(code) => SnapOutcome::Refused(code),
        Reply::Done(tag, _) if tag == "ok" => SnapOutcome::Done(()),
        Reply::Done(..) => return Err(malformed(operation, "unknown reply tag")),
    })
}

fn rows_from_raw(
    catalog_raw: &str,
    job_raw: &str,
    artifact_raw: &str,
) -> SharedMetadataResult<CatalogRows> {
    Ok(CatalogRows {
        catalog: parse_record(catalog_raw, OP_READ)?,
        job: if job_raw.is_empty() {
            None
        } else {
            Some(parse_record(job_raw, OP_READ)?)
        },
        artifact: if artifact_raw.is_empty() {
            None
        } else {
            Some(parse_record(artifact_raw, OP_READ)?)
        },
    })
}

/// Decodes `sfs_snap_catalog_read`: `ok catalog job artifact`.
///
/// # Errors
///
/// Returns the mapped refusal or [`SharedMetadataError::Integrity`](crate::shared_metadata::error::SharedMetadataError::Integrity).
pub fn decode_read_reply(value: Value) -> SharedMetadataResult<SnapOutcome<CatalogRows>> {
    Ok(match split_reply(value, OP_READ)? {
        Reply::Refused(code) => SnapOutcome::Refused(code),
        Reply::Done(tag, fields) if tag == "ok" => {
            exact(&fields, 3, OP_READ)?;
            SnapOutcome::Done(rows_from_raw(
                &field_text(&fields, 0, OP_READ)?,
                &field_text(&fields, 1, OP_READ)?,
                &field_text(&fields, 2, OP_READ)?,
            )?)
        }
        Reply::Done(..) => return Err(malformed(OP_READ, "unknown reply tag")),
    })
}

/// Decodes one `sfs_snap_catalog_page` reply into the next cursor and its entries.
///
/// # Errors
///
/// Returns [`SharedMetadataError::Integrity`](crate::shared_metadata::error::SharedMetadataError::Integrity) for a malformed page.
pub fn decode_page_reply(
    value: Value,
) -> SharedMetadataResult<(String, Vec<(String, CatalogRows)>)> {
    let (tag, fields) = split(value, OP_PAGE)?;
    if tag != "ok" {
        return Err(malformed(OP_PAGE, "unknown reply tag"));
    }
    let next = field_text(&fields, 0, OP_PAGE)?;
    let entries = &fields.get(1..).unwrap_or(&[]);
    if entries.len() % 4 != 0 || entries.len() / 4 > MAX_CATALOG_PAGE as usize {
        return Err(malformed(OP_PAGE, "catalog page has an invalid shape"));
    }
    let mut out = Vec::with_capacity(entries.len() / 4);
    for group in entries.as_chunks::<4>().0 {
        let id = field_text(group, 0, OP_PAGE)?;
        let rows = rows_from_raw(
            &field_text(group, 1, OP_PAGE)?,
            &field_text(group, 2, OP_PAGE)?,
            &field_text(group, 3, OP_PAGE)?,
        )?;
        out.push((id, rows));
    }
    Ok((next, out))
}

/// Decodes the `sfs_snap_job_publish_ready` or `sfs_put_snapshot_proofs` reply
/// shape used where only the tag matters.
///
/// # Errors
///
/// Returns [`SharedMetadataError::Integrity`](crate::shared_metadata::error::SharedMetadataError::Integrity) when the tag is unknown.
pub fn decode_proofs_reply(value: Value) -> SharedMetadataResult<SnapOutcome<u64>> {
    Ok(match split_reply(value, OP_PROOFS)? {
        Reply::Refused(code) => SnapOutcome::Refused(code),
        Reply::Done(tag, fields) if tag == "ok" => {
            exact(&fields, 1, OP_PROOFS)?;
            let count = field_i64(&fields, 0, OP_PROOFS)?;
            SnapOutcome::Done(
                u64::try_from(count).map_err(|_| malformed(OP_PROOFS, "negative count"))?,
            )
        }
        Reply::Done(..) => return Err(malformed(OP_PROOFS, "unknown reply tag")),
    })
}

// ---------------------------------------------------------------------------
// Transport operations
// ---------------------------------------------------------------------------

/// Captures a cut and queues its creation job.
///
/// # Errors
///
/// Transport and integrity errors; domain refusals are returned as
/// [`SnapOutcome::Refused`].
pub async fn capture_snapshot(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    snapshot_id: &str,
    origin: &str,
    retention_secs: u64,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<SnapOutcome<CaptureOutcome>> {
    let mut cmd = roots::script(&keys.snapshot_capture_keys());
    cmd.arg(snapshot_id).arg(origin).arg(retention_secs);
    decode_capture_reply(roots::execute(transport, keys, snapshot_id, cmd, OP_CAPTURE, ctx).await?)
}

/// Claims the named job or the next claimable one under a fenced lease.
///
/// # Errors
///
/// Lease TTL errors, transport errors, and integrity errors.
pub async fn claim_job(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    want: &str,
    owner: &str,
    lease_for: Duration,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<SnapOutcome<ClaimOutcome>> {
    let ttl = ttl_millis(lease_for, MAX_SNAPSHOT_LEASE, OP_CLAIM)?;
    let cmd = claim_cmd(keys.snapshot_claim_keys(), want, owner, ttl);
    decode_claim_reply(execute_fcall(transport, &cmd, OP_CLAIM, ctx).await?)
}

/// Extends a held lease; returns the new expiry in milliseconds.
///
/// # Errors
///
/// Lease TTL errors, transport errors, and integrity errors.
pub async fn renew_job(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    snapshot_id: &str,
    owner: &str,
    token: i64,
    lease_for: Duration,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<SnapOutcome<i64>> {
    let ttl = ttl_millis(lease_for, MAX_SNAPSHOT_LEASE, OP_RENEW)?;
    let cmd = renew_cmd(keys.snapshot_lease_keys(), snapshot_id, owner, token, ttl);
    decode_renew_reply(execute_fcall(transport, &cmd, OP_RENEW, ctx).await?)
}

/// Releases a held lease so the job is claimable at once.
///
/// # Errors
///
/// Transport and integrity errors.
pub async fn release_job(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    snapshot_id: &str,
    owner: &str,
    token: i64,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<SnapOutcome<()>> {
    let cmd = release_cmd(keys.snapshot_lease_keys(), snapshot_id, owner, token);
    decode_ok_reply(
        execute_fcall(transport, &cmd, OP_RELEASE, ctx).await?,
        OP_RELEASE,
    )
}

/// Stores the retry deadline for a held job.
///
/// # Errors
///
/// Transport and integrity errors.
#[expect(
    clippy::too_many_arguments,
    reason = "the retry-wait command mirrors the Lua ARGV contract one-to-one"
)]
pub async fn retry_wait_job(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    snapshot_id: &str,
    owner: &str,
    token: i64,
    retry_count: u32,
    next_retry_ms: u64,
    failure: (&str, &str),
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<SnapOutcome<()>> {
    let cmd = retry_wait_cmd(
        keys.snapshot_lease_keys(),
        snapshot_id,
        owner,
        token,
        retry_count,
        next_retry_ms,
        failure,
    );
    decode_ok_reply(
        execute_fcall(transport, &cmd, OP_RETRY, ctx).await?,
        OP_RETRY,
    )
}

/// Marks a held job and its catalog entry failed.
///
/// # Errors
///
/// Transport and integrity errors.
pub async fn fail_job(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    snapshot_id: &str,
    owner: &str,
    token: i64,
    failure: (&str, &str),
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<SnapOutcome<()>> {
    let cmd = fail_cmd(
        keys.snapshot_fail_keys(),
        snapshot_id,
        owner,
        token,
        failure,
    );
    decode_ok_reply(execute_fcall(transport, &cmd, OP_FAIL, ctx).await?, OP_FAIL)
}

/// Publishes the artifact descriptor and marks the snapshot ready.
///
/// # Errors
///
/// Transport and integrity errors.
pub async fn publish_ready(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    snapshot_id: &str,
    owner: &str,
    token: i64,
    artifact: &ArtifactRecord,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<SnapOutcome<()>> {
    let json = serde_json::to_string(artifact)
        .map_err(|_| storage(OP_PUBLISH, "artifact descriptor cannot be encoded"))?;
    let cmd = publish_ready_cmd(
        keys.snapshot_publish_keys(),
        snapshot_id,
        owner,
        token,
        &json,
    );
    decode_ok_reply(
        execute_fcall(transport, &cmd, OP_PUBLISH, ctx).await?,
        OP_PUBLISH,
    )
}

/// Writes payload proofs under a held creation lease, in chunks of at most
/// [`MAX_PROOFS_PER_CALL`]. An empty slice is a no-op.
///
/// # Errors
///
/// Transport and integrity errors; the first refusal stops the write.
pub async fn put_proofs(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    snapshot_id: &str,
    owner: &str,
    token: i64,
    rows: &[ProofRow],
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<SnapOutcome<()>> {
    for chunk in rows.chunks(MAX_PROOFS_PER_CALL) {
        let proof_keys = keys.snapshot_put_proofs_keys(snapshot_id);
        let refs = [
            proof_keys[0].as_str(),
            proof_keys[1].as_str(),
            proof_keys[2].as_str(),
            proof_keys[3].as_str(),
        ];
        let cmd = put_proofs_cmd(refs, snapshot_id, owner, token, chunk);
        match decode_proofs_reply(execute_fcall(transport, &cmd, OP_PROOFS, ctx).await?)? {
            SnapOutcome::Done(_) => {}
            SnapOutcome::Refused(code) => return Ok(SnapOutcome::Refused(code)),
        }
    }
    Ok(SnapOutcome::Done(()))
}

/// Enters deleting and cancels creation under a fencing bump.
///
/// # Errors
///
/// Transport and integrity errors.
pub async fn delete_snapshot(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    snapshot_id: &str,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<SnapOutcome<()>> {
    let cmd = delete_cmd(
        keys.snapshot_delete_keys(),
        snapshot_id,
        &super::snapshot_leases::maintain_caps(),
    );
    decode_ok_reply(
        execute_fcall(transport, &cmd, OP_DELETE, ctx).await?,
        OP_DELETE,
    )
}

/// Reads one consistent catalog projection.
///
/// # Errors
///
/// Transport and integrity errors.
pub async fn read_catalog(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    snapshot_id: &str,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<SnapOutcome<CatalogRows>> {
    let cmd = read_catalog_cmd(keys.snapshot_read_keys(), snapshot_id);
    decode_read_reply(query(transport, &cmd, OP_READ, ctx).await?)
}

/// Reads one bounded page of the catalog.
///
/// # Errors
///
/// Transport and integrity errors.
pub async fn read_catalog_page(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    cursor: &str,
    count: u32,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<(String, Vec<(String, CatalogRows)>)> {
    let cmd = catalog_page_cmd(
        keys.snapshot_read_keys(),
        cursor,
        count.min(MAX_CATALOG_PAGE),
    );
    decode_page_reply(query(transport, &cmd, OP_PAGE, ctx).await?)
}

/// Reads the immutable source record of one snapshot.
///
/// # Errors
///
/// Transport errors and [`SharedMetadataError::Integrity`](crate::shared_metadata::error::SharedMetadataError::Integrity) for a malformed record.
pub async fn read_source_record(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    snapshot_id: &str,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<Option<SourceRecord>> {
    let mut cmd = redis::cmd("HGET");
    cmd.arg(keys.snap_src.as_str()).arg(snapshot_id);
    match query(transport, &cmd, OP_READ, ctx).await? {
        Value::Nil => Ok(None),
        value => {
            let raw =
                text_of(&value).ok_or_else(|| malformed(OP_READ, "source record is not text"))?;
            Ok(Some(parse_record(&raw, OP_READ)?))
        }
    }
}

/// Reads the server clock in milliseconds (`TIME`).
///
/// # Errors
///
/// Transport and integrity errors.
pub async fn server_time_ms(
    transport: &dyn RedisCommandTransport,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<i64> {
    let cmd = redis::cmd("TIME");
    let value = query(transport, &cmd, OP_CAPTURE, ctx).await?;
    let Value::Array(parts) = value else {
        return Err(malformed(OP_CAPTURE, "TIME reply is not an array"));
    };
    let secs = parts
        .first()
        .and_then(text_of)
        .and_then(|t| t.parse::<i64>().ok());
    let micros = parts
        .get(1)
        .and_then(text_of)
        .and_then(|t| t.parse::<i64>().ok());
    match (secs, micros) {
        (Some(secs), Some(micros)) => Ok(secs * 1000 + micros / 1000),
        _ => Err(malformed(OP_CAPTURE, "TIME reply is malformed")),
    }
}
