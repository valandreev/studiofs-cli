//! Atomic event-batch publication for the Redis engine.
//!
//! [`build_lua_publish_request`](crate::redis_engine::publish::build_lua_publish_request) projects a [`PublishEventBatchRequest`](crate::shared_metadata::types::PublishEventBatchRequest) onto the
//! `sfs_publish_event_batch` `FCALL`: per batch, the events, the trash-authority
//! operations, the ACL writes, and the object-reference replacements. One
//! [`publish_event_batch_once`](crate::redis_engine::publish::publish_event_batch_once) call checks referenced uploads, then issues one `FCALL` plus its durability proof.
//! Recovery after an unknown outcome lives in [`super::reconcile`](crate::redis_engine::reconcile).

#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use crate::events::MetaEvent;
use crate::redis_transport::{DurableWriteOutcome, RedisTransportError};
#[cfg(test)]
use crate::schema::{ChunkId, PayloadRefState, SliceRecord};
use crate::shared_metadata::error::{
    PublicationFenceReason, RedactedBackendMessage, SharedMetadataError, SharedMetadataResult,
};
use crate::shared_metadata::types::{
    EncodedEvent, EncodedEventBatch, PublicationFence, PublishEventBatchRequest,
    PublishEventBatchResponse, RemoteCallContext,
};
use crate::trash::{RETAINED_RECEIPT_XATTR, decode_retained_entry};

use sha2::{Digest, Sha256};

use super::diagnostics::{RedisDiagnosticsRecorder, RedisPublishMetrics};
use super::keyspace::VolumeKeys;
use super::lua_library::{
    LuaAclOp, LuaInodeObjectReplace, LuaPayloadWatermark, LuaPublishBatch, LuaPublishEvent,
    LuaPublishRequest, LuaReleaseClientAck, LuaRenewSession, LuaRetainedUpsert, LuaTrashOp,
    decode_publish_reply, decode_release_reply, decode_renew_session_reply, decode_touch_reply,
    decode_validate_reply, publish_event_batch_cmd, release_client_ack_cmd, renew_session_cmd,
    touch_aof_barrier_cmd, validate_publication_session_cmd,
};
use super::notifications::{metadata_hint_payload, publish_hint};
use super::transport::{RedisCommandTransport, map_transport_error};
use super::wire_bytes::{
    MAX_CLIENT_ID_BYTES, MAX_EVENTS_PER_PUBLISHED_BATCH, MAX_PUBLISH_BATCH_BYTES,
};

pub(super) const OP_PUBLISH: &str = "publish_event_batch";
const OP_VALIDATE: &str = "validate_publication_session";
const OP_RELEASE: &str = "release_client_ack";
const OP_BARRIER: &str = "ensure_aof_barrier";

/// Lease length requested when renewing the session during a barrier.
pub(super) const AOF_CONFIRM_TTL: Duration = Duration::from_secs(60);

/// Identity of one publication: the client slot and its acknowledgement sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RedisBatchIdentity {
    /// Client slot whose `client:ack` record proves idempotency. Must be positive.
    pub client_slot: u64,
    /// Sequence of this publication within `client_slot`. Must be positive.
    pub slot_seq: u64,
}

/// Result of one successful event-batch publication, fresh or reconciled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedisPublishOutcome {
    /// Shared-metadata response for the publication.
    pub response: PublishEventBatchResponse,
    /// First batch version of the publication (from the reply or the receipt).
    pub first_batch_version: i64,
    /// Number of batches in the publication.
    pub batch_count: usize,
    /// Exact RESP bytes written by this call; zero when it was a duplicate.
    pub wire_bytes: usize,
    /// `true` when the post-commit change hint failed; the commit still stands.
    pub notify_failed: bool,
    /// Local `WAITAOF` acknowledgement count that proves the write is on disk.
    pub waitaof_numlocal: i64,
    /// `true` when an unknown outcome was resolved by reconciliation.
    pub reconciled: bool,
    /// `true` when the server's `client:ack[slot]` is now at the published
    /// `slot_seq` (`false` when deduplicated solely via `receipts` with 0 writes).
    pub slot_seq_acked: bool,
}

pub(super) fn storage_error(operation: &'static str, detail: &str) -> SharedMetadataError {
    SharedMetadataError::Storage {
        operation,
        detail: RedactedBackendMessage::new(detail),
    }
}

pub(super) fn integrity_error(operation: &'static str, detail: &str) -> SharedMetadataError {
    SharedMetadataError::Integrity {
        operation,
        detail: RedactedBackendMessage::new(detail),
    }
}

pub(super) fn elapsed_us(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX)
}

fn too_large(estimated: usize, limit: usize) -> SharedMetadataError {
    SharedMetadataError::EventTooLarge {
        estimated: i64::try_from(estimated).unwrap_or(i64::MAX),
        limit: i64::try_from(limit).unwrap_or(i64::MAX),
    }
}

/// Total event count and raw payload bytes across every batch of `request`.
fn publication_totals(request: &PublishEventBatchRequest) -> (usize, usize) {
    request
        .batches
        .iter()
        .flat_map(|batch| batch.events.iter())
        .fold((0_usize, 0_usize), |(events, bytes), encoded| {
            (
                events.saturating_add(1),
                bytes.saturating_add(encoded.payload.len()),
            )
        })
}

pub(super) use crate::shared_metadata::replication::projection::fold_inode_objects;

/// Full object-reference replacement per inode, folded in event order within one batch.
///
/// Mirrors `pg_engine` `fold_published_events`: a later event for the same inode
/// overrides an earlier one, and removal events clear the object set.
fn fold_inode_replacements(events: &[EncodedEvent]) -> Vec<LuaInodeObjectReplace> {
    let mut after: BTreeMap<u64, BTreeSet<u64>> = BTreeMap::new();
    for encoded in events {
        fold_inode_objects(&mut after, &encoded.event);
    }
    after
        .into_iter()
        .map(|(inode, objects)| LuaInodeObjectReplace {
            inode,
            object_ids: objects.into_iter().collect(),
        })
        .collect()
}

/// Trash-authority operations: admissions and settles first, then removal guards.
///
/// The order matches `pg_engine/retained.rs`, so a batch that both admits and
/// removes the same receipt is judged the same way on either backend.
fn trash_ops(events: &[EncodedEvent]) -> SharedMetadataResult<Vec<LuaTrashOp>> {
    let mut admissions = Vec::new();
    let mut guards = Vec::new();
    for encoded in events {
        match &encoded.event {
            MetaEvent::SetXattr {
                ino, name, value, ..
            } if name.as_slice() == RETAINED_RECEIPT_XATTR => {
                let entry = decode_retained_entry(*ino, value).map_err(|_| {
                    integrity_error(OP_PUBLISH, "retained receipt is not a valid retained entry")
                })?;
                let upsert = LuaRetainedUpsert::from_entry(&entry).map_err(|_| {
                    integrity_error(OP_PUBLISH, "retained receipt cannot be encoded")
                })?;
                admissions.push(LuaTrashOp::Upsert(upsert));
            }
            MetaEvent::RemoveXattr { ino, name } if name.as_slice() == RETAINED_RECEIPT_XATTR => {
                guards.push(LuaTrashOp::RejectXattrRemoval { ino: *ino });
            }
            MetaEvent::RemoveAttr { ino }
            | MetaEvent::RenameEntry {
                displaced_remove_attr_ino: Some(ino),
                ..
            } => guards.push(LuaTrashOp::CheckInodeRemoval { ino: *ino }),
            _ => {}
        }
    }
    admissions.extend(guards);
    Ok(admissions)
}

/// ACL projection writes in event order, so a later rule supersedes an earlier one.
fn acl_ops(events: &[EncodedEvent], known: &mut BTreeMap<u64, BTreeSet<String>>) -> Vec<LuaAclOp> {
    use crate::shared_metadata::lifecycle::acl::{AclProjectionOp, collect_acl_projection_ops};
    let mut ops = Vec::new();
    for op in collect_acl_projection_ops(events.iter().map(|row| &row.event)) {
        match op {
            AclProjectionOp::Upsert {
                ino,
                principal,
                access_level,
            } => {
                let field = format!("{ino}:{principal}");
                known.entry(ino).or_default().insert(field.clone());
                ops.push(LuaAclOp::Set {
                    field,
                    access_level: access_level as u8,
                });
            }
            AclProjectionOp::Remove { ino, principal } => {
                let field = format!("{ino}:{principal}");
                if let Some(fields) = known.get_mut(&ino) {
                    fields.remove(&field);
                }
                ops.push(LuaAclOp::Delete { field });
            }
            AclProjectionOp::Clear { ino } => {
                if let Some(fields) = known.remove(&ino) {
                    ops.extend(fields.into_iter().map(|field| LuaAclOp::Delete { field }));
                }
            }
        }
    }
    ops
}

fn lua_batch(
    batch: &EncodedEventBatch,
    known: &mut BTreeMap<u64, BTreeSet<String>>,
) -> SharedMetadataResult<LuaPublishBatch> {
    Ok(LuaPublishBatch {
        events: batch
            .events
            .iter()
            .map(|encoded| LuaPublishEvent {
                event_type: u16::from(encoded.event.wire_tag()),
                payload: encoded.payload.clone(),
            })
            .collect(),
        trash_ops: trash_ops(&batch.events)?,
        acl_ops: acl_ops(&batch.events, known),
        inode_replacements: fold_inode_replacements(&batch.events),
    })
}

/// Computes the canonical 16-lowercase-hex SHA-256 fingerprint of a publication
/// request's durable content.
///
/// Bound to `(client_slot, slot_seq)` both locally in [`super::RedisEventLogAdapter`]
/// and server-side in `client:ack` so an unresolved slot sequence can never be
/// falsely acknowledged for a different batch payload.
#[must_use]
pub fn publication_request_fingerprint(request: &PublishEventBatchRequest) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"studiofs-publish-request-v1\0");
    hasher.update(request.volume_id.to_le_bytes());
    hasher.update((request.client_id.len() as u64).to_le_bytes());
    hasher.update(request.client_id.as_bytes());
    hasher.update(request.client_timestamp_ms.to_le_bytes());
    hasher.update((request.batches.len() as u64).to_le_bytes());
    for batch in &request.batches {
        hasher.update((batch.events.len() as u64).to_le_bytes());
        for encoded in &batch.events {
            hasher.update(u16::from(encoded.event.wire_tag()).to_le_bytes());
            hasher.update((encoded.payload.len() as u64).to_le_bytes());
            hasher.update(&encoded.payload);
        }
    }
    match &request.retained_publication_digest {
        Some(digest) => {
            hasher.update([1_u8]);
            hasher.update(digest);
        }
        None => hasher.update([0_u8]),
    }
    match &request.payload_watermark {
        Some(wm) => {
            hasher.update([1_u8]);
            hasher.update(wm.namespace.to_le_bytes());
            hasher.update(wm.acked_through.to_le_bytes());
        }
        None => hasher.update([0_u8]),
    }
    hasher
        .finalize()
        .iter()
        .take(8)
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Projects `request` onto the `sfs_publish_event_batch` request.
///
/// # Errors
///
/// - [`SharedMetadataError::Storage`] for no batches, an empty batch, or a
///   zero `client_slot` or `slot_seq`.
/// - [`SharedMetadataError::EventTooLarge`] for an oversized `client_id`, more
///   than [`MAX_PUBLISH_BATCH_BYTES`] payload bytes, or more than
///   [`MAX_EVENTS_PER_PUBLISHED_BATCH`] events across all batches.
/// - [`SharedMetadataError::Integrity`] for a retained receipt that does not decode.
pub fn build_lua_publish_request(
    request: &PublishEventBatchRequest,
    identity: RedisBatchIdentity,
) -> SharedMetadataResult<LuaPublishRequest> {
    if request.batches.is_empty() {
        return Err(storage_error(
            OP_PUBLISH,
            "publication needs at least one batch",
        ));
    }
    if identity.client_slot == 0 || identity.slot_seq == 0 {
        return Err(storage_error(
            OP_PUBLISH,
            "client slot and sequence must be positive",
        ));
    }
    if request.client_id.len() > MAX_CLIENT_ID_BYTES {
        return Err(too_large(request.client_id.len(), MAX_CLIENT_ID_BYTES));
    }
    if request.batches.iter().any(|batch| batch.events.is_empty()) {
        return Err(storage_error(OP_PUBLISH, "publish batch has no events"));
    }
    let (events, payload_bytes) = publication_totals(request);
    if payload_bytes > MAX_PUBLISH_BATCH_BYTES {
        return Err(too_large(payload_bytes, MAX_PUBLISH_BATCH_BYTES));
    }
    if events > MAX_EVENTS_PER_PUBLISHED_BATCH {
        return Err(too_large(events, MAX_EVENTS_PER_PUBLISHED_BATCH));
    }
    // The v1 ACL mirror has no inode index. Clear only fields written earlier
    // in this request, across batch boundaries. Older fields can remain stale
    // after removal or displacement. Authorization uses event-derived redb.
    // Scanning the volume here could exhaust every publication retry deadline.
    let mut known = BTreeMap::new();
    let batches = request
        .batches
        .iter()
        .map(|batch| lua_batch(batch, &mut known))
        .collect::<SharedMetadataResult<Vec<_>>>()?;
    let request_fingerprint = publication_request_fingerprint(request);
    Ok(LuaPublishRequest {
        fence: request.fence.clone(),
        client_slot: identity.client_slot,
        slot_seq: identity.slot_seq,
        request_fingerprint,
        client_id: request.client_id.clone(),
        client_timestamp_ms: request.client_timestamp_ms,
        retained_publication_digest: request.retained_publication_digest,
        payload_watermark: request
            .payload_watermark
            .map(|watermark| LuaPayloadWatermark {
                namespace: watermark.namespace,
                acked_through: watermark.acked_through,
            }),
        batches,
    })
}

// The released v1 library checks mounted deletion retries but misses legacy
// CLI retries. Neither v1 settlement path creates these rows (both retain
// delete_pending), so a clean read stays safe through FCALL and its retries.
// Lua still checks all live deletion transitions atomically.
pub(super) async fn prepare_publish(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    request: &PublishEventBatchRequest,
    identity: RedisBatchIdentity,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<(redis::Cmd, String)> {
    let mut lua = build_lua_publish_request(request, identity)?;
    if request.attachment_cut.is_none() {
        // An unresolved pre-activation request can be retried with a fresh
        // lease. It must never inherit the new writer level.
        lua.fence.write_requirement = lua.fence.write_requirement.min(1);
    }
    let mut ids: Vec<_> = lua
        .batches
        .iter()
        .flat_map(|batch| &batch.inode_replacements)
        .flat_map(|replacement| replacement.object_ids.iter().copied())
        .collect();
    ids.sort_unstable();
    ids.dedup();
    'uploads: for chunk in ids.chunks(1000) {
        ctx.check(OP_PUBLISH)?;
        let mut cmd = redis::cmd("HMGET");
        cmd.arg(&keys.gc_uploads).arg(chunk);
        let reply = transport
            .query_value(&cmd, ctx)
            .await
            .map_err(|error| map_transport_error(OP_PUBLISH, error, ctx))?;
        let redis::Value::Array(rows) = reply else {
            return Err(integrity_error(OP_PUBLISH, "invalid upload ledger reply"));
        };
        if rows.len() != chunk.len() {
            return Err(integrity_error(
                OP_PUBLISH,
                "incomplete upload ledger reply",
            ));
        }
        for row in rows {
            let bytes = match row {
                redis::Value::Nil => continue,
                redis::Value::BulkString(bytes) => bytes,
                _ => return Err(integrity_error(OP_PUBLISH, "invalid upload ledger field")),
            };
            let doc: serde_json::Value = serde_json::from_slice(&bytes)
                .map_err(|_| integrity_error(OP_PUBLISH, "malformed upload ledger record"))?;
            if doc["state"] == "retry_wait"
                && doc["last_error"] == "cli janitor remote deletion retry required"
            {
                if !super::reconcile::publication_already_recorded(
                    transport,
                    keys,
                    identity,
                    lua.retained_publication_digest,
                    ctx,
                )
                .await?
                {
                    return Err(SharedMetadataError::PublicationFenced(
                        PublicationFenceReason::PayloadObjectFenced,
                    ));
                }
                // Only a duplicate or a refusal is possible. Let Lua validate
                // the session and fingerprint and return the original range.
                break 'uploads;
            }
        }
    }
    Ok((
        match (
            crate::tier::publication_head(request),
            request.attachment_cut,
        ) {
            (None, None) => publish_event_batch_cmd(keys.publish_event_batch_keys(), &lua),
            (Some(head), None) => {
                super::lua_library::publish_tier_cmd(keys.publish_event_batch_keys(), &lua, head)
            }
            (tier, Some(cut)) => super::lua_library::publish_attachment_cmd(keys, &lua, tier, cut),
        },
        lua.request_fingerprint,
    ))
}

async fn fcall_waitaof(
    transport: &dyn RedisCommandTransport,
    cmd: &redis::Cmd,
    operation: &'static str,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<(redis::Value, DurableWriteOutcome)> {
    transport
        .execute_fcall_waitaof(cmd, ctx)
        .await
        .map_err(|error| map_transport_error(operation, error, ctx))
}

/// Proves that the writes already sent on this connection are durable on disk.
///
/// With a `session_hint`, renews the session with `require_live` so the proof
/// also checks the fence. If the session fence was lost, falls back to the
/// touch barrier. Any other refusal or transport error is returned unchanged.
///
/// # Errors
///
/// Returns the mapped refusal or transport error from the renew or touch call.
pub async fn ensure_aof_barrier(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    session_hint: Option<&PublicationFence>,
    renew_ttl: Duration,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<DurableWriteOutcome> {
    if let Some(fence) = session_hint {
        let renew = renew_session_cmd(
            keys.renew_session_keys(),
            &LuaRenewSession {
                session_id: fence.session_id.to_string(),
                owner: fence.session_owner.clone(),
                fencing_token: fence.session_fencing_token,
                ttl_ms: u64::try_from(renew_ttl.as_millis()).unwrap_or(u64::MAX),
                require_live: true,
                expected_policy_epoch: fence.policy_epoch,
            },
        );
        let (value, outcome) = fcall_waitaof(transport, &renew, OP_BARRIER, ctx).await?;
        match decode_renew_session_reply(value) {
            Ok(_) => return Ok(outcome),
            Err(SharedMetadataError::PublicationFenced(
                PublicationFenceReason::SessionFenceLost
                | PublicationFenceReason::PolicyEpochStale { .. },
            )) => {}
            Err(error) => return Err(error),
        }
    }
    let touch = touch_aof_barrier_cmd(keys.touch_aof_barrier_keys());
    let (value, outcome) = fcall_waitaof(transport, &touch, OP_BARRIER, ctx).await?;
    decode_touch_reply(value)?;
    Ok(outcome)
}

/// Publishes an already-projected `cmd` without repeating local validation or
/// `ctx.check` before the `FCALL`. Sets `maybe_dispatched` unless the transport
/// proves the `FCALL` never left the client. Callers must run local preflight checks
/// before calling this helper (used by `RedisEventLogAdapter` so a deadline
/// expiring during projection cannot leave `pending_unknown` wedged before any
/// RPC is issued).
pub(super) async fn publish_prepared_event_batch_once(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    request: &PublishEventBatchRequest,
    cmd: &redis::Cmd,
    diagnostics: &RedisDiagnosticsRecorder,
    maybe_dispatched: &AtomicBool,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<RedisPublishOutcome> {
    let started = Instant::now();
    let result = transport.execute_fcall_waitaof(cmd, ctx).await;
    // Only a transport-proven pre-dispatch failure leaves the flag untouched.
    if !matches!(result, Err(RedisTransportError::NotDispatched(_))) {
        maybe_dispatched.store(true, Ordering::Relaxed);
    }
    let (value, write) = result.map_err(|error| map_transport_error(OP_PUBLISH, error, ctx))?;
    let reply = decode_publish_reply(value)?;
    let durable = if reply.deduplicated {
        ensure_aof_barrier(transport, keys, Some(&request.fence), AOF_CONFIRM_TTL, ctx).await?
    } else {
        write
    };
    // Durable now (WAITAOF or the dedup barrier), so peers may be woken.
    let notify_failed = !publish_hint(
        transport,
        &keys.ch_meta,
        metadata_hint_payload(reply.last_batch_version),
        ctx,
    )
    .await;

    let batch_count = usize::try_from(reply.batch_count).unwrap_or(usize::MAX);
    let wire_bytes = usize::try_from(reply.total_wire_bytes).unwrap_or(0);
    let (events, payload_bytes) = publication_totals(request);
    let (written_batches, written_events, written_payload, written_wire) = if reply.deduplicated {
        (0, 0, 0, 0)
    } else {
        (batch_count, events, payload_bytes, wire_bytes)
    };
    diagnostics.record_publish(RedisPublishMetrics {
        batch_count: written_batches,
        event_count: written_events,
        payload_bytes: written_payload,
        wire_bytes: written_wire,
        duration_us: elapsed_us(started),
        deduplicated: reply.deduplicated,
        notify_failed,
        reconciled: false,
        waitaof_numlocal: durable.numlocal,
        first_batch_version: reply.first_batch_version,
        last_batch_version: reply.last_batch_version,
    });
    Ok(RedisPublishOutcome {
        response: PublishEventBatchResponse {
            last_batch_version: reply.last_batch_version,
            head_version: reply.head_version,
            checkpoint_version: reply.checkpoint_version,
            total_event_payload_bytes: reply.total_event_payload_bytes,
            checkpoint_total_event_bytes: reply.checkpoint_total_event_bytes,
            // The script reports `None` when it cannot know the checkpoint age; the
            // response type has no such case, so report zero.
            checkpoint_age_ms: reply.checkpoint_age_ms.unwrap_or(0),
            deduplicated: reply.deduplicated,
        },
        first_batch_version: reply.first_batch_version,
        batch_count,
        wire_bytes: written_wire,
        notify_failed,
        waitaof_numlocal: durable.numlocal,
        reconciled: false,
        slot_seq_acked: reply.slot_seq_acked,
    })
}

/// Publishes `request` once, with no reconciliation of an unknown outcome.
///
/// A duplicate reply is confirmed with an AOF barrier before returning, so the
/// earlier write is known to be on disk. Metrics count only the work this call
/// did: a duplicate records zero batches, events, payload bytes, and wire bytes.
///
/// # Errors
///
/// Returns validation errors from [`build_lua_publish_request`], the mapped
/// transport error, or the typed refusal from the publication script.
pub async fn publish_event_batch_once(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    request: &PublishEventBatchRequest,
    identity: RedisBatchIdentity,
    diagnostics: &RedisDiagnosticsRecorder,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<RedisPublishOutcome> {
    ctx.check(OP_PUBLISH)?;
    let (cmd, _) = prepare_publish(transport, keys, request, identity, ctx).await?;
    publish_prepared_event_batch_once(
        transport,
        keys,
        request,
        &cmd,
        diagnostics,
        &AtomicBool::new(false),
        ctx,
    )
    .await
}

/// Read-only check that the publication session still holds its fence.
///
/// # Errors
///
/// Returns the mapped transport error or the typed session refusal.
pub async fn validate_publication_session(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    fence: &PublicationFence,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<()> {
    ctx.check(OP_VALIDATE)?;
    let cmd = validate_publication_session_cmd(keys.validate_session_keys(), fence);
    let value = transport
        .query_value(&cmd, ctx)
        .await
        .map_err(|error| map_transport_error(OP_VALIDATE, error, ctx))?;
    decode_validate_reply(value)
}

/// Releases a client slot's acknowledgement at its final sequence, durably.
///
/// # Errors
///
/// Returns the mapped transport error or the typed refusal, such as a CAS
/// conflict when `final_slot_seq` differs from the stored sequence.
pub async fn release_client_ack(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    fence: &PublicationFence,
    client_slot: u64,
    final_slot_seq: u64,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<()> {
    ctx.check(OP_RELEASE)?;
    let cmd = release_client_ack_cmd(
        keys.release_client_ack_keys(),
        &LuaReleaseClientAck {
            fence: fence.clone(),
            client_slot,
            final_slot_seq,
        },
    );
    let (value, _) = fcall_waitaof(transport, &cmd, OP_RELEASE, ctx).await?;
    decode_release_reply(value)
}

#[cfg(test)]
pub(crate) mod test_support {
    //! Scripted [`RedisCommandTransport`] shared by the publish and reconcile tests.

    use std::collections::VecDeque;
    use std::future::ready;
    use std::sync::Mutex;

    use redis::Arg;

    use crate::redis_transport::{
        DurableWriteOutcome, RedisAdmission, RedisTransportError, RedisTransportResult,
    };
    use crate::shared_metadata::error::RedactedBackendMessage;
    use crate::shared_metadata::types::RemoteCallContext;

    use super::super::transport::RedisCommandTransport;
    use super::super::transport::RedisTransportFuture;

    /// One scripted step; each transport call consumes exactly one step.
    #[derive(Debug)]
    pub(crate) enum Step {
        /// The next call must be `reprove_admission`.
        Reprove(RedisAdmission),
        /// The next call must be `query_value` whose first argument is `command`.
        Query {
            command: &'static str,
            reply: RedisTransportResult<redis::Value>,
        },
        /// The next call must be `execute_fcall_waitaof` targeting `function`.
        Fcall {
            function: &'static str,
            reply: RedisTransportResult<(redis::Value, DurableWriteOutcome)>,
        },
        /// The next call must be the post-WAITAOF change hint `PUBLISH channel payload`.
        Publish {
            channel: &'static str,
            payload: &'static str,
            reply: RedisTransportResult<redis::Value>,
        },
    }

    /// Replays `steps` in order and panics on any unexpected or missing call.
    pub(crate) struct ScriptedTransport {
        steps: Mutex<VecDeque<Step>>,
    }

    impl ScriptedTransport {
        pub(crate) fn new(steps: Vec<Step>) -> Self {
            Self {
                steps: Mutex::new(steps.into()),
            }
        }

        /// Number of scripted steps not yet consumed.
        pub(crate) fn remaining(&self) -> usize {
            self.steps.lock().expect("steps lock").len()
        }

        fn pop(&self) -> Step {
            self.steps
                .lock()
                .expect("steps lock")
                .pop_front()
                .expect("unexpected Redis command")
        }
    }

    /// Argument list of a command as text, for asserting the targeted command.
    pub(crate) fn command_args(cmd: &redis::Cmd) -> Vec<String> {
        cmd.args_iter()
            .map(|arg| match arg {
                Arg::Simple(bytes) => String::from_utf8_lossy(bytes).into_owned(),
                _ => String::new(),
            })
            .collect()
    }

    impl RedisCommandTransport for ScriptedTransport {
        fn admission(&self) -> RedisAdmission {
            RedisAdmission::ReadWrite
        }

        fn query_value<'a>(
            &'a self,
            cmd: &'a redis::Cmd,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, redis::Value> {
            let reply = match self.pop() {
                Step::Query { command, reply } => {
                    assert_eq!(command_args(cmd)[0], command, "unexpected query");
                    reply
                }
                Step::Publish {
                    channel,
                    payload,
                    reply,
                } => {
                    assert_eq!(
                        command_args(cmd),
                        ["PUBLISH", channel, payload],
                        "unexpected PUBLISH"
                    );
                    reply
                }
                other => panic!("expected a query, got {other:?}"),
            };
            Box::pin(ready(reply))
        }

        fn execute_fcall_waitaof<'a>(
            &'a self,
            cmd: &'a redis::Cmd,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, (redis::Value, DurableWriteOutcome)> {
            let reply = match self.pop() {
                Step::Fcall { function, reply } => {
                    assert_eq!(command_args(cmd)[1], function, "unexpected FCALL target");
                    reply
                }
                other => panic!("expected an FCALL, got {other:?}"),
            };
            Box::pin(ready(reply))
        }

        fn execute_durable_write<'a>(
            &'a self,
            _cmd: &'a redis::Cmd,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, (redis::Value, DurableWriteOutcome)> {
            unreachable!("publication never issues a durable admin write")
        }

        fn execute_waitaof<'a>(
            &'a self,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, DurableWriteOutcome> {
            unreachable!("publication never issues a bare WAITAOF")
        }

        fn reprove_admission<'a>(
            &'a self,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, RedisAdmission> {
            let reply = match self.pop() {
                Step::Reprove(admission) => admission,
                other => panic!("expected admission re-proof, got {other:?}"),
            };
            Box::pin(ready(Ok(reply)))
        }
    }

    /// Bulk string reply.
    pub(crate) fn bulk(text: &str) -> redis::Value {
        redis::Value::BulkString(text.as_bytes().to_vec())
    }

    /// Array reply of bulk strings.
    pub(crate) fn array(items: Vec<redis::Value>) -> redis::Value {
        redis::Value::Array(items)
    }

    /// Refusal reply `{"err", code, fields...}`.
    pub(crate) fn refusal(code: &str, fields: &[&str]) -> redis::Value {
        let mut items = vec![bulk("err"), bulk(code)];
        items.extend(fields.iter().map(|field| bulk(field)));
        array(items)
    }

    /// Successful unit reply `{"ok"}`.
    pub(crate) fn unit_ok() -> redis::Value {
        array(vec![bulk("ok")])
    }

    /// Hint publish that reaches one subscriber.
    pub(crate) fn hint_published(channel: &'static str, payload: &'static str) -> Step {
        Step::Publish {
            channel,
            payload,
            reply: Ok(redis::Value::Int(1)),
        }
    }

    /// Metadata hint channel of the test volume (`keys()`).
    pub(crate) const TEST_CH_META: &str = "sfs:v1:{v:7}:ch:meta";
    /// File-lock hint channel of the test volume (`keys()`).
    pub(crate) const TEST_CH_LOCK: &str = "sfs:v1:{v:7}:ch:lock";

    /// Durable outcome with the given local acknowledgement count.
    pub(crate) fn durable(numlocal: i64) -> DurableWriteOutcome {
        DurableWriteOutcome {
            numlocal,
            numreplicas: 0,
        }
    }

    /// Successful publication reply for batches `first..=last` with head `last`.
    pub(crate) fn publish_ok(first: i64, last: i64, count: i64, wire: i64) -> redis::Value {
        array(vec![
            bulk("ok"),
            redis::Value::Int(first),
            redis::Value::Int(last),
            redis::Value::Int(count),
            redis::Value::Int(last),
            redis::Value::Int(0),
            redis::Value::Int(40),
            redis::Value::Int(40),
            redis::Value::Int(5),
            redis::Value::Int(0),
            redis::Value::Int(wire),
        ])
    }

    /// Idempotent duplicate reply for the publication `first..=last`.
    pub(crate) fn publish_dup(first: i64, last: i64, count: i64) -> redis::Value {
        array(vec![
            bulk("dup"),
            redis::Value::Int(first),
            redis::Value::Int(last),
            redis::Value::Int(count),
            redis::Value::Int(last),
            redis::Value::Int(0),
            redis::Value::Int(40),
            redis::Value::Int(40),
            redis::Value::Int(5),
            redis::Value::Int(1),
        ])
    }

    /// Unavailable transport error, the unknown-outcome signal.
    pub(crate) fn unavailable() -> RedisTransportError {
        RedisTransportError::Unavailable {
            endpoint: "redis://test".to_owned(),
            detail: RedactedBackendMessage::new("connection reset"),
        }
    }

    /// Head-state `meta` hash with the given head and prune floor.
    pub(crate) fn meta_hash(version: i64, floor: i64) -> redis::Value {
        let version = version.to_string();
        let floor = floor.to_string();
        let pairs = [
            ("metadata_format_version", "7"),
            ("publication_epoch", "0"),
            ("write_requirement", "1"),
            ("version", version.as_str()),
            ("checkpoint_version", "0"),
            ("checkpoint_publication_state", "pending"),
            ("event_log_prune_floor", floor.as_str()),
            ("total_event_payload_bytes", "0"),
            ("checkpoint_total_event_bytes", "0"),
        ];
        array(
            pairs
                .iter()
                .flat_map(|(name, value)| [bulk(name), bulk(value)])
                .collect(),
        )
    }

    /// Empty hash reply (absent `proto`, meaning no policy adopted).
    pub(crate) fn empty_hash() -> redis::Value {
        array(Vec::new())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio_util::sync::CancellationToken;
    use uuid::Uuid;

    use super::test_support::{
        ScriptedTransport, Step, TEST_CH_META, array, bulk, durable, hint_published, publish_dup,
        publish_ok, refusal, unavailable, unit_ok,
    };
    use super::*;
    use crate::redis_engine::keyspace::RedisKeyPrefix;
    use crate::redis_engine::lua_library::{
        FN_PUBLISH_EVENT_BATCH, FN_RELEASE_CLIENT_ACK, FN_RENEW_SESSION, FN_TOUCH_AOF_BARRIER,
    };
    use crate::schema::{PayloadRef, SliceId, SliceOrder, SliceRange};
    use crate::shared_metadata::types::PayloadUploadWatermark;
    use crate::trash::{RetainedEntry, RetainedEntryState};
    use crate::types::AccessLevel;

    const SLOT: u64 = 2;
    const SEQ: u64 = 9;

    fn keys() -> VolumeKeys {
        VolumeKeys::new(&RedisKeyPrefix::default_v1(), 7).expect("valid volume id")
    }

    fn identity() -> RedisBatchIdentity {
        RedisBatchIdentity {
            client_slot: SLOT,
            slot_seq: SEQ,
        }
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

    fn ctx() -> RemoteCallContext {
        RemoteCallContext::with_timeout(Duration::from_secs(30), CancellationToken::new())
    }

    fn encoded(event: MetaEvent) -> EncodedEvent {
        EncodedEvent {
            event,
            payload: b"p".to_vec(),
        }
    }

    fn batch(events: Vec<MetaEvent>) -> EncodedEventBatch {
        let events: Vec<EncodedEvent> = events.into_iter().map(encoded).collect();
        let payload_bytes = events.iter().map(|event| event.payload.len() as i64).sum();
        EncodedEventBatch {
            events,
            payload_bytes,
        }
    }

    fn request(batches: Vec<EncodedEventBatch>) -> PublishEventBatchRequest {
        PublishEventBatchRequest {
            volume_id: 7,
            client_id: "client-slot:2".to_owned(),
            client_timestamp_ms: 1_000,
            fence: fence(),
            batches,
            retained_publication_digest: None,
            attachment_cut: None,
            payload_watermark: None,
        }
    }

    fn one_event_request() -> PublishEventBatchRequest {
        request(vec![batch(vec![MetaEvent::RemoveAttr { ino: 60 }])])
    }

    fn retained_entry(receipt: u64) -> RetainedEntry {
        RetainedEntry {
            version: 1,
            revision: 0,
            receipt,
            inode: 100,
            original_parent: 1,
            original_name: b"a".to_vec(),
            deleted_at_unix_secs: 9,
            state: RetainedEntryState::Retained,
        }
    }

    fn retained_xattr(receipt: u64, value: Vec<u8>) -> MetaEvent {
        MetaEvent::SetXattr {
            ino: receipt,
            name: RETAINED_RECEIPT_XATTR.to_vec(),
            value,
            flags: 1,
        }
    }

    fn chunk(slices: Vec<SliceRecord>) -> Vec<(ChunkId, Vec<SliceRecord>)> {
        vec![(ChunkId(1), slices)]
    }

    fn slice(object_id: u64, state: PayloadRefState) -> SliceRecord {
        SliceRecord {
            slice_id: SliceId(object_id),
            order: SliceOrder(1),
            range: SliceRange { start: 0, end: 4 },
            payload: Some(PayloadRef::new_full(object_id, 4)),
            payload_state: state,
        }
    }

    fn expect_storage(result: SharedMetadataResult<LuaPublishRequest>) {
        assert!(matches!(result, Err(SharedMetadataError::Storage { .. })));
    }

    #[test]
    fn rustcrypto_publication_request_fingerprint() {
        assert_eq!(
            publication_request_fingerprint(&one_event_request()),
            "267c9dca1bbf2e8b"
        );
    }

    #[test]
    fn rejects_empty_request_and_empty_batch() {
        expect_storage(build_lua_publish_request(&request(Vec::new()), identity()));
        let empty_batch = EncodedEventBatch {
            events: Vec::new(),
            payload_bytes: 0,
        };
        expect_storage(build_lua_publish_request(
            &request(vec![one_event_request().batches.remove(0), empty_batch]),
            identity(),
        ));
    }

    #[test]
    fn rejects_zero_identity_components() {
        let req = one_event_request();
        expect_storage(build_lua_publish_request(
            &req,
            RedisBatchIdentity {
                client_slot: 0,
                slot_seq: SEQ,
            },
        ));
        expect_storage(build_lua_publish_request(
            &req,
            RedisBatchIdentity {
                client_slot: SLOT,
                slot_seq: 0,
            },
        ));
    }

    #[test]
    fn rejects_oversized_client_id() {
        let mut req = one_event_request();
        req.client_id = "c".repeat(MAX_CLIENT_ID_BYTES + 1);
        assert_eq!(
            build_lua_publish_request(&req, identity()),
            Err(SharedMetadataError::EventTooLarge {
                estimated: 129,
                limit: 128,
            })
        );
    }

    #[test]
    fn rejects_payload_bytes_over_budget_across_batches() {
        let mut req = one_event_request();
        req.batches[0].events[0].payload = vec![0; MAX_PUBLISH_BATCH_BYTES];
        req.batches
            .push(batch(vec![MetaEvent::RemoveAttr { ino: 61 }]));
        assert_eq!(
            build_lua_publish_request(&req, identity()),
            Err(SharedMetadataError::EventTooLarge {
                estimated: i64::try_from(MAX_PUBLISH_BATCH_BYTES + 1).unwrap(),
                limit: i64::try_from(MAX_PUBLISH_BATCH_BYTES).unwrap(),
            })
        );
    }

    #[test]
    fn rejects_event_count_over_budget_across_batches() {
        let events: Vec<MetaEvent> = (0..MAX_EVENTS_PER_PUBLISHED_BATCH as u64 + 1)
            .map(|ino| MetaEvent::RemoveAttr { ino })
            .collect();
        let req = request(vec![batch(events)]);
        assert_eq!(
            build_lua_publish_request(&req, identity()),
            Err(SharedMetadataError::EventTooLarge {
                estimated: 4097,
                limit: 4096,
            })
        );
    }

    #[test]
    fn projects_identity_fence_and_watermark() {
        let mut req = one_event_request();
        req.payload_watermark = Some(PayloadUploadWatermark {
            namespace: 3,
            acked_through: 44,
        });
        req.retained_publication_digest = Some([9; 32]);
        let lua = build_lua_publish_request(&req, identity()).unwrap();
        assert_eq!(lua.client_slot, SLOT);
        assert_eq!(lua.slot_seq, SEQ);
        assert_eq!(lua.client_id, "client-slot:2");
        assert_eq!(lua.fence, fence());
        assert_eq!(lua.retained_publication_digest, Some([9; 32]));
        assert_eq!(
            lua.payload_watermark,
            Some(LuaPayloadWatermark {
                namespace: 3,
                acked_through: 44,
            })
        );
        assert_eq!(lua.batches.len(), 1);
        assert_eq!(lua.batches[0].events[0].payload, b"p".to_vec());
    }

    #[test]
    fn trash_admissions_precede_removal_guards_and_ignore_other_xattrs() {
        let entry = retained_entry(50);
        let value = serde_json::to_vec(&entry).unwrap();
        let other_xattr = MetaEvent::SetXattr {
            ino: 70,
            name: b"user.note".to_vec(),
            value: b"x".to_vec(),
            flags: 1,
        };
        let req = request(vec![batch(vec![
            MetaEvent::RemoveAttr { ino: 60 },
            other_xattr,
            retained_xattr(50, value),
            MetaEvent::RemoveXattr {
                ino: 50,
                name: RETAINED_RECEIPT_XATTR.to_vec(),
            },
        ])]);
        let lua = build_lua_publish_request(&req, identity()).unwrap();
        assert_eq!(
            lua.batches[0].trash_ops,
            vec![
                LuaTrashOp::Upsert(LuaRetainedUpsert::from_entry(&entry).unwrap()),
                LuaTrashOp::CheckInodeRemoval { ino: 60 },
                LuaTrashOp::RejectXattrRemoval { ino: 50 },
            ]
        );
    }

    #[test]
    fn undecodable_retained_receipt_is_integrity_error() {
        let req = request(vec![batch(vec![retained_xattr(50, b"not json".to_vec())])]);
        assert!(matches!(
            build_lua_publish_request(&req, identity()),
            Err(SharedMetadataError::Integrity { .. })
        ));
    }

    #[test]
    fn retained_receipt_for_other_inode_is_integrity_error() {
        // decode_retained_entry checks the entry's receipt against the xattr inode.
        let value = serde_json::to_vec(&retained_entry(51)).unwrap();
        let req = request(vec![batch(vec![retained_xattr(50, value)])]);
        assert!(matches!(
            build_lua_publish_request(&req, identity()),
            Err(SharedMetadataError::Integrity { .. })
        ));
    }

    #[tokio::test]
    async fn acl_removal_without_rules_publishes_displacing_rename_without_reads() {
        let req = request(vec![batch(vec![MetaEvent::RenameEntry {
            parent: 1,
            name: b"from".to_vec(),
            new_parent: 1,
            new_name: b"to".to_vec(),
            entry: crate::types::DirEntryValue {
                ino: 59,
                kind: crate::types::FileType::Directory,
            },
            displaced_set_attr: Box::new(None),
            displaced_remove_attr_ino: Some(60),
            moved_dir_attr: Box::new(None),
            old_parent_attr: Box::new(None),
            new_parent_attr: Box::new(None),
        }])]);
        let lua = build_lua_publish_request(&req, identity()).unwrap();
        assert_eq!(
            lua.request_fingerprint,
            publication_request_fingerprint(&req)
        );
        assert!(lua.batches[0].acl_ops.is_empty());
        assert_eq!(
            lua.batches[0].trash_ops,
            [LuaTrashOp::CheckInodeRemoval { ino: 60 }]
        );

        let transport = ScriptedTransport::new(vec![
            Step::Fcall {
                function: FN_PUBLISH_EVENT_BATCH,
                reply: Ok((publish_ok(5, 5, 1, 150), durable(1))),
            },
            hint_published(TEST_CH_META, r#"{"v":5}"#),
        ]);
        let diagnostics = RedisDiagnosticsRecorder::default();
        let outcome =
            publish_event_batch_once(&transport, &keys(), &req, identity(), &diagnostics, &ctx())
                .await
                .unwrap();
        assert_eq!(outcome.response.last_batch_version, 5);
        assert_eq!(transport.remaining(), 0);
    }

    #[test]
    fn acl_removal_clears_prior_batch_fields_before_recreation() {
        let set = |principal: &str| MetaEvent::SetAclRule {
            ino: 42,
            principal: principal.to_owned(),
            access_level: AccessLevel::ReadOnly,
        };
        let req = request(vec![
            batch(vec![set("alice"), set("team:bob")]),
            batch(vec![MetaEvent::RemoveAttr { ino: 42 }, set("alice")]),
        ]);
        let lua = build_lua_publish_request(&req, identity()).unwrap();
        assert_eq!(
            lua.batches[1].acl_ops,
            [
                LuaAclOp::Delete {
                    field: "42:alice".into()
                },
                LuaAclOp::Delete {
                    field: "42:team:bob".into()
                },
                LuaAclOp::Set {
                    field: "42:alice".into(),
                    access_level: AccessLevel::ReadOnly as u8,
                },
            ]
        );
    }

    #[test]
    fn acl_ops_keep_event_order_and_field_format() {
        let req = request(vec![batch(vec![
            MetaEvent::SetAclRule {
                ino: 100,
                principal: "bob".to_owned(),
                access_level: AccessLevel::ReadWrite,
            },
            MetaEvent::RemoveAclRule {
                ino: 100,
                principal: "eve".to_owned(),
            },
            MetaEvent::SetAclRule {
                ino: 100,
                principal: "bob".to_owned(),
                access_level: AccessLevel::NoAccess,
            },
        ])]);
        let lua = build_lua_publish_request(&req, identity()).unwrap();
        assert_eq!(
            lua.batches[0].acl_ops,
            vec![
                LuaAclOp::Set {
                    field: "100:bob".to_owned(),
                    access_level: 2,
                },
                LuaAclOp::Delete {
                    field: "100:eve".to_owned(),
                },
                LuaAclOp::Set {
                    field: "100:bob".to_owned(),
                    access_level: 0,
                },
            ]
        );
    }

    #[test]
    fn inode_replacements_fold_published_objects_and_removals() {
        let req = request(vec![batch(vec![
            MetaEvent::PublishRegularFileBaseSlices {
                ino: 10,
                chunk_slices: chunk(vec![
                    slice(11, PayloadRefState::Published),
                    slice(12, PayloadRefState::LocalOnly),
                ]),
            },
            MetaEvent::RemoveRegularFileGraph { ino: 10 },
            MetaEvent::PublishRegularFileBaseSlices {
                ino: 20,
                chunk_slices: chunk(vec![slice(21, PayloadRefState::Published)]),
            },
            MetaEvent::RemoveAttr { ino: 30 },
        ])]);
        let lua = build_lua_publish_request(&req, identity()).unwrap();
        assert_eq!(
            lua.batches[0].inode_replacements,
            vec![
                LuaInodeObjectReplace {
                    inode: 10,
                    object_ids: Vec::new(),
                },
                LuaInodeObjectReplace {
                    inode: 20,
                    object_ids: vec![21],
                },
                LuaInodeObjectReplace {
                    inode: 30,
                    object_ids: Vec::new(),
                },
            ]
        );
    }

    #[test]
    fn batches_fold_independently() {
        let req = request(vec![
            batch(vec![MetaEvent::RemoveAttr { ino: 5 }]),
            batch(vec![MetaEvent::PublishRegularFileBaseSlices {
                ino: 5,
                chunk_slices: chunk(vec![slice(7, PayloadRefState::Published)]),
            }]),
        ]);
        let lua = build_lua_publish_request(&req, identity()).unwrap();
        assert_eq!(
            lua.batches[0].inode_replacements[0].object_ids,
            Vec::<u64>::new()
        );
        assert_eq!(lua.batches[1].inode_replacements[0].object_ids, vec![7]);
    }

    #[tokio::test]
    async fn prepare_publish_fences_a_retry_in_the_second_upload_page() {
        let objects = (1..=1000)
            .map(|id| slice(id, PayloadRefState::Published))
            .collect();
        let req = request(vec![
            batch(vec![MetaEvent::PublishRegularFileBaseSlices {
                ino: 10,
                chunk_slices: chunk(objects),
            }]),
            batch(vec![MetaEvent::PublishRegularFileBaseSlices {
                ino: 20,
                chunk_slices: chunk(vec![
                    slice(1000, PayloadRefState::Published),
                    slice(1001, PayloadRefState::Published),
                ]),
            }]),
        ]);
        let transport = ScriptedTransport::new(vec![
            Step::Query {
                command: "HMGET",
                reply: Ok(array(vec![redis::Value::Nil; 1000])),
            },
            Step::Query {
                command: "HMGET",
                reply: Ok(array(vec![bulk(
                    r#"{"state":"retry_wait","last_error":"cli janitor remote deletion retry required"}"#,
                )])),
            },
            Step::Query {
                command: "HGET",
                reply: Ok(redis::Value::Nil),
            },
        ]);
        let result = prepare_publish(&transport, &keys(), &req, identity(), &ctx()).await;
        assert!(matches!(
            result,
            Err(SharedMetadataError::PublicationFenced(
                PublicationFenceReason::PayloadObjectFenced
            ))
        ));
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn prepare_publish_attributes_malformed_ledger_and_ack_replies_to_publication() {
        let req = request(vec![batch(vec![MetaEvent::PublishRegularFileBaseSlices {
            ino: 10,
            chunk_slices: chunk(vec![slice(7, PayloadRefState::Published)]),
        }])]);
        let legacy = bulk(
            r#"{"state":"retry_wait","last_error":"cli janitor remote deletion retry required"}"#,
        );
        for reply in [array(vec![]), array(vec![bulk("{")]), array(vec![legacy])] {
            let transport = ScriptedTransport::new(vec![
                Step::Query {
                    command: "HMGET",
                    reply: Ok(reply),
                },
                Step::Query {
                    command: "HGET",
                    reply: Ok(redis::Value::Int(1)),
                },
            ]);
            let result = prepare_publish(&transport, &keys(), &req, identity(), &ctx()).await;
            assert!(matches!(
                result,
                Err(SharedMetadataError::Integrity {
                    operation: OP_PUBLISH,
                    ..
                })
            ));
        }
    }

    #[tokio::test]
    async fn barrier_without_session_touches_only() {
        let transport = ScriptedTransport::new(vec![Step::Fcall {
            function: FN_TOUCH_AOF_BARRIER,
            reply: Ok((unit_ok(), durable(1))),
        }]);
        let outcome = ensure_aof_barrier(&transport, &keys(), None, AOF_CONFIRM_TTL, &ctx())
            .await
            .unwrap();
        assert_eq!(outcome.numlocal, 1);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn barrier_renews_live_session_when_fence_holds() {
        let renew_ok = array(vec![
            bulk("ok"),
            redis::Value::Int(5),
            redis::Value::Int(3),
            redis::Value::Int(1_000),
            redis::Value::Int(61_000),
        ]);
        let transport = ScriptedTransport::new(vec![Step::Fcall {
            function: FN_RENEW_SESSION,
            reply: Ok((renew_ok, durable(3))),
        }]);
        let outcome =
            ensure_aof_barrier(&transport, &keys(), Some(&fence()), AOF_CONFIRM_TTL, &ctx())
                .await
                .unwrap();
        assert_eq!(outcome.numlocal, 3);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn barrier_falls_back_to_touch_when_session_fence_lost() {
        let transport = ScriptedTransport::new(vec![
            Step::Fcall {
                function: FN_RENEW_SESSION,
                reply: Ok((refusal("SESSION_FENCE_LOST", &[]), durable(1))),
            },
            Step::Fcall {
                function: FN_TOUCH_AOF_BARRIER,
                reply: Ok((unit_ok(), durable(2))),
            },
        ]);
        let outcome =
            ensure_aof_barrier(&transport, &keys(), Some(&fence()), AOF_CONFIRM_TTL, &ctx())
                .await
                .unwrap();
        assert_eq!(outcome.numlocal, 2);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn barrier_propagates_other_refusals_without_touch() {
        let transport = ScriptedTransport::new(vec![Step::Fcall {
            function: FN_RENEW_SESSION,
            reply: Ok((refusal("VOLUME_NOT_FOUND", &[]), durable(1))),
        }]);
        let error =
            ensure_aof_barrier(&transport, &keys(), Some(&fence()), AOF_CONFIRM_TTL, &ctx())
                .await
                .unwrap_err();
        assert_eq!(error, SharedMetadataError::NotFound { resource: "volume" });
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn barrier_propagates_transport_loss_without_touch() {
        let transport = ScriptedTransport::new(vec![Step::Fcall {
            function: FN_RENEW_SESSION,
            reply: Err(unavailable()),
        }]);
        let error =
            ensure_aof_barrier(&transport, &keys(), Some(&fence()), AOF_CONFIRM_TTL, &ctx())
                .await
                .unwrap_err();
        assert!(matches!(error, SharedMetadataError::Unavailable { .. }));
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn fresh_publish_reports_outcome_and_metrics() {
        let transport = ScriptedTransport::new(vec![
            Step::Fcall {
                function: FN_PUBLISH_EVENT_BATCH,
                reply: Ok((publish_ok(5, 6, 2, 300), durable(1))),
            },
            hint_published(TEST_CH_META, r#"{"v":6}"#),
        ]);
        let diagnostics = RedisDiagnosticsRecorder::default();
        let req = request(vec![
            batch(vec![MetaEvent::RemoveAttr { ino: 60 }]),
            batch(vec![MetaEvent::RemoveAttr { ino: 61 }]),
        ]);
        let outcome =
            publish_event_batch_once(&transport, &keys(), &req, identity(), &diagnostics, &ctx())
                .await
                .unwrap();
        assert_eq!(outcome.first_batch_version, 5);
        assert_eq!(outcome.batch_count, 2);
        assert_eq!(outcome.wire_bytes, 300);
        assert_eq!(outcome.response.last_batch_version, 6);
        assert!(!outcome.response.deduplicated);
        assert!(!outcome.reconciled);
        assert!(!outcome.notify_failed);
        assert_eq!(outcome.waitaof_numlocal, 1);
        let snapshot = diagnostics.snapshot();
        assert_eq!(snapshot.publish_calls, 1);
        assert_eq!(snapshot.published_batches, 2);
        assert_eq!(snapshot.published_events, 2);
        assert_eq!(snapshot.published_wire_bytes, 300);
        assert_eq!(snapshot.deduplicated_publishes, 0);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn duplicate_publish_confirms_prior_write_with_barrier() {
        let transport = ScriptedTransport::new(vec![
            Step::Fcall {
                function: FN_PUBLISH_EVENT_BATCH,
                reply: Ok((publish_dup(5, 5, 1), durable(1))),
            },
            Step::Fcall {
                function: FN_RENEW_SESSION,
                reply: Ok((
                    array(vec![
                        bulk("ok"),
                        redis::Value::Int(5),
                        redis::Value::Int(3),
                        redis::Value::Int(1),
                        redis::Value::Int(2),
                    ]),
                    durable(2),
                )),
            },
            hint_published(TEST_CH_META, r#"{"v":5}"#),
        ]);
        let diagnostics = RedisDiagnosticsRecorder::default();
        let outcome = publish_event_batch_once(
            &transport,
            &keys(),
            &one_event_request(),
            identity(),
            &diagnostics,
            &ctx(),
        )
        .await
        .unwrap();
        assert!(outcome.response.deduplicated);
        assert_eq!(outcome.waitaof_numlocal, 2);
        assert_eq!(outcome.first_batch_version, 5);
        assert_eq!(outcome.wire_bytes, 0);
        let snapshot = diagnostics.snapshot();
        assert_eq!(snapshot.deduplicated_publishes, 1);
        assert_eq!(snapshot.published_batches, 0);
        assert_eq!(snapshot.published_wire_bytes, 0);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn non_durable_publish_never_publishes_a_hint() {
        // The WAITAOF failure leaves no durable write, so no PUBLISH may follow.
        let transport = ScriptedTransport::new(vec![Step::Fcall {
            function: FN_PUBLISH_EVENT_BATCH,
            reply: Err(RedisTransportError::NotDurable {
                endpoint: "redis://test".to_owned(),
                numlocal: 0,
            }),
        }]);
        let diagnostics = RedisDiagnosticsRecorder::default();
        let error = publish_event_batch_once(
            &transport,
            &keys(),
            &one_event_request(),
            identity(),
            &diagnostics,
            &ctx(),
        )
        .await
        .expect_err("not durable");
        assert!(matches!(error, SharedMetadataError::Unavailable { .. }));
        assert_eq!(transport.remaining(), 0);
        assert_eq!(diagnostics.snapshot().publish_calls, 0);
    }

    #[tokio::test]
    async fn failed_hint_publish_keeps_the_commit_and_sets_notify_failed() {
        let transport = ScriptedTransport::new(vec![
            Step::Fcall {
                function: FN_PUBLISH_EVENT_BATCH,
                reply: Ok((publish_ok(5, 6, 2, 300), durable(1))),
            },
            Step::Publish {
                channel: TEST_CH_META,
                payload: r#"{"v":6}"#,
                reply: Err(unavailable()),
            },
        ]);
        let diagnostics = RedisDiagnosticsRecorder::default();
        let outcome = publish_event_batch_once(
            &transport,
            &keys(),
            &request(vec![
                batch(vec![MetaEvent::RemoveAttr { ino: 60 }]),
                batch(vec![MetaEvent::RemoveAttr { ino: 61 }]),
            ]),
            identity(),
            &diagnostics,
            &ctx(),
        )
        .await
        .expect("the durable commit still succeeds");
        assert!(outcome.notify_failed);
        assert_eq!(outcome.response.last_batch_version, 6);
        assert_eq!(diagnostics.snapshot().notify_failures, 1);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn publish_refusal_is_typed_and_not_retried() {
        let transport = ScriptedTransport::new(vec![Step::Fcall {
            function: FN_PUBLISH_EVENT_BATCH,
            reply: Ok((refusal("SESSION_FENCE_LOST", &[]), durable(1))),
        }]);
        let error = publish_event_batch_once(
            &transport,
            &keys(),
            &one_event_request(),
            identity(),
            &RedisDiagnosticsRecorder::default(),
            &ctx(),
        )
        .await
        .unwrap_err();
        assert_eq!(
            error,
            SharedMetadataError::PublicationFenced(PublicationFenceReason::SessionFenceLost)
        );
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn publish_transport_loss_is_unknown_outcome_unavailable() {
        let transport = ScriptedTransport::new(vec![Step::Fcall {
            function: FN_PUBLISH_EVENT_BATCH,
            reply: Err(unavailable()),
        }]);
        let error = publish_event_batch_once(
            &transport,
            &keys(),
            &one_event_request(),
            identity(),
            &RedisDiagnosticsRecorder::default(),
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, SharedMetadataError::Unavailable { .. }));
    }

    #[tokio::test]
    async fn expired_context_fails_before_any_command() {
        let transport = ScriptedTransport::new(Vec::new());
        let token = CancellationToken::new();
        token.cancel();
        let cancelled = RemoteCallContext::with_timeout(Duration::from_secs(30), token);
        let error = publish_event_batch_once(
            &transport,
            &keys(),
            &one_event_request(),
            identity(),
            &RedisDiagnosticsRecorder::default(),
            &cancelled,
        )
        .await
        .unwrap_err();
        assert!(matches!(error, SharedMetadataError::Cancelled { .. }));
    }

    #[tokio::test]
    async fn validate_session_is_read_only_and_decodes_refusals() {
        let ok = ScriptedTransport::new(vec![Step::Query {
            command: "FCALL",
            reply: Ok(unit_ok()),
        }]);
        validate_publication_session(&ok, &keys(), &fence(), &ctx())
            .await
            .unwrap();
        assert_eq!(ok.remaining(), 0);

        let stale = ScriptedTransport::new(vec![Step::Query {
            command: "FCALL",
            reply: Ok(refusal("FORMAT_MISMATCH", &["7", "8"])),
        }]);
        assert_eq!(
            validate_publication_session(&stale, &keys(), &fence(), &ctx())
                .await
                .unwrap_err(),
            SharedMetadataError::PublicationFenced(PublicationFenceReason::FormatMismatch {
                expected: 7,
                found: 8,
            })
        );
    }

    #[tokio::test]
    async fn release_client_ack_is_durable_and_decodes_cas_conflict() {
        let ok = ScriptedTransport::new(vec![Step::Fcall {
            function: FN_RELEASE_CLIENT_ACK,
            reply: Ok((unit_ok(), durable(1))),
        }]);
        release_client_ack(&ok, &keys(), &fence(), SLOT, SEQ, &ctx())
            .await
            .unwrap();
        assert_eq!(ok.remaining(), 0);

        let conflict = ScriptedTransport::new(vec![Step::Fcall {
            function: FN_RELEASE_CLIENT_ACK,
            reply: Ok((
                refusal("CAS_CONFLICT", &["client_ack", "9", "8"]),
                durable(1),
            )),
        }]);
        assert_eq!(
            release_client_ack(&conflict, &keys(), &fence(), SLOT, 9, &ctx())
                .await
                .unwrap_err(),
            SharedMetadataError::CasConflict {
                resource: "client_ack",
                expected: 9,
                found: 8,
            }
        );
    }

    #[test]
    fn publication_request_fingerprint_binds_client_timestamp() {
        let mut req_a = one_event_request();
        let mut req_b = one_event_request();
        req_a.client_timestamp_ms = 1_000;
        req_b.client_timestamp_ms = 2_000;
        assert_ne!(
            publication_request_fingerprint(&req_a),
            publication_request_fingerprint(&req_b),
            "distinct client timestamps must produce distinct request fingerprints"
        );
    }
}
