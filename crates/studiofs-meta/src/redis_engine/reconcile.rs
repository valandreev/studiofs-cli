//! Unknown-outcome reconciliation for event-batch publication.
//!
//! A publication whose reply was lost may or may not have committed. The client
//! slot's `client:ack` record decides it: the script advances the acknowledgement
//! in the same atomic step as the commit, so an acknowledgement at or past the
//! publication's sequence proves the commit, and one stopping just before it
//! proves the commit did not happen. A retained-publication receipt, when one
//! exists, names the committed batch range. Anything else fails closed.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use crate::redis_transport::RedisAdmission;
use crate::shared_metadata::error::{
    RedactedBackendMessage, SharedMetadataError, SharedMetadataResult,
};
use crate::shared_metadata::types::{
    PublicationFence, PublishEventBatchRequest, PublishEventBatchResponse, RemoteCallContext,
    VolumeHeadState,
};

use super::diagnostics::{RedisDiagnosticsRecorder, RedisPublishMetrics};
use super::keyspace::VolumeKeys;
use super::notifications::{metadata_hint_payload, publish_hint};
use super::publish::{
    AOF_CONFIRM_TTL, OP_PUBLISH, RedisBatchIdentity, RedisPublishOutcome, elapsed_us,
    ensure_aof_barrier, integrity_error, prepare_publish, publish_prepared_event_batch_once,
    storage_error,
};
use super::replay::read_head_state;
use super::transport::{RedisCommandTransport, map_transport_error};

const OP_RECONCILE: &str = "reconcile_unknown_outcome";

/// Parsed `client:ack` value of one client slot: `<seq>:<first>:<last>:<count>`
/// or `<seq>:<first>:<last>:<count>:<fp16>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientAckRecord {
    /// Highest publication sequence acknowledged for the slot.
    pub last_acked_slot_seq: u64,
    /// First batch version of that acknowledged publication.
    pub first_batch_version: i64,
    /// Last batch version of that acknowledged publication.
    pub last_batch_version: i64,
    /// Number of batches in that acknowledged publication.
    pub batch_count: usize,
    /// Optional 16-hex-char canonical fingerprint of the acknowledged request.
    pub request_fingerprint: Option<String>,
}

fn is_valid_request_fingerprint(fp: &str) -> bool {
    fp.len() == 16
        && fp
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn is_valid_batch_range(first: i64, last: i64, count: usize) -> bool {
    if first < 1 || last < first || count == 0 {
        return false;
    }
    let Some(span) = last.checked_sub(first).and_then(|d| d.checked_add(1)) else {
        return false;
    };
    usize::try_from(span).ok() == Some(count)
}

impl ClientAckRecord {
    /// Parses `<seq>:<first>:<last>:<count>` or `<seq>:<first>:<last>:<count>:<fp16>`.
    ///
    /// Returns `None` for a missing field, an extra field, a sign, empty text,
    /// a malformed fingerprint, or an impossible batch range. Sequence `0` is
    /// accepted only for the exact initial seed `0:0:0:0` without a fingerprint;
    /// any positive sequence must carry `first >= 1`, `last >= first`,
    /// `count >= 1`, and `last - first + 1 == count`.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        let parts: Vec<&str> = value.split(':').collect();
        if parts.len() != 4 && parts.len() != 5 {
            return None;
        }
        let request_fingerprint = if parts.len() == 5 {
            let fp = parts[4];
            if !is_valid_request_fingerprint(fp) {
                return None;
            }
            Some(fp.to_owned())
        } else {
            None
        };
        let last_acked_slot_seq = decimal::<u64>(parts[0])?;
        let first_batch_version = decimal::<i64>(parts[1])?;
        let last_batch_version = decimal::<i64>(parts[2])?;
        let batch_count = decimal::<usize>(parts[3])?;
        if last_acked_slot_seq == 0 {
            if first_batch_version != 0
                || last_batch_version != 0
                || batch_count != 0
                || request_fingerprint.is_some()
            {
                return None;
            }
        } else if !is_valid_batch_range(first_batch_version, last_batch_version, batch_count) {
            return None;
        }
        Some(Self {
            last_acked_slot_seq,
            first_batch_version,
            last_batch_version,
            batch_count,
            request_fingerprint,
        })
    }
}

/// Parsed retained-publication receipt: `<first>:<last>:<count>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReceiptRecord {
    /// First batch version of the receipted publication.
    pub first_batch_version: i64,
    /// Last batch version of the receipted publication.
    pub last_batch_version: i64,
    /// Number of batches in the receipted publication.
    pub batch_count: usize,
}

impl ReceiptRecord {
    /// Parses the stored `<first>:<last>:<count>` form exactly.
    ///
    /// Returns `None` for a missing field, an extra field, a sign, empty text,
    /// or an impossible batch range (`first < 1`, `last < first`, `count < 1`,
    /// or `last - first + 1 != count`).
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        let [first, last, count] = split_fields::<3>(value)?;
        let first_batch_version = decimal::<i64>(first)?;
        let last_batch_version = decimal::<i64>(last)?;
        let batch_count = decimal::<usize>(count)?;
        if !is_valid_batch_range(first_batch_version, last_batch_version, batch_count) {
            return None;
        }
        Some(Self {
            first_batch_version,
            last_batch_version,
            batch_count,
        })
    }
}

fn split_fields<const N: usize>(value: &str) -> Option<[&str; N]> {
    let parts: Vec<&str> = value.split(':').collect();
    <[&str; N]>::try_from(parts).ok()
}

/// Decimal digits only, so signs and empty text are rejected.
fn decimal<T: std::str::FromStr>(text: &str) -> Option<T> {
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

/// What reconciliation decided about a publication whose reply was lost.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnknownOutcomeResolution {
    /// The publication committed, and its durability is proven on this connection.
    CommittedAndDurable {
        /// First batch version of the committed publication.
        first_batch_version: i64,
        /// Last batch version of the committed publication.
        last_batch_version: i64,
        /// Number of batches in the committed publication.
        batch_count: usize,
        /// Local `WAITAOF` acknowledgement count from the barrier.
        waitaof_numlocal: i64,
        /// Volume head state observed after the barrier.
        head_state: VolumeHeadState,
        /// `true` when `client:ack[slot]` has reached `identity.slot_seq`.
        slot_seq_acked: bool,
        /// `true` when the post-commit change hint failed (the commit still stands).
        notify_failed: bool,
    },
    /// The publication did not commit, so republishing with the same identity is safe.
    NotCommittedSafeToRepublish {
        /// Highest publication sequence the slot acknowledged.
        last_acked_slot_seq: u64,
    },
    /// The client slot has no acknowledgement record and must be quarantined.
    SlotRetiredQuarantineRequired {
        /// Client slot that is no longer recorded.
        client_slot: u64,
    },
    /// The durable state cannot decide the publication; the caller must fail closed.
    AmbiguousFailClosed {
        /// Diagnostic description of the inconsistent state.
        detail: String,
    },
}

/// Returns `true` only for an unknown outcome: the transport dropped, timed out,
/// or was not durable before the reply arrived. Typed refusals are definite.
#[must_use]
pub fn is_unknown_outcome_error(error: &SharedMetadataError) -> bool {
    matches!(error, SharedMetadataError::Unavailable { .. })
}

async fn hget(
    operation: &'static str,
    transport: &dyn RedisCommandTransport,
    key: &str,
    field: impl redis::ToRedisArgs,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<Option<String>> {
    let mut cmd = redis::cmd("HGET");
    cmd.arg(key).arg(field);
    ctx.check(operation)?;
    let value = transport
        .query_value(&cmd, ctx)
        .await
        .map_err(|error| map_transport_error(operation, error, ctx))?;
    match value {
        redis::Value::Nil => Ok(None),
        redis::Value::BulkString(bytes) => String::from_utf8(bytes)
            .map(Some)
            .map_err(|_| integrity_error(operation, "hash value is not UTF-8")),
        _ => Err(integrity_error(operation, "unexpected hash reply type")),
    }
}

// Acknowledgements never move backwards, slot IDs are not reused and
// v1 retains receipts. A later FCALL therefore cannot make a fresh write.
pub(super) async fn publication_already_recorded(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    identity: RedisBatchIdentity,
    digest: Option<[u8; 32]>,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<bool> {
    let ack = hget(
        OP_PUBLISH,
        transport,
        &keys.client_ack,
        identity.client_slot,
        ctx,
    )
    .await?;
    if ack
        .as_deref()
        .and_then(ClientAckRecord::parse)
        .is_some_and(|ack| ack.last_acked_slot_seq >= identity.slot_seq)
    {
        return Ok(true);
    }
    match digest {
        Some(digest) => Ok(hget(
            OP_PUBLISH,
            transport,
            &keys.receipts,
            digest.as_slice(),
            ctx,
        )
        .await?
        .is_some()),
        None => Ok(false),
    }
}

fn ambiguous(detail: String) -> UnknownOutcomeResolution {
    UnknownOutcomeResolution::AmbiguousFailClosed { detail }
}

/// Decides whether a publication whose reply was lost committed.
///
/// Requires `expected_fingerprint` (from [`publication_request_fingerprint`](crate::redis_engine::publish::publication_request_fingerprint))
/// so crash recovery after a restart never confirms a different batch merely
/// because the slot sequence matches. Re-proves `noeviction` first, then reads
/// `client:ack` for `identity.client_slot` and, when `retained_digest` is set,
/// the matching receipt. Then:
///
/// - no ack record: the slot is retired, so quarantine and rebootstrap are required;
/// - ack past `slot_seq`: committed only when `receipts[retained_digest]`
///   matches and names this publication's batch range;
/// - ack at `slot_seq`: committed only when `client:ack`'s stored fingerprint
///   equals `expected_fingerprint`, OR (for a legacy 4-field ack without a
///   fingerprint) `receipts[retained_digest]` matches; otherwise fails closed as
///   [`UnknownOutcomeResolution::AmbiguousFailClosed`];
/// - ack exactly one before `slot_seq`: committed only when the receipt matches,
///   otherwise safe to republish;
/// - anything else: ambiguous, fail closed.
///
/// A committed result is confirmed with an AOF barrier on this connection and
/// includes the head state read after it.
///
/// # Errors
///
/// - [`SharedMetadataError::Integrity`] when `expected_fingerprint` is not a
///   16-character lowercase hex digest.
/// - [`SharedMetadataError::Storage`] when the server is no longer `noeviction`.
/// - The mapped transport error, or a read or barrier error.
#[expect(
    clippy::too_many_arguments,
    reason = "reconciliation requires transport, keys, identity, mandatory request fingerprint, optional receipt/session hints, diagnostics, and call context"
)]
pub async fn reconcile_unknown_outcome(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    identity: RedisBatchIdentity,
    expected_fingerprint: &str,
    retained_digest: Option<[u8; 32]>,
    session_hint: Option<&PublicationFence>,
    diagnostics: &RedisDiagnosticsRecorder,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<UnknownOutcomeResolution> {
    ctx.check(OP_RECONCILE)?;
    if !is_valid_request_fingerprint(expected_fingerprint) {
        return Err(integrity_error(
            OP_RECONCILE,
            "expected request fingerprint must be 16 lowercase hex digits",
        ));
    }
    diagnostics.record_reconcile_attempt();
    let admission = transport
        .reprove_admission(ctx)
        .await
        .map_err(|error| map_transport_error(OP_RECONCILE, error, ctx))?;
    if let RedisAdmission::ReadOnly { reason } = admission {
        return Err(storage_error(OP_RECONCILE, &reason));
    }

    let ack_raw = hget(
        OP_RECONCILE,
        transport,
        &keys.client_ack,
        identity.client_slot,
        ctx,
    )
    .await?;
    let receipt_raw = match retained_digest {
        Some(digest) => {
            hget(
                OP_RECONCILE,
                transport,
                &keys.receipts,
                digest.as_slice(),
                ctx,
            )
            .await?
        }
        None => None,
    };

    let Some(ack_raw) = ack_raw else {
        diagnostics.record_slot_retired();
        return Ok(UnknownOutcomeResolution::SlotRetiredQuarantineRequired {
            client_slot: identity.client_slot,
        });
    };
    let Some(ack) = ClientAckRecord::parse(&ack_raw) else {
        return Ok(ambiguous("client ack record is malformed".to_owned()));
    };
    let receipt = match receipt_raw {
        Some(raw) => match ReceiptRecord::parse(&raw) {
            Some(record) => Some(record),
            None => return Ok(ambiguous("receipt record is malformed".to_owned())),
        },
        None => None,
    };

    if ack.last_acked_slot_seq >= identity.slot_seq {
        // Confirm commit only with package-specific proof (fingerprint match or
        // matching retained-publication receipt), never by sequence number alone.
        let (first_batch_version, last_batch_version, batch_count) = if ack.last_acked_slot_seq
            > identity.slot_seq
        {
            let Some(record) = receipt else {
                return Ok(ambiguous(format!(
                    "client ack sequence {} advanced past {} without a matching receipt",
                    ack.last_acked_slot_seq, identity.slot_seq
                )));
            };
            (
                record.first_batch_version,
                record.last_batch_version,
                record.batch_count,
            )
        } else {
            match (ack.request_fingerprint.as_deref(), receipt) {
                (Some(stored), _) if stored == expected_fingerprint => (
                    ack.first_batch_version,
                    ack.last_batch_version,
                    ack.batch_count,
                ),
                (Some(stored), _) => {
                    return Ok(ambiguous(format!(
                        "client ack fingerprint mismatch at slot {} seq {}: expected {expected_fingerprint}, found {stored}",
                        identity.client_slot, identity.slot_seq
                    )));
                }
                (None, Some(record)) => (
                    record.first_batch_version,
                    record.last_batch_version,
                    record.batch_count,
                ),
                (None, None) => {
                    return Ok(ambiguous(format!(
                        "client ack at slot {} seq {} has no request fingerprint or matching receipt to prove this batch committed",
                        identity.client_slot, identity.slot_seq
                    )));
                }
            }
        };
        let durable =
            ensure_aof_barrier(transport, keys, session_hint, AOF_CONFIRM_TTL, ctx).await?;
        let head_state = read_head_state(transport, keys, ctx).await?;
        // The barrier above covers this batch, not a peer batch committed after it,
        // so the hint names this batch's version rather than the head read later.
        let notify_failed = !publish_hint(
            transport,
            &keys.ch_meta,
            metadata_hint_payload(last_batch_version),
            ctx,
        )
        .await;
        diagnostics.record_reconcile_committed();
        return Ok(UnknownOutcomeResolution::CommittedAndDurable {
            first_batch_version,
            last_batch_version,
            batch_count,
            waitaof_numlocal: durable.numlocal,
            head_state,
            slot_seq_acked: true,
            notify_failed,
        });
    }

    if ack.last_acked_slot_seq.checked_add(1) == Some(identity.slot_seq) {
        let Some(record) = receipt else {
            return Ok(UnknownOutcomeResolution::NotCommittedSafeToRepublish {
                last_acked_slot_seq: ack.last_acked_slot_seq,
            });
        };
        let durable =
            ensure_aof_barrier(transport, keys, session_hint, AOF_CONFIRM_TTL, ctx).await?;
        let head_state = read_head_state(transport, keys, ctx).await?;
        // The barrier above covers this batch, not a peer batch committed after it,
        // so the hint names this batch's version rather than the head read later.
        let notify_failed = !publish_hint(
            transport,
            &keys.ch_meta,
            metadata_hint_payload(record.last_batch_version),
            ctx,
        )
        .await;
        diagnostics.record_reconcile_committed();
        return Ok(UnknownOutcomeResolution::CommittedAndDurable {
            first_batch_version: record.first_batch_version,
            last_batch_version: record.last_batch_version,
            batch_count: record.batch_count,
            waitaof_numlocal: durable.numlocal,
            head_state,
            slot_seq_acked: false,
            notify_failed,
        });
    }

    Ok(ambiguous(format!(
        "client slot {} acknowledged sequence {} but publication sequence is {}",
        identity.client_slot, ack.last_acked_slot_seq, identity.slot_seq
    )))
}

/// Publishes an already-projected `cmd` (with its canonical `expected_fingerprint`)
/// and reconciles unknown outcomes without repeating local projection or pre-FCALL
/// deadline checks.
#[expect(
    clippy::too_many_arguments,
    reason = "reconciled prepared publish requires transport, keys, request, prepared cmd, identity, fingerprint, budget, diagnostics, dispatch flag, and call context"
)]
pub(super) async fn publish_prepared_event_batch_reconciled(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    request: &PublishEventBatchRequest,
    cmd: &redis::Cmd,
    identity: RedisBatchIdentity,
    expected_fingerprint: &str,
    max_reconcile_attempts: usize,
    diagnostics: &RedisDiagnosticsRecorder,
    maybe_dispatched: &AtomicBool,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<RedisPublishOutcome> {
    let started = Instant::now();
    let mut reconciles = 0_usize;
    loop {
        let error = match publish_prepared_event_batch_once(
            transport,
            keys,
            request,
            cmd,
            diagnostics,
            maybe_dispatched,
            ctx,
        )
        .await
        {
            Ok(outcome) => return Ok(outcome),
            Err(error) => error,
        };
        // A checkout failure alone needs no reconciliation. A prior attempt
        // may still have reached Redis, so the flag spans all retries.
        if !(maybe_dispatched.load(Ordering::Relaxed)
            && is_unknown_outcome_error(&error)
            && reconciles < max_reconcile_attempts
            && !ctx.is_cancelled()
            && ctx.remaining().is_some())
        {
            return Err(error);
        }
        reconciles += 1;
        let resolution = reconcile_unknown_outcome(
            transport,
            keys,
            identity,
            expected_fingerprint,
            request.retained_publication_digest,
            Some(&request.fence),
            diagnostics,
            ctx,
        )
        .await?;
        match resolution {
            UnknownOutcomeResolution::CommittedAndDurable {
                first_batch_version,
                last_batch_version,
                batch_count,
                waitaof_numlocal,
                head_state,
                slot_seq_acked,
                notify_failed,
            } => {
                // This call wrote nothing, so the metrics keep zero work counters.
                diagnostics.record_publish(RedisPublishMetrics {
                    batch_count: 0,
                    event_count: 0,
                    payload_bytes: 0,
                    wire_bytes: 0,
                    duration_us: elapsed_us(started),
                    deduplicated: true,
                    notify_failed,
                    reconciled: true,
                    waitaof_numlocal,
                    first_batch_version,
                    last_batch_version,
                });
                return Ok(RedisPublishOutcome {
                    response: PublishEventBatchResponse {
                        last_batch_version,
                        head_version: head_state.head_version,
                        checkpoint_version: head_state.checkpoint_version,
                        total_event_payload_bytes: head_state.total_event_payload_bytes,
                        checkpoint_total_event_bytes: head_state.checkpoint_total_event_bytes,
                        checkpoint_age_ms: head_state.checkpoint_age_ms,
                        deduplicated: true,
                    },
                    first_batch_version,
                    batch_count,
                    wire_bytes: 0,
                    notify_failed,
                    waitaof_numlocal,
                    reconciled: true,
                    slot_seq_acked,
                });
            }
            UnknownOutcomeResolution::NotCommittedSafeToRepublish { .. } => {
                diagnostics.record_reconcile_republished();
            }
            UnknownOutcomeResolution::SlotRetiredQuarantineRequired { client_slot } => {
                return Err(SharedMetadataError::LeaseLost {
                    lease_kind: "client_slot",
                    detail: RedactedBackendMessage::new(format!(
                        "client slot {client_slot} retired; quarantine and rebootstrap required"
                    )),
                });
            }
            UnknownOutcomeResolution::AmbiguousFailClosed { detail } => {
                return Err(SharedMetadataError::RepairRequired {
                    detail: RedactedBackendMessage::new(detail),
                });
            }
        }
    }
}

/// Publishes `request` and, on an unknown outcome, reconciles and retries safely.
///
/// Each reconciliation spends one of `max_reconcile_attempts`. A committed
/// publication returns a deduplicated outcome without writing again. A safely
/// uncommitted one is republished with the exact same identity and request.
///
/// # Errors
///
/// - Any non-unknown error from the publish, returned unchanged.
/// - The original unknown-outcome error once the budget, the deadline, or the
///   cancellation stops reconciliation.
/// - [`SharedMetadataError::LeaseLost`] when the client slot was retired.
/// - [`SharedMetadataError::RepairRequired`] when the durable state is ambiguous.
pub async fn publish_event_batch_reconciled(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    request: &PublishEventBatchRequest,
    identity: RedisBatchIdentity,
    max_reconcile_attempts: usize,
    diagnostics: &RedisDiagnosticsRecorder,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<RedisPublishOutcome> {
    ctx.check("publish_event_batch")?;
    let (cmd, fingerprint) = prepare_publish(transport, keys, request, identity, ctx).await?;
    publish_prepared_event_batch_reconciled(
        transport,
        keys,
        request,
        &cmd,
        identity,
        &fingerprint,
        max_reconcile_attempts,
        diagnostics,
        &AtomicBool::new(false),
        ctx,
    )
    .await
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio_util::sync::CancellationToken;
    use uuid::Uuid;

    use super::super::lua_library::{
        FN_PUBLISH_EVENT_BATCH, FN_RENEW_SESSION, FN_TOUCH_AOF_BARRIER,
    };
    use super::super::publish::publication_request_fingerprint;
    use super::super::publish::test_support::{
        ScriptedTransport, Step, TEST_CH_META, array, bulk, durable, empty_hash, hint_published,
        meta_hash, publish_ok, refusal, unavailable, unit_ok,
    };
    use super::*;
    use crate::events::MetaEvent;
    use crate::redis_engine::keyspace::RedisKeyPrefix;
    use crate::shared_metadata::types::{EncodedEvent, EncodedEventBatch};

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

    fn request() -> PublishEventBatchRequest {
        let event = EncodedEvent {
            event: MetaEvent::RemoveAttr { ino: 60 },
            payload: b"p".to_vec(),
        };
        PublishEventBatchRequest {
            volume_id: 7,
            client_id: "client-slot:2".to_owned(),
            client_timestamp_ms: 1_000,
            fence: fence(),
            batches: vec![EncodedEventBatch {
                events: vec![event],
                payload_bytes: 1,
            }],
            retained_publication_digest: None,
            attachment_cut: None,
            payload_watermark: None,
        }
    }

    fn renew_ok() -> redis::Value {
        array(vec![
            bulk("ok"),
            redis::Value::Int(5),
            redis::Value::Int(3),
            redis::Value::Int(1_000),
            redis::Value::Int(61_000),
        ])
    }

    fn fcall(function: &'static str, reply: redis::Value, numlocal: i64) -> Step {
        Step::Fcall {
            function,
            reply: Ok((reply, durable(numlocal))),
        }
    }

    fn query(command: &'static str, reply: redis::Value) -> Step {
        Step::Query {
            command,
            reply: Ok(reply),
        }
    }

    fn head_steps(version: i64) -> Vec<Step> {
        vec![
            query("HGETALL", meta_hash(version, 0)),
            query("HGETALL", empty_hash()),
        ]
    }

    #[test]
    fn client_ack_parses_coherent_records_and_rejects_impossible_ranges() {
        assert_eq!(
            ClientAckRecord::parse("9:4:5:2"),
            Some(ClientAckRecord {
                last_acked_slot_seq: 9,
                first_batch_version: 4,
                last_batch_version: 5,
                batch_count: 2,
                request_fingerprint: None,
            })
        );
        assert_eq!(
            ClientAckRecord::parse("9:4:5:2:0123456789abcdef"),
            Some(ClientAckRecord {
                last_acked_slot_seq: 9,
                first_batch_version: 4,
                last_batch_version: 5,
                batch_count: 2,
                request_fingerprint: Some("0123456789abcdef".to_owned()),
            })
        );
        assert_eq!(ClientAckRecord::parse("9:4:5:2:BADHEX1234567890"), None);
        assert_eq!(ClientAckRecord::parse("9:4:5:2:short"), None);
        assert_eq!(
            ClientAckRecord::parse("0:0:0:0")
                .unwrap()
                .last_acked_slot_seq,
            0
        );
        for malformed in [
            "9:4:5",
            "9:4:5:2:1",
            "-9:4:5:2",
            "9::5:2",
            "",
            "9:4:5:x",
            "9:4:5:+2",
            "9:0:0:0",
            "9:0:0:0:0123456789abcdef",
            "0:1:1:1",
            "0:0:0:0:0123456789abcdef",
            "9:5:4:1",
            "9:4:6:2",
            "9:4:4:0",
        ] {
            assert_eq!(ClientAckRecord::parse(malformed), None, "{malformed}");
        }
    }

    #[test]
    fn receipt_parses_coherent_records_and_rejects_impossible_ranges() {
        assert_eq!(
            ReceiptRecord::parse("4:5:2"),
            Some(ReceiptRecord {
                first_batch_version: 4,
                last_batch_version: 5,
                batch_count: 2,
            })
        );
        for malformed in [
            "4:5", "4:5:2:9", "4:-5:2", "", "4::2", "0:0:0", "0:1:2", "5:4:1", "4:6:2", "4:4:0",
        ] {
            assert_eq!(ReceiptRecord::parse(malformed), None, "{malformed}");
        }
    }

    #[test]
    fn only_transport_unavailability_is_an_unknown_outcome() {
        assert!(is_unknown_outcome_error(
            &SharedMetadataError::Unavailable {
                operation: "publish_event_batch",
                detail: RedactedBackendMessage::new("connection reset"),
            }
        ));
        let definite = [
            SharedMetadataError::PublicationFenced(
                crate::shared_metadata::error::PublicationFenceReason::SessionFenceLost,
            ),
            SharedMetadataError::CasConflict {
                resource: "client_ack",
                expected: 1,
                found: 2,
            },
            SharedMetadataError::EventTooLarge {
                estimated: 2,
                limit: 1,
            },
            SharedMetadataError::Cancelled {
                operation: "publish_event_batch",
                cause: crate::shared_metadata::error::CancellationCause::Caller,
            },
            SharedMetadataError::LeaseLost {
                lease_kind: "client_slot",
                detail: RedactedBackendMessage::new("retired"),
            },
            SharedMetadataError::RepairRequired {
                detail: RedactedBackendMessage::new("broken"),
            },
            SharedMetadataError::Integrity {
                operation: "publish_event_batch",
                detail: RedactedBackendMessage::new("bad"),
            },
            SharedMetadataError::NotFound { resource: "volume" },
        ];
        for error in &definite {
            assert!(!is_unknown_outcome_error(error), "{error:?}");
        }
    }

    const SAMPLE_FP: &str = "0123456789abcdef";

    #[tokio::test]
    async fn malformed_expected_fingerprint_is_rejected_before_any_io() {
        let transport = ScriptedTransport::new(Vec::new());
        let err = reconcile_unknown_outcome(
            &transport,
            &keys(),
            identity(),
            "not-a-hex-fp",
            None,
            None,
            &RedisDiagnosticsRecorder::default(),
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, SharedMetadataError::Integrity { .. }));
    }

    #[tokio::test]
    async fn missing_ack_retires_the_slot() {
        let transport = ScriptedTransport::new(vec![
            Step::Reprove(RedisAdmission::ReadWrite),
            query("HGET", redis::Value::Nil),
        ]);
        let diagnostics = RedisDiagnosticsRecorder::default();
        let resolution = reconcile_unknown_outcome(
            &transport,
            &keys(),
            identity(),
            SAMPLE_FP,
            None,
            None,
            &diagnostics,
            &ctx(),
        )
        .await
        .unwrap();
        assert_eq!(
            resolution,
            UnknownOutcomeResolution::SlotRetiredQuarantineRequired { client_slot: SLOT }
        );
        assert_eq!(diagnostics.snapshot().slot_retired_errors, 1);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn malformed_ack_fails_closed() {
        let transport = ScriptedTransport::new(vec![
            Step::Reprove(RedisAdmission::ReadWrite),
            query("HGET", bulk("garbage")),
        ]);
        let resolution = reconcile_unknown_outcome(
            &transport,
            &keys(),
            identity(),
            SAMPLE_FP,
            None,
            None,
            &RedisDiagnosticsRecorder::default(),
            &ctx(),
        )
        .await
        .unwrap();
        assert!(matches!(
            resolution,
            UnknownOutcomeResolution::AmbiguousFailClosed { .. }
        ));
    }

    #[tokio::test]
    async fn read_only_admission_refuses_reconciliation() {
        let transport = ScriptedTransport::new(vec![Step::Reprove(RedisAdmission::ReadOnly {
            reason: "maxmemory-policy is not noeviction".to_owned(),
        })]);
        let error = reconcile_unknown_outcome(
            &transport,
            &keys(),
            identity(),
            SAMPLE_FP,
            None,
            None,
            &RedisDiagnosticsRecorder::default(),
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(matches!(
            error,
            SharedMetadataError::Storage {
                operation: "reconcile_unknown_outcome",
                ..
            }
        ));
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn ack_at_sequence_is_committed_and_durable_via_renew() {
        let mut steps = vec![
            Step::Reprove(RedisAdmission::ReadWrite),
            query("HGET", bulk(&format!("9:4:5:2:{SAMPLE_FP}"))),
            fcall(FN_RENEW_SESSION, renew_ok(), 4),
        ];
        steps.extend(head_steps(5));
        steps.push(hint_published(TEST_CH_META, r#"{"v":5}"#));
        let transport = ScriptedTransport::new(steps);
        let diagnostics = RedisDiagnosticsRecorder::default();
        let resolution = reconcile_unknown_outcome(
            &transport,
            &keys(),
            identity(),
            SAMPLE_FP,
            None,
            Some(&fence()),
            &diagnostics,
            &ctx(),
        )
        .await
        .unwrap();
        let UnknownOutcomeResolution::CommittedAndDurable {
            first_batch_version,
            last_batch_version,
            batch_count,
            waitaof_numlocal,
            head_state,
            slot_seq_acked,
            notify_failed,
        } = resolution
        else {
            panic!("expected a committed resolution");
        };
        assert!(slot_seq_acked);
        assert!(!notify_failed);
        assert_eq!(
            (first_batch_version, last_batch_version, batch_count),
            (4, 5, 2)
        );
        assert_eq!(waitaof_numlocal, 4);
        assert_eq!(head_state.head_version, 5);
        assert_eq!(
            diagnostics.snapshot().reconciliations_recovered_committed,
            1
        );
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn ack_at_same_sequence_without_fingerprint_or_receipt_fails_closed_as_ambiguous() {
        let transport = ScriptedTransport::new(vec![
            Step::Reprove(RedisAdmission::ReadWrite),
            query("HGET", bulk("9:4:5:2")),
        ]);
        let resolution = reconcile_unknown_outcome(
            &transport,
            &keys(),
            identity(),
            SAMPLE_FP,
            None,
            Some(&fence()),
            &RedisDiagnosticsRecorder::default(),
            &ctx(),
        )
        .await
        .unwrap();
        assert!(matches!(
            resolution,
            UnknownOutcomeResolution::AmbiguousFailClosed { .. }
        ));
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn ack_at_same_sequence_without_fingerprint_but_with_matching_receipt_is_committed() {
        let mut steps = vec![
            Step::Reprove(RedisAdmission::ReadWrite),
            query("HGET", bulk("9:4:5:2")),
            query("HGET", bulk("4:5:2")),
            fcall(FN_TOUCH_AOF_BARRIER, unit_ok(), 2),
        ];
        steps.extend(head_steps(5));
        steps.push(hint_published(TEST_CH_META, r#"{"v":5}"#));
        let transport = ScriptedTransport::new(steps);
        let resolution = reconcile_unknown_outcome(
            &transport,
            &keys(),
            identity(),
            SAMPLE_FP,
            Some([5; 32]),
            None,
            &RedisDiagnosticsRecorder::default(),
            &ctx(),
        )
        .await
        .unwrap();
        assert!(matches!(
            resolution,
            UnknownOutcomeResolution::CommittedAndDurable {
                first_batch_version: 4,
                last_batch_version: 5,
                batch_count: 2,
                slot_seq_acked: true,
                ..
            }
        ));
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn ack_past_sequence_prefers_matching_receipt_range() {
        let mut steps = vec![
            Step::Reprove(RedisAdmission::ReadWrite),
            query("HGET", bulk("11:7:8:2")),
            query("HGET", bulk("4:5:2")),
            fcall(FN_TOUCH_AOF_BARRIER, unit_ok(), 1),
        ];
        steps.extend(head_steps(8));
        // Head 8 may include a peer batch the barrier did not cover; the hint names
        // only this committed batch (last version 5).
        steps.push(hint_published(TEST_CH_META, r#"{"v":5}"#));
        let transport = ScriptedTransport::new(steps);
        let resolution = reconcile_unknown_outcome(
            &transport,
            &keys(),
            identity(),
            SAMPLE_FP,
            Some([1; 32]),
            None,
            &RedisDiagnosticsRecorder::default(),
            &ctx(),
        )
        .await
        .unwrap();
        assert!(matches!(
            resolution,
            UnknownOutcomeResolution::CommittedAndDurable {
                first_batch_version: 4,
                last_batch_version: 5,
                batch_count: 2,
                ..
            }
        ));
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn ack_fingerprint_mismatch_at_same_sequence_fails_closed_as_ambiguous() {
        let transport = ScriptedTransport::new(vec![
            Step::Reprove(RedisAdmission::ReadWrite),
            query("HGET", bulk(&format!("9:4:5:2:{SAMPLE_FP}"))),
        ]);
        let resolution = reconcile_unknown_outcome(
            &transport,
            &keys(),
            identity(),
            "fedcba9876543210",
            None,
            Some(&fence()),
            &RedisDiagnosticsRecorder::default(),
            &ctx(),
        )
        .await
        .unwrap();
        assert!(matches!(
            resolution,
            UnknownOutcomeResolution::AmbiguousFailClosed { .. }
        ));
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn ack_past_sequence_without_receipt_fails_closed_as_ambiguous() {
        let transport = ScriptedTransport::new(vec![
            Step::Reprove(RedisAdmission::ReadWrite),
            query("HGET", bulk("11:7:8:2")),
        ]);
        let resolution = reconcile_unknown_outcome(
            &transport,
            &keys(),
            identity(),
            SAMPLE_FP,
            None,
            Some(&fence()),
            &RedisDiagnosticsRecorder::default(),
            &ctx(),
        )
        .await
        .unwrap();
        assert!(matches!(
            resolution,
            UnknownOutcomeResolution::AmbiguousFailClosed { .. }
        ));
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn next_sequence_with_matching_receipt_is_committed() {
        let mut steps = vec![
            Step::Reprove(RedisAdmission::ReadWrite),
            query("HGET", bulk("8:1:3:3")),
            query("HGET", bulk("4:5:2")),
            fcall(FN_TOUCH_AOF_BARRIER, unit_ok(), 1),
        ];
        steps.extend(head_steps(5));
        steps.push(hint_published(TEST_CH_META, r#"{"v":5}"#));
        let transport = ScriptedTransport::new(steps);
        let diagnostics = RedisDiagnosticsRecorder::default();
        let resolution = reconcile_unknown_outcome(
            &transport,
            &keys(),
            identity(),
            SAMPLE_FP,
            Some([7; 32]),
            None,
            &diagnostics,
            &ctx(),
        )
        .await
        .unwrap();
        assert!(matches!(
            resolution,
            UnknownOutcomeResolution::CommittedAndDurable {
                first_batch_version: 4,
                last_batch_version: 5,
                ..
            }
        ));
        assert_eq!(
            diagnostics.snapshot().reconciliations_recovered_committed,
            1
        );
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn next_sequence_without_receipt_is_safe_to_republish() {
        let transport = ScriptedTransport::new(vec![
            Step::Reprove(RedisAdmission::ReadWrite),
            query("HGET", bulk("8:1:3:3")),
        ]);
        let diagnostics = RedisDiagnosticsRecorder::default();
        let resolution = reconcile_unknown_outcome(
            &transport,
            &keys(),
            identity(),
            SAMPLE_FP,
            None,
            None,
            &diagnostics,
            &ctx(),
        )
        .await
        .unwrap();
        assert_eq!(
            resolution,
            UnknownOutcomeResolution::NotCommittedSafeToRepublish {
                last_acked_slot_seq: 8
            }
        );
        assert_eq!(
            diagnostics.snapshot().reconciliations_recovered_committed,
            0
        );
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn next_sequence_with_absent_receipt_is_safe_to_republish() {
        let transport = ScriptedTransport::new(vec![
            Step::Reprove(RedisAdmission::ReadWrite),
            query("HGET", bulk("8:1:3:3")),
            query("HGET", redis::Value::Nil),
        ]);
        let resolution = reconcile_unknown_outcome(
            &transport,
            &keys(),
            identity(),
            SAMPLE_FP,
            Some([7; 32]),
            None,
            &RedisDiagnosticsRecorder::default(),
            &ctx(),
        )
        .await
        .unwrap();
        assert_eq!(
            resolution,
            UnknownOutcomeResolution::NotCommittedSafeToRepublish {
                last_acked_slot_seq: 8
            }
        );
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn sequence_gap_fails_closed() {
        let transport = ScriptedTransport::new(vec![
            Step::Reprove(RedisAdmission::ReadWrite),
            query("HGET", bulk("3:1:1:1")),
        ]);
        let resolution = reconcile_unknown_outcome(
            &transport,
            &keys(),
            identity(),
            SAMPLE_FP,
            None,
            None,
            &RedisDiagnosticsRecorder::default(),
            &ctx(),
        )
        .await
        .unwrap();
        assert!(matches!(
            resolution,
            UnknownOutcomeResolution::AmbiguousFailClosed { .. }
        ));
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn first_attempt_success_skips_reconciliation() {
        let transport = ScriptedTransport::new(vec![
            fcall(FN_PUBLISH_EVENT_BATCH, publish_ok(4, 6, 2, 80), 1),
            hint_published(TEST_CH_META, r#"{"v":6}"#),
        ]);
        let diagnostics = RedisDiagnosticsRecorder::default();
        let outcome = publish_event_batch_reconciled(
            &transport,
            &keys(),
            &request(),
            identity(),
            3,
            &diagnostics,
            &ctx(),
        )
        .await
        .unwrap();
        assert!(!outcome.reconciled);
        assert_eq!(outcome.response.last_batch_version, 6);
        assert_eq!(diagnostics.snapshot().reconciliations_attempted, 0);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn uncommitted_loss_republishes_with_same_request_and_identity() {
        let transport = ScriptedTransport::new(vec![
            Step::Fcall {
                function: FN_PUBLISH_EVENT_BATCH,
                reply: Err(unavailable()),
            },
            Step::Reprove(RedisAdmission::ReadWrite),
            query("HGET", bulk("8:1:3:3")),
            fcall(FN_PUBLISH_EVENT_BATCH, publish_ok(4, 4, 1, 50), 1),
            hint_published(TEST_CH_META, r#"{"v":4}"#),
        ]);
        let diagnostics = RedisDiagnosticsRecorder::default();
        let outcome = publish_event_batch_reconciled(
            &transport,
            &keys(),
            &request(),
            identity(),
            3,
            &diagnostics,
            &ctx(),
        )
        .await
        .unwrap();
        assert!(!outcome.reconciled);
        assert_eq!(outcome.first_batch_version, 4);
        let snapshot = diagnostics.snapshot();
        assert_eq!(snapshot.reconciliations_attempted, 1);
        assert_eq!(snapshot.reconciliations_republished, 1);
        assert_eq!(snapshot.publish_calls, 1);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn committed_loss_returns_deduplicated_outcome_without_rewriting() {
        let req = request();
        let fp = publication_request_fingerprint(&req);
        let mut steps = vec![
            Step::Fcall {
                function: FN_PUBLISH_EVENT_BATCH,
                reply: Err(unavailable()),
            },
            Step::Reprove(RedisAdmission::ReadWrite),
            query("HGET", bulk(&format!("9:4:5:2:{fp}"))),
            fcall(FN_RENEW_SESSION, renew_ok(), 3),
        ];
        steps.extend(head_steps(5));
        steps.push(hint_published(TEST_CH_META, r#"{"v":5}"#));
        let transport = ScriptedTransport::new(steps);
        let diagnostics = RedisDiagnosticsRecorder::default();
        let outcome = publish_event_batch_reconciled(
            &transport,
            &keys(),
            &req,
            identity(),
            3,
            &diagnostics,
            &ctx(),
        )
        .await
        .unwrap();
        assert!(outcome.reconciled);
        assert!(outcome.response.deduplicated);
        assert_eq!(outcome.response.last_batch_version, 5);
        assert_eq!(outcome.response.head_version, 5);
        assert_eq!(outcome.first_batch_version, 4);
        assert_eq!(outcome.batch_count, 2);
        assert_eq!(outcome.waitaof_numlocal, 3);
        assert_eq!(outcome.wire_bytes, 0);
        let snapshot = diagnostics.snapshot();
        assert_eq!(snapshot.reconciliations_attempted, 1);
        assert_eq!(snapshot.reconciliations_recovered_committed, 1);
        assert_eq!(snapshot.deduplicated_publishes, 1);
        assert_eq!(snapshot.publish_calls, 1);
        assert_eq!(snapshot.published_batches, 0);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn zero_budget_returns_original_unknown_outcome() {
        let transport = ScriptedTransport::new(vec![Step::Fcall {
            function: FN_PUBLISH_EVENT_BATCH,
            reply: Err(unavailable()),
        }]);
        let error = publish_event_batch_reconciled(
            &transport,
            &keys(),
            &request(),
            identity(),
            0,
            &RedisDiagnosticsRecorder::default(),
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, SharedMetadataError::Unavailable { .. }));
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn exhausted_budget_returns_last_unknown_outcome() {
        let transport = ScriptedTransport::new(vec![
            Step::Fcall {
                function: FN_PUBLISH_EVENT_BATCH,
                reply: Err(unavailable()),
            },
            Step::Reprove(RedisAdmission::ReadWrite),
            query("HGET", bulk("8:1:3:3")),
            Step::Fcall {
                function: FN_PUBLISH_EVENT_BATCH,
                reply: Err(unavailable()),
            },
        ]);
        let diagnostics = RedisDiagnosticsRecorder::default();
        let error = publish_event_batch_reconciled(
            &transport,
            &keys(),
            &request(),
            identity(),
            1,
            &diagnostics,
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, SharedMetadataError::Unavailable { .. }));
        let snapshot = diagnostics.snapshot();
        assert_eq!(snapshot.reconciliations_attempted, 1);
        assert_eq!(snapshot.reconciliations_republished, 1);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn definite_refusal_is_never_reconciled() {
        let transport = ScriptedTransport::new(vec![fcall(
            FN_PUBLISH_EVENT_BATCH,
            refusal("SESSION_FENCE_LOST", &[]),
            1,
        )]);
        let error = publish_event_batch_reconciled(
            &transport,
            &keys(),
            &request(),
            identity(),
            3,
            &RedisDiagnosticsRecorder::default(),
            &ctx(),
        )
        .await
        .unwrap_err();
        assert_eq!(
            error,
            SharedMetadataError::PublicationFenced(
                crate::shared_metadata::error::PublicationFenceReason::SessionFenceLost
            )
        );
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn retired_slot_surfaces_as_lease_loss() {
        let transport = ScriptedTransport::new(vec![
            Step::Fcall {
                function: FN_PUBLISH_EVENT_BATCH,
                reply: Err(unavailable()),
            },
            Step::Reprove(RedisAdmission::ReadWrite),
            query("HGET", redis::Value::Nil),
        ]);
        let diagnostics = RedisDiagnosticsRecorder::default();
        let error = publish_event_batch_reconciled(
            &transport,
            &keys(),
            &request(),
            identity(),
            3,
            &diagnostics,
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(matches!(
            error,
            SharedMetadataError::LeaseLost {
                lease_kind: "client_slot",
                ..
            }
        ));
        assert_eq!(diagnostics.snapshot().slot_retired_errors, 1);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn ambiguous_state_surfaces_as_repair_required() {
        let transport = ScriptedTransport::new(vec![
            Step::Fcall {
                function: FN_PUBLISH_EVENT_BATCH,
                reply: Err(unavailable()),
            },
            Step::Reprove(RedisAdmission::ReadWrite),
            query("HGET", bulk("3:1:1:1")),
        ]);
        let error = publish_event_batch_reconciled(
            &transport,
            &keys(),
            &request(),
            identity(),
            3,
            &RedisDiagnosticsRecorder::default(),
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, SharedMetadataError::RepairRequired { .. }));
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn cancelled_context_stops_before_any_command() {
        let transport = ScriptedTransport::new(Vec::new());
        let token = CancellationToken::new();
        token.cancel();
        let cancelled = RemoteCallContext::with_timeout(Duration::from_secs(30), token);
        let error = publish_event_batch_reconciled(
            &transport,
            &keys(),
            &request(),
            identity(),
            3,
            &RedisDiagnosticsRecorder::default(),
            &cancelled,
        )
        .await
        .unwrap_err();
        assert!(matches!(error, SharedMetadataError::Cancelled { .. }));
    }

    #[tokio::test]
    async fn barrier_touch_path_is_used_without_session_hint() {
        let mut steps = vec![
            Step::Reprove(RedisAdmission::ReadWrite),
            query("HGET", bulk(&format!("9:4:5:2:{SAMPLE_FP}"))),
            fcall(FN_TOUCH_AOF_BARRIER, unit_ok(), 5),
        ];
        steps.extend(head_steps(5));
        steps.push(hint_published(TEST_CH_META, r#"{"v":5}"#));
        let transport = ScriptedTransport::new(steps);
        let resolution = reconcile_unknown_outcome(
            &transport,
            &keys(),
            identity(),
            SAMPLE_FP,
            None,
            None,
            &RedisDiagnosticsRecorder::default(),
            &ctx(),
        )
        .await
        .unwrap();
        assert!(matches!(
            resolution,
            UnknownOutcomeResolution::CommittedAndDurable {
                waitaof_numlocal: 5,
                ..
            }
        ));
        assert_eq!(transport.remaining(), 0);
    }
}
