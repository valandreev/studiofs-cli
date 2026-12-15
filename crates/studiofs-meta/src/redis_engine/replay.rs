//! Bounded, ordered event replay and head-state reads for the Redis metadata
//! engine (SFS-1043).
//!
//! [`read_event_page`](crate::redis_engine::replay::read_event_page) plans the exact batch range it may return from
//! `events:idx` before any stream payload is read, fetches that range with
//! chunked `XRANGE`, and verifies dense ordering. A failed verification re-reads
//! the prune floor to choose between `RebootstrapRequired` and `ReplayGap`.
//! Reads touch only Redis; PostgreSQL never enters this path.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::collections::HashMap;
use std::time::Instant;

use crate::MetaError;
use crate::events::kind_for_wire_tag;
use crate::shared_metadata::error::{
    RedactedBackendMessage, SharedMetadataError, SharedMetadataResult,
};
use crate::shared_metadata::types::{
    RemoteCallContext, ReplayPage, ReplayPageRequest, ReplayedEventRow, VolumeHeadState,
};
use crate::volume_protocol::VolumeProtocol;

use super::diagnostics::{RedisDiagnosticsRecorder, RedisReplayPageMetrics};
use super::keyspace::VolumeKeys;
use super::transport::{RedisCommandTransport, map_transport_error};
use super::wire_bytes::{
    BatchIndexEntry, MAX_XRANGE_COUNT, REPLAY_MAX_BATCHES_PER_PAGE, REPLAY_MAX_BYTES_PER_PAGE,
    REPLAY_MAX_EVENTS_PER_PAGE, resp_array_header_len, stream_entry_wire_bytes,
};

const READ_HEAD_OPERATION: &str = "redis_read_head_state";
const READ_PAGE_OPERATION: &str = "redis_read_event_page";
const STREAM_FIELDS_PER_ENTRY: usize = 7;

/// Reads the volume head, prune floor, checkpoint, and protocol policy.
///
/// `HGETALL meta` and `HGETALL proto` run as two round trips, so a cutover
/// between them surfaces as a retryable [`SharedMetadataError::Unavailable`].
///
/// # Errors
///
/// - [`SharedMetadataError::NotFound`] when the `meta` hash is absent.
/// - [`SharedMetadataError::Integrity`] for missing or malformed fields.
/// - [`SharedMetadataError::UpgradeRequired`] or
///   [`SharedMetadataError::RepairRequired`] for an undecodable policy.
/// - Transport errors mapped through [`map_transport_error`].
pub async fn read_head_state(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<VolumeHeadState> {
    let meta_fields = read_hash(transport, &keys.meta, READ_HEAD_OPERATION, ctx).await?;
    if meta_fields.is_empty() {
        return Err(SharedMetadataError::NotFound {
            resource: "redis volume metadata",
        });
    }
    let meta = parse_meta_head(&meta_fields, READ_HEAD_OPERATION)?;
    crate::check_volume_format(meta.metadata_format_version)
        .map_err(|error| protocol_error(READ_HEAD_OPERATION, error))?;
    let proto_fields = read_hash(transport, &keys.proto, READ_HEAD_OPERATION, ctx).await?;
    let policy = if let Some(policy) = parse_policy(&proto_fields, READ_HEAD_OPERATION)? {
        check_policy_mirror(&meta_fields, &policy)?;
        policy
    } else {
        // 0.2.7/8 did not materialize proto before the first activation.
        if meta.metadata_format_version != 7
            || meta_field(&meta_fields, "publication_epoch", READ_HEAD_OPERATION)? != "0"
            || meta_field(&meta_fields, "write_requirement", READ_HEAD_OPERATION)? != "1"
        {
            return Err(SharedMetadataError::ProtocolRejected(
                crate::volume_protocol::ProtocolRejection::Missing,
            ));
        }
        VolumeProtocol {
            epoch: 0,
            ..VolumeProtocol::baseline_for(crate::schema::MetadataBackend::RedisCompatible)
        }
    };
    let checkpoint_age_ms = match meta.checkpoint_published_at_ms {
        Some(published_at_ms) => server_now_ms(transport, ctx)
            .await?
            .saturating_sub(published_at_ms)
            .max(0),
        None => 0,
    };
    Ok(VolumeHeadState {
        metadata_format_version: meta.metadata_format_version,
        head_version: meta.head_version,
        checkpoint_version: meta.checkpoint_version,
        checkpoint_published: meta.checkpoint_published,
        // Volume init stages `format_info` before it commits `meta`, so a
        // present `meta` hash (checked above) implies `format_info` exists.
        format_info_present: true,
        event_log_prune_floor: meta.event_log_prune_floor,
        total_event_payload_bytes: meta.total_event_payload_bytes,
        checkpoint_total_event_bytes: meta.checkpoint_total_event_bytes,
        checkpoint_age_ms,
        policy: Some(policy),
    })
}

/// Reads one bounded, complete-batch replay page after `request.after_version`.
///
/// The page never splits a batch. Its planned wire size, including the outer
/// array header, stays within the caller's byte cap and the protocol's
/// `8 MiB` ceiling; its event count stays within `4,096`.
///
/// # Errors
///
/// - [`SharedMetadataError::Storage`] for a negative cursor or a zero cap.
/// - [`SharedMetadataError::RebootstrapRequired`] when `after_version` is below
///   the durable prune floor, including after a concurrent prune.
/// - [`SharedMetadataError::ReplayGap`] when a planned version is missing while
///   the prune floor has not passed `after_version`.
/// - [`SharedMetadataError::EventTooLarge`] when the first batch alone exceeds a
///   cap.
/// - [`SharedMetadataError::Integrity`] for malformed index or stream data.
pub async fn read_event_page(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    request: &ReplayPageRequest,
    diagnostics: &RedisDiagnosticsRecorder,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<ReplayPage> {
    let started = Instant::now();
    validate_page_request(request)?;
    let meta_fields = read_hash(transport, &keys.meta, READ_PAGE_OPERATION, ctx).await?;
    if meta_fields.is_empty() {
        return Err(SharedMetadataError::NotFound {
            resource: "redis volume metadata",
        });
    }
    let meta = parse_meta_head(&meta_fields, READ_PAGE_OPERATION)?;
    if request.after_version < meta.event_log_prune_floor {
        diagnostics.record_rebootstrap_required();
        return Err(rebootstrap_required(
            request,
            meta.event_log_prune_floor,
            meta.checkpoint_version,
        ));
    }
    let effective_target = request.target_version.min(meta.head_version);
    if request.after_version >= effective_target {
        diagnostics.record_replay_page(RedisReplayPageMetrics {
            first_batch_version: None,
            last_batch_version: None,
            batch_count: 0,
            event_count: 0,
            planned_wire_bytes: 0,
            actual_response_bytes: 0,
            xrange_chunks: 0,
            has_more: false,
            oversized: false,
            duration_us: elapsed_us(started),
        });
        return Ok(ReplayPage {
            rows: Vec::new(),
            first_batch_version: None,
            last_batch_version: None,
            batch_count: 0,
            response_bytes: 0,
            has_more: false,
            oversized: false,
            event_log_prune_floor: meta.event_log_prune_floor,
            checkpoint_version: meta.checkpoint_version,
        });
    }

    let caps = ReplayCaps::for_request(request);
    let plan_start = request.after_version + 1;
    let plan_end = effective_target.min(
        request
            .after_version
            .saturating_add(i64_saturating(caps.max_batches)),
    );
    let window_len = usize::try_from(plan_end - plan_start + 1).unwrap_or(usize::MAX);
    let window = fetch_index_window(transport, keys, plan_start, window_len, ctx).await?;
    let plan = match plan_replay_range(plan_start, &window, caps)? {
        PlanOutcome::Planned(plan) => plan,
        PlanOutcome::MissingIndex { version } => {
            return Err(classify_race(
                transport,
                keys,
                request,
                meta.checkpoint_version,
                version,
                diagnostics,
                ctx,
            )
            .await?);
        }
    };

    let (rows, entry_bytes, xrange_chunks) = fetch_planned_rows(
        transport,
        keys,
        plan_start,
        plan.page_end,
        plan.event_count,
        ctx,
    )
    .await?;
    if let SequenceCheck::Incomplete {
        first_missing_or_seen,
    } = verify_replayed_stream_entries(plan_start, &plan.indexes, &rows)?
    {
        return Err(classify_race(
            transport,
            keys,
            request,
            meta.checkpoint_version,
            first_missing_or_seen,
            diagnostics,
            ctx,
        )
        .await?);
    }

    let event_count = rows.len();
    let actual_response_bytes = entry_bytes.saturating_add(resp_array_header_len(event_count));
    if actual_response_bytes != plan.planned_wire_bytes {
        return Err(integrity(
            READ_PAGE_OPERATION,
            "events:idx wire size disagrees with stream payload",
        ));
    }
    let batch_count = plan.indexes.len();
    let has_more = plan.page_end < effective_target;
    diagnostics.record_replay_page(RedisReplayPageMetrics {
        first_batch_version: Some(plan_start),
        last_batch_version: Some(plan.page_end),
        batch_count,
        event_count,
        planned_wire_bytes: plan.planned_wire_bytes,
        actual_response_bytes,
        xrange_chunks,
        has_more,
        oversized: false,
        duration_us: elapsed_us(started),
    });
    Ok(ReplayPage {
        rows,
        first_batch_version: Some(plan_start),
        last_batch_version: Some(plan.page_end),
        batch_count,
        response_bytes: actual_response_bytes,
        has_more,
        oversized: false,
        event_log_prune_floor: meta.event_log_prune_floor,
        checkpoint_version: meta.checkpoint_version,
    })
}

/// Effective per-page caps: caller caps clamped to protocol hard ceilings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReplayCaps {
    max_batches: usize,
    max_bytes: usize,
    max_events: usize,
}

impl ReplayCaps {
    fn for_request(request: &ReplayPageRequest) -> Self {
        Self {
            max_batches: request.max_batches.min(REPLAY_MAX_BATCHES_PER_PAGE),
            max_bytes: request.max_response_bytes.min(REPLAY_MAX_BYTES_PER_PAGE),
            max_events: REPLAY_MAX_EVENTS_PER_PAGE,
        }
    }
}

/// A planned page: the exact batch range and its predicted wire size.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ReplayPlan {
    page_end: i64,
    event_count: usize,
    planned_wire_bytes: usize,
    indexes: Vec<BatchIndexEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum PlanOutcome {
    Planned(ReplayPlan),
    MissingIndex { version: i64 },
}

/// Plans the longest prefix of `window` that fits `caps`.
///
/// `window[i]` is the raw `events:idx` value for version `plan_start + i`, or
/// `None` when the index has no entry for that version.
fn plan_replay_range(
    plan_start: i64,
    window: &[Option<String>],
    caps: ReplayCaps,
) -> SharedMetadataResult<PlanOutcome> {
    let mut indexes = Vec::new();
    let mut event_count = 0_usize;
    let mut entry_bytes = 0_usize;
    for (offset, slot) in window.iter().enumerate() {
        if indexes.len() >= caps.max_batches {
            break;
        }
        let version = plan_start.saturating_add(i64_saturating(offset));
        let Some(text) = slot else {
            return Ok(PlanOutcome::MissingIndex { version });
        };
        let entry = BatchIndexEntry::parse(text)
            .filter(|entry| entry.event_count > 0)
            .ok_or_else(|| integrity(READ_PAGE_OPERATION, "malformed events:idx entry"))?;
        let next_events = event_count.saturating_add(usize_from_u32(entry.event_count));
        let next_entry_bytes = entry_bytes.saturating_add(usize_from_u32(entry.wire_bytes));
        let next_total = next_entry_bytes.saturating_add(resp_array_header_len(next_events));
        if next_total > caps.max_bytes || next_events > caps.max_events {
            if indexes.is_empty() {
                let (estimated, limit) = if next_total > caps.max_bytes {
                    (i64_saturating(next_total), i64_saturating(caps.max_bytes))
                } else {
                    (
                        i64::from(entry.event_count),
                        i64_saturating(caps.max_events),
                    )
                };
                return Err(SharedMetadataError::EventTooLarge { estimated, limit });
            }
            break;
        }
        event_count = next_events;
        entry_bytes = next_entry_bytes;
        indexes.push(entry);
    }
    if indexes.is_empty() {
        return Err(integrity(READ_PAGE_OPERATION, "empty replay plan window"));
    }
    let page_end = plan_start.saturating_add(i64_saturating(indexes.len() - 1));
    Ok(PlanOutcome::Planned(ReplayPlan {
        page_end,
        event_count,
        planned_wire_bytes: entry_bytes.saturating_add(resp_array_header_len(event_count)),
        indexes,
    }))
}

/// Result of checking a fetched range against its planned index entries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SequenceCheck {
    Complete,
    /// A version is missing, truncated, or absent from the page; the value is
    /// the first version at which the sequence broke.
    Incomplete {
        first_missing_or_seen: i64,
    },
}

/// Verifies dense ordering: every planned version present, every batch
/// complete with sequences `1..=event_count`, and nothing outside the plan.
fn verify_replayed_stream_entries(
    plan_start: i64,
    indexes: &[BatchIndexEntry],
    rows: &[ReplayedEventRow],
) -> SharedMetadataResult<SequenceCheck> {
    let mut cursor = 0_usize;
    for (offset, entry) in indexes.iter().enumerate() {
        let version = plan_start.saturating_add(i64_saturating(offset));
        let expected = i64::from(entry.event_count);
        if rows
            .get(cursor)
            .is_some_and(|row| row.batch_version < version)
        {
            return Err(integrity(
                READ_PAGE_OPERATION,
                "replay rows are out of version order",
            ));
        }
        let mut seen = 0_i64;
        while let Some(row) = rows.get(cursor).filter(|row| row.batch_version == version) {
            seen += 1;
            if row.seq_id > expected {
                return Err(integrity(
                    READ_PAGE_OPERATION,
                    "replay row sequence exceeds indexed count",
                ));
            }
            if row.seq_id != seen {
                if row.seq_id > seen {
                    return Ok(SequenceCheck::Incomplete {
                        first_missing_or_seen: version,
                    });
                }
                return Err(integrity(
                    READ_PAGE_OPERATION,
                    "replay row sequence is duplicated or out of order",
                ));
            }
            cursor += 1;
        }
        if seen != expected {
            return Ok(SequenceCheck::Incomplete {
                first_missing_or_seen: version,
            });
        }
    }
    if cursor != rows.len() {
        return Err(integrity(
            READ_PAGE_OPERATION,
            "replay rows lie outside the planned range",
        ));
    }
    Ok(SequenceCheck::Complete)
}

/// Fetches the planned range with chunked `XRANGE`. Returns the rows, the sum
/// of their exact wire bytes, and the number of `XRANGE` calls issued.
async fn fetch_planned_rows(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    plan_start: i64,
    page_end: i64,
    expected_events: usize,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<(Vec<ReplayedEventRow>, usize, usize)> {
    let end = format!("{page_end}-{}", u64::MAX);
    let mut start = format!("{plan_start}-0");
    let mut rows: Vec<ReplayedEventRow> = Vec::new();
    let mut entry_bytes = 0_usize;
    let mut chunks = 0_usize;
    loop {
        let mut cmd = redis::cmd("XRANGE");
        cmd.arg(&keys.events)
            .arg(&start)
            .arg(&end)
            .arg("COUNT")
            .arg(MAX_XRANGE_COUNT);
        let value = query_raw(transport, &cmd, READ_PAGE_OPERATION, ctx).await?;
        chunks += 1;
        let redis::Value::Array(items) = value else {
            return Err(integrity(
                READ_PAGE_OPERATION,
                "XRANGE reply is not an array",
            ));
        };
        let returned = items.len();
        for item in &items {
            let parsed = parse_stream_entry(item)?;
            entry_bytes = entry_bytes.saturating_add(parsed.wire_bytes);
            rows.push(parsed.row);
        }
        if rows.len() > expected_events {
            return Err(integrity(
                READ_PAGE_OPERATION,
                "XRANGE returned more events than planned",
            ));
        }
        if returned < MAX_XRANGE_COUNT {
            break;
        }
        let Some(last) = rows.last() else {
            break;
        };
        start = format!("({}-{}", last.batch_version, last.seq_id);
    }
    Ok((rows, entry_bytes, chunks))
}

/// A decoded stream entry and its exact RESP wire size.
struct ParsedStreamEntry {
    row: ReplayedEventRow,
    wire_bytes: usize,
}

/// Parses one `XRANGE` entry: `[id, [bv, bid, et, ep, cid, cts, len]]`.
///
/// `ep` stays raw bytes. Unknown event tags become `unknown_tag_<n>` so older
/// readers do not fail on newer events.
fn parse_stream_entry(value: &redis::Value) -> SharedMetadataResult<ParsedStreamEntry> {
    let redis::Value::Array(parts) = value else {
        return Err(integrity(
            READ_PAGE_OPERATION,
            "stream entry is not an array",
        ));
    };
    let [id_value, fields_value] = parts.as_slice() else {
        return Err(integrity(
            READ_PAGE_OPERATION,
            "stream entry shape is invalid",
        ));
    };
    let id = bulk_text(id_value, READ_PAGE_OPERATION)?;
    let (id_bv_text, id_seq_text) = id
        .split_once('-')
        .ok_or_else(|| integrity(READ_PAGE_OPERATION, "stream id is malformed"))?;
    let id_bv: i64 = parse_field(id_bv_text, READ_PAGE_OPERATION)?;
    let id_seq: i64 = parse_field(id_seq_text, READ_PAGE_OPERATION)?;
    if id_seq < 1 {
        return Err(integrity(
            READ_PAGE_OPERATION,
            "stream sequence must start at 1",
        ));
    }
    let redis::Value::Array(flat) = fields_value else {
        return Err(integrity(
            READ_PAGE_OPERATION,
            "stream fields are not an array",
        ));
    };
    if flat.len() != STREAM_FIELDS_PER_ENTRY * 2 {
        return Err(integrity(
            READ_PAGE_OPERATION,
            "stream entry field count is invalid",
        ));
    }
    let mut named: HashMap<&[u8], &redis::Value> = HashMap::with_capacity(STREAM_FIELDS_PER_ENTRY);
    // The field count was checked above, so every element belongs to a pair.
    let (pairs, _) = flat.as_chunks::<2>();
    for pair in pairs {
        let name = bulk_bytes(&pair[0], READ_PAGE_OPERATION)?;
        if !matches!(
            name,
            b"bv" | b"bid" | b"et" | b"ep" | b"cid" | b"cts" | b"len"
        ) {
            return Err(integrity(READ_PAGE_OPERATION, "unknown stream field"));
        }
        if named.insert(name, &pair[1]).is_some() {
            return Err(integrity(READ_PAGE_OPERATION, "duplicate stream field"));
        }
    }

    let bv: i64 = parse_field(
        &bulk_text(stream_field(&named, b"bv")?, READ_PAGE_OPERATION)?,
        READ_PAGE_OPERATION,
    )?;
    if bv != id_bv {
        return Err(integrity(
            READ_PAGE_OPERATION,
            "stream batch field disagrees with its id",
        ));
    }
    let bid = bulk_text(stream_field(&named, b"bid")?, READ_PAGE_OPERATION)?;
    let event_tag: u16 = parse_field(
        &bulk_text(stream_field(&named, b"et")?, READ_PAGE_OPERATION)?,
        READ_PAGE_OPERATION,
    )?;
    let payload = bulk_bytes(stream_field(&named, b"ep")?, READ_PAGE_OPERATION)?;
    let client_id = bulk_text(stream_field(&named, b"cid")?, READ_PAGE_OPERATION)?;
    let client_timestamp_ms: i64 = parse_field(
        &bulk_text(stream_field(&named, b"cts")?, READ_PAGE_OPERATION)?,
        READ_PAGE_OPERATION,
    )?;
    let len: usize = parse_field(
        &bulk_text(stream_field(&named, b"len")?, READ_PAGE_OPERATION)?,
        READ_PAGE_OPERATION,
    )?;
    if len != payload.len() {
        return Err(integrity(
            READ_PAGE_OPERATION,
            "stream payload length field disagrees with payload",
        ));
    }
    let seq = usize::try_from(id_seq).unwrap_or(usize::MAX);
    let wire_bytes = stream_entry_wire_bytes(
        id_bv,
        seq,
        &bid,
        event_tag,
        payload.len(),
        client_id.len(),
        client_timestamp_ms,
    );
    let event_type = kind_for_wire_tag(event_tag)
        .map_or_else(|| format!("unknown_tag_{event_tag}"), str::to_owned);
    Ok(ParsedStreamEntry {
        row: ReplayedEventRow {
            batch_version: id_bv,
            seq_id: id_seq,
            event_type,
            event_payload: payload.to_vec(),
            client_id,
            client_timestamp: Some(client_timestamp_ms),
        },
        wire_bytes,
    })
}

fn stream_field<'a>(
    named: &HashMap<&[u8], &'a redis::Value>,
    name: &[u8],
) -> SharedMetadataResult<&'a redis::Value> {
    named
        .get(name)
        .copied()
        .ok_or_else(|| integrity(READ_PAGE_OPERATION, "stream field missing"))
}

/// Re-reads the prune floor after a missing or incomplete range and classifies
/// the failure. Returns `RebootstrapRequired` if the cursor fell below the
/// floor, otherwise `ReplayGap`.
async fn classify_race(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    request: &ReplayPageRequest,
    checkpoint_version: i64,
    first_missing: i64,
    diagnostics: &RedisDiagnosticsRecorder,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<SharedMetadataError> {
    let fresh_floor = read_prune_floor(transport, keys, ctx).await?;
    if request.after_version < fresh_floor {
        diagnostics.record_rebootstrap_required();
        return Ok(rebootstrap_required(
            request,
            fresh_floor,
            checkpoint_version,
        ));
    }
    diagnostics.record_replay_gap();
    Ok(SharedMetadataError::ReplayGap {
        local_version: request.after_version,
        first_available_version: first_missing,
        target_version: request.target_version,
    })
}

fn rebootstrap_required(
    request: &ReplayPageRequest,
    retained_floor: i64,
    checkpoint_version: i64,
) -> SharedMetadataError {
    SharedMetadataError::RebootstrapRequired {
        local_version: request.after_version,
        retained_floor,
        checkpoint_version,
        target_version: request.target_version,
    }
}

fn validate_page_request(request: &ReplayPageRequest) -> SharedMetadataResult<()> {
    if request.after_version < 0
        || request.target_version < 0
        || request.max_batches == 0
        || request.max_response_bytes == 0
    {
        return Err(SharedMetadataError::Storage {
            operation: READ_PAGE_OPERATION,
            detail: RedactedBackendMessage::new("invalid replay page request"),
        });
    }
    Ok(())
}

/// Reads `HMGET events:idx <plan_start> ... ` for `window_len` consecutive versions.
async fn fetch_index_window(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    plan_start: i64,
    window_len: usize,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<Vec<Option<String>>> {
    let mut cmd = redis::cmd("HMGET");
    cmd.arg(&keys.events_idx);
    for offset in 0..window_len {
        cmd.arg(plan_start.saturating_add(i64_saturating(offset)));
    }
    let value = query_raw(transport, &cmd, READ_PAGE_OPERATION, ctx).await?;
    let redis::Value::Array(items) = value else {
        return Err(integrity(
            READ_PAGE_OPERATION,
            "HMGET reply is not an array",
        ));
    };
    if items.len() != window_len {
        return Err(integrity(
            READ_PAGE_OPERATION,
            "HMGET reply length mismatch",
        ));
    }
    items
        .iter()
        .map(|item| match item {
            redis::Value::Nil => Ok(None),
            other => bulk_text(other, READ_PAGE_OPERATION).map(Some),
        })
        .collect()
}

async fn read_prune_floor(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<i64> {
    let mut cmd = redis::cmd("HGET");
    cmd.arg(&keys.meta).arg("event_log_prune_floor");
    let value = query_raw(transport, &cmd, READ_PAGE_OPERATION, ctx).await?;
    parse_nonnegative(
        &bulk_text(&value, READ_PAGE_OPERATION)?,
        READ_PAGE_OPERATION,
    )
}

async fn read_hash(
    transport: &dyn RedisCommandTransport,
    key: &str,
    operation: &'static str,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<HashMap<String, String>> {
    let mut cmd = redis::cmd("HGETALL");
    cmd.arg(key);
    let value = query_raw(transport, &cmd, operation, ctx).await?;
    parse_hash(value, operation)
}

/// Current Redis server time in milliseconds, from `TIME`.
async fn server_now_ms(
    transport: &dyn RedisCommandTransport,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<i64> {
    let value = query_raw(transport, &redis::cmd("TIME"), READ_HEAD_OPERATION, ctx).await?;
    let redis::Value::Array(parts) = &value else {
        return Err(integrity(READ_HEAD_OPERATION, "TIME reply is not an array"));
    };
    let [seconds, micros] = parts.as_slice() else {
        return Err(integrity(
            READ_HEAD_OPERATION,
            "TIME reply shape is invalid",
        ));
    };
    let seconds: i64 = parse_field(
        &bulk_text(seconds, READ_HEAD_OPERATION)?,
        READ_HEAD_OPERATION,
    )?;
    let micros: i64 = parse_field(
        &bulk_text(micros, READ_HEAD_OPERATION)?,
        READ_HEAD_OPERATION,
    )?;
    seconds
        .checked_mul(1000)
        .and_then(|millis| millis.checked_add(micros / 1000))
        .ok_or_else(|| integrity(READ_HEAD_OPERATION, "server time overflows"))
}

/// Runs a read-only command and returns its raw reply, after the deadline and
/// cancellation check, with transport errors mapped to typed categories.
async fn query_raw(
    transport: &dyn RedisCommandTransport,
    cmd: &redis::Cmd,
    operation: &'static str,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<redis::Value> {
    ctx.check(operation)?;
    transport
        .query_value(cmd, ctx)
        .await
        .map_err(|error| map_transport_error(operation, error, ctx))
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct MetaHead {
    metadata_format_version: u16,
    head_version: i64,
    checkpoint_version: i64,
    checkpoint_published: bool,
    event_log_prune_floor: i64,
    total_event_payload_bytes: i64,
    checkpoint_total_event_bytes: i64,
    checkpoint_published_at_ms: Option<i64>,
}

fn parse_meta_head(
    fields: &HashMap<String, String>,
    operation: &'static str,
) -> SharedMetadataResult<MetaHead> {
    let checkpoint_published = match meta_field(fields, "checkpoint_publication_state", operation)?
    {
        "published" => true,
        "pending" => false,
        _ => {
            return Err(integrity(operation, "unknown checkpoint publication state"));
        }
    };
    Ok(MetaHead {
        metadata_format_version: parse_field(
            meta_field(fields, "metadata_format_version", operation)?,
            operation,
        )?,
        head_version: parse_nonnegative(meta_field(fields, "version", operation)?, operation)?,
        checkpoint_version: parse_nonnegative(
            meta_field(fields, "checkpoint_version", operation)?,
            operation,
        )?,
        checkpoint_published,
        event_log_prune_floor: parse_nonnegative(
            meta_field(fields, "event_log_prune_floor", operation)?,
            operation,
        )?,
        total_event_payload_bytes: parse_nonnegative(
            meta_field(fields, "total_event_payload_bytes", operation)?,
            operation,
        )?,
        checkpoint_total_event_bytes: parse_nonnegative(
            meta_field(fields, "checkpoint_total_event_bytes", operation)?,
            operation,
        )?,
        checkpoint_published_at_ms: fields
            .get("checkpoint_published_at_ms")
            .map(|text| parse_nonnegative(text, operation))
            .transpose()?,
    })
}

/// Decodes the `proto` hash. An absent hash means no policy has been adopted.
fn parse_policy(
    fields: &HashMap<String, String>,
    operation: &'static str,
) -> SharedMetadataResult<Option<VolumeProtocol>> {
    if fields.is_empty() {
        return Ok(None);
    }
    let epoch = parse_nonnegative(meta_field(fields, "policy_epoch", operation)?, operation)?;
    let write_requirement: u16 = parse_field(
        meta_field(fields, "write_requirement", operation)?,
        operation,
    )?;
    let write_requirement = i16::try_from(write_requirement)
        .map_err(|_| integrity(operation, "write requirement is out of range"))?;
    let requirements = meta_field(fields, "requirements_json", operation)?;
    VolumeProtocol::decode(epoch, write_requirement, requirements)
        .map(Some)
        .map_err(|error| protocol_error(operation, error))
}

/// Rejects a head read whose `meta` mirror disagrees with `proto`, which means
/// a cutover landed between the two reads. The caller may retry.
fn check_policy_mirror(
    meta_fields: &HashMap<String, String>,
    policy: &VolumeProtocol,
) -> SharedMetadataResult<()> {
    let publication_epoch: u64 = parse_field(
        meta_field(meta_fields, "publication_epoch", READ_HEAD_OPERATION)?,
        READ_HEAD_OPERATION,
    )?;
    let write_requirement: u16 = parse_field(
        meta_field(meta_fields, "write_requirement", READ_HEAD_OPERATION)?,
        READ_HEAD_OPERATION,
    )?;
    if publication_epoch != policy.epoch || write_requirement != policy.write_requirement {
        return Err(SharedMetadataError::Unavailable {
            operation: READ_HEAD_OPERATION,
            detail: RedactedBackendMessage::new("volume protocol changed during head read"),
        });
    }
    Ok(())
}

fn protocol_error(operation: &'static str, error: MetaError) -> SharedMetadataError {
    match error {
        MetaError::NeedsMigration { found } => SharedMetadataError::NeedsMigration { found },
        MetaError::UnsupportedFormatVersion { found, expected } => {
            SharedMetadataError::PublicationFenced(
                crate::shared_metadata::error::PublicationFenceReason::FormatMismatch {
                    found,
                    expected,
                },
            )
        }
        MetaError::UpgradeRequired { reason } => SharedMetadataError::UpgradeRequired { reason },
        MetaError::RepairRequired(detail) => SharedMetadataError::RepairRequired {
            detail: RedactedBackendMessage::new(detail),
        },
        other => integrity(operation, &other.to_string()),
    }
}

fn parse_hash(
    value: redis::Value,
    operation: &'static str,
) -> SharedMetadataResult<HashMap<String, String>> {
    let flat = match value {
        redis::Value::Nil => Vec::new(),
        redis::Value::Array(items) => items,
        redis::Value::Map(pairs) => pairs
            .into_iter()
            .flat_map(|(name, value)| [name, value])
            .collect(),
        _ => return Err(integrity(operation, "unexpected hash reply type")),
    };
    let (pairs, remainder) = flat.as_chunks::<2>();
    if !remainder.is_empty() {
        return Err(integrity(operation, "hash reply has an odd element count"));
    }
    let mut fields = HashMap::with_capacity(pairs.len());
    for pair in pairs {
        fields.insert(
            bulk_text(&pair[0], operation)?,
            bulk_text(&pair[1], operation)?,
        );
    }
    Ok(fields)
}

fn meta_field<'a>(
    fields: &'a HashMap<String, String>,
    name: &str,
    operation: &'static str,
) -> SharedMetadataResult<&'a str> {
    fields
        .get(name)
        .map(String::as_str)
        .ok_or_else(|| integrity(operation, &format!("redis meta field missing: {name}")))
}

fn bulk_bytes<'a>(
    value: &'a redis::Value,
    operation: &'static str,
) -> SharedMetadataResult<&'a [u8]> {
    match value {
        redis::Value::BulkString(bytes) => Ok(bytes.as_slice()),
        _ => Err(integrity(operation, "unexpected Redis reply element type")),
    }
}

fn bulk_text(value: &redis::Value, operation: &'static str) -> SharedMetadataResult<String> {
    std::str::from_utf8(bulk_bytes(value, operation)?)
        .map(str::to_owned)
        .map_err(|_| integrity(operation, "Redis text field is not UTF-8"))
}

fn parse_field<T: std::str::FromStr>(
    text: &str,
    operation: &'static str,
) -> SharedMetadataResult<T> {
    text.parse()
        .map_err(|_| integrity(operation, "Redis numeric field is malformed"))
}

fn parse_nonnegative(text: &str, operation: &'static str) -> SharedMetadataResult<i64> {
    let value: i64 = parse_field(text, operation)?;
    if value < 0 {
        return Err(integrity(operation, "Redis numeric field is negative"));
    }
    Ok(value)
}

fn integrity(operation: &'static str, detail: &str) -> SharedMetadataError {
    SharedMetadataError::Integrity {
        operation,
        detail: RedactedBackendMessage::new(detail),
    }
}

fn i64_saturating(value: usize) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

fn usize_from_u32(value: u32) -> usize {
    usize::try_from(value).unwrap_or(usize::MAX)
}

fn elapsed_us(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;
    use std::time::Duration;

    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::redis_engine::keyspace::RedisKeyPrefix;
    use crate::redis_engine::transport::RedisTransportFuture;
    use crate::redis_engine::wire_bytes::encode_resp_stream_entry;
    use crate::redis_transport::{DurableWriteOutcome, RedisAdmission};

    const BID: &str = "7:1";
    const CLIENT: &str = "client-a";
    const TIMESTAMP_MS: i64 = 1_700_000_000_000;

    /// Returns scripted replies in order; each command consumes one reply.
    struct ScriptedTransport {
        replies: Mutex<VecDeque<redis::Value>>,
        /// Packed RESP of every command received, in order.
        commands: Mutex<Vec<Vec<u8>>>,
    }

    impl ScriptedTransport {
        fn new(replies: Vec<redis::Value>) -> Self {
            Self {
                replies: Mutex::new(replies.into()),
                commands: Mutex::new(Vec::new()),
            }
        }

        fn remaining(&self) -> usize {
            self.replies.lock().expect("replies lock").len()
        }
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
            self.commands
                .lock()
                .expect("commands lock")
                .push(cmd.get_packed_command());
            let reply = self
                .replies
                .lock()
                .expect("replies lock")
                .pop_front()
                .expect("unexpected Redis command");
            Box::pin(async move { Ok(reply) })
        }

        fn execute_fcall_waitaof<'a>(
            &'a self,
            _cmd: &'a redis::Cmd,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, (redis::Value, DurableWriteOutcome)> {
            unreachable!("replay issues no writes")
        }

        fn execute_durable_write<'a>(
            &'a self,
            _cmd: &'a redis::Cmd,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, (redis::Value, DurableWriteOutcome)> {
            unreachable!("replay issues no writes")
        }

        fn execute_waitaof<'a>(
            &'a self,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, DurableWriteOutcome> {
            unreachable!("replay issues no writes")
        }

        fn reprove_admission<'a>(
            &'a self,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, RedisAdmission> {
            unreachable!("replay issues no writes")
        }
    }

    fn bulk(text: &str) -> redis::Value {
        redis::Value::BulkString(text.as_bytes().to_vec())
    }

    fn hash_reply(pairs: &[(&str, &str)]) -> redis::Value {
        redis::Value::Array(
            pairs
                .iter()
                .flat_map(|(name, value)| [bulk(name), bulk(value)])
                .collect(),
        )
    }

    fn keys() -> VolumeKeys {
        VolumeKeys::new(&RedisKeyPrefix::default_v1(), 7).expect("valid volume id")
    }

    fn ctx() -> RemoteCallContext {
        RemoteCallContext::with_timeout(Duration::from_secs(30), CancellationToken::new())
    }

    fn caps(max_batches: usize, max_bytes: usize, max_events: usize) -> ReplayCaps {
        ReplayCaps {
            max_batches,
            max_bytes,
            max_events,
        }
    }

    fn index(event_count: u32, wire_bytes: u32) -> Option<String> {
        Some(
            BatchIndexEntry {
                event_count,
                wire_bytes,
            }
            .encode(),
        )
    }

    /// The `events:idx` value a publisher would store for `payloads` in one batch.
    fn index_text(batch_version: i64, payloads: &[&[u8]]) -> String {
        let wire_bytes: usize = payloads
            .iter()
            .enumerate()
            .map(|(offset, payload)| {
                stream_entry_wire_bytes(
                    batch_version,
                    offset + 1,
                    BID,
                    1,
                    payload.len(),
                    CLIENT.len(),
                    TIMESTAMP_MS,
                )
            })
            .sum();
        BatchIndexEntry {
            event_count: u32::try_from(payloads.len()).expect("small batch"),
            wire_bytes: u32::try_from(wire_bytes).expect("small batch"),
        }
        .encode()
    }

    /// One `XRANGE` entry exactly as Redis returns it for a single-event batch.
    fn stream_entry(batch_version: i64, seq: i64, payload: &[u8]) -> redis::Value {
        redis::Value::Array(vec![
            bulk(&format!("{batch_version}-{seq}")),
            redis::Value::Array(vec![
                bulk("bv"),
                bulk(&batch_version.to_string()),
                bulk("bid"),
                bulk(BID),
                bulk("et"),
                bulk("1"),
                bulk("ep"),
                redis::Value::BulkString(payload.to_vec()),
                bulk("cid"),
                bulk(CLIENT),
                bulk("cts"),
                bulk(&TIMESTAMP_MS.to_string()),
                bulk("len"),
                bulk(&payload.len().to_string()),
            ]),
        ])
    }

    fn meta_reply(version: i64, floor: i64) -> redis::Value {
        let version = version.to_string();
        let floor = floor.to_string();
        hash_reply(&[
            ("metadata_format_version", "7"),
            ("publication_epoch", "0"),
            ("write_requirement", "1"),
            ("version", &version),
            ("checkpoint_version", "0"),
            ("checkpoint_publication_state", "pending"),
            ("event_log_prune_floor", &floor),
            ("total_event_payload_bytes", "0"),
            ("checkpoint_total_event_bytes", "0"),
        ])
    }

    fn row(batch_version: i64, seq_id: i64) -> ReplayedEventRow {
        ReplayedEventRow {
            batch_version,
            seq_id,
            event_type: "test".to_owned(),
            event_payload: Vec::new(),
            client_id: CLIENT.to_owned(),
            client_timestamp: None,
        }
    }

    fn page_request(after: i64, target: i64, max_batches: usize) -> ReplayPageRequest {
        ReplayPageRequest {
            volume_id: 7,
            after_version: after,
            target_version: target,
            max_batches,
            max_response_bytes: REPLAY_MAX_BYTES_PER_PAGE,
        }
    }

    #[test]
    fn planner_stops_at_batch_cap() {
        let window = vec![index(1, 100), index(1, 100), index(1, 100)];
        let PlanOutcome::Planned(plan) =
            plan_replay_range(5, &window, caps(2, 10_000, 10_000)).unwrap()
        else {
            panic!("expected a plan");
        };
        assert_eq!(plan.page_end, 6);
        assert_eq!(plan.indexes.len(), 2);
        assert_eq!(plan.event_count, 2);
    }

    #[test]
    fn planner_counts_outer_array_header_against_byte_cap() {
        // One entry of 100 wire bytes costs 100 + "*1\r\n" (4) = 104.
        // Two entries cost 200 + "*2\r\n" (4) = 204.
        let window = vec![index(1, 100), index(1, 100)];
        let PlanOutcome::Planned(tight) =
            plan_replay_range(1, &window, caps(64, 203, 4096)).unwrap()
        else {
            panic!("expected a plan");
        };
        assert_eq!(tight.indexes.len(), 1);
        assert_eq!(tight.planned_wire_bytes, 104);

        let PlanOutcome::Planned(exact) =
            plan_replay_range(1, &window, caps(64, 204, 4096)).unwrap()
        else {
            panic!("expected a plan");
        };
        assert_eq!(exact.indexes.len(), 2);
        assert_eq!(exact.planned_wire_bytes, 204);
    }

    #[test]
    fn planner_stops_before_event_cap() {
        let window = vec![index(2, 20), index(2, 20), index(2, 20)];
        let PlanOutcome::Planned(plan) =
            plan_replay_range(1, &window, caps(64, 10_000, 3)).unwrap()
        else {
            panic!("expected a plan");
        };
        assert_eq!(plan.indexes.len(), 1);
        assert_eq!(plan.event_count, 2);
    }

    #[test]
    fn first_batch_over_byte_cap_is_event_too_large() {
        let window = vec![index(1, 100)];
        assert_eq!(
            plan_replay_range(1, &window, caps(64, 50, 4096)),
            Err(SharedMetadataError::EventTooLarge {
                estimated: 104,
                limit: 50,
            })
        );
    }

    #[test]
    fn first_batch_over_event_cap_is_event_too_large() {
        let window = vec![index(5, 10)];
        assert_eq!(
            plan_replay_range(1, &window, caps(64, 10_000, 4)),
            Err(SharedMetadataError::EventTooLarge {
                estimated: 5,
                limit: 4,
            })
        );
    }

    #[test]
    fn missing_index_entry_reports_race_version() {
        let window = vec![index(1, 10), None, index(1, 10)];
        assert_eq!(
            plan_replay_range(1, &window, caps(64, 10_000, 4096)),
            Ok(PlanOutcome::MissingIndex { version: 2 })
        );
    }

    #[test]
    fn malformed_or_empty_index_entry_is_integrity_error() {
        for value in ["garbage", "0:10", "1:-2"] {
            let window = vec![Some(value.to_owned())];
            assert!(
                matches!(
                    plan_replay_range(1, &window, caps(64, 10_000, 4096)),
                    Err(SharedMetadataError::Integrity { .. })
                ),
                "{value} must be rejected"
            );
        }
    }

    #[test]
    fn verifier_accepts_dense_complete_range() {
        let indexes = [
            BatchIndexEntry {
                event_count: 2,
                wire_bytes: 0,
            },
            BatchIndexEntry {
                event_count: 1,
                wire_bytes: 0,
            },
        ];
        let rows = [row(5, 1), row(5, 2), row(6, 1)];
        assert_eq!(
            verify_replayed_stream_entries(5, &indexes, &rows),
            Ok(SequenceCheck::Complete)
        );
    }

    #[test]
    fn verifier_detects_leading_gap() {
        let indexes = [BatchIndexEntry {
            event_count: 1,
            wire_bytes: 0,
        }];
        assert_eq!(
            verify_replayed_stream_entries(5, &indexes, &[row(6, 1)]),
            Ok(SequenceCheck::Incomplete {
                first_missing_or_seen: 5
            })
        );
    }

    #[test]
    fn verifier_detects_middle_gap() {
        let one = BatchIndexEntry {
            event_count: 1,
            wire_bytes: 0,
        };
        let indexes = [one, one, one];
        assert_eq!(
            verify_replayed_stream_entries(5, &indexes, &[row(5, 1), row(7, 1)]),
            Ok(SequenceCheck::Incomplete {
                first_missing_or_seen: 6
            })
        );
    }

    #[test]
    fn verifier_detects_trailing_gap() {
        let one = BatchIndexEntry {
            event_count: 1,
            wire_bytes: 0,
        };
        assert_eq!(
            verify_replayed_stream_entries(5, &[one, one], &[row(5, 1)]),
            Ok(SequenceCheck::Incomplete {
                first_missing_or_seen: 6
            })
        );
    }

    #[test]
    fn verifier_detects_partial_batch_against_index_count() {
        let two = BatchIndexEntry {
            event_count: 2,
            wire_bytes: 0,
        };
        assert_eq!(
            verify_replayed_stream_entries(5, &[two], &[row(5, 1)]),
            Ok(SequenceCheck::Incomplete {
                first_missing_or_seen: 5
            })
        );
        let one = BatchIndexEntry {
            event_count: 1,
            wire_bytes: 0,
        };
        assert_eq!(
            verify_replayed_stream_entries(5, &[two, one], &[row(5, 1), row(6, 1)]),
            Ok(SequenceCheck::Incomplete {
                first_missing_or_seen: 5
            })
        );
    }

    #[test]
    fn verifier_detects_empty_range_as_gap_at_plan_start() {
        let one = BatchIndexEntry {
            event_count: 1,
            wire_bytes: 0,
        };
        assert_eq!(
            verify_replayed_stream_entries(5, &[one], &[]),
            Ok(SequenceCheck::Incomplete {
                first_missing_or_seen: 5
            })
        );
    }

    #[test]
    fn verifier_rejects_rows_beyond_index_count_or_plan() {
        let one = BatchIndexEntry {
            event_count: 1,
            wire_bytes: 0,
        };
        assert!(matches!(
            verify_replayed_stream_entries(5, &[one], &[row(5, 1), row(5, 2)]),
            Err(SharedMetadataError::Integrity { .. })
        ));
        assert!(matches!(
            verify_replayed_stream_entries(5, &[one], &[row(5, 1), row(6, 1)]),
            Err(SharedMetadataError::Integrity { .. })
        ));
    }

    #[test]
    fn stream_entry_keeps_binary_payload_and_exact_wire_size() {
        let payload = [0xff_u8, 0x00, 0xfe];
        let parsed = parse_stream_entry(&stream_entry(9, 1, &payload)).unwrap();
        assert_eq!(parsed.row.event_payload, payload.to_vec());
        assert_eq!(parsed.row.batch_version, 9);
        assert_eq!(parsed.row.seq_id, 1);
        assert_eq!(parsed.row.client_id, CLIENT);
        assert_eq!(
            parsed.wire_bytes,
            encode_resp_stream_entry(9, 1, BID, 1, &payload, CLIENT, TIMESTAMP_MS).len()
        );
    }

    #[test]
    fn stream_entry_maps_unknown_tag_without_failing() {
        let mut value = stream_entry(1, 1, b"x");
        if let redis::Value::Array(parts) = &mut value
            && let redis::Value::Array(fields) = &mut parts[1]
        {
            fields[5] = bulk("250");
        }
        let parsed = parse_stream_entry(&value).unwrap();
        assert_eq!(parsed.row.event_type, "unknown_tag_250");
    }

    #[test]
    fn stream_entry_rejects_inconsistent_fields() {
        let base = stream_entry(3, 1, b"abc");
        let mutate = |index: usize, text: &str| {
            let mut value = base.clone();
            if let redis::Value::Array(parts) = &mut value
                && let redis::Value::Array(fields) = &mut parts[1]
            {
                fields[index] = bulk(text);
            }
            value
        };
        // Value slots are the odd indexes: 1 bv, 3 bid, 5 et, 7 ep, 9 cid, 11 cts, 13 len.
        assert!(matches!(
            parse_stream_entry(&mutate(1, "4")),
            Err(SharedMetadataError::Integrity { .. })
        ));
        assert!(matches!(
            parse_stream_entry(&mutate(13, "9")),
            Err(SharedMetadataError::Integrity { .. })
        ));
        let mut bad_seq = base.clone();
        if let redis::Value::Array(parts) = &mut bad_seq {
            parts[0] = bulk("3-0");
        }
        assert!(matches!(
            parse_stream_entry(&bad_seq),
            Err(SharedMetadataError::Integrity { .. })
        ));
        let mut bad_utf8 = base.clone();
        if let redis::Value::Array(parts) = &mut bad_utf8
            && let redis::Value::Array(fields) = &mut parts[1]
        {
            fields[9] = redis::Value::BulkString(vec![0xff]);
        }
        assert!(matches!(
            parse_stream_entry(&bad_utf8),
            Err(SharedMetadataError::Integrity { .. })
        ));
    }

    #[test]
    fn hash_reply_accepts_nil_array_and_map_shapes() {
        assert!(parse_hash(redis::Value::Nil, "op").unwrap().is_empty());
        let array = parse_hash(hash_reply(&[("a", "1")]), "op").unwrap();
        assert_eq!(array.get("a").map(String::as_str), Some("1"));
        let map = parse_hash(redis::Value::Map(vec![(bulk("b"), bulk("2"))]), "op").unwrap();
        assert_eq!(map.get("b").map(String::as_str), Some("2"));
        assert!(matches!(
            parse_hash(redis::Value::Array(vec![bulk("odd")]), "op"),
            Err(SharedMetadataError::Integrity { .. })
        ));
    }

    #[test]
    fn policy_decodes_baseline_and_rejects_mirror_mismatch() {
        let baseline = VolumeProtocol::baseline();
        let requirements = baseline.encode_requirements().unwrap();
        let epoch = baseline.epoch.to_string();
        let write = baseline.write_requirement.to_string();
        let proto = hash_reply(&[
            ("policy_epoch", &epoch),
            ("write_requirement", &write),
            ("requirements_json", &requirements),
        ]);
        let fields = parse_hash(proto, "op").unwrap();
        assert_eq!(parse_policy(&fields, "op").unwrap(), Some(baseline.clone()));
        assert!(parse_policy(&HashMap::new(), "op").unwrap().is_none());

        let mut meta = HashMap::new();
        meta.insert(
            "publication_epoch".to_owned(),
            (baseline.epoch + 1).to_string(),
        );
        meta.insert("write_requirement".to_owned(), write);
        assert!(matches!(
            check_policy_mirror(&meta, &baseline),
            Err(SharedMetadataError::Unavailable { .. })
        ));
    }

    #[tokio::test]
    async fn empty_meta_hash_is_not_found() {
        let transport = ScriptedTransport::new(vec![redis::Value::Array(vec![])]);
        let error = read_head_state(&transport, &keys(), &ctx())
            .await
            .unwrap_err();
        assert_eq!(
            error,
            SharedMetadataError::NotFound {
                resource: "redis volume metadata"
            }
        );
    }

    #[tokio::test]
    async fn head_state_reads_policy_and_checkpoint_age_from_server_time() {
        let baseline = VolumeProtocol::baseline();
        let requirements = baseline.encode_requirements().unwrap();
        let epoch = baseline.epoch.to_string();
        let write = baseline.write_requirement.to_string();
        let meta = hash_reply(&[
            ("metadata_format_version", "7"),
            ("version", "12"),
            ("checkpoint_version", "10"),
            ("checkpoint_publication_state", "published"),
            ("event_log_prune_floor", "4"),
            ("total_event_payload_bytes", "900"),
            ("checkpoint_total_event_bytes", "700"),
            ("checkpoint_published_at_ms", "1000"),
            ("publication_epoch", &epoch),
            ("write_requirement", &write),
        ]);
        let proto = hash_reply(&[
            ("policy_epoch", &epoch),
            ("write_requirement", &write),
            ("requirements_json", &requirements),
        ]);
        let time = redis::Value::Array(vec![bulk("5"), bulk("0")]);
        let transport = ScriptedTransport::new(vec![meta, proto, time]);
        let head = read_head_state(&transport, &keys(), &ctx()).await.unwrap();
        assert_eq!(head.head_version, 12);
        assert_eq!(head.checkpoint_version, 10);
        assert!(head.checkpoint_published);
        assert_eq!(head.event_log_prune_floor, 4);
        assert_eq!(head.total_event_payload_bytes, 900);
        assert_eq!(head.checkpoint_total_event_bytes, 700);
        assert_eq!(head.checkpoint_age_ms, 4000);
        assert_eq!(head.policy, Some(baseline));
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn head_state_without_publish_time_skips_server_time() {
        let meta = meta_reply(3, 0);
        let transport = ScriptedTransport::new(vec![meta, redis::Value::Array(Vec::new())]);
        let head = read_head_state(&transport, &keys(), &ctx()).await.unwrap();
        assert_eq!(head.checkpoint_age_ms, 0);
        assert_eq!(head.policy.unwrap().epoch, 0);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn head_state_missing_policy_requires_unactivated_baseline() {
        for (field, value, reason) in [
            ("publication_epoch", "1", "volume_policy_missing"),
            ("write_requirement", "2", "volume_policy_missing"),
            (
                "metadata_format_version",
                "6",
                "volume_format_needs_migration",
            ),
            ("metadata_format_version", "8", "unsupported metadata"),
        ] {
            let redis::Value::Array(mut entries) = meta_reply(3, 0) else {
                unreachable!()
            };
            let pair = entries
                .as_chunks_mut::<2>()
                .0
                .iter_mut()
                .find(|kv| kv[0] == bulk(field))
                .unwrap();
            pair[1] = bulk(value);
            let transport =
                ScriptedTransport::new(vec![redis::Value::Array(entries), hash_reply(&[])]);
            let error = read_head_state(&transport, &keys(), &ctx())
                .await
                .unwrap_err()
                .into_meta_error();
            assert!(error.to_string().contains(reason), "{field}: {error}");
        }
    }

    #[tokio::test]
    async fn rebootstrap_is_reported_before_any_index_read() {
        let transport = ScriptedTransport::new(vec![meta_reply(10, 3)]);
        let diagnostics = RedisDiagnosticsRecorder::default();
        let error = read_event_page(
            &transport,
            &keys(),
            &page_request(1, 10, 64),
            &diagnostics,
            &ctx(),
        )
        .await
        .unwrap_err();
        assert_eq!(
            error,
            SharedMetadataError::RebootstrapRequired {
                local_version: 1,
                retained_floor: 3,
                checkpoint_version: 0,
                target_version: 10,
            }
        );
        assert_eq!(diagnostics.snapshot().rebootstrap_required, 1);
    }

    #[tokio::test]
    async fn cursor_at_target_returns_empty_page() {
        let transport = ScriptedTransport::new(vec![meta_reply(2, 0)]);
        let diagnostics = RedisDiagnosticsRecorder::default();
        let page = read_event_page(
            &transport,
            &keys(),
            &page_request(2, 9, 64),
            &diagnostics,
            &ctx(),
        )
        .await
        .unwrap();
        assert!(page.rows.is_empty());
        assert_eq!(page.first_batch_version, None);
        assert!(!page.has_more);
        assert_eq!(diagnostics.snapshot().replay_pages, 1);
    }

    #[tokio::test]
    async fn missing_index_after_floor_is_replay_gap() {
        // Window for after=0, target=5 covers versions 1..=5.
        let transport = ScriptedTransport::new(vec![
            meta_reply(5, 0),
            redis::Value::Array(vec![
                bulk("1:10"),
                redis::Value::Nil,
                redis::Value::Nil,
                redis::Value::Nil,
                redis::Value::Nil,
            ]),
            bulk("0"),
        ]);
        let diagnostics = RedisDiagnosticsRecorder::default();
        let error = read_event_page(
            &transport,
            &keys(),
            &page_request(0, 5, 64),
            &diagnostics,
            &ctx(),
        )
        .await
        .unwrap_err();
        assert_eq!(
            error,
            SharedMetadataError::ReplayGap {
                local_version: 0,
                first_available_version: 2,
                target_version: 5,
            }
        );
        assert_eq!(diagnostics.snapshot().replay_gaps, 1);
    }

    #[tokio::test]
    async fn missing_index_after_concurrent_prune_is_rebootstrap() {
        let transport = ScriptedTransport::new(vec![
            meta_reply(5, 0),
            redis::Value::Array(vec![redis::Value::Nil]),
            bulk("2"),
        ]);
        let diagnostics = RedisDiagnosticsRecorder::default();
        let error = read_event_page(
            &transport,
            &keys(),
            &page_request(1, 5, 1),
            &diagnostics,
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(matches!(
            error,
            SharedMetadataError::RebootstrapRequired {
                retained_floor: 2,
                ..
            }
        ));
        assert_eq!(diagnostics.snapshot().rebootstrap_required, 1);
    }

    /// A batch larger than one `XRANGE` chunk continues from an exclusive
    /// start `(<bv>-<seq>`; a trailing `)` is not a valid stream ID.
    #[tokio::test]
    async fn chunked_xrange_continues_from_valid_exclusive_id() {
        let events = MAX_XRANGE_COUNT + 1;
        let payload: &[u8] = b"e";
        let payloads = vec![payload; events];
        let first_chunk = (1..=MAX_XRANGE_COUNT)
            .map(|seq| stream_entry(1, seq as i64, payload))
            .collect();
        let transport = ScriptedTransport::new(vec![
            meta_reply(1, 0),
            redis::Value::Array(vec![bulk(&index_text(1, &payloads))]),
            redis::Value::Array(first_chunk),
            redis::Value::Array(vec![stream_entry(1, events as i64, payload)]),
        ]);
        let page = read_event_page(
            &transport,
            &keys(),
            &page_request(0, 1, 64),
            &RedisDiagnosticsRecorder::default(),
            &ctx(),
        )
        .await
        .expect("a two-chunk batch replays");
        assert_eq!(page.rows.len(), events);
        let commands = transport.commands.lock().expect("commands lock");
        let continuation = String::from_utf8_lossy(commands.last().expect("second XRANGE"));
        let start = format!("({}-{}\r\n", 1, MAX_XRANGE_COUNT);
        assert!(
            continuation.contains(&start),
            "second XRANGE must start at {start:?}: {continuation:?}"
        );
    }

    #[tokio::test]
    async fn dense_page_returns_binary_rows_and_exact_bytes() {
        let first: &[u8] = &[0xff, 0x00, 0xfe];
        let second: &[u8] = b"second";
        let transport = ScriptedTransport::new(vec![
            meta_reply(2, 0),
            redis::Value::Array(vec![
                bulk(&index_text(1, &[first])),
                bulk(&index_text(2, &[second])),
            ]),
            redis::Value::Array(vec![stream_entry(1, 1, first), stream_entry(2, 1, second)]),
        ]);
        let diagnostics = RedisDiagnosticsRecorder::default();
        let page = read_event_page(
            &transport,
            &keys(),
            &page_request(0, 2, 64),
            &diagnostics,
            &ctx(),
        )
        .await
        .unwrap();
        assert_eq!(page.rows.len(), 2);
        assert_eq!(page.rows[0].event_payload, first.to_vec());
        assert_eq!(page.rows[1].batch_version, 2);
        assert_eq!(page.first_batch_version, Some(1));
        assert_eq!(page.last_batch_version, Some(2));
        assert_eq!(page.batch_count, 2);
        assert!(!page.has_more);
        let expected_bytes =
            stream_entry_wire_bytes(1, 1, BID, 1, first.len(), CLIENT.len(), TIMESTAMP_MS)
                + stream_entry_wire_bytes(2, 1, BID, 1, second.len(), CLIENT.len(), TIMESTAMP_MS)
                + resp_array_header_len(2);
        assert_eq!(page.response_bytes, expected_bytes);
        let snapshot = diagnostics.snapshot();
        assert_eq!(snapshot.replayed_events, 2);
        assert_eq!(snapshot.last_replay_page.unwrap().xrange_chunks, 1);
    }

    #[tokio::test]
    async fn page_respects_batch_cap_and_reports_has_more() {
        let transport = ScriptedTransport::new(vec![
            meta_reply(2, 0),
            redis::Value::Array(vec![bulk(&index_text(1, &[b"a"]))]),
            redis::Value::Array(vec![stream_entry(1, 1, b"a")]),
        ]);
        let page = read_event_page(
            &transport,
            &keys(),
            &page_request(0, 2, 1),
            &RedisDiagnosticsRecorder::default(),
            &ctx(),
        )
        .await
        .unwrap();
        assert_eq!(page.last_batch_version, Some(1));
        assert!(page.has_more);
    }

    #[tokio::test]
    async fn trailing_gap_in_fetched_range_is_replay_gap() {
        let transport = ScriptedTransport::new(vec![
            meta_reply(2, 0),
            redis::Value::Array(vec![
                bulk(&index_text(1, &[b"a"])),
                bulk(&index_text(2, &[b"b"])),
            ]),
            redis::Value::Array(vec![stream_entry(1, 1, b"a")]),
            bulk("0"),
        ]);
        let error = read_event_page(
            &transport,
            &keys(),
            &page_request(0, 2, 64),
            &RedisDiagnosticsRecorder::default(),
            &ctx(),
        )
        .await
        .unwrap_err();
        assert_eq!(
            error,
            SharedMetadataError::ReplayGap {
                local_version: 0,
                first_available_version: 2,
                target_version: 2,
            }
        );
    }

    #[tokio::test]
    async fn full_xrange_chunk_is_followed_by_exclusive_cursor_read() {
        let payloads: Vec<&[u8]> = vec![&b""[..]; 513];
        let entries: Vec<redis::Value> =
            (1..=513_i64).map(|seq| stream_entry(1, seq, b"")).collect();
        let (first_chunk, second_chunk) = entries.split_at(MAX_XRANGE_COUNT);
        let transport = ScriptedTransport::new(vec![
            meta_reply(1, 0),
            redis::Value::Array(vec![bulk(&index_text(1, &payloads))]),
            redis::Value::Array(first_chunk.to_vec()),
            redis::Value::Array(second_chunk.to_vec()),
        ]);
        let diagnostics = RedisDiagnosticsRecorder::default();
        let page = read_event_page(
            &transport,
            &keys(),
            &page_request(0, 1, 64),
            &diagnostics,
            &ctx(),
        )
        .await
        .unwrap();
        assert_eq!(page.rows.len(), 513);
        assert_eq!(page.rows[512].seq_id, 513);
        assert_eq!(
            diagnostics
                .snapshot()
                .last_replay_page
                .unwrap()
                .xrange_chunks,
            2
        );
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn invalid_cursor_or_zero_cap_is_storage_error() {
        let transport = ScriptedTransport::new(Vec::new());
        let diagnostics = RedisDiagnosticsRecorder::default();
        for request in [
            page_request(-1, 5, 64),
            ReplayPageRequest {
                max_batches: 0,
                ..page_request(0, 5, 64)
            },
            ReplayPageRequest {
                max_response_bytes: 0,
                ..page_request(0, 5, 64)
            },
        ] {
            assert!(matches!(
                read_event_page(&transport, &keys(), &request, &diagnostics, &ctx()).await,
                Err(SharedMetadataError::Storage { .. })
            ));
        }
    }
}
