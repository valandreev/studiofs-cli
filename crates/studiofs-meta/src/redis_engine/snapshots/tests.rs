//! Unit tests for the Snapshot v2 wire decoders, record shapes, and catalog
//! conversions. Lua behaviour (fencing, idempotence, refusals with zero writes)
//! is proven by the live `snapshot_v2_redis_` scenarios.

use redis::Value;

use super::backend::{catalog_entry, descriptor_from_source};
use super::*;
use crate::shared_metadata::error::SharedMetadataError;
use crate::snapshot::{
    SnapshotCreationState, SnapshotId, SnapshotLifecycle, SnapshotVolumeContext,
};

const VOLUME_UUID: &str = "6f1f0e0a-1111-4222-8333-444455556666";
const CUT_CAPTURED_MS: i64 = 1_767_780_000_000;

fn bulk(text: &str) -> Value {
    Value::BulkString(text.as_bytes().to_vec())
}

fn reply(parts: &[&str]) -> Value {
    Value::Array(parts.iter().map(|part| bulk(part)).collect())
}

fn catalog_json(lifecycle: &str) -> String {
    serde_json::json!({
        "origin": "manual",
        "cut": "12",
        "captured_ms": CUT_CAPTURED_MS.to_string(),
        "lifecycle": lifecycle,
        "retention_secs": "3600",
    })
    .to_string()
}

fn job_json(state: &str) -> String {
    serde_json::json!({
        "state": state,
        "owner": "",
        "token": "1",
        "expires_ms": "0",
        "retry_count": "0",
    })
    .to_string()
}

fn artifact_json(cut: &str) -> String {
    serde_json::json!({
        "object_key": "snapshots/vol/snap.tar",
        "format_version": "1",
        "schema_version": "1",
        "sha256": "ab".repeat(32),
        "byte_length": "42",
        "cut": cut,
        "verified_ms": CUT_CAPTURED_MS.to_string(),
    })
    .to_string()
}

#[test]
fn capture_reply_decodes_created_and_duplicate() {
    let created = decode_capture_reply(reply(&["ok", "1767780000000", "12", "4"])).unwrap();
    assert_eq!(
        created,
        SnapOutcome::Done(CaptureOutcome::Created {
            captured_ms: CUT_CAPTURED_MS,
            cut_version: 12,
            checkpoint_version: 4,
        })
    );
    let duplicate = decode_capture_reply(reply(&["dup", &catalog_json("creating")])).unwrap();
    assert!(matches!(
        duplicate,
        SnapOutcome::Done(CaptureOutcome::Existing(_))
    ));
    let taken = decode_capture_reply(reply(&["err", "SNAPSHOT_ID_TAKEN"])).unwrap();
    assert_eq!(taken, SnapOutcome::Refused("SNAPSHOT_ID_TAKEN".to_owned()));
}

#[test]
fn claim_reply_decodes_claimed_idle_and_follow() {
    let claimed = decode_claim_reply(reply(&["ok", "snap-1", "3", "1767780060000"])).unwrap();
    assert_eq!(
        claimed,
        SnapOutcome::Done(ClaimOutcome::Claimed {
            snapshot_id: "snap-1".to_owned(),
            fencing_token: 3,
            expires_ms: 1_767_780_060_000,
        })
    );
    assert_eq!(
        decode_claim_reply(reply(&["none"])).unwrap(),
        SnapOutcome::Done(ClaimOutcome::Idle)
    );
    assert_eq!(
        decode_claim_reply(reply(&["follow"])).unwrap(),
        SnapOutcome::Done(ClaimOutcome::Follow)
    );
}

#[test]
fn domain_refusals_are_typed_and_unknown_codes_fail_closed() {
    assert_eq!(
        decode_ok_reply(reply(&["err", "SNAP_NOT_HELD"]), OP_RELEASE).unwrap(),
        SnapOutcome::Refused("SNAP_NOT_HELD".to_owned())
    );
    let unknown = decode_ok_reply(reply(&["err", "SOMETHING_ELSE"]), OP_RELEASE).unwrap_err();
    assert!(matches!(unknown, SharedMetadataError::Integrity { .. }));
    let bad_tag = decode_ok_reply(reply(&["maybe"]), OP_RELEASE).unwrap_err();
    assert!(matches!(bad_tag, SharedMetadataError::Integrity { .. }));
}

#[test]
fn read_reply_rejects_malformed_records() {
    let good = decode_read_reply(reply(&[
        "ok",
        &catalog_json("creating"),
        &job_json("queued"),
        "",
    ]))
    .unwrap();
    let SnapOutcome::Done(rows) = good else {
        panic!("expected a catalog projection");
    };
    assert!(rows.job.is_some() && rows.artifact.is_none());
    let malformed = decode_read_reply(reply(&["ok", "{not json", "", ""])).unwrap_err();
    assert!(matches!(malformed, SharedMetadataError::Integrity { .. }));
}

#[test]
fn page_reply_groups_four_fields_per_snapshot() {
    let (next, entries) = decode_page_reply(reply(&[
        "ok",
        "7",
        "snap-1",
        &catalog_json("ready"),
        &job_json("completed"),
        &artifact_json("12"),
    ]))
    .unwrap();
    assert_eq!(next, "7");
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].0, "snap-1");
    assert!(entries[0].1.artifact.is_some());
    let ragged = decode_page_reply(reply(&["ok", "0", "snap-1", "{}"])).unwrap_err();
    assert!(matches!(ragged, SharedMetadataError::Integrity { .. }));
}

#[test]
fn artifact_record_serializes_the_fields_the_lua_check_reads() {
    let record = ArtifactRecord {
        object_key: "snapshots/vol/snap.tar".to_owned(),
        format_version: "1".to_owned(),
        schema_version: "1".to_owned(),
        sha256: "ab".repeat(32),
        byte_length: "42".to_owned(),
        cut: "12".to_owned(),
        verified_ms: "1".to_owned(),
    };
    let json: serde_json::Value =
        serde_json::from_str(&serde_json::to_string(&record).unwrap()).unwrap();
    assert_eq!(json["object_key"], "snapshots/vol/snap.tar");
    assert_eq!(json["cut"], "12");
}

fn volume() -> SnapshotVolumeContext {
    SnapshotVolumeContext::new(7, "vol", VOLUME_UUID).unwrap()
}

fn rows(lifecycle: &str, job_state: &str, artifact: Option<&str>) -> CatalogRows {
    CatalogRows {
        catalog: serde_json::from_str(&catalog_json(lifecycle)).unwrap(),
        job: Some(serde_json::from_str(&job_json(job_state)).unwrap()),
        artifact: artifact.map(|raw| serde_json::from_str(raw).unwrap()),
    }
}

#[test]
fn catalog_entry_maps_a_ready_snapshot_with_its_artifact() {
    let id = SnapshotId::from_cut(
        "vol",
        chrono::DateTime::from_timestamp_millis(CUT_CAPTURED_MS).unwrap(),
    )
    .unwrap();
    let entry = catalog_entry(
        &volume(),
        id.as_str(),
        &rows("ready", "completed", Some(&artifact_json("12"))),
    )
    .unwrap();
    assert_eq!(entry.lifecycle, SnapshotLifecycle::Ready);
    assert_eq!(entry.creation_state, SnapshotCreationState::Completed);
    assert_eq!(entry.cut.cut_version(), 12);
    assert_eq!(entry.artifact.as_ref().map(|a| a.byte_length), Some(42));
}

#[test]
fn catalog_entry_refuses_an_artifact_for_another_cut() {
    let id = SnapshotId::from_cut(
        "vol",
        chrono::DateTime::from_timestamp_millis(CUT_CAPTURED_MS).unwrap(),
    )
    .unwrap();
    let result = catalog_entry(
        &volume(),
        id.as_str(),
        &rows("ready", "completed", Some(&artifact_json("13"))),
    );
    assert!(matches!(result, Err(SharedMetadataError::Storage { .. })));
}

#[test]
fn source_descriptor_names_event_bounds_only_when_the_cut_is_ahead() {
    let id = SnapshotId::from_cut(
        "vol",
        chrono::DateTime::from_timestamp_millis(CUT_CAPTURED_MS).unwrap(),
    )
    .unwrap();
    let source = SourceRecord {
        generation: "3".to_owned(),
        chk_version: "4".to_owned(),
        chunks: "1".to_owned(),
        byte_len: "10".to_owned(),
        sha256: "cd".repeat(32),
        enc: "4:1".to_owned(),
        cut: "12".to_owned(),
    };
    let ahead = descriptor_from_source(&id, &source).unwrap();
    assert_eq!(ahead.event_start_version, Some(5));
    assert_eq!(ahead.event_end_version, Some(12));
    assert_eq!(ahead.checkpoint_format_version, 4);

    let level = SourceRecord {
        cut: "4".to_owned(),
        ..source
    };
    let baseline = descriptor_from_source(&id, &level).unwrap();
    assert_eq!(baseline.event_start_version, None);
    assert_eq!(baseline.event_end_version, None);
}

#[test]
fn digest_parse_refuses_non_hex_and_multibyte_input_without_panicking() {
    use super::backend::parse_digest;
    let good = "ab".repeat(32);
    assert!(parse_digest(&good, "test").is_ok());
    // 64 bytes, but multibyte: a byte-slice at index 2 would split a character.
    let multibyte = "é".repeat(32);
    assert_eq!(multibyte.len(), 64);
    assert!(matches!(
        parse_digest(&multibyte, "test"),
        Err(SharedMetadataError::Integrity { .. })
    ));
    let non_hex = format!("{}zz", "a".repeat(62));
    assert!(matches!(
        parse_digest(&non_hex, "test"),
        Err(SharedMetadataError::Integrity { .. })
    ));
}

#[test]
fn proof_batches_are_bounded_per_call() {
    let rows: Vec<ProofRow> = (0..(MAX_PROOFS_PER_CALL as u64 + 1))
        .map(|object_id| ProofRow {
            object_id,
            offset: 0,
            length: 1,
            sha256_hex: "ab".repeat(32),
        })
        .collect();
    assert_eq!(rows.chunks(MAX_PROOFS_PER_CALL).count(), 2);
    assert!(SnapshotId::parse("vol.2026-12-07T10-00-00.000Z").is_ok());
}
