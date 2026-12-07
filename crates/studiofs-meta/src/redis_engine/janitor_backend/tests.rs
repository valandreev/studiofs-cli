use redis::Value;

use super::*;

fn reply(items: &[&str]) -> Value {
    Value::Array(
        items
            .iter()
            .map(|item| Value::BulkString(item.as_bytes().to_vec()))
            .collect(),
    )
}

#[test]
fn pairs_reply_decodes_object_and_value_pairs() {
    let decoded = decode_pairs_reply(reply(&["ok", "2", "7", "11", "9", "13"]), OP_CLAIM)
        .expect("well-formed pairs decode");
    assert_eq!(decoded, vec![(7, 11), (9, 13)]);
}

#[test]
fn pairs_reply_rejects_a_count_that_does_not_match_its_fields() {
    let short = decode_pairs_reply(reply(&["ok", "2", "7", "11"]), OP_CLAIM);
    assert!(short.is_err(), "missing pair must not decode");
    let extra = decode_pairs_reply(reply(&["ok", "1", "7", "11", "9"]), OP_CLAIM);
    assert!(extra.is_err(), "extra field must not decode");
}

#[test]
fn claim_reply_rejects_non_positive_fences_before_exposing_pairs() {
    assert_eq!(
        decode_claim_reply(reply(&["ok", "1", "7", "1"])).expect("positive fence decodes"),
        vec![(7, 1)]
    );
    assert!(decode_claim_reply(reply(&["ok", "1", "7", "0"])).is_err());
    assert!(decode_claim_reply(reply(&["ok", "2", "7", "4", "9", "-3"])).is_err());
}

#[test]
fn refusal_reply_maps_to_an_error_not_to_empty_success() {
    assert!(decode_count_reply(reply(&["err", "MAINTENANCE_FENCED"]), OP_RETIRE).is_err());
}

#[test]
fn protection_reply_reads_flags_and_optional_candidate_score() {
    let decoded = decode_protection_reply(reply(&["ok", "2", "5", "ra", "", "6", "p", "1500"]))
        .expect("protection rows decode");
    assert_eq!(
        decoded,
        vec![(5, "ra".to_owned(), None), (6, "p".to_owned(), Some(1_500)),]
    );
}

#[test]
fn prune_reply_reports_pruned_and_inspected_counts() {
    assert_eq!(
        decode_prune_reply(reply(&["ok", "3", "9"])).expect("prune decodes"),
        (3, 9)
    );
}

#[test]
fn settlement_wire_rejects_non_positive_fences_and_maps_kinds() {
    let deferred = JanitorDeletionSettlement::Deferred { object_id: 4 };
    assert_eq!(
        settlement_wire(&deferred).expect("deferred maps"),
        ("deferred", 0)
    );
    let finished = JanitorDeletionSettlement::Finished {
        object_id: 4,
        fencing_token: 0,
        outcome: UploadedObjectDeletionOutcome::Deleted,
    };
    assert!(
        settlement_wire(&finished).is_err(),
        "fence 0 is not a valid token"
    );
    let retry = JanitorDeletionSettlement::Finished {
        object_id: 4,
        fencing_token: 2,
        outcome: UploadedObjectDeletionOutcome::Retryable,
    };
    assert_eq!(settlement_wire(&retry).expect("retry maps"), ("retry", 2));
}

#[test]
fn eligibility_bound_clamps_to_the_lua_numeric_range() {
    assert_eq!(eligible_bound_ms(-5), 0);
    assert_eq!(eligible_bound_ms(10), 10_000);
    assert_eq!(eligible_bound_ms(i64::MAX), MAX_SAFE_MS);
}

#[test]
fn sweep_checkpoint_rejects_a_pending_object_that_does_not_match_its_key() {
    let prefix = "data/";
    let scope = JanitorSweepScope {
        volume_uuid: "uuid",
        endpoint: "https://s3.example.invalid",
        bucket: "bucket",
        data_prefix: prefix,
        listing_strategy: "v1",
    };
    let oid = 0x0007_u64;
    let key = format!("{prefix}{:04x}/{:016x}", oid as u16, oid);
    let matching = JanitorSweepCheckpoint {
        after_key: Some(format!("{key}-after")),
        pending_object_id: Some(oid),
        pending_key: Some(key.clone()),
    };
    assert!(validate_sweep_checkpoint(&scope, &matching).is_ok());
    let mismatched = JanitorSweepCheckpoint {
        after_key: Some(format!("{key}-after")),
        pending_object_id: Some(oid + 1),
        pending_key: Some(key),
    };
    assert!(validate_sweep_checkpoint(&scope, &mismatched).is_err());
}
