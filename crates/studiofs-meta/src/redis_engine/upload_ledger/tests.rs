//! Unit tests for the upload ledger: command shapes, strict decoders, refusal
//! mapping, and the volume-bound synchronous view over a scripted transport.

use std::sync::Arc;

use super::*;
use crate::redis_engine::keyspace::RedisKeyPrefix;
use crate::redis_engine::lua_library::FN_CLAIM_UPLOADED_OBJECT_DELETION;
use crate::redis_engine::publish::test_support::{
    ScriptedTransport, Step, array, bulk, command_args, durable, refusal as refusal_value,
    unavailable,
};
use crate::redis_engine::transport::RedisCommandTransport;
use crate::shared_metadata::error::SharedMetadataError;

const VOLUME: i64 = 7;
const OBJECT: u64 = (3 << PAYLOAD_COUNTER_BITS) | 5;
const DIGEST: [u8; 32] = [0xab; 32];
const DIGEST_HEX: &str = "abababababababababababababababababababababababababababababababab";

fn entry(object_id: u64, index: u32, key: &str) -> UploadedFragmentLedgerEntry {
    UploadedFragmentLedgerEntry {
        volume_id: VOLUME,
        object_id,
        fragment_index: index,
        object_key: key.to_owned(),
        expected_byte_length: 4096,
        expected_sha256: DIGEST,
    }
}

fn keys() -> VolumeKeys {
    VolumeKeys::new(&RedisKeyPrefix::default_v1(), VOLUME).expect("valid volume id")
}

fn ledger_adapter(steps: Vec<Step>) -> (RedisEventLogAdapter, Arc<ScriptedTransport>) {
    let transport = Arc::new(ScriptedTransport::new(steps));
    let adapter = RedisEventLogAdapter::new(
        Arc::clone(&transport) as Arc<dyn RedisCommandTransport>,
        RedisKeyPrefix::default_v1(),
    );
    (adapter, transport)
}

#[test]
fn begin_command_groups_fragments_by_object_and_splits_the_namespace() {
    let entries = [entry(OBJECT, 0, "p/b/0"), entry(OBJECT, 1, "p/b/1")];
    let cmd =
        frag_upload_begin_cmd(keys().frag_upload_begin_keys(), &entries).expect("valid batch");
    let args = command_args(&cmd);
    assert_eq!(args[0], "FCALL");
    assert_eq!(args[1], FN_FRAG_UPLOAD_BEGIN);
    assert_eq!(args[2], "5", "five KEYS");
    let object = OBJECT.to_string();
    let expected_args = [
        "1",
        object.as_str(),
        "3",
        "5",
        "2",
        "0",
        "4096",
        DIGEST_HEX,
        "p/b/0",
        "1",
        "4096",
        DIGEST_HEX,
        "p/b/1",
    ];
    assert_eq!(args[8..], expected_args);
}

#[test]
fn begin_and_confirm_refuse_malformed_batches_before_any_command() {
    assert!(
        frag_upload_begin_cmd(keys().frag_upload_begin_keys(), &[entry(5, 0, "p/b/0")]).is_err()
    );
    let duplicate = [entry(OBJECT, 0, "a"), entry(OBJECT, 0, "b")];
    assert!(frag_upload_begin_cmd(keys().frag_upload_begin_keys(), &duplicate).is_err());
    assert!(
        frag_upload_begin_cmd(keys().frag_upload_begin_keys(), &[entry(OBJECT, 0, "")]).is_err()
    );
    assert!(frag_upload_confirm_cmd(keys().frag_upload_confirm_keys(), &[]).is_err());
}

#[test]
fn reconcile_claim_reply_decodes_each_fragment_and_rejects_a_short_digest() {
    let object = OBJECT.to_string();
    let good = array(vec![
        bulk("ok"),
        bulk("1"),
        bulk(&object),
        bulk("0"),
        bulk("p/b/0"),
        bulk("4096"),
        bulk(DIGEST_HEX),
        bulk("4"),
    ]);
    let claims = decode_reconcile_claim_reply(good, VOLUME).expect("decodes");
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0].entry.object_id, OBJECT);
    assert_eq!(claims[0].entry.expected_sha256, DIGEST);
    assert_eq!(claims[0].fencing_token, 4);

    let short_digest = array(vec![
        bulk("ok"),
        bulk("1"),
        bulk(&object),
        bulk("0"),
        bulk("p/b/0"),
        bulk("4096"),
        bulk("abcd"),
        bulk("4"),
    ]);
    assert!(matches!(
        decode_reconcile_claim_reply(short_digest, VOLUME),
        Err(SharedMetadataError::Integrity { .. })
    ));
}

#[test]
fn deletion_claim_reply_maps_claimed_protected_and_refusals() {
    assert_eq!(
        decode_deletion_claim_reply(array(vec![bulk("claimed"), bulk("3")])).expect("claimed"),
        UploadedObjectDeletionClaim::Claimed { fencing_token: 3 }
    );
    assert_eq!(
        decode_deletion_claim_reply(array(vec![bulk("protected")])).expect("protected"),
        UploadedObjectDeletionClaim::Protected
    );
    assert!(decode_deletion_claim_reply(array(vec![bulk("claimed"), bulk("0")])).is_err());
    assert!(decode_deletion_claim_reply(array(vec![bulk("maybe")])).is_err());
    assert!(matches!(
        decode_deletion_claim_reply(refusal_value("FENCED_LEASE_CORRUPT", &[])),
        Err(SharedMetadataError::Integrity { .. })
    ));
}

#[test]
fn upload_refusals_map_to_typed_errors() {
    let mismatch = refusal_value("FRAGMENT_PROOF_MISMATCH", &["7", "0"]);
    assert!(matches!(
        decode_count_reply(mismatch, OP_CONFIRM),
        Err(SharedMetadataError::Storage { .. })
    ));
    let state = refusal_value("UPLOAD_STATE_CONFLICT", &["7", "published"]);
    assert!(matches!(
        decode_count_reply(state, OP_BEGIN),
        Err(SharedMetadataError::Storage { .. })
    ));
    let fenced = refusal_value("PAYLOAD_PUBLICATION_FENCED", &["7"]);
    assert!(matches!(
        decode_count_reply(fenced, OP_BEGIN),
        Err(SharedMetadataError::PublicationFenced(_))
    ));
}

#[test]
fn settlement_reply_is_a_zero_or_one_count() {
    assert!(
        !decode_settlement_reply(array(vec![bulk("ok"), bulk("0")]), OP_DELETION_FINISH)
            .expect("stale")
    );
    assert!(
        decode_settlement_reply(array(vec![bulk("ok"), bulk("1")]), OP_DELETION_FINISH)
            .expect("applied")
    );
    assert!(
        decode_settlement_reply(array(vec![bulk("ok"), bulk("2")]), OP_DELETION_FINISH).is_err()
    );
}

fn janitor_lease() -> LeaseToken {
    LeaseToken {
        owner: "client-a".to_owned(),
        fencing_token: 9,
        expires_at: jiff::Timestamp::now(),
    }
}

#[test]
fn deletion_claim_command_is_fenced_by_the_janitor_lease() {
    let keys = keys();
    let cmd = claim_uploaded_object_deletion_cmd(
        keys.claim_uploaded_object_deletion_keys(),
        &janitor_lease(),
        "background-gc-1",
        30_000,
        OBJECT,
        &[],
    );
    let args = command_args(&cmd);
    assert_eq!(args[1], FN_CLAIM_UPLOADED_OBJECT_DELETION);
    assert_eq!(args[2], "10", "ten KEYS");
    assert_eq!(args[12], keys.gc_lock, "gc:lock is the last key");
    let object = OBJECT.to_string();
    assert_eq!(
        &args[13..],
        [
            "client-a",
            "9",
            "background-gc-1",
            "30000",
            object.as_str(),
            "0"
        ]
    );
}

#[test]
fn bound_ledger_claims_through_the_scripted_transport() {
    let (adapter, transport) = ledger_adapter(vec![Step::Fcall {
        function: FN_CLAIM_UPLOADED_OBJECT_DELETION,
        reply: Ok((array(vec![bulk("claimed"), bulk("4")]), durable(1))),
    }]);
    let ledger = adapter.upload_ledger(VOLUME);
    assert_eq!(
        ledger
            .claim_uploaded_object_deletion_under(&janitor_lease(), OBJECT, "janitor-a")
            .expect("claim"),
        UploadedObjectDeletionClaim::Claimed { fencing_token: 4 }
    );
    assert_eq!(transport.remaining(), 0);
}

#[test]
fn deletion_claim_without_the_janitor_lease_is_refused_as_lease_lost() {
    let (adapter, transport) = ledger_adapter(Vec::new());
    assert!(matches!(
        adapter
            .upload_ledger(VOLUME)
            .claim_uploaded_object_deletion(OBJECT, "janitor-a"),
        Err(MetaError::JanitorLeaseLost)
    ));
    assert_eq!(transport.remaining(), 0, "no command is sent");

    let (adapter, transport) = ledger_adapter(vec![Step::Fcall {
        function: FN_CLAIM_UPLOADED_OBJECT_DELETION,
        reply: Ok((refusal_value("FENCED_LEASE_NOT_HELD", &[]), durable(1))),
    }]);
    let error = adapter
        .upload_ledger(VOLUME)
        .claim_uploaded_object_deletion_under(&janitor_lease(), OBJECT, "janitor-a")
        .expect_err("a stale janitor lease is refused");
    assert!(error.is_janitor_lease_lost(), "unexpected: {error}");
    assert_eq!(transport.remaining(), 0);
}

#[test]
fn bound_ledger_refuses_another_volume_without_a_command() {
    let (adapter, transport) = ledger_adapter(Vec::new());
    let ledger = adapter.upload_ledger(VOLUME);
    let mut foreign = entry(OBJECT, 0, "p/b/0");
    foreign.volume_id = VOLUME + 1;
    assert!(ledger.begin_fragment_upload(&foreign).is_err());
    assert_eq!(transport.remaining(), 0);
}

#[test]
fn transport_failure_surfaces_without_a_retry() {
    let (adapter, transport) = ledger_adapter(vec![Step::Fcall {
        function: FN_CLAIM_UPLOADED_OBJECT_DELETION,
        reply: Err(unavailable()),
    }]);
    let ledger = adapter.upload_ledger(VOLUME);
    assert!(
        ledger
            .claim_uploaded_object_deletion_under(&janitor_lease(), OBJECT, "janitor-a")
            .is_err()
    );
    assert_eq!(transport.remaining(), 0, "the claim is not re-sent");
}
