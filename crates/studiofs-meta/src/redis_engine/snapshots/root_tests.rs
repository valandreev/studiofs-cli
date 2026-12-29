use super::*;
use crate::redis_engine::{RedisEventLogAdapter, byos::encode, keyspace::RedisKeyPrefix};
use crate::redis_transport::{RedisEndpoint, RedisPool, RedisPoolConfig};
use crate::shared_metadata::byos::{Image, Stream, tests};
use crate::snapshot::{ServingCheckpoint, SnapshotId, SnapshotSha256};
use crate::snapshot_ports::{
    SnapshotCatalogRoots, SnapshotJobStore, SnapshotRootSource, SnapshotSourceReader,
};
use redis::AsyncCommands;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

async fn connect(
    endpoint: &RedisEndpoint,
    prefix: &RedisKeyPrefix,
) -> backend::RedisSnapshotBackend {
    let config = RedisPoolConfig {
        durability_anchor_key: format!("{prefix}:anchor"),
        ..Default::default()
    };
    let pool = RedisPool::connect(endpoint.clone(), config, &CancellationToken::new())
        .await
        .unwrap();
    backend::RedisSnapshotBackend::new(
        Arc::new(RedisEventLogAdapter::from_pool(
            Arc::new(pool),
            prefix.clone(),
        )),
        1,
    )
}

async fn capture(db: &backend::RedisSnapshotBackend, id: &SnapshotId) -> CaptureOutcome {
    match capture_snapshot(
        db.transport(),
        &db.keys().unwrap(),
        id.as_str(),
        "manual",
        0,
        &backend::call_context(),
    )
    .await
    .unwrap()
    {
        SnapOutcome::Done(out) => out,
        _ => panic!("capture refused"),
    }
}

async fn read(db: &backend::RedisSnapshotBackend, id: &SnapshotId) -> SnapshotRootSource {
    let descriptor = db.load_descriptor(id).await.unwrap();
    db.load_root_source(&descriptor).await.unwrap()
}

async fn append_event(
    conn: &mut redis::aio::MultiplexedConnection,
    keys: &VolumeKeys,
    version: i64,
    event: crate::events::MetaEvent,
) {
    use crate::redis_engine::wire_bytes::{BatchIndexEntry, stream_entry_wire_bytes};
    let payload = crate::events::encode_event(&event).unwrap();
    let tag = u16::from(event.wire_tag());
    let bid = format!("1:{version}");
    let bytes = stream_entry_wire_bytes(version, 1, &bid, tag, payload.len(), 4, 1);
    let index = BatchIndexEntry {
        event_count: 1,
        wire_bytes: bytes.try_into().unwrap(),
    };
    redis::cmd("XADD")
        .arg(&keys.events)
        .arg(format!("{version}-1"))
        .arg("bv")
        .arg(version)
        .arg("bid")
        .arg(&bid)
        .arg("et")
        .arg(tag)
        .arg("ep")
        .arg(&payload)
        .arg("cid")
        .arg("peer")
        .arg("cts")
        .arg(1)
        .arg("len")
        .arg(payload.len())
        .query_async::<String>(conn)
        .await
        .unwrap();
    conn.hset::<_, _, _, ()>(&keys.events_idx, version, index.encode())
        .await
        .unwrap();
    conn.hset::<_, _, _, ()>(&keys.meta, "version", version)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires STUDIOFS_TEST_REDIS_URL with local Valkey"]
async fn valkey_snapshot_roots() {
    use futures::{FutureExt, TryStreamExt};
    let url = std::env::var("STUDIOFS_TEST_REDIS_URL").expect("disposable Valkey required");
    let endpoint = RedisEndpoint::parse(&url).unwrap();
    assert!(
        matches!(endpoint.host(), "127.0.0.1" | "::1" | "localhost")
            && endpoint.password().is_some(),
        "expected authenticated loopback Valkey"
    );
    let mut conn = redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let prefix = RedisKeyPrefix::new(uuid::Uuid::new_v4().simple().to_string()).unwrap();
    let result =
        std::panic::AssertUnwindSafe(exercise_snapshot_roots(&endpoint, &prefix, conn.clone()))
            .catch_unwind()
            .await;
    let keys: Vec<String> = conn
        .scan_match(format!("{prefix}:*"))
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    if !keys.is_empty() {
        conn.del::<_, usize>(keys).await.unwrap();
    }
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

async fn exercise_snapshot_roots(
    endpoint: &RedisEndpoint,
    prefix: &RedisKeyPrefix,
    mut conn: redis::aio::MultiplexedConnection,
) {
    let db = connect(endpoint, prefix).await;
    let keys = db.keys().unwrap();
    crate::redis_engine::bootstrap::install_layout_and_library(
        db.transport(),
        &crate::redis_engine::keyspace::GlobalKeys::new(prefix),
        &backend::call_context(),
    )
    .await
    .unwrap();
    let cut = tests::start();
    conn.hset_multiple::<_, _, _, ()>(
        &keys.meta,
        &[
            ("publication_epoch", "0"),
            ("metadata_format_version", "7"),
            ("event_log_prune_floor", "0"),
            ("total_event_payload_bytes", "0"),
            ("checkpoint_total_event_bytes", "0"),
            ("volume_id", "1"),
            ("state", "active"),
            ("uuid", &uuid::Uuid::from_bytes(cut.volume).to_string()),
            ("version", "4"),
            ("checkpoint_version", "4"),
            ("checkpoint_publication_state", "published"),
        ],
    )
    .await
    .unwrap();
    let checkpoint = ServingCheckpoint {
        inodes: vec![(
            2,
            postcard::to_allocvec(&crate::schema::InodeAttr::new_dir(2, 1, 0, 0, 0o755)).unwrap(),
        )],
        ..Default::default()
    };
    let bytes = postcard::to_allocvec(&checkpoint).unwrap();
    let baseline = serde_json::json!({
        "gen":"1", "version":"4", "chunks":"1", "len":bytes.len().to_string(),
        "sha256": SnapshotSha256::from_bytes(Sha256::digest(&bytes).into()).to_hex()
    })
    .to_string();
    conn.hset::<_, _, _, ()>(&keys.chk_index, "4:1", &baseline)
        .await
        .unwrap();
    conn.set::<_, _, ()>(keys.checkpoint_blob_key(1, 0), bytes)
        .await
        .unwrap();
    let id = |n| SnapshotId::parse(&format!("vol.2026-12-07T10-00-0{n}.000Z")).unwrap();
    // The unchanged installed FCALL and the aware writer both accept
    // ordinary volumes, including reads after expansion.
    let legacy = capture_cmd(keys.snapshot_capture_keys(), id(8).as_str(), "manual", 0)
        .query_async::<Value>(&mut conn)
        .await
        .unwrap();
    assert!(matches!(
        decode_capture_reply(legacy).unwrap(),
        SnapOutcome::Done(CaptureOutcome::Created { .. })
    ));
    capture(&db, &id(0)).await;
    assert!(matches!(
        read(&db, &id(0)).await,
        SnapshotRootSource::Legacy
    ));
    let state = crate::redis_engine::byos::state_key(prefix, 1);
    let mut stream = Stream {
        checkpoint: Image::empty(cut),
        head: cut,
        tail: vec![],
    };
    conn.set::<_, _, ()>(&state, encode(&stream).unwrap())
        .await
        .unwrap();
    capture(&db, &id(1)).await;
    assert!(
        matches!(read(&db, &id(1)).await, SnapshotRootSource::Required { .. }),
        "explicit empty source must carry proof"
    );
    // Stop exactly between projection and CAS. Moving either cursor or
    // replacing the baseline must leave every snapshot key byte-identical.
    let candidate = id(4);
    let mut stale = roots::script(&keys.snapshot_capture_keys());
    stale.arg(candidate.as_str()).arg("manual").arg(0);
    let probe = stale.query_async::<Value>(&mut conn).await.unwrap();
    roots::prepare(
        db.transport(),
        &keys,
        candidate.as_str(),
        &mut stale,
        probe,
        &backend::call_context(),
    )
    .await
    .unwrap();
    let dump = async |c: &mut redis::aio::MultiplexedConnection| {
        let mut result = vec![];
        for key in &keys.snapshot_policy_evaluate_keys()[2..] {
            result.push(
                redis::cmd("DUMP")
                    .arg(key)
                    .query_async::<Option<Vec<u8>>>(c)
                    .await
                    .unwrap(),
            );
        }
        result
    };
    let before = dump(&mut conn).await;
    let refuse = async |c: &mut redis::aio::MultiplexedConnection| {
        let reply = stale.query_async::<Vec<String>>(c).await.unwrap();
        assert_eq!(reply[0], "err");
        assert_eq!(dump(c).await, before);
    };
    conn.hset::<_, _, _, ()>(&keys.meta, "version", 5)
        .await
        .unwrap();
    refuse(&mut conn).await;
    conn.hset::<_, _, _, ()>(&keys.meta, "version", 4)
        .await
        .unwrap();
    conn.hset::<_, _, _, ()>(&keys.chk_index, "4:1", format!("{baseline} "))
        .await
        .unwrap();
    refuse(&mut conn).await;
    conn.hset::<_, _, _, ()>(&keys.chk_index, "4:1", &baseline)
        .await
        .unwrap();
    let event = stream.checkpoint.prepare(&tests::attach()).unwrap();
    stream.tail.push(event.wire().unwrap());
    stream.head.revision += 1;
    conn.set::<_, _, ()>(&state, encode(&stream).unwrap())
        .await
        .unwrap();
    refuse(&mut conn).await;
    capture(&db, &id(2)).await;
    assert!(matches!(
        capture(&db, &id(1)).await,
        CaptureOutcome::Existing(_)
    ));
    let mut image = stream.current().unwrap();
    let retire = image
        .prepare(&crate::shared_metadata::byos::Request {
            id: [7; 16],
            expected: image.cut,
            op: crate::shared_metadata::byos::Operation::Retire(event.identity),
            ..tests::attach()
        })
        .unwrap();
    image.advance(&retire).unwrap();
    let replacement = image
        .prepare(&crate::shared_metadata::byos::Request {
            id: [8; 16],
            expected: image.cut,
            ..tests::attach()
        })
        .unwrap();
    image.advance(&replacement).unwrap();
    stream = Stream {
        head: image.cut,
        checkpoint: image,
        tail: vec![],
    };
    conn.set::<_, _, ()>(&state, encode(&stream).unwrap())
        .await
        .unwrap();
    capture(&db, &id(3)).await;
    use crate::redis_engine::snapshot_policy::{EvaluateRequest, evaluate_cmd};
    conn.hset_multiple::<_, _, _, ()>(
        &keys.snap_policy,
        &[
            ("activation_ms", "1"),
            ("activation_generation", "1"),
            ("generation", "1"),
            ("enabled", "1"),
            ("owner", "worker"),
            ("expires_at_ms", "4000000000000"),
            ("fencing_token", "1"),
        ],
    )
    .await
    .unwrap();
    let request = EvaluateRequest {
        owner: "worker",
        token: 1,
        generation: 1,
        slot_field: "1:2026-12-07:10:00:00",
        kind: "due",
        due_ms: "1000",
        candidate: candidate.as_str(),
        retention_secs: 86400,
    };
    for tag in ["created", "followed"] {
        let cmd = evaluate_cmd(keys.snapshot_policy_evaluate_keys(), &request);
        let reply = roots::execute(
            db.transport(),
            &keys,
            candidate.as_str(),
            cmd,
            OP_CAPTURE,
            &backend::call_context(),
        )
        .await
        .unwrap();
        assert_eq!(split(reply, OP_CAPTURE).unwrap().0, tag);
    }
    let SnapshotRootSource::Required { cut, .. } = read(&db, &candidate).await else {
        panic!("policy capture lost roots")
    };
    assert_eq!(cut.revision, 3);
    let descriptor = db.load_descriptor(&candidate).await.unwrap();
    let raw: String = conn.hget(&keys.snap_src, candidate.as_str()).await.unwrap();
    let mut src: serde_json::Value = serde_json::from_str(&raw).unwrap();
    src.as_object_mut().unwrap().remove("root_manifest");
    conn.hset::<_, _, _, ()>(&keys.snap_src, candidate.as_str(), src.to_string())
        .await
        .unwrap();
    assert!(db.load_root_source(&descriptor).await.is_err());
    let other: String = conn.hget(&keys.snap_src, id(2).as_str()).await.unwrap();
    src["root_manifest"] =
        serde_json::from_str::<serde_json::Value>(&other).unwrap()["root_manifest"].take();
    conn.hset::<_, _, _, ()>(&keys.snap_src, candidate.as_str(), src.to_string())
        .await
        .unwrap();
    assert!(db.load_root_source(&descriptor).await.is_err());
    conn.hset::<_, _, _, ()>(&keys.snap_src, candidate.as_str(), raw)
        .await
        .unwrap();
    // Replay a valid ordinary tail, then occupy the folded root slot.
    use crate::{
        events::MetaEvent,
        schema::{DirEntryValue, FileType, InodeAttr},
    };
    append_event(
        &mut conn,
        &keys,
        5,
        MetaEvent::SetAttr {
            attr: InodeAttr::new_dir(3, 2, 0, 0, 0o755),
        },
    )
    .await;
    capture(&db, &id(6)).await;
    let SnapshotRootSource::Required { cut, .. } = read(&db, &id(6)).await else {
        panic!("missing replayed source")
    };
    assert_eq!(cut.head, 5);
    append_event(
        &mut conn,
        &keys,
        6,
        MetaEvent::AddEntry {
            parent: 2,
            name: b"MEDIA".to_vec(),
            entry: DirEntryValue {
                ino: 3,
                kind: FileType::Directory,
            },
        },
    )
    .await;
    let before = dump(&mut conn).await;
    assert!(
        capture_snapshot(
            db.transport(),
            &keys,
            id(7).as_str(),
            "manual",
            0,
            &backend::call_context()
        )
        .await
        .is_err()
    );
    assert_eq!(dump(&mut conn).await, before);
    conn.set::<_, _, ()>(&state, "invalid").await.unwrap();
    let before = dump(&mut conn).await;
    assert!(
        capture_snapshot(
            db.transport(),
            &keys,
            id(5).as_str(),
            "manual",
            0,
            &backend::call_context()
        )
        .await
        .is_err()
    );
    assert_eq!(dump(&mut conn).await, before);
    drop(db);
    let db = connect(endpoint, prefix).await;
    for n in [0, 8] {
        assert!(matches!(
            db.load_catalog_roots(&id(n)).await.unwrap(),
            SnapshotCatalogRoots::Legacy
        ));
        assert!(matches!(
            read(&db, &id(n)).await,
            SnapshotRootSource::Legacy
        ));
    }
    let mut pinned = vec![];
    for n in 1..=3 {
        let SnapshotRootSource::Required { cut, bytes, proof } = read(&db, &id(n)).await else {
            panic!("missing pin")
        };
        assert!(
            db.load_catalog_roots(&id(n)).await.unwrap()
                == SnapshotCatalogRoots::Required {
                    cut: cut.clone(),
                    proof
                }
        );
        let manifest =
            crate::snapshot::root_manifest::Manifest::decode(&bytes, &cut, proof).unwrap();
        assert_eq!(cut.head, 4);
        assert_eq!(cut.revision, [0, 1, 3][n - 1]);
        if n == 1 {
            assert!(manifest.roots().is_empty())
        } else {
            assert_eq!(manifest.roots().len(), 1);
            pinned.push(manifest.roots()[0].clone());
        }
    }
    assert_eq!(pinned[0].attachment, event.identity.attachment);
    assert_eq!(pinned[1].attachment, replacement.identity.attachment);
    assert_ne!(pinned[0].root, pinned[1].root);
    let removed = id(2);
    let cat = async |c: &mut redis::aio::MultiplexedConnection| -> serde_json::Value {
        serde_json::from_str(
            &c.hget::<_, _, String>(&keys.snap_cat, removed.as_str())
                .await
                .unwrap(),
        )
        .unwrap()
    };
    let original = cat(&mut conn).await;
    let retained = db.load_catalog_roots(&removed).await.unwrap();
    for field in ["root_proof", "root_volume", "root_revision"] {
        let mut partial = original.clone();
        partial.as_object_mut().unwrap().remove(field);
        conn.hset::<_, _, _, ()>(&keys.snap_cat, removed.as_str(), partial.to_string())
            .await
            .unwrap();
        assert!(db.load_catalog_roots(&removed).await.is_err());
    }
    for (field, value) in [
        ("root_volume", "02020202-0202-0202-0202-020202020202"),
        ("root_revision", "-1"),
        ("root_proof", "bad"),
        ("cut", "-1"),
    ] {
        let mut damaged = original.clone();
        damaged[field] = value.into();
        conn.hset::<_, _, _, ()>(&keys.snap_cat, removed.as_str(), damaged.to_string())
            .await
            .unwrap();
        assert!(db.load_catalog_roots(&removed).await.is_err());
    }
    conn.hset::<_, _, _, ()>(&keys.snap_cat, removed.as_str(), original.to_string())
        .await
        .unwrap();
    let descriptor = db.load_descriptor(&removed).await.unwrap();
    let mut damaged = original.clone();
    damaged["root_proof"] = serde_json::Value::String("00".repeat(32));
    conn.hset::<_, _, _, ()>(&keys.snap_cat, removed.as_str(), damaged.to_string())
        .await
        .unwrap();
    assert!(db.load_root_source(&descriptor).await.is_err());
    conn.hset::<_, _, _, ()>(&keys.snap_cat, removed.as_str(), original.to_string())
        .await
        .unwrap();
    assert_eq!(original["root_proof"].as_str().unwrap().len(), 64);
    use crate::redis_engine::snapshot_leases::{cleanup_claim_cmd, cleanup_finalize_cmd};
    let final_keys = keys.snapshot_cleanup_finalize_keys(removed.as_str());
    for cmd in [
        delete_cmd(keys.snapshot_delete_keys(), removed.as_str(), &[]),
        cleanup_claim_cmd(&keys.snapshot_cleanup_claim_keys(), "worker", 60000, &[]),
        cleanup_finalize_cmd(
            &final_keys.iter().map(String::as_str).collect::<Vec<_>>(),
            removed.as_str(),
            "worker",
            1,
            &[],
        ),
    ] {
        let result = cmd.query_async::<Vec<String>>(&mut conn).await.unwrap();
        assert_eq!(result[0], "ok", "{result:?}");
    }
    assert!(
        !conn
            .hexists::<_, _, bool>(&keys.snap_src, removed.as_str())
            .await
            .unwrap()
    );
    assert!(db.load_catalog_roots(&removed).await.unwrap() == retained);
    let tombstone = cat(&mut conn).await;
    assert_eq!(tombstone["lifecycle"], "deleted");
    for name in ["root_proof", "root_volume", "root_revision"] {
        assert_eq!(tombstone[name], original[name]);
    }
}
