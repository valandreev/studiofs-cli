use super::{
    DEFAULT_PG_SYNC_MAX_BATCHES_PER_PAGE, DEFAULT_PG_SYNC_MAX_RESPONSE_BYTES_PER_PAGE,
    PG_SYNC_MAX_BATCHES_PER_PAGE_ENV_VAR, PG_SYNC_MAX_RESPONSE_BYTES_PER_PAGE_ENV_VAR,
    PgOpenOptions, PgTestVolume, pg_dsn, pg_err, run_async, seed_local, set_test_env,
};
use crate::engine::{MetaError, MetaResult};
use crate::events::{MetaEvent, encode_event};
use crate::pg_engine::PgMetaEngine;
use crate::pg_engine::janitor::{pg_event_log_prune_lock_key, pg_janitor_lock_key};
use crate::pg_engine::sql;
use std::collections::BTreeSet;
use std::sync::atomic::Ordering;

async fn insert_event_rows(
    client: &mut tokio_postgres::Client,
    volume_id: i64,
    rows: &[(i64, &[u8], &str)],
) -> MetaResult<()> {
    let tx = client
        .transaction()
        .await
        .map_err(|error| MetaError::Storage(pg_err(error)))?;
    let session = crate::pg_engine::PublicationSession::begin(&tx, volume_id).await?;
    for (batch_version, payload, client_id) in rows {
        tx.execute(
            "INSERT INTO event_log (vol, batch_version, event_type, event_payload, client_id) \
             VALUES ($1, $2, 'test', $3, $4)",
            &[&volume_id, batch_version, payload, client_id],
        )
        .await
        .map_err(|error| MetaError::Storage(pg_err(error)))?;
    }
    session.finish(&tx, volume_id).await?;
    tx.commit()
        .await
        .map_err(|error| MetaError::Storage(pg_err(error)))
}

#[test]
fn foreign_event_page_query_is_bounded_and_exposes_page_metadata() {
    assert!(sql::SELECT_FOREIGN_EVENT_ROWS.contains("LIMIT $4::BIGINT"));
    assert!(sql::SELECT_FOREIGN_EVENT_ROWS.contains("batch_version <= $3"));
    assert!(sql::SELECT_FOREIGN_EVENT_ROWS.contains("p.has_more"));
    assert!(sql::SELECT_FOREIGN_EVENT_ROWS.contains("p.oversized"));
    assert!(sql::SELECT_FOREIGN_EVENT_ROWS.contains("octet_length(e.event_payload)"));
    assert!(
        sql::SELECT_FOREIGN_EVENT_ROWS
            .contains("COALESCE(BOOL_OR(response_bytes > $5::BIGINT), false)")
    );
}

#[test]
fn metadata_replay_state_query_uses_shared_replay_lock() {
    assert!(sql::SELECT_METADATA_REPLAY_STATE.contains("event_log_prune_floor"));
    assert!(sql::SELECT_METADATA_REPLAY_STATE.contains("checkpoint_version"));
    assert!(!sql::SELECT_METADATA_REPLAY_STATE.contains("FOR SHARE"));
    assert!(!sql::SELECT_METADATA_REPLAY_STATE.contains("checkpoint_age_ms"));
    assert!(sql::SELECT_METADATA_HEAD_STATE.contains("checkpoint_age_ms"));
    assert!(sql::ACQUIRE_METADATA_REPLAY_ADVISORY_LOCK.contains("pg_advisory_xact_lock_shared"));
    assert!(sql::ACQUIRE_METADATA_REPLAY_ADVISORY_LOCK.contains("$1::BIGINT"));
}

#[test]
#[ignore = "requires a disposable PostgreSQL instance"]
fn pg_head_state_uses_newest_compatible_checkpoint() {
    use std::sync::Arc;
    use std::time::Duration;

    use crate::pg_engine::runtime::PgConnectionPool;
    use crate::pg_engine::shared_adapter::PgSharedMetadataAdapter;
    use crate::shared_metadata::{
        RemoteCallContext, SharedEventLogPort, SharedVolumeBootstrapPort,
    };
    use crate::version::{SERVING_CHECKPOINT_FORMAT, SERVING_CHECKPOINT_SCHEMA};

    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required");
    let schema = super::IsolatedPgSchema::new(&dsn);
    let dsn = schema.dsn();
    let volume = PgTestVolume::new(dsn, "head-compatible-checkpoint");
    let vol = volume.volume_id;
    let timeout = Duration::from_secs(10);
    let adapter = PgSharedMetadataAdapter::new(
        Arc::new(PgConnectionPool::new(dsn.to_owned(), timeout, timeout, 1).expect("pool")),
        timeout,
    );
    run_async(async {
        let (client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
            .await
            .expect("connect");
        let _connection = tokio::spawn(connection);
        client.execute("UPDATE metadata_state SET version = 8, checkpoint_version = 2 WHERE vol = $1", &[&vol])
            .await.expect("set baseline checkpoint");
        let format = SERVING_CHECKPOINT_FORMAT.current as i16;
        let next_format = format + 1;
        let schema_version = SERVING_CHECKPOINT_SCHEMA.current as i16;
        client.execute(
            "INSERT INTO serving_checkpoint_encodings
             (vol, checkpoint_version, checkpoint_format, checkpoint_schema, publication_generation,
              snapshot, checkpoint_sha256)
             SELECT vol, candidate.version, candidate.format, $4::SMALLINT, 1, snapshot, checkpoint_sha256
             FROM metadata_state CROSS JOIN (VALUES (6::BIGINT, $2::SMALLINT), (8, $3))
             AS candidate(version, format) WHERE vol = $1",
            &[&vol, &format, &next_format, &schema_version],
        ).await.expect("insert compatible and incompatible encodings");
        let ctx = RemoteCallContext::with_timeout(timeout, tokio_util::sync::CancellationToken::new());
        let head = adapter.read_head_state(vol, &ctx).await.expect("read volume head");
        assert_eq!(head.head_version, 8);
        assert_eq!(head.checkpoint_version, 6);

        client
            .batch_execute("ALTER TABLE serving_checkpoint_encodings RENAME TO hidden_encodings")
            .await
            .expect("hide the optional checkpoint encodings table");
        let head = adapter.read_head_state(vol, &ctx).await.expect("read baseline-only head");
        assert_eq!(head.checkpoint_version, 2);
        assert!(head.policy.is_some(), "an adopted policy is reported");

        client
            .execute("DELETE FROM volume_protocol WHERE vol = $1", &[&vol])
            .await
            .expect("drop the volume protocol row");
        let head = adapter
            .read_head_state(vol, &ctx)
            .await
            .expect("a missing volume protocol row must not fail the head read");
        assert_eq!(head.policy, None, "match read_volume_protocol's missing-row result");
        assert_eq!(
            adapter.read_volume_protocol(vol, &ctx).await.expect("read volume protocol"),
            None
        );
        Ok(())
    }).unwrap();
}

#[test]
fn metadata_replay_lock_key_is_isolated_from_janitor_lock() {
    assert_ne!(
        pg_event_log_prune_lock_key(1),
        pg_janitor_lock_key(1),
        "event-log replay/prune must not contend with object janitor work"
    );
}

#[test]
fn foreign_event_page_rejects_non_positive_limits_without_postgres() {
    assert!(PgMetaEngine::validate_foreign_event_page_limits(0, 1).is_err());
    assert!(PgMetaEngine::validate_foreign_event_page_limits(-1, 1).is_err());
    assert!(PgMetaEngine::validate_foreign_event_page_limits(1, 0).is_err());
    assert!(PgMetaEngine::validate_foreign_event_page_limits(1, -1).is_err());
}

#[test]
fn pg_sync_page_limits_fall_back_for_invalid_environment_values() {
    let _batches = set_test_env(PG_SYNC_MAX_BATCHES_PER_PAGE_ENV_VAR, "-1");
    let _bytes = set_test_env(
        PG_SYNC_MAX_RESPONSE_BYTES_PER_PAGE_ENV_VAR,
        "not-an-integer",
    );

    assert_eq!(
        PgMetaEngine::env_positive_i64(
            PG_SYNC_MAX_BATCHES_PER_PAGE_ENV_VAR,
            DEFAULT_PG_SYNC_MAX_BATCHES_PER_PAGE,
        ),
        DEFAULT_PG_SYNC_MAX_BATCHES_PER_PAGE
    );
    assert_eq!(
        PgMetaEngine::env_positive_i64(
            PG_SYNC_MAX_RESPONSE_BYTES_PER_PAGE_ENV_VAR,
            DEFAULT_PG_SYNC_MAX_RESPONSE_BYTES_PER_PAGE,
        ),
        DEFAULT_PG_SYNC_MAX_RESPONSE_BYTES_PER_PAGE
    );
}

#[test]
fn pg_sync_page_limits_trim_whitespace_and_reject_zero() {
    let _batches = set_test_env(PG_SYNC_MAX_BATCHES_PER_PAGE_ENV_VAR, " 128 ");
    let _bytes = set_test_env(PG_SYNC_MAX_RESPONSE_BYTES_PER_PAGE_ENV_VAR, "0");

    assert_eq!(
        PgMetaEngine::env_positive_i64(
            PG_SYNC_MAX_BATCHES_PER_PAGE_ENV_VAR,
            DEFAULT_PG_SYNC_MAX_BATCHES_PER_PAGE,
        ),
        128
    );
    assert_eq!(
        PgMetaEngine::env_positive_i64(
            PG_SYNC_MAX_RESPONSE_BYTES_PER_PAGE_ENV_VAR,
            DEFAULT_PG_SYNC_MAX_RESPONSE_BYTES_PER_PAGE,
        ),
        DEFAULT_PG_SYNC_MAX_RESPONSE_BYTES_PER_PAGE
    );
}

#[test]
fn pull_foreign_events_skips_remote_when_cursor_passes_frozen_target() {
    let (_dir, engine) = super::temp_pg_engine_for_unit();
    engine
        .remote_format_validated
        .store(true, Ordering::Release);
    engine.local_version.store(12, Ordering::Release);
    engine
        .metadata_startup_target_version
        .store(10, Ordering::Release);

    assert!(matches!(engine.pull_foreign_events_locked(None), Ok(false)));
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn pg_foreign_event_pages_respect_cursor_target_and_batch_budget() {
    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required for this ignored test");
    let volume = PgTestVolume::new(&dsn, "pg-foreign-event-pages");

    run_async(async {
        let (mut client, connection) =
            tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
                .await
                .map_err(|error| crate::engine::MetaError::Storage(error.to_string()))?;
        let connection_task = tokio::spawn(connection);
        insert_event_rows(
            &mut client,
            volume.volume_id,
            &[
                (1, b"one-a", "remote-a"),
                (1, b"one-b", "remote-a"),
                (2, b"two-a", "remote-b"),
                (3, b"three-a", "remote-c"),
                (4, b"four-a", "remote-d"),
            ],
        )
        .await
        .map_err(|error| crate::engine::MetaError::Storage(error.to_string()))?;

        let first =
            PgMetaEngine::query_foreign_event_page(&client, volume.volume_id, 0, 3, 2, 1_000)
                .await?;
        assert_eq!(first.first_batch_version, Some(1));
        assert_eq!(first.last_batch_version, Some(2));
        assert_eq!(first.batch_count, 2);
        assert_eq!(first.event_count, 3);
        assert!(first.has_more);
        assert!(!first.oversized);
        assert_eq!(
            first
                .rows
                .iter()
                .map(|row| row.get::<_, i64>(0))
                .collect::<Vec<_>>(),
            vec![1, 1, 2]
        );

        let second = PgMetaEngine::query_foreign_event_page(
            &client,
            volume.volume_id,
            first.last_batch_version.expect("first page last batch"),
            3,
            2,
            1_000,
        )
        .await?;
        assert_eq!(second.first_batch_version, Some(3));
        assert_eq!(second.last_batch_version, Some(3));
        assert_eq!(second.batch_count, 1);
        assert_eq!(second.event_count, 1);
        assert!(!second.has_more);
        assert_eq!(second.rows.len(), 1);

        let empty =
            PgMetaEngine::query_foreign_event_page(&client, volume.volume_id, 3, 3, 2, 1_000)
                .await?;
        assert!(empty.rows.is_empty());
        assert_eq!(empty.first_batch_version, None);
        assert_eq!(empty.last_batch_version, None);
        assert!(!empty.has_more);

        let past_target =
            PgMetaEngine::query_foreign_event_page(&client, volume.volume_id, 4, 3, 2, 1_000)
                .await?;
        assert!(past_target.rows.is_empty());
        assert_eq!(past_target.first_batch_version, None);
        assert!(!past_target.has_more);

        connection_task.abort();
        Ok::<(), crate::engine::MetaError>(())
    })
    .expect("bounded foreign event pages");
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn pg_foreign_event_page_rejects_a_pruned_replay_gap() {
    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required for this ignored test");
    let volume = PgTestVolume::new(&dsn, "pg-foreign-event-gap");

    run_async(async {
        let (mut client, connection) =
            tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
                .await
                .map_err(|error| crate::engine::MetaError::Storage(error.to_string()))?;
        let connection_task = tokio::spawn(connection);
        insert_event_rows(
            &mut client,
            volume.volume_id,
            &[(51, b"after-gap", "remote")],
        )
        .await
        .map_err(|error| crate::engine::MetaError::Storage(error.to_string()))?;

        let error = match PgMetaEngine::query_foreign_event_page(
            &client,
            volume.volume_id,
            5,
            60,
            8,
            1_000,
        )
        .await
        {
            Ok(_) => panic!("a page after a pruned range must not be replayed"),
            Err(error) => error,
        };
        assert!(matches!(
            error,
            crate::engine::MetaError::ReplayGap {
                local_version: 5,
                first_available_version: 51,
                target_version: 60,
            }
        ));

        connection_task.abort();
        Ok::<(), crate::engine::MetaError>(())
    })
    .expect("foreign event page must reject a replay gap");
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn pg_foreign_event_page_rejects_an_empty_replay_window() {
    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required for this ignored test");
    let volume = PgTestVolume::new(&dsn, "pg-foreign-event-empty-gap");

    run_async(async {
        let (client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
            .await
            .map_err(|error| crate::engine::MetaError::Storage(error.to_string()))?;
        let connection_task = tokio::spawn(connection);
        client
            .execute(
                "UPDATE metadata_state SET version = 60, checkpoint_version = 60, event_log_prune_floor = 0 WHERE vol = $1",
                &[&volume.volume_id],
            )
            .await
            .map_err(|error| crate::engine::MetaError::Storage(error.to_string()))?;

        let error = match PgMetaEngine::query_foreign_event_page(
            &client,
            volume.volume_id,
            5,
            60,
            8,
            1_000,
        )
        .await
        {
            Ok(_) => panic!("an empty pruned window must not be treated as a clean page"),
            Err(error) => error,
        };
        assert!(matches!(
            error,
            crate::engine::MetaError::ReplayGap {
                local_version: 5,
                first_available_version: 6,
                target_version: 60,
            }
        ));

        connection_task.abort();
        Ok::<(), crate::engine::MetaError>(())
    })
    .expect("empty foreign event page must reject a replay gap");
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn pg_foreign_event_page_stops_before_byte_budget_without_oversizing() {
    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required for this ignored test");
    let volume = PgTestVolume::new(&dsn, "pg-foreign-event-byte-budget");

    run_async(async {
        let (mut client, connection) =
            tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
                .await
                .map_err(|error| crate::engine::MetaError::Storage(error.to_string()))?;
        let connection_task = tokio::spawn(connection);
        insert_event_rows(
            &mut client,
            volume.volume_id,
            &[
                (1, b"first", "remote-a"),
                (2, b"second", "remote-b"),
                (3, b"third", "remote-c"),
            ],
        )
        .await
        .map_err(|error| crate::engine::MetaError::Storage(error.to_string()))?;

        let first_batch =
            PgMetaEngine::query_foreign_event_page(&client, volume.volume_id, 0, 3, 1, 1_000_000)
                .await?;
        assert_eq!(first_batch.batch_count, 1);
        assert_eq!(first_batch.event_count, 1);
        assert!(first_batch.response_bytes > 0);

        let page = PgMetaEngine::query_foreign_event_page(
            &client,
            volume.volume_id,
            0,
            3,
            3,
            first_batch.response_bytes,
        )
        .await?;
        assert_eq!(page.first_batch_version, Some(1));
        assert_eq!(page.last_batch_version, Some(1));
        assert_eq!(page.batch_count, 1);
        assert_eq!(page.event_count, 1);
        assert_eq!(page.response_bytes, first_batch.response_bytes);
        assert!(page.has_more);
        assert!(!page.oversized);
        assert_eq!(
            page.rows
                .iter()
                .map(|row| row.get::<_, i64>(0))
                .collect::<BTreeSet<_>>(),
            BTreeSet::from([1])
        );

        connection_task.abort();
        Ok::<(), crate::engine::MetaError>(())
    })
    .expect("byte-budget foreign event page");
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn pg_foreign_event_page_keeps_oversized_first_batch_atomic() {
    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required for this ignored test");
    let volume = PgTestVolume::new(&dsn, "pg-foreign-event-oversized-page");

    run_async(async {
        let (mut client, connection) =
            tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
                .await
                .map_err(|error| crate::engine::MetaError::Storage(error.to_string()))?;
        let connection_task = tokio::spawn(connection);
        insert_event_rows(
            &mut client,
            volume.volume_id,
            &[
                (1, b"oversized-a", "remote-a"),
                (1, b"oversized-b", "remote-a"),
                (2, b"next", "remote-b"),
            ],
        )
        .await
        .map_err(|error| crate::engine::MetaError::Storage(error.to_string()))?;

        let page =
            PgMetaEngine::query_foreign_event_page(&client, volume.volume_id, 0, 2, 8, 1).await?;
        assert_eq!(page.first_batch_version, Some(1));
        assert_eq!(page.last_batch_version, Some(1));
        assert_eq!(page.batch_count, 1);
        assert_eq!(page.event_count, 2);
        assert!(page.oversized);
        assert!(page.has_more);

        let versions = page
            .rows
            .iter()
            .map(|row| row.get::<_, i64>(0))
            .collect::<BTreeSet<_>>();
        assert_eq!(versions, BTreeSet::from([1]));

        connection_task.abort();
        Ok::<(), crate::engine::MetaError>(())
    })
    .expect("oversized foreign event page");
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn pg_foreign_event_batch_rejects_mixed_client_identities() {
    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required for this ignored test");
    let volume = PgTestVolume::new(&dsn, "pg-foreign-event-mixed-clients");

    run_async(async {
        let (mut client, connection) =
            tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
                .await
                .map_err(|error| crate::engine::MetaError::Storage(error.to_string()))?;
        let connection_task = tokio::spawn(connection);
        let event = MetaEvent::RemoveAttr { ino: 42 };
        let payload = encode_event(&event)?;
        let seed_tx = client.transaction().await.unwrap();
        let session =
            crate::pg_engine::PublicationSession::begin(&seed_tx, volume.volume_id).await?;
        for client_id in ["remote-a", "remote-b"] {
            seed_tx
                .execute(
                    "INSERT INTO event_log \
                 (vol, batch_version, event_type, event_payload, client_id) \
                 VALUES ($1, 1, $2, $3, $4)",
                    &[&volume.volume_id, &event.kind(), &payload, &client_id],
                )
                .await
                .map_err(|error| crate::engine::MetaError::Storage(error.to_string()))?;
        }
        session.finish(&seed_tx, volume.volume_id).await?;
        seed_tx.commit().await.unwrap();

        let page =
            PgMetaEngine::query_foreign_event_page(&client, volume.volume_id, 0, 1, 8, 1_000)
                .await?;
        let error = super::metadata_io::pg_rows_to_replayed_rows(page.rows)
            .and_then(|replayed| {
                super::RemoteApplyCoordinator::decode_replayed_batch(&replayed, 0, "local")
            })
            .expect_err("mixed client identities must fail closed");
        assert!(matches!(
            error,
            crate::engine::MetaError::Storage(message)
                if message.contains("mixed client identities")
        ));

        connection_task.abort();
        Ok::<(), crate::engine::MetaError>(())
    })
    .expect("mixed-client foreign event batch");
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn pg_foreign_event_decode_error_identifies_the_event_log_row() {
    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required for this ignored test");
    let volume = PgTestVolume::new(&dsn, "pg-foreign-event-decode-error");

    run_async(async {
        let (mut client, connection) =
            tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
                .await
                .map_err(|error| crate::engine::MetaError::Storage(error.to_string()))?;
        let connection_task = tokio::spawn(connection);
        let payload = [0x01_u8, 0xff];
        let seed_tx = client.transaction().await.unwrap();
        let session =
            crate::pg_engine::PublicationSession::begin(&seed_tx, volume.volume_id).await?;
        seed_tx
            .execute(
                "INSERT INTO event_log \
                 (vol, batch_version, event_type, event_payload, client_id) \
                 VALUES ($1, 1, 'remove_attr', $2, 'remote-client')",
                &[&volume.volume_id, &&payload[..]],
            )
            .await
            .map_err(|error| crate::engine::MetaError::Storage(error.to_string()))?;
        session.finish(&seed_tx, volume.volume_id).await?;
        seed_tx.commit().await.unwrap();

        let page =
            PgMetaEngine::query_foreign_event_page(&client, volume.volume_id, 0, 1, 8, 1_000)
                .await?;
        let seq_id: i64 = page.rows[0].get("seq_id");
        let error = super::metadata_io::pg_rows_to_replayed_rows(page.rows)
            .and_then(|replayed| {
                super::RemoteApplyCoordinator::decode_replayed_batch(&replayed, 0, "local")
            })
            .expect_err("corrupt event payload must fail closed");
        assert!(matches!(&error, crate::engine::MetaError::Serialization(_)));
        let message = error.to_string();
        assert!(message.contains("payload decode failed"), "{message}");
        assert!(message.contains(&format!("seq_id={seq_id}")), "{message}");
        assert!(message.contains("batch_version=1"), "{message}");
        assert!(message.contains("event_type=remove_attr"), "{message}");
        assert!(!message.contains("remote-client"), "{message}");

        connection_task.abort();
        let _ = connection_task.await;
        Ok::<(), crate::engine::MetaError>(())
    })
    .expect("foreign event decode error must identify its row");
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn pg_unsupported_event_stops_replay_before_durable_cursor_advance() {
    use crate::engine::{MetaError, MetaInodes, UpgradeRequiredReason};
    use crate::events::UnsupportedEventReason;
    use crate::trash::{MetaVolumeSettings, VolumeSettings};

    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required for this ignored test");
    let volume = PgTestVolume::new(&dsn, "pg-unsupported-event-replay");
    let dir = studiofs_test_support::workspace_target_tempdir("test-");
    let db = dir.path().join("meta.redb");
    seed_local(&db, &volume.format_info());
    let engine = PgMetaEngine::open_with_options(
        &db,
        PgOpenOptions {
            background_poll: false,
            ..Default::default()
        },
    )
    .unwrap();
    let settings = VolumeSettings {
        revision: 1,
        ..Default::default()
    };
    let known = encode_event(&MetaEvent::SetVolumeSettings { settings }).unwrap();
    let unknown = b"SFS-EVT\x01\xff";
    run_async(async {
        let (mut client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls).await.unwrap();
        let connection_task = tokio::spawn(connection);
        let seed_tx = client.transaction().await.unwrap();
        let session = crate::pg_engine::PublicationSession::begin(&seed_tx, volume.volume_id).await?;
        seed_tx.execute(
            "INSERT INTO event_log (vol, batch_version, event_type, event_payload, client_id)              VALUES ($1, 1, 'set_volume_settings', $2, 'remote'),                     ($1, 2, 'set_volume_settings', $3, 'remote')",
            &[&volume.volume_id, &known, &&unknown[..]],
        ).await.unwrap();
        seed_tx.execute("UPDATE metadata_state SET version=2 WHERE vol=$1", &[&volume.volume_id]).await.unwrap();
        session.finish(&seed_tx, volume.volume_id).await?;
        seed_tx.commit().await.unwrap();
        connection_task.abort();
        let _ = connection_task.await;
        Ok(())
    })
    .unwrap();

    let apply = |target| engine.pull_foreign_events_locked_to_target(None, target, None);
    let cursor = || {
        engine
            .local
            .get_counter(crate::pg_engine::LOCAL_PG_VERSION_COUNTER)
            .unwrap()
    };
    let unsupported = |result| {
        matches!(
            result,
            Err(MetaError::UpgradeRequired {
                reason: UpgradeRequiredReason::UnsupportedEvent(UnsupportedEventReason::Tag(255))
            })
        )
    };

    assert!(unsupported(apply(2)));
    assert_eq!(cursor(), 0);
    assert_eq!(
        engine.local.volume_settings().unwrap(),
        VolumeSettings::default()
    );

    assert!(apply(1).unwrap(), "valid prefix applies when fetched alone");
    assert_eq!(cursor(), 1);
    assert_eq!(engine.local.volume_settings().unwrap(), settings);
    assert!(
        unsupported(apply(2)),
        "retry still refuses the unsupported batch"
    );
    assert_eq!(cursor(), 1);
    assert_eq!(engine.local_version.load(Ordering::SeqCst), 1);
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn pg_producer_splits_projected_batch_before_assigning_versions() {
    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required for this ignored test");
    let _bytes = set_test_env(PG_SYNC_MAX_RESPONSE_BYTES_PER_PAGE_ENV_VAR, "128");
    let volume = PgTestVolume::new(&dsn, "pg-producer-bounded-batch");
    let dir = studiofs_test_support::workspace_target_tempdir("test-");
    let db = dir.path().join("meta.redb");
    seed_local(&db, &volume.format_info());
    let engine = PgMetaEngine::open_with_options(
        &db,
        PgOpenOptions {
            background_poll: false,
            ..Default::default()
        },
    )
    .expect("open pg engine");

    run_async(async {
        let events = (1..=3)
            .map(|ino| MetaEvent::RemoveAttr { ino })
            .collect::<Vec<_>>();
        engine.push_event_log_batch_locked(&events)?;

        let (client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
            .await
            .map_err(|error| crate::engine::MetaError::Storage(error.to_string()))?;
        let connection_task = tokio::spawn(connection);
        let rows = client
            .query(
                "SELECT batch_version, COUNT(*)::BIGINT, \
                 SUM(pg_column_size(batch_version) + pg_column_size(seq_id) \
                     + pg_column_size(event_type) + octet_length(event_payload) \
                     + COALESCE(pg_column_size(client_id), 0))::BIGINT \
                 FROM event_log WHERE vol = $1 GROUP BY batch_version ORDER BY batch_version",
                &[&volume.volume_id],
            )
            .await
            .map_err(|error| crate::engine::MetaError::Storage(error.to_string()))?;

        assert_eq!(rows.iter().map(|row| row.get::<_, i64>(1)).sum::<i64>(), 3);
        assert!(rows.len() > 1, "producer must split the projected range");
        for row in rows {
            assert!(
                row.get::<_, i64>(2) <= 128,
                "published batch exceeded replay byte cap"
            );
        }

        connection_task.abort();
        Ok::<(), crate::engine::MetaError>(())
    })
    .expect("producer must publish bounded event batches");
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn pg_producer_rejects_single_event_over_byte_cap_before_version_bump() {
    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required for this ignored test");
    let _bytes = set_test_env(PG_SYNC_MAX_RESPONSE_BYTES_PER_PAGE_ENV_VAR, "1");
    let volume = PgTestVolume::new(&dsn, "pg-producer-oversized-event");
    let dir = studiofs_test_support::workspace_target_tempdir("test-");
    let db = dir.path().join("meta.redb");
    seed_local(&db, &volume.format_info());
    let engine = PgMetaEngine::open_with_options(
        &db,
        PgOpenOptions {
            background_poll: false,
            ..Default::default()
        },
    )
    .expect("open pg engine");

    run_async(async {
        let (client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
            .await
            .map_err(|error| crate::engine::MetaError::Storage(error.to_string()))?;
        let connection_task = tokio::spawn(connection);
        let before = client
            .query_one(
                "SELECT version FROM metadata_state WHERE vol = $1",
                &[&volume.volume_id],
            )
            .await
            .map_err(|error| crate::engine::MetaError::Storage(error.to_string()))?
            .get::<_, i64>(0);

        let error = engine
            .push_event_log_batch_locked(&[MetaEvent::RemoveAttr { ino: 42 }])
            .expect_err("a single event larger than the replay byte cap must be rejected");
        assert!(matches!(
            error,
            crate::engine::MetaError::EventTooLarge { .. }
        ));

        let after = client
            .query_one(
                "SELECT version FROM metadata_state WHERE vol = $1",
                &[&volume.volume_id],
            )
            .await
            .map_err(|error| crate::engine::MetaError::Storage(error.to_string()))?
            .get::<_, i64>(0);
        assert_eq!(
            after, before,
            "rejected event must not bump metadata version"
        );
        let event_count = client
            .query_one(
                "SELECT COUNT(*)::BIGINT FROM event_log WHERE vol = $1",
                &[&volume.volume_id],
            )
            .await
            .map_err(|error| crate::engine::MetaError::Storage(error.to_string()))?
            .get::<_, i64>(0);
        assert_eq!(event_count, 0, "rejected event must not be inserted");

        connection_task.abort();
        Ok::<(), crate::engine::MetaError>(())
    })
    .expect("oversized event must be rejected before publication");
}
