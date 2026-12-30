use super::*;

use crate::pg_engine::snapshot_control::{
    SnapshotCaptureRequest, allocate_snapshot_id, capture_snapshot_cut,
    capture_snapshot_in_transaction, expire_snapshot_in_transaction,
    request_snapshot_delete_in_transaction,
};
use crate::snapshot::{
    MAX_RETENTION_SECS, SnapshotCreationState, SnapshotId, SnapshotLifecycle, SnapshotOrigin,
    SnapshotRetention, SnapshotSha256,
};
use crate::snapshot_ports::{
    SnapshotCleanupStore, SnapshotMountStore, SnapshotPortError, SnapshotWorkerId,
};
use jiff::Timestamp;

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn pg_maintenance_policy_preserves_snapshot_and_replay_history() {
    use crate::compat::ClientCapabilities;
    use crate::pg_engine::{PublicationSession, read_volume_protocol, update_volume_protocol};
    use crate::volume_protocol::{FeatureState, ProtocolRejection};

    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required");
    let schema = IsolatedPgSchema::new(&dsn);
    let dsn = schema.dsn();
    let volume = PgTestVolume::new(dsn, "maintenance-history");
    let snapshot = capture_entry_once(
        dsn,
        snapshot_request(volume.volume_id, SnapshotOrigin::Manual),
    );
    set_snapshot_state(
        dsn,
        volume.volume_id,
        snapshot.snapshot_id.as_str(),
        "ready",
        "completed",
        Some(Timestamp::now()),
        None,
    );
    let compatible_snapshot = capture_entry_once(
        dsn,
        snapshot_request(volume.volume_id, SnapshotOrigin::Automatic),
    );
    set_snapshot_state(
        dsn,
        volume.volume_id,
        compatible_snapshot.snapshot_id.as_str(),
        "ready",
        "completed",
        Some(Timestamp::now()),
        None,
    );
    let dir = studiofs_test_support::workspace_target_tempdir("maintenance-history-");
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

    run_async(async {
        let (mut client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls).await
            .map_err(|error| MetaError::Storage(pg_err(error)))?;
        let _connection = tokio::spawn(connection);
        let vol = volume.volume_id;
        let id = snapshot.snapshot_id.as_str();
        let worker = SnapshotWorkerId::new("maintenance-worker").unwrap();
        engine.request_delete(&compatible_snapshot.snapshot_id).await.unwrap();
        let claim = engine.claim_next(&worker, Duration::from_secs(60)).await.unwrap().unwrap();
        assert_eq!(claim.catalog.snapshot_id, compatible_snapshot.snapshot_id);
        let finalized = engine.finalize_deleted(&claim).await.unwrap();
        assert_eq!(finalized.lifecycle, SnapshotLifecycle::Deleted);
        engine.request_delete(&snapshot.snapshot_id).await.unwrap();

        let tx = client.transaction().await.unwrap();
        let publisher = PublicationSession::begin(&tx, vol).await?;
        tx.execute("INSERT INTO event_log (vol, batch_version, event_type, event_payload, client_id)
                    VALUES ($1, 1, 'test', decode('00', 'hex'), 'maintenance-test')", &[&vol]).await.unwrap();
        tx.execute("UPDATE metadata_state SET version = 1, checkpoint_version = 1 WHERE vol = $1", &[&vol]).await.unwrap();
        publisher.finish(&tx, vol).await?;
        tx.commit().await.unwrap();

        let capability = "maintenance.payload_gc.v3";
        let mut actor = ClientCapabilities::current();
        actor.maintain.insert(capability);
        let mut policy = read_volume_protocol(&client, vol).await?;
        for state in [FeatureState::Available, FeatureState::Compatible] {
            policy.requirements.features.insert(capability.to_owned(), state);
            let tx = client.transaction().await.unwrap();
            policy = update_volume_protocol(&tx, vol, policy.epoch, &policy, &actor, "test").await?;
            tx.commit().await.unwrap();
        }
        policy.requirements.features.insert(capability.to_owned(), FeatureState::Required);
        policy.requirements.maintain.insert(capability.to_owned());

        // A live lease blocks activation. Its expired owner can remain recorded.
        client.execute("INSERT INTO snapshot_cleanup_leases
                        (vol, snapshot_id, owner, fencing_token, lease_expires_at)
                        VALUES ($1, $2, 'admitted', 1, clock_timestamp() + interval '1 hour')",
            &[&vol, &id]).await.unwrap();
        let tx = client.transaction().await.unwrap();
        assert!(matches!(
            update_volume_protocol(&tx, vol, policy.epoch, &policy, &actor, "test").await,
            Err(MetaError::VolumeProtocolRejected(ProtocolRejection::MaintenanceInProgress))
        ));
        tx.rollback().await.unwrap();
        assert_eq!(read_volume_protocol(&client, vol).await?.epoch, policy.epoch);
        client.execute("UPDATE snapshot_cleanup_leases SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE vol = $1 AND snapshot_id = $2", &[&vol, &id]).await.unwrap();
        client.execute(
            "INSERT INTO serving_checkpoint_encodings
                (vol, checkpoint_version, checkpoint_format, checkpoint_schema, publication_generation,
                 snapshot, checkpoint_sha256)
             SELECT vol, checkpoint_version, 4, 1, 1, snapshot, checkpoint_sha256 FROM metadata_state WHERE vol = $1",
            &[&vol],
        ).await.unwrap();
        let tx = client.transaction().await.unwrap();
        let active = update_volume_protocol(&tx, vol, policy.epoch, &policy, &actor, "test").await?;
        tx.commit().await.unwrap();

        // Emulate a worker that already mounted before the fence was installed.
        // Each statement runs without the maintenance GUCs used by current code.
        let one = 1_i64;
        let vol_param: &[&(dyn tokio_postgres::types::ToSql + Sync)] = &[&vol];
        let lease_params: &[&(dyn tokio_postgres::types::ToSql + Sync)] = &[&vol, &id];
        let prune_params: &[&(dyn tokio_postgres::types::ToSql + Sync)] = &[&vol, &one, &one];
        let legacy_finalization = client.transaction().await.unwrap();
        assert_eq!(legacy_finalization.execute(
            "DELETE FROM snapshot_source_checkpoints WHERE vol = $1 AND snapshot_id = $2",
            lease_params,
        ).await.unwrap(), 1);
        let error = legacy_finalization.execute(
            "UPDATE snapshot_catalog SET lifecycle = 'deleted', updated_at = clock_timestamp()
             WHERE vol = $1 AND id = $2 AND lifecycle = 'deleting'",
            lease_params,
        ).await.expect_err("pre-fence finalization must be refused");
        assert_eq!(error.code(), Some(&tokio_postgres::error::SqlState::RESTRICT_VIOLATION));
        legacy_finalization.rollback().await.unwrap();
        for (sql, params) in [
            (
                "INSERT INTO snapshot_cleanup_leases
                    (vol, snapshot_id, owner, lease_expires_at)
                 VALUES ($1, $2, 'legacy', clock_timestamp() + interval '1 hour')
                 ON CONFLICT (vol, snapshot_id) DO UPDATE SET owner = EXCLUDED.owner,
                     lease_expires_at = EXCLUDED.lease_expires_at",
                lease_params,
            ),
            (
                "UPDATE snapshot_cleanup_leases SET lease_expires_at = clock_timestamp() + interval '1 hour'
                 WHERE vol = $1 AND snapshot_id = $2",
                lease_params,
            ),
            (sql::DELETE_EVENT_LOG_PRUNE_BATCH, prune_params),
            (sql::UPDATE_EVENT_LOG_PRUNE_STATE, prune_params),
            ("DELETE FROM serving_checkpoint_encodings WHERE vol = $1", vol_param),
        ] {
            let error = client.query(sql, params).await
                .expect_err("pre-fence maintenance must be refused");
            assert_eq!(error.code(), Some(&tokio_postgres::error::SqlState::RESTRICT_VIOLATION));
        }
        let lease = client.query_one(
            "SELECT owner, lease_expires_at <= clock_timestamp() FROM snapshot_cleanup_leases WHERE vol = $1 AND snapshot_id = $2",
            lease_params,
        ).await.unwrap();
        assert_eq!(lease.get::<_, String>(0), "admitted");
        assert!(lease.get::<_, bool>(1));
        client.execute(
            "DELETE FROM snapshot_cleanup_leases WHERE vol = $1 AND snapshot_id = $2", lease_params,
        ).await.unwrap();
        let error = client.execute(
            "INSERT INTO snapshot_cleanup_leases (vol, snapshot_id, owner, lease_expires_at)
             VALUES ($1, $2, 'legacy', clock_timestamp() + interval '1 hour')",
            lease_params,
        ).await.expect_err("pre-fence worker must not acquire a new lease");
        assert_eq!(error.code(), Some(&tokio_postgres::error::SqlState::RESTRICT_VIOLATION));
        assert_eq!(client.query_one(
            "SELECT count(*) FROM snapshot_cleanup_leases WHERE vol = $1 AND snapshot_id = $2",
            lease_params,
        ).await.unwrap().get::<_, i64>(0), 0);

        let worker = SnapshotWorkerId::new("stale-worker").unwrap();
        let discarded = engine.command_pool_stats().discarded;
        for error in [
            SnapshotCleanupStore::claim_next(engine.as_ref(), &worker, Duration::from_secs(60)).await.unwrap_err(),
            SnapshotCleanupStore::request_delete(engine.as_ref(), &snapshot.snapshot_id).await.unwrap_err(),
        ] {
            assert!(matches!(error, SnapshotPortError::Permanent { code, .. } if code.as_str() == "maintenance_capability_missing"));
        }
        assert_eq!(engine.command_pool_stats().discarded, discarded);
        let worker_engine = engine.clone();
        tokio::task::spawn_blocking(move || {
            assert!(matches!(
                crate::snapshot_ports::UploadedFragmentLedger::claim_uploaded_object_deletion(
                    worker_engine.as_ref(), 100, "stale-worker"
                ),
                Err(MetaError::VolumeProtocolRejected(ProtocolRejection::MaintenanceForbidden { .. }))
            ));
            assert_eq!(worker_engine.command_pool_stats().discarded, discarded);
            assert!(matches!(
                worker_engine.run_event_log_prune_once(),
                Err(MetaError::VolumeProtocolRejected(ProtocolRejection::MaintenanceForbidden { .. }))
            ));
            assert_eq!(worker_engine.command_pool_stats().discarded, discarded);
            assert!(matches!(
                worker_engine.try_acquire_pg_janitor_lock(),
                Err(MetaError::VolumeProtocolRejected(ProtocolRejection::MaintenanceForbidden { .. }))
            ));
        }).await.unwrap();
        let unchanged = client.query_one(
            "SELECT lifecycle, event_log_prune_floor,
                    (SELECT count(*) FROM event_log WHERE vol = $1),
                    (SELECT count(*) FROM snapshot_source_checkpoints WHERE vol = $1 AND snapshot_id = $2),
                    (SELECT count(*) FROM serving_checkpoint_encodings WHERE vol = $1)
             FROM snapshot_catalog JOIN metadata_state USING (vol) WHERE vol = $1 AND id = $2",
            &[&vol, &id],
        ).await.unwrap();
        assert_eq!(unchanged.get::<_, String>(0), "deleting");
        assert_eq!(unchanged.get::<_, i64>(1), 0);
        assert_eq!(unchanged.get::<_, i64>(2), 1);
        assert_eq!(unchanged.get::<_, i64>(3), 1);
        assert_eq!(unchanged.get::<_, i64>(4), 1);

        tokio::task::spawn_blocking(move || {
            let name = b"foreground-file";
            let file = engine.create_file(ROOT_INO, name, 0, 0, 0o644).unwrap();
            assert_eq!(engine.lookup(ROOT_INO, name).unwrap().ino, file.ino);
            assert_eq!(engine.unlink(ROOT_INO, name).unwrap().ino, file.ino);
        }).await.unwrap();
        let successor = client.transaction().await.unwrap();
        let capabilities: Vec<_> = actor.maintain.into_iter().collect();
        successor.query_one(
            "SELECT set_config('studiofs.maintenance_epoch', $1, true),
                    set_config('studiofs.maintenance_capabilities', to_jsonb($2::text[])::text, true)",
            &[&active.epoch.to_string(), &capabilities],
        ).await.unwrap();
        successor.execute(
            "DELETE FROM snapshot_source_checkpoints WHERE vol = $1 AND snapshot_id = $2",
            lease_params,
        ).await.unwrap();
        assert_eq!(successor.execute(
            "UPDATE snapshot_catalog SET lifecycle = 'deleted' WHERE vol = $1 AND id = $2",
            lease_params,
        ).await.unwrap(), 1);
        successor.commit().await.unwrap();
        assert_eq!(client.execute("DELETE FROM volumes WHERE vol = $1", vol_param).await.unwrap(), 1);
        Ok(())
    }).unwrap();
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn snapshot_access_detects_removed_volume_identity() {
    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required");
    let volume = PgTestVolume::new(&dsn, "snapshot-access");
    let info = volume.format_info();
    PgMetaEngine::check_snapshot_access(&info).expect("initial snapshot admission");
    drop(volume); // Remove only this fixture's controller row.
    assert!(matches!(
        PgMetaEngine::check_snapshot_access(&info),
        Err(MetaError::UuidMismatch { local, remote }) if local == info.uuid && remote.is_empty()
    ));
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn missing_snapshot_does_not_discard_healthy_pool_connection() {
    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required");
    let schema = IsolatedPgSchema::new(&dsn);
    let volume = PgTestVolume::new(schema.dsn(), "snapshot-mount-pool");
    let dir = studiofs_test_support::workspace_target_tempdir("snapshot-mount-pool-");
    let db = dir.path().join("meta.redb");
    seed_local(&db, &volume.format_info());
    let engine = PgMetaEngine::open_with_options(
        &db,
        PgOpenOptions {
            background_poll: false,
            fresh_client: false,
            ..Default::default()
        },
    )
    .expect("open PostgreSQL metadata engine");

    let snapshot_id =
        SnapshotId::from_cut(&volume.name, Timestamp::now()).expect("valid snapshot ID");
    let before = engine.command_pool_stats();
    let error = run_async(async {
        Ok::<_, MetaError>(
            engine
                .acquire(
                    &snapshot_id,
                    "mount-owner",
                    &volume.uuid,
                    &SnapshotSha256::from_bytes([0x31; 32]),
                    Duration::from_secs(60),
                )
                .await,
        )
    })
    .expect("run mount lease acquisition")
    .expect_err("missing snapshot must be rejected");

    assert_eq!(
        error,
        SnapshotPortError::permanent("snapshot_not_found", "snapshot does not exist")
    );
    assert_eq!(engine.command_pool_stats().discarded, before.discarded);

    let hint = crate::snapshot::SnapshotVolumeIdentityHint::new(
        volume.volume_id,
        "wrong-volume-name",
        &volume.uuid,
    )
    .expect("valid local volume hint");
    assert!(matches!(
        engine.validate_snapshot_volume_context(&hint),
        Err(MetaError::Storage(message)) if message.contains("does not match PostgreSQL")
    ));
    assert_eq!(engine.command_pool_stats().discarded, before.discarded);

    run_async(async {
        let error = SnapshotCleanupStore::request_delete(engine.as_ref(), &snapshot_id)
            .await
            .expect_err("missing snapshot deletion must be rejected");
        assert!(matches!(error, SnapshotPortError::Permanent { code, .. }
            if code.as_str() == "snapshot_not_found"));
        assert_eq!(engine.command_pool_stats().discarded, before.discarded);
        Ok(())
    })
    .unwrap();
}

#[test]
fn snapshot_schema_v2_replaces_legacy_snapshot_schema() {
    let ddl = crate::pg_engine::schema::studiofs_pg_schema_sql();

    assert!(ddl.contains("CREATE TABLE IF NOT EXISTS snapshot_catalog"));
    assert!(ddl.contains("CREATE TABLE IF NOT EXISTS snapshot_creation_jobs"));
    assert!(ddl.contains("CREATE TABLE IF NOT EXISTS snapshot_cleanup_leases"));
    assert!(ddl.contains("CREATE TABLE IF NOT EXISTS snapshot_mount_leases"));
    assert!(ddl.contains("CREATE TABLE IF NOT EXISTS snapshot_policies"));
    assert!(ddl.contains("CREATE TABLE IF NOT EXISTS snapshot_current_references"));
    assert!(ddl.contains("CREATE TABLE IF NOT EXISTS snapshot_object_reachability"));
    assert!(ddl.contains("CREATE TABLE IF NOT EXISTS snapshot_reachability_batches"));
    assert!(ddl.contains("CREATE TABLE IF NOT EXISTS snapshot_reachability_bootstrap"));
    assert!(ddl.contains("CREATE TABLE IF NOT EXISTS snapshot_payload_upload_objects"));
    assert!(ddl.contains("CREATE TABLE IF NOT EXISTS snapshot_payload_gc_candidates"));
    assert!(ddl.contains("idx_snapshot_payload_gc_candidates_page"));
    assert!(ddl.contains("CREATE TABLE IF NOT EXISTS snapshot_payload_upload_fragments"));
    assert!(ddl.contains("CREATE TABLE IF NOT EXISTS snapshot_payload_reconcile_cursors"));
    assert!(ddl.contains("CREATE TABLE IF NOT EXISTS snapshot_policy_slots"));
    assert!(ddl.contains("CREATE TABLE IF NOT EXISTS snapshot_policy_evaluator_leases"));
    assert!(!ddl.contains("idx_snapshot_policy_slots_due"));
    assert!(ddl.contains("idx_snapshot_policy_slots_snapshot_id"));
    assert!(ddl.contains("byte_offset BIGINT NOT NULL"));
    assert!(!ddl.contains("CREATE TABLE IF NOT EXISTS snapshots"));
    assert!(!ddl.contains("pinned_object_ids"));
    assert!(ddl.contains("snapshot_payload_upload_objects"));
    assert!(ddl.contains("format_info BYTEA"));
    assert!(ddl.contains("checkpoint_version BIGINT NOT NULL"));
    assert!(ddl.contains("event_start_version BIGINT"));
    assert!(ddl.contains("event_end_version BIGINT"));
    assert!(ddl.contains("event_row_count BIGINT"));
    assert!(ddl.contains("snapshot_source_checkpoints_catalog_fk"));
    assert!(ddl.contains("studiofs_snapshot_source_event_prune_guard"));
    assert!(ddl.contains("studiofs_snapshot_source_prune_guard"));
    assert!(ddl.contains("ADD COLUMN IF NOT EXISTS batch_version BIGINT"));
    assert!(ddl.contains("SET batch_version = 0"));
    assert!(ddl.contains("ALTER COLUMN batch_version SET NOT NULL"));
    assert!(ddl.contains("retention_seconds IS NOT NULL"));
    assert!(ddl.contains("retention_seconds BETWEEN 1 AND 4294967295"));
    assert!(ddl.contains("idx_snapshot_creation_jobs_queue"));
    assert!(ddl.contains("idx_snapshot_catalog_expiry_queue"));
}

fn snapshot_request(volume_id: i64, origin: SnapshotOrigin) -> SnapshotCaptureRequest {
    SnapshotCaptureRequest {
        root_request: None,
        volume_id,
        origin,
        retention: match origin {
            SnapshotOrigin::Manual => {
                SnapshotRetention::manual(None).expect("infinite manual retention is valid")
            }
            SnapshotOrigin::Automatic => SnapshotRetention::automatic(Duration::from_secs(3600))
                .expect("finite automatic retention is valid"),
        },
    }
}

fn capture_entry_once(
    dsn: &str,
    request: SnapshotCaptureRequest,
) -> crate::snapshot::SnapshotCatalogEntry {
    run_async(async {
        let (mut client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
            .await
            .expect("connect to test postgres");
        let connection_task = tokio::spawn(connection);
        let tx = client
            .transaction()
            .await
            .expect("start capture transaction");
        let entry = capture_snapshot_in_transaction(&tx, &request)
            .await
            .expect("capture snapshot");
        tx.commit().await.expect("commit capture transaction");
        connection_task.abort();
        Ok(entry)
    })
    .expect("capture snapshot")
}

fn request_delete_once(
    dsn: &str,
    volume_id: i64,
    snapshot_id: SnapshotId,
) -> crate::snapshot::SnapshotCatalogEntry {
    run_async(async move {
        let (mut client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
            .await
            .expect("connect to test postgres");
        let connection_task = tokio::spawn(connection);
        let tx = client
            .transaction()
            .await
            .expect("start deletion transaction");
        let entry = request_snapshot_delete_in_transaction(&tx, volume_id, &snapshot_id)
            .await
            .expect("request snapshot delete");
        tx.commit().await.expect("commit snapshot delete");
        connection_task.abort();
        Ok(entry)
    })
    .expect("request snapshot delete")
}

fn expire_once(
    dsn: &str,
    volume_id: i64,
    snapshot_id: SnapshotId,
) -> Option<crate::snapshot::SnapshotCatalogEntry> {
    run_async(async move {
        let (mut client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
            .await
            .expect("connect to test postgres");
        let connection_task = tokio::spawn(connection);
        let tx = client
            .transaction()
            .await
            .expect("start expiry transaction");
        let entry = expire_snapshot_in_transaction(&tx, volume_id, &snapshot_id)
            .await
            .expect("expire snapshot");
        tx.commit().await.expect("commit snapshot expiry");
        connection_task.abort();
        Ok(entry)
    })
    .expect("expire snapshot")
}

fn set_snapshot_state(
    dsn: &str,
    volume_id: i64,
    snapshot_id: &str,
    lifecycle: &str,
    job_state: &str,
    ready_at: Option<Timestamp>,
    expires_at: Option<Timestamp>,
) {
    run_async(async {
        let (client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
            .await
            .expect("connect to test postgres");
        let connection_task = tokio::spawn(connection);
        client
            .execute(
                "UPDATE snapshot_catalog SET lifecycle = $3, ready_at = $4, expires_at = $5 WHERE vol = $1 AND id = $2",
                &[&volume_id, &snapshot_id, &lifecycle, &ready_at, &expires_at],
            )
            .await
            .expect("set snapshot catalog state");
        client
            .execute(
                "UPDATE snapshot_creation_jobs SET state = $3, next_retry_at = NULL WHERE vol = $1 AND snapshot_id = $2",
                &[&volume_id, &snapshot_id, &job_state],
            )
            .await
            .expect("set snapshot job state");
        connection_task.abort();
        Ok(())
    })
    .expect("set snapshot state");
}

fn set_creation_lease(
    dsn: &str,
    volume_id: i64,
    snapshot_id: &SnapshotId,
    owner: &str,
    expires_at: Timestamp,
    fencing_token: i64,
) {
    run_async(async {
        let (client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
            .await
            .expect("connect to test postgres");
        let connection_task = tokio::spawn(connection);
        client
            .execute(
                "INSERT INTO snapshot_creation_leases (vol, snapshot_id, owner, lease_expires_at, fencing_token) VALUES ($1, $2, $3, $4, $5) ON CONFLICT (vol, snapshot_id) DO UPDATE SET owner = EXCLUDED.owner, lease_expires_at = EXCLUDED.lease_expires_at, fencing_token = EXCLUDED.fencing_token, renewed_at = clock_timestamp()",
                &[&volume_id, &snapshot_id.to_string(), &owner, &expires_at, &fencing_token],
            )
            .await
            .expect("set creation lease");
        connection_task.abort();
        Ok(())
    })
    .expect("set creation lease");
}

fn attempt_ready_publication_after_delete(
    dsn: &str,
    volume_id: i64,
    snapshot_id: &SnapshotId,
    owner: &str,
    fencing_token: i64,
) -> u64 {
    run_async(async {
        let (client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
            .await
            .expect("connect to test postgres");
        let connection_task = tokio::spawn(connection);
        let updated = client
            .execute(
                "WITH now AS (SELECT clock_timestamp() AS ts) UPDATE snapshot_catalog AS c SET lifecycle = 'ready', ready_at = now.ts FROM snapshot_creation_jobs AS j JOIN snapshot_creation_leases AS l ON l.vol = j.vol AND l.snapshot_id = j.snapshot_id CROSS JOIN now WHERE c.vol = $1 AND c.id = $2 AND c.lifecycle = 'creating' AND j.state = 'running' AND l.owner = $3 AND l.fencing_token = $4 AND l.lease_expires_at > now.ts",
                &[&volume_id, &snapshot_id.to_string(), &owner, &fencing_token],
            )
            .await
            .expect("attempt ready publication");
        connection_task.abort();
        Ok(updated)
    })
    .expect("attempt ready publication")
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn delete_cas_and_ready_relative_expiry_are_idempotent() {
    let Some(dsn) = pg_dsn() else {
        return;
    };
    let volume = PgTestVolume::new(&dsn, "snapshot-control-delete");

    let creating = capture_entry_once(
        &dsn,
        snapshot_request(volume.volume_id, SnapshotOrigin::Manual),
    );
    set_snapshot_state(
        &dsn,
        volume.volume_id,
        creating.snapshot_id.as_str(),
        "creating",
        "running",
        None,
        None,
    );
    set_creation_lease(
        &dsn,
        volume.volume_id,
        &creating.snapshot_id,
        "active-worker",
        Timestamp::now() + jiff::SignedDuration::from_mins(5),
        7,
    );
    let deleting = request_delete_once(&dsn, volume.volume_id, creating.snapshot_id.clone());
    assert_eq!(deleting.lifecycle, SnapshotLifecycle::Deleting);
    assert_eq!(deleting.creation_state, SnapshotCreationState::Failed);
    let lease_state = run_async(async {
        let (client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
            .await
            .expect("connect to test postgres");
        let connection_task = tokio::spawn(connection);
        let row = client
            .query_one(
                "SELECT owner, fencing_token, lease_expires_at > clock_timestamp() FROM snapshot_creation_leases WHERE vol = $1 AND snapshot_id = $2",
                &[&volume.volume_id, &creating.snapshot_id.to_string()],
            )
            .await
            .expect("read fenced creation lease");
        let state = (row.get::<_, String>(0), row.get::<_, i64>(1), row.get::<_, bool>(2));
        connection_task.abort();
        Ok(state)
    })
    .expect("read fenced creation lease");
    assert_eq!(lease_state.0, "active-worker");
    assert_eq!(lease_state.1, 8);
    assert!(
        lease_state.2,
        "an active creation lease must remain visible until its original expiry"
    );
    assert_eq!(
        attempt_ready_publication_after_delete(
            &dsn,
            volume.volume_id,
            &creating.snapshot_id,
            "active-worker",
            7,
        ),
        0,
        "publication CAS must lose after deletion fences the creation claim"
    );
    assert_eq!(
        request_delete_once(&dsn, volume.volume_id, creating.snapshot_id.clone()).lifecycle,
        SnapshotLifecycle::Deleting
    );

    let ready = capture_entry_once(
        &dsn,
        snapshot_request(volume.volume_id, SnapshotOrigin::Manual),
    );
    set_snapshot_state(
        &dsn,
        volume.volume_id,
        ready.snapshot_id.as_str(),
        "ready",
        "completed",
        Some(Timestamp::now()),
        None,
    );
    assert_eq!(
        request_delete_once(&dsn, volume.volume_id, ready.snapshot_id).lifecycle,
        SnapshotLifecycle::Deleting
    );

    let failed = capture_entry_once(
        &dsn,
        snapshot_request(volume.volume_id, SnapshotOrigin::Manual),
    );
    set_snapshot_state(
        &dsn,
        volume.volume_id,
        failed.snapshot_id.as_str(),
        "failed",
        "failed",
        None,
        None,
    );
    assert_eq!(
        request_delete_once(&dsn, volume.volume_id, failed.snapshot_id).lifecycle,
        SnapshotLifecycle::Deleting
    );

    let expiring = capture_entry_once(
        &dsn,
        snapshot_request(volume.volume_id, SnapshotOrigin::Automatic),
    );
    let ready_at = Timestamp::now() - jiff::SignedDuration::from_hours(2);
    let expires_at = Timestamp::now() - jiff::SignedDuration::from_secs(1);
    set_snapshot_state(
        &dsn,
        volume.volume_id,
        expiring.snapshot_id.as_str(),
        "ready",
        "completed",
        Some(ready_at),
        Some(expires_at),
    );
    let expired = expire_once(&dsn, volume.volume_id, expiring.snapshot_id.clone())
        .expect("expired Ready row must enter Deleting");
    assert_eq!(expired.lifecycle, SnapshotLifecycle::Deleting);
    assert!(
        expire_once(&dsn, volume.volume_id, expiring.snapshot_id).is_none(),
        "expiry CAS must not repeat after Deleting"
    );

    let deleted = capture_entry_once(
        &dsn,
        snapshot_request(volume.volume_id, SnapshotOrigin::Manual),
    );
    set_snapshot_state(
        &dsn,
        volume.volume_id,
        deleted.snapshot_id.as_str(),
        "deleted",
        "failed",
        None,
        None,
    );
    assert_eq!(
        request_delete_once(&dsn, volume.volume_id, deleted.snapshot_id).lifecycle,
        SnapshotLifecycle::Deleted,
        "repeated delete after tombstoning must remain idempotent"
    );
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn mount_renewal_is_fenced_by_active_cleanup_claim() {
    let Some(dsn) = pg_dsn() else {
        return;
    };
    let schema = IsolatedPgSchema::new(&dsn);
    let dsn = schema.dsn().to_owned();
    let volume = PgTestVolume::new(&dsn, "snapshot-control-mount-renewal");
    let snapshot = capture_entry_once(
        &dsn,
        snapshot_request(volume.volume_id, SnapshotOrigin::Manual),
    );
    set_snapshot_state(
        &dsn,
        volume.volume_id,
        snapshot.snapshot_id.as_str(),
        "ready",
        "completed",
        Some(Timestamp::now()),
        None,
    );

    let local_dir = studiofs_test_support::workspace_target_tempdir("test-");
    let db_path = local_dir.path().join("meta.redb");
    seed_local(&db_path, &volume.format_info());
    let engine = PgMetaEngine::open_with_options(
        &db_path,
        PgOpenOptions {
            background_poll: false,
            ..Default::default()
        },
    )
    .expect("open PostgreSQL metadata engine");
    let checksum = SnapshotSha256::from_bytes([0x31; 32]);
    let mount_lease = run_async(async {
        Ok::<_, MetaError>(
            engine
                .acquire(
                    &snapshot.snapshot_id,
                    "mount-owner",
                    &volume.uuid,
                    &checksum,
                    Duration::from_secs(60),
                )
                .await,
        )
    })
    .expect("acquire snapshot mount lease")
    .expect("mount lease acquisition");

    assert_eq!(
        request_delete_once(&dsn, volume.volume_id, snapshot.snapshot_id.clone()).lifecycle,
        SnapshotLifecycle::Deleting
    );
    run_async(async {
        let (client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
            .await
            .expect("connect to test postgres");
        let connection_task = tokio::spawn(connection);
        client
            .execute(
                "INSERT INTO snapshot_cleanup_leases (vol, snapshot_id, owner, lease_expires_at, fencing_token) VALUES ($1, $2, 'cleanup-owner', clock_timestamp() + interval '60 seconds', 1)",
                &[&volume.volume_id, &snapshot.snapshot_id.to_string()],
            )
            .await
            .expect("insert active cleanup claim");
        connection_task.abort();
        Ok(())
    })
    .expect("insert active cleanup claim");

    let before = engine.command_pool_stats();
    let renewal = run_async(async {
        Ok::<_, MetaError>(engine.renew(&mount_lease, Duration::from_secs(60)).await)
    })
    .expect("run mount lease renewal")
    .expect_err("cleanup claim must fence mount renewal");
    assert!(matches!(
        renewal,
        SnapshotPortError::Permanent { code, .. } if code.as_str() == "stale_lease"
    ));
    assert_eq!(engine.command_pool_stats().discarded, before.discarded);

    run_async(async {
        let mut claim = crate::snapshot::SnapshotCleanupClaim {
            catalog: snapshot,
            lease: crate::snapshot::SnapshotCleanupLease {
                owner: "cleanup-owner".to_owned(),
                expires_at: Timestamp::now(),
                fencing_token: 1,
            },
        };
        let error = SnapshotCleanupStore::finalize_deleted(engine.as_ref(), &claim)
            .await
            .expect_err("active mount must prevent finalization");
        assert!(
            error.to_string().contains("waiting for an active lease"),
            "{error}"
        );
        assert_eq!(engine.command_pool_stats().discarded, before.discarded);

        claim.lease.fencing_token = -1;
        let renewal =
            SnapshotCleanupStore::renew_lease(engine.as_ref(), &claim, Duration::from_secs(60))
                .await
                .expect_err("stale cleanup fence must reject renewal");
        let release = SnapshotCleanupStore::release_lease(engine.as_ref(), &claim)
            .await
            .expect_err("stale cleanup fence must reject release");
        for error in [renewal, release] {
            assert!(matches!(error, SnapshotPortError::Permanent { code, .. }
                if code.as_str() == "stale_lease"));
        }
        assert_eq!(engine.command_pool_stats().discarded, before.discarded);
        Ok(())
    })
    .unwrap();

    let fenced_lease = crate::snapshot::SnapshotMountLease {
        fencing_token: -1,
        ..mount_lease
    };
    let release = run_async(async { Ok::<_, MetaError>(engine.release(&fenced_lease).await) })
        .expect("run mount lease release")
        .expect_err("mismatched fencing token must reject mount release");
    assert!(matches!(
        release,
        SnapshotPortError::Permanent { code, .. } if code.as_str() == "stale_lease"
    ));
    assert_eq!(engine.command_pool_stats().discarded, before.discarded);
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn capture_is_one_transaction_and_one_durable_job() {
    let Some(dsn) = pg_dsn() else {
        return;
    };
    let volume = PgTestVolume::new(&dsn, "snapshot-control-capture");

    run_async(async {
        let (mut client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
            .await
            .expect("connect to test postgres");
        let connection_task = tokio::spawn(connection);
        let seed_tx = client.transaction().await.unwrap();
        let session = crate::pg_engine::PublicationSession::begin(&seed_tx, volume.volume_id).await?;
        seed_tx
            .execute(
                "INSERT INTO event_log (vol, batch_version, event_type, event_payload, client_id) VALUES ($1, 1, 'test', decode('', 'hex'), 'snapshot-test')",
                &[&volume.volume_id],
            )
            .await
            .expect("insert retained event row");
        seed_tx
            .execute(
                "UPDATE metadata_state SET version = 1 WHERE vol = $1",
                &[&volume.volume_id],
            )
            .await
            .expect("advance test metadata version");
        session.finish(&seed_tx, volume.volume_id).await?;
        seed_tx.commit().await.unwrap();
        let tx = client
            .transaction()
            .await
            .expect("start capture transaction");
        let entry = capture_snapshot_in_transaction(
            &tx,
            &snapshot_request(volume.volume_id, SnapshotOrigin::Manual),
        )
        .await
        .expect("capture snapshot");

        assert_eq!(entry.origin, SnapshotOrigin::Manual);
        assert_eq!(entry.lifecycle, SnapshotLifecycle::Creating);
        assert_eq!(entry.creation_state, SnapshotCreationState::Queued);
        assert_eq!(
            entry.snapshot_id.as_str(),
            format!(
                "{}.{}",
                volume.name,
                entry.cut.captured_at().strftime("%Y-%m-%dT%H-%M-%S%.3fZ")
            )
        );

        let job_count: i64 = tx
            .query_one(
                "SELECT count(*) FROM snapshot_creation_jobs WHERE vol = $1",
                &[&volume.volume_id],
            )
            .await
            .expect("query durable job")
            .get(0);
        assert_eq!(job_count, 1);
        tx.commit().await.expect("commit capture transaction");

        let source_prune_error = client
            .execute(
                "DELETE FROM snapshot_source_checkpoints WHERE vol = $1 AND snapshot_id = $2",
                &[&volume.volume_id, &entry.snapshot_id.to_string()],
            )
            .await
            .expect_err("creating snapshot source must not be prunable");
        assert_eq!(
            source_prune_error.code(),
            Some(&tokio_postgres::error::SqlState::RESTRICT_VIOLATION)
        );

        let event_prune_error = client
            .execute(
                "DELETE FROM event_log WHERE vol = $1 AND batch_version = 1",
                &[&volume.volume_id],
            )
            .await
            .expect_err("creating snapshot event range must not be prunable");
        assert_eq!(
            event_prune_error.code(),
            Some(&tokio_postgres::error::SqlState::RESTRICT_VIOLATION)
        );

        client
            .execute(
                "UPDATE snapshot_catalog SET lifecycle = 'ready', ready_at = clock_timestamp() WHERE vol = $1 AND id = $2",
                &[&volume.volume_id, &entry.snapshot_id.to_string()],
            )
            .await
            .expect("mark captured snapshot ready");
        let ready_event_prune_error = client
            .execute(
                "DELETE FROM event_log WHERE vol = $1 AND batch_version = 1",
                &[&volume.volume_id],
            )
            .await
            .expect_err("ready snapshot event range must not be prunable");
        assert_eq!(
            ready_event_prune_error.code(),
            Some(&tokio_postgres::error::SqlState::RESTRICT_VIOLATION)
        );

        let error = client
            .execute(
                "DELETE FROM snapshot_catalog WHERE vol = $1 AND id = $2",
                &[&volume.volume_id, &entry.snapshot_id.to_string()],
            )
            .await
            .expect_err("creating snapshot source must not be prunable");
        assert_eq!(
            error.code(),
            Some(&tokio_postgres::error::SqlState::FOREIGN_KEY_VIOLATION)
        );
        connection_task.abort();
        Ok(())
    })
    .expect("capture snapshot");
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn snapshot_catalog_rejects_retention_above_domain_limit() {
    let Some(dsn) = pg_dsn() else {
        return;
    };
    let volume = PgTestVolume::new(&dsn, "snapshot-retention-bound");

    run_async(async {
        let (client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
            .await
            .expect("connect to test postgres");
        let connection_task = tokio::spawn(connection);
        let captured_at = "2026-08-12T14:07:09Z".parse::<Timestamp>().unwrap();
        let error = client
            .execute(
                "INSERT INTO snapshot_catalog (vol, id, origin, cut_version, captured_at, lifecycle, retention_seconds) VALUES ($1, 'retention-bound', 'automatic', 0, $2, 'creating', $3)",
                &[
                    &volume.volume_id,
                    &captured_at,
                    &(MAX_RETENTION_SECS as i64 + 1),
                ],
            )
            .await
            .expect_err("PostgreSQL must reject oversized retention");
        connection_task.abort();
        let db_error = error
            .as_db_error()
            .expect("retention violation must be a PostgreSQL database error");
        assert_eq!(
            db_error.constraint(),
            Some("snapshot_catalog_retention_bounds_check")
        );
        Ok(())
    })
    .expect("retention bound test");
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn snapshot_id_collision_suffixes_are_deterministic() {
    let Some(dsn) = pg_dsn() else {
        return;
    };
    let volume = PgTestVolume::new(&dsn, "snapshot-control-collision");

    run_async(async {
        let (mut client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
            .await
            .expect("connect to test postgres");
        let connection_task = tokio::spawn(connection);
        let captured_at = "2026-08-12T14:07:09Z".parse::<Timestamp>().unwrap();
        let base = SnapshotId::from_cut(&volume.name, captured_at).expect("base snapshot ID");
        let second = SnapshotId::with_collision_suffix(&volume.name, captured_at, 2)
            .expect("second snapshot ID");
        let tx = client
            .transaction()
            .await
            .expect("start allocator transaction");
        for snapshot_id in [base.to_string(), second.to_string()] {
            tx.execute(
                "INSERT INTO snapshot_catalog (vol, id, origin, cut_version, captured_at, lifecycle, retention_seconds) VALUES ($1, $2, 'manual', 0, $3, 'creating', NULL)",
                &[&volume.volume_id, &snapshot_id, &captured_at],
            )
            .await
            .expect("seed collision catalog row");
        }
        let third = allocate_snapshot_id(
            &tx,
            volume.volume_id,
            &volume.name,
            captured_at,
            &base,
        )
        .await
        .expect("allocate third snapshot ID");
        assert_eq!(third.as_str(), format!("{base}-3"));
        tx.commit().await.expect("commit allocator transaction");
        connection_task.abort();
        Ok(())
    })
    .expect("capture collision sequence");
}

async fn capture_once(dsn: &str, request: SnapshotCaptureRequest) -> String {
    let (mut client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
        .await
        .expect("connect to test postgres");
    let connection_task = tokio::spawn(connection);
    let tx = client
        .transaction()
        .await
        .expect("start capture transaction");
    let entry = capture_snapshot_in_transaction(&tx, &request)
        .await
        .expect("capture snapshot");
    tx.commit().await.expect("commit capture transaction");
    connection_task.abort();
    entry.snapshot_id.to_string()
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn concurrent_create_is_idempotent_and_redacted() {
    let Some(dsn) = pg_dsn() else {
        return;
    };
    let volume = PgTestVolume::new(&dsn, "snapshot-control-concurrent");
    let request = snapshot_request(volume.volume_id, SnapshotOrigin::Manual);

    let ids = run_async(async {
        let ids = tokio::join!(
            capture_once(&dsn, request.clone()),
            capture_once(&dsn, request),
        );
        Ok(ids)
    })
    .expect("concurrent capture");

    let (first, second) = ids;
    let mut ids = [first, second];
    ids.sort();
    assert_eq!(ids.len(), 2);
    assert!(
        ids.iter()
            .all(|id| id.starts_with(&format!("{}.", volume.name)))
    );

    let error = SnapshotPortError::from_backend(
        "snapshot capture",
        "postgres://snapshot-user:snapshot-password@127.0.0.1:5432/sentinel",
    );
    let rendered = format!("{error:?} {error}");
    assert!(!rendered.contains("snapshot-user"));
    assert!(!rendered.contains("snapshot-password"));
    assert!(!rendered.contains("postgres://"));
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn query_helpers_accept_client_and_transaction() {
    let Some(dsn) = pg_dsn() else {
        return;
    };
    let volume = PgTestVolume::new(&dsn, "snapshot-control-generic-client");

    run_async(async {
        let (mut client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
            .await
            .expect("connect to test postgres");
        let connection_task = tokio::spawn(connection);
        let _ = capture_snapshot_cut(&client, volume.volume_id)
            .await
            .expect("capture cut through client");
        let tx = client.transaction().await.expect("start transaction");
        let _ = capture_snapshot_cut(&tx, volume.volume_id)
            .await
            .expect("capture cut through transaction");
        tx.rollback().await.expect("rollback transaction");
        connection_task.abort();
        Ok(())
    })
    .expect("query snapshot cut");
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn error_and_report_redact_sentinel_values() {
    let error = SnapshotPortError::from_backend(
        "snapshot capture",
        "postgres://snapshot-user:snapshot-password@127.0.0.1:5432/sentinel",
    );
    let rendered = format!("{error:?} {error}");
    assert!(!rendered.contains("snapshot-user"));
    assert!(!rendered.contains("snapshot-password"));
    assert!(!rendered.contains("postgres://"));
}

fn snapshot_root_fixture_allowed(
    base: &tokio_postgres::Config,
    context: [Option<&str>; 4],
) -> bool {
    let [tokio_postgres::config::Host::Tcp(host)] = base.get_hosts() else {
        return false;
    };
    if !base.get_hostaddrs().is_empty()
        || !matches!(host.as_str(), "127.0.0.1" | "::1" | "localhost")
    {
        return false;
    }
    if let Some(password) = base.get_password() {
        return !password.is_empty();
    }
    // linux.yml publishes its disposable postgres container on a dynamic loopback port.
    context == HOSTED_FIXTURE
        && host == "127.0.0.1"
        && matches!(base.get_ports(), [1..=u16::MAX])
        && base.get_user() == Some("postgres")
        && base.get_dbname() == Some("postgres")
        && base.get_ssl_mode() == tokio_postgres::config::SslMode::Disable
}

const HOSTED_FIXTURE: [Option<&str>; 4] = [
    Some("true"),
    Some("github-hosted"),
    Some("Linux CI"),
    Some("s3-and-postgresql"),
];

fn hosted_fixture_config() -> tokio_postgres::Config {
    let mut config = tokio_postgres::Config::new();
    config
        .host("127.0.0.1")
        .port(49152)
        .user("postgres")
        .dbname("postgres")
        .ssl_mode(tokio_postgres::config::SslMode::Disable);
    config
}

#[test]
fn snapshot_root_fixture_accepts_hosted_job() {
    assert!(snapshot_root_fixture_allowed(
        &hosted_fixture_config(),
        HOSTED_FIXTURE
    ));
}

#[test]
fn snapshot_root_fixture_requires_known_context_without_password() {
    let mut config = hosted_fixture_config();
    for index in 0..HOSTED_FIXTURE.len() {
        let mut context = HOSTED_FIXTURE;
        context[index] = Some("unknown");
        assert!(!snapshot_root_fixture_allowed(&config, context));
        context[index] = None;
        assert!(!snapshot_root_fixture_allowed(&config, context));
    }
    config.password(uuid::Uuid::new_v4().as_bytes());
    assert!(snapshot_root_fixture_allowed(&config, [None; 4]));
}

#[test]
fn snapshot_root_fixture_rejects_other_targets() {
    let mut remote = tokio_postgres::Config::new();
    remote
        .host("192.0.2.1")
        .password(uuid::Uuid::new_v4().as_bytes());
    assert!(!snapshot_root_fixture_allowed(&remote, HOSTED_FIXTURE));
    assert!(!snapshot_root_fixture_allowed(
        hosted_fixture_config().host("localhost"),
        HOSTED_FIXTURE
    ));
    assert!(!snapshot_root_fixture_allowed(
        hosted_fixture_config().hostaddr([127, 0, 0, 1].into()),
        HOSTED_FIXTURE
    ));
    assert!(!snapshot_root_fixture_allowed(
        hosted_fixture_config().dbname("other"),
        HOSTED_FIXTURE
    ));
}

#[tokio::test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
async fn pg_snapshot_roots_atomic_capture() {
    use crate::pg_engine::snapshot_control::roots::{catalog, read};
    use crate::shared_metadata::byos::{Image, tests};
    use crate::snapshot::ServingCheckpoint;
    use crate::snapshot::root_manifest::Manifest;
    use crate::snapshot_ports::SnapshotCatalogRoots;
    use crate::snapshot_ports::SnapshotRootSource;
    let dsn = pg_test_dsn_input().expect("disposable PostgreSQL required");
    let base = dsn
        .parse::<tokio_postgres::Config>()
        .expect("invalid test DSN");
    let context = [
        "GITHUB_ACTIONS",
        "RUNNER_ENVIRONMENT",
        "GITHUB_WORKFLOW",
        "GITHUB_JOB",
    ]
    .map(|name| std::env::var(name).ok());
    assert!(
        snapshot_root_fixture_allowed(&base, context.each_ref().map(Option::as_deref)),
        "expected disposable loopback PostgreSQL"
    );
    let schema = provision_pg_test_dsn(&dsn)
        .await
        .unwrap_or_else(|_| panic!("failed to provision disposable PostgreSQL"));
    let config = schema
        .as_str()
        .parse::<tokio_postgres::Config>()
        .expect("invalid isolated test DSN");
    let (mut client, connection) = config.connect(tokio_postgres::NoTls).await.unwrap();
    let task = tokio::spawn(connection);
    client
        .batch_execute(crate::pg_engine::schema::studiofs_pg_schema_sql())
        .await
        .unwrap();
    let cut = tests::start();
    let checkpoint = ServingCheckpoint {
        inodes: vec![(
            2,
            postcard::to_allocvec(&crate::schema::InodeAttr::new_dir(2, 1, 0, 0, 0o755)).unwrap(),
        )],
        ..Default::default()
    };
    let bytes = postcard::to_allocvec(&checkpoint).unwrap();
    client
        .execute(
            "INSERT INTO volumes(vol,name,uuid,block_size) VALUES (1,'roots',$1,4096)",
            &[&Uuid::from_bytes(cut.volume).to_string()],
        )
        .await
        .unwrap();
    client.execute("INSERT INTO metadata_state(vol,metadata_format_version,version,checkpoint_version,snapshot,checkpoint_sha256,checkpoint_publication_state,checkpoint_generation) VALUES(1,7,4,4,$1,$2,'published',1)", &[&bytes,&Sha256::digest(&bytes).to_vec()]).await.unwrap();
    let mut request = snapshot_request(1, SnapshotOrigin::Manual);
    let tx = client.transaction().await.unwrap();
    let legacy = capture_snapshot_in_transaction(&tx, &request)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert!(matches!(
        read(&client, 1, legacy.snapshot_id.as_str()).await.unwrap(),
        SnapshotRootSource::Legacy
    ));
    assert!(matches!(
        catalog(&client, 1, &legacy.snapshot_id).await.unwrap(),
        SnapshotCatalogRoots::Legacy
    ));
    crate::pg_engine::byos::expand(&mut client).await.unwrap();
    // Live initialization must install both halves under the schema lock
    // and tolerate the next activated mount in this database.
    crate::pg_engine::byos::expand(&mut client).await.unwrap();
    request.root_request = Some([8; 16]);
    let mut image = Image::empty(cut);
    client
        .execute(
            "INSERT INTO byos_v1_state VALUES(1,1,0,0,4,$1)",
            &[&image.export().unwrap()],
        )
        .await
        .unwrap();
    let tx = client.transaction().await.unwrap();
    let empty = capture_snapshot_in_transaction(&tx, &request)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let record = image.prepare(&tests::attach()).unwrap();
    image.advance(&record).unwrap();
    client
        .execute(
            "INSERT INTO byos_v1_stream VALUES(1,1,$1)",
            &[&record.wire().unwrap()],
        )
        .await
        .unwrap();
    client
        .execute("UPDATE byos_v1_state SET revision=1", &[])
        .await
        .unwrap();
    let automatic = snapshot_request(1, SnapshotOrigin::Automatic);
    let tx = client.transaction().await.unwrap();
    let active = capture_snapshot_in_transaction(&tx, &automatic)
        .await
        .unwrap();
    assert_eq!(active.cut.cut_version(), empty.cut.cut_version());
    assert_ne!(active.snapshot_id, empty.snapshot_id);
    // A peer cannot advance either component of the cut until commit.
    let (peer, connection) = config.connect(tokio_postgres::NoTls).await.unwrap();
    let peer_task = tokio::spawn(connection);
    for table in ["metadata_state", "byos_v1_state"] {
        let error = peer
            .query_one(
                &format!("SELECT vol FROM {table} WHERE vol=1 FOR UPDATE NOWAIT"),
                &[],
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.code(),
            Some(&tokio_postgres::error::SqlState::LOCK_NOT_AVAILABLE)
        );
    }
    drop(peer);
    peer_task.await.unwrap().unwrap();
    tx.commit().await.unwrap();
    drop(client);
    task.await.unwrap().unwrap();

    let (mut client, connection) = config.connect(tokio_postgres::NoTls).await.unwrap();
    let task = tokio::spawn(connection);
    let tx = client.transaction().await.unwrap();
    let retry = capture_snapshot_in_transaction(&tx, &request)
        .await
        .unwrap();
    assert_eq!(retry.snapshot_id, empty.snapshot_id);
    tx.commit().await.unwrap();
    assert!(matches!(
        read(&client, 1, legacy.snapshot_id.as_str()).await.unwrap(),
        SnapshotRootSource::Legacy
    ));
    assert!(matches!(
        catalog(&client, 1, &legacy.snapshot_id).await.unwrap(),
        SnapshotCatalogRoots::Legacy
    ));
    for (entry, revision) in [(&empty, 0), (&active, 1)] {
        let SnapshotRootSource::Required { cut, proof, bytes } =
            read(&client, 1, entry.snapshot_id.as_str()).await.unwrap()
        else {
            panic!("missing root pin")
        };
        assert!(
            catalog(&client, 1, &entry.snapshot_id).await.unwrap()
                == SnapshotCatalogRoots::Required {
                    cut: cut.clone(),
                    proof
                }
        );
        assert_eq!(cut.revision, revision);
        assert_eq!(cut.head, 4);
        assert_eq!(cut.volume, tests::start().volume);
        let decoded = Manifest::decode(&bytes, &cut, proof).unwrap();
        if revision == 0 {
            assert!(decoded.roots().is_empty());
        } else {
            assert_eq!(decoded.roots().len(), 1);
            assert_eq!(decoded.roots()[0].name, b"media");
            assert_eq!(decoded.roots()[0].attachment, record.identity.attachment);
        }
    }
    assert!(
        client
            .execute(
                "UPDATE snapshot_catalog SET root_proof=NULL WHERE id=$1",
                &[&active.snapshot_id.as_str()]
            )
            .await
            .is_err()
    );
    assert!(
        client
            .execute(
                "UPDATE snapshot_source_checkpoints SET root_manifest=NULL WHERE snapshot_id=$1",
                &[&active.snapshot_id.as_str()]
            )
            .await
            .is_err()
    );
    let tx = client.transaction().await.unwrap();
    tx.batch_execute("ALTER TABLE snapshot_catalog RENAME COLUMN root_revision TO lost_revision")
        .await
        .unwrap();
    assert!(catalog(&tx, 1, &active.snapshot_id).await.is_err());
    assert!(
        read(&tx, 1, active.snapshot_id.as_str()).await.is_err(),
        "partial schema must not downgrade a pinned snapshot"
    );
    tx.rollback().await.unwrap();
    let tx = client.transaction().await.unwrap();
    tx.batch_execute(
        "ALTER TABLE snapshot_source_checkpoints DISABLE TRIGGER snapshot_root_manifest_immutable",
    )
    .await
    .unwrap();
    tx.execute("UPDATE snapshot_source_checkpoints SET root_manifest=(SELECT root_manifest FROM snapshot_source_checkpoints WHERE snapshot_id=$1) WHERE snapshot_id=$2", &[&empty.snapshot_id.as_str(),&active.snapshot_id.as_str()]).await.unwrap();
    assert!(read(&tx, 1, active.snapshot_id.as_str()).await.is_err());
    tx.rollback().await.unwrap();
    let tx = client.transaction().await.unwrap();
    tx.execute(
        "UPDATE metadata_state SET snapshot=$1",
        &[&postcard::to_allocvec(&ServingCheckpoint::default()).unwrap()],
    )
    .await
    .unwrap();
    assert!(
        capture_snapshot_in_transaction(&tx, &automatic)
            .await
            .is_err(),
        "missing root parent must reject capture"
    );
    tx.rollback().await.unwrap();
    // An ordinary event after the checkpoint can invalidate a slot at H.
    let tx = client.transaction().await.unwrap();
    tx.execute("UPDATE metadata_state SET checkpoint_version=3", &[])
        .await
        .unwrap();
    let child = crate::events::MetaEvent::SetAttr {
        attr: crate::schema::InodeAttr::new_dir(3, 2, 0, 0, 0o755),
    };
    tx.execute(
        "INSERT INTO event_log (vol,batch_version,event_type,event_payload,client_id)
                VALUES (1,4,'set_attr',$1,'synthetic')",
        &[&encode_event(&child).unwrap()],
    )
    .await
    .unwrap();
    capture_snapshot_in_transaction(&tx, &automatic)
        .await
        .expect("nonconflicting tail is replayable");
    let event = crate::events::MetaEvent::AddEntry {
        parent: 2,
        name: b"MEDIA".to_vec(),
        entry: crate::schema::DirEntryValue {
            ino: 3,
            kind: crate::schema::FileType::Directory,
        },
    };
    tx.execute(
        "INSERT INTO event_log (vol,batch_version,event_type,event_payload,client_id)
                VALUES (1,4,'add_entry',$1,'synthetic')",
        &[&encode_event(&event).unwrap()],
    )
    .await
    .unwrap();
    assert!(
        capture_snapshot_in_transaction(&tx, &automatic)
            .await
            .is_err()
    );
    tx.rollback().await.unwrap();
    let tx = client.transaction().await.unwrap();
    let rolled_back = capture_snapshot_in_transaction(&tx, &automatic)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    assert!(
        read(&client, 1, rolled_back.snapshot_id.as_str())
            .await
            .is_err()
    );
    let count: i64 = client
        .query_one("SELECT count(*) FROM snapshot_creation_jobs", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(count, 3);
    client
        .execute(
            "UPDATE snapshot_catalog SET lifecycle='deleting' WHERE id=$1",
            &[&active.snapshot_id.as_str()],
        )
        .await
        .unwrap();
    client
        .execute(
            "DELETE FROM snapshot_source_checkpoints WHERE snapshot_id=$1",
            &[&active.snapshot_id.as_str()],
        )
        .await
        .unwrap();
    assert!(read(&client, 1, active.snapshot_id.as_str()).await.is_err());
    let retained: Vec<u8> = client
        .query_one(
            "SELECT root_proof FROM snapshot_catalog WHERE id=$1",
            &[&active.snapshot_id.as_str()],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(retained.len(), 32);
    let SnapshotCatalogRoots::Required { cut, proof } =
        catalog(&client, 1, &active.snapshot_id).await.unwrap()
    else {
        panic!("lost catalog pin")
    };
    assert!(cut.snapshot == active.snapshot_id && cut.head == 4 && cut.revision == 1);
    assert_eq!(proof.as_bytes().as_slice(), retained);
    for value in [
        "root_volume=decode(repeat('02',16),'hex')",
        "root_proof=NULL",
        "root_revision=NULL",
        "root_volume=NULL",
    ] {
        let tx = client.transaction().await.unwrap();
        tx.batch_execute(
            "ALTER TABLE snapshot_catalog DISABLE TRIGGER snapshot_root_pin_immutable;
             ALTER TABLE snapshot_catalog DROP CONSTRAINT snapshot_root_pin",
        )
        .await
        .unwrap();
        tx.execute(
            &format!("UPDATE snapshot_catalog SET {value} WHERE id=$1"),
            &[&active.snapshot_id.as_str()],
        )
        .await
        .unwrap();
        assert!(catalog(&tx, 1, &active.snapshot_id).await.is_err());
        tx.rollback().await.unwrap();
    }
    drop(client);
    task.await.unwrap().unwrap();
}
