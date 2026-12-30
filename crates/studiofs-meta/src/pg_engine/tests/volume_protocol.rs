//! per-volume protocol policy and write requirement on a live database.

use super::*;
use crate::compat::ClientCapabilities;
use crate::engine::UpgradeRequiredReason;
use crate::pg_engine::migrations::migrate_registered_schema;
use crate::pg_engine::{
    insert_initial_volume_protocol, read_volume_protocol, set_shared_trash_days,
    update_volume_protocol,
};
use crate::volume_protocol::{FeatureState, ProtocolRejection, VolumeProtocol};

async fn scalar(client: &tokio_postgres::Client, sql: &str, volume: i64) -> i64 {
    client
        .query_one(sql, &[&volume])
        .await
        .map_err(pg_err)
        .expect(sql)
        .get(0)
}

pub(super) async fn update(
    client: &mut tokio_postgres::Client,
    volume: i64,
    expected: u64,
    proposed: &VolumeProtocol,
) -> MetaResult<VolumeProtocol> {
    let tx = client
        .build_transaction()
        .isolation_level(tokio_postgres::IsolationLevel::ReadCommitted)
        .start()
        .await
        .map_err(|e| MetaError::Storage(pg_err(e)))?;
    let result = update_volume_protocol(
        &tx,
        volume,
        expected,
        proposed,
        &ClientCapabilities::current(),
        "protocol-test",
    )
    .await?;
    tx.commit()
        .await
        .map_err(|e| MetaError::Storage(pg_err(e)))?;
    Ok(result)
}

const HISTORY: &str = "SELECT count(*) FROM volume_protocol_history WHERE vol = $1";

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn pg_maintenance_stale_claim_is_rejected() {
    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required");
    let schema = IsolatedPgSchema::new(&dsn);
    let volume = PgTestVolume::new(schema.dsn(), "maintenance-stale");
    run_async(async {
        let (mut client, connection) =
            tokio_postgres::connect(schema.dsn(), tokio_postgres::NoTls)
                .await
                .map_err(|error| MetaError::Storage(pg_err(error)))?;
        let _connection = tokio::spawn(connection);
        let vol = volume.volume_id;
        let capability = "maintenance.payload_gc.v3";
        let baseline = read_volume_protocol(&client, vol).await?;
        let mut available = baseline.clone();
        available.requirements.features.insert(capability.to_owned(), FeatureState::Available);
        let available = update(&mut client, vol, baseline.epoch, &available).await?;
        let mut successor = ClientCapabilities::current();
        successor.maintain.insert(capability);
        let mut compatible = available.clone();
        compatible.requirements.features.insert(capability.to_owned(), FeatureState::Compatible);
        let prepare = client.transaction().await.unwrap();
        let compatible = update_volume_protocol(&prepare, vol, available.epoch, &compatible, &successor, "test")
            .await?;
        prepare.commit().await.unwrap();
        let mut next = compatible.clone();
        next.requirements.features.insert(capability.to_owned(), FeatureState::Required);
        next.requirements.maintain.insert(capability.to_owned());
        update(&mut client, vol, compatible.epoch, &next).await
            .expect_err("baseline cannot activate a capability it lacks");
        let activation = client.transaction().await.unwrap();
        let active = update_volume_protocol(&activation, vol, compatible.epoch, &next, &successor, "test")
            .await?;
        let (mut worker, worker_connection) =
            tokio_postgres::connect(schema.dsn(), tokio_postgres::NoTls)
                .await
                .map_err(|error| MetaError::Storage(pg_err(error)))?;
        let _worker_connection = tokio::spawn(worker_connection);
        let pid: i32 = worker.query_one("SELECT pg_backend_pid()", &[]).await.unwrap().get(0);
        let waiting = worker.transaction().await.unwrap();
        let (decision, ()) = tokio::time::timeout(Duration::from_secs(15), async {
            tokio::join!(
                crate::pg_engine::volume_protocol::fence_maintenance(&waiting, vol),
                async {
                    loop {
                        let blocked: bool = activation.query_one(
                            "SELECT pg_backend_pid() = ANY(pg_blocking_pids($1))",
                            &[&pid],
                        ).await.unwrap().get(0);
                        if blocked {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                    activation.commit().await.unwrap();
                },
            )
        }).await.expect("worker did not wait behind policy activation");
        assert!(matches!(
            decision,
            Err(MetaError::VolumeProtocolRejected(ProtocolRejection::MaintenanceForbidden { .. }))
        ));
        waiting.rollback().await.unwrap();

        let claim_sql =
            "INSERT INTO snapshot_payload_upload_objects
             (vol, object_id, state, reconcile_owner, reconcile_fence)
             VALUES ($1, 42, 'delete_pending', 'stale', 1)";
        let baseline_capabilities: Vec<_> = ClientCapabilities::current().maintain.into_iter().collect();
        let successor_capabilities: Vec<_> = successor.maintain.into_iter().collect();
        for (epoch, capabilities) in [
            ("".to_owned(), &Vec::new()),
            (compatible.epoch.to_string(), &successor_capabilities),
            (active.epoch.to_string(), &baseline_capabilities),
        ] {
            let stale = client.transaction().await.unwrap();
            stale.query_one(
                "SELECT set_config('studiofs.deletion_format', '6', true),
                        set_config('studiofs.deletion_volume_format', '7', true),
                        set_config('studiofs.maintenance_epoch', $1, true),
                        set_config('studiofs.maintenance_capabilities', to_jsonb($2::text[])::text, true)",
                &[&epoch, capabilities],
            ).await.unwrap();
            let error = stale.execute(claim_sql, &[&vol]).await
                .expect_err("stale maintenance claim succeeded");
            assert_eq!(error.code(), Some(&tokio_postgres::error::SqlState::RESTRICT_VIOLATION));
            stale.rollback().await.unwrap();
        }
        assert_eq!(scalar(&client, "SELECT count(*) FROM snapshot_payload_upload_objects WHERE vol = $1", vol).await, 0);
        Ok(())
    }).unwrap();
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn volume_protocol_policy_and_write_requirement_on_live_postgres() {
    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required for this explicit test");
    let schema = IsolatedPgSchema::new(&dsn);
    // The fixture volumes lose their policy below, like volumes provisioned
    // before the policy existed.
    let existing = PgTestVolume::new(schema.dsn(), "protocol-existing");
    let legacy = PgTestVolume::new(schema.dsn(), "protocol-legacy");
    let dsn = schema.dsn().to_owned();
    let (existing, legacy) = (existing.volume_id, legacy.volume_id);
    run_async(async move {
        let (mut client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
            .await
            .map_err(|e| MetaError::Storage(pg_err(e)))?;
        let connection = tokio::spawn(connection);
        let client = &mut client;

        migrate_registered_schema(client, true).await?;
        for volume in [existing, legacy] {
            drop_volume_protocol(client, volume).await?;
        }
        for volume in [existing, legacy] {
            assert!(matches!(
                read_volume_protocol(&*client, volume).await,
                Err(MetaError::VolumeProtocolRejected(
                    ProtocolRejection::Missing
                ))
            ));
            assert_eq!(scalar(client, HISTORY, volume).await, 0);
        }
        let fresh_name = "protocol-fresh";
        let fresh_uuid = Uuid::new_v4().to_string();
        let tx = client.transaction().await.map_err(|e| MetaError::Storage(pg_err(e)))?;
        let fresh = tx
            .query_one(
                "INSERT INTO volumes (name, uuid, block_size) VALUES ($1, $2, $3) RETURNING vol",
                &[&fresh_name, &fresh_uuid, &(DEFAULT_BLOCK_SIZE as i32)],
            )
            .await
            .map_err(|e| MetaError::Storage(pg_err(e)))?
            .get(0);
        for _ in 0..2 {
            insert_initial_volume_protocol(&tx, fresh, "studiofs init").await?;
        }
        let fresh_format = serde_json::to_vec(&format_info(fresh_name, &fresh_uuid, &dsn, fresh))
            .map_err(|e| MetaError::Serialization(e.to_string()))?;
        tx
            .execute(
                "INSERT INTO metadata_state (
                    vol, metadata_format_version, version, checkpoint_version, snapshot,
                    checkpoint_sha256, format_info, checkpoint_publication_state, checkpoint_generation
                )
                SELECT $1, metadata_format_version, version, checkpoint_version, snapshot,
                    checkpoint_sha256, $3, checkpoint_publication_state, checkpoint_generation
                FROM metadata_state WHERE vol = $2",
                &[&fresh, &existing, &fresh_format],
            )
            .await
            .map_err(|e| MetaError::Storage(pg_err(e)))?;
        tx.commit().await.map_err(|e| MetaError::Storage(pg_err(e)))?;
        // The initializer is also atomic when used with an autocommit client.
        client
            .execute(
                "INSERT INTO volume_protocol_history
                    (vol, policy_epoch, write_requirement, requirements, changed_by)
                 SELECT $1, policy_epoch, write_requirement, requirements, changed_by
                 FROM volume_protocol_history WHERE vol = $2 AND policy_epoch = 1",
                &[&existing, &fresh],
            )
            .await
            .map_err(|e| MetaError::Storage(pg_err(e)))?;
        assert!(
            insert_initial_volume_protocol(&*client, existing, "selected test fixture")
                .await
                .is_err()
        );
        assert!(matches!(
            read_volume_protocol(&*client, existing).await,
            Err(MetaError::VolumeProtocolRejected(ProtocolRejection::Missing))
        ));
        client
            .execute(
                "DELETE FROM volume_protocol_history WHERE vol = $1 AND policy_epoch = 1",
                &[&existing],
            )
            .await
            .map_err(|e| MetaError::Storage(pg_err(e)))?;
        for _ in 0..2 {
            insert_initial_volume_protocol(&*client, existing, "selected test fixture").await?;
        }
        migrate_registered_schema(client, true).await?;
        assert!(matches!(
            read_volume_protocol(&*client, legacy).await,
            Err(MetaError::VolumeProtocolRejected(ProtocolRejection::Missing))
        ));
        assert_eq!(scalar(client, HISTORY, legacy).await, 0);
        let baseline = VolumeProtocol::baseline();
        for volume in [existing, fresh] {
            assert_eq!(read_volume_protocol(&*client, volume).await?, baseline);
            assert_eq!(scalar(client, HISTORY, volume).await, 1);
        }

        // An unexpected duplicate history epoch must abort the whole update.
        client
            .execute(
                "INSERT INTO volume_protocol_history
                    (vol, policy_epoch, write_requirement, requirements, changed_by)
                SELECT vol, 2, write_requirement, requirements, changed_by
                FROM volume_protocol_history WHERE vol = $1 AND policy_epoch = 1",
                &[&fresh],
            )
            .await
            .map_err(|e| MetaError::Storage(pg_err(e)))?;
        let mut rejected = baseline.clone();
        rejected
            .requirements
            .features
            .insert("metadata.conflicting_history.v1".to_owned(), FeatureState::Available);
        assert!(update(client, fresh, 1, &rejected).await.is_err());
        assert_eq!(read_volume_protocol(&*client, fresh).await?, baseline);
        client
            .execute(
                "DELETE FROM volume_protocol_history WHERE vol = $1 AND policy_epoch = 2",
                &[&fresh],
            )
            .await
            .map_err(|e| MetaError::Storage(pg_err(e)))?;

        // A change bumps the epoch and appends history; a lost-response retry
        // returns the committed policy without a second bump.
        let mut expanded = baseline.clone();
        expanded
            .requirements
            .features
            .insert("metadata.successor.v1".to_owned(), FeatureState::Available);
        expanded.requirements.checkpoint.format = 3;
        for _ in 0..2 {
            let stored = update(client, fresh, 1, &expanded).await?;
            assert_eq!(
                (stored.epoch, &stored.requirements),
                (2, &expanded.requirements)
            );
        }
        assert_eq!(scalar(client, HISTORY, fresh).await, 2);
        let stored = read_volume_protocol(&*client, fresh).await?;
        let history = client
            .query_one(
                "SELECT policy_epoch, write_requirement, requirements::TEXT
                 FROM volume_protocol_history WHERE vol = $1 AND policy_epoch = 2",
                &[&fresh],
            )
            .await
            .map_err(|e| MetaError::Storage(pg_err(e)))?;
        assert_eq!(
            VolumeProtocol::decode(history.get(0), history.get(1), history.get(2))?,
            stored
        );
        assert_eq!(stored.requirements.checkpoint, expanded.requirements.checkpoint);
        assert!(matches!(
            update(client, fresh, 1, &baseline).await,
            Err(MetaError::VolumeProtocolRejected(
                ProtocolRejection::EpochConflict {
                    expected: 1,
                    found: 2
                }
            ))
        ));

        // Invalid transitions and unknown capabilities change nothing.
        let mut retired = expanded.clone();
        retired.requirements.features.insert(
            crate::compat::CAP_EVENT_CODEC_V1.to_owned(),
            FeatureState::Retired,
        );
        retired
            .requirements
            .read
            .remove(crate::compat::CAP_EVENT_CODEC_V1);
        retired
            .requirements
            .write
            .remove(crate::compat::CAP_EVENT_CODEC_V1);
        let mut unknown = expanded.clone();
        unknown
            .requirements
            .features
            .insert("metadata.successor.v1".to_owned(), FeatureState::Compatible);
        for proposed in [&retired, &unknown] {
            assert!(matches!(
                update(client, fresh, 2, proposed).await,
                Err(MetaError::VolumeProtocolRejected(_))
            ));
        }
        assert_eq!(read_volume_protocol(&*client, fresh).await?.epoch, 2);
        assert_eq!(scalar(client, HISTORY, fresh).await, 2);

        // A successor's Activate raised the write requirement: publication is
        // refused with a typed reason in its version-bump UPDATE, while the
        // `metadata_format_version` read gate is untouched.
        let version = "SELECT version FROM metadata_state WHERE vol = $1";
        let before = scalar(client, version, existing).await;
        let newer_level = crate::version::SHARED_WRITE_REQUIREMENT.current + 1;
        let newer_i16 = i16::try_from(newer_level).expect("write requirement fits in i16");
        client
            .execute(
                "UPDATE metadata_state SET write_requirement = $2 WHERE vol = $1",
                &[&existing, &newer_i16],
            )
            .await
            .map_err(|e| MetaError::Storage(pg_err(e)))?;
        let refused = set_shared_trash_days(client, existing, None, 3, "protocol-test", 1).await;
        assert!(
            matches!(
                refused,
                Err(MetaError::UpgradeRequired {
                    reason: UpgradeRequiredReason::WriteRequirementNewer {
                        found,
                        supported
                    }
                }) if found == newer_level
                    && supported == crate::version::SHARED_WRITE_REQUIREMENT.current
            ),
            "{refused:?}"
        );
        assert_eq!(scalar(client, version, existing).await, before);
        let format: i16 = client
            .query_one(sql::SELECT_METADATA_FORMAT_VERSION, &[&existing])
            .await
            .map_err(|e| MetaError::Storage(pg_err(e)))?
            .get(0);
        crate::check_pg_volume_format(Some(format))?;
        client
            .execute(
                "UPDATE metadata_state SET write_requirement = 1 WHERE vol = $1",
                &[&existing],
            )
            .await
            .map_err(|e| MetaError::Storage(pg_err(e)))?;
        assert!(
            set_shared_trash_days(client, existing, None, 3, "protocol-test", 1)
                .await?
                .is_some()
        );
        assert_eq!(scalar(client, version, existing).await, before + 1);

        connection.abort();
        Ok(())
    })
    .expect("volume protocol scenario");
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn volume_protocol_waiting_update_rechecks_policy_epoch_on_live_postgres() {
    use std::time::Duration;

    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required for this explicit test");
    let schema = IsolatedPgSchema::new(&dsn);
    let volume = PgTestVolume::new(schema.dsn(), "protocol-race");
    run_async(async {
        let pg_error = |error| MetaError::Storage(pg_err(error));
        let (mut winner_client, winner_connection) =
            tokio_postgres::connect(schema.dsn(), tokio_postgres::NoTls)
                .await
                .map_err(pg_error)?;
        let (mut stale_client, stale_connection) =
            tokio_postgres::connect(schema.dsn(), tokio_postgres::NoTls)
                .await
                .map_err(pg_error)?;
        let winner_connection = tokio::spawn(winner_connection);
        let stale_connection = tokio::spawn(stale_connection);
        let vol = volume.volume_id;
        insert_initial_volume_protocol(&winner_client, vol, "selected test fixture").await?;
        let stale_pid: i32 = stale_client
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .map_err(pg_error)?
            .get(0);

        let initial = read_volume_protocol(&winner_client, vol).await?;
        let mut winner = initial.clone();
        winner
            .requirements
            .features
            .insert("metadata.winner.v1".to_owned(), FeatureState::Available);
        let mut stale = initial;
        stale
            .requirements
            .features
            .insert("metadata.stale.v1".to_owned(), FeatureState::Available);
        let tx = winner_client
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::ReadCommitted)
            .start()
            .await
            .map_err(pg_error)?;
        tx.query_one(
            "SELECT vol FROM metadata_state WHERE vol = $1 FOR UPDATE",
            &[&vol],
        )
        .await
        .map_err(pg_error)?;

        let (stale_result, committed) = tokio::time::timeout(Duration::from_secs(15), async {
            tokio::join!(update(&mut stale_client, vol, 1, &stale), async move {
                loop {
                    let waiting: bool = tx
                        .query_one(
                            "SELECT pg_backend_pid() = ANY(pg_blocking_pids($1))",
                            &[&stale_pid],
                        )
                        .await
                        .map_err(pg_error)?
                        .get(0);
                    if waiting {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                let committed = update_volume_protocol(
                    &tx,
                    vol,
                    1,
                    &winner,
                    &ClientCapabilities::current(),
                    "winner",
                )
                .await?;
                tx.commit().await.map_err(pg_error)?;
                Ok::<_, MetaError>(committed)
            })
        })
        .await
        .expect("stale policy updater did not finish after waiting on the winner's volume lock");
        let committed = committed?;
        assert_eq!(committed.epoch, 2);
        assert!(
            matches!(
                stale_result,
                Err(MetaError::VolumeProtocolRejected(
                    ProtocolRejection::EpochConflict {
                        expected: 1,
                        found: 2
                    }
                ))
            ),
            "{stale_result:?}"
        );
        assert_eq!(read_volume_protocol(&winner_client, vol).await?, committed);
        assert_eq!(scalar(&winner_client, HISTORY, vol).await, 2);
        let history = winner_client
            .query_one(
                "SELECT policy_epoch, write_requirement, requirements::TEXT, changed_by
                 FROM volume_protocol_history WHERE vol = $1 AND policy_epoch = 2",
                &[&vol],
            )
            .await
            .map_err(pg_error)?;
        assert_eq!(history.get::<_, &str>(3), "winner");
        assert_eq!(
            VolumeProtocol::decode(history.get(0), history.get(1), history.get(2))?,
            committed
        );
        winner_connection.abort();
        stale_connection.abort();
        Ok(())
    })
    .expect("concurrent volume protocol update");
}

/// Runs one statement on the isolated schema; returns its first column, if any.
fn sql_i64(dsn: &str, sql: &str, volume: i64, text: Option<String>) -> Option<i64> {
    let (dsn, statement) = (dsn.to_owned(), sql.to_owned());
    run_async(async move {
        let sql = statement;
        let (client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
            .await
            .map_err(|e| MetaError::Storage(pg_err(e)))?;
        let connection = tokio::spawn(connection);
        let rows = match &text {
            Some(text) => client.query(&sql, &[&volume, text]).await,
            None => client.query(&sql, &[&volume]).await,
        }
        .map_err(|e| MetaError::Storage(pg_err(e)))?;
        connection.abort();
        Ok(rows.first().map(|row| row.get::<_, i64>(0)))
    })
    .expect(sql)
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn compatible_epoch_change_during_publication_keeps_local_writer() {
    use std::sync::atomic::Ordering;

    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required");
    let schema = IsolatedPgSchema::new(&dsn);
    let volume = PgTestVolume::new(schema.dsn(), "epoch-publication-epoch");
    let vol = volume.volume_id;
    let dir = studiofs_test_support::workspace_target_tempdir("test-");
    let path = dir.path().join("meta.redb");
    seed_local(&path, &volume.format_info());
    let pg = PgMetaEngine::open_with_options(
        &path,
        PgOpenOptions {
            background_poll: false,
            ..Default::default()
        },
    )
    .expect("open writer");
    assert_eq!(pg.pg_sync_status().lifecycle, PgSyncLifecycle::Live);
    pg.create_dir(ROOT_INO, b"draft", 0, 0, 0o755).unwrap();
    pg.acquire_publication_session()
        .expect("cache the original lease");
    // Model a mount that still holds offline eligibility and an allocator reserve.
    pg.offline_write_authority
        .store(OFFLINE_AUTHORITY_ELIGIBLE, Ordering::Release);

    std::thread::scope(|scope| {
        let published = run_async(async {
            let (mut client, connection) =
                tokio_postgres::connect(schema.dsn(), tokio_postgres::NoTls)
                    .await
                    .map_err(|e| MetaError::Storage(pg_err(e)))?;
            let _connection = tokio::spawn(connection);
            let activation = client.transaction().await.unwrap();
            let mut next = read_volume_protocol(&activation, vol).await?;
            next.requirements
                .features
                .insert("metadata.test.v1".into(), FeatureState::Available);
            let next = update_volume_protocol(
                &activation,
                vol,
                next.epoch,
                &next,
                &ClientCapabilities::current(),
                "expand",
            )
            .await?;
            assert_eq!(next.epoch, 2);

            let published = scope.spawn(|| pg.flush_metadata());
            // The fused stamp and bump query can be truncated in pg_stat_activity.
            // Its leading marker comment remains visible while the bump waits.
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    activation
                        .execute("SELECT pg_stat_clear_snapshot()", &[])
                        .await
                        .unwrap();
                    let waiting: bool = activation
                        .query_one(
                            "SELECT EXISTS (
                                SELECT FROM pg_stat_activity
                                WHERE pg_backend_pid() = ANY(pg_blocking_pids(pid))
                                  AND starts_with(ltrim(query), $1)
                            )",
                            &[&sql::PUBLICATION_STAMP_MARKER],
                        )
                        .await
                        .unwrap()
                        .get(0);
                    if waiting {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("publisher must reach the version bump before activation commits");
            activation.commit().await.unwrap();
            Ok(published)
        })
        .unwrap();
        published
            .join()
            .unwrap()
            .expect("retry publication at the compatible epoch");
    });

    assert!(pg.pg_sync_status().allows_new_mutations());
    assert_eq!(
        pg.offline_write_authority.load(Ordering::Acquire),
        OFFLINE_AUTHORITY_ELIGIBLE
    );
    assert_eq!(pg.replication_backlog().pending_ops, 0);
    assert_eq!(
        sql_i64(
            schema.dsn(),
            "SELECT version FROM metadata_state WHERE vol = $1",
            vol,
            None
        ),
        Some(1)
    );
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn deferred_mount_admission_checks_policy_before_local_writes() {
    use crate::schema::counters::NEXT_EVENT_SEQ;
    use crate::{MetaOpenOptions, MountAccess, open_meta_engine_for_mount};

    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required");
    for case in [
        "missing",
        "read",
        "schema",
        "write",
        "baseline",
        "maintenance",
    ] {
        let schema = IsolatedPgSchema::new(&dsn);
        let volume = PgTestVolume::new(schema.dsn(), "admission-mount");
        let vol = volume.volume_id;
        let dir = studiofs_test_support::workspace_target_tempdir("admission-");
        let path = dir.path().join("meta.redb");
        seed_local(&path, &volume.format_info());
        let writer = PgMetaEngine::open_with_options(
            &path,
            PgOpenOptions {
                background_poll: false,
                ..Default::default()
            },
        )
        .unwrap();
        writer
            .create_dir(ROOT_INO, b"pending", 0, 0, 0o755)
            .unwrap();
        let seq = writer.get_counter(NEXT_EVENT_SEQ).unwrap();
        writer.prepare_for_close().unwrap();
        drop(writer);
        let head = || {
            sql_i64(
                schema.dsn(),
                "SELECT version FROM metadata_state WHERE vol = $1",
                vol,
                None,
            )
        };
        let before = head();
        let expected_error = match case {
            "missing" => {
                sql_i64(
                    schema.dsn(),
                    "DELETE FROM volume_protocol WHERE vol = $1",
                    vol,
                    None,
                );
                Some("volume_policy_missing")
            }
            "schema" => {
                sql_i64(
                    schema.dsn(),
                    "DELETE FROM studiofs_schema_components WHERE component = 'core' AND $1::bigint > 0",
                    vol,
                    None,
                );
                Some("schema_component_missing")
            }
            "baseline" => None,
            _ => {
                let mut policy = VolumeProtocol::baseline();
                let cap = "metadata.future.v1".to_owned();
                policy
                    .requirements
                    .features
                    .insert(cap.clone(), FeatureState::Required);
                match case {
                    "read" => &mut policy.requirements.read,
                    "write" => &mut policy.requirements.write,
                    _ => &mut policy.requirements.maintain,
                }
                .insert(cap);
                sql_i64(
                    schema.dsn(),
                    "UPDATE volume_protocol SET requirements = $2::text::jsonb, policy_epoch = policy_epoch + 1 WHERE vol = $1",
                    vol,
                    Some(policy.encode_requirements().unwrap()),
                );
                (case == "read").then_some("read_capability_missing")
            }
        };
        let counters = [
            (LOCAL_PG_REPAIR_LOCAL_GRAPH_RECOVERY_COUNTER, 1),
            (LOCAL_PG_VERSION_COUNTER, 42),
            (LOCAL_PG_NAMESPACE_VERSION_COUNTER, 41),
            (LOCAL_PG_PUBLICATION_FENCE_COUNTER, 0),
            (LOCAL_PG_FRESH_CLIENT_PENDING_COUNTER, 0),
        ];
        let pending = if case == "read" {
            let local = RedbMetaEngine::open(&path).unwrap();
            for (key, value) in counters {
                local.set_counter(key, value).unwrap();
            }
            local.set_remote_namespace_visibility_filter(false).unwrap();
            let events = local.read_events_range(0, seq).unwrap();
            assert!(!events.is_empty());
            Some(events)
        } else {
            None
        };
        let result = open_meta_engine_for_mount(
            &path,
            MetaOpenOptions {
                background_poll: false,
                fresh_client: pending.is_some(),
                defer_remote_startup_probes: true,
                ..Default::default()
            },
            Arc::new(MountAccess::default()),
        );
        if let Some(reason) = expected_error {
            let error = result.err().unwrap_or_else(|| panic!("{case} must refuse"));
            assert!(error.to_string().contains(reason), "{case}: {error}");
            if case == "schema" {
                run_async(async {
                    let mut admin = crate::open_shared_metadata_admin(schema.dsn()).await?;
                    let result = admin.read_discovery_checkpoint(&volume.name).await;
                    admin.abort().await;
                    let error =
                        result.expect_err("discover must validate the schema before pinning");
                    assert!(error.to_string().contains(reason), "{error}");
                    Ok(())
                })
                .unwrap();
            }
            let local = RedbMetaEngine::open(&path).unwrap();
            assert_eq!(local.get_counter(NEXT_EVENT_SEQ).unwrap(), seq);
            local.lookup(ROOT_INO, b"pending").unwrap();
            if let Some(events) = pending {
                for (key, value) in counters {
                    assert_eq!(local.get_counter(key).unwrap(), value, "{key}");
                }
                assert!(!local.remote_namespace_visibility_filter_enabled().unwrap());
                assert_eq!(local.read_events_range(0, seq).unwrap(), events);
                drop(local);
                sql_i64(
                    schema.dsn(),
                    "UPDATE volume_protocol SET requirements = $2::text::jsonb, policy_epoch = policy_epoch + 1 WHERE vol = $1",
                    vol,
                    Some(VolumeProtocol::baseline().encode_requirements().unwrap()),
                );
                let reopened = open_meta_engine_for_mount(
                    &path,
                    MetaOpenOptions {
                        background_poll: false,
                        ..Default::default()
                    },
                    Arc::new(MountAccess::default()),
                )
                .unwrap();
                assert_eq!(reopened.get_counter(LOCAL_PG_VERSION_COUNTER).unwrap(), 0);
                assert_eq!(
                    reopened
                        .get_counter(LOCAL_PG_NAMESPACE_VERSION_COUNTER)
                        .unwrap(),
                    0
                );
                reopened.prepare_for_close().unwrap();
            }
        } else {
            let engine = result.unwrap();
            engine.lookup(ROOT_INO, b"pending").unwrap();
            if case == "write" {
                assert!(
                    engine
                        .create_dir(ROOT_INO, b"blocked", 0, 0, 0o755)
                        .is_err()
                );
                assert_eq!(engine.get_counter(NEXT_EVENT_SEQ).unwrap(), seq);
                assert_eq!(
                    engine.pg_sync_status().lifecycle,
                    PgSyncLifecycle::ReadOnlyCompatible
                );
            } else {
                engine
                    .create_dir(ROOT_INO, b"allowed", 0, 0, 0o755)
                    .unwrap();
                assert!(
                    engine.pg_sync_status().allows_new_mutations(),
                    "{case}: {:?}",
                    engine.pg_sync_status()
                );
            }
            engine.prepare_for_close().unwrap();
        }
        assert_eq!(head(), before, "{case}");
    }
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn mount_policy_change_freezes_local_writer() {
    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required");
    let schema = IsolatedPgSchema::new(&dsn);
    let volume = PgTestVolume::new(schema.dsn(), "epoch-policy");
    let vol = volume.volume_id;
    let dir = studiofs_test_support::workspace_target_tempdir("test-");
    let path = dir.path().join("meta.redb");
    seed_local(&path, &volume.format_info());
    let pg = PgMetaEngine::open_with_options(
        &path,
        PgOpenOptions {
            background_poll: false,
            ..Default::default()
        },
    )
    .expect("open writer");
    assert!(pg.pg_sync_status().allows_new_mutations());
    let draft = pg.create_dir(ROOT_INO, b"draft", 0, 0, 0o755).unwrap();
    let pending = pg.replication_backlog().pending_ops;
    assert!(pending > 0);

    let set_policy = |epoch: i64, write_requirement: u16| {
        run_async(async {
            let (mut client, connection) =
                tokio_postgres::connect(schema.dsn(), tokio_postgres::NoTls)
                    .await
                    .map_err(|e| MetaError::Storage(pg_err(e)))?;
            let connection = tokio::spawn(connection);
            let tx = client.transaction().await.unwrap();
            tx.execute(
                "UPDATE volume_protocol SET policy_epoch = $2 WHERE vol = $1",
                &[&vol, &epoch],
            )
            .await
            .unwrap();
            tx.execute(
                "UPDATE metadata_state SET write_requirement = $2 WHERE vol = $1",
                &[&vol, &(write_requirement as i16)],
            )
            .await
            .unwrap();
            tx.commit().await.unwrap();
            connection.abort();
            Ok(())
        })
        .unwrap();
        assert_eq!(
            sql_i64(
                schema.dsn(),
                "SELECT publication_epoch FROM metadata_state WHERE vol = $1",
                vol,
                None
            ),
            Some(epoch)
        );
    };
    let baseline = VolumeProtocol::baseline().write_requirement;
    let unsupported = crate::version::SHARED_WRITE_REQUIREMENT.current + 1;
    set_policy(2, unsupported);
    pg.sync_metadata()
        .expect("read-compatible policy still syncs");
    assert!(!pg.pg_sync_status().allows_new_mutations());
    assert_eq!(
        pg.pg_sync_status().lifecycle,
        PgSyncLifecycle::ReadOnlyCompatible
    );
    assert_eq!(
        pg.pg_sync_diagnostics().last_sync_error,
        Some(PgSyncFailure::UpgradeRequired)
    );
    assert_eq!(pg.lookup(ROOT_INO, b"draft").unwrap().ino, draft.ino);
    assert!(matches!(
        pg.flush_metadata(),
        Err(MetaError::UpgradeRequired {
            reason: UpgradeRequiredReason::WriteRequirementNewer { .. }
        })
    ));
    assert_eq!(pg.replication_backlog().pending_ops, pending);
    let events = "SELECT count(*) FROM event_log WHERE vol = $1";
    assert_eq!(sql_i64(schema.dsn(), events, vol, None), Some(0));

    set_policy(3, baseline);
    pg.sync_metadata().expect("revalidate restored policy");
    assert!(pg.pg_sync_status().allows_new_mutations());
    pg.flush_metadata().expect("publish retained event journal");
    assert_eq!(pg.replication_backlog().pending_ops, 0);
    assert!(sql_i64(schema.dsn(), events, vol, None).unwrap() > 0);
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn pending_events_stay_unpublished_while_the_policy_cannot_represent_them() {
    use crate::pg_engine::set_shared_trash_days;

    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required for this explicit test");
    let schema = IsolatedPgSchema::new(&dsn);
    let volume = PgTestVolume::new(schema.dsn(), "codec-pending");
    let vol = volume.volume_id;
    run_async(async {
        let (client, connection) = tokio_postgres::connect(schema.dsn(), tokio_postgres::NoTls)
            .await
            .map_err(|e| MetaError::Storage(pg_err(e)))?;
        let connection = tokio::spawn(connection);
        insert_initial_volume_protocol(&client, vol, "codec-test").await?;
        connection.abort();
        Ok(())
    })
    .unwrap();
    let dir = studiofs_test_support::workspace_target_tempdir("test-");
    let path = dir.path().join("meta.redb");
    seed_local(&path, &volume.format_info());
    let pg = PgMetaEngine::open_with_options(
        &path,
        PgOpenOptions {
            background_poll: false,
            ..Default::default()
        },
    )
    .expect("open writer");

    // Authored under the baseline policy, then the policy stops requiring the
    // v1 event codec for readers before the journal is published.
    let draft = pg.create_dir(ROOT_INO, b"draft", 0, 0, 0o755).unwrap();
    let mut narrowed = VolumeProtocol::baseline();
    let sets = &mut narrowed.requirements;
    sets.read.remove(crate::compat::CAP_EVENT_CODEC_V1);
    sets.write.remove(crate::compat::CAP_EVENT_CODEC_V1);
    sets.features.insert(
        crate::compat::CAP_EVENT_CODEC_V1.to_owned(),
        FeatureState::Compatible,
    );
    let set_policy = |epoch: i64, policy: &VolumeProtocol| {
        sql_i64(
            schema.dsn(),
            &format!(
                "UPDATE volume_protocol SET policy_epoch = {epoch}, requirements = $2::TEXT::JSONB \
                 WHERE vol = $1 RETURNING policy_epoch"
            ),
            vol,
            Some(policy.encode_requirements().unwrap()),
        )
    };
    assert_eq!(set_policy(2, &narrowed), Some(2));
    let events = "SELECT count(*) FROM event_log WHERE vol = $1";
    let version = "SELECT version FROM metadata_state WHERE vol = $1";
    let version_before = sql_i64(schema.dsn(), version, vol, None);
    let cursor = pg.flushed_event_seq.load(Ordering::SeqCst);
    let pending = pg.replication_backlog().pending_ops;
    assert!(pending > 0);

    let batch = pg
        .local_journal()
        .claim_pending_batch(true)
        .expect("pending batch");
    let discarded = pg.command_pool_stats().discarded;
    let refused = pg.flush_pending_claimed_batch_with_restore(batch).err();
    assert!(
        matches!(
            refused,
            Some(MetaError::VolumeProtocolRejected(
                ProtocolRejection::EventNotRepresentable { .. }
            ))
        ),
        "{refused:?}"
    );
    assert_eq!(sql_i64(schema.dsn(), events, vol, None), Some(0));
    assert_eq!(sql_i64(schema.dsn(), version, vol, None), version_before);
    assert_eq!(pg.flushed_event_seq.load(Ordering::SeqCst), cursor);
    assert_eq!(pg.replication_backlog().pending_ops, pending);
    assert_eq!(pg.lookup(ROOT_INO, b"draft").unwrap().ino, draft.ino);
    // The refusal stays visible: a successful poll does not clear it, and it
    // does not invalidate the validated remote identity.
    let blocked = Some(crate::engine::PgSyncFailure::PublicationBlocked);
    assert_eq!(pg.pg_sync_progress_snapshot().last_sync_error, blocked);
    assert!(pg.remote_identity_validated.load(Ordering::Acquire));
    pg.sync_metadata_with_source(crate::pg_engine::MetadataSyncSource::FallbackPoll)
        .expect("poll while publication is blocked");
    assert_eq!(pg.pg_sync_progress_snapshot().last_sync_error, blocked);

    assert_eq!(pg.command_pool_stats().discarded, discarded);

    let active_sessions = "SELECT count(*) FROM client_sessions
                           WHERE vol = $1 AND lease_expires_at > clock_timestamp()";
    assert_eq!(
        sql_i64(
            schema.dsn(),
            "WITH expired AS (
                UPDATE client_sessions SET lease_expires_at = clock_timestamp() - interval '1 second'
                WHERE vol = $1 AND lease_expires_at > clock_timestamp() RETURNING 1
             ) SELECT count(*) FROM expired",
            vol,
            None,
        ),
        Some(1)
    );
    let batch = pg
        .local_journal()
        .claim_pending_batch(true)
        .expect("retained batch");
    assert!(matches!(
        pg.flush_pending_claimed_batch_with_restore(batch),
        Err(MetaError::VolumeProtocolRejected(
            ProtocolRejection::EventNotRepresentable { .. }
        ))
    ));
    assert_eq!(sql_i64(schema.dsn(), active_sessions, vol, None), Some(1));
    assert_eq!(sql_i64(schema.dsn(), events, vol, None), Some(0));

    use crate::trash::MetaVolumeSettings;
    assert!(matches!(
        pg.compare_and_set_trash_days(0, 3),
        Err(MetaError::VolumeProtocolRejected(
            ProtocolRejection::EventNotRepresentable {
                kind: "set_volume_settings",
                ..
            }
        ))
    ));
    assert_eq!(pg.command_pool_stats().discarded, discarded);

    // Online settings changes negotiate against the same policy.
    let settings = run_async({
        let dsn = schema.dsn().to_owned();
        async move {
            let (mut client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
                .await
                .map_err(|e| MetaError::Storage(pg_err(e)))?;
            let connection = tokio::spawn(connection);
            let result = set_shared_trash_days(&mut client, vol, None, 3, "codec-test", 1).await;
            connection.abort();
            Ok(result)
        }
    })
    .unwrap();
    assert!(
        matches!(
            settings,
            Err(MetaError::VolumeProtocolRejected(
                ProtocolRejection::EventNotRepresentable {
                    kind: "set_volume_settings",
                    ..
                }
            ))
        ),
        "{settings:?}"
    );
    assert_eq!(sql_i64(schema.dsn(), events, vol, None), Some(0));

    // Once the policy can carry the encoding again, the retained journal publishes.
    assert_eq!(set_policy(3, &VolumeProtocol::baseline()), Some(3));
    let batch = pg
        .local_journal()
        .claim_pending_batch(true)
        .expect("retained batch");
    pg.flush_pending_claimed_batch_with_restore(batch)
        .expect("publish retained journal");
    assert_eq!(pg.replication_backlog().pending_ops, 0);
    assert_eq!(pg.pg_sync_progress_snapshot().last_sync_error, None);
    assert!(sql_i64(schema.dsn(), events, vol, None).unwrap() > 0);
    pg.prepare_for_close().expect("close writer");
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn cutover_dry_run_blocks_active_and_expired_unsupported_sessions_on_live_postgres() {
    use crate::compat::ClientCapabilities;
    use crate::pg_engine::{execute_feature_cutover, inspect_cutover_dry_run};
    use crate::volume_protocol::{
        CapabilityRole, CutoverBlocker, CutoverLocalState, CutoverPhase, CutoverRequest,
        OfflineClientPolicy,
    };
    use std::collections::BTreeSet;

    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required");
    let schema = IsolatedPgSchema::new(&dsn);
    let volume = PgTestVolume::new(schema.dsn(), "upgrade-dry-run");
    run_async(async {
        let (mut client, connection) =
            tokio_postgres::connect(schema.dsn(), tokio_postgres::NoTls)
                .await
                .map_err(|error| MetaError::Storage(pg_err(error)))?;
        let _connection = tokio::spawn(connection);
        let vol = volume.volume_id;
        let feature = "metadata.cutover.v1";
        let mut actor = ClientCapabilities::current();
        actor.read.insert(feature);

        // Expand + Migrate first.
        let expand_req = CutoverRequest {
            feature: feature.to_owned(),
            phase: CutoverPhase::Expand,
            roles: BTreeSet::new(),
            write_requirement: None,
            offline_client_policy: OfflineClientPolicy::BlockUnknownWork,
        };
        execute_feature_cutover(
            &mut client,
            vol,
            Some(1),
            &expand_req,
            &actor,
            "upgrade-test",
            &CutoverLocalState::default(),
        )
        .await?;
        let migrate_req = CutoverRequest {
            phase: CutoverPhase::Migrate,
            ..expand_req.clone()
        };
        execute_feature_cutover(
            &mut client,
            vol,
            Some(2),
            &migrate_req,
            &actor,
            "upgrade-test",
            &CutoverLocalState::default(),
        )
        .await?;

        // Insert one active unsupported session and one expired unsupported session.
        let active_id = uuid::Uuid::new_v4();
        let expired_id = uuid::Uuid::new_v4();
        let baseline_caps = serde_json::json!({
            "volume_format_min": 7,
            "volume_format_max": 7,
            "write_requirement_max": 1,
            "read": ["event.codec.v1", "payload.stfs.v2", "payload.stfs.v3", "payload.sfec.v1"],
            "write": ["event.codec.v1", "payload.stfs.v2", "payload.stfs.v3", "payload.sfec.v1"],
            "maintain": ["maintenance.payload_gc.v2"]
        })
        .to_string();
        client
            .execute(
                "INSERT INTO client_sessions
                 (vol, session_id, owner, build, capabilities, policy_epoch, fencing_token, heartbeat_at, lease_expires_at)
                 VALUES
                 ($1, $2, 'o1', '0.2.5', $4::TEXT::JSONB, 3, 1, clock_timestamp(), clock_timestamp() + interval '60 seconds'),
                 ($1, $3, 'o2', '0.2.5', $4::TEXT::JSONB, 3, 1, clock_timestamp() - interval '120 seconds', clock_timestamp() - interval '60 seconds')",
                &[&vol, &active_id.to_string(), &expired_id.to_string(), &baseline_caps],
            )
            .await
            .map_err(|e| MetaError::Storage(pg_err(e)))?;

        let activate_req = CutoverRequest {
            phase: CutoverPhase::Activate,
            roles: BTreeSet::from([CapabilityRole::Read]),
            ..expand_req
        };
        let report = inspect_cutover_dry_run(
            &client,
            vol,
            &activate_req,
            &actor,
            &CutoverLocalState::default(),
        )
        .await?;
        assert!(!report.is_ready());
        assert!(report.blockers.iter().any(|b| matches!(
            b,
            CutoverBlocker::ActiveUnsupportedSession { session_id, .. } if *session_id == active_id
        )));
        assert!(report.blockers.iter().any(|b| matches!(
            b,
            CutoverBlocker::ExpiredUnsupportedSession { session_id, .. } if *session_id == expired_id
        )));

        // Remove the active unsupported session; expired session STILL blocks unless accepted.
        client
            .execute(
                "DELETE FROM client_sessions WHERE vol = $1 AND session_id = $2",
                &[&vol, &active_id.to_string()],
            )
            .await
            .map_err(|e| MetaError::Storage(pg_err(e)))?;
        let still_blocked = inspect_cutover_dry_run(
            &client,
            vol,
            &activate_req,
            &actor,
            &CutoverLocalState::default(),
        )
        .await?;
        assert!(!still_blocked.is_ready());
        assert!(still_blocked.blockers.iter().any(|b| matches!(
            b,
            CutoverBlocker::ExpiredUnsupportedSession { session_id, .. } if *session_id == expired_id
        )));

        let accepted_req = CutoverRequest {
            offline_client_policy: OfflineClientPolicy::AcceptFence,
            ..activate_req
        };
        // Queued and retry_wait snapshot creation jobs block Activate.
        client
            .batch_execute(&format!(
                "INSERT INTO snapshot_catalog (vol, id, origin, cut_version, captured_at, lifecycle)
                 VALUES ({vol}, 'upgrade-job', 'manual', 0, now(), 'creating');
                 INSERT INTO snapshot_creation_jobs (vol, snapshot_id, state)
                 VALUES ({vol}, 'upgrade-job', 'queued');"
            ))
            .await
            .map_err(|e| MetaError::Storage(pg_err(e)))?;
        for state in ["queued", "retry_wait"] {
            client
                .execute(
                    "UPDATE snapshot_creation_jobs SET state = $2 WHERE vol = $1",
                    &[&vol, &state],
                )
                .await
                .map_err(|e| MetaError::Storage(pg_err(e)))?;
            let blocked = inspect_cutover_dry_run(
                &client,
                vol,
                &accepted_req,
                &actor,
                &CutoverLocalState::default(),
            )
            .await?;
            assert!(
                blocked
                    .blockers
                    .iter()
                    .any(|b| matches!(b, CutoverBlocker::SnapshotOrGcInProgress { .. })),
                "{state}: {:?}",
                blocked.blockers
            );
        }
        client
            .execute(
                "UPDATE snapshot_creation_jobs SET state = 'completed' WHERE vol = $1",
                &[&vol],
            )
            .await
            .map_err(|e| MetaError::Storage(pg_err(e)))?;
        let ready = execute_feature_cutover(
            &mut client,
            vol,
            Some(3),
            &accepted_req,
            &actor,
            "upgrade-test",
            &CutoverLocalState::default(),
        )
        .await?;
        assert!(ready.is_ready());
        assert_eq!(ready.next_epoch, 4);
        Ok(())
    })
    .unwrap();
}

/// Verifies concurrent publication and `Activate` cutover serialization:
///
/// The writer acquires the `metadata_state` row lock first via
/// `BUMP_METADATA_VERSION` at `policy_epoch = 3`, so `execute_feature_cutover`
/// on a separate connection blocks on `metadata_state FOR UPDATE` until the
/// writer commits its old-epoch publication (`version = 1`). Once the cutover
/// commits `policy_epoch = 4`, a stale-epoch `BUMP_METADATA_VERSION` at epoch 3
/// is fenced (`is_none()`).
#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn cutover_activate_and_publication_race_fences_stale_writer() {
    use crate::compat::ClientCapabilities;
    use crate::pg_engine::execute_feature_cutover;
    use crate::volume_protocol::{
        CapabilityRole, CutoverLocalState, CutoverPhase, CutoverRequest, OfflineClientPolicy,
    };
    use std::collections::BTreeSet;

    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required");
    let schema = IsolatedPgSchema::new(&dsn);
    let volume = PgTestVolume::new(schema.dsn(), "upgrade-race");
    run_async(async {
        let (mut activator, activator_conn) =
            tokio_postgres::connect(schema.dsn(), tokio_postgres::NoTls)
                .await
                .map_err(|error| MetaError::Storage(pg_err(error)))?;
        let (mut writer, writer_conn) =
            tokio_postgres::connect(schema.dsn(), tokio_postgres::NoTls)
                .await
                .map_err(|error| MetaError::Storage(pg_err(error)))?;
        let _activator_conn = tokio::spawn(activator_conn);
        let _writer_conn = tokio::spawn(writer_conn);
        let vol = volume.volume_id;
        let feature = "metadata.read_cutover.v1";
        let mut actor = ClientCapabilities::current();
        actor.read.insert(feature);

        let base_req = CutoverRequest {
            feature: feature.to_owned(),
            phase: CutoverPhase::Expand,
            roles: BTreeSet::new(),
            write_requirement: None,
            offline_client_policy: OfflineClientPolicy::AcceptFence,
        };
        execute_feature_cutover(
            &mut activator,
            vol,
            Some(1),
            &base_req,
            &actor,
            "upgrade-race",
            &CutoverLocalState::default(),
        )
        .await?;
        execute_feature_cutover(
            &mut activator,
            vol,
            Some(2),
            &CutoverRequest {
                phase: CutoverPhase::Migrate,
                ..base_req.clone()
            },
            &actor,
            "upgrade-race",
            &CutoverLocalState::default(),
        )
        .await?;

        // Seed a ready baseline checkpoint so Activate after version > 0 is not blocked on checkpoint readiness.
        activator
            .execute(
                "UPDATE metadata_state
                 SET version = 1, checkpoint_version = 1, snapshot = '\\x01'::bytea, checkpoint_publication_state = 'published'
                 WHERE vol = $1",
                &[&vol],
            )
            .await
            .unwrap();

        let activator_pid: i32 = activator
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .unwrap()
            .get(0);

        // Writer begins a publication session at epoch 3 and acquires the
        // `metadata_state` row lock via `BUMP_METADATA_VERSION` before Activate.
        // Mark its lease expired so once `pub_tx` commits, `AcceptFence` allows
        // `Activate` to proceed and fence any subsequent stale-epoch write.
        let pub_tx = writer.transaction().await.unwrap();
        let _session = PublicationSession::begin(&pub_tx, vol).await?;
        pub_tx
            .execute(
                "UPDATE client_sessions SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE vol = $1",
                &[&vol],
            )
            .await
            .unwrap();
        pub_tx
            .execute("SELECT set_config('studiofs.policy_epoch', '3', true)", &[])
            .await
            .unwrap();
        let first_bump = pub_tx
            .query_opt(sql::BUMP_METADATA_VERSION, &[&vol, &7_i16, &10_i64, &1_i16])
            .await
            .unwrap();
        assert!(
            first_bump.is_some(),
            "writer holding epoch 3 before Activate should bump version"
        );

        // Spawn Activate on a separate connection; it must block on `metadata_state FOR UPDATE`.
        let activate_req = CutoverRequest {
            phase: CutoverPhase::Activate,
            roles: BTreeSet::from([CapabilityRole::Read]),
            write_requirement: None,
            ..base_req
        };
        let activate_task = tokio::spawn(async move {
            let report = execute_feature_cutover(
                &mut activator,
                vol,
                Some(3),
                &activate_req,
                &actor,
                "upgrade-race",
                &CutoverLocalState::default(),
            )
            .await?;
            Ok::<_, MetaError>((activator, report))
        });

        // Wait on real lock-wait state in PostgreSQL until Activate is blocked by `pub_tx`.
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                pub_tx
                    .execute("SELECT pg_stat_clear_snapshot()", &[])
                    .await
                    .unwrap();
                let waiting: bool = pub_tx
                    .query_one(
                        "SELECT pg_backend_pid() = ANY(pg_blocking_pids($1))",
                        &[&activator_pid],
                    )
                    .await
                    .unwrap()
                    .get(0);
                if waiting {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("cutover Activate must wait on the in-flight publication row lock");
        assert!(
            !activate_task.is_finished(),
            "cutover must not finish before the in-flight publication commits"
        );

        // Commit the old-epoch publication, unblocking Activate.
        pub_tx.commit().await.unwrap();
        let (activator, report) = activate_task.await.expect("activate task panicked")?;
        assert_eq!(report.next_epoch, 4);

        let state_row = activator
            .query_one(
                "SELECT version, publication_epoch FROM metadata_state WHERE vol = $1",
                &[&vol],
            )
            .await
            .unwrap();
        assert_eq!(state_row.get::<_, i64>(0), 2);
        assert_eq!(state_row.get::<_, i64>(1), 4);

        // A stale writer attempting `BUMP_METADATA_VERSION` with epoch 3 is fenced.
        let stale_tx = writer.transaction().await.unwrap();
        stale_tx
            .execute("SELECT set_config('studiofs.policy_epoch', '3', true)", &[])
            .await
            .unwrap();
        let bumped = stale_tx
            .query_opt(sql::BUMP_METADATA_VERSION, &[&vol, &7_i16, &10_i64, &1_i16])
            .await
            .unwrap();
        assert!(
            bumped.is_none(),
            "stale writer should be fenced after Activate"
        );
        Ok(())
    })
    .unwrap();
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn two_volumes_retire_feature_in_turn_then_contract_ddl_passes() {
    use crate::compat::ClientCapabilities;
    use crate::pg_engine::execute_feature_cutover;
    use crate::pg_engine::migrations::{
        CORE_COMPONENT, MIGRATIONS, Migration, MigrationPhase, migrate_with,
    };
    use crate::volume_protocol::{
        CutoverLocalState, CutoverPhase, CutoverRequest, OfflineClientPolicy, ProtocolRejection,
    };
    use std::collections::BTreeSet;

    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required");
    let schema = IsolatedPgSchema::new(&dsn);
    let vol_a = PgTestVolume::new(schema.dsn(), "upgrade-vol-a");
    let vol_b = PgTestVolume::new(schema.dsn(), "upgrade-vol-b");
    run_async(async {
        let (mut client, connection) = tokio_postgres::connect(schema.dsn(), tokio_postgres::NoTls)
            .await
            .map_err(|error| MetaError::Storage(pg_err(error)))?;
        let _connection = tokio::spawn(connection);
        const FEATURE: &str = "metadata.contract.v1";
        let mut actor = ClientCapabilities::current();
        actor.read.insert(FEATURE);
        let cutover = async |client: &mut tokio_postgres::Client, vol: i64, epoch: u64, phase| {
            let request = CutoverRequest {
                feature: FEATURE.to_owned(),
                phase,
                roles: BTreeSet::new(),
                write_requirement: None,
                offline_client_policy: OfflineClientPolicy::BlockUnknownWork,
            };
            execute_feature_cutover(
                client,
                vol,
                Some(epoch),
                &request,
                &actor,
                "upgrade-test",
                &CutoverLocalState::default(),
            )
            .await
        };
        let refused = |err: &MetaError| {
            matches!(
                err,
                MetaError::VolumeProtocolRejected(ProtocolRejection::CutoverRefused(_))
            )
        };

        // Both volumes use the feature (Compatible).
        for vol in [vol_a.volume_id, vol_b.volume_id] {
            cutover(&mut client, vol, 1, CutoverPhase::Expand).await?;
            cutover(&mut client, vol, 2, CutoverPhase::Migrate).await?;
        }
        // Contract straight from Compatible is refused with a typed rejection.
        let err = cutover(&mut client, vol_a.volume_id, 3, CutoverPhase::Contract)
            .await
            .expect_err("contract from compatible must be refused");
        assert!(refused(&err), "{err}");
        // Each volume retires the feature in turn while the other still has it.
        for vol in [vol_a.volume_id, vol_b.volume_id] {
            cutover(&mut client, vol, 3, CutoverPhase::Deactivate).await?;
            cutover(&mut client, vol, 4, CutoverPhase::Contract).await?;
        }
        // Deactivate after Retired is refused.
        let err = cutover(&mut client, vol_a.volume_id, 5, CutoverPhase::Deactivate)
            .await
            .expect_err("deactivate after retired must fail");
        assert!(refused(&err), "{err}");

        // The database-wide gate now admits the Contract DDL step.
        let mut registry: Vec<Migration> = MIGRATIONS
            .iter()
            .filter(|step| step.component != CORE_COMPONENT || step.version == 1)
            .copied()
            .collect();
        let contract_ddl = Migration {
            component: "sfs1017_retire",
            version: 1,
            name: "drop retired feature",
            phase: MigrationPhase::Contract,
            rolling: false,
            contract_feature: Some(FEATURE),
            sql: "SELECT 1",
        };
        registry.push(contract_ddl);
        let applied = migrate_with(&mut client, &registry, false).await?;
        assert!(applied.contains(&contract_ddl), "{applied:?}");
        Ok(())
    })
    .unwrap();
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn contract_ddl_step_refused_while_any_volume_needs_feature_and_allowed_once_retired_or_available()
{
    use crate::compat::ClientCapabilities;
    use crate::pg_engine::execute_feature_cutover;
    use crate::pg_engine::migrations::{
        CORE_COMPONENT, MIGRATIONS, Migration, MigrationPhase, migrate_with,
    };
    use crate::volume_protocol::{
        CapabilityRole, CutoverLocalState, CutoverPhase, CutoverRequest, OfflineClientPolicy,
    };
    use std::collections::BTreeSet;

    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required");
    let schema = IsolatedPgSchema::new(&dsn);
    let vol_a = PgTestVolume::new(schema.dsn(), "upgrade-ddl-a");
    let vol_b = PgTestVolume::new(schema.dsn(), "upgrade-ddl-b");
    run_async(async {
        let (mut client, connection) = tokio_postgres::connect(schema.dsn(), tokio_postgres::NoTls)
            .await
            .map_err(|error| MetaError::Storage(pg_err(error)))?;
        let _connection = tokio::spawn(connection);
        const FEATURE: &str = "metadata.contract_ddl.v1";
        let mut actor = ClientCapabilities::current();
        actor.read.insert(FEATURE);

        let expand = CutoverRequest {
            feature: FEATURE.to_owned(),
            phase: CutoverPhase::Expand,
            roles: BTreeSet::new(),
            write_requirement: None,
            offline_client_policy: OfflineClientPolicy::BlockUnknownWork,
        };
        let migrate = CutoverRequest {
            phase: CutoverPhase::Migrate,
            ..expand.clone()
        };
        let activate = CutoverRequest {
            phase: CutoverPhase::Activate,
            roles: BTreeSet::from([CapabilityRole::Read]),
            ..expand.clone()
        };
        let deactivate = CutoverRequest {
            phase: CutoverPhase::Deactivate,
            ..expand.clone()
        };
        let contract = CutoverRequest {
            phase: CutoverPhase::Contract,
            ..expand.clone()
        };

        for vol in [vol_a.volume_id, vol_b.volume_id] {
            execute_feature_cutover(
                &mut client,
                vol,
                Some(1),
                &expand,
                &actor,
                "upgrade-ddl-test",
                &CutoverLocalState::default(),
            )
            .await?;
        }
        // vol_a is Compatible, vol_b is Available.
        execute_feature_cutover(
            &mut client,
            vol_a.volume_id,
            Some(2),
            &migrate,
            &actor,
            "upgrade-ddl-test",
            &CutoverLocalState::default(),
        )
        .await?;

        let mut registry: Vec<Migration> = MIGRATIONS
            .iter()
            .filter(|step| step.component != CORE_COMPONENT || step.version == 1)
            .copied()
            .collect();
        let contract_ddl = Migration {
            component: "sfs1017_ddl",
            version: 1,
            name: "drop contracted column",
            phase: MigrationPhase::Contract,
            rolling: false,
            contract_feature: Some(FEATURE),
            sql: "SELECT 1",
        };
        registry.push(contract_ddl);

        // Refused while vol_a has the feature in Compatible.
        let err = migrate_with(&mut client, &registry, false)
            .await
            .expect_err("contract DDL must be refused while vol_a is Compatible");
        assert!(
            matches!(
                &err,
                MetaError::VolumeProtocolRejected(
                    crate::volume_protocol::ProtocolRejection::CutoverRefused(msg)
                ) if msg.contains("upgrade-ddl-a")
            ),
            "{err}"
        );

        // Refused while vol_a has the feature in Required.
        execute_feature_cutover(
            &mut client,
            vol_a.volume_id,
            Some(3),
            &activate,
            &actor,
            "upgrade-ddl-test",
            &CutoverLocalState::default(),
        )
        .await?;
        let err = migrate_with(&mut client, &registry, false)
            .await
            .expect_err("contract DDL must be refused while vol_a is Required");
        assert!(err.to_string().contains("upgrade-ddl-a"), "{err}");

        // Move vol_a Required -> Compatible -> Available -> Retired; vol_b remains Available.
        for epoch in [4, 5] {
            execute_feature_cutover(
                &mut client,
                vol_a.volume_id,
                Some(epoch),
                &deactivate,
                &actor,
                "upgrade-ddl-test",
                &CutoverLocalState::default(),
            )
            .await?;
        }
        execute_feature_cutover(
            &mut client,
            vol_a.volume_id,
            Some(6),
            &contract,
            &actor,
            "upgrade-ddl-test",
            &CutoverLocalState::default(),
        )
        .await?;

        // Allowed once every volume has the feature Retired or Available.
        let applied = migrate_with(&mut client, &registry, false).await?;
        assert!(applied.contains(&contract_ddl), "{applied:?}");
        Ok(())
    })
    .unwrap();
}

#[test]
#[ignore = "requires disposable STUDIOFS_TEST_PG_DSN"]
fn byos_policy_postgres() {
    use crate::volume_protocol::{CutoverLocalState, byos_policy};
    let schema = IsolatedPgSchema::new(&pg_dsn().expect("disposable PostgreSQL required"));
    let selected = PgTestVolume::new(schema.dsn(), "byos-selected");
    let ordinary = PgTestVolume::new(schema.dsn(), "byos-ordinary");
    run_async(async {
        let (mut client, connection) = tokio_postgres::connect(schema.dsn(), tokio_postgres::NoTls)
            .await
            .unwrap();
        let connection = tokio::spawn(connection);
        let vol = selected.volume_id;
        let (actor, steps) = byos_policy::fixture(crate::schema::MetadataBackend::Postgres);
        let mut epoch = 1;
        for step in steps {
            let report = crate::pg_engine::execute_feature_cutover(
                &mut client,
                vol,
                Some(epoch),
                &step,
                &actor,
                "policy-proof",
                &CutoverLocalState::default(),
            )
            .await?;
            epoch = report.next_epoch;
        }
        assert_eq!(
            read_volume_protocol(&client, ordinary.volume_id).await?,
            VolumeProtocol::baseline()
        );
        let policy = read_volume_protocol(&client, vol).await?;
        assert_eq!((policy.epoch, policy.write_requirement), (6, 2));
        assert_eq!(scalar(&client, HISTORY, vol).await, 6);
        assert!(
            crate::pg_engine::volume_protocol::check_volume_read_policy(&client, vol, None)
                .await
                .is_ok()
        );
        assert!(
            crate::pg_engine::volume_protocol::check_maintenance_policy(&client, vol)
                .await
                .is_ok()
        );
        for (stamp, level, allowed) in
            [("5", 2_i16, false), ("6", 1_i16, false), ("6", 2_i16, true)]
        {
            let tx = client.transaction().await.unwrap();
            tx.execute(
                "SELECT set_config('studiofs.policy_epoch', $1, true)",
                &[&stamp],
            )
            .await
            .unwrap();
            assert_eq!(
                tx.query_opt(sql::BUMP_METADATA_VERSION, &[&vol, &7_i16, &0_i64, &level])
                    .await
                    .unwrap()
                    .is_some(),
                allowed
            );
            tx.rollback().await.unwrap();
        }
        drop(client);
        connection.await.unwrap().unwrap();
        Ok(())
    })
    .unwrap();
}
