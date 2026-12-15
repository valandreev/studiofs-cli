//! Tests for the PostgreSQL migration registry against a live database.

use super::*;
use crate::pg_engine::migrations::{
    CHECKPOINT_ENCODINGS_COMPONENT, CLIENT_SESSIONS_COMPONENT, CORE_COMPONENT,
    EVENT_PUBLICATION_FENCE_COMPONENT, FORMAT_FENCES_COMPONENT, MAINTENANCE_FENCE_COMPONENT,
    MIGRATIONS, Migration, MigrationPhase, ensure_with, migrate_with,
};

const fn step(version: i32, phase: MigrationPhase, sql: &'static str) -> Migration {
    Migration {
        component: "migration_fixture",
        version,
        name: "test",
        phase,
        rolling: false,
        contract_feature: match phase {
            MigrationPhase::Contract => Some("migration_fixture.test.v1"),
            MigrationPhase::Additive | MigrationPhase::Backfill => None,
        },
        sql,
    }
}

const ADDITIVE: Migration = step(
    1,
    MigrationPhase::Additive,
    "CREATE TABLE migration_fixture_t (a INT, b INT); CREATE TABLE migration_fixture_log (version INT); INSERT INTO migration_fixture_t (a) VALUES (7);",
);
const BACKFILL: Migration = step(
    2,
    MigrationPhase::Backfill,
    "UPDATE migration_fixture_t SET b = a; INSERT INTO migration_fixture_log VALUES (2);",
);
const CONTRACT: Migration = step(
    3,
    MigrationPhase::Contract,
    "ALTER TABLE migration_fixture_t ALTER b SET NOT NULL",
);

fn registry(extra: &[Migration]) -> Vec<Migration> {
    // Exercise baseline reconciliation even in the synthetic successor build.
    MIGRATIONS
        .iter()
        .filter(|step| step.component != CORE_COMPONENT || step.version == 1)
        .chain(extra)
        .copied()
        .collect()
}

/// A client whose connection task is aborted when the guard drops.
struct Connection {
    client: tokio_postgres::Client,
    task: tokio::task::JoinHandle<Result<(), tokio_postgres::Error>>,
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn connect(dsn: &str) -> MetaResult<Connection> {
    let (client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
        .await
        .map_err(|error| MetaError::Storage(pg_err(error)))?;
    let task = tokio::spawn(connection);
    Ok(Connection { client, task })
}

/// `ensure` the way `init` and `load` call it: in a transaction they commit.
async fn ensure_in_tx(
    client: &mut tokio_postgres::Client,
    registry: &[Migration],
) -> MetaResult<()> {
    let tx = client
        .transaction()
        .await
        .map_err(|e| MetaError::Storage(pg_err(e)))?;
    ensure_with(&tx, registry).await?;
    tx.commit().await.map_err(|e| MetaError::Storage(pg_err(e)))
}

async fn scalar(client: &tokio_postgres::Client, sql: &str) -> i64 {
    client
        .query_one(sql, &[])
        .await
        .map_err(pg_err)
        .expect(sql)
        .get(0)
}

async fn applied(
    client: &mut tokio_postgres::Client,
    registry: &[Migration],
) -> MetaResult<Vec<i32>> {
    Ok(migrate_with(client, registry, false)
        .await?
        .into_iter()
        .filter(|step| step.component == "migration_fixture")
        .map(|step| step.version)
        .collect())
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn migration_registry_applies_resumes_and_refuses_drift_on_live_postgres() {
    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required for this explicit test");
    let schema = IsolatedPgSchema::new(&dsn);
    let dsn = schema.dsn().to_owned();
    run_async(async move {
        let mut connection = connect(&dsn).await?;
        let client = &mut connection.client;

        // An existing baseline gains the independent additive components.
        let migrations = registry(&[]);
        let baseline = migrations[0];
        let migration = |component| *migrations.iter().find(|step| step.component == component).unwrap();
        let sessions = migration(CLIENT_SESSIONS_COMPONENT);
        let encodings = migration(CHECKPOINT_ENCODINGS_COMPONENT);
        let format_fences = migration(FORMAT_FENCES_COMPONENT);
        let event_fence = migration(EVENT_PUBLICATION_FENCE_COMPONENT);
        let maintenance_fence = migration(MAINTENANCE_FENCE_COMPONENT);
        ensure_in_tx(client, &[baseline]).await?;
        client.batch_execute(
            "INSERT INTO volumes (vol, name, uuid, block_size) VALUES
                (1, 'baseline', 'fence-baseline', 4096), (2, 'legacy', 'fence-legacy', 4096);
             INSERT INTO metadata_state
                 (vol, metadata_format_version, version, snapshot, checkpoint_sha256, checkpoint_publication_state, checkpoint_generation)
             VALUES
                 (1, 7, 0, ''::bytea, decode(repeat('00', 32), 'hex'), 'pending', 0),
                 (2, 6, 0, ''::bytea, decode(repeat('00', 32), 'hex'), 'pending', 0);"
        ).await.map_err(|e| MetaError::Storage(pg_err(e)))?;
        crate::pg_engine::insert_initial_volume_protocol(client, 1, "existing baseline").await?;
        assert_eq!(migrate_with(client, &migrations, false).await?, [sessions, encodings, format_fences, event_fence, maintenance_fence]);
        assert_eq!(scalar(client, "SELECT publication_epoch FROM metadata_state WHERE vol = 1").await, 1);
        assert_eq!(scalar(client, "SELECT publication_epoch FROM metadata_state WHERE vol = 2").await, 0);
        ensure_in_tx(client, &migrations).await?;
        assert_eq!(
            scalar(client, "SELECT count(*) FROM studiofs_schema_components WHERE (component, version) IN (('core', 1), ('payload_gc', 2)) AND (component = 'payload_gc' OR octet_length(checksum) = 32)").await,
            2
        );

        // A verified schema gets no DDL from either path.
        let lock_table = "SELECT count(*) FROM pg_class WHERE relname = 'file_lock_leases' AND relnamespace = current_schema()::regnamespace";
        let sessions_table = "SELECT count(*) FROM pg_class WHERE relname = 'client_sessions' AND relnamespace = current_schema()::regnamespace";
        let encodings_table = "SELECT count(*) FROM pg_class WHERE relname = 'serving_checkpoint_encodings' AND relnamespace = current_schema()::regnamespace";
        client
            .batch_execute("DROP TABLE file_lock_leases; DROP TABLE client_sessions; DROP TABLE serving_checkpoint_encodings; DROP TRIGGER studiofs_maintenance_claim_insert_fence ON snapshot_payload_upload_objects")
            .await
            .map_err(|e| MetaError::Storage(pg_err(e)))?;
        ensure_in_tx(client, &migrations).await?;
        assert!(migrate_with(client, &migrations, false).await?.is_empty());
        assert_eq!(scalar(client, lock_table).await, 0);
        assert_eq!(scalar(client, sessions_table).await, 0);
        assert_eq!(scalar(client, encodings_table).await, 0);
        // `--repair-schema` re-applies each idempotent component once.
        assert_eq!(
            migrate_with(client, &migrations, true).await?,
            [baseline, sessions, encodings, event_fence, maintenance_fence]
        );
        assert_eq!(scalar(client, lock_table).await, 1);
        assert_eq!(scalar(client, sessions_table).await, 1);
        assert_eq!(scalar(client, encodings_table).await, 1);
        // Baseline DDL (also what a 0.2.x `init` re-applies) must not touch these.
        let current_fence = "SELECT count(*) FROM pg_trigger WHERE tgrelid IN ('snapshot_payload_upload_objects'::regclass, 'metadata_state'::regclass, 'event_log'::regclass) AND tgname IN ('studiofs_deletion_claim_volume_format_fence', 'studiofs_adopted_format_downgrade_fence', 'studiofs_event_publication_fence', 'studiofs_maintenance_claim_insert_fence', 'studiofs_maintenance_claim_update_fence') AND tgenabled IN ('O', 'A')";
        assert_eq!(scalar(client, current_fence).await, 5);
        client
            .batch_execute("DROP TABLE file_lock_leases")
            .await
            .map_err(|e| MetaError::Storage(pg_err(e)))?;

        // Upgrade reconciles a differing baseline by re-applying it, which
        // also restores the dropped table; implicit provisioning refuses it.
        client
            .batch_execute("UPDATE studiofs_schema_components SET checksum = NULL WHERE component = 'core'")
            .await
            .map_err(|e| MetaError::Storage(pg_err(e)))?;
        assert!(matches!(ensure_in_tx(client, &migrations).await, Err(MetaError::RepairRequired(_))));
        assert_eq!(migrate_with(client, &migrations, false).await?, [baseline]);
        assert_eq!(scalar(client, lock_table).await, 1);
        assert_eq!(scalar(client, current_fence).await, 5);

        // A newer core is refused before any DDL runs.
        client.batch_execute("DROP TABLE file_lock_leases; UPDATE studiofs_schema_components SET version = 99 WHERE component = 'core'").await.map_err(|e| MetaError::Storage(pg_err(e)))?;
        assert!(matches!(
            ensure_in_tx(client, &migrations).await,
            Err(MetaError::UpgradeRequired { .. })
        ));
        assert_eq!(scalar(client, lock_table).await, 0);
        client.batch_execute("UPDATE studiofs_schema_components SET version = 1 WHERE component = 'core'").await.map_err(|e| MetaError::Storage(pg_err(e)))?;

        // Implicit provisioning refuses a pending backfill and applies nothing.
        let full = registry(&[ADDITIVE, BACKFILL, CONTRACT]);
        assert!(matches!(
            ensure_in_tx(client, &full).await,
            Err(MetaError::SchemaMigrationPending { version: 2, phase: "backfill", .. })
        ));
        assert_eq!(scalar(client, "SELECT count(*) FROM pg_class WHERE relname = 'migration_fixture_t' AND relnamespace = current_schema()::regnamespace").await, 0);
        ensure_in_tx(client, &registry(&[ADDITIVE])).await?;

        // An interrupted backfill rolls back and leaves the recorded version.
        let broken = registry(&[ADDITIVE, step(2, MigrationPhase::Backfill, "INSERT INTO migration_fixture_log VALUES (2); UPDATE migration_fixture_missing SET b = 1")]);
        let Err(MetaError::Storage(message)) = migrate_with(client, &broken, false).await else {
            panic!("expected the broken backfill to fail");
        };
        assert!(message.contains("migration_fixture 2") && message.contains("42P01"), "{message}");
        assert_eq!(scalar(client, "SELECT version::BIGINT FROM studiofs_schema_components WHERE component = 'migration_fixture'").await, 1);
        assert_eq!(scalar(client, "SELECT count(*) FROM migration_fixture_log").await, 0);

        // Retrying with the fixed step resumes the backfill; the contract step
        // waits until every volume has a policy, then runs only here.
        let Err(MetaError::VolumeProtocolRejected(crate::volume_protocol::ProtocolRejection::CutoverRefused(message))) = migrate_with(client, &full, false).await else {
            panic!("contract must wait for the policy-less legacy volume");
        };
        assert!(message.contains("'legacy'"), "{message}");
        assert_eq!(scalar(client, "SELECT version::BIGINT FROM studiofs_schema_components WHERE component = 'migration_fixture'").await, 2);
        crate::pg_engine::insert_initial_volume_protocol(client, 2, "upgraded legacy").await?;
        assert_eq!(applied(client, &full).await?, [3]);
        assert_eq!(applied(client, &full).await?, Vec::<i32>::new());
        assert_eq!(scalar(client, "SELECT count(*) FROM migration_fixture_t WHERE b = 7").await, 1);
        assert_eq!(scalar(client, "SELECT count(*) FROM pg_attribute WHERE attrelid = 'migration_fixture_t'::regclass AND attname = 'b' AND attnotnull").await, 1);

        // Recorded history that differs from the registry is refused.
        let drifted = registry(&[ADDITIVE, step(2, MigrationPhase::Backfill, "UPDATE migration_fixture_t SET b = a + 1"), CONTRACT]);
        assert!(matches!(migrate_with(client, &drifted, false).await, Err(MetaError::RepairRequired(_))));
        assert!(matches!(ensure_in_tx(client, &drifted).await, Err(MetaError::RepairRequired(_))));

        // Concurrent migrators serialize: the step runs once.
        let next = registry(&[ADDITIVE, BACKFILL, CONTRACT, step(4, MigrationPhase::Backfill, "INSERT INTO migration_fixture_log VALUES (4)")]);
        let mut other = connect(&dsn).await?;
        let (left, right) = tokio::join!(applied(client, &next), applied(&mut other.client, &next));
        // The lock is database-wide; a parallel test may hold it past the 2s
        // lock_timeout, which fails one side without changes (SQLSTATE 55P03).
        let tolerate = |result: MetaResult<Vec<i32>>| match result {
            Err(MetaError::Storage(message)) if message.contains("55P03") => Ok(Vec::new()),
            other => other,
        };
        let mut runs: Vec<i32> = tolerate(left)?.into_iter().chain(tolerate(right)?).collect();
        runs.sort_unstable();
        assert_eq!(runs, [4]);
        assert_eq!(scalar(client, "SELECT count(*) FROM migration_fixture_log WHERE version = 4").await, 1);
        assert_eq!(scalar(client, &format!("SELECT version::BIGINT FROM studiofs_schema_components WHERE component = '{CORE_COMPONENT}'")).await, 1);
        Ok(())
    })
    .expect("migration registry scenario");
}

fn mount_rolling(path: &std::path::Path, writable: bool) -> MetaResult<Arc<dyn crate::MetaEngine>> {
    crate::open_meta_engine_for_mount(
        path,
        crate::MetaOpenOptions {
            background_poll: false,
            defer_remote_startup_probes: true,
            ..Default::default()
        },
        Arc::new(if writable {
            crate::MountAccess::writable_live()
        } else {
            crate::MountAccess::default()
        }),
    )
}

#[cfg(not(feature = "test-successor"))]
#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN"]
fn rolling_expansion_pg_production_mount_never_locks_or_bootstraps() {
    let dsn = pg_dsn().unwrap();
    let volume = PgTestVolume::new(&dsn, "no-ddl");
    let dir = studiofs_test_support::workspace_target_tempdir("production-");
    let path = dir.path().join("meta.redb");
    seed_local(&path, &volume.format_info());
    let guard = run_async(async {
        let conn = connect(&dsn).await?;
        conn.client.batch_execute("SELECT pg_advisory_lock(902202603); ALTER TABLE studiofs_schema_components DROP COLUMN checksum").await.unwrap();
        Ok(conn)
    }).unwrap();
    let engine = mount_rolling(&path, true).unwrap();
    engine.prepare_for_close().unwrap();
    drop(engine);
    run_async(async {
        assert_eq!(scalar(&guard.client, "SELECT count(*) FROM pg_attribute WHERE attrelid='studiofs_schema_components'::regclass AND attname='checksum' AND NOT attisdropped").await,0);
        guard.client.batch_execute("DROP TABLE studiofs_schema_components").await.unwrap();
        Ok(())
    }).unwrap();
    assert!(mount_rolling(&path, true).is_err());
    run_async(async {
        assert_eq!(
            scalar(
                &guard.client,
                "SELECT (to_regclass('studiofs_schema_components') IS NULL)::int::bigint"
            )
            .await,
            1
        );
        Ok(())
    })
    .unwrap();
}

#[cfg(feature = "test-successor")]
mod rolling_expansion_pg {
    use super::*;

    fn baseline(dsn: &str) -> PgTestVolume {
        let volume = PgTestVolume::new(dsn, "rolling");
        install_baseline(dsn);
        volume
    }

    fn install_baseline(dsn: &str) {
        run_async(async {
            let mut conn = connect(dsn).await?;
            let client = &mut conn.client;
            client.batch_execute("DROP TABLE IF EXISTS studiofs_successor_probe;
                DELETE FROM studiofs_schema_components WHERE component='core'").await.unwrap();
            ensure_in_tx(client, &registry(&[])).await?;
            client.batch_execute("CREATE TABLE applied (revision integer);
                CREATE FUNCTION count_core() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN INSERT INTO applied VALUES (NEW.version); RETURN NEW; END $$;
                CREATE TRIGGER count_core AFTER UPDATE ON studiofs_schema_components
                FOR EACH ROW WHEN (NEW.component='core' AND NEW.version=2) EXECUTE FUNCTION count_core();
                CREATE TABLE original_policy AS SELECT policy_epoch, write_requirement FROM volume_protocol JOIN metadata_state USING(vol)").await.unwrap();
            Ok(())
        }).unwrap();
        check(dsn, 1);
    }

    fn check(dsn: &str, version: i64) {
        run_async(async {
            let conn = connect(dsn).await?;
            let c = &conn.client;
            let core = "SELECT version::bigint FROM studiofs_schema_components WHERE component='core'";
            let probe = "SELECT (to_regclass('studiofs_successor_probe') IS NOT NULL)::int::bigint";
            let policy = "SELECT count(*) FROM original_policy JOIN
                (SELECT policy_epoch, write_requirement FROM volume_protocol JOIN metadata_state USING(vol)) now
                USING(policy_epoch,write_requirement)";
            assert_eq!(scalar(c, core).await, version);
            assert_eq!(scalar(c, probe).await, version-1);
            assert_eq!(scalar(c, "SELECT count(*) FROM applied").await, version-1);
            assert_eq!(scalar(c, policy).await, 1);
            Ok(())
        }).unwrap();
    }

    #[test]
    #[ignore = "requires STUDIOFS_TEST_PG_DSN"]
    fn unrelated_damage_prevents_expansion() {
        let dsn = pg_dsn().unwrap();
        let volume = baseline(&dsn);
        let dir = studiofs_test_support::workspace_target_tempdir("damage-");
        let path = dir.path().join("meta");
        seed_local(&path, &volume.format_info());
        execute_test_sql(&dsn, "DROP TABLE file_lock_leases".into()).unwrap();
        let error = mount_rolling(&path, true).err().unwrap();
        assert!(error.to_string().contains("file_lock_leases"));
        check(&dsn, 1);
    }

    #[test]
    #[ignore = "requires STUDIOFS_TEST_PG_DSN"]
    fn lock_timeout_is_retryable() {
        let dsn = pg_dsn().unwrap();
        let volume = baseline(&dsn);
        let dir = studiofs_test_support::workspace_target_tempdir("busy-");
        let path = dir.path().join("meta");
        seed_local(&path, &volume.format_info());
        let _guard = run_async(async {
            let conn = connect(&dsn).await?;
            conn.client
                .batch_execute("SELECT pg_advisory_lock(902202603)")
                .await
                .unwrap();
            Ok(conn)
        })
        .unwrap();
        let error = mount_rolling(&path, true).err().unwrap();
        assert!(
            matches!(error, MetaError::Timeout(ref message) if message.contains("another client is expanding the schema")),
            "{error}"
        );
        check(&dsn, 1);
    }

    #[test]
    #[ignore = "requires STUDIOFS_TEST_PG_DSN"]
    fn concurrent_mounts_apply_once() {
        let dsn = pg_dsn().unwrap();
        let volume = PgTestVolume::new(&dsn, "rolling");
        let dir = studiofs_test_support::workspace_target_tempdir("race-");
        // Keep an admitted peer alive across the baseline and expansion.
        let peer_path = dir.path().join("peer");
        seed_local(&peer_path, &volume.format_info());
        let peer = crate::open_meta_engine_for_mount(
            &peer_path,
            crate::MetaOpenOptions {
                background_poll: false,
                defer_remote_startup_probes: false,
                ..Default::default()
            },
            Arc::new(crate::MountAccess::writable_live()),
        )
        .unwrap();
        install_baseline(&dsn);
        peer.create_dir(ROOT_INO, b"before", 0, 0, 0o755).unwrap();
        peer.flush_metadata().unwrap();
        let paths = ["a", "b"].map(|name| dir.path().join(name));
        for path in &paths {
            seed_local(path, &volume.format_info());
        }
        let guard = run_async(async {
            let conn = connect(&dsn).await?;
            conn.client
                .batch_execute("SELECT pg_advisory_lock(902202603)")
                .await
                .unwrap();
            Ok(conn)
        })
        .unwrap();
        std::thread::scope(|scope| {
            // Admission may take longer than lock_timeout. Rendezvous only
            // after both mounts have passed policy, before either starts DDL.
            let barrier = Arc::new(tokio::sync::Barrier::new(2));
            let handles = paths.each_ref().map(|path| {
                let mut access = crate::MountAccess::writable_live();
                access.expansion_barrier = Some(barrier.clone());
                scope.spawn(move || {
                    let engine = crate::open_meta_engine_for_mount(
                        path,
                        crate::MetaOpenOptions {
                            background_poll: false,
                            defer_remote_startup_probes: true,
                            ..Default::default()
                        },
                        Arc::new(access),
                    )
                    .unwrap();
                    engine.prepare_for_close().unwrap();
                })
            });
            let both_waiting = run_async(async {
                let deadline = std::time::Instant::now() + Duration::from_secs(20);
                let mut both = false;
                while std::time::Instant::now() < deadline {
                    if scalar(&guard.client,"SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND objid=902202603 AND NOT granted AND database=(SELECT oid FROM pg_database WHERE datname=current_database())").await >= 2 {
                        both = true;
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                guard.client.batch_execute("SELECT pg_advisory_unlock(902202603)").await.unwrap();
                Ok(both)
            }).unwrap();
            for h in handles {
                h.join().unwrap();
            }
            check(&dsn, 2);
            assert!(both_waiting);
            peer.create_dir(ROOT_INO, b"after", 0, 0, 0o755).unwrap();
            peer.flush_metadata().unwrap();
            peer.prepare_for_close().unwrap();
        });
    }

    #[test]
    #[ignore = "requires STUDIOFS_TEST_PG_DSN"]
    fn interruption_before_and_after_commit_preserves_pending_work() {
        let dsn = pg_dsn().unwrap();
        let volume = baseline(&dsn);
        let dir = studiofs_test_support::workspace_target_tempdir("retry-");
        let path = dir.path().join("meta.redb");
        seed_local(&path, &volume.format_info());
        let local = RedbMetaEngine::open(&path).unwrap();
        local.create_dir(ROOT_INO, b"pending", 0, 0, 0o755).unwrap();
        let seq = local.get_counter(NEXT_EVENT_SEQ).unwrap();
        let pending = local.read_events_range(0, seq).unwrap();
        drop(local);
        execute_test_sql(
            &dsn,
            "ALTER TABLE applied ADD CONSTRAINT interrupt CHECK (revision < 2)".into(),
        )
        .unwrap();
        let error = mount_rolling(&path, true)
            .err()
            .expect("failed marker must abort the mount");
        assert!(error.to_string().contains("mupdate <volume> --dry-run"));
        check(&dsn, 1);
        let local = RedbMetaEngine::open(&path).unwrap();
        assert_eq!(local.read_events_range(0, seq).unwrap(), pending);
        drop(local);
        execute_test_sql(&dsn, "ALTER TABLE applied DROP CONSTRAINT interrupt".into()).unwrap();
        // Interrupt the mount after the schema commit, before it can return
        // a handle. A non-deferred mount next reserves its first client slot.
        execute_test_sql(
            &dsn,
            "ALTER TABLE counters ADD CONSTRAINT interrupt_slot CHECK (false) NOT VALID".into(),
        )
        .unwrap();
        let interrupted = crate::open_meta_engine_for_mount(
            &path,
            crate::MetaOpenOptions {
                background_poll: false,
                ..Default::default()
            },
            Arc::new(crate::MountAccess::writable_live()),
        );
        assert!(interrupted.is_err());
        check(&dsn, 2);
        let local = RedbMetaEngine::open(&path).unwrap();
        assert_eq!(local.read_events_range(0, seq).unwrap(), pending);
        drop(local);
        execute_test_sql(
            &dsn,
            "ALTER TABLE counters DROP CONSTRAINT interrupt_slot".into(),
        )
        .unwrap();
        let engine = mount_rolling(&path, true).unwrap();
        engine.lookup(ROOT_INO, b"pending").unwrap();
        engine.prepare_for_close().unwrap();
        check(&dsn, 2);
    }

    #[test]
    #[ignore = "requires STUDIOFS_TEST_PG_DSN"]
    fn drift_refuses_ddl_and_newer_additive_core_remains_mountable() {
        let dsn = pg_dsn().unwrap();
        let volume = baseline(&dsn);
        let dir = studiofs_test_support::workspace_target_tempdir("drift-");
        let path = dir.path().join("meta.redb");
        seed_local(&path, &volume.format_info());
        execute_test_sql(
            &dsn,
            "UPDATE studiofs_schema_components SET checksum=NULL WHERE component='core'".into(),
        )
        .unwrap();
        assert!(matches!(
            mount_rolling(&path, true),
            Err(MetaError::RepairRequired(_))
        ));
        check(&dsn, 1);
        execute_test_sql(
            &dsn,
            "CREATE TABLE studiofs_successor_probe(vol bigint); UPDATE studiofs_schema_components SET version=3 WHERE component='core'".into(),
        )
        .unwrap();
        mount_rolling(&path, true)
            .unwrap()
            .prepare_for_close()
            .unwrap();
        run_async(async {
            let conn = connect(&dsn).await?;
            assert_eq!(
                scalar(
                    &conn.client,
                    "SELECT version::bigint FROM studiofs_schema_components WHERE component='core'"
                )
                .await,
                3
            );
            Ok(())
        })
        .unwrap();
    }

    #[test]
    #[ignore = "requires STUDIOFS_TEST_PG_DSN"]
    fn no_expansion_on_refusal_or_read_only() {
        let dsn = pg_dsn().unwrap();
        let volume = baseline(&dsn);
        let dir = studiofs_test_support::workspace_target_tempdir("refuse-");
        let path = dir.path().join("meta.redb");
        seed_local(&path, &volume.format_info());
        assert!(mount_rolling(&path, false).is_err());
        check(&dsn, 1);
        let mut policy = crate::volume_protocol::VolumeProtocol::baseline();
        let cap = "metadata.future.v1".to_owned();
        policy
            .requirements
            .features
            .insert(cap.clone(), crate::volume_protocol::FeatureState::Required);
        policy.requirements.write.insert(cap);
        run_async(async {
            let conn = connect(&dsn).await?;
            conn.client
                .execute(
                    "UPDATE volume_protocol SET requirements=$1::text::jsonb",
                    &[&policy.encode_requirements().unwrap()],
                )
                .await
                .unwrap();
            Ok(())
        })
        .unwrap();
        assert!(mount_rolling(&path, true).is_err());
        check(&dsn, 1);
        volume.update_uuid("other");
        assert!(matches!(
            mount_rolling(&path, true),
            Err(MetaError::UuidMismatch { .. })
        ));
        check(&dsn, 1);
    }
}
