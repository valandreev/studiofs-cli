//! SFS-1033 PostgreSQL baseline failure-injection and degraded-mode characterization tests.

use super::*;
use std::net::{Ipv4Addr, TcpListener};

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn pg_startup_degraded_mode_serves_local_writes_and_recovers_on_reopen() {
    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required");
    let volume = PgTestVolume::new(&dsn, "pg-degraded-startup-recover");
    let live_info = volume.format_info();

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    seed_local(&db_a, &live_info);
    seed_local(&db_b, &live_info);

    // Bootstrap client A online once so it holds valid allocator headroom and a client slot.
    {
        let a_init = PgMetaEngine::open_with_options(
            &db_a,
            PgOpenOptions {
                background_poll: false,
                ..Default::default()
            },
        )
        .expect("initial online open of client A");
        a_init
            .create_dir(ROOT_INO, b"online-before-outage", 0, 0, 0o755)
            .expect("create initial dir");
        a_init.flush_metadata().expect("flush initial dir");
        a_init.prepare_for_close().expect("close initial A");
    }

    // Point client A at a closed loopback port to simulate PG unavailable at startup.
    let closed_addr = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .and_then(|listener| listener.local_addr())
        .expect("allocate and release loopback port");
    let offline_dsn = format!("postgres://{closed_addr}/studiofs");
    let offline_info = format_info(&volume.name, &volume.uuid, &offline_dsn, volume.volume_id);
    {
        let local = RedbMetaEngine::open(&db_a).expect("open local redb to rewrite dsn");
        local
            .set_format_info(&offline_info)
            .expect("set unreachable postgres_url");
    }

    {
        let a_offline = PgMetaEngine::open_with_options(
            &db_a,
            PgOpenOptions {
                background_poll: false,
                ..Default::default()
            },
        )
        .expect("client A should open in local-first degraded mode when PG is unreachable");

        let progress = a_offline.metadata_coherence_progress();
        let sync_diag = a_offline.pg_sync_diagnostics();
        assert!(
            a_offline
                .remote_transport_unavailable
                .load(Ordering::Acquire),
            "degraded startup must mark remote_transport_unavailable; progress={progress:?}; sync_diag={sync_diag:?}"
        );
        assert!(
            progress.remote_head_version.is_none(),
            "degraded startup must not report an observed remote head version; progress={progress:?}"
        );
        assert!(
            sync_diag.write_authority,
            "degraded startup with persisted slot and allocator headroom must grant offline write authority; sync_diag={sync_diag:?}"
        );
        assert!(
            a_offline.lookup(ROOT_INO, b"online-before-outage").is_ok(),
            "existing local state must remain readable in degraded mode"
        );
        a_offline
            .create_dir(ROOT_INO, b"created-while-offline", 0, 0, 0o755)
            .expect("local write must succeed in degraded mode");
        let flush_err = a_offline
            .flush_metadata()
            .expect_err("flush must fail while PostgreSQL is unreachable");
        assert!(
            flush_err.is_reachability_error(),
            "expected reachability error while PG is unreachable, got: {flush_err:?}"
        );
        assert!(
            !a_offline.metadata_coherence_progress().source_connected,
            "reachability error on flush must mark metadata source disconnected"
        );
        assert!(
            a_offline.lookup(ROOT_INO, b"created-while-offline").is_ok(),
            "failed remote flush must preserve local entry"
        );
        a_offline.prepare_for_close().expect("close offline A");
    }

    // Restore live PostgreSQL DSN and verify offline writes publish and converge to peer B.
    {
        let local = RedbMetaEngine::open(&db_a).expect("open local redb to restore dsn");
        local
            .set_format_info(&live_info)
            .expect("restore live postgres_url");
    }

    let a_recovered = PgMetaEngine::open_with_options(
        &db_a,
        PgOpenOptions {
            background_poll: false,
            ..Default::default()
        },
    )
    .expect("reopen client A against live PostgreSQL");
    a_recovered
        .flush_metadata()
        .expect("flush offline-created entry after PG returns");

    let b = PgMetaEngine::open_with_options(
        &db_b,
        PgOpenOptions {
            background_poll: false,
            ..Default::default()
        },
    )
    .expect("open peer B");
    assert!(
        wait_visible(
            &b,
            ROOT_INO,
            b"created-while-offline",
            Duration::from_secs(10)
        ),
        "peer B should observe entry created during client A's degraded startup once PG returns"
    );
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn pg_connection_loss_recovers_pooled_publish_and_sync() {
    let base_dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required");
    let schema = IsolatedPgSchema::new(&base_dsn);
    // Tag this test's connections so termination never reaches backends owned by
    // concurrently running tests that share the database.
    let application_name = format!("sfs1033_conn_loss_{}", std::process::id());
    let dsn = with_application_name(schema.dsn(), &application_name);
    let volume = PgTestVolume::new(&dsn, "pg-conn-loss-recovery");
    let info = volume.format_info();

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open_with_options(
        &db_a,
        PgOpenOptions {
            background_poll: false,
            ..Default::default()
        },
    )
    .expect("open a");
    let b = PgMetaEngine::open_with_options(
        &db_b,
        PgOpenOptions {
            background_poll: false,
            ..Default::default()
        },
    )
    .expect("open b");

    // Warm pooled connections on both clients.
    a.create_dir(ROOT_INO, b"before-conn-drop", 0, 0, 0o755)
        .expect("create before-conn-drop");
    a.flush_metadata().expect("flush before-conn-drop");
    assert!(
        wait_visible(&b, ROOT_INO, b"before-conn-drop", Duration::from_secs(10)),
        "peer b should see initial entry before connection termination"
    );

    // Terminate this test's tagged client backends to simulate abrupt connection loss.
    let terminated = run_async(async {
        let (client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
            .await
            .map_err(|e| MetaError::Storage(format!("postgres connect failed: {}", pg_err(e))))?;
        let conn_task = tokio::spawn(async move {
            let _ = connection.await;
        });
        let rows = client
            .query(
                "SELECT pg_terminate_backend(pid) \
                 FROM pg_stat_activity \
                 WHERE datname = current_database() \
                   AND backend_type = 'client backend' \
                   AND application_name = $1 \
                   AND pid <> pg_backend_pid()",
                &[&application_name],
            )
            .await
            .map_err(|e| MetaError::Storage(format!("terminate backends failed: {}", pg_err(e))))?;
        conn_task.abort();
        Ok::<usize, MetaError>(rows.len())
    })
    .expect("terminate pooled backends");
    assert!(
        terminated >= 1,
        "expected at least one pooled backend to be terminated"
    );

    a.create_dir(ROOT_INO, b"after-conn-drop", 0, 0, 0o755)
        .expect("create after-conn-drop");
    // The first operation after a server-side disconnect may either succeed on a fresh
    // connection or fail once while discarding the broken pooled client; a subsequent
    // retry must succeed cleanly.
    if a.flush_metadata().is_err() {
        a.flush_metadata()
            .expect("retry flush after pooled connection drop must succeed");
    }

    assert!(
        wait_visible(&b, ROOT_INO, b"after-conn-drop", Duration::from_secs(10)),
        "peer b should recover pooled connection and observe entry published after connection loss"
    );
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn pg_aborted_publish_transaction_preserves_cursor_and_retries_cleanly() {
    let base_dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required");
    let schema = IsolatedPgSchema::new(&base_dsn);
    let dsn = schema.dsn().to_owned();
    let volume = PgTestVolume::new(&dsn, "pg-aborted-tx-retry");
    let info = volume.format_info();

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open_with_options(
        &db_a,
        PgOpenOptions {
            background_poll: false,
            ..Default::default()
        },
    )
    .expect("open a");
    let b = PgMetaEngine::open_with_options(
        &db_b,
        PgOpenOptions {
            background_poll: false,
            ..Default::default()
        },
    )
    .expect("open b");

    let version_before = a.local_version.load(Ordering::SeqCst);
    let flushed_before = a.flushed_event_seq.load(Ordering::SeqCst);

    // Inject a PostgreSQL-side trigger that aborts event_log inserts for this volume.
    execute_test_sql(
        &dsn,
        format!(
            "CREATE OR REPLACE FUNCTION sfs1033_abort_publish() RETURNS trigger AS $$ \
             BEGIN \
                 IF NEW.vol = {} THEN \
                     RAISE EXCEPTION 'sfs1033 injected serialization abort' USING ERRCODE = '40001'; \
                 END IF; \
                 RETURN NEW; \
             END; \
             $$ LANGUAGE plpgsql; \
             CREATE TRIGGER sfs1033_abort_publish_trigger \
                 BEFORE INSERT ON event_log \
                 FOR EACH ROW EXECUTE FUNCTION sfs1033_abort_publish();",
            volume.volume_id
        ),
    )
    .expect("install abort trigger");

    a.create_dir(ROOT_INO, b"after-tx-abort", 0, 0, 0o755)
        .expect("create dir before aborted publish");
    let abort_err = a
        .flush_metadata()
        .expect_err("flush must fail when PostgreSQL aborts the publish transaction");
    assert!(
        !matches!(abort_err, MetaError::EntryNotFound { .. }),
        "unexpected error variant for aborted publish: {abort_err:?}"
    );
    assert_eq!(
        a.local_version.load(Ordering::SeqCst),
        version_before,
        "aborted publish transaction must not advance local_version"
    );
    assert_eq!(
        a.flushed_event_seq.load(Ordering::SeqCst),
        flushed_before,
        "aborted publish transaction must not advance flushed_event_seq"
    );

    let event_count_after_abort = run_async(async {
        let (client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
            .await
            .map_err(|e| MetaError::Storage(format!("postgres connect failed: {}", pg_err(e))))?;
        let conn_task = tokio::spawn(async move {
            let _ = connection.await;
        });
        let row = client
            .query_one(
                "SELECT COUNT(*) FROM event_log WHERE vol = $1",
                &[&volume.volume_id],
            )
            .await
            .map_err(|e| MetaError::Storage(format!("count event_log failed: {}", pg_err(e))))?;
        conn_task.abort();
        Ok::<i64, MetaError>(row.get(0))
    })
    .expect("count event_log rows after abort");
    assert_eq!(
        event_count_after_abort, 0,
        "rolled-back publish transaction must leave zero partial rows in event_log"
    );

    // Remove the fault trigger and verify retry publishes cleanly and converges to peer B.
    execute_test_sql(
        &dsn,
        "DROP TRIGGER sfs1033_abort_publish_trigger ON event_log; \
         DROP FUNCTION sfs1033_abort_publish();"
            .to_string(),
    )
    .expect("remove abort trigger");

    a.flush_metadata()
        .expect("retry flush after clearing abort trigger must succeed");
    assert!(
        a.local_version.load(Ordering::SeqCst) > version_before,
        "successful retry must advance local_version"
    );
    assert!(
        wait_visible(&b, ROOT_INO, b"after-tx-abort", Duration::from_secs(10)),
        "peer B must observe entry after aborted publish retries cleanly"
    );
}

fn with_application_name(dsn: &str, application_name: &str) -> String {
    if dsn.starts_with("postgres://") || dsn.starts_with("postgresql://") {
        let separator = if dsn.contains('?') { '&' } else { '?' };
        format!("{dsn}{separator}application_name={application_name}")
    } else {
        format!("{dsn} application_name={application_name}")
    }
}
