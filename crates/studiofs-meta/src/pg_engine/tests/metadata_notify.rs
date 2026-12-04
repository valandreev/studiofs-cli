use super::*;

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_sync_metadata_between_clients() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-sync");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    a.create_dir(ROOT_INO, b"shared", 0, 0, 0o755)
        .expect("create dir on a");
    a.flush_metadata().expect("flush a");
    assert!(
        wait_visible(&b, ROOT_INO, b"shared", Duration::from_secs(10)),
        "shared dir should become visible on b"
    );
    let entry = b.lookup(ROOT_INO, b"shared").expect("lookup on b");
    assert!(entry.ino > 0);
    assert_eq!(entry.kind, FileType::Directory);
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_metadata_notify_listener_wakes_remote_sync_without_poll() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let _poll_guard = set_test_env("STUDIOFS_PG_SYNC_POLL_SECS", "3600");

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-metadata-notify-sync");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let channel = PgMetaEngine::metadata_notify_channel(volume.volume_id);
    let readiness_received = wait_until(Duration::from_secs(10), || {
        if b.metadata_invalidation_diagnostics().notifications_received > 0 {
            true
        } else {
            send_pg_notify(&dsn, &channel, "ready");
            false
        }
    });
    let readiness_diagnostics = b.metadata_invalidation_diagnostics();
    let (readiness_listener_started, readiness_listener_finished) = b
        .background_workers
        .handle_status(PgBackgroundWorker::MetadataNotify);
    assert!(
        readiness_received,
        "metadata notify listener should receive a readiness notification before the metadata assertion; diagnostics={readiness_diagnostics:?}; listener_started={readiness_listener_started}; listener_finished={readiness_listener_finished}"
    );

    a.create_dir(ROOT_INO, b"notify-sync", 0, 0, 0o755)
        .expect("create dir on a");
    a.flush_metadata().expect("flush a");

    let visible = wait_until(Duration::from_secs(10), || {
        b.lookup(ROOT_INO, b"notify-sync").is_ok()
    });
    let diagnostics = b.metadata_invalidation_diagnostics();
    let (listener_started, listener_finished) = b
        .background_workers
        .handle_status(PgBackgroundWorker::MetadataNotify);
    assert!(
        visible,
        "metadata NOTIFY should wake the remote peer without waiting for the long fallback poll; diagnostics={diagnostics:?}; listener_started={listener_started}; listener_finished={listener_finished}"
    );
    assert!(
        diagnostics.notifications_received > 0,
        "peer should count the metadata notification that woke sync"
    );
    assert!(
        diagnostics.last_successful_sync_unix_ms.is_some(),
        "peer should record the successful NOTIFY-driven metadata sync"
    );
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_metadata_notify_listener_start_syncs_missed_change() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let _poll_guard = set_test_env("STUDIOFS_PG_SYNC_POLL_SECS", "3600");

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-metadata-notify-missed");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open_with_options(
        &db_b,
        PgOpenOptions {
            background_poll: false,
            ..Default::default()
        },
    )
    .expect("open b without listener");

    a.create_dir(ROOT_INO, b"missed-notify", 0, 0, 0o755)
        .expect("create dir on a");
    a.flush_metadata().expect("flush a");
    assert!(
        b.lookup(ROOT_INO, b"missed-notify").is_err(),
        "peer with listener disabled should not see the change before a sync"
    );

    b.ensure_metadata_notify_listener_started()
        .expect("start metadata notify listener");

    assert!(
        wait_until(Duration::from_secs(10), || b
            .lookup(ROOT_INO, b"missed-notify")
            .is_ok()),
        "listener startup should force an immediate sync for missed notifications"
    );
    assert!(
        wait_until(Duration::from_secs(10), || b
            .metadata_invalidation_diagnostics()
            .last_successful_sync_unix_ms
            .is_some()),
        "forced reconnect/start sync should update metadata sync diagnostics; diagnostics={:?}",
        b.metadata_invalidation_diagnostics()
    );
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_metadata_notify_listener_releases_engine_after_drop() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let _poll_guard = set_test_env("STUDIOFS_PG_SYNC_POLL_SECS", "3600");

    let dir = studiofs_test_support::workspace_target_tempdir("test-");
    let db = dir.path().join("meta.redb");
    let volume = PgTestVolume::new(&dsn, "pg-metadata-notify-drop");
    let info = volume.format_info();
    seed_local(&db, &info);

    let engine = PgMetaEngine::open(&db).expect("open engine");
    let channel = PgMetaEngine::metadata_notify_channel(volume.volume_id);
    assert!(
        wait_until(Duration::from_secs(10), || {
            if engine
                .metadata_invalidation_diagnostics()
                .notifications_received
                > 0
            {
                true
            } else {
                send_pg_notify(&dsn, &channel, "ready");
                false
            }
        }),
        "metadata notify listener should receive a readiness notification"
    );

    let weak = Arc::downgrade(&engine);
    drop(engine);

    assert!(
        wait_until(Duration::from_secs(3), || weak.upgrade().is_none()),
        "metadata notify listener must not keep PgMetaEngine alive after the last external Arc drops"
    );
}

fn wait_for_metadata_listener(dsn: &str, channel: &str, engine: &PgMetaEngine) {
    let listen_query = format!("LISTEN {channel}");
    assert!(
        wait_until(Duration::from_secs(10), || {
            run_async(with_pg_test_client(dsn, |client| {
                let listen_query = &listen_query;
                async move {
                    client
                        .query_one(
                            "SELECT EXISTS (SELECT FROM pg_stat_activity \
                             WHERE datname = current_database() AND state = 'idle' AND query = $1)",
                            &[listen_query],
                        )
                        .await
                        .map(|row| row.get(0))
                        .map_err(|e| MetaError::Storage(pg_err(e)))
                }
            }))
            .expect("check LISTEN backend readiness")
        }),
        "metadata listener should finish LISTEN for {channel}"
    );

    // Send one probe so no leftover readiness notification can count as publication.
    // The listener counts a NOTIFY before running its sync, so also wait for that
    // probe-triggered sync to finish: otherwise it could import a later publication
    // and mask whether the publication's own NOTIFY drove catch-up.
    let diagnostics = engine.metadata_invalidation_diagnostics();
    let before = diagnostics.notifications_received;
    let last_sync_before = diagnostics.last_successful_sync_unix_ms.unwrap_or(0);
    // Ensure any sync that completes after the probe records a strictly later timestamp.
    assert!(
        wait_until(Duration::from_secs(1), || {
            PgMetaEngine::now_millis() > last_sync_before
        }),
        "wall clock must advance past the last recorded metadata sync"
    );
    send_pg_notify(dsn, channel, "ready");
    assert!(
        wait_until(Duration::from_secs(10), || {
            let diagnostics = engine.metadata_invalidation_diagnostics();
            diagnostics.notifications_received > before
                && diagnostics
                    .last_successful_sync_unix_ms
                    .is_some_and(|last_sync| last_sync > last_sync_before)
        }),
        "metadata listener should consume its readiness probe and finish its sync for {channel}; diagnostics={:?}",
        engine.metadata_invalidation_diagnostics()
    );
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_metadata_notify_reconnects_after_backend_termination_and_catches_up() {
    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required");

    let _poll_guard = set_test_env("STUDIOFS_PG_SYNC_POLL_SECS", "3600");

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-metadata-notify-reconnect");
    let info = volume.format_info();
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
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let channel = PgMetaEngine::metadata_notify_channel(volume.volume_id);
    wait_for_metadata_listener(&dsn, &channel, &b);

    let reconnects_before = b.metadata_invalidation_diagnostics().listener_reconnects;
    let listen_query = format!("LISTEN {channel}");
    let terminated = run_async(with_pg_test_client(&dsn, |client| async move {
        let rows = client
            .query(
                "SELECT pid, pg_terminate_backend(pid) \
                 FROM pg_stat_activity \
                 WHERE datname = current_database() \
                   AND pid <> pg_backend_pid() \
                   AND query = $1",
                &[&listen_query],
            )
            .await
            .map_err(|e| {
                MetaError::Storage(format!("terminate LISTEN backend failed: {}", pg_err(e)))
            })?;
        Ok(rows)
    }))
    .expect("terminate LISTEN backend");
    assert_pg_backend_termination(&dsn, terminated);

    assert!(
        wait_until(Duration::from_secs(10), || {
            b.metadata_invalidation_diagnostics().listener_reconnects > reconnects_before
        }),
        "metadata notify listener should record a reconnect after backend termination; diagnostics={:?}",
        b.metadata_invalidation_diagnostics()
    );

    wait_for_metadata_listener(&dsn, &channel, &b);
    let notifications_before = b.metadata_invalidation_diagnostics().notifications_received;
    a.create_dir(ROOT_INO, b"after-notify-reconnect", 0, 0, 0o755)
        .expect("create dir on a");
    a.flush_metadata().expect("flush a");

    assert!(
        wait_until(Duration::from_secs(10), || {
            b.metadata_invalidation_diagnostics().notifications_received > notifications_before
                && b.lookup(ROOT_INO, b"after-notify-reconnect").is_ok()
        }),
        "reconnected notify listener should wake remote sync without waiting for fallback poll; diagnostics={:?}",
        b.metadata_invalidation_diagnostics()
    );
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_fallback_poll_discovers_remote_change_without_notify() {
    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required");

    let _poll_guard = set_test_env("STUDIOFS_PG_SYNC_POLL_SECS", "1");

    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-metadata-poll-fallback");
    let info = volume.format_info();
    seed_local(&db_b, &info);

    let b = PgMetaEngine::open(&db_b).expect("open b");
    assert!(
        wait_until(Duration::from_secs(10), || {
            b.metadata_invalidation_diagnostics()
                .last_successful_sync_unix_ms
                .is_some()
        }),
        "peer b should complete initial startup sync before injecting a silent remote batch"
    );

    let poll_discoveries_before = b
        .metadata_invalidation_diagnostics()
        .fallback_poll_discoveries;
    let notifications_before = b.metadata_invalidation_diagnostics().notifications_received;

    // Insert a foreign event batch directly into PostgreSQL WITHOUT issuing pg_notify,
    // simulating a missed/dropped notification so discovery must happen via fallback poll.
    let new_ino = ROOT_INO + 5_000;
    let dir_attr = InodeAttr::new_dir(new_ino, ROOT_INO, 0, 0, 0o755);
    let silent_events = vec![
        MetaEvent::SetAttr { attr: dir_attr },
        MetaEvent::AddEntry {
            parent: ROOT_INO,
            name: b"poll-fallback-dir".to_vec(),
            entry: DirEntryValue {
                ino: new_ino,
                kind: FileType::Directory,
            },
        },
    ];
    let volume_id = volume.volume_id;
    run_async(with_pg_test_client(&dsn, |mut client| async move {
        // Bump the head and insert its rows in one transaction so the peer never
        // observes a head version whose batch is not yet committed.
        let tx = client
            .transaction()
            .await
            .map_err(|e| MetaError::Storage(format!("begin silent batch: {}", pg_err(e))))?;
        let row = tx
            .query_one(
                "UPDATE metadata_state SET version = version + 1 WHERE vol = $1 RETURNING version",
                &[&volume_id],
            )
            .await
            .map_err(|e| {
                MetaError::Storage(format!("bump metadata_state version: {}", pg_err(e)))
            })?;
        let next_version: i64 = row.get(0);
        insert_encoded_event_rows(
            &tx,
            volume_id,
            next_version,
            "silent-peer-no-notify",
            &silent_events,
        )
        .await?;
        tx.commit()
            .await
            .map_err(|e| MetaError::Storage(format!("commit silent batch: {}", pg_err(e))))?;
        Ok(())
    }))
    .expect("insert silent remote event batch without pg_notify");

    assert!(
        wait_until(Duration::from_secs(10), || {
            b.lookup(ROOT_INO, b"poll-fallback-dir").is_ok()
                && b.metadata_invalidation_diagnostics()
                    .fallback_poll_discoveries
                    > poll_discoveries_before
        }),
        "fallback poll should discover remote change when no NOTIFY is delivered; diagnostics={:?}",
        b.metadata_invalidation_diagnostics()
    );
    assert_eq!(
        b.metadata_invalidation_diagnostics().notifications_received,
        notifications_before,
        "silent remote insert must not have been discovered via LISTEN/NOTIFY"
    );
}

#[test]
fn metadata_notify_channel_is_distinct_from_lock_notify_channel() {
    assert_eq!(
        PgMetaEngine::metadata_notify_channel(7),
        "studiofs_meta_vol_7"
    );
    assert_ne!(
        PgMetaEngine::metadata_notify_channel(7),
        PgMetaEngine::lock_notify_channel(7),
        "metadata invalidation and lock lease wakeups must stay on separate PG channels"
    );
}
