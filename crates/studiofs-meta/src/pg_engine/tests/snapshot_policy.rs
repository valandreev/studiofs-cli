use super::*;

use crate::snapshot::{
    SnapshotArtifactDescriptor, SnapshotCreationLease, SnapshotCreationState, SnapshotDailyPolicy,
    SnapshotLifecycle, SnapshotOrigin, SnapshotPolicyEvaluation, SnapshotRetention, SnapshotSha256,
    SnapshotVolumeContext,
};
use crate::snapshot_ports::{
    SnapshotJobClaim, SnapshotJobStore, SnapshotPayloadProof, SnapshotPolicyEvaluatorId,
    SnapshotPolicyStore, SnapshotWorkerId,
};
use jiff::{
    Timestamp,
    civil::{Date, Time},
};

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn policy_set_load_cancel_uses_generation_cas() {
    let Some(dsn) = pg_dsn() else {
        return;
    };
    let volume = PgTestVolume::new(&dsn, "snapshot-policy");
    let dir = studiofs_test_support::workspace_target_tempdir("test-");
    let db_path = dir.path().join("meta.redb");
    let info = volume.format_info();
    seed_local(&db_path, &info);
    let engine = PgMetaEngine::open_with_options(
        &db_path,
        PgOpenOptions {
            background_poll: false,
            ..Default::default()
        },
    )
    .expect("open postgres engine");
    let policy = SnapshotDailyPolicy::new(
        Time::new(2, 30, 0, 0).expect("valid policy time"),
        "UTC",
        Duration::from_secs(3600),
    )
    .expect("valid policy");

    run_async(async {
        let first = SnapshotPolicyStore::set_policy(&*engine, &policy, None)
            .await
            .expect("set policy");
        assert_eq!(first.generation, 1);
        assert_eq!(
            SnapshotPolicyStore::load_policy(&*engine)
                .await
                .expect("load policy")
                .expect("active policy"),
            first
        );

        let (client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
            .await
            .expect("connect to seed completion watermark");
        let connection_task = tokio::spawn(connection);
        client
            .execute(
                "UPDATE snapshot_policies SET latest_completed_slot = clock_timestamp() WHERE vol = $1",
                &[&volume.volume_id],
            )
            .await
            .expect("seed completion watermark");
        connection_task.abort();

        let discarded = engine.command_pool_stats().discarded;
        let stale = SnapshotPolicyStore::set_policy(&*engine, &policy, Some(99))
            .await.expect_err("stale generation must reject policy replacement");
        assert!(stale.to_string().contains("stale_policy_generation"));
        assert_eq!(engine.command_pool_stats().discarded, discarded);

        let stale = SnapshotPolicyStore::cancel_policy(&*engine, 99)
            .await
            .expect_err("stale generation must be rejected");
        assert!(stale.to_string().contains("stale_policy_generation"));

        assert_eq!(engine.command_pool_stats().discarded, discarded);
        SnapshotPolicyStore::cancel_policy(&*engine, first.generation)
            .await
            .expect("cancel policy");
        assert!(
            SnapshotPolicyStore::load_policy(&*engine)
                .await
                .expect("load canceled policy")
                .is_none()
        );

        let second = SnapshotPolicyStore::set_policy(&*engine, &policy, Some(1))
            .await
            .expect("re-enable policy");
        assert_eq!(second.generation, 2);

        let (client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
            .await
            .expect("connect to inspect completion watermark");
        let connection_task = tokio::spawn(connection);
        let latest_completed: Option<Timestamp> = client
            .query_one(
                "SELECT latest_completed_slot FROM snapshot_policies WHERE vol = $1",
                &[&volume.volume_id],
            )
            .await
            .expect("load completion watermark")
            .get(0);
        connection_task.abort();
        assert!(latest_completed.is_none());
        Ok(())
    })
    .expect("policy control plane");
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn concurrent_initial_policy_sets_allocate_distinct_generations() {
    let Some(dsn) = pg_dsn() else {
        return;
    };
    let volume = PgTestVolume::new(&dsn, "snapshot-policy-race");
    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_path_a = dir_a.path().join("meta-a.redb");
    let db_path_b = dir_b.path().join("meta-b.redb");
    let info = volume.format_info();
    seed_local(&db_path_a, &info);
    seed_local(&db_path_b, &info);
    let engine_a = PgMetaEngine::open_with_options(
        &db_path_a,
        PgOpenOptions {
            background_poll: false,
            ..Default::default()
        },
    )
    .expect("open first postgres engine");
    let engine_b = PgMetaEngine::open_with_options(
        &db_path_b,
        PgOpenOptions {
            background_poll: false,
            ..Default::default()
        },
    )
    .expect("open second postgres engine");
    let policy = SnapshotDailyPolicy::new(
        Time::new(2, 30, 0, 0).expect("valid policy time"),
        "UTC",
        Duration::from_secs(3600),
    )
    .expect("valid policy");

    run_async(async {
        let (first, second) = tokio::join!(
            SnapshotPolicyStore::set_policy(&*engine_a, &policy, None),
            SnapshotPolicyStore::set_policy(&*engine_b, &policy, None),
        );
        let mut generations = [
            first.expect("first concurrent policy set").generation,
            second.expect("second concurrent policy set").generation,
        ];
        generations.sort_unstable();
        assert_eq!(generations, [1, 2]);
        Ok(())
    })
    .expect("concurrent policy control plane");
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn policy_slot_claim_and_job_insert_are_one_transaction() {
    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required");
    let volume = PgTestVolume::new(&dsn, "snapshot-policy-slot");
    let dir = studiofs_test_support::workspace_target_tempdir("test-");
    let db_path = dir.path().join("meta.redb");
    let info = volume.format_info();
    seed_local(&db_path, &info);
    let engine = PgMetaEngine::open_with_options(
        &db_path,
        PgOpenOptions {
            background_poll: false,
            ..Default::default()
        },
    )
    .expect("open postgres engine");
    let context = SnapshotVolumeContext::new(volume.volume_id, &volume.name, &volume.uuid)
        .expect("verified snapshot context");
    let policy = SnapshotDailyPolicy::new(
        Time::new(2, 30, 0, 0).expect("valid policy time"),
        "UTC",
        Duration::from_secs(3600),
    )
    .expect("valid policy");
    let evaluator =
        SnapshotPolicyEvaluatorId::new("policy-evaluator-a").expect("valid evaluator identity");
    let now = "2027-03-14T12:00:00Z".parse::<Timestamp>().unwrap();

    run_async(async {
        SnapshotPolicyStore::set_policy(&*engine, &policy, None)
            .await
            .expect("set policy");
        let lease = SnapshotPolicyStore::claim_evaluator_lease(
            &*engine,
            &context,
            &evaluator,
            Duration::from_secs(60),
        )
        .await
        .expect("claim evaluator lease");
        let (client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
            .await
            .expect("connect to expire evaluator lease");
        let connection_task = tokio::spawn(connection);
        client
            .execute(
                "UPDATE snapshot_policy_evaluator_leases SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE vol = $1",
                &[&volume.volume_id],
            )
            .await
            .expect("expire evaluator lease");
        let reclaimed = SnapshotPolicyStore::claim_evaluator_lease(
            &*engine,
            &context,
            &evaluator,
            Duration::from_secs(60),
        )
        .await
        .expect("reclaim expired evaluator lease");
        assert!(reclaimed.fencing_token > lease.fencing_token);
        let other = SnapshotPolicyEvaluatorId::new("policy-evaluator-b").unwrap();
        let discarded = engine.command_pool_stats().discarded;
        for error in [
            SnapshotPolicyStore::claim_evaluator_lease(&*engine, &context, &other, Duration::from_secs(60)).await.unwrap_err(),
            SnapshotPolicyStore::renew_evaluator_lease(&*engine, &lease, Duration::from_secs(60)).await.unwrap_err(),
            SnapshotPolicyStore::evaluate_due_slot(&*engine, &context, &lease, now).await.unwrap_err(),
            SnapshotPolicyStore::release_evaluator_lease(&*engine, &lease).await.unwrap_err(),
        ] {
            assert!(error.to_string().contains("stale_evaluator_lease"), "{error}");
        }
        assert_eq!(engine.command_pool_stats().discarded, discarded);
        // A previous evaluator saw a gap at yesterday's local time.
        client.execute(
            "INSERT INTO snapshot_policy_slots (vol, generation, local_date, daily_at, slot_kind) VALUES ($1, 1, '2027-03-13', '02:30', 'skipped_dst_gap')",
            &[&volume.volume_id],
        ).await.unwrap();
        let yesterday = now - jiff::SignedDuration::from_hours(24);
        let settled = SnapshotPolicyStore::evaluate_due_slot(&*engine, &context, &reclaimed, yesterday)
            .await.expect("respect the recorded skip");
        assert_eq!(settled, SnapshotPolicyEvaluation::SkippedDstGap {
            next_wake_at: yesterday + jiff::SignedDuration::from_secs(30),
        });

        let first = SnapshotPolicyStore::evaluate_due_slot(&*engine, &context, &reclaimed, now)
            .await
            .expect("evaluate due slot");
        assert!(matches!(first, SnapshotPolicyEvaluation::Created { .. }));

        let second = SnapshotPolicyStore::evaluate_due_slot(
            &*engine,
            &context,
            &reclaimed,
            now + jiff::SignedDuration::from_mins(1),
        )
        .await
        .expect("follow existing due slot");
        assert!(matches!(second, SnapshotPolicyEvaluation::Followed { .. }));

        assert_eq!(client.execute("DELETE FROM metadata_state WHERE vol = $1", &[&volume.volume_id]).await.unwrap(), 1);
        let error = SnapshotPolicyStore::evaluate_due_slot(
            &*engine,
            &context,
            &reclaimed,
            now + jiff::SignedDuration::from_hours(24),
        )
        .await
        .expect_err("reject a due slot without a checkpoint");
        assert_eq!(
            error,
            crate::snapshot_ports::SnapshotPortError::from_backend("evaluate snapshot policy slot", ""),
        );
        assert_eq!(engine.command_pool_stats().discarded, discarded);
        assert_eq!(client.query_one("SELECT count(*) FROM snapshot_policy_slots WHERE vol = $1", &[&volume.volume_id]).await.unwrap().get::<_, i64>(0), 2);

        client.execute(
            "UPDATE snapshot_policy_slots SET slot_kind = 'due', due_at = $2 WHERE vol = $1 AND slot_kind = 'skipped_dst_gap'",
            &[&volume.volume_id, &yesterday],
        ).await.unwrap();
        SnapshotPolicyStore::evaluate_due_slot(&*engine, &context, &reclaimed, yesterday)
            .await.expect_err("a due row still requires a snapshot link");

        client.execute(
            "UPDATE snapshot_policies SET timezone = 'America/New_York', latest_completed_slot = '2027-03-13 12:00:00+00' WHERE vol = $1",
            &[&volume.volume_id],
        ).await.unwrap();
        let gap = SnapshotPolicyStore::evaluate_due_slot(&*engine, &context, &reclaimed, now)
            .await.expect("follow the job despite the local gap");
        assert_eq!(gap, SnapshotPolicyEvaluation::Followed {
            next_wake_at: "2027-03-15T06:30:00Z".parse().unwrap(),
        });
        connection_task.abort();
        Ok(())
    })
    .expect("automatic policy slot transaction");
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn snapshot_job_claim_renew_release_is_fenced() {
    let Some(dsn) = pg_dsn() else {
        return;
    };
    let volume = PgTestVolume::new(&dsn, "snapshot-job");
    let dir = studiofs_test_support::workspace_target_tempdir("test-");
    let db_path = dir.path().join("meta.redb");
    let info = volume.format_info();
    seed_local(&db_path, &info);
    let engine = PgMetaEngine::open_with_options(
        &db_path,
        PgOpenOptions {
            background_poll: false,
            ..Default::default()
        },
    )
    .expect("open postgres engine");
    let created = engine
        .create_snapshot_v2(
            SnapshotOrigin::Manual,
            SnapshotRetention::manual(None).expect("manual infinite retention"),
        )
        .expect("create queued snapshot");
    let worker_a = SnapshotWorkerId::new("worker-a").expect("worker a");
    let worker_b = SnapshotWorkerId::new("worker-b").expect("worker b");

    run_async(async {
        let claim = SnapshotJobStore::claim_next(&*engine, &worker_a, Duration::from_secs(60))
            .await
            .expect("claim queued job")
            .expect("one queued job");
        assert_eq!(claim.job.snapshot_id, created.snapshot_id);
        assert_eq!(claim.job.state, SnapshotCreationState::Running);

        assert!(
            SnapshotJobStore::claim_next(&*engine, &worker_b, Duration::from_secs(60))
                .await
                .expect("second claim")
                .is_none()
        );
        let discarded = engine.command_pool_stats().discarded;
        let stale_claim = SnapshotJobClaim {
            job: claim.job.clone(),
            lease: SnapshotCreationLease {
                owner: worker_b.as_str().to_string(),
                expires_at: claim.lease.expires_at,
                fencing_token: claim.lease.fencing_token,
            },
        };
        for error in [
            SnapshotJobStore::renew_lease(&*engine, &stale_claim, Duration::from_secs(60)).await.unwrap_err(),
            SnapshotJobStore::release_lease(&*engine, &stale_claim).await.unwrap_err(),
        ] {
            assert!(error.to_string().contains("stale_lease"), "{error}");
        }
        let message = crate::snapshot_ports::RedactedSnapshotMessage::new("worker fenced");
        let retry = crate::snapshot_ports::SnapshotRetry {
            retry_count: 1,
            next_retry_at: Timestamp::now(),
            message: message.clone(),
        };
        let failure = crate::snapshot_ports::SnapshotFailure {
            code: "worker_fenced".to_owned(),
            message,
        };
        for error in [
            SnapshotJobStore::mark_retry_wait(&*engine, &stale_claim, retry).await.unwrap_err(),
            SnapshotJobStore::mark_failed(&*engine, &stale_claim, failure).await.unwrap_err(),
        ] {
            assert!(error.to_string().contains("stale_lease"), "{error}");
        }
        let missing = crate::snapshot::SnapshotId::from_cut("missing", Timestamp::now()).unwrap();
        for error in [
            SnapshotJobStore::claim_id_or_follow(&*engine, &missing, &worker_a, Duration::from_secs(60)).await.unwrap_err(),
            SnapshotJobStore::load_catalog(&*engine, &missing).await.unwrap_err(),
        ] {
            assert!(error.to_string().contains("snapshot_not_found"), "{error}");
        }
        assert_eq!(engine.command_pool_stats().discarded, discarded);

        SnapshotJobStore::release_lease(&*engine, &claim)
            .await
            .expect("release claim");
        let takeover = SnapshotJobStore::claim_next(&*engine, &worker_b, Duration::from_secs(60))
            .await
            .expect("take over released job")
            .expect("released job should be claimable");
        assert!(takeover.lease.fencing_token > claim.lease.fencing_token);

        let snapshot_id = takeover.job.snapshot_id.to_string();
        let (client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
            .await
            .expect("connect to expire lease");
        let connection_task = tokio::spawn(connection);
        client
            .execute(
                "UPDATE snapshot_creation_leases SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE vol = $1 AND snapshot_id = $2",
                &[&volume.volume_id, &snapshot_id],
            )
            .await
            .expect("expire test lease");
        connection_task.abort();

        let stale_takeover = SnapshotJobStore::claim_next(&*engine, &worker_a, Duration::from_secs(60))
            .await
            .expect("claim stale job")
            .expect("expired lease should be claimable");
        assert!(stale_takeover.lease.fencing_token > takeover.lease.fencing_token);
        Ok(())
    })
    .expect("snapshot job control plane");
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn concurrent_release_and_expired_claim_preserve_fencing() {
    let Some(dsn) = pg_dsn() else {
        return;
    };
    let volume = PgTestVolume::new(&dsn, "snapshot-job-release-race");
    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_path_a = dir_a.path().join("meta-a.redb");
    let db_path_b = dir_b.path().join("meta-b.redb");
    let info = volume.format_info();
    seed_local(&db_path_a, &info);
    seed_local(&db_path_b, &info);
    let engine_a = PgMetaEngine::open_with_options(
        &db_path_a,
        PgOpenOptions {
            background_poll: false,
            ..Default::default()
        },
    )
    .expect("open first postgres engine");
    let engine_b = PgMetaEngine::open_with_options(
        &db_path_b,
        PgOpenOptions {
            background_poll: false,
            ..Default::default()
        },
    )
    .expect("open second postgres engine");
    let created = engine_a
        .create_snapshot_v2(
            SnapshotOrigin::Manual,
            SnapshotRetention::manual(None).expect("manual infinite retention"),
        )
        .expect("create queued snapshot");
    let worker_a = SnapshotWorkerId::new("release-race-a").expect("worker a");
    let worker_b = SnapshotWorkerId::new("release-race-b").expect("worker b");

    run_async(async {
        let claim = SnapshotJobStore::claim_next(&*engine_a, &worker_a, Duration::from_secs(60))
            .await
            .expect("claim queued job")
            .expect("one queued job");
        assert_eq!(claim.job.snapshot_id, created.snapshot_id);

        let (client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
            .await
            .expect("connect to expire lease");
        let connection_task = tokio::spawn(connection);
        client
            .execute(
                "UPDATE snapshot_creation_leases SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE vol = $1 AND snapshot_id = $2",
                &[&volume.volume_id, &claim.job.snapshot_id.to_string()],
            )
            .await
            .expect("expire test lease");
        connection_task.abort();

        let outcome = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(
                SnapshotJobStore::release_lease(&*engine_a, &claim),
                SnapshotJobStore::claim_next(&*engine_b, &worker_b, Duration::from_secs(60)),
            )
        })
        .await
        .expect("release and takeover must not deadlock");
        let (released, takeover) = outcome;
        let takeover = match takeover.expect("takeover query") {
            Some(takeover) => takeover,
            None => {
                assert!(released.is_ok(), "a skipped claim requires a committed release");
                SnapshotJobStore::claim_next(&*engine_b, &worker_b, Duration::from_secs(60))
                    .await
                    .expect("claim released job")
                    .expect("released job should be claimable")
            }
        };
        assert_eq!(takeover.lease.owner, worker_b.as_str());
        assert!(takeover.lease.fencing_token > claim.lease.fencing_token);
        if let Err(error) = released {
            assert!(error.to_string().contains("stale_lease"));
        }
        Ok(())
    })
    .expect("concurrent snapshot lease control plane");
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn snapshot_publish_ready_stores_all_payload_proofs() {
    let Some(dsn) = pg_dsn() else {
        return;
    };
    let volume = PgTestVolume::new(&dsn, "snapshot-publish");
    let dir = studiofs_test_support::workspace_target_tempdir("test-");
    let db_path = dir.path().join("meta.redb");
    let info = volume.format_info();
    seed_local(&db_path, &info);
    let engine = PgMetaEngine::open_with_options(
        &db_path,
        PgOpenOptions {
            background_poll: false,
            ..Default::default()
        },
    )
    .expect("open postgres engine");
    let created = engine
        .create_snapshot_v2(
            SnapshotOrigin::Manual,
            SnapshotRetention::manual(None).expect("manual infinite retention"),
        )
        .expect("create queued snapshot");

    run_async(async {
        let worker = SnapshotWorkerId::new("publish-worker").expect("worker");
        let claim = SnapshotJobStore::claim_next(&*engine, &worker, Duration::from_secs(60))
            .await
            .expect("claim snapshot job")
            .expect("queued snapshot job");
        let descriptor = SnapshotArtifactDescriptor::new(
            format!("snapshots/{}/artifact", created.snapshot_id),
            1,
            1,
            SnapshotSha256::from_bytes([7; 32]),
            64,
            created.cut,
            Timestamp::now(),
        )
        .expect("artifact descriptor");
        let proofs: Vec<_> = (0..64)
            .map(|index| SnapshotPayloadProof {
                object_id: 10_000 + index,
                offset: index * 64,
                length: 64,
                sha256: SnapshotSha256::from_bytes([index as u8; 32]),
            })
            .collect();

        let mut stale = claim.clone();
        stale.lease.fencing_token = -1;
        let discarded = engine.command_pool_stats().discarded;
        let error = SnapshotJobStore::publish_ready(&*engine, &stale, &descriptor, &proofs)
            .await.expect_err("stale creation fence must reject publication");
        assert!(error.to_string().contains("stale_lease"), "{error}");
        assert_eq!(engine.command_pool_stats().discarded, discarded);

        let published = SnapshotJobStore::publish_ready(&*engine, &claim, &descriptor, &proofs)
            .await
            .expect("publish snapshot");
        assert_eq!(published.lifecycle, SnapshotLifecycle::Ready);

        let (client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
            .await
            .expect("connect to count payload proofs");
        let connection_task = tokio::spawn(connection);
        let proof_count: i64 = client
            .query_one(
                "SELECT count(*) FROM snapshot_artifact_payload_proofs WHERE vol = $1 AND snapshot_id = $2",
                &[&volume.volume_id, &created.snapshot_id.to_string()],
            )
            .await
            .expect("count payload proofs")
            .get(0);
        connection_task.abort();
        assert_eq!(proof_count, 64);
        Ok(())
    })
    .expect("publish snapshot proofs");
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn snapshot_timestamp_pg_round_trip() {
    let dsn = pg_dsn().expect("local postgres required");
    run_async(with_pg_test_client(&dsn, |client| async move {
        for stamp in ["1999-12-31T23:59:59.999999Z", "2000-01-01T00:00:00.000001Z"] {
            let instant: Timestamp = stamp.parse().unwrap();
            let date: Date = stamp[..10].parse().unwrap();
            let time: Time = stamp[11..stamp.len() - 1].parse().unwrap();
            let none: Option<Timestamp> = None;
            let row = client
                .query_one(
                    "SELECT $1::timestamptz, $2::date, $3::time, $4::timestamptz",
                    &[&instant, &date, &time, &none],
                )
                .await
                .unwrap();
            assert_eq!(row.try_get::<_, Timestamp>(0).unwrap(), instant);
            assert_eq!(row.try_get::<_, Date>(1).unwrap(), date);
            assert_eq!(row.try_get::<_, Time>(2).unwrap(), time);
            assert_eq!(row.try_get::<_, Option<Timestamp>>(3).unwrap(), None);
        }
        // PostgreSQL truncates signed microseconds relative to 2000, TIME relative to midnight.
        for (input, expected) in [
            (
                "1999-12-31T23:59:59.999998100Z",
                "1999-12-31T23:59:59.999999Z",
            ),
            (
                "2000-01-01T00:00:00.000001900Z",
                "2000-01-01T00:00:00.000001Z",
            ),
        ] {
            let instant: Timestamp = input.parse().unwrap();
            let time: Time = "02:30:00.000001900".parse().unwrap();
            let row = client
                .query_one("SELECT $1::timestamptz, $2::time", &[&instant, &time])
                .await
                .unwrap();
            assert_eq!(
                row.try_get::<_, Timestamp>(0).unwrap(),
                expected.parse::<Timestamp>().unwrap()
            );
            assert_eq!(
                row.try_get::<_, Time>(1).unwrap(),
                "02:30:00.000001".parse::<Time>().unwrap()
            );
        }
        let row = client
            .query_one("SELECT '10000-01-01 00:00:00+00'::timestamptz, '10000-01-01'::date, '24:00:00'::time", &[])
            .await.unwrap();
        assert!(crate::pg_engine::read_pg_time::<Timestamp>(&row, 0).is_err());
        assert!(crate::pg_engine::read_pg_time::<Date>(&row, 1).is_err());
        assert!(crate::pg_engine::read_pg_time::<Time>(&row, 2).is_err());
        Ok(())
    }))
    .unwrap();
}
