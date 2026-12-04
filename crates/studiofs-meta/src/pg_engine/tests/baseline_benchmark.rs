//! SFS-1033 compact PostgreSQL baseline benchmark (publish/replay throughput and checkpoint latency).

use super::*;

fn percentile_ms(samples: &[f64], percentile: f64) -> f64 {
    if samples.is_empty() {
        return 0.0;
    }
    let mut sorted = samples.to_vec();
    sorted.sort_by(f64::total_cmp);
    let idx = ((sorted.len() - 1) as f64 * percentile).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN; SFS-1033 baseline timing benchmark"]
fn pg_baseline_publish_replay_and_checkpoint_timing() {
    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required for baseline benchmark");
    let volume = PgTestVolume::new(&dsn, "pg-baseline-bench");
    let info = volume.format_info();

    let dir_a = studiofs_test_support::workspace_target_tempdir("bench-a-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("bench-b-");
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
    .expect("open writer A");
    let b = PgMetaEngine::open_with_options(
        &db_b,
        PgOpenOptions {
            background_poll: false,
            ..Default::default()
        },
    )
    .expect("open reader B");

    const BATCHES: usize = 25;
    const ENTRIES_PER_BATCH: usize = 4;
    let total_entries = BATCHES * ENTRIES_PER_BATCH;

    // 1. Measure publish throughput (batched local directory creates + remote flush_metadata).
    // Directories publish immediately to the remote namespace without requiring S3 payload uploads.
    let mut batch_flush_ms = Vec::with_capacity(BATCHES);
    let publish_started = Instant::now();
    for batch_idx in 0..BATCHES {
        for entry_idx in 0..ENTRIES_PER_BATCH {
            let name = format!("bench-b{batch_idx:03}-d{entry_idx:02}");
            a.create_dir(ROOT_INO, name.as_bytes(), 0, 0, 0o755)
                .expect("create benchmark dir");
        }
        let batch_started = Instant::now();
        a.flush_metadata().expect("flush benchmark batch");
        batch_flush_ms.push(batch_started.elapsed().as_secs_f64() * 1_000.0);
    }
    let publish_total_ms = publish_started.elapsed().as_secs_f64() * 1_000.0;
    let publish_batches_per_sec = (BATCHES as f64) / (publish_total_ms / 1_000.0).max(1e-6);
    let publish_entries_per_sec = (total_entries as f64) / (publish_total_ms / 1_000.0).max(1e-6);

    // 2. Measure peer replay latency for all published batches.
    let replay_started = Instant::now();
    b.sync_metadata().expect("sync benchmark batches on peer B");
    let replay_total_ms = replay_started.elapsed().as_secs_f64() * 1_000.0;
    let replay_entries_per_sec = (total_entries as f64) / (replay_total_ms / 1_000.0).max(1e-6);

    let last_name = format!("bench-b{:03}-d{:02}", BATCHES - 1, ENTRIES_PER_BATCH - 1);
    assert!(
        b.lookup(ROOT_INO, last_name.as_bytes()).is_ok(),
        "peer B must observe final benchmark dir {last_name} after replay"
    );

    // 3. Measure checkpoint publish and bootstrap read latency.
    let published_version = a.local_version.load(Ordering::SeqCst);
    let checkpoint_publish_started = Instant::now();
    a.write_checkpoint_with_lease()
        .expect("publish baseline checkpoint");
    let checkpoint_publish_ms = checkpoint_publish_started.elapsed().as_secs_f64() * 1_000.0;

    let snapshot = PgSnapshotBackend::open(&dsn, volume.volume_id)
        .expect("open snapshot backend for bootstrap read");
    let bootstrap_read_started = Instant::now();
    let descriptor = snapshot
        .read_bootstrap_checkpoint()
        .expect("read bootstrap checkpoint descriptor");
    let checkpoint_bootstrap_read_ms = bootstrap_read_started.elapsed().as_secs_f64() * 1_000.0;
    assert!(
        !descriptor.checkpoint_bytes.is_empty(),
        "published bootstrap checkpoint must be non-empty"
    );

    assert_eq!(descriptor.remote_head_version, published_version);
    assert_eq!(
        descriptor.checkpoint_version, published_version,
        "bootstrap checkpoint must cover the final published batch"
    );

    let report = serde_json::json!({
        "benchmark": "pg_baseline_publish_replay_and_checkpoint_timing",
        "batches": BATCHES,
        "entries_per_batch": ENTRIES_PER_BATCH,
        "total_entries": total_entries,
        "publish_total_ms": (publish_total_ms * 100.0).round() / 100.0,
        "publish_batch_p50_ms": (percentile_ms(&batch_flush_ms, 0.50) * 100.0).round() / 100.0,
        "publish_batch_p95_ms": (percentile_ms(&batch_flush_ms, 0.95) * 100.0).round() / 100.0,
        "publish_batches_per_sec": (publish_batches_per_sec * 100.0).round() / 100.0,
        "publish_entries_per_sec": (publish_entries_per_sec * 100.0).round() / 100.0,
        "replay_total_ms": (replay_total_ms * 100.0).round() / 100.0,
        "replay_entries_per_sec": (replay_entries_per_sec * 100.0).round() / 100.0,
        "checkpoint_publish_ms": (checkpoint_publish_ms * 100.0).round() / 100.0,
        "checkpoint_bootstrap_read_ms": (checkpoint_bootstrap_read_ms * 100.0).round() / 100.0,
        "checkpoint_bytes": descriptor.checkpoint_bytes.len(),
    });
    println!("\nPG_BASELINE_BENCH_JSON:{report}");
}
