// SFS-1143: same-source redb 4.4 vs 5.x payload-index probe, included into
// `payload_index::tests`. It must compile unchanged against the redb 4.4
// baseline tree and the redb 5 tree, so it uses only `CacheIndex` APIs and
// never calls redb directly. Timings are reported, never asserted.

const PERF_AB_OBJECTS: u64 = 65_536;
const PERF_AB_BATCH: usize = 512;
const PERF_AB_PAGE: usize = 1_024;
const PERF_AB_RESTARTS: usize = 20;

fn perf_ab_report(metric: &str, samples: &mut [Duration]) {
    assert!(!samples.is_empty(), "{metric} has no samples");
    samples.sort_unstable();
    let pick = |pct: usize| samples[(samples.len() - 1) * pct / 100].as_secs_f64() * 1e6;
    println!(
        "SFS-1143 metric={metric} samples={} p50_us={:.2} p95_us={:.2} p99_us={:.2} max_us={:.2}",
        samples.len(),
        pick(50),
        pick(95),
        pick(99),
        pick(100)
    );
}

fn perf_ab_upsert(object_id: u64, dirty: bool) -> CacheIndexUpsert {
    CacheIndexUpsert {
        object_id,
        payload_key: format!("payload/{object_id}.object").into_bytes(),
        payload_len: 4_096,
        lifecycle: if dirty {
            LocalPayloadLifecycleState::Dirty
        } else {
            LocalPayloadLifecycleState::Uploaded
        },
        origin: if dirty {
            LocalPayloadOrigin::Local
        } else {
            LocalPayloadOrigin::Downloaded
        },
        upload_state: if dirty {
            LocalPayloadUploadState::Pending
        } else {
            LocalPayloadUploadState::None
        },
        evictable: !dirty,
    }
}

/// Batched upserts, dirty-replay page scans, eviction page scans and restart
/// of a 65,536-object payload index.
#[test]
#[ignore = "manual redb 4.4 vs 5.x A/B probe; see docs/perf/sfs-1143-redb5-performance.md"]
fn payload_index_scan_ab_reference() {
    let tmp = studiofs_test_support::workspace_target_tempdir("payload-index-perf-ab-");
    let path = tmp.path().join("cache.redb");
    let index = open_index(&path);

    // Half dirty (local writes awaiting upload), half uploaded and evictable,
    // interleaved so both scans skip rows.
    let ids: Vec<u64> = (1..=PERF_AB_OBJECTS).collect();
    let mut samples = Vec::new();
    for chunk in ids.chunks(PERF_AB_BATCH) {
        let updates: Vec<_> = chunk
            .iter()
            .map(|id| perf_ab_upsert(*id, id % 2 == 0))
            .collect();
        let started = Instant::now();
        index.upsert_many(&updates).expect("batched upsert");
        samples.push(started.elapsed());
    }
    perf_ab_report("cache_upsert_many_512", &mut samples);
    let stats = index.stats().expect("stats");
    assert_eq!(stats.dirty_bytes, PERF_AB_OBJECTS / 2 * 4_096);

    // Dirty replay: the uploader pages dirty/uploading entries at startup.
    let mut samples = Vec::new();
    let mut cursor = None;
    let mut dirty_seen = 0u64;
    loop {
        let started = Instant::now();
        let page = index
            .dirty_uploading_entries_page(cursor, PERF_AB_PAGE)
            .expect("dirty replay page");
        samples.push(started.elapsed());
        if page.is_empty() {
            break;
        }
        dirty_seen += page.len() as u64;
        cursor = page.last().map(|entry| entry.dirty_order);
    }
    assert_eq!(dirty_seen, PERF_AB_OBJECTS / 2);
    perf_ab_report("cache_dirty_replay_page_1024", &mut samples);

    // Eviction scan: pages over access order, skipping dirty rows.
    let mut samples = Vec::new();
    let mut cursor = None;
    let mut candidates = 0u64;
    let mut scanned = 0u64;
    loop {
        let started = Instant::now();
        let page = index
            .eviction_candidates_page_stats(cursor, PERF_AB_PAGE)
            .expect("eviction page");
        samples.push(started.elapsed());
        candidates += page.entries.len() as u64;
        scanned += page.scanned_rows;
        if page.next_cursor.is_none() || page.scanned_rows == 0 {
            break;
        }
        cursor = page.next_cursor;
    }
    assert_eq!(candidates, PERF_AB_OBJECTS / 2);
    perf_ab_report("cache_eviction_scan_page_1024", &mut samples);
    println!("SFS-1143 metric=cache_eviction_scan_rows scanned={scanned} candidates={candidates}");

    // Single-object state transitions (upload completion path).
    let mut samples = Vec::new();
    for id in (2..=PERF_AB_OBJECTS).step_by(2).take(4_096) {
        let started = Instant::now();
        index.mark_uploading(id).expect("mark uploading");
        index.mark_uploaded(id).expect("mark uploaded");
        samples.push(started.elapsed());
    }
    perf_ab_report("cache_mark_uploading_uploaded", &mut samples);
    let stats = index.stats().expect("stats after uploads");
    drop(index);
    println!(
        "SFS-1143 storage=cache-closed physical_file_bytes={}",
        std::fs::metadata(&path).expect("stat cache index").len()
    );

    let mut samples = Vec::with_capacity(PERF_AB_RESTARTS);
    for _ in 0..PERF_AB_RESTARTS {
        let started = Instant::now();
        let reopened = open_index(&path);
        samples.push(started.elapsed());
        assert_eq!(reopened.stats().expect("stats after reopen"), stats);
    }
    perf_ab_report("cache_restart_open", &mut samples);
}
