// SFS-1143: same-source redb 4.4 vs 5.x metadata probe.
//
// This file must compile unchanged against the redb 4.4 baseline tree and the
// redb 5 tree, so it uses only StudioFS engine APIs and never calls redb
// directly. It asserts correctness and prints `SFS-1143 metric=... value=...`
// lines; timings are host-specific and are never asserted.

const PERF_AB_FILES: usize = 2_000;
const PERF_AB_LIST_REPEATS: usize = 50;
const PERF_AB_IMPORT_BATCH: usize = 256;
const PERF_AB_IMPORT_BATCHES: usize = 32;
const PERF_AB_REPLAY_PAGE: u64 = 1_024;
const PERF_AB_RESTARTS: usize = 20;
const PERF_AB_IMPORT_INO_BASE: Ino = 1 << 40;

fn perf_ab_files() -> usize {
    std::env::var("STUDIOFS_REDB_PERF_AB_FILES").map_or(PERF_AB_FILES, |value| {
        value
            .parse::<std::num::NonZeroUsize>()
            .expect("STUDIOFS_REDB_PERF_AB_FILES must be a positive integer")
            .get()
    })
}

fn perf_ab_opt(value: Option<u64>) -> String {
    value.map_or_else(|| "none".to_string(), |v| v.to_string())
}

fn perf_ab_report(metric: &str, samples: &mut [std::time::Duration]) {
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

fn perf_ab_report_storage(engine: &RedbMetaEngine, checkpoint: &str) {
    invalidate_local_storage_page_stats(engine);
    let diagnostics = engine
        .local_storage_diagnostics()
        .expect("read local redb diagnostics")
        .expect("local redb diagnostics are available");
    println!(
        "SFS-1143 storage={checkpoint} physical_file_bytes={} stored_bytes={} \
         metadata_bytes={} fragmented_bytes={} allocated_pages={}",
        perf_ab_opt(diagnostics.physical_file_bytes),
        perf_ab_opt(diagnostics.stored_bytes),
        perf_ab_opt(diagnostics.metadata_bytes),
        perf_ab_opt(diagnostics.fragmented_bytes),
        perf_ab_opt(diagnostics.allocated_pages),
    );
}

/// Outcome of [`compact_local_storage_quiesced`].
struct QuiescedCompaction {
    result: LocalStorageCompactionResult,
    /// Duration of the final `compact_local_storage` call only.
    elapsed: std::time::Duration,
}

/// Explicit compaction for a test that holds no transaction and runs no other
/// writer between the sync and the compaction.
///
/// The engine's relaxed-durability worker commits its periodic barrier while
/// holding the write-transaction mutex and a shared database lock, so a barrier
/// that overlaps `compact_local_storage` makes it return `SkippedBusy` with
/// `DatabaseLockContended`. The preceding `sync_local_metadata` clears the
/// pending relaxed state, so the worker has nothing due afterwards; the only
/// overlap left is a barrier that passed its pending check before that sync.
/// A lock-contention skip therefore proves such a barrier is in flight, and the
/// second sync waits for it on the write-transaction mutex, which makes the
/// single retry uncontended. Any other skip reason is returned unchanged.
/// The untimed syncs keep durability work out of `elapsed`.
///
/// Defined here, not in `tests.rs`, because this file must also compile
/// against the redb 4.4 baseline tree of the SFS-1143 A/B runner.
fn compact_local_storage_quiesced(engine: &RedbMetaEngine) -> QuiescedCompaction {
    let attempt = || {
        engine
            .sync_local_metadata()
            .expect("drain relaxed durability before compaction");
        let started = Instant::now();
        let result = engine
            .compact_local_storage()
            .expect("compact local metadata database");
        QuiescedCompaction {
            result,
            elapsed: started.elapsed(),
        }
    };
    let first = attempt();
    let barrier_overlapped = first.result == LocalStorageCompactionResult::SkippedBusy
        && engine
            .local_storage_diagnostics()
            .expect("read compaction skip reason")
            .expect("local redb diagnostics are available")
            .last_compaction_skip_reason
            == Some(LocalStorageCompactionSkipReason::DatabaseLockContended);
    if barrier_overlapped {
        attempt()
    } else {
        first
    }
}

/// Foreground namespace operations, batched replica import, local journal
/// replay reads, commit latency, compaction and restart on one database.
#[test]
#[ignore = "manual redb 4.4 vs 5.x A/B probe; see docs/perf/sfs-1143-redb5-performance.md"]
fn redb_metadata_ops_ab_reference() {
    let files = perf_ab_files();
    assert!(files > 0, "STUDIOFS_REDB_PERF_AB_FILES must be positive");
    let dir = studiofs_test_support::workspace_target_tempdir("redb-perf-ab-");
    let path = dir.path().join("meta.redb");
    let engine = RedbMetaEngine::open(&path).expect("open perf database");
    engine.init_root(1000, 1000).expect("init perf root");
    engine
        .set_format_info(&test_format_info("test-vol"))
        .expect("format perf database");
    let work = engine
        .create_dir(ROOT_INO, b"work", 1000, 1000, 0o755)
        .expect("create work directory");
    let moved = engine
        .create_dir(ROOT_INO, b"moved", 1000, 1000, 0o755)
        .expect("create moved directory");

    // create
    let mut samples = Vec::with_capacity(files);
    let mut inos = Vec::with_capacity(files);
    for slot in 0..files {
        let name = format!("file-{slot:06}");
        let started = Instant::now();
        let attr = engine
            .create_file(work.ino, name.as_bytes(), 1000, 1000, 0o644)
            .expect("create perf file");
        samples.push(started.elapsed());
        inos.push(attr.ino);
    }
    perf_ab_report("create_file", &mut samples);

    // list
    let mut samples = Vec::with_capacity(PERF_AB_LIST_REPEATS);
    for _ in 0..PERF_AB_LIST_REPEATS {
        let started = Instant::now();
        let entries = engine.readdir(work.ino).expect("list perf directory");
        samples.push(started.elapsed());
        assert_eq!(entries.len(), files);
    }
    perf_ab_report("readdir_full", &mut samples);

    // lookup + getattr
    let mut samples = Vec::with_capacity(files);
    for (slot, ino) in inos.iter().enumerate() {
        let name = format!("file-{slot:06}");
        let started = Instant::now();
        let entry = engine.lookup(work.ino, name.as_bytes()).expect("lookup");
        let attr = engine.get_attr(entry.ino).expect("getattr");
        samples.push(started.elapsed());
        assert_eq!(attr.ino, *ino);
    }
    perf_ab_report("lookup_getattr", &mut samples);

    // Relaxed-durability commit (the foreground write path) and the explicit
    // durable barrier used by fsync/flush.
    let mut relaxed = Vec::with_capacity(files);
    let mut durable = Vec::with_capacity(files / 4);
    for (slot, ino) in inos.iter().enumerate() {
        let mut attr = engine.get_attr(*ino).expect("getattr before set_attr");
        attr.size = slot as u64 + 1;
        let started = Instant::now();
        engine.set_attr(&attr).expect("relaxed set_attr");
        relaxed.push(started.elapsed());
        if slot % 4 == 0 {
            attr.size += 1;
            let started = Instant::now();
            engine.set_attr(&attr).expect("set_attr before barrier");
            engine.sync_local_metadata().expect("durable barrier");
            durable.push(started.elapsed());
        }
    }
    perf_ab_report("commit_relaxed_set_attr", &mut relaxed);
    perf_ab_report("commit_durable_set_attr_sync", &mut durable);

    // rename across directories
    let mut samples = Vec::with_capacity(files);
    for slot in 0..files {
        let from = format!("file-{slot:06}");
        let to = format!("moved-{slot:06}");
        let started = Instant::now();
        engine
            .rename_atomic(
                work.ino,
                from.as_bytes(),
                moved.ino,
                to.as_bytes(),
                true,
                false,
            )
            .expect("rename perf file");
        samples.push(started.elapsed());
    }
    perf_ab_report("rename_cross_dir", &mut samples);

    // unlink
    let mut samples = Vec::with_capacity(files);
    for slot in 0..files {
        let name = format!("moved-{slot:06}");
        let started = Instant::now();
        engine
            .unlink(moved.ino, name.as_bytes())
            .expect("unlink perf file");
        samples.push(started.elapsed());
    }
    perf_ab_report("unlink", &mut samples);
    assert!(engine.readdir(work.ino).expect("list work").is_empty());
    assert!(engine.readdir(moved.ino).expect("list moved").is_empty());

    // Batched replica import into the base view (bootstrap/foreign apply).
    let template = engine
        .create_file(work.ino, b"template", 1000, 1000, 0o644)
        .expect("create template file");
    let mut dir_template = engine.get_attr(work.ino).expect("dir template");
    let import_dir = PERF_AB_IMPORT_INO_BASE;
    dir_template.ino = import_dir;
    engine
        .apply_replica_events_to_base(&[
            MetaEvent::SetAttr { attr: dir_template },
            MetaEvent::AddEntry {
                parent: ROOT_INO,
                name: b"imported".to_vec(),
                entry: DirEntryValue {
                    ino: import_dir,
                    kind: FileType::Directory,
                },
            },
        ])
        .expect("import base directory");
    let mut samples = Vec::with_capacity(PERF_AB_IMPORT_BATCHES);
    for batch in 0..PERF_AB_IMPORT_BATCHES {
        let mut events = Vec::with_capacity(PERF_AB_IMPORT_BATCH * 2);
        for slot in 0..PERF_AB_IMPORT_BATCH {
            let ino = import_dir + 1 + (batch * PERF_AB_IMPORT_BATCH + slot) as Ino;
            let mut attr = template.clone();
            attr.ino = ino;
            events.push(MetaEvent::SetAttr { attr });
            events.push(MetaEvent::AddEntry {
                parent: import_dir,
                name: format!("imported-{batch:04}-{slot:04}").into_bytes(),
                entry: DirEntryValue {
                    ino,
                    kind: FileType::RegularFile,
                },
            });
        }
        let started = Instant::now();
        engine
            .apply_replica_events_to_base(&events)
            .expect("import replica batch");
        samples.push(started.elapsed());
    }
    perf_ab_report("replica_import_batch_512_events", &mut samples);
    assert_eq!(
        engine.readdir(import_dir).expect("list imported").len(),
        PERF_AB_IMPORT_BATCH * PERF_AB_IMPORT_BATCHES
    );

    // Local journal replay reads: the publisher pages the unpublished event log.
    let first = engine
        .first_event_seq()
        .expect("first local event")
        .expect("local journal is not empty");
    let next = engine
        .local_storage_diagnostics()
        .expect("diagnostics")
        .expect("diagnostics available")
        .next_local_event_seq
        .expect("next local event seq");
    let mut samples = Vec::new();
    let mut replayed = 0usize;
    let mut cursor = first;
    let total_started = Instant::now();
    while cursor < next {
        let end = (cursor + PERF_AB_REPLAY_PAGE).min(next);
        let started = Instant::now();
        let events = engine
            .read_events_range(cursor, end)
            .expect("read local journal page");
        samples.push(started.elapsed());
        replayed += events.len();
        cursor = end;
    }
    let total = total_started.elapsed();
    assert!(replayed > 0);
    perf_ab_report("journal_replay_page_1024", &mut samples);
    println!(
        "SFS-1143 metric=journal_replay_total events={replayed} total_us={:.0}",
        total.as_secs_f64() * 1e6
    );

    perf_ab_report_storage(&engine, "before-compaction");
    let QuiescedCompaction {
        result: compaction,
        elapsed: compaction_elapsed,
        ..
    } = compact_local_storage_quiesced(&engine);
    assert!(
        matches!(
            compaction,
            LocalStorageCompactionResult::Compacted | LocalStorageCompactionResult::NoWork
        ),
        "explicit compaction was skipped: {compaction:?}"
    );
    println!(
        "SFS-1143 metric=compaction_balanced result={compaction:?} elapsed_us={:.0}",
        compaction_elapsed.as_secs_f64() * 1e6
    );
    perf_ab_report_storage(&engine, "after-compaction");

    // Inserts right after compaction (post-compaction allocation behaviour).
    let mut samples = Vec::with_capacity(files);
    for slot in 0..files {
        let name = format!("post-{slot:06}");
        let started = Instant::now();
        engine
            .create_file(work.ino, name.as_bytes(), 1000, 1000, 0o644)
            .expect("create post-compaction file");
        samples.push(started.elapsed());
    }
    perf_ab_report("create_file_after_compaction", &mut samples);
    perf_ab_report_storage(&engine, "after-post-compaction-inserts");

    // Restart: clean close and reopen with the dirty local journal retained.
    drop(engine);
    let mut samples = Vec::with_capacity(PERF_AB_RESTARTS);
    for _ in 0..PERF_AB_RESTARTS {
        let started = Instant::now();
        let reopened = RedbMetaEngine::open(&path).expect("reopen perf database");
        samples.push(started.elapsed());
        assert_eq!(
            reopened.readdir(work.ino).expect("list after reopen").len(),
            files + 1
        );
        drop(reopened);
    }
    perf_ab_report("restart_open", &mut samples);
    println!(
        "SFS-1143 storage=closed physical_file_bytes={}",
        std::fs::metadata(&path).expect("stat perf db").len()
    );
}
