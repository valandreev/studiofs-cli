// SFS-1143: redb 5 `CompactionMode::Balanced` vs `Maximum` on disposable
// copies of one churned metadata database. Measurement only: the shipping
// runtime keeps `Balanced` (`redb_engine/gc.rs`).

const COMPACTION_MODES_DEFAULT_FILES: usize = 4_096;
const COMPACTION_MODES_POST_INSERTS: usize = 2_000;

fn compaction_modes_files() -> usize {
    std::env::var("STUDIOFS_REDB_PERF_AB_FILES").map_or(COMPACTION_MODES_DEFAULT_FILES, |value| {
        value
            .parse::<std::num::NonZeroUsize>()
            .expect("STUDIOFS_REDB_PERF_AB_FILES must be a positive integer")
            .get()
    })
}

fn compaction_mode_trial(
    label: &str,
    source: &std::path::Path,
    target: &std::path::Path,
    mode: redb::CompactionMode,
    work: Ino,
    survivors: usize,
) {
    studiofs_test_support::copy_file_contents(source, target).expect("copy churned database");
    let bytes_before = std::fs::metadata(target).expect("stat copy").len();
    let mut passes = 0u32;
    let started = Instant::now();
    {
        let mut db = redb::Database::open(target).expect("open copy with redb");
        while db.compact(mode).expect("compact copy") {
            passes += 1;
        }
    }
    let elapsed = started.elapsed();
    let bytes_after = std::fs::metadata(target).expect("stat compacted copy").len();

    let engine = RedbMetaEngine::open(target).expect("open compacted copy");
    assert_eq!(
        engine.readdir(work).expect("list survivors").len(),
        survivors,
        "{label} compaction must keep the namespace"
    );
    invalidate_local_storage_page_stats(&engine);
    let fragmented = perf_ab_opt(
        engine
            .local_storage_diagnostics()
            .expect("diagnostics")
            .expect("diagnostics available")
            .fragmented_bytes,
    );
    let mut samples = Vec::with_capacity(COMPACTION_MODES_POST_INSERTS);
    for slot in 0..COMPACTION_MODES_POST_INSERTS {
        let name = format!("{label}-post-{slot:06}");
        let started = Instant::now();
        engine
            .create_file(work, name.as_bytes(), 1000, 1000, 0o644)
            .expect("insert after compaction");
        samples.push(started.elapsed());
    }
    drop(engine);
    println!(
        "SFS-1143 compaction_mode={label} passes={passes} elapsed_us={:.0} \
         bytes_before={bytes_before} bytes_after={bytes_after} reclaimed_bytes={} \
         fragmented_bytes_after={fragmented} bytes_after_inserts={}",
        elapsed.as_secs_f64() * 1e6,
        bytes_before.saturating_sub(bytes_after),
        std::fs::metadata(target).expect("stat after inserts").len()
    );
    perf_ab_report(&format!("create_file_after_{label}"), &mut samples);
}

#[test]
#[ignore = "manual redb 5 compaction-mode probe; see docs/perf/sfs-1143-redb5-performance.md"]
fn redb5_balanced_vs_maximum_compaction_reference() {
    let files = compaction_modes_files();
    let dir = studiofs_test_support::workspace_target_tempdir("redb5-compaction-modes-");
    let source = dir.path().join("churned.redb");
    let work_ino;
    let survivors;
    {
        let engine = RedbMetaEngine::open(&source).expect("open churn database");
        engine.init_root(1000, 1000).expect("init root");
        engine
            .set_format_info(&test_format_info("test-vol"))
            .expect("format database");
        let work = engine
            .create_dir(ROOT_INO, b"work", 1000, 1000, 0o755)
            .expect("create work directory");
        work_ino = work.ino;
        for slot in 0..files {
            let name = format!("churn-{slot:06}");
            let attr = engine
                .create_file(work.ino, name.as_bytes(), 1000, 1000, 0o644)
                .expect("create churn file");
            let mut attr = engine.get_attr(attr.ino).expect("getattr");
            attr.size = slot as u64;
            engine.set_attr(&attr).expect("set_attr");
            let renamed = format!("renamed-{slot:06}");
            engine
                .rename_atomic(
                    work.ino,
                    name.as_bytes(),
                    work.ino,
                    renamed.as_bytes(),
                    true,
                    false,
                )
                .expect("rename churn file");
            // Keep one in eight files so the compacted tree is not empty.
            if slot % 8 != 0 {
                engine
                    .unlink(work.ino, renamed.as_bytes())
                    .expect("unlink churn file");
            }
        }
        survivors = engine.readdir(work.ino).expect("list survivors").len();
        assert_eq!(survivors, files.div_ceil(8));
    }

    // Alternate the order so neither mode always runs on a warm page cache.
    let balanced = dir.path().join("balanced.redb");
    let maximum = dir.path().join("maximum.redb");
    let maximum_first = std::env::var("STUDIOFS_REDB_COMPACTION_MAXIMUM_FIRST")
        .is_ok_and(|value| value == "1");
    let balanced_trial = || {
        compaction_mode_trial(
            "balanced",
            &source,
            &balanced,
            redb::CompactionMode::Balanced,
            work_ino,
            survivors,
        );
    };
    let maximum_trial = || {
        compaction_mode_trial(
            "maximum",
            &source,
            &maximum,
            redb::CompactionMode::Maximum,
            work_ino,
            survivors,
        );
    };
    if maximum_first {
        maximum_trial();
        balanced_trial();
    } else {
        balanced_trial();
        maximum_trial();
    }
}
