//! Disposable local Find benchmark for SFS-1112.
use super::*;
use crate::find::FindFilters;
use crate::vfs::tests::make_unstarted_test_vfs;
#[cfg(not(debug_assertions))]
use std::{sync::Barrier, thread};
use studiofs_meta::{MetaEvent, RedbMetaEngine, schema::DirEntryValue};

const BASE: Ino = 1 << 32;
const REPLACED: Ino = 1 << 40;
const DIRS: usize = 3 + 19 * 4;
#[cfg(not(debug_assertions))]
const UNIT: usize = 10_000;

fn replacement(i: usize) -> bool {
    i * 37 % 1000 < 300
}

// Assign monotonically increasing base inodes in raw-name DFS order.
// Replace individual files under the same keys without modifying their base rows.
fn seed(meta: &RedbMetaEngine, unit: usize, overlay: bool) -> Ino {
    let start = Instant::now();
    let mut events = Vec::with_capacity(2 * READ_ROWS);
    let flush = |events: &mut Vec<_>| {
        if overlay {
            meta.apply_replica_serving_state(events).unwrap();
        } else {
            meta.apply_replica_events_to_base(events).unwrap();
        }
        events.clear();
    };
    let mut number = BASE;
    let mut add = |parent, name: String, frame: Option<usize>| {
        number += 1;
        if overlay && !frame.is_some_and(replacement) {
            return number;
        }
        let ino = if overlay { number + REPLACED } else { number };
        let attr = if frame.is_some() {
            let mut attr = InodeAttr::new_file(ino, parent, 0, 0, 0o644);
            attr.size = 16 << 20;
            attr.committed_size = attr.size;
            attr.content_epoch = 1;
            attr.committed_content_epoch = 1;
            attr
        } else {
            InodeAttr::new_dir(ino, parent, 0, 0, 0o755)
        };
        let entry = DirEntryValue {
            ino,
            kind: attr.kind,
        };
        events.push(MetaEvent::SetAttr { attr });
        events.push(MetaEvent::AddEntry {
            parent,
            name: name.into_bytes(),
            entry,
        });
        if events.len() == 2 * READ_ROWS {
            flush(&mut events);
        }
        ino
    };
    let show = add(ROOT_INO, "show".into(), None);
    let seq = add(show, "seq".into(), None);
    let mut first = 0;
    let mut i: usize = 0;
    for shot in 0..19 {
        let mut parent = seq;
        for dir in [
            format!("sh{shot:04}"),
            "comp".into(),
            "v001".into(),
            "beauty".into(),
        ] {
            parent = add(parent, dir, None);
        }
        if shot == 0 {
            first = parent;
        }
        let width = match shot {
            0..=9 => unit,
            10..=17 => 10 * unit,
            _ => 10 * unit - DIRS,
        };
        for frame in 0..width {
            let ext = if i.is_multiple_of(100) { "dpx" } else { "exr" };
            add(
                parent,
                format!("sh{shot:04}.beauty.{frame:06}.{ext}"),
                Some(i),
            );
            i += 1;
        }
    }
    flush(&mut events);
    assert_eq!(i + DIRS, unit * 100);
    eprintln!(
        "seed overlay={overlay} frames={i} elapsed={:?}",
        start.elapsed()
    );
    first
}

fn warm(vfs: &StudioVfs, unit: usize, overlay: bool) {
    let mut ordinal = 0;
    let mut files = 0;
    let mut replaced = 0;
    let summary = vfs
        .walk_serving_view(
            b".",
            WalkOptions::default(),
            &CancellationToken::new(),
            |_, _, _, attr| {
                let mut ino = if ordinal == 0 {
                    ROOT_INO
                } else {
                    BASE + ordinal
                };
                if attr.kind == FileType::RegularFile {
                    if overlay && replacement(files) {
                        ino += REPLACED;
                        replaced += 1;
                    }
                    files += 1;
                }
                assert_eq!(attr.ino, ino);
                ordinal += 1;
                false
            },
            |_| unreachable!(),
        )
        .unwrap();
    assert_eq!(
        summary,
        WalkSummary {
            visited: unit * 100,
            ..Default::default()
        }
    );
    assert_eq!(ordinal, summary.visited as Ino);
    assert_eq!(files, summary.visited - DIRS);
    eprintln!(
        "warm overlay={overlay} visited={} replacements={replaced}",
        summary.visited
    );
}

fn measure(
    vfs: &StudioVfs,
    root: &[u8],
    glob: &str,
    visited: usize,
    matched: usize,
) -> (Instant, Instant) {
    let matcher = FindFilters {
        name: Some(glob.into()),
        ..Default::default()
    }
    .compile()
    .unwrap();
    let mut predicate_calls = 0;
    let mut emitted = 0;
    let mut peak_rows = 0;
    let mut peak_bytes = 0;
    let cancel = CancellationToken::new();
    let start = Instant::now();
    let summary = vfs
        .walk_serving_view(
            root,
            WalkOptions::default(),
            &cancel,
            |name, path, depth, attr| {
                predicate_calls += 1;
                matcher.matches(name, path, depth, attr)
            },
            |batch| {
                emitted += batch.len();
                peak_rows = peak_rows.max(batch.len());
                let paths: usize = batch.iter().map(|e| e.rel_path.capacity()).sum();
                peak_bytes = peak_bytes.max(size_of_val(batch) + paths);
                Ok(())
            },
        )
        .unwrap();
    let finish = Instant::now();
    assert_eq!(
        summary,
        WalkSummary {
            visited,
            matched,
            truncated: false
        }
    );
    assert_eq!(predicate_calls, visited);
    assert_eq!(emitted, matched);
    assert!(peak_rows <= READ_ROWS);
    eprintln!(
        "walk glob={glob} visited={visited} emitted={emitted} peak_rows={peak_rows} peak_bytes={peak_bytes} elapsed_us={}",
        (finish - start).as_micros()
    );
    (start, finish)
}

fn assert_no_io(vfs: &StudioVfs, capacity: usize) {
    assert_eq!(
        vfs.state
            .read
            .foreground_local_payload_reads
            .load(Ordering::Relaxed),
        0
    );
    assert_eq!(
        vfs.fetch_scheduler
            .metrics
            .s3_fetches
            .load(Ordering::Relaxed),
        0
    );
    assert_eq!(vfs.prefetch_tx.capacity(), capacity);
}

#[test]
fn fixture_counts() {
    let tmp = studiofs_test_support::workspace_target_tempdir("find-smoke-");
    let (_rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "find-smoke");
    meta.set_remote_namespace_visibility_filter(true).unwrap();
    let capacity = vfs.prefetch_tx.capacity();
    for overlay in [false, true] {
        seed(&meta, 10, overlay);
        warm(&vfs, 10, overlay);
        measure(&vfs, b".", "*.mov", 1000, 0);
        measure(&vfs, b".", "*.dpx", 1000, 10);
        measure(&vfs, b"show/seq/sh0010/comp/v001/beauty", "*", 101, 101);
        assert_no_io(&vfs, capacity);
    }
}

#[cfg(all(target_os = "linux", not(debug_assertions)))]
fn rss_kib(field: &str) -> usize {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    status
        .lines()
        .find_map(|line| line.strip_prefix(field))
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap()
}

#[cfg(not(debug_assertions))]
fn with_peak(run: impl FnOnce()) {
    #[cfg(target_os = "linux")]
    let before = {
        // Reset only this process's RSS high water. Leave warm pages resident.
        std::fs::write("/proc/self/clear_refs", b"5").unwrap();
        rss_kib("VmRSS:")
    };
    run();
    #[cfg(target_os = "linux")]
    eprintln!(
        "rss before_kib={before} peak_kib={} after_kib={}",
        rss_kib("VmHWM:"),
        rss_kib("VmRSS:")
    );
}

#[cfg(not(debug_assertions))]
#[derive(Default)]
struct Samples {
    getattr: Vec<Duration>,
    readdir: Vec<Duration>,
}

#[cfg(not(debug_assertions))]
impl Samples {
    fn report(&mut self, round: &str, workers: usize) {
        for (op, values) in [
            ("getattr", &mut self.getattr),
            ("readdir", &mut self.readdir),
        ] {
            values.sort_unstable();
            let n = values.len();
            let percentile = |p: usize| values[(n * p).div_ceil(100) - 1].as_nanos();
            eprintln!(
                "fg round={round} walks={workers} op={op} n={n} p50_ns={} p99_ns={}",
                percentile(50),
                percentile(99)
            );
        }
    }
}

#[cfg(not(debug_assertions))]
fn foreground(vfs: &StudioVfs, dir: Ino, workers: usize) -> Samples {
    prepare_foreground(vfs, dir, UNIT);
    let gate = Barrier::new(workers + 1);
    thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                scope.spawn(|| {
                    gate.wait();
                    measure(vfs, b".", "*.dpx", UNIT * 100, UNIT)
                })
            })
            .collect();
        let mut calls = Vec::with_capacity(UNIT + UNIT / 32);
        gate.wait();
        let start = Instant::now();
        let mut frame = 0;
        let mut hits = 0;
        let mut misses = 0;
        // 7919 is coprime to 10,000. Stop before the first repeated frame.
        for _ in 0..UNIT / 32 {
            if workers == 0 && start.elapsed() >= Duration::from_secs(3)
                || handles.iter().any(|h| h.is_finished())
            {
                break;
            }
            assert!(start.elapsed() < Duration::from_secs(120));
            let before = vfs.attr_read_cache_metrics();
            for _ in 0..32 {
                // Read attributes from a different sequence than readdir.
                let base = dir + 1 + UNIT as Ino + 4 + frame as Ino;
                let ino = if replacement(UNIT + frame) {
                    base + REPLACED
                } else {
                    base
                };
                let t = Instant::now();
                let attr = vfs.getattr(ino).unwrap();
                calls.push((t, Instant::now(), false));
                assert_eq!(attr.ino, ino);
                frame = (frame + 7919) % UNIT;
            }
            let after = vfs.attr_read_cache_metrics();
            hits += after.hits - before.hits;
            assert_eq!(hits, 0);
            assert_eq!(after.misses - before.misses, 32);
            misses += after.misses - before.misses;
            let t = Instant::now();
            let entries = vfs.readdir(dir).unwrap();
            calls.push((t, Instant::now(), true));
            assert_eq!(entries.len(), UNIT);
        }
        let mut begin = start;
        let mut end = Instant::now();
        for h in handles {
            let (t, finish) = h.join().unwrap();
            begin = begin.max(t);
            end = end.min(finish);
        }
        let mut samples = Samples::default();
        for (t, finish, listing) in calls {
            if t >= begin && finish <= end {
                let series = if listing {
                    &mut samples.readdir
                } else {
                    &mut samples.getattr
                };
                series.push(finish - t);
            }
        }
        assert!(!samples.getattr.is_empty());
        assert!(!samples.readdir.is_empty());
        eprintln!(
            "getattr_cache walks={workers} hits={hits} misses={misses} retained={}",
            samples.getattr.len()
        );
        samples
    })
}

#[cfg(not(debug_assertions))]
#[test]
#[ignore = "manual release benchmark on a disposable one-million-inode redb"]
fn million_paths() {
    run_million(false);
}

#[cfg(not(debug_assertions))]
#[test]
#[ignore = "manual foreground-only rerun with a fresh million-inode fixture"]
fn million_paths_foreground() {
    run_million(true);
}

#[cfg(not(debug_assertions))]
fn run_million(foreground_only: bool) {
    let tmp = studiofs_test_support::workspace_target_tempdir("find-million-");
    let (_rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "find-million");
    meta.set_remote_namespace_visibility_filter(true).unwrap();
    let capacity = vfs.prefetch_tx.capacity();
    let tracked = vfs.dir_prefetch.debug_tracked_dir_count();
    let mut dir = 0;
    for overlay in [false, true] {
        dir = seed(&meta, UNIT, overlay);
        if foreground_only && !overlay {
            continue;
        }
        warm(&vfs, UNIT, overlay);
        if foreground_only {
            break;
        }
        for round in 0..5 {
            for i in 0..2 {
                let (glob, hits) = if (round + i) % 2 == 0 {
                    ("*.mov", 0)
                } else {
                    ("*.dpx", UNIT)
                };
                eprintln!("solo overlay={overlay} round={round}");
                with_peak(|| {
                    measure(&vfs, b".", glob, UNIT * 100, hits);
                });
            }
        }
        for (shot, width) in [(0, UNIT), (10, UNIT * 10)] {
            let path = format!("show/seq/sh{shot:04}/comp/v001/beauty");
            eprintln!("width overlay={overlay} width={width}");
            with_peak(|| {
                measure(&vfs, path.as_bytes(), "*", width + 1, width + 1);
            });
        }
    }
    // Ordinary readdir may train the foreground prefetcher. Run it last.
    assert_no_io(&vfs, capacity);
    assert_eq!(vfs.dir_prefetch.debug_tracked_dir_count(), tracked);
    let mut pooled = [Samples::default(), Samples::default(), Samples::default()];
    for round in 0..3 {
        for i in 0..3 {
            let workers = (i + round) % 3;
            let mut samples = foreground(&vfs, dir, workers);
            samples.report(&round.to_string(), workers);
            pooled[workers].getattr.extend(samples.getattr);
            pooled[workers].readdir.extend(samples.readdir);
        }
    }
    for (workers, samples) in pooled.iter_mut().enumerate() {
        samples.report("pooled", workers);
    }
    assert_no_io(&vfs, capacity);
}

fn prepare_foreground(vfs: &StudioVfs, dir: Ino, width: usize) {
    // Each listing populates effective access levels. The two complete
    // sequences fit together and have disjoint inode sets.
    let second = dir + width as Ino + 4;
    let targets = vfs.readdir(second).unwrap();
    assert_eq!(targets.len(), width);
    assert_eq!(vfs.readdir(dir).unwrap().len(), width);
    vfs.invalidate_attr_read_cache(targets.iter().map(|e| e.ino));
    for entry in targets {
        assert!(vfs.effective_access_level_cached(entry.ino).is_some());
    }
}

#[test]
fn foreground_cache_state_is_repeatable() {
    let tmp = studiofs_test_support::workspace_target_tempdir("find-cache-");
    let (_rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "find-cache");
    meta.set_remote_namespace_visibility_filter(true).unwrap();
    seed(&meta, 10, false);
    let dir = seed(&meta, 10, true);
    let ino = dir + 10 + 4 + 1;
    for _ in 0..2 {
        prepare_foreground(&vfs, dir, 10);
        assert!(vfs.effective_access_level_cached(ino).is_some(), "cold ACL");
        assert!(
            !vfs.state.namespace.attr_read_cache.lock().contains(ino),
            "warm attr"
        );
        let before = vfs.attr_read_cache_metrics();
        assert_eq!(vfs.getattr(ino).unwrap().ino, ino);
        let after = vfs.attr_read_cache_metrics();
        assert_eq!(
            (after.hits - before.hits, after.misses - before.misses),
            (0, 1)
        );
    }
}
