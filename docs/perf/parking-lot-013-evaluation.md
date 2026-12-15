# Evaluating parking_lot 0.13 under VFS and cache contention

**DEFER.** Keep 0.12.5 pending a release-owner decision. The candidate
compiled on Rust 1.95 and passed the Windows checks. Its WSL2 gains did
not carry over reliably to Windows, and it removed a fairness mechanism.
There is no demonstrated compatibility blocker or basis for a release veto.

- **Windows.** Median throughput fell from 478,698 to 447,123 ops/s
  (-6.6%) and operation p99 rose from 109.2 to 129.1 µs (+18.2%).
  Windows was noisy. B won five of ten throughput pairs. Computing the
  percentage change within each pair first gives a median of +0.45%
  (range -34.2% to +37.8%) for throughput and +1.97% for p99, with six
  pairs slower at p99. The evidence supports neither a dependable win nor
  a precise regression estimate. Ordered lock p99 improved by one 100 ns
  clock step. A zero reading means the timer did not advance.
- **WSL2.** B improved throughput and operation p99 in every pair.
  Median throughput rose 11.4% and operation p99 fell 33.2%. Ordered
  wait p99 fell 30.6% and voluntary switches fell 22.9%. Fewer switches
  are consistent with less blocking, though these process totals do not
  isolate the wakeup mechanism. CPU time was essentially flat on both OSes.
- **Progress.** All workers finished in all 40 measured processes. The
  worst candidate ordered waits were 0.766 ms on Windows and 0.909 ms
  on WSL2. The WSL2 slowest/fastest ratio increased in eight pairs and
  reached 1.200. This is a reason to check longer asymmetric loads. It
  does not demonstrate starvation.

Before reconsidering, repeat on a quiet Windows host with controlled
scheduling and longer reader-heavy and writer-heavy runs. Trace per-role
progress, wakeups and deferred-release stalls, then check native Linux and
the separate macOS results. If those support adoption, review the dependency
and license changes separately and retain mixed-client and data-safety gates.

## Scope and build

Both sides start at `1fa9c19d27eae43e3cd9a5a0e39485f232204852` (StudioFS 0.3.0).
A uses the locked 0.12.5. B changes only the workspace requirement to
`=0.13.0` and lets Cargo resolve the lockfile. No source migration was needed
for the tested targets. The same measurement code was added to disposable
source copies for both release builds. The tracked manifests remain unchanged.

- Intel Core Ultra 9 275HX, 24 logical processors. Windows 11 build 26300,
  x86_64 MSVC, about 95 GiB RAM. Ubuntu on WSL2, kernel
  6.6.114.1-microsoft-standard-WSL2, x86_64 GNU, 24 CPUs and 46 GiB RAM
  visible to the guest. Linux source, builds and test data were on ext4.
- Rust 1.95.0, edition 2024, release opt-level 3, 16 codegen units, thin LTO
  disabled on both sides. Each version had a separate target directory.
  Compare versions within each OS. WSL2 shares the host and does not establish
  performance on native Linux. macOS was outside this run.
- The public CLI engine and platform validation scripts require a mounted
  path. The existing data bench targets compression. To expose actual lock
  waits without a mount, the probe below reuses the VFS unit fixture with
  local redb and the real payload backend. No remote workers are started.

## What was measured

Eight OS threads run identical cycles. Each thread overwrites the first
4 KiB of its own file through the deferred VFS writer once per cycle,
reads a shared 4 KiB object three times through the cache backend, and
runs four VFS `getattr` calls on the first writer's inode. Cache reads use
the indexed payload store and access tracking. They do not read back the
writer's data. Writes check the byte count, reads check length and a sentinel,
and metadata checks inode identity. This is a hot local workload with no
flush, remote publication, OS bridge or durable-write timing.

After 512 warm-up operations per thread, a barrier releases the workers
for 32,768 operations each. Throughput divides 262,144 by the interval
from first start to last finish. The finish ratio is the slowest worker's
elapsed time over the fastest for equal work. It measures imbalance and can
hide shorter stalls. No worker may be missing from a successful run.
Each invocation is a fresh process with a 90 s timeout. Pair order alternates
AB, BA for ten pairs. The first five pairs on Windows and then WSL2
were followed by five more on each in the same platform order because
Windows showed substantial variation. All measured pairs are retained.
A separate Windows baseline smoke run during compilation was excluded.
CPU seconds cover the whole process including setup,
warm-up, sorting and teardown. Linux switch counts are voluntary/involuntary
for the whole process. Windows has CPU time and observed waits only.

Operation times include instrumentation and block_on for writes. The wait
clock brackets only `OrderedMutex.inner.lock()`, after lock-order bookkeeping.
It includes clock overhead and descheduling. Samples from all eight workers
are pooled per process, using nearest-rank percentiles. Thread-local recording
slightly extends the critical section. Plain mutexes, rwlocks, condition
variables and cache internals contribute to operation time but have no
individual wait probes. A maximum wait does not identify the reason for a
stall. This experiment cannot prove starvation freedom.

## Source and dependency audit

The [upstream changelog](https://github.com/Amanieu/parking_lot/blob/parking_lot-v0.13.0/CHANGELOG.md)
covers parking_lot 0.13.0, lock_api 0.5.0 and parking_lot_core 0.10.0.
The direct users below were checked in manifests and Rust sources.

| Crate | Relevant use |
| --- | --- |
| studiofs-vfs | OrderedMutex over Mutex and MutexGuard, namespace and dirty state, writer shard waits, handle and file-session RwLocks, ignore-rule snapshot. ReentrantMutex and ReentrantMutexGuard serialize environment changes in the integration test. |
| studiofs-cache | Mutex and guard vectors for mutation stripes, payload read handles and bookkeeping. Condvar for space progress and access-touch flushing. |
| studiofs-bridge | Directory cache and read buffer mutexes. |
| studiofs-winfsp | Mutex, guard references and Condvar for callback and invalidation quiescence. |
| studiofs-macfuse | Mutex for adapter and FSKit state, low-level wake and idle condition variables. |
| studiofs | Shutdown registry, diagnostics, investigation and mount-session mutexes. |

- Wakeups can now be deferred until after release. Ordinary unlock loses
  automatic eventual fairness. No explicit fair unlock, bump, documented
  FIFO dependency or starvation bound was found. Reacquisition under load
  can delay a queued waiter, particularly on hot namespace or writer state.
- Raw locks now carry acquisition state, including separate read, write and
  upgrade guards. Unlock consumes state, transitions replace it and waits
  restore it. Guard Send/Sync bounds changed. OrderedMutex stores the typed
  guard before the order token, so Rust still unlocks before popping the
  tier. No direct lock_api guards, custom raw implementations, forced
  unlocks, raw guard construction or direct parking_lot_core calls were found.
  New required lock queries, unwind and aliasing rules therefore require no
  wrapper changes here. No guard `unlocked`, `unlocked_fair` or `with_upgraded`
  calls reach the new abort-on-restoration-panic behavior.
- Recursive reads moved to RecursiveRwLock. No recursive reads, upgradable
  locks, fair upgrade handoffs or renamed mapped-read guard methods were
  found. ReentrantMutex is a separate API. No removed const constructors,
  hardware lock elision or lock_api nightly feature were used.
- Condvar now wraps generic raw waits. The concrete implementation retains
  exact notification counts and no spurious wakeups. Writer supersession
  loops on the inode predicate. Cache progress loops on an epoch and a
  deadline, and the touch worker uses timed waits. Bridge callbacks use
  notify and timed waits. The upstream conditional-timeout predicate fix
  concerns helpers absent here. Apple timed waits change clock behavior
  and need native coverage. The generic parker spin fix and 32-bit Linux,
  ESP-IDF and WASI fixes do not describe the two x86_64 targets tested.
- Rust 1.95 meets the new MSRV. No reliance on the removed core fairness
  field, allocator-internal locking or opt-in deadlock tracking was found.
  Deadlock tracking changes for RwLock and Once are separate from StudioFS
  lock-order checks. Additive Once, const and extraction APIs need no edits.
- The all-target reverse tree places all six workspace users on B.
  tokio-postgres 0.7.18 and winfsp 0.13.2+winfsp-2.1 (including its build
  edge) retain 0.12.5 on Windows. Both lock_api 0.4.14/0.5.0 and
  parking_lot_core 0.9.12/0.10.0 coexist. Cargo also adds redox_syscall
  0.9.5 to the lockfile. A future upgrade must review that inventory and
  keep version-specific guard types inside their respective owners.

## Correctness checks

Windows, Rust 1.95.0, candidate with no measurement hooks in the tested
code. The VFS lib passed 1,599 tests with one ignored. The cache lib passed
337 with three ignored. The focused `lock_order deadlock` replay passed all
32 selected tests, including release and materializer overlap. These are
a subset of the VFS count. The separately selected ignored stress case
passed in 250.75 s with its default seed 906003 and 20,000 operations.
It exercised writes, truncates, sync and reads with the upload worker
active, comparing reads against a reference buffer. No deadlock was observed. This is a bounded observation.

The CLI, Windows adapter and bridge passed `cargo check`, as did the VFS
integration test target containing the reentrant guard. The latter was
compiled only. The Linux builds ran the probe only. No mounted acceptance,
remote-service suite, mixed-client upgrade test or macOS validation is
implied by these checks.

## Median and range

Each cell gives the median of ten process values [minimum, maximum]. The change is B relative to A using those medians. Windows wait percentile deltas are omitted because of timer granularity. Switch counts are descriptive.

| Metric | Windows A | Windows B | Change | WSL2 A | WSL2 B | Change |
| --- | --- | --- | --- | --- | --- | --- |
| Ops/s | 478697.5 [369290, 625156] | 447122.5 [411438, 621897] | -6.6% | 875018.5 [783777, 900243] | 974567 [890695, 1045093] | +11.4% |
| Finish ratio | 1.022 [1.011, 1.045] | 1.026 [1.010, 1.035] | +0.5% | 1.099 [1.037, 1.139] | 1.129 [1.069, 1.200] | +2.8% |
| Op p50 ns | 7700 [6500, 9900] | 8100 [6800, 8600] | +5.2% | 5672 [5384, 5856] | 5815 [5485, 5981] | +2.5% |
| Op p95 ns | 56500 [37400, 81100] | 63150 [37600, 71400] | +11.8% | 31242 [29117, 38992] | 25273 [22628, 31721] | -19.1% |
| Op p99 ns | 109200 [69200, 167100] | 129100 [71000, 148300] | +18.2% | 80763 [72994, 93410] | 53982.5 [46879, 63363] | -33.2% |
| Op max ns | 593300 [431200, 1160600] | 626900 [448300, 1197900] | +5.7% | 963980.5 [379800, 2220674] | 503439.5 [282743, 1891467] | -47.8% |
| Wait p50 ns | 50 [0, 100] | 100 [0, 100] | — | 50 [49, 51] | 50 [49, 51] | +0.0% |
| Wait p95 ns | 100 [100, 100] | 100 [100, 100] | — | 85.5 [80, 94] | 87.5 [80, 129] | +2.3% |
| Wait p99 ns | 600 [500, 700] | 500 [500, 600] | — | 1020 [876, 7608] | 707.5 [673, 895] | -30.6% |
| Wait max ns | 405950 [384000, 698400] | 395000 [380500, 765600] | -2.7% | 446075 [257289, 1211513] | 348187.5 [202523, 908634] | -21.9% |
| Wait samples | 1409024 [1409024, 1409024] | 1409024 [1409024, 1409024] | — | 1409024 [1409024, 1409024] | 1409024 [1409024, 1409024] | — |
| CPU s | 4.843 [4.125, 5.406] | 4.844 [4.250, 5.031] | +0.0% | 1.910 [1.880, 2.020] | 1.910 [1.810, 2.030] | +0.0% |
| Voluntary switches | — | — | — | 20550.5 [19494, 22374] | 15849.5 [15337, 17699] | -22.9% |
| Involuntary switches | — | — | — | 8 [3, 16] | 9.5 [1, 17] | +18.8% |

## Raw process results

Latency columns list p50/p95/p99/max in ns. Switches are voluntary/involuntary. Rows retain execution order.

| Host | Pair | Build | Ops/s | Finish ratio | Op ns | Wait ns | Wait samples | CPU s | Switches |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Windows | 1 | A | 493947 | 1.045 | 7800/52100/101800/1160600 | 100/100/700/446600 | 1409024 | 5.406 | -/- |
| Windows | 1 | B | 428816 | 1.027 | 8400/68500/135000/563000 | 0/100/500/385900 | 1409024 | 4.797 | -/- |
| Windows | 2 | B | 472358 | 1.017 | 7400/59200/121100/763800 | 0/100/600/384900 | 1409024 | 4.750 | -/- |
| Windows | 2 | A | 463448 | 1.018 | 7600/60900/116600/500400 | 0/100/600/406400 | 1409024 | 4.781 | -/- |
| Windows | 3 | A | 417012 | 1.011 | 8600/72000/144000/558100 | 100/100/500/389300 | 1409024 | 5.141 | -/- |
| Windows | 3 | B | 447136 | 1.022 | 8400/62200/130900/776100 | 100/100/500/765600 | 1409024 | 4.828 | -/- |
| Windows | 4 | B | 621897 | 1.029 | 6900/38400/71000/448300 | 0/100/600/383200 | 1409024 | 5.031 | -/- |
| Windows | 4 | A | 451446 | 1.011 | 8000/63200/129900/628500 | 100/100/600/455300 | 1409024 | 4.672 | -/- |
| Windows | 5 | A | 625156 | 1.026 | 6900/37400/69200/550000 | 0/100/600/391500 | 1409024 | 4.484 | -/- |
| Windows | 5 | B | 411438 | 1.026 | 8300/71400/148300/821500 | 100/100/500/386400 | 1409024 | 4.859 | -/- |
| Windows | 6 | B | 456404 | 1.032 | 8000/61200/127300/606300 | 100/100/600/403600 | 1409024 | 5.016 | -/- |
| Windows | 6 | A | 589077 | 1.027 | 6500/42800/76900/630300 | 0/100/600/405500 | 1409024 | 4.125 | -/- |
| Windows | 7 | A | 529313 | 1.031 | 7100/50500/100600/431200 | 0/100/600/384000 | 1409024 | 4.719 | -/- |
| Windows | 7 | B | 618888 | 1.035 | 6800/37600/71600/1197900 | 0/100/500/406800 | 1409024 | 4.250 | -/- |
| Windows | 8 | B | 439654 | 1.010 | 8200/65200/140200/628700 | 100/100/600/406100 | 1409024 | 4.688 | -/- |
| Windows | 8 | A | 369290 | 1.021 | 9900/81100/167100/740500 | 100/100/600/408200 | 1409024 | 5.188 | -/- |
| Windows | 9 | A | 544916 | 1.022 | 6800/47700/96000/502600 | 0/100/600/394300 | 1409024 | 4.906 | -/- |
| Windows | 9 | B | 447109 | 1.017 | 7900/64100/124100/538200 | 100/100/500/414800 | 1409024 | 5.000 | -/- |
| Windows | 10 | B | 422662 | 1.027 | 8600/69600/137200/625100 | 100/100/500/380500 | 1409024 | 4.906 | -/- |
| Windows | 10 | A | 427003 | 1.020 | 8600/66700/137100/840800 | 100/100/600/698400 | 1409024 | 4.984 | -/- |
| WSL2 | 1 | A | 783777 | 1.067 | 5384/38992/93410/1218102 | 50/89/7608/981134 | 1409024 | 2.020 | 22374/16 |
| WSL2 | 1 | B | 958541 | 1.129 | 5839/25807/54489/763091 | 49/88/686/746485 | 1409024 | 1.950 | 15783/12 |
| WSL2 | 2 | B | 972510 | 1.084 | 5712/23933/55570/1891467 | 50/82/673/908634 | 1409024 | 1.920 | 15337/5 |
| WSL2 | 2 | A | 879341 | 1.098 | 5598/31226/78409/507145 | 50/84/1002/412190 | 1409024 | 1.900 | 20739/14 |
| WSL2 | 3 | A | 871041 | 1.037 | 5568/30678/81500/1598932 | 50/82/1038/1211513 | 1409024 | 1.910 | 20509/11 |
| WSL2 | 3 | B | 976624 | 1.170 | 5589/27202/53476/1099768 | 50/93/732/887427 | 1409024 | 1.900 | 15743/9 |
| WSL2 | 4 | B | 926516 | 1.153 | 5981/27758/58142/464855 | 51/129/767/366637 | 1409024 | 2.030 | 15469/7 |
| WSL2 | 4 | A | 900243 | 1.099 | 5679/30818/72994/592668 | 51/94/1069/340234 | 1409024 | 1.900 | 20592/9 |
| WSL2 | 5 | A | 897727 | 1.043 | 5759/29117/75561/2220674 | 50/80/892/935151 | 1409024 | 1.910 | 20089/7 |
| WSL2 | 5 | B | 1005432 | 1.069 | 5897/23527/48960/617754 | 49/80/697/328003 | 1409024 | 1.890 | 16159/1 |
| WSL2 | 6 | B | 890695 | 1.200 | 5818/31721/63363/542024 | 51/90/895/329738 | 1409024 | 2.020 | 17699/11 |
| WSL2 | 6 | A | 885435 | 1.103 | 5665/31587/76228/379800 | 51/90/1128/257289 | 1409024 | 1.890 | 21749/7 |
| WSL2 | 7 | A | 870548 | 1.100 | 5856/30607/80295/709859 | 50/82/876/470488 | 1409024 | 1.930 | 19494/5 |
| WSL2 | 7 | B | 1008032 | 1.125 | 5735/24739/47334/282743 | 50/85/712/269684 | 1409024 | 1.860 | 16640/17 |
| WSL2 | 8 | B | 1045093 | 1.119 | 5485/22628/46879/457861 | 49/81/685/411780 | 1409024 | 1.810 | 15944/5 |
| WSL2 | 8 | A | 878996 | 1.139 | 5452/31258/81231/525445 | 49/82/927/334770 | 1409024 | 1.880 | 20353/4 |
| WSL2 | 9 | A | 851102 | 1.099 | 5746/32166/82553/1254201 | 50/87/986/460281 | 1409024 | 1.960 | 21256/9 |
| WSL2 | 9 | B | 1008892 | 1.130 | 5812/23317/47220/304324 | 50/87/703/202523 | 1409024 | 1.870 | 15916/10 |
| WSL2 | 10 | B | 921067 | 1.147 | 5928/27585/59760/341445 | 51/91/732/299662 | 1409024 | 2.000 | 15783/11 |
| WSL2 | 10 | A | 833258 | 1.127 | 5792/33273/85579/1791455 | 50/93/1085/431869 | 1409024 | 1.980 | 20485/3 |

## Reproduction

Use a clean checkout containing this report and empty output directories.
The appendix lists the complete temporary files. From PowerShell extract
them, prepare both source trees and run the correctness checks before
instrumenting. The focused replays reuse the VFS debug executable.

```powershell
New-Item -ItemType Directory -Force target | Out-Null
$doc = Get-Content docs/perf/parking-lot-013-evaluation.md -Raw
foreach ($m in [regex]::Matches($doc, '(?s)### (\S+\.(?:rs|py|sh))\s+```\w+\r?\n(.*?)```')) {
    $m.Groups[2].Value.Replace("`r","") | Set-Content -NoNewline "target/$($m.Groups[1].Value)"
}
git archive -o target/base.tar 1fa9c19d27eae43e3cd9a5a0e39485f232204852
foreach ($v in 'base','candidate') {
    New-Item -ItemType Directory target/$v-src | Out-Null
    tar -xf target/base.tar -C target/$v-src
}
Push-Location target/base-src
cargo +1.95.0 tree --locked --workspace -i parking_lot
Pop-Location
$env:CARGO_TARGET_DIR="$pwd/target/candidate"
Push-Location target/candidate-src
(Get-Content Cargo.toml -Raw).Replace('parking_lot = "0.12"','parking_lot = "=0.13.0"') | Set-Content -NoNewline Cargo.toml
cargo +1.95.0 tree --workspace -i parking_lot@0.13.0
cargo +1.95.0 tree --workspace --locked -i parking_lot@0.12.5 --depth 1
cargo +1.95.0 tree --workspace --locked -i parking_lot@0.13.0 --target all --depth 1
cargo +1.95.0 test -p studiofs-vfs --lib --locked
cargo +1.95.0 test -p studiofs-cache --lib --locked
cargo +1.95.0 check --locked -p studiofs -p studiofs-winfsp -p studiofs-bridge -j 4
cargo +1.95.0 check --locked -p studiofs-vfs --test vfs_test -j 4
$bin=(Get-Item ../candidate/debug/deps/studiofs_vfs-*.exe).FullName
& $bin lock_order deadlock
& $bin fsx_like_write_truncate_stress_keeps_overlay_payloads --ignored --nocapture
Pop-Location
$env:CARGO_PROFILE_RELEASE_LTO="false"
foreach ($v in 'base','candidate') {
    python target/instrument.py target/$v-src
    $env:CARGO_TARGET_DIR="$pwd/target/$v"
    Push-Location target/$v-src
    cargo +1.95.0 test --locked --release --lib -p studiofs-vfs --no-run -j 10
    Pop-Location
}
wsl bash target/wsl-build.sh
python target/run.py target
wsl bash -lc 'python3 target/run.py ~/target/lock-study-1fa9'
(Get-Content target/run.py -Raw).Replace('range(5)','range(5,10)') | Set-Content target/second.py
python target/second.py target
wsl bash -lc 'python3 target/second.py ~/target/lock-study-1fa9'
```

The source audit used `rg -n parking_lot crates Cargo.toml`, reverse trees
above and a second pass for raw, recursive, fair and guard APIs including
aliases. The two platforms can build concurrently. Finish builds and stress
runs before measuring. The runner emits pair, variant, operations/s,
finish ratio, four operation times, four wait times, wait count, CPU seconds
and context switches. All raw timing fields emitted by the probe are ns.

<details>
<summary>Temporary probe and runner sources</summary>

### sample.rs

```rust
#[test]
fn local_contention_sample() {
    use std::{sync::Barrier, time::Instant};
    let tmp = studiofs_test_support::workspace_target_tempdir("mixed-");
    let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "mixed");
    let _enter = rt.enter();
    let data = [7u8; 4096];
    vfs.local_payload_backend().put(9003, &data, false).unwrap();
    let files: Vec<_> = (0..8).map(|i| {
        let ino = vfs.create(1, format!("f{i}").as_bytes(), 0, 0, 0o644).unwrap().ino;
        (ino, vfs.open_file(ino, OpenFlags::RDWR, false).unwrap())
    }).collect();
    let hot = files[0].0;
    let gate = Barrier::new(8);
    let rows = std::thread::scope(|s| {
        let workers: Vec<_> = files.into_iter().map(|(ino, fh)| {
            let (rt, vfs, gate) = (&rt, &vfs, &gate);
            s.spawn(move || {
                let _enter = rt.enter();
                let mut buf = [0; 4096];
                let mut op = Vec::with_capacity(32768);
                let run = |n: usize, buf: &mut [u8]| match n % 8 {
                    0 => assert_eq!(rt.block_on(vfs.write_fh_with_deferred_materialize(
                        fh, ino, 0, &data, LocalSyncPolicy::Opportunistic)).unwrap(), 4096),
                    1 | 3 | 5 => {
                        assert_eq!(vfs.local_payload_backend().read_into(9003, 0, buf), Some(4096));
                        assert_eq!(buf[0], 7);
                    }
                    _ => assert_eq!(vfs.getattr(hot).unwrap().ino, hot),
                };
                for n in 0..512 { run(n, &mut buf); }
                crate::ordered_mutex::WAITS.with_borrow_mut(|v| *v = Vec::with_capacity(524288));
                gate.wait();
                let start = Instant::now();
                for n in 0..32768 {
                    let t = Instant::now();
                    run(n, &mut buf);
                    op.push(t.elapsed().as_nanos() as u64);
                }
                (start, Instant::now(), op, crate::ordered_mutex::WAITS.take())
            })
        }).collect();
        workers.into_iter().map(|w| w.join().unwrap()).collect::<Vec<_>>()
    });
    let start = rows.iter().map(|r| r.0).min().unwrap();
    let end = rows.iter().map(|r| r.1).max().unwrap();
    let mut times: Vec<_> = rows.iter().map(|r| (r.1-r.0).as_secs_f64()).collect();
    times.sort_by(f64::total_cmp);
    let (mut op, mut waits) = (Vec::new(), Vec::new());
    for (_, _, o, w) in rows { op.extend(o); waits.extend(w); }
    let stats = |v: &mut Vec<u64>| {
        v.sort_unstable();
        [50,95,99,100].map(|p| v[(v.len()*p).div_ceil(100)-1])
    };
    println!("SAMPLE {:.0} {:.3} {:?} {:?} {}", op.len() as f64/(end-start).as_secs_f64(),
        times[7]/times[0], stats(&mut op), stats(&mut waits), waits.len());
}
```

### instrument.py

```python
from pathlib import Path
import sys
p = Path(sys.argv[1]) / 'crates/studiofs-vfs/src'
q = p/'ordered_mutex.rs'
a = 'let guard = self.inner.lock();'
b = """let tick = std::time::Instant::now();
        let guard = self.inner.lock();
        let ns = tick.elapsed().as_nanos() as u64;
        WAITS.with_borrow_mut(|v| v.push(ns));"""
assert q.read_text().count(a) == 1 and 'WAITS' not in q.read_text()
q.write_text(q.read_text().replace(a,b) + """
thread_local! { pub(crate) static WAITS: std::cell::RefCell<Vec<u64>> = Default::default(); }
""")
with (p/'vfs/tests.rs').open('a') as out:
    out.write('\n'+Path('target/sample.rs').read_text())
```

### run.py

```python
import ctypes, os, re, subprocess, sys
from pathlib import Path
win = os.name == 'nt'
root = Path(sys.argv[1]).resolve()
for i in range(5):
    for v in (['base','candidate'] if i%2 == 0 else ['candidate','base']):
        binary, = [b for b in (root/v/'release/deps').glob('studiofs_vfs-*') if b.suffix == ('.exe' if win else '')]
        cmd = [str(binary), 'local_contention_sample', '--nocapture']
        if not win:
            cmd = ['/usr/bin/time','-f','CPU %U %S %w %c'] + cmd
        p = subprocess.Popen(cmd, cwd=root/(v+'-src'), stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, text=True, env=dict(os.environ, CARGO_TARGET_DIR=str(root/v)))
        try:
            out = p.communicate(timeout=90)[0]
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()
            raise
        assert p.returncode == 0 and '1 passed' in out and 'SAMPLE' in out, out
        if win:
            t = [ctypes.c_ulonglong() for _ in range(4)]
            assert ctypes.windll.kernel32.GetProcessTimes(ctypes.c_void_p(int(p._handle)),
                *(ctypes.byref(x) for x in t))
            cpu, switches = (t[2].value+t[3].value)/1e7, ['-', '-']
        else:
            u,k,*switches = re.search(r'CPU (.*)',out)[1].split()
            cpu = float(u)+float(k)
        print(i+1,v,*re.findall(r'[0-9.]+',re.search(r'SAMPLE (.*)',out)[1]),
              f'{cpu:.3f}',*switches,flush=True)
```

### wsl-build.sh

```bash
set -e
source ~/.cargo/env
root=$HOME/target/lock-study-1fa9
export CARGO_PROFILE_RELEASE_LTO=false
for v in base candidate; do
  d=$root/$v-src
  mkdir -p "$d"
  tar xf target/base.tar -C "$d"
  if [[ $v = candidate ]]; then cp target/candidate-src/Cargo.{toml,lock} "$d/"; fi
  python3 target/instrument.py "$d"
  (cd "$d"; CARGO_TARGET_DIR=$root/$v cargo +1.95.0 test --locked --release --lib -p studiofs-vfs --no-run -j 10) > target/linux-$v.log 2>&1
done
```

</details>
