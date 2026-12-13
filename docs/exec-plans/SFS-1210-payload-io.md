# SFS-1210 — Account for payload I/O and resume pending work

## Purpose and context

A short cold read can fetch multiple authenticated SFEC frames. Charge the encrypted bodies once, keep foreground priority, and retain background work already paid for. On macOS use F_NOCACHE for whole reads. Keep canceled uploads immediately eligible across bounded batches.

## Progress

- [x] 2026-12-13 — Traced the cache, queue, throttle and FetchScheduler paths.
- [x] 2026-12-13 — Reproduced Unix errno, cancellation, preemption and short-range errors. Implemented fixes. Five focused WSL cache checks passed.
- [x] 2026-12-13 — Windows cache (4), data (20), and VFS (6) selected tests passed. The scheduler regression previously failed the 1.6-second minimum. Check, formatting, and WSL cache Clippy passed.
- [x] 2026-12-13 — Removed the redundant return binding reported by Clippy. Windows all-targets Clippy with warnings denied, check and formatting passed. Reviewed the cache, scheduler, budget, tests and documentation diff.
- [x] 2026-12-13 — Reproduced cancellation before and during settlement and preserved unpaid ciphertext charges across both boundaries.
- [x] 2026-12-13 — Reproduced a refunded full GET during settlement (351000 vs 500288 microseconds). Use completed charges for full GETs and refundable reservations only before range requests.

## Discoveries and decisions

The sole admission caller is in crates/studiofs-vfs/src/fetch.rs. Keep waits outside the request timeout. Only the fixed prefix is known before admission. Compressed and EOF reads can consume less than requested. ADR 0015 describes authenticated frame selection.

## Evidence and decision log

Before the fix, the Unix predicate accepted ENOENT, the cancellation deadline was u64::MAX after eight of forty claims, the prefetch was still pending after one second of service, and a direct encrypted range incurred zero delay for 250,174 bytes at 8 Mbps.

Credit the queue head under its lock at enqueue, removal, limit update and poll. A delayed wake must not count time spent serving the foreground request. RangeDownloadBudget tracks successful frame reads, including concurrent reads and bytes preceding a failure. Its finish method consumes the budget after AIMD and QoS permits are released. A full GET uses its own accounting. Direct callers use the same range budget without the scheduler.

## Work and interfaces

In crates/studiofs-cache/src, narrow payload_platform.rs Unix errno matching, route macOS get through payload_store.rs primary handles and check canceled_dirty in upload_queue.rs. In crates/studiofs-data/src, preserve elapsed service across queue changes in payload_throttle.rs and settle measured range reads in store.rs with the scheduler. Preserve Windows alignment and handle invalidation.

## Steps and validation

From the repository root set $env:CARGO_TARGET_DIR to the absolute target/sfs1210 directory. Use cargo test -j 3 -p studiofs-cache --lib future_cancellation, cargo test -j 3 -p studiofs-data --lib payload_throttle and focused range tests. Expect an immediate next deadline, only time at the head credited, and measured ciphertext charges outside the request timeout. Run check and Clippy with -j 3 for affected crates, cargo fmt --check and git diff --check.

## Recovery and outcomes

Repeat focused tests against disposable fixtures. No service or persisted format migration is needed. Run these commands from PowerShell at the repository root.

    $env:CARGO_TARGET_DIR = "$PWD\target\sfs1210"
    cargo test -j 3 -p studiofs-cache -p studiofs-data --lib --no-fail-fast -- payload_throttle payload_range_ future_cancellation cancellation_index due_claim_preserves unbuffered_get
    cargo test -j 3 -p studiofs-vfs --lib -- range_budget full_download_budget skipped_prefetch_does_not_charge cold_small_range invalid_caller_ranges
    cargo check -j 3 -p studiofs-cache -p studiofs-data -p studiofs-vfs
    cargo clippy -j 3 -p studiofs-cache -p studiofs-data -p studiofs-vfs --all-targets -- -D warnings
    cargo fmt --all -- --check
    git diff --check

In WSL use the absolute target/sfs1210-linux directory and select unbuffered_fallback_only_for_unsupported_operations, future_cancellation, unbuffered_get, cancellation_index and due_claim_preserves in studiofs-cache. The five tests and all-targets cache Clippy passed. The macOS primary-handle assertion requires macOS. These checks use memory-backed storage, with no live S3 or mounted validation.

Revised 2026-12-13 after regression runs to record the observed failures and the reason for accounting at queue transitions and completed reads.

Review follow-up on 2026-12-13 added both Darwin unsupported-operation codes to the fallback test and scheduled that test and handle reuse in the macOS payload read job. The range scheduler test now resumes real time before the header reservation completes and asserts zero retries and zero S3 errors.

## Caller cancellation follow-up

The initial paused-clock regressions measured 1,000 and 101,000 microseconds instead of at least 250,174 for a completed frame followed by another prefix at 8 Mbps. The second case dropped settlement after 100 ms. Both tests now read a second encrypted payload through the direct API and bound the total service time on both sides to detect double charging. A separate timeout test stalls the request after the GET and explicitly finishes its budget.

Direct reads and FetchScheduler share RangeDownloadBudget. Drop retains completed bytes until the first poll of finish transfers ownership to a non-refundable ticket. Ticket removal credits elapsed service before preserving the balance. The throttle combines abandoned bytes at the queue head or after a live waiter so later cancellations cannot continually postpone earlier foreground requests. Idle time pays down the head balance. No cancellation creates a persistent task or queue entry. Network timeout and permit boundaries are unchanged.

Repeat the focused data and VFS commands above. The payload_throttle selection includes 1,000 cancelled settlements, finite rate changes, unlimited mode and shutdown. The payload_range_ selection covers both cancellation points, timeout, short reads and authentication failure.

Windows validation passed for 24 data tests and 6 VFS tests, cargo check, all-targets Clippy with warnings denied for both crates, formatting and diff hygiene. The timeout test uses a stalled future after an in-memory GET. No live S3 or mount was exercised.
