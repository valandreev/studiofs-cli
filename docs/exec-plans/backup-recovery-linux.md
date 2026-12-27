# SFS-1270 local Linux recovery evidence

## Scope and setup

Exercise the reviewed product at `75230c1fb8c90ef34a468f1e05013455620044a5`, tree `1fac1c62ffec15d18b12aeb45d11addf5d992405`. A clean two-job `cargo test -p studiofs --test backup_cli` passed one test and rebuilt the actual debug executable. The worker reported `studiofs 0.3.5-dev.16 (75230c1f)`. Its SHA-256 was `fe27297ebf6c8f45999085189cf90a48603b9e874a0617d0b0cf6b3a2cb3a8e0`.

The worker ran inside a disposable Ubuntu 26.04 container as UID 999 with all capabilities dropped, no new privileges, no FUSE device, a read-only container root and a 512 MiB memory limit. The binary still links libfuse3.so.4. It ran beside a private test directory under the worktree debug output. The container shared host networking to reach only dedicated loopback endpoints. PostgreSQL 18, Valkey and RustFS ran in separate disposable containers. The target was an ordinary directory. Moving the directory models path disappearance, not an actual unmount.

## Procedure

Adapt the isolated [writer fixture](../../crates/studiofs-data/tests/backup_source.rs) in a temporary test harness. Seed a controller checkpoint, create separate client state with the actual discover command and start backup. Compare initial file hashes. For each backend use the same sequence.

1. Publish the next same-length media generation. Limit the worker to 16 Mbit/s. Wait for a nonzero partial write. Publish a third generation and update the unrelated sparse file before SIGTERM. Verify the first generation's hash before and after shutdown.
2. Reopen the same state. Leave an unowned sentinel at the name of a new published directory. Verify both new file hashes while that collision is still pending and the sentinel is intact. Remove only the test sentinel. Require convergence.
3. Deny access to one directory while removing two other directories on the writer. Require incomplete coverage and retention of both old directories. Move the target away and then put an empty lookalike at the same path. Require degraded status twice, no fallback creation and zero entries written to the replacement.
4. Restore the original directory, grant access and recreate one of the two deleted paths. Verify the genuinely absent directory disappears and the recreated one survives. Discover into a separate fresh client root. Publish one more directory via eager event flush. Compare fresh and restarted delivery after the replay tail.
5. Stop both workers and writers, then stop the three source containers. Compare directory entries, types and hashes using ordinary find and sha256sum. Exclude only the root marker.

The first fixture attempt used sync_metadata to publish a local write. That call only pulled remote changes, so the controller stayed at cut 1. The harness used explicit writer flush for checkpointed data and eager outbound flush for the replay tail. No product change was needed.

## Observed results

Both combined runs passed. Version numbers are local to each synthetic volume.

| Observation | PostgreSQL | Valkey |
| --- | ---: | ---: |
| Initial delivery at cut 2, elapsed seconds | 6.22 | 6.23 |
| Intake / delivery during interruption | 4 / 2 | 3 / 2 |
| Pending media bytes on restart | 67,108,864 | 67,108,864 |
| Collision outstanding, intake / delivery | 6 / 2 | 5 / 2 |
| Incomplete ACL scan, head / retained cursor | 7 / 6 | 6 / 5 |
| Independent discover checkpoint / delivered after tail | 8 / 9 | 7 / 8 |
| Maximum worker VmHWM sampled before stops, KiB | 132,280 | 142,612 |
| Initial RustFS interface RX / TX bytes | 62,344 / 67,195,134 | 66,106 / 67,195,200 |
| RustFS RX / TX change over two subsequent idle polls | 0 / 0 | 0 / 0 |

Initial timing includes Docker exec startup, controller access and verification. Traffic is from the dedicated RustFS container's eth0 counters, including protocol overhead. The initial logical payload was 67,108,880 bytes. The initial and recovery limit was 400 Mbit/s except during intentional interruption. RSS is the largest observed process high-water mark across the four invocations per backend. The worker cgroup reported zero OOM events. These are observations on this debug build and workload, not sustained throughput or memory guarantees.

The expected tree was specified independently of the replica and inventory. Its directories were `after-checkpoint`, `collision`, `empty` and `reborn`. There were two regular files and no additional user entries. The media oracle streams sixteen 4 MiB blocks, each filled with the next byte from decimal 60 through 75. The sparse side file contains four bytes of decimal 40, four zeros, four bytes of decimal 41 and four trailing zeros.

| File | Expected and observed SHA-256 in all four offline trees |
| --- | --- |
| media | `d0cc658e6c4e0f8f0e85dd3ce51be14e454e118ee39ea1edb6e9e2a065fd94f4` |
| side | `0585b9e7bc3fa88bb6b33a9791b2ae6382f50e16a42b064e258d3a156bd585c7` |

Docker reported all three source containers exited before verification. No studiofs process was running in the worker container. Both restarted outputs and both independent fresh outputs passed. The existing [CLI process tests](backup-cli.md) separately cover unavailable payloads and the [reconcile controls](backup-reconcile.md) cover replay gap rejection. This run exercised incomplete ACL coverage online and a real offline read after shutdown. It did not force live event-log pruning or a mid-copy controller disconnect.

## Remaining gates

Repeat the process and recovery checks after integration of the separate first-open role marker and anonymous replica lifecycle changes. The SFS-1269 tier gate still depends on SFS-1252 and SFS-1255. No tier promotion, native Windows/macOS, remote filesystem, container recreation or remount qualification. The English and Ukrainian operational notes cover this local subset only. SFS-1270 and SFS-1271 remain open.
