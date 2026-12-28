# SFS-1253 recoverable tier intent

## Purpose and decision

The owner approved eventual hot placement for requests arriving after dispatch. Preserve known protection at qualification. Unknown reference coverage still blocks demotion. Keep foreground operations independent. Serialize one pending immutable key on the existing conditional tier record so reboot or a peer takeover cannot erase an ambiguous provider operation.

## Progress and plan

- [x] Trace shared claims, metadata head conditions and lease paths.
- [x] Exercise durable intent on both controllers, restart and portable restore.
- [ ] Review independently before provider integration.

## Validation and recovery

Use two jobs, dedicated loopback services and fresh volume IDs. Reobserve before any retry. Never interpret lease loss as cancellation. Preserve the fixture logs in target/intent035. Check focused tests, formatting, check and lint.

## Discoveries and outcome

The existing per-volume coordination claim is a conditional publication token. It does not elect a worker. Use one engine-owned worker, acquire the existing renewable exclusive file lock on the reserved, collision-checked control address, then rotate the claim and retain its receipt. Recheck both the lease and the refreshed owner sample before provider I/O. Release on every exit. Lease validation and conditional publication are separate operations. A new claim fences earlier metadata results. Only provider observation can resolve an ambiguous request.

One version 3 volume envelope wraps the original v1 or v2 record while work is pending. An older optional tier reader fails closed on v3. Ordinary writers carry the existing opaque xattr. No new ordinary event or shared schema. Preserve the intent even when configuration is removed. An operator mapping change requires reconciling the original binding, never issuing work against the replacement. Completion returns to v1 or v2. Claim ownership alone never proves object membership. Verify exact original key, binding digest, published generation, policy and complete protection independently.

After dispatch, changed protection advances selection to protection reconciliation. Withdraw only the owned tag, watch for late completion and reserve selective temporary recall before advancing to restore. Clear only after terminal evidence and durable accounting. An unknown outcome occupies the slot. This first slice implements metadata transitions only. No live provider calls, history ledger, dispatcher or automatic activation. A single slot limits throughput and cannot on its own track all previously transitioned keys.

The new local v3 fixture initially returned Unsupported. Both live tests then reproduced admission without a lease. The corrected tests passed 12 policy cases, six architecture checks and both controller directions. The two-client cases include lease contention and handoff, stale claim rejection, hot intent after selection, restart and portable restore with an outstanding operation. They use synthetic identity fields on an empty published file, without claiming reference coverage or abrupt process failure. The hidden control record must be read through the policy port. A direct xattr assertion failed because ordinary access correctly hides it.

```sh
cargo test -p studiofs-meta --features redis --test tier_policy --test pg_engine_test_layout
cargo test -p studiofs-meta --features redis --test tier_policy_live -- --ignored --test-threads=1
cargo fmt -p studiofs-meta --check
cargo check -p studiofs-meta --features redis
cargo clippy -p studiofs-meta --features redis --all-targets -- -D warnings
```
