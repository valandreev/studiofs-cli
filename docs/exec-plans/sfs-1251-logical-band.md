# SFS-1251 bounded logical hot budget

## Purpose and context

The owner accepts a ten percent operating band around the shared target. Preserve ADR 0023 reference safety, foreground independence and ordinary write admission. Validate a pure budget calculation independently of the missing admission reservation. No dispatch from a live volume.

## Progress

- [x] Inspect pinned provider routing and reproduce snapshot admission on both controllers.
- [x] Exercise isolated lifecycle and temporary recall, process interruption and destination outage.
- [x] Test the feedback decision against the initial fixed lower watermark prototype.
- [x] Exercise a second write burst using the feedback decision and run validation.

## Plan of work and interfaces

Evaluate an as-of interval for unique encoded keys. Supply known logical hot bytes and unresolved bytes including all outstanding reservations. Bound age and uncertainty. Do not infer eligibility from the result. Use two build jobs. Keep fixture code and evidence in target/auto035.

## Decision log

Count a reservation once even when two paths reference a key. Demand must be independently attributed. Limit demotion by known hot bytes and recall by the upper bound. Require a fresh decision after every serialized batch.

## Validation and acceptance

Prove the 6 TB case, uncertainty, hysteresis, arithmetic limits, stale samples and recovery. Compare raw synthetic fixture outcomes with original-key HEAD and exact full and range bytes. Run focused tests, formatting, check, Clippy and diff checks.

## Idempotence and recovery

Use unique disposable Compose projects with a fresh prefix. Reobserve the durable per-key journal on restart. Unpause the isolated destination on exit. Remove only these fixtures.

## Surprises and discoveries

The same publication claim survived replacement of a snapshot at cut 6. A cold HEAD succeeded through a destination outage while GET timed out.

## Outcomes and retrospective

The isolated feedback test passed. Mixed-client admission and automatic dispatch remain blocked.

## Operating contract

The upper bound is the sum of known logical hot and unresolved encoded bytes. Each canonical key contributes once. For a 6 TB target, start a drain when known hot exceeds 6.6 TB. The chosen 5.7 TB stop leaves 0.3 TB for repeated demand before reaching target. Never drain more than known hot minus the stop. This keeps the lower bound at least 5.7 TB in a closed, stable inventory even if all unresolved bytes are cold. Reserve a recall against the upper bound before dispatch. Never infer user demand from verification traffic. A crossed upper threshold without a confirmed lower-bound excess requires reconciliation before starting a drain.

The caller must reject unknown sizes, incoherent cuts, missed revisions, stale authority and unqualified providers. Unresolved bytes above 0.6 TB or an expired age bound pause decisions. For a rotating scan, maintain versioned partitions, invalidate changed keys on admission, count unrefreshed rows as unresolved and bound age at decision time. Never extrapolate from sampled proportions. A continuing stream of ambiguous restore expiries can exhaust the uncertainty allowance. Require independently qualified post-expiry evidence before returning those keys to remote credit. This calculation supplies no physical free-space guarantee.

## Admission gate

The [two-client regression](../../crates/studiofs/tests/tier_live.rs) reproduces snapshot removal and replacement without invalidating the publication token. A preflight check alone cannot reserve the interval between tag acceptance and lifecycle completion. A coordinator epoch fences metadata result commits only. A delayed old sender can still reach the provider.

A strict reservation would need one immutable identity and verified single owner per key, generation, mapping, policy and reference revisions, plus durable outstanding intent. In one transaction check PostgreSQL current edges and pin intervals, or in one Valkey operation check the expected forward edge, exact count and cut membership. Require separate proof for aliases, trash, active uploads, local drafts and retained leases. Admit no conflicting change until confirmed completion or proven nonexecution. An ambiguous timeout, lost coordinator or tag removal cannot release this reservation. No database lock spans network I/O.

Existing PostgreSQL writers can capture a cut under a shared metadata lock without consulting a new reservation. Valkey's checksum-frozen library admits operations outside an additive script. Neither can enforce this protocol for mixed clients today. A new opt-in protocol enforcing participation across all writers and admission paths requires a compatibility decision. Allowing later protected references to transition would separately change the protection guarantee. Neither is assumed. The budget is independent of write admission and no mounted dispatch is installed.

## Evidence and reproduction

The initial fixed 90% prototype failed three cases. Stopping at 100% left no recall room and failed a fourth. The initial class-only check incorrectly credited a pending transition as remote (four passed and one failed). Requiring fresh, settled evidence fixed the fifth case. Use two jobs and the dedicated loopback pair from [provider qualification](../sfs-1242-provider-qualification.md). Only run the ignored case against an isolated owner-controlled empty fixture with the specified tag rule.

```sh
cargo test -p studiofs-vfs --lib -- tier::budget
cargo test -p studiofs-vfs --test tier_budget -- --ignored --nocapture
cargo fmt -p studiofs-vfs --check
cargo check -p studiofs-vfs
cargo clippy -p studiofs-vfs --all-targets -- -D warnings
```

Five unit tests and one encrypted fixture passed. For the closed manifest of 76 unique 728-byte keys, the 43,680-byte target produced successive known hot observations of 55,328, 51,688, 48,048, 44,408 and 41,496 bytes, then 42,224 after a simulated demand signal and a real temporary restore. All 76 original keys passed decoded full and range checks through the second store, plus the recalled key again. Scan ages were 133–173 ms. These are tiny synthetic measurements. There is no evidence of sustained multi-terabyte convergence.

A separate run of the previously built tier_live_shared_reference binary passed on disposable PostgreSQL and Valkey and reproduced the admission gap. The earlier raw feedback harness observed 71 → 57 → 58 units after a burst and refused a decision with seven unresolved units. The independent raw interruption and outage exercise used a local journal. Neither exercises a distributed coordinator. Logs remain under target/auto035 and target/resume035. Both Compose pairs were removed.
