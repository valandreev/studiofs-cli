# Qualified single-key dispatch and recovery

## Purpose and constraints

Use the approved eventual placement rule. Before submitting a tag, prove the exact default-policy published key has one current owner and no retained protection. Keep uncertain references protected. After submission, reconcile late protections without modifying content or imposing any wait on ordinary clients.

## Progress and plan

- [x] Reproduce missing mapping and root record acceptance.
- [x] Add a fail-closed qualification port with one bounded query per controller.
- [x] Exercise dispatch and recovery on an isolated provider and two clients.

## Validation and recovery

Use the dedicated loopback projects under target/dispatch035. Preserve logs. Two build jobs. Never issue a deletion claim. Ambiguous work remains in the existing slot. Run focused tests, check, lint, formatting and diff checks.

## Decisions and discoveries

See the isolated runs below.

## Outcome

Single-key provider reconciliation passed on isolated controllers. Automatic volume discovery, durable per-key accounting, shared demand and mounted activation remain separate gates.

## Scope of the worker

A trusted background caller supplies an owner binding, object ID, qualified operator mapping, exclusive tag authority and a fresh serialized budget decision. It must already have validated the volume's storage configuration, complete controller bootstrap and workload eligibility. The per-key worker is never invoked by foreground reads or by saving a target. It does not schedule scans, infer missing heat or report physical savings.

Use only on a normally initialized empty volume with continuous reachability maintenance or a verified portable restore which rebuilt the ledger. Do not enable on a prepopulated seed without a completed reference bootstrap. Require an exact published regular file with one link and an explicit or inherited default choice. Recheck the raw binding and published generation under the original claim, including after provider verification. A reverse lookup climbs at most 64 directory levels and refuses missing, ambiguous or unpublished bindings, dot-prefixed components and manual ancestor selections. No folded-name fallback or global namespace traversal.

PostgreSQL uses one read-only statement at the expected volume UUID and head. Valkey uses a read-only script on the same controller keys as the Janitor plus the inode edge and trash authority. The expected edge and exactly one owner are required. A missing open interval, prior closed interval, matching snapshot cut, GC candidate, unsettled upload or any trash authority blocks admission. These conservative exclusions can prevent convergence on otherwise usable objects. A successful sample does not exclude changes after the check. Revalidate lease, token and identity on every mutation. No deletion claims or rule modifications.

A durable operation binds the exact object and encoded length, authenticated payload digest, endpoint, bucket, volume UUID, key, release, named tier and reserved tag. Reobserve before retrying. A new protection changes the operation to Protect. Withdraw only the reserved tag and observe possible late cold completion. A cold object needs a separate capacity decision before recording Restore and submitting a one-day temporary restore. An absent header after a possibly accepted POST cannot justify replay. Keep the slot reserved until terminal evidence and caller-owned durable accounting. A lost reply or never-completed transition may require intervention. Repeated full verification is intentionally limited to the single selected candidate and is unsuitable for inventory scanning.

## Eventual hot and native renewal

Only RustFS moves data between tiers. The worker can verify authenticated bytes through the original key, update the reserved selection within the original tag set and request temporary return using S3 RestoreObject. It never copies or reuploads payloads, accesses a destination, installs a rule or changes object deletion authority. A later hot request may arrive after RustFS has begun work. Withdrawing selection cannot undo that work or promise local service. Pending protection, observed storage class and temporary service deadline remain distinct.

The tested transition-only rule belongs to the operator. The adapter permits a one- or three-day native request only on the qualified deployment. Renewal must reference the exact current completed deadline and extend it. Require a fresh budget and protection decision, then observe the new deadline through original-key HEAD. This worker performs the initial one-day request only. Unconfirmed renewal, stale evidence, absent headers after restoration and deadline crossings reserve uncertainty. Neither the deadline nor a successful GET proves physical cleanup.

## Reproduction and evidence

Use the qualified disposable transition rule and isolated controller environment described by the [provider report](../sfs-1242-provider-qualification.md) and [intent plan](sfs-1253-tier-intent.md). The live fixture seeds unique keys via ordinary conditional creation, uses portable metadata restore for reachability, then exercises the background worker. The test supplies synthetic drain and recall allowances to isolate authorization and recovery. It does not measure volume convergence.

Both hardening tests failed before the mapping and root guards. Dispatch qualification initially returned Unsupported. The first root-only provider run passed. Moving the file under project/clips reproduced Unsupported before the bounded ancestor check. Both live tests passed on PostgreSQL and Valkey after the fix. They covered a protected ancestor, a shared payload with a separate hot owner, snapshot admission at a fixed head, rejection at the final PUT guard, an explicit peer hot change after tag submission, takeover, stale-worker rejection, changed tag binding rejection, unrelated tag preservation, no capacity, native temporary recall and exact original-key decoded full and range reads before and after recall. The provider can finish before or after the peer edit. The test waits for observed completion before the successor reconciles. It does not establish a deterministic internal queue order or abrupt process crash.

The isolated source lifecycle and versioning XML matched the pre-test bytes. Logs are under target/dispatch035 including red.log, admit-red.log, dispatch.log, nested-red.log, final.log, headers.log and validate.log.

```sh
cargo test -p studiofs-meta --features redis --lib -- tier::intent::tests
cargo test -p studiofs-meta --features redis --test tier_policy --test pg_engine_test_layout
cargo test -p studiofs --test tier_live -- --ignored --nocapture --test-threads=1
cargo test -p studiofs-data --lib -- store::tier
cargo test -p studiofs-vfs --test tier
cargo test -p studiofs --test architecture_vocabulary_test
```

## Review follow-up

The first review found that an unflushed unlink could hide a published hot alias and that losing the original path could strand a pending selection. The live command above reproduced all three initial failures (pending alias unlink, moved file and hidden ancestor) with two passing controls. Qualification now requires both published and merged link counts to be one. A hidden ancestor requires protection. If an already selected binding disappears, a successor revalidates the coordinator and advances the durable original object to Protect. A missing binding cannot authorize a new selection.

The same command passed all six tests on PostgreSQL and Valkey with the disposable RustFS pair, including an additional snapshot-pinned unlink after dispatch. Lifecycle and versioning XML stayed byte-identical. Formatting, check and all-target Clippy with warnings denied passed for studiofs-meta (redis enabled), studiofs-vfs and studiofs. See target/recover035/{red,green,headers,gate,ids,cleanup}.log.
