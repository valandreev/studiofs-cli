# Manual S3 provider adapter

## Purpose and context

SFS-1246 and SFS-1247 follow ADR 0023 and the SFS-1242 qualification report. Work only inside the data layer. The provider has no authority to resolve paths or select references. The caller owns publication and generation checks. Ordinary reads, writes, encryption and lifecycle rules remain unchanged.

## Progress

- [x] Read both issues and trace DataStore signing, preparation and authenticated full and range reads.
- [x] Test capability refusal and implement the optional interface.
- [x] Verify original keys on an isolated pair of RustFS 1.1.0 endpoints.
- [x] Run focused checks.
- [ ] Independent exact commit review.

## Plan of Work

Use the existing supplied credential pair or holder, OpenDAL transport and SigV4. Require explicit qualification for conditional fresh creation, exclusive tag ownership and native restore. Keep the destination and bucket administration outside the adapter. Observe class and restore headers separately from desired tags. Never infer physical residency.

## Concrete Steps

Run cargo test -p studiofs-data --test tier_provider. Use a unique loopback Compose fixture under target for the ignored live case. Limit builds to two jobs. Check formatting, Clippy and the scoped diff.

## Validation and Acceptance

Require safe refusals, conditional create, preserved tags, separate request and observation states and exact encrypted payload round trips through the ordinary read APIs. No historical builds or mounted claims.

## Idempotence and Recovery

Bound reads and observe after ambiguous writes. Never retry a mutation blindly. Remove only this run's disposable services and secrets.

## Interfaces and Dependencies

DataStore and its existing transport supply the source endpoint only. Use no destination credentials in StudioFS.

## Surprises & Discoveries

Initial build of the new test failed on the missing module and adapter methods. The first working adapter passed a live round trip but a repeated selection returned Unchanged for a wrong STFS digest. Verification now precedes the idempotent tag check. One malformed XML test caught acceptance of ambiguous input. Check the entire document and exact namespace before replacing tags. One injected 403 showed that tag denial discarded a valid HEAD. Keep the tag result independently fallible.

## Decision Log

Keep class migration unsupported. Accept only explicitly qualified immediate-read classes on fresh keys.

## Artifacts and Notes

Local logs under target/provider.

## Outcomes & Retrospective

The opt-in port is [DataStore::tier_provider](../../crates/studiofs-data/src/store/tier.rs). It reuses the original endpoint and supplied credentials. No connection is opened during configuration. The caller attests deployment version, immediate-read and conditional creation support, ownership of the reserved tag and exclusive whole-tag-set update authority. Without those guarantees leave the corresponding capability absent. No portable tag CAS exists. Revalidate publication, generation and retained references before dispatch and again before committing results. A returned fresh identity still needs ordinary publication. No VFS wiring here.

The native path also reads the source bucket versioning and lifecycle configuration before mutations. Missing read permission, unsupported XML, enabled or suspended versioning, overlapping rules, incorrect prefix, tag, size or destination class, or any expiration action fail closed. Even unrelated unsupported rule shapes can disable the operation. Lifecycle checks and tag writes are separate requests. The operator must keep configuration stable during dispatch. Only path-style endpoint roots with simple unescaped bucket and prefix components are supported.

Each control request has a ten-second timeout. Retry GET or HEAD once after 100 ms on unknown outcome. Never retry mutations automatically. Mutating a published payload requires one bounded full authenticated read for STFS SHA-256 and encoded length, including before requesting restore. Budget this extra transfer. A failed read-through can block restore. The MD5 header covers S3 XML transport only. No ETag checksum assumption. Coalesce an observed ongoing or already-completed restore. Allow one or three days and require a matching deadline for renewal. No promise of exactly-once dispatch or automatic retry after a lost reply.

### Reproduction and results

Use two disposable RustFS 1.1.0 servers with the image, unversioned buckets, ARCH1242 destination, accelerated scanner and independent rule from the [qualification report](../sfs-1242-provider-qualification.md). Replace the sample volume rules with one enabled day-zero transition on the AND of prefix `vol/objects/`, `tier=move` and `ObjectSizeGreaterThan=0`. Set the 128K bucket minimum. The operator alone configures the tier and fixtures. Provide only the source loopback socket address and synthetic key pair as STUDIOFS_TEST_TIER_ADDRESS, STUDIOFS_TEST_TIER_ACCESS and STUDIOFS_TEST_TIER_SECRET for the two ignored tests.

```sh
cargo test -p studiofs-data --lib -- store::tier http::tests store::tests::datastore_signs_with_replaced_credentials store::tests::prepare_payload_policy_off store::tests::payload_range
cargo test -p studiofs-data --test tier_provider
cargo test -p studiofs-data --lib store::tier::tests::preserve_metadata -- --ignored
cargo test -p studiofs-data --test tier_provider -- --ignored --nocapture
cargo fmt -p studiofs-data --check
cargo check -p studiofs-data
cargo clippy -p studiofs-data --all-targets -- -D warnings
```

On flashnas the four test runs passed 28, 3, 1 and 1 cases respectively. Formatting, check and Clippy passed. Control scripts outside StudioFS observed HTTP 412 and unchanged bytes on a second conditional PUT for each permitted class. The final live test used `vol/objects/e0b3/9c09a6c753d9e0b3/0`. A 262,144-byte deterministic payload became 728 encrypted bytes with Zstd. The uncompressed control used 262,318 bytes. Exact decoded full reads and bytes 65,530 through 65,609 matched before and after transition, one-day restore, three-day renewal and tag withdrawal. The renewed HEAD retained ARCH1242 and reported 2026-12-31 00:00 UTC. The ordinary legacy-key control retained user metadata and its unrelated tag across tag changes.

Across the fixture runs, an independent read-only audit matched five transitioned original ciphertext bodies to the destination multiset and found unchanged lifecycle XML. Disconnecting only the disposable destination made the unrestored original `vol/objects/44e5/919484d732cb44e5/0` time out despite a successful ARCH1242 HEAD. Reconnecting recovered the exact body and bytes 33 through 201. Pending restore, 403, lost POST reply and transient HEAD retry were injected transport cases. No live expiry or physical residency qualification, billing evidence, automatic quota, real B2, historical binary or mounted gate. [ADR 0023](../adr/0023-manual-tier-policy.md) remains binding.
