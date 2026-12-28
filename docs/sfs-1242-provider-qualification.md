# SFS-1242 — RustFS provider qualification, 2026-12-27

For current activation and the limits of approximate logical accounting, see the [mounted workflow](manual-tier.md). The following STOP records the original qualification.

**STOP for exact per-volume local residency and automatic hot-quota decisions.**
The [issue](https://linear.app/valandreev/issue/SFS-1242) remains unqualified
as a whole. Native manual transition and read-through passed a narrower
provider check. Stage A is incomplete. Hold SFS-1243 for review and a controller
decision. No StudioFS behavior, payload identity or logical quota changed.

## Scope and reproduction

StudioFS base `af4434503b3ae276a6e40b1c1c312b38890bfa78`. The
[fixture](../docker/compose.e2e.yml) tracks a floating tag. Both disposable
Linux single-node servers used the local image behind that tag, pinned to
`rustfs/rustfs@sha256:2b7ab5b97481d4670de29826b09999ec809ad94e1825cec39642023477742620`.
Health reported 1.1.0. Image revision and peeled upstream
[1.1.0](https://github.com/rustfs/rustfs/tree/1.1.0) agreed at
`6fcef9a75995e4e97ac5c65b07c06ab853b0b8af`. No inference about deployed versions.

Use two fresh unversioned buckets with separate generated credentials, isolated
Compose names, loopback-only dynamic ports and 512 MiB tmpfs per data directory.
Set source scanner start delay to 2 s and cycle to 3 s. Use path-style S3,
us-east-1, boto3/botocore 1.45.8, no retries and a 6 s read timeout. Register
`ARCH1242` via signed PUT `/rustfs/admin/v3/tier` with type `s3`, destination
`http://cold:9000` inside the project, bucket `sink1242`, prefix `archive`,
empty storage class. The second RustFS simulates only the S3 interface of B2.
No real B2, billing, WAN, cluster, native mounts or historical binaries tested.

## Manual operations and eligibility

Use source bucket `source1242`. Install an independent enabled 30-day transition
on `independent/`, then read, merge and PUT the full rule set. Add enabled
day-zero transitions to ARCH1242 with an AND of prefix and tag `tier=move`.
Include `ObjectSizeGreaterThan=0` only on B and D. GET retained the independent
rule through both updates (five final rules). No expiration rules. A subsequent
ordinary write under that prefix read back and stayed STANDARD during observation.
This tests serial coexistence only. A full lifecycle replacement can lose concurrent
edits. Preserve other tags and bucket-wide minimum settings too.

Generate tiny with Python 3.14
`zstandard.ZstdCompressor(level=3).compress(random.Random(1242).randbytes(4096) * 256)`
(zstandard 0.26.0). Use independent `random.Random(seed).randbytes(size)`
for edge, large, plain and wrong with seeds 1–4 respectively. Repeat the same
bytes per prefix. These model stored sizes, without the StudioFS
[STFS/SFEC envelope](adr/0015-adaptive-zstd-payload-compression.md).

| Prefix and input | Minimum on lifecycle PUT | Observed ARCH1242 | Stayed STANDARD |
| --- | --- | --- | --- |
| A, `vola/`, tagged before rule | omitted | 4,205, 131,071 and 131,072 B | plain 180,000 and wrong 181,000 B |
| B, `volb/`, tagged on upload under rule | omitted, explicit size filter | same three | same two |
| C, `volc/`, ordinary PUT then PutObjectTagging | `all_storage_classes_128K` | 131,072 B | 4,205 B |
| D, `vold/`, ordinary PUT then PutObjectTagging | same, explicit size filter | 4,205 and 131,072 B | none |

A/B matching objects retained `owner=q` and `tier=move`. Wrong carried
`tier=keep` and plain had no tags. First paired LIST observation 46 ms from
the start of policy setup already saw six destination objects. C/D tag writes
retained ETags and immediate HEAD showed no class header. From the last tag
request, LIST showed four STANDARD at 16 ms, both large transitioned at 2.768 s
and D tiny at 3.074 s. C tiny remained STANDARD through final verification.
These are sample observations with accelerated scanning, no latency guarantee.
The [evaluator](https://github.com/rustfs/rustfs/blob/1.1.0/crates/lifecycle/src/core.rs#L431-L465)
explains the size override. Do not assume a default across clients.

Signed POST `/rustfs/admin/v3/ilm/transition/run` dry run over D before placement
reported two scanned and two eligible. Later C reported one already transitioned
and one skipped non-transition. Limits 0 and 100001 returned 400 InvalidArgument,
10 succeeded. [Source limits](https://github.com/rustfs/rustfs/blob/1.1.0/rustfs/src/admin/handlers/ilm_transition.rs#L350-L380)
are 1–100,000 objects (default 10,000) and 1–3,600 seconds when supplied.
Neither dry run nor tag acceptance proves completion.

## Integrity and restore evidence

- Final ListObjectsV2 and HEAD agreed on size and class for 16 originals
  (14 samples plus two class controls). Full bytes and bytes 1–5 matched all
  16. The nine destination GET bodies matched the expected multiset exactly
  under opaque `archive/ilm/transition-transactions/` keys. Duplicate inputs
  preclude mapping individual remote keys by content alone. Before and after
  restore, all ten A/B originals also passed full GET and HTTP 206 bytes 33–201
  with exact Content-Range. All six remote bodies remained intact.
- RestoreObject on A tiny rejected zero days (400 InvalidRequest). One day
  returned 200. HEAD showed completed restore after 108 ms with expiry
  2026-12-29 00:00 UTC. Renewal for three days returned 200 and HEAD showed
  2026-12-31 00:00 UTC after 5 ms. A large completed the one-day probe in
  108 ms. Class remained ARCH1242. Actual post-expiry removal and read-through
  remain unverified. The [expiry evaluator](https://github.com/rustfs/rustfs/blob/1.1.0/crates/lifecycle/src/core.rs#L1352-L1372)
  requires completed transition and time strictly past expiry. A deadline alone
  cannot establish reclamation.
- Disconnecting only the destination from the fixture network left A tiny,
  A large and A plain readable in full and by range. Corresponding unrestored
  B tiny and large failed all four reads (one timeout, three InternalError).
  Reconnecting restored access. Remote availability matters even for unchanged
  clients. Budget for remote requests, transfer, restore traffic and overlapping
  storage. Local timings provide no real-provider cost or latency estimate.
- STANDARD and REDUCED_REDUNDANCY PUT/read succeeded. Both rejected restore
  (403 InvalidObjectState). STANDARD_IA, GLACIER, DEEP_ARCHIVE,
  INTELLIGENT_TIERING and EXPRESS_ONEZONE returned 400 InvalidStorageClass
  on PUT. Ten tags succeeded, eleven returned 400 InvalidTag and ten remained.
  No named-tier PUT, same-key copy, source deletion or payload rewrite.
  In-place class migration preserving immutable verification is unqualified.
  Ordinary untagged operations demonstrate API compatibility only.

## Why accounting fails

Two confirmed local restores added 135,277 readable payload bytes on A.
Before restore and again after a newer scan, the following observations were
identical despite the difference between A and B.

| Observation | Evidence and limitation |
| --- | --- |
| Admin v3 `usage/source1242?prefix=vola%2F` | 627,348 B across five objects, identical to B. Includes transitioned logical bytes once. One of one sets reporting, compacted and partial subprefixes. Snapshot timestamps advanced from 1798408544 to 1798408584. The [cache](https://github.com/rustfs/rustfs/blob/1.1.0/crates/scanner/src/prefix_usage.rs#L15-L45) can lag 30 s in addition to scan delay. |
| Admin v3 `tier-stats` v2 | ARCH1242 532,696 B / six, STANDARD 722,008 B / five, reduced redundancy 8 B / one. No second charge for restores or volume dimension. [Scanner classification](https://github.com/rustfs/rustfs/blob/1.1.0/crates/scanner/src/scanner_folder/item_actions.rs#L616-L623) selects the transitioned tier. After C/D, inventory briefly reported `not-accounted` while activity showed nine transitions, later `accounted` with 799,045 B / nine remote. Activity cannot replace inventory. |
| Original keys | LIST with optional RestoreStatus omitted it for all five A keys. HEAD exposes per-key restore completion and deadline. Listing then issuing one HEAD per key costs O(objects), spans concurrent changes and cannot prove physical eviction or account for delayed cleanup. |

**Owner choices.** Keep exact accounting mandatory and defer until a provider
can expose fresh per-prefix resident bytes including temporary copies, then
repeat through actual expiry. Alternatively approve a narrower manual-only
Stage A scope after review. Show requested tags, observed class and last HEAD
restore state separately, with observation time and unknown on failures.
Keep observed hot bytes unknown even after successful reads. Require the
existing provider rule and explicit size eligibility. Limit movement to native
tag-triggered transition and temporary restore. No permanent promotion,
same-key migration, inferred savings, automatic eviction or Stage B enforcement.
Neither choice needs a second StudioFS data plane.


## Versioned destination probe

A separate isolated RustFS 1.1.0 test (revision
`6fcef9a75995e4e97ac5c65b07c06ab853b0b8af`) paired an unversioned
source with a versioned destination. Native `ARCH1242` transition and
temporary restore preserved the original-key 4,096-byte GET (SHA-256
`c8f5d0341d54d951a71b136e6e2afcb14d11ed8489a7ae126a8fee0df6ecf193`)
and 169-byte range (206). The completed restore retained the same
destination version. Source DELETE returned 204. HEAD of that exact
destination version then returned 404 and listing showed zero versions
and zero delete markers. RustFS owns this remote data. Keep an independent
backup and never apply arbitrary expiry or manual version deletion there.
This test establishes neither real B2 behavior nor natural restore expiry.
