# Metadata search is served by the mounted process

Status: accepted (SFS-1070, SFS-1108). This records the 0.3.4 contract.
The [validation matrix](../local-first-validation-matrix.md#metadata-search-gate-adr-0021)
separates local proof from future IPC, performance and mounted acceptance.

## Context

Artists search large shot trees while frames are still being written. A
kernel round trip per entry costs time and a second reader would miss
in-memory state. The mount owns redb's exclusive file lock. A read-only open
cannot repair the database. Search always needs the running mount, even for
a local volume. There is no offline open, network query or payload read.

## Decision

Use the mount's local serving view. Merge ordered base and overlay directory
cursors by raw name within each parent. Respect name and inode tombstones,
remote namespace visibility, [scratch](0014-local-only-scratch-layer.md)
and admitted creates still waiting for commit. Use the same attributes as
getattr, including dirty writer length, dirty timestamps and pending parent
updates. Keep StudioFS ACL visibility, including inherited restrictions.
Owner-only diagnostics authentication authorizes the request. There are no
additional per-directory POSIX permission probes.

Visit the search root first at depth zero. Visit siblings in byte name order
and descend into each directory before the next sibling (pre-order DFS).
Include scratch descendants. Exclude trash, private storage and internal
virtual entries. Report symlinks themselves, never follow them, and report
each hard link by path. Keep a stack of resume names and a bounded batch.
Do not sort or materialize a directory, teach the prefetcher, touch payload
cache recency, or open files. Take VFS locks singly in the documented
[order](../../crates/studiofs-vfs/src/lock_order.rs), with none held at
callbacks or waits.

Refresh the read transaction after about 4,096 entries or 50 ms, whichever
comes first. Resume strictly after the last raw name. This is a live search.
Concurrent changes can be missed or appear under a new name. There is no
point-in-time guarantee. Count visible paths visited, including the root and
nonmatches. Stop with explicit truncation only when another eligible path
would exceed the budget (default 1,000,000). Depth-pruned descendants and
hidden names cost no budget.

[ADR 0016](0016-per-path-sync-status-and-barrier.md) uses the same local
metadata and access primitives. Released status and barrier walks hold a
snapshot, enumerate breadth first, prune local-only subtrees and aggregate
by inode. Find has its own traversal and never computes publication or
payload totals. A future decision can add `--sync-state`. There are no new
tables, secondary indexes, or persisted-format changes. Measure a warm
million-inode walk against a five-second target before considering indexes.

## Diagnostics v7

The [released protocol](../../crates/studiofs/src/diagnostics.rs) has
session maximum 6 and discovery 5. Keep discovery at 5 and negotiate the
highest mutually supported session through authenticated SessionInfo.
Preserve volume, UUID, process and session identity checks on the same
connection and existing owner-only Unix socket or Windows pipe controls.

| Client and mount | Required behavior |
|---|---|
| Legacy v5 or no version offer against v7 | Return a v5 session and continue serving existing requests. Preserve v5 collection in both directions. |
| 0.3.3 client offering v6 against v7 | Return exactly v6. Keep PathStatus paging, WaitSynced tokens and existing diagnostics working. |
| v7 client against v6 or v5 | Use supported older operations, including status and wait on v6. Reject Find with a clear unsupported-version error before sending its tag. |
| v7 against v7 | Enable Find on the verified session. |

Use a distinct `Find { root, filters, node_budget }` request. Resolve root
relative to the mount, reject escapes and symlink traversal, and leave a
final symlink unresolved. Validate filter schema v1 and compile the same
limits on both ends. Unknown fields, versions and invalid values fail closed.
Stream zero or more `FindBatch { entries }` frames, then exactly one
`FindDone { visited, matched, truncated }` or a typed error. Each entry
carries `rel_path`, `inode`, `type`, `size` and `mtime_ns`. Reserve optional
`sync_state` for later. Preserve raw path bytes end to end. Bound batches by
encoded frame size as well as entry count. Fail explicitly if one entry
cannot fit.

Admit at most two searches per mount. Reject a third immediately as busy.
Use owned IPC workers outside platform callbacks. Socket backpressure
pauses production between batches without pinning a transaction. Check
cancellation between batches, cancel on disconnect or shutdown, and join
workers before releasing VFS resources. Existing health collection stays
independent. SFS-1111 implements this transport.

## CLI contract

    studiofs find <path-in-mount> [options]
    studiofs find <volume> [subpath] [options]

Resolve the owning running mount through discovery. For example,
`studiofs find shots seq01 --iname '*.exr' --type f --newer-than 7d --print0`
emits NUL-terminated absolute paths to recent frames.

| Option | Meaning |
|---|---|
| `--name GLOB`, `--iname GLOB` | Match the basename. The latter uses the folding of `dentries_by_folded_name`. |
| `--path GLOB` | Match the whole search-relative path with slash separators. Use `*` within a component and `**` across components. |
| `--regex RE` | Unanchored Rust regex on that relative path. Limit pattern input to 16 KiB, nesting to 64 and compiled size to 1 MiB. |
| `--type f`, `--type d`, `--type l` | Regular file, directory or symlink. Repetition selects any listed type. |
| `--min-size N`, `--max-size N` | Inclusive unsigned integer bytes, decimal K/M/G or binary KiB/MiB/GiB. |
| `--newer-than T`, `--older-than T` | Strict mtime bounds. Accept RFC 3339 with offset or an unsigned duration in s, m, h, d or w. Resolve both durations against a single client time and send absolute Unix nanoseconds. |
| `--mindepth N`, `--maxdepth N` | Inclusive depth bounds. The minimum suppresses output only. The maximum prunes descent. |
| `--node-budget N` | Override the visible path budget. |

Combine filters with AND and evaluate in the mount during traversal. Match
names and patterns in NFC without changing output bytes or traversal order.
The search-relative root is `.`. Use its actual basename for name filters.
Default output is one absolute path through the mountpoint per line with
native separators. `--relative` selects paths relative to the search root.
Choose at most one of the following formats.

- `--print0` terminates paths with NUL. Both text modes write original bytes
  on Unix, including invalid UTF-8.
- `--json` returns one document with `schema_version: 1`, `entries` and
  `stats`. Stats contain `visited`, `matched` and `truncated`.
- `--jsonl` streams one entry per line, then a stats record. Each line
  includes `schema_version: 1`. A missing terminal record means incomplete.

An entry contains `path` (selected native form), `rel_path` (slash form),
`inode`, `type` (f, d or l), `size` in bytes and `mtime` with `rfc3339` and
signed Unix `ns` fields. For each invalid UTF-8 path emit a replacement-text
display string and an additional `path_bytes` or `rel_path_bytes` array
of unsigned octets for that field. The array is authoritative and reversible.
Stream as results arrive except for the single JSON document. Ctrl+C closes
the connection. A broken stdout pipe exits quietly.

| Exit | Meaning |
|---|---|
| 0 | Complete, including no matches |
| 1 | Invalid arguments, unsupported protocol or other error |
| 2 | Reserved for timeout |
| 3 | No running mount or mount lost |
| 5 | Budget exceeded. Warn on stderr and mark partial output truncated. |
| 6 | Mount busy |
