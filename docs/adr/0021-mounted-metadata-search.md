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
would exceed the budget. The default and maximum are 1,000,000. Cap larger
requests at that limit, as for v6 recursive status. Zero still resolves and
checks access to the root. For a valid root it returns zero counts, truncation
and exit 5. A search exactly filling its budget is complete if no further
visible path remains. Depth-pruned descendants and hidden names cost no budget.

[ADR 0016](0016-per-path-sync-status-and-barrier.md) uses the same local
metadata and access primitives. Released status and barrier walks hold a
snapshot, enumerate breadth first, prune local-only subtrees and aggregate
by inode. Find has its own traversal and never computes publication or
payload totals. When requested, it samples the ADR 0016 state of each
matching path's inode after releasing the walk snapshot. Directories report
their own state. Aliases count separately. A sample describes outbound work
at observation time and makes no guarantee about subsequent writes or peer
visibility. Known failures and local work keep their ADR 0016 precedence.
Without either, missing confirmation yields `unknown`. Find never waits for
publication or looks up object residency.

There are no new tables, secondary indexes, or persisted-format changes.
Measure a warm million-inode walk against a five-second target before
considering indexes.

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
relative to the mount. Carry root and result paths as original octets
(unsigned byte arrays in JSON frames), with `/` between components. Use `.`
alone for the volume root. For any other root validate each raw component
before lookup. Reject absolute paths, escapes, empty components, embedded
NUL, `.` or `..` components and names over 255 bytes. Reject trash, private
storage and internal virtual roots even if requested directly or as an
ancestor. Never descend through a symlink. Report a final symlink itself.

Validate filter schema v1 and compile the same limits on both ends.
Unknown fields, versions and invalid values fail closed.
Stream zero or more `FindBatch { entries }` frames, then exactly one
`FindDone { visited, matched, truncated }` or a typed error. Each entry
carries `rel_path`, `inode`, `type`, `size` and `mtime_ns`. Only a nonempty
`filters.sync_states` array requests `sync_state` and optional `detail`.
Omitting the array or sending an empty array skips classification entirely.
Apply the other filters first, then use one live observation for selection
and output, including when a batch splits. Count only emitted paths in
`matched`. Preserve raw path bytes end to end. Bound batches by
encoded frame size as well as entry count. Fail explicitly if one entry
cannot fit.

Keep the connection open in both directions through the terminal frame.
After sending Find, send no further requests. Closing the write half signals
cancellation, even if the client is still reading.

Admit at most two searches per mount. Reject a third immediately as busy.
During shutdown, close the stream even when the mount holds both slots
to drain workers. Use owned IPC workers outside platform callbacks. Socket
backpressure pauses production between batches without pinning a transaction. Check
cancellation between batches, cancel on disconnect or shutdown, and join
workers before releasing VFS resources. Existing health collection stays
independent. SFS-1111 implements this transport.

## CLI contract

    studiofs find <path-in-mount> [options]
    studiofs find <volume> [subpath] [options]

With two positional arguments require a volume and a relative subpath.
With one, a bare name denotes a volume even if the working directory
contains that name.
An absolute path, `.` or a path containing a native separator selects path
mode. Use `./shots` to force a relative path. On Windows recognize both
separators and reject drive-relative paths. Reject `..` before normalization.
As for [wait-synced](../../crates/studiofs/src/cli/path_sync/wait.rs),
resolve a relative path in path mode against the working directory without
following links. A volume subpath starts at the volume root.
Select the deepest containing mount through discovery, verify its session
and retain the original component spelling below the mountpoint. Strip
redundant separators and current-directory components before encoding.
Never retry a missing volume as a path or vice versa. For example,
`studiofs find shots seq01 --iname '*.exr' --type f --newer-than 7d --print0`
emits NUL-terminated absolute paths to recent frames.

| Option | Meaning |
|---|---|
| `--name GLOB`, `--iname GLOB` | Match the basename. The latter uses the folding of `dentries_by_folded_name`. |
| `--path GLOB` | Match the whole search-relative path with slash separators. Use `*` within a component and `**` across components. |
| `--regex RE` | Unanchored Rust regex on that relative path. Limit pattern input to 16 KiB, nesting to 64 and compiled size to 1 MiB. |
| `--type f`, `--type d`, `--type l` | Regular file, directory or symlink. Repetition selects any listed type. |
| `--sync-state STATE` | Select `local`, `synced`, `error` or `unknown`. Repeat to match any listed state. `unknown` never matches `synced`. |
| `--min-size N`, `--max-size N` | Inclusive unsigned integer bytes, decimal K/M/G or binary KiB/MiB/GiB. |
| `--newer-than T`, `--older-than T` | Strict mtime bounds. Accept RFC 3339 with Z or numeric offset (hours 00–23, minutes 00–59) or an unsigned duration in s, m, h, d or w. Resolve both durations against a single client time and send absolute Unix nanoseconds. |
| `--mindepth N`, `--maxdepth N` | Inclusive depth bounds. The minimum suppresses output only. The maximum prunes descent. |
| `--node-budget N` | Unsigned visible path limit. Zero truncates immediately after root validation. Values above 1,000,000 are capped. |

Combine filters with AND and evaluate in the mount during traversal. The
search-relative path at depth zero is `.`. For basename filters use the last
component of a selected subpath (including a file or link) and `.` for the
synthetic volume root.

Only matching normalizes text. Normalize patterns and each valid UTF-8 span
of the candidate to NFC, retaining intervening invalid bytes. Never change
lookup keys, resume keys, path bytes or inode identity. Both `Cafe` plus U+0301
and `Café` can match one pattern and still produce distinct paths in raw order.

Globs match the whole basename or relative path, including newlines. Use
the following rules on every host.

- `?` matches one Unicode scalar after normalization and any folding. `*`
  matches zero or more. For `--name` and `--path`, each invalid byte occupies
  one wildcard position, matches a negated class and is distinct from a
  literal U+FFFD. Neither wildcard nor a class consumes `/`.
- Only `--path` treats a whole `**` component as recursive. A leading or
  interior `**/` matches zero or more directories. A final `**` can span
  separators. Elsewhere consecutive stars act as `*`. Thus `--path '**/foo'`
  matches `foo` and `a/foo`, while `--name '**/foo'` cannot match a basename.
- Backslash quotes the next character, including inside classes. It never
  denotes a separator. For example, `**\foo` matches `xfoo` within one
  component and `a\\**` matches a literal `a\` followed by a component
  suffix. Use `{a,b}` for alternatives. Reject NUL, dangling escapes,
  unclosed classes, unmatched braces and descending ranges.
- `[éè]` selects a member, `[à-é]` selects an inclusive scalar range and
  leading `!` or `^` negates a class. POSIX named classes such as
  `[[:digit:]]` use ASCII definitions.

For `--iname` apply [dentry folding](../../crates/studiofs-meta/src/redb_engine/layout.rs)
to the whole candidate after NFC. This uses ASCII lowercase or Unicode
lowercase after lossy UTF-8 decoding (invalid sequences become U+FFFD).
Parse glob syntax before folding literal runs and individual class members.
Expand ranges in their original order, so `[Z-a]` includes `_`. Limit the
total number of explicit members after range expansion to 16,384 per
`--iname` pattern. A positive class member can fold to a sequence. `[İ]`
matches `i` plus U+0307 together. Reject such members in negated classes,
which must exclude single scalars.

Glob and regex inputs are limited to 16 KiB each and compiled with the
same nesting and size limits. Rust byte regexes default to Unicode mode,
so a Unicode atom cannot consume invalid UTF-8. An explicit byte group
such as `(?-u:\xFF)` can.

Default output is one absolute path through the mountpoint per line with
native separators. `--relative` selects paths relative to the search root.
Choose at most one of the following formats.

- `--print0` terminates paths with NUL. Both text modes write original bytes
  on Unix, including invalid UTF-8.
- `--json` returns one document with `schema_version: 1`, `entries` and
  `stats`. Stats contain `visited`, `matched` and `truncated`.
- `--jsonl` uses the [Janitor](../../crates/studiofs/src/cli/janitor.rs)
  discriminator `event`. Each line has `schema_version: 1`. Emit zero or more
  `"event":"entry"` lines with entry fields at top level, then exactly one
  `"event":"stats"` line with top-level `visited`, `matched` and `truncated`.
  Reserve `type` for file kind. Only a final stats line with `truncated:false`
  and exit 0 confirms completeness. On stream failure, leave the stats line
  absent. A budget stop emits stats with `truncated:true` and exits 5.

An entry contains `path` (selected native form), `rel_path` (slash form),
`inode`, `type` (f, d or l), `size` in bytes and `mtime` with `rfc3339` and
signed Unix `ns` fields. For each invalid UTF-8 path emit a replacement-text
display string and an additional `path_bytes` or `rel_path_bytes` array
of unsigned octets for that field. The array is authoritative and reversible.

Only `--sync-state` adds `sync_state` to JSON and JSONL entries. When the
classifier supplies a reason, include its ADR 0016 `detail` alongside the
state, for example `"sync_state":"error","detail":"sync_failed"`. Text and
NUL output remain paths only. To see state on every result, select all four
values explicitly.

    studiofs find shots --sync-state local --sync-state synced --sync-state error --sync-state unknown --jsonl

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
