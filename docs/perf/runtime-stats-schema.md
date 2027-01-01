# StudioFS Runtime Stats Schema

StudioFS exposes one cross-platform runtime stats schema for live performance
readers and benchmark reports. Windows, macOS, and Linux producers should fill
the same `RuntimeStatsSnapshot` shape from `studiofs-vfs`. Never rename a
shared counter by platform. Platform prefixes identify distinct native API
boundaries, such as macFUSE reply delivery and WinFSP future return.
Only for optional observations registered by a supporting producer does a
present zero indicate zero observed activity for that metric. An absent key
means unknown.

The current schema version is `1`.

## Legacy Linux open-cache counters

Since v0.2.0, every platform exports these 15 counters for schema 1
compatibility. Outside Linux, their zeros are unsupported placeholders.
Exclude them from activity comparisons on those platforms, even when both
snapshots contain the keys.

| Observation | Counter names |
| --- | --- |
| Open mode | `bridge.linux_fuse_direct_opens`, `bridge.linux_fuse_kernel_opens` |
| Cache decision | `bridge.linux_fuse_cache_reuse`, `bridge.linux_fuse_cache_replace`, `bridge.linux_fuse_memory_bypasses` |
| Policy and handle state | `bridge.linux_fuse_cache_disabled`, `bridge.linux_fuse_cache_write_capable`, `bridge.linux_fuse_cache_unknown_state`, `bridge.linux_fuse_cache_unknown_handle`, `bridge.linux_fuse_cache_non_regular` |
| Writer state | `bridge.linux_fuse_cache_local_dirty`, `bridge.linux_fuse_cache_active_writer` |
| Generation | `bridge.linux_fuse_cache_first_observation`, `bridge.linux_fuse_cache_generation_changed`, `bridge.linux_fuse_cache_stable_generation` |

## Mounted Access

Mounted StudioFS volumes expose the live text representation through the
root-local hidden file `.studiofs-runtime-stats`. Windows WinFSP, macFUSE, and
Linux FUSE bridges all use this same file name and the same parser-compatible
text format. The file is synthetic: it is not persisted in volume metadata, and
readers should treat each open/read as a fresh point-in-time snapshot.

## Snapshot Shape

`RuntimeStatsSnapshot` contains these stable sections:

| Section | Purpose |
| --- | --- |
| `system` | process/runtime counters such as uptime, memory, worker state |
| `bridge` | FUSE, macFUSE, WinFSP, or future bridge callback counters |
| `vfs_read` | VFS read-path calls, bytes, errors, and foreground read work |
| `vfs_write` | VFS write-path calls, bytes, barriers, and backpressure |
| `cache` | local cache hit/miss, resident bytes, dirty bytes, staging work |
| `upload_queue` | pending/active/completed upload queue state |
| `object_io` | object-store GET/PUT/DELETE calls, bytes, errors, retries |
| `metadata` | metadata read/write/commit/listener calls and latency |

Each section contains:

| Field | Meaning |
| --- | --- |
| `counters` | monotonically increasing values used for rates and totals |
| `gauges` | point-in-time values such as queue depth or resident bytes |
| `latencies` | histograms with `count`, `sum`, unit, and bucket counts |

The VFS write-path observability JSON also carries additive Linux bridge
objects. They are optional/defaultable so older snapshots and readers remain
valid:

| Object | Required diagnostics |
| --- | --- |
| `linux_fuse_open_cache` | selected policy; direct/kernel opens; keep/drop and generation replace/reuse counts; memory bypass; per-`OsCacheReason` counts |
| `fuse_async_write` | pending requests/bytes/handles/inodes; peak and per-inode depth; admission and scoped barrier waits; failures, drops, cancellations, and shutdown timeouts |
| `fuse_invalidation` | current/peak queue depth; coalescing; unobserved skips; notification failures and latency; shutdown timeout |
| `fuse_connection` | requested and negotiated `max_read`, `max_readahead`, `max_write`, background/congestion limits, and enabled capability flags |

`macfuse_open_cache` keeps its existing keys for compatibility. It adds the
defaultable counters `read_only_memory_unavailable_direct_io` and
`read_only_exceeds_memory_direct_io`. They refine read-only opens that used
`direct_io` because of host-memory telemetry. They are not part of `total`.
A steadily rising unavailable count means the memory sampler is failing.
New producers must add fields rather than rename or repurpose existing macOS
or Linux keys.

Latency histograms must expose `count` and `sum` so readers can compute interval
average latency by subtracting two snapshots. Bucket upper bounds are always
stored as inclusive nanoseconds in `le_ns`; the histogram `unit` identifies the
unit used by `sum`.

## Stable Units

Use these unit strings:

| Unit | Meaning |
| --- | --- |
| `count` | operation count, object count, or event count |
| `bytes` | byte count |
| `ns` | nanoseconds |
| `ms` | milliseconds |
| `percent` | integer percentage where needed |

Counters that represent bytes should use `bytes`, not MiB/GiB. Rate readers can
compute per-second values from two monotonic snapshots.

## Recommended Counter Names

Producers should prefer these names when the signal exists:

| Section | Counters |
| --- | --- |
| `bridge` | `read_callbacks`, `write_callbacks`, `flush_callbacks`, `cleanup_callbacks`, `close_callbacks`, `callback_errors`, `fuse_read_buffer_pool_hits`, `fuse_read_buffer_pool_misses` |
| `vfs_read` | `calls`, `requested_bytes`, `served_bytes`, `cache_hit_reads`, `cache_miss_reads`, `errors` |
| `vfs_write` | `calls`, `accepted_bytes`, `synced_bytes`, `flush_barrier_calls`, `backpressure_events`, `errors` |
| `cache` | `hits`, `misses`, `evictions`, `staged_payloads`, `staged_bytes`, `materialized_payloads`, `materialized_bytes` |
| `upload_queue` | `submitted`, `completed`, `completed_bytes`, `requeued`, `canceled`, `snapshot_pending_calls` |
| `object_io` | `get_calls`, `get_bytes`, `put_calls`, `put_bytes`, `delete_calls`, `errors`, `retries` |
| `metadata` | `read_calls`, `write_calls`, `commit_calls`, `listener_events`, `errors`, `overlay_enqueue`, `overlay_coalesced`, `overlay_batches`, `overlay_requested_operations`, `overlay_actual_operations`, `overlay_forced_barriers` |

Recommended gauges:

| Section | Gauges |
| --- | --- |
| `system` | `uptime_ms`, `rss_bytes`, `worker_threads` |
| `bridge` | `fuse_max_read_bytes`, `fuse_max_write_bytes`, `fuse_max_readahead_bytes`, `fuse_max_background`, `fuse_congestion_threshold`, `fuse_read_buffer_budget_bytes`, `fuse_read_buffer_pool_retained_bytes`, `fuse_read_buffer_pool_budget_bytes`, `fuse_write_buffer_budget_bytes`, `fuse_prefetch_concurrency`, `fuse_upload_concurrency`, `fuse_download_concurrency`, `fuse_kernel_writeback_cache`, `linux_fuse_cache_policy` |
| `cache` | `resident_bytes`, `dirty_bytes`, `evictable_bytes`, `prefetch_queue_depth` |
| `upload_queue` | `pending_depth`, `pending_bytes`, `active_uploads`, `oldest_pending_age_ms` |
| `metadata` | `pending_ops`, `inflight_ops`, `overlay_queue_depth`, `overlay_queue_bytes`, `overlay_dirty_age_ms` |

Recommended latency names:

| Section | Latencies |
| --- | --- |
| `bridge` | `read_callback`, `write_callback`, `flush_callback` |
| `vfs_read` | `read`, `fetch`, `local_cache_io` |
| `vfs_write` | `write`, `sync_data`, `payload_persist` |
| `cache` | `materialize_batch`, `cache_get`, `cache_put` |
| `upload_queue` | `queue_wait`, `upload` |
| `object_io` | `get`, `put`, `delete` |
| `metadata` | `commit`, `query`, `listener_poll` |

## Local Metadata redb

The `metadata` section exposes local metadata database measurements with the
`metadata_redb_` prefix. The prefix and section identify the serving metadata
database; these metrics do not describe `cache.redb`.

| Metric | Kind / unit | Meaning |
| --- | --- | --- |
| `metadata_redb_physical_file_bytes` | gauge / bytes | Logical file length from `std::fs::metadata().len()`; not filesystem-allocated disk blocks. |
| `metadata_redb_allocated_pages` | gauge / count | redb allocated page count. |
| `metadata_redb_leaf_pages` | gauge / count | redb user-data leaf page count. |
| `metadata_redb_branch_pages` | gauge / count | redb user-data branch page count. |
| `metadata_redb_btree_tree_height` | gauge / count | Maximum B-tree traversal distance reported by redb across tables. |
| `metadata_redb_stored_bytes` | gauge / bytes | redb key and value bytes stored in leaf pages, excluding index overhead. |
| `metadata_redb_metadata_bytes` | gauge / bytes | redb index and metadata bytes. |
| `metadata_redb_fragmented_bytes` | gauge / bytes | redb fragmented data/metadata and free-page bytes. |
| `metadata_redb_page_size_bytes` | gauge / bytes | redb page size. |
| `metadata_redb_first_local_event_seq` | gauge / count | Lowest sequence still retained in the local metadata event log. Omitted when the event log is empty or unavailable. |
| `metadata_redb_next_local_event_seq` | gauge / count | Reported exclusive next sequence; if the counter is missing or below the retained tail, diagnostics use one past the highest retained event. |
| `metadata_redb_retained_local_event_span` | gauge / count | `next_local_event_seq - first_local_event_seq`, or zero when the event log is empty. This is a sequence span, not a row count. |
| `metadata_redb_local_dentry_mutation_baseline_rows` | gauge / count | Number of local dentry authority summary rows. Omitted when the table cannot be read. It can grow with distinct local authority changes; no safe incremental reclamation cutoff is currently established. |
| `metadata_redb_local_event_log_pruned_through_seq` | gauge / count | Inclusive acknowledged/pruned-through frontier persisted in local redb. No event-log row at or below it remains; the range can include sequence gaps that had no row. Reported only when the counter can be read and is greater than zero; otherwise omitted. |
| `metadata_redb_local_event_log_pruned_rows_total` | counter / count | Local event-log rows removed since this metadata engine opened. |
| `metadata_redb_local_event_log_pruned_payload_bytes_total` | counter / bytes | Encoded event payload bytes removed since this metadata engine opened. |
| `metadata_redb_local_event_log_prune_skipped_busy_total` | counter / count | Background prune attempts skipped because a redb writer was busy since this metadata engine opened. |
| `metadata_redb_local_event_log_prune_last_rows` | gauge / count | Rows removed by the latest completed prune attempt. Omitted before an attempt, after an error, or after a busy-writer skip; a successful no-op reports zero. |
| `metadata_redb_local_event_log_prune_last_first_seq` | gauge / count | First sequence removed by the latest non-empty successful prune batch. |
| `metadata_redb_local_event_log_prune_last_last_seq` | gauge / count | Last sequence removed by the latest non-empty successful prune batch. |
| `metadata_redb_local_event_log_prune_last_payload_bytes` | gauge / bytes | Encoded payload bytes removed by the latest completed prune attempt. Omitted before an attempt, after an error, or after a busy-writer skip; a successful no-op reports zero. |
| `metadata_redb_local_event_log_prune_last_duration_ns` | gauge / ns | Elapsed time for the latest prune attempt, including attempts that error. |
| `metadata_redb_compaction_attempts_total` | counter / count | Compaction calls since this metadata engine opened. |
| `metadata_redb_compaction_compacted_total` | counter / count | Calls where redb compaction made progress. |
| `metadata_redb_compaction_no_work_total` | counter / count | Calls where redb reported no work. |
| `metadata_redb_compaction_skipped_busy_total` | counter / count | Calls skipped because a database lock or redb transaction was active. |
| `metadata_redb_compaction_errors_total` | counter / count | Calls that returned a storage error. |
| `metadata_redb_compaction_last_duration_ns` | gauge / ns | Elapsed time for the latest compaction attempt. |
| `metadata_redb_compaction_last_success_bytes_before` | gauge / bytes | Physical file bytes before the latest successful compaction. |
| `metadata_redb_compaction_last_success_bytes_after` | gauge / bytes | Physical file bytes after the latest successful compaction. |

The boolean result gauges are `metadata_redb_compaction_last_result_compacted`,
`metadata_redb_compaction_last_result_no_work`,
`metadata_redb_compaction_last_result_skipped_busy`, and
`metadata_redb_compaction_last_result_error`. Each is `0` or `1`, and exactly
one is `1` after an attempt. A busy attempt sets either
`metadata_redb_compaction_last_skip_reason_database_lock_contended` or
`metadata_redb_compaction_last_skip_reason_active_transaction` to `1`. These
Compaction counters, local prune row/byte totals, prune busy-skip counts, and
last-attempt values reset when the local metadata engine opens. The
acknowledged/pruned-through event sequence frontier is persisted in the local
redb counter table.

Physical file bytes and redb page statistics describe different things: the
file may contain free or reusable pages, and redb stored bytes are not a count
of logical StudioFS rows. The redb page gauges are best-effort and cached; a
successful sample is reused for five seconds. redb (through 5.0) exposes them
through `WriteTransaction::stats()`, so StudioFS refreshes them only when the shared
metadata writer mutex and nonblocking database read lock are available. After
the sample expires, diagnostics reads attempt a refresh; if either gate or the
refresh lock is busy, the previous sample is returned, even if stale. Page
gauges are omitted until the first successful sample. Concurrent diagnostics
reads use the previous sample while a refresh is in progress. Read-only snapshot
mounts report file-size and event-log metrics but omit page gauges because redb
4.3 exposes these statistics only through a write transaction. The stats-only
transaction is aborted without changing metadata rows. A refresh can serialize
metadata writes and durability barriers for the duration of the page/tree scan;
the cache limits repeat scans, but a single refresh can still delay writers. An
active stats reader does not take the exclusive database lock used by
compaction.
Event-sequence and physical-size metrics use separate best-effort reads.

## Foreground Read Protection

Upload workers back off while foreground reads are slow. The upload worker loop
compares the p90 latency of foreground VFS reads, over the latency window, with
`upload_queue.fg_read_latency_target_ns`; above the target it raises the
upload admission penalty and the number of upload cache-I/O slots one upload
reread takes. These metrics show whether that throttle engaged.

| Metric | Kind / unit | Meaning |
| --- | --- | --- |
| `vfs_read.foreground_p90_latency_ns` | gauge / ns | p90 latency of foreground VFS reads in the latency window (`STUDIOFS_UPLOAD_FG_READ_LATENCY_WINDOW_MS`). Omitted when the window has no samples and no recent sticky value. |
| `vfs_read.foreground_window_samples` | gauge / count | Foreground read samples in the window. |
| `vfs_read.foreground_window_bytes` | gauge / bytes | Bytes those samples returned. |
| `vfs_read.foreground_window_coverage_ms` | gauge / ms | Time between the oldest and newest sample in the window. |
| `vfs_read.active_sequential_media_reads`, `vfs_read.active_random_interactive_reads` | gauge / count | Open read streams by access class. |
| `vfs_read.foreground_local_payload_reads`, `vfs_read.foreground_local_payload_read_bytes` | counter / count, bytes | Foreground reads served by the local payload store. |
| `vfs_read.foreground_local_payload_read_io_ns` | counter / ns | Backend I/O time of those reads. |
| `vfs_read.foreground_local_payload_read_io_max_ns` | gauge / ns | Longest such backend I/O since mount. |
| `vfs_write.active_sequential_writers`, `vfs_write.active_random_writers` | gauge / count | Open write streams by access class. |
| `upload_queue.fg_read_latency_target_ns` | gauge / ns | Configured p90 target (`STUDIOFS_UPLOAD_FG_READ_LATENCY_TARGET_MS`). |
| `upload_queue.scheduler_penalty_ms` | gauge / ms | Current upload admission penalty; zero means the throttle is not engaged. |
| `upload_queue.cache_io_foreground_cost` | gauge / count | Upload cache-I/O slots one reread takes while foreground I/O is active. |
| `upload_queue.cache_io_slots_available`, `upload_queue.cache_io_slots_max` | gauge / count | Free and total upload cache-I/O slots. |
| `upload_queue.dominant_upload_pressure_boost` | gauge / count | Penalty multiplier of the dominant foreground access class. |
| `upload_queue.local_payload_reads`, `upload_queue.local_payload_read_bytes` | counter / count, bytes | Upload payload reads, including hot-buffer and staged reads. |
| `upload_queue.hot_payload_reads`, `upload_queue.hot_payload_read_bytes` | counter / count, bytes | Upload reads served from the in-memory hot payload buffer. |
| `upload_queue.staged_payload_reads`, `upload_queue.staged_payload_read_bytes` | counter / count, bytes | Upload reads served from staged payload links. |
| `upload_queue.fallback_rereads`, `upload_queue.fallback_reread_bytes`, `upload_queue.fallback_reread_cache_misses` | counter / count, bytes | Upload rereads from the local payload store. |
| `upload_queue.fallback_wait_ns`, `upload_queue.fallback_read_ns` | counter / ns | Time those rereads waited for upload cache-I/O slots, and spent reading. The foreground-idle yield and pacing delay before the slot wait are not counted. |
| `upload_queue.fallback_wait_max_ns`, `upload_queue.fallback_read_max_ns` | gauge / ns | Longest such wait and read since mount. |

## Sequential RAM Read-Ahead

Handles that a bridge opted into sequential RAM read-ahead (macFUSE read-only
`direct_io` handles) load 4 MiB chunks ahead of a sequential stream. The
`vfs_read` section counts that work.

| Metric | Kind / unit | Meaning |
| --- | --- | --- |
| `vfs_read.ram_readahead_scheduled_chunks` | counter / count | Chunk loads started. |
| `vfs_read.ram_readahead_loaded_bytes` | counter / bytes | Bytes of chunks that were loaded and installed. |
| `vfs_read.ram_readahead_hit_reads`, `vfs_read.ram_readahead_hit_bytes` | counter / count, bytes | Read callbacks served entirely from chunks, and the bytes they returned. |
| `vfs_read.ram_readahead_wait_reads` | counter / count | Hits that waited for an in-flight chunk. |
| `vfs_read.ram_readahead_discarded_chunks` | counter / count | Chunk load tasks that finished without installing their result, for example because the inode changed or the read failed. Evictions of installed chunks and cancellations that never reach load completion are excluded. |
| `vfs_read.ram_readahead_budget_skips` | counter / count | Scheduling passes that stopped because the next chunk could not acquire a slot from the 256 MiB mount-wide budget; at most one skip is counted per pass. |

## Text Representation

The local text representation is line-oriented and machine-readable:

```text
# studiofs_runtime_stats schema_version=1
gauge system.schema_version count 1
gauge system.generated_unix_ms ms 1720000000000
counter vfs_read.requested_bytes bytes 1048576
gauge upload_queue.pending_depth count 3
histogram_count object_io.get ns 12
histogram_sum object_io.get ns 36000000
histogram_bucket object_io.get 1000000 4
```

The supported line kinds are `counter`, `gauge`, `histogram_count`,
`histogram_sum`, and `histogram_bucket`. Readers must ignore comments and blank
lines. Schema readers should accept missing newer sections or fields.
Preserve missing optional observations as unknown when calculating deltas.

## Interpreting the additive I/O counters (SFS-1291)

These schema 1 counters are cumulative for a live instance. Use two fresh,
ordered samples from the same publisher and phase with matching units. Missing
observations are unknown. The mounted benchmark omits counter and latency deltas without a matching
opening value and unit. Perf warns once per section for unmatched counters.
The perf table uses a dash for unavailable values.
The diagnostic socket's older projection can omit the new counters. Use the
mounted runtime file for the complete set.

Durations ending in `_ns` sum elapsed nanoseconds. Parallel work overlaps.
Nested intervals such as VFS demand, a cache wait and a native reply must
never be added together as a wall time. Each counter is sampled independently.
An operation spanning a snapshot can contribute to different intervals at
different stages. The original scheduling windows and historical counters
retain their meanings.

### VFS completion and speculative coverage

- `vfs_read.demand_calls` counts returned results from read, read_into and
  read_into_fh, including inode-only requests. `demand_ns` includes access,
  gate wait, RAM and window paths through return. `demand_requested_bytes`
  includes errors. `demand_returned_bytes` includes only successful bytes.
  `demand_zero`, `demand_short` (positive only) and `demand_errors` are
  disjoint. Cancelled futures have no result. This is a VFS boundary. Kernel
  cache hits can bypass it and a later bridge reply can fail.
- `vfs_write.write_outcomes`, `write_outcome_ns`, `write_requested_bytes`,
  `returned_write_bytes`, `write_zero`, `write_short` and `write_errors`
  apply the same rule to inode and handle writes. Deferred fallback counts
  once. Recovery replay bypasses this accounting. Keep legacy `accepted_bytes`
  separate. Returned bytes do not measure dirty growth, durability or publication.
  `vfs_write.writer_dirty_growth_bytes` accumulates positive changes to dirty
  slice lengths, including gaps. A contained overwrite adds no growth.
  Draining leaves the cumulative value unchanged. This measures neither net
  dirty state nor physical allocation.
- Mounted deterministic writes sample `create` (including open) and
  `first_nonempty_write_buffered_acceptance` only when the respective call
  succeeds. The latter times Tokio accepting the first nonempty chunk through
  `write_all` per file. Empty files have no acceptance sample. An OS write
  error may surface on a later write or flush. Acceptance establishes neither
  OS write completion nor durability. Both samples fall within
  `application_io`. Do not add those times or bytes to the inclusive total.
  `handle_drop` measures release of the runner's handle after flush and any
  sync. The operating system close may occur later.
- `ram_wait_ns` measures pending chunk waits and `ram_copy_ns` measures copies,
  including abandoned work before fallback. `ram_ready_discards` and
  `ram_ready_discard_bytes` count explicit invalidation or trimming of ready
  slots, including previously consumed bytes. They exclude normal forward
  retirement. `ram_hint_attempts` and `demand_hint_attempts` count calls to
  hint planning before suppression or admission.
- `window_extra_bytes` counts bytes assembled beyond the caller prefix.
  `window_hit_bytes` includes reads of that prefix. The `window_` coverage
  counters exclude it. The `ram_` counters cover successful RAM hits.
  `cache.prefetch_loaded_bytes` counts payloads fetched by elected prefetch
  owners only. For `cache.prefetch_` coverage, intersect successfully assembled
  committed demand segments with tracked object offsets, excluding speculative
  tails and RAM production. This tracks subsequent logical references, without
  a claim that the cache saved an HTTP request.
- Each family reports `unique_bytes`, `repeat_bytes` and `unclassified_bytes`
  per speculative copy. At most 16 disjoint ranges are tracked per copy. On
  overflow subsequent consumption is unclassified. Object history retains at
  most 4096 entries and can miss late use after eviction. A successful scrub
  refetch clears that object's prefetch history, so later demand may go
  uncredited and measured prefetch usefulness can be understated. The three families
  describe different layers and cannot establish globally unique file bytes.

### Fetch, local I/O and native timing

- `cache.eager_hits` and `eager_misses` cover initial full probes. The
  `recheck_` pair covers mandatory post-election probes and `range_probe_`
  covers partial requests' full-cache lookups. `probe_hit_bytes` counts the
  payload returned by the cache before slicing. `probe_cancelled` and
  `probe_errors` are separate. `fill_calls` includes returned ordinary fetch
  puts, `fill_errors` their failures and `fill_bytes` successful payload bytes.
  For probes and fills, `permit_ns` includes interrupted waits. `handoff_ns`
  and `backend_ns` cover jobs whose results reached the caller.
  `direct_read_calls`, `direct_read_bytes`, `direct_read_misses` and
  `direct_read_ns` cover serial and parallel local backend read_into calls,
  including retries. These are logical backend operations. Device bytes and
  operating system page cache effects remain unknown. Scrub recovery uses
  `put_scrub_refetch` outside ordinary fill accounting, so fill metrics
  undercount total cache writes when recovery runs.
- `object_io.fetch_transit_ns`, `fetch_admission_ns`, `fetch_pacing_ns`
  and `fetch_join_ns` measure memory credit, concurrency admission,
  transfer budget acquisition and settlement, and singleflight waits
  respectively. `foreground_attempts`, `ram_fill_attempts`,
  `prefetch_attempts` and `scrub_attempts` count admitted fragment or range
  operations including retries. Foreground class can include maintenance and
  window extensions. `fetch_verified_bytes` counts successful decoded fragment
  or authenticated range output, including repetitions. Fetch retry backoff
  and the OpenDAL concurrent-limit queue have no separate timer. Neither
  delay belongs to HTTP dispatch timing.
- In `object_io`, `snapshot_payload_get_calls` counts full fragment reads that
  the mounted snapshot worker successfully authenticates and decrypts with
  SFEC. `snapshot_payload_get_bytes` sums the accepted ciphertext body lengths.
  Partial, failed or cancelled reads do not count. Later STFS decode or proof
  checks can fail without reversing either counter. Ranges sharing an object
  in one batch share the read. Repeated successful reads count again.
  These counters exclude artifact and metadata transfers and work done by a
  separate CLI worker. They measure neither HTTP attempts nor total wire
  traffic. Never add them to overlapping write-pool HTTP totals.
  A missing key means unknown. A present zero means no successful reads were
  observed and does not establish that a worker exists.
- In `object_io`, `read_pool_` and `write_pool_` identify client pools.
  `http_get_attempts`, `http_put_attempts` and `http_other_attempts` count
  transport dispatches. Redirects internal to the client are opaque.
  `http_get_headers_ns` and `http_put_headers_ns` run from dispatch to response
  headers, transport error or cancellation, including any request body transfer
  before headers. Each method has separate `header_errors` and
  `header_cancelled` counters. `http_put_success_headers` counts 2xx responses
  and `http_put_rejected_headers` counts other statuses before semantic checks.
  `http_put_submitted_bytes` sums request buffer lengths at dispatch, including
  retries, failures and cancellations. The transport owns upload streaming.
  Actual streamed and peer-received bytes remain unknown. Pool checkout,
  request reuse and precise object-to-request attribution are unavailable.
  See the connector observations below. GET body polling
  contributes `http_get_receive_ns` and `http_get_body_bytes`, including
  error responses and partial bodies. Stream EOF, stream error and drop before
  either are separate terminal observations. EOF precedes outer length and
  integrity checks. No provider charge, connection reuse or wire overhead
  can be inferred. `codec_permit_ns` covers successful admission,
  `codec_queue_ns` admission to blocking start, `codec_jobs` started jobs
  and `codec_compute_ns` worker execution through return, including errors.
  Jobs may finish after caller cancellation. Inline work is outside these timers.
- `upload_queue.worker_permits` and `worker_permit_ns` count released permits
  and their occupancy from acquisition through drop, including abandoned
  dispatch. `worker_completed` and `worker_other_outcomes` count processor
  returns only. Neither proves peer visibility.
- Linux `bridge.linux_read_full_calls` and `linux_read_full_ns` include
  dispatch through synchronous data or error reply and buffer return.
  `linux_read_reply_calls`, `linux_read_reply_errors` and `linux_read_reply_ns`
  cover the data reply alone. The existing callback timer ends before reply.

## Native read and transport observations (SFS-1365)

Compare matching keys from two snapshots of the same producer. Missing keys
in either snapshot mean unknown, including older producers. The adapters
register their own zero counters at construction. Both exclude the synthetic
stats file. Timing sums overlap with existing VFS and bridge durations.

### Accepted scope for 0.3.7

The owner accepted four measurement limits for this release. Actual streamed
and peer-received PUT bytes, per-request connection checkout and reuse, exact
first OS write completion, and per-process physical device I/O remain unknown.
The existing transport and benchmark workload stay unchanged. Timing the first
completed OS write would require OS tracing or a different workload. Linux
reports host block totals only. SFS-1330 retains invalidation attribution.

### Read handoff

For ordinary reads in `studiofs-macfuse/src/adapter.rs::queue_read_reply`,
`bridge.macfuse_read_admission_ns` runs from queue entry through dispatch
and the byte-permit decision. `macfuse_read_admitted` counts permits and
`macfuse_read_unadmitted` includes cancellation before acquisition and
admission errors. The existing async diagnostics isolate contended permit
waits. Invalid arguments rejected before dispatch are outside this population.

`macfuse_read_reply_calls` and `macfuse_read_reply_ns` cover synchronous
`Reply::read_buffer` or `Reply::error` through return. `macfuse_read_full_ns`
starts at queue entry and ends at that same handoff. `macfuse_read_errno_replies`
counts attempts to send an errno, including interruption. Independently,
`macfuse_read_reply_errors` counts failed handoffs of either kind.
`macfuse_read_reply_bytes` credits only successful data replies, including
short replies at their actual length. A successful API return cannot prove
application consumption. Fallback replies on task destruction are outside
these explicit calls. Reads of `.studiofs-runtime-stats` acquire the async
read guard before the adapter excludes them from `macfuse_read_*`. Sampling
can therefore delay invalidation even when ordinary read counters stay flat.

The following macFUSE inode invalidation counters use the same optional
schema-1 `bridge` map. A supporting adapter exports idle zeros. Missing keys
on older producers or other platforms are unknown.

All names below start with `macfuse_inval_`. Take deltas within a mount.
Counters are cumulative and sampled independently. Events can cross snapshot
boundaries. The existing resettable `fuse_invalidation` snapshot is unchanged.

* For each of `data_` and `attr_`, `deferred` counts new pending inode
  entries, `repeats` counts merges at the read gate, and `drained` counts
  entries released by the last guard. Each drained entry contributes once to
  `barrier_ns` from first insertion, including entries later filtered.
  A data request also requests attributes. These are separate populations.
* Across both kinds, `admitted_ns` counts the part of each barrier with at
  least one guard past successful byte admission through guard drop.
  `unadmitted_ns` covers the remainder with active guards only. Concurrent
  admitted guards overlap once per pending entry. Summing across entries
  yields notification time, not elapsed mount time or individual read latency.
* Per kind, `filtered` counts liveness rejections. Only live requests contribute
  to `prequeue` and `prequeue_ns`, from adapter entry for immediate requests
  or first deferral for pending ones to just before native enqueue. This
  includes any barrier and earlier work in the same flush. Do not add barrier
  time again.
* `enqueued` counts new slots, `coalesced` counts native merges by inode,
  and `closed` counts refused enqueues. `producer_waits` counts producers
  that waited for capacity once per enqueue, including shutdown wakeups.
  `producer_wait_ns` sums their condition waits through lock reacquisition.
* `notify_ok`, `notify_enoent`, and `notify_errors` partition native
  notify calls. `notify_ns` measures only those calls. `shutdown_skips`
  counts dequeued requests refused by the session guard. Shutdown can also
  clear queued work. API success does not prove kernel eviction or visibility
  to an application. Verify the reopened file contents separately.

In `studiofs-winfsp/src/context.rs::read_async`, `bridge.winfsp_read_admission_ns`
covers callback entry through dispatch and the tracker decision. Counts are
`winfsp_read_admitted` and `winfsp_read_rejected`. For admitted futures
`winfsp_read_returns` counts results at the Rust return site,
`winfsp_read_return_errors` counts errors and `winfsp_read_return_bytes`
sums successful lengths. `winfsp_read_post_vfs_ns` begins when
`read_into_fh` returns and `winfsp_read_full_ns` begins at callback entry.
Both stop before returning the result to WinFSP. Rejected or dropped futures
contribute no admitted return. The binding owns the subsequent response.
Use existing `vfs_read.demand_*` for completed VFS work across callers.

### New connection futures and PUT limits

Each instrumented `object_io.read_pool_` or `write_pool_` publishes
`http_connect_attempts`, `http_connect_successes`, `http_connect_errors`,
`http_connect_cancelled` and `http_connect_ns`. The reqwest connector layer
in `studiofs-data/src/http.rs::build_transport` times new connection futures
through success, error or drop, including DNS and TLS where applicable.
Connections can race with idle pool entries or serve multiple requests.
Subtracting attempts from requests cannot establish reuse. Pool checkout
and per-request reuse require an upstream pool assignment hook.

OpenDAL's reqwest transport 0.59.5 constructs private `HttpBufferBody` in
`ReqwestTransport::fetch`. `S3ResponseGuard::fetch` sees submitted buffers
and headers only. Even a cancelled PUT may have reached a peer. Keep streamed,
partial, retry-specific and peer byte totals unknown. A supported upstream
body-frame observer could count frames consumed per attempt and on drop.
Actual peer receipt needs separate receiver evidence. The loopback test
checks a prefix and a manual retry without changing production retry policy.

### Device and first write boundaries

Mounted benchmark JSON optionally includes
`mounted_runtime.linux_host_block_device_io.{read_bytes,written_bytes}`.
The runner samples Linux whole-device sector counters around the measured
profile, including its setup and teardown. It includes all visible devices
with a device link and no lower block devices, across all processes. Hidden
multipath devices (`hidden=1`) are excluded. Unreadable or malformed visibility
omits the sample. A missing attribute is allowed for non-NVMe devices only.
Virtual hardware may be present. This measures block-layer traffic. It cannot isolate
the cache, infer media activity behind a controller or establish durability.
Compare separately with logical cache work and process accounting.
`benchmark_engine/device_io.rs` converts 512-byte sectors after matching
disk sequence IDs. Empty sets, missing required data, over 256 entries,
device changes, regressions and overflow omit the object. Other platforms
omit it pending native device samplers with comparable scope.

In `benchmark_engine/mounted.rs::write_deterministic_file_with_buffer`,
Tokio's `File::poll_write` can return before its blocking write completes.
The next write or final flush may observe completion later. Neither timestamps
the first OS write. That field remains absent. A separate opt-in workload
using an instrumented blocking writer, or external OS completion tracing,
requires qualification before comparison. Keep the existing create, buffered
acceptance, flush, sync and handle-drop samples separate.
