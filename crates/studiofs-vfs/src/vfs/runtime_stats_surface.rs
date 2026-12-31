use studiofs_meta::{
    Ino, InodeAttr, LocalStorageCompactionResult, LocalStorageCompactionSkipReason,
    LocalStorageDiagnostics, ROOT_INO,
};

use super::{
    RuntimeLatencyHistogram, RuntimeScalarMetric, RuntimeStatsSection, RuntimeStatsSnapshot,
    StudioVfs, VfsForegroundReadProtectionStats, ram_readahead::RamReadAheadStats,
};
use crate::utils::now_unix_millis;

/// Root-local hidden file that exposes the cross-platform runtime stats text surface.
pub const RUNTIME_STATS_FILE_NAME_STR: &str = ".studiofs-runtime-stats";
/// Byte representation of [`RUNTIME_STATS_FILE_NAME_STR`] used by VFS and bridge callbacks.
pub const RUNTIME_STATS_FILE_NAME: &[u8] = RUNTIME_STATS_FILE_NAME_STR.as_bytes();
/// Synthetic inode reserved for the runtime stats surface.
pub const RUNTIME_STATS_FILE_INO: Ino = Ino::MAX - 1;
/// Stable reported size for the synthetic stats file.
///
/// The actual content is generated on open by each bridge and reads naturally
/// hit EOF for the captured buffer. Keeping getattr cheap avoids collecting
/// and serializing full stats from high-frequency attribute probes.
pub const RUNTIME_STATS_FILE_REPORTED_SIZE: u64 = 64 * 1024;

impl StudioVfs {
    /// Return true when `parent/name` addresses the runtime stats virtual file.
    pub fn is_runtime_stats_file_name(&self, parent: Ino, name: &[u8]) -> bool {
        parent == ROOT_INO && name == RUNTIME_STATS_FILE_NAME
    }

    /// Return true when `ino` is the runtime stats virtual file.
    pub fn is_runtime_stats_file_ino(&self, ino: Ino) -> bool {
        ino == RUNTIME_STATS_FILE_INO
    }

    /// Return synthetic attributes for the runtime stats virtual file.
    pub fn runtime_stats_file_attr(&self) -> InodeAttr {
        let mut attr = InodeAttr::new_file(RUNTIME_STATS_FILE_INO, ROOT_INO, 0, 0, 0o444);
        attr.atime = self.runtime_stats_file_time_nanos;
        attr.mtime = self.runtime_stats_file_time_nanos;
        attr.ctime = self.runtime_stats_file_time_nanos;
        attr.crtime = self.runtime_stats_file_time_nanos;
        attr.size = RUNTIME_STATS_FILE_REPORTED_SIZE;
        attr.committed_size = attr.size;
        attr.win_attrs = 0x02 | 0x20; // HIDDEN | ARCHIVE
        attr
    }

    /// Render the live runtime stats virtual file contents.
    pub fn runtime_stats_file_text(&self) -> String {
        self.runtime_stats_snapshot().to_text()
    }

    /// Read a slice from the live runtime stats virtual file.
    pub fn read_runtime_stats_file(&self, offset: u64, out: &mut [u8]) -> u32 {
        let text = self.runtime_stats_file_text();
        read_runtime_stats_buffer(text.as_bytes(), offset, out)
    }
}

/// Read a slice from a captured runtime stats buffer.
pub fn read_runtime_stats_buffer(bytes: &[u8], offset: u64, out: &mut [u8]) -> u32 {
    let offset = match usize::try_from(offset) {
        Ok(offset) => offset.min(bytes.len()),
        Err(_) => bytes.len(),
    };
    let readable = bytes
        .len()
        .saturating_sub(offset)
        .min(out.len())
        .min(u32::MAX as usize);
    out[..readable].copy_from_slice(&bytes[offset..offset + readable]);
    readable as u32
}

impl StudioVfs {
    /// Build the shared cross-platform runtime stats snapshot for mounted readers.
    pub fn runtime_stats_snapshot(&self) -> RuntimeStatsSnapshot {
        let generated_unix_ms = now_unix_millis();
        let ingress = self.ingress_stats();
        let upload = self.upload_stats();
        let write_path = self.write_path_observability_snapshot();
        let cache = self.cache_state_snapshot();
        let overlay_batch = self.overlay_batch_observability();

        let mut snapshot = RuntimeStatsSnapshot {
            generated_unix_ms,
            ..RuntimeStatsSnapshot::default()
        };

        insert_gauge(
            &mut snapshot.system,
            "uptime_ms",
            "ms",
            (write_path.uptime_secs * 1000.0) as u64,
        );
        insert_counter(
            &mut snapshot.bridge,
            "read_callbacks",
            "count",
            write_path
                .fuse_callbacks
                .read
                .calls
                .saturating_add(write_path.winfsp_callbacks.read),
        );
        insert_counter(
            &mut snapshot.bridge,
            "write_callbacks",
            "count",
            write_path
                .fuse_callbacks
                .write
                .calls
                .saturating_add(write_path.winfsp_callbacks.write),
        );
        insert_counter(
            &mut snapshot.bridge,
            "flush_callbacks",
            "count",
            write_path.winfsp_callbacks.flush,
        );
        insert_counter(
            &mut snapshot.bridge,
            "cleanup_callbacks",
            "count",
            write_path.winfsp_callbacks.cleanup,
        );
        insert_counter(
            &mut snapshot.bridge,
            "close_callbacks",
            "count",
            write_path.winfsp_callbacks.close,
        );
        insert_counter(
            &mut snapshot.bridge,
            "os_cache_enabled_open",
            "count",
            write_path.winfsp_callbacks.os_cache_enabled_open,
        );
        insert_counter(
            &mut snapshot.bridge,
            "os_cache_disabled_open",
            "count",
            write_path.winfsp_callbacks.os_cache_disabled_open,
        );
        insert_counter(
            &mut snapshot.bridge,
            "os_cache_miss_read_callbacks",
            "count",
            write_path.winfsp_callbacks.os_cache_miss_read_callbacks,
        );
        insert_counter(
            &mut snapshot.bridge,
            "os_cache_miss_read_bytes",
            "bytes",
            write_path.winfsp_callbacks.os_cache_miss_read_bytes,
        );
        insert_counter(
            &mut snapshot.bridge,
            "callback_errors",
            "count",
            write_path
                .fuse_callbacks
                .read
                .errors
                .saturating_add(write_path.fuse_callbacks.write.errors),
        );
        insert_counter(
            &mut snapshot.bridge,
            "read_callback_bytes",
            "bytes",
            write_path
                .fuse_callbacks
                .read
                .bytes
                .saturating_add(write_path.winfsp_callbacks.read_bytes),
        );
        insert_counter(
            &mut snapshot.bridge,
            "write_callback_bytes",
            "bytes",
            write_path
                .fuse_callbacks
                .write
                .bytes
                .saturating_add(write_path.winfsp_write_path.write_bytes),
        );
        insert_gauge(
            &mut snapshot.bridge,
            "fuse_max_write_bytes",
            "bytes",
            u64::from(write_path.fuse_async_write.fuse_max_write_bytes),
        );
        insert_gauge(
            &mut snapshot.bridge,
            "fuse_max_readahead_bytes",
            "bytes",
            u64::from(write_path.fuse_async_write.fuse_max_readahead_bytes),
        );
        for (name, unit, value) in [
            (
                "fuse_shared_buffer_budget_bytes",
                "bytes",
                write_path.fuse_async_write.shared_buffer_budget_bytes,
            ),
            (
                "fuse_read_buffer_budget_bytes",
                "bytes",
                write_path.fuse_async_write.read_buffer_budget_bytes,
            ),
            (
                "fuse_write_buffer_budget_bytes",
                "bytes",
                write_path.fuse_async_write.write_buffer_budget_bytes,
            ),
            (
                "fuse_prefetch_concurrency",
                "count",
                write_path
                    .fuse_async_write
                    .prefetch_concurrency
                    .map(u64::from),
            ),
            (
                "fuse_upload_concurrency",
                "count",
                write_path
                    .fuse_async_write
                    .upload_concurrency
                    .map(u64::from),
            ),
            (
                "fuse_download_concurrency",
                "count",
                write_path
                    .fuse_async_write
                    .download_concurrency
                    .map(u64::from),
            ),
            (
                "fuse_kernel_writeback_cache",
                "count",
                write_path
                    .fuse_async_write
                    .kernel_writeback_cache
                    .map(u64::from),
            ),
        ] {
            if let Some(value) = value {
                insert_gauge(&mut snapshot.bridge, name, unit, value);
            }
        }
        if let Some(max_background) = write_path.fuse_async_write.fuse_max_background {
            insert_gauge(
                &mut snapshot.bridge,
                "fuse_max_background",
                "count",
                u64::from(max_background),
            );
        }
        if let Some(congestion_threshold) = write_path.fuse_async_write.fuse_congestion_threshold {
            insert_gauge(
                &mut snapshot.bridge,
                "fuse_congestion_threshold",
                "count",
                u64::from(congestion_threshold),
            );
        }
        for (name, value) in [
            (
                "linux_fuse_direct_opens",
                write_path.linux_fuse_open_cache.direct_opens,
            ),
            (
                "linux_fuse_kernel_opens",
                write_path.linux_fuse_open_cache.kernel_opens,
            ),
            (
                "linux_fuse_cache_reuse",
                write_path.linux_fuse_open_cache.reuse,
            ),
            (
                "linux_fuse_cache_replace",
                write_path.linux_fuse_open_cache.replace,
            ),
            (
                "linux_fuse_memory_bypasses",
                write_path.linux_fuse_open_cache.memory_bypasses,
            ),
            (
                "linux_fuse_cache_disabled",
                write_path.linux_fuse_open_cache.disabled,
            ),
            (
                "linux_fuse_cache_write_capable",
                write_path.linux_fuse_open_cache.write_capable,
            ),
            (
                "linux_fuse_cache_unknown_state",
                write_path.linux_fuse_open_cache.unknown_state,
            ),
            (
                "linux_fuse_cache_unknown_handle",
                write_path.linux_fuse_open_cache.unknown_handle,
            ),
            (
                "linux_fuse_cache_non_regular",
                write_path.linux_fuse_open_cache.non_regular,
            ),
            (
                "linux_fuse_cache_local_dirty",
                write_path.linux_fuse_open_cache.local_dirty,
            ),
            (
                "linux_fuse_cache_active_writer",
                write_path.linux_fuse_open_cache.active_writer,
            ),
            (
                "linux_fuse_cache_first_observation",
                write_path.linux_fuse_open_cache.first_observation,
            ),
            (
                "linux_fuse_cache_generation_changed",
                write_path.linux_fuse_open_cache.generation_changed,
            ),
            (
                "linux_fuse_cache_stable_generation",
                write_path.linux_fuse_open_cache.stable_generation,
            ),
            (
                "fuse_async_write_completed",
                write_path.fuse_async_write.completed_writes,
            ),
            (
                "fuse_async_write_failures",
                write_path.fuse_async_write.failed_writes,
            ),
            (
                "fuse_async_write_task_failures",
                write_path.fuse_async_write.task_failed_writes,
            ),
            (
                "fuse_async_write_cancellations",
                write_path.fuse_async_write.canceled_writes,
            ),
            (
                "fuse_async_write_shutdown_timeouts",
                write_path.fuse_async_write.shutdown_timeouts,
            ),
            (
                "fuse_async_write_barrier_timeouts",
                write_path.fuse_async_write.barrier_timeouts,
            ),
            (
                "fuse_async_write_admission_waits",
                write_path.fuse_async_write.admission_waits,
            ),
            (
                "fuse_async_write_barrier_waits",
                write_path.fuse_async_write.barrier_waits,
            ),
            (
                "fuse_async_write_inode_barrier_waits",
                write_path.fuse_async_write.inode_barrier_waits,
            ),
            (
                "fuse_async_write_handle_barrier_waits",
                write_path.fuse_async_write.handle_barrier_waits,
            ),
            (
                "fuse_read_buffer_pool_hits",
                write_path.fuse_async_read.read_buffer_pool_hits,
            ),
            (
                "fuse_read_buffer_pool_misses",
                write_path.fuse_async_read.read_buffer_pool_misses,
            ),
            (
                "fuse_invalidation_coalesced",
                write_path.fuse_invalidation.coalesced,
            ),
            (
                "fuse_invalidation_skipped_unobserved",
                write_path.fuse_invalidation.skipped_unobserved,
            ),
            (
                "fuse_invalidation_notify_failures",
                write_path.fuse_invalidation.notify_failures,
            ),
            (
                "fuse_invalidation_shutdown_timeouts",
                write_path.fuse_invalidation.shutdown_timeouts,
            ),
            (
                "fuse_invalidation_worker_panics",
                write_path.fuse_invalidation.worker_panics,
            ),
        ] {
            insert_counter(&mut snapshot.bridge, name, "count", value);
        }
        for (name, unit, value) in [
            (
                "fuse_invalidation_queue_depth",
                "count",
                write_path.fuse_invalidation.queue_depth as u64,
            ),
            (
                "fuse_invalidation_queue_peak",
                "count",
                write_path.fuse_invalidation.queue_peak as u64,
            ),
            (
                "fuse_invalidation_notification_in_flight",
                "count",
                u64::from(write_path.fuse_invalidation.notification_in_flight),
            ),
            (
                "fuse_async_write_pending",
                "count",
                write_path.fuse_async_write.pending_writes as u64,
            ),
            (
                "fuse_async_write_pending_bytes",
                "bytes",
                write_path.fuse_async_write.pending_bytes as u64,
            ),
            (
                "fuse_async_write_pending_handles",
                "count",
                write_path.fuse_async_write.pending_handles as u64,
            ),
            (
                "fuse_async_write_pending_inodes",
                "count",
                write_path.fuse_async_write.pending_writes_per_inode.len() as u64,
            ),
            (
                "fuse_async_write_max_inode_depth",
                "count",
                write_path
                    .fuse_async_write
                    .pending_writes_per_inode
                    .values()
                    .copied()
                    .max()
                    .unwrap_or_default() as u64,
            ),
            (
                "fuse_read_buffer_pool_retained_bytes",
                "bytes",
                write_path.fuse_async_read.read_buffer_pool_retained_bytes as u64,
            ),
            (
                "fuse_requested_max_read_bytes",
                "bytes",
                u64::from(write_path.fuse_connection.requested_max_read_bytes),
            ),
            (
                "fuse_requested_max_readahead_bytes",
                "bytes",
                u64::from(write_path.fuse_connection.requested_max_readahead_bytes),
            ),
            (
                "fuse_effective_max_read_bytes",
                "bytes",
                u64::from(write_path.fuse_connection.effective_max_read_bytes),
            ),
            (
                "fuse_effective_max_readahead_bytes",
                "bytes",
                u64::from(write_path.fuse_connection.effective_max_readahead_bytes),
            ),
            (
                "fuse_effective_max_write_bytes",
                "bytes",
                u64::from(write_path.fuse_connection.effective_max_write_bytes),
            ),
            (
                "fuse_capable_features",
                "bits",
                write_path.fuse_connection.capable_features,
            ),
            (
                "fuse_enabled_features",
                "bits",
                write_path.fuse_connection.enabled_features,
            ),
        ] {
            insert_gauge(&mut snapshot.bridge, name, unit, value);
        }
        if let Some(budget_bytes) = write_path.fuse_async_read.read_buffer_pool_budget_bytes {
            insert_gauge(
                &mut snapshot.bridge,
                "fuse_read_buffer_pool_budget_bytes",
                "bytes",
                budget_bytes as u64,
            );
        }
        if let Some(max_background) = write_path.fuse_connection.effective_max_background {
            insert_gauge(
                &mut snapshot.bridge,
                "fuse_effective_max_background",
                "count",
                u64::from(max_background),
            );
        }
        if let Some(congestion_threshold) =
            write_path.fuse_connection.effective_congestion_threshold
        {
            insert_gauge(
                &mut snapshot.bridge,
                "fuse_effective_congestion_threshold",
                "count",
                u64::from(congestion_threshold),
            );
        }
        insert_latency(
            &mut snapshot.bridge,
            "fuse_invalidation_notify",
            "ns",
            write_path.fuse_invalidation.notify_latency_count,
            write_path.fuse_invalidation.notify_latency_total_ns,
        );
        insert_latency(
            &mut snapshot.bridge,
            "fuse_async_write_admission_wait",
            "ns",
            write_path.fuse_async_write.admission_waits,
            ms_sum_to_ns(write_path.fuse_async_write.admission_wait_total_ms),
        );
        insert_latency(
            &mut snapshot.bridge,
            "fuse_async_write_barrier_wait",
            "ns",
            write_path.fuse_async_write.barrier_waits,
            ms_sum_to_ns(write_path.fuse_async_write.barrier_wait_total_ms),
        );
        insert_latency(
            &mut snapshot.bridge,
            "callback",
            "ns",
            write_path
                .fuse_callbacks
                .read
                .calls
                .saturating_add(write_path.fuse_callbacks.write.calls)
                .saturating_add(write_path.winfsp_callbacks.read)
                .saturating_add(write_path.winfsp_callbacks.write),
            ms_sum_to_ns(write_path.fuse_callbacks.read.total_ms)
                .saturating_add(ms_sum_to_ns(write_path.fuse_callbacks.write.total_ms))
                .saturating_add(write_path.winfsp_callbacks.read_total_ns)
                .saturating_add(ms_sum_to_ns(write_path.winfsp_write_path.callback.total_ms)),
        );

        insert_counter(
            &mut snapshot.vfs_read,
            "calls",
            "count",
            write_path.vfs_read_path.calls,
        );
        insert_counter(
            &mut snapshot.vfs_read,
            "requested_bytes",
            "bytes",
            write_path.vfs_read_path.requested_bytes,
        );
        insert_counter(
            &mut snapshot.vfs_write,
            "calls",
            "count",
            write_path.vfs_write_path.calls,
        );
        insert_counter(
            &mut snapshot.vfs_write,
            "accepted_bytes",
            "bytes",
            write_path.vfs_write_path.write_bytes,
        );
        insert_counter(
            &mut snapshot.vfs_write,
            "flush_barrier_calls",
            "count",
            write_path.flush_barrier_calls,
        );
        insert_counter(
            &mut snapshot.vfs_write,
            "backpressure_events",
            "count",
            ingress.write_backpressure_events,
        );
        insert_gauge(
            &mut snapshot.cache,
            "dirty_bytes",
            "bytes",
            ingress.dirty_mem_bytes as u64,
        );
        insert_gauge(
            &mut snapshot.cache,
            "prefetch_queue_depth",
            "count",
            ingress.prefetch_queue_depth,
        );
        insert_gauge(
            &mut snapshot.cache,
            "prefetch_ingress_depth",
            "count",
            ingress.prefetch_ingress_depth,
        );
        insert_gauge(
            &mut snapshot.cache,
            "prefetch_ingress_capacity",
            "count",
            ingress.prefetch_ingress_capacity,
        );
        insert_counter(
            &mut snapshot.cache,
            "prefetch_ingress_dropped_hints",
            "count",
            ingress.prefetch_ingress_dropped_hints,
        );
        insert_counter(
            &mut snapshot.cache,
            "prefetch_ingress_dropped_blocks",
            "count",
            ingress.prefetch_ingress_dropped_blocks,
        );
        insert_counter(
            &mut snapshot.cache,
            "prefetch_ingress_coalesced_hints",
            "count",
            ingress.prefetch_ingress_coalesced_hints,
        );
        insert_gauge(
            &mut snapshot.cache,
            "resident_bytes",
            "bytes",
            cache.transit_memory.used_bytes as u64,
        );
        insert_gauge(&mut snapshot.cache, "evictable_bytes", "bytes", 0);
        insert_gauge(
            &mut snapshot.cache,
            "local_backend_dirty_objects",
            "count",
            cache.local_backend_dirty_objects as u64,
        );
        insert_counter(
            &mut snapshot.cache,
            "hit_calls",
            "count",
            write_path.fetch.cache_hits,
        );
        insert_counter(
            &mut snapshot.cache,
            "hit_bytes",
            "bytes",
            write_path.fetch.cache_hit_bytes,
        );
        insert_counter(
            &mut snapshot.cache,
            "read_calls",
            "count",
            write_path.fetch.local_cache_io_calls,
        );
        insert_counter(
            &mut snapshot.cache,
            "read_bytes",
            "bytes",
            // `FetchMetrics` currently tracks local cache I/O calls but not total
            // local-cache bytes, so this mirrors hit bytes until that counter exists.
            write_path.fetch.cache_hit_bytes,
        );
        insert_counter(
            &mut snapshot.cache,
            "prefetch_skips",
            "count",
            write_path.fetch.prefetch_skips,
        );
        insert_counter(
            &mut snapshot.cache,
            "cache_scrub_refetch_failures",
            "count",
            write_path.fetch.cache_scrub_refetch_failures,
        );
        insert_counter(
            &mut snapshot.cache,
            "readahead_scheduled_ops",
            "count",
            write_path.fetch.readahead_scheduled_blocks,
        );
        insert_counter(
            &mut snapshot.cache,
            "readahead_dropped_ops",
            "count",
            write_path.fetch.readahead_dropped_blocks,
        );
        insert_counter(
            &mut snapshot.cache,
            "readahead_useful_bytes",
            "bytes",
            write_path.fetch.readahead_used_bytes,
        );
        insert_gauge(
            &mut snapshot.upload_queue,
            "pending_depth",
            "count",
            upload.pending_uploads as u64,
        );
        insert_gauge(
            &mut snapshot.upload_queue,
            "ingress_depth",
            "count",
            upload.upload_ingress_depth as u64,
        );
        insert_gauge(
            &mut snapshot.upload_queue,
            "ingress_capacity",
            "count",
            upload.upload_ingress_capacity as u64,
        );
        insert_gauge(
            &mut snapshot.upload_queue,
            "pending_bytes",
            "bytes",
            upload.pending_upload_bytes,
        );
        insert_gauge(
            &mut snapshot.upload_queue,
            "active_uploads",
            "count",
            upload.active_uploads as u64,
        );
        insert_gauge(
            &mut snapshot.upload_queue,
            "oldest_pending_age_ms",
            "ms",
            upload.oldest_pending_upload_age_ms,
        );
        insert_counter(
            &mut snapshot.upload_queue,
            "completed",
            "count",
            upload.completed_uploads,
        );
        insert_counter(
            &mut snapshot.upload_queue,
            "completed_bytes",
            "bytes",
            upload.completed_upload_bytes,
        );
        insert_counter(
            &mut snapshot.upload_queue,
            "requeued",
            "count",
            upload.upload_requeues,
        );
        insert_counter(
            &mut snapshot.upload_queue,
            "canceled",
            "count",
            upload
                .canceled_deleted
                .saturating_add(upload.canceled_stale),
        );
        insert_counter(
            &mut snapshot.upload_queue,
            "snapshot_pending_calls",
            "count",
            upload.pending_upload_snapshot_calls,
        );
        insert_counter(
            &mut snapshot.upload_queue,
            "ingress_coalesced",
            "count",
            upload.upload_ingress_coalesced,
        );
        insert_foreground_read_protection(&mut snapshot, &self.foreground_read_protection_stats());
        self.state.metrics.io.export(&mut snapshot);
        if let Some(metrics) = self.state.metrics.mac_reads.get() {
            metrics.export(&mut snapshot);
        }
        if let Some(metrics) = self.state.metrics.win_reads.get() {
            metrics.export(&mut snapshot);
        }
        insert_counter(
            &mut snapshot.vfs_write,
            "writer_dirty_growth_bytes",
            "bytes",
            self.cached_store.writer_dirty_growth_bytes(),
        );
        self.fetch_scheduler.observations.export(&mut snapshot);
        for (pool, store) in [
            ("read_pool", self.fetch_scheduler.data_store()),
            ("write_pool", &self.data_write),
        ] {
            for (name, value) in store.io_observations() {
                let unit = if name.ends_with("_ns") {
                    "ns"
                } else if name.ends_with("_bytes") {
                    "bytes"
                } else {
                    "count"
                };
                insert_counter(
                    &mut snapshot.object_io,
                    &format!("{pool}_{name}"),
                    unit,
                    value,
                );
            }
        }
        insert_ram_readahead(&mut snapshot.vfs_read, self.ram_readahead_stats());
        insert_gauge(
            &mut snapshot.upload_queue,
            "fg_read_latency_target_ns",
            "ns",
            self.upload_fg_read_latency_target_ns,
        );
        insert_gauge(
            &mut snapshot.upload_queue,
            "cache_io_slots_available",
            "count",
            self.upload_cache_io_slots.available_permits() as u64,
        );
        insert_gauge(
            &mut snapshot.upload_queue,
            "cache_io_slots_max",
            "count",
            u64::from(self.upload_cache_io_slots_max),
        );
        insert_counter(
            &mut snapshot.object_io,
            "get_calls",
            "count",
            write_path.fetch.s3_get_calls,
        );
        insert_counter(
            &mut snapshot.object_io,
            "get_bytes",
            "bytes",
            write_path
                .fetch
                .encrypted_bytes_read
                .max(write_path.fetch.bytes_downloaded),
        );
        insert_counter(
            &mut snapshot.object_io,
            "put_calls",
            "count",
            upload.completed_uploads,
        );
        insert_counter(
            &mut snapshot.object_io,
            "put_bytes",
            "bytes",
            upload.completed_upload_bytes,
        );
        insert_counter(
            &mut snapshot.object_io,
            "encrypted_put_bytes",
            "bytes",
            upload.encrypted_bytes_written,
        );
        upload.insert_compression_metrics(&mut snapshot.object_io);
        insert_counter(
            &mut snapshot.object_io,
            "errors",
            "count",
            upload.encrypted_object_write_failures,
        );
        insert_counter(
            &mut snapshot.metadata,
            "commit_calls",
            "count",
            write_path.metadata_commit.calls,
        );
        insert_latency(
            &mut snapshot.metadata,
            "commit",
            "ns",
            write_path.metadata_commit.calls,
            ms_sum_to_ns(write_path.metadata_commit.total_ms),
        );
        insert_counter(
            &mut snapshot.metadata,
            "overlay_enqueue",
            "count",
            overlay_batch.enqueued,
        );
        insert_counter(
            &mut snapshot.metadata,
            "overlay_coalesced",
            "count",
            overlay_batch.coalesced,
        );
        insert_gauge(
            &mut snapshot.metadata,
            "overlay_queue_depth",
            "count",
            overlay_batch.queue_depth,
        );
        insert_gauge(
            &mut snapshot.metadata,
            "overlay_queue_bytes",
            "bytes",
            overlay_batch.queue_bytes,
        );
        insert_gauge(
            &mut snapshot.metadata,
            "overlay_dirty_age_ms",
            "ms",
            overlay_batch.dirty_age_ms,
        );
        insert_counter(
            &mut snapshot.metadata,
            "overlay_batches",
            "count",
            overlay_batch.batches,
        );
        insert_counter(
            &mut snapshot.metadata,
            "overlay_requested_operations",
            "count",
            overlay_batch.requested_operations,
        );
        insert_counter(
            &mut snapshot.metadata,
            "overlay_actual_operations",
            "count",
            overlay_batch.actual_operations,
        );
        insert_counter(
            &mut snapshot.metadata,
            "overlay_forced_barriers",
            "count",
            overlay_batch.forced_barriers,
        );

        if let Ok(Some(diagnostics)) = self
            .meta
            .run_sync_maintenance(|meta| meta.local_storage_diagnostics())
        {
            insert_local_storage_diagnostics(&mut snapshot.metadata, &diagnostics);
        }

        snapshot
    }
}

fn insert_local_storage_diagnostics(
    section: &mut RuntimeStatsSection,
    diagnostics: &LocalStorageDiagnostics,
) {
    for (name, unit, value) in [
        (
            "metadata_redb_physical_file_bytes",
            "bytes",
            diagnostics.physical_file_bytes,
        ),
        (
            "metadata_redb_allocated_pages",
            "count",
            diagnostics.allocated_pages,
        ),
        ("metadata_redb_leaf_pages", "count", diagnostics.leaf_pages),
        (
            "metadata_redb_branch_pages",
            "count",
            diagnostics.branch_pages,
        ),
        (
            "metadata_redb_btree_tree_height",
            "count",
            diagnostics.tree_height.map(u64::from),
        ),
        (
            "metadata_redb_stored_bytes",
            "bytes",
            diagnostics.stored_bytes,
        ),
        (
            "metadata_redb_metadata_bytes",
            "bytes",
            diagnostics.metadata_bytes,
        ),
        (
            "metadata_redb_fragmented_bytes",
            "bytes",
            diagnostics.fragmented_bytes,
        ),
        (
            "metadata_redb_page_size_bytes",
            "bytes",
            diagnostics.page_size_bytes,
        ),
        (
            "metadata_redb_first_local_event_seq",
            "count",
            diagnostics.first_local_event_seq,
        ),
        (
            "metadata_redb_next_local_event_seq",
            "count",
            diagnostics.next_local_event_seq,
        ),
        (
            "metadata_redb_retained_local_event_span",
            "count",
            diagnostics.retained_local_event_span,
        ),
        (
            "metadata_redb_local_dentry_mutation_baseline_rows",
            "count",
            diagnostics.local_dentry_mutation_baseline_rows,
        ),
        (
            "metadata_redb_local_event_log_pruned_through_seq",
            "count",
            diagnostics.local_event_log_pruned_through_seq,
        ),
        (
            "metadata_redb_local_event_log_prune_last_rows",
            "count",
            diagnostics.last_local_event_log_prune_rows,
        ),
        (
            "metadata_redb_local_event_log_prune_last_first_seq",
            "count",
            diagnostics.last_local_event_log_prune_first_seq,
        ),
        (
            "metadata_redb_local_event_log_prune_last_last_seq",
            "count",
            diagnostics.last_local_event_log_prune_last_seq,
        ),
        (
            "metadata_redb_local_event_log_prune_last_payload_bytes",
            "bytes",
            diagnostics.last_local_event_log_prune_payload_bytes,
        ),
        (
            "metadata_redb_local_event_log_prune_last_duration_ns",
            "ns",
            diagnostics.last_local_event_log_prune_duration_ns,
        ),
        (
            "metadata_redb_compaction_last_duration_ns",
            "ns",
            diagnostics.last_compaction_duration_ns,
        ),
        (
            "metadata_redb_compaction_last_success_bytes_before",
            "bytes",
            diagnostics.last_success_bytes_before,
        ),
        (
            "metadata_redb_compaction_last_success_bytes_after",
            "bytes",
            diagnostics.last_success_bytes_after,
        ),
    ] {
        if let Some(value) = value {
            insert_gauge(section, name, unit, value);
        }
    }

    insert_counter(
        section,
        "metadata_redb_local_event_log_pruned_payload_bytes_total",
        "bytes",
        diagnostics.local_event_log_pruned_payload_bytes_total,
    );

    for (name, value) in [
        (
            "metadata_redb_local_event_log_pruned_rows_total",
            diagnostics.local_event_log_pruned_rows_total,
        ),
        (
            "metadata_redb_local_event_log_prune_skipped_busy_total",
            diagnostics.local_event_log_prune_skipped_busy_total,
        ),
        (
            "metadata_redb_compaction_attempts_total",
            diagnostics.compaction_attempts,
        ),
        (
            "metadata_redb_compaction_compacted_total",
            diagnostics.compaction_compacted,
        ),
        (
            "metadata_redb_compaction_no_work_total",
            diagnostics.compaction_no_work,
        ),
        (
            "metadata_redb_compaction_skipped_busy_total",
            diagnostics.compaction_skipped_busy,
        ),
        (
            "metadata_redb_compaction_errors_total",
            diagnostics.compaction_errors,
        ),
    ] {
        insert_counter(section, name, "count", value);
    }

    for (name, value) in [
        (
            "metadata_redb_compaction_last_result_compacted",
            diagnostics.last_compaction_result == Some(LocalStorageCompactionResult::Compacted),
        ),
        (
            "metadata_redb_compaction_last_result_no_work",
            diagnostics.last_compaction_result == Some(LocalStorageCompactionResult::NoWork),
        ),
        (
            "metadata_redb_compaction_last_result_skipped_busy",
            diagnostics.last_compaction_result == Some(LocalStorageCompactionResult::SkippedBusy),
        ),
        (
            "metadata_redb_compaction_last_result_error",
            diagnostics.last_compaction_error,
        ),
        (
            "metadata_redb_compaction_last_skip_reason_database_lock_contended",
            diagnostics.last_compaction_skip_reason
                == Some(LocalStorageCompactionSkipReason::DatabaseLockContended),
        ),
        (
            "metadata_redb_compaction_last_skip_reason_active_transaction",
            diagnostics.last_compaction_skip_reason
                == Some(LocalStorageCompactionSkipReason::ActiveTransaction),
        ),
    ] {
        insert_gauge(section, name, "count", u64::from(value));
    }
}

/// Export sequential RAM read-ahead counters.
fn insert_ram_readahead(section: &mut RuntimeStatsSection, stats: RamReadAheadStats) {
    for (name, unit, value) in [
        (
            "ram_readahead_scheduled_chunks",
            "count",
            stats.scheduled_chunks,
        ),
        ("ram_readahead_loaded_bytes", "bytes", stats.loaded_bytes),
        ("ram_readahead_hit_reads", "count", stats.hit_reads),
        ("ram_readahead_hit_bytes", "bytes", stats.hit_bytes),
        ("ram_readahead_wait_reads", "count", stats.wait_reads),
        (
            "ram_readahead_discarded_chunks",
            "count",
            stats.discarded_chunks,
        ),
        ("ram_readahead_budget_skips", "count", stats.budget_skips),
    ] {
        insert_counter(section, name, unit, value);
    }
}

/// Export the foreground-read latency window that drives upload throttling and
/// the throttle state it produced, so a benchmark can tell whether it engaged.
fn insert_foreground_read_protection(
    snapshot: &mut RuntimeStatsSnapshot,
    stats: &VfsForegroundReadProtectionStats,
) {
    if let Some(p90_latency_ns) = stats.p90_latency_ns {
        insert_gauge(
            &mut snapshot.vfs_read,
            "foreground_p90_latency_ns",
            "ns",
            p90_latency_ns,
        );
    }
    for (name, unit, value) in [
        (
            "foreground_window_samples",
            "count",
            stats.speedometer_samples as u64,
        ),
        ("foreground_window_bytes", "bytes", stats.window_bytes),
        (
            "foreground_window_coverage_ms",
            "ms",
            stats.window_coverage_ms,
        ),
        (
            "active_sequential_media_reads",
            "count",
            stats.active_sequential_media_reads,
        ),
        (
            "active_random_interactive_reads",
            "count",
            stats.active_random_interactive_reads,
        ),
        (
            "foreground_local_payload_read_io_max_ns",
            "ns",
            stats.foreground_local_payload_read_io_max_ns,
        ),
    ] {
        insert_gauge(&mut snapshot.vfs_read, name, unit, value);
    }
    for (name, unit, value) in [
        (
            "foreground_local_payload_reads",
            "count",
            stats.foreground_local_payload_reads,
        ),
        (
            "foreground_local_payload_read_bytes",
            "bytes",
            stats.foreground_local_payload_read_bytes,
        ),
        (
            "foreground_local_payload_read_io_ns",
            "ns",
            stats.foreground_local_payload_read_io_ns,
        ),
    ] {
        insert_counter(&mut snapshot.vfs_read, name, unit, value);
    }
    for (name, value) in [
        ("active_sequential_writers", stats.active_sequential_writers),
        ("active_random_writers", stats.active_random_writers),
    ] {
        insert_gauge(&mut snapshot.vfs_write, name, "count", value);
    }
    for (name, unit, value) in [
        (
            "scheduler_penalty_ms",
            "ms",
            stats.upload_scheduler_penalty_ms,
        ),
        (
            "cache_io_foreground_cost",
            "count",
            u64::from(stats.upload_cache_io_foreground_cost),
        ),
        (
            "dominant_upload_pressure_boost",
            "count",
            u64::from(stats.dominant_upload_pressure_boost),
        ),
        (
            "fallback_wait_max_ns",
            "ns",
            stats.upload_fallback_wait_max_ns,
        ),
        (
            "fallback_read_max_ns",
            "ns",
            stats.upload_fallback_read_max_ns,
        ),
    ] {
        insert_gauge(&mut snapshot.upload_queue, name, unit, value);
    }
    for (name, unit, value) in [
        (
            "local_payload_reads",
            "count",
            stats.upload_local_payload_reads,
        ),
        (
            "local_payload_read_bytes",
            "bytes",
            stats.upload_local_payload_read_bytes,
        ),
        ("hot_payload_reads", "count", stats.upload_hot_payload_reads),
        (
            "hot_payload_read_bytes",
            "bytes",
            stats.upload_hot_payload_read_bytes,
        ),
        (
            "staged_payload_reads",
            "count",
            stats.upload_staged_payload_reads,
        ),
        (
            "staged_payload_read_bytes",
            "bytes",
            stats.upload_staged_payload_read_bytes,
        ),
        ("fallback_rereads", "count", stats.upload_fallback_rereads),
        (
            "fallback_reread_bytes",
            "bytes",
            stats.upload_fallback_reread_bytes,
        ),
        (
            "fallback_reread_cache_misses",
            "count",
            stats.upload_fallback_reread_cache_misses,
        ),
        ("fallback_wait_ns", "ns", stats.upload_fallback_wait_ns),
        ("fallback_read_ns", "ns", stats.upload_fallback_read_ns),
    ] {
        insert_counter(&mut snapshot.upload_queue, name, unit, value);
    }
}

impl super::VfsUploadStats {
    /// Add compression counters and effective policy/ratio gauges to object I/O stats.
    /// Shared by the mounted text surface and diagnostics-backed performance reporting.
    pub fn insert_compression_metrics(&self, section: &mut RuntimeStatsSection) {
        for (name, unit, value) in [
            (
                "logical_bytes_uploaded",
                "bytes",
                self.logical_bytes_uploaded,
            ),
            ("stored_bytes_uploaded", "bytes", self.stored_bytes_uploaded),
            ("v3_fragments_uploaded", "count", self.v3_fragments_uploaded),
            (
                "raw_probe_fragments_uploaded",
                "count",
                self.raw_probe_fragments_uploaded,
            ),
            (
                "raw_threshold_fragments_uploaded",
                "count",
                self.raw_threshold_fragments_uploaded,
            ),
            ("decompression", "ns", self.decompression_nanos),
        ] {
            insert_counter(section, name, unit, value);
        }
        insert_gauge(
            section,
            "compression_policy_known",
            "bool",
            u64::from(self.compression_policy.is_some()),
        );
        if let Some(policy) = &self.compression_policy {
            insert_gauge(
                section,
                "compression_enabled",
                "bool",
                u64::from(policy.is_enabled()),
            );
            let level = if policy.is_enabled() {
                u64::from(policy.level())
            } else {
                0
            };
            insert_gauge(section, "compression_level", "level", level);
        }
        if let Some(ratio) = self.compression_stored_logical_ratio {
            insert_gauge(
                section,
                "compression_stored_logical_ratio",
                "millionths",
                (ratio * 1_000_000.0) as u64,
            );
        }
    }
}

pub(super) fn insert_counter(
    section: &mut RuntimeStatsSection,
    name: &str,
    unit: &'static str,
    value: u64,
) {
    section.counters.insert(
        name.to_owned(),
        RuntimeScalarMetric {
            value,
            unit: unit.into(),
        },
    );
}

fn insert_gauge(section: &mut RuntimeStatsSection, name: &str, unit: &'static str, value: u64) {
    section.gauges.insert(
        name.to_owned(),
        RuntimeScalarMetric {
            value,
            unit: unit.into(),
        },
    );
}

fn insert_latency(
    section: &mut RuntimeStatsSection,
    name: &str,
    unit: &'static str,
    count: u64,
    sum: u64,
) {
    section.latencies.insert(
        name.to_owned(),
        RuntimeLatencyHistogram {
            count,
            sum,
            unit: unit.into(),
            buckets: Vec::new(),
        },
    );
}

fn ms_sum_to_ns(value: f64) -> u64 {
    (value.max(0.0) * 1_000_000.0).round() as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scalar<'a>(
        metrics: &'a std::collections::BTreeMap<String, RuntimeScalarMetric>,
        name: &str,
    ) -> &'a RuntimeScalarMetric {
        metrics
            .get(name)
            .unwrap_or_else(|| panic!("missing metric {name}"))
    }

    #[test]
    fn foreground_read_protection_runtime_stats_export_upload_throttle_state() {
        let stats = VfsForegroundReadProtectionStats {
            p90_latency_ns: Some(4_500_000),
            speedometer_samples: 6,
            window_bytes: 25_000_000,
            window_coverage_ms: 1_400,
            active_sequential_media_reads: 1,
            active_sequential_writers: 2,
            upload_local_payload_reads: 7,
            upload_local_payload_read_bytes: 29_360_128,
            upload_hot_payload_reads: 3,
            upload_fallback_wait_ns: 50_000_000,
            foreground_local_payload_reads: 11,
            foreground_local_payload_read_io_ns: 33_000_000,
            upload_cache_io_foreground_cost: 12,
            upload_scheduler_penalty_ms: 48,
            ..VfsForegroundReadProtectionStats::default()
        };
        let mut snapshot = RuntimeStatsSnapshot::default();
        insert_foreground_read_protection(&mut snapshot, &stats);

        for (metrics, name, unit, value) in [
            (
                &snapshot.vfs_read.gauges,
                "foreground_p90_latency_ns",
                "ns",
                4_500_000,
            ),
            (
                &snapshot.vfs_read.gauges,
                "foreground_window_samples",
                "count",
                6,
            ),
            (
                &snapshot.vfs_read.gauges,
                "foreground_window_bytes",
                "bytes",
                25_000_000,
            ),
            (
                &snapshot.vfs_read.gauges,
                "foreground_window_coverage_ms",
                "ms",
                1_400,
            ),
            (
                &snapshot.vfs_read.gauges,
                "active_sequential_media_reads",
                "count",
                1,
            ),
            (
                &snapshot.vfs_read.counters,
                "foreground_local_payload_reads",
                "count",
                11,
            ),
            (
                &snapshot.vfs_read.counters,
                "foreground_local_payload_read_io_ns",
                "ns",
                33_000_000,
            ),
            (
                &snapshot.vfs_write.gauges,
                "active_sequential_writers",
                "count",
                2,
            ),
            (
                &snapshot.upload_queue.gauges,
                "scheduler_penalty_ms",
                "ms",
                48,
            ),
            (
                &snapshot.upload_queue.gauges,
                "cache_io_foreground_cost",
                "count",
                12,
            ),
            (
                &snapshot.upload_queue.counters,
                "local_payload_reads",
                "count",
                7,
            ),
            (
                &snapshot.upload_queue.counters,
                "local_payload_read_bytes",
                "bytes",
                29_360_128,
            ),
            (
                &snapshot.upload_queue.counters,
                "hot_payload_reads",
                "count",
                3,
            ),
            (
                &snapshot.upload_queue.counters,
                "fallback_wait_ns",
                "ns",
                50_000_000,
            ),
        ] {
            let metric = scalar(metrics, name);
            assert_eq!(metric.unit.as_ref(), unit, "{name}");
            assert_eq!(metric.value, value, "{name}");
        }

        let parsed = RuntimeStatsSnapshot::parse_text(&snapshot.to_text())
            .expect("exported foreground read protection stats should parse");
        assert_eq!(
            scalar(&parsed.upload_queue.gauges, "scheduler_penalty_ms").value,
            48
        );
    }

    #[test]
    fn foreground_read_protection_runtime_stats_omit_p90_without_samples() {
        let mut snapshot = RuntimeStatsSnapshot::default();
        insert_foreground_read_protection(
            &mut snapshot,
            &VfsForegroundReadProtectionStats::default(),
        );

        assert!(
            !snapshot
                .vfs_read
                .gauges
                .contains_key("foreground_p90_latency_ns")
        );
        assert_eq!(
            scalar(&snapshot.upload_queue.gauges, "scheduler_penalty_ms").value,
            0
        );
    }

    #[test]
    fn local_storage_page_gauges_follow_sample_availability() {
        for (allocated_pages, tree_height) in [(None, None), (Some(23), Some(3))] {
            let diagnostics = LocalStorageDiagnostics {
                allocated_pages,
                tree_height,
                ..LocalStorageDiagnostics::default()
            };
            let mut snapshot = RuntimeStatsSnapshot::default();
            insert_local_storage_diagnostics(&mut snapshot.metadata, &diagnostics);
            let parsed = RuntimeStatsSnapshot::parse_text(&snapshot.to_text())
                .expect("parse local storage diagnostics");

            for (name, expected) in [
                ("metadata_redb_allocated_pages", allocated_pages),
                (
                    "metadata_redb_btree_tree_height",
                    tree_height.map(u64::from),
                ),
            ] {
                let metric = parsed.metadata.gauges.get(name);
                assert_eq!(metric.map(|metric| metric.value), expected, "{name}");
                if let Some(metric) = metric {
                    assert_eq!(metric.unit, "count", "{name}");
                }
            }
        }
    }

    #[test]
    fn local_event_prune_runtime_stats_use_documented_units() {
        let diagnostics = LocalStorageDiagnostics {
            local_dentry_mutation_baseline_rows: Some(4),
            local_event_log_pruned_through_seq: Some(7),
            local_event_log_pruned_rows_total: 2,
            local_event_log_pruned_payload_bytes_total: 19,
            local_event_log_prune_skipped_busy_total: 3,
            last_local_event_log_prune_rows: Some(2),
            last_local_event_log_prune_first_seq: Some(5),
            last_local_event_log_prune_last_seq: Some(6),
            last_local_event_log_prune_payload_bytes: Some(19),
            last_local_event_log_prune_duration_ns: Some(23),
            ..LocalStorageDiagnostics::default()
        };
        let mut section = RuntimeStatsSection::default();
        insert_local_storage_diagnostics(&mut section, &diagnostics);

        for (name, expected_unit, expected_value) in [
            (
                "metadata_redb_local_dentry_mutation_baseline_rows",
                "count",
                4,
            ),
            (
                "metadata_redb_local_event_log_pruned_through_seq",
                "count",
                7,
            ),
            ("metadata_redb_local_event_log_prune_last_rows", "count", 2),
            (
                "metadata_redb_local_event_log_prune_last_first_seq",
                "count",
                5,
            ),
            (
                "metadata_redb_local_event_log_prune_last_last_seq",
                "count",
                6,
            ),
            (
                "metadata_redb_local_event_log_prune_last_payload_bytes",
                "bytes",
                19,
            ),
            (
                "metadata_redb_local_event_log_prune_last_duration_ns",
                "ns",
                23,
            ),
        ] {
            let metric = section
                .gauges
                .get(name)
                .unwrap_or_else(|| panic!("missing gauge {name}"));
            assert_eq!(metric.unit.as_ref(), expected_unit, "{name}");
            assert_eq!(metric.value, expected_value, "{name}");
        }

        for (name, expected_unit, expected_value) in [
            (
                "metadata_redb_local_event_log_pruned_rows_total",
                "count",
                2,
            ),
            (
                "metadata_redb_local_event_log_prune_skipped_busy_total",
                "count",
                3,
            ),
            (
                "metadata_redb_local_event_log_pruned_payload_bytes_total",
                "bytes",
                19,
            ),
        ] {
            let metric = section
                .counters
                .get(name)
                .unwrap_or_else(|| panic!("missing counter {name}"));
            assert_eq!(metric.unit.as_ref(), expected_unit, "{name}");
            assert_eq!(metric.value, expected_value, "{name}");
        }
    }
}

#[cfg(test)]
mod compression_tests {
    use super::*;

    #[test]
    fn compression_diagnostics_report_policy_ratio_and_legacy_defaults() {
        let mut section = RuntimeStatsSection::default();
        let upload = super::super::VfsUploadStats {
            compression_policy: Some(studiofs_meta::trash::CompressionPolicy::zstd_default()),
            compression_stored_logical_ratio: Some(0.25),
            logical_bytes_uploaded: 4096,
            stored_bytes_uploaded: 1024,
            ..Default::default()
        };
        upload.insert_compression_metrics(&mut section);
        assert_eq!(section.counters["logical_bytes_uploaded"].value, 4096);
        assert_eq!(section.gauges["compression_level"].value, 3);
        assert_eq!(
            section.gauges["compression_stored_logical_ratio"].value,
            250_000
        );
        let legacy: super::super::VfsUploadStats = serde_json::from_str("{}").unwrap();
        assert!(legacy.compression_policy.is_none());
        let mut unknown = RuntimeStatsSection::default();
        legacy.insert_compression_metrics(&mut unknown);
        assert_eq!(unknown.gauges["compression_policy_known"].value, 0);
        assert!(!unknown.gauges.contains_key("compression_enabled"));
        assert!(
            !unknown
                .gauges
                .contains_key("compression_stored_logical_ratio")
        );
    }
}
