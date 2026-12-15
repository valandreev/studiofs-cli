use std::sync::Arc;
use studiofs_bridge::read_buffer::{PooledReadBuffer, ReadBufferPool};
pub(crate) type SyncReadBuffer = PooledReadBuffer;
pub(crate) use studiofs_bridge::memory_sampler::SystemMemorySampler;
use studiofs_vfs::vfs::{OsCacheDisposition, OsCacheOpenDecision, OsCacheReason};

/// Linux FUSE operating-system cache policy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum LinuxFuseCachePolicy {
    Direct,
    Adaptive,
    Kernel,
}

impl LinuxFuseCachePolicy {
    /// Parse the configured policy, preserving whether a warning is required.
    pub(crate) fn parse(value: Option<&str>) -> CachePolicySelection {
        let Some(value) = value else {
            return CachePolicySelection::recognized(Self::Adaptive);
        };
        let policy = match value.trim().to_ascii_lowercase().as_str() {
            "" | "adaptive" | "auto" => Self::Adaptive,
            "direct" | "direct_io" | "dio" | "0" | "false" | "no" | "off" => Self::Direct,
            "kernel" | "cached" | "page_cache" | "1" | "true" | "yes" | "on" => Self::Kernel,
            _ => return CachePolicySelection::unrecognized_default(),
        };
        CachePolicySelection::recognized(policy)
    }

    /// Only the kernel policy may enable FUSE writeback caching (ADR 0011).
    pub(crate) const fn wants_writeback_cache(self) -> bool {
        matches!(self, Self::Kernel)
    }
}

/// Parsed policy plus an indicator that the original value was unknown.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct CachePolicySelection {
    pub(crate) policy: LinuxFuseCachePolicy,
    pub(crate) warning_required: bool,
}

impl CachePolicySelection {
    const fn recognized(policy: LinuxFuseCachePolicy) -> Self {
        Self {
            policy,
            warning_required: false,
        }
    }

    const fn unrecognized_default() -> Self {
        Self {
            policy: LinuxFuseCachePolicy::Adaptive,
            warning_required: true,
        }
    }
}

/// Readahead component selected for one open handle.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ReadAheadIntent {
    Vfs,
    Kernel,
}

/// Cache-generation facts consumed by the Linux policy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct OpenCacheDecision {
    pub(crate) disposition: OsCacheDisposition,
    pub(crate) reason: OsCacheReason,
}

impl From<OsCacheOpenDecision> for OpenCacheDecision {
    fn from(value: OsCacheOpenDecision) -> Self {
        Self {
            disposition: value.disposition(),
            reason: value.reason(),
        }
    }
}

/// Linux FUSE flags and handle behavior selected for one open.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct LinuxOpenCacheDecision {
    pub(crate) direct_io: bool,
    pub(crate) keep_cache: bool,
    pub(crate) readahead: ReadAheadIntent,
    pub(crate) writeback_capable: bool,
    pub(crate) memory_bypassed: bool,
}

impl LinuxOpenCacheDecision {
    const fn direct(memory_bypassed: bool) -> Self {
        Self {
            direct_io: true,
            keep_cache: false,
            readahead: ReadAheadIntent::Vfs,
            writeback_capable: false,
            memory_bypassed,
        }
    }

    const fn kernel(keep_cache: bool, writeback_capable: bool) -> Self {
        Self {
            direct_io: false,
            keep_cache,
            readahead: ReadAheadIntent::Kernel,
            writeback_capable,
            memory_bypassed: false,
        }
    }
}

/// Select the Linux open behavior from policy, VFS generation safety, and memory.
pub(crate) fn decide_open_cache(
    policy: LinuxFuseCachePolicy,
    write_capable: bool,
    generation: impl Into<OpenCacheDecision>,
    file_size: u64,
    available_memory: Option<u64>,
) -> LinuxOpenCacheDecision {
    let generation = generation.into();
    let stable_generation = generation.disposition == OsCacheDisposition::Reuse
        && generation.reason == OsCacheReason::StableGeneration;
    // Locally dirty bytes were written through this mount, so the kernel's
    // cached size already covers them; the open reply without `keep_cache`
    // purges older pages (ADR 0011, dirty-read amendment).
    let local_dirty = generation.reason == OsCacheReason::LocalDirty;

    match policy {
        LinuxFuseCachePolicy::Direct => LinuxOpenCacheDecision::direct(false),
        LinuxFuseCachePolicy::Adaptive if write_capable => LinuxOpenCacheDecision::direct(false),
        LinuxFuseCachePolicy::Adaptive
            if available_memory.is_some_and(|available| file_size > available) =>
        {
            LinuxOpenCacheDecision::direct(true)
        }
        LinuxFuseCachePolicy::Adaptive if !stable_generation && !local_dirty => {
            // A first or changed generation can follow a peer change whose
            // inode invalidation is still queued. The open purges cached pages
            // but not the kernel's cached size, and page-cache reads stop at
            // that size, so read through VFS until the generation is stable.
            LinuxOpenCacheDecision::direct(false)
        }
        LinuxFuseCachePolicy::Adaptive if available_memory.is_none() => {
            // Without fresh memory telemetry, conservatively bypass the page cache
            // and count it as a memory bypass so a dead sampler is visible.
            LinuxOpenCacheDecision::direct(true)
        }
        LinuxFuseCachePolicy::Adaptive => LinuxOpenCacheDecision::kernel(stable_generation, false),
        LinuxFuseCachePolicy::Kernel => {
            LinuxOpenCacheDecision::kernel(stable_generation && !write_capable, true)
        }
    }
}

fn normalize_available_memory(available_memory: u64) -> Option<u64> {
    (available_memory != 0).then_some(available_memory)
}

pub(crate) fn system_memory_sampler() -> SystemMemorySampler {
    let mut system = sysinfo::System::new().ok();
    SystemMemorySampler::start(move || {
        let system = system.as_mut()?;
        system.refresh_memory();
        normalize_available_memory(system.available_memory())
    })
}

#[derive(Default)]
pub(crate) struct SyncReadBufferPool(Arc<ReadBufferPool>);

impl SyncReadBufferPool {
    pub(crate) fn new() -> Self {
        Self::default()
    }
    pub(crate) fn take(&self, len: usize) -> PooledReadBuffer {
        self.0.acquire_sync(len)
    }
    pub(crate) fn put(&self, buffer: PooledReadBuffer) {
        drop(buffer);
    }
    #[cfg(test)]
    fn retained_count(&self) -> usize {
        self.0.available_count()
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CachePolicySelection, LinuxFuseCachePolicy, OpenCacheDecision, ReadAheadIntent,
        SyncReadBufferPool, SystemMemorySampler, decide_open_cache, normalize_available_memory,
    };
    use std::time::Duration;
    use studiofs_vfs::vfs::{OsCacheDisposition, OsCacheReason};

    fn generation(disposition: OsCacheDisposition, reason: OsCacheReason) -> OpenCacheDecision {
        OpenCacheDecision {
            disposition,
            reason,
        }
    }

    #[test]
    fn unset_empty_adaptive_and_auto_select_adaptive() {
        for value in [None, Some(""), Some(" adaptive "), Some("AUTO")] {
            assert_eq!(
                LinuxFuseCachePolicy::parse(value),
                CachePolicySelection::recognized(LinuxFuseCachePolicy::Adaptive)
            );
        }
    }

    #[test]
    fn direct_and_kernel_aliases_remain_compatible() {
        for value in ["direct", "direct_io", "dio", "0", "false", "no", "off"] {
            assert_eq!(
                LinuxFuseCachePolicy::parse(Some(value)),
                CachePolicySelection::recognized(LinuxFuseCachePolicy::Direct)
            );
        }
        for value in ["kernel", "cached", "page_cache", "1", "true", "yes", "on"] {
            assert_eq!(
                LinuxFuseCachePolicy::parse(Some(value)),
                CachePolicySelection::recognized(LinuxFuseCachePolicy::Kernel)
            );
        }
    }

    #[test]
    fn unknown_policy_defaults_to_adaptive_and_requests_warning() {
        assert_eq!(
            LinuxFuseCachePolicy::parse(Some("surprise")),
            CachePolicySelection::unrecognized_default()
        );
    }

    #[test]
    fn only_kernel_policy_requests_writeback_cache() {
        assert!(LinuxFuseCachePolicy::Kernel.wants_writeback_cache());
        assert!(!LinuxFuseCachePolicy::Adaptive.wants_writeback_cache());
        assert!(!LinuxFuseCachePolicy::Direct.wants_writeback_cache());
    }

    #[test]
    fn direct_policy_always_bypasses_kernel_cache() {
        let decision = decide_open_cache(
            LinuxFuseCachePolicy::Direct,
            false,
            generation(OsCacheDisposition::Reuse, OsCacheReason::StableGeneration),
            1,
            Some(1024),
        );

        assert!(decision.direct_io);
        assert!(!decision.keep_cache);
        assert_eq!(decision.readahead, ReadAheadIntent::Vfs);
        assert!(!decision.writeback_capable);
        assert!(!decision.memory_bypassed);
    }

    #[test]
    fn adaptive_unsafe_and_write_capable_opens_are_direct() {
        let unsafe_reasons = [
            OsCacheReason::Disabled,
            OsCacheReason::WriteCapable,
            OsCacheReason::UnknownState,
            OsCacheReason::UnknownHandle,
            OsCacheReason::NonRegular,
            OsCacheReason::ActiveWriter,
        ];

        for reason in unsafe_reasons {
            let decision = decide_open_cache(
                LinuxFuseCachePolicy::Adaptive,
                false,
                generation(OsCacheDisposition::Replace, reason),
                1,
                Some(1024),
            );
            assert!(decision.direct_io, "{reason:?}");
            assert_eq!(decision.readahead, ReadAheadIntent::Vfs, "{reason:?}");
        }

        let write = decide_open_cache(
            LinuxFuseCachePolicy::Adaptive,
            true,
            generation(OsCacheDisposition::Reuse, OsCacheReason::StableGeneration),
            1,
            Some(1024),
        );
        assert!(write.direct_io);
        assert!(!write.writeback_capable);
    }

    #[test]
    fn adaptive_clean_generation_uses_vfs_until_generation_is_stable() {
        for reason in [
            OsCacheReason::FirstObservation,
            OsCacheReason::GenerationChanged,
        ] {
            let decision = decide_open_cache(
                LinuxFuseCachePolicy::Adaptive,
                false,
                generation(OsCacheDisposition::Replace, reason),
                64,
                Some(1024),
            );
            assert!(decision.direct_io, "{reason:?}");
            assert!(!decision.keep_cache, "{reason:?}");
            assert_eq!(decision.readahead, ReadAheadIntent::Vfs, "{reason:?}");
            assert!(!decision.memory_bypassed, "{reason:?}");
        }

        let stable = decide_open_cache(
            LinuxFuseCachePolicy::Adaptive,
            false,
            generation(OsCacheDisposition::Reuse, OsCacheReason::StableGeneration),
            64,
            Some(1024),
        );
        assert!(!stable.direct_io);
        assert!(stable.keep_cache);
        assert!(!stable.writeback_capable);
    }

    #[test]
    fn adaptive_local_dirty_read_uses_kernel_readahead_without_reuse() {
        let decision = decide_open_cache(
            LinuxFuseCachePolicy::Adaptive,
            false,
            generation(OsCacheDisposition::Replace, OsCacheReason::LocalDirty),
            64,
            Some(1024),
        );

        assert!(!decision.direct_io);
        assert!(!decision.keep_cache, "the open must purge earlier pages");
        assert_eq!(decision.readahead, ReadAheadIntent::Kernel);
        assert!(!decision.writeback_capable);
        assert!(!decision.memory_bypassed);
    }

    #[test]
    fn adaptive_local_dirty_file_larger_than_available_memory_is_direct() {
        let decision = decide_open_cache(
            LinuxFuseCachePolicy::Adaptive,
            false,
            generation(OsCacheDisposition::Replace, OsCacheReason::LocalDirty),
            1025,
            Some(1024),
        );

        assert!(decision.direct_io);
        assert!(decision.memory_bypassed);
        assert_eq!(decision.readahead, ReadAheadIntent::Vfs);
    }

    #[test]
    fn adaptive_file_larger_than_available_memory_is_direct() {
        let decision = decide_open_cache(
            LinuxFuseCachePolicy::Adaptive,
            false,
            generation(OsCacheDisposition::Reuse, OsCacheReason::StableGeneration),
            1025,
            Some(1024),
        );

        assert!(decision.direct_io);
        assert!(decision.memory_bypassed);
        assert_eq!(decision.readahead, ReadAheadIntent::Vfs);
    }

    #[test]
    fn adaptive_unavailable_memory_uses_direct_io_for_stable_generation() {
        let decision = decide_open_cache(
            LinuxFuseCachePolicy::Adaptive,
            false,
            generation(OsCacheDisposition::Reuse, OsCacheReason::StableGeneration),
            4096,
            None,
        );
        assert!(decision.direct_io);
        assert!(!decision.keep_cache);
        assert!(decision.memory_bypassed);
    }

    #[test]
    fn adaptive_memory_measurement_failure_uses_vfs_for_first_read() {
        let decision = decide_open_cache(
            LinuxFuseCachePolicy::Adaptive,
            false,
            generation(OsCacheDisposition::Replace, OsCacheReason::FirstObservation),
            u64::MAX,
            None,
        );

        assert!(decision.direct_io);
        assert!(!decision.keep_cache);
        assert_eq!(decision.readahead, ReadAheadIntent::Vfs);
        assert!(!decision.memory_bypassed);
    }

    #[test]
    fn adaptive_memory_measurement_failure_bypasses_local_dirty_read() {
        let decision = decide_open_cache(
            LinuxFuseCachePolicy::Adaptive,
            false,
            generation(OsCacheDisposition::Replace, OsCacheReason::LocalDirty),
            64,
            None,
        );

        assert!(decision.direct_io);
        assert!(!decision.keep_cache);
        assert_eq!(decision.readahead, ReadAheadIntent::Vfs);
        assert!(decision.memory_bypassed);
    }

    #[test]
    fn kernel_policy_uses_page_cache_and_enables_writeback_capability() {
        let unsafe_open = decide_open_cache(
            LinuxFuseCachePolicy::Kernel,
            true,
            generation(OsCacheDisposition::Replace, OsCacheReason::ActiveWriter),
            1,
            Some(0),
        );
        assert!(!unsafe_open.direct_io);
        assert!(!unsafe_open.keep_cache);
        assert_eq!(unsafe_open.readahead, ReadAheadIntent::Kernel);
        assert!(unsafe_open.writeback_capable);

        let stable = decide_open_cache(
            LinuxFuseCachePolicy::Kernel,
            false,
            generation(OsCacheDisposition::Reuse, OsCacheReason::StableGeneration),
            1,
            Some(0),
        );
        assert!(stable.keep_cache);
    }

    #[test]
    fn kernel_write_capable_open_never_keeps_cached_pages() {
        let decision = decide_open_cache(
            LinuxFuseCachePolicy::Kernel,
            true,
            generation(OsCacheDisposition::Reuse, OsCacheReason::StableGeneration),
            1,
            Some(1024),
        );

        assert!(!decision.direct_io);
        assert!(!decision.keep_cache);
        assert!(decision.writeback_capable);
    }

    #[test]
    fn memory_readers_finish_while_background_sample_is_blocked_and_drop_joins() {
        use std::sync::mpsc;
        use std::thread;
        let (entered_tx, entered_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel();
        let (exited_tx, exited_rx) = mpsc::channel();
        let sampler = SystemMemorySampler::start(move || {
            entered_tx.send(()).unwrap();
            // Later samples see Disconnected once the test drops resume_tx.
            let _ = resume_rx.recv_timeout(Duration::from_secs(5));
            exited_tx.send(()).unwrap();
            Some(4096)
        });
        entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let results = thread::scope(|scope| {
            let (done_tx, done_rx) = mpsc::channel();
            let sampler = &sampler;
            let readers: Vec<_> = (0..16)
                .map(|_| {
                    let done_tx = done_tx.clone();
                    scope.spawn(move || done_tx.send(sampler.available_memory()).unwrap())
                })
                .collect();
            let results: Vec<_> = (0..16)
                .map(|_| done_rx.recv_timeout(Duration::from_secs(2)))
                .collect();
            resume_tx.send(()).unwrap();
            drop(resume_tx);
            for reader in readers {
                reader.join().unwrap();
            }
            results
        });
        drop(sampler);
        exited_rx.try_recv().expect("drop must join the worker");
        assert!(results.iter().all(|result| matches!(result, Ok(None))));
    }

    #[test]
    fn zero_available_memory_is_treated_as_measurement_failure() {
        assert_eq!(normalize_available_memory(0), None);
        assert_eq!(normalize_available_memory(1), Some(1));
    }

    #[test]
    fn system_sampler_publishes_available_memory_in_bytes_and_feeds_policy() {
        let meminfo = std::fs::read_to_string("/proc/meminfo").unwrap();
        let parse_kib = |key: &str| -> u64 {
            meminfo
                .lines()
                .find_map(|line| line.strip_prefix(key))
                .and_then(|value| value.trim().trim_end_matches("kB").trim().parse().ok())
                .unwrap()
        };
        let total_kib = parse_kib("MemTotal:");
        let available_kib = parse_kib("MemAvailable:");
        let sampler = super::system_memory_sampler();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let available = loop {
            if let Some(available) = sampler.available_memory() {
                break available;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "sampler never published"
            );
            std::thread::yield_now();
        };
        // /proc/meminfo is KiB; the sampler must report bytes matching MemAvailable.
        assert!(
            available <= total_kib * 1024,
            "{available} > {total_kib} KiB"
        );
        let expected_available_bytes = available_kib * 1024;
        assert!(
            available >= expected_available_bytes / 4
                && available <= expected_available_bytes.saturating_mul(4),
            "sampler available_memory {available} not within 4x of /proc/meminfo MemAvailable ({expected_available_bytes} bytes)"
        );

        let stable = OpenCacheDecision {
            disposition: OsCacheDisposition::Reuse,
            reason: OsCacheReason::StableGeneration,
        };
        let low_pressure = decide_open_cache(
            LinuxFuseCachePolicy::Adaptive,
            false,
            stable,
            available.min(4096),
            Some(available),
        );
        assert!(!low_pressure.direct_io);
        assert!(!low_pressure.memory_bypassed);

        let high_pressure = decide_open_cache(
            LinuxFuseCachePolicy::Adaptive,
            false,
            stable,
            available.saturating_add(1),
            Some(available),
        );
        assert!(high_pressure.direct_io);
        assert!(high_pressure.memory_bypassed);
    }

    #[test]
    fn sync_read_buffer_pool_reuses_buffers_and_is_bounded() {
        let pool = SyncReadBufferPool::new();
        let buffer = pool.take(4096);
        let allocation = buffer.as_ref().as_ptr();
        assert_eq!(buffer.as_ref().len(), 4096);
        pool.put(buffer);

        let buffer = pool.take(1024);
        assert_eq!(buffer.as_ref().as_ptr(), allocation);
        assert_eq!(buffer.as_ref().len(), 1024);
        pool.put(buffer);

        let buffers: Vec<_> = (0..40).map(|_| pool.take(64)).collect();
        for buffer in buffers {
            pool.put(buffer);
        }
        assert_eq!(pool.retained_count(), 32);
    }

    #[test]
    fn sync_read_buffer_pool_retains_storage_after_short_reads_and_eof() {
        let pool = SyncReadBufferPool::new();
        let mut buffer = pool.take(8);
        buffer.as_mut().copy_from_slice(b"abcdefgh");
        let allocation = buffer.as_ref().as_ptr();
        buffer.truncate(3);
        assert_eq!(buffer.as_ref(), b"abc");
        pool.put(buffer);

        let mut buffer = pool.take(2);
        assert_eq!(buffer.as_ref(), b"ab");
        assert_eq!(buffer.as_mut().len(), 2);
        buffer.truncate(0);
        assert!(buffer.as_ref().is_empty());
        pool.put(buffer);

        let buffer = pool.take(8);
        assert_eq!(buffer.as_ref().as_ptr(), allocation);
        assert_eq!(buffer.as_ref(), b"abcdefgh");
        pool.put(buffer);

        let buffer = pool.take(10);
        assert_eq!(buffer.as_ref(), b"abcdefgh\0\0");
    }

    #[test]
    fn sync_read_buffer_pool_discards_oversized_capacity() {
        let pool = SyncReadBufferPool::new();
        pool.put(pool.take(8 * 1024 * 1024 + 1));

        assert_eq!(pool.retained_count(), 0);
    }
}
