//! Lifetime observations only. Never consult these counters for scheduling.
use super::{RuntimeStatsSnapshot, StudioVfs, runtime_stats_surface::insert_counter};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

#[derive(Debug, Default)]
pub(crate) struct Counter(AtomicU64);
impl Counter {
    pub(crate) fn add(&self, n: u64) {
        self.0.fetch_add(n, Relaxed);
    }
    #[cfg(test)]
    pub(crate) fn value(&self) -> u64 {
        self.0.load(Relaxed)
    }
    pub(crate) fn inc(&self) {
        self.add(1);
    }
    pub(crate) fn time(&self, d: Duration) {
        self.add(u64::try_from(d.as_nanos()).unwrap_or(u64::MAX));
    }
    pub(crate) fn start(&self) -> Timer<'_> {
        Timer(self, Instant::now())
    }
}
/// Count dropped futures separately from backend errors and misses.
pub(crate) struct PendingObservation<'a>(pub(crate) Option<&'a Counter>);
impl Drop for PendingObservation<'_> {
    fn drop(&mut self) {
        if let Some(cancelled) = self.0 {
            cancelled.inc();
        }
    }
}

pub(crate) struct Timer<'a>(&'a Counter, Instant);
impl Drop for Timer<'_> {
    fn drop(&mut self) {
        self.0.time(self.1.elapsed());
    }
}

macro_rules! counters {
    ($name:ident { $($section:ident { $($field:ident),+ $(,)? })+ }) => {
        #[derive(Debug, Default)]
        pub(crate) struct $name { $($(pub(crate) $field: Counter,)+)+ }
        impl $name {
            pub(crate) fn export(&self, snapshot:&mut RuntimeStatsSnapshot) {
                $($( {
                    let key = stringify!($field);
                    let unit = if key.ends_with("_bytes") {"bytes"} else if key.ends_with("_ns") {"ns"} else {"count"};
                    if cfg!(target_os="linux") || !key.starts_with("linux_") {
                        insert_counter(&mut snapshot.$section,key,unit,self.$field.0.load(Relaxed));
                    }
                } )+)+
            }
        }
    }
}
counters!(IoCounters {
    object_io { snapshot_payload_get_calls, snapshot_payload_get_bytes }
    vfs_read {
        demand_calls, demand_requested_bytes, demand_returned_bytes, demand_errors,
        demand_zero, demand_short, demand_ns, window_hit_bytes, window_extra_bytes,
        window_unique_bytes, window_repeat_bytes, window_unclassified_bytes,
        ram_wait_ns, ram_copy_ns, ram_unique_bytes, ram_repeat_bytes, ram_unclassified_bytes,
        ram_ready_discards, ram_ready_discard_bytes, ram_hint_attempts, demand_hint_attempts
    }
    vfs_write { write_outcomes, write_requested_bytes, returned_write_bytes, write_zero, write_short, write_errors, write_outcome_ns }
    cache { direct_read_calls, direct_read_bytes, direct_read_ns, direct_read_misses }
    bridge { linux_read_reply_calls, linux_read_reply_ns, linux_read_reply_errors, linux_read_full_ns, linux_read_full_calls }
    upload_queue { worker_permit_ns, worker_permits, worker_completed, worker_other_outcomes }
});
counters!(FetchCounters {
    cache {
        eager_hits, eager_misses, recheck_hits, recheck_misses, probe_hit_bytes,
        probe_cancelled, probe_errors, range_probe_hits, range_probe_misses, probe_permit_ns, probe_handoff_ns, probe_backend_ns,
        fill_calls, fill_bytes, fill_errors, fill_permit_ns, fill_handoff_ns, fill_backend_ns,
        prefetch_unique_bytes, prefetch_repeat_bytes, prefetch_unclassified_bytes, prefetch_loaded_bytes
    }
    object_io {
        fetch_transit_ns, ram_fill_attempts, fetch_admission_ns, fetch_pacing_ns, fetch_join_ns, foreground_attempts,
        prefetch_attempts, scrub_attempts, fetch_verified_bytes
    }
});

impl IoCounters {
    pub(super) fn read(&self, requested: u64, returned: Option<u64>, elapsed: Duration) {
        self.demand_calls.inc();
        self.demand_requested_bytes.add(requested);
        self.demand_ns.time(elapsed);
        match returned {
            None => self.demand_errors.inc(),
            Some(0) => self.demand_zero.inc(),
            Some(n) => {
                self.demand_returned_bytes.add(n);
                if n < requested {
                    self.demand_short.inc();
                }
            }
        }
    }
    pub(super) fn write(&self, requested: u64, returned: Option<u64>, elapsed: Duration) {
        self.write_outcomes.inc();
        self.write_requested_bytes.add(requested);
        self.write_outcome_ns.time(elapsed);
        match returned {
            None => self.write_errors.inc(),
            Some(0) => self.write_zero.inc(),
            Some(n) => {
                self.returned_write_bytes.add(n);
                if n < requested {
                    self.write_short.inc();
                }
            }
        }
    }
    pub(super) fn direct(&self, read: Option<usize>, len: usize, ns: u64) {
        self.direct_read_calls.inc();
        self.direct_read_ns.add(ns);
        if let Some(n) = read.filter(|&n| n <= len) {
            self.direct_read_bytes.add(n as u64);
        } else {
            self.direct_read_misses.inc();
        }
    }
}
impl StudioVfs {
    /// Synchronous Linux data reply alone, including rejected replies.
    pub fn record_linux_read_reply(&self, elapsed: Duration, failed: bool) {
        let io = &self.state.metrics.io;
        io.linux_read_reply_calls.inc();
        io.linux_read_reply_ns.time(elapsed);
        if failed {
            io.linux_read_reply_errors.inc();
        }
    }
    /// Linux read from callback dispatch through data or error reply.
    pub fn record_linux_read_full(&self, elapsed: Duration) {
        self.state.metrics.io.linux_read_full_ns.time(elapsed);
        self.state.metrics.io.linux_read_full_calls.inc();
    }
}

/// Sorted, disjoint half-open intervals for one resident speculative copy.
/// Once tracking overflows, never guess whether later bytes are new.
#[derive(Debug, Default, Clone)]
pub(crate) struct Coverage {
    ranges: Vec<(u64, u64)>,
    exhausted: bool,
}
impl Coverage {
    pub(crate) fn consume(
        &mut self,
        start: u64,
        end: u64,
        unique: &Counter,
        repeated: &Counter,
        unknown: &Counter,
    ) {
        if start >= end {
            return;
        }
        let len = end - start;
        let first = self.ranges.partition_point(|&(_, b)| b < start);
        let last = self.ranges.partition_point(|&(a, _)| a <= end);
        if self.exhausted || (first == last && self.ranges.len() == 16) {
            self.exhausted = true;
            unknown.add(len);
            return;
        }
        let mut overlap = 0;
        let mut merged = (start, end);
        for &(a, b) in &self.ranges[first..last] {
            overlap += b.min(end) - a.max(start);
            merged = (merged.0.min(a), merged.1.max(b));
        }
        self.ranges.splice(first..last, [merged]);
        unique.add(len - overlap);
        repeated.add(overlap);
    }
}
#[test]
fn sfs1291_packed_reversed_overlapping_ranges_and_limit() {
    let mut coverage = Coverage::default();
    let stats = FetchCounters::default();
    let mut consume = |a, b| {
        coverage.consume(
            a,
            b,
            &stats.prefetch_unique_bytes,
            &stats.prefetch_repeat_bytes,
            &stats.prefetch_unclassified_bytes,
        )
    };
    consume(10, 15);
    consume(0, 5);
    consume(10, 15);
    consume(3, 12);
    assert_eq!(stats.prefetch_unique_bytes.0.load(Relaxed), 15);
    assert_eq!(stats.prefetch_repeat_bytes.0.load(Relaxed), 9);
    for i in 1..=17 {
        consume(20 * i, 20 * i + 1);
    }
    assert_eq!(stats.prefetch_unclassified_bytes.0.load(Relaxed), 2);
}

counters!(MacReads {
    bridge {
        macfuse_read_admitted, macfuse_read_unadmitted, macfuse_read_admission_ns,
        macfuse_read_reply_calls, macfuse_read_reply_ns, macfuse_read_reply_errors,
        macfuse_read_errno_replies, macfuse_read_reply_bytes, macfuse_read_full_ns,
        macfuse_inval_data_deferred, macfuse_inval_data_repeats, macfuse_inval_data_drained,
        macfuse_inval_attr_deferred, macfuse_inval_attr_repeats, macfuse_inval_attr_drained,
        macfuse_inval_data_barrier_ns, macfuse_inval_attr_barrier_ns,
        macfuse_inval_admitted_ns, macfuse_inval_unadmitted_ns,
        macfuse_inval_data_filtered, macfuse_inval_attr_filtered,
        macfuse_inval_data_prequeue, macfuse_inval_data_prequeue_ns,
        macfuse_inval_attr_prequeue, macfuse_inval_attr_prequeue_ns,
        macfuse_inval_enqueued, macfuse_inval_coalesced, macfuse_inval_closed,
        macfuse_inval_producer_waits, macfuse_inval_producer_wait_ns,
        macfuse_inval_notify_ok, macfuse_inval_notify_enoent, macfuse_inval_notify_errors,
        macfuse_inval_notify_ns, macfuse_inval_shutdown_skips
    }
});
counters!(WinReads {
    bridge {
        winfsp_read_admitted, winfsp_read_rejected, winfsp_read_admission_ns,
        winfsp_read_returns, winfsp_read_return_bytes, winfsp_read_return_errors,
        winfsp_read_post_vfs_ns, winfsp_read_full_ns
    }
});

impl StudioVfs {
    /// Publish idle counters only once a macFUSE adapter exists.
    pub fn enable_macfuse_read_metrics(&self) {
        self.state.metrics.mac_reads.get_or_init(Default::default);
    }

    /// Count first insertions separately from repeated requests at the read gate.
    pub fn record_macfuse_deferral(&self, data: bool, repeat: bool) {
        if let Some(m) = self.state.metrics.mac_reads.get() {
            match (data, repeat) {
                (true, false) => m.macfuse_inval_data_deferred.inc(),
                (true, true) => m.macfuse_inval_data_repeats.inc(),
                (false, false) => m.macfuse_inval_attr_deferred.inc(),
                (false, true) => m.macfuse_inval_attr_repeats.inc(),
            }
        }
    }

    /// One sample per drained inode and kind, split by overlapping admitted guards.
    pub fn record_macfuse_barrier(&self, data: bool, age: Duration, admitted: Duration) {
        if let Some(m) = self.state.metrics.mac_reads.get() {
            if data {
                m.macfuse_inval_data_drained.inc();
                m.macfuse_inval_data_barrier_ns.time(age);
            } else {
                m.macfuse_inval_attr_drained.inc();
                m.macfuse_inval_attr_barrier_ns.time(age);
            }
            m.macfuse_inval_admitted_ns.time(admitted);
            m.macfuse_inval_unadmitted_ns
                .time(age.saturating_sub(admitted));
        }
    }

    /// None means liveness filtered the request before the native queue.
    pub fn record_macfuse_prequeue(&self, data: bool, age: Option<Duration>) {
        if let Some(m) = self.state.metrics.mac_reads.get() {
            match (data, age) {
                (true, None) => m.macfuse_inval_data_filtered.inc(),
                (false, None) => m.macfuse_inval_attr_filtered.inc(),
                (true, Some(age)) => {
                    m.macfuse_inval_data_prequeue.inc();
                    m.macfuse_inval_data_prequeue_ns.time(age);
                }
                (false, Some(age)) => {
                    m.macfuse_inval_attr_prequeue.inc();
                    m.macfuse_inval_attr_prequeue_ns.time(age);
                }
            }
        }
    }

    /// Some(true) added a queue slot, Some(false) merged, None saw shutdown.
    pub fn record_macfuse_enqueue(&self, inserted: Option<bool>, waited: Option<Duration>) {
        if let Some(m) = self.state.metrics.mac_reads.get() {
            match inserted {
                Some(true) => m.macfuse_inval_enqueued.inc(),
                Some(false) => m.macfuse_inval_coalesced.inc(),
                None => m.macfuse_inval_closed.inc(),
            }
            if let Some(waited) = waited {
                m.macfuse_inval_producer_waits.inc();
                m.macfuse_inval_producer_wait_ns.time(waited);
            }
        }
    }

    /// Observe only the notify API result. None means the session guard refused entry.
    pub fn record_macfuse_notify(&self, call: Option<(Duration, std::io::Result<()>)>) {
        if let Some(m) = self.state.metrics.mac_reads.get() {
            let Some((elapsed, result)) = call else {
                m.macfuse_inval_shutdown_skips.inc();
                return;
            };
            m.macfuse_inval_notify_ns.time(elapsed);
            if result.is_ok() {
                m.macfuse_inval_notify_ok.inc();
            } else if result.is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound) {
                m.macfuse_inval_notify_enoent.inc();
            } else {
                m.macfuse_inval_notify_errors.inc();
            }
        }
    }

    /// Observe queue entry through the byte permit decision, including dispatch.
    pub fn record_macfuse_read_admission(&self, elapsed: Duration, admitted: bool) {
        if let Some(m) = self.state.metrics.mac_reads.get() {
            m.macfuse_read_admission_ns.time(elapsed);
            if admitted {
                m.macfuse_read_admitted.inc();
            } else {
                m.macfuse_read_unadmitted.inc();
            }
        }
    }

    /// None denotes an errno reply. Its delivery can independently succeed or fail.
    pub fn record_macfuse_read_reply(
        &self,
        reply: Duration,
        full: Duration,
        data: Option<usize>,
        failed: bool,
    ) {
        if let Some(m) = self.state.metrics.mac_reads.get() {
            m.macfuse_read_reply_calls.inc();
            m.macfuse_read_reply_ns.time(reply);
            m.macfuse_read_full_ns.time(full);
            if failed {
                m.macfuse_read_reply_errors.inc();
            }
            match data {
                None => m.macfuse_read_errno_replies.inc(),
                Some(n) if !failed => m.macfuse_read_reply_bytes.add(n as u64),
                Some(_) => {}
            }
        }
    }

    /// Publish idle counters only once a WinFSP context exists.
    pub fn enable_winfsp_read_metrics(&self) {
        self.state.metrics.win_reads.get_or_init(Default::default);
    }

    /// Observe callback entry through the lifetime tracker's admission decision.
    pub fn record_winfsp_read_admission(&self, elapsed: Duration, admitted: bool) {
        if let Some(m) = self.state.metrics.win_reads.get() {
            m.winfsp_read_admission_ns.time(elapsed);
            if admitted {
                m.winfsp_read_admitted.inc();
            } else {
                m.winfsp_read_rejected.inc();
            }
        }
    }

    /// Observe admitted futures at return. WinFSP owns subsequent kernel delivery.
    pub fn record_winfsp_read_return(&self, post_vfs: Duration, full: Duration, data: Option<u32>) {
        if let Some(m) = self.state.metrics.win_reads.get() {
            m.winfsp_read_returns.inc();
            m.winfsp_read_post_vfs_ns.time(post_vfs);
            m.winfsp_read_full_ns.time(full);
            match data {
                Some(n) => m.winfsp_read_return_bytes.add(u64::from(n)),
                None => m.winfsp_read_return_errors.inc(),
            }
        }
    }
}
