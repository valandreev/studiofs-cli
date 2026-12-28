//! Opt-in mount-local demand samples. Never use missing evidence as a cold signal.
use super::StudioVfs;
use parking_lot::Mutex;
use std::hash::{BuildHasher, RandomState};
use std::time::{Duration, Instant};

const WINDOW: Duration = Duration::from_secs(60);
const CAPACITY: usize = 512;

/// Identities are scoped to this VFS lifetime. Never join an accepted writer
/// epoch to an immutable payload merely because the inode is the same.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub enum DemandKey {
    /// A range actually read from a specific immutable base object.
    BaseRead {
        /// Open inode.
        ino: u64,
        /// Immutable object id used to assemble the returned bytes.
        object: u64,
    },
    /// Bytes admitted by the writer stack before any later durability barrier.
    AcceptedWrite {
        /// Open inode.
        ino: u64,
        /// Local writer generation at admission.
        epoch: u64,
    },
}

/// Approximate sample for at most one minute. No publication or placement authority.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DemandSample {
    /// Returned or accepted bytes, including repeats.
    pub bytes: u64,
    /// Subsequent requests starting at the first sampled file offset in the window.
    pub revisits: u64,
}

struct Entry {
    key: DemandKey,
    start: Instant,
    anchor: u64,
    sample: DemandSample,
}

/// Fixed single-entry hash buckets. Collisions evict and contention drops
/// observations. No allocation, waiting or metadata lookups on insertion.
pub struct LocalDemand {
    #[cfg(feature = "shared-demand")]
    shared: std::sync::OnceLock<shared::Reporter>,
    hash: RandomState,
    slots: Box<[Mutex<Option<Entry>>]>,
}

impl StudioVfs {
    /// Enable local sampling for this VFS lifetime. Repeated calls reuse the table.
    /// No collection by default. No telemetry leaves the mount.
    pub fn enable_local_demand(&self) -> &LocalDemand {
        self.local_demand.get_or_init(LocalDemand::new)
    }
}

/// Only explicitly attributed handle requests contribute. In particular,
/// internal read-ahead, retained restores and headless backup are maintenance.
#[derive(Clone, Copy)]
pub(super) enum ReadOrigin {
    Maintenance,
    Mounted { caller_bytes: usize },
}

impl LocalDemand {
    pub(super) fn record(&self, key: DemandKey, offset: u64, bytes: u64) {
        #[cfg(feature = "shared-demand")]
        if let DemandKey::AcceptedWrite { ino, epoch } = key
            && let Some(r) = self.shared.get()
        {
            r.observe(
                shared::RangeKey::Write {
                    session: r.session(),
                    ino,
                    epoch,
                    file: offset,
                    len: bytes,
                },
                Instant::now(),
            );
        }
        if bytes == 0 {
            return;
        }
        let Some(mut slot) = self.slot(key).try_lock() else {
            return;
        };
        let now = Instant::now();
        if let Some(row) = slot.as_mut()
            && row.key == key
            && now.duration_since(row.start) < WINDOW
        {
            row.sample.bytes = row.sample.bytes.saturating_add(bytes);
            if row.anchor == offset {
                row.sample.revisits = row.sample.revisits.saturating_add(1);
            }
            return;
        }
        *slot = Some(Entry {
            key,
            start: now,
            anchor: offset,
            sample: DemandSample { bytes, revisits: 0 },
        });
    }

    pub(super) fn record_read(&self, ino: u64, object: u64, file: u64, _payload: u32, len: u64) {
        #[cfg(feature = "shared-demand")]
        self.record_shared_read(ino, object, file, _payload, len);
        self.record(DemandKey::BaseRead { ino, object }, file, len);
    }

    #[cfg(feature = "shared-demand")]
    pub(super) fn record_shared_read(
        &self,
        ino: u64,
        object: u64,
        file: u64,
        _payload: u32,
        len: u64,
    ) {
        if let Some(r) = self.shared.get() {
            r.observe(
                shared::RangeKey::Read {
                    ino,
                    object,
                    file,
                    payload: _payload,
                    len,
                },
                Instant::now(),
            );
        }
    }

    fn new() -> Self {
        Self {
            #[cfg(feature = "shared-demand")]
            shared: std::sync::OnceLock::new(),
            hash: RandomState::new(),
            slots: (0..CAPACITY).map(|_| Mutex::new(None)).collect(),
        }
    }

    fn slot(&self, key: DemandKey) -> &Mutex<Option<Entry>> {
        &self.slots[self.hash.hash_one(key) as usize % CAPACITY]
    }

    /// None covers unseen, expired, evicted, busy and unattributable operations.
    pub fn sample(&self, key: DemandKey) -> Option<DemandSample> {
        self.lookup(key, Instant::now())
    }

    fn lookup(&self, key: DemandKey, now: Instant) -> Option<DemandSample> {
        let slot = self.slot(key).try_lock()?;
        let entry = slot.as_ref()?;
        // Windows can report a small backwards clock step as a zero duration.
        (entry.key == key && now >= entry.start && now.duration_since(entry.start) < WINDOW)
            .then_some(entry.sample)
    }
}

#[cfg(test)]
mod tests;

#[cfg(feature = "shared-demand")]
pub mod shared;
