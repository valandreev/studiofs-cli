//! Optional advisory range observations. The owner drives all controller IO.
use super::{BuildHasher, Instant, LocalDemand, Mutex, RandomState, WINDOW};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const ROWS: usize = 32;
const PEERS: usize = 16;
const LIMIT: usize = 65536;

/// Exact caller range. Reads name the selected immutable object generation,
/// not a prepared inode epoch. Writes never imply eventual publication.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub enum RangeKey {
    Read {
        ino: u64,
        object: u64,
        file: u64,
        payload: u32,
        len: u64,
    },
    Write {
        session: u128,
        ino: u64,
        epoch: u64,
        file: u64,
        len: u64,
    },
}
#[derive(Clone, Copy, Serialize, Deserialize)]
struct Row {
    key: RangeKey,
    bytes: u64,
    revisits: u32,
    age: u32,
    span: u32,
}
#[derive(Serialize, Deserialize)]
struct Peer {
    session: u128,
    stamp: i64,
    rows: [Option<Row>; ROWS],
}

struct Entry {
    row: Row,
    first: Instant,
    last: Instant,
}
/// Bound to a single volume for this observer's lifetime.
pub struct Reporter {
    volume: Uuid,
    session: u128,
    hash: RandomState,
    slots: Box<[Mutex<Option<Entry>>]>,
    publishing: tokio::sync::Mutex<()>,
}
/// Bounded snapshot. Queries age even when the owner retains the view.
pub struct View {
    peers: Vec<Peer>,
    stamp: i64,
    start: Instant,
}
/// Score counts same-session repeats with a 15-second half life.
/// A first observation is visible but contributes no score.
#[derive(Default, Debug, Eq, PartialEq)]
pub struct Evidence {
    pub bytes: u64,
    pub revisits: u64,
    pub score: u64,
    pub age_ms: u64,
}

impl LocalDemand {
    /// Explicit second opt-in. Reject accidental reuse across volumes.
    pub fn share(&self, volume: Uuid) -> Option<&Reporter> {
        let r = self.shared.get_or_init(|| Reporter::new(volume));
        (r.volume == volume).then_some(r)
    }
}
impl Reporter {
    fn new(volume: Uuid) -> Self {
        Self {
            volume,
            session: Uuid::new_v4().as_u128(),
            hash: RandomState::new(),
            slots: (0..super::CAPACITY).map(|_| Mutex::new(None)).collect(),
            publishing: tokio::sync::Mutex::new(()),
        }
    }
    /// Identifies this writer incarnation, independent of transport reconnects.
    pub fn session(&self) -> u128 {
        self.session
    }
    pub(super) fn observe(&self, key: RangeKey, now: Instant) {
        // Keep write bursts from evicting read evidence and vice versa.
        let half = self.slots.len() / 2;
        let index = self.hash.hash_one(key) as usize % half
            + if matches!(key, RangeKey::Write { .. }) {
                half
            } else {
                0
            };
        let Some(mut slot) = self.slots[index].try_lock() else {
            return;
        };
        let len = match key {
            RangeKey::Read { len, .. } | RangeKey::Write { len, .. } => len,
        };
        if len == 0 {
            return;
        }
        if let Some(e) = slot.as_mut()
            && now.saturating_duration_since(e.first) < WINDOW
        {
            if e.row.key == key {
                e.last = e.last.max(now);
                e.row.bytes = e.row.bytes.saturating_add(len);
                e.row.revisits = e.row.revisits.saturating_add(1);
                return;
            }
            // A streaming pass may displace another singleton, never a repeat.
            if e.row.revisits > 0 {
                return;
            }
        }
        *slot = Some(Entry {
            row: Row {
                key,
                bytes: len,
                revisits: 0,
                age: 0,
                span: 0,
            },
            first: now,
            last: now,
        });
    }
    fn snapshot(&self, now: Instant, stamp: i64) -> Peer {
        let mut selected = Vec::with_capacity(self.slots.len());
        for slot in &self.slots {
            let Some(guard) = slot.try_lock() else {
                continue;
            };
            let Some(e) = guard.as_ref() else { continue };
            if now < e.last || now.duration_since(e.first) >= WINDOW {
                continue;
            }
            selected.push(Row {
                age: now.duration_since(e.last).as_millis() as u32,
                span: now.duration_since(e.first).as_millis() as u32,
                ..e.row
            });
        }
        selected.sort_unstable_by_key(|r| (std::cmp::Reverse(r.revisits), r.age));
        Peer {
            session: self.session,
            stamp,
            rows: std::array::from_fn(|i| selected.get(i).copied()),
        }
    }
}
impl View {
    pub(crate) fn reads(&self) -> impl Iterator<Item = RangeKey> + '_ {
        self.peers
            .iter()
            .flat_map(|p| p.rows.iter().flatten())
            .map(|r| r.key)
            .filter(|k| matches!(k, RangeKey::Read { .. }))
    }

    /// None means unknown, including expiry, eviction and unobserved ranges.
    pub fn sample(&self, key: RangeKey) -> Option<Evidence> {
        self.at(key, Instant::now())
    }
    fn at(&self, key: RangeKey, now: Instant) -> Option<Evidence> {
        let elapsed = u64::try_from(now.checked_duration_since(self.start)?.as_millis()).ok()?;
        let mut result: Option<Evidence> = None;
        for peer in &self.peers {
            let Ok(delta) = u64::try_from(self.stamp.saturating_sub(peer.stamp)) else {
                continue;
            };
            let delay = delta.saturating_add(elapsed);
            for row in peer.rows.iter().flatten() {
                if row.key != key || delay.saturating_add(row.span.into()) >= 60000 {
                    continue;
                }
                let age = delay + u64::from(row.age);
                let e = result.get_or_insert_with(|| Evidence {
                    age_ms: age,
                    ..Default::default()
                });
                e.age_ms = e.age_ms.min(age);
                e.bytes = e.bytes.saturating_add(row.bytes);
                e.revisits += u64::from(row.revisits);
                e.score += u64::from(row.revisits) >> (age / 15000);
            }
        }
        result
    }
}
#[cfg(test)]
pub(in crate::vfs) mod tests;

pub mod controller;
