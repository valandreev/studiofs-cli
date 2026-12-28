//! Private, disposable scan state. No table is part of a serving checkpoint.
use super::*;
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use std::path::Path;

const RESERVED: TableDefinition<u64, ()> = TableDefinition::new("reserved");
const OBJECTS: TableDefinition<u64, (u64, u8)> = TableDefinition::new("objects");
const JOURNAL: TableDefinition<u64, &[u8]> = TableDefinition::new("journal");
const OPEN: u8 = 1;
const HISTORY: u8 = 2;
const SHARED: u8 = 4;

/// A restartable walk of one published cut. Drop and restart on any error,
/// cancellation, owner change or takeover. Durable work lives on the controller.
pub struct TierIndex {
    pub(super) directory: std::path::PathBuf,
    db: Database,
    pub(crate) volume: TierSnapshot,
    pub(crate) token: uuid::Uuid,
    pub(crate) reader: tail::Reader,
    pub(crate) phase: u8,
    pub(crate) cursor: (u64, u64),
    pub(crate) expected: Option<(u64, u64)>,
    counts: (u64, u64),
    after: u64,
}
fn storage<E>(_: E) -> TierError {
    TierError::Metadata(MetaError::Storage("tier scratch index unavailable".into()))
}

/// Unique object ID, sole potential owner and optional per-object receipt.
pub struct IndexedKey {
    /// Original payload identity.
    pub object: u64,
    /// Multiple or historical owners are never candidates.
    pub owner: Option<u64>,
    /// Durable evidence only. Always observe the provider before acting.
    pub receipt: Option<TierIntent>,
}
impl TierIndex {
    pub(crate) fn new(
        path: &Path,
        volume: TierSnapshot,
        token: uuid::Uuid,
    ) -> Result<Self, TierError> {
        // Anonymous scratch is reclaimed on process death. Only the shared
        // write-ahead intent and journal survive a lost lease.
        let file = tempfile::tempfile_in(path).map_err(storage)?;
        let db = Database::builder()
            .set_cache_size(4 << 20)
            .create_with_backend(redb::backends::FileBackend::new(file))
            .map_err(storage)?;
        let mut scan = Self {
            directory: path.to_owned(),
            db,
            volume,
            token,
            reader: Default::default(),
            phase: 0,
            cursor: (0, 0),
            expected: None,
            counts: (0, 0),
            after: 0,
        };
        let items = scan.volume.receipts().to_vec();
        scan.merge(&[], &items)?;
        if let Some(p) = scan.volume.pending() {
            scan.merge(&[(0, p.object)], &[])?;
        }
        Ok(scan)
    }
    pub(crate) fn merge(
        &mut self,
        rows: &[(i64, u64)],
        items: &[TierIntent],
    ) -> Result<(), TierError> {
        let mut tx = self.db.begin_write().map_err(storage)?;
        tx.set_durability(redb::Durability::None).map_err(storage)?;
        {
            let mut objects = tx.open_table(OBJECTS).map_err(storage)?;
            let mut journal = tx.open_table(JOURNAL).map_err(storage)?;
            for (ino, id) in rows
                .iter()
                .copied()
                .chain(items.iter().map(|r| (0, r.object)))
            {
                if id == 0 {
                    return Err(TierError::Unsupported);
                }
                let (mut owner, mut flags) = objects
                    .get(id)
                    .map_err(storage)?
                    .map(|v| v.value())
                    .unwrap_or_default();
                let old = flags;
                match ino {
                    -1 => flags |= OPEN,
                    -2 => flags |= HISTORY,
                    -3 => flags |= OPEN | SHARED,
                    0 => (),
                    n if n > 0 => {
                        if owner != 0 && owner != n as u64 {
                            flags |= SHARED;
                        }
                        owner = n as u64;
                    }
                    _ => return Err(TierError::Unsupported),
                }
                self.counts.0 += u64::from((old ^ flags) & OPEN != 0);
                self.counts.1 += u64::from((old ^ flags) & HISTORY != 0);
                objects.insert(id, (owner, flags)).map_err(storage)?;
            }
            for r in items {
                journal
                    .insert(
                        r.object,
                        postcard::to_stdvec(r).map_err(storage)?.as_slice(),
                    )
                    .map_err(storage)?;
            }
        }
        tx.commit().map_err(storage)
    }
    /// Authority cut after complete, verified discovery extensions.
    pub fn snapshot(&self) -> &TierSnapshot {
        &self.volume
    }

    pub(crate) fn extend_discovery(
        &mut self,
        rows: &[(u64, u64)],
        current: TierSnapshot,
    ) -> Result<(), TierError> {
        let mut changes = Vec::new();
        for &(ino, id) in rows {
            // An edge can sort behind either cursor. Include it, but make
            // it ineligible until the next stable read of its full history.
            changes.push((i64::try_from(ino).map_err(|_| TierError::Stale)?, id));
            changes.push((-3, id));
        }
        let old = self.counts.0;
        self.merge(&changes, &[])?;
        if let Some((open, _)) = &mut self.expected {
            // At most the distinct added keys may have grown the open set.
            // Exact parity is still required when iteration begins.
            *open = open
                .checked_add(self.counts.0 - old)
                .ok_or(TierError::Stale)?;
        }
        self.volume = current;
        Ok(())
    }
    // Reserve arrivals on either side of the provider cursor exactly once.
    // Kept out of OBJECTS so they cannot be ranked in this sweep.
    pub(crate) fn reserve_tail(
        &mut self,
        ids: impl IntoIterator<Item = u64>,
        current: TierSnapshot,
    ) -> Result<Vec<u64>, TierError> {
        let mut tx = self.db.begin_write().map_err(storage)?;
        tx.set_durability(redb::Durability::None).map_err(storage)?;
        let mut new = Vec::new();
        {
            let mut reserved = tx.open_table(RESERVED).map_err(storage)?;
            for id in ids {
                if reserved.insert(id, ()).map_err(storage)?.is_none() {
                    new.push(id);
                }
            }
        }
        tx.commit().map_err(storage)?;
        self.volume = current;
        Ok(new)
    }
    pub(crate) fn contains(&self, id: u64) -> Result<bool, TierError> {
        let tx = self.db.begin_read().map_err(storage)?;
        Ok(tx
            .open_table(OBJECTS)
            .map_err(storage)?
            .get(id)
            .map_err(storage)?
            .is_some())
    }
    pub(super) fn check_complete(&self) -> Result<(), TierError> {
        if self.phase != 4 || self.expected.is_some_and(|v| v != self.counts) {
            return Err(TierError::Stale);
        }
        Ok(())
    }
    /// Point lookup for advisory reads after accounting the full graph.
    pub fn sole_receipt(&self, object: u64, ino: u64) -> Result<Option<TierIntent>, TierError> {
        self.check_complete()?;
        let tx = self.db.begin_read().map_err(storage)?;
        let owners = tx.open_table(OBJECTS).map_err(storage)?;
        if owners.get(object).map_err(storage)?.map(|v| v.value()) != Some((ino, OPEN)) {
            return Ok(None);
        }
        tx.open_table(JOURNAL)
            .map_err(storage)?
            .get(object)
            .map_err(storage)?
            .map(|v| postcard::from_bytes(v.value()).map_err(storage))
            .transpose()
    }
    /// Advance through the deduplicated disk index after the last input page.
    pub fn next_key(&mut self) -> Result<Option<IndexedKey>, TierError> {
        self.check_complete()?;
        let tx = self.db.begin_read().map_err(storage)?;
        let objects = tx.open_table(OBJECTS).map_err(storage)?;
        let Some((k, v)) = objects
            .range((
                std::ops::Bound::Excluded(self.after),
                std::ops::Bound::Unbounded,
            ))
            .map_err(storage)?
            .next()
            .transpose()
            .map_err(storage)?
        else {
            return Ok(None);
        };
        let object = k.value();
        let (ino, flags) = v.value();
        if (ino != 0) != (flags & OPEN != 0) {
            return Err(TierError::Stale);
        }
        let receipt = tx
            .open_table(JOURNAL)
            .map_err(storage)?
            .get(object)
            .map_err(storage)?
            .map(|v| postcard::from_bytes(v.value()).map_err(storage))
            .transpose()?;
        self.after = object;
        Ok(Some(IndexedKey {
            object,
            owner: (flags == OPEN).then_some(ino),
            receipt,
        }))
    }
}

pub(crate) fn journal_key(object: u64) -> Vec<u8> {
    [PREFIX, format!("receipt.{object:020}").as_bytes()].concat()
}

pub(crate) fn decode_journal(name: &[u8], value: &[u8]) -> Result<(u64, TierIntent), TierError> {
    let ((head, item), rest) = postcard::take_from_bytes::<(u64, TierIntent)>(value)
        .map_err(|_| TierError::Unsupported)?;
    if !rest.is_empty()
        || item.id == [0; 16]
        || item.ino <= crate::types::ROOT_INO
        || item.ino == CONTROL_INO
        || item.object == 0
        || name != journal_key(item.object)
    {
        return Err(TierError::Unsupported);
    }
    Ok((head, item))
}

const ORDER: TableDefinition<(u8, i64, u64), (u64, u64)> = TableDefinition::new("ranking");
impl TierIndex {
    /// Retain only the ranking, immutable ID, length and potential owner.
    pub fn rank(&self, rows: &[(bool, i64, u64, u64, u64)]) -> Result<(), TierError> {
        let mut tx = self.db.begin_write().map_err(storage)?;
        tx.set_durability(redb::Durability::None).map_err(storage)?;
        {
            let mut order = tx.open_table(ORDER).map_err(storage)?;
            for &(manual, time, id, ino, len) in rows {
                order
                    .insert((u8::from(!manual), time, id), (ino, len))
                    .map_err(storage)?;
            }
        }
        tx.commit().map_err(storage)
    }
    /// Visit deterministic oldest-first candidates without holding a serving lock.
    pub fn ranked(
        &self,
        mut visit: impl FnMut(bool, u64, u64, u64) -> Result<bool, TierError>,
    ) -> Result<(), TierError> {
        let tx = self.db.begin_read().map_err(storage)?;
        let order = tx.open_table(ORDER).map_err(storage)?;
        for row in order.iter().map_err(storage)? {
            let (key, value) = row.map_err(storage)?;
            let (priority, _, id) = key.value();
            let (ino, len) = value.value();
            if !visit(priority == 0, id, ino, len)? {
                break;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disk_scan_replays_pages_and_deduplicates_nonadjacent_owners_and_receipts() {
        let token = uuid::Uuid::new_v4();
        let volume = TierSnapshot {
            target: TierTarget::Volume,
            uuid: String::new(),
            attr: None,
            head: 8,
            sequence: 0,
            volume: Record {
                fence: Some(token.into_bytes()),
                ..Record::default()
            },
            inode: Record::default(),
            published: false,
            binding_published: true,
        };
        let tmp = studiofs_test_support::workspace_target_tempdir("tier-index-");
        let mut scan = TierIndex::new(tmp.path(), volume, token).unwrap();
        const KEYS: u64 = 32768;
        for start in (1..=KEYS).step_by(32) {
            let page = (start..start + 32)
                .map(|id| ((id + 10) as i64, id))
                .collect::<Vec<_>>();
            scan.merge(&page, &[]).unwrap();
            if start == 1 {
                scan.merge(&page, &[]).unwrap()
            }
        }
        assert!(scan.next_key().is_err());
        for start in (1..=KEYS).step_by(32) {
            let open = (start..start + 32).map(|id| (-1, id)).collect::<Vec<_>>();
            scan.merge(&open, &[]).unwrap();
        }
        scan.merge(&[(555, 1), (-2, 2), (-2, 2), (-3, 3)], &[])
            .unwrap();
        for start in [1, 33, 65] {
            let page = (start..start + 32)
                .map(|id| TierIntent {
                    id: uuid::Uuid::new_v4().into_bytes(),
                    ino: id + 10,
                    object: id,
                    head: 4,
                    epoch: 1,
                    policy_revision: 2,
                    encoded_len: NonZeroU64::MIN,
                    digest: [3; 32],
                    binding: [5; 32],
                    operation: TierOperation::Protect,
                })
                .collect::<Vec<_>>();
            scan.merge(&[], &page).unwrap();
        }
        scan.phase = 4;
        scan.expected = Some((KEYS + 1, 1));
        assert!(matches!(scan.next_key(), Err(TierError::Stale)));
        scan.expected = Some((KEYS, 1));
        for id in 1..=KEYS {
            let row = scan.next_key().unwrap().unwrap();
            assert_eq!(row.object, id);
            assert_eq!(row.owner, (id > 3).then_some(id + 10));
            assert_eq!(row.receipt.map(|r| r.object), (id <= 96).then_some(id));
        }
        assert!(scan.next_key().unwrap().is_none());

        // A completed scan can invalidate disposable cache rows. Reopens
        // continue from the last bounded retirement window.
        let scope = [7; 32];
        let cache = scan.observations(scope).unwrap();
        for start in [KEYS, KEYS + 32, KEYS + 64] {
            let rows = (start..start + 32)
                .map(|object| TierObservation {
                    object,
                    cut: 7,
                    binding: [5; 32],
                    selection: None,
                    len: NonZeroU64::MIN,
                    at: std::time::SystemTime::now(),
                })
                .collect::<Vec<_>>();
            cache.record(&rows).unwrap();
        }
        scan.expected = Some((KEYS + 1, 1));
        assert!(matches!(cache.retire(&scan), Err(TierError::Stale)));
        assert!(cache.get(KEYS + 1).unwrap().is_some());
        scan.expected = Some((KEYS, 1));
        drop(cache);
        for pass in 1..=3 {
            let cache = scan.observations(scope).unwrap();
            cache.retire(&scan).unwrap();
            assert!(cache.get(KEYS).unwrap().is_some());
            assert!(
                cache.get(KEYS + pass * 32 - 1).unwrap().is_none(),
                "orphan survived retirement page {pass}"
            );
            if pass < 3 {
                assert!(cache.get(KEYS + pass * 32).unwrap().is_some())
            }
        }
    }
}
