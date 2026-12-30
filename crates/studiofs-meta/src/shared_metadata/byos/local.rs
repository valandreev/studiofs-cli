//! Optional projection, written only at a verified ordinary replay cut.
use super::*;
use codec::{decode, encode};
use redb::ReadableDatabase;
use redb::{Database, ReadableTable, ReadableTableMetadata, TableDefinition};

const RETIREMENTS: TableDefinition<u64, u64> = TableDefinition::new("byos_v1_retirements");
const STATE: TableDefinition<u8, &[u8]> = TableDefinition::new("byos_v1_state");
const ROOTS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("byos_v1_roots");
const RECORDS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("byos_v1_records");

#[derive(Serialize, Deserialize)]
struct State {
    cut: Cut,
    generation: u64,
    receipts: BTreeMap<Id, Receipt>,
    checksum: [u8; 32],
}
#[derive(Serialize, Deserialize)]
enum Entry {
    Active(Descriptor),
    Retired(Identity),
}
fn storage<T>(_: T) -> Error {
    Error::Storage
}

pub(crate) fn installed(tx: &redb::ReadTransaction) -> Result<bool> {
    match tx.open_table(STATE) {
        Ok(table) => Ok(!table.is_empty().map_err(storage)?),
        Err(redb::TableError::TableDoesNotExist(_)) => Ok(false),
        Err(_) => Err(Error::Storage),
    }
}

impl Image {
    pub(crate) fn publication_slots(
        &self,
        tx: &redb::WriteTransaction,
    ) -> crate::MetaResult<Vec<(Slot, u64)>> {
        let table = tx
            .open_table(RETIREMENTS)
            .map_err(|e| crate::MetaError::Storage(e.to_string()))?;
        let mut slots = Vec::new();
        for receipt in self.receipts.values() {
            let until = match receipt.op {
                Operation::Retire(_) => {
                    table.get(receipt.revision)?.map_or(u64::MAX, |v| v.value())
                }
                Operation::Attach { .. } if self.active.contains_key(&receipt.slot) => u64::MAX,
                _ => continue,
            };
            slots.push((
                Slot {
                    parent: receipt.slot.parent,
                    name: fold_slot_name(&receipt.slot.name),
                },
                until,
            ));
        }
        Ok(slots)
    }

    pub(super) fn install(&self, db: &Database, previous: Option<Cut>) -> Result<()> {
        self.validate()?;
        let tx = db.begin_write().map_err(storage)?;
        {
            let mut state = tx.open_table(STATE).map_err(storage)?;
            let mut roots = tx.open_table(ROOTS).map_err(storage)?;
            let mut records = tx.open_table(RECORDS).map_err(storage)?;
            let old = state
                .get(0)
                .map_err(storage)?
                .map(|v| decode::<State>(v.value()))
                .transpose()?;
            if old.as_ref().map(|s| s.cut) != previous {
                return Err(Error::Conflict);
            }
            if let Some(old) = old {
                if old.cut.volume != self.cut.volume
                    || old.cut.head > self.cut.head
                    || old.cut.revision > self.cut.revision
                    || old
                        .receipts
                        .iter()
                        .any(|(id, r)| self.receipts.get(id) != Some(r))
                {
                    return Err(Error::Conflict);
                }
            } else if !roots.is_empty().map_err(storage)? || !records.is_empty().map_err(storage)? {
                return Err(Error::Corrupt);
            }
            roots.retain(|_, _| false).map_err(storage)?;
            records.retain(|_, _| false).map_err(storage)?;
            for (slot, d) in &self.active {
                roots
                    .insert(encode(slot)?.as_slice(), d.identity.attachment.as_slice())
                    .map_err(storage)?;
                records
                    .insert(
                        d.identity.attachment.as_slice(),
                        encode(&Entry::Active(d.clone()))?.as_slice(),
                    )
                    .map_err(storage)?;
            }
            for (key, id) in &self.retired {
                records
                    .insert(key.as_slice(), encode(&Entry::Retired(*id))?.as_slice())
                    .map_err(storage)?;
            }
            // The same write transaction separates work predating the first
            // observation of a retirement from legitimate later slot reuse.
            for receipt in self.receipts.values().filter(|r| {
                matches!(r.op, Operation::Retire(_))
                    && previous.is_none_or(|cut| r.revision > cut.revision)
            }) {
                let end = crate::RedbMetaEngine::next_attachment_event(&tx).map_err(storage)?;
                tx.open_table(RETIREMENTS)
                    .map_err(storage)?
                    .insert(receipt.revision, end)
                    .map_err(storage)?;
            }
            let header = State {
                cut: self.cut,
                generation: self.generation,
                receipts: self.receipts.clone(),
                checksum: digest(self)?,
            };
            state
                .insert(0, encode(&header)?.as_slice())
                .map_err(storage)?;
        }
        tx.commit().map_err(storage)
    }

    pub(super) fn reopen(db: &Database, cut: Cut) -> Result<Self> {
        let tx = db.begin_read().map_err(storage)?;
        let state = tx.open_table(STATE).map_err(storage)?;
        let roots = tx.open_table(ROOTS).map_err(storage)?;
        let records = tx.open_table(RECORDS).map_err(storage)?;
        let s: State = decode(
            state
                .get(0)
                .map_err(storage)?
                .ok_or(Error::Corrupt)?
                .value(),
        )?;
        if s.cut != cut {
            return Err(Error::Corrupt);
        }
        let mut image = Self::empty(cut);
        image.generation = s.generation;
        image.receipts = s.receipts;
        for row in records.iter().map_err(storage)? {
            let (key, data) = row.map_err(storage)?;
            match decode(data.value())? {
                Entry::Active(d) => {
                    if key.value() != d.identity.attachment
                        || roots
                            .get(encode(&d.slot)?.as_slice())
                            .map_err(storage)?
                            .ok_or(Error::Corrupt)?
                            .value()
                            != key.value()
                    {
                        return Err(Error::Corrupt);
                    }
                    image.active.insert(d.slot.clone(), d);
                }
                Entry::Retired(id) => {
                    if key.value() != id.attachment {
                        return Err(Error::Corrupt);
                    }
                    image.retired.insert(id.attachment, id);
                }
            }
        }
        if roots.len().map_err(storage)? != image.active.len() as u64
            || digest(&image)? != s.checksum
        {
            return Err(Error::Corrupt);
        }
        image.validate()?;
        Ok(image)
    }
}

impl Stream {
    // The caller holds the engine writer lock across this snapshot and install.
    pub(crate) fn reconcile(&self, db: &Database, tx: &redb::ReadTransaction) -> Result<Image> {
        let previous = match tx.open_table(STATE) {
            Ok(table) => {
                let state: State = decode(
                    table
                        .get(0)
                        .map_err(storage)?
                        .ok_or(Error::Corrupt)?
                        .value(),
                )?;
                Some(Image::reopen(db, state.cut)?)
            }
            Err(redb::TableError::TableDoesNotExist(_)) => None,
            Err(_) => return Err(Error::Storage),
        };
        let cut = previous.as_ref().map(|image| image.cut);
        let next = observe(cut, Some(self))?.ok_or(Error::Corrupt)?;
        if cut == Some(next.cut) {
            return previous.filter(|old| old == &next).ok_or(Error::Conflict);
        }
        next.install(db, cut)?;
        Ok(next)
    }
}
