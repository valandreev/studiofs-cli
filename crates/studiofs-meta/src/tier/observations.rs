//! Disposable, client-local evidence. No serving state or mutation grants.
use super::*;
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use std::time::SystemTime;

const RETIRE: TableDefinition<u8, u64> = TableDefinition::new("retire_cursor_v1");
const SAMPLES: TableDefinition<u64, &[u8]> = TableDefinition::new("settled_v1");

/// Only unselected STANDARD or an observed transition bound to a settled
/// selection. Pending work and temporary returns always require new probes.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct TierObservation {
    /// Immutable ID within the bound deployment.
    pub object: u64,
    /// Canonical key and store digest.
    pub binding: [u8; 32],
    /// Encoded length on the original endpoint.
    pub len: NonZeroU64,
    /// None for STANDARD, exact settled selection ID for remote.
    pub selection: Option<[u8; 16]>,
    /// Metadata cut at sampling.
    pub cut: u64,
    /// Original HEAD time, never renewed on reuse.
    pub at: SystemTime,
}

/// One local cache per qualified deployment. Redb excludes concurrent opens.
pub struct TierObservations(Database);

fn unavailable<E>(_: E) -> TierError {
    TierError::Metadata(MetaError::Storage(
        "tier observation cache unavailable".into(),
    ))
}

impl TierIndex {
    /// Scope must bind the deployment, prefix, mapping and volume.
    pub fn observations(&self, scope: [u8; 32]) -> Result<TierObservations, TierError> {
        let name = scope.map(|b| format!("{b:02x}")).concat();
        let db = Database::builder()
            .set_cache_size(4 << 20)
            .create(self.directory.join(format!("tier-{name}.redb")))
            .map_err(unavailable)?;
        let tx = db.begin_write().map_err(unavailable)?;
        tx.open_table(SAMPLES).map_err(unavailable)?;
        tx.commit().map_err(unavailable)?;
        Ok(TierObservations(db))
    }
}
impl TierObservations {
    /// Absence requires a provider observation. Never infer placement.
    pub fn get(&self, object: u64) -> Result<Option<TierObservation>, TierError> {
        let tx = self.0.begin_read().map_err(unavailable)?;
        let table = tx.open_table(SAMPLES).map_err(unavailable)?;
        table
            .get(object)
            .map_err(unavailable)?
            .map(|v| postcard::from_bytes(v.value()).map_err(unavailable))
            .transpose()
    }
    /// Advance one page of local evidence retirement alongside observation.
    /// Only absence from a completed graph can discard a sample. Losing a
    /// sample requires a fresh probe and never affects controller receipts.
    pub fn retire(&self, index: &TierIndex) -> Result<(), TierError> {
        use std::ops::Bound::{Excluded, Unbounded};
        index.check_complete()?;
        let tx = self.0.begin_write().map_err(unavailable)?;
        {
            let mut cursor = tx.open_table(RETIRE).map_err(unavailable)?;
            let after = cursor
                .get(0)
                .map_err(unavailable)?
                .map(|r| r.value())
                .unwrap_or(0);
            let mut table = tx.open_table(SAMPLES).map_err(unavailable)?;
            let ids = table
                .range((Excluded(after), Unbounded))
                .map_err(unavailable)?
                .take(32)
                .map(|v| v.map(|(k, _)| k.value()).map_err(unavailable))
                .collect::<Result<Vec<_>, _>>()?;
            for id in &ids {
                if !index.contains(*id)? {
                    table.remove(*id).map_err(unavailable)?;
                }
            }
            let next = if ids.len() == 32 { ids[31] } else { 0 };
            cursor.insert(0, next).map_err(unavailable)?;
        }
        tx.commit().map_err(unavailable)
    }

    /// One bounded transaction per provider page, independent of authority.
    pub fn record(&self, page: &[TierObservation]) -> Result<(), TierError> {
        if page.is_empty() {
            return Ok(());
        }
        if page.len() > 32 {
            return Err(TierError::Unsupported);
        }
        let tx = self.0.begin_write().map_err(unavailable)?;
        {
            let mut table = tx.open_table(SAMPLES).map_err(unavailable)?;
            for row in page {
                table
                    .insert(
                        row.object,
                        postcard::to_stdvec(row).map_err(unavailable)?.as_slice(),
                    )
                    .map_err(unavailable)?;
            }
        }
        tx.commit().map_err(unavailable)
    }
}
