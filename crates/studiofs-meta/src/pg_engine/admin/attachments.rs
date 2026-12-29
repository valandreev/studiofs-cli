//! BYOS-aware admin pairing. The ordinary API cannot return an unpaired dump.
use super::*;
use crate::shared_metadata::byos::Protection;
#[cfg(test)]
pub(super) use crate::shared_metadata::byos::archive::Rows;
use crate::shared_metadata::byos::archive::registration;
pub(super) use crate::shared_metadata::byos::archive::{Pair, refused};
use tokio_postgres::Transaction;
pub(super) async fn present(tx: &Transaction<'_>, vol: i64) -> Result<bool, SharedAdminError> {
    let exists: bool = tx
        .query_one("SELECT to_regclass('byos_v1_state') IS NOT NULL", &[])
        .await
        .and_then(|row| row.try_get(0))
        .map_err(|_| refused())?;
    if !exists {
        return Ok(false);
    }
    tx.query_one(
        "SELECT EXISTS(SELECT FROM byos_v1_state WHERE vol=$1)",
        &[&vol],
    )
    .await
    .and_then(|row| row.try_get(0))
    .map_err(|_| refused())
}

pub(super) async fn capture(
    tx: &Transaction<'_>,
    export: &SharedVolumeExport,
    permit: Option<&Protection>,
) -> Result<Option<Pair>, SharedAdminError> {
    let vol = export.volume.volume_id;
    if !present(tx, vol).await? {
        return Ok(None);
    }
    permit.ok_or_else(refused)?;
    if export.snapshot_entries != 0 {
        return Err(refused());
    }
    let (volume, head) = registration(&export.volume.uuid, export.state.head_version)?;
    let image = crate::pg_engine::byos::load(tx, vol, volume, head, false)
        .await
        .and_then(|stream| stream.current())
        .map_err(|_| refused())?;
    Pair::capture(export, &image).map(Some)
}

impl Pair {
    pub(super) async fn install(
        &self,
        tx: &Transaction<'_>,
        vol: i64,
        image: &[u8],
    ) -> Result<(), SharedAdminError> {
        let revision = i64::try_from(self.cut.revision).map_err(|_| refused())?;
        let head = i64::try_from(self.cut.head).map_err(|_| refused())?;
        tx.execute(
            "INSERT INTO byos_v1_state(vol,schema_version,revision,floor,checkpoint_head,image)
                    VALUES($1,1,$2,$2,$3,$4)",
            &[&vol, &revision, &head, &image],
        )
        .await
        .map_err(|_| refused())?;
        Ok(())
    }
}

#[cfg(test)]
pub(super) async fn paired_restore(
    client: &mut tokio_postgres::Client,
    export: &SharedVolumeExport,
    pair: &Pair,
    permit: &Protection,
) -> Result<i64, SharedAdminError> {
    restore_inner(client, Rows(export).restore(), Some((pair, permit))).await
}
