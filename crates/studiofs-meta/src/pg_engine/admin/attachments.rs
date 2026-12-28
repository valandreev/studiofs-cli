//! BYOS-aware admin pairing. The ordinary API cannot return an unpaired dump.
use super::*;
use crate::shared_metadata::admin::{SharedCounterView, SharedVolumeRestoreRows};
use crate::shared_metadata::byos::{Cut, Image, Protection};
use tokio_postgres::Transaction;

pub(super) fn refused() -> SharedAdminError {
    MetaError::Storage(
        "attachment metadata requires a verified paired archive and empty destination".into(),
    )
    .into()
}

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

pub(super) struct Pair {
    cut: Cut,
    extension: Vec<u8>,
}
pub(super) struct Rows<'a>(pub(super) &'a SharedVolumeExport);
impl SharedVolumeRestoreRows for Rows<'_> {
    fn counters(&self) -> Box<dyn ExactSizeIterator<Item = SharedCounterView<'_>> + Send + '_> {
        Box::new(self.0.counters.iter().map(|c| SharedCounterView {
            name: &c.name,
            value: c.value,
        }))
    }
    fn events(&self) -> Box<dyn ExactSizeIterator<Item = SharedEventView<'_>> + Send + '_> {
        Box::new(self.0.events.iter().map(|e| SharedEventView {
            batch_version: e.batch_version,
            event_type: &e.event_type,
            event_payload: &e.event_payload,
            client_id: e.client_id.as_deref(),
            client_timestamp: e.client_timestamp,
        }))
    }
}

fn registration(uuid: &str, head: i64) -> Result<([u8; 16], u64), SharedAdminError> {
    Ok((
        uuid::Uuid::parse_str(uuid)
            .map_err(|_| refused())?
            .into_bytes(),
        head.try_into().map_err(|_| refused())?,
    ))
}

// Hash the ordinary restore inputs in order, without building a second dump.
fn fingerprint(restore: SharedVolumeRestore<'_>) -> Result<[u8; 32], SharedAdminError> {
    let state = restore.state;
    if state.checkpoint_sha256 != &Sha256::digest(state.checkpoint)[..] {
        return Err(refused());
    }
    let mut h = Sha256::new();
    h.update(
        postcard::to_stdvec(&(
            restore.uuid,
            restore.name,
            restore.block_size,
            restore.volume_protocol,
            state.format_version,
            state.head_version,
            state.checkpoint_version,
            state.checkpoint_sha256,
            state.publication_state,
            state.generation,
        ))
        .map_err(|_| refused())?,
    );
    h.update(Sha256::digest(state.format_info));
    let counters = restore.rows.counters();
    h.update((counters.len() as u64).to_be_bytes());
    for c in counters {
        h.update(postcard::to_stdvec(&(c.name, c.value)).map_err(|_| refused())?)
    }
    for e in restore.rows.events() {
        h.update(
            postcard::to_stdvec(&(
                e.batch_version,
                e.event_type,
                e.client_id,
                e.client_timestamp,
            ))
            .map_err(|_| refused())?,
        );
        h.update(Sha256::digest(e.event_payload));
    }
    Ok(h.finalize().into())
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
    let rows = Rows(export);
    let baseline = fingerprint(rows.restore())?;
    Ok(Some(Pair {
        cut: image.cut,
        extension: image.portable(&baseline).map_err(|_| refused())?,
    }))
}

impl Rows<'_> {
    pub(super) fn restore(&self) -> SharedVolumeRestore<'_> {
        SharedVolumeRestore {
            name: &self.0.volume.name,
            uuid: &self.0.volume.uuid,
            block_size: self.0.volume.block_size,
            state: self.0.state.view(),
            volume_protocol: &self.0.volume_protocol,
            rows: self,
            lease_renew_interval: std::time::Duration::from_secs(1),
        }
    }
}

impl Pair {
    pub(super) fn verify(
        &self,
        restore: SharedVolumeRestore<'_>,
    ) -> Result<Vec<u8>, SharedAdminError> {
        if registration(restore.uuid, restore.state.head_version)?
            != (self.cut.volume, self.cut.head)
        {
            return Err(refused());
        }
        Image::import(self.cut, &fingerprint(restore)?, &self.extension)
            .and_then(|image| image.export())
            .map_err(|_| refused())
    }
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
