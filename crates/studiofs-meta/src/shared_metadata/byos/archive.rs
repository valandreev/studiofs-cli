//! Paired portable archive shared by PostgreSQL and Valkey.
use super::{Cut, Image};
use crate::MetaError;
use crate::shared_metadata::admin::{
    SharedAdminError, SharedCounterView, SharedEventView, SharedVolumeExport, SharedVolumeRestore,
    SharedVolumeRestoreRows,
};
use sha2::{Digest, Sha256};
pub(crate) fn refused() -> SharedAdminError {
    MetaError::Storage(
        "attachment metadata requires a verified paired archive and empty destination".into(),
    )
    .into()
}

pub(crate) struct Pair {
    pub(crate) cut: Cut,
    pub(crate) extension: Vec<u8>,
}
pub(crate) struct Rows<'a>(pub(crate) &'a SharedVolumeExport);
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

pub(crate) fn registration(uuid: &str, head: i64) -> Result<([u8; 16], u64), SharedAdminError> {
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

impl Rows<'_> {
    pub(crate) fn restore(&self) -> SharedVolumeRestore<'_> {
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
    // Verify the source before substituting only the destination transport.
    #[cfg(all(test, feature = "redis", feature = "postgres"))]
    pub(crate) fn rebind(
        &self,
        export: &mut SharedVolumeExport,
        endpoint: &str,
        _permit: &super::Protection,
    ) -> Result<Self, SharedAdminError> {
        let image = Image::restore(self.cut, &self.verify(Rows(export).restore())?)
            .map_err(|_| refused())?;
        let mut format = crate::decode_format_info(&export.state.format_info)?;
        format.metadata = crate::schema::shared_metadata_config(endpoint, 0);
        export.state.format_info = serde_json::to_vec(&format).map_err(|_| refused())?;
        Self::capture(export, &image)
    }

    pub(crate) fn capture(
        export: &SharedVolumeExport,
        image: &Image,
    ) -> Result<Self, SharedAdminError> {
        if export.snapshot_entries != 0
            || registration(&export.volume.uuid, export.state.head_version)?
                != (image.cut.volume, image.cut.head)
        {
            return Err(refused());
        }
        let baseline = fingerprint(Rows(export).restore())?;
        Ok(Self {
            cut: image.cut,
            extension: image.portable(&baseline).map_err(|_| refused())?,
        })
    }
    pub(crate) fn verify(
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
}
