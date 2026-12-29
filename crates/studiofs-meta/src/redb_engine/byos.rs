use super::RedbMetaEngine;
use super::layout::{BASE_DENTRIES_TABLE, fold_dentry_name};
use crate::engine::{MetaError, MetaInodes};
use crate::schema::ROOT_INO;
use crate::shared_metadata::byos::{Error, Image, Result, Stream};
use crate::shared_metadata::replication::local_state::LOCAL_PG_VERSION_COUNTER;
use crate::types::{FileType, Ino};
use redb::{ReadableDatabase, ReadableTable};

impl RedbMetaEngine {
    pub(crate) fn project_attachments(&self, stream: &Stream) -> Result<Image> {
        // Follow begin_write_txn's lock order. No ordinary write or database
        // replacement can cross the position check and projection commit.
        let _writer = self.write_txn_lock.lock().map_err(|_| Error::Storage)?;
        let db = self
            .db
            .as_ref()
            .ok_or(Error::Denied)?
            .read()
            .map_err(|_| Error::Storage)?;
        let tx = db.begin_read().map_err(|_| Error::Storage)?;
        let format = Self::read_format_info_from_read_txn(&tx).map_err(|_| Error::Corrupt)?;
        let volume = uuid::Uuid::parse_str(&format.uuid).map_err(|_| Error::Corrupt)?;
        if volume.as_bytes() != &stream.head.volume {
            return Err(Error::Conflict);
        }
        let head = Self::read_counter_from_read_txn(&tx, LOCAL_PG_VERSION_COUNTER)
            .map_err(|_| Error::Storage)?;
        if head != stream.head.head {
            return Err(Error::Stale);
        }
        stream.reconcile(&db, &tx)
    }

    /// Whether a verified attachment cut was ever installed locally. Its later
    /// absence from the shared backend is corruption, never a detach.
    pub(crate) fn attachments_observed(&self) -> Result<bool> {
        let tx = self.begin_read_txn().map_err(|_| Error::Storage)?;
        crate::shared_metadata::byos::installed(&tx)
    }

    /// Check the replicated base namespace only. Local overlays are the
    /// caller's responsibility. `None` means the parent is not published.
    pub(crate) fn published_slot_free(&self, parent: Ino, name: &[u8]) -> Result<Option<bool>> {
        let storage = |_| Error::Storage;
        let mut current = parent;
        for depth in 0..=1024 {
            let Some(base) = self.get_base_attr(current).map_err(storage)? else {
                return Ok(None);
            };
            let local = match self.get_attr(current) {
                Err(MetaError::InodeNotFound(_)) => return Ok(None),
                attr => attr.map_err(storage)?,
            };
            if base.kind != FileType::Directory || local.kind != FileType::Directory {
                return Err(Error::Denied);
            }
            if current == ROOT_INO {
                break;
            }
            if base.parent != local.parent || depth == 1024 {
                return Ok(None);
            }
            current = base.parent;
        }
        let fold = |name: &[u8]| {
            use unicode_normalization::UnicodeNormalization;
            let text = String::from_utf8_lossy(name).nfc().collect::<String>();
            fold_dentry_name(text.as_bytes()).into_owned()
        };
        let expected = fold(name);
        let tx = self.begin_read_txn().map_err(storage)?;
        let table = tx
            .open_table(BASE_DENTRIES_TABLE)
            .map_err(|_| Error::Storage)?;
        let prefix = parent.to_le_bytes();
        for row in table
            .range(prefix.as_slice()..)
            .map_err(|_| Error::Storage)?
        {
            let (key, _) = row.map_err(|_| Error::Storage)?;
            let Some(found) = key.value().strip_prefix(prefix.as_slice()) else {
                break;
            };
            if fold(found) == expected {
                return Ok(Some(false));
            }
        }
        Ok(Some(true))
    }
}

#[cfg(test)]
mod tests {
    use super::super::*;
    use crate::shared_metadata::byos::{Error, Image, Stream, tests::*};
    use crate::shared_metadata::replication::local_state::LOCAL_PG_VERSION_COUNTER;

    fn bootstrap(local: &RedbMetaEngine, stream: &Stream) -> Result<(), Error> {
        local.project_attachments(stream).map(|_| ())
    }

    #[test]
    fn byos_peer_requires_matching_ordinary_position() {
        let local = test_support::temp_engine();
        let mut format = test_support::test_format_info("peer");
        format.uuid = uuid::Uuid::from_bytes(start().volume).to_string();
        local.set_format_info(&format).unwrap();
        let stream = Stream {
            checkpoint: Image::empty(start()),
            head: start(),
            tail: vec![],
        };
        local.set_counter(LOCAL_PG_VERSION_COUNTER, 3).unwrap();
        assert_eq!(bootstrap(&local, &stream), Err(Error::Stale));
        local.set_counter(LOCAL_PG_VERSION_COUNTER, 5).unwrap();
        assert_eq!(bootstrap(&local, &stream), Err(Error::Stale));
        local.set_counter(LOCAL_PG_VERSION_COUNTER, 4).unwrap();
        assert_eq!(bootstrap(&local, &stream), Ok(()));
        assert_eq!(bootstrap(&local, &stream), Ok(()));
    }

    #[test]
    fn byos_peer_checks_volume_and_reconnects() {
        let local = test_support::temp_engine();
        local.set_counter(LOCAL_PG_VERSION_COUNTER, 4).unwrap();
        let mut format = test_support::test_format_info("peer");
        format.uuid = uuid::Uuid::from_bytes([7; 16]).to_string();
        local.set_format_info(&format).unwrap();
        let initial = Image::empty(start());
        let record = initial.prepare(&attach()).unwrap();
        let mut stream = Stream {
            checkpoint: initial.clone(),
            head: start(),
            tail: vec![],
        };
        assert_eq!(bootstrap(&local, &stream), Err(Error::Conflict));
        format.uuid = uuid::Uuid::from_bytes(start().volume).to_string();
        local.set_format_info(&format).unwrap();
        bootstrap(&local, &stream).unwrap();
        stream.head.revision = 1;
        assert_eq!(bootstrap(&local, &stream), Err(Error::Corrupt));
        stream.tail.push(record.wire().unwrap());
        bootstrap(&local, &stream).unwrap();
        let good = stream.clone();
        stream.tail[0] = initial.prepare(&attach()).unwrap().wire().unwrap();
        assert_eq!(bootstrap(&local, &stream), Err(Error::Conflict));
        stream.tail[0][4] = 99;
        assert_eq!(bootstrap(&local, &stream), Err(Error::Corrupt));
        stream.tail.clear();
        stream.head = start();
        assert_eq!(bootstrap(&local, &stream), Err(Error::Corrupt));
        bootstrap(&local, &good).unwrap();
    }
}
