use super::*;

const INODE_LIFECYCLE_SCHEMA_VERSION_KEY: &str = "inode_lifecycle_schema_version";
const CURRENT_INODE_LIFECYCLE_SCHEMA_VERSION: u64 = 1;
const PENDING_REGULAR_FILE_RECOVERY_WIRE_MAGIC: &[u8; 8] = b"SFS-PFR\0";
const PENDING_REGULAR_FILE_RECOVERY_WIRE_VERSION: u8 = 2;
pub(crate) type PendingRecoveryDentry = (Ino, Vec<u8>);

#[derive(serde::Deserialize)]
struct LegacyPendingRegularFileRecoveryRecord {
    attr: InodeAttr,
    overlay: crate::schema::RegularFileOverlayState,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Version1PendingRegularFileRecoveryRecord {
    attr: InodeAttr,
    overlay: crate::schema::RegularFileOverlayState,
    dentries: Option<Vec<PendingRecoveryDentry>>,
    had_published_inode: Option<bool>,
}

/// Local-only recovery copy of uploaded slices for one unpublished content epoch.
/// Snapshot replacement excludes this versioned row; proven publication,
/// superseding epochs, or inode deletion retire it.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub(crate) struct PendingRegularFileRecoveryRecord {
    pub(crate) attr: InodeAttr,
    pub(crate) overlay: crate::schema::RegularFileOverlayState,
    #[serde(default)]
    pub(crate) dentries: Option<Vec<PendingRecoveryDentry>>,
    #[serde(default)]
    pub(crate) had_published_inode: Option<bool>,
    pub(crate) baseline_attr: Option<InodeAttr>,
}

fn encode_pending_regular_file_recovery(
    record: &PendingRegularFileRecoveryRecord,
) -> MetaResult<Vec<u8>> {
    let payload = encode(record)?;
    let mut bytes =
        Vec::with_capacity(PENDING_REGULAR_FILE_RECOVERY_WIRE_MAGIC.len() + 1 + payload.len());
    bytes.extend_from_slice(PENDING_REGULAR_FILE_RECOVERY_WIRE_MAGIC);
    bytes.push(PENDING_REGULAR_FILE_RECOVERY_WIRE_VERSION);
    bytes.extend_from_slice(&payload);
    Ok(bytes)
}

fn decode_pending_regular_file_recovery(
    bytes: &[u8],
) -> MetaResult<PendingRegularFileRecoveryRecord> {
    if let Some(versioned) = bytes.strip_prefix(PENDING_REGULAR_FILE_RECOVERY_WIRE_MAGIC) {
        let Some((&version, payload)) = versioned.split_first() else {
            return Err(MetaError::Storage(
                "pending regular-file recovery row has a truncated version".to_string(),
            ));
        };
        return match version {
            PENDING_REGULAR_FILE_RECOVERY_WIRE_VERSION => decode(payload),
            1 => {
                let old: Version1PendingRegularFileRecoveryRecord = decode(payload)?;
                Ok(PendingRegularFileRecoveryRecord {
                    attr: old.attr,
                    overlay: old.overlay,
                    dentries: old.dentries,
                    had_published_inode: old.had_published_inode,
                    baseline_attr: None,
                })
            }
            _ => Err(MetaError::Storage(format!(
                "unsupported pending regular-file recovery row version: {version}"
            ))),
        };
    }

    let legacy: LegacyPendingRegularFileRecoveryRecord = decode(bytes)?;
    Ok(PendingRegularFileRecoveryRecord {
        attr: legacy.attr,
        overlay: legacy.overlay,
        dentries: None,
        had_published_inode: None,
        baseline_attr: None,
    })
}

fn chunks_have_uploaded_payload(chunks: &BTreeMap<ChunkId, RegularFileChunkState>) -> bool {
    chunks
        .values()
        .flat_map(|chunk| chunk.slices.values())
        .any(|slice| {
            slice.payload.is_some()
                && slice.payload_state == crate::schema::PayloadRefState::Uploaded
        })
}

fn extend_chunk_payload_object_ids(
    chunks: &BTreeMap<ChunkId, RegularFileChunkState>,
    ids: &mut std::collections::HashSet<u64>,
) {
    ids.extend(
        chunks
            .values()
            .flat_map(|chunk| chunk.slices.values())
            .filter_map(|slice| slice.payload.as_ref().map(|payload| payload.object_id)),
    );
}

fn recovery_payloads_are_in_base(
    recovery: &PendingRegularFileRecoveryRecord,
    base: &BTreeMap<ChunkId, RegularFileChunkState>,
) -> bool {
    let mut recovery_ids = std::collections::HashSet::new();
    extend_chunk_payload_object_ids(&recovery.overlay.chunks, &mut recovery_ids);
    if recovery_ids.is_empty() {
        return false;
    }
    let mut base_ids = std::collections::HashSet::new();
    extend_chunk_payload_object_ids(base, &mut base_ids);
    recovery_ids.is_subset(&base_ids)
}

impl RedbMetaEngine {
    pub(crate) fn set_attr_in_txn(
        txn: &WriteTransaction,
        attr: &InodeAttr,
    ) -> MetaResult<InodeAttr> {
        let mut normalized = attr.clone();
        if normalized.kind == FileType::RegularFile {
            let has_committed_graph = Self::has_regular_file_chunk_rows_in_write_txn(
                txn,
                REGULAR_FILE_BASE_TABLE,
                normalized.ino,
            )?;
            Self::transition_upload_state_for_local_mutation(&mut normalized, has_committed_graph);
        }
        Self::set_inode_in_txn(txn, &normalized)?;
        Self::sync_inode_lifecycle_in_txn(txn, normalized.ino)?;
        Self::refresh_pending_regular_file_recovery_metadata_in_txn(txn, normalized.ino)?;
        Self::append_event_in_txn(
            txn,
            &crate::events::MetaEvent::SetAttr {
                attr: normalized.clone(),
            },
        )?;
        Ok(normalized)
    }

    pub(crate) fn get_base_attr(&self, ino: Ino) -> MetaResult<Option<InodeAttr>> {
        let txn = self.begin_read_txn()?;
        let table = txn
            .open_table(BASE_INODES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        table
            .get(ino)
            .map_err(|e| MetaError::Storage(e.to_string()))?
            .map(|value| decode::<InodeAttr>(value.value()))
            .transpose()
    }

    pub(crate) fn get_base_attr_in_write_txn(
        txn: &redb::WriteTransaction,
        ino: Ino,
    ) -> MetaResult<Option<InodeAttr>> {
        let table = txn
            .open_table(BASE_INODES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        table
            .get(ino)
            .map_err(|e| MetaError::Storage(e.to_string()))?
            .map(|value| decode::<InodeAttr>(value.value()))
            .transpose()
    }

    /// Ensure the inode lifecycle table exists and matches the current schema version.
    pub fn ensure_inode_lifecycle_table(&self) -> MetaResult<()> {
        let txn = self.begin_write_txn()?;
        let settings = txn
            .open_table(SETTINGS_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let current_version = settings
            .get(INODE_LIFECYCLE_SCHEMA_VERSION_KEY)
            .map_err(|e| MetaError::Storage(e.to_string()))?
            .map(|value| {
                let raw = value.value();
                if raw.len() != 8 {
                    return Err(MetaError::Storage(
                        "invalid inode lifecycle schema version payload".to_string(),
                    ));
                }
                let bytes: [u8; 8] = raw.try_into().map_err(|_| {
                    MetaError::Storage("invalid inode lifecycle schema version bytes".to_string())
                })?;
                Ok(u64::from_le_bytes(bytes))
            })
            .transpose()?;
        drop(settings);
        if current_version == Some(CURRENT_INODE_LIFECYCLE_SCHEMA_VERSION)
            && Self::inode_lifecycle_table_is_current_in_txn(&txn)?
        {
            txn.abort().map_err(|e| MetaError::Storage(e.to_string()))?;
            return Ok(());
        }
        Self::rebuild_inode_lifecycle_table_in_txn(&txn)?;
        txn.commit()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(())
    }

    pub(super) fn read_counter_from_read_txn(txn: &ReadTransaction, name: &str) -> MetaResult<u64> {
        let table = txn
            .open_table(COUNTERS_TABLE)
            .map_err(|error| MetaError::Storage(error.to_string()))?;
        Ok(table
            .get(name)
            .map_err(|error| MetaError::Storage(error.to_string()))?
            .map_or(0, |value| value.value()))
    }

    /// Return the current lifecycle record for one inode, if it is a regular file.
    ///
    /// The persisted lifecycle row is a recovery aid, not the source of truth for
    /// the current overlay state. Upload completion can update overlay slices in
    /// separate transactions, leaving that row briefly stale; derive the state
    /// from the same read snapshot used by the foreground metadata.
    pub fn get_inode_lifecycle(&self, ino: Ino) -> MetaResult<Option<InodeLifecycleRecord>> {
        let txn = self.begin_read_txn()?;
        Self::get_inode_lifecycle_from_read_txn(&txn, ino)
    }

    fn stored_inode_lifecycle(
        txn: &ReadTransaction,
        ino: Ino,
    ) -> MetaResult<Option<InodeLifecycleRecord>> {
        txn.open_table(INODE_LIFECYCLE_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?
            .get(ino)
            .map_err(|e| MetaError::Storage(e.to_string()))?
            .map(|value| decode::<InodeLifecycleRecord>(value.value()))
            .transpose()
    }

    pub(super) fn get_inode_lifecycle_from_read_txn(
        txn: &ReadTransaction,
        ino: Ino,
    ) -> MetaResult<Option<InodeLifecycleRecord>> {
        let stored_lifecycle = Self::stored_inode_lifecycle(txn, ino)?;
        let Some(stored_lifecycle) = stored_lifecycle else {
            return Ok(None);
        };
        if stored_lifecycle.state == InodeLifecycleState::DeletedBeforePublish {
            return Ok(Some(stored_lifecycle));
        }

        let prefer_current = Self::prefer_current_attr_for_inode_from_txn(txn, ino)?;
        let attr =
            match Self::resolve_attr_with_preference_in_read_snapshot(txn, ino, prefer_current) {
                Ok(attr) => attr,
                Err(MetaError::InodeNotFound(_)) => return Ok(Some(stored_lifecycle)),
                Err(error) => return Err(error),
            };
        if attr.kind != FileType::RegularFile {
            return Ok(Some(stored_lifecycle));
        }

        let overlay_chunks = Self::regular_file_chunk_states_for_inode_in_read_txn(
            txn,
            REGULAR_FILE_OVERLAY_TABLE,
            ino,
        )?;
        if overlay_chunks.is_empty() {
            return Ok(Some(stored_lifecycle));
        }
        Self::lifecycle_with_overlay(txn, ino, &attr, &overlay_chunks, Some(stored_lifecycle))
            .map(Some)
    }

    fn lifecycle_with_overlay(
        txn: &ReadTransaction,
        ino: Ino,
        attr: &InodeAttr,
        overlay_chunks: &BTreeMap<ChunkId, RegularFileChunkState>,
        stored_lifecycle: Option<InodeLifecycleRecord>,
    ) -> MetaResult<InodeLifecycleRecord> {
        let cleanup = match stored_lifecycle {
            Some(row) if row.state == InodeLifecycleState::DeletedBeforePublish => return Ok(row),
            Some(row) => row.deferred_cleanup_object_ids,
            None => Vec::new(),
        };
        let has_published_base = attr.committed_size > 0
            || attr.committed_content_epoch > 0
            || Self::has_regular_file_chunk_rows_in_read_txn(txn, REGULAR_FILE_BASE_TABLE, ino)?;
        Ok(Self::compute_inode_lifecycle_record(
            attr,
            overlay_chunks.values(),
            has_published_base,
            cleanup,
        ))
    }

    pub(crate) fn get_inode_lifecycle_in_write_txn(
        txn: &redb::WriteTransaction,
        ino: Ino,
    ) -> MetaResult<Option<InodeLifecycleRecord>> {
        let stored_lifecycle = txn
            .open_table(INODE_LIFECYCLE_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?
            .get(ino)
            .map_err(|e| MetaError::Storage(e.to_string()))?
            .map(|value| decode::<InodeLifecycleRecord>(value.value()))
            .transpose()?;
        let Some(stored_lifecycle) = stored_lifecycle else {
            return Ok(None);
        };
        if stored_lifecycle.state == InodeLifecycleState::DeletedBeforePublish {
            return Ok(Some(stored_lifecycle));
        }
        let attr = match Self::get_attr_merged_in_write_txn(txn, ino) {
            Ok(attr) => attr,
            Err(MetaError::InodeNotFound(_)) => return Ok(Some(stored_lifecycle)),
            Err(error) => return Err(error),
        };
        if attr.kind != FileType::RegularFile {
            return Ok(Some(stored_lifecycle));
        }
        let overlay_chunks = Self::regular_file_chunk_states_for_inode_in_write_txn(
            txn,
            REGULAR_FILE_OVERLAY_TABLE,
            ino,
        )?;
        if overlay_chunks.is_empty() {
            return Ok(Some(stored_lifecycle));
        }
        let has_published_base =
            Self::has_regular_file_chunk_rows_in_write_txn(txn, REGULAR_FILE_BASE_TABLE, ino)?
                || attr.committed_size > 0
                || attr.committed_content_epoch > 0;
        Ok(Some(Self::compute_inode_lifecycle_record(
            &attr,
            overlay_chunks.values(),
            has_published_base,
            stored_lifecycle.deferred_cleanup_object_ids,
        )))
    }

    /// Return all persisted inode lifecycle rows.
    pub fn list_inode_lifecycles(&self) -> MetaResult<Vec<InodeLifecycleRecord>> {
        let txn = self.begin_read_txn()?;
        let table = txn
            .open_table(INODE_LIFECYCLE_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let mut records = Vec::new();
        for row in table
            .iter()
            .map_err(|e| MetaError::Storage(e.to_string()))?
        {
            let (_ino, value) = row.map_err(|e| MetaError::Storage(e.to_string()))?;
            records.push(decode(value.value())?);
        }
        Ok(records)
    }

    /// Rebuild inode lifecycle rows from the current foreground metadata state.
    pub fn rebuild_inode_lifecycle_table(&self) -> MetaResult<()> {
        let txn = self.begin_write_txn()?;
        Self::rebuild_inode_lifecycle_table_in_txn(&txn)?;
        txn.commit()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(())
    }

    pub(super) fn rebuild_inode_lifecycle_table_in_txn(
        txn: &redb::WriteTransaction,
    ) -> MetaResult<()> {
        let preserved_deleted = {
            let table = txn
                .open_table(INODE_LIFECYCLE_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            let mut rows = Vec::new();
            for row in table
                .iter()
                .map_err(|e| MetaError::Storage(e.to_string()))?
            {
                let (_ino, value) = row.map_err(|e| MetaError::Storage(e.to_string()))?;
                let record: InodeLifecycleRecord = decode(value.value())?;
                if record.state == InodeLifecycleState::DeletedBeforePublish {
                    rows.push(record);
                }
            }
            rows
        };
        let mut lifecycle = txn
            .open_table(INODE_LIFECYCLE_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        lifecycle
            .retain(|_, _| false)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let mut preserved_inos = HashSet::with_capacity(preserved_deleted.len());
        for record in preserved_deleted {
            preserved_inos.insert(record.ino);
            let bytes = encode(&record)?;
            lifecycle
                .insert(record.ino, bytes.as_slice())
                .map_err(|e| MetaError::Storage(e.to_string()))?;
        }
        let regular_inos = {
            let inodes = txn
                .open_table(INODES_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            let mut inos = Vec::new();
            for row in inodes
                .iter()
                .map_err(|e| MetaError::Storage(e.to_string()))?
            {
                let (ino, value) = row.map_err(|e| MetaError::Storage(e.to_string()))?;
                let attr: InodeAttr = decode(value.value())?;
                if attr.kind == FileType::RegularFile {
                    inos.push(ino.value());
                }
            }
            inos
        };
        for ino in regular_inos {
            // Inode numbers are never reused, so DeletedBeforePublish is terminal even if a remote snapshot still contains the inode.
            if preserved_inos.contains(&ino) {
                continue;
            }
            let Some(attr) = Self::get_attr_from_write_table(txn, INODES_TABLE, ino)? else {
                continue;
            };
            let record = Self::compute_inode_lifecycle_record_in_txn(txn, &attr)?;
            let bytes = encode(&record)?;
            lifecycle
                .insert(record.ino, bytes.as_slice())
                .map_err(|e| MetaError::Storage(e.to_string()))?;
        }
        drop(lifecycle);
        Self::set_inode_lifecycle_schema_version_in_txn(txn)?;
        Ok(())
    }

    fn inode_lifecycle_table_is_current_in_txn(txn: &redb::WriteTransaction) -> MetaResult<bool> {
        let lifecycle = txn
            .open_table(INODE_LIFECYCLE_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let mut lifecycle_rows = lifecycle
            .iter()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        if let Some(row) = lifecycle_rows.next() {
            let _ = row.map_err(|e| MetaError::Storage(e.to_string()))?;
            return Ok(true);
        }
        drop(lifecycle_rows);
        drop(lifecycle);

        Ok(!Self::has_regular_file_inodes_in_txn(txn)?)
    }

    fn has_regular_file_inodes_in_txn(txn: &redb::WriteTransaction) -> MetaResult<bool> {
        let inodes = txn
            .open_table(INODES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        for row in inodes
            .iter()
            .map_err(|e| MetaError::Storage(e.to_string()))?
        {
            let (_ino, value) = row.map_err(|e| MetaError::Storage(e.to_string()))?;
            let attr: InodeAttr = decode(value.value())?;
            if attr.kind == FileType::RegularFile {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn set_inode_lifecycle_schema_version_in_txn(txn: &redb::WriteTransaction) -> MetaResult<()> {
        let mut settings = txn
            .open_table(SETTINGS_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let bytes = CURRENT_INODE_LIFECYCLE_SCHEMA_VERSION.to_le_bytes();
        settings
            .insert(INODE_LIFECYCLE_SCHEMA_VERSION_KEY, bytes.as_slice())
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(())
    }

    pub(super) fn put_inode_lifecycle_in_txn(
        txn: &redb::WriteTransaction,
        record: &InodeLifecycleRecord,
    ) -> MetaResult<()> {
        let mut table = txn
            .open_table(INODE_LIFECYCLE_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let bytes = encode(record)?;
        table
            .insert(record.ino, bytes.as_slice())
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(())
    }

    pub(super) fn remove_pending_base_replacement_in_txn(
        txn: &redb::WriteTransaction,
        ino: Ino,
    ) -> MetaResult<()> {
        let mut table = txn
            .open_table(PENDING_BASE_REPLACEMENT_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let _ = table
            .remove(ino)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(())
    }

    pub(super) fn remove_inode_lifecycle_in_txn(
        txn: &redb::WriteTransaction,
        ino: Ino,
    ) -> MetaResult<()> {
        Self::remove_pending_regular_file_recovery_in_txn(txn, ino)?;
        Self::remove_pending_base_replacement_in_txn(txn, ino)?;
        let mut table = txn
            .open_table(INODE_LIFECYCLE_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let _ = table
            .remove(ino)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(())
    }

    pub(crate) fn pending_uploaded_regular_file_recoveries(
        &self,
    ) -> MetaResult<Vec<PendingRegularFileRecoveryRecord>> {
        let txn = self.begin_read_txn()?;
        let table = txn
            .open_table(PENDING_REGULAR_FILE_RECOVERY_TABLE)
            .map_err(|error| MetaError::Storage(error.to_string()))?;
        table
            .iter()
            .map_err(|error| MetaError::Storage(error.to_string()))?
            .map(|row| {
                let (_, value) = row.map_err(|error| MetaError::Storage(error.to_string()))?;
                decode_pending_regular_file_recovery(value.value())
            })
            .collect()
    }

    pub(crate) fn has_pending_uploaded_regular_file_recoveries(&self) -> MetaResult<bool> {
        let txn = self.begin_read_txn()?;
        let table = txn
            .open_table(PENDING_REGULAR_FILE_RECOVERY_TABLE)
            .map_err(|error| MetaError::Storage(error.to_string()))?;
        table
            .iter()
            .map_err(|error| MetaError::Storage(error.to_string()))?
            .next()
            .transpose()
            .map(|row| row.is_some())
            .map_err(|error| MetaError::Storage(error.to_string()))
    }

    pub(crate) fn pending_recovery_payloads_are_published(
        &self,
        recovery: &PendingRegularFileRecoveryRecord,
    ) -> MetaResult<bool> {
        let txn = self.begin_read_txn()?;
        Self::pending_recovery_payloads_are_published_in_read_txn(&txn, recovery)
    }

    pub(crate) fn reconcile_pending_regular_file_recoveries(&self) -> MetaResult<()> {
        if self.db.is_none() {
            return Ok(());
        }

        let has_records = {
            let txn = self.begin_read_txn()?;
            let table = txn
                .open_table(PENDING_REGULAR_FILE_RECOVERY_TABLE)
                .map_err(|error| MetaError::Storage(error.to_string()))?;
            let mut rows = table
                .iter()
                .map_err(|error| MetaError::Storage(error.to_string()))?;
            rows.next().is_some()
        };
        if !has_records {
            return Ok(());
        }

        let txn = self.begin_immediate_write_txn()?;
        let records = {
            let table = txn
                .open_table(PENDING_REGULAR_FILE_RECOVERY_TABLE)
                .map_err(|error| MetaError::Storage(error.to_string()))?;
            table
                .iter()
                .map_err(|error| MetaError::Storage(error.to_string()))?
                .map(|row| {
                    let (_, value) = row.map_err(|error| MetaError::Storage(error.to_string()))?;
                    decode_pending_regular_file_recovery(value.value())
                })
                .collect::<MetaResult<Vec<_>>>()?
        };

        for record in records {
            if Self::pending_recovery_is_obsolete_in_write_txn(&txn, &record)? {
                Self::remove_pending_regular_file_recovery_in_txn(&txn, record.attr.ino)?;
            }
        }
        txn.commit()
            .map_err(|error| MetaError::Storage(error.to_string()))
    }

    fn pending_recovery_payloads_are_published_in_read_txn(
        txn: &redb::ReadTransaction,
        recovery: &PendingRegularFileRecoveryRecord,
    ) -> MetaResult<bool> {
        let base = Self::regular_file_chunk_states_for_inode_in_read_txn(
            txn,
            REGULAR_FILE_BASE_TABLE,
            recovery.attr.ino,
        )?;
        Ok(recovery_payloads_are_in_base(recovery, &base))
    }

    fn pending_recovery_is_obsolete_in_write_txn(
        txn: &redb::WriteTransaction,
        recovery: &PendingRegularFileRecoveryRecord,
    ) -> MetaResult<bool> {
        // Serving rows are sparse over base, so only the merged view can prove a deletion.
        let current = match Self::get_attr_merged_in_write_txn(txn, recovery.attr.ino) {
            Ok(current) => current,
            Err(MetaError::InodeNotFound(_)) => {
                return Ok(recovery.had_published_inode == Some(true));
            }
            Err(error) => return Err(error),
        };
        if current.kind != FileType::RegularFile || current.crtime != recovery.attr.crtime {
            return Ok(true);
        }
        if current.content_epoch > recovery.attr.content_epoch {
            return Ok(true);
        }
        // An older publication can hold the same objects at other ranges; only a publication
        // of this exact epoch proves the row's graph.
        if !current.is_upload_pending() && current.content_epoch == recovery.attr.content_epoch {
            let base = Self::regular_file_chunk_states_for_inode_in_write_txn(
                txn,
                REGULAR_FILE_BASE_TABLE,
                recovery.attr.ino,
            )?;
            return Ok(recovery_payloads_are_in_base(recovery, &base));
        }
        Ok(false)
    }

    pub(super) fn pending_recovery_object_ids_from_read_txn(
        txn: &ReadTransaction,
        refs: &mut std::collections::HashSet<u64>,
    ) -> MetaResult<()> {
        let recoveries = txn
            .open_table(PENDING_REGULAR_FILE_RECOVERY_TABLE)
            .map_err(|error| MetaError::Storage(error.to_string()))?;
        for row in recoveries
            .iter()
            .map_err(|error| MetaError::Storage(error.to_string()))?
        {
            let (_, value) = row.map_err(|error| MetaError::Storage(error.to_string()))?;
            let record = decode_pending_regular_file_recovery(value.value())?;
            extend_chunk_payload_object_ids(&record.overlay.chunks, refs);
        }
        Ok(())
    }

    /// Capture legacy pending overlays from the recovered live view before a
    /// remote snapshot replaces that view during redb repair.
    pub(crate) fn backfill_missing_uploaded_regular_file_recoveries(&self) -> MetaResult<()> {
        let txn = self.begin_immediate_write_txn()?;
        let attrs = {
            let table = txn
                .open_table(INODES_TABLE)
                .map_err(|error| MetaError::Storage(error.to_string()))?;
            let mut attrs = Vec::new();
            for row in table
                .iter()
                .map_err(|error| MetaError::Storage(error.to_string()))?
            {
                let (_, value) = row.map_err(|error| MetaError::Storage(error.to_string()))?;
                let attr: InodeAttr = decode(value.value())?;
                if attr.kind == FileType::RegularFile && attr.is_upload_pending() {
                    attrs.push(attr);
                }
            }
            attrs
        };

        let mut recoveries = txn
            .open_table(PENDING_REGULAR_FILE_RECOVERY_TABLE)
            .map_err(|error| MetaError::Storage(error.to_string()))?;
        for attr in attrs {
            let previous = recoveries
                .get(attr.ino)
                .map_err(|error| MetaError::Storage(error.to_string()))?
                .map(|value| decode_pending_regular_file_recovery(value.value()))
                .transpose()?;
            let chunks = Self::regular_file_chunk_states_for_inode_in_write_txn(
                &txn,
                REGULAR_FILE_OVERLAY_TABLE,
                attr.ino,
            )?;
            let ino = attr.ino;
            let (dentries, had_published_inode) =
                Self::pending_recovery_namespace_in_write_txn(&txn, ino)?;
            let baseline_attr = previous
                .as_ref()
                .filter(|previous| {
                    previous.attr.crtime == attr.crtime
                        && previous.attr.content_epoch == attr.content_epoch
                })
                .and_then(|previous| previous.baseline_attr.clone())
                .or(Self::get_base_attr_in_write_txn(&txn, ino)?);
            let record = match previous {
                Some(mut previous)
                    if previous.attr.crtime == attr.crtime
                        && previous.attr.content_epoch > attr.content_epoch =>
                {
                    previous.dentries.get_or_insert(dentries);
                    previous.had_published_inode =
                        Some(previous.had_published_inode.unwrap_or(false) || had_published_inode);
                    previous
                }
                Some(previous)
                    if previous.attr.crtime == attr.crtime
                        && previous.attr.content_epoch == attr.content_epoch =>
                {
                    let overlay = Self::pending_regular_file_recovery_overlay(
                        &chunks,
                        Some(&previous.overlay),
                    );
                    if !chunks_have_uploaded_payload(&overlay.chunks) {
                        let mut previous = previous;
                        previous.attr = attr.clone();
                        previous.dentries = Some(dentries);
                        previous.had_published_inode = Some(
                            previous.had_published_inode.unwrap_or(false) || had_published_inode,
                        );
                        previous.baseline_attr = baseline_attr;
                        previous
                    } else {
                        PendingRegularFileRecoveryRecord {
                            attr: attr.clone(),
                            overlay,
                            dentries: Some(dentries),
                            had_published_inode: Some(
                                previous.had_published_inode.unwrap_or(false)
                                    || had_published_inode,
                            ),
                            baseline_attr,
                        }
                    }
                }
                _ => {
                    let overlay = Self::pending_regular_file_recovery_overlay(&chunks, None);
                    if !chunks_have_uploaded_payload(&overlay.chunks) {
                        let _ = recoveries
                            .remove(ino)
                            .map_err(|error| MetaError::Storage(error.to_string()))?;
                        continue;
                    }
                    PendingRegularFileRecoveryRecord {
                        attr: attr.clone(),
                        overlay,
                        dentries: Some(dentries),
                        had_published_inode: Some(had_published_inode),
                        baseline_attr,
                    }
                }
            };
            let bytes = encode_pending_regular_file_recovery(&record)?;
            recoveries
                .insert(ino, bytes.as_slice())
                .map_err(|error| MetaError::Storage(error.to_string()))?;
        }

        drop(recoveries);
        txn.commit()
            .map_err(|error| MetaError::Storage(error.to_string()))
    }

    fn pending_recovery_namespace_in_write_txn(
        txn: &redb::WriteTransaction,
        ino: Ino,
    ) -> MetaResult<(Vec<PendingRecoveryDentry>, bool)> {
        let dentries =
            Self::dentry_keys_for_inode_in_write_index(txn, DENTRIES_BY_INODE_TABLE, ino)?
                .into_iter()
                .map(|key| {
                    let (parent, name) = decode_dentry_key(&key)?;
                    Ok((parent, name.to_vec()))
                })
                .collect::<MetaResult<Vec<_>>>()?;
        let had_published_inode = txn
            .open_table(BASE_INODES_TABLE)
            .map_err(|error| MetaError::Storage(error.to_string()))?
            .get(ino)
            .map_err(|error| MetaError::Storage(error.to_string()))?
            .is_some();
        Ok((dentries, had_published_inode))
    }

    fn pending_regular_file_recovery_overlay(
        chunks: &BTreeMap<ChunkId, RegularFileChunkState>,
        previous: Option<&crate::schema::RegularFileOverlayState>,
    ) -> crate::schema::RegularFileOverlayState {
        let mut chunks = chunks.clone();
        if let Some(previous) = previous {
            for (chunk_id, chunk) in &mut chunks {
                if let Some(previous_chunk) = previous.chunks.get(chunk_id) {
                    let completed =
                        super::payload_objects::CompletedOverlayPayloads::new(previous_chunk);
                    for slice in chunk.slices.values_mut() {
                        completed.preserve(slice);
                    }
                }
            }
        }
        crate::schema::RegularFileOverlayState { chunks }
    }

    pub(super) fn remove_pending_regular_file_recovery_in_txn(
        txn: &redb::WriteTransaction,
        ino: Ino,
    ) -> MetaResult<()> {
        let mut table = txn
            .open_table(PENDING_REGULAR_FILE_RECOVERY_TABLE)
            .map_err(|error| MetaError::Storage(error.to_string()))?;
        let _ = table
            .remove(ino)
            .map_err(|error| MetaError::Storage(error.to_string()))?;
        Ok(())
    }

    pub(super) fn sync_pending_regular_file_recovery_in_txn(
        txn: &redb::WriteTransaction,
        attr: &InodeAttr,
        chunks: &BTreeMap<ChunkId, RegularFileChunkState>,
    ) -> MetaResult<()> {
        if attr.kind != FileType::RegularFile || !attr.is_upload_pending() {
            return Self::remove_pending_regular_file_recovery_in_txn(txn, attr.ino);
        }

        let mut recoveries = txn
            .open_table(PENDING_REGULAR_FILE_RECOVERY_TABLE)
            .map_err(|error| MetaError::Storage(error.to_string()))?;
        let previous = recoveries
            .get(attr.ino)
            .map_err(|error| MetaError::Storage(error.to_string()))?
            .map(|value| decode_pending_regular_file_recovery(value.value()))
            .transpose()?;

        if let Some(previous) = previous.as_ref()
            && previous.attr.crtime == attr.crtime
            && previous.attr.is_upload_pending()
            && previous.attr.content_epoch > attr.content_epoch
        {
            tracing::warn!(
                ino = attr.ino,
                recovery_epoch = previous.attr.content_epoch,
                current_epoch = attr.content_epoch,
                "kept a newer pending regular-file recovery row"
            );
            return Ok(());
        }

        let previous_for_epoch = previous.as_ref().filter(|previous| {
            previous.attr.crtime == attr.crtime
                && previous.attr.is_upload_pending()
                && previous.attr.content_epoch == attr.content_epoch
        });
        if !chunks_have_uploaded_payload(chunks) && previous_for_epoch.is_none() {
            let _ = recoveries
                .remove(attr.ino)
                .map_err(|error| MetaError::Storage(error.to_string()))?;
            return Ok(());
        }

        let overlay = Self::pending_regular_file_recovery_overlay(
            chunks,
            previous_for_epoch.map(|previous| &previous.overlay),
        );
        if !chunks_have_uploaded_payload(&overlay.chunks) {
            let _ = recoveries
                .remove(attr.ino)
                .map_err(|error| MetaError::Storage(error.to_string()))?;
            return Ok(());
        }

        let (dentries, had_published_inode) =
            Self::pending_recovery_namespace_in_write_txn(txn, attr.ino)?;
        let baseline_attr = previous_for_epoch
            .and_then(|previous| previous.baseline_attr.clone())
            .or(Self::get_base_attr_in_write_txn(txn, attr.ino)?);
        let had_published_inode = previous_for_epoch
            .is_some_and(|previous| previous.had_published_inode == Some(true))
            || had_published_inode;
        if previous_for_epoch.is_some_and(|previous| {
            previous.attr == *attr
                && previous.overlay.chunks == overlay.chunks
                && previous.dentries.as_ref() == Some(&dentries)
                && previous.had_published_inode == Some(had_published_inode)
                && previous.baseline_attr == baseline_attr
        }) {
            return Ok(());
        }

        let bytes = encode_pending_regular_file_recovery(&PendingRegularFileRecoveryRecord {
            attr: attr.clone(),
            overlay,
            dentries: Some(dentries),
            had_published_inode: Some(had_published_inode),
            baseline_attr,
        })?;
        recoveries
            .insert(attr.ino, bytes.as_slice())
            .map_err(|error| MetaError::Storage(error.to_string()))?;
        Ok(())
    }

    pub(super) fn sync_pending_regular_file_recovery_for_inode_in_txn(
        txn: &redb::WriteTransaction,
        ino: Ino,
    ) -> MetaResult<()> {
        let Some(attr) = Self::get_attr_from_write_table(txn, INODES_TABLE, ino)? else {
            return Self::remove_pending_regular_file_recovery_in_txn(txn, ino);
        };
        if attr.kind != FileType::RegularFile {
            return Self::remove_pending_regular_file_recovery_in_txn(txn, ino);
        }
        let chunks = Self::regular_file_chunk_states_for_inode_in_write_txn(
            txn,
            REGULAR_FILE_OVERLAY_TABLE,
            ino,
        )?;
        Self::sync_pending_regular_file_recovery_in_txn(txn, &attr, &chunks)
    }

    pub(super) fn refresh_pending_regular_file_recovery_metadata_in_txn(
        txn: &redb::WriteTransaction,
        ino: Ino,
    ) -> MetaResult<()> {
        let mut table = txn
            .open_table(PENDING_REGULAR_FILE_RECOVERY_TABLE)
            .map_err(|error| MetaError::Storage(error.to_string()))?;
        let Some(mut record) = table
            .get(ino)
            .map_err(|error| MetaError::Storage(error.to_string()))?
            .map(|value| decode_pending_regular_file_recovery(value.value()))
            .transpose()?
        else {
            return Ok(());
        };
        let Some(attr) = Self::get_attr_from_write_table(txn, INODES_TABLE, ino)? else {
            return Ok(());
        };
        if attr.kind != FileType::RegularFile || attr.crtime != record.attr.crtime {
            return Ok(());
        }

        let (dentries, had_published_inode) =
            Self::pending_recovery_namespace_in_write_txn(txn, ino)?;
        let baseline_attr = record
            .baseline_attr
            .clone()
            .or(Self::get_base_attr_in_write_txn(txn, ino)?);
        let had_published_inode =
            record.had_published_inode.unwrap_or(false) || had_published_inode;
        let same_epoch = attr.content_epoch == record.attr.content_epoch;
        if (!same_epoch || record.attr == attr)
            && record.dentries.as_ref() == Some(&dentries)
            && record.had_published_inode == Some(had_published_inode)
            && record.baseline_attr == baseline_attr
        {
            return Ok(());
        }
        if same_epoch {
            record.attr = attr;
        }
        record.dentries = Some(dentries);
        record.had_published_inode = Some(had_published_inode);
        record.baseline_attr = baseline_attr;
        let bytes = encode_pending_regular_file_recovery(&record)?;
        table
            .insert(ino, bytes.as_slice())
            .map_err(|error| MetaError::Storage(error.to_string()))?;
        Ok(())
    }

    pub(super) fn record_deleted_before_publish_in_txn(
        txn: &redb::WriteTransaction,
        attr: &InodeAttr,
        deferred_cleanup_object_ids: Vec<u64>,
    ) -> MetaResult<InodeLifecycleRecord> {
        Self::remove_pending_regular_file_recovery_in_txn(txn, attr.ino)?;
        let has_published_base = attr.committed_size > 0 || attr.committed_content_epoch > 0;
        let record = InodeLifecycleRecord {
            ino: attr.ino,
            state: InodeLifecycleState::DeletedBeforePublish,
            local_visible_size: attr.size,
            published_size: attr.committed_size,
            local_content_epoch: attr.content_epoch,
            published_content_epoch: attr.committed_content_epoch,
            has_published_base,
            retention: PayloadRetentionClass::DeletedBeforePublish,
            deferred_cleanup_object_ids,
        };
        Self::put_inode_lifecycle_in_txn(txn, &record)?;
        Ok(record)
    }

    pub(super) fn sync_inode_lifecycle_in_txn(
        txn: &redb::WriteTransaction,
        ino: Ino,
    ) -> MetaResult<Option<InodeLifecycleRecord>> {
        let attr = match Self::get_attr_from_write_table(txn, INODES_TABLE, ino)? {
            Some(attr) => attr,
            None => {
                Self::remove_inode_lifecycle_in_txn(txn, ino)?;
                return Ok(None);
            }
        };
        if attr.kind != FileType::RegularFile {
            Self::remove_pending_regular_file_recovery_in_txn(txn, ino)?;
            Self::remove_inode_lifecycle_in_txn(txn, ino)?;
            return Ok(None);
        }
        if !attr.is_upload_pending() {
            Self::remove_pending_regular_file_recovery_in_txn(txn, ino)?;
        }
        let overlay_chunks = Self::regular_file_chunk_states_for_inode_in_write_txn(
            txn,
            REGULAR_FILE_OVERLAY_TABLE,
            ino,
        )?;
        let has_published_base =
            Self::has_regular_file_chunk_rows_in_write_txn(txn, REGULAR_FILE_BASE_TABLE, ino)?
                || attr.committed_size > 0
                || attr.committed_content_epoch > 0;
        let record = Self::compute_inode_lifecycle_record(
            &attr,
            overlay_chunks.values(),
            has_published_base,
            Vec::new(),
        );
        Self::put_inode_lifecycle_in_txn(txn, &record)?;
        Ok(Some(record))
    }

    /// Re-synchronize `INODE_LIFECYCLE_TABLE` for regular-file inodes touched by
    /// pending local serving replay after a snapshot replace or repair open.
    /// Keeps `DeletedBeforePublish` rows intact when `INODES_TABLE` has no live
    /// attr (or `nlink == 0`), preserves `deferred_cleanup_object_ids`, and
    /// leaves `PENDING_REGULAR_FILE_RECOVERY_TABLE` untouched.
    pub(super) fn sync_replayed_inode_lifecycles_in_txn<E: Borrow<crate::events::MetaEvent>>(
        txn: &redb::WriteTransaction,
        events: &[E],
    ) -> MetaResult<()> {
        let mut candidate_inos = BTreeSet::new();
        for event in events {
            match event.borrow() {
                crate::events::MetaEvent::SetAttr { attr } => {
                    candidate_inos.insert(attr.ino);
                }
                crate::events::MetaEvent::RemoveAttr { ino }
                | crate::events::MetaEvent::SetRegularFileOverlaySlices { ino, .. }
                | crate::events::MetaEvent::PublishRegularFileBaseSlices { ino, .. }
                | crate::events::MetaEvent::ReplaceRegularFileBaseSlices { ino, .. }
                | crate::events::MetaEvent::RemoveRegularFileGraph { ino } => {
                    candidate_inos.insert(*ino);
                }
                crate::events::MetaEvent::AddEntry { entry, .. } => {
                    if entry.kind == FileType::RegularFile {
                        candidate_inos.insert(entry.ino);
                    }
                }
                crate::events::MetaEvent::RenameEntry {
                    entry,
                    displaced_set_attr,
                    displaced_remove_attr_ino,
                    ..
                } => {
                    if entry.kind == FileType::RegularFile {
                        candidate_inos.insert(entry.ino);
                    }
                    if let Some(attr) = displaced_set_attr.as_ref() {
                        candidate_inos.insert(attr.ino);
                    }
                    if let Some(ino) = displaced_remove_attr_ino {
                        candidate_inos.insert(*ino);
                    }
                }
                crate::events::MetaEvent::SetVolumeSettings { .. }
                | crate::events::MetaEvent::RemoveEntry { .. }
                | crate::events::MetaEvent::RemoveLocalEntry { .. }
                | crate::events::MetaEvent::SetSymlinkTarget { .. }
                | crate::events::MetaEvent::SetXattr { .. }
                | crate::events::MetaEvent::RemoveXattr { .. }
                | crate::events::MetaEvent::SetAclRule { .. }
                | crate::events::MetaEvent::RemoveAclRule { .. }
                | crate::events::MetaEvent::AddPendingDeletion { .. }
                | crate::events::MetaEvent::RemovePendingDeletion { .. } => {}
            }
        }

        for ino in candidate_inos {
            let existing = {
                txn.open_table(INODE_LIFECYCLE_TABLE)
                    .map_err(|e| MetaError::Storage(e.to_string()))?
                    .get(ino)
                    .map_err(|e| MetaError::Storage(e.to_string()))?
                    .map(|value| decode::<InodeLifecycleRecord>(value.value()))
                    .transpose()?
            };
            if existing
                .as_ref()
                .is_some_and(|record| record.state == InodeLifecycleState::DeletedBeforePublish)
            {
                continue;
            }
            let current_attr = Self::get_attr_from_write_table(txn, INODES_TABLE, ino)?;
            match current_attr {
                Some(attr) if attr.kind == FileType::RegularFile => {
                    let deferred_cleanup_object_ids = existing
                        .map(|record| record.deferred_cleanup_object_ids)
                        .unwrap_or_default();
                    let overlay_chunks = Self::regular_file_chunk_states_for_inode_in_write_txn(
                        txn,
                        REGULAR_FILE_OVERLAY_TABLE,
                        ino,
                    )?;
                    let has_published_base = Self::has_regular_file_chunk_rows_in_write_txn(
                        txn,
                        REGULAR_FILE_BASE_TABLE,
                        ino,
                    )? || attr.committed_size > 0
                        || attr.committed_content_epoch > 0;
                    let record = Self::compute_inode_lifecycle_record(
                        &attr,
                        overlay_chunks.values(),
                        has_published_base,
                        deferred_cleanup_object_ids,
                    );
                    Self::put_inode_lifecycle_in_txn(txn, &record)?;
                }
                _ => {
                    if existing.is_some() {
                        let mut table = txn
                            .open_table(INODE_LIFECYCLE_TABLE)
                            .map_err(|e| MetaError::Storage(e.to_string()))?;
                        let _ = table
                            .remove(ino)
                            .map_err(|e| MetaError::Storage(e.to_string()))?;
                    }
                }
            }
        }
        Ok(())
    }

    /// `overlay_chunks` must be the inode's complete overlay as written in `txn`.
    pub(super) fn sync_unpublished_upload_progress_lifecycle_with_chunks_in_txn(
        txn: &redb::WriteTransaction,
        attr: &InodeAttr,
        overlay_chunks: &BTreeMap<ChunkId, RegularFileChunkState>,
    ) -> MetaResult<InodeLifecycleRecord> {
        Self::sync_pending_regular_file_recovery_in_txn(txn, attr, overlay_chunks)?;
        let overlay_state = Self::overlay_lifecycle_state(overlay_chunks.values());
        let has_published_base =
            Self::has_regular_file_chunk_rows_in_write_txn(txn, REGULAR_FILE_BASE_TABLE, attr.ino)?
                || attr.committed_size > 0
                || attr.committed_content_epoch > 0;
        let (local_matches_published, blockless_graph_ready) = if overlay_state.is_some() {
            (false, false)
        } else {
            (
                attr.size == attr.committed_size
                    && attr.content_epoch == attr.committed_content_epoch,
                attr.size != attr.committed_size
                    || attr.content_epoch != attr.committed_content_epoch,
            )
        };
        let (state, retention) = Self::derive_inode_lifecycle_state_and_retention(
            has_published_base,
            local_matches_published,
            overlay_state,
            blockless_graph_ready,
        );
        let record = InodeLifecycleRecord {
            ino: attr.ino,
            state,
            local_visible_size: attr.size,
            published_size: attr.committed_size,
            local_content_epoch: attr.content_epoch,
            published_content_epoch: attr.committed_content_epoch,
            has_published_base,
            retention,
            deferred_cleanup_object_ids: txn
                .open_table(INODE_LIFECYCLE_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?
                .get(attr.ino)
                .map_err(|e| MetaError::Storage(e.to_string()))?
                .map(|value| decode::<InodeLifecycleRecord>(value.value()))
                .transpose()?
                .map(|record| record.deferred_cleanup_object_ids)
                .unwrap_or_default(),
        };
        Self::put_inode_lifecycle_in_txn(txn, &record)?;
        Ok(record)
    }

    pub(super) fn compute_inode_lifecycle_record_in_txn(
        txn: &redb::WriteTransaction,
        attr: &InodeAttr,
    ) -> MetaResult<InodeLifecycleRecord> {
        let overlay_chunks = Self::regular_file_chunk_states_for_inode_in_write_txn(
            txn,
            REGULAR_FILE_OVERLAY_TABLE,
            attr.ino,
        )?;
        let has_published_base =
            Self::has_regular_file_chunk_rows_in_write_txn(txn, REGULAR_FILE_BASE_TABLE, attr.ino)?
                || attr.committed_size > 0
                || attr.committed_content_epoch > 0;
        Ok(Self::compute_inode_lifecycle_record(
            attr,
            overlay_chunks.values(),
            has_published_base,
            Vec::new(),
        ))
    }

    fn compute_inode_lifecycle_record<'a>(
        attr: &InodeAttr,
        overlay_chunks: impl Iterator<Item = &'a RegularFileChunkState>,
        has_published_base: bool,
        deferred_cleanup_object_ids: Vec<u64>,
    ) -> InodeLifecycleRecord {
        let overlay_state = Self::overlay_lifecycle_state(overlay_chunks);
        let (local_matches_published, blockless_graph_ready) = if overlay_state.is_some() {
            (false, false)
        } else {
            (
                attr.size == attr.committed_size
                    && attr.content_epoch == attr.committed_content_epoch,
                attr.size != attr.committed_size
                    || attr.content_epoch != attr.committed_content_epoch,
            )
        };
        let (state, retention) = Self::derive_inode_lifecycle_state_and_retention(
            has_published_base,
            local_matches_published,
            overlay_state,
            blockless_graph_ready,
        );

        InodeLifecycleRecord {
            ino: attr.ino,
            state,
            local_visible_size: attr.size,
            published_size: attr.committed_size,
            local_content_epoch: attr.content_epoch,
            published_content_epoch: attr.committed_content_epoch,
            has_published_base,
            retention,
            deferred_cleanup_object_ids,
        }
    }

    fn derive_inode_lifecycle_state_and_retention(
        has_published_base: bool,
        local_matches_published: bool,
        overlay_state: Option<InodeLifecycleState>,
        blockless_graph_ready: bool,
    ) -> (InodeLifecycleState, PayloadRetentionClass) {
        let state = if local_matches_published {
            if has_published_base {
                InodeLifecycleState::Published
            } else {
                InodeLifecycleState::LocalOnly
            }
        } else if blockless_graph_ready {
            InodeLifecycleState::PublishReady
        } else {
            match overlay_state {
                Some(InodeLifecycleState::Uploading) => InodeLifecycleState::Uploading,
                Some(InodeLifecycleState::PublishReady) => InodeLifecycleState::PublishReady,
                _ => InodeLifecycleState::LocalOnly,
            }
        };
        let has_unpublished_payload = matches!(
            overlay_state,
            Some(InodeLifecycleState::LocalOnly)
                | Some(InodeLifecycleState::Uploading)
                | Some(InodeLifecycleState::PublishReady)
        );
        let retention = match state {
            InodeLifecycleState::LocalOnly | InodeLifecycleState::Uploading
                if !has_unpublished_payload && has_published_base =>
            {
                PayloadRetentionClass::PublishedWarm
            }
            InodeLifecycleState::LocalOnly | InodeLifecycleState::Uploading => {
                PayloadRetentionClass::PinnedUnpublished
            }
            InodeLifecycleState::PublishReady => PayloadRetentionClass::PublishReadyRetained,
            InodeLifecycleState::Published => PayloadRetentionClass::PublishedWarm,
            InodeLifecycleState::DeletedBeforePublish => {
                PayloadRetentionClass::DeletedBeforePublish
            }
        };
        (state, retention)
    }

    fn overlay_lifecycle_state<'a>(
        chunk_states: impl Iterator<Item = &'a RegularFileChunkState>,
    ) -> Option<InodeLifecycleState> {
        let mut saw_local_only = false;
        let mut saw_uploaded = false;
        for chunk_state in chunk_states {
            for slice in chunk_state.slices.values() {
                if slice.payload.is_none() {
                    saw_uploaded = true;
                    continue;
                }
                match slice.payload_state {
                    PayloadRefState::Uploading => return Some(InodeLifecycleState::Uploading),
                    PayloadRefState::LocalOnly | PayloadRefState::Recovering => {
                        saw_local_only = true;
                    }
                    PayloadRefState::Uploaded => {
                        saw_uploaded = true;
                    }
                    PayloadRefState::Published => {}
                }
            }
        }
        if saw_local_only {
            Some(InodeLifecycleState::LocalOnly)
        } else if saw_uploaded {
            Some(InodeLifecycleState::PublishReady)
        } else {
            None
        }
    }

    pub(super) fn local_overlay_inodes_from_txn(
        txn: &redb::ReadTransaction,
    ) -> MetaResult<HashSet<Ino>> {
        let mut overlay = HashSet::new();

        let regular_overlay =
            Self::regular_file_chunk_states_from_txn(txn, REGULAR_FILE_OVERLAY_TABLE)?;
        let regular_base = Self::regular_file_chunk_states_from_txn(txn, REGULAR_FILE_BASE_TABLE)?;
        for (ino, overlay_chunks) in regular_overlay {
            let overlay_signature = Self::regular_file_graph_signature(&overlay_chunks);
            if overlay_signature.is_empty() {
                continue;
            }
            let base_signature = regular_base
                .get(&ino)
                .map(Self::regular_file_graph_signature)
                .unwrap_or_default();
            if overlay_signature != base_signature {
                overlay.insert(ino);
            }
        }

        Ok(overlay)
    }

    /// Both shared controllers use this same local serving snapshot. A local-only
    /// engine can expose work but cannot attest to a shared generation.
    pub(crate) fn read_inode_sync_evidence(
        &self,
        ino: Ino,
        include_objects: bool,
        shared: bool,
    ) -> MetaResult<InodeSyncEvidence> {
        Self::evidence_in_snapshot(&self.begin_read_txn()?, ino, include_objects, shared)
    }

    pub(super) fn evidence_in_snapshot(
        txn: &ReadTransaction,
        ino: Ino,
        include_objects: bool,
        shared: bool,
    ) -> MetaResult<InodeSyncEvidence> {
        let scratch_table = txn
            .open_table(SCRATCH_INODES)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let scratch_attr = Self::get_attr_from_opened_table(&scratch_table, ino)?;
        let scratch = scratch_attr.is_some();
        let attr_pending = !scratch && Self::local_overlay_attr_inode_from_txn(txn, ino)?;
        // If the current row does not diverge it is either absent or byte
        // identical to base. No graph comparison is needed to choose the attr.
        let attr = match scratch_attr {
            Some(attr) => attr,
            None => Self::resolve_attr_with_preference_in_read_snapshot(txn, ino, attr_pending)?,
        };
        let mut lifecycle = None;
        let mut objects = None;
        if attr.kind == FileType::RegularFile && (!scratch || include_objects) {
            let table = if scratch {
                SCRATCH_OVERLAY
            } else {
                REGULAR_FILE_OVERLAY_TABLE
            };
            let overlay = Self::regular_file_chunk_states_for_inode_in_read_txn(txn, table, ino)?;
            if !scratch {
                // Live peer apply updates the serving graph and attributes without
                // rebuilding recovery rows. Derive status in this same snapshot.
                lifecycle = Some(Self::lifecycle_with_overlay(
                    txn,
                    ino,
                    &attr,
                    &overlay,
                    Self::stored_inode_lifecycle(txn, ino)?,
                )?);
            }
            if include_objects {
                let base = if scratch {
                    BTreeMap::new()
                } else {
                    Self::regular_file_chunk_states_for_inode_in_read_txn(
                        txn,
                        REGULAR_FILE_BASE_TABLE,
                        ino,
                    )?
                };
                let visible =
                    Self::resolve_stored_regular_file_slices(&overlay, &base, 0, attr.size)?
                        .into_iter()
                        .filter_map(|span| span.payload.map(|p| p.object_id))
                        .collect();
                let unpublished = overlay
                    .values()
                    .flat_map(|chunk| chunk.slices.values())
                    .filter(|s| !scratch && s.payload_state != PayloadRefState::Published)
                    .filter_map(|s| s.payload.as_ref().map(|p| p.object_id))
                    .collect();
                objects = Some(InodePayloadObjects {
                    visible,
                    unpublished,
                });
            }
        }
        // Finalization promotes slices locally before shared replay updates
        // BASE_INODES. Do not mistake that intervening Published row for an ack.
        let content_ack_pending = if attr_pending && attr.kind == FileType::RegularFile {
            let base = txn
                .open_table(BASE_INODES_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            Self::get_attr_from_opened_table(&base, ino)?.is_none_or(|base| {
                base.committed_content_epoch != attr.committed_content_epoch
                    || base.committed_size != attr.committed_size
            })
        } else {
            false
        };
        let metadata_pending = !scratch && (attr_pending || Self::aux_metadata_pending(txn, ino)?);
        let shared_generation = if shared && !scratch {
            let (end, cursor) = Self::local_outbound_ack_positions_from_read_txn(txn)?;
            (cursor <= end).then_some(end)
        } else {
            None
        };
        Ok(InodeSyncEvidence {
            attr,
            lifecycle,
            metadata_pending,
            content_ack_pending,
            shared_generation,
            scratch,
            objects,
        })
    }

    fn aux_metadata_pending(txn: &ReadTransaction, ino: Ino) -> MetaResult<bool> {
        let storage = |e: redb::TableError| MetaError::Storage(e.to_string());
        let current = txn.open_table(DENTRIES_TABLE).map_err(storage)?;
        let base = txn.open_table(BASE_DENTRIES_TABLE).map_err(storage)?;
        let removed = txn.open_table(DENTRY_TOMBSTONES_TABLE).map_err(storage)?;
        // Both indexes matter for a rename or a removed hard link.
        for (parent, name) in Self::entry_bindings_in_snapshot(txn, ino)? {
            let key = encode_dentry_key(parent, &name);
            if Self::lookup_merged_exact_key_from_opened_tables(&base, &current, &removed, &key)?.1
            {
                return Ok(true);
            }
        }
        if txn
            .open_table(SYMLINK_TOMBSTONES_TABLE)
            .map_err(storage)?
            .get(ino)?
            .is_some()
        {
            return Ok(true);
        }
        if let Some(value) = txn.open_table(SYMLINKS_TABLE).map_err(storage)?.get(ino)?
            && txn
                .open_table(BASE_SYMLINKS_TABLE)
                .map_err(storage)?
                .get(ino)?
                .is_none_or(|base| base.value() != value.value())
        {
            return Ok(true);
        }
        Ok(Self::keyed_metadata_pending(
            txn,
            xattr_prefix(ino),
            XATTR_TOMBSTONES_TABLE,
            XATTRS_TABLE,
            BASE_XATTRS_TABLE,
        )? || Self::keyed_metadata_pending(
            txn,
            acl_rule_prefix(ino),
            ACL_RULE_TOMBSTONES_TABLE,
            ACL_RULES_TABLE,
            BASE_ACL_RULES_TABLE,
        )?)
    }

    fn keyed_metadata_pending<V: redb::Value + 'static>(
        txn: &ReadTransaction,
        prefix: [u8; 8],
        tombstones: TableDefinition<&[u8], u8>,
        current: TableDefinition<&[u8], V>,
        base: TableDefinition<&[u8], V>,
    ) -> MetaResult<bool>
    where
        for<'a> V::SelfType<'a>: PartialEq,
    {
        let storage = |e: redb::TableError| MetaError::Storage(e.to_string());
        let removed = txn.open_table(tombstones).map_err(storage)?;
        if let Some((key, _)) = removed.range(prefix.as_slice()..)?.next().transpose()?
            && key.value().starts_with(&prefix)
        {
            return Ok(true);
        }
        let current = txn.open_table(current).map_err(storage)?;
        let base = txn.open_table(base).map_err(storage)?;
        for row in current.range(prefix.as_slice()..)? {
            let (key, value) = row?;
            if !key.value().starts_with(&prefix) {
                break;
            }
            if base
                .get(key.value())?
                .is_none_or(|original| original.value() != value.value())
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn local_overlay_attr_inode_from_txn(
        txn: &redb::ReadTransaction,
        ino: Ino,
    ) -> MetaResult<bool> {
        let current = txn
            .open_table(INODES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let base = txn
            .open_table(BASE_INODES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let tombstones = txn
            .open_table(INODE_TOMBSTONES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;

        Self::local_overlay_attr_inode_from_opened_tables(&current, &base, &tombstones, ino)
    }

    fn local_overlay_attr_inode_from_opened_tables<TCurrent, TBase, TTombstones>(
        current: &TCurrent,
        base: &TBase,
        tombstones: &TTombstones,
        ino: Ino,
    ) -> MetaResult<bool>
    where
        TCurrent: ReadableTable<u64, &'static [u8]>,
        TBase: ReadableTable<u64, &'static [u8]>,
        TTombstones: ReadableTable<u64, u8>,
    {
        if tombstones
            .get(ino)
            .map_err(|e| MetaError::Storage(e.to_string()))?
            .is_some()
        {
            return Ok(true);
        }

        let current = current
            .get(ino)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let base = base
            .get(ino)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(Self::attr_differs_from_base(
            current.as_ref().map(|value| value.value()),
            base.as_ref().map(|value| value.value()),
        ))
    }

    fn attr_differs_from_base(current: Option<&[u8]>, base: Option<&[u8]>) -> bool {
        match (current, base) {
            (Some(current), Some(base)) => current != base,
            (Some(_), None) => true,
            (None, _) => false,
        }
    }

    fn prefer_current_attr_for_inode_from_txn(
        txn: &redb::ReadTransaction,
        ino: Ino,
    ) -> MetaResult<bool> {
        Ok(Self::local_overlay_attr_inode_from_txn(txn, ino)?
            || Self::regular_file_overlay_differs_from_base_in_read_txn(txn, ino)?)
    }

    pub(super) fn local_overlay_attr_inodes_from_txn(
        txn: &redb::ReadTransaction,
    ) -> MetaResult<HashSet<Ino>> {
        let current = txn
            .open_table(INODES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let base = txn
            .open_table(BASE_INODES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let tombstones = txn
            .open_table(INODE_TOMBSTONES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;

        Self::collect_overlay_inode_attrs_from_tables(&current, &base, &tombstones)
    }

    pub(super) fn resolve_attr_with_preference_in_read_snapshot(
        txn: &redb::ReadTransaction,
        ino: Ino,
        prefer_current: bool,
    ) -> MetaResult<InodeAttr> {
        let current = txn
            .open_table(INODES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let base = txn
            .open_table(BASE_INODES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let tombstones = txn
            .open_table(INODE_TOMBSTONES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;

        Self::resolve_attr_from_opened_tables(&base, &current, &tombstones, ino, prefer_current)
    }

    /// Returns inode ids whose local state differs from the last imported base view.
    pub fn local_overlay_inodes(&self) -> MetaResult<HashSet<Ino>> {
        let txn = self.begin_read_txn()?;
        Self::local_overlay_inodes_from_txn(&txn)
    }

    /// Returns inode attrs that diverged from the last imported/applied base view.
    pub fn local_overlay_attr_inodes(&self) -> MetaResult<HashSet<Ino>> {
        let txn = self.begin_read_txn()?;
        Self::local_overlay_attr_inodes_from_txn(&txn)
    }
}

struct AttrTables {
    current: redb::ReadOnlyTable<u64, &'static [u8]>,
    base: redb::ReadOnlyTable<u64, &'static [u8]>,
    tombstones: redb::ReadOnlyTable<u64, u8>,
}

impl AttrTables {
    fn open(txn: &ReadTransaction) -> MetaResult<Self> {
        fn open_table<V: redb::Value + 'static>(
            txn: &ReadTransaction,
            definition: TableDefinition<u64, V>,
        ) -> MetaResult<redb::ReadOnlyTable<u64, V>> {
            #[cfg(test)]
            super::tests::ATTR_TABLE_OPENS.set(super::tests::ATTR_TABLE_OPENS.get() + 1);
            txn.open_table(definition)
                .map_err(|e| MetaError::Storage(e.to_string()))
        }

        Ok(Self {
            current: open_table(txn, INODES_TABLE)?,
            base: open_table(txn, BASE_INODES_TABLE)?,
            tombstones: open_table(txn, INODE_TOMBSTONES_TABLE)?,
        })
    }

    fn resolve(
        &self,
        ino: Ino,
        graph_differs: impl FnOnce() -> MetaResult<bool>,
    ) -> MetaResult<InodeAttr> {
        if self.tombstones.get(ino)?.is_some() {
            return Err(MetaError::InodeNotFound(ino));
        }
        let current = self.current.get(ino)?;
        let base = self.base.get(ino)?;
        let current = current.as_ref().map(|value| value.value());
        let base = base.as_ref().map(|value| value.value());
        // Keep graph errors observable exactly when attribute comparison falls through.
        let prefer_current =
            RedbMetaEngine::attr_differs_from_base(current, base) || graph_differs()?;
        RedbMetaEngine::resolve_attr_from_opened_values(base, current, ino, prefer_current)
    }
}

impl MetaInodes for RedbMetaEngine {
    fn logical_usage(&self, pending: &std::collections::HashMap<Ino, u64>) -> MetaResult<u128> {
        let txn = self.begin_read_txn()?;
        super::logical_usage::logical_usage_in_read_txn(&txn, pending)
    }

    fn get_counter(&self, name: &str) -> MetaResult<u64> {
        let txn = self.begin_read_txn()?;
        Self::read_counter_from_read_txn(&txn, name)
    }

    fn incr_counter(&self, name: &str, delta: u64) -> MetaResult<u64> {
        let txn = self.begin_write_txn()?;
        let new_val = Self::update_counter_in_txn(&txn, name, |current| {
            current
                .checked_add(delta)
                .ok_or_else(|| MetaError::Storage(format!("counter increment overflow: {name}")))
        })?;
        txn.commit()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(new_val)
    }

    fn decr_counter(&self, name: &str, delta: u64) -> MetaResult<u64> {
        let txn = self.begin_write_txn()?;
        let new_val =
            Self::update_counter_in_txn(&txn, name, |current| Ok(current.saturating_sub(delta)))?;
        txn.commit()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(new_val)
    }

    fn set_counter(&self, name: &str, value: u64) -> MetaResult<()> {
        let txn = self.begin_write_txn()?;
        {
            let mut table = txn
                .open_table(COUNTERS_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            table
                .insert(name, value)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
        }
        txn.commit()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(())
    }

    fn next_inode(&self) -> MetaResult<Ino> {
        let txn = self.begin_write_txn()?;
        let ino;
        {
            let mut table = txn
                .open_table(COUNTERS_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            ino = match table
                .get(counters::NEXT_INODE)
                .map_err(|e| MetaError::Storage(e.to_string()))?
            {
                Some(v) => v.value(),
                None => ROOT_INO + 1,
            };
            let next_ino = ino
                .checked_add(1)
                .ok_or_else(|| MetaError::Storage("inode allocation overflow".to_string()))?;
            table
                .insert(counters::NEXT_INODE, next_ino)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
        }
        txn.commit()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(ino)
    }

    fn next_inode_ids(&self, count: u32) -> MetaResult<Vec<Ino>> {
        self.next_object_ids(count)
    }

    fn get_attr(&self, ino: Ino) -> MetaResult<InodeAttr> {
        let txn = self.begin_read_txn()?;
        AttrTables::open(&txn)?.resolve(ino, || {
            Self::regular_file_overlay_differs_from_base_in_read_txn(&txn, ino)
        })
    }

    fn path_snapshot(&self) -> MetaResult<Box<dyn crate::engine::PathReadSnapshot>> {
        self.open_path_snapshot(false)
    }

    fn inode_sync_evidence(
        &self,
        ino: Ino,
        include_objects: bool,
    ) -> MetaResult<InodeSyncEvidence> {
        self.read_inode_sync_evidence(ino, include_objects, false)
    }

    fn get_inode_lifecycle(&self, ino: Ino) -> MetaResult<Option<InodeLifecycleRecord>> {
        RedbMetaEngine::get_inode_lifecycle(self, ino)
    }

    fn list_inode_lifecycles(&self) -> MetaResult<Vec<InodeLifecycleRecord>> {
        RedbMetaEngine::list_inode_lifecycles(self)
    }

    fn get_attrs_batch(&self, inos: &[Ino]) -> MetaResult<Vec<InodeAttr>> {
        if inos.is_empty() {
            return Ok(Vec::new());
        }
        let txn = self.begin_read_txn()?;
        let tables = AttrTables::open(&txn)?;
        let overlay_chunks = txn
            .open_table(REGULAR_FILE_OVERLAY_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let base_chunks = txn
            .open_table(REGULAR_FILE_BASE_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let mut attrs = Vec::with_capacity(inos.len());
        for &ino in inos {
            match tables.resolve(ino, || {
                Self::regular_file_overlay_differs_from_base_in_opened_tables(
                    &overlay_chunks,
                    &base_chunks,
                    ino,
                )
            }) {
                Ok(attr) => attrs.push(attr),
                Err(MetaError::InodeNotFound(_)) => continue,
                Err(err) => return Err(err),
            }
        }
        Ok(attrs)
    }

    fn set_attr(&self, attr: &InodeAttr) -> MetaResult<()> {
        let txn = self.begin_write_txn()?;
        Self::set_attr_in_txn(&txn, attr)?;
        txn.commit()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(())
    }

    fn remove_attr(&self, ino: Ino) -> MetaResult<()> {
        let txn = self.begin_write_txn()?;
        {
            Self::remove_inode_overlay_in_txn(&txn, ino)?;

            Self::clear_inode_overlay_aux_in_txn(&txn, ino)?;
            Self::remove_inode_lifecycle_in_txn(&txn, ino)?;

            Self::append_event_in_txn(&txn, &crate::events::MetaEvent::RemoveAttr { ino })?;
        }
        txn.commit()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(())
    }

    fn list_inode_ids_after(&self, after: Option<Ino>, limit: usize) -> MetaResult<Vec<Ino>> {
        if limit == 0 {
            return Ok(Vec::new());
        }

        let txn = self.begin_read_txn()?;
        let mut inos = BTreeSet::new();
        for table_def in [BASE_INODES_TABLE, INODES_TABLE] {
            let table = txn
                .open_table(table_def)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            let after_bound = after.map_or(std::ops::Bound::Unbounded, std::ops::Bound::Excluded);
            for row in table
                .range((after_bound, std::ops::Bound::Unbounded))
                .map_err(|e| MetaError::Storage(e.to_string()))?
                .take(limit)
            {
                let (ino, _value) = row.map_err(|e| MetaError::Storage(e.to_string()))?;
                inos.insert(ino.value());
            }
        }
        Ok(inos.into_iter().take(limit).collect())
    }

    fn list_inode_attrs(&self) -> MetaResult<Vec<InodeAttr>> {
        use redb::ReadableTableMetadata;

        let txn = self.begin_read_txn()?;
        // Only listing can omit the base scan when there is nothing to compare.
        // Snapshot import and recovery still use the full divergence check.
        let overlay = txn
            .open_table(REGULAR_FILE_OVERLAY_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let overlay_block_inodes = if overlay.is_empty()? {
            // Retain table-open errors even though no base payload rows are needed.
            txn.open_table(REGULAR_FILE_BASE_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            HashSet::new()
        } else {
            Self::local_overlay_inodes_from_txn(&txn)?
        };
        let tables = AttrTables::open(&txn)?;
        let overlay_attr_inodes = Self::collect_overlay_inode_attrs_from_tables(
            &tables.current,
            &tables.base,
            &tables.tombstones,
        )?;

        let mut inos = std::collections::BTreeSet::new();
        for table in [&tables.base, &tables.current] {
            for row in table
                .iter()
                .map_err(|e| MetaError::Storage(e.to_string()))?
            {
                let (ino, _value) = row.map_err(|e| MetaError::Storage(e.to_string()))?;
                inos.insert(ino.value());
            }
        }

        let mut attrs = Vec::with_capacity(inos.len());
        for ino in inos {
            let prefer_current =
                overlay_attr_inodes.contains(&ino) || overlay_block_inodes.contains(&ino);
            match Self::resolve_attr_from_opened_tables(
                &tables.base,
                &tables.current,
                &tables.tombstones,
                ino,
                prefer_current,
            ) {
                Ok(attr) => attrs.push(attr),
                Err(MetaError::InodeNotFound(_)) => {}
                Err(err) => return Err(err),
            }
        }
        Ok(attrs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_format_info(name: &str) -> FormatInfo {
        FormatInfo::new(
            name.to_string(),
            format!("{name}-uuid"),
            FormatInfoDataStore {
                endpoint: "https://storage.example".to_string(),
                bucket: "bucket-demo".to_string(),
                access_key: "access-key".to_string(),
                secret_key: "secret-key".to_string(),
                region: String::new(),
            },
            4,
        )
        .expect("generate format info")
    }

    #[test]
    fn ensure_inode_lifecycle_table_recovers_empty_table_with_current_version() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let db_path = temp.path().join("inode-lifecycle-empty.redb");

        let file_ino = {
            let engine = RedbMetaEngine::open(&db_path).unwrap();
            engine.init_root(1000, 1000).unwrap();
            engine
                .set_format_info(&test_format_info("inode-lifecycle-empty"))
                .unwrap();
            let file = engine
                .create_file(ROOT_INO, b"rebuild-me.bin", 1000, 1000, 0o644)
                .unwrap();
            let mut attr = engine.get_attr(file.ino).unwrap();
            attr.size = 4096;
            attr.content_epoch = 1;
            engine.set_attr(&attr).unwrap();
            engine
                .flush_regular_file_overlay_slices(
                    file.ino,
                    &[(ChunkId(0), {
                        let mut slice = SliceRecord::new(
                            SliceId(0),
                            SliceOrder(0),
                            SliceRange::new(0, 4096).unwrap(),
                            PayloadRef::new_partial(777, 4096),
                        );
                        slice.payload_state = PayloadRefState::LocalOnly;
                        vec![slice]
                    })],
                )
                .unwrap();
            file.ino
        };

        {
            let db = Database::create(&db_path).unwrap();
            let txn = db.begin_write().unwrap();
            let mut lifecycle = txn.open_table(INODE_LIFECYCLE_TABLE).unwrap();
            lifecycle.retain(|_, _| false).unwrap();
            drop(lifecycle);
            let mut settings = txn.open_table(SETTINGS_TABLE).unwrap();
            settings
                .insert(
                    INODE_LIFECYCLE_SCHEMA_VERSION_KEY,
                    CURRENT_INODE_LIFECYCLE_SCHEMA_VERSION
                        .to_le_bytes()
                        .as_slice(),
                )
                .unwrap();
            drop(settings);
            txn.commit().unwrap();
        }

        let reopened = RedbMetaEngine::open(&db_path).unwrap();
        let lifecycle = reopened.get_inode_lifecycle(file_ino).unwrap().unwrap();
        assert_eq!(lifecycle.state, InodeLifecycleState::LocalOnly);
        assert_eq!(lifecycle.local_visible_size, 4096);
        assert_eq!(lifecycle.local_content_epoch, 1);
    }

    #[test]
    fn backfill_captures_uploaded_pending_overlay_when_recovery_row_is_missing() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let db_path = temp.path().join("pending-file-recovery-backfill.redb");
        let engine = RedbMetaEngine::open(&db_path).unwrap();
        engine.init_root(1000, 1000).unwrap();
        engine
            .set_format_info(&test_format_info("pending-file-recovery-backfill"))
            .unwrap();
        let file = engine
            .create_file(ROOT_INO, b"recover-after-repair.bin", 1000, 1000, 0o644)
            .unwrap();
        let mut attr = engine.get_attr(file.ino).unwrap();
        attr.size = 4096;
        attr.content_epoch = 1;
        engine.set_attr(&attr).unwrap();
        engine
            .flush_regular_file_overlay_slices(
                file.ino,
                &[(ChunkId(0), {
                    let slice = SliceRecord::new(
                        SliceId(0),
                        SliceOrder(0),
                        SliceRange::new(0, 4096).unwrap(),
                        PayloadRef::new_partial(777_101, 4096),
                    );
                    vec![slice]
                })],
            )
            .unwrap();
        assert!(
            engine
                .mark_regular_file_overlay_object_uploaded_if_matches(file.ino, 1, 777_101)
                .unwrap()
        );

        let txn = engine.begin_write_txn().unwrap();
        let mut recovery = txn.open_table(PENDING_REGULAR_FILE_RECOVERY_TABLE).unwrap();
        recovery.remove(file.ino).unwrap();
        drop(recovery);
        txn.commit().unwrap();

        engine
            .backfill_missing_uploaded_regular_file_recoveries()
            .unwrap();
        let recoveries = engine.pending_uploaded_regular_file_recoveries().unwrap();
        assert_eq!(recoveries.len(), 1);
        assert_eq!(recoveries[0].attr.ino, file.ino);
        assert_eq!(
            recoveries[0].dentries,
            Some(vec![(ROOT_INO, b"recover-after-repair.bin".to_vec())])
        );
        assert_eq!(recoveries[0].had_published_inode, Some(false));
        assert!(
            recoveries[0]
                .overlay
                .chunks
                .values()
                .flat_map(|chunk| chunk.slices.values())
                .any(|slice| slice.payload_state == PayloadRefState::Uploaded)
        );

        let mut published = recoveries[0].clone();
        published.had_published_inode = Some(true);
        let bytes = encode_pending_regular_file_recovery(&published).unwrap();
        let txn = engine.begin_write_txn().unwrap();
        txn.open_table(PENDING_REGULAR_FILE_RECOVERY_TABLE)
            .unwrap()
            .insert(file.ino, bytes.as_slice())
            .unwrap();
        txn.commit().unwrap();

        engine
            .backfill_missing_uploaded_regular_file_recoveries()
            .unwrap();
        let recoveries = engine.pending_uploaded_regular_file_recoveries().unwrap();
        assert_eq!(recoveries[0].had_published_inode, Some(true));
    }

    /// Serving rows are sparse over base: replay after a repair import can leave a
    /// pending inode only in the base table, which must not read as a deletion.
    #[test]
    fn reconcile_keeps_recovery_row_for_inode_served_from_base() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let db_path = temp.path().join("pending-file-recovery-base-only.redb");
        let engine = RedbMetaEngine::open(&db_path).unwrap();
        engine.init_root(1000, 1000).unwrap();
        engine
            .set_format_info(&test_format_info("pending-file-recovery-base-only"))
            .unwrap();
        let file = engine
            .create_file(ROOT_INO, b"base-only.bin", 1000, 1000, 0o644)
            .unwrap();
        let mut attr = engine.get_attr(file.ino).unwrap();
        attr.size = 4096;
        attr.content_epoch = 1;
        engine.set_attr(&attr).unwrap();
        engine
            .flush_regular_file_overlay_slices(
                file.ino,
                &[(
                    ChunkId(0),
                    vec![SliceRecord::new(
                        SliceId(0),
                        SliceOrder(0),
                        SliceRange::new(0, 4096).unwrap(),
                        PayloadRef::new_partial(777_102, 4096),
                    )],
                )],
            )
            .unwrap();
        assert!(
            engine
                .mark_regular_file_overlay_object_uploaded_if_matches(file.ino, 1, 777_102)
                .unwrap()
        );
        let pending = engine.get_attr(file.ino).unwrap();
        let mut record = engine.pending_uploaded_regular_file_recoveries().unwrap()[0].clone();
        record.had_published_inode = Some(true);
        let bytes = encode_pending_regular_file_recovery(&record).unwrap();

        let txn = engine.begin_write_txn().unwrap();
        txn.open_table(PENDING_REGULAR_FILE_RECOVERY_TABLE)
            .unwrap()
            .insert(file.ino, bytes.as_slice())
            .unwrap();
        txn.open_table(BASE_INODES_TABLE)
            .unwrap()
            .insert(file.ino, encode(&pending).unwrap().as_slice())
            .unwrap();
        txn.open_table(INODES_TABLE)
            .unwrap()
            .remove(file.ino)
            .unwrap();
        txn.commit().unwrap();
        assert_eq!(engine.get_attr(file.ino).unwrap(), pending);

        engine.reconcile_pending_regular_file_recoveries().unwrap();
        assert_eq!(
            engine
                .pending_uploaded_regular_file_recoveries()
                .unwrap()
                .len(),
            1,
            "a pending inode served from base has not been deleted"
        );

        let txn = engine.begin_write_txn().unwrap();
        txn.open_table(BASE_INODES_TABLE)
            .unwrap()
            .remove(file.ino)
            .unwrap();
        txn.open_table(REGULAR_FILE_OVERLAY_TABLE)
            .unwrap()
            .remove(encode_regular_file_chunk_key(file.ino, ChunkId(0)).as_slice())
            .unwrap();
        txn.commit().unwrap();
        assert!(
            engine
                .get_local_referenced_object_ids()
                .unwrap()
                .contains(&777_102),
            "local cache reachability must include recovery-only objects"
        );
        engine.reconcile_pending_regular_file_recoveries().unwrap();
        assert!(
            engine
                .pending_uploaded_regular_file_recoveries()
                .unwrap()
                .is_empty(),
            "a published inode absent from serving and base is really deleted"
        );
    }

    /// A publication from an older epoch can hold the same object IDs at other ranges,
    /// so ID inclusion alone does not prove the recovery row's newer graph was published.
    #[test]
    fn reconcile_keeps_recovery_row_when_only_older_publication_holds_its_objects() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let db_path = temp.path().join("pending-file-recovery-older-ready.redb");
        let engine = RedbMetaEngine::open(&db_path).unwrap();
        engine.init_root(1000, 1000).unwrap();
        engine
            .set_format_info(&test_format_info("pending-file-recovery-older-ready"))
            .unwrap();
        let file = engine
            .create_file(ROOT_INO, b"older-ready.bin", 1000, 1000, 0o644)
            .unwrap();
        let mut attr = engine.get_attr(file.ino).unwrap();
        attr.size = 4096;
        attr.content_epoch = 2;
        engine.set_attr(&attr).unwrap();
        let slice = |end| {
            SliceRecord::new(
                SliceId(0),
                SliceOrder(0),
                SliceRange::new(0, end).unwrap(),
                PayloadRef::new_partial(777_103, end),
            )
        };
        engine
            .flush_regular_file_overlay_slices(file.ino, &[(ChunkId(0), vec![slice(4096)])])
            .unwrap();
        assert!(
            engine
                .mark_regular_file_overlay_object_uploaded_if_matches(file.ino, 2, 777_103)
                .unwrap()
        );
        assert_eq!(
            engine
                .pending_uploaded_regular_file_recoveries()
                .unwrap()
                .len(),
            1
        );

        let mut older = engine.get_attr(file.ino).unwrap();
        older.size = 1024;
        older.committed_size = 1024;
        older.content_epoch = 1;
        older.committed_content_epoch = 1;
        older.upload_state = UploadState::Ready;
        let txn = engine.begin_write_txn().unwrap();
        txn.open_table(INODES_TABLE)
            .unwrap()
            .insert(file.ino, encode(&older).unwrap().as_slice())
            .unwrap();
        RedbMetaEngine::set_regular_file_chunk_state_in_txn(
            &txn,
            REGULAR_FILE_BASE_TABLE,
            false,
            file.ino,
            ChunkId(0),
            &[slice(1024)],
        )
        .unwrap();
        txn.commit().unwrap();

        engine.reconcile_pending_regular_file_recoveries().unwrap();
        assert_eq!(
            engine
                .pending_uploaded_regular_file_recoveries()
                .unwrap()
                .len(),
            1,
            "the older publication does not contain the row's 4096-byte graph"
        );
    }

    #[test]
    fn recovery_record_decodes_rows_without_namespace_fields() {
        #[derive(serde::Serialize)]
        struct LegacyRecoveryRecord {
            attr: InodeAttr,
            overlay: crate::schema::RegularFileOverlayState,
        }

        let legacy = LegacyRecoveryRecord {
            attr: InodeAttr::new_file(42, ROOT_INO, 0, 0, 0o644),
            overlay: crate::schema::RegularFileOverlayState {
                chunks: BTreeMap::new(),
            },
        };
        let bytes = postcard::to_stdvec(&legacy).expect("encode legacy row");
        let decoded = decode_pending_regular_file_recovery(&bytes).expect("decode old row");

        assert_eq!(decoded.dentries, None);
        assert_eq!(decoded.had_published_inode, None);
        assert_eq!(decoded.baseline_attr, None);

        let current = PendingRegularFileRecoveryRecord {
            attr: legacy.attr,
            overlay: legacy.overlay,
            dentries: Some(vec![(ROOT_INO, b"recovered.bin".to_vec())]),
            had_published_inode: Some(false),
            baseline_attr: None,
        };
        let version1 = Version1PendingRegularFileRecoveryRecord {
            attr: current.attr.clone(),
            overlay: current.overlay.clone(),
            dentries: current.dentries.clone(),
            had_published_inode: current.had_published_inode,
        };
        let mut bytes = PENDING_REGULAR_FILE_RECOVERY_WIRE_MAGIC.to_vec();
        bytes.push(1);
        bytes.extend(postcard::to_stdvec(&version1).expect("encode version 1 row"));
        let decoded = decode_pending_regular_file_recovery(&bytes).expect("decode version 1 row");
        assert_eq!(decoded.dentries, current.dentries);
        assert_eq!(decoded.baseline_attr, None);

        let bytes = encode_pending_regular_file_recovery(&current).expect("encode versioned row");
        assert!(bytes.starts_with(PENDING_REGULAR_FILE_RECOVERY_WIRE_MAGIC));
        let decoded = decode_pending_regular_file_recovery(&bytes).expect("decode versioned row");
        assert_eq!(decoded.attr, current.attr);
        assert_eq!(decoded.overlay.chunks, current.overlay.chunks);
        assert_eq!(decoded.dentries, current.dentries);
        assert_eq!(decoded.had_published_inode, current.had_published_inode);
        assert_eq!(decoded.baseline_attr, current.baseline_attr);
    }

    #[test]
    fn recovery_overlay_keeps_nonuploaded_siblings() {
        let mut uploaded = SliceRecord::new(
            SliceId(0),
            SliceOrder(0),
            SliceRange::new(0, 4096).unwrap(),
            PayloadRef::new_partial(777_201, 4096),
        );
        uploaded.payload_state = PayloadRefState::Uploaded;
        let local_only = SliceRecord::new(
            SliceId(1),
            SliceOrder(1),
            SliceRange::new(4096, 8192).unwrap(),
            PayloadRef::new_partial(777_202, 4096),
        );
        let mut chunk = RegularFileChunkState::default();
        chunk.insert_slice(uploaded);
        chunk.insert_slice(local_only);

        let recovery = RedbMetaEngine::pending_regular_file_recovery_overlay(
            &BTreeMap::from([(ChunkId(0), chunk)]),
            None,
        );
        let payload_ids: Vec<_> = recovery
            .chunks
            .values()
            .flat_map(|chunk| chunk.slices.values())
            .filter_map(|slice| slice.payload.map(|payload| payload.object_id))
            .collect();

        assert_eq!(payload_ids, vec![777_201, 777_202]);
    }

    #[test]
    fn list_inode_ids_after_pages_sparse_base_and_local_ids() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let db_path = temp.path().join("inode-id-pagination.redb");
        let engine = RedbMetaEngine::open(&db_path).unwrap();
        engine.init_root(1000, 1000).unwrap();

        let txn = engine.begin_write_txn().unwrap();
        {
            let mut base = txn.open_table(BASE_INODES_TABLE).unwrap();
            base.insert(10, &[][..]).unwrap();
            base.insert(40, &[][..]).unwrap();
            base.insert(u64::MAX, &[][..]).unwrap();
        }
        {
            let mut local = txn.open_table(INODES_TABLE).unwrap();
            local.insert(20, &[][..]).unwrap();
            local.insert(40, &[][..]).unwrap();
            local.insert(70, &[][..]).unwrap();
        }
        txn.commit().unwrap();

        assert_eq!(
            engine.list_inode_ids_after(None, 0).unwrap(),
            Vec::<Ino>::new()
        );
        assert_eq!(
            engine.list_inode_ids_after(None, 3).unwrap(),
            vec![ROOT_INO, 10, 20]
        );
        assert_eq!(
            engine.list_inode_ids_after(Some(20), 3).unwrap(),
            vec![40, 70, u64::MAX]
        );
        assert_eq!(
            engine.list_inode_ids_after(Some(u64::MAX), 3).unwrap(),
            Vec::<Ino>::new()
        );
    }

    #[test]
    fn list_inode_ids_after_keeps_tombstoned_base_inode_as_raw_candidate() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let db_path = temp.path().join("inode-id-tombstone-pagination.redb");
        let engine = RedbMetaEngine::open(&db_path).unwrap();
        engine.init_root(1000, 1000).unwrap();

        let dead = engine
            .create_file(ROOT_INO, b"dead", 1000, 1000, 0o644)
            .unwrap();
        let live = engine
            .create_file(ROOT_INO, b"live", 1000, 1000, 0o644)
            .unwrap();
        assert!(dead.ino > ROOT_INO);
        assert!(live.ino > dead.ino);

        let txn = engine.begin_write_txn().unwrap();
        let encoded_dead = encode(&dead).unwrap();
        txn.open_table(BASE_INODES_TABLE)
            .unwrap()
            .insert(dead.ino, encoded_dead.as_slice())
            .unwrap();
        txn.commit().unwrap();
        engine.unlink(ROOT_INO, b"dead").unwrap();

        assert_eq!(
            engine.list_inode_ids_after(None, 2).unwrap(),
            vec![ROOT_INO, dead.ino]
        );
        assert_eq!(
            engine.list_inode_ids_after(Some(dead.ino), 2).unwrap(),
            vec![live.ino]
        );
        assert!(matches!(
            engine.get_attr(dead.ino),
            Err(MetaError::InodeNotFound(ino)) if ino == dead.ino
        ));
        assert_eq!(engine.get_attr(live.ino).unwrap(), live);
    }

    #[test]
    fn sync_recovery_replaces_a_previous_inode_identity() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let db_path = temp
            .path()
            .join("pending-file-recovery-inode-identity.redb");
        let engine = RedbMetaEngine::open(&db_path).unwrap();
        engine.init_root(1000, 1000).unwrap();
        engine
            .set_format_info(&test_format_info("pending-file-recovery-inode-identity"))
            .unwrap();
        let file = engine
            .create_file(ROOT_INO, b"reused-inode.bin", 1000, 1000, 0o644)
            .unwrap();

        let mut old_attr = engine.get_attr(file.ino).unwrap();
        old_attr.size = 4096;
        old_attr.content_epoch = 2;
        engine.set_attr(&old_attr).unwrap();
        engine
            .flush_regular_file_overlay_slices(
                file.ino,
                &[(ChunkId(0), {
                    vec![SliceRecord::new(
                        SliceId(1),
                        SliceOrder(1),
                        SliceRange::new(0, 4096).unwrap(),
                        PayloadRef::new_partial(777_201, 4096),
                    )]
                })],
            )
            .unwrap();
        assert!(
            engine
                .mark_regular_file_overlay_object_uploaded_if_matches(file.ino, 2, 777_201)
                .unwrap()
        );

        let mut reused_attr = engine.get_attr(file.ino).unwrap();
        reused_attr.crtime += 1;
        reused_attr.content_epoch = 1;
        reused_attr.upload_state = UploadState::Uploading;
        let mut new_slice = SliceRecord::new(
            SliceId(2),
            SliceOrder(2),
            SliceRange::new(0, 4096).unwrap(),
            PayloadRef::new_partial(777_202, 4096),
        );
        new_slice.payload_state = PayloadRefState::Uploaded;
        let mut new_chunk = RegularFileChunkState::default();
        new_chunk.insert_slice(new_slice);
        let new_chunks = std::collections::BTreeMap::from([(ChunkId(0), new_chunk)]);

        let txn = engine.begin_immediate_write_txn().unwrap();
        RedbMetaEngine::set_inode_in_txn(&txn, &reused_attr).unwrap();
        let mut overlay = txn.open_table(REGULAR_FILE_OVERLAY_TABLE).unwrap();
        let key = encode_regular_file_chunk_key(file.ino, ChunkId(0));
        overlay.remove(key.as_slice()).unwrap();
        drop(overlay);
        RedbMetaEngine::sync_pending_regular_file_recovery_in_txn(&txn, &reused_attr, &new_chunks)
            .unwrap();
        txn.commit().unwrap();

        let recoveries = engine.pending_uploaded_regular_file_recoveries().unwrap();
        assert_eq!(recoveries.len(), 1);
        assert_eq!(recoveries[0].attr.crtime, reused_attr.crtime);
        assert_eq!(recoveries[0].attr.content_epoch, reused_attr.content_epoch);
        let payload_ids: Vec<_> = recoveries[0]
            .overlay
            .chunks
            .values()
            .flat_map(|chunk| chunk.slices.values())
            .filter_map(|slice| slice.payload.map(|payload| payload.object_id))
            .collect();
        assert_eq!(payload_ids, vec![777_202]);

        assert_eq!(
            engine.get_referenced_object_ids().unwrap(),
            std::collections::HashSet::from([777_202])
        );

        let txn = engine.begin_immediate_write_txn().unwrap();
        RedbMetaEngine::sync_pending_regular_file_recovery_in_txn(
            &txn,
            &reused_attr,
            &BTreeMap::new(),
        )
        .unwrap();
        txn.commit().unwrap();
        assert!(
            engine
                .pending_uploaded_regular_file_recoveries()
                .unwrap()
                .is_empty()
        );
    }
}
