use super::*;

pub(super) fn current_unix_seconds() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::SystemTime::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

pub(super) enum NamespaceCreateKind<'a> {
    File { mode: u16 },
    Directory { mode: u16 },
    Symlink { target: &'a [u8] },
}

pub(super) struct NamespaceCreateSpec<'a> {
    ino: Ino,
    parent: Ino,
    name: &'a [u8],
    uid: u32,
    gid: u32,
    kind: NamespaceCreateKind<'a>,
    shadows_replayed_entry: bool,
}

impl<'a> NamespaceCreateSpec<'a> {
    pub(super) fn new_file(
        ino: Ino,
        parent: Ino,
        name: &'a [u8],
        uid: u32,
        gid: u32,
        mode: u16,
    ) -> Self {
        Self {
            ino,
            parent,
            name,
            uid,
            gid,
            kind: NamespaceCreateKind::File { mode },
            shadows_replayed_entry: false,
        }
    }

    pub(super) fn new_dir(
        ino: Ino,
        parent: Ino,
        name: &'a [u8],
        uid: u32,
        gid: u32,
        mode: u16,
    ) -> Self {
        Self {
            ino,
            parent,
            name,
            uid,
            gid,
            kind: NamespaceCreateKind::Directory { mode },
            shadows_replayed_entry: false,
        }
    }

    pub(super) fn new_symlink(
        ino: Ino,
        parent: Ino,
        name: &'a [u8],
        target: &'a [u8],
        uid: u32,
        gid: u32,
    ) -> Self {
        Self {
            ino,
            parent,
            name,
            uid,
            gid,
            kind: NamespaceCreateKind::Symlink { target },
            shadows_replayed_entry: false,
        }
    }

    /// Lets a create admitted before a peer's same-kind entry replayed shadow
    /// that entry locally. Replay of this create then merges directories or
    /// lets the later file win, like a create that committed first.
    pub(super) fn shadowing_replayed_entry(mut self) -> Self {
        self.shadows_replayed_entry = true;
        self
    }

    pub(super) fn kind(&self) -> FileType {
        match self.kind {
            NamespaceCreateKind::File { .. } => FileType::RegularFile,
            NamespaceCreateKind::Directory { .. } => FileType::Directory,
            NamespaceCreateKind::Symlink { .. } => FileType::Symlink,
        }
    }

    /// Only a subdirectory's `..` entry adds a link to the parent.
    pub(super) fn links_parent(&self) -> bool {
        matches!(self.kind, NamespaceCreateKind::Directory { .. })
    }

    pub(super) fn symlink_target(&self) -> Option<&'a [u8]> {
        match self.kind {
            NamespaceCreateKind::Symlink { target } => Some(target),
            NamespaceCreateKind::File { .. } | NamespaceCreateKind::Directory { .. } => None,
        }
    }

    pub(super) fn dir_entry_value(&self) -> DirEntryValue {
        DirEntryValue {
            ino: self.ino,
            kind: self.kind(),
        }
    }

    pub(super) fn initial_attr(&self) -> InodeAttr {
        match self.kind {
            NamespaceCreateKind::File { mode } => {
                InodeAttr::new_file(self.ino, self.parent, self.uid, self.gid, mode)
            }
            NamespaceCreateKind::Directory { mode } => {
                InodeAttr::new_dir(self.ino, self.parent, self.uid, self.gid, mode)
            }
            NamespaceCreateKind::Symlink { target } => {
                InodeAttr::new_symlink(self.ino, self.parent, self.uid, self.gid, target.len())
            }
        }
    }

    pub(super) fn extra_event(&self) -> Option<crate::events::MetaEvent> {
        self.symlink_target()
            .map(|target| crate::events::MetaEvent::SetSymlinkTarget {
                ino: self.ino,
                target: target.to_vec(),
            })
    }
}

pub(super) struct NamespaceCreateTxn<'a> {
    txn: &'a redb::WriteTransaction,
}

impl<'a> NamespaceCreateTxn<'a> {
    pub(super) fn new(txn: &'a redb::WriteTransaction) -> Self {
        Self { txn }
    }

    pub(super) fn execute(&self, spec: &NamespaceCreateSpec<'_>) -> MetaResult<InodeAttr> {
        let mut parent_attr = RedbMetaEngine::get_attr_merged_in_write_txn(self.txn, spec.parent)?;
        if parent_attr.kind != FileType::Directory {
            return Err(MetaError::NotADirectory(spec.parent));
        }
        if let Some(existing) =
            RedbMetaEngine::lookup_merged_in_write_txn(self.txn, spec.parent, spec.name)?
            && !(spec.shadows_replayed_entry && self.is_replayed_entry(spec, &existing)?)
        {
            return Err(MetaError::EntryExists {
                parent: spec.parent,
                name: String::from_utf8_lossy(spec.name).to_string(),
            });
        }

        self.increment_total_inodes()?;

        let attr = spec.initial_attr();
        self.insert_attr(&attr)?;
        self.clear_inode_tombstone(spec.ino)?;
        if attr.kind == FileType::RegularFile {
            RedbMetaEngine::sync_inode_lifecycle_in_txn(self.txn, attr.ino)?;
        }

        let dentry_key = encode_dentry_key(spec.parent, spec.name);
        self.insert_dentry(dentry_key.as_slice(), &spec.dir_entry_value())?;
        self.clear_dentry_tombstone(dentry_key.as_slice())?;

        if let Some(target) = spec.symlink_target() {
            RedbMetaEngine::set_symlink_in_txn(self.txn, spec.ino, target)?;
        }

        // POSIX marks the parent's mtime and ctime for every new entry.
        if spec.links_parent() {
            parent_attr.nlink += 1;
        }
        parent_attr.touch_mtime();
        self.insert_attr(&parent_attr)?;
        self.clear_inode_tombstone(spec.parent)?;

        self.append_create_events(spec, &attr, parent_attr)?;
        RedbMetaEngine::inherit_tier(self.txn, spec.parent, &attr)?;
        Ok(attr)
    }

    /// Serving rows also mirror replay; matching base alone does not exclude
    /// pending local namespace authority with an identical binding.
    fn is_replayed_entry(
        &self,
        spec: &NamespaceCreateSpec<'_>,
        existing: &DirEntryValue,
    ) -> MetaResult<bool> {
        Ok(existing.kind == spec.kind()
            && matches!(spec.kind(), FileType::Directory | FileType::RegularFile)
            && RedbMetaEngine::lookup_in_write_table(
                self.txn,
                BASE_DENTRY_TABLES,
                spec.parent,
                spec.name,
            )?
            .as_ref()
                == Some(existing)
            && !self.has_pending_local_name(spec.parent, spec.name)?)
    }

    fn has_pending_local_name(&self, parent: Ino, name: &[u8]) -> MetaResult<bool> {
        use crate::events::MetaEvent;

        let counters = self
            .txn
            .open_table(COUNTERS_TABLE)
            .map_err(|error| MetaError::Storage(error.to_string()))?;
        let start = counters
            .get(counters::LOCAL_PG_FLUSHED_EVENT_SEQ)?
            .map_or(1, |value| value.value());
        let events = self
            .txn
            .open_table(EVENT_LOG_TABLE)
            .map_err(|error| MetaError::Storage(error.to_string()))?;
        // Scan only on a same-name replay conflict, excluding acknowledged history.
        for row in events.range(start..)? {
            let (_, bytes) = row?;
            let touches_name = match crate::events::decode_event(bytes.value())? {
                MetaEvent::AddEntry {
                    parent: event_parent,
                    name: event_name,
                    ..
                }
                | MetaEvent::RemoveLocalEntry {
                    parent: event_parent,
                    name: event_name,
                }
                | MetaEvent::RemoveEntry {
                    parent: event_parent,
                    name: event_name,
                } => event_parent == parent && event_name == name,
                MetaEvent::RenameEntry {
                    parent: old_parent,
                    name: old_name,
                    new_parent,
                    new_name,
                    ..
                } => {
                    (old_parent == parent && old_name == name)
                        || (new_parent == parent && new_name == name)
                }
                _ => false,
            };
            if touches_name {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(super) fn increment_total_inodes(&self) -> MetaResult<()> {
        RedbMetaEngine::update_counter_in_txn(self.txn, counters::TOTAL_INODES, |total| {
            total
                .checked_add(1)
                .ok_or_else(|| MetaError::Storage("total inodes counter overflow".to_string()))
        })?;
        Ok(())
    }

    pub(super) fn insert_attr(&self, attr: &InodeAttr) -> MetaResult<()> {
        let mut inodes = self
            .txn
            .open_table(INODES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let attr_data = encode(attr)?;
        inodes
            .insert(attr.ino, attr_data.as_slice())
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        super::logical_usage::record_inode_size(
            self.txn,
            attr.ino,
            super::logical_usage::charged_size(attr),
        )
    }

    pub(super) fn clear_inode_tombstone(&self, ino: Ino) -> MetaResult<()> {
        let mut inode_tombstones = self
            .txn
            .open_table(INODE_TOMBSTONES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let _ = inode_tombstones
            .remove(ino)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(())
    }

    pub(super) fn insert_dentry(&self, dentry_key: &[u8], entry: &DirEntryValue) -> MetaResult<()> {
        let (parent, name) = decode_dentry_key(dentry_key)?;
        RedbMetaEngine::remove_existing_dentry_index_in_txn(
            self.txn,
            SERVING_DENTRY_TABLES,
            parent,
            name,
        )?;
        RedbMetaEngine::insert_dentry_index_in_txn(
            self.txn,
            SERVING_DENTRY_TABLES,
            parent,
            name,
            entry,
        )?;

        let mut dentries = self
            .txn
            .open_table(DENTRIES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let entry_val = encode(entry)?;
        dentries
            .insert(dentry_key, entry_val.as_slice())
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(())
    }

    pub(super) fn clear_dentry_tombstone(&self, dentry_key: &[u8]) -> MetaResult<()> {
        let mut dentry_tombstones = self
            .txn
            .open_table(DENTRY_TOMBSTONES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let _ = dentry_tombstones
            .remove(dentry_key)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(())
    }

    pub(super) fn append_create_events(
        &self,
        spec: &NamespaceCreateSpec<'_>,
        attr: &InodeAttr,
        parent_attr: InodeAttr,
    ) -> MetaResult<()> {
        RedbMetaEngine::append_event_in_txn(
            self.txn,
            &crate::events::MetaEvent::SetAttr { attr: attr.clone() },
        )?;
        if let Some(extra_event) = spec.extra_event() {
            RedbMetaEngine::append_event_in_txn(self.txn, &extra_event)?;
        }
        RedbMetaEngine::append_event_in_txn(
            self.txn,
            &crate::events::MetaEvent::SetAttr { attr: parent_attr },
        )?;
        RedbMetaEngine::append_event_in_txn(
            self.txn,
            &crate::events::MetaEvent::AddEntry {
                parent: spec.parent,
                name: spec.name.to_vec(),
                entry: spec.dir_entry_value(),
            },
        )?;
        Ok(())
    }
}

pub(super) enum NamespaceDeleteKind {
    Unlink,
    UnlinkOpenHandle,
    RemoveDir,
}

pub(super) struct NamespaceDeleteSpec<'a> {
    parent: Ino,
    name: &'a [u8],
    kind: NamespaceDeleteKind,
    created_at: i64,
    expected_ino: Option<Ino>,
}

impl<'a> NamespaceDeleteSpec<'a> {
    pub(super) fn new_unlink(parent: Ino, name: &'a [u8]) -> Self {
        Self {
            parent,
            name,
            kind: NamespaceDeleteKind::Unlink,
            expected_ino: None,
            created_at: current_unix_seconds(),
        }
    }

    pub(super) fn new_unlink_open_handle(parent: Ino, name: &'a [u8]) -> Self {
        Self {
            parent,
            name,
            kind: NamespaceDeleteKind::UnlinkOpenHandle,
            expected_ino: None,
            created_at: current_unix_seconds(),
        }
    }

    pub(super) fn new_rmdir(parent: Ino, name: &'a [u8]) -> Self {
        Self {
            parent,
            name,
            kind: NamespaceDeleteKind::RemoveDir,
            expected_ino: None,
            created_at: current_unix_seconds(),
        }
    }

    /// Delete only while `name` still points to `expected_ino`; otherwise the
    /// transaction reports `TargetChanged` without mutating anything.
    pub(super) fn with_expected_ino(mut self, expected_ino: Option<Ino>) -> Self {
        self.expected_ino = expected_ino;
        self
    }

    pub(super) fn records_deferred_delete(&self) -> bool {
        matches!(self.kind, NamespaceDeleteKind::UnlinkOpenHandle)
    }

    pub(super) fn updates_parent_nlink(&self) -> bool {
        matches!(self.kind, NamespaceDeleteKind::RemoveDir)
    }

    pub(super) fn allows_directory_target(&self) -> bool {
        matches!(self.kind, NamespaceDeleteKind::RemoveDir)
    }
}

pub(super) enum NamespaceDeleteResult {
    File(InodeAttr),
    Directory(Ino, Option<InodeAttr>),
    TargetChanged,
}

pub(super) struct NamespaceDeleteTxn<'a> {
    txn: &'a redb::WriteTransaction,
}

impl<'a> NamespaceDeleteTxn<'a> {
    pub(super) fn new(txn: &'a redb::WriteTransaction) -> Self {
        Self { txn }
    }

    pub(super) fn execute(
        &self,
        spec: &NamespaceDeleteSpec<'_>,
    ) -> MetaResult<NamespaceDeleteResult> {
        let entry = RedbMetaEngine::lookup_merged_in_write_txn(self.txn, spec.parent, spec.name)?
            .ok_or(MetaError::EntryNotFound {
            parent: spec.parent,
            name: String::from_utf8_lossy(spec.name).to_string(),
        })?;

        if spec
            .expected_ino
            .is_some_and(|expected| expected != entry.ino)
        {
            return Ok(NamespaceDeleteResult::TargetChanged);
        }
        RedbMetaEngine::reject_receipt_removal_in_txn(self.txn, entry.ino)?;
        if spec.allows_directory_target() {
            self.execute_rmdir(spec, entry)
        } else {
            self.execute_unlink(spec, entry)
        }
    }

    pub(super) fn execute_unlink(
        &self,
        spec: &NamespaceDeleteSpec<'_>,
        entry: DirEntryValue,
    ) -> MetaResult<NamespaceDeleteResult> {
        let mut attr = match RedbMetaEngine::get_attr_merged_in_write_txn(self.txn, entry.ino) {
            Ok(attr) => attr,
            Err(MetaError::InodeNotFound(_)) if entry.kind == FileType::Directory => {
                return Err(MetaError::IsADirectory(entry.ino));
            }
            Err(err) => return Err(err),
        };
        if attr.kind == FileType::Directory {
            return Err(MetaError::IsADirectory(entry.ino));
        }
        let mut parent_attr = RedbMetaEngine::get_attr_merged_in_write_txn(self.txn, spec.parent)?;

        let deleted_base_dentry = {
            let key = encode_dentry_key(spec.parent, spec.name);
            self.txn
                .open_table(BASE_DENTRIES_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?
                .get(key.as_slice())
                .map_err(|e| MetaError::Storage(e.to_string()))?
                .is_some()
        };

        RedbMetaEngine::remove_dentry_overlay_in_txn(self.txn, spec.parent, spec.name)?;

        attr.nlink = attr.nlink.saturating_sub(1);
        attr.touch_ctime();
        let deleted_before_publish = if attr.nlink == 0
            && attr.kind == FileType::RegularFile
            && (attr.content_epoch != attr.committed_content_epoch
                || attr.size != attr.committed_size
                || RedbMetaEngine::has_regular_file_chunk_rows_in_write_txn(
                    self.txn,
                    REGULAR_FILE_OVERLAY_TABLE,
                    entry.ino,
                )?) {
            let uploaded_overlay_object_ids =
                self.uploaded_overlay_object_ids_in_write_txn(entry.ino)?;
            if !uploaded_overlay_object_ids.is_empty() {
                self.queue_pending_deletions_in_txn(
                    uploaded_overlay_object_ids.as_slice(),
                    spec.created_at,
                )?;
            }
            Some(RedbMetaEngine::record_deleted_before_publish_in_txn(
                self.txn,
                &attr,
                uploaded_overlay_object_ids,
            )?)
        } else {
            None
        };
        let published_base_chunks = if deleted_before_publish
            .as_ref()
            .is_some_and(|record| record.has_published_base)
        {
            Some(
                RedbMetaEngine::regular_file_chunk_rows_for_inode_in_write_txn(
                    self.txn,
                    REGULAR_FILE_BASE_TABLE,
                    entry.ino,
                )?,
            )
        } else {
            None
        };

        if spec.records_deferred_delete() {
            RedbMetaEngine::set_inode_in_txn(self.txn, &attr)?;
            if deleted_before_publish.is_none() {
                RedbMetaEngine::sync_inode_lifecycle_in_txn(self.txn, attr.ino)?;
            }
        } else if attr.nlink == 0 {
            RedbMetaEngine::remove_inode_overlay_in_txn(self.txn, entry.ino)?;
            RedbMetaEngine::clear_inode_overlay_aux_in_txn(self.txn, entry.ino)?;
            self.remove_regular_file_graph_for_inode(entry.ino)?;
            if deleted_before_publish.is_none() {
                RedbMetaEngine::remove_inode_lifecycle_in_txn(self.txn, entry.ino)?;
            }
        } else {
            RedbMetaEngine::set_inode_in_txn(self.txn, &attr)?;
            RedbMetaEngine::sync_inode_lifecycle_in_txn(self.txn, attr.ino)?;
        }
        if attr.kind == FileType::RegularFile {
            RedbMetaEngine::refresh_pending_regular_file_recovery_metadata_in_txn(
                self.txn, attr.ino,
            )?;
        }

        parent_attr.touch_mtime();
        RedbMetaEngine::set_inode_in_txn(self.txn, &parent_attr)?;

        // Only the last name hands the open inode to deferred deletion.
        if spec.records_deferred_delete() && attr.nlink == 0 {
            self.record_deferred_delete(spec, entry.ino)?;
        }

        self.append_unlink_events(
            spec,
            &attr,
            &parent_attr,
            deleted_before_publish.as_ref(),
            published_base_chunks,
            deleted_base_dentry,
        )?;
        Ok(NamespaceDeleteResult::File(attr))
    }

    pub(super) fn execute_rmdir(
        &self,
        spec: &NamespaceDeleteSpec<'_>,
        entry: DirEntryValue,
    ) -> MetaResult<NamespaceDeleteResult> {
        let removed_attr = match RedbMetaEngine::get_attr_merged_in_write_txn(self.txn, entry.ino) {
            Ok(attr) => Some(attr),
            Err(MetaError::InodeNotFound(_)) => None,
            Err(err) => return Err(err),
        };
        let target_kind = removed_attr.as_ref().map_or(entry.kind, |attr| attr.kind);
        if target_kind != FileType::Directory {
            return Err(MetaError::NotADirectory(entry.ino));
        }
        RedbMetaEngine::ensure_directory_empty_in_write_txn(self.txn, entry.ino)?;

        let mut parent_attr = RedbMetaEngine::get_attr_merged_in_write_txn(self.txn, spec.parent)?;

        RedbMetaEngine::remove_dentry_overlay_in_txn(self.txn, spec.parent, spec.name)?;
        RedbMetaEngine::remove_inode_overlay_in_txn(self.txn, entry.ino)?;
        RedbMetaEngine::clear_inode_overlay_aux_in_txn(self.txn, entry.ino)?;

        if spec.updates_parent_nlink() {
            parent_attr.nlink = parent_attr.nlink.saturating_sub(1);
        }
        parent_attr.touch_mtime();
        RedbMetaEngine::set_inode_in_txn(self.txn, &parent_attr)?;

        self.append_rmdir_events(spec, entry.ino, &parent_attr)?;
        Ok(NamespaceDeleteResult::Directory(entry.ino, removed_attr))
    }

    pub(super) fn remove_regular_file_graph_for_inode(&self, ino: Ino) -> MetaResult<()> {
        RedbMetaEngine::clear_regular_file_graph_in_txn(self.txn, ino)
    }

    pub(super) fn record_deferred_delete(
        &self,
        spec: &NamespaceDeleteSpec<'_>,
        ino: Ino,
    ) -> MetaResult<()> {
        let record = DeferredDeleteRecord {
            ino,
            parent: spec.parent,
            name: spec.name.to_vec(),
            created_at: spec.created_at,
        };
        let mut deferred = self
            .txn
            .open_table(DEFERRED_DELETES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let encoded = encode(&record)?;
        deferred
            .insert(ino, encoded.as_slice())
            .map_err(|e| MetaError::Storage(e.to_string()))?;

        let undo = UndoLogRecord {
            op_id: RedbMetaEngine::next_undo_op_id_in_txn(self.txn)?,
            kind: UndoLogKind::DeferredDelete,
            phase: UndoLogPhase::Started,
            ino,
            parent: spec.parent,
            name: spec.name.to_vec(),
            created_at: spec.created_at,
        };
        RedbMetaEngine::append_undo_log_in_txn(self.txn, &undo)
    }

    pub(super) fn uploaded_overlay_object_ids_in_write_txn(
        &self,
        ino: Ino,
    ) -> MetaResult<Vec<u64>> {
        let overlay_chunks = RedbMetaEngine::regular_file_chunk_states_for_inode_in_write_txn(
            self.txn,
            REGULAR_FILE_OVERLAY_TABLE,
            ino,
        )?;
        let mut object_ids = std::collections::BTreeSet::new();
        for chunk_state in overlay_chunks.values() {
            for slice in chunk_state.slices.values() {
                if slice.payload_state == PayloadRefState::Uploaded
                    && let Some(block) = slice.payload.as_ref()
                {
                    object_ids.insert(block.object_id);
                }
            }
        }
        Ok(object_ids.into_iter().collect())
    }

    pub(super) fn queue_pending_deletions_in_txn(
        &self,
        object_ids: &[u64],
        timestamp: i64,
    ) -> MetaResult<()> {
        if object_ids.is_empty() {
            return Ok(());
        }

        let entries: Vec<_> = object_ids
            .iter()
            .map(|&object_id| (object_id, timestamp))
            .collect();
        RedbMetaEngine::add_pending_deletions_in_txn(self.txn, &entries)
    }

    pub(super) fn append_unlink_events(
        &self,
        spec: &NamespaceDeleteSpec<'_>,
        attr: &InodeAttr,
        parent_attr: &InodeAttr,
        deleted_before_publish: Option<&InodeLifecycleRecord>,
        published_base_chunks: Option<Vec<(ChunkId, Vec<SliceRecord>)>>,
        deleted_base_dentry: bool,
    ) -> MetaResult<()> {
        if deleted_before_publish.is_some_and(|record| record.has_published_base) {
            let removal = if deleted_base_dentry {
                crate::events::MetaEvent::RemoveEntry {
                    parent: spec.parent,
                    name: spec.name.to_vec(),
                }
            } else {
                crate::events::MetaEvent::RemoveLocalEntry {
                    parent: spec.parent,
                    name: spec.name.to_vec(),
                }
            };
            RedbMetaEngine::append_event_in_txn(self.txn, &removal)?;
            let published_base_chunks = published_base_chunks.ok_or_else(|| {
                MetaError::Storage(
                    "missing published base chunk rows for deleted-before-publish rollback"
                        .to_string(),
                )
            })?;
            RedbMetaEngine::append_event_in_txn(
                self.txn,
                &crate::events::MetaEvent::PublishRegularFileBaseSlices {
                    ino: attr.ino,
                    chunk_slices: published_base_chunks,
                },
            )?;
            let mut remote_attr = attr.clone();
            remote_attr.nlink = remote_attr.nlink.saturating_add(1);
            remote_attr.size = remote_attr.committed_size;
            remote_attr.content_epoch = remote_attr.committed_content_epoch;
            remote_attr.upload_state = UploadState::Ready;
            RedbMetaEngine::append_event_in_txn(
                self.txn,
                &crate::events::MetaEvent::SetAttr { attr: remote_attr },
            )?;
            return Ok(());
        }

        // A remaining hard link keeps the inode; drop only this name.
        if deleted_before_publish.is_some()
            || (attr.nlink == 0 && attr.is_unpublished_empty_draft())
        {
            RedbMetaEngine::append_event_in_txn(
                self.txn,
                &crate::events::MetaEvent::RemoveLocalEntry {
                    parent: spec.parent,
                    name: spec.name.to_vec(),
                },
            )?;
            RedbMetaEngine::append_event_in_txn(
                self.txn,
                &crate::events::MetaEvent::RemoveRegularFileGraph { ino: attr.ino },
            )?;
            return RedbMetaEngine::append_event_in_txn(
                self.txn,
                &crate::events::MetaEvent::RemoveAttr { ino: attr.ino },
            );
        }

        RedbMetaEngine::append_event_in_txn(
            self.txn,
            &crate::events::MetaEvent::RemoveEntry {
                parent: spec.parent,
                name: spec.name.to_vec(),
            },
        )?;
        if spec.records_deferred_delete() || attr.nlink > 0 {
            RedbMetaEngine::append_event_in_txn(
                self.txn,
                &crate::events::MetaEvent::SetAttr { attr: attr.clone() },
            )?;
        } else {
            RedbMetaEngine::append_event_in_txn(
                self.txn,
                &crate::events::MetaEvent::RemoveRegularFileGraph { ino: attr.ino },
            )?;
            RedbMetaEngine::append_event_in_txn(
                self.txn,
                &crate::events::MetaEvent::RemoveAttr { ino: attr.ino },
            )?;
        }
        RedbMetaEngine::append_event_in_txn(
            self.txn,
            &crate::events::MetaEvent::SetAttr {
                attr: parent_attr.clone(),
            },
        )
    }

    pub(super) fn append_rmdir_events(
        &self,
        spec: &NamespaceDeleteSpec<'_>,
        ino: Ino,
        parent_attr: &InodeAttr,
    ) -> MetaResult<()> {
        RedbMetaEngine::append_event_in_txn(
            self.txn,
            &crate::events::MetaEvent::SetAttr {
                attr: parent_attr.clone(),
            },
        )?;
        RedbMetaEngine::append_event_in_txn(
            self.txn,
            &crate::events::MetaEvent::RemoveAttr { ino },
        )?;
        RedbMetaEngine::append_event_in_txn(
            self.txn,
            &crate::events::MetaEvent::RemoveEntry {
                parent: spec.parent,
                name: spec.name.to_vec(),
            },
        )
    }
}

impl RedbMetaEngine {
    pub(crate) fn apply_namespace_mutations(
        &self,
        mutations: &[NamespaceMutation],
    ) -> MetaResult<Vec<InodeAttr>> {
        if mutations.is_empty() {
            return Ok(Vec::new());
        }

        let txn = self.begin_write_txn()?;
        let namespace_txn = NamespaceCreateTxn::new(&txn);
        let mut results = Vec::with_capacity(mutations.len());
        for (index, mutation) in mutations.iter().enumerate() {
            let result = match mutation {
                NamespaceMutation::CreateFile {
                    ino,
                    parent,
                    name,
                    uid,
                    gid,
                    mode,
                } => namespace_txn.execute(
                    &NamespaceCreateSpec::new_file(*ino, *parent, name, *uid, *gid, *mode)
                        .shadowing_replayed_entry(),
                ),
                NamespaceMutation::CreateDir {
                    ino,
                    parent,
                    name,
                    uid,
                    gid,
                    mode,
                } => namespace_txn.execute(
                    &NamespaceCreateSpec::new_dir(*ino, *parent, name, *uid, *gid, *mode)
                        .shadowing_replayed_entry(),
                ),
                NamespaceMutation::SetAttr { attr, args } => {
                    let mut committed_attr = Self::get_attr_merged_in_write_txn(&txn, attr.ino)
                        .map_err(|source| MetaError::NamespaceBatchOperation {
                            index,
                            source: Box::new(source),
                        })?;
                    args.apply_attr_only(&mut committed_attr);
                    committed_attr.ctime = committed_attr.ctime.max(attr.ctime);
                    RedbMetaEngine::set_attr_in_txn(&txn, &committed_attr)
                }
            };
            match result {
                Ok(attr) => results.push(attr),
                Err(source) => {
                    return Err(MetaError::NamespaceBatchOperation {
                        index,
                        source: Box::new(source),
                    });
                }
            }
        }
        txn.commit()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(results)
    }

    pub(super) fn execute_namespace_create(
        &self,
        spec: NamespaceCreateSpec<'_>,
    ) -> MetaResult<InodeAttr> {
        let txn = self.begin_write_txn()?;
        let result_attr = NamespaceCreateTxn::new(&txn).execute(&spec)?;
        txn.commit()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(result_attr)
    }

    pub(crate) fn create_file_with_ino(
        &self,
        ino: Ino,
        parent: Ino,
        name: &[u8],
        uid: u32,
        gid: u32,
        mode: u16,
    ) -> MetaResult<InodeAttr> {
        self.execute_namespace_create(NamespaceCreateSpec::new_file(
            ino, parent, name, uid, gid, mode,
        ))
    }

    pub(crate) fn create_dir_with_ino(
        &self,
        ino: Ino,
        parent: Ino,
        name: &[u8],
        uid: u32,
        gid: u32,
        mode: u16,
    ) -> MetaResult<InodeAttr> {
        self.execute_namespace_create(NamespaceCreateSpec::new_dir(
            ino, parent, name, uid, gid, mode,
        ))
    }

    pub(crate) fn create_symlink_with_ino(
        &self,
        ino: Ino,
        parent: Ino,
        name: &[u8],
        target: &[u8],
        uid: u32,
        gid: u32,
    ) -> MetaResult<InodeAttr> {
        self.execute_namespace_create(NamespaceCreateSpec::new_symlink(
            ino, parent, name, target, uid, gid,
        ))
    }

    pub(super) fn execute_namespace_delete(
        &self,
        spec: NamespaceDeleteSpec<'_>,
    ) -> MetaResult<NamespaceDeleteResult> {
        let txn = self.begin_write_txn()?;
        let result = NamespaceDeleteTxn::new(&txn).execute(&spec)?;
        if matches!(result, NamespaceDeleteResult::TargetChanged) {
            txn.abort().map_err(|e| MetaError::Storage(e.to_string()))?;
        } else {
            txn.commit()
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            self.publication_progress.notify_waiters();
        }
        Ok(result)
    }
}

impl MetaFsOps for RedbMetaEngine {
    fn apply_namespace_mutations(
        &self,
        mutations: &[NamespaceMutation],
    ) -> MetaResult<Vec<InodeAttr>> {
        RedbMetaEngine::apply_namespace_mutations(self, mutations)
    }

    // --- Atomic Rename ---------------------------------------------------

    fn rename_atomic(
        &self,
        parent: Ino,
        name: &[u8],
        new_parent: Ino,
        new_name: &[u8],
        replace_if_exists: bool,
        retain_displaced_inode: bool,
    ) -> MetaResult<RenameAtomicResult> {
        let txn = self.begin_write_txn()?;
        let result = Self::rename_in_txn(
            &txn,
            parent,
            name,
            new_parent,
            new_name,
            replace_if_exists,
            retain_displaced_inode,
        )?;
        txn.commit()
            .map_err(|error| MetaError::Storage(error.to_string()))?;
        self.publication_progress.notify_waiters();
        Ok(result)
    }

    // --- Hardlinks -------------------------------------------------------

    fn link_atomic(&self, ino: Ino, new_parent: Ino, new_name: &[u8]) -> MetaResult<InodeAttr> {
        // Validate inside the write transaction: a concurrent link to the
        // same name must observe the winner's dentry and fail with EEXIST.
        let txn = self.begin_write_txn()?;
        let mut attr = Self::get_attr_merged_in_write_txn(&txn, ino)?;
        let mut parent_attr = Self::get_attr_merged_in_write_txn(&txn, new_parent)?;
        if parent_attr.kind != FileType::Directory {
            return Err(MetaError::NotADirectory(new_parent));
        }
        if Self::lookup_merged_in_write_txn(&txn, new_parent, new_name)?.is_some() {
            return Err(MetaError::EntryExists {
                parent: new_parent,
                name: String::from_utf8_lossy(new_name).to_string(),
            });
        }

        let result;
        let parent_attr_event: Option<InodeAttr>;
        {
            attr.nlink += 1;
            attr.touch_ctime();
            Self::set_inode_in_txn(&txn, &attr)?;
            let entry = DirEntryValue {
                ino,
                kind: attr.kind,
            };
            Self::set_dentry_in_txn(&txn, new_parent, new_name, &entry)?;
            if attr.kind == FileType::RegularFile {
                Self::refresh_pending_regular_file_recovery_metadata_in_txn(&txn, ino)?;
            }

            parent_attr.touch_mtime();
            Self::set_inode_in_txn(&txn, &parent_attr)?;
            parent_attr_event = Some(parent_attr.clone());

            result = attr;

            Self::append_event_in_txn(
                &txn,
                &crate::events::MetaEvent::SetAttr {
                    attr: result.clone(),
                },
            )?;
            Self::append_event_in_txn(
                &txn,
                &crate::events::MetaEvent::AddEntry {
                    parent: new_parent,
                    name: new_name.to_vec(),
                    entry: DirEntryValue {
                        ino,
                        kind: result.kind,
                    },
                },
            )?;
            if let Some(parent_attr) = &parent_attr_event {
                Self::append_event_in_txn(
                    &txn,
                    &crate::events::MetaEvent::SetAttr {
                        attr: parent_attr.clone(),
                    },
                )?;
            }
        }
        txn.commit()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(result)
    }

    // --- High-Level Operations (ACID Atomicity) --------------------------

    fn create_file(
        &self,
        parent: Ino,
        name: &[u8],
        uid: u32,
        gid: u32,
        mode: u16,
    ) -> MetaResult<InodeAttr> {
        let ino = self.next_inode()?;
        self.execute_namespace_create(NamespaceCreateSpec::new_file(
            ino, parent, name, uid, gid, mode,
        ))
    }

    fn create_file_with_ino(
        &self,
        ino: Ino,
        parent: Ino,
        name: &[u8],
        uid: u32,
        gid: u32,
        mode: u16,
    ) -> MetaResult<InodeAttr> {
        self.execute_namespace_create(NamespaceCreateSpec::new_file(
            ino, parent, name, uid, gid, mode,
        ))
    }

    fn create_dir(
        &self,
        parent: Ino,
        name: &[u8],
        uid: u32,
        gid: u32,
        mode: u16,
    ) -> MetaResult<InodeAttr> {
        let ino = self.next_inode()?;
        self.execute_namespace_create(NamespaceCreateSpec::new_dir(
            ino, parent, name, uid, gid, mode,
        ))
    }

    fn create_dir_with_ino(
        &self,
        ino: Ino,
        parent: Ino,
        name: &[u8],
        uid: u32,
        gid: u32,
        mode: u16,
    ) -> MetaResult<InodeAttr> {
        self.execute_namespace_create(NamespaceCreateSpec::new_dir(
            ino, parent, name, uid, gid, mode,
        ))
    }

    fn create_symlink(
        &self,
        parent: Ino,
        name: &[u8],
        target: &[u8],
        uid: u32,
        gid: u32,
    ) -> MetaResult<InodeAttr> {
        let ino = self.next_inode()?;
        self.execute_namespace_create(NamespaceCreateSpec::new_symlink(
            ino, parent, name, target, uid, gid,
        ))
    }

    fn unlink(&self, parent: Ino, name: &[u8]) -> MetaResult<InodeAttr> {
        match self.execute_namespace_delete(NamespaceDeleteSpec::new_unlink(parent, name))? {
            NamespaceDeleteResult::File(attr) => Ok(attr),
            NamespaceDeleteResult::Directory(..) => {
                unreachable!("unlink cannot remove directories")
            }
            NamespaceDeleteResult::TargetChanged => {
                unreachable!("unlink does not supply an expected inode")
            }
        }
    }

    fn unlink_open_handle(&self, parent: Ino, name: &[u8]) -> MetaResult<InodeAttr> {
        match self
            .execute_namespace_delete(NamespaceDeleteSpec::new_unlink_open_handle(parent, name))?
        {
            NamespaceDeleteResult::File(attr) => Ok(attr),
            NamespaceDeleteResult::Directory(..) => {
                unreachable!("unlink_open_handle cannot remove directories")
            }
            NamespaceDeleteResult::TargetChanged => {
                unreachable!("unlink_open_handle does not supply an expected inode")
            }
        }
    }

    fn rmdir_returning_removed(
        &self,
        parent: Ino,
        name: &[u8],
        expected_ino: Option<Ino>,
    ) -> MetaResult<Option<(Ino, Option<InodeAttr>)>> {
        let spec = NamespaceDeleteSpec::new_rmdir(parent, name).with_expected_ino(expected_ino);
        match self.execute_namespace_delete(spec)? {
            NamespaceDeleteResult::Directory(ino, attr) => Ok(Some((ino, attr))),
            NamespaceDeleteResult::TargetChanged => Ok(None),
            NamespaceDeleteResult::File(_) => unreachable!("rmdir must only remove directories"),
        }
    }
}

impl RedbMetaEngine {
    pub(super) fn rename_in_txn(
        txn: &RedbWriteTransaction<'_>,
        parent: Ino,
        name: &[u8],
        new_parent: Ino,
        new_name: &[u8],
        replace_if_exists: bool,
        retain_displaced_inode: bool,
    ) -> MetaResult<RenameAtomicResult> {
        Self::rename_or_promote_in_txn(
            txn,
            (parent, name),
            (new_parent, new_name),
            replace_if_exists,
            retain_displaced_inode,
            None,
        )
    }

    pub(super) fn rename_or_promote_in_txn(
        txn: &RedbWriteTransaction<'_>,
        (parent, name): (Ino, &[u8]),
        (new_parent, new_name): (Ino, &[u8]),
        replace_if_exists: bool,
        retain_displaced_inode: bool,
        promoted: Option<DirEntryValue>,
    ) -> MetaResult<RenameAtomicResult> {
        let promoting = promoted.is_some();
        let src_entry = if let Some(entry) = promoted {
            entry
        } else {
            Self::lookup_merged_in_write_txn(txn, parent, name)?.ok_or_else(|| {
                MetaError::EntryNotFound {
                    parent,
                    name: String::from_utf8_lossy(name).to_string(),
                }
            })?
        };
        let dst_entry_opt = Self::lookup_merged_in_write_txn(txn, new_parent, new_name)?;
        if !replace_if_exists && dst_entry_opt.is_some() {
            return Err(MetaError::EntryExists {
                parent: new_parent,
                name: String::from_utf8_lossy(new_name).to_string(),
            });
        }
        if dst_entry_opt
            .as_ref()
            .is_some_and(|dst| dst.ino == src_entry.ino)
        {
            return Ok(RenameAtomicResult {
                moved_ino: src_entry.ino,
                namespace_changed: false,
                displaced: None,
            });
        }
        if let Some(dst_entry) = &dst_entry_opt {
            if promoting && dst_entry.kind != src_entry.kind {
                if src_entry.kind == FileType::Directory {
                    return Err(MetaError::NotADirectory(dst_entry.ino));
                }
                if dst_entry.kind == FileType::Directory {
                    return Err(MetaError::IsADirectory(dst_entry.ino));
                }
            }
            Self::reject_receipt_removal_in_txn(txn, dst_entry.ino)?;
            if dst_entry.kind == FileType::Directory {
                Self::ensure_directory_empty_in_write_txn(txn, dst_entry.ino)?;
            }
        }

        let moved_dir_seed = if src_entry.kind == FileType::Directory {
            Some(Self::get_attr_merged_in_write_txn(txn, src_entry.ino)?)
        } else {
            None
        };
        let old_parent_seed = if parent != new_parent && !promoting {
            Some(Self::get_attr_merged_in_write_txn(txn, parent)?)
        } else {
            None
        };
        let displaces_dir = dst_entry_opt
            .as_ref()
            .is_some_and(|dst| dst.kind == FileType::Directory);
        let mut new_parent_attr = Self::get_attr_merged_in_write_txn(txn, new_parent)?;
        let mut displaced = None;
        let mut displaced_set_attr = None;
        let mut displaced_remove_attr_ino = None;
        let mut moved_dir_attr = moved_dir_seed;
        let mut old_parent_attr = old_parent_seed;
        {
            if !promoting {
                Self::remove_dentry_overlay_in_txn(txn, parent, name)?;
            }
            if let Some(dst_entry) = &dst_entry_opt {
                let mut attr = Self::get_attr_merged_in_write_txn(txn, dst_entry.ino)?;
                if dst_entry.kind == FileType::Directory {
                    attr.nlink = 0;
                    Self::remove_inode_overlay_in_txn(txn, dst_entry.ino)?;
                    Self::clear_inode_overlay_aux_in_txn(txn, dst_entry.ino)?;
                    displaced_remove_attr_ino = Some(dst_entry.ino);
                } else {
                    attr.nlink = attr.nlink.saturating_sub(1);
                    attr.touch_ctime();
                    if attr.nlink == 0 && !retain_displaced_inode {
                        Self::remove_inode_overlay_in_txn(txn, dst_entry.ino)?;
                        Self::clear_inode_overlay_aux_in_txn_with_options(
                            txn,
                            dst_entry.ino,
                            attr.kind != FileType::RegularFile,
                        )?;
                        displaced_remove_attr_ino = Some(dst_entry.ino);
                    } else {
                        Self::set_inode_in_txn(txn, &attr)?;
                        if attr.nlink == 0 {
                            NamespaceDeleteTxn::new(txn).record_deferred_delete(
                                &NamespaceDeleteSpec::new_unlink_open_handle(new_parent, new_name),
                                attr.ino,
                            )?;
                        }
                        if attr.nlink == 0 && attr.committed_content_epoch == 0 {
                            // Peers never saw a published body; retire it there like unlink.
                            displaced_remove_attr_ino = Some(dst_entry.ino);
                        } else {
                            displaced_set_attr = Some(attr.clone());
                        }
                    }
                }
                Self::remove_dentry_overlay_in_txn(txn, new_parent, new_name)?;
                displaced = Some(attr);
            }

            Self::set_dentry_in_txn(txn, new_parent, new_name, &src_entry)?;

            if src_entry.kind == FileType::Directory
                && let Some(mut attr) = moved_dir_attr.take()
            {
                if parent != new_parent {
                    attr.parent = new_parent;
                }
                attr.touch_ctime();
                Self::set_inode_in_txn(txn, &attr)?;
                moved_dir_attr = Some(attr);
            }
            if let Some(mut attr) = old_parent_attr.take() {
                if src_entry.kind == FileType::Directory {
                    attr.nlink = attr.nlink.saturating_sub(1);
                }
                attr.touch_mtime();
                Self::set_inode_in_txn(txn, &attr)?;
                old_parent_attr = Some(attr);
            }
            if src_entry.kind == FileType::Directory && (parent != new_parent || promoting) {
                new_parent_attr.nlink += 1;
            }
            // The displaced directory's ".." link to new_parent goes with it.
            if displaces_dir {
                new_parent_attr.nlink = new_parent_attr.nlink.saturating_sub(1);
            }
            new_parent_attr.touch_mtime();
            Self::set_inode_in_txn(txn, &new_parent_attr)?;

            // An empty draft's own names stay out of PG, so its RenameEntry is
            // projected away; journal a replaced file's removal on its own.
            if src_entry.kind == FileType::RegularFile
                && dst_entry_opt
                    .as_ref()
                    .is_some_and(|dst| dst.kind != FileType::Directory)
                && Self::get_attr_merged_in_write_txn(txn, src_entry.ino)?
                    .is_unpublished_empty_draft()
            {
                Self::append_event_in_txn(
                    txn,
                    &crate::events::MetaEvent::RemoveEntry {
                        parent: new_parent,
                        name: new_name.to_vec(),
                    },
                )?;
                if let Some(attr) = displaced_set_attr.take() {
                    Self::append_event_in_txn(txn, &crate::events::MetaEvent::SetAttr { attr })?;
                }
                if let Some(ino) = displaced_remove_attr_ino.take() {
                    Self::append_event_in_txn(txn, &crate::events::MetaEvent::RemoveAttr { ino })?;
                }
                // The hidden RenameEntry cannot carry the parent's removal times.
                Self::append_event_in_txn(
                    txn,
                    &crate::events::MetaEvent::SetAttr {
                        attr: new_parent_attr.clone(),
                    },
                )?;
            }

            Self::append_event_in_txn(
                txn,
                &crate::events::MetaEvent::RenameEntry {
                    parent,
                    name: name.to_vec(),
                    new_parent,
                    new_name: new_name.to_vec(),
                    entry: src_entry.clone(),
                    displaced_set_attr: Box::new(displaced_set_attr),
                    displaced_remove_attr_ino,
                    moved_dir_attr: Box::new(moved_dir_attr),
                    old_parent_attr: Box::new(old_parent_attr),
                    new_parent_attr: Box::new(Some(new_parent_attr)),
                },
            )?;
            if src_entry.kind != FileType::Directory {
                let mut attr = Self::get_attr_merged_in_write_txn(txn, src_entry.ino)?;
                attr.touch_ctime();
                Self::set_inode_in_txn(txn, &attr)?;
                Self::append_event_in_txn(txn, &crate::events::MetaEvent::SetAttr { attr })?;
            }
        }
        if src_entry.kind == FileType::RegularFile {
            Self::refresh_pending_regular_file_recovery_metadata_in_txn(txn, src_entry.ino)?;
        }
        if let Some(displaced) = dst_entry_opt.as_ref()
            && displaced.kind == FileType::RegularFile
            && displaced.ino != src_entry.ino
        {
            Self::refresh_pending_regular_file_recovery_metadata_in_txn(txn, displaced.ino)?;
        }
        Ok(RenameAtomicResult {
            moved_ino: src_entry.ino,
            namespace_changed: true,
            displaced,
        })
    }
}
