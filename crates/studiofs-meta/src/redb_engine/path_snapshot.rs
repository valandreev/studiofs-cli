use super::*;

struct LocalPathSnapshot {
    txn: ReadTransaction,
    shared: bool,
    progress: Arc<crate::publication_progress::PublicationProgress>,
}

impl RedbMetaEngine {
    pub(crate) fn open_path_snapshot(&self, shared: bool) -> MetaResult<Box<dyn PathReadSnapshot>> {
        Ok(Box::new(LocalPathSnapshot {
            txn: self.begin_read_txn()?,
            shared,
            progress: self.publication_progress.clone(),
        }))
    }
}

fn storage(error: redb::TableError) -> MetaError {
    MetaError::Storage(error.to_string())
}

impl PathReadSnapshot for LocalPathSnapshot {
    fn positions(&self) -> MetaResult<(u64, u64)> {
        RedbMetaEngine::local_outbound_ack_positions_from_read_txn(&self.txn)
    }

    fn progress(&self) -> Arc<crate::publication_progress::PublicationProgress> {
        self.progress.clone()
    }

    fn lifecycle(&self, ino: Ino) -> MetaResult<Option<InodeLifecycleRecord>> {
        let row = RedbMetaEngine::get_inode_lifecycle_from_read_txn(&self.txn, ino)?;
        // Last close drops the handle count before the guarded transaction.
        // An open unlink's provisional row is not terminal deletion evidence.
        if row
            .as_ref()
            .is_some_and(|r| r.state == InodeLifecycleState::DeletedBeforePublish)
            && self
                .txn
                .open_table(DEFERRED_DELETES_TABLE)
                .map_err(storage)?
                .get(ino)?
                .is_some()
        {
            return Ok(None);
        }
        Ok(row)
    }

    fn evidence(&self, ino: Ino, objects: bool) -> MetaResult<InodeSyncEvidence> {
        RedbMetaEngine::evidence_in_snapshot(&self.txn, ino, objects, self.shared)
    }

    fn visit_children(
        &self,
        parent: Ino,
        visit: &mut dyn FnMut(DirEntry) -> bool,
    ) -> MetaResult<()> {
        let txn = &self.txn;
        let current = txn.open_table(DENTRIES_TABLE).map_err(storage)?;
        let base = txn.open_table(BASE_DENTRIES_TABLE).map_err(storage)?;
        let tombstones = txn.open_table(DENTRY_TOMBSTONES_TABLE).map_err(storage)?;
        let current_inodes = txn.open_table(INODES_TABLE).map_err(storage)?;
        let base_inodes = txn.open_table(BASE_INODES_TABLE).map_err(storage)?;
        let inode_tombstones = txn.open_table(INODE_TOMBSTONES_TABLE).map_err(storage)?;
        let lifecycle = txn.open_table(INODE_LIFECYCLE_TABLE).map_err(storage)?;
        let graph = txn.open_table(REGULAR_FILE_BASE_TABLE).map_err(storage)?;
        let filter = RedbMetaEngine::remote_namespace_visibility_filter_enabled_in_read_txn(txn)?;
        let prefix = dentry_prefix(parent);
        // Probe by exact key as lookup does. Visit each key from just one table,
        // avoiding readdir's allocation of the entire parent before truncation.
        for (is_base, table) in [(false, &current), (true, &base)] {
            for row in table.range(prefix.as_slice()..)? {
                let (key, _) = row?;
                let key = key.value();
                if !key.starts_with(&prefix) {
                    break;
                }
                if is_base && current.get(key)?.is_some() {
                    continue;
                }
                let (entry, overlay) = RedbMetaEngine::lookup_merged_exact_key_from_opened_tables(
                    &base,
                    &current,
                    &tombstones,
                    key,
                )?;
                let Some(entry) = entry else { continue };
                if filter
                    && !overlay
                    && !RedbMetaEngine::remote_namespace_entry_visible_from_opened_tables(
                        &base_inodes,
                        &current_inodes,
                        &inode_tombstones,
                        &lifecycle,
                        &graph,
                        &entry,
                    )?
                {
                    continue;
                }
                let (_, name) = decode_dentry_key(key)?;
                if !visit(DirEntry {
                    name: name.to_vec(),
                    ino: entry.ino,
                    kind: entry.kind,
                }) {
                    return Ok(());
                }
            }
        }
        let scratch = txn.open_table(SCRATCH_DENTRIES).map_err(storage)?;
        let inodes = txn.open_table(SCRATCH_INODES).map_err(storage)?;
        for row in scratch.range(prefix.as_slice()..)? {
            let (key, ino) = row?;
            if !key.value().starts_with(&prefix) {
                break;
            }
            let (_, name) = decode_dentry_key(key.value())?;
            let attr = RedbMetaEngine::get_attr_from_opened_table(&inodes, ino.value())?
                .ok_or(MetaError::InodeNotFound(ino.value()))?;
            if !visit(DirEntry {
                name: name.to_vec(),
                ino: attr.ino,
                kind: attr.kind,
            }) {
                break;
            }
        }
        Ok(())
    }
}
