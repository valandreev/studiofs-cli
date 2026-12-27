use super::*;

enum Removal {
    Any,
    Matching(Ino),
    Dangling(Ino),
}

impl RedbMetaEngine {
    fn remove_namespace_entry(
        &self,
        parent: Ino,
        name: &[u8],
        condition: Removal,
    ) -> MetaResult<Option<DirEntryValue>> {
        let txn = self.begin_write_txn()?;
        // Removal and its event use the supplied key, so a folded sibling
        // must never satisfy the lookup.
        let entry = Self::lookup_merged_exact_in_write_txn(&txn, parent, name)?;
        let Some(entry) = entry else {
            txn.abort().map_err(|e| MetaError::Storage(e.to_string()))?;
            return Ok(None);
        };
        let eligible = match condition {
            Removal::Any => true,
            Removal::Matching(ino) => entry.ino == ino,
            Removal::Dangling(ino) => {
                entry.ino == ino && Self::inode_missing_in_write_txn(&txn, ino)?
            }
        };
        if !eligible {
            txn.abort().map_err(|e| MetaError::Storage(e.to_string()))?;
            return Ok(None);
        }
        Self::remove_dentry_overlay_in_txn(&txn, parent, name)?;
        Self::append_event_in_txn(
            &txn,
            &crate::events::MetaEvent::RemoveEntry {
                parent,
                name: name.to_vec(),
            },
        )?;
        txn.commit()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(Some(entry))
    }

    /// Returns dentry keys whose local state differs from the last imported base view.
    pub fn local_overlay_dentries(&self) -> MetaResult<HashSet<Vec<u8>>> {
        let txn = self.begin_read_txn()?;
        let current = txn
            .open_table(DENTRIES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let base = txn
            .open_table(BASE_DENTRIES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;

        let tombstones = txn
            .open_table(DENTRY_TOMBSTONES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Self::collect_overlay_dentries_from_tables(&current, &base, &tombstones)
    }

    pub(super) fn entry_bindings_in_snapshot(
        txn: &redb::ReadTransaction,
        ino: Ino,
    ) -> MetaResult<Vec<(Ino, Vec<u8>)>> {
        let prefix = dentry_by_inode_prefix(ino);
        let range_end = prefix_successor(&prefix);
        let mut bindings = Vec::new();
        // Base may still hold a binding the local overlay replaced; lookup rejects it.
        for index in [DENTRIES_BY_INODE_TABLE, BASE_DENTRIES_BY_INODE_TABLE] {
            let index = txn
                .open_table(index)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            let rows = match range_end.as_ref() {
                Some(end) => index.range(prefix.as_slice()..end.as_ref()),
                None => index.range(prefix.as_slice()..),
            }
            .map_err(|e| MetaError::Storage(e.to_string()))?;
            for row in rows {
                let (key, _) = row.map_err(|e| MetaError::Storage(e.to_string()))?;
                let (_, parent, name) = decode_dentry_by_inode_key(key.value())?;
                bindings.push((parent, name.to_vec()));
            }
        }
        bindings.sort_unstable();
        bindings.dedup();
        Ok(bindings)
    }

    /// Preserve the selected raw key when a diagnostic path used case fallback.
    /// Exact revalidation must never pick a different spelling after a rename.
    pub(super) fn lookup_in_read_snapshot(
        txn: &ReadTransaction,
        parent: Ino,
        name: &[u8],
        exact: bool,
        check_index_version: bool,
        on_folded: impl FnOnce(&[u8]),
    ) -> MetaResult<Option<DirEntryValue>> {
        let current = txn
            .open_table(DENTRIES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let base = txn
            .open_table(BASE_DENTRIES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let tombstones = txn
            .open_table(DENTRY_TOMBSTONES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let open_folded = || {
            // A writable database rebuilds its indexes on open; a read-only
            // snapshot artifact may predate them, so check its index version.
            if check_index_version && !Self::dentry_indexes_current_in_read_txn(txn)? {
                return Ok(None);
            }
            let current = txn
                .open_table(DENTRIES_BY_FOLDED_NAME_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            let base = txn
                .open_table(BASE_DENTRIES_BY_FOLDED_NAME_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            Ok(Some((current, base)))
        };
        let (entry, is_overlay) = if exact {
            let key = encode_dentry_key(parent, name);
            Self::lookup_merged_exact_key_from_opened_tables(&base, &current, &tombstones, &key)?
        } else {
            Self::lookup_merged_from_opened_tables(
                &base,
                &current,
                &tombstones,
                open_folded,
                parent,
                name,
                on_folded,
            )?
        };
        let visible = match entry {
            Some(entry)
                if is_overlay
                    || entry.kind != FileType::RegularFile
                    || !Self::remote_namespace_visibility_filter_enabled_in_read_txn(txn)? =>
            {
                Some(entry)
            }
            Some(entry) => {
                #[cfg(test)]
                super::tests::VISIBILITY_TABLE_OPENS.with(|count| count.set(count.get() + 5));
                let current_inodes = txn
                    .open_table(INODES_TABLE)
                    .map_err(|e| MetaError::Storage(e.to_string()))?;
                let base_inodes = txn
                    .open_table(BASE_INODES_TABLE)
                    .map_err(|e| MetaError::Storage(e.to_string()))?;
                let inode_tombstones = txn
                    .open_table(INODE_TOMBSTONES_TABLE)
                    .map_err(|e| MetaError::Storage(e.to_string()))?;
                let inode_lifecycle = txn
                    .open_table(INODE_LIFECYCLE_TABLE)
                    .map_err(|e| MetaError::Storage(e.to_string()))?;
                let base_regular_file = txn
                    .open_table(REGULAR_FILE_BASE_TABLE)
                    .map_err(|e| MetaError::Storage(e.to_string()))?;
                Self::remote_namespace_entry_visible_from_opened_tables(
                    &base_inodes,
                    &current_inodes,
                    &inode_tombstones,
                    &inode_lifecycle,
                    &base_regular_file,
                    &entry,
                )?
                .then_some(entry)
            }
            None => None,
        };

        Ok(visible)
    }
}

impl MetaNamespace for RedbMetaEngine {
    fn entry_bindings_for_inode(&self, ino: Ino) -> MetaResult<Vec<(Ino, Vec<u8>)>> {
        Self::entry_bindings_in_snapshot(&self.begin_read_txn()?, ino)
    }

    fn has_authoritative_binding(&self, ino: Ino) -> MetaResult<bool> {
        let txn = self.begin_read_txn()?;
        let base = txn
            .open_table(BASE_DENTRIES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let current = txn
            .open_table(DENTRIES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let tombstones = txn
            .open_table(DENTRY_TOMBSTONES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        for (parent, name) in Self::entry_bindings_in_snapshot(&txn, ino)? {
            let key = encode_dentry_key(parent, &name);
            if Self::lookup_merged_exact_key_from_opened_tables(&base, &current, &tombstones, &key)?
                .0
                .is_some_and(|entry| entry.ino == ino)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn lookup(&self, parent: Ino, name: &[u8]) -> MetaResult<DirEntryValue> {
        let txn = self.begin_read_txn()?;
        let visible = Self::lookup_in_read_snapshot(
            &txn,
            parent,
            name,
            false,
            self.read_only_db.is_some(),
            |_| {},
        )?;
        visible.ok_or_else(|| MetaError::EntryNotFound {
            parent,
            name: String::from_utf8_lossy(name).into_owned(),
        })
    }

    fn readdir(&self, parent: Ino) -> MetaResult<Vec<DirEntry>> {
        let txn = self.begin_read_txn()?;
        let current = txn
            .open_table(DENTRIES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let base = txn
            .open_table(BASE_DENTRIES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let tombstones = txn
            .open_table(DENTRY_TOMBSTONES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let current_inodes = txn
            .open_table(INODES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let base_inodes = txn
            .open_table(BASE_INODES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let inode_tombstones = txn
            .open_table(INODE_TOMBSTONES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let inode_lifecycle = txn
            .open_table(INODE_LIFECYCLE_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let base_regular_file = txn
            .open_table(REGULAR_FILE_BASE_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let remote_filter_enabled =
            Self::remote_namespace_visibility_filter_enabled_in_read_txn(&txn)?;
        let overlay_dentries = Self::collect_parent_overlay_dentries_from_tables(
            &current,
            &base,
            &tombstones,
            parent,
        )?;

        let merged = Self::readdir_merged_from_opened_tables(
            &base,
            &current,
            &tombstones,
            parent,
            &overlay_dentries,
        )?;
        let mut visible = Vec::with_capacity(merged.len());
        for entry in merged {
            let key = encode_dentry_key(parent, &entry.name);
            if !remote_filter_enabled
                || overlay_dentries.contains(&key)
                || Self::remote_namespace_entry_visible_from_opened_tables(
                    &base_inodes,
                    &current_inodes,
                    &inode_tombstones,
                    &inode_lifecycle,
                    &base_regular_file,
                    &DirEntryValue {
                        ino: entry.ino,
                        kind: entry.kind,
                    },
                )?
            {
                visible.push(entry);
            }
        }
        Ok(visible)
    }

    fn add_entry(&self, parent: Ino, name: &[u8], entry: &DirEntryValue) -> MetaResult<()> {
        let txn = self.begin_write_txn()?;
        if Self::lookup_merged_in_write_txn(&txn, parent, name)?.is_some() {
            txn.abort().map_err(|e| MetaError::Storage(e.to_string()))?;
            return Err(MetaError::EntryExists {
                parent,
                name: String::from_utf8_lossy(name).into_owned(),
            });
        }

        {
            Self::set_dentry_in_txn(&txn, parent, name, entry)?;

            Self::append_event_in_txn(
                &txn,
                &crate::events::MetaEvent::AddEntry {
                    parent,
                    name: name.to_vec(),
                    entry: entry.clone(),
                },
            )?;
        }
        txn.commit()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(())
    }

    fn remove_entry(&self, parent: Ino, name: &[u8]) -> MetaResult<DirEntryValue> {
        self.remove_namespace_entry(parent, name, Removal::Any)?
            .ok_or_else(|| MetaError::EntryNotFound {
                parent,
                name: String::from_utf8_lossy(name).into_owned(),
            })
    }

    fn remove_entry_if_matches(
        &self,
        parent: Ino,
        name: &[u8],
        expected_ino: Ino,
    ) -> MetaResult<Option<DirEntryValue>> {
        self.remove_namespace_entry(parent, name, Removal::Matching(expected_ino))
    }

    fn remove_dangling_entry_if_matches(
        &self,
        parent: Ino,
        name: &[u8],
        expected_ino: Ino,
    ) -> MetaResult<Option<DirEntryValue>> {
        self.remove_namespace_entry(parent, name, Removal::Dangling(expected_ino))
    }
}
