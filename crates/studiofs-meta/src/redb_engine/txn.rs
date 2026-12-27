use super::*;

/// A case-folded dentry index opened for writing.
type FoldedDentryIndex<'txn> = redb::Table<'txn, &'static [u8], u8>;

impl RedbMetaEngine {
    /// Enable or disable filtering that hides remote-only namespace rows locally.
    pub fn set_remote_namespace_visibility_filter(&self, enabled: bool) -> MetaResult<()> {
        let txn = self.begin_write_txn()?;
        Self::set_remote_namespace_visibility_filter_in_txn(&txn, enabled)?;
        txn.commit()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn remote_namespace_visibility_filter_enabled(&self) -> MetaResult<bool> {
        Self::remote_namespace_visibility_filter_enabled_in_read_txn(&self.begin_read_txn()?)
    }

    pub(super) fn remote_namespace_visibility_filter_enabled_in_read_txn(
        txn: &redb::ReadTransaction,
    ) -> MetaResult<bool> {
        #[cfg(test)]
        super::tests::VISIBILITY_SETTINGS_READS.with(|count| count.set(count.get() + 1));
        let settings = txn
            .open_table(SETTINGS_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(settings
            .get(REMOTE_NAMESPACE_VISIBILITY_FILTER_SETTING)?
            .is_some())
    }

    /// Whether the dentry secondary indexes match the current index version.
    pub(super) fn dentry_indexes_current_in_read_txn(
        txn: &redb::ReadTransaction,
    ) -> MetaResult<bool> {
        let settings = txn
            .open_table(SETTINGS_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(settings
            .get(DENTRY_BY_INODE_INDEX_VERSION_SETTING)?
            .is_some_and(|version| version.value() == CURRENT_DENTRY_BY_INODE_INDEX_VERSION))
    }

    pub(super) fn remote_namespace_visibility_filter_enabled_in_write_txn(
        txn: &redb::WriteTransaction,
    ) -> MetaResult<bool> {
        #[cfg(test)]
        super::tests::VISIBILITY_SETTINGS_READS.with(|count| count.set(count.get() + 1));
        let settings = txn
            .open_table(SETTINGS_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(settings
            .get(REMOTE_NAMESPACE_VISIBILITY_FILTER_SETTING)?
            .is_some())
    }

    pub(super) fn set_remote_namespace_visibility_filter_in_txn(
        txn: &redb::WriteTransaction,
        enabled: bool,
    ) -> MetaResult<()> {
        let mut settings = txn
            .open_table(SETTINGS_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        if enabled {
            let enabled_value = [1_u8];
            settings.insert(
                REMOTE_NAMESPACE_VISIBILITY_FILTER_SETTING,
                enabled_value.as_slice(),
            )?;
        } else {
            settings.remove(REMOTE_NAMESPACE_VISIBILITY_FILTER_SETTING)?;
        }
        Ok(())
    }

    pub(super) fn regular_file_remote_visible_without_published_base(attr: &InodeAttr) -> bool {
        attr.size == 0 && attr.upload_state == UploadState::Updating
            || attr.committed_size > 0
            || attr.committed_content_epoch > 0
    }

    pub(super) fn ensure_dentry_by_inode_indexes(&self) -> MetaResult<()> {
        let txn = self.begin_write_txn()?;

        let current_version = {
            let settings = txn
                .open_table(SETTINGS_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            settings
                .get(DENTRY_BY_INODE_INDEX_VERSION_SETTING)?
                .map(|value| value.value().to_vec())
        };

        if current_version.as_deref() != Some(CURRENT_DENTRY_BY_INODE_INDEX_VERSION) {
            Self::rebuild_dentry_index_in_txn(&txn, SERVING_DENTRY_TABLES)?;
            Self::rebuild_dentry_index_in_txn(&txn, BASE_DENTRY_TABLES)?;
            let mut settings = txn
                .open_table(SETTINGS_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            settings.insert(
                DENTRY_BY_INODE_INDEX_VERSION_SETTING,
                CURRENT_DENTRY_BY_INODE_INDEX_VERSION,
            )?;
        }

        txn.commit()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(())
    }

    fn inode_has_local_lifecycle_from_opened_table<T>(table: &T, ino: Ino) -> MetaResult<bool>
    where
        T: ReadableTable<u64, &'static [u8]>,
    {
        Ok(table.get(ino)?.is_some())
    }

    /// Case-insensitive name equality for the legacy directory scan;
    /// [`fold_dentry_name`] must agree with it.
    pub(super) fn names_equal_case_insensitive(
        left: &[u8],
        right: &[u8],
        right_lower: &mut Option<String>,
    ) -> bool {
        if left.eq_ignore_ascii_case(right) {
            return true;
        }

        if left.is_ascii() && right.is_ascii() {
            return false;
        }

        let right_lower =
            right_lower.get_or_insert_with(|| String::from_utf8_lossy(right).to_lowercase());
        if left.is_ascii() {
            return left.eq_ignore_ascii_case(right_lower.as_bytes());
        }

        String::from_utf8_lossy(left).to_lowercase() == right_lower.as_str()
    }

    /// Look up exactly `(parent, name)`, without the case-insensitive fallback.
    ///
    /// Mirror maintenance acts on the exact keys carried by events; the
    /// parent-scoped fallback is foreground lookup semantics and costs a scan
    /// of the whole directory on every miss.
    pub(super) fn lookup_exact_in_opened_dentry_table<T>(
        table: &T,
        parent: Ino,
        name: &[u8],
    ) -> MetaResult<Option<DirEntryValue>>
    where
        T: ReadableTable<&'static [u8], &'static [u8]>,
    {
        let key = encode_dentry_key(parent, name);
        table
            .get(key.as_slice())
            .map_err(|e| MetaError::Storage(e.to_string()))?
            .map(|entry| decode(entry.value()))
            .transpose()
    }

    pub(super) fn readdir_from_opened_dentry_table<T>(
        table: &T,
        parent: Ino,
    ) -> MetaResult<Vec<DirEntry>>
    where
        T: ReadableTable<&'static [u8], &'static [u8]>,
    {
        let prefix = dentry_prefix(parent);
        let mut entries = Vec::new();
        let range_end = prefix_successor(&prefix);
        let iter = match range_end.as_ref() {
            Some(end) => table.range(prefix.as_slice()..end.as_ref()),
            None => table.range(prefix.as_slice()..),
        }
        .map_err(|e| MetaError::Storage(e.to_string()))?;

        for result in iter {
            let (key, value) = result.map_err(|e| MetaError::Storage(e.to_string()))?;
            let key_bytes = key.value();
            let (decoded_parent, name) = decode_dentry_key(key_bytes)?;
            if decoded_parent != parent {
                break;
            }
            let entry_val: DirEntryValue = decode(value.value())?;
            entries.push(DirEntry {
                name: name.to_vec(),
                ino: entry_val.ino,
                kind: entry_val.kind,
            });
        }

        Ok(entries)
    }

    pub(super) fn collect_overlay_dentries_from_tables<TCurrent, TBase, TTombstones>(
        current: &TCurrent,
        base: &TBase,
        tombstones: &TTombstones,
    ) -> MetaResult<HashSet<Vec<u8>>>
    where
        TCurrent: ReadableTable<&'static [u8], &'static [u8]>,
        TBase: ReadableTable<&'static [u8], &'static [u8]>,
        TTombstones: ReadableTable<&'static [u8], u8>,
    {
        #[cfg(test)]
        super::tests::OVERLAY_DENTRY_SCANS.with(|count| count.set(count.get() + 1));
        let mut overlay = HashSet::new();

        for row in current
            .iter()
            .map_err(|e| MetaError::Storage(e.to_string()))?
        {
            let (key, value) = row.map_err(|e| MetaError::Storage(e.to_string()))?;
            let key_bytes = key.value().to_vec();
            match base.get(key_bytes.as_slice())? {
                Some(base_value) if base_value.value() == value.value() => {}
                _ => {
                    overlay.insert(key_bytes);
                }
            }
        }

        for row in tombstones
            .iter()
            .map_err(|e| MetaError::Storage(e.to_string()))?
        {
            let (key, _value) = row.map_err(|e| MetaError::Storage(e.to_string()))?;
            overlay.insert(key.value().to_vec());
        }

        Ok(overlay)
    }

    /// Collects overlay dentry keys under `parent` only, so a listing costs
    /// O(entries in this directory) rather than O(dentries in the volume).
    pub(super) fn collect_parent_overlay_dentries_from_tables<TCurrent, TBase, TTombstones>(
        current: &TCurrent,
        base: &TBase,
        tombstones: &TTombstones,
        parent: Ino,
    ) -> MetaResult<HashSet<Vec<u8>>>
    where
        TCurrent: ReadableTable<&'static [u8], &'static [u8]>,
        TBase: ReadableTable<&'static [u8], &'static [u8]>,
        TTombstones: ReadableTable<&'static [u8], u8>,
    {
        #[cfg(test)]
        super::tests::PARENT_OVERLAY_DENTRY_ROWS.with(|count| count.set(0));
        let mut overlay = HashSet::new();
        let prefix = dentry_prefix(parent);
        let end = prefix_successor(&prefix);

        let current_rows = match end.as_ref() {
            Some(end) => current.range(prefix.as_slice()..end.as_ref()),
            None => current.range(prefix.as_slice()..),
        }
        .map_err(|e| MetaError::Storage(e.to_string()))?;
        for row in current_rows {
            let (key, value) = row.map_err(|e| MetaError::Storage(e.to_string()))?;
            #[cfg(test)]
            super::tests::PARENT_OVERLAY_DENTRY_ROWS.with(|count| count.set(count.get() + 1));
            let key_bytes = key.value();
            match base.get(key_bytes)? {
                Some(base_value) if base_value.value() == value.value() => {}
                _ => {
                    overlay.insert(key_bytes.to_vec());
                }
            }
        }

        let tombstone_rows = match end.as_ref() {
            Some(end) => tombstones.range(prefix.as_slice()..end.as_ref()),
            None => tombstones.range(prefix.as_slice()..),
        }
        .map_err(|e| MetaError::Storage(e.to_string()))?;
        for row in tombstone_rows {
            let (key, _value) = row.map_err(|e| MetaError::Storage(e.to_string()))?;
            #[cfg(test)]
            super::tests::PARENT_OVERLAY_DENTRY_ROWS.with(|count| count.set(count.get() + 1));
            overlay.insert(key.value().to_vec());
        }

        Ok(overlay)
    }

    // The boolean records exact-key local authority for remote visibility filtering.
    pub(super) fn lookup_merged_exact_key_from_opened_tables<TBase, TCurrent, TTombstones>(
        base: &TBase,
        current: &TCurrent,
        tombstones: &TTombstones,
        key: &[u8],
    ) -> MetaResult<(Option<DirEntryValue>, bool)>
    where
        TBase: ReadableTable<&'static [u8], &'static [u8]>,
        TCurrent: ReadableTable<&'static [u8], &'static [u8]>,
        TTombstones: ReadableTable<&'static [u8], u8>,
    {
        if tombstones.get(key)?.is_some() {
            return Ok((None, true));
        }

        let current_value = current.get(key)?;
        let base_value = base.get(key)?;
        if let Some(value) = current_value.as_ref()
            && base_value
                .as_ref()
                .is_none_or(|base| base.value() != value.value())
        {
            return Ok((Some(decode(value.value())?), true));
        }
        if let Some(value) = base_value {
            return Ok((Some(decode(value.value())?), false));
        }

        Ok((None, false))
    }

    /// Merged lookup with the case-insensitive fallback.
    ///
    /// `open_folded` opens the serving and base case-folded indexes; it runs only
    /// after an exact-key miss, so a hit pays no extra table opens and a miss
    /// visits only the stored names that fold to `name`. `None` means the
    /// indexes are not current, and the lookup scans the directory instead.
    pub(super) fn lookup_merged_from_opened_tables<
        TBase,
        TCurrent,
        TTombstones,
        TCurrentFolded,
        TBaseFolded,
        F,
    >(
        base: &TBase,
        current: &TCurrent,
        tombstones: &TTombstones,
        open_folded: F,
        parent: Ino,
        name: &[u8],
        on_folded: impl FnOnce(&[u8]),
    ) -> MetaResult<(Option<DirEntryValue>, bool)>
    where
        TBase: ReadableTable<&'static [u8], &'static [u8]>,
        TCurrent: ReadableTable<&'static [u8], &'static [u8]>,
        TTombstones: ReadableTable<&'static [u8], u8>,
        TCurrentFolded: ReadableTable<&'static [u8], u8>,
        TBaseFolded: ReadableTable<&'static [u8], u8>,
        F: FnOnce() -> MetaResult<Option<(TCurrentFolded, TBaseFolded)>>,
    {
        let key = encode_dentry_key(parent, name);
        let exact =
            Self::lookup_merged_exact_key_from_opened_tables(base, current, tombstones, &key)?;
        if exact.0.is_some() || exact.1 {
            return Ok(exact);
        }

        #[cfg(test)]
        super::tests::CASE_FALLBACK_MERGED_SCANS.with(|count| count.set(count.get() + 1));
        let Some((current_folded, base_folded)) = open_folded()? else {
            return Self::lookup_merged_by_directory_scan(
                base, current, tombstones, parent, name, on_folded,
            );
        };
        let prefix = folded_dentry_prefix(parent, name)?;
        let current_rows = current_folded
            .range(prefix.as_slice()..)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let base_rows = base_folded
            .range(prefix.as_slice()..)
            .map_err(|e| MetaError::Storage(e.to_string()))?;

        // Serving candidates come before base ones, each in stored-name order, as
        // a directory scan would visit them. Each candidate resolves by its stored
        // key so tombstones, equality, and local authority follow exact lookup.
        for rows in [current_rows, base_rows] {
            for row in rows {
                let (folded_key, _) = row.map_err(|e| MetaError::Storage(e.to_string()))?;
                let Some(stored_name) = folded_key.value().strip_prefix(prefix.as_slice()) else {
                    break;
                };
                #[cfg(test)]
                super::tests::FOLDED_DENTRY_INDEX_ROWS.with(|count| count.set(count.get() + 1));
                let stored_key = encode_dentry_key(parent, stored_name);
                let resolved = Self::lookup_merged_exact_key_from_opened_tables(
                    base,
                    current,
                    tombstones,
                    &stored_key,
                )?;
                if resolved.0.is_some() {
                    on_folded(stored_name);
                    return Ok(resolved);
                }
            }
        }
        Ok((None, false))
    }

    /// Case-insensitive fallback for a read-only database whose folded indexes
    /// are missing or predate the current index version: scans the parent in
    /// the serving and base tables, as lookups did before those indexes.
    fn lookup_merged_by_directory_scan<TBase, TCurrent, TTombstones>(
        base: &TBase,
        current: &TCurrent,
        tombstones: &TTombstones,
        parent: Ino,
        name: &[u8],
        on_folded: impl FnOnce(&[u8]),
    ) -> MetaResult<(Option<DirEntryValue>, bool)>
    where
        TBase: ReadableTable<&'static [u8], &'static [u8]>,
        TCurrent: ReadableTable<&'static [u8], &'static [u8]>,
        TTombstones: ReadableTable<&'static [u8], u8>,
    {
        let mut name_lower = None;
        let prefix = dentry_prefix(parent);
        let end = prefix_successor(&prefix);
        let current_rows = match end.as_ref() {
            Some(end) => current.range(prefix.as_slice()..end.as_ref()),
            None => current.range(prefix.as_slice()..),
        }
        .map_err(|e| MetaError::Storage(e.to_string()))?;
        let base_rows = match end.as_ref() {
            Some(end) => base.range(prefix.as_slice()..end.as_ref()),
            None => base.range(prefix.as_slice()..),
        }
        .map_err(|e| MetaError::Storage(e.to_string()))?;

        for row in current_rows.chain(base_rows) {
            let (key, _) = row.map_err(|e| MetaError::Storage(e.to_string()))?;
            let (stored_parent, stored_name) = decode_dentry_key(key.value())?;
            if stored_parent == parent
                && Self::names_equal_case_insensitive(stored_name, name, &mut name_lower)
            {
                let resolved = Self::lookup_merged_exact_key_from_opened_tables(
                    base,
                    current,
                    tombstones,
                    key.value(),
                )?;
                if resolved.0.is_some() {
                    on_folded(stored_name);
                    return Ok(resolved);
                }
            }
        }
        Ok((None, false))
    }

    pub(super) fn regular_file_has_published_base_from_opened_table<T>(
        table: &T,
        ino: Ino,
    ) -> MetaResult<bool>
    where
        T: ReadableTable<&'static [u8], &'static [u8]>,
    {
        let prefix = regular_file_chunk_prefix(ino);
        let range_end = prefix_successor(&prefix);
        let rows = match range_end.as_ref() {
            Some(end) => table.range(prefix.as_ref()..end.as_ref()),
            None => table.range(prefix.as_ref()..),
        }
        .map_err(|e| MetaError::Storage(e.to_string()))?;
        for row in rows {
            let (key, value) = row.map_err(|e| MetaError::Storage(e.to_string()))?;
            if !key.value().starts_with(prefix.as_ref()) {
                break;
            }

            let chunk_state: RegularFileChunkState = decode(value.value())?;
            if chunk_state.slices.values().any(|slice| {
                slice.payload_state == PayloadRefState::Published && slice.payload.is_some()
            }) {
                return Ok(true);
            }
        }

        Ok(false)
    }

    pub(super) fn remote_namespace_entry_visible_from_opened_tables<
        TBaseInodes,
        TCurrentInodes,
        TTombstones,
        TLifecycle,
        TBaseChunks,
    >(
        base_inodes: &TBaseInodes,
        current_inodes: &TCurrentInodes,
        inode_tombstones: &TTombstones,
        inode_lifecycle: &TLifecycle,
        base_regular_file: &TBaseChunks,
        entry: &DirEntryValue,
    ) -> MetaResult<bool>
    where
        TBaseInodes: ReadableTable<u64, &'static [u8]>,
        TCurrentInodes: ReadableTable<u64, &'static [u8]>,
        TTombstones: ReadableTable<u64, u8>,
        TLifecycle: ReadableTable<u64, &'static [u8]>,
        TBaseChunks: ReadableTable<&'static [u8], &'static [u8]>,
    {
        if entry.kind != FileType::RegularFile {
            return Ok(true);
        }

        let attr = match Self::resolve_attr_from_opened_tables(
            base_inodes,
            current_inodes,
            inode_tombstones,
            entry.ino,
            true,
        ) {
            Ok(attr) => attr,
            Err(MetaError::InodeNotFound(_)) => return Ok(false),
            Err(err) => return Err(err),
        };

        if Self::inode_has_local_lifecycle_from_opened_table(inode_lifecycle, entry.ino)? {
            return Ok(true);
        }

        let visible_in_remote_namespace =
            Self::regular_file_remote_visible_without_published_base(&attr)
                || Self::regular_file_has_published_base_from_opened_table(
                    base_regular_file,
                    entry.ino,
                )?;
        Ok(visible_in_remote_namespace)
    }

    pub(super) fn readdir_merged_from_opened_tables<TBase, TCurrent, TTombstones>(
        base: &TBase,
        current: &TCurrent,
        tombstones: &TTombstones,
        parent: Ino,
        overlay_dentries: &HashSet<Vec<u8>>,
    ) -> MetaResult<Vec<DirEntry>>
    where
        TBase: ReadableTable<&'static [u8], &'static [u8]>,
        TCurrent: ReadableTable<&'static [u8], &'static [u8]>,
        TTombstones: ReadableTable<&'static [u8], u8>,
    {
        let mut merged = std::collections::BTreeMap::<Vec<u8>, DirEntry>::new();
        for entry in Self::readdir_from_opened_dentry_table(base, parent)? {
            merged.insert(entry.name.clone(), entry);
        }

        let prefix = dentry_prefix(parent);
        let range_end = prefix_successor(&prefix);
        let rows = match range_end.as_ref() {
            Some(end) => tombstones.range(prefix.as_slice()..end.as_ref()),
            None => tombstones.range(prefix.as_slice()..),
        }
        .map_err(|e| MetaError::Storage(e.to_string()))?;
        for row in rows {
            let (key, _value) = row.map_err(|e| MetaError::Storage(e.to_string()))?;
            let (decoded_parent, name) = decode_dentry_key(key.value())?;
            if decoded_parent != parent {
                break;
            }
            merged.remove(name);
        }

        for entry in Self::readdir_from_opened_dentry_table(current, parent)? {
            let key = encode_dentry_key(parent, &entry.name);
            if overlay_dentries.contains(&key) {
                merged.insert(entry.name.clone(), entry);
            }
        }

        let base_names: std::collections::HashSet<Vec<u8>> =
            Self::readdir_from_opened_dentry_table(base, parent)?
                .into_iter()
                .map(|entry| entry.name)
                .collect();
        for key in overlay_dentries {
            let (overlay_parent, overlay_name) = decode_dentry_key(key)?;
            if overlay_parent != parent {
                continue;
            }
            if !base_names.contains(overlay_name)
                && let Some(entry) =
                    Self::lookup_exact_in_opened_dentry_table(current, parent, overlay_name)?
            {
                merged.insert(
                    overlay_name.to_vec(),
                    DirEntry {
                        name: overlay_name.to_vec(),
                        ino: entry.ino,
                        kind: entry.kind,
                    },
                );
            }
            if base_names.contains(overlay_name)
                && Self::lookup_exact_in_opened_dentry_table(current, parent, overlay_name)?
                    .is_none()
            {
                merged.remove(overlay_name);
            }
        }

        Ok(merged.into_values().collect())
    }

    pub(super) fn get_attr_from_opened_table<T>(
        table: &T,
        ino: Ino,
    ) -> MetaResult<Option<InodeAttr>>
    where
        T: ReadableTable<u64, &'static [u8]>,
    {
        table
            .get(ino)?
            .map(|entry| decode(entry.value()))
            .transpose()
    }

    pub(super) fn collect_overlay_inode_attrs_from_tables<TCurrent, TBase, TTombstones>(
        current: &TCurrent,
        base: &TBase,
        tombstones: &TTombstones,
    ) -> MetaResult<HashSet<Ino>>
    where
        TCurrent: ReadableTable<u64, &'static [u8]>,
        TBase: ReadableTable<u64, &'static [u8]>,
        TTombstones: ReadableTable<u64, u8>,
    {
        let mut overlay = HashSet::new();

        for row in current
            .iter()
            .map_err(|e| MetaError::Storage(e.to_string()))?
        {
            let (ino, current_bytes) = row.map_err(|e| MetaError::Storage(e.to_string()))?;
            let ino = ino.value();
            match base.get(ino)? {
                Some(base_bytes) if base_bytes.value() == current_bytes.value() => {}
                _ => {
                    overlay.insert(ino);
                }
            }
        }

        for row in tombstones
            .iter()
            .map_err(|e| MetaError::Storage(e.to_string()))?
        {
            let (ino, _) = row.map_err(|e| MetaError::Storage(e.to_string()))?;
            overlay.insert(ino.value());
        }

        Ok(overlay)
    }

    pub(super) fn resolve_attr_from_opened_tables<TBase, TCurrent, TTombstones>(
        base: &TBase,
        current: &TCurrent,
        tombstones: &TTombstones,
        ino: Ino,
        prefer_current: bool,
    ) -> MetaResult<InodeAttr>
    where
        TBase: ReadableTable<u64, &'static [u8]>,
        TCurrent: ReadableTable<u64, &'static [u8]>,
        TTombstones: ReadableTable<u64, u8>,
    {
        if tombstones.get(ino)?.is_some() {
            return Err(MetaError::InodeNotFound(ino));
        }

        let load_current = || Self::get_attr_from_opened_table(current, ino);
        let load_base = || Self::get_attr_from_opened_table(base, ino);

        if prefer_current {
            if let Some(attr) = load_current()? {
                return Ok(attr);
            }
            if let Some(attr) = load_base()? {
                return Ok(attr);
            }
        } else {
            if let Some(attr) = load_base()? {
                return Ok(attr);
            }
            if let Some(attr) = load_current()? {
                return Ok(attr);
            }
        }

        Err(MetaError::InodeNotFound(ino))
    }

    pub(super) fn resolve_attr_from_opened_values(
        base: Option<&[u8]>,
        current: Option<&[u8]>,
        ino: Ino,
        prefer_current: bool,
    ) -> MetaResult<InodeAttr> {
        let encoded = if prefer_current {
            current.or(base)
        } else {
            base.or(current)
        };
        encoded
            .map(decode)
            .transpose()?
            .ok_or(MetaError::InodeNotFound(ino))
    }

    /// Looks up `(parent, name)` in one dentry table, falling back to a
    /// case-insensitive match through that table's case-folded index.
    pub(super) fn lookup_in_write_table(
        txn: &redb::WriteTransaction,
        tables: DentryTables,
        parent: Ino,
        name: &[u8],
    ) -> MetaResult<Option<DirEntryValue>> {
        let table = txn
            .open_table(tables.dentries)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        if let Some(entry) = Self::lookup_exact_in_opened_dentry_table(&table, parent, name)? {
            return Ok(Some(entry));
        }

        #[cfg(test)]
        super::tests::CASE_FALLBACK_DENTRY_SCANS.with(|count| count.set(count.get() + 1));
        let folded = txn
            .open_table(tables.by_folded_name)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let prefix = folded_dentry_prefix(parent, name)?;
        for row in folded
            .range(prefix.as_slice()..)
            .map_err(|e| MetaError::Storage(e.to_string()))?
        {
            let (folded_key, _) = row.map_err(|e| MetaError::Storage(e.to_string()))?;
            let Some(stored_name) = folded_key.value().strip_prefix(prefix.as_slice()) else {
                break;
            };
            #[cfg(test)]
            super::tests::FOLDED_DENTRY_INDEX_ROWS.with(|count| count.set(count.get() + 1));
            if let Some(entry) =
                Self::lookup_exact_in_opened_dentry_table(&table, parent, stored_name)?
            {
                return Ok(Some(entry));
            }
        }
        Ok(None)
    }

    /// Exact-key form of [`Self::lookup_in_write_table`] for mirror maintenance.
    pub(super) fn lookup_exact_in_write_table(
        txn: &redb::WriteTransaction,
        table_def: TableDefinition<&[u8], &[u8]>,
        parent: Ino,
        name: &[u8],
    ) -> MetaResult<Option<DirEntryValue>> {
        let table = txn
            .open_table(table_def)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Self::lookup_exact_in_opened_dentry_table(&table, parent, name)
    }

    pub(super) fn get_attr_from_write_table(
        txn: &redb::WriteTransaction,
        table_def: TableDefinition<u64, &[u8]>,
        ino: Ino,
    ) -> MetaResult<Option<InodeAttr>> {
        let table = txn
            .open_table(table_def)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Self::get_attr_from_opened_table(&table, ino)
    }

    pub(super) fn append_event_in_txn(
        txn: &redb::WriteTransaction,
        event: &crate::events::MetaEvent,
    ) -> MetaResult<()> {
        Self::append_event_returning_seq_in_txn(txn, event).map(|_| ())
    }

    pub(super) fn append_event_returning_seq_in_txn(
        txn: &redb::WriteTransaction,
        event: &crate::events::MetaEvent,
    ) -> MetaResult<u64> {
        let mut counters = txn
            .open_table(COUNTERS_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;

        // Get the next sequence ID for the event log
        let seq_id = match counters.get(crate::schema::counters::NEXT_EVENT_SEQ)? {
            Some(v) => v.value(),
            None => 1,
        };
        let next_seq_id = seq_id
            .checked_add(1)
            .ok_or_else(|| MetaError::Storage("event sequence allocation overflow".to_string()))?;
        counters.insert(crate::schema::counters::NEXT_EVENT_SEQ, next_seq_id)?;

        // Encode and insert the event
        let mut events = txn
            .open_table(EVENT_LOG_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let data = crate::events::encode_event(event)?;
        events.insert(seq_id, data.as_slice())?;

        Ok(seq_id)
    }

    fn open_folded_dentry_indexes_in_write_txn(
        txn: &redb::WriteTransaction,
    ) -> MetaResult<(FoldedDentryIndex<'_>, FoldedDentryIndex<'_>)> {
        let current = txn
            .open_table(DENTRIES_BY_FOLDED_NAME_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let base = txn
            .open_table(BASE_DENTRIES_BY_FOLDED_NAME_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok((current, base))
    }

    pub(crate) fn lookup_merged_in_write_txn(
        txn: &redb::WriteTransaction,
        parent: Ino,
        name: &[u8],
    ) -> MetaResult<Option<DirEntryValue>> {
        Self::lookup_merged_in_write_txn_with(txn, parent, name, false)
    }

    /// Exact-key form of [`Self::lookup_merged_in_write_txn`] for keys taken
    /// from replayed events, where a case-insensitive sibling is not the entry.
    pub(crate) fn lookup_merged_exact_in_write_txn(
        txn: &redb::WriteTransaction,
        parent: Ino,
        name: &[u8],
    ) -> MetaResult<Option<DirEntryValue>> {
        Self::lookup_merged_in_write_txn_with(txn, parent, name, true)
    }

    fn lookup_merged_in_write_txn_with(
        txn: &redb::WriteTransaction,
        parent: Ino,
        name: &[u8],
        exact: bool,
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
        let (entry, is_overlay) = if exact {
            let key = encode_dentry_key(parent, name);
            Self::lookup_merged_exact_key_from_opened_tables(&base, &current, &tombstones, &key)?
        } else {
            Self::lookup_merged_from_opened_tables(
                &base,
                &current,
                &tombstones,
                || Self::open_folded_dentry_indexes_in_write_txn(txn).map(Some),
                parent,
                name,
                |_| {},
            )?
        };
        let Some(entry) = entry else {
            return Ok(None);
        };
        if is_overlay
            || entry.kind != FileType::RegularFile
            || !Self::remote_namespace_visibility_filter_enabled_in_write_txn(txn)?
        {
            return Ok(Some(entry));
        }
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
        Ok(Self::remote_namespace_entry_visible_from_opened_tables(
            &base_inodes,
            &current_inodes,
            &inode_tombstones,
            &inode_lifecycle,
            &base_regular_file,
            &entry,
        )?
        .then_some(entry))
    }

    pub(crate) fn get_attr_merged_in_write_txn(
        txn: &redb::WriteTransaction,
        ino: Ino,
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

        Self::resolve_attr_from_opened_tables(&base, &current, &tombstones, ino, true)
    }

    /// Unfiltered merged children of `parent` and its overlay dentry keys.
    pub(super) fn merged_children_in_write_txn(
        txn: &redb::WriteTransaction,
        parent: Ino,
    ) -> MetaResult<(Vec<DirEntry>, HashSet<Vec<u8>>)> {
        let current = txn
            .open_table(DENTRIES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let base = txn
            .open_table(BASE_DENTRIES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let tombstones = txn
            .open_table(DENTRY_TOMBSTONES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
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
        Ok((merged, overlay_dentries))
    }

    #[cfg(test)]
    pub(super) fn readdir_merged_in_write_txn(
        txn: &redb::WriteTransaction,
        parent: Ino,
    ) -> MetaResult<Vec<DirEntry>> {
        let (merged, overlay_dentries) = Self::merged_children_in_write_txn(txn, parent)?;
        if !Self::remote_namespace_visibility_filter_enabled_in_write_txn(txn)? {
            return Ok(merged);
        }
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
        let mut visible = Vec::with_capacity(merged.len());
        for entry in merged {
            let key = encode_dentry_key(parent, &entry.name);
            if overlay_dentries.contains(&key)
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

    /// Fail with `DirNotEmpty` unless `dir` has no children that block its
    /// removal or replacement.
    ///
    /// A base regular-file dentry whose inode is gone from the merged view is
    /// hidden by the remote visibility filter, so neither lookup nor readdir
    /// can reach it for a foreground heal. Such children are retired here, as
    /// the VFS heal does for visible dangling entries. A hidden child
    /// with a live inode (an unpublished draft) still blocks removal. Callers
    /// must drop the transaction on error so a retirement is never committed
    /// without the directory change.
    pub(super) fn ensure_directory_empty_in_write_txn(
        txn: &redb::WriteTransaction,
        dir: Ino,
    ) -> MetaResult<()> {
        if Self::has_scratch_children_in_write_txn(txn, dir)? {
            return Err(MetaError::DirNotEmpty(dir));
        }
        if !Self::has_entries_merged_in_write_txn(txn, dir)? {
            return Ok(());
        }
        if !Self::remote_namespace_visibility_filter_enabled_in_write_txn(txn)? {
            return Err(MetaError::DirNotEmpty(dir));
        }
        let (merged, overlay_dentries) = Self::merged_children_in_write_txn(txn, dir)?;
        let dangling = {
            let current_inodes = txn
                .open_table(INODES_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            let base_inodes = txn
                .open_table(BASE_INODES_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            let inode_tombstones = txn
                .open_table(INODE_TOMBSTONES_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            let mut dangling = Vec::new();
            for entry in merged {
                if entry.kind != FileType::RegularFile
                    || overlay_dentries.contains(&encode_dentry_key(dir, &entry.name))
                {
                    return Err(MetaError::DirNotEmpty(dir));
                }
                match Self::resolve_attr_from_opened_tables(
                    &base_inodes,
                    &current_inodes,
                    &inode_tombstones,
                    entry.ino,
                    true,
                ) {
                    Ok(_) => return Err(MetaError::DirNotEmpty(dir)),
                    Err(MetaError::InodeNotFound(_)) => dangling.push(entry.name),
                    Err(err) => return Err(err),
                }
            }
            dangling
        };
        for name in dangling {
            Self::remove_dentry_overlay_in_txn(txn, dir, &name)?;
            Self::append_event_in_txn(
                txn,
                &crate::events::MetaEvent::RemoveEntry { parent: dir, name },
            )?;
        }
        if Self::has_entries_merged_in_write_txn(txn, dir)? {
            return Err(MetaError::DirNotEmpty(dir));
        }
        Ok(())
    }

    pub(super) fn has_entries_merged_in_write_txn(
        txn: &redb::WriteTransaction,
        parent: Ino,
    ) -> MetaResult<bool> {
        let current = txn
            .open_table(DENTRIES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let base = txn
            .open_table(BASE_DENTRIES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let tombstones = txn
            .open_table(DENTRY_TOMBSTONES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let prefix = dentry_prefix(parent);
        let range_end = prefix_successor(&prefix);

        let current_rows = match range_end.as_ref() {
            Some(end) => current.range(prefix.as_ref()..end.as_ref()),
            None => current.range(prefix.as_ref()..),
        }
        .map_err(|e| MetaError::Storage(e.to_string()))?;
        for row in current_rows {
            let (key, _) = row.map_err(|e| MetaError::Storage(e.to_string()))?;
            if !key.value().starts_with(prefix.as_ref()) {
                break;
            }
            if tombstones.get(key.value())?.is_none() {
                return Ok(true);
            }
        }

        let base_rows = match range_end.as_ref() {
            Some(end) => base.range(prefix.as_ref()..end.as_ref()),
            None => base.range(prefix.as_ref()..),
        }
        .map_err(|e| MetaError::Storage(e.to_string()))?;
        for row in base_rows {
            let (key, _) = row.map_err(|e| MetaError::Storage(e.to_string()))?;
            if !key.value().starts_with(prefix.as_ref()) {
                break;
            }
            if tombstones.get(key.value())?.is_some() {
                continue;
            }
            return Ok(true);
        }

        Ok(false)
    }

    pub(super) fn get_bytes_from_table_u64(
        txn: &redb::ReadTransaction,
        table_def: TableDefinition<u64, &[u8]>,
        key: u64,
    ) -> MetaResult<Option<Vec<u8>>> {
        let table = txn
            .open_table(table_def)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(table.get(key)?.map(|entry| entry.value().to_vec()))
    }

    pub(super) fn get_bytes_from_table_slice(
        txn: &redb::ReadTransaction,
        table_def: TableDefinition<&[u8], &[u8]>,
        key: &[u8],
    ) -> MetaResult<Option<Vec<u8>>> {
        let table = txn
            .open_table(table_def)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(table.get(key)?.map(|entry| entry.value().to_vec()))
    }

    pub(super) fn has_u64_marker(
        txn: &redb::ReadTransaction,
        table_def: TableDefinition<u64, u8>,
        key: u64,
    ) -> MetaResult<bool> {
        let table = txn
            .open_table(table_def)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(table.get(key)?.is_some())
    }

    pub(super) fn has_slice_marker(
        txn: &redb::ReadTransaction,
        table_def: TableDefinition<&[u8], u8>,
        key: &[u8],
    ) -> MetaResult<bool> {
        let table = txn
            .open_table(table_def)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(table.get(key)?.is_some())
    }

    pub(super) fn keys_for_inode_in_table(
        txn: &redb::ReadTransaction,
        table_def: TableDefinition<&[u8], &[u8]>,
        ino: Ino,
    ) -> MetaResult<Vec<Vec<u8>>> {
        let prefix = xattr_prefix(ino);
        let table = txn
            .open_table(table_def)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let range_end = prefix_successor(&prefix);
        let range = match range_end.as_ref() {
            Some(end) => table.range(prefix.as_ref()..end.as_ref()),
            None => table.range(prefix.as_ref()..),
        }
        .map_err(|e| MetaError::Storage(e.to_string()))?;
        let mut keys = Vec::new();
        for item in range {
            let (k, _v) = item.map_err(|e| MetaError::Storage(e.to_string()))?;
            let key_bytes = k.value();
            if !key_bytes.starts_with(&prefix) {
                break;
            }
            keys.push(key_bytes.to_vec());
        }
        Ok(keys)
    }

    pub(super) fn keys_for_inode_in_write_table<V: redb::Value + 'static>(
        txn: &redb::WriteTransaction,
        table_def: TableDefinition<&[u8], V>,
        ino: Ino,
    ) -> MetaResult<Vec<Vec<u8>>> {
        let prefix = xattr_prefix(ino);
        let table = txn
            .open_table(table_def)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let range_end = prefix_successor(&prefix);
        let range = match range_end.as_ref() {
            Some(end) => table.range(prefix.as_ref()..end.as_ref()),
            None => table.range(prefix.as_ref()..),
        }
        .map_err(|e| MetaError::Storage(e.to_string()))?;
        let mut keys = Vec::new();
        for item in range {
            let (k, _v) = item.map_err(|e| MetaError::Storage(e.to_string()))?;
            let key_bytes = k.value();
            if !key_bytes.starts_with(&prefix) {
                break;
            }
            keys.push(key_bytes.to_vec());
        }
        Ok(keys)
    }

    pub(super) fn dentry_keys_for_inode_in_write_index(
        txn: &redb::WriteTransaction,
        table_def: TableDefinition<&[u8], u8>,
        ino: Ino,
    ) -> MetaResult<Vec<Vec<u8>>> {
        let prefix = dentry_by_inode_prefix(ino);
        let table = txn
            .open_table(table_def)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let range_end = prefix_successor(&prefix);
        let range = match range_end.as_ref() {
            Some(end) => table.range(prefix.as_ref()..end.as_ref()),
            None => table.range(prefix.as_ref()..),
        }
        .map_err(|e| MetaError::Storage(e.to_string()))?;
        let mut keys = Vec::new();
        for item in range {
            let (k, _v) = item.map_err(|e| MetaError::Storage(e.to_string()))?;
            let key_bytes = k.value();
            if !key_bytes.starts_with(&prefix) {
                break;
            }
            let (_ino, parent, name) = decode_dentry_by_inode_key(key_bytes)?;
            keys.push(encode_dentry_key(parent, name));
        }
        Ok(keys)
    }

    pub(super) fn merged_symlink_target(
        &self,
        txn: &redb::ReadTransaction,
        ino: Ino,
    ) -> MetaResult<Option<Vec<u8>>> {
        if Self::has_u64_marker(txn, SYMLINK_TOMBSTONES_TABLE, ino)? {
            return Ok(None);
        }
        if let Some(target) = Self::get_bytes_from_table_u64(txn, SYMLINKS_TABLE, ino)? {
            return Ok(Some(target));
        }
        Self::get_bytes_from_table_u64(txn, BASE_SYMLINKS_TABLE, ino)
    }

    pub(super) fn merged_xattr_value(
        &self,
        txn: &redb::ReadTransaction,
        ino: Ino,
        name: &[u8],
    ) -> MetaResult<Option<Vec<u8>>> {
        let key = encode_xattr_key(ino, name);
        if Self::has_slice_marker(txn, XATTR_TOMBSTONES_TABLE, key.as_slice())? {
            return Ok(None);
        }
        if let Some(value) = Self::get_bytes_from_table_slice(txn, XATTRS_TABLE, key.as_slice())? {
            return Ok(Some(decode_xattr_value_from_storage_owned(name, value)));
        }
        Ok(
            Self::get_bytes_from_table_slice(txn, BASE_XATTRS_TABLE, key.as_slice())?
                .map(|value| decode_xattr_value_from_storage_owned(name, value)),
        )
    }

    pub(super) fn merged_xattr_value_size(
        &self,
        txn: &redb::ReadTransaction,
        ino: Ino,
        name: &[u8],
    ) -> MetaResult<Option<usize>> {
        let key = encode_xattr_key(ino, name);
        if Self::has_slice_marker(txn, XATTR_TOMBSTONES_TABLE, key.as_slice())? {
            return Ok(None);
        }
        let xattrs = txn
            .open_table(XATTRS_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        if let Some(value) = xattrs.get(key.as_slice())? {
            return Ok(Some(decoded_xattr_value_size_from_storage(
                name,
                value.value(),
            )));
        }
        drop(xattrs);

        let base_xattrs = txn
            .open_table(BASE_XATTRS_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(base_xattrs
            .get(key.as_slice())?
            .map(|value| decoded_xattr_value_size_from_storage(name, value.value())))
    }

    pub(super) fn set_xattr_value_in_table_in_txn(
        txn: &redb::WriteTransaction,
        table: TableDefinition<&[u8], &[u8]>,
        ino: Ino,
        name: &[u8],
        value: &[u8],
    ) -> MetaResult<()> {
        let key = encode_xattr_key(ino, name);
        let stored = encode_xattr_value_for_storage(name, value);
        let mut xattrs = txn
            .open_table(table)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        xattrs.insert(key.as_slice(), stored.as_ref())?;
        Ok(())
    }

    /// Writes the active serving inode and clears its tombstone for overlay and mirror updates.
    pub(super) fn set_inode_in_txn(
        txn: &redb::WriteTransaction,
        attr: &InodeAttr,
    ) -> MetaResult<()> {
        let mut tombstones = txn
            .open_table(INODE_TOMBSTONES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        tombstones.remove(attr.ino)?;
        drop(tombstones);

        let data = encode(attr)?;
        let mut inodes = txn
            .open_table(INODES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        inodes.insert(attr.ino, data.as_slice())?;
        super::logical_usage::record_inode_size(
            txn,
            attr.ino,
            super::logical_usage::charged_size(attr),
        )
    }

    pub(super) fn remove_inode_overlay_in_txn(
        txn: &redb::WriteTransaction,
        ino: Ino,
    ) -> MetaResult<()> {
        let mut inodes = txn
            .open_table(INODES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        inodes.remove(ino)?;
        drop(inodes);

        let has_base = txn
            .open_table(BASE_INODES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?
            .get(ino)?
            .is_some();

        let mut tombstones = txn
            .open_table(INODE_TOMBSTONES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        if has_base {
            tombstones.insert(ino, 1)?;
        } else {
            tombstones.remove(ino)?;
        }
        Self::remove_pending_base_replacement_in_txn(txn, ino)?;
        super::logical_usage::record_inode_size(txn, ino, 0)
    }

    /// Writes the active serving dentry for overlay and mirror updates.
    /// Rewrites its by-inode index and clears its tombstone before inserting the serving row.
    pub(super) fn set_dentry_in_txn(
        txn: &redb::WriteTransaction,
        parent: Ino,
        name: &[u8],
        entry: &DirEntryValue,
    ) -> MetaResult<()> {
        let key = encode_dentry_key(parent, name);
        Self::remove_existing_dentry_index_in_txn(txn, SERVING_DENTRY_TABLES, parent, name)?;
        Self::insert_dentry_index_in_txn(txn, SERVING_DENTRY_TABLES, parent, name, entry)?;

        let mut tombstones = txn
            .open_table(DENTRY_TOMBSTONES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        tombstones.remove(key.as_slice())?;
        drop(tombstones);

        let data = encode(entry)?;
        let mut dentries = txn
            .open_table(DENTRIES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        dentries.insert(key.as_slice(), data.as_slice())?;
        Ok(())
    }

    pub(super) fn remove_dentry_overlay_in_txn(
        txn: &redb::WriteTransaction,
        parent: Ino,
        name: &[u8],
    ) -> MetaResult<()> {
        let key = encode_dentry_key(parent, name);
        Self::remove_existing_dentry_index_in_txn(txn, SERVING_DENTRY_TABLES, parent, name)?;

        let mut dentries = txn
            .open_table(DENTRIES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        dentries.remove(key.as_slice())?;
        drop(dentries);

        let has_base = txn
            .open_table(BASE_DENTRIES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?
            .get(key.as_slice())?
            .is_some();

        let mut tombstones = txn
            .open_table(DENTRY_TOMBSTONES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        if has_base {
            tombstones.insert(key.as_slice(), 1)?;
        } else {
            tombstones.remove(key.as_slice())?;
        }
        Ok(())
    }

    pub(super) fn remove_inode_mirror_in_txn(
        txn: &redb::WriteTransaction,
        ino: Ino,
    ) -> MetaResult<()> {
        let mut inodes = txn
            .open_table(INODES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        inodes.remove(ino)?;
        drop(inodes);

        let mut tombstones = txn
            .open_table(INODE_TOMBSTONES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        tombstones.remove(ino)?;
        Ok(())
    }

    pub(super) fn remove_dentry_mirror_in_txn(
        txn: &redb::WriteTransaction,
        parent: Ino,
        name: &[u8],
    ) -> MetaResult<()> {
        let key = encode_dentry_key(parent, name);
        Self::remove_existing_dentry_index_in_txn(txn, SERVING_DENTRY_TABLES, parent, name)?;

        let mut dentries = txn
            .open_table(DENTRIES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        dentries.remove(key.as_slice())?;
        drop(dentries);

        let mut tombstones = txn
            .open_table(DENTRY_TOMBSTONES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        tombstones.remove(key.as_slice())?;
        Ok(())
    }

    pub(super) fn set_base_dentry_in_txn(
        txn: &redb::WriteTransaction,
        parent: Ino,
        name: &[u8],
        entry: &DirEntryValue,
    ) -> MetaResult<()> {
        let key = encode_dentry_key(parent, name);
        Self::remove_existing_dentry_index_in_txn(txn, BASE_DENTRY_TABLES, parent, name)?;
        Self::insert_dentry_index_in_txn(txn, BASE_DENTRY_TABLES, parent, name, entry)?;

        let data = encode(entry)?;
        let mut dentries = txn
            .open_table(BASE_DENTRIES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        dentries.insert(key.as_slice(), data.as_slice())?;
        Ok(())
    }

    pub(super) fn remove_base_dentry_in_txn(
        txn: &redb::WriteTransaction,
        parent: Ino,
        name: &[u8],
    ) -> MetaResult<()> {
        let key = encode_dentry_key(parent, name);
        Self::remove_existing_dentry_index_in_txn(txn, BASE_DENTRY_TABLES, parent, name)?;
        let mut dentries = txn
            .open_table(BASE_DENTRIES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        dentries.remove(key.as_slice())?;
        Ok(())
    }

    /// Rebuilds every secondary index of `tables` from its dentry rows.
    pub(super) fn rebuild_dentry_index_in_txn(
        txn: &redb::WriteTransaction,
        tables: DentryTables,
    ) -> MetaResult<()> {
        Self::clear_table_in_txn(txn, tables.by_inode)?;
        Self::clear_table_in_txn(txn, tables.by_folded_name)?;
        let dentries = txn
            .open_table(tables.dentries)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let mut by_inode = txn
            .open_table(tables.by_inode)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let mut by_folded_name = txn
            .open_table(tables.by_folded_name)
            .map_err(|e| MetaError::Storage(e.to_string()))?;

        for row in dentries
            .iter()
            .map_err(|e| MetaError::Storage(e.to_string()))?
        {
            let (key, value) = row.map_err(|e| MetaError::Storage(e.to_string()))?;
            let (parent, name) = decode_dentry_key(key.value())?;
            let entry: DirEntryValue = decode(value.value())?;
            let index_key = encode_dentry_by_inode_key(entry.ino, parent, name);
            by_inode.insert(index_key.as_slice(), 1)?;
            let folded_key = encode_folded_dentry_key(parent, name)?;
            by_folded_name.insert(folded_key.as_slice(), 1)?;
        }
        Ok(())
    }

    pub(super) fn insert_dentry_index_in_txn(
        txn: &redb::WriteTransaction,
        tables: DentryTables,
        parent: Ino,
        name: &[u8],
        entry: &DirEntryValue,
    ) -> MetaResult<()> {
        let index_key = encode_dentry_by_inode_key(entry.ino, parent, name);
        let mut index = txn
            .open_table(tables.by_inode)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        index.insert(index_key.as_slice(), 1)?;
        drop(index);

        let folded_key = encode_folded_dentry_key(parent, name)?;
        let mut by_folded_name = txn
            .open_table(tables.by_folded_name)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        by_folded_name.insert(folded_key.as_slice(), 1)?;
        Ok(())
    }

    pub(super) fn remove_existing_dentry_index_in_txn(
        txn: &redb::WriteTransaction,
        tables: DentryTables,
        parent: Ino,
        name: &[u8],
    ) -> MetaResult<()> {
        // Only the exact key is removed below, so only its own index rows may go with it.
        let Some(entry) = Self::lookup_exact_in_write_table(txn, tables.dentries, parent, name)?
        else {
            return Ok(());
        };
        let index_key = encode_dentry_by_inode_key(entry.ino, parent, name);
        let mut index = txn
            .open_table(tables.by_inode)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        index.remove(index_key.as_slice())?;
        drop(index);

        let folded_key = encode_folded_dentry_key(parent, name)?;
        let mut by_folded_name = txn
            .open_table(tables.by_folded_name)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        by_folded_name.remove(folded_key.as_slice())?;
        Ok(())
    }

    pub(super) fn remove_symlink_mirror_in_txn(
        txn: &redb::WriteTransaction,
        ino: Ino,
    ) -> MetaResult<()> {
        let mut symlinks = txn
            .open_table(SYMLINKS_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        symlinks.remove(ino)?;
        drop(symlinks);

        let mut tombstones = txn
            .open_table(SYMLINK_TOMBSTONES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        tombstones.remove(ino)?;
        Ok(())
    }

    pub(super) fn remove_xattr_mirror_in_txn(
        txn: &redb::WriteTransaction,
        ino: Ino,
        name: &[u8],
    ) -> MetaResult<()> {
        let key = encode_xattr_key(ino, name);
        let mut xattrs = txn
            .open_table(XATTRS_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        xattrs.remove(key.as_slice())?;
        drop(xattrs);

        let mut tombstones = txn
            .open_table(XATTR_TOMBSTONES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        tombstones.remove(key.as_slice())?;
        Ok(())
    }

    /// Writes the active serving symlink and clears its tombstone for overlay and mirror updates.
    pub(super) fn set_symlink_in_txn(
        txn: &redb::WriteTransaction,
        ino: Ino,
        target: &[u8],
    ) -> MetaResult<()> {
        let mut tombstones = txn
            .open_table(SYMLINK_TOMBSTONES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        tombstones.remove(ino)?;
        drop(tombstones);

        let mut symlinks = txn
            .open_table(SYMLINKS_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        symlinks.insert(ino, target)?;
        Ok(())
    }

    pub(super) fn remove_symlink_overlay_in_txn(
        txn: &redb::WriteTransaction,
        ino: Ino,
    ) -> MetaResult<()> {
        let mut symlinks = txn
            .open_table(SYMLINKS_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        symlinks.remove(ino)?;
        drop(symlinks);

        let has_base = txn
            .open_table(BASE_SYMLINKS_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?
            .get(ino)?
            .is_some();

        let mut tombstones = txn
            .open_table(SYMLINK_TOMBSTONES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        if has_base {
            tombstones.insert(ino, 1)?;
        } else {
            tombstones.remove(ino)?;
        }
        Ok(())
    }

    /// Writes the active serving xattr and clears its tombstone for overlay and mirror updates.
    pub(super) fn set_xattr_in_txn(
        txn: &redb::WriteTransaction,
        ino: Ino,
        name: &[u8],
        value: &[u8],
    ) -> MetaResult<()> {
        let key = encode_xattr_key(ino, name);
        let mut tombstones = txn
            .open_table(XATTR_TOMBSTONES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        tombstones.remove(key.as_slice())?;
        drop(tombstones);

        Self::set_xattr_value_in_table_in_txn(txn, XATTRS_TABLE, ino, name, value)?;
        Ok(())
    }

    pub(super) fn remove_xattr_overlay_in_txn(
        txn: &redb::WriteTransaction,
        ino: Ino,
        name: &[u8],
    ) -> MetaResult<()> {
        let key = encode_xattr_key(ino, name);
        let mut xattrs = txn
            .open_table(XATTRS_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        xattrs.remove(key.as_slice())?;
        drop(xattrs);

        let mut tombstones = txn
            .open_table(XATTR_TOMBSTONES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        // An earlier local set may still reach base through delayed self replay.
        tombstones.insert(key.as_slice(), 1)?;
        Ok(())
    }

    /// Drops xattr tombstones for `keys` and for every key of `inodes` once base already
    /// reflects the acknowledged removal and no pending local event can repopulate them.
    pub(crate) fn retire_xattr_tombstones_in_txn(
        txn: &redb::WriteTransaction,
        keys: &[Vec<u8>],
        inodes: &[Ino],
    ) -> MetaResult<()> {
        let mut inode_keys = Vec::new();
        for ino in inodes {
            inode_keys.extend(Self::keys_for_inode_in_write_table(
                txn,
                XATTR_TOMBSTONES_TABLE,
                *ino,
            )?);
        }
        let mut tombstones = txn
            .open_table(XATTR_TOMBSTONES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        for key in keys.iter().chain(&inode_keys) {
            tombstones.remove(key.as_slice())?;
        }
        Ok(())
    }

    pub(super) fn next_undo_op_id_in_txn(txn: &redb::WriteTransaction) -> MetaResult<u64> {
        let mut counters = txn
            .open_table(COUNTERS_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let current = match counters.get(NEXT_UNDO_OP_ID_COUNTER)? {
            Some(v) => v.value(),
            None => 1,
        };
        let next = current
            .checked_add(1)
            .ok_or_else(|| MetaError::Storage("undo op ID allocation overflow".to_string()))?;
        counters.insert(NEXT_UNDO_OP_ID_COUNTER, next)?;
        Ok(current)
    }

    pub(super) fn append_undo_log_in_txn(
        txn: &redb::WriteTransaction,
        record: &UndoLogRecord,
    ) -> MetaResult<()> {
        let mut table = txn
            .open_table(UNDO_LOG_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let encoded = encode(record)?;
        table.insert(record.op_id, encoded.as_slice())?;
        Ok(())
    }

    pub(super) fn remove_undo_logs_for_in_txn(
        txn: &redb::WriteTransaction,
        kind: UndoLogKind,
        ino: Ino,
    ) -> MetaResult<()> {
        Self::set_undo_log_phase_for_in_txn(txn, kind, ino, UndoLogPhase::Completed)?;
        Ok(())
    }

    pub(super) fn set_undo_log_phase_for_in_txn(
        txn: &redb::WriteTransaction,
        kind: UndoLogKind,
        ino: Ino,
        phase: UndoLogPhase,
    ) -> MetaResult<()> {
        let mut table = txn
            .open_table(UNDO_LOG_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let mut updates: Vec<(u64, UndoLogRecord)> = Vec::new();
        for row in table
            .iter()
            .map_err(|e| MetaError::Storage(e.to_string()))?
        {
            let (k, v) = row.map_err(|e| MetaError::Storage(e.to_string()))?;
            let mut record: UndoLogRecord = decode(v.value())?;
            if record.kind == kind && record.ino == ino {
                record.phase = phase;
                updates.push((k.value(), record));
            }
        }
        for (key, record) in updates {
            let encoded = encode(&record)?;
            table.insert(key, encoded.as_slice())?;
        }
        Ok(())
    }

    pub(super) fn update_counter_in_txn<F>(
        txn: &redb::WriteTransaction,
        name: &str,
        update: F,
    ) -> MetaResult<u64>
    where
        F: FnOnce(u64) -> MetaResult<u64>,
    {
        let mut table = txn
            .open_table(COUNTERS_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let current = match table.get(name)? {
            Some(v) => v.value(),
            None => 0,
        };
        let new_val = update(current)?;
        table.insert(name, new_val)?;
        Ok(new_val)
    }

    pub(super) fn clear_inode_overlay_aux_in_txn_with_options(
        txn: &redb::WriteTransaction,
        ino: Ino,
        clear_regular_file_graph: bool,
    ) -> MetaResult<()> {
        Self::remove_symlink_overlay_in_txn(txn, ino)?;

        let current_keys = {
            let txn_read = txn
                .open_table(XATTRS_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            let prefix = xattr_prefix(ino);
            let range_end = prefix_successor(&prefix);
            let range = match range_end.as_ref() {
                Some(end) => txn_read.range(prefix.as_ref()..end.as_ref()),
                None => txn_read.range(prefix.as_ref()..),
            }
            .map_err(|e| MetaError::Storage(e.to_string()))?;
            let mut keys = Vec::new();
            for item in range {
                let (k, _v) = item.map_err(|e| MetaError::Storage(e.to_string()))?;
                let key_bytes = k.value();
                if !key_bytes.starts_with(&prefix) {
                    break;
                }
                keys.push(key_bytes.to_vec());
            }
            keys
        };
        for key in current_keys {
            let name = xattr_name_from_key(&key).to_vec();
            Self::remove_xattr_overlay_in_txn(txn, ino, &name)?;
        }

        if clear_regular_file_graph {
            Self::clear_regular_file_graph_in_txn(txn, ino)?;
        }

        let base_keys = {
            let txn_read = txn
                .open_table(BASE_XATTRS_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            let prefix = xattr_prefix(ino);
            let range_end = prefix_successor(&prefix);
            let range = match range_end.as_ref() {
                Some(end) => txn_read.range(prefix.as_ref()..end.as_ref()),
                None => txn_read.range(prefix.as_ref()..),
            }
            .map_err(|e| MetaError::Storage(e.to_string()))?;
            let mut keys = Vec::new();
            for item in range {
                let (k, _v) = item.map_err(|e| MetaError::Storage(e.to_string()))?;
                let key_bytes = k.value();
                if !key_bytes.starts_with(&prefix) {
                    break;
                }
                keys.push(key_bytes.to_vec());
            }
            keys
        };
        for key in base_keys {
            let mut tombstones = txn
                .open_table(XATTR_TOMBSTONES_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            tombstones.insert(key.as_slice(), 1)?;
        }

        let acl_keys = {
            let table = txn
                .open_table(ACL_RULES_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            let prefix = acl_rule_prefix(ino);
            let range_end = prefix_successor(&prefix);
            let range = match range_end.as_ref() {
                Some(end) => table.range(prefix.as_ref()..end.as_ref()),
                None => table.range(prefix.as_ref()..),
            }
            .map_err(|e| MetaError::Storage(e.to_string()))?;
            let mut keys = Vec::new();
            for item in range {
                let (k, _v) = item.map_err(|e| MetaError::Storage(e.to_string()))?;
                let key_bytes = k.value();
                if !key_bytes.starts_with(&prefix) {
                    break;
                }
                keys.push(key_bytes.to_vec());
            }
            keys
        };
        if !acl_keys.is_empty() {
            let mut table = txn
                .open_table(ACL_RULES_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            for key in &acl_keys {
                table.remove(key.as_slice())?;
            }
            drop(table);
        }

        let base_acl_keys = {
            let table = txn
                .open_table(BASE_ACL_RULES_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            let prefix = acl_rule_prefix(ino);
            let range_end = prefix_successor(&prefix);
            let range = match range_end.as_ref() {
                Some(end) => table.range(prefix.as_ref()..end.as_ref()),
                None => table.range(prefix.as_ref()..),
            }
            .map_err(|e| MetaError::Storage(e.to_string()))?;
            let mut keys = Vec::new();
            for item in range {
                let (k, _v) = item.map_err(|e| MetaError::Storage(e.to_string()))?;
                let key_bytes = k.value();
                if !key_bytes.starts_with(&prefix) {
                    break;
                }
                keys.push(key_bytes.to_vec());
            }
            keys
        };
        if !base_acl_keys.is_empty() {
            let mut tombstones = txn
                .open_table(ACL_RULE_TOMBSTONES_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            for key in base_acl_keys {
                tombstones.insert(key.as_slice(), 1)?;
            }
        }

        Ok(())
    }

    pub(super) fn clear_inode_overlay_aux_in_txn(
        txn: &redb::WriteTransaction,
        ino: Ino,
    ) -> MetaResult<()> {
        Self::clear_inode_overlay_aux_in_txn_with_options(txn, ino, true)
    }
}
