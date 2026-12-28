use super::*;
use crate::shared_metadata::replication::local_state::LOCAL_PG_VERSION_COUNTER;
use crate::tier::{
    self, Record, TierChange, TierCommit, TierError, TierPolicyStore, TierSnapshot, TierTarget,
};

fn check_control_address(tx: &redb::WriteTransaction) -> Result<(), TierError> {
    for table in [INODES_TABLE, BASE_INODES_TABLE] {
        let rows = tx
            .open_table(table)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        if rows
            .get(tier::CONTROL_INO)
            .map_err(MetaError::from)?
            .is_some()
        {
            return Err(TierError::Unsupported);
        }
    }
    Ok(())
}

fn read(tx: &redb::WriteTransaction, ino: Ino) -> Result<Record, TierError> {
    let key = encode_xattr_key(tier::CONTROL_INO, &tier::key(ino));
    for table in [XATTRS_TABLE, BASE_XATTRS_TABLE] {
        let table = tx
            .open_table(table)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        if let Some(value) = table.get(key.as_slice()).map_err(MetaError::from)? {
            check_control_address(tx)?;
            return Record::decode(value.value(), ino == 0);
        }
    }
    Ok(Record::default())
}

fn write(tx: &redb::WriteTransaction, event: &crate::MetaEvent) -> MetaResult<()> {
    let crate::MetaEvent::SetXattr {
        ino, name, value, ..
    } = event
    else {
        return Err(MetaError::TargetChanged);
    };
    RedbMetaEngine::set_xattr_in_txn(tx, *ino, name, value)?;
    RedbMetaEngine::append_event_in_txn(tx, event)
}

impl RedbMetaEngine {
    pub(super) fn inherit_tier(
        tx: &redb::WriteTransaction,
        parent: Ino,
        attr: &InodeAttr,
    ) -> MetaResult<()> {
        if attr.kind == FileType::Symlink {
            return Ok(());
        }
        let mut policy = match read(tx, parent) {
            Ok(row) => row.inherited(),
            // A future optional policy must not prevent an ordinary create.
            Err(TierError::Unsupported) => Record::default(),
            Err(TierError::Metadata(e)) => return Err(e),
            Err(_) => return Err(MetaError::TargetChanged),
        };
        // Explicit inode allocation can reuse a retired id. Never transfer
        // the retired selection to the new entry, even under a plain parent.
        match read(tx, attr.ino) {
            Ok(old) if old.revision > 0 => {
                policy.revision = old.revision.saturating_add(1);
                policy
                    .choice
                    .get_or_insert(crate::tier::TierChoice::Default);
            }
            Ok(_) if policy.choice.is_none() => return Ok(()),
            Ok(_) => {}
            Err(TierError::Unsupported) => return Ok(()),
            Err(TierError::Metadata(e)) => return Err(e),
            Err(_) => return Err(MetaError::TargetChanged),
        }
        let event = policy
            .event(attr.ino)
            .map_err(|_| MetaError::TargetChanged)?;
        write(tx, &event)
    }

    pub(super) fn promoted_tier(tx: &redb::WriteTransaction, attr: &InodeAttr) -> MetaResult<()> {
        // A tracked inode can temporarily move to scratch and return.
        // Never replace an existing selection on that round trip.
        match read(tx, attr.ino) {
            Ok(old) if old.revision == 0 => Self::inherit_tier(tx, attr.parent, attr),
            Err(TierError::Metadata(e)) => Err(e),
            _ => Ok(()),
        }
    }

    // Serving checkpoint import mirrors the published base into the overlay.
    // Accept only exact published mirrors, never an independently edited row.
    // Keep comparison bounded even when only sampling policy.
    fn tier_overlay_matches_base(
        tx: &RedbWriteTransaction<'_>,
        ino: Ino,
    ) -> Result<bool, TierError> {
        let overlay = tx
            .open_table(REGULAR_FILE_OVERLAY_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let base = tx
            .open_table(REGULAR_FILE_BASE_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let prefix = regular_file_chunk_prefix(ino);
        let mut remaining = 512 * 1024usize;
        for (index, row) in overlay
            .range(prefix.as_ref()..)
            .map_err(MetaError::from)?
            .enumerate()
        {
            let (key, value) = row.map_err(MetaError::from)?;
            if !key.value().starts_with(prefix.as_ref()) {
                break;
            }
            if index >= 256
                || value.value().len() > remaining
                || base
                    .get(key.value())
                    .map_err(MetaError::from)?
                    .is_none_or(|b| b.value() != value.value())
            {
                return Ok(false);
            }
            remaining -= value.value().len();
            let state: RegularFileChunkState = decode(value.value())?;
            if state
                .slices
                .values()
                .any(|s| s.payload.is_some() && s.payload_state != PayloadRefState::Published)
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(crate) fn validate_tier_change(
        tx: &RedbWriteTransaction<'_>,
        expected: &TierSnapshot,
        change: &TierChange,
    ) -> Result<(), TierError> {
        if &Self::tier_snapshot(tx, expected.target.clone())? != expected {
            return Err(TierError::Stale);
        }
        if expected.changes_provider_binding(change) {
            // Retire clears pending but leaves the per-object journal. Seek
            // just its first key in each layer, including after checkpoint import.
            let prefix = encode_xattr_key(tier::CONTROL_INO, &[tier::PREFIX, b"receipt."].concat());
            for table in [XATTRS_TABLE, BASE_XATTRS_TABLE] {
                let rows = tx
                    .open_table(table)
                    .map_err(|e| MetaError::Storage(e.to_string()))?;
                let mut range = rows.range(prefix.as_slice()..).map_err(MetaError::from)?;
                if let Some((key, _)) = range.next().transpose().map_err(MetaError::from)?
                    && key.value().starts_with(&prefix)
                {
                    return Err(TierError::Stale);
                }
            }
        }
        Ok(())
    }

    fn tier_snapshot(
        tx: &RedbWriteTransaction<'_>,
        target: TierTarget,
    ) -> Result<TierSnapshot, TierError> {
        check_control_address(tx)?;
        let info = Self::format_info_from_write_txn(tx)?;
        let volume = read(tx, 0)?;
        let ino = target.ino();
        if let TierTarget::Entry { parent, name, .. } = &target
            && (ino <= ROOT_INO
                || Self::lookup_merged_exact_in_write_txn(tx, *parent, name)?
                    .is_none_or(|d| d.ino != ino))
        {
            return Err(TierError::Stale);
        }
        // A new name may already be visible locally while its creation and
        // inheritance are still queued. Never race that initial publication.
        let binding_published = match &target {
            TierTarget::Entry { parent, name, .. } if info.metadata.backend.is_shared_remote() => {
                Self::lookup_exact_in_write_table(tx, BASE_DENTRIES_TABLE, *parent, name)?
                    .is_some_and(|d| d.ino == ino)
            }
            _ => true,
        };
        let attr = (ino != 0)
            .then(|| Self::get_attr_merged_in_write_txn(tx, ino))
            .transpose()?;
        if attr
            .as_ref()
            .is_some_and(|a| a.kind == FileType::Symlink || a.nlink == 0)
        {
            return Err(TierError::Unsupported);
        }
        let inode = if ino == 0 {
            Record::default()
        } else {
            read(tx, ino)?
        };
        // A remote-only inode may have no local lifecycle row. Its base
        // generation is authoritative. Conversely a locally settled upload
        // is not yet shared until the matching base arrives.
        let shared = info.metadata.backend.is_shared_remote();
        let published = binding_published
            && attr.as_ref().is_some_and(|a| {
                a.kind == FileType::RegularFile
                    && !a.is_unpublished_empty_draft()
                    && a.upload_state == crate::schema::UploadState::Ready
                    && a.content_epoch == a.committed_content_epoch
                    && a.size == a.committed_size
            })
            && (!Self::has_local_regular_file_overlay_in_write_txn(tx, ino)?
                || (shared && Self::tier_overlay_matches_base(tx, ino)?))
            && (!shared
                || Self::get_base_attr_in_write_txn(tx, ino)?.is_some_and(|base| {
                    attr.as_ref().is_some_and(|a| {
                        base.kind == FileType::RegularFile
                            && base.upload_state == crate::schema::UploadState::Ready
                            && base.content_epoch == a.content_epoch
                            && base.committed_content_epoch == a.committed_content_epoch
                            && base.size == a.size
                            && base.committed_size == a.committed_size
                    })
                }))
            && Self::get_inode_lifecycle_in_write_txn(tx, ino)?.map_or(shared, |r| {
                r.state == crate::schema::InodeLifecycleState::Published
                    && !r.local_view_differs_from_published()
                    && attr.as_ref().is_some_and(|a| {
                        r.published_content_epoch == a.committed_content_epoch
                            && r.published_size == a.committed_size
                    })
            });
        Ok(TierSnapshot {
            target,
            uuid: info.uuid,
            attr,
            volume,
            inode,
            published,
            binding_published,
            head: tx.get_counter(LOCAL_PG_VERSION_COUNTER)?,
            sequence: tx.get_counter(crate::schema::counters::NEXT_EVENT_SEQ)?,
        })
    }
}

impl TierPolicyStore for RedbMetaEngine {
    fn preference(&self, ino: u64) -> Result<Option<tier::TierChoice>, TierError> {
        let tx = self.begin_read_txn()?;
        let Some(raw) = self.merged_xattr_value(&tx, tier::CONTROL_INO, &tier::key(ino))? else {
            return Ok(None);
        };
        Ok(Record::decode(&raw, false)?.choice)
    }
    fn configured(&self) -> Result<bool, TierError> {
        let tx = self.begin_read_txn()?;
        let Some(raw) = self.merged_xattr_value(&tx, tier::CONTROL_INO, &tier::key(0))? else {
            return Ok(false);
        };
        let record = Record::decode(&raw, true)?;
        Ok(record.rustfs_tag.is_some())
    }
    fn sample(&self, target: TierTarget) -> Result<TierSnapshot, TierError> {
        Self::tier_snapshot(&self.begin_write_txn()?, target)
    }
    fn published_range(
        &self,
        expected: &TierSnapshot,
        object: u64,
        file: u64,
        payload: u32,
        len: u64,
    ) -> Result<bool, TierError> {
        let tx = self.begin_write_txn()?;
        if !expected.published() || &Self::tier_snapshot(&tx, expected.target.clone())? != expected
        {
            return Err(TierError::Stale);
        }
        let attr = expected.attr.as_ref().ok_or(TierError::Stale)?;
        let size = u64::from(DEFAULT_CHUNK_SIZE);
        let Some(end) = file.checked_add(len) else {
            return Ok(false);
        };
        if len == 0 || end > attr.size || file / size != (end - 1) / size {
            return Ok(false);
        }
        let chunk = ChunkId(file / size);
        let table = tx
            .open_table(REGULAR_FILE_BASE_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let key = encode_regular_file_chunk_key(attr.ino, chunk);
        let Some(value) = table.get(key.as_slice()).map_err(MetaError::from)? else {
            return Ok(false);
        };
        if value.value().len() > 512 * 1024 {
            return Ok(false);
        }
        let state: RegularFileChunkState = decode(value.value())?;
        if state.slices.len() > 1024
            || state
                .slices
                .values()
                .any(|s| s.payload.is_some() && s.payload_state != PayloadRefState::Published)
        {
            return Ok(false);
        }
        let spans = Self::resolve_stored_regular_file_slices(
            &BTreeMap::new(),
            &BTreeMap::from([(chunk, state)]),
            file,
            end,
        )?;
        Ok(
            matches!(spans.as_slice(), [span] if span.payload.as_ref().is_some_and(|p| p.object_id==object && p.offset==payload && u64::from(p.length)==len && p.flags.bits() & !BlockFlags::PARTIAL_BLOCK.bits()==0)),
        )
    }

    fn published_objects(
        &self,
        expected: &TierSnapshot,
        limit: usize,
    ) -> Result<Vec<u64>, TierError> {
        let tx = self.begin_write_txn()?;
        if !expected.published() || &Self::tier_snapshot(&tx, expected.target.clone())? != expected
        {
            return Err(TierError::Stale);
        }
        let attr = expected.attr.as_ref().ok_or(TierError::Stale)?;
        // Bound input before materializing the same visible span resolution
        // used by inode_sync_evidence. Sparse EOF never determines scan cost.
        let table = tx
            .open_table(REGULAR_FILE_BASE_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let prefix = regular_file_chunk_prefix(attr.ino);
        let mut base = BTreeMap::new();
        let mut remaining_bytes = 512 * 1024usize;
        let mut remaining_slices = 1024usize;
        for row in table.range(prefix.as_ref()..).map_err(MetaError::from)? {
            let (key, value) = row.map_err(MetaError::from)?;
            if !key.value().starts_with(prefix.as_ref()) {
                break;
            }
            remaining_bytes = remaining_bytes
                .checked_sub(value.value().len())
                .ok_or(TierError::Unsupported)?;
            if base.len() >= 256 {
                return Err(TierError::Unsupported);
            }
            let (_, chunk) = decode_regular_file_chunk_key(key.value())?;
            let state: RegularFileChunkState = decode(value.value())?;
            remaining_slices = remaining_slices
                .checked_sub(state.slices.len())
                .ok_or(TierError::Unsupported)?;
            if state
                .slices
                .values()
                .any(|s| s.payload.is_some() && s.payload_state != PayloadRefState::Published)
            {
                return Err(TierError::Stale);
            }
            base.insert(chunk, state);
        }
        let mut unique = BTreeSet::new();
        for span in Self::resolve_stored_regular_file_slices(&BTreeMap::new(), &base, 0, attr.size)?
        {
            if let Some(payload) = span.payload {
                if payload.flags.bits() & !BlockFlags::PARTIAL_BLOCK.bits() != 0 {
                    return Err(TierError::Unsupported);
                }
                unique.insert(payload.object_id);
                if unique.len() > limit {
                    return Err(TierError::Unsupported);
                }
            }
        }
        Ok(unique.into_iter().collect())
    }

    fn compare_and_set(
        &self,
        expected: &TierSnapshot,
        change: TierChange,
    ) -> Result<TierCommit, TierError> {
        let tx = self.begin_write_txn()?;
        if Self::format_info_from_write_txn(&tx)?
            .metadata
            .backend
            .is_shared_remote()
        {
            return Err(TierError::Unsupported);
        }
        Self::validate_tier_change(&tx, expected, &change)?;
        let (event, receipt) = expected.event(change, false)?;
        write(&tx, &event)?;
        tx.commit()?;
        Ok(receipt)
    }
    fn validate(&self, expected: &TierSnapshot, token: uuid::Uuid) -> Result<(), TierError> {
        if self.get_format_info()?.metadata.backend.is_shared_remote() {
            return Err(TierError::Unsupported);
        }
        self.validate_tier_snapshot(expected, token)
    }
}

impl RedbMetaEngine {
    pub(crate) fn validate_tier_snapshot(
        &self,
        expected: &TierSnapshot,
        token: uuid::Uuid,
    ) -> Result<(), TierError> {
        if !expected.binding_published
            || (expected
                .attr
                .as_ref()
                .is_some_and(|a| a.kind == FileType::RegularFile)
                && !expected.published())
            || expected.fence() != Some(token)
            || &self.sample(expected.target.clone())? != expected
        {
            return Err(TierError::Stale);
        }
        Ok(())
    }
}

impl RedbMetaEngine {
    /// Verify exact published directory bindings in a single local view.
    /// Never fall back to walking the namespace when the reverse index is absent.
    pub(crate) fn tier_ancestry(&self, owner: &TierSnapshot) -> Result<(), TierError> {
        let tx = self.begin_write_txn()?;
        if &Self::tier_snapshot(&tx, owner.target.clone())? != owner {
            return Err(TierError::Stale);
        }
        let TierTarget::Entry { parent, name, ino } = &owner.target else {
            return Err(TierError::Unsupported);
        };
        // The merged link count can already exclude an alias whose unlink
        // has not reached the shared head. The controller counts inodes.
        if Self::get_base_attr_in_write_txn(&tx, *ino)?.is_none_or(|base| base.nlink != 1)
            || name.starts_with(b".")
        {
            return Err(TierError::Protected);
        }
        let mut ino = *parent;
        for _ in 0..64 {
            let choice = read(&tx, ino)?.choice;
            if matches!(choice, Some(crate::tier::TierChoice::Hot))
                || (matches!(choice, Some(crate::tier::TierChoice::Cold(_)))
                    && !(owner.cold_requested() && choice.as_ref() == owner.choice()))
            {
                return Err(TierError::Protected);
            }
            if ino == ROOT_INO {
                return Ok(());
            }
            let (parent, name) = {
                let index = tx
                    .open_table(BASE_DENTRIES_BY_INODE_TABLE)
                    .map_err(|e| MetaError::Storage(e.to_string()))?;
                let prefix = dentry_by_inode_prefix(ino);
                let mut rows = index.range(prefix.as_slice()..).map_err(MetaError::from)?;
                let (key, _) = rows
                    .next()
                    .transpose()
                    .map_err(MetaError::from)?
                    .ok_or(TierError::Unsupported)?;
                let (found, parent, name) = decode_dentry_by_inode_key(key.value())?;
                if found != ino
                    || rows
                        .next()
                        .transpose()
                        .map_err(MetaError::from)?
                        .is_some_and(|(k, _)| k.value().starts_with(&prefix))
                {
                    return Err(TierError::Unsupported);
                }
                if name.starts_with(b".") {
                    return Err(TierError::Protected);
                }
                (parent, name.to_vec())
            };
            let dir = Self::tier_snapshot(&tx, TierTarget::entry(parent, &name, ino))?;
            if !dir.binding_published
                || dir
                    .attr
                    .is_none_or(|d| d.kind != FileType::Directory || d.parent != parent)
            {
                return Err(TierError::Protected);
            }
            ino = parent;
        }
        Err(TierError::Unsupported)
    }
}

impl RedbMetaEngine {
    pub(crate) fn tier_binding(&self, ino: Ino) -> Result<Option<TierTarget>, TierError> {
        let tx = self.begin_read_txn()?;
        let index = tx
            .open_table(BASE_DENTRIES_BY_INODE_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let prefix = dentry_by_inode_prefix(ino);
        let mut rows = index.range(prefix.as_slice()..).map_err(MetaError::from)?;
        let Some((key, _)) = rows.next().transpose().map_err(MetaError::from)? else {
            return Ok(None);
        };
        let (found, parent, name) = decode_dentry_by_inode_key(key.value())?;
        if found != ino
            || rows
                .next()
                .transpose()
                .map_err(MetaError::from)?
                .is_some_and(|(k, _)| k.value().starts_with(&prefix))
        {
            return Ok(None);
        }
        Ok(Some(TierTarget::entry(parent, name, ino)))
    }
}

impl RedbMetaEngine {
    pub(crate) fn tier_index(
        &self,
        volume: TierSnapshot,
        token: uuid::Uuid,
    ) -> Result<tier::TierIndex, TierError> {
        tier::TierIndex::new(
            self.metadata_path.parent().ok_or(TierError::Unsupported)?,
            volume,
            token,
        )
    }

    pub(crate) fn tier_receipts(&self, after: u64) -> Result<Vec<tier::TierIntent>, TierError> {
        let tx = self.begin_read_txn()?;
        let table = tx
            .open_table(BASE_XATTRS_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let key = encode_xattr_key(tier::CONTROL_INO, &tier::journal_key(after));
        let prefix = &key[..key.len() - 20];
        let mut result = Vec::new();
        for row in table
            .range(key.as_slice()..)
            .map_err(MetaError::from)?
            .take(33)
        {
            let (k, v) = row.map_err(MetaError::from)?;
            if !k.value().starts_with(prefix) {
                break;
            }
            let (_, item) = tier::decode_journal(xattr_name_from_key(k.value()), v.value())?;
            if item.object > after {
                result.push(item)
            }
        }
        Ok(result)
    }
}
