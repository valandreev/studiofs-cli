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

type Key = redb::OwnedAccessGuard<&'static [u8]>;

/// A single buffered row per table. A range never extends beyond this parent.
struct Cursor<V: redb::Value + 'static> {
    rows: redb::OwnedRange<&'static [u8], V>,
    head: Option<(Key, redb::OwnedAccessGuard<V>)>,
}

impl<V: redb::Value + 'static> Cursor<V> {
    fn new(
        table: redb::ReadOnlyTable<&'static [u8], V>,
        parent: Ino,
        after: &[u8],
    ) -> MetaResult<Self> {
        use std::ops::Bound::{Excluded, Unbounded};
        let start = encode_dentry_key(parent, after);
        let end = prefix_successor(&dentry_prefix(parent));
        let bounds = (
            Excluded(start.as_slice()),
            end.as_ref().map_or(Unbounded, |b| Excluded(b.as_ref())),
        );
        let mut rows = table.range_owned(bounds)?;
        let head = rows.next().transpose()?;
        Ok(Self { rows, head })
    }

    fn key(&self) -> Option<&[u8]> {
        self.head.as_ref().map(|(k, _)| k.value())
    }

    fn take_at(&mut self, key: &[u8]) -> MetaResult<Option<redb::OwnedAccessGuard<V>>> {
        if self.key() != Some(key) {
            return Ok(None);
        }
        let value = self.head.take().map(|(_, v)| v);
        self.head = self.rows.next().transpose()?;
        Ok(value)
    }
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

    fn walk_lookup(
        &self,
        parent: Ino,
        name: &[u8],
        principal: &str,
        exact: bool,
    ) -> MetaResult<OrderedChild> {
        let txn = &self.txn;
        let mut row = OrderedChild {
            name: name.to_vec(),
            attr: None,
            scratch: false,
            access: None,
        };
        let ino = if parent == ROOT_INO && name == b"." {
            ROOT_INO
        } else {
            let scratch = txn.open_table(SCRATCH_DENTRIES).map_err(storage)?;
            let scratch_inodes = txn.open_table(SCRATCH_INODES).map_err(storage)?;
            let found = if exact {
                let key = encode_dentry_key(parent, name);
                scratch
                    .get(key.as_slice())?
                    .map(|ino| (name.to_vec(), ino.value()))
            } else {
                super::scratch::find_scratch_dentry_in_table(&scratch, parent, name)?
            };
            if let Some((stored, ino)) = found {
                row.name = stored;
                row.scratch = true;
                row.attr = RedbMetaEngine::get_attr_from_opened_table(&scratch_inodes, ino)?;
                ino
            } else if scratch_inodes.get(parent)?.is_some() {
                return Ok(row);
            } else {
                let Some(entry) = RedbMetaEngine::lookup_in_read_snapshot(
                    txn,
                    parent,
                    name,
                    exact,
                    true,
                    |raw| row.name = raw.to_vec(),
                )?
                else {
                    return Ok(row);
                };
                entry.ino
            }
        };
        if !row.scratch {
            // As in ordered_children, differing current attrs have local authority.
            row.attr =
                match RedbMetaEngine::resolve_attr_with_preference_in_read_snapshot(txn, ino, true)
                {
                    Ok(attr) => Some(attr),
                    Err(MetaError::InodeNotFound(_)) if ino != ROOT_INO => None,
                    Err(err) => return Err(err),
                };
        }
        if let Some(lookup) = super::acl::open_acl_lookup(txn)? {
            row.access = lookup(ino, principal)?;
        }
        Ok(row)
    }

    fn ordered_children<'a>(
        &'a self,
        parent: Ino,
        after: &[u8],
        principal: &'a str,
    ) -> MetaResult<Box<dyn Iterator<Item = MetaResult<OrderedChild>> + 'a>> {
        let txn = &self.txn;
        let mut current = Cursor::new(
            txn.open_table(DENTRIES_TABLE).map_err(storage)?,
            parent,
            after,
        )?;
        let mut base = Cursor::new(
            txn.open_table(BASE_DENTRIES_TABLE).map_err(storage)?,
            parent,
            after,
        )?;
        let mut scratch = Cursor::new(
            txn.open_table(SCRATCH_DENTRIES).map_err(storage)?,
            parent,
            after,
        )?;
        let tombstones = txn.open_table(DENTRY_TOMBSTONES_TABLE).map_err(storage)?;
        let current_inodes = txn.open_table(INODES_TABLE).map_err(storage)?;
        let base_inodes = txn.open_table(BASE_INODES_TABLE).map_err(storage)?;
        let inode_tombstones = txn.open_table(INODE_TOMBSTONES_TABLE).map_err(storage)?;
        let scratch_inodes = txn.open_table(SCRATCH_INODES).map_err(storage)?;
        let scratch_parent = scratch_inodes.get(parent)?.is_some();
        let lifecycle = txn.open_table(INODE_LIFECYCLE_TABLE).map_err(storage)?;
        let graph = txn.open_table(REGULAR_FILE_BASE_TABLE).map_err(storage)?;
        let filter = RedbMetaEngine::remote_namespace_visibility_filter_enabled_in_read_txn(txn)?;
        let acl = super::acl::open_acl_lookup(txn)?;
        let mut next = move || -> MetaResult<Option<OrderedChild>> {
            let Some(key) = [current.key(), base.key(), scratch.key()]
                .into_iter()
                .flatten()
                .min()
            else {
                return Ok(None);
            };
            let key = key.to_vec();
            let local = current.take_at(&key)?;
            let published = base.take_at(&key)?;
            let scratch_ino = scratch.take_at(&key)?;
            let current_value = local.as_ref().map(|v| v.value());
            let base_value = published.as_ref().map(|v| v.value());
            let mut attr = None;
            // Mirrored rows do not confer local authority. As in exact lookup,
            // a base-only or identical row must pass remote visibility.
            if !scratch_parent
                && let Some(bytes) = current_value.or(base_value)
                && tombstones.get(key.as_slice())?.is_none()
            {
                let entry: DirEntryValue = decode(bytes)?;
                let overlay = current_value.is_some() && current_value != base_value;
                if !filter
                    || overlay
                    || RedbMetaEngine::remote_namespace_entry_visible_from_opened_tables(
                        &base_inodes,
                        &current_inodes,
                        &inode_tombstones,
                        &lifecycle,
                        &graph,
                        &entry,
                    )?
                {
                    // Different inode bytes imply overlay authority. Identical
                    // rows yield the same attributes in either preference order.
                    attr = match RedbMetaEngine::resolve_attr_from_opened_tables(
                        &base_inodes,
                        &current_inodes,
                        &inode_tombstones,
                        entry.ino,
                        true,
                    ) {
                        Ok(attr) => Some(attr),
                        Err(MetaError::InodeNotFound(_)) => None,
                        Err(e) => return Err(e),
                    };
                }
            }
            let is_scratch = attr.is_none() && scratch_ino.is_some();
            if is_scratch && let Some(ino) = scratch_ino {
                // As in readdir_scratch, an orphan name is invisible. Keep
                // its key for progress and propagate real read/decode errors.
                attr = RedbMetaEngine::get_attr_from_opened_table(&scratch_inodes, ino.value())?;
            }
            let access = match (&acl, &attr) {
                (Some(lookup), Some(attr)) => lookup(attr.ino, principal)?,
                _ => None,
            };
            let (_, name) = decode_dentry_key(&key)?;
            Ok(Some(OrderedChild {
                name: name.to_vec(),
                attr,
                scratch: is_scratch,
                access,
            }))
        };
        Ok(Box::new(std::iter::from_fn(move || next().transpose())))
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

#[cfg(feature = "postgres")]
impl RedbMetaEngine {
    pub(crate) fn backup_name_absent(&self, parent: Ino, name: &[u8]) -> MetaResult<bool> {
        let txn = self.begin_read_txn()?;
        let key = encode_dentry_key(parent, name);
        let (entry, _) = Self::lookup_merged_exact_key_from_opened_tables(
            &txn.open_table(BASE_DENTRIES_TABLE).map_err(storage)?,
            &txn.open_table(DENTRIES_TABLE).map_err(storage)?,
            &txn.open_table(DENTRY_TOMBSTONES_TABLE).map_err(storage)?,
            &key,
        )?;
        Ok(entry.is_none())
    }
}
