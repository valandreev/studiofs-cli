//! Checks that a portable restore keeps the volume and its ID space together.

use super::{ALLOCATOR_COUNTERS, SharedVolumeRestore};
use crate::allocator_state::{COUNTER_BITS, MAX_NAMESPACE};
use crate::events::{MetaEvent, decode_event_with_type};
use crate::schema::{DirEntryValue, FormatInfo, InodeAttr, RegularFileBaseState, SliceRecord};
use crate::snapshot::ServingCheckpoint;
use crate::trash::{RETAINED_RECEIPT_XATTR, RetainedEntryState, decode_retained_entry};
use crate::{MetaError, MetaResult};

impl SharedVolumeRestore<'_> {
    /// Checks the registration fields that must survive backend rebinding.
    pub fn validated_format(&self) -> MetaResult<FormatInfo> {
        let format = crate::decode_format_info(self.state.format_info)?;
        if self.name.trim().is_empty()
            || self.uuid.trim().is_empty()
            || format.name != self.name
            || format.uuid != self.uuid
            || u32::try_from(self.block_size) != Ok(format.block_size)
            || u16::try_from(self.state.format_version) != Ok(format.format_version)
        {
            return Err(MetaError::Storage(
                "dump volume registration disagrees with its format".into(),
            ));
        }
        Ok(format)
    }

    /// PostgreSQL reserves the slot before the first namespace grant, in
    /// separate transactions. The reverse order is never a fresh registration.
    pub(crate) fn allocator_counter(&self, name: &'static str) -> MetaResult<Option<u64>> {
        let mut rows = self.rows.counters().filter(|row| row.name == name);
        let Some(row) = rows.next() else {
            if self.state.checkpoint_version == 0
                && (name == ALLOCATOR_COUNTERS[1]
                    || self
                        .rows
                        .counters()
                        .all(|row| row.name != ALLOCATOR_COUNTERS[1]))
            {
                return Ok(None);
            }
            return Err(MetaError::Storage("missing dump allocator counter".into()));
        };
        if rows.next().is_some() {
            return Err(MetaError::Storage(
                "duplicate dump allocator counter".into(),
            ));
        }
        let next = u64::try_from(row.value).map_err(|_| {
            MetaError::Storage(format!("the dump's allocator counter {name} is negative"))
        })?;
        // The shared namespace starts at 1 and advances by one pair per grant.
        if name == ALLOCATOR_COUNTERS[1]
            && (next.is_multiple_of(2) || next > u64::from(MAX_NAMESPACE))
        {
            return Err(MetaError::Storage(
                "invalid dump allocator namespace".into(),
            ));
        }
        Ok(Some(next))
    }

    /// Check the next IDs against the checkpoint and every retained event,
    /// including references removed later. Gaps are reservations, never reusable.
    pub fn validate_allocators(&self) -> MetaResult<()> {
        let slot = self.allocator_counter(ALLOCATOR_COUNTERS[0])?;
        let namespace = self.allocator_counter(ALLOCATOR_COUNTERS[1])?;
        let checkpoint = ServingCheckpoint::decode(self.state.checkpoint)
            .map_err(|_| MetaError::Serialization("invalid restore checkpoint".into()))?;
        let mut highest = checkpoint_max_id(checkpoint)?;
        for row in self.rows.events() {
            if let Some(value) = row.client_id.and_then(|id| id.strip_prefix("client-slot:"))
                && !matches!(value.parse::<u64>(), Ok(id) if id < slot.unwrap_or(0))
            {
                return Err(MetaError::Storage(
                    "dump client slot is outside its allocation".into(),
                ));
            }
            let event = decode_event_with_type(row.event_type, row.event_payload)?;
            // Initialization can publish settings before the first mount.
            if namespace.is_none() && !matches!(event, MetaEvent::SetVolumeSettings { .. }) {
                return Err(MetaError::Storage("missing dump allocator counters".into()));
            }
            highest = highest.max(event_max_id(&event)?);
        }
        if highest >> COUNTER_BITS >= namespace.unwrap_or(1) {
            return Err(MetaError::Storage(
                "dump allocator does not cover stored IDs".into(),
            ));
        }
        Ok(())
    }
}

fn slice_max_id<'a>(slices: impl Iterator<Item = &'a SliceRecord>) -> u64 {
    slices
        .filter_map(|s| s.payload.as_ref().map(|p| p.object_id))
        .max()
        .unwrap_or(0)
}

fn checkpoint_max_id(checkpoint: ServingCheckpoint) -> MetaResult<u64> {
    let mut highest = 0;
    for (ino, bytes) in checkpoint.inodes {
        let attr: InodeAttr = postcard::from_bytes(&bytes)
            .map_err(|_| MetaError::Serialization("invalid checkpoint inode".into()))?;
        highest = highest.max(ino).max(attr.ino).max(attr.parent);
    }
    for (key, bytes) in checkpoint.dentries {
        let (parent, _) = crate::redb_engine::layout::decode_dentry_key(&key)?;
        let entry: DirEntryValue = postcard::from_bytes(&bytes)
            .map_err(|_| MetaError::Serialization("invalid checkpoint dentry".into()))?;
        highest = highest.max(parent).max(entry.ino);
    }
    for (ino, bytes) in checkpoint.regular_file_base {
        let graph: RegularFileBaseState = postcard::from_bytes(&bytes)
            .map_err(|_| MetaError::Serialization("invalid checkpoint file graph".into()))?;
        let slices = graph
            .chunks
            .values()
            .flat_map(|chunk| chunk.slices.values());
        highest = highest.max(ino).max(slice_max_id(slices));
    }
    for (alias, canonical) in checkpoint.directory_aliases {
        highest = highest.max(alias).max(canonical);
    }
    for (ino, _) in checkpoint.symlinks {
        highest = highest.max(ino);
    }
    for (key, value) in checkpoint.xattrs {
        let (ino, name) = crate::redb_engine::layout::decode_dentry_key(&key)?;
        highest = highest.max(xattr_max_id(ino, name, &value)?);
    }
    for (key, _) in checkpoint.acl_rules {
        highest = highest.max(crate::redb_engine::layout::decode_dentry_key(&key)?.0);
    }
    Ok(highest)
}

fn xattr_max_id(ino: u64, name: &[u8], value: &[u8]) -> MetaResult<u64> {
    if name != RETAINED_RECEIPT_XATTR {
        return Ok(ino);
    }
    let entry = decode_retained_entry(ino, value)?;
    let highest = ino.max(entry.inode).max(entry.original_parent);
    Ok(match entry.state {
        RetainedEntryState::Restored { parent, .. } => highest.max(parent),
        _ => highest,
    })
}

fn event_max_id(event: &MetaEvent) -> MetaResult<u64> {
    Ok(match event {
        MetaEvent::SetVolumeSettings { .. } => 0,
        MetaEvent::SetAttr { attr } => attr.ino.max(attr.parent),
        MetaEvent::RemoveAttr { ino }
        | MetaEvent::RemoveRegularFileGraph { ino }
        | MetaEvent::SetSymlinkTarget { ino, .. }
        | MetaEvent::RemoveXattr { ino, .. }
        | MetaEvent::SetAclRule { ino, .. }
        | MetaEvent::RemoveAclRule { ino, .. } => *ino,
        MetaEvent::SetXattr {
            ino, name, value, ..
        } => xattr_max_id(*ino, name, value)?,
        MetaEvent::RemoveEntry { parent, .. } | MetaEvent::RemoveLocalEntry { parent, .. } => {
            *parent
        }
        MetaEvent::AddEntry { parent, entry, .. } => (*parent).max(entry.ino),
        MetaEvent::RenameEntry {
            parent,
            new_parent,
            entry,
            displaced_set_attr,
            displaced_remove_attr_ino,
            moved_dir_attr,
            old_parent_attr,
            new_parent_attr,
            ..
        } => {
            let highest = (*parent)
                .max(*new_parent)
                .max(entry.ino)
                .max(displaced_remove_attr_ino.unwrap_or(0));
            [
                displaced_set_attr,
                moved_dir_attr,
                old_parent_attr,
                new_parent_attr,
            ]
            .into_iter()
            .filter_map(|a| a.as_ref().as_ref())
            .fold(highest, |id, attr| id.max(attr.ino).max(attr.parent))
        }
        MetaEvent::PublishRegularFileBaseSlices { ino, chunk_slices }
        | MetaEvent::ReplaceRegularFileBaseSlices { ino, chunk_slices }
        | MetaEvent::SetRegularFileOverlaySlices { ino, chunk_slices } => (*ino).max(slice_max_id(
            chunk_slices.iter().flat_map(|(_, slices)| slices),
        )),
        MetaEvent::AddPendingDeletion { object_id, .. }
        | MetaEvent::RemovePendingDeletion { object_id } => *object_id,
    })
}
