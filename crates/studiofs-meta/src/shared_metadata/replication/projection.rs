//! Shared event folding for publication and restored checkpoint tails.
use crate::events::MetaEvent;
use crate::schema::{ChunkId, PayloadRefState, SliceRecord};
use std::collections::{BTreeMap, BTreeSet};

/// Object ids of the `Published` slices in a base chunk map.
fn published_object_ids(chunk_slices: &[(ChunkId, Vec<SliceRecord>)]) -> BTreeSet<u64> {
    chunk_slices
        .iter()
        .flat_map(|(_, slices)| slices.iter())
        .filter(|slice| slice.payload_state == PayloadRefState::Published)
        .filter_map(|slice| slice.payload.as_ref().map(|payload| payload.object_id))
        .collect()
}

/// Applies one event to the per-inode published object sets: a later event for
/// the same inode overrides an earlier one, and removal events clear the set.
/// `load` folds a restored tail with the same rule (SFS-1165).
pub(crate) fn fold_inode_objects(after: &mut BTreeMap<u64, BTreeSet<u64>>, event: &MetaEvent) {
    if let Some((ino, chunk_slices)) = event.base_slices() {
        after.insert(ino, published_object_ids(chunk_slices));
        return;
    }
    match event {
        MetaEvent::RemoveRegularFileGraph { ino } | MetaEvent::RemoveAttr { ino } => {
            after.insert(*ino, BTreeSet::new());
        }
        MetaEvent::RenameEntry {
            displaced_remove_attr_ino: Some(ino),
            ..
        } => {
            after.insert(*ino, BTreeSet::new());
        }
        _ => {}
    }
}
