//! A short owner-local bridge over shared replay pruning. Only complete
//! committed batches are visible. Replay never waits for a tier consumer.
use crate::shared_metadata::replication::remote_apply::DecodedReplayBatch;
use crate::{MetaEvent, shared_metadata::replication::projection::fold_inode_objects};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, OnceLock, Weak},
};

type Edges = Vec<(u64, u64)>;
type Window = Mutex<VecDeque<(i64, Edges)>>;
#[derive(Default)]
pub(crate) struct Capture(OnceLock<Mutex<Weak<Window>>>);
pub(crate) type Reader = Arc<Window>;

impl Capture {
    pub(crate) fn subscribe(&self) -> Result<Reader, super::TierError> {
        let mut slot = self
            .0
            .get_or_init(Default::default)
            .lock()
            .map_err(|_| super::TierError::Stale)?;
        let reader = slot.upgrade().unwrap_or_default();
        *slot = Arc::downgrade(&reader);
        Ok(reader)
    }
    pub(crate) fn prepare(&self, batches: &[DecodedReplayBatch]) -> Option<impl FnOnce() + use<>> {
        let reader = self.0.get()?.try_lock().ok()?.upgrade()?;
        if batches.len() > 32 {
            return None;
        }
        let additions = project(batches)?;
        Some(move || {
            if let Ok(mut window) = reader.try_lock() {
                for item in additions {
                    if window.len() >= 128 {
                        window.pop_front();
                    }
                    window.push_back(item);
                }
            }
        })
    }
}

pub(crate) fn project(batches: &[DecodedReplayBatch]) -> Option<Vec<(i64, Edges)>> {
    let mut result = Vec::new();
    let mut remaining = 4096usize;
    for batch in batches {
        let mut images = std::collections::BTreeMap::new();
        for event in &batch.events {
            remaining = remaining.checked_sub(1)?;
            if let Some((ino, chunks)) = event.base_slices() {
                if ino <= crate::types::ROOT_INO {
                    return None;
                }
                for (_, slices) in chunks {
                    remaining = remaining.checked_sub(1 + slices.len())?;
                }
                fold_inode_objects(&mut images, event);
            } else if !matches!(
                event,
                MetaEvent::SetAttr { .. }
                    | MetaEvent::AddEntry { .. }
                    | MetaEvent::SetRegularFileOverlaySlices { .. }
            ) {
                return None;
            }
        }
        let mut edges = Vec::new();
        for (ino, ids) in images {
            for id in ids {
                if id == 0 || edges.len() >= 32 {
                    return None;
                }
                edges.push((ino, id));
            }
        }
        result.push((batch.batch_version, edges));
    }
    Some(result)
}

pub(crate) fn read(reader: &Reader, from: i64, to: i64) -> Option<Edges> {
    let window = reader.lock().ok()?;
    let mut result = Vec::new();
    for v in from.checked_add(1)?..=to {
        let edges = &window.iter().find(|(head, _)| *head == v)?.1;
        if result.len() + edges.len() > 32 {
            return None;
        }
        result.extend_from_slice(edges);
    }
    Some(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::*;
    fn publication(v: i64, id: u64) -> DecodedReplayBatch {
        DecodedReplayBatch {
            batch_version: v,
            is_self_batch: false,
            events: vec![MetaEvent::PublishRegularFileBaseSlices {
                ino: 5,
                chunk_slices: vec![(
                    ChunkId(0),
                    vec![SliceRecord {
                        slice_id: SliceId(1),
                        order: SliceOrder(1),
                        range: SliceRange::new(0, 10).unwrap(),
                        payload: Some(PayloadRef::new_full(id, 10)),
                        payload_state: PayloadRefState::Published,
                    }],
                )],
            }],
        }
    }
    #[test]
    fn replay_bridge_requires_commits_and_rejects_holes_and_eviction() {
        let capture = Capture::default();
        assert!(capture.prepare(&[publication(1, 2)]).is_none());
        let reader = capture.subscribe().unwrap();
        let commit = capture.prepare(&[publication(1, 2)]).unwrap();
        assert!(read(&reader, 0, 1).is_none());
        commit();
        assert_eq!(read(&reader, 0, 1), Some(vec![(5, 2)]));
        capture.prepare(&[publication(3, 4)]).unwrap()();
        assert!(read(&reader, 0, 3).is_none());
        for v in 4..=150 {
            capture.prepare(&[publication(v, v as u64 + 3)]).unwrap()();
        }
        assert_eq!(reader.lock().unwrap().len(), 128);
        assert!(read(&reader, 0, 1).is_none());
        assert!(read(&reader, 117, 150).is_none());
        assert_eq!(read(&reader, 118, 150).unwrap().len(), 32);
        drop(reader);
        assert!(capture.prepare(&[publication(151, 999)]).is_none());
    }

    #[test]
    fn only_the_final_published_image_of_each_batch_is_accounted() {
        let mut batch = publication(1, 7);
        batch.events.extend(publication(1, 8).events);
        assert_eq!(project(&[batch]), Some(vec![(1, vec![(5, 8)])]));
    }
}
