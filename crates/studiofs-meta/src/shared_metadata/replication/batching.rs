//! Backend-neutral bounded event batching, retained child-purge grouping,
//! publication retry digests, and retained terminal record classification.

use std::collections::BTreeSet;
use std::ops::Range;

use sha2::{Digest, Sha256};

use crate::engine::{MetaError, MetaResult};
use crate::events::{MetaEvent, encode_event};
use crate::redb_engine::{RedbMetaEngine, RedbWriteTransaction};
use crate::shared_metadata::{EncodedEvent, EncodedEventBatch};
use crate::trash::{RETAINED_RECEIPT_XATTR, RetainedEntryState, decode_retained_entry};

/// Default chunk size used to size batch allocations.
pub(crate) const EVENT_INSERT_CHUNK_SIZE: usize = 512;

// Match the page query's sizing expression: two BIGINT columns plus a
// conservative four-byte varlena header for each TEXT column.
const EVENT_FIXED_RESPONSE_BYTES: i64 = 8 + 8 + 4 + 4;

pub(crate) use crate::shared_metadata::error::{
    RETAINED_CONFLICTING_TRANSITION, RETAINED_NO_SHARED_ADMISSION, RETAINED_RECEIPT_REMOVAL,
    RETAINED_STALE_EXPIRY,
};

/// Conservative response byte estimate for one encoded event row.
pub(crate) fn encoded_event_response_bytes(
    event_type: &str,
    payload_len: usize,
    client_id: &str,
) -> MetaResult<i64> {
    let payload_len = i64::try_from(payload_len)
        .map_err(|_| MetaError::Storage("event payload length exceeds BIGINT".to_string()))?;
    let event_type_len = i64::try_from(event_type.len())
        .map_err(|_| MetaError::Storage("event type length exceeds BIGINT".to_string()))?;
    let client_id_len = i64::try_from(client_id.len())
        .map_err(|_| MetaError::Storage("client ID length exceeds BIGINT".to_string()))?;

    EVENT_FIXED_RESPONSE_BYTES
        .checked_add(event_type_len)
        .and_then(|bytes| bytes.checked_add(client_id_len))
        .and_then(|bytes| bytes.checked_add(payload_len))
        .ok_or_else(|| MetaError::Storage("event response size exceeds BIGINT".to_string()))
}

/// Retry identity of one publication. The publisher is part of it: an identical
/// batch from a peer is its own publication, which must reach the event log under
/// that peer's client id rather than being absorbed by the first client's receipt.
pub(crate) fn publication_digest(
    client_id: &str,
    events: &[MetaEvent],
) -> MetaResult<Option<[u8; 32]>> {
    if !events.iter().any(
        |event| matches!(event, MetaEvent::SetXattr { name, .. } if name == RETAINED_RECEIPT_XATTR),
    ) {
        return Ok(None);
    }
    let mut digest = Sha256::new();
    digest.update(b"studiofs-retained-publication-v2");
    digest.update((client_id.len() as u64).to_le_bytes());
    digest.update(client_id.as_bytes());
    for event in events {
        let bytes = encode_event(event)?;
        digest.update((bytes.len() as u64).to_le_bytes());
        digest.update(bytes);
    }
    Ok(Some(digest.finalize().into()))
}

/// Returns `true` if `error` represents a retained-entry authority rejection.
pub(crate) fn is_retained_publication_rejection(error: &MetaError) -> bool {
    let MetaError::Storage(message) = error else {
        return false;
    };
    message == RETAINED_NO_SHARED_ADMISSION
        || message
            .strip_prefix("retained entry ")
            .and_then(|message| message.split_once(' '))
            .is_some_and(|(_, reason)| {
                matches!(
                    reason,
                    RETAINED_CONFLICTING_TRANSITION
                        | RETAINED_STALE_EXPIRY
                        | RETAINED_RECEIPT_REMOVAL
                )
            })
}

/// Length of an atomic projected event group starting at `start` so batch
/// splitting never separates a retained child-purge fence from its paired
/// mutations or a regular-file publication from its following attributes.
pub(crate) fn projected_event_group_len(events: &[MetaEvent], start: usize) -> usize {
    if let [
        MetaEvent::PublishRegularFileBaseSlices {
            ino: published_ino, ..
        },
        MetaEvent::SetAttr { attr },
        ..,
    ] = events.get(start..).unwrap_or_default()
        && *published_ino == attr.ino
    {
        return 2;
    }
    let Some(MetaEvent::SetXattr {
        ino, name, value, ..
    }) = events.get(start)
    else {
        return 1;
    };
    if name != RETAINED_RECEIPT_XATTR {
        return 1;
    }
    let Ok(entry) = decode_retained_entry(*ino, value) else {
        return 1;
    };
    if entry.state != RetainedEntryState::Retained {
        return 1;
    }
    let receipt = entry.receipt;
    let Some(tail) = events.get(start + 1..) else {
        return 1;
    };
    match tail {
        [
            MetaEvent::SetAttr { attr: p_attr },
            MetaEvent::RemoveAttr { ino: c_ino },
            MetaEvent::RemoveEntry { parent, .. },
            ..,
        ] if p_attr.kind == crate::FileType::Directory
            && *parent == p_attr.ino
            && *c_ino != receipt =>
        {
            4
        }
        [
            MetaEvent::RemoveEntry { parent, .. },
            MetaEvent::SetAttr { attr: c_attr },
            MetaEvent::SetAttr { attr: p_attr },
            ..,
        ] if *parent == p_attr.ino
            && p_attr.kind == crate::FileType::Directory
            && c_attr.ino != *parent =>
        {
            4
        }
        [
            MetaEvent::RemoveEntry { parent, .. },
            MetaEvent::RemoveAttr { .. },
            MetaEvent::SetAttr { attr: p_attr },
            ..,
        ] if *parent == p_attr.ino && p_attr.kind == crate::FileType::Directory => 4,
        [
            MetaEvent::RemoveEntry { parent, .. },
            MetaEvent::PublishRegularFileBaseSlices { ino: c1, .. },
            MetaEvent::SetAttr { attr: c2 },
            ..,
        ] if *c1 == c2.ino && *parent != receipt => 4,
        [
            MetaEvent::PublishRegularFileBaseSlices { ino: c1, .. },
            MetaEvent::SetAttr { attr: c2 },
            ..,
        ] if *c1 == c2.ino => 3,
        _ => 1,
    }
}

/// Directory creation and removal each journal three rows. The parent
/// snapshot can precede the binding. Projection and batching must use
/// the same cut, or a replay page can expose a count without its child.
pub(crate) fn directory_group_len(events: &[MetaEvent]) -> usize {
    use crate::FileType;
    use MetaEvent::*;
    match events {
        [
            SetAttr { attr: child },
            SetAttr { attr: p },
            AddEntry { parent, entry, .. },
            ..,
        ]
        | [
            SetAttr { attr: child },
            AddEntry { parent, entry, .. },
            SetAttr { attr: p },
            ..,
        ] if entry.kind == FileType::Directory && child.ino == entry.ino && p.ino == *parent => 3,
        [
            SetAttr { attr: p },
            RemoveAttr { ino },
            RemoveEntry { parent, .. },
            ..,
        ] if p.kind == FileType::Directory && p.ino == *parent && *ino != *parent => 3,
        _ => 1,
    }
}

/// Splits projected events into replay-bounded [`EncodedEventBatch`]es while
/// keeping every retained child-purge group atomic within a single batch.
///
/// On [`MetaError::EventTooLarge`], `oversized_event_span` names the projected
/// indices to reject together: the single event, or its whole child-purge group.
pub(crate) fn split_projected_event_batches(
    events: Vec<MetaEvent>,
    client_id: &str,
    max_response_bytes: i64,
    oversized_event_span: &mut Option<Range<usize>>,
    protect_directories: bool,
) -> MetaResult<Vec<EncodedEventBatch>> {
    let mut batches = Vec::new();
    let batch_capacity = events.len().min(EVENT_INSERT_CHUNK_SIZE);
    let mut batch_events = Vec::with_capacity(batch_capacity);
    let mut batch_response_bytes = 0_i64;
    let mut batch_payload_bytes = 0_i64;

    let mut event_index = 0usize;
    while event_index < events.len() {
        let mut group_len = projected_event_group_len(&events, event_index);
        if protect_directories && group_len == 1 {
            group_len = directory_group_len(&events[event_index..]);
        }
        let mut group_encoded = Vec::with_capacity(group_len);
        let mut group_response_bytes = 0_i64;
        let mut group_payload_bytes = 0_i64;
        for offset in 0..group_len {
            let idx = event_index + offset;
            let event = &events[idx];
            let payload = encode_event(event)?;
            let payload_len = i64::try_from(payload.len()).map_err(|_| {
                MetaError::Storage("event payload length exceeds BIGINT".to_string())
            })?;
            let event_response_bytes =
                encoded_event_response_bytes(event.kind(), payload.len(), client_id)?;
            if event_response_bytes > max_response_bytes {
                // Rejecting one member would leave the rest publishable without its fence.
                *oversized_event_span = Some(event_index..event_index + group_len);
                return Err(MetaError::EventTooLarge {
                    estimated: event_response_bytes,
                    limit: max_response_bytes,
                });
            }
            group_response_bytes = group_response_bytes
                .checked_add(event_response_bytes)
                .ok_or_else(|| {
                    MetaError::Storage("event response size exceeds BIGINT".to_string())
                })?;
            group_payload_bytes =
                group_payload_bytes
                    .checked_add(payload_len)
                    .ok_or_else(|| {
                        MetaError::Storage("event payload size exceeds BIGINT".to_string())
                    })?;
            group_encoded.push(payload);
        }
        if group_response_bytes > max_response_bytes {
            *oversized_event_span = Some(event_index..event_index + group_len);
            return Err(MetaError::EventTooLarge {
                estimated: group_response_bytes,
                limit: max_response_bytes,
            });
        }

        let would_exceed = batch_response_bytes
            .checked_add(group_response_bytes)
            .is_none_or(|bytes| bytes > max_response_bytes);
        // Replay reconciles serving renames against the final base of
        // each batch. If a replacement moves again in the same batch,
        // the displaced mirror can survive until after the parent count
        // is refreshed. Finish the replacement first, even when the
        // next batch fits in the same replay page.
        let replaced_directory = protect_directories
            && matches!(batch_events.last(), Some(EncodedEvent {
                event: MetaEvent::RenameEntry { entry, displaced_remove_attr_ino: Some(_), .. },
                ..
            }) if entry.kind == crate::FileType::Directory);
        if !batch_events.is_empty() && (would_exceed || replaced_directory) {
            batches.push(EncodedEventBatch {
                events: std::mem::take(&mut batch_events),
                payload_bytes: batch_payload_bytes,
            });
            batch_response_bytes = 0;
            batch_payload_bytes = 0;
        }

        batch_response_bytes = batch_response_bytes
            .checked_add(group_response_bytes)
            .ok_or_else(|| MetaError::Storage("event response size exceeds BIGINT".to_string()))?;
        batch_payload_bytes = batch_payload_bytes
            .checked_add(group_payload_bytes)
            .ok_or_else(|| MetaError::Storage("event payload size exceeds BIGINT".to_string()))?;
        for (offset, payload) in group_encoded.into_iter().enumerate() {
            batch_events.push(EncodedEvent {
                event: events[event_index + offset].clone(),
                payload,
            });
        }
        event_index += group_len;
    }

    if !batch_events.is_empty() {
        batches.push(EncodedEventBatch {
            events: batch_events,
            payload_bytes: batch_payload_bytes,
        });
    }
    Ok(batches)
}

/// Indices of local terminal receipt records that provably lost: base already
/// holds a different terminal record for the same receipt. The only shared
/// writer commits that winner with its own publication, so base replays it
/// before any later self batch is matched, and no successful self batch can
/// carry the loser. A rejected or still unclassified record has no such proof
/// and stays pending.
pub(crate) fn lost_terminal_records_in_txn(
    txn: &RedbWriteTransaction<'_>,
    events: &[MetaEvent],
) -> MetaResult<BTreeSet<usize>> {
    let terminal = |ino, bytes: &[u8]| {
        decode_retained_entry(ino, bytes)
            .ok()
            .filter(|entry| entry.state != RetainedEntryState::Retained)
    };
    let mut lost = BTreeSet::new();
    for (index, event) in events.iter().enumerate() {
        let MetaEvent::SetXattr {
            ino, name, value, ..
        } = event
        else {
            continue;
        };
        if name != RETAINED_RECEIPT_XATTR {
            continue;
        }
        if let Some(local) = terminal(*ino, value) {
            if RedbMetaEngine::base_retained_record_in_txn(txn, *ino)?
                .and_then(|bytes| terminal(*ino, &bytes))
                .is_some_and(|winner| winner != local)
            {
                lost.insert(index);
            }
        } else if let Some(span) = RedbMetaEngine::child_purge_event_span(events, index)
            && RedbMetaEngine::base_retained_record_in_txn(txn, span.receipt)?
                .and_then(|bytes| terminal(span.receipt, &bytes))
                .is_some()
        {
            for pos in index..=span.end {
                lost.insert(pos);
            }
        }
    }
    Ok(lost)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quarantine_directory_groups_do_not_straddle_the_replay_limit() {
        use crate::schema::{DirEntryValue, InodeAttr};
        use crate::types::FileType;
        use MetaEvent::*;
        let parent = SetAttr {
            attr: InodeAttr::new_dir(2, 1, 0, 0, 0o700),
        };
        let mkdir = vec![
            SetAttr {
                attr: InodeAttr::new_dir(3, 2, 0, 0, 0o700),
            },
            parent.clone(),
            AddEntry {
                parent: 2,
                name: b"child".to_vec(),
                entry: DirEntryValue {
                    ino: 3,
                    kind: FileType::Directory,
                },
            },
        ];
        let rmdir = vec![
            parent,
            RemoveAttr { ino: 3 },
            RemoveEntry {
                parent: 2,
                name: b"child".to_vec(),
            },
        ];
        for group in [mkdir, rmdir] {
            let limit = group
                .iter()
                .map(|e| {
                    encoded_event_response_bytes(e.kind(), encode_event(e).unwrap().len(), "x")
                        .unwrap()
                })
                .sum::<i64>();
            let mut events = vec![RemoveAttr { ino: 9 }];
            events.extend(group);
            let ordinary =
                split_projected_event_batches(events.clone(), "x", limit, &mut None, false)
                    .unwrap();
            assert!(ordinary[0].events.len() > 1);
            let batches =
                split_projected_event_batches(events.clone(), "x", limit, &mut None, true).unwrap();
            assert_eq!(
                batches.iter().map(|b| b.events.len()).collect::<Vec<_>>(),
                [1, 3]
            );
            let mut span = None;
            assert!(matches!(
                split_projected_event_batches(events, "x", limit - 1, &mut span, true),
                Err(MetaError::EventTooLarge { .. })
            ));
            assert_eq!(span, Some(1..4));
        }
    }

    #[test]
    fn rustcrypto_retained_publication_digest() {
        let event = MetaEvent::SetXattr {
            ino: 7,
            name: RETAINED_RECEIPT_XATTR.to_vec(),
            value: b"receipt".to_vec(),
            flags: 1,
        };
        assert_eq!(
            publication_digest("client", &[event]).unwrap(),
            Some([
                0x80, 0x23, 0xae, 0xd0, 0x87, 0x75, 0xdf, 0x66, 0x84, 0x78, 0x39, 0x32, 0x09, 0x70,
                0x3f, 0x3e, 0x1c, 0x92, 0x73, 0x2c, 0x7b, 0x2d, 0x01, 0xa6, 0xa1, 0xd1, 0xa4, 0x7a,
                0xfa, 0xea, 0x84, 0x12
            ])
        );
    }
}
