use super::*;
use crate::events::MetaEvent;
use crate::shared_metadata::lifecycle::trash_authority::{
    RetainedAuthorityAction, advance_volume_settings_from_event,
    collect_removed_receipt_candidates, evaluate_retained_authority_transition,
    extract_checkpoint_retained_entries, retained_receipt_removal_error,
    verify_expiry_settings_revision,
};
use crate::trash::{RETAINED_RECEIPT_XATTR, VolumeSettings, decode_retained_entry};

pub(super) use crate::shared_metadata::replication::batching::is_retained_publication_rejection;
#[cfg(test)]
pub(super) use crate::shared_metadata::replication::batching::lost_terminal_records_in_txn;

/// Called after the publication's format-fenced metadata row lock. All receipt
/// comparisons and their namespace events commit in the same PG transaction.
/// `validate_expiry` gates a fresh expiry against the current shared settings revision;
/// historical seeding passes false because its policy is not yet restored.
pub(super) async fn apply_retained_authority<'a>(
    tx: &tokio_postgres::Transaction<'_>,
    volume: i64,
    events: impl IntoIterator<Item = &'a MetaEvent> + Clone,
    validate_expiry: bool,
    locked: &mut HashMap<i64, crate::trash::RetainedEntry>,
) -> MetaResult<()> {
    for event in events.clone() {
        let MetaEvent::SetXattr {
            ino, name, value, ..
        } = event
        else {
            continue;
        };
        if name != RETAINED_RECEIPT_XATTR {
            continue;
        }
        let incoming = decode_retained_entry(*ino, value)?;
        let receipt = i64::try_from(*ino)
            .map_err(|_| MetaError::Storage("trash receipt exceeds shared inode range".into()))?;
        // This transaction already holds the row lock and knows its record: an identical
        // record (each child-purge fence) needs no further round trip under the state lock.
        if locked.get(&receipt) == Some(&incoming) {
            continue;
        }
        let row = tx
            .query_opt(
                "SELECT record FROM trash_entry_authority WHERE vol=$1 AND receipt=$2 FOR UPDATE",
                &[&volume, &receipt],
            )
            .await
            .map_err(|error| PgMetaEngine::classify_pg_error("read retained authority", error))?;
        let current = match row {
            Some(row) => {
                let bytes: Vec<u8> = row.get(0);
                Some(decode_retained_entry(*ino, &bytes)?)
            }
            None => None,
        };
        match evaluate_retained_authority_transition(
            *ino,
            current.as_ref(),
            &incoming,
            validate_expiry,
        )? {
            RetainedAuthorityAction::AlreadyCurrent => {
                locked.insert(receipt, incoming);
            }
            RetainedAuthorityAction::Settle {
                required_expiry_settings_revision,
            } => {
                if let Some(required_revision) = required_expiry_settings_revision {
                    check_expiry_revision(tx, volume, *ino, required_revision).await?;
                }
                tx.execute(
                    "UPDATE trash_entry_authority SET record=$3 WHERE vol=$1 AND receipt=$2",
                    &[&volume, &receipt, value],
                )
                .await
                .map_err(|error| {
                    PgMetaEngine::classify_pg_error("settle retained authority", error)
                })?;
                locked.insert(receipt, incoming);
            }
            RetainedAuthorityAction::Admit => {
                tx.execute(
                    "INSERT INTO trash_entry_authority(vol,receipt,record) VALUES($1,$2,$3)",
                    &[&volume, &receipt, value],
                )
                .await
                .map_err(|error| {
                    PgMetaEngine::classify_pg_error("admit retained authority", error)
                })?;
                locked.insert(receipt, incoming);
            }
        }
    }
    reject_receipt_removal(tx, volume, events).await
}

/// Reject an expiry judged under superseded shared settings. Revisions never
/// repeat, so a rejected proposal stays rejected even if the period returns to
/// its old value. The caller holds the `metadata_state` row lock, so the
/// revision cannot change between this read and the commit.
async fn check_expiry_revision(
    tx: &tokio_postgres::Transaction<'_>,
    volume: i64,
    receipt: Ino,
    required_revision: u64,
) -> MetaResult<()> {
    let row = tx
        .query_one(
            "SELECT volume_settings FROM metadata_state WHERE vol=$1",
            &[&volume],
        )
        .await
        .map_err(|error| PgMetaEngine::classify_pg_error("read retained expiry revision", error))?;
    let bytes: Option<Vec<u8>> = row.get(0);
    verify_expiry_settings_revision(
        receipt,
        required_revision,
        shared_settings(bytes.as_deref())?.revision,
    )
}

/// The shared settings (absent settings mean the disabled default).
fn shared_settings(bytes: Option<&[u8]>) -> MetaResult<VolumeSettings> {
    Ok(bytes
        .map(VolumeSettings::decode_json)
        .transpose()?
        .unwrap_or_default())
}

fn checkpoint_receipt_id(ino: Ino) -> MetaResult<i64> {
    i64::try_from(ino)
        .map_err(|_| MetaError::Storage("trash receipt exceeds shared inode range".into()))
}

/// Rebuild the receipt authority projection inside the transaction that
/// replaces a volume's checkpoint and event log wholesale (`studiofs load`).
/// The caller must hold the volume lock and have proven the projection empty.
/// Checkpoint records are shared state at its cut; each later batch is
/// admitted by `apply_retained_authority`, exactly as on publication. It also
/// sets `metadata_state.volume_settings` (the caller has inserted the row) to
/// the checkpoint settings superseded by later tag-19 events.
/// `events` are `(batch_version, event_type, event_payload)` in log order.
pub async fn seed_retained_authority<'a>(
    tx: &tokio_postgres::Transaction<'_>,
    volume: i64,
    checkpoint: &[u8],
    checkpoint_version: i64,
    events: &mut (dyn Iterator<Item = (i64, &'a str, &'a [u8])> + Send),
) -> MetaResult<()> {
    let checkpoint = crate::snapshot::ServingCheckpoint::decode(checkpoint).map_err(|error| {
        MetaError::Serialization(format!("serving checkpoint decode failed: {error}"))
    })?;
    for entry in extract_checkpoint_retained_entries(&checkpoint.xattrs) {
        let (ino, value) = entry?;
        let receipt = checkpoint_receipt_id(ino)?;
        tx.execute(
            "INSERT INTO trash_entry_authority(vol,receipt,record) VALUES($1,$2,$3)",
            &[&volume, &receipt, &value],
        )
        .await
        .map_err(|error| PgMetaEngine::classify_pg_error("seed retained authority", error))?;
    }
    let mut settings = checkpoint.volume_settings;
    let mut batch = Vec::new();
    let mut locked = HashMap::new();
    let mut events = events.peekable();
    while let Some((version, event_type, payload)) = events.next() {
        if version <= checkpoint_version {
            continue;
        }
        let event = crate::events::decode_event_with_type(event_type, payload)?;
        advance_volume_settings_from_event(&mut settings, &event)?;
        batch.push(event);
        if events.peek().is_none_or(|next| next.0 != version) {
            apply_retained_authority(tx, volume, &batch, false, &mut locked).await?;
            batch.clear();
        }
    }
    // The trash-days CAS row (`set_shared_trash_days`) must continue from the
    // settled revision, not restart from the default.
    let settings = serde_json::to_vec(&settings)
        .map_err(|error| MetaError::Serialization(error.to_string()))?;
    let updated = tx
        .execute(
            "UPDATE metadata_state SET volume_settings=$2 WHERE vol=$1",
            &[&volume, &settings],
        )
        .await
        .map_err(|error| PgMetaEngine::classify_pg_error("seed volume settings", error))?;
    if updated != 1 {
        return Err(MetaError::Storage(
            "seed volume settings requires the loaded metadata_state row".into(),
        ));
    }
    Ok(())
}

/// A published receipt keeps its inode and record in base: a delayed client
/// proves its terminal record lost only from that replayed winner.
async fn reject_receipt_removal<'a>(
    tx: &tokio_postgres::Transaction<'_>,
    volume: i64,
    events: impl IntoIterator<Item = &'a MetaEvent> + Clone,
) -> MetaResult<()> {
    let removed = collect_removed_receipt_candidates(events, |ino| {
        i64::try_from(ino)
            .map_err(|_| MetaError::Storage(format!("inode {ino} exceeds the shared BIGINT range")))
    })?;
    if removed.is_empty() {
        return Ok(());
    }
    // Rows admitted earlier in this same batch are visible to this query.
    let row = tx
        .query_opt(
            "SELECT receipt FROM trash_entry_authority WHERE vol=$1 AND receipt=ANY($2::BIGINT[]) LIMIT 1",
            &[&volume, &removed],
        )
        .await
        .map_err(|error| PgMetaEngine::classify_pg_error("read removed retained receipts", error))?;
    match row {
        Some(row) => Err(retained_receipt_removal_error(row.get::<_, i64>(0))),
        None => Ok(()),
    }
}

use crate::shared_metadata::replication::retained as common_retained;
pub(super) use crate::shared_metadata::replication::retained::RETAINED_LIFECYCLE_INTERVAL;
pub use crate::shared_metadata::replication::retained::RetainedLifecycleSweep;
use crate::shared_metadata::replication::retained::RetainedLosses;

impl PgMetaEngine {
    /// Background trash lifecycle. Candidates come from the shared authority
    /// rows, never from scanning local xattrs. Delegated to the backend-neutral
    /// coordinator in `crate::shared_metadata::replication::retained` via
    /// [`crate::shared_metadata::SharedRetainedAuthorityPort`].
    pub fn run_retained_lifecycle_once(
        &self,
        now_unix_secs: u64,
    ) -> MetaResult<RetainedLifecycleSweep> {
        use crate::trash::MetaVolumeSettings;
        let settings = self.local.volume_settings()?;
        if settings.trash.existing_entry_days() == 0 {
            return Ok(RetainedLifecycleSweep::default());
        }
        let adapter = self.shared_adapter();
        let volume_id = self.volume_id;
        let command_timeout = self.port_deadline_budget();
        let shared_entries = self.run_async(async move {
            let ctx = crate::shared_metadata::RemoteCallContext::with_timeout(
                command_timeout,
                tokio_util::sync::CancellationToken::new(),
            );
            adapter
                .list_retained_authority(volume_id, &ctx)
                .await
                .map_err(crate::shared_metadata::SharedMetadataError::into_meta_error)
        })?;
        common_retained::apply_retained_lifecycle_sweep(
            &self.local,
            &self.open_handle_inodes,
            &self.retained_orphan_cursor,
            now_unix_secs,
            shared_entries,
            |receipt, settings_revision| {
                self.mutate(|local| {
                    local
                        .request_retained_purge_at(
                            receipt,
                            crate::trash::RetainedPurgeReason::Expired { settings_revision },
                            now_unix_secs,
                        )
                        .map(|_| ())
                })
            },
            |receipt, open| {
                self.mutate(|local| local.settle_retained_purge(receipt, |ino| open.contains(&ino)))
            },
            |ino, timestamp, unacked| {
                self.mutate_with_hint(
                    |local| {
                        if self
                            .open_handle_inodes
                            .lock()
                            .map_err(|_| {
                                MetaError::Storage("open handle registry poisoned".into())
                            })?
                            .contains_key(&ino)
                        {
                            return Ok(crate::engine::OrphanInodeFinalization::Deferred);
                        }
                        local.finalize_orphan_inode_guarded(ino, timestamp, Some(unacked))
                    },
                    |_| PendingMutationHint::Unknown,
                )
            },
        )
    }

    #[cfg(test)]
    pub(super) fn finalize_deferred_orphans_batch(
        &self,
        now_unix_secs: u64,
        batch_limit: usize,
        sweep: &mut RetainedLifecycleSweep,
    ) -> MetaResult<usize> {
        common_retained::finalize_deferred_orphans_batch(
            &self.local,
            &self.open_handle_inodes,
            &self.retained_orphan_cursor,
            now_unix_secs,
            batch_limit,
            sweep,
            |ino, timestamp, unacked| {
                self.mutate_with_hint(
                    |local| {
                        if self
                            .open_handle_inodes
                            .lock()
                            .map_err(|_| {
                                MetaError::Storage("open handle registry poisoned".into())
                            })?
                            .contains_key(&ino)
                        {
                            return Ok(crate::engine::OrphanInodeFinalization::Deferred);
                        }
                        local.finalize_orphan_inode_guarded(ino, timestamp, Some(unacked))
                    },
                    |_| PendingMutationHint::Unknown,
                )
            },
        )
    }

    /// Local terminal receipt records that lost: a different shared terminal
    /// outcome, or an expiry judged under superseded shared settings.
    pub(super) fn losing_retained_terminal_records(
        &self,
        events: &[MetaEvent],
        ranges: &[LocalEventRange],
    ) -> MetaResult<RetainedLosses> {
        let adapter = self.shared_adapter();
        let local = Arc::clone(&self.local);
        let flushed_event_seq = self.flushed_event_seq.load(Ordering::SeqCst);
        let local_version = self.local_version.load(Ordering::SeqCst);
        let volume_id = self.volume_id;
        let command_timeout = self.port_deadline_budget();
        let max_batches = usize::try_from(self.sync_max_batches_per_page).unwrap_or(64);
        let max_bytes =
            usize::try_from(self.sync_max_response_bytes_per_page).unwrap_or(8 * 1024 * 1024);
        let events = events.to_vec();
        let ranges = ranges.to_vec();
        self.run_async(async move {
            let ctx = crate::shared_metadata::RemoteCallContext::with_timeout(
                command_timeout,
                tokio_util::sync::CancellationToken::new(),
            );
            common_retained::classify_losing_retained_terminal_records_via_ports(
                &local,
                flushed_event_seq,
                local_version,
                volume_id,
                &events,
                &ranges,
                max_batches,
                max_bytes,
                adapter.as_ref(),
                adapter.as_ref(),
                adapter.as_ref(),
                adapter.as_ref(),
                &ctx,
            )
            .await
        })
    }

    #[cfg(test)]
    pub(super) fn shared_retained_content_epochs(
        &self,
        events: &[MetaEvent],
    ) -> MetaResult<HashMap<Ino, u64>> {
        let adapter = self.shared_adapter();
        let volume_id = self.volume_id;
        let command_timeout = self.port_deadline_budget();
        let max_batches = usize::try_from(self.sync_max_batches_per_page).unwrap_or(64);
        let max_bytes =
            usize::try_from(self.sync_max_response_bytes_per_page).unwrap_or(8 * 1024 * 1024);
        let events = events.to_vec();
        self.run_async(async move {
            let ctx = crate::shared_metadata::RemoteCallContext::with_timeout(
                command_timeout,
                tokio_util::sync::CancellationToken::new(),
            );
            common_retained::shared_retained_content_epochs_via_ports(
                adapter.as_ref(),
                adapter.as_ref(),
                volume_id,
                &events,
                max_batches,
                max_bytes,
                &ctx,
            )
            .await
        })
    }
}

#[cfg(test)]
mod checkpoint_retained_tests {
    use super::*;

    #[test]
    fn retained_checkpoint_range_error_precedes_later_decode_error() {
        let ino = i64::MAX as u64 + 1;
        let key = |ino: Ino| [ino.to_le_bytes().as_slice(), RETAINED_RECEIPT_XATTR].concat();
        let receipt = crate::trash::RetainedEntry {
            version: 1,
            revision: 0,
            receipt: ino,
            inode: 100,
            original_parent: 1,
            original_name: b"clip.mov".to_vec(),
            deleted_at_unix_secs: 1_700_000_000,
            state: crate::trash::RetainedEntryState::Retained,
        };
        let xattrs = [
            (key(ino), serde_json::to_vec(&receipt).unwrap()),
            (key(50), b"invalid json".to_vec()),
        ];

        let validate = || -> MetaResult<()> {
            for entry in extract_checkpoint_retained_entries(&xattrs) {
                checkpoint_receipt_id(entry?.0)?;
            }
            Ok(())
        };
        assert!(matches!(
            validate(),
            Err(MetaError::Storage(message)) if message == "trash receipt exceeds shared inode range"
        ));
    }
}
