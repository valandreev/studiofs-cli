//! Backend-neutral recoverable trash authority policy (SFS-1038).
//!
//! Encapsulates the single-winner CAS rules for `trash_entry_authority`,
//! expiry settings-revision validation, receipt removal rejection, idempotent
//! `trash_publication_receipts` lookup, and `seed_retained_authority`
//! checkpoint/event extraction for `studiofs load`.

use crate::engine::{MetaError, MetaResult};
use crate::events::MetaEvent;
use crate::redb_engine::RedbMetaEngine;
use crate::shared_metadata::replication::batching::{
    RETAINED_CONFLICTING_TRANSITION, RETAINED_NO_SHARED_ADMISSION, RETAINED_RECEIPT_REMOVAL,
    RETAINED_STALE_EXPIRY,
};
use crate::trash::{
    RETAINED_RECEIPT_XATTR, RetainedEntry, RetainedEntryState, RetainedPurgeReason, VolumeSettings,
};
use crate::types::Ino;

/// Storage action decided by [`evaluate_retained_authority_transition`] for one
/// incoming retained-receipt xattr event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RetainedAuthorityAction {
    /// Receipt already exists with identical content; no write required.
    AlreadyCurrent,
    /// First shared admission (`revision == 0`, `state == Retained`).
    Admit,
    /// Single-winner terminal transition (`Retained -> Restored | PurgeRequested`, `revision == 1`).
    Settle {
        /// When `Some`, the backend must verify that the current shared
        /// [`VolumeSettings::revision`] still equals this revision before committing.
        required_expiry_settings_revision: Option<u64>,
    },
}

/// Pure single-winner CAS evaluation for a retained-entry authority record.
///
/// Mirrors the exact invariant enforced inside `publish_event_batch` and
/// `seed_retained_authority`:
/// - When no authority row exists, only initial admission (`state == Retained`
///   and `revision == 0`) is permitted.
/// - When an authority row already exists:
///   - An identical record is an idempotent no-op (`AlreadyCurrent`).
///   - Otherwise, only a single transition from `Retained` to `revision == 1`
///     that changes solely `(state, revision)` is accepted (`Settle`).
///   - If `validate_expiry` is true and the transition is an `Expired` purge,
///     `required_expiry_settings_revision` carries the settings revision that
///     must match the locked shared [`VolumeSettings::revision`].
pub fn evaluate_retained_authority_transition(
    ino: Ino,
    current: Option<&RetainedEntry>,
    incoming: &RetainedEntry,
    validate_expiry: bool,
) -> MetaResult<RetainedAuthorityAction> {
    match current {
        Some(existing) => {
            if existing == incoming {
                return Ok(RetainedAuthorityAction::AlreadyCurrent);
            }
            let mut transitioned = existing.clone();
            transitioned.state = incoming.state.clone();
            transitioned.revision = incoming.revision;
            if existing.state != RetainedEntryState::Retained
                || incoming.revision != 1
                || transitioned != *incoming
            {
                return Err(MetaError::Storage(format!(
                    "retained entry {ino} {RETAINED_CONFLICTING_TRANSITION}"
                )));
            }
            let required_expiry_settings_revision = if validate_expiry {
                match incoming.state {
                    RetainedEntryState::PurgeRequested {
                        reason: RetainedPurgeReason::Expired { settings_revision },
                    } => Some(settings_revision),
                    _ => None,
                }
            } else {
                None
            };
            Ok(RetainedAuthorityAction::Settle {
                required_expiry_settings_revision,
            })
        }
        None => {
            if incoming.state != RetainedEntryState::Retained || incoming.revision != 0 {
                return Err(MetaError::Storage(RETAINED_NO_SHARED_ADMISSION.to_owned()));
            }
            Ok(RetainedAuthorityAction::Admit)
        }
    }
}

/// Validates that an expiry purge's settings revision still matches the
/// authoritative shared [`VolumeSettings::revision`].
pub fn verify_expiry_settings_revision(
    receipt: Ino,
    required_revision: u64,
    shared_settings_revision: u64,
) -> MetaResult<()> {
    if shared_settings_revision != required_revision {
        return Err(MetaError::Storage(format!(
            "retained entry {receipt} {RETAINED_STALE_EXPIRY}"
        )));
    }
    Ok(())
}

/// Builds the canonical error for an attempted retained receipt removal.
#[must_use]
pub fn retained_receipt_removal_error(ino: impl std::fmt::Display) -> MetaError {
    MetaError::Storage(format!("retained entry {ino} {RETAINED_RECEIPT_REMOVAL}"))
}

/// Inspects an event batch for forbidden retained-receipt removals.
///
/// Immediately rejects any `RemoveXattr` targeting [`RETAINED_RECEIPT_XATTR`],
/// and returns the candidate inodes from `RemoveAttr` / displaced `RenameEntry`
/// that the backend must verify do not exist in `trash_entry_authority`.
pub fn collect_removed_receipt_candidates(events: &[MetaEvent]) -> MetaResult<Vec<Ino>> {
    let mut removed = Vec::new();
    for event in events {
        match event {
            MetaEvent::RemoveXattr { ino, name } if name == RETAINED_RECEIPT_XATTR => {
                return Err(retained_receipt_removal_error(ino));
            }
            MetaEvent::RemoveAttr { ino }
            | MetaEvent::RenameEntry {
                displaced_remove_attr_ino: Some(ino),
                ..
            } => removed.push(*ino),
            _ => {}
        }
    }
    Ok(removed)
}

/// Evaluates whether a `trash_publication_receipts` lookup indicates an
/// already-committed idempotent publication.
#[must_use]
pub const fn check_retained_publication_receipt(existing_version: Option<i64>) -> Option<i64> {
    existing_version
}

/// Extracts and validates all retained-entry authority records present in a
/// serving checkpoint's xattr table for `studiofs load` (`seed_retained_authority`).
pub fn extract_checkpoint_retained_entries(
    xattrs: &[(Vec<u8>, Vec<u8>)],
) -> MetaResult<Vec<(Ino, Vec<u8>)>> {
    let mut entries = Vec::new();
    for (key, value) in xattrs {
        let Some((ino_bytes, name)) = key.split_first_chunk::<8>() else {
            continue;
        };
        if name != RETAINED_RECEIPT_XATTR {
            continue;
        }
        let ino = u64::from_le_bytes(*ino_bytes);
        RedbMetaEngine::decode_retained_entry(ino, value)?;
        entries.push((ino, value.clone()));
    }
    Ok(entries)
}

/// Advances `settings` by replaying any newer `MetaEvent::SetVolumeSettings`
/// events in log order (used when seeding retained authority on `studiofs load`).
pub fn advance_volume_settings_from_event(
    settings: &mut VolumeSettings,
    event: &MetaEvent,
) -> MetaResult<()> {
    if let MetaEvent::SetVolumeSettings { settings: next } = event
        && settings.is_superseded_by(next)?
    {
        *settings = *next;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_retained(receipt: Ino, state: RetainedEntryState, revision: u64) -> RetainedEntry {
        RetainedEntry {
            version: 1,
            revision,
            receipt,
            inode: 100,
            original_parent: 1,
            original_name: b"clip.mov".to_vec(),
            deleted_at_unix_secs: 1_700_000_000,
            state,
        }
    }

    #[test]
    fn admission_requires_retained_state_and_revision_zero() {
        let valid = sample_retained(50, RetainedEntryState::Retained, 0);
        assert_eq!(
            evaluate_retained_authority_transition(50, None, &valid, true).unwrap(),
            RetainedAuthorityAction::Admit
        );

        let wrong_rev = sample_retained(50, RetainedEntryState::Retained, 1);
        assert!(evaluate_retained_authority_transition(50, None, &wrong_rev, true).is_err());

        let wrong_state = sample_retained(
            50,
            RetainedEntryState::PurgeRequested {
                reason: RetainedPurgeReason::User,
            },
            0,
        );
        assert!(evaluate_retained_authority_transition(50, None, &wrong_state, true).is_err());
    }

    #[test]
    fn single_winner_cas_accepts_first_terminal_and_rejects_conflicting_second() {
        let initial = sample_retained(50, RetainedEntryState::Retained, 0);
        let restored = sample_retained(
            50,
            RetainedEntryState::Restored {
                parent: 1,
                name: b"clip.mov".to_vec(),
            },
            1,
        );
        let expired = sample_retained(
            50,
            RetainedEntryState::PurgeRequested {
                reason: RetainedPurgeReason::Expired {
                    settings_revision: 3,
                },
            },
            1,
        );

        // Idempotent repeat of identical record.
        assert_eq!(
            evaluate_retained_authority_transition(50, Some(&initial), &initial, true).unwrap(),
            RetainedAuthorityAction::AlreadyCurrent
        );

        // Valid terminal transition from Retained -> Restored.
        assert_eq!(
            evaluate_retained_authority_transition(50, Some(&initial), &restored, true).unwrap(),
            RetainedAuthorityAction::Settle {
                required_expiry_settings_revision: None,
            }
        );

        // Valid terminal transition from Retained -> Expired records required settings revision.
        assert_eq!(
            evaluate_retained_authority_transition(50, Some(&initial), &expired, true).unwrap(),
            RetainedAuthorityAction::Settle {
                required_expiry_settings_revision: Some(3),
            }
        );
        // Historical seeding skips expiry revision check.
        assert_eq!(
            evaluate_retained_authority_transition(50, Some(&initial), &expired, false).unwrap(),
            RetainedAuthorityAction::Settle {
                required_expiry_settings_revision: None,
            }
        );

        // Conflicting second terminal transition after Restored is rejected.
        let err = evaluate_retained_authority_transition(50, Some(&restored), &expired, true)
            .unwrap_err();
        assert!(err.to_string().contains(RETAINED_CONFLICTING_TRANSITION));
    }

    #[test]
    fn expiry_revision_and_receipt_removal_checks_fail_closed() {
        assert!(verify_expiry_settings_revision(50, 3, 3).is_ok());
        let err = verify_expiry_settings_revision(50, 3, 4).unwrap_err();
        assert!(err.to_string().contains(RETAINED_STALE_EXPIRY));

        let xattr_remove = vec![MetaEvent::RemoveXattr {
            ino: 50,
            name: RETAINED_RECEIPT_XATTR.to_vec(),
        }];
        let err = collect_removed_receipt_candidates(&xattr_remove).unwrap_err();
        assert!(err.to_string().contains(RETAINED_RECEIPT_REMOVAL));

        let attr_remove = vec![MetaEvent::RemoveAttr { ino: 50 }];
        assert_eq!(
            collect_removed_receipt_candidates(&attr_remove).unwrap(),
            vec![50]
        );
    }
}
