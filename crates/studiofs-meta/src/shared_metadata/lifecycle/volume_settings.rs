//! Backend-neutral mutable `VolumeSettings` CAS, `umeta` S3 settings patch,
//! and shared volume lifecycle admin contracts (SFS-1038).

use crate::engine::{MetaError, MetaResult};
use crate::events::MetaEvent;
use crate::schema::FormatInfo;
use crate::shared_metadata::lifecycle::crypto::validate_volume_identity_match;
use crate::shared_metadata::ports::SharedMetadataFuture;
use crate::shared_metadata::types::{RemoteCallContext, SharedS3SettingsPatch};
use crate::trash::{CompressionPolicy, VolumeSettings};
use crate::volume_protocol::VolumeProtocol;

/// One logical mutation applied to shared [`VolumeSettings`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VolumeSettingsChange {
    /// Update recoverable trash retention period in whole days.
    TrashDays(u32),
    /// Update logical quota limit in bytes (`None` clears the limit).
    LogicalQuotaBytes(Option<u64>),
    /// Update default payload compression policy.
    Compression(CompressionPolicy),
    /// Apply initial settings during volume initialization.
    Initial {
        /// Initial compression policy.
        compression: CompressionPolicy,
        /// Initial trash retention days (`0` leaves default disabled).
        trash_days: u32,
    },
    /// Replace all mutable fields with those from `next_settings` while
    /// advancing the revision from the locked authoritative row.
    Replace(VolumeSettings),
}

impl VolumeSettingsChange {
    /// Applies this change to `settings` in place (without altering `revision`).
    pub fn apply_to(self, settings: &mut VolumeSettings) {
        match self {
            Self::TrashDays(days) => settings.trash.set_days(days),
            Self::LogicalQuotaBytes(bytes) => settings.logical_quota_bytes = bytes,
            Self::Compression(compression) => settings.compression = compression,
            Self::Initial {
                compression,
                trash_days,
            } => {
                settings.compression = compression;
                if trash_days > 0 {
                    settings.trash.set_days(trash_days);
                }
            }
            Self::Replace(next) => {
                let revision = settings.revision;
                *settings = next;
                settings.revision = revision;
            }
        }
    }
}

/// Result of evaluating a shared [`VolumeSettings`] compare-and-set transition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VolumeSettingsCasEvaluation {
    /// Revision matched; persist `settings`, append `event` with `encoded_payload`.
    Ready {
        /// Updated settings carrying `revision = previous + 1`.
        settings: VolumeSettings,
        /// `MetaEvent::SetVolumeSettings` ready for publication.
        event: MetaEvent,
        /// Serialized event payload bytes.
        encoded_payload: Vec<u8>,
        /// Serialized JSON bytes for `settings`.
        settings_json: Vec<u8>,
    },
    /// Stored revision did not match `expected_revision`; no mutation should commit.
    RevisionConflict {
        /// Current authoritative settings observed in the backend.
        current: VolumeSettings,
    },
}

/// Pure backend-neutral evaluation for a [`VolumeSettings`] update transaction.
///
/// Checks `expected_revision` (when `Some`), increments `revision` with overflow
/// protection, applies `change`, verifies protocol publishability via
/// [`crate::events::ensure_publishable`], and encodes the event and JSON bytes.
pub fn evaluate_volume_settings_cas(
    mut current: VolumeSettings,
    expected_revision: Option<u64>,
    change: VolumeSettingsChange,
    protocol: &VolumeProtocol,
) -> MetaResult<VolumeSettingsCasEvaluation> {
    if expected_revision.is_some_and(|expected| current.revision != expected) {
        return Ok(VolumeSettingsCasEvaluation::RevisionConflict { current });
    }
    current.revision = current
        .revision
        .checked_add(1)
        .ok_or_else(|| MetaError::Storage("volume settings revision overflow".to_owned()))?;
    change.apply_to(&mut current);
    let event = MetaEvent::SetVolumeSettings { settings: current };
    crate::events::ensure_publishable([&event], protocol)?;
    let encoded_payload = crate::events::encode_event(&event)?;
    let settings_json = serde_json::to_vec(&current)
        .map_err(|error| MetaError::Serialization(error.to_string()))?;
    Ok(VolumeSettingsCasEvaluation::Ready {
        settings: current,
        event,
        encoded_payload,
        settings_json,
    })
}

/// Validates immutable volume identity and applies mutable S3 fields from `patch`
/// to `current`, leaving volume UUID, name, and encryption fields untouched.
pub fn apply_shared_s3_settings_patch(
    current: &FormatInfo,
    volume_uuid: &str,
    expected_uuid: &str,
    patch: &SharedS3SettingsPatch,
) -> MetaResult<FormatInfo> {
    validate_volume_identity_match(expected_uuid, None, volume_uuid, None)?;
    if current.uuid != expected_uuid {
        return Err(MetaError::Storage(
            "shared format identity mismatch".to_owned(),
        ));
    }
    let mut updated = current.clone();
    if let Some(value) = &patch.endpoint {
        updated.endpoint = value.clone();
    }
    if let Some(value) = &patch.bucket {
        updated.bucket = value.clone();
    }
    if let Some(value) = &patch.access_key {
        updated.access_key = value.clone();
    }
    if let Some(value) = &patch.secret_key {
        updated.secret_key = value.clone();
    }
    if let Some(value) = &patch.region {
        updated.region = value.clone();
    }
    Ok(updated)
}

/// Resolved shared volume identity returned by [`SharedVolumeAdminBackend::resolve_volume_by_name`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedSharedVolumeRef {
    /// Backend numeric volume identifier.
    pub volume_id: i64,
    /// Immutable volume UUID.
    pub volume_uuid: String,
}

/// Backend-neutral admin contract for CLI `volume-settings` and `umeta`
/// commands so CLI modules never issue raw SQL or depend on a PostgreSQL driver.
pub trait SharedVolumeAdminBackend: Send + Sync {
    /// Resolves a unique volume by name, validating that its stored `FormatInfo`
    /// UUID and name match.
    fn resolve_volume_by_name<'a>(
        &'a self,
        name: &'a str,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, ResolvedSharedVolumeRef>;

    /// Reads shared [`VolumeSettings`] for `volume_id`, verifying that the
    /// volume's immutable UUID equals `expected_uuid`.
    fn read_verified_volume_settings<'a>(
        &'a self,
        volume_id: i64,
        expected_uuid: &'a str,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, VolumeSettings>;

    /// Applies one [`VolumeSettingsChange`] using a short-lived CLI publication
    /// session. Returns `Ok(None)` on revision CAS conflict.
    fn update_volume_settings<'a>(
        &'a self,
        volume_id: i64,
        expected_revision: Option<u64>,
        change: VolumeSettingsChange,
        client_id: &'a str,
        now_ms: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Option<VolumeSettings>>;

    /// Atomically updates mutable S3 settings (and optionally `trash_days`)
    /// using a short-lived CLI publication session.
    fn update_s3_settings<'a>(
        &'a self,
        volume_id: i64,
        expected_uuid: &'a str,
        patch: &'a SharedS3SettingsPatch,
        client_id: &'a str,
        now_ms: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, FormatInfo>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::FormatInfo;

    #[test]
    fn volume_settings_cas_validates_revision_and_advances_monotonically() {
        let protocol = VolumeProtocol::baseline();
        let initial = VolumeSettings::default();

        // Stale expected revision returns RevisionConflict without mutating.
        let conflict = evaluate_volume_settings_cas(
            initial,
            Some(5),
            VolumeSettingsChange::TrashDays(7),
            &protocol,
        )
        .unwrap();
        assert_eq!(
            conflict,
            VolumeSettingsCasEvaluation::RevisionConflict { current: initial }
        );

        // Matching revision increments revision and encodes SetVolumeSettings.
        let ready = evaluate_volume_settings_cas(
            initial,
            Some(0),
            VolumeSettingsChange::TrashDays(7),
            &protocol,
        )
        .unwrap();
        let VolumeSettingsCasEvaluation::Ready {
            settings,
            event,
            encoded_payload,
            settings_json,
        } = ready
        else {
            panic!("expected Ready");
        };
        assert_eq!(settings.revision, 1);
        assert_eq!(settings.trash.days(), 7);
        assert_eq!(event, MetaEvent::SetVolumeSettings { settings });
        assert!(!encoded_payload.is_empty());
        assert_eq!(
            VolumeSettings::decode_json(&settings_json).unwrap(),
            settings
        );
    }

    #[test]
    fn volume_settings_cas_initial_sets_compression_and_optional_trash_days() {
        let protocol = VolumeProtocol::baseline();
        let ready = evaluate_volume_settings_cas(
            VolumeSettings::default(),
            Some(0),
            VolumeSettingsChange::Initial {
                compression: CompressionPolicy::off(),
                trash_days: 14,
            },
            &protocol,
        )
        .unwrap();
        let VolumeSettingsCasEvaluation::Ready { settings, .. } = ready else {
            panic!("expected Ready");
        };
        assert_eq!(settings.revision, 1);
        assert_eq!(settings.compression, CompressionPolicy::off());
        assert_eq!(settings.trash.days(), 14);
    }

    #[test]
    fn s3_settings_patch_verifies_uuid_and_preserves_immutable_identity() {
        let current = FormatInfo::new(
            "vol".to_owned(),
            "uuid-1".to_owned(),
            crate::schema::FormatInfoDataStore {
                endpoint: "https://old.example.com".to_owned(),
                bucket: "old-bucket".to_owned(),
                access_key: "old-ak".to_owned(),
                secret_key: "old-sk".to_owned(),
                region: "us-east-1".to_owned(),
            },
            4,
        )
        .unwrap();
        let patch = SharedS3SettingsPatch {
            endpoint: Some("https://new.example.com".to_owned()),
            bucket: Some("new-bucket".to_owned()),
            access_key: Some("new-ak".to_owned()),
            secret_key: Some("new-sk".to_owned()),
            region: Some("eu-west-1".to_owned()),
            trash_days: Some(3),
        };

        assert!(apply_shared_s3_settings_patch(&current, "uuid-2", "uuid-1", &patch).is_err());
        assert!(apply_shared_s3_settings_patch(&current, "uuid-1", "uuid-2", &patch).is_err());

        let updated = apply_shared_s3_settings_patch(&current, "uuid-1", "uuid-1", &patch).unwrap();
        assert_eq!(updated.uuid, current.uuid);
        assert_eq!(updated.name, current.name);
        assert_eq!(updated.encryption, current.encryption);
        assert_eq!(updated.endpoint, "https://new.example.com");
        assert_eq!(updated.bucket, "new-bucket");
        assert_eq!(updated.access_key, "new-ak");
        assert_eq!(updated.secret_key, "new-sk");
        assert_eq!(updated.region, "eu-west-1");
    }
}
