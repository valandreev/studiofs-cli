//! Backend-neutral mutable `VolumeSettings` CAS, `umeta` S3 settings patch,
//! and shared volume lifecycle admin contracts (SFS-1038).

use crate::engine::{MetaError, MetaResult};
use crate::events::MetaEvent;
use crate::schema::FormatInfo;
use crate::shared_metadata::types::SharedS3SettingsPatch;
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
/// `crate::events::ensure_publishable`, and encodes the event and JSON bytes.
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
    mut current: FormatInfo,
    expected_uuid: &str,
    patch: &SharedS3SettingsPatch,
) -> MetaResult<FormatInfo> {
    if current.uuid != expected_uuid {
        return Err(MetaError::Storage(
            "shared format identity mismatch".to_owned(),
        ));
    }
    if let Some(value) = &patch.endpoint {
        current.endpoint = value.clone();
    }
    if let Some(value) = &patch.bucket {
        current.bucket = value.clone();
    }
    if let Some(value) = &patch.access_key {
        current.access_key = value.clone();
    }
    if let Some(value) = &patch.secret_key {
        current.secret_key = value.clone();
    }
    if let Some(value) = &patch.region {
        current.region = value.clone();
    }
    Ok(current)
}

/// Ensures the patched `(endpoint, bucket)` still matches the target verified
/// before the update transaction began.
pub fn verify_patched_s3_target(
    format: &FormatInfo,
    expected_s3_target: Option<(&str, &str)>,
) -> MetaResult<()> {
    if let Some((expected_endpoint, expected_bucket)) = expected_s3_target
        && (format.endpoint != expected_endpoint || format.bucket != expected_bucket)
    {
        return Err(MetaError::Storage(
            "shared S3 settings changed concurrently before commit; retry the umeta command"
                .to_owned(),
        ));
    }
    Ok(())
}

/// Resolved shared volume identity returned by [`SharedVolumeAdminBackend::resolve_volume_by_name`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedSharedVolumeRef {
    /// Backend numeric volume identifier.
    pub volume_id: i64,
    /// Immutable volume UUID.
    pub volume_uuid: String,
}

/// Errors reported when resolving the shared volume for `umeta --meta`.
#[derive(Debug, thiserror::Error)]
pub enum SharedVolumeLookupError {
    /// The backend could not query shared volume metadata.
    #[error("could not find shared volume metadata")]
    Query,
    /// No volume has the requested name.
    #[error("volume was not found in shared PostgreSQL metadata")]
    NotFound,
    /// Multiple volumes have the requested name.
    #[error("volume name is ambiguous in shared PostgreSQL metadata")]
    Ambiguous,
    /// The stored volume format could not be decoded.
    #[error("shared volume format is invalid")]
    InvalidFormat,
    /// The format's identity differs from the volume row or the requested name.
    #[error("shared volume identity mismatch")]
    IdentityMismatch,
}

/// Diagnostic returned when reading settings for a bound volume.
#[derive(Debug, thiserror::Error)]
pub enum SharedVolumeSettingsReadError {
    /// The shared volume UUID differs from the local binding.
    #[error("shared volume identity mismatch")]
    IdentityMismatch,
    /// The backend query failed. Keep the original driver diagnostic.
    #[error(transparent)]
    Query(Box<dyn std::error::Error + Send + Sync>),
    /// The stored settings could not be decoded.
    #[error(transparent)]
    Metadata(#[from] MetaError),
}

/// Boxed future returned by an object-safe volume admin session.
pub type VolumeAdminFuture<'a, T> = std::pin::Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A short-lived admin session shared by lookup and mutation within one CLI command.
pub trait SharedVolumeAdminBackend: Send {
    /// Resolves a unique volume by name and verifies its stored format identity.
    fn resolve_volume_by_name<'a>(
        &'a mut self,
        name: &'a str,
    ) -> VolumeAdminFuture<'a, Result<ResolvedSharedVolumeRef, SharedVolumeLookupError>>;

    /// Reads the stored shared [`FormatInfo`] after verifying the volume UUID.
    fn read_verified_format_info<'a>(
        &'a mut self,
        volume_id: i64,
        expected_uuid: &'a str,
    ) -> VolumeAdminFuture<'a, Result<FormatInfo, SharedVolumeLookupError>>;

    /// Reads shared settings after verifying the volume UUID.
    fn read_verified_volume_settings<'a>(
        &'a mut self,
        volume_id: i64,
        expected_uuid: &'a str,
    ) -> VolumeAdminFuture<'a, Result<VolumeSettings, SharedVolumeSettingsReadError>>;

    /// Applies one settings change. Returns `Ok(None)` on revision CAS conflict.
    fn update_volume_settings<'a>(
        &'a mut self,
        volume_id: i64,
        expected_revision: Option<u64>,
        change: VolumeSettingsChange,
        client_id: &'a str,
        now_ms: i64,
    ) -> VolumeAdminFuture<'a, MetaResult<Option<VolumeSettings>>>;

    /// Atomically updates mutable S3 settings and optional trash retention days.
    ///
    /// When `expected_s3_target` is `Some((endpoint, bucket))`, the update must
    /// refuse without writing if the patched format's endpoint or bucket differs.
    fn update_s3_settings<'a>(
        &'a mut self,
        volume_id: i64,
        expected_uuid: &'a str,
        patch: &'a SharedS3SettingsPatch,
        expected_s3_target: Option<(&'a str, &'a str)>,
        client_id: &'a str,
        now_ms: i64,
    ) -> VolumeAdminFuture<'a, MetaResult<FormatInfo>>;

    /// Closes the session and waits for its connection task to stop.
    fn close(self: Box<Self>) -> VolumeAdminFuture<'static, ()>;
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

        assert!(apply_shared_s3_settings_patch(current.clone(), "uuid-2", &patch).is_err());

        let updated = apply_shared_s3_settings_patch(current.clone(), "uuid-1", &patch).unwrap();
        assert_eq!(updated.uuid, current.uuid);
        assert_eq!(updated.name, current.name);
        assert_eq!(updated.encryption, current.encryption);
        assert_eq!(updated.endpoint, "https://new.example.com");
        assert_eq!(updated.bucket, "new-bucket");
        assert_eq!(updated.access_key, "new-ak");
        assert_eq!(updated.secret_key, "new-sk");
        assert_eq!(updated.region, "eu-west-1");

        verify_patched_s3_target(&updated, None).unwrap();
        verify_patched_s3_target(&updated, Some(("https://new.example.com", "new-bucket")))
            .unwrap();
        let err =
            verify_patched_s3_target(&updated, Some(("https://other.example.com", "new-bucket")))
                .expect_err("endpoint mismatch must be refused");
        assert!(err.to_string().contains("changed concurrently"), "{err}");
        let err =
            verify_patched_s3_target(&updated, Some(("https://new.example.com", "other-bucket")))
                .expect_err("bucket mismatch must be refused");
        assert!(err.to_string().contains("changed concurrently"), "{err}");
    }
}
