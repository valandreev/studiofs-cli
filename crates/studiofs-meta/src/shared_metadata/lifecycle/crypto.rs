//! Backend-neutral volume identity and active encryption key policy (SFS-1038).
//!
//! Separates volume provisioning identity validation and active crypto key
//! representation from PostgreSQL `volumes` / `volume_crypto_keys` DDL and SQL.
//! Key material is always redacted in [`std::fmt::Debug`].

use std::fmt;

use crate::engine::{MetaError, MetaResult};
use crate::schema::EncryptionConfig;

/// Canonical lifecycle state for a newly provisioned active volume crypto key.
pub const ACTIVE_CRYPTO_KEY_STATE: &str = "active";

/// Active volume encryption key record persisted during volume initialization.
///
/// [`fmt::Debug`] redacts `key_material` so secret bytes never appear in logs
/// or error diagnostics.
#[derive(Clone, PartialEq, Eq)]
pub struct VolumeCryptoKeyRecord {
    /// Positive key identifier (`active_crypto_key_id`).
    pub key_id: u32,
    /// Cipher algorithm identifier (for example `aes-256-gcm`).
    pub algorithm: &'static str,
    /// Raw volume master key bytes.
    pub key_material: Vec<u8>,
    /// Lifecycle state (`"active"` for newly initialized volumes).
    pub state: &'static str,
}

impl fmt::Debug for VolumeCryptoKeyRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VolumeCryptoKeyRecord")
            .field("key_id", &self.key_id)
            .field("algorithm", &self.algorithm)
            .field("key_material", &"<redacted>")
            .field("state", &self.state)
            .finish()
    }
}

impl VolumeCryptoKeyRecord {
    /// Builds an active key record from a validated [`EncryptionConfig`].
    pub fn from_encryption(encryption: &EncryptionConfig) -> MetaResult<Self> {
        if encryption.volume_master_key.iter().all(|&b| b == 0) {
            return Err(MetaError::Storage(
                "volume master key material must not be all zeros".to_owned(),
            ));
        }
        if encryption.active_key_id == 0 {
            return Err(MetaError::Storage(
                "active encryption key id must be positive".to_owned(),
            ));
        }
        Ok(Self {
            key_id: encryption.active_key_id,
            algorithm: encryption.algorithm.as_str(),
            key_material: encryption.volume_master_key.to_vec(),
            state: ACTIVE_CRYPTO_KEY_STATE,
        })
    }
}

/// Validated backend-neutral volume provisioning record for shared metadata backends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeIdentityProvisioning {
    /// Human-readable volume name.
    pub name: String,
    /// Immutable volume UUID.
    pub uuid: String,
    /// Block size in bytes (validated within signed 32-bit storage bounds).
    pub block_size: u32,
    /// Whether client-side payload encryption is enabled.
    pub encryption_enabled: bool,
    /// Persisted encryption format version.
    pub encryption_format_version: u16,
    /// Active key record when encryption is enabled.
    pub active_key: VolumeCryptoKeyRecord,
}

/// Validates volume identity and encryption provisioning parameters before
/// persisting them to a shared metadata backend.
pub fn validate_volume_crypto_provisioning(
    name: &str,
    uuid: &str,
    block_size: u32,
    encryption: &EncryptionConfig,
) -> MetaResult<VolumeIdentityProvisioning> {
    if name.trim().is_empty() {
        return Err(MetaError::Storage(
            "volume name must not be empty".to_owned(),
        ));
    }
    if uuid.trim().is_empty() {
        return Err(MetaError::Storage(
            "volume uuid must not be empty".to_owned(),
        ));
    }
    if block_size == 0 || i32::try_from(block_size).is_err() {
        return Err(MetaError::Storage(format!(
            "block size {block_size} is out of valid shared metadata range"
        )));
    }
    if i32::try_from(encryption.active_key_id).is_err() {
        return Err(MetaError::Storage(format!(
            "active encryption key id {} exceeds shared integer range",
            encryption.active_key_id
        )));
    }
    if i16::try_from(encryption.format_version).is_err() {
        return Err(MetaError::Storage(format!(
            "encryption format version {} exceeds shared smallint range",
            encryption.format_version
        )));
    }
    let active_key = VolumeCryptoKeyRecord::from_encryption(encryption)?;
    Ok(VolumeIdentityProvisioning {
        name: name.to_owned(),
        uuid: uuid.to_owned(),
        block_size,
        encryption_enabled: encryption.enabled,
        encryption_format_version: encryption.format_version,
        active_key,
    })
}

/// Verifies that a shared backend's stored volume UUID and name match the
/// expected local or requested volume identity byte-for-byte.
pub fn validate_volume_identity_match(
    expected_uuid: &str,
    expected_name: Option<&str>,
    actual_uuid: &str,
    actual_name: Option<&str>,
) -> MetaResult<()> {
    if actual_uuid != expected_uuid {
        return Err(MetaError::Storage(
            "shared volume identity mismatch".to_owned(),
        ));
    }
    if let (Some(expected), Some(actual)) = (expected_name, actual_name)
        && actual != expected
    {
        return Err(MetaError::Storage(
            "shared volume identity mismatch".to_owned(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::EncryptionAlgorithm;

    fn sample_encryption() -> EncryptionConfig {
        EncryptionConfig {
            enabled: true,
            format_version: 1,
            algorithm: EncryptionAlgorithm::XChaCha20Poly1305V1,
            active_key_id: 1,
            volume_master_key: [0xAB; 32],
        }
    }

    #[test]
    fn crypto_key_record_redacts_key_material_in_debug() {
        let record = VolumeCryptoKeyRecord::from_encryption(&sample_encryption())
            .expect("valid encryption config");
        let rendered = format!("{record:?}");
        assert!(rendered.contains("<redacted>"));
        assert!(!rendered.contains("171"));
        assert_eq!(record.state, ACTIVE_CRYPTO_KEY_STATE);
    }

    #[test]
    fn provisioning_validation_rejects_invalid_bounds_and_empty_key() {
        let mut enc = sample_encryption();
        enc.volume_master_key = [0; 32];
        assert!(validate_volume_crypto_provisioning("vol", "uuid-1", 4096, &enc).is_err());

        let enc = sample_encryption();
        assert!(validate_volume_crypto_provisioning("", "uuid-1", 4096, &enc).is_err());
        assert!(validate_volume_crypto_provisioning("vol", "uuid-1", 0, &enc).is_err());
        assert!(validate_volume_crypto_provisioning("vol", "uuid-1", u32::MAX, &enc).is_err());
        assert!(validate_volume_crypto_provisioning("vol", "uuid-1", 4096, &enc).is_ok());
    }

    #[test]
    fn volume_identity_match_checks_uuid_and_optional_name() {
        assert!(validate_volume_identity_match("u1", Some("vol"), "u1", Some("vol")).is_ok());
        assert!(validate_volume_identity_match("u1", None, "u1", Some("vol")).is_ok());
        assert!(validate_volume_identity_match("u1", Some("vol"), "u2", Some("vol")).is_err());
        assert!(validate_volume_identity_match("u1", Some("vol"), "u1", Some("other")).is_err());
    }
}
