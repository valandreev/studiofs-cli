//! Backend-neutral volume identity and active encryption key policy (SFS-1038).
//!
//! Separates volume provisioning identity validation and active crypto key
//! representation from PostgreSQL `volumes` / `volume_crypto_keys` DDL and SQL.
//! Key material is always redacted in [`std::fmt::Debug`].

use std::fmt;

use crate::schema::EncryptionConfig;

/// Canonical lifecycle state for a newly provisioned active volume crypto key.
pub const ACTIVE_CRYPTO_KEY_STATE: &str = "active";

/// Active volume encryption key record persisted during volume initialization.
///
/// [`fmt::Debug`] redacts `key_material` so secret bytes never appear in logs
/// or error diagnostics.
#[derive(Clone, PartialEq, Eq)]
pub struct VolumeCryptoKeyRecord<'a> {
    /// Key identifier (`active_crypto_key_id`).
    pub key_id: u32,
    /// Cipher algorithm identifier (for example `aes-256-gcm`).
    pub algorithm: &'static str,
    /// Raw volume master key bytes, borrowed from the zeroizing [`EncryptionConfig`].
    pub key_material: &'a [u8],
    /// Lifecycle state (`"active"` for newly initialized volumes).
    pub state: &'static str,
}

impl fmt::Debug for VolumeCryptoKeyRecord<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VolumeCryptoKeyRecord")
            .field("key_id", &self.key_id)
            .field("algorithm", &self.algorithm)
            .field("key_material", &"<redacted>")
            .field("state", &self.state)
            .finish()
    }
}

impl<'a> VolumeCryptoKeyRecord<'a> {
    /// Builds an active key record from a validated [`EncryptionConfig`].
    pub fn from_encryption(encryption: &'a EncryptionConfig) -> Self {
        Self {
            key_id: encryption.active_key_id,
            algorithm: encryption.algorithm.as_str(),
            key_material: &encryption.volume_master_key,
            state: ACTIVE_CRYPTO_KEY_STATE,
        }
    }
}

/// Validated backend-neutral volume provisioning record for shared metadata backends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeIdentityProvisioning<'a> {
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
    pub active_key: VolumeCryptoKeyRecord<'a>,
}

/// Provisioning values that exceed the shared signed storage widths.
#[derive(Debug, thiserror::Error)]
pub enum VolumeCryptoProvisioningError {
    /// The block size exceeds the signed 32-bit range.
    #[error("block size {0} exceeds the shared signed 32-bit range")]
    BlockSize(u32),
    /// The active key ID exceeds the signed 32-bit range.
    #[error("active encryption key id {0} exceeds the shared signed 32-bit range")]
    ActiveKeyId(u32),
    /// The encryption format version exceeds the signed 16-bit range.
    #[error("encryption format version {0} exceeds the shared signed 16-bit range")]
    FormatVersion(u16),
}

/// Validates volume and encryption provisioning parameters before persistence.
pub fn validate_volume_crypto_provisioning<'a>(
    name: &str,
    uuid: &str,
    block_size: u32,
    encryption: &'a EncryptionConfig,
) -> Result<VolumeIdentityProvisioning<'a>, VolumeCryptoProvisioningError> {
    i32::try_from(block_size).map_err(|_| VolumeCryptoProvisioningError::BlockSize(block_size))?;
    i32::try_from(encryption.active_key_id)
        .map_err(|_| VolumeCryptoProvisioningError::ActiveKeyId(encryption.active_key_id))?;
    i16::try_from(encryption.format_version)
        .map_err(|_| VolumeCryptoProvisioningError::FormatVersion(encryption.format_version))?;
    let active_key = VolumeCryptoKeyRecord::from_encryption(encryption);
    Ok(VolumeIdentityProvisioning {
        name: name.to_owned(),
        uuid: uuid.to_owned(),
        block_size,
        encryption_enabled: encryption.enabled,
        encryption_format_version: encryption.format_version,
        active_key,
    })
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
        let encryption = sample_encryption();
        let record = VolumeCryptoKeyRecord::from_encryption(&encryption);
        let rendered = format!("{record:?}");
        assert!(rendered.contains("<redacted>"));
        assert!(!rendered.contains("171"));
        assert_eq!(record.state, ACTIVE_CRYPTO_KEY_STATE);
    }

    #[test]
    fn provisioning_validation_preserves_legacy_input_range() {
        let mut enc = sample_encryption();
        enc.volume_master_key = [0; 32];
        enc.active_key_id = 0;
        assert!(validate_volume_crypto_provisioning("", "", 0, &enc).is_ok());
        assert!(validate_volume_crypto_provisioning("vol", "uuid-1", u32::MAX, &enc).is_err());
    }
}
