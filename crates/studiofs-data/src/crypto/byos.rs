//! Scoped read/list credentials for external attachments. No mount-time lookup.
//!
//! Only the dedicated backend adapter gets a sealed record. Neither record
//! type participates in serde dumps, checkpoints or debug diagnostics.
//!
//! ```compile_fail,E0277
//! fn serializable<T: serde::Serialize>() {}
//! serializable::<studiofs_data::crypto::byos::Credentials>();
//! ```
//! ```compile_fail,E0277
//! fn serializable<T: serde::Serialize>() {}
//! serializable::<studiofs_data::crypto::byos::Sealed>();
//! ```
//! ```compile_fail,E0277
//! fn diagnostic<T: std::fmt::Debug>() {}
//! diagnostic::<studiofs_data::crypto::byos::Credentials>();
//! ```
//! ```compile_fail,E0277
//! fn diagnostic<T: std::fmt::Debug>() {}
//! diagnostic::<studiofs_data::crypto::byos::Sealed>();
//! ```
use super::VolumeMasterKey;
use chacha20poly1305::{
    XChaCha20Poly1305,
    aead::{AeadInOut, KeyInit, common::getrandom::SysRng, rand_core::TryRng},
};
use hkdf::Hkdf;
use sha2::Sha256;
use std::num::NonZeroU64;
use uuid::Uuid;
use zeroize::{ZeroizeOnDrop, Zeroizing};

fn derive_key(master: &VolumeMasterKey, volume: Uuid) -> Zeroizing<[u8; 32]> {
    let salt = volume.hyphenated().to_string();
    let hkdf = Hkdf::<Sha256>::new(Some(salt.as_bytes()), master.as_bytes());
    let mut key = Zeroizing::new([0; 32]);
    hkdf.expand(
        b"studiofs byos v1 xchacha20poly1305 credential key",
        key.as_mut(),
    )
    .expect("32 bytes fit the HKDF-SHA256 output limit");
    key
}

/// Expected identity supplied by the authorized, current descriptor.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Binding {
    pub volume_uuid: Uuid,
    pub attachment_id: Uuid,
    pub generation: NonZeroU64,
    pub cred_ref: Uuid,
}

#[derive(Debug, Eq, PartialEq, thiserror::Error)]
pub enum CredentialError {
    #[error("attachment credentials missing")]
    Missing,
    #[error("attachment credentials revoked")]
    Revoked,
    #[error("attachment credential binding or authentication mismatch")]
    Mismatch,
    #[error("invalid attachment credentials")]
    Invalid,
    #[error("attachment credential service unavailable")]
    Unavailable,
}

/// A separately issued provider key restricted to read/list at the source.
/// The caller owns wiping its input buffers and enforcing provider scope.
#[derive(ZeroizeOnDrop)]
pub struct Credentials {
    body: Vec<u8>,
    split: usize,
}

impl Credentials {
    /// Encode once without reallocating plaintext. The encrypted v1 payload
    /// is a big-endian access length, access bytes and remaining secret bytes.
    pub fn new(access: &[u8], secret: &[u8]) -> Result<Self, CredentialError> {
        let size = u16::try_from(access.len()).map_err(|_| CredentialError::Invalid)?;
        if access.is_empty() || secret.is_empty() || secret.len() > u16::MAX as usize {
            return Err(CredentialError::Invalid);
        }
        let mut body = Vec::with_capacity(2 + access.len() + secret.len());
        body.extend_from_slice(&size.to_be_bytes());
        body.extend_from_slice(access);
        body.extend_from_slice(secret);
        Ok(Self {
            body,
            split: access.len(),
        })
    }

    /// Borrow access and secret bytes only for the authorized provider call.
    pub fn parts(&self) -> (&[u8], &[u8]) {
        self.body[2..].split_at(self.split)
    }
}

/// Dedicated backend columns only. Never include these in metadata exports.
pub struct Sealed {
    pub nonce: [u8; 24],
    pub body: Vec<u8>,
    pub tag: [u8; 16],
}

/// Port for a single authorized transaction or consistent read. Implementations
/// must check the entire binding against current state, never overwrite a row,
/// and commit installation or deletion atomically with attachment changes.
/// A missing row does not prevent retirement. Retirement does not revoke the
/// provider key. Never forward backend error text or serialize this store.
pub trait CredentialStore {
    fn install(&mut self, binding: Binding, sealed: Sealed) -> Result<(), CredentialError>;
    fn fetch(&mut self, binding: Binding) -> Result<Sealed, CredentialError>;
    fn retire(&mut self, binding: Binding) -> Result<(), CredentialError>;
}

impl Binding {
    fn aad(self) -> [u8; 56] {
        let mut aad = [0; 56];
        aad[..16].copy_from_slice(self.volume_uuid.as_bytes());
        aad[16..32].copy_from_slice(self.attachment_id.as_bytes());
        aad[32..40].copy_from_slice(&self.generation.get().to_be_bytes());
        aad[40..].copy_from_slice(self.cred_ref.as_bytes());
        aad
    }

    /// Consume and encrypt in place before crossing the store boundary.
    pub fn seal(
        self,
        master: &VolumeMasterKey,
        mut credentials: Credentials,
        store: &mut impl CredentialStore,
    ) -> Result<(), CredentialError> {
        let mut nonce = [0; 24];
        SysRng
            .try_fill_bytes(&mut nonce)
            .map_err(|_| CredentialError::Unavailable)?;
        let key = derive_key(master, self.volume_uuid);
        let tag = XChaCha20Poly1305::new((&*key).into())
            .encrypt_inout_detached(
                (&nonce).into(),
                &self.aad(),
                credentials.body.as_mut_slice().into(),
            )
            .map_err(|_| CredentialError::Unavailable)?;
        store.install(
            self,
            Sealed {
                nonce,
                body: std::mem::take(&mut credentials.body),
                tag: tag.into(),
            },
        )
    }

    /// Authenticate against the requested identity before parsing any plaintext.
    pub fn fetch(
        self,
        master: &VolumeMasterKey,
        store: &mut impl CredentialStore,
    ) -> Result<Credentials, CredentialError> {
        let Sealed { nonce, body, tag } = store.fetch(self)?;
        if !(4..=2 + 2 * usize::from(u16::MAX)).contains(&body.len()) {
            return Err(CredentialError::Mismatch);
        }
        let mut credentials = Credentials { body, split: 0 };
        let key = derive_key(master, self.volume_uuid);
        XChaCha20Poly1305::new((&*key).into())
            .decrypt_inout_detached(
                (&nonce).into(),
                &self.aad(),
                credentials.body.as_mut_slice().into(),
                (&tag).into(),
            )
            .map_err(|_| CredentialError::Mismatch)?;
        let body = &credentials.body;
        let split = usize::from(u16::from_be_bytes([body[0], body[1]]));
        if split == 0 || split + 2 >= body.len() || body.len() - 2 - split > usize::from(u16::MAX) {
            return Err(CredentialError::Mismatch);
        }
        credentials.split = split;
        Ok(credentials)
    }
}

#[cfg(test)]
mod tests;
