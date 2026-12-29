//! Online control of read-only external attachments (ADR 0024).
//!
//! Every operation requires a volume policy that both capabilities protect.
//! Released builds cannot activate that policy, so `refresh` reports `Ok(None)`
//! and mutating or credential operations report
//! [`AttachmentError::NotEnabled`](crate::attachments::AttachmentError::NotEnabled).
//! Provider access, credential sealing and namespace checks belong to the
//! caller; this port owns only the shared commit, its replay and the sealed
//! credential row.
use crate::schema::AccessLevel;
use crate::types::Ino;
use std::sync::Arc;
use uuid::Uuid;

pub use crate::shared_metadata::byos::{
    Error as AttachmentError, Result as AttachmentResult, Source as AttachmentSource,
};

#[cfg(all(feature = "test-byos", not(debug_assertions)))]
compile_error!("the test-byos feature is test-only and must not be built with a release profile");

/// Bytes embedded only in activation-capable test binaries; packaging rejects them.
#[cfg(feature = "test-byos")]
pub const TEST_BUILD_MARKER: &str = "STUDIOFS-TEST-BYOS-BUILD";

/// One active binding at a verified cut. Contains no credential.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Attachment {
    /// Tracked parent directory.
    pub parent: Ino,
    /// Entry name inside the parent.
    pub name: Vec<u8>,
    /// Attachment identity, never reused.
    pub id: Uuid,
    /// Root identity, never reused.
    pub root: Uuid,
    /// Volume-wide generation, never reused.
    pub generation: u64,
    /// Provider location.
    pub source: AttachmentSource,
    /// Opaque reference to the sealed credential row.
    pub credential: Uuid,
}

/// Active bindings at one verified ordinary head and attachment revision.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AttachmentView {
    /// Volume identity.
    pub volume: Uuid,
    /// Attachment revision; zero before the first connect.
    pub revision: u64,
    /// Active bindings.
    pub active: Vec<Attachment>,
}

/// Identity authenticated together with the encrypted credential.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CredentialBinding {
    /// Volume identity.
    pub volume: Uuid,
    /// Attachment identity.
    pub attachment: Uuid,
    /// Attachment generation.
    pub generation: u64,
    /// Opaque credential reference.
    pub reference: Uuid,
}

/// Encrypted credential row. Deliberately neither `Debug` nor serializable.
pub struct SealedCredential {
    /// Cipher nonce.
    pub nonce: [u8; 24],
    /// Ciphertext.
    pub body: Vec<u8>,
    /// Authentication tag.
    pub tag: [u8; 16],
}

/// Encrypts the caller's credential for one binding. Must stay local.
pub type CredentialSealer =
    Arc<dyn Fn(CredentialBinding) -> AttachmentResult<SealedCredential> + Send + Sync>;

/// Local namespace observations bound to the current replayed cut.
#[derive(Clone, Copy, Debug)]
pub struct SlotEvidence {
    /// The live mount holds mutation authority.
    pub writable: bool,
    /// Effective access of the mount principal on the parent.
    pub parent_access: AccessLevel,
    /// An equal or equivalent name exists, including unpublished local work.
    pub occupied: bool,
    /// The parent is virtual, untracked, or below an excluded root.
    pub excluded: bool,
}

/// Request to bind one external source at an unused name.
#[derive(Clone, Debug)]
pub struct AttachRequest {
    /// Tracked parent directory.
    pub parent: Ino,
    /// New entry name.
    pub name: Vec<u8>,
    /// Provider location.
    pub source: AttachmentSource,
}

/// Collects fresh namespace evidence for every commit attempt.
pub type Evidence<'a> = dyn Fn() -> AttachmentResult<SlotEvidence> + 'a;

/// Evaluates effective parent access at the verified cut before reading a credential.
pub type AccessCheck<'a> = dyn Fn() -> AttachmentResult<AccessLevel> + 'a;

/// Shared attachment control for one mounted volume.
pub trait AttachmentStore: Send + Sync {
    /// Whether the last observed volume policy admits attachments.
    fn activated(&self) -> bool;
    /// Signalled when a peer or this mount may have changed attachments.
    fn changes(&self) -> Arc<tokio::sync::Notify>;
    /// Catches up ordinary replay, then verifies the current attachment set.
    /// `None` means the volume does not use attachments.
    ///
    /// # Errors
    ///
    /// Any failure means the previous view must not be treated as current.
    fn refresh(&self) -> AttachmentResult<Option<AttachmentView>>;
    /// Commits a new binding and its sealed credential in one transaction.
    ///
    /// # Errors
    ///
    /// Nothing is stored on error, except possibly for
    /// [`AttachmentError::Ambiguous`].
    fn attach(
        &self,
        request: &AttachRequest,
        evidence: &Evidence<'_>,
        seal: CredentialSealer,
    ) -> AttachmentResult<Attachment>;
    /// Retires exactly this binding and removes its credential row. Needs
    /// neither the credential nor the provider.
    ///
    /// # Errors
    ///
    /// Returns [`AttachmentError::Stale`] when the binding was already retired.
    fn retire(&self, target: &Attachment, evidence: &Evidence<'_>) -> AttachmentResult<()>;
    /// Reads the sealed credential of a binding that is still active.
    ///
    /// # Errors
    ///
    /// Returns [`AttachmentError::MissingCredential`] after a restore.
    fn credential(
        &self,
        target: &Attachment,
        access: &AccessCheck<'_>,
    ) -> AttachmentResult<SealedCredential>;
}
