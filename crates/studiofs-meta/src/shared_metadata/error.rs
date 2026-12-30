//! Typed error surface for the backend-neutral shared metadata protocol.

use serde::Serialize;
use thiserror::Error;

use crate::engine::{CheckpointDescriptorFailure, MetaError, UpgradeRequiredReason};
use crate::schema::FormatInfoError;
use crate::types::Ino;
use crate::volume_protocol::ProtocolRejection;

use super::capabilities::SharedBackendPrimitive;

/// Exact user-visible storage error message when payload publication is fenced by terminal deletion.
pub(crate) const PAYLOAD_PUBLICATION_FENCED_MESSAGE: &str =
    "snapshot payload publication requires a new object id after deletion has started";

pub(crate) const RETAINED_CONFLICTING_TRANSITION: &str =
    "has a conflicting shared transition; accepted local data and journal remain pending";
pub(crate) const RETAINED_STALE_EXPIRY: &str = "expiry was judged under superseded shared settings; the stale proposal is retired and the entry stays retained";
pub(crate) const RETAINED_RECEIPT_REMOVAL: &str = "receipt cannot be removed from shared metadata; accepted local data and journal remain pending";
pub(crate) const RETAINED_NO_SHARED_ADMISSION: &str =
    "retained transition has no shared admission; preserve this cache and retry publication";

/// Typed reason why retained trash authority rejected a publication batch.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RetainedAuthorityRejection {
    /// Retained transition has no shared admission row yet.
    #[error("{RETAINED_NO_SHARED_ADMISSION}")]
    NoSharedAdmission,
    /// Retained entry already settled or moved to a conflicting shared transition.
    #[error("retained entry {ino} {RETAINED_CONFLICTING_TRANSITION}")]
    ConflictingTransition {
        /// Receipt or entry inode.
        ino: Ino,
    },
    /// Retained expiry proposal was evaluated under superseded shared settings.
    #[error("retained entry {receipt} {RETAINED_STALE_EXPIRY}")]
    StaleExpiry {
        /// Retained receipt inode.
        receipt: Ino,
    },
    /// Attempted to remove a retained receipt from shared metadata.
    #[error("retained entry {ino} {RETAINED_RECEIPT_REMOVAL}")]
    ReceiptRemoval {
        /// Retained receipt inode.
        ino: Ino,
    },
    /// Other redacted retained-authority rejection detail.
    #[error("{0}")]
    Other(RedactedBackendMessage),
}

impl RetainedAuthorityRejection {
    /// Parses a canonical retained-authority rejection storage message into its typed form.
    #[must_use]
    pub fn parse(message: &str) -> Option<Self> {
        if message == RETAINED_NO_SHARED_ADMISSION {
            return Some(Self::NoSharedAdmission);
        }
        let (ino_str, reason) = message.strip_prefix("retained entry ")?.split_once(' ')?;
        let ino = ino_str.parse::<Ino>().ok()?;
        match reason {
            RETAINED_CONFLICTING_TRANSITION => Some(Self::ConflictingTransition { ino }),
            RETAINED_STALE_EXPIRY => Some(Self::StaleExpiry { receipt: ino }),
            RETAINED_RECEIPT_REMOVAL => Some(Self::ReceiptRemoval { ino }),
            _ => None,
        }
    }
}

/// A sanitized backend diagnostic message safe to expose in logs and errors.
///
/// Mirrors [`crate::snapshot_ports::RedactedSnapshotMessage`]: any string that
/// looks like a DSN, URI, query string, or credential-bearing assignment is
/// replaced with a fixed safe fallback so secrets never leak through `Debug`
/// or `Display`.
#[derive(Clone, Eq, PartialEq, Serialize)]
pub struct RedactedBackendMessage(String);

impl RedactedBackendMessage {
    const FALLBACK: &'static str = "shared metadata operation failed";

    /// Creates a redacted message from a caller- or adapter-supplied description.
    #[must_use]
    pub fn new(message: impl AsRef<str>) -> Self {
        let message = message.as_ref();
        if contains_sensitive_markers(message) {
            return Self(Self::FALLBACK.to_owned());
        }
        let safe: String = message
            .chars()
            .filter(|ch| {
                ch.is_ascii_alphanumeric() || matches!(ch, ' ' | '_' | '-' | '.' | '/' | ':')
            })
            .take(160)
            .collect();
        let trimmed = safe.trim();
        if trimmed.is_empty() {
            Self(Self::FALLBACK.to_owned())
        } else {
            Self(trimmed.to_owned())
        }
    }

    /// Carries an existing PostgreSQL storage diagnostic across the adapter seam.
    /// The PostgreSQL classifier has already selected what to expose from its
    /// error. Preserve its text and punctuation while still rejecting connection
    /// strings and explicit credential markers.
    pub(crate) fn from_postgres_storage(message: String) -> Self {
        let lower = message.to_ascii_lowercase();
        let credential_assignment = lower.split(['=', ':']).rev().skip(1).any(|part| {
            let key = part
                .trim_end_matches(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_'))
                .rsplit(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_'))
                .next();
            matches!(key, Some("token" | "user" | "dbname" | "hostaddr" | "dsn"))
        });
        if message.contains(['@', '?', '&'])
            || message.contains("://")
            || credential_assignment
            || [
                "password",
                "secret",
                "bearer",
                "authorization",
                "credential",
                "access_key",
                "access key",
                "accesskey",
                "signature",
                "api key",
                "api_key",
                "apikey",
                "private key",
                "private_key",
            ]
            .iter()
            .any(|marker| lower.contains(marker))
        {
            Self(Self::FALLBACK.to_owned())
        } else {
            Self(message)
        }
    }

    /// Returns the sanitized message text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Origin of a cancellation token passed through [`super::RemoteCallContext`].
///
/// Background workers stop only on [`CancellationCause::WorkerShutdown`]; a
/// caller-scoped cancellation (CLI Ctrl-C, a dropped request) must not be
/// mistaken for engine close.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CancellationCause {
    /// The token belongs to a background worker that is shutting down.
    WorkerShutdown,
    /// The token belongs to the caller of one operation.
    Caller,
}

/// Minimum length of a single word that is treated as a possible credential
/// when it mixes ASCII letters and digits (access keys, tokens, signatures).
const OPAQUE_TOKEN_MIN_LEN: usize = 16;

/// Minimum length of a single word that is treated as a possible credential
/// whatever its characters (for example an all-letter API key).
const LONG_TOKEN_MIN_LEN: usize = 20;

fn looks_like_opaque_token(word: &str) -> bool {
    // Public Redis Function library name used in repair instructions.
    if word == "studiofs_meta_v1" {
        return false;
    }
    let word = word.trim_matches(|ch: char| !ch.is_ascii_alphanumeric());
    word.len() >= LONG_TOKEN_MIN_LEN
        || (word.len() >= OPAQUE_TOKEN_MIN_LEN
            && word.bytes().any(|byte| byte.is_ascii_digit())
            && word.bytes().any(|byte| byte.is_ascii_alphabetic()))
}

fn contains_sensitive_markers(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    if message.split_whitespace().any(looks_like_opaque_token) {
        return true;
    }
    message.contains("://")
        || message.contains('@')
        || message.contains('?')
        || message.contains('&')
        || message.contains('=')
        || lower.contains("password")
        || lower.contains("secret")
        || lower.contains("token")
        || lower.contains("dsn")
        || lower.contains("bearer")
        || lower.contains("authorization")
        || lower.contains("credential")
        || lower.contains("auth ")
        || lower.contains("access_key")
        || lower.contains("access key")
        || lower.contains("accesskey")
        || lower.contains("secret_key")
        || lower.contains("signature")
        || lower.contains("api key")
        || lower.contains("api_key")
        || lower.contains("apikey")
        || lower.contains("private key")
        || lower.contains("private_key")
}

impl std::fmt::Debug for RedactedBackendMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("RedactedBackendMessage")
            .field(&self.0)
            .finish()
    }
}

impl std::fmt::Display for RedactedBackendMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Specific gate that rejected an atomic publication attempt.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PublicationFenceReason {
    /// Stored shared metadata format differs from the writer's expected format.
    #[error("shared metadata format mismatch: expected {expected}, found {found}")]
    FormatMismatch {
        /// Format version expected by the writer.
        expected: u16,
        /// Format version stored in the shared backend.
        found: u16,
    },
    /// The volume's write requirement was raised above what this binary supports.
    #[error("volume write requirement {found} exceeds supported {supported}")]
    WriteRequirementNewer {
        /// Stored write requirement.
        found: u16,
        /// Highest write requirement supported by this binary.
        supported: u16,
    },
    /// The volume policy epoch advanced after this session validated it.
    #[error("volume policy epoch mismatch: expected {expected}, found {found}")]
    PolicyEpochStale {
        /// Policy epoch stamped by the writer.
        expected: u64,
        /// Current policy epoch on the volume.
        found: u64,
    },
    /// The client session lease expired, was closed, or its fencing token advanced.
    #[error("client session lease or fencing token is no longer active")]
    SessionFenceLost,
    /// A payload object referenced by the batch is already fenced for deletion (`delete_pending`).
    #[error("payload object publication fenced by terminal deletion state")]
    PayloadObjectFenced,
    /// One or more events in the batch require a read capability absent from the volume policy.
    #[error("event `{kind}` requires read capability `{capability}` not in volume policy")]
    EventNotRepresentable {
        /// [`MetaEvent::kind`](crate::events::MetaEvent::kind) of the refused event.
        kind: &'static str,
        /// Required read capability name.
        capability: &'static str,
    },
    /// Retained trash authority rejected the transition (already settled, stale expiry, or receipt removal).
    #[error("retained authority fence rejected publication: {reason}")]
    RetainedAuthorityRejected {
        /// Typed retained authority rejection reason.
        reason: RetainedAuthorityRejection,
    },
}

/// Specific gate that rejected a destructive maintenance operation.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MaintenanceFenceReason {
    /// The volume policy epoch changed since the maintenance actor validated it.
    #[error("maintenance policy epoch mismatch: expected {expected}, found {found}")]
    PolicyEpochStale {
        /// Epoch stamped by the maintenance actor.
        expected: u64,
        /// Current policy epoch on the volume.
        found: u64,
    },
    /// The actor lacks a maintenance capability required by the volume policy.
    #[error("missing required maintenance capability `{capability}`")]
    CapabilityMissing {
        /// Name of the missing maintenance capability.
        capability: String,
    },
    /// The backend schema component or deletion guard required for safe deletion is absent or incompatible.
    #[error("required maintenance schema component `{component}` is unavailable: {detail}")]
    SchemaGuardUnavailable {
        /// Component name (e.g. `payload_gc`).
        component: String,
        /// Redacted diagnostic detail.
        detail: RedactedBackendMessage,
    },
    /// An active snapshot source or lease blocks the destructive maintenance step.
    #[error("maintenance blocked by active retention guard: {detail}")]
    RetentionGuardActive {
        /// Redacted diagnostic detail.
        detail: RedactedBackendMessage,
    },
}

/// Backend-neutral error surface for all shared metadata port operations.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SharedMetadataError {
    /// Compare-and-set or expected-version predicate did not match current shared state.
    #[error("shared metadata CAS conflict on {resource}: expected {expected}, found {found}")]
    CasConflict {
        /// Logical resource name (for example `volume_settings`, `volume_protocol`, `checkpoint`).
        resource: &'static str,
        /// Version or revision expected by the caller.
        expected: u64,
        /// Current version or revision observed in the shared backend.
        found: u64,
    },

    /// A volume protocol policy write lost its `policy_epoch` compare-and-set
    /// (for example a stale feature cutover). Maps to
    /// [`ProtocolRejection::EpochConflict`], as PostgreSQL reports it today.
    #[error("volume protocol epoch conflict: expected {expected}, found {found}")]
    PolicyEpochConflict {
        /// Policy epoch the caller read.
        expected: u64,
        /// Current policy epoch in the shared backend.
        found: u64,
    },

    /// Atomic publication was rejected by a server-side publication fence.
    #[error("publication fenced: {0}")]
    PublicationFenced(#[from] PublicationFenceReason),

    /// Destructive maintenance was rejected by a server-side maintenance fence.
    #[error("maintenance fenced: {0}")]
    MaintenanceFenced(#[from] MaintenanceFenceReason),

    /// A lease (client session, checkpoint, or file lock) expired or was superseded.
    #[error("shared lease lost for {lease_kind}: {detail}")]
    LeaseLost {
        /// Logical lease domain (for example `client_session`, `checkpoint`, `file_lock`).
        lease_kind: &'static str,
        /// Redacted diagnostic detail.
        detail: RedactedBackendMessage,
    },

    /// Current readiness checks block the requested feature cutover.
    #[error("feature cutover refused: {detail}")]
    CutoverRefused {
        /// Redacted summary of readiness blockers.
        detail: RedactedBackendMessage,
    },

    /// Event replay encountered a structural gap in the retained event log.
    #[error(
        "shared metadata replay gap after local version {local_version}: first available {first_available_version}, target {target_version}"
    )]
    ReplayGap {
        /// Last local replay cursor observed before the missing range.
        local_version: i64,
        /// First available batch version after `local_version` (or `local_version + 1` for an empty window).
        first_available_version: i64,
        /// Frozen target version for the catch-up operation.
        target_version: i64,
    },

    /// Local cursor is behind the durable prune floor and requires checkpoint rebootstrap.
    #[error(
        "checkpoint rebootstrap required after local version {local_version}: retained floor {retained_floor}, checkpoint {checkpoint_version}, target {target_version}"
    )]
    RebootstrapRequired {
        /// Last local replay cursor observed before the retained history.
        local_version: i64,
        /// Inclusive upper bound of complete batches durably pruned.
        retained_floor: i64,
        /// Serving checkpoint version available for recovery.
        checkpoint_version: i64,
        /// Frozen target version for the catch-up operation.
        target_version: i64,
    },

    /// No compatible serving checkpoint covers the retained event-log floor.
    #[error("no compatible serving checkpoint at or above replay floor {replay_floor}")]
    NeedCompatibleCheckpoint {
        /// Earliest cursor from which retained events can be replayed.
        replay_floor: i64,
    },

    /// Idempotent retry matched an already-applied operation and returns its prior result.
    #[error("idempotent duplicate on {operation} already applied at version {prior_version}")]
    IdempotentDuplicate {
        /// Logical operation name.
        operation: &'static str,
        /// Committed batch version or generation of the prior application.
        prior_version: i64,
    },

    /// The configured backend does not support a primitive required for this operation (fail-closed).
    #[error("shared metadata backend lacks required primitive `{primitive}` for {operation}")]
    UnsupportedCapability {
        /// Backend primitive required by the caller.
        primitive: SharedBackendPrimitive,
        /// Operation that refused to proceed.
        operation: &'static str,
    },

    /// The requested volume or resource does not exist in the shared backend.
    #[error("shared metadata resource not found: {resource}")]
    NotFound {
        /// Logical resource name.
        resource: &'static str,
    },

    /// A single event or batch exceeds the configured replay/publication byte budget.
    #[error(
        "event exceeds shared replay byte limit: estimated={estimated} bytes, limit={limit} bytes"
    )]
    EventTooLarge {
        /// Conservative encoded size estimate in bytes.
        estimated: i64,
        /// Configured byte limit.
        limit: i64,
    },

    /// Operation exceeded its caller-supplied deadline or backend command timeout.
    #[error("shared metadata operation timed out ({operation}): {detail}")]
    DeadlineExceeded {
        /// Fixed operation name.
        operation: &'static str,
        /// Redacted diagnostic detail.
        detail: RedactedBackendMessage,
    },

    /// Operation was cooperatively cancelled via the context's cancellation token.
    #[error("shared metadata operation cancelled ({operation}, {cause:?})")]
    Cancelled {
        /// Fixed operation name.
        operation: &'static str,
        /// Who owned the cancelled token: engine shutdown or the caller.
        cause: CancellationCause,
    },

    /// Explicit rejection by the controller, independent of volume protocol fences.
    #[error("access to volume metadata was revoked/denied")]
    ControllerAccessDenied,

    /// Transient network, connection-pool, or backend availability failure (retryable).
    #[error("shared metadata backend unavailable ({operation}): {detail}")]
    Unavailable {
        /// Fixed operation name.
        operation: &'static str,
        /// Redacted diagnostic detail.
        detail: RedactedBackendMessage,
    },

    /// Persisted shared state requires a newer binary release.
    #[error("upgrade required: {reason}")]
    UpgradeRequired {
        /// Typed upgrade requirement reason.
        reason: UpgradeRequiredReason,
    },

    /// A volume protocol policy or operation was rejected.
    #[error("volume protocol rejected: {0}")]
    ProtocolRejected(ProtocolRejection),

    /// A legacy shared volume format requires explicit migration.
    #[error("metadata format {found} needs migration")]
    NeedsMigration {
        /// Stored legacy format version.
        found: u16,
    },

    /// Shared metadata state requires repair before use.
    #[error("metadata repair required: {detail}")]
    RepairRequired {
        /// Redacted repair diagnostic.
        detail: RedactedBackendMessage,
    },

    /// Serving checkpoint descriptor violates its publication contract.
    #[error("checkpoint descriptor is invalid: {reason}")]
    InvalidCheckpointDescriptor {
        /// Specific descriptor invariant that failed.
        reason: CheckpointDescriptorFailure,
    },

    /// Persisted checkpoint declares an unsupported format or schema.
    #[error("unsupported serving checkpoint format {format} or schema {schema}")]
    UnsupportedCheckpointEncoding {
        /// Persisted byte format.
        format: i16,
        /// Persisted serving-state schema.
        schema: i16,
    },

    /// Persisted format metadata violates the format contract.
    #[error("invalid format config: {0}")]
    InvalidFormatConfig(FormatInfoError),

    /// Non-integrity backend storage failure (for example missing row or constraint violation).
    #[error("shared metadata storage failure ({operation}): {detail}")]
    Storage {
        /// Fixed operation name.
        operation: &'static str,
        /// Redacted diagnostic detail.
        detail: RedactedBackendMessage,
    },

    /// Checksum, decode, schema, or structural integrity failure on persisted shared data.
    #[error("shared metadata integrity failure ({operation}): {detail}")]
    Integrity {
        /// Fixed operation name.
        operation: &'static str,
        /// Redacted diagnostic detail.
        detail: RedactedBackendMessage,
    },
}

/// Standard result alias for shared metadata port operations.
pub type SharedMetadataResult<T> = Result<T, SharedMetadataError>;

impl SharedMetadataError {
    /// Returns `true` when the failure is transient and a bounded retry may succeed.
    #[must_use]
    pub const fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::Unavailable { .. }
                | Self::DeadlineExceeded { .. }
                | Self::LeaseLost { .. }
                | Self::PublicationFenced(
                    PublicationFenceReason::PolicyEpochStale { .. }
                        | PublicationFenceReason::SessionFenceLost
                )
                | Self::MaintenanceFenced(MaintenanceFenceReason::PolicyEpochStale { .. })
        )
    }

    /// Converts this port error into the workspace [`MetaError`] surface,
    /// reusing existing typed variants without leaking raw backend strings.
    #[must_use]
    pub fn into_meta_error(self) -> MetaError {
        match self {
            Self::ControllerAccessDenied => MetaError::ControllerAccessDenied,
            Self::CasConflict {
                resource: "tier_head" | "attachment_head" | "attachment_revision",
                ..
            } => MetaError::TargetChanged,
            Self::CasConflict {
                resource,
                expected,
                found,
            } => MetaError::Storage(format!(
                "shared metadata CAS conflict on {resource}: expected {expected}, found {found}"
            )),
            Self::PolicyEpochConflict { expected, found } => {
                MetaError::VolumeProtocolRejected(ProtocolRejection::EpochConflict {
                    expected,
                    found,
                })
            }
            Self::CutoverRefused { detail } => MetaError::VolumeProtocolRejected(
                ProtocolRejection::CutoverRefused(detail.to_string()),
            ),
            Self::PublicationFenced(reason) => match reason {
                PublicationFenceReason::FormatMismatch { expected, found } => {
                    MetaError::UnsupportedFormatVersion { found, expected }
                }
                PublicationFenceReason::WriteRequirementNewer { found, supported } => {
                    MetaError::UpgradeRequired {
                        reason: UpgradeRequiredReason::WriteRequirementNewer { found, supported },
                    }
                }
                PublicationFenceReason::PolicyEpochStale { expected, found } => {
                    MetaError::VolumeProtocolRejected(ProtocolRejection::EpochConflict {
                        expected,
                        found,
                    })
                }
                PublicationFenceReason::SessionFenceLost => {
                    MetaError::Storage("publication session lease or fencing token lost".to_owned())
                }
                PublicationFenceReason::PayloadObjectFenced => {
                    MetaError::Storage(PAYLOAD_PUBLICATION_FENCED_MESSAGE.to_owned())
                }
                PublicationFenceReason::EventNotRepresentable { kind, capability } => {
                    MetaError::VolumeProtocolRejected(ProtocolRejection::EventNotRepresentable {
                        kind,
                        capability,
                    })
                }
                PublicationFenceReason::RetainedAuthorityRejected { reason } => {
                    MetaError::Storage(reason.to_string())
                }
            },
            Self::MaintenanceFenced(reason) => match reason {
                MaintenanceFenceReason::PolicyEpochStale { expected, found } => {
                    MetaError::VolumeProtocolRejected(ProtocolRejection::EpochConflict {
                        expected,
                        found,
                    })
                }
                MaintenanceFenceReason::CapabilityMissing { capability } => {
                    MetaError::VolumeProtocolRejected(ProtocolRejection::MaintenanceForbidden {
                        reason: "maintenance_capability_missing",
                        capability,
                    })
                }
                MaintenanceFenceReason::SchemaGuardUnavailable { component, detail } => {
                    MetaError::Storage(format!(
                        "maintenance schema guard `{component}` unavailable: {detail}"
                    ))
                }
                MaintenanceFenceReason::RetentionGuardActive { detail } => {
                    MetaError::Storage(format!("maintenance blocked by retention guard: {detail}"))
                }
            },
            Self::LeaseLost {
                lease_kind: "janitor_lock",
                ..
            } => MetaError::JanitorLeaseLost,
            Self::LeaseLost { lease_kind, detail } => {
                MetaError::Storage(format!("shared {lease_kind} lease lost: {detail}"))
            }
            Self::ReplayGap {
                local_version,
                first_available_version,
                target_version,
            } => MetaError::ReplayGap {
                local_version,
                first_available_version,
                target_version,
            },
            Self::RebootstrapRequired {
                local_version,
                retained_floor,
                checkpoint_version,
                target_version,
            } => MetaError::RebootstrapRequired {
                local_version,
                retained_floor,
                checkpoint_version,
                target_version,
            },
            Self::NeedCompatibleCheckpoint { replay_floor } => {
                MetaError::NeedCompatibleCheckpoint { replay_floor }
            }
            Self::IdempotentDuplicate {
                operation,
                prior_version,
            } => MetaError::Storage(format!(
                "idempotent duplicate on {operation} already applied at version {prior_version}"
            )),
            Self::UnsupportedCapability {
                primitive,
                operation,
            } => MetaError::Storage(format!(
                "shared metadata backend lacks required primitive `{primitive}` for {operation}"
            )),
            Self::NotFound {
                resource: "bootstrap_checkpoint_descriptor",
            } => MetaError::BootstrapCheckpointDescriptorMissing,
            Self::NotFound { resource } => {
                MetaError::Storage(format!("shared metadata resource not found: {resource}"))
            }
            Self::EventTooLarge { estimated, limit } => {
                MetaError::EventTooLarge { estimated, limit }
            }
            Self::DeadlineExceeded { operation, detail } => {
                MetaError::Timeout(format!("{operation}: {detail}"))
            }
            Self::Cancelled {
                cause: CancellationCause::WorkerShutdown,
                ..
            } => MetaError::WorkerShutdownCancelled,
            Self::Cancelled {
                operation,
                cause: CancellationCause::Caller,
            } => MetaError::OperationCancelled { operation },
            Self::Unavailable { operation, detail } => {
                MetaError::RemoteUnavailable(format!("{operation}: {detail}"))
            }
            Self::UpgradeRequired { reason } => MetaError::UpgradeRequired { reason },
            Self::ProtocolRejected(rejection) => MetaError::VolumeProtocolRejected(rejection),
            Self::NeedsMigration { found } => MetaError::NeedsMigration { found },
            Self::RepairRequired { detail } => MetaError::RepairRequired(detail.to_string()),
            Self::InvalidCheckpointDescriptor { reason } => {
                MetaError::InvalidCheckpointDescriptor { reason }
            }
            Self::UnsupportedCheckpointEncoding { format, schema } => {
                MetaError::UnsupportedCheckpointEncoding { format, schema }
            }
            Self::InvalidFormatConfig(error) => MetaError::InvalidFormatConfig(error),
            Self::Storage { detail, .. } => MetaError::Storage(detail.to_string()),
            Self::Integrity { operation, detail } => {
                MetaError::Serialization(format!("{operation}: {detail}"))
            }
        }
    }
}

impl From<SharedMetadataError> for MetaError {
    fn from(error: SharedMetadataError) -> Self {
        error.into_meta_error()
    }
}

#[cfg(test)]
mod tests {
    use super::RedactedBackendMessage;

    #[test]
    fn only_known_library_name_survives_token_redaction() {
        let detail = RedactedBackendMessage::new(
            "studiofs_meta_v1 Redis Function library is not loaded; explicit install required",
        );
        assert!(detail.as_str().contains("studiofs_meta_v1"));
        assert!(detail.as_str().contains("explicit install required"));
        for unsafe_message in [
            "studiofs_meta_v2",
            "studiofs_meta_v1x",
            "_studiofs_meta_v1_",
            "studiofs_meta_v1 another_opaque_123",
            "studiofs_meta_v1 password=example",
        ] {
            assert_eq!(
                RedactedBackendMessage::new(unsafe_message).as_str(),
                RedactedBackendMessage::FALLBACK
            );
        }
    }
}
