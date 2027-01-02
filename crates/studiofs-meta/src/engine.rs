//! Metadata-engine interfaces and shared types.
//!
//! `MetaEngine` is the aggregate capability contract for metadata operations.
//! Mounted foreground metadata is served from local `redb`. For PostgreSQL-
//! backed volumes, `PgMetaEngine` bootstraps and replicates shared state to its
//! local `redb` view; PostgreSQL is not a foreground metadata read backend.

use crate::types::*;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::sync::Arc;

/// Aggregate latency for one metadata storage stage.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct MetadataWriteStageTiming {
    /// Number of observed operations.
    pub calls: u64,
    /// Total elapsed time in nanoseconds.
    pub total_ns: u64,
    /// Longest observed operation in nanoseconds.
    pub max_ns: u64,
}

/// Shared low-cardinality timing for local metadata write transactions.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct MetadataWriteObservability {
    /// Time spent obtaining the local metadata write transaction.
    pub begin_write: MetadataWriteStageTiming,
    /// Time spent holding the transaction before its commit or abort starts.
    pub mutation: MetadataWriteStageTiming,
    /// Time spent committing the local metadata transaction.
    pub commit: MetadataWriteStageTiming,
    /// Aggregate observability for regular-file overlay batches.
    #[serde(default)]
    pub batch: MetadataBatchWriteObservability,
}

/// Counts and latency for regular-file overlay batches.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct MetadataBatchWriteObservability {
    /// Number of submitted batches.
    pub batches: u64,
    /// Number of requested operations.
    pub requested_ops: u64,
    /// Number of operations completed before a failure, or all operations on success.
    pub actual_ops: u64,
    /// Estimated slices submitted across all batches.
    pub estimated_slices: u64,
    /// Estimated payload bytes submitted across all batches.
    pub estimated_payload_bytes: u64,
    /// Number of batches that failed.
    pub failures: u64,
    /// Last failing zero-based operation index, if any.
    pub rollback_index: Option<u64>,
    /// Total batch operation latency in nanoseconds.
    pub total_ns: u64,
}

// =============================================================================
// Errors
// =============================================================================
/// Reason a PostgreSQL serving-checkpoint descriptor failed validation.
#[derive(Debug, Clone, Copy, Eq, PartialEq, thiserror::Error)]
pub enum CheckpointDescriptorFailure {
    /// The descriptor does not identify a valid PostgreSQL volume.
    #[error("volume identity is invalid")]
    VolumeIdentity,
    /// The checkpoint version is outside the remote head range.
    #[error("checkpoint version is outside the remote head range")]
    Version,
    /// The descriptor is not marked as a completed publication.
    #[error("publication state is not published")]
    PublicationState,
    /// The descriptor has no positive publication generation.
    #[error("publication generation is not positive")]
    Generation,
    /// The descriptor checksum does not match the checkpoint bytes.
    #[error("SHA-256 checksum does not match checkpoint bytes")]
    Checksum,
    /// The serialized format information does not match the volume descriptor.
    #[error("format information does not match the volume descriptor")]
    FormatInfo,
    /// The checkpoint bytes are not a serving checkpoint payload.
    #[error("checkpoint bytes are invalid")]
    CheckpointBytes,
    /// The envelope identifies a different volume or event-log cut.
    #[error("checkpoint envelope identity does not match the descriptor")]
    EnvelopeIdentity,
}

/// Persisted serving checkpoint byte format and state schema pair.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckpointEncoding {
    /// Persisted byte format version.
    pub format: i16,
    /// Persisted serving-state schema version.
    pub schema: i16,
}

/// One self-consistent PostgreSQL record used to bootstrap a fresh client.
///
/// `checkpoint_version` is the exact event-log replay floor. A reader must
/// request subsequent rows with `batch_version > checkpoint_version`.
#[derive(Clone, Eq, PartialEq)]
pub struct BootstrapCheckpointDescriptor {
    /// PostgreSQL logical volume identifier.
    pub volume_id: i64,
    /// Stable volume UUID from the PostgreSQL `volumes` row.
    pub volume_uuid: String,
    /// Serialized local format information needed to create a client cache.
    pub format_info_bytes: Vec<u8>,
    /// PostgreSQL/local metadata format boundary.
    pub metadata_format_version: u16,
    /// Remote metadata head observed with this descriptor.
    pub remote_head_version: i64,
    /// Exact event-log version represented by the checkpoint and replay floor.
    pub checkpoint_version: i64,
    /// Declared checkpoint format and schema, when stored separately from the baseline slot.
    pub checkpoint_encoding: Option<CheckpointEncoding>,
    /// Serialized remote-visible serving checkpoint.
    pub checkpoint_bytes: Vec<u8>,
    /// SHA-256 digest of `checkpoint_bytes`.
    pub checkpoint_sha256: Vec<u8>,
    /// PostgreSQL publication state for this descriptor.
    pub publication_state: String,
    /// Monotonic publication generation.
    pub publication_generation: i64,
}

impl std::fmt::Debug for BootstrapCheckpointDescriptor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BootstrapCheckpointDescriptor")
            .field("volume_id", &self.volume_id)
            .field("volume_uuid", &self.volume_uuid)
            .field("metadata_format_version", &self.metadata_format_version)
            .field("remote_head_version", &self.remote_head_version)
            .field("checkpoint_version", &self.checkpoint_version)
            .field("checkpoint_encoding", &self.checkpoint_encoding)
            .field("checkpoint_bytes_len", &self.checkpoint_bytes.len())
            .field("checkpoint_sha256_len", &self.checkpoint_sha256.len())
            .field("format_info_bytes", &"<redacted>")
            .field("publication_state", &self.publication_state)
            .field("publication_generation", &self.publication_generation)
            .finish()
    }
}

impl BootstrapCheckpointDescriptor {
    /// Validates the descriptor and decodes its serving checkpoint payload.
    pub(crate) fn validate_and_decode(&self) -> MetaResult<crate::snapshot::ServingCheckpoint> {
        if self.volume_id <= 0 || self.volume_uuid.trim().is_empty() {
            return Err(MetaError::InvalidCheckpointDescriptor {
                reason: CheckpointDescriptorFailure::VolumeIdentity,
            });
        }
        crate::check_volume_format(self.metadata_format_version)?;
        if self.checkpoint_version < 0
            || self.remote_head_version < 0
            || self.checkpoint_version > self.remote_head_version
        {
            return Err(MetaError::InvalidCheckpointDescriptor {
                reason: CheckpointDescriptorFailure::Version,
            });
        }
        crate::validate_checkpoint_descriptor(
            &self.checkpoint_bytes,
            Some(&self.checkpoint_sha256),
            Some(&self.publication_state),
            Some(self.publication_generation),
        )?;

        let format_info = crate::decode_format_info(&self.format_info_bytes).map_err(|error| {
            if matches!(
                error,
                MetaError::UnsupportedFormatVersion { .. }
                    | MetaError::UpgradeRequired { .. }
                    | MetaError::NeedsMigration { .. }
            ) {
                error
            } else {
                MetaError::InvalidCheckpointDescriptor {
                    reason: CheckpointDescriptorFailure::FormatInfo,
                }
            }
        })?;
        let Some(volume_id) = format_info.metadata.shared_volume_id() else {
            return Err(MetaError::InvalidCheckpointDescriptor {
                reason: CheckpointDescriptorFailure::FormatInfo,
            });
        };
        if format_info.uuid != self.volume_uuid
            || !format_info.metadata.backend.is_shared_remote()
            || volume_id != self.volume_id
        {
            return Err(MetaError::InvalidCheckpointDescriptor {
                reason: CheckpointDescriptorFailure::FormatInfo,
            });
        }

        crate::snapshot::ServingCheckpoint::decode_published(
            &self.checkpoint_bytes,
            self.checkpoint_encoding,
            self.volume_id,
            self.checkpoint_version,
        )
    }

    /// Return the encoding verified by the serving checkpoint registry.
    pub fn validated_encoding(&self) -> MetaResult<CheckpointEncoding> {
        self.validate()?;
        crate::snapshot::ServingCheckpoint::published_encoding(&self.checkpoint_bytes)
    }

    /// Validates all identity, version, publication, and payload invariants.
    pub fn validate(&self) -> MetaResult<()> {
        self.validate_and_decode().map(|_| ())
    }
}

/// Why persisted state needs a newer binary. The decoder reports schema names
/// or a redaction marker; diagnostics omit the contents of malformed fields.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum UpgradeRequiredReason {
    /// A stopped local redb cache has a staged migration to resume.
    #[error(
        "local redb upgrade is pending; run `studiofs mupdate <volume> --dry-run` before retrying with --local-only in the test-successor build"
    )]
    LocalRedbUpgradePending,
    /// A metadata event uses an identity this binary cannot interpret.
    #[error(transparent)]
    UnsupportedEvent(crate::events::UnsupportedEventReason),
    /// A persisted settings record uses fields or variants this writer cannot preserve.
    #[error("unknown volume settings field or variant")]
    VolumeSettingsUnknown,
    /// `FormatInfo` (or a nested config) has a field this binary does not know.
    #[error("unknown FormatInfo field `{field}`")]
    UnknownFormatInfoField {
        /// Name of the unknown field.
        field: String,
    },
    /// `FormatInfo` uses an enum variant, such as a `MetadataBackend`, this binary does not know.
    #[error("unknown FormatInfo variant `{variant}`")]
    UnknownFormatInfoVariant {
        /// Name of the unknown variant.
        variant: String,
    },
    /// The shared metadata (PostgreSQL schema components or Redis layout
    /// revisions) records a component version this binary does not know;
    /// `known` is 0 for a component it has never heard of.
    #[error("schema component `{component}` is at version {found}, newer than {known}")]
    SchemaComponentNewer {
        /// Component name in `studiofs_schema_components` or the Redis layout.
        component: String,
        /// Recorded version.
        found: i32,
        /// Highest version this binary knows.
        known: i32,
    },
    /// The volume's write requirement was raised above what this binary can
    /// publish; reads keep working, publication is refused.
    #[error("volume write requirement is {found}, this binary publishes up to {supported}")]
    WriteRequirementNewer {
        /// Stored `write_requirement`.
        found: u16,
        /// [`crate::version::SHARED_WRITE_REQUIREMENT`] of this binary.
        supported: u16,
    },
    /// The volume protocol policy has a field or feature state this binary does not know.
    #[error("unknown volume protocol policy: {detail}")]
    VolumeProtocolUnknown {
        /// Decoder diagnostic; holds only capability and field names.
        detail: String,
    },
}

#[derive(Debug, Clone, thiserror::Error)]
/// Common metadata-layer error surface shared by all engine backends.
pub enum MetaError {
    /// A namespace target changed while a staged operation was in progress.
    #[error("target changed during operation")]
    TargetChanged,
    /// The requested inode does not exist in metadata.
    #[error("inode not found: {0}")]
    InodeNotFound(Ino),

    /// The caller asked for a contiguous single-payload projection of a file range represented by multiple slice spans.
    #[error(
        "non-contiguous regular-file graph cannot be represented as one payload: ino={ino}, block_index={block_index}"
    )]
    NonContiguousRegularFileGraph {
        /// Inode whose graph projection is non-contiguous.
        ino: Ino,
        /// Logical block slot that could not be projected as a single object.
        block_index: u32,
    },

    /// The requested directory entry does not exist under its parent.
    #[error("entry not found: {name:?} in parent {parent}")]
    EntryNotFound {
        /// Parent directory inode.
        parent: Ino,
        /// Entry name that was requested.
        name: String,
    },

    /// A conflicting directory entry already exists under the parent.
    #[error("entry already exists: {name:?} in parent {parent}")]
    EntryExists {
        /// Parent directory inode.
        parent: Ino,
        /// Entry name that already exists.
        name: String,
    },

    /// The target inode is not a directory.
    #[error("not a directory: inode {0}")]
    NotADirectory(Ino),

    /// The target directory still has children and cannot be removed.
    #[error("directory not empty: inode {0}")]
    DirNotEmpty(Ino),

    /// The target inode is a directory where a non-directory was required.
    #[error("is a directory: inode {0}")]
    IsADirectory(Ino),

    /// This build excludes the PostgreSQL metadata adapter.
    #[error("studiofs-meta was built without postgres support")]
    PostgresSupportDisabled,

    /// This build excludes the Redis-compatible metadata adapter.
    #[error("studiofs-meta was built without Redis-compatible metadata support")]
    RedisSupportDisabled,

    /// Mounting a Redis-compatible volume is not implemented in this build yet.
    #[error("mounting a Redis-backed volume is not supported by this build yet")]
    RedisMountUnsupported,

    /// Backend-specific storage or transport failure.
    #[error("storage error: {0}")]
    Storage(String),

    /// Another handle owns the local redb database.
    #[error(
        "local redb database is already open; unmount the volume or close the process using this cache"
    )]
    RedbDatabaseBusy,

    /// A different redb locking protocol is active on this local file.
    #[error(
        "local redb locking protocol mismatch; stop the other process before reopening this cache"
    )]
    RedbLockProtocolMismatch,

    /// A local redb file needs recovery before a read-only open can succeed.
    #[error(
        "local redb database requires repair; start the volume normally to recover the stopped cache"
    )]
    RedbRepairRequired,

    /// An existing redb database could not be opened.
    #[error("failed to open local redb database: {0}")]
    RedbOpen(#[source] std::sync::Arc<redb::DatabaseError>),

    /// Replaying this client's unflushed local events failed. `source` keeps the typed cause,
    /// so callers can still match on it; the message names the operation and sequence range.
    #[error("{operation} failed while replaying local events [{start_seq}, {end_seq}): {source}")]
    LocalReplayFailed {
        /// Startup step that owned the replay.
        operation: &'static str,
        /// First local event sequence in the replayed range (inclusive).
        start_seq: u64,
        /// Local event sequence after the replayed range (exclusive).
        end_seq: u64,
        /// Typed error from the replay itself.
        #[source]
        source: Box<MetaError>,
    },

    /// A bounded PostgreSQL catch-up page completed without advancing its cursor.
    #[error(
        "postgres metadata catch-up stalled at local version {local_version} while startup target is {target_version}"
    )]
    CatchUpStalled {
        /// Last local replay cursor observed by the catch-up loop.
        local_version: i64,
        /// Frozen startup target that the cursor could not reach.
        target_version: i64,
    },

    /// The next required PostgreSQL event batch is no longer present in the
    /// finite remote history.
    #[error(
        "postgres metadata replay gap after local version {local_version}: replay boundary is {first_available_version} while target is {target_version}"
    )]
    ReplayGap {
        /// Last local replay cursor observed before the missing range.
        local_version: i64,
        /// First event batch returned after the local cursor. For an empty
        /// replay window, this is `local_version + 1` as an explicit marker
        /// that no batch is available through `target_version`.
        first_available_version: i64,
        /// Frozen remote target being caught up to.
        target_version: i64,
    },

    /// The local cursor is older than the complete event history retained by
    /// PostgreSQL and must be replaced from a bootstrap checkpoint.
    #[error(
        "postgres metadata replay requires checkpoint rebootstrap after local version {local_version}: retained floor is {retained_floor}, checkpoint version is {checkpoint_version}, target is {target_version}"
    )]
    RebootstrapRequired {
        /// Last local replay cursor observed before the retained history.
        local_version: i64,
        /// Inclusive upper bound of complete event-log batches durably removed
        /// from PostgreSQL (`event_log_prune_floor`); the next replayable batch
        /// is `retained_floor + 1`.
        retained_floor: i64,
        /// Checkpoint version that identifies the descriptor for recovery.
        checkpoint_version: i64,
        /// Frozen remote target being caught up to.
        target_version: i64,
    },

    /// A startup catch-up session yielded after exhausting its page budget.
    #[error(
        "postgres metadata startup catch-up page budget exhausted at local version {local_version} after {pages} pages while startup target is {target_version}"
    )]
    CatchUpBudgetExceeded {
        /// Last local replay cursor observed by the catch-up session.
        local_version: i64,
        /// Frozen startup target that the next session must continue toward.
        target_version: i64,
        /// Number of complete pages applied by this session.
        pages: usize,
    },

    /// The local metadata serving view is unsafe to use.
    #[error("metadata serving lifecycle is fatal")]
    LifecycleFatal,

    /// The serving-checkpoint descriptor violates its publication contract.
    #[error("checkpoint descriptor is invalid: {reason}")]
    InvalidCheckpointDescriptor {
        /// Specific descriptor invariant that failed.
        reason: CheckpointDescriptorFailure,
    },

    /// PostgreSQL has no initialized bootstrap checkpoint descriptor for the volume.
    #[error("postgres bootstrap checkpoint descriptor is missing")]
    BootstrapCheckpointDescriptorMissing,

    /// No supported checkpoint can reach the current event-log retention floor.
    #[error(
        "a compatible serving checkpoint is required at or above event-log version {replay_floor}"
    )]
    NeedCompatibleCheckpoint {
        /// Earliest cursor from which retained events can be replayed.
        replay_floor: i64,
    },

    /// A persisted checkpoint declares a format or a serving schema this binary cannot decode.
    #[error("unsupported serving checkpoint format {format} or schema {schema}")]
    UnsupportedCheckpointEncoding {
        /// Persisted byte format.
        format: i16,
        /// Persisted serving-state schema.
        schema: i16,
    },

    /// The controller explicitly rejected authentication or authorization.
    #[error("access to volume metadata was revoked/denied")]
    ControllerAccessDenied,

    /// The metadata backend or remote service could not be reached.
    #[error("remote unavailable: {0}")]
    RemoteUnavailable(String),

    /// The metadata store requires repair before it can be used.
    #[error("metadata repair required: {0}")]
    RepairRequired(String),

    /// An operation exceeded its configured deadline.
    #[error("operation timed out: {0}")]
    Timeout(String),

    /// The global janitor lease was lost or is not held, so destructive
    /// cleanup must stop until it is reacquired.
    #[error("global janitor lease is not held")]
    JanitorLeaseLost,

    /// A local replay page was cancelled before its transaction was committed.
    #[error("postgres metadata catch-up cancelled")]
    CatchUpCancelled,

    /// A background worker operation was cancelled during metadata close.
    #[error("postgres worker operation cancelled during metadata close")]
    WorkerShutdownCancelled,

    /// A caller-scoped remote metadata operation (for example a CLI command
    /// interrupted by Ctrl-C) was cancelled. Unlike
    /// [`MetaError::WorkerShutdownCancelled`] it does not mean the engine is closing.
    #[error("metadata operation `{operation}` cancelled by caller")]
    OperationCancelled {
        /// Fixed operation name.
        operation: &'static str,
    },

    /// A local replay page exceeded its deadline before its transaction was committed.
    #[error("postgres metadata catch-up deadline exceeded")]
    CatchUpDeadlineExceeded,

    /// Serialization or deserialization failure for persisted metadata.
    #[error("serialization error: {0}")]
    Serialization(String),

    /// Persisted format metadata is structurally valid but violates the current format contract.
    #[error("invalid format config: {0}")]
    InvalidFormatConfig(#[from] FormatInfoError),

    /// The metadata store has not been initialized yet.
    #[error("format info not found — run `studiofs init` first")]
    NotFormatted,

    /// A published 0.2.x volume needs explicit adoption.
    #[error(
        "needs_migration: volume_format_needs_migration. Back up metadata format {found}, stop mounts and janitors, then with the 0.2.5 binary, run `studiofs upgrade <volume> --dry-run` on each cache"
    )]
    NeedsMigration {
        /// Legacy volume format.
        found: u16,
    },

    /// The local part of volume adoption was interrupted.
    #[error(
        "local volume adoption is pending; run `studiofs mupdate <volume> --dry-run` before retrying with the same arguments"
    )]
    LocalAdoptionPending,

    /// A persisted local or PostgreSQL metadata format is unsupported by this binary.
    #[error(
        "unsupported metadata/PG sync format version: found {found}, expected {expected}; preserve local caches and backups and use a matching StudioFS binary before rediscovery"
    )]
    UnsupportedFormatVersion {
        /// Version stored in local or PostgreSQL metadata.
        found: u16,
        /// Version expected by the running binary.
        expected: u16,
    },

    /// Persisted shared state uses something this binary does not know, so a
    /// newer StudioFS release is required.
    #[error(
        "upgrade required: {reason}; StudioFS {} cannot use this volume, install a newer StudioFS release",
        crate::version::CLIENT_RELEASE
    )]
    UpgradeRequired {
        /// What this binary does not understand.
        reason: UpgradeRequiredReason,
    },

    /// A non-additive PostgreSQL schema migration is pending, so implicit
    /// schema provisioning refuses to run.
    #[error(
        "PostgreSQL schema migration {component} {version} ({name}, {phase}) is pending; stop mounts and janitors, then run `studiofs mupdate <volume> --dry-run`"
    )]
    SchemaMigrationPending {
        /// Component of the pending migration.
        component: &'static str,
        /// Version the migration records.
        version: i32,
        /// Migration name.
        name: &'static str,
        /// `additive`, `backfill` or `contract`.
        phase: &'static str,
    },

    /// A volume protocol policy change was rejected.
    #[error("volume protocol change rejected: {0}")]
    VolumeProtocolRejected(#[from] crate::volume_protocol::ProtocolRejection),

    /// An xattr write exceeded the backend-supported value size limit.
    #[error("xattr value too large: actual={actual} bytes, limit={limit} bytes")]
    XattrValueTooLarge {
        /// Actual xattr value size in bytes.
        actual: usize,
        /// Maximum allowed xattr value size in bytes.
        limit: usize,
    },

    /// A single event exceeds the PostgreSQL replay byte budget.
    #[error(
        "event exceeds PostgreSQL replay byte limit: estimated={estimated} bytes, limit={limit} bytes"
    )]
    EventTooLarge {
        /// Conservative response-byte estimate for the encoded event row.
        estimated: i64,
        /// Maximum response-byte budget for one replay batch.
        limit: i64,
    },

    /// The local metadata store belongs to a different remote volume UUID.
    #[error("disk UUID mismatch: local={local}, remote={remote}")]
    UuidMismatch {
        /// UUID stored in the local metadata database.
        local: String,
        /// UUID observed from the authoritative remote metadata source.
        remote: String,
    },

    /// ACL evaluation rejected the requested access for the principal.
    #[error(
        "access denied: ino={ino}, principal={principal}, required={required:?}, actual={actual:?}"
    )]
    AccessDenied {
        /// Inode that denied access.
        ino: Ino,
        /// Principal being authorized.
        principal: String,
        /// Minimum access required for the attempted operation.
        required: AccessLevel,
        /// Effective access currently granted to the principal.
        actual: AccessLevel,
    },

    /// A namespace mutation failed at a specific position in an ordered batch.
    #[error("namespace batch operation {index} failed: {source}")]
    NamespaceBatchOperation {
        /// Zero-based position of the failed operation.
        index: usize,
        /// Error returned while applying the operation.
        #[source]
        source: Box<MetaError>,
    },
    /// A regular-file overlay mutation failed at a specific position in an ordered batch.
    #[error("regular-file overlay batch operation {index} failed: {source}")]
    RegularFileOverlayBatchOperation {
        /// Zero-based position of the failed operation.
        index: usize,
        /// Error returned while applying the operation.
        #[source]
        source: Box<MetaError>,
    },
}

/// Standard result type returned by metadata APIs.
pub type MetaResult<T> = Result<T, MetaError>;

impl From<crate::schema::EncryptionContractError> for MetaError {
    fn from(error: crate::schema::EncryptionContractError) -> Self {
        Self::InvalidFormatConfig(FormatInfoError::Encryption(error))
    }
}

impl MetaError {
    /// Returns `true` when the error indicates that the redb database file
    /// requires repair (e.g. after an unclean shutdown) and the read-only
    /// probe could not service the open.  Callers can retry with a writable
    /// `Database::open()` which auto-recovers.
    pub fn is_redb_repair_needed(&self) -> bool {
        matches!(self, Self::RedbRepairRequired)
    }

    /// Returns `true` when the global janitor lease was lost or is not held.
    #[must_use]
    pub fn is_janitor_lease_lost(&self) -> bool {
        matches!(self, Self::JanitorLeaseLost)
    }

    /// Returns `true` when the remote metadata source could not be reached or
    /// a bounded operation against it timed out.
    #[must_use]
    pub fn is_reachability_error(&self) -> bool {
        matches!(
            self,
            MetaError::RemoteUnavailable(_) | MetaError::Timeout(_)
        )
    }
}

/// `setxattr` flag: create attribute, fail if key already exists.
pub const XATTR_CREATE_FLAG: u32 = 1;
/// `setxattr` flag: replace attribute, fail if key does not exist.
pub const XATTR_REPLACE_FLAG: u32 = 2;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
/// Best-effort counts of local metadata work that still needs remote flush.
pub struct MetadataReplicationBacklog {
    /// Number of queued local operations not yet flushed.
    pub pending_ops: u32,
    /// Number of operations currently being flushed in the background.
    pub inflight_ops: u32,
}

/// Snapshot of one local metadata journal boundary and its durable replication
/// acknowledgment state.
///
/// `local_event_end` and `durable_cursor` are exclusive sequence positions.
/// The journal can contain local-only events; retiring those events advances
/// the same cursor without creating outbound PostgreSQL work.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalOutboundAckSnapshot {
    /// Exclusive end of the local event journal when this snapshot was taken.
    pub local_event_end: u64,
    /// First local event sequence not yet durably acknowledged as complete.
    pub durable_cursor: u64,
    /// Local operations queued for remote publication.
    pub pending_ops: u32,
    /// Local operations currently being published or self-acknowledged.
    pub inflight_ops: u32,
}

impl LocalOutboundAckSnapshot {
    /// Whether the durable cursor has reached this snapshot's exclusive end.
    /// Later local mutations do not affect this result.
    pub fn is_acknowledged(self) -> bool {
        self.durable_cursor >= self.local_event_end
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
/// Best-effort counters for push-plus-poll metadata invalidation.
pub struct MetadataInvalidationDiagnostics {
    /// Number of PostgreSQL metadata NOTIFY messages received by this client.
    pub notifications_received: u64,
    /// Number of metadata listener reconnect attempts after the first listen.
    pub listener_reconnects: u64,
    /// Number of periodic fallback polls that discovered remote metadata.
    pub fallback_poll_discoveries: u64,
    /// Number of metadata sync attempts that returned an error.
    pub sync_errors: u64,
    /// Unix timestamp in milliseconds for the last successful metadata sync.
    pub last_successful_sync_unix_ms: Option<i64>,
}

/// Signal explaining why a PostgreSQL bootstrap checkpoint should be refreshed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MetadataCheckpointRefreshReason {
    /// The metadata head is beyond the configured version-lag limit.
    VersionLag,
    /// Event-log payload bytes since the checkpoint reached the configured limit.
    EventPayloadBytes,
    /// The checkpoint is old enough while the volume has changed.
    Age,
}

impl std::fmt::Display for MetadataCheckpointRefreshReason {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::VersionLag => "version lag",
            Self::EventPayloadBytes => "event payload bytes",
            Self::Age => "age",
        })
    }
}

/// Best-effort measurements and request state for bootstrap checkpoint freshness.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataCheckpointFreshnessDiagnostics {
    /// Last observed metadata head version.
    pub head_version: Option<u64>,
    /// Last observed bootstrap checkpoint version.
    pub checkpoint_version: Option<u64>,
    /// Nonnegative version distance between the head and checkpoint.
    pub version_lag: u64,
    /// Encoded event-payload bytes recorded after the checkpoint.
    pub event_payload_bytes_since_checkpoint: u64,
    /// Checkpoint age in milliseconds when the volume has changed.
    pub checkpoint_age_ms: Option<u64>,
    /// Configured maximum version distance before requesting a refresh.
    pub max_version_lag: u64,
    /// Configured maximum event-payload bytes before requesting a refresh.
    pub max_event_payload_bytes: u64,
    /// Configured maximum changing-volume checkpoint age in milliseconds.
    pub max_checkpoint_age_ms: u64,
    /// Whether the latest observation requests a checkpoint refresh.
    pub refresh_needed: bool,
    /// Deterministic reason for the latest refresh request, if any.
    pub refresh_reason: Option<MetadataCheckpointRefreshReason>,
    /// Number of transitions from fresh to refresh-needed state.
    pub refresh_requests: u64,
    /// Serialized serving-checkpoint payload size from the last successful publication.
    #[serde(default)]
    pub last_checkpoint_payload_bytes: Option<u64>,
    /// Local checkpoint export, serialization, and hashing duration in microseconds.
    #[serde(default)]
    pub last_checkpoint_build_duration_us: Option<u64>,
    /// Fenced PostgreSQL checkpoint publication duration in microseconds.
    #[serde(default)]
    pub last_checkpoint_publish_duration_us: Option<u64>,
    /// End-to-end checkpoint build and publication duration in microseconds.
    #[serde(default)]
    pub last_checkpoint_total_duration_us: Option<u64>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
/// Progress evidence used by the mount-local coherence health tracker.
pub struct MetadataCoherenceProgress {
    /// Highest metadata version applied to the local serving view.
    pub applied_version: Option<u64>,
    /// Last observed authoritative remote metadata head, when available.
    pub remote_head_version: Option<u64>,
    /// Whether the metadata source has a currently successful command path.
    pub source_connected: bool,
    /// Whether `remote_head_version` is authoritative for this engine.
    pub remote_authoritative: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// Outcome of a best-effort local metadata storage compaction attempt.
pub enum LocalStorageCompactionResult {
    /// Compaction reclaimed space or otherwise made progress.
    Compacted,
    /// Compaction was skipped because metadata transactions were active.
    SkippedBusy,
    /// Compaction was not applicable or had no reclaimable work.
    NoWork,
}

/// Reason a local metadata storage compaction attempt could not proceed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalStorageCompactionSkipReason {
    /// The internal metadata database lock was already held by another operation.
    DatabaseLockContended,
    /// redb still had a transaction active when compaction was attempted.
    ActiveTransaction,
}

/// Best-effort physical, page, event-log, and compaction diagnostics for local metadata redb.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LocalStorageDiagnostics {
    /// Logical length of the metadata database file from filesystem metadata.
    pub physical_file_bytes: Option<u64>,
    /// Page count reported by redb.
    pub allocated_pages: Option<u64>,
    /// User-data leaf page count reported by redb.
    pub leaf_pages: Option<u64>,
    /// User-data B-tree branch page count reported by redb.
    pub branch_pages: Option<u64>,
    /// Maximum B-tree traversal distance reported by redb across tables.
    pub tree_height: Option<u32>,
    /// Key and value bytes stored in redb leaf pages, excluding index overhead.
    pub stored_bytes: Option<u64>,
    /// Metadata bytes reported by redb, including B-tree index overhead.
    pub metadata_bytes: Option<u64>,
    /// Fragmented bytes reported by redb, including free pages.
    pub fragmented_bytes: Option<u64>,
    /// Page size reported by redb.
    pub page_size_bytes: Option<u64>,
    /// Lowest sequence still present in the local metadata event log.
    pub first_local_event_seq: Option<u64>,
    /// Reported exclusive next sequence, at least one past the retained event tail.
    pub next_local_event_seq: Option<u64>,
    /// End-exclusive sequence span still retained in the local metadata event log.
    pub retained_local_event_span: Option<u64>,
    /// Inclusive acknowledged/pruned-through frontier; gaps may have no corresponding event row.
    pub local_event_log_pruned_through_seq: Option<u64>,
    /// Cumulative local event rows removed since this metadata engine was opened.
    pub local_event_log_pruned_rows_total: u64,
    /// Cumulative encoded event payload bytes removed since this metadata engine was opened.
    pub local_event_log_pruned_payload_bytes_total: u64,
    /// Background prune batches skipped because a redb writer was busy since this engine opened.
    pub local_event_log_prune_skipped_busy_total: u64,
    /// Number of local dentry authority summary rows, omitted when unavailable.
    pub local_dentry_mutation_baseline_rows: Option<u64>,
    /// Rows removed by the latest prune attempt; `None` before an attempt or after an error.
    pub last_local_event_log_prune_rows: Option<u64>,
    /// First sequence removed by the most recent non-empty successful prune batch.
    pub last_local_event_log_prune_first_seq: Option<u64>,
    /// Last sequence removed by the most recent non-empty successful prune batch.
    pub last_local_event_log_prune_last_seq: Option<u64>,
    /// Encoded payload bytes removed by the latest attempt; `None` before an attempt or on error.
    pub last_local_event_log_prune_payload_bytes: Option<u64>,
    /// Elapsed nanoseconds for the most recent prune attempt.
    pub last_local_event_log_prune_duration_ns: Option<u64>,
    /// Compaction calls since this metadata engine was opened.
    pub compaction_attempts: u64,
    /// Calls where redb compaction made progress.
    pub compaction_compacted: u64,
    /// Calls where redb had no compaction work.
    pub compaction_no_work: u64,
    /// Calls skipped because a lock or redb transaction was busy.
    pub compaction_skipped_busy: u64,
    /// Calls that returned a storage error.
    pub compaction_errors: u64,
    /// Outcome of the most recent attempt, if it did not return an error.
    pub last_compaction_result: Option<LocalStorageCompactionResult>,
    /// Whether the most recent attempt returned an error.
    pub last_compaction_error: bool,
    /// Busy reason for the most recent attempt, if it was skipped.
    pub last_compaction_skip_reason: Option<LocalStorageCompactionSkipReason>,
    /// Elapsed nanoseconds for the most recent attempt.
    pub last_compaction_duration_ns: Option<u64>,
    /// Physical file bytes immediately before the most recent successful compaction.
    pub last_success_bytes_before: Option<u64>,
    /// Physical file bytes immediately after the most recent successful compaction.
    pub last_success_bytes_after: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
/// Whether this engine instance is still allowed to accept new mutations.
pub struct MetadataAuthorityStatus {
    /// `true` when inode id allocation still has local headroom.
    pub inode_id_headroom: bool,
    /// `true` when object ID allocation still has local headroom.
    pub object_id_headroom: bool,
}

impl MetadataAuthorityStatus {
    /// Return a status that permits new mutations.
    pub const fn writable() -> Self {
        Self {
            inode_id_headroom: true,
            object_id_headroom: true,
        }
    }

    /// Return a status that blocks new mutations.
    pub const fn read_only() -> Self {
        Self {
            inode_id_headroom: false,
            object_id_headroom: false,
        }
    }

    /// Return `true` when both inode and block allocators still have headroom.
    pub const fn allows_new_mutations(self) -> bool {
        self.inode_id_headroom && self.object_id_headroom
    }
}

impl Default for MetadataAuthorityStatus {
    fn default() -> Self {
        Self::writable()
    }
}

/// Lifecycle of the local serving view and PostgreSQL startup synchronization.
///
/// The lifecycle is intentionally separate from [`MetadataAuthorityStatus`].
/// A local view can be readable while it is catching up, and an established
/// client can retain write authority while PostgreSQL is temporarily
/// unavailable.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub enum PgSyncLifecycle {
    /// The local serving view is open and safe for reads, but startup gates
    /// have not yet granted lifecycle write permission.
    #[default]
    LocalReady = 0,
    /// Remote checkpoint or event-log state is being applied toward a frozen
    /// startup target.
    CatchingUp = 1,
    /// The current startup target has been reached; allocator authority is
    /// still evaluated independently.
    TargetReached = 2,
    /// The target is complete but the paired local allocator authority is not
    /// currently available.
    AllocatorPending = 3,
    /// The local view and lifecycle gates permit normal operation.
    Live = 4,
    /// The local view remains usable for reads, but a recoverable sync or
    /// authority failure requires read-only operation.
    Degraded = 5,
    /// The local serving view cannot be used safely.
    Fatal = 6,
    /// The volume may be read and replayed, but its policy refuses publication.
    ReadOnlyCompatible = 7,
}

impl PgSyncLifecycle {
    /// Return whether foreground reads are permitted in this lifecycle.
    pub const fn allows_reads(self) -> bool {
        !matches!(self, Self::Fatal)
    }

    /// Return whether the lifecycle itself permits new mutations.
    ///
    /// Allocator authority is an independent second gate and is evaluated by
    /// [`PgSyncStatus::allows_new_mutations`].
    pub const fn allows_new_mutations(self) -> bool {
        matches!(self, Self::Live)
    }

    /// Return whether a lifecycle transition is valid for the startup/recovery
    /// state machine.
    pub const fn can_transition_to(self, next: Self) -> bool {
        if self as u8 == next as u8 {
            return true;
        }
        if matches!(next, Self::ReadOnlyCompatible) {
            return !matches!(self, Self::Fatal);
        }

        match self {
            Self::LocalReady => matches!(
                next,
                Self::CatchingUp
                    | Self::TargetReached
                    | Self::AllocatorPending
                    | Self::Live
                    | Self::Degraded
                    | Self::Fatal
            ),
            Self::CatchingUp => matches!(next, Self::TargetReached | Self::Degraded | Self::Fatal),
            Self::TargetReached => {
                matches!(
                    next,
                    Self::AllocatorPending | Self::Live | Self::Degraded | Self::Fatal
                )
            }
            Self::AllocatorPending => matches!(
                next,
                Self::CatchingUp | Self::Live | Self::Degraded | Self::Fatal
            ),
            Self::Live => matches!(next, Self::AllocatorPending | Self::Degraded | Self::Fatal),
            Self::Degraded => matches!(next, Self::LocalReady | Self::CatchingUp | Self::Fatal),
            Self::ReadOnlyCompatible => {
                matches!(next, Self::CatchingUp | Self::Degraded | Self::Fatal)
            }
            Self::Fatal => false,
        }
    }
}

/// Snapshot of PostgreSQL synchronization lifecycle and local write authority.
///
/// `lifecycle` describes local serving/catch-up health. `authority` describes
/// the paired allocator headroom. New mutations require both dimensions to
/// allow them; reads require only a non-fatal lifecycle.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PgSyncStatus {
    /// Current local serving and synchronization lifecycle.
    pub lifecycle: PgSyncLifecycle,
    /// Current paired local allocator authority.
    pub authority: MetadataAuthorityStatus,
}

impl PgSyncStatus {
    /// Build a status from independent lifecycle and allocator observations.
    pub const fn new(lifecycle: PgSyncLifecycle, authority: MetadataAuthorityStatus) -> Self {
        Self {
            lifecycle,
            authority,
        }
    }

    /// Return whether both lifecycle and paired allocator authority permit a
    /// new mutation.
    pub const fn allows_new_mutations(self) -> bool {
        self.lifecycle.allows_new_mutations() && self.authority.allows_new_mutations()
    }
}

/// Safe failure categories retained for PostgreSQL synchronization diagnostics.
///
/// Remote error text is intentionally discarded because it can contain a DSN,
/// credential, or backend-specific detail that is not suitable for status output.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PgSyncFailure {
    /// The remote metadata service could not be reached.
    RemoteUnavailable,
    /// A bounded synchronization operation exceeded its deadline.
    Timeout,
    /// A catch-up page or background worker operation was cancelled.
    Cancelled,
    /// The local cursor fell behind the retained remote event history.
    ReplayGap {
        /// Last local replay cursor before the missing range.
        local_version: Option<u64>,
        /// First available remote batch after the local cursor.
        first_available_version: Option<u64>,
        /// Frozen target for the catch-up session.
        target_version: Option<u64>,
    },
    /// The local cursor is below the retained event history and needs a
    /// bootstrap checkpoint re-import.
    RebootstrapRequired {
        /// Last local replay cursor before the retained history.
        local_version: Option<u64>,
        /// Inclusive upper bound of complete event-log batches durably removed
        /// remotely (`event_log_prune_floor`); the next replayable batch is
        /// `retained_floor + 1`.
        retained_floor: Option<u64>,
        /// Checkpoint version identifying the recovery descriptor.
        checkpoint_version: Option<u64>,
        /// Frozen target for the catch-up session.
        target_version: Option<u64>,
    },
    /// A catch-up page did not advance the local cursor.
    CatchUpStalled {
        /// Last local replay cursor observed by the stalled session.
        local_version: Option<u64>,
        /// Frozen target for the stalled session.
        target_version: Option<u64>,
    },
    /// A bounded catch-up session yielded after consuming its page budget.
    CatchUpBudgetExceeded {
        /// Last local replay cursor observed by the session.
        local_version: Option<u64>,
        /// Frozen target for the session.
        target_version: Option<u64>,
        /// Number of complete pages applied by the session.
        pages: u64,
    },
    /// The remote serving checkpoint could not be used.
    InvalidCheckpoint,
    /// No compatible checkpoint can reach the retained replay cursor.
    NeedCompatibleCheckpoint {
        /// Earliest cursor from which retained events can be replayed.
        replay_floor: i64,
    },
    /// The local binary and persisted PostgreSQL metadata use different formats.
    UnsupportedFormat {
        /// Format version found in persisted metadata.
        found: u16,
        /// Format version expected by this binary.
        expected: u16,
    },
    /// The volume must be adopted by the explicit mupdate command.
    NeedsMigration {
        /// Legacy volume format found in shared metadata.
        found: u16,
    },
    /// The publication session evaluated a previous volume policy epoch.
    StalePolicy,
    /// Persisted shared state needs a newer StudioFS release.
    UpgradeRequired,
    /// The local and remote volume identities differ.
    UuidMismatch,
    /// The local serving lifecycle entered its fatal state.
    LifecycleFatal,
    /// A local or backend storage operation failed.
    Storage,
    /// Pending local events need a reader capability the volume protocol does
    /// not require, so they stay unpublished until the policy carries them.
    PublicationBlocked,
    /// A synchronization failure did not match a more specific safe category.
    Other,
}

impl PgSyncFailure {
    /// Classify a metadata error without retaining potentially sensitive detail.
    pub(crate) fn from_error(error: &MetaError) -> Self {
        match error {
            MetaError::RemoteUnavailable(_) => Self::RemoteUnavailable,
            MetaError::Timeout(_) => Self::Timeout,
            MetaError::CatchUpDeadlineExceeded => Self::Timeout,
            MetaError::CatchUpCancelled
            | MetaError::WorkerShutdownCancelled
            | MetaError::OperationCancelled { .. } => Self::Cancelled,
            MetaError::ReplayGap {
                local_version,
                first_available_version,
                target_version,
            } => Self::ReplayGap {
                local_version: (*local_version).try_into().ok(),
                first_available_version: (*first_available_version).try_into().ok(),
                target_version: (*target_version).try_into().ok(),
            },
            MetaError::RebootstrapRequired {
                local_version,
                retained_floor,
                checkpoint_version,
                target_version,
            } => Self::RebootstrapRequired {
                local_version: (*local_version).try_into().ok(),
                retained_floor: (*retained_floor).try_into().ok(),
                checkpoint_version: (*checkpoint_version).try_into().ok(),
                target_version: (*target_version).try_into().ok(),
            },
            MetaError::CatchUpStalled {
                local_version,
                target_version,
            } => Self::CatchUpStalled {
                local_version: (*local_version).try_into().ok(),
                target_version: (*target_version).try_into().ok(),
            },
            MetaError::CatchUpBudgetExceeded {
                local_version,
                target_version,
                pages,
            } => Self::CatchUpBudgetExceeded {
                local_version: (*local_version).try_into().ok(),
                target_version: (*target_version).try_into().ok(),
                pages: (*pages).try_into().unwrap_or_default(),
            },
            MetaError::InvalidCheckpointDescriptor { .. }
            | MetaError::BootstrapCheckpointDescriptorMissing => Self::InvalidCheckpoint,
            MetaError::NeedCompatibleCheckpoint { replay_floor } => {
                Self::NeedCompatibleCheckpoint {
                    replay_floor: *replay_floor,
                }
            }
            MetaError::UnsupportedCheckpointEncoding { .. } => Self::UpgradeRequired,
            MetaError::NeedsMigration { found } => Self::NeedsMigration { found: *found },
            MetaError::UnsupportedFormatVersion { found, expected } => Self::UnsupportedFormat {
                found: *found,
                expected: *expected,
            },
            MetaError::UpgradeRequired { .. } => Self::UpgradeRequired,
            MetaError::UuidMismatch { .. } => Self::UuidMismatch,
            MetaError::LifecycleFatal => Self::LifecycleFatal,
            MetaError::VolumeProtocolRejected(
                crate::volume_protocol::ProtocolRejection::EventNotRepresentable { .. },
            ) => Self::PublicationBlocked,
            MetaError::VolumeProtocolRejected(
                crate::volume_protocol::ProtocolRejection::EpochConflict { .. },
            ) => Self::StalePolicy,
            MetaError::EventTooLarge { .. }
            | MetaError::RepairRequired(_)
            | MetaError::Serialization(_)
            | MetaError::Storage(_) => Self::Storage,
            MetaError::NamespaceBatchOperation { source, .. }
            | MetaError::RegularFileOverlayBatchOperation { source, .. }
            | MetaError::LocalReplayFailed { source, .. } => Self::from_error(source),
            _ => Self::Other,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct PgSyncVersionDisplay(Option<u64>);

impl std::fmt::Display for PgSyncVersionDisplay {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            Some(version) => write!(formatter, "{version}"),
            None => formatter.write_str("unknown"),
        }
    }
}

impl std::fmt::Display for PgSyncFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::RemoteUnavailable => formatter.write_str("remote unavailable"),
            Self::Timeout => formatter.write_str("synchronization timed out"),
            Self::Cancelled => formatter.write_str("catch-up cancelled"),
            Self::ReplayGap {
                local_version,
                first_available_version,
                target_version,
            } => write!(
                formatter,
                "replay gap (local cursor {}, first available {}, target {})",
                PgSyncVersionDisplay(*local_version),
                PgSyncVersionDisplay(*first_available_version),
                PgSyncVersionDisplay(*target_version),
            ),
            Self::RebootstrapRequired {
                local_version,
                retained_floor,
                checkpoint_version,
                target_version,
            } => write!(
                formatter,
                "checkpoint rebootstrap required (local cursor {}, retained floor {}, checkpoint {}, target {})",
                PgSyncVersionDisplay(*local_version),
                PgSyncVersionDisplay(*retained_floor),
                PgSyncVersionDisplay(*checkpoint_version),
                PgSyncVersionDisplay(*target_version),
            ),
            Self::CatchUpStalled {
                local_version,
                target_version,
            } => write!(
                formatter,
                "catch-up stalled (local cursor {}, target {})",
                PgSyncVersionDisplay(*local_version),
                PgSyncVersionDisplay(*target_version),
            ),
            Self::CatchUpBudgetExceeded {
                local_version,
                target_version,
                pages,
            } => write!(
                formatter,
                "catch-up page budget exhausted (local cursor {}, target {}, {pages} pages)",
                PgSyncVersionDisplay(*local_version),
                PgSyncVersionDisplay(*target_version),
            ),
            Self::InvalidCheckpoint => formatter.write_str("invalid checkpoint"),
            Self::NeedCompatibleCheckpoint { replay_floor } => write!(
                formatter,
                "compatible checkpoint required at or above event-log version {replay_floor}"
            ),
            Self::UnsupportedFormat { found, expected } => write!(
                formatter,
                "unsupported format (found {found}, expected {expected})"
            ),
            Self::NeedsMigration { found } => {
                write!(formatter, "volume format {found} needs migration; with the 0.2.5 binary, run `studiofs upgrade <volume> --dry-run`")
            }
            Self::StalePolicy => formatter.write_str("volume policy epoch changed"),
            Self::UpgradeRequired => formatter.write_str("upgrade required"),
            Self::UuidMismatch => formatter.write_str("volume UUID mismatch"),
            Self::LifecycleFatal => formatter.write_str("fatal synchronization lifecycle"),
            Self::Storage => formatter.write_str("metadata storage error"),
            Self::PublicationBlocked => formatter.write_str(
                "publication blocked: pending events need a reader capability the volume protocol does not require",
            ),
            Self::Other => formatter.write_str("other synchronization error"),
        }
    }
}

/// Reason why the current engine does not have write authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PgSyncWriteAuthorityReason {
    /// The synchronization lifecycle is not `Live`.
    LifecycleNotLive,
    /// The inode allocator has no local headroom.
    InodeIdHeadroomUnavailable,
    /// The object-id allocator has no local headroom.
    ObjectIdHeadroomUnavailable,
    /// Both paired allocators have no local headroom.
    BothAllocatorsHeadroomUnavailable,
    /// The metadata engine is wrapped by an explicitly read-only mount.
    ReadOnlyMount,
}

impl std::fmt::Display for PgSyncWriteAuthorityReason {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::LifecycleNotLive => "synchronization lifecycle is not live",
            Self::InodeIdHeadroomUnavailable => "inode allocator headroom unavailable",
            Self::ObjectIdHeadroomUnavailable => "object-id allocator headroom unavailable",
            Self::BothAllocatorsHeadroomUnavailable => "both allocator headrooms unavailable",
            Self::ReadOnlyMount => "mount is read-only",
        })
    }
}

/// Structured, low-cost PostgreSQL synchronization diagnostics.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgSyncDiagnostics {
    /// Local journal events held for explicit BYOS recovery.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub byos_quarantined_events: u64,
    /// Shared metadata backend serving this mount. `None` when the diagnostics
    /// came from a peer that predates the field.
    #[serde(default)]
    pub backend: Option<crate::schema::MetadataBackend>,
    /// Current PostgreSQL synchronization lifecycle.
    pub lifecycle: PgSyncLifecycle,
    /// Highest metadata version applied to the local serving view.
    pub local_applied_version: Option<u64>,
    /// Frozen target for the current startup catch-up session.
    pub startup_target_version: Option<u64>,
    /// Most recent bounded observation of the remote metadata head.
    pub remote_head_version: Option<u64>,
    /// Remaining distance from local applied version to the frozen target.
    pub remaining_version_distance: Option<u64>,
    /// Page currently fetched or being applied, if any.
    pub current_page: Option<PgSyncPageDiagnostics>,
    /// Last page applied successfully by the local replay path.
    pub last_page: Option<PgSyncPageDiagnostics>,
    /// Paired allocator headroom used by the mutation gate.
    pub authority: MetadataAuthorityStatus,
    /// Whether the current snapshot allows new mutations.
    pub write_authority: bool,
    /// Why write authority is unavailable, when it is unavailable.
    pub write_authority_reason: Option<PgSyncWriteAuthorityReason>,
    /// Last meaningful synchronization failure, with sensitive detail removed.
    pub last_sync_error: Option<PgSyncFailure>,
    /// Existing checkpoint freshness and refresh-request state.
    pub checkpoint: MetadataCheckpointFreshnessDiagnostics,
    /// Whether replay history requires checkpoint rebootstrap recovery.
    pub rebootstrap_required: bool,
    /// Whether the metadata source was reachable for the most recent command.
    pub source_connected: bool,
    /// Number of metadata synchronization attempts that returned an error.
    pub sync_errors: u64,
    /// Unix timestamp for the last successful metadata synchronization.
    pub last_successful_sync_unix_ms: Option<i64>,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}
impl PgSyncDiagnostics {
    /// Build a backend-neutral diagnostic snapshot from the lifecycle gate.
    pub fn from_status(status: PgSyncStatus) -> Self {
        let write_authority = status.allows_new_mutations();
        let write_authority_reason = if write_authority {
            None
        } else if !matches!(
            status.lifecycle,
            PgSyncLifecycle::AllocatorPending | PgSyncLifecycle::Live
        ) {
            Some(PgSyncWriteAuthorityReason::LifecycleNotLive)
        } else {
            Some(
                match (
                    status.authority.inode_id_headroom,
                    status.authority.object_id_headroom,
                ) {
                    (false, false) => PgSyncWriteAuthorityReason::BothAllocatorsHeadroomUnavailable,
                    (false, true) => PgSyncWriteAuthorityReason::InodeIdHeadroomUnavailable,
                    (true, false) => PgSyncWriteAuthorityReason::ObjectIdHeadroomUnavailable,
                    (true, true) => PgSyncWriteAuthorityReason::LifecycleNotLive,
                },
            )
        };

        Self {
            lifecycle: status.lifecycle,
            authority: status.authority,
            write_authority,
            write_authority_reason,
            ..Self::default()
        }
    }
}

/// Metadata returned for one bounded PostgreSQL replay page.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgSyncPageDiagnostics {
    /// First batch version returned by the page.
    pub first_batch_version: Option<u64>,
    /// Last batch version returned by the page.
    pub last_batch_version: Option<u64>,
    /// Number of event batches in the page.
    pub batch_count: u64,
    /// Number of individual events in the page.
    pub event_count: u64,
    /// Estimated encoded response bytes for the page.
    pub response_bytes: u64,
    /// Whether more pages are needed to reach the target.
    pub has_more: bool,
    /// Whether one atomic batch exceeded the configured page byte budget.
    pub oversized: bool,
    /// Client-observed PostgreSQL page fetch duration in microseconds.
    #[serde(default)]
    pub query_duration_us: u64,
    /// Local decode and atomic redb apply duration in microseconds.
    #[serde(default)]
    pub apply_duration_us: u64,
    /// End-to-end page fetch and apply duration in microseconds.
    #[serde(default)]
    pub total_duration_us: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
/// Open-unlink orphan that still needs final cleanup after the last handle closes.
pub struct DeferredDeleteRecord {
    /// Orphaned inode awaiting deferred cleanup.
    pub ino: Ino,
    /// Parent directory from which the entry was removed.
    pub parent: Ino,
    /// Original dentry name removed from the parent.
    pub name: Vec<u8>,
    /// Unix timestamp when the record was created.
    pub created_at: i64,
}

/// Result of the last-handle (or restart) finalization of an open-unlinked inode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrphanInodeFinalization {
    /// The graph and inode were removed in one transaction and the freed
    /// objects queued for deletion.
    Removed {
        /// Unique object ids that left the local graph.
        removed_ids: Vec<u64>,
        /// Bytes subtracted from the used-space counter.
        freed_bytes: u64,
    },
    /// A current binding (`nlink > 0`) owns the inode again, for example after
    /// a losing retained child purge was reconciled; nothing was deleted.
    Live,
    /// The unlink is a retained child purge that shared authority has not
    /// acknowledged yet; it may still lose, so nothing was deleted.
    Deferred,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
/// Crash-recovery record for a namespace create that may need replay or cleanup.
pub struct PendingCreateRecord {
    /// Newly allocated inode for the pending create.
    pub ino: Ino,
    /// Parent directory that should contain the entry.
    pub parent: Ino,
    /// Entry name that is being created.
    pub name: Vec<u8>,
    /// File type of the pending inode.
    pub kind: FileType,
    /// Unix timestamp when the record was created.
    pub created_at: i64,
}

/// One of the namespace mutations supported by the deferred namespace queue.
#[derive(Debug, Clone)]
pub enum NamespaceMutation {
    /// Create a regular file with a caller-reserved inode.
    CreateFile {
        /// Caller-reserved inode number.
        ino: Ino,
        /// Parent directory inode.
        parent: Ino,
        /// Directory entry name.
        name: Vec<u8>,
        /// Owner user id.
        uid: u32,
        /// Owner group id.
        gid: u32,
        /// Permission and file-type mode bits.
        mode: u16,
    },
    /// Create a directory with a caller-reserved inode.
    CreateDir {
        /// Caller-reserved inode number.
        ino: Ino,
        /// Parent directory inode.
        parent: Ino,
        /// Directory entry name.
        name: Vec<u8>,
        /// Owner user id.
        uid: u32,
        /// Owner group id.
        gid: u32,
        /// Permission and file-type mode bits.
        mode: u16,
    },
    /// Apply an already-resolved attribute-only update.
    SetAttr {
        /// Fallback attribute value when the inode is not committed yet.
        attr: InodeAttr,
        /// Attribute-only delta to apply to the current inode.
        args: SetattrArgs,
    },
}

/// One regular-file overlay mutation within an ordered local batch.
#[derive(Debug, Clone)]
pub struct RegularFileOverlayMutation {
    /// Inode whose local overlay is updated.
    pub ino: Ino,
    /// New slice records grouped by chunk.
    pub chunk_slices: Vec<(ChunkId, Vec<SliceRecord>)>,
    /// Optional inode attributes to persist with the slices.
    pub attr: Option<InodeAttr>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
/// Logical kind of undo-log record persisted for recovery.
pub enum UndoLogKind {
    /// Undo-log entry for a pending create record.
    PendingCreate,
    /// Undo-log entry for a deferred delete record.
    DeferredDelete,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
/// Replay phase of a persisted undo-log record.
pub enum UndoLogPhase {
    #[default]
    /// The operation has been recorded but replay has not started yet.
    Started,
    /// Recovery is actively replaying this record.
    Replaying,
    /// Replay completed and the record can be ignored/cleaned up.
    Completed,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
/// Generic undo-log entry used to recover namespace mutations after crashes.
pub struct UndoLogRecord {
    /// Monotonic undo-log operation id.
    pub op_id: u64,
    /// Logical kind of record being replayed.
    pub kind: UndoLogKind,
    #[serde(default)]
    /// Replay phase currently persisted for the record.
    pub phase: UndoLogPhase,
    /// Inode associated with the operation.
    pub ino: Ino,
    /// Parent directory involved in the operation.
    pub parent: Ino,
    /// Entry name involved in the operation.
    pub name: Vec<u8>,
    /// Unix timestamp when the record was created.
    pub created_at: i64,
}

impl MetadataReplicationBacklog {
    /// Return the sum of queued and in-flight replication operations.
    pub fn total_ops(self) -> u32 {
        self.pending_ops.saturating_add(self.inflight_ops)
    }
}

/// Outcome of an atomic local scratch rename.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ScratchRenameResult {
    /// Inode of the moved scratch entry.
    pub moved_ino: Ino,
    /// Whether the scratch namespace actually changed (false for same-name no-op).
    pub namespace_changed: bool,
    /// Displaced scratch entry attributes when an existing scratch target was overwritten.
    pub displaced: Option<InodeAttr>,
    /// Local payload object IDs freed when a displaced scratch inode was removed immediately.
    pub removed_object_ids: Vec<u64>,
}

/// Frozen tracked subtree and the durable scratch copies of its file payloads.
#[derive(Debug, Default)]
pub struct ScratchDemotion {
    /// Root inode of the tracked subtree.
    pub source: Ino,
    /// Expected scratch replacement and whether its open handles need the inode.
    pub displaced: Option<(Ino, bool)>,
    /// Tracked inode identities captured before the commit.
    pub frozen: std::collections::HashSet<Ino>,
    /// Frozen file lengths and resolved data spans.
    pub files: std::collections::HashMap<Ino, (u64, Vec<crate::schema::ResolvedSliceSpan>)>,
    /// Original payload IDs mapped to durable scratch copies.
    pub objects: std::collections::HashMap<u64, u64>,
}

/// Persisted status record emitted when a replicated tracked entry wins a name
/// conflict against a local scratch entry and renames the scratch entry to
/// `<name>.scratch-conflict-<n>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScratchConflictRecord {
    /// Inode of the renamed local scratch entry.
    pub ino: Ino,
    /// Parent directory inode where the conflict occurred.
    pub parent: Ino,
    /// Volume-relative path of the parent directory at conflict time (empty for root).
    pub parent_path: Vec<u8>,
    /// Original scratch entry name before conflict renaming.
    pub original_name: Vec<u8>,
    /// New scratch entry name (`<name>.scratch-conflict-<n>`).
    pub conflict_name: Vec<u8>,
    /// Inode of the entry that kept the original name: the replicated tracked
    /// entry, or an existing scratch entry when an ADR 0012 alias merge collides.
    pub winning_ino: Ino,
    /// Wall-clock timestamp (Unix milliseconds) when the conflict was resolved.
    pub recorded_at_unix_ms: u64,
}

/// One entry within an orphaned scratch subtree relocated to
/// `<cache>/scratch-orphans/<timestamp>/<old path>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScratchOrphanEntry {
    /// Volume-relative path of this entry prior to parent removal (e.g. `b"dir/build/out.o"`).
    pub old_path: Vec<u8>,
    /// Original scratch inode number.
    pub ino: Ino,
    /// Original parent inode number.
    pub parent_ino: Ino,
    /// Preserved inode attributes (kind, size, mode, uid, gid, timestamps, nlink).
    pub attr: InodeAttr,
    /// Preserved symlink target when `attr.kind == FileType::Symlink`.
    pub symlink_target: Option<Vec<u8>>,
    /// Preserved extended attributes `(name, value)`.
    pub xattrs: Vec<(Vec<u8>, Vec<u8>)>,
    /// Preserved regular-file chunk slice mappings referencing local cache payload objects.
    pub chunks: Vec<(crate::schema::ChunkId, crate::schema::RegularFileChunkState)>,
}

/// Durable record for a scratch entry or directory subtree relocated to
/// `<cache>/scratch-orphans/<timestamp>/<old path>` after foreign parent removal
/// or snapshot restore.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScratchOrphanRecord {
    /// Relocation batch timestamp (Unix milliseconds) forming the `<timestamp>` path segment.
    pub timestamp_unix_ms: u64,
    /// Volume-relative path of the root orphaned scratch entry (e.g. `b"dir/target"`).
    pub root_old_path: Vec<u8>,
    /// Pre-order list of orphaned scratch entries in the subtree (root first).
    pub entries: Vec<ScratchOrphanEntry>,
    /// True once `<cache>/scratch-orphans/<timestamp>/<old path>` has been durably
    /// materialized on the local filesystem.
    pub materialized: bool,
}

/// One dangling row in `scratch_dentries` whose target inode is missing from
/// `scratch_inodes` or whose parent is not reachable from the tracked/scratch tree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScratchDanglingDentry {
    /// Parent directory inode of the dangling dentry.
    pub parent: Ino,
    /// Raw entry name bytes.
    pub name: Vec<u8>,
    /// Target inode referenced by the dangling dentry.
    pub ino: Ino,
}

/// One row in `scratch_inodes` that is not reachable from any tracked parent
/// via `scratch_dentries`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScratchOrphanInode {
    /// Unreachable scratch inode number.
    pub ino: Ino,
    /// Inode file type.
    pub kind: FileType,
    /// Stored link count.
    pub nlink: u32,
}

/// Auxiliary scratch table that contains an orphaned row whose inode is absent
/// from `scratch_inodes`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ScratchAuxTable {
    /// `scratch_overlay` regular-file chunk rows.
    Overlay,
    /// `scratch_xattrs` extended attribute rows.
    Xattrs,
    /// `scratch_symlinks` symlink target rows.
    Symlinks,
    /// `scratch_conflicts` name-conflict records.
    Conflicts,
}

/// One orphaned row in an auxiliary scratch table (`scratch_overlay`,
/// `scratch_xattrs`, `scratch_symlinks`, or `scratch_conflicts`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScratchOrphanAuxRow {
    /// Auxiliary table containing the orphaned row.
    pub table: ScratchAuxTable,
    /// Missing scratch inode number referenced by the row.
    pub ino: Ino,
}

/// Scratch payload reference from a live scratch inode or orphan record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScratchPayloadObjectRef {
    /// Owning scratch inode (for active scratch overlays) or `0` for orphan records.
    pub ino: Ino,
    /// Local payload object identifier.
    pub object_id: u64,
}

/// Consistency report across all mount-local scratch metadata tables.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScratchConsistencyReport {
    /// Dangling `scratch_dentries` rows.
    pub dangling_dentries: Vec<ScratchDanglingDentry>,
    /// Unreachable `scratch_inodes` rows.
    pub orphan_inodes: Vec<ScratchOrphanInode>,
    /// Orphaned auxiliary rows whose inode is absent from `scratch_inodes`.
    pub orphan_aux_rows: Vec<ScratchOrphanAuxRow>,
    /// Payload object IDs referenced by `scratch_overlay` and `scratch_orphans`.
    pub referenced_payload_objects: Vec<ScratchPayloadObjectRef>,
}

/// Summary of repairs applied to mount-local scratch metadata tables.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScratchConsistencyRepairSummary {
    /// Number of dangling `scratch_dentries` rows removed.
    pub removed_dangling_dentries: usize,
    /// Number of unreachable `scratch_inodes` rows removed.
    pub removed_orphan_inodes: usize,
    /// Number of orphaned auxiliary rows removed.
    pub removed_orphan_aux_rows: usize,
    /// Local payload object IDs freed by removing orphan inodes or overlays.
    pub freed_payload_object_ids: Vec<u64>,
}

/// Outcome of automatic scratch promotion triggered by a `.studiofsignore` rule change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScratchAutoPromoteResult {
    /// Inode number of the promoted root entry (preserved unchanged).
    pub promoted_ino: Ino,
    /// Tracked parent directory inode where the entry is bound.
    pub parent: Ino,
    /// Original scratch entry name before promotion.
    pub original_name: Vec<u8>,
    /// Final tracked entry name (`original_name`, or `<original_name>.scratch-conflict-<client>` if taken).
    pub final_name: Vec<u8>,
    /// Whether a pre-existing tracked entry caused conflict renaming.
    pub conflict_renamed: bool,
    /// Promoted inode attributes (root entry first, pre-order).
    pub attrs: Vec<InodeAttr>,
    /// Set when the scratch directory merged into an existing tracked directory
    /// of the same name instead of being promoted (ADR 0012: directories merge).
    pub merged_into: Option<Ino>,
    /// Entries moved by a merge, still scratch: `(tracked parent, name, attr)`.
    /// Callers promote them as ordinary candidates.
    pub merged_children: Vec<(Ino, Vec<u8>, InodeAttr)>,
    /// Scratch directories emptied and removed by a merge: `(old parent, name, ino)`.
    pub merged_away_dirs: Vec<(Ino, Vec<u8>, Ino)>,
}

/// Strict backend contract.
///
/// This trait is intentionally comprehensive: storage backends implement it once,
/// while user-facing capability traits below expose focused method groups.
///
/// All operations are synchronous (redb is sync). Async callers should use
/// `AsyncMetaEngine` (for example `SyncMetaEngineAdapter`) to establish an
/// explicit async boundary.
pub trait MetaEngineCore: Send + Sync + MetaInodes {
    /// Optional manual tier control. Unsupported on read-only or older engines.
    fn tier_policy_store(&self) -> Option<&dyn crate::tier::TierPolicyStore> {
        None
    }
    /// Online external attachment control. Absent on local-only and snapshot engines.
    fn attachment_store(&self) -> Option<&dyn crate::attachments::AttachmentStore> {
        None
    }
    /// Create a local scratch inode and its directory entry atomically.
    fn create_scratch_entry(
        &self,
        _parent: Ino,
        _name: &[u8],
        _attr: &InodeAttr,
    ) -> MetaResult<()> {
        Err(MetaError::Storage("scratch storage is unsupported".into()))
    }

    /// Create a local scratch symlink inode, target, and directory entry atomically.
    fn create_scratch_symlink(
        &self,
        _parent: Ino,
        _name: &[u8],
        _target: &[u8],
        _attr: &InodeAttr,
    ) -> MetaResult<()> {
        Err(MetaError::Storage("scratch storage is unsupported".into()))
    }

    /// Look up a local scratch entry under `parent` (matching the engine's case policy).
    fn lookup_scratch_entry(&self, _parent: Ino, _name: &[u8]) -> MetaResult<Option<Ino>> {
        Ok(None)
    }

    /// List all local scratch children of `parent`, sorted by byte name.
    fn readdir_scratch(&self, _parent: Ino) -> MetaResult<Vec<(Vec<u8>, InodeAttr)>> {
        Ok(Vec::new())
    }

    /// Report whether `parent` currently has any local scratch children.
    fn has_scratch_children(&self, _parent: Ino) -> MetaResult<bool> {
        Ok(false)
    }

    /// Read attributes from the local scratch inode table.
    fn get_scratch_attr(&self, ino: Ino) -> MetaResult<InodeAttr> {
        Err(MetaError::InodeNotFound(ino))
    }

    /// Update attributes of an existing local scratch inode without journaling.
    fn set_scratch_attr(&self, _attr: &InodeAttr) -> MetaResult<()> {
        Err(MetaError::Storage("scratch storage is unsupported".into()))
    }

    /// Truncate a local scratch regular file and return displaced local payload object IDs.
    fn truncate_scratch(
        &self,
        _ino: Ino,
        _new_size: u64,
        _attr: &InodeAttr,
    ) -> MetaResult<Vec<u64>> {
        Err(MetaError::Storage("scratch storage is unsupported".into()))
    }

    /// Commit durable scratch slices and return objects no longer referenced.
    fn commit_scratch_overlay(
        &self,
        ino: Ino,
        chunks: &[(crate::schema::ChunkId, Vec<crate::schema::SliceRecord>)],
    ) -> MetaResult<Vec<u64>> {
        let now = InodeAttr::now_nanos();
        self.commit_scratch_overlay_with_times(ino, chunks, Some((now, now)))
    }

    /// Commit scratch slices and their accepted (mtime, ctime) in the same transaction.
    /// A partial drain passes None to preserve the stored timestamps.
    fn commit_scratch_overlay_with_times(
        &self,
        ino: Ino,
        chunks: &[(crate::schema::ChunkId, Vec<crate::schema::SliceRecord>)],
        times: Option<(i64, i64)>,
    ) -> MetaResult<Vec<u64>> {
        let _ = (ino, chunks, times);
        Err(MetaError::Storage("scratch storage is unsupported".into()))
    }

    /// Read the committed local scratch chunk.
    fn get_scratch_overlay(
        &self,
        ino: Ino,
        chunk: crate::schema::ChunkId,
    ) -> MetaResult<Option<crate::schema::RegularFileChunkState>> {
        let _ = (ino, chunk);
        Ok(None)
    }

    /// Resolve committed local scratch slice spans for a regular-file read range.
    fn lookup_scratch_slices(
        &self,
        ino: Ino,
        _offset: u64,
        _length: u64,
    ) -> MetaResult<Vec<ResolvedSliceSpan>> {
        Err(MetaError::InodeNotFound(ino))
    }

    /// Read the symlink target of a local scratch symlink inode.
    fn get_scratch_symlink_target(&self, ino: Ino) -> MetaResult<Vec<u8>> {
        Err(MetaError::InodeNotFound(ino))
    }

    /// Unlink a non-directory scratch entry.
    ///
    /// When `keep_open_inode` is true, the inode row and payload graph stay alive
    /// with `nlink = 0` until [`Self::finalize_orphan_scratch_inode`] runs.
    fn unlink_scratch_entry(
        &self,
        _parent: Ino,
        _name: &[u8],
        _keep_open_inode: bool,
    ) -> MetaResult<(InodeAttr, Vec<u64>)> {
        Err(MetaError::Storage("scratch storage is unsupported".into()))
    }

    /// Remove a scratch entry only if its inode identity and age still match.
    /// The checks and removal share one metadata transaction.
    fn clean_scratch_entry(
        &self,
        _parent: Ino,
        _name: &[u8],
        _expected_ino: Ino,
        _kind: FileType,
        _mtime_cutoff: Option<i64>,
    ) -> MetaResult<(InodeAttr, Vec<u64>)> {
        Err(MetaError::Storage("scratch storage is unsupported".into()))
    }

    /// Remove an unlinked (`nlink == 0`) scratch inode and return its freed object IDs.
    fn finalize_orphan_scratch_inode(&self, _ino: Ino) -> MetaResult<Vec<u64>> {
        Ok(Vec::new())
    }

    /// Remove an empty local scratch directory entry and inode.
    fn rmdir_scratch_entry(&self, _parent: Ino, _name: &[u8]) -> MetaResult<InodeAttr> {
        Err(MetaError::Storage("scratch storage is unsupported".into()))
    }

    /// Atomically rename a local scratch entry within the scratch layer.
    fn rename_scratch_entry(
        &self,
        _parent: Ino,
        _name: &[u8],
        _new_parent: Ino,
        _new_name: &[u8],
        _replace_if_exists: bool,
        _keep_displaced_open: bool,
    ) -> MetaResult<ScratchRenameResult> {
        Err(MetaError::Storage("scratch storage is unsupported".into()))
    }

    /// Move the frozen tracked subtree into scratch and journal its old names.
    fn demote_scratch_entry(
        &self,
        _source: (Ino, &[u8]),
        _target: (Ino, &[u8]),
        _plan: &ScratchDemotion,
    ) -> MetaResult<crate::engine::ScratchRenameResult> {
        Err(MetaError::Storage("scratch demotion is unsupported".into()))
    }

    /// Promote the frozen scratch tree and commit its tracked rename.
    fn promote_scratch_entry(
        &self,
        _source: (Ino, &[u8]),
        _target: (Ino, &[u8]),
        _ino: Ino,
        _frozen: &std::collections::HashSet<Ino>,
        _replace: bool,
    ) -> MetaResult<(RenameAtomicResult, Vec<InodeAttr>)> {
        Err(MetaError::Storage(
            "scratch promotion is unsupported".into(),
        ))
    }

    /// List every scratch entry whose direct parent directory is tracked.
    ///
    /// Entries inside a scratch directory are excluded because the enclosing
    /// scratch directory owns their classification.
    fn list_tracked_parent_scratch_entries(&self) -> MetaResult<Vec<(Ino, Vec<u8>, InodeAttr)>> {
        Ok(Vec::new())
    }

    /// Increments after replay merged a local scratch directory into a replicated
    /// tracked directory, leaving scratch children for automatic promotion.
    fn scratch_replay_merge_generation(&self) -> u64 {
        0
    }

    /// Promote a frozen scratch subtree in place under its tracked parent.
    ///
    /// With a conflict client, a name taken in the tracked local base is
    /// renamed to `<name>.scratch-conflict-<conflict_client>` (with numeric
    /// fallback on collision) before promotion. Emits pre-order `AddEntry`
    /// events so concurrent promotions across clients converge under ADR 0012.
    /// Without a conflict client, a taken name rejects the operation atomically.
    /// Descendants in `kept_scratch` (still matching a rule) and their subtrees
    /// stay scratch under the promoted directory.
    fn promote_scratch_in_place(
        &self,
        _parent: Ino,
        _name: &[u8],
        _ino: Ino,
        _frozen: &std::collections::HashSet<Ino>,
        _kept_scratch: &std::collections::HashSet<Ino>,
        _conflict_client: Option<&str>,
    ) -> MetaResult<ScratchAutoPromoteResult> {
        Err(MetaError::Storage(
            "scratch promotion is unsupported".into(),
        ))
    }

    /// Persist a local scratch extended attribute.
    fn set_scratch_xattr(&self, _ino: Ino, _name: &[u8], _value: &[u8]) -> MetaResult<()> {
        Err(MetaError::Storage("scratch storage is unsupported".into()))
    }

    /// Persist a local scratch extended attribute while honoring `XATTR_CREATE`/`XATTR_REPLACE`.
    fn set_scratch_xattr_with_flags(
        &self,
        _ino: Ino,
        _name: &[u8],
        _value: &[u8],
        _flags: u32,
    ) -> MetaResult<()> {
        Err(MetaError::Storage("scratch storage is unsupported".into()))
    }

    /// Read a local scratch extended attribute.
    fn get_scratch_xattr(&self, _ino: Ino, _name: &[u8]) -> MetaResult<Option<Vec<u8>>> {
        Ok(None)
    }

    /// Remove a local scratch extended attribute.
    fn remove_scratch_xattr(&self, _ino: Ino, _name: &[u8]) -> MetaResult<()> {
        Err(MetaError::Storage("scratch storage is unsupported".into()))
    }

    /// List extended attribute names stored on a local scratch inode.
    fn list_scratch_xattrs(&self, _ino: Ino) -> MetaResult<Vec<Vec<u8>>> {
        Ok(Vec::new())
    }

    /// List persisted scratch conflict records produced when replicated tracked
    /// entries displaced colliding local scratch names.
    fn list_scratch_conflicts(&self) -> MetaResult<Vec<ScratchConflictRecord>> {
        Ok(Vec::new())
    }

    /// Remove a resolved scratch conflict record by scratch inode number.
    fn clear_scratch_conflict(&self, _ino: Ino) -> MetaResult<bool> {
        Ok(false)
    }

    /// List orphaned scratch subtrees relocated outside the active namespace.
    fn list_scratch_orphans(&self) -> MetaResult<Vec<ScratchOrphanRecord>> {
        Ok(Vec::new())
    }

    /// Restore an orphaned scratch entry or subtree back into the scratch layer.
    ///
    /// When `target_parent` and `target_name` are omitted, restores to the
    /// recorded original path (creating any missing intermediate directories as
    /// scratch directories).
    fn restore_scratch_orphan(
        &self,
        _timestamp_unix_ms: u64,
        _root_old_path: &[u8],
        _target_parent: Option<Ino>,
        _target_name: Option<&[u8]>,
    ) -> MetaResult<InodeAttr> {
        Err(MetaError::Storage("scratch storage is unsupported".into()))
    }

    /// Persist the payload root selected by an admitted writable live mount.
    fn record_payload_root(&self, _root: &str) -> MetaResult<()> {
        Err(MetaError::Storage(
            "cannot record the local payload root".into(),
        ))
    }

    /// Configure the local cache root where `<cache>/scratch-orphans` and
    /// local payload objects reside, and materialize any pending orphans.
    fn set_scratch_cache_dir(&self, _cache_dir: std::path::PathBuf) -> MetaResult<()> {
        Ok(())
    }

    /// Return the local directory storing orphaned scratch subtrees
    /// (`<cache>/scratch-orphans`).
    fn scratch_orphans_dir(&self) -> MetaResult<std::path::PathBuf> {
        Err(MetaError::Storage("scratch storage is unsupported".into()))
    }

    /// Inspect mount-local scratch tables for dangling dentries, unreachable
    /// scratch inodes, orphaned auxiliary rows, and referenced payload object IDs.
    fn inspect_scratch_consistency(&self) -> MetaResult<ScratchConsistencyReport> {
        Ok(ScratchConsistencyReport::default())
    }

    /// Repair orphaned rows in mount-local scratch metadata tables and return
    /// any local payload object IDs freed by removed orphan inodes or overlays.
    fn repair_scratch_consistency(&self) -> MetaResult<ScratchConsistencyRepairSummary> {
        Ok(ScratchConsistencyRepairSummary::default())
    }

    /// Mount-local last-good ignore rule sources, encoded by the VFS.
    fn load_ignore_rules_cache(&self) -> MetaResult<Option<Vec<u8>>> {
        Ok(None)
    }

    /// Replace the last-good mount-local rule sources without journaling.
    fn store_ignore_rules_cache(&self, _snapshot: &[u8]) -> MetaResult<()> {
        Ok(())
    }

    /// Return shared local metadata write timing when the backend exposes it.
    fn metadata_write_observability(&self) -> MetadataWriteObservability {
        MetadataWriteObservability::default()
    }

    /// Try to acquire the global janitor lease before contacting remote object storage.
    ///
    /// Local-only engines may allow the janitor to proceed immediately. Distributed
    /// engines should return `Ok(false)` when another client already holds the lease.
    fn try_acquire_global_janitor_lock(&self) -> MetaResult<bool>;

    /// Release the global janitor lease, if one was acquired.
    fn release_global_janitor_lock(&self) -> MetaResult<()>;

    /// Return object ids protected by PostgreSQL reachability intervals and
    /// active snapshot lifecycle or mount leases.
    fn get_global_snapshot_pins(&self) -> MetaResult<HashSet<u64>>;

    /// Acquire a PostgreSQL-backed hard-lock lease for this engine's client.
    fn acquire_file_lock_lease(
        &self,
        ino: Ino,
        kind: HardLockKind,
        lease_ttl: std::time::Duration,
    ) -> MetaResult<FileLockLeaseAcquireOutcome>;

    /// Release this engine's current hard-lock lease for the inode, if present.
    fn release_file_lock_lease(&self, ino: Ino) -> MetaResult<FileLockLeaseReleaseOutcome>;

    /// Renew this engine's current hard-lock lease for the inode, if still owned.
    fn renew_file_lock_lease(
        &self,
        ino: Ino,
        lease_ttl: std::time::Duration,
    ) -> MetaResult<FileLockLeaseRenewOutcome>;

    /// Read the current authoritative hard-lock lease for an inode.
    fn current_file_lock_lease(&self, ino: Ino) -> MetaResult<Option<FileLockLease>>;

    /// Best-effort hook for engines that need background monitoring to keep
    /// `known_file_lock_lease()` fresh for passive peers.
    fn ensure_known_file_lock_monitoring(&self) -> MetaResult<()> {
        Ok(())
    }

    /// Read the last known hard-lock lease cached locally by the engine.
    fn known_file_lock_lease(&self, ino: Ino) -> Option<FileLockLease>;
}

/// Capability trait for reading and writing persisted format metadata.
pub trait MetaFormat: Send + Sync {
    /// Store format info (called during `studiofs init`).
    fn set_format_info(&self, info: &FormatInfo) -> MetaResult<()>;

    /// Load format info.
    fn get_format_info(&self) -> MetaResult<FormatInfo>;
}

/// Local publication evidence from one serving-view transaction.
pub struct InodeSyncEvidence {
    /// Locally visible persisted attributes.
    pub attr: InodeAttr,
    /// Required for regular files.
    pub lifecycle: Option<InodeLifecycleRecord>,
    /// A local metadata row differs from the shared base.
    pub metadata_pending: bool,
    /// A locally finalized version is ahead of the shared base attribute.
    pub content_ack_pending: bool,
    /// Local journal generation, only available on a shared engine.
    pub shared_generation: Option<u64>,
    /// Entry belongs to the non-replicated scratch layer.
    pub scratch: bool,
    /// Requested regular-file objects from the same snapshot.
    pub objects: Option<InodePayloadObjects>,
}

/// Object sets from a single inode's stored chunks, independent of sparse EOF.
pub struct InodePayloadObjects {
    /// Distinct visible payloads after overlay precedence and tombstones.
    pub visible: HashSet<u64>,
    /// Payloads still awaiting publication, including completed uploads.
    pub unpublished: HashSet<u64>,
}

/// One ordered resume point. Hidden rows still advance the cursor so callers
/// can bound transactions even across long runs of tombstones.
pub struct OrderedChild {
    /// Original name bytes within this directory.
    pub name: Vec<u8>,
    /// Visible local inode, if any, before applying VFS in-memory state.
    pub attr: Option<InodeAttr>,
    /// Scratch has lower precedence than uncommitted creates.
    pub scratch: bool,
    /// Explicit principal or wildcard rule. None inherits from the parent.
    pub access: Option<AccessLevel>,
}

/// Consistent local namespace and generation view for one diagnostic walk.
/// Release before waiting for publication so old redb pages can be reclaimed.
pub trait PathReadSnapshot: Send + Sync {
    /// Local journal end and durable cursor from this same read transaction.
    fn positions(&self) -> MetaResult<(u64, u64)>;
    /// Wake after committed finalization, removal or durable cursor progress.
    fn progress(&self) -> Arc<crate::publication_progress::PublicationProgress>;
    /// Stream visible tracked and scratch children. A false return stops the scan.
    fn visit_children(
        &self,
        parent: Ino,
        visit: &mut dyn FnMut(DirEntry) -> bool,
    ) -> MetaResult<()>;
    /// Resolve one serving component (or "." for the volume root), returning
    /// its stored spelling. Exact probes never follow a case-only rename.
    fn walk_lookup(
        &self,
        _parent: Ino,
        _name: &[u8],
        _principal: &str,
        _exact: bool,
    ) -> MetaResult<OrderedChild> {
        Err(MetaError::Storage("snapshot lookup unavailable".into()))
    }
    /// Merge local names strictly after `after` in byte order. Empty starts at
    /// the first name. Drop the iterator before renewing the snapshot.
    fn ordered_children<'a>(
        &'a self,
        _parent: Ino,
        _after: &[u8],
        _principal: &'a str,
    ) -> MetaResult<Box<dyn Iterator<Item = MetaResult<OrderedChild>> + 'a>> {
        Err(MetaError::Storage(
            "ordered namespace scan unavailable".into(),
        ))
    }
    /// Includes retained deletion evidence for unlinked files.
    fn lifecycle(&self, ino: Ino) -> MetaResult<Option<InodeLifecycleRecord>>;
    /// Read the inode's evidence at the same generation as its name.
    fn evidence(&self, ino: Ino, objects: bool) -> MetaResult<InodeSyncEvidence>;
}

/// Capability trait for inode attributes, counters, and lifecycle metadata.
pub trait MetaInodes: Send + Sync {
    /// Logical file usage including any larger, locally accepted EOF for each inode.
    fn logical_usage(&self, pending: &std::collections::HashMap<Ino, u64>) -> MetaResult<u128> {
        let mut pending = pending.clone();
        let mut total = 0u128;
        for attr in self.list_inode_attrs()? {
            if attr.kind == FileType::RegularFile {
                total += u128::from(attr.size.max(pending.remove(&attr.ino).unwrap_or_default()));
            }
        }
        Ok(total + pending.into_values().map(u128::from).sum::<u128>())
    }

    /// Get a counter value, returns 0 if not set.
    fn get_counter(&self, name: &str) -> MetaResult<u64>;

    /// Increment a counter atomically, returns the new value.
    fn incr_counter(&self, name: &str, delta: u64) -> MetaResult<u64>;

    /// Decrement a counter atomically (saturating at 0), returns the new value.
    fn decr_counter(&self, name: &str, delta: u64) -> MetaResult<u64>;

    /// Set a counter to a specific value.
    fn set_counter(&self, name: &str, value: u64) -> MetaResult<()>;

    /// Allocate a new inode number.
    fn next_inode(&self) -> MetaResult<Ino>;

    /// Allocate a contiguous batch of inode numbers.
    fn next_inode_ids(&self, count: u32) -> MetaResult<Vec<Ino>> {
        (0..count).map(|_| self.next_inode()).collect()
    }

    /// Get inode attributes.
    fn get_attr(&self, ino: Ino) -> MetaResult<InodeAttr>;

    /// Pin the local serving view for one bounded diagnostic walk.
    fn path_snapshot(&self) -> MetaResult<Box<dyn PathReadSnapshot>> {
        Err(MetaError::Storage("local path snapshot unavailable".into()))
    }

    /// Read per-inode publication evidence locally, without probing a service.
    fn inode_sync_evidence(
        &self,
        _ino: Ino,
        _include_objects: bool,
    ) -> MetaResult<InodeSyncEvidence> {
        Err(MetaError::Storage("inode sync evidence unavailable".into()))
    }

    /// Get the durable unpublished/published lifecycle state for a regular
    /// file, when present.
    fn get_inode_lifecycle(&self, ino: Ino) -> MetaResult<Option<InodeLifecycleRecord>>;

    /// Enumerate active lifecycle records for regular files plus any retained
    /// deleted-before-publish tombstones.
    fn list_inode_lifecycles(&self) -> MetaResult<Vec<InodeLifecycleRecord>>;

    /// Batch-fetch inode attributes.
    fn get_attrs_batch(&self, inos: &[Ino]) -> MetaResult<Vec<InodeAttr>> {
        let mut attrs = Vec::with_capacity(inos.len());
        for &ino in inos {
            attrs.push(self.get_attr(ino)?);
        }
        Ok(attrs)
    }

    /// Set (create or update) inode attributes.
    fn set_attr(&self, attr: &InodeAttr) -> MetaResult<()>;

    /// Remove an inode's attributes.
    fn remove_attr(&self, ino: Ino) -> MetaResult<()>;

    /// List raw inode IDs in ascending order after an exclusive cursor.
    ///
    /// Results are bounded by `limit` and may include base/local rows that are
    /// hidden by tombstones or otherwise no longer resolve; callers must use
    /// `get_attr` to check whether a candidate inode is still present.
    /// Required so every backend provides bounded pagination; overflow
    /// recovery treats any error as transient and retries.
    fn list_inode_ids_after(&self, after: Option<Ino>, limit: usize) -> MetaResult<Vec<Ino>>;

    /// Enumerate existing inode attributes.
    fn list_inode_attrs(&self) -> MetaResult<Vec<InodeAttr>> {
        let next = self.get_counter(counters::NEXT_INODE)?;
        let mut out = Vec::new();
        for ino in ROOT_INO..next {
            match self.get_attr(ino) {
                Ok(attr) => out.push(attr),
                Err(MetaError::InodeNotFound(_)) => {}
                Err(err) => return Err(err),
            }
        }
        Ok(out)
    }
}

/// Capability trait for dentry lookup and directory namespace mutations.
pub trait MetaNamespace: Send + Sync {
    /// Look up a child entry by name in a parent directory.
    fn lookup(&self, parent: Ino, name: &[u8]) -> MetaResult<DirEntryValue>;

    /// List all entries in a directory.
    fn readdir(&self, parent: Ino) -> MetaResult<Vec<DirEntry>>;

    /// Lists `(parent, name)` bindings that a reverse dentry index holds for `ino`,
    /// sorted and deduplicated.
    ///
    /// The result is a candidate set, not visibility proof: it may contain stale
    /// bindings, so callers must confirm each one with [`lookup`](Self::lookup).
    /// Use it instead of `InodeAttr::parent` for non-directories, whose `parent`
    /// is only a hint (hardlinks and cross-directory renames do not update it).
    fn entry_bindings_for_inode(&self, ino: Ino) -> MetaResult<Vec<(Ino, Vec<u8>)>>;

    /// Check exact namespace ownership before retiring local data. Engines
    /// without a merged view conservatively keep all index candidates.
    fn has_authoritative_binding(&self, ino: Ino) -> MetaResult<bool> {
        Ok(!self.entry_bindings_for_inode(ino)?.is_empty())
    }

    /// Add a directory entry. Returns error if it already exists.
    fn add_entry(&self, parent: Ino, name: &[u8], entry: &DirEntryValue) -> MetaResult<()>;

    /// Remove a directory entry by name. Returns the removed entry.
    fn remove_entry(&self, parent: Ino, name: &[u8]) -> MetaResult<DirEntryValue>;

    /// Atomically remove a directory entry only if it still refers to `expected_ino`.
    ///
    /// Returns the removed entry, or `None` if the name is absent or has a different
    /// inode. A skipped removal changes neither the namespace nor its event log.
    /// Repair callers must pass the inode they observed before diagnosing the entry.
    fn remove_entry_if_matches(
        &self,
        parent: Ino,
        name: &[u8],
        expected_ino: Ino,
    ) -> MetaResult<Option<DirEntryValue>>;

    /// Repair an exact name only if the expected inode still lacks attributes
    /// in the same write transaction. Engines without atomic repair skip it.
    fn remove_dangling_entry_if_matches(
        &self,
        _parent: Ino,
        _name: &[u8],
        _expected_ino: Ino,
    ) -> MetaResult<Option<DirEntryValue>> {
        Ok(None)
    }
}

/// High-level filesystem operations built on top of namespace and inode primitives.
pub trait MetaFsOps: Send + Sync + MetaInodes {
    /// Apply ordered namespace mutations in one local metadata transaction.
    fn apply_namespace_mutations(
        &self,
        mutations: &[NamespaceMutation],
    ) -> MetaResult<Vec<InodeAttr>>;

    /// Create a new file: allocate inode, set attrs, add dentry.
    fn create_file(
        &self,
        parent: Ino,
        name: &[u8],
        uid: u32,
        gid: u32,
        mode: u16,
    ) -> MetaResult<InodeAttr>;

    /// Create a new file using a caller-reserved inode.
    fn create_file_with_ino(
        &self,
        ino: Ino,
        parent: Ino,
        name: &[u8],
        uid: u32,
        gid: u32,
        mode: u16,
    ) -> MetaResult<InodeAttr>;

    /// Create a new directory: allocate inode, set attrs, add dentry, update parent nlink.
    fn create_dir(
        &self,
        parent: Ino,
        name: &[u8],
        uid: u32,
        gid: u32,
        mode: u16,
    ) -> MetaResult<InodeAttr>;

    /// Create a new directory using a caller-reserved inode.
    fn create_dir_with_ino(
        &self,
        ino: Ino,
        parent: Ino,
        name: &[u8],
        uid: u32,
        gid: u32,
        mode: u16,
    ) -> MetaResult<InodeAttr>;

    /// Unlink a file: remove dentry, decrement nlink, clean up if nlink=0.
    fn unlink(&self, parent: Ino, name: &[u8]) -> MetaResult<InodeAttr>;

    /// Open-unlink transaction: remove dentry and decrement nlink, but keep inode alive.
    fn unlink_open_handle(&self, parent: Ino, name: &[u8]) -> MetaResult<InodeAttr>;

    /// Remove an empty directory.
    fn rmdir(&self, parent: Ino, name: &[u8]) -> MetaResult<()> {
        self.rmdir_returning_removed(parent, name, None).map(|_| ())
    }

    /// Remove an empty directory and return its identity from the removal transaction.
    /// Attributes are absent when repairing a dangling directory entry.
    /// With an expected inode, return `None` without mutation if the name points
    /// to another inode. An absent name returns `MetaError::EntryNotFound`.
    fn rmdir_returning_removed(
        &self,
        parent: Ino,
        name: &[u8],
        expected_ino: Option<Ino>,
    ) -> MetaResult<Option<(Ino, Option<InodeAttr>)>>;

    /// Atomic rename with optional replacement of an existing destination.
    ///
    /// When `replace_if_exists` is false, test destination existence inside the
    /// mutation transaction and return [`MetaError::EntryExists`] without
    /// changing either entry, inode attributes, or replication events.
    /// When `retain_displaced_inode` is true, retain a final-link file and record
    /// deferred deletion in the same transaction. The caller must reclaim it
    /// once no open handles remain; surviving links always retain their inode.
    fn rename_atomic(
        &self,
        parent: Ino,
        name: &[u8],
        new_parent: Ino,
        new_name: &[u8],
        replace_if_exists: bool,
        retain_displaced_inode: bool,
    ) -> MetaResult<RenameAtomicResult>;

    /// Rename a file or directory, replacing an existing destination when present.
    fn rename(&self, parent: Ino, name: &[u8], new_parent: Ino, new_name: &[u8]) -> MetaResult<()> {
        self.rename_atomic(parent, name, new_parent, new_name, true, false)?;
        Ok(())
    }

    /// Create a hard link in a single atomic transaction.
    fn link_atomic(&self, ino: Ino, new_parent: Ino, new_name: &[u8]) -> MetaResult<InodeAttr>;

    /// Create a hard link (validates and delegates to `link_atomic`).
    fn link(&self, ino: Ino, new_parent: Ino, new_name: &[u8]) -> MetaResult<InodeAttr> {
        let attr = self.get_attr(ino)?;
        if attr.kind == FileType::Directory {
            return Err(MetaError::IsADirectory(ino));
        }
        self.link_atomic(ino, new_parent, new_name)
    }

    /// Create a symlink: allocate inode, store target, add dentry.
    fn create_symlink(
        &self,
        parent: Ino,
        name: &[u8],
        target: &[u8],
        uid: u32,
        gid: u32,
    ) -> MetaResult<InodeAttr>;
}

/// Capability trait for object ids and regular-file overlay/base graphs.
pub trait MetaPayloadObjects: Send + Sync + MetaInodes {
    /// Resolve merged regular-file slice coverage for one chunk-local range.
    ///
    /// Implementations must apply deterministic precedence:
    /// - local overlay over remote-visible base
    /// - later `SliceOrder` wins within a tier
    /// - tombstones mask lower-precedence slices
    fn lookup_regular_file_chunk_slices(
        &self,
        ino: Ino,
        chunk_id: ChunkId,
        chunk_range: SliceRange,
    ) -> MetaResult<Vec<ResolvedSliceSpan>>;

    /// Resolve merged regular-file slice coverage for a file range.
    ///
    /// `offset` and `length` are byte offsets in file coordinates. The returned
    /// spans are chunk-local and include chunk identity.
    fn lookup_regular_file_slices(
        &self,
        ino: Ino,
        offset: u64,
        length: u64,
    ) -> MetaResult<Vec<ResolvedSliceSpan>>;

    /// Resolve stored (non-hole) slice coverage for a file range.
    ///
    /// Same precedence as [`Self::lookup_regular_file_slices`], but hole spans
    /// are omitted, so cost scales with stored chunks rather than the logical
    /// range. Use this for whole-file scans of possibly huge sparse files.
    fn lookup_regular_file_stored_slices(
        &self,
        ino: Ino,
        offset: u64,
        length: u64,
    ) -> MetaResult<Vec<ResolvedSliceSpan>>;

    /// Remove the regular-file graph for an inode (used when deleting).
    /// Returns the unique removed object IDs. With `Some(timestamp)`, queues
    /// their GC deletions in the same transaction, so a marker-write failure
    /// also leaves the graph in place; `None` leaves GC to the caller.
    fn remove_regular_file_graph(
        &self,
        ino: Ino,
        deletion_timestamp: Option<i64>,
    ) -> MetaResult<Vec<u64>>;

    /// Allocate a new sequential object ID.
    fn next_object_id(&self) -> MetaResult<u64>;

    /// Allocate `count` consecutive object IDs in one backend transaction.
    ///
    /// Returns `count` IDs starting from the current counter value.
    fn next_object_ids(&self, count: u32) -> MetaResult<Vec<u64>>;

    /// Flush new local overlay slices for a regular file.
    ///
    /// The incoming slices are appended/merged into the overlay `RegularFileOverlayState`
    /// for the specified chunks.
    fn flush_regular_file_overlay_slices(
        &self,
        ino: Ino,
        chunk_slices: &[(ChunkId, Vec<SliceRecord>)],
    ) -> MetaResult<()>;

    /// Return true when a file has persisted local overlay chunk/slice rows.
    ///
    /// This is used by epoch finalization to avoid publishing while local
    /// overlay metadata is still pending promotion to committed/base state.
    fn has_local_regular_file_overlay(&self, ino: Ino) -> MetaResult<bool>;

    /// Collect object ids currently referenced by local regular-file overlay.
    ///
    /// Backends must read the dedicated local overlay graph so shadowed and
    /// unpublished payload references are not lost during upload/GC decisions.
    fn get_regular_file_overlay_object_ids(&self, ino: Ino) -> MetaResult<Vec<u64>>;

    /// Return sorted, unique chunk IDs stored in the base or overlay graph.
    fn get_regular_file_chunk_ids(&self, ino: Ino) -> MetaResult<Vec<ChunkId>>;

    /// Collect all object ids currently referenced anywhere in the inode's
    /// regular-file graph, together with their deduplicated physical byte
    /// usage.
    ///
    /// The returned byte count is the maximum observed `offset + length` for
    /// each `object_id`, so a staged object referenced by multiple slices is
    /// counted once.
    fn get_regular_file_graph_object_usage(&self, ino: Ino) -> MetaResult<Vec<(u64, u64)>>;

    /// Return `true` when `object_id` is still referenced by the inode's local
    /// regular-file overlay for `expected_epoch`.
    ///
    /// Slice-native regular-file writes can keep multiple immutable objects for
    /// one logical block. Upload workers use this check to decide whether an
    /// uploaded object still belongs to the current unpublished epoch without
    /// requiring a contiguous per-logical-slot payload-ref projection of the
    /// overlay graph.
    fn has_regular_file_overlay_object_if_matches(
        &self,
        ino: Ino,
        expected_epoch: u64,
        object_id: u64,
    ) -> MetaResult<bool>;

    /// Batch form of [`Self::has_regular_file_overlay_object_if_matches`].
    ///
    /// Returns, in input order, the object ids still referenced by the inode's
    /// local regular-file overlay for `expected_epoch`.
    fn regular_file_overlay_objects_if_match(
        &self,
        ino: Ino,
        expected_epoch: u64,
        object_ids: &[u64],
    ) -> MetaResult<Vec<u64>> {
        let mut referenced = Vec::new();
        for &object_id in object_ids {
            if self.has_regular_file_overlay_object_if_matches(ino, expected_epoch, object_id)? {
                referenced.push(object_id);
            }
        }
        Ok(referenced)
    }

    /// Mark a still-referenced overlay object as remote-visible for the current
    /// unpublished epoch, even when its logical block is represented by
    /// multiple slice records and cannot be synthesized into a single
    /// payload reference.
    ///
    /// Returns `Ok(true)` when `object_id` is still referenced by the inode's
    /// local regular-file overlay for `expected_epoch`. Returns `Ok(false)`
    /// when the inode/epoch/object no longer matches the caller's view.
    fn mark_regular_file_overlay_object_uploaded_if_matches(
        &self,
        ino: Ino,
        expected_epoch: u64,
        object_id: u64,
    ) -> MetaResult<bool>;

    /// Batch form of [`Self::mark_regular_file_overlay_object_uploaded_if_matches`].
    ///
    /// Returns the object ids that still matched the inode/epoch overlay.
    fn mark_regular_file_overlay_objects_uploaded_if_match(
        &self,
        ino: Ino,
        expected_epoch: u64,
        object_ids: &[u64],
    ) -> MetaResult<Vec<u64>> {
        let mut marked = Vec::new();
        for &object_id in object_ids {
            if self.mark_regular_file_overlay_object_uploaded_if_matches(
                ino,
                expected_epoch,
                object_id,
            )? {
                marked.push(object_id);
            }
        }
        Ok(marked)
    }

    /// Promote the local regular-file overlay graph to the remote-visible base
    /// graph for a specific inode/content epoch.
    ///
    /// Returns `Ok(true)` when promotion succeeds and `Ok(false)` when
    /// preconditions fail (inode missing, epoch mismatch, or referenced
    /// overlay payloads are not uploaded yet).
    fn publish_regular_file_overlay_to_base_if_matches(
        &self,
        ino: Ino,
        expected_epoch: u64,
    ) -> MetaResult<bool> {
        Ok(self
            .publish_regular_file_overlay_to_base_if_matches_batch(&[(ino, expected_epoch)])?
            .into_iter()
            .next()
            .unwrap_or(false))
    }

    /// Promote multiple regular-file overlays in one metadata transaction.
    ///
    /// The result preserves input order and reports which epoch publications
    /// passed their inode/epoch/payload-readiness guards.
    fn publish_regular_file_overlay_to_base_if_matches_batch(
        &self,
        requests: &[(Ino, u64)],
    ) -> MetaResult<Vec<bool>>;

    /// Best-effort background compaction for fragmented regular-file chunk
    /// graphs.
    ///
    /// Implementations may compact fewer than `max_chunks` candidates and are
    /// allowed to skip rows that change while compaction is in flight.
    fn compact_fragmented_regular_file_chunks(&self, max_chunks: usize) -> MetaResult<usize> {
        let _ = max_chunks;
        Ok(0)
    }
}

/// Capability trait for garbage-collection bookkeeping and reachability scans.
pub trait MetaGc: Send + Sync {
    /// Best-effort compaction of local metadata storage.
    ///
    /// Returns whether compaction made progress, skipped because the store was
    /// busy, or had no work to do.
    fn compact_local_storage(&self) -> MetaResult<LocalStorageCompactionResult> {
        Ok(LocalStorageCompactionResult::NoWork)
    }

    /// Return best-effort local metadata storage diagnostics, when supported.
    ///
    /// Implementations should use best-effort lock acquisition and avoid scanning
    /// metadata rows or values to derive these metrics.
    fn local_storage_diagnostics(&self) -> MetaResult<Option<LocalStorageDiagnostics>> {
        Ok(None)
    }

    /// Add a block to pending deletions (mark for GC).
    /// The timestamp is used for grace period.
    fn add_pending_deletion(&self, object_id: u64, timestamp: i64) -> MetaResult<()>;

    /// Add multiple blocks to pending deletions (mark for GC).
    ///
    /// The default preserves compatibility for implementations that only
    /// provide the scalar operation. Backends with a transaction boundary
    /// should override this method to commit the complete batch atomically.
    fn add_pending_deletions(&self, entries: &[(u64, i64)]) -> MetaResult<()> {
        for &(object_id, timestamp) in entries {
            self.add_pending_deletion(object_id, timestamp)?;
        }
        Ok(())
    }

    /// Remove a block from pending deletions (after GC).
    fn remove_pending_deletion(&self, object_id: u64) -> MetaResult<()>;

    /// Get all pending deletions (object_id, timestamp).
    fn get_pending_deletions(&self) -> MetaResult<Vec<(u64, i64)>>;

    /// Get up to `limit` pending deletions (object_id, timestamp).
    fn get_pending_deletions_limited(&self, limit: usize) -> MetaResult<Vec<(u64, i64)>> {
        Ok(self
            .get_pending_deletions()?
            .into_iter()
            .take(limit)
            .collect())
    }

    /// Retire provably obsolete local recovery roots before a janitor sweep.
    fn reconcile_pending_regular_file_recoveries(&self) -> MetaResult<()> {
        Ok(())
    }

    /// Get currently referenced object IDs from the full reachability graph.
    ///
    /// Backends should include regular-file graph overlay/base rows and
    /// PostgreSQL-authoritative snapshot reachability so cleanup can reason
    /// about publication races.
    /// and shadow refs directly from metadata reachability.
    ///
    /// Prefer streaming the underlying rows into a shared accumulator instead
    /// of materializing intermediate per-table graphs.
    fn get_referenced_object_ids(&self) -> MetaResult<HashSet<u64>>;

    /// Cache reachability for startup cleanup, including scratch and shared snapshot roots.
    fn get_cache_referenced_object_ids(&self) -> MetaResult<HashSet<u64>> {
        self.get_referenced_object_ids()
    }

    /// Local cache reachability, including objects owned by scratch storage.
    fn get_local_cache_referenced_object_ids(&self) -> MetaResult<HashSet<u64>> {
        self.get_local_referenced_object_ids()
    }

    /// Local base, overlay and recovery roots for cache reclamation, without remote IO.
    ///
    /// Backends must opt in; the global GC query may consult PostgreSQL.
    fn get_local_referenced_object_ids(&self) -> MetaResult<HashSet<u64>> {
        Err(MetaError::Storage(
            "local payload reachability is unsupported".to_string(),
        ))
    }
}

/// Capability trait for crash recovery and replay of pending local operations.
pub trait MetaRecovery: Send + Sync {
    /// Replay pending create intents and heal dangling namespace entries.
    /// Returns parent inode ids whose directory namespace was mutated during replay.
    fn recover_pending_creates(&self) -> MetaResult<Vec<Ino>>;

    /// Record a pending create intent for crash recovery.
    fn add_pending_create(&self, record: &PendingCreateRecord) -> MetaResult<()>;

    /// Remove a pending create intent.
    fn remove_pending_create(&self, ino: Ino) -> MetaResult<()>;

    /// List pending create intents.
    fn list_pending_creates(&self) -> MetaResult<Vec<PendingCreateRecord>>;

    /// Append an operation into the generic undo log.
    fn append_undo_log(&self, record: &UndoLogRecord) -> MetaResult<()>;

    /// Remove all undo-log records for the `(kind, ino)` tuple.
    fn remove_undo_logs_for(&self, kind: UndoLogKind, ino: Ino) -> MetaResult<()>;

    /// List undo-log records.
    fn list_undo_logs(&self) -> MetaResult<Vec<UndoLogRecord>>;

    /// Replay generic undo-log records and heal dangling namespace state.
    /// Returns parent inode ids whose directory namespace was mutated during replay.
    fn recover_undo_logs(&self) -> MetaResult<Vec<Ino>>;

    /// Record a deferred delete (open-unlink orphan) for crash-safe cleanup.
    fn add_deferred_delete(&self, record: &DeferredDeleteRecord) -> MetaResult<()>;

    /// Remove a deferred delete record after final cleanup.
    fn remove_deferred_delete(&self, ino: Ino) -> MetaResult<()>;

    /// List deferred delete records pending replay/recovery.
    fn list_deferred_deletes(&self) -> MetaResult<Vec<DeferredDeleteRecord>>;

    /// Atomically finalize an orphaned (open-unlinked) inode against its
    /// current bindings: remove its graph and attributes only when it still has
    /// no link and no unacknowledged retained child purge can revive it.
    fn finalize_orphan_inode(
        &self,
        ino: Ino,
        deletion_timestamp: i64,
    ) -> MetaResult<OrphanInodeFinalization>;
}

/// Capability trait for symlink target storage.
pub trait MetaSymlink: Send + Sync {
    /// Store a symlink target for the given inode.
    fn set_symlink_target(&self, ino: Ino, target: &[u8]) -> MetaResult<()>;

    /// Get the symlink target for the given inode.
    fn get_symlink_target(&self, ino: Ino) -> MetaResult<Vec<u8>>;
}

/// Capability trait for extended attribute storage.
pub trait MetaXattr: Send + Sync {
    /// Get an extended attribute value.
    fn get_xattr(&self, ino: Ino, name: &[u8]) -> MetaResult<Option<Vec<u8>>>;

    /// Get an extended attribute value size without returning the value bytes.
    fn get_xattr_size(&self, ino: Ino, name: &[u8]) -> MetaResult<Option<usize>>;

    /// Set an extended attribute.
    /// Flags:
    /// - `XATTR_CREATE_FLAG`: fail if key exists
    /// - `XATTR_REPLACE_FLAG`: fail if key is missing
    fn set_xattr(&self, ino: Ino, name: &[u8], value: &[u8], flags: u32) -> MetaResult<()>;

    /// Remove an extended attribute.
    fn remove_xattr(&self, ino: Ino, name: &[u8]) -> MetaResult<()>;

    /// List all extended attribute names for an inode.
    fn list_xattrs(&self, ino: Ino) -> MetaResult<Vec<Vec<u8>>>;
}

/// Capability trait for ACL rule storage and lookup.
pub trait MetaAcl: Send + Sync {
    /// Set (create/update) explicit ACL rule for `(ino, principal)`.
    fn set_acl_rule(&self, ino: Ino, principal: &str, access_level: AccessLevel) -> MetaResult<()>;

    /// Remove explicit ACL rule for `(ino, principal)`.
    fn remove_acl_rule(&self, ino: Ino, principal: &str) -> MetaResult<()>;

    /// Get explicit ACL rule for `(ino, principal)`, if present.
    fn get_acl_rule(&self, ino: Ino, principal: &str) -> MetaResult<Option<AccessLevel>>;

    /// Explicit rules for a listing, with wildcard fallback. Missing keys inherit.
    fn get_acl_rules_batch(
        &self,
        inos: &[Ino],
        principal: &str,
    ) -> MetaResult<std::collections::HashMap<Ino, AccessLevel>> {
        let mut rules = std::collections::HashMap::new();
        for &ino in inos {
            let level = match self.get_acl_rule(ino, principal)? {
                None if principal != "*" => self.get_acl_rule(ino, "*")?,
                level => level,
            };
            if let Some(level) = level {
                rules.insert(ino, level);
            }
        }
        Ok(rules)
    }
}

/// Extra evidence for a captured subtree when a BYOS conflict pins the journal cursor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PathPublication {
    /// Use the ordinary contiguous cursor.
    Cursor,
    /// Only durably completed work and unrelated quarantines precede the boundary.
    Completed,
    /// A captured inode has unpublished work held for manual recovery.
    Quarantined,
}

/// Capability trait for replication, flushing, and remote consistency hooks.
pub trait MetaReplication: Send + Sync {
    /// Verify that the local metadata matches the remote state (e.g. UUID check).
    fn check_consistency(&self) -> MetaResult<()>;

    /// Flush pending metadata mutations to remote store (if any).
    fn flush_metadata(&self) -> MetaResult<()>;

    /// Advance the local metadata durability group-commit policy without waiting
    /// for peer publication.
    fn flush_local_metadata(&self) -> MetaResult<()>;

    /// Force metadata synchronization from remote source (if applicable).
    fn sync_metadata(&self) -> MetaResult<()>;

    /// Execute the strict local metadata durability barrier without waiting for
    /// peer publication.
    fn sync_local_metadata(&self) -> MetaResult<()>;

    /// Record a VFS-local open handle that should keep its inode binding alive
    /// while remote metadata is applied.
    fn note_active_open_inode(&self, ino: Ino);

    /// Release a previously recorded VFS-local open handle.
    fn note_inactive_open_inode(&self, ino: Ino);

    /// Record that any VFS handle, read-only included, opened (`true`) or
    /// released (`false`) `ino`. Retained purge settlement defers while one is open.
    fn note_open_handle(&self, _ino: Ino, _open: bool) {}

    /// Force metadata synchronization from the periodic invalidation fallback poll.
    fn sync_metadata_for_invalidation_poll(&self) -> MetaResult<()>;

    /// Stable identifier used for invalidation self-echo suppression.
    fn invalidation_sender_id(&self) -> Option<String>;

    /// Optional wakeup primitive for push-driven metadata invalidation.
    fn metadata_invalidation_notifier(&self) -> Option<Arc<tokio::sync::Notify>> {
        None
    }

    /// Local commit boundary for short-lived negative xattr observations.
    /// Engines without a reliable, nonblocking boundary disable reuse.
    fn local_commit_generation(&self) -> Option<u64> {
        None
    }

    /// Drain committed invalidation scopes for the single mounted cache consumer.
    fn take_invalidation_batches(&self) -> Vec<crate::coherence::InvalidationBatch> {
        Vec::new()
    }

    /// Best-effort diagnostics for push-plus-poll metadata invalidation.
    fn metadata_invalidation_diagnostics(&self) -> MetadataInvalidationDiagnostics {
        MetadataInvalidationDiagnostics::default()
    }

    /// Best-effort diagnostics for the PostgreSQL bootstrap checkpoint refresh policy.
    fn metadata_checkpoint_freshness_diagnostics(&self) -> MetadataCheckpointFreshnessDiagnostics {
        MetadataCheckpointFreshnessDiagnostics::default()
    }

    /// Return progress evidence for mount-local coherence health decisions.
    fn metadata_coherence_progress(&self) -> MetadataCoherenceProgress {
        let applied_version = self
            .metadata_version_token()
            .and_then(|token| token.parse::<u64>().ok());
        let diagnostics = self.metadata_invalidation_diagnostics();
        MetadataCoherenceProgress {
            applied_version,
            remote_head_version: None,
            source_connected: diagnostics.sync_errors == 0,
            remote_authoritative: false,
        }
    }

    /// Request a near-immediate flush of pending metadata mutations.
    fn request_eager_flush(&self);

    /// Best-effort metadata version token for change detection.
    fn metadata_version_token(&self) -> Option<String>;

    /// Best-effort namespace-only version token for dentry/path invalidation.
    fn namespace_version_token(&self) -> Option<String>;

    /// Best-effort count of local metadata mutations not yet durably pushed to remote.
    fn replication_backlog(&self) -> MetadataReplicationBacklog;

    /// Check durable sparse progress for a captured path. An empty inode set
    /// asks only whether any quarantine prevents volume-wide sync safety.
    fn path_publication(
        &self,
        _inos: &std::collections::HashSet<Ino>,
        _end: u64,
    ) -> MetaResult<PathPublication> {
        Ok(PathPublication::Cursor)
    }

    /// Snapshot the durable acknowledgment boundary for this engine's local
    /// outbound journal. `None` means this backend cannot report the state.
    fn local_outbound_ack_snapshot(&self) -> Option<LocalOutboundAckSnapshot> {
        None
    }

    /// Best-effort local metadata authority status for deciding whether new
    /// mutations should still be accepted.
    fn metadata_authority_status(&self) -> MetadataAuthorityStatus;

    /// Return the explicit PostgreSQL synchronization lifecycle and local
    /// write-authority snapshot.
    ///
    /// Backends that do not have a separate PostgreSQL lifecycle retain their
    /// existing behavior by reporting `Live` with their current authority.
    fn pg_sync_status(&self) -> PgSyncStatus {
        PgSyncStatus::new(PgSyncLifecycle::Live, self.metadata_authority_status())
    }

    /// Return a low-cost structured PostgreSQL synchronization diagnostic.
    fn pg_sync_diagnostics(&self) -> PgSyncDiagnostics {
        PgSyncDiagnostics::from_status(self.pg_sync_status())
    }

    /// Return the estimated size of remote metadata in bytes, if applicable.
    fn remote_metadata_size(&self) -> MetaResult<Option<u64>>;

    /// Stop and join background workers before dropping the engine's storage.
    /// A timeout retains unfinished worker ownership; it does not establish
    /// that storage can reopen. Callers may retry close after workers exit.
    /// Default is a no-op (standalone redb needs no preparation).
    fn prepare_for_close(&self) -> MetaResult<()> {
        Ok(())
    }
}

/// Consumer for credentials refreshed from shared volume metadata.
pub type SharedS3CredentialsObserver = Arc<dyn Fn(&str, &str) + Send + Sync>;

/// Public aggregate contract for consumers.
pub trait MetaEngine:
    MetaEngineCore
    + MetaFormat
    + MetaInodes
    + MetaNamespace
    + MetaFsOps
    + MetaPayloadObjects
    + MetaGc
    + MetaRecovery
    + MetaSymlink
    + MetaXattr
    + MetaAcl
    + MetaReplication
    + crate::snapshot_ports::UploadedFragmentLedger
{
    /// Register a process-local consumer for shared S3 credential rotations.
    /// The current local pair is delivered immediately to close the poll race.
    fn register_shared_s3_credentials_observer(&self, _observer: SharedS3CredentialsObserver) {}

    /// Local retained-store capability, absent for engines without this lifecycle.
    fn retained_store(&self) -> Option<&dyn crate::trash::MetaRetainedStore> {
        None
    }

    /// Returns the PostgreSQL-backed Snapshot v2 job store when this engine
    /// owns one, or `None` for local-only metadata engines.
    fn snapshot_job_store(&self) -> Option<Arc<dyn crate::snapshot_ports::SnapshotJobStore>> {
        None
    }

    /// Returns the PostgreSQL-backed Snapshot v2 source reader when this
    /// engine owns one, or `None` for local-only metadata engines.
    fn snapshot_source_reader(
        &self,
    ) -> Option<Arc<dyn crate::snapshot_ports::SnapshotSourceReader>> {
        None
    }

    /// Returns the PostgreSQL-backed Snapshot v2 mount lease store when this
    /// engine owns one, or `None` for local-only metadata engines.
    fn snapshot_mount_store(&self) -> Option<Arc<dyn crate::snapshot_ports::SnapshotMountStore>> {
        None
    }

    /// Returns the PostgreSQL-backed Snapshot v2 cleanup store when this
    /// engine owns one, or `None` for local-only metadata engines.
    fn snapshot_cleanup_store(
        &self,
    ) -> Option<Arc<dyn crate::snapshot_ports::SnapshotCleanupStore>> {
        None
    }

    /// Returns the PostgreSQL-backed Snapshot v2 daily-policy store when this
    /// engine owns one, or `None` for local-only metadata engines.
    fn snapshot_policy_store(&self) -> Option<Arc<dyn crate::snapshot_ports::SnapshotPolicyStore>> {
        None
    }

    /// Apply ordered regular-file overlay mutations in one local transaction.
    fn apply_regular_file_overlay_batch(
        &self,
        mutations: &[RegularFileOverlayMutation],
    ) -> MetaResult<Vec<Option<InodeAttr>>>;

    /// Flush local regular-file overlay slices and optionally inode attributes
    /// in one logical foreground persist step.
    ///
    /// Returns the inode attribute that was **actually committed** to durable
    /// storage, or `None` when no `attr` was provided. Callers should use the
    /// returned value (rather than the input) for any post-commit in-memory
    /// state updates, because backends are permitted to normalise fields such
    /// as `upload_state` inside the commit transaction using information only
    /// they can observe (e.g. whether a committed remote base graph already exists).
    ///
    /// Concrete backends must commit the slice and attribute mutations in one
    /// backend transaction when both are provided.
    fn flush_regular_file_overlay_slices_with_attr(
        &self,
        ino: Ino,
        chunk_slices: &[(ChunkId, Vec<SliceRecord>)],
        attr: Option<&InodeAttr>,
    ) -> MetaResult<Option<InodeAttr>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pg_sync_lifecycle_permissions_are_explicit() {
        let cases = [
            (PgSyncLifecycle::LocalReady, true, false),
            (PgSyncLifecycle::CatchingUp, true, false),
            (PgSyncLifecycle::TargetReached, true, false),
            (PgSyncLifecycle::AllocatorPending, true, false),
            (PgSyncLifecycle::Live, true, true),
            (PgSyncLifecycle::Degraded, true, false),
            (PgSyncLifecycle::Fatal, false, false),
        ];

        for (lifecycle, allows_reads, allows_new_mutations) in cases {
            assert_eq!(lifecycle.allows_reads(), allows_reads, "{lifecycle:?}");
            assert_eq!(
                lifecycle.allows_new_mutations(),
                allows_new_mutations,
                "{lifecycle:?}"
            );
        }
    }

    #[test]
    fn pg_sync_lifecycle_transitions_follow_startup_order_and_fatal_is_terminal() {
        assert!(PgSyncLifecycle::LocalReady.can_transition_to(PgSyncLifecycle::CatchingUp));
        assert!(PgSyncLifecycle::CatchingUp.can_transition_to(PgSyncLifecycle::TargetReached));
        assert!(
            PgSyncLifecycle::TargetReached.can_transition_to(PgSyncLifecycle::AllocatorPending)
        );
        assert!(PgSyncLifecycle::AllocatorPending.can_transition_to(PgSyncLifecycle::CatchingUp));
        assert!(PgSyncLifecycle::AllocatorPending.can_transition_to(PgSyncLifecycle::Live));
        assert!(PgSyncLifecycle::Live.can_transition_to(PgSyncLifecycle::Degraded));
        assert!(PgSyncLifecycle::Degraded.can_transition_to(PgSyncLifecycle::CatchingUp));
        assert!(PgSyncLifecycle::Live.can_transition_to(PgSyncLifecycle::Fatal));
        assert!(PgSyncLifecycle::Fatal.can_transition_to(PgSyncLifecycle::Fatal));
        assert!(!PgSyncLifecycle::Fatal.can_transition_to(PgSyncLifecycle::Live));
        assert!(!PgSyncLifecycle::CatchingUp.can_transition_to(PgSyncLifecycle::Live));
        assert!(!PgSyncLifecycle::Degraded.can_transition_to(PgSyncLifecycle::TargetReached));
        assert!(!PgSyncLifecycle::Degraded.can_transition_to(PgSyncLifecycle::AllocatorPending));
        assert!(!PgSyncLifecycle::Degraded.can_transition_to(PgSyncLifecycle::Live));
    }

    #[test]
    fn pg_sync_status_requires_live_lifecycle_and_paired_allocator_headroom() {
        let writable = MetadataAuthorityStatus::writable();
        assert!(!PgSyncLifecycle::Fatal.allows_reads());
        assert!(PgSyncStatus::new(PgSyncLifecycle::Live, writable).allows_new_mutations());
        assert!(!PgSyncStatus::new(PgSyncLifecycle::CatchingUp, writable).allows_new_mutations());
        assert!(
            !PgSyncStatus::new(
                PgSyncLifecycle::Live,
                MetadataAuthorityStatus {
                    inode_id_headroom: true,
                    object_id_headroom: false,
                },
            )
            .allows_new_mutations()
        );
    }

    #[test]
    fn pg_sync_diagnostics_redacts_remote_error_details() {
        let failure = PgSyncFailure::from_error(&MetaError::RemoteUnavailable(
            "test-postgres-dsn".to_string(),
        ));

        assert_eq!(failure, PgSyncFailure::RemoteUnavailable);
        let encoded = serde_json::to_string(&failure).expect("diagnostic failure serializes");
        assert!(!encoded.contains("test-postgres-dsn"));
    }

    #[test]
    fn pg_sync_failure_maps_catch_up_deadline_to_timeout() {
        assert_eq!(
            PgSyncFailure::from_error(&MetaError::CatchUpDeadlineExceeded),
            PgSyncFailure::Timeout
        );
    }

    #[test]
    fn pg_sync_failure_classifies_local_replay_failure_by_its_source() {
        let error = MetaError::LocalReplayFailed {
            operation: "restoring pending serving state",
            start_seq: 1,
            end_seq: 2,
            source: Box::new(MetaError::RemoteUnavailable(
                "test-postgres-dsn".to_string(),
            )),
        };

        assert_eq!(
            PgSyncFailure::from_error(&error),
            PgSyncFailure::RemoteUnavailable
        );
    }

    #[test]
    fn pg_sync_failure_maps_catch_up_cancellation_to_cancelled() {
        assert_eq!(
            PgSyncFailure::from_error(&MetaError::CatchUpCancelled),
            PgSyncFailure::Cancelled
        );
    }

    #[test]
    fn pg_sync_failure_cancelled_display_and_serialization() {
        assert_eq!(PgSyncFailure::Cancelled.to_string(), "catch-up cancelled");
        assert_eq!(
            serde_json::to_string(&PgSyncFailure::Cancelled).expect("cancelled failure serializes"),
            "\"cancelled\""
        );
    }

    #[test]
    fn pg_sync_diagnostics_without_backend_field_deserializes() {
        let mut payload = serde_json::to_value(PgSyncDiagnostics {
            backend: Some(crate::schema::MetadataBackend::RedisCompatible),
            ..PgSyncDiagnostics::default()
        })
        .expect("diagnostics serialize");
        assert_eq!(payload["backend"], "redis_compatible");
        assert!(payload.get("byos_quarantined_events").is_none());
        payload
            .as_object_mut()
            .expect("diagnostics serialize as an object")
            .remove("backend");

        let decoded: PgSyncDiagnostics =
            serde_json::from_value(payload).expect("pre-backend payload deserializes");
        assert_eq!(decoded.backend, None);
        assert_eq!(decoded, PgSyncDiagnostics::default());
        let held = PgSyncDiagnostics {
            byos_quarantined_events: 2,
            ..decoded
        };
        let value = serde_json::to_value(&held).unwrap();
        assert_eq!(value["byos_quarantined_events"], 2);
        assert_eq!(
            serde_json::from_value::<PgSyncDiagnostics>(value).unwrap(),
            held
        );
    }

    #[test]
    fn pg_sync_diagnostics_explains_allocator_pending_authority() {
        let diagnostics = PgSyncDiagnostics::from_status(PgSyncStatus::new(
            PgSyncLifecycle::AllocatorPending,
            MetadataAuthorityStatus {
                inode_id_headroom: true,
                object_id_headroom: false,
            },
        ));

        assert!(!diagnostics.write_authority);
        assert_eq!(
            diagnostics.write_authority_reason,
            Some(PgSyncWriteAuthorityReason::ObjectIdHeadroomUnavailable)
        );
    }

    #[test]
    fn target_reached_diagnostics_explain_lifecycle_authority() {
        let diagnostics = PgSyncDiagnostics::from_status(PgSyncStatus::new(
            PgSyncLifecycle::TargetReached,
            MetadataAuthorityStatus::writable(),
        ));

        assert_eq!(
            diagnostics.write_authority_reason,
            Some(PgSyncWriteAuthorityReason::LifecycleNotLive)
        );
    }

    #[test]
    fn pg_sync_diagnostic_reasons_have_human_text() {
        assert_eq!(
            PgSyncFailure::ReplayGap {
                local_version: None,
                first_available_version: Some(4),
                target_version: Some(8),
            }
            .to_string(),
            "replay gap (local cursor unknown, first available 4, target 8)"
        );
        assert_eq!(
            PgSyncWriteAuthorityReason::BothAllocatorsHeadroomUnavailable.to_string(),
            "both allocator headrooms unavailable"
        );
        assert_eq!(
            MetadataCheckpointRefreshReason::EventPayloadBytes.to_string(),
            "event payload bytes"
        );
    }
}

#[cfg(test)]
mod local_replay_error_tests {
    use super::MetaError;

    #[test]
    fn local_replay_failure_names_operation_range_and_inode_and_keeps_typed_cause() {
        let error = MetaError::LocalReplayFailed {
            operation: "restoring pending serving state",
            start_seq: 21_656,
            end_seq: 38_144,
            source: Box::new(MetaError::InodeNotFound(1_649_267_470_662)),
        };

        assert_eq!(
            error.to_string(),
            "restoring pending serving state failed while replaying local events \
             [21656, 38144): inode not found: 1649267470662"
        );
        assert!(matches!(
            &error,
            MetaError::LocalReplayFailed { source, .. }
                if matches!(source.as_ref(), MetaError::InodeNotFound(1_649_267_470_662))
        ));
    }
}
