//! Backend-neutral administration port for the CLI admin commands.
//!
//! `studiofs init`, `discover`, `destroy`, `dump`, `load`, `compatibility`,
//! `mupdate`, and `status` reach shared metadata only through
//! `SharedMetadataAdminBackend`. The CLI keeps the command orchestration
//! (ordering, prompts, deadlines, operator messages); an adapter supplies the
//! storage primitives. PostgreSQL implements the trait in `pg_engine/admin.rs`,
//! and `crate::connect_shared_metadata_admin` / `crate::open_shared_metadata_admin`
//! are the composition-root factories.
//!
//! As required by ADR 0019 §4, no method has a default body: an adapter that
//! forgets an operation fails to compile instead of silently skipping it.

mod recovery;

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use crate::client_sessions::ClientSession;
use crate::compat::ClientCapabilities;
use crate::engine::{BootstrapCheckpointDescriptor, MetaError, MetaResult};
use crate::schema::FormatInfo;
use crate::shared_metadata::lifecycle::crypto::VolumeIdentityProvisioning;
use crate::trash::{CompressionPolicy, VolumeSettings};
use crate::volume_protocol::{
    CutoverDryRunReport, CutoverLocalState, CutoverRequest, CutoverSharedState, VolumeProtocol,
};

pub use crate::shared_metadata::replication::remote_apply::validate_event_batch_client;

/// Boxed future returned by every [`SharedMetadataAdminBackend`] method.
pub type AdminFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A backend statement or transport failure, reduced to an operation label and
/// the backend's error class code. Backend text never crosses this seam, since
/// it may echo connection data.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("shared metadata operation '{operation}' failed ({})", self.code.as_deref().unwrap_or("connection error"))]
pub struct SharedAdminOperationFailure {
    /// What the adapter was doing, for example `query counters`.
    pub operation: String,
    /// Backend error class code (the SQLSTATE for PostgreSQL); `None` when the
    /// failure came from the connection rather than a rejected statement.
    pub code: Option<String>,
}

/// Restore target tables that already hold rows a dump cannot reproduce.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestoreTargetStateKind {
    /// Snapshot v2 catalog or policy rows.
    SnapshotV2,
    /// Reachability accounting, payload upload ledger, or payload GC queue rows.
    Accounting,
    /// Recoverable trash authority or publication receipt rows.
    TrashAuthority,
}

/// Typed failures of the coarse admin operations (`discover`, `dump`, `load`).
#[derive(Debug, thiserror::Error)]
pub enum SharedAdminError {
    /// A backend statement or the connection failed.
    #[error(transparent)]
    Operation(#[from] SharedAdminOperationFailure),
    /// A typed metadata error; kept intact so callers can downcast it
    /// (for example `MetaError::UpgradeRequired`).
    #[error(transparent)]
    Meta(#[from] MetaError),
    /// No initialized volume has this name.
    #[error("volume '{name}' not found or not initialized in shared metadata")]
    VolumeNameNotFound {
        /// Requested volume name.
        name: String,
    },
    /// No volume has this shared ID.
    #[error("volume {volume} not found in shared metadata")]
    VolumeNotFound {
        /// Requested shared volume ID.
        volume: i64,
    },
    /// The volume's baseline checkpoint slot is not published yet.
    #[error("volume {volume} has no published checkpoint yet (state: {state})")]
    CheckpointNotPublished {
        /// Shared volume ID.
        volume: i64,
        /// Stored publication state.
        state: String,
    },
    /// The restore target still holds state that the dump does not carry.
    #[error("restore target holds {kind:?} state in {}", .tables.join(", "))]
    RestoreTargetHasState {
        /// Which family of state blocks the restore.
        kind: RestoreTargetStateKind,
        /// Backend tables (or key families) that hold rows, in check order.
        tables: Vec<&'static str>,
    },
    /// The stored policy of an existing target differs from the dump's.
    #[error("restore policy conflicts with the destination volume; use an empty metadata database")]
    RestorePolicyConflict,
    /// The target already holds the dump's active key ID with a different
    /// algorithm, key material or state.
    #[error(
        "restore target already holds encryption key {key_id} with different contents; use an empty metadata database"
    )]
    RestoreCryptoKeyConflict {
        /// The dump's active key ID.
        key_id: u32,
    },
    /// The dumped format carries no shared metadata binding to rebind.
    #[error("dump format has no shared metadata binding")]
    UnboundFormat,
}

/// One shared volume row as stored by the backend.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharedVolumeRecord {
    /// Shared volume ID.
    pub volume_id: i64,
    /// Volume name.
    pub name: String,
    /// Volume UUID.
    pub uuid: String,
    /// Block size in bytes, in the backend's signed 32-bit storage width.
    pub block_size: i32,
}

/// The shared metadata state of one volume: head, baseline checkpoint and format.
///
/// `Debug` prints byte lengths only: `format_info` holds serialized
/// [`FormatInfo`], which carries S3 credentials and the metadata DSN.
#[derive(Clone, PartialEq, Eq)]
pub struct SharedMetadataStateRecord {
    /// Stored volume format version.
    pub format_version: i16,
    /// Shared head version.
    pub head_version: i64,
    /// Version of the published baseline checkpoint.
    pub checkpoint_version: i64,
    /// Baseline serving checkpoint bytes.
    pub checkpoint: Vec<u8>,
    /// SHA-256 of [`Self::checkpoint`].
    pub checkpoint_sha256: Vec<u8>,
    /// Serialized shared [`FormatInfo`].
    pub format_info: Vec<u8>,
    /// Checkpoint publication state (`published` for an exportable volume).
    pub publication_state: String,
    /// Checkpoint publication generation.
    pub generation: i64,
}

impl SharedMetadataStateRecord {
    /// Borrows this record for a restore without copying its byte fields.
    pub fn view(&self) -> SharedMetadataStateView<'_> {
        SharedMetadataStateView {
            format_version: self.format_version,
            head_version: self.head_version,
            checkpoint_version: self.checkpoint_version,
            checkpoint: &self.checkpoint,
            checkpoint_sha256: &self.checkpoint_sha256,
            format_info: &self.format_info,
            publication_state: &self.publication_state,
            generation: self.generation,
        }
    }
}

impl std::fmt::Debug for SharedMetadataStateRecord {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.view(), formatter)
    }
}

/// Borrowed shared metadata state to install during a restore.
///
/// `Debug` prints byte lengths only, as for [`SharedMetadataStateRecord`].
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct SharedMetadataStateView<'a> {
    /// Stored volume format version.
    pub format_version: i16,
    /// Shared head version.
    pub head_version: i64,
    /// Version of the baseline checkpoint.
    pub checkpoint_version: i64,
    /// Baseline serving checkpoint bytes.
    pub checkpoint: &'a [u8],
    /// SHA-256 of [`Self::checkpoint`].
    pub checkpoint_sha256: &'a [u8],
    /// Serialized shared [`FormatInfo`].
    pub format_info: &'a [u8],
    /// Checkpoint publication state.
    pub publication_state: &'a str,
    /// Checkpoint publication generation.
    pub generation: i64,
}

impl std::fmt::Debug for SharedMetadataStateView<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SharedMetadataState")
            .field("format_version", &self.format_version)
            .field("head_version", &self.head_version)
            .field("checkpoint_version", &self.checkpoint_version)
            .field("checkpoint_len", &self.checkpoint.len())
            .field("checkpoint_sha256_len", &self.checkpoint_sha256.len())
            .field("format_info_len", &self.format_info.len())
            .field("publication_state", &self.publication_state)
            .field("generation", &self.generation)
            .finish()
    }
}

/// One shared counter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharedCounterRecord {
    /// Counter name.
    pub name: String,
    /// Counter value.
    pub value: i64,
}

/// Portable counters store the next slot and the next namespace to issue.
pub(crate) const ALLOCATOR_COUNTERS: [&str; 2] = ["next_client_slot", "next_allocator_namespace"];

/// One borrowed shared counter to install during a restore.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SharedCounterView<'a> {
    /// Counter name.
    pub name: &'a str,
    /// Counter value.
    pub value: i64,
}

/// One shared event-log row. `Debug` prints the payload length only.
#[derive(Clone, PartialEq, Eq)]
pub struct SharedEventRecord {
    /// Batch (head) version the event belongs to.
    pub batch_version: i64,
    /// Persisted event type tag.
    pub event_type: String,
    /// Persisted event payload.
    pub event_payload: Vec<u8>,
    /// Publishing client, when recorded.
    pub client_id: Option<String>,
    /// Publishing client's timestamp, when recorded.
    pub client_timestamp: Option<i64>,
}

impl std::fmt::Debug for SharedEventRecord {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SharedEventRecord")
            .field("batch_version", &self.batch_version)
            .field("event_type", &self.event_type)
            .field("event_payload_len", &self.event_payload.len())
            .field("client_id", &self.client_id)
            .field("client_timestamp", &self.client_timestamp)
            .finish()
    }
}

/// One borrowed shared event-log row to install during a restore.
/// `Debug` prints the payload length only.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct SharedEventView<'a> {
    /// Batch (head) version the event belongs to.
    pub batch_version: i64,
    /// Persisted event type tag.
    pub event_type: &'a str,
    /// Persisted event payload.
    pub event_payload: &'a [u8],
    /// Publishing client, when recorded.
    pub client_id: Option<&'a str>,
    /// Publishing client's timestamp, when recorded.
    pub client_timestamp: Option<i64>,
}

impl std::fmt::Debug for SharedEventView<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SharedEventView")
            .field("batch_version", &self.batch_version)
            .field("event_type", &self.event_type)
            .field("event_payload_len", &self.event_payload.len())
            .field("client_id", &self.client_id)
            .field("client_timestamp", &self.client_timestamp)
            .finish()
    }
}

/// Everything `studiofs dump` reads, taken from one consistent backend snapshot.
///
/// `Debug` summarizes the byte-bearing parts; see [`SharedMetadataStateRecord`].
#[derive(Clone, PartialEq, Eq)]
pub struct SharedVolumeExport {
    /// Volume row.
    pub volume: SharedVolumeRecord,
    /// Shared metadata state with the published baseline checkpoint.
    pub state: SharedMetadataStateRecord,
    /// Stored volume policy.
    pub volume_protocol: VolumeProtocol,
    /// Recorded backend schema component revisions.
    pub schema_revisions: BTreeMap<String, i32>,
    /// Shared counters ordered by name.
    pub counters: Vec<SharedCounterRecord>,
    /// Event-log rows after the baseline checkpoint, in publication order.
    pub events: Vec<SharedEventRecord>,
    /// Snapshot v2 catalog entries that are not yet `deleted`; they may pin S3
    /// payload that a Janitor on another backend would not know about.
    pub snapshot_entries: u64,
}

impl std::fmt::Debug for SharedVolumeExport {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SharedVolumeExport")
            .field("volume", &self.volume)
            .field("state", &self.state)
            .field("volume_protocol_epoch", &self.volume_protocol.epoch)
            .field("schema_revisions", &self.schema_revisions)
            .field("counters", &self.counters.len())
            .field("events", &self.events.len())
            .field("snapshot_entries", &self.snapshot_entries)
            .finish()
    }
}

/// A borrowed source of restore rows. Each call starts a fresh traversal.
pub trait SharedVolumeRestoreRows: Sync {
    /// Shared counters in dump order.
    fn counters(&self) -> Box<dyn ExactSizeIterator<Item = SharedCounterView<'_>> + Send + '_>;

    /// Event rows in publication order.
    fn events(&self) -> Box<dyn ExactSizeIterator<Item = SharedEventView<'_>> + Send + '_>;
}

/// One validated dump to restore with `studiofs load`. Every field borrows,
/// so a restore never copies checkpoint, format, or event payload bytes.
#[derive(Clone, Copy)]
pub struct SharedVolumeRestore<'a> {
    /// Volume name.
    pub name: &'a str,
    /// Volume UUID; an existing target with this UUID is replaced.
    pub uuid: &'a str,
    /// Block size in bytes.
    pub block_size: i32,
    /// Shared metadata state to install; its format is rebound to the target ID.
    pub state: SharedMetadataStateView<'a>,
    /// Volume policy recorded in the dump.
    pub volume_protocol: &'a VolumeProtocol,
    /// Shared counters and event-log rows to install.
    pub rows: &'a dyn SharedVolumeRestoreRows,
    /// How often the restore renews its publication lease while writing events.
    pub lease_renew_interval: Duration,
}

impl std::fmt::Debug for SharedVolumeRestore<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SharedVolumeRestore")
            .field("name", &self.name)
            .field("uuid", &self.uuid)
            .field("block_size", &self.block_size)
            .field("state", &self.state)
            .field("volume_protocol_epoch", &self.volume_protocol.epoch)
            .field("counters", &self.rows.counters().len())
            .field("events", &self.rows.events().len())
            .field("lease_renew_interval", &self.lease_renew_interval)
            .finish()
    }
}

/// Sets the restore target's shared volume ID in serialized [`FormatInfo`].
///
/// `redis_key_prefix` is the target's keyspace prefix: `Some` for a Redis
/// target, which also stores it, and `None` for PostgreSQL. The format must
/// already be bound to that backend (`studiofs load` rebinds it first).
///
/// # Errors
///
/// [`SharedAdminError::UnboundFormat`] when the format names another backend
/// or lacks its binding; a decode or encode failure as [`MetaError`].
pub fn rebind_shared_volume_id(
    format_info: &[u8],
    volume_id: i64,
    redis_key_prefix: Option<&str>,
) -> Result<Vec<u8>, SharedAdminError> {
    use crate::schema::MetadataBackend;

    let mut format = crate::decode_format_info(format_info)?;
    let metadata = &mut format.metadata;
    match (metadata.backend, redis_key_prefix) {
        (MetadataBackend::Postgres, None) => {
            metadata
                .postgres
                .as_mut()
                .ok_or(SharedAdminError::UnboundFormat)?
                .volume_id = volume_id;
        }
        (MetadataBackend::RedisCompatible, Some(prefix)) => {
            let redis = metadata
                .redis
                .as_mut()
                .ok_or(SharedAdminError::UnboundFormat)?;
            redis.volume_id = volume_id;
            prefix.clone_into(&mut redis.key_prefix);
        }
        _ => return Err(SharedAdminError::UnboundFormat),
    }
    serde_json::to_vec(&format).map_err(|error| MetaError::Serialization(error.to_string()).into())
}

/// Shared head of one volume.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharedVolumeHead {
    /// Stored volume format, or `None` when absent or out of range.
    pub format: Option<u16>,
    /// Shared head version.
    pub head_version: i64,
    /// UUID of the volume this id names; empty when no volume record exists.
    pub uuid: String,
}

/// One recorded backend schema component.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaComponentRecord {
    /// Component name.
    pub component: String,
    /// Highest applied version.
    pub version: i32,
}

/// Minimum operator intervention required by the pending schema work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaAction {
    /// Nothing pending.
    None,
    /// Every step is approved for a writable rolling mount.
    Automatic,
    /// Requires explicit metadata migration.
    Explicit,
    /// Cannot establish compatibility with this binary.
    Blocked,
}

/// Backend schema status: what is recorded and which steps would apply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharedSchemaStatus {
    /// Classification independent of the human-readable step names.
    pub action: SchemaAction,
    /// Recorded components.
    pub recorded: Vec<SchemaComponentRecord>,
    /// Display names of the migration steps an upgrade would apply, in order.
    pub pending: Vec<String>,
}

/// Name check of `studiofs init`, after an interrupted earlier `init`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InitNameCheck {
    /// An unfinished registration of the name was removed first.
    pub reclaimed: bool,
    /// The name is still registered after that.
    pub exists: bool,
}

/// Reclaims an unfinished registration of `name`, then reports whether the name
/// is still taken. `studiofs init` runs this before creating a volume, so a
/// re-run after an interrupted init can reuse the name.
///
/// # Errors
///
/// Propagates the backend's refusal, for example while the earlier init may
/// still be running.
pub async fn check_init_name(
    admin: &mut (dyn SharedMetadataAdminBackend + '_),
    name: &str,
) -> MetaResult<InitNameCheck> {
    let reclaimed = admin.reclaim_abandoned_init(name).await?;
    let exists = admin.volume_name_exists(name).await?;
    Ok(InitNameCheck { reclaimed, exists })
}

/// The shared format a full destroy showed the operator, read before the
/// confirmation prompt. The destroy fence refuses unless the stored format is
/// still exactly these bytes, so the payload is deleted under this binding.
///
/// `Debug` shows only the redacted format: the bytes carry S3 credentials.
#[derive(Clone)]
pub struct DestroyTarget {
    format: FormatInfo,
    stored: Vec<u8>,
}

impl DestroyTarget {
    /// PostgreSQL can have a registered volume before its first format publication.
    /// The row lock must still match the empty shared bytes and registered identity.
    #[must_use]
    pub fn unpublished_postgres(format: FormatInfo) -> Self {
        Self {
            format,
            stored: Vec::new(),
        }
    }

    /// Decodes the stored `format_info` bytes, so the binding shown and deleted
    /// under can never differ from the bytes the fence compares.
    ///
    /// # Errors
    ///
    /// `MetaError::Storage` when the bytes are not a valid format. The message
    /// never echoes them: they carry S3 credentials.
    pub fn from_stored(stored: Vec<u8>) -> MetaResult<Self> {
        let format = serde_json::from_slice(&stored)
            .map_err(|_| MetaError::Storage("stored volume format is not valid JSON".to_owned()))?;
        Ok(Self { format, stored })
    }

    /// The stored shared format: the S3 binding the payload is deleted under.
    #[must_use]
    pub fn format(&self) -> &FormatInfo {
        &self.format
    }

    /// The exact stored bytes the fence compares.
    #[must_use]
    pub fn stored_bytes(&self) -> &[u8] {
        &self.stored
    }
}

impl std::fmt::Debug for DestroyTarget {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DestroyTarget")
            .field("format", &self.format)
            .finish_non_exhaustive()
    }
}

/// What `begin_volume_destroy` found once the volume was fenced.
#[derive(Debug)]
pub enum VolumeDestroyStart {
    /// Fenced and still registered after the fence: delete the volume's
    /// `<name>/objects/` payload under the [`DestroyTarget`] format the fence
    /// accepted.
    OwnsPayload,
    /// Fenced, but the registry no longer names the volume: an earlier destroy
    /// released it after deleting the payload. Skip the payload and finish with
    /// `delete_volume`.
    PayloadNotOwned,
    /// Nothing remote is left: an earlier destroy finished, or this call rolled
    /// back a staged init that never activated and removed its keys. Skip the
    /// payload and `delete_volume`; only local cleanup is left.
    RemoteGone,
}

/// A short-lived shared metadata session for one CLI admin step.
///
/// Every method is bounded by the caller's deadline; [`Self::close`] stops the
/// session's transport and must be awaited before the runtime shuts down.
pub trait SharedMetadataAdminBackend: Send {
    /// Runs a trivial round trip to prove the backend answers.
    fn check_reachable(&mut self) -> AdminFuture<'_, MetaResult<()>>;

    /// Creates or repairs the database-wide schema, serialized against other
    /// initializers and loaders.
    fn provision_schema(&mut self) -> AdminFuture<'_, MetaResult<()>>;

    /// Reports whether a volume with `name` exists; `false` before the schema exists.
    fn volume_name_exists<'a>(&'a mut self, name: &'a str) -> AdminFuture<'a, MetaResult<bool>>;

    /// Removes the unfinished registration of `name` that an interrupted `init`
    /// left behind (registered but never seeded), and reports whether it removed
    /// one. A finished or still-running initialization is never touched.
    fn reclaim_abandoned_init<'a>(&'a mut self, name: &'a str)
    -> AdminFuture<'a, MetaResult<bool>>;

    /// Atomically creates (or adopts by UUID) a volume row, its active
    /// encryption key, its seed counters and its baseline volume policy.
    /// Returns the shared volume ID.
    fn create_volume<'a>(
        &'a mut self,
        name: &'a str,
        uuid: &'a str,
        encryption_enabled: bool,
        identity: &'a VolumeIdentityProvisioning<'a>,
    ) -> AdminFuture<'a, MetaResult<i64>>;

    /// Publishes the first shared metadata state of a new volume at head 0.
    fn seed_initial_metadata_state<'a>(
        &'a mut self,
        volume_id: i64,
        checkpoint: &'a [u8],
        format_info: &'a [u8],
    ) -> AdminFuture<'a, MetaResult<()>>;

    /// Writes the initial volume settings; `Ok(None)` when they changed concurrently.
    fn set_initial_volume_settings<'a>(
        &'a mut self,
        volume_id: i64,
        compression: CompressionPolicy,
        trash_days: u32,
        client_id: &'a str,
        now_ms: i64,
    ) -> AdminFuture<'a, MetaResult<Option<VolumeSettings>>>;

    /// Resolves the newest initialized volume named `name`, then reads a
    /// compatible bootstrap checkpoint and validates that its replay tail is
    /// complete, all on one consistent read-only snapshot.
    fn read_discovery_checkpoint<'a>(
        &'a mut self,
        name: &'a str,
    ) -> AdminFuture<'a, Result<BootstrapCheckpointDescriptor, SharedAdminError>>;

    /// Reads, without writing, the stored shared format of `volume_id` for the
    /// destroy confirmation. A different UUID yields `MetaError::UuidMismatch`.
    /// Redis returns `None` when a destroy already finished remotely.
    ///
    /// PostgreSQL returns `None` only for an unpublished format on a registered
    /// volume. A missing PostgreSQL row is an error.
    fn read_volume_destroy_target<'a>(
        &'a mut self,
        volume_id: i64,
        uuid: &'a str,
    ) -> AdminFuture<'a, MetaResult<Option<DestroyTarget>>>;

    /// Verify that `volume_id` still stores the confirmed format before deleting
    /// any payload object. Keep this session open through `delete_volume`.
    ///
    /// Redis fences new writers and refuses live sessions.
    /// PostgreSQL locks the registered identity
    /// and format rows until deletion or admin connection close.
    fn begin_volume_destroy<'a>(
        &'a mut self,
        volume_id: i64,
        target: &'a DestroyTarget,
    ) -> AdminFuture<'a, MetaResult<VolumeDestroyStart>>;

    /// Deletes every shared row of a volume. Returns the number of volume rows removed.
    fn delete_volume(&mut self, volume_id: i64) -> AdminFuture<'_, MetaResult<u64>>;

    /// Reads a dump of one volume from one consistent read-only snapshot.
    fn export_volume(
        &mut self,
        volume_id: i64,
    ) -> AdminFuture<'_, Result<SharedVolumeExport, SharedAdminError>>;

    /// Restores a dump in one atomic step, replacing a target with the same UUID
    /// only when it holds no state the dump cannot reproduce. Returns the target ID.
    fn restore_volume<'a>(
        &'a mut self,
        restore: SharedVolumeRestore<'a>,
    ) -> AdminFuture<'a, Result<i64, SharedAdminError>>;

    /// Reads the recorded schema components and pending migration steps.
    fn schema_status(
        &mut self,
        repair_baseline: bool,
    ) -> AdminFuture<'_, MetaResult<SharedSchemaStatus>>;

    /// Applies the pending schema migrations; returns the applied step names.
    fn migrate_schema(&mut self, repair_baseline: bool)
    -> AdminFuture<'_, MetaResult<Vec<String>>>;

    /// Reads the stored format and head of a volume; `None` without a shared state.
    fn read_volume_head(
        &mut self,
        volume_id: i64,
    ) -> AdminFuture<'_, MetaResult<Option<SharedVolumeHead>>>;

    /// Reads the stored policy and the shared cutover facts of a volume.
    fn collect_cutover_shared_state(
        &mut self,
        volume_id: i64,
    ) -> AdminFuture<'_, MetaResult<(VolumeProtocol, CutoverSharedState)>>;

    /// Lists the client sessions of a volume.
    fn read_client_sessions(
        &mut self,
        volume_id: i64,
    ) -> AdminFuture<'_, MetaResult<Vec<ClientSession>>>;

    /// Upgrades the shared volume format from 5 to 6.
    fn upgrade_shared_format5<'a>(
        &'a mut self,
        volume_id: i64,
        expected_uuid: &'a str,
    ) -> AdminFuture<'a, MetaResult<()>>;

    /// Upgrades the shared volume format from 6 to the current format.
    fn upgrade_shared_format6<'a>(
        &'a mut self,
        volume_id: i64,
        expected_uuid: &'a str,
    ) -> AdminFuture<'a, MetaResult<FormatInfo>>;

    /// Evaluates a feature cutover without changing anything. Refuses with
    /// `UuidMismatch` when `volume_id` holds a volume other than `volume_uuid`.
    fn inspect_feature_cutover<'a>(
        &'a mut self,
        volume_id: i64,
        volume_uuid: &'a str,
        request: &'a CutoverRequest,
        actor: &'a ClientCapabilities,
        local: &'a CutoverLocalState,
    ) -> AdminFuture<'a, MetaResult<CutoverDryRunReport>>;

    /// Applies a feature cutover with a policy epoch compare-and-set. Refuses,
    /// without writing, when `volume_id` holds a volume other than `volume_uuid`.
    /// A success, including a retry that finds the change committed, means the
    /// resulting policy is durable.
    #[expect(
        clippy::too_many_arguments,
        reason = "the volume identity, epoch CAS, request, and actor are independent inputs"
    )]
    fn execute_feature_cutover<'a>(
        &'a mut self,
        volume_id: i64,
        volume_uuid: &'a str,
        expected_epoch: Option<u64>,
        request: &'a CutoverRequest,
        actor: &'a ClientCapabilities,
        actor_id: &'a str,
        local: &'a CutoverLocalState,
    ) -> AdminFuture<'a, MetaResult<CutoverDryRunReport>>;

    /// Reads the persisted shared metadata size of a volume in bytes.
    fn remote_metadata_size(&mut self, volume_id: i64) -> AdminFuture<'_, MetaResult<u64>>;

    /// Aborts the session and waits for its transport task to stop.
    fn abort(self: Box<Self>) -> AdminFuture<'static, ()>;

    /// Closes the session gracefully and reports transport failures.
    fn close(self: Box<Self>) -> AdminFuture<'static, MetaResult<()>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn operation_failure_reports_code_without_backend_text() {
        let failure = SharedAdminOperationFailure {
            operation: "query counters".to_owned(),
            code: Some("40001".to_owned()),
        };
        assert_eq!(
            failure.to_string(),
            "shared metadata operation 'query counters' failed (40001)"
        );
        let connection = SharedAdminOperationFailure {
            operation: "query counters".to_owned(),
            code: None,
        };
        assert!(connection.to_string().ends_with("(connection error)"));
    }

    #[test]
    fn byte_bearing_records_debug_as_lengths_only() {
        let secret = b"{\"secret_key\":\"do-not-print\",\"url\":\"postgres://u:p@h/db\"}";
        let state = SharedMetadataStateRecord {
            format_version: 6,
            head_version: 3,
            checkpoint_version: 2,
            checkpoint: secret.to_vec(),
            checkpoint_sha256: vec![7; 32],
            format_info: secret.to_vec(),
            publication_state: "published".to_owned(),
            generation: 1,
        };
        let event = SharedEventRecord {
            batch_version: 3,
            event_type: "Create".to_owned(),
            event_payload: secret.to_vec(),
            client_id: None,
            client_timestamp: None,
        };
        let export = SharedVolumeExport {
            volume: SharedVolumeRecord {
                volume_id: 1,
                name: "v".to_owned(),
                uuid: "u".to_owned(),
                block_size: 4096,
            },
            state: state.clone(),
            volume_protocol: VolumeProtocol::baseline(),
            schema_revisions: BTreeMap::new(),
            counters: Vec::new(),
            events: vec![event.clone()],
            snapshot_entries: 0,
        };
        let views = [SharedEventView {
            batch_version: 3,
            event_type: "Create",
            event_payload: secret,
            client_id: None,
            client_timestamp: None,
        }];
        struct TestRows<'a>(&'a [SharedEventView<'a>]);
        impl SharedVolumeRestoreRows for TestRows<'_> {
            fn counters(
                &self,
            ) -> Box<dyn ExactSizeIterator<Item = SharedCounterView<'_>> + Send + '_> {
                Box::new(std::iter::empty())
            }
            fn events(&self) -> Box<dyn ExactSizeIterator<Item = SharedEventView<'_>> + Send + '_> {
                Box::new(self.0.iter().copied())
            }
        }
        let restore = SharedVolumeRestore {
            name: "v",
            uuid: "u",
            block_size: 4096,
            state: state.view(),
            volume_protocol: &export.volume_protocol,
            rows: &TestRows(&views),
            lease_renew_interval: Duration::ZERO,
        };
        for rendered in [
            format!("{state:?}"),
            format!("{event:?}"),
            format!("{export:?}"),
            format!("{restore:?}"),
            format!("{:?}", views[0]),
        ] {
            assert!(!rendered.contains("do-not-print"), "{rendered}");
            assert!(!rendered.contains("postgres://"), "{rendered}");
            assert!(!rendered.contains("115, 101, 99"), "{rendered}");
        }
    }

    #[test]
    fn admin_trait_methods_have_no_default_bodies() {
        let source = include_str!("admin.rs").replace("\r\n", "\n");
        let trait_start = source
            .find("pub trait SharedMetadataAdminBackend")
            .expect("trait declared");
        let trait_body = &source[trait_start..];
        let trait_end = trait_body.find("\n}\n").expect("trait closed");
        let trait_body = &trait_body[..trait_end];
        assert!(
            !trait_body.contains(") {") && !trait_body.contains("> {"),
            "SharedMetadataAdminBackend methods must not have default bodies"
        );
    }
}
