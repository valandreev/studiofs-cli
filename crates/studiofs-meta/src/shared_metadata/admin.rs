//! Backend-neutral administration port for the CLI admin commands (SFS-1039).
//!
//! `studiofs init`, `discover`, `destroy`, `dump`, `load`, `compatibility`,
//! `upgrade`, and `status` reach shared metadata only through
//! [`SharedMetadataAdminBackend`]. The CLI keeps the command orchestration
//! (ordering, prompts, deadlines, operator messages); an adapter supplies the
//! storage primitives. PostgreSQL implements the trait in `pg_engine/admin.rs`,
//! and `crate::connect_shared_metadata_admin` / `crate::open_shared_metadata_admin`
//! are the composition-root factories.
//!
//! As required by ADR 0019 §4, no method has a default body: an adapter that
//! forgets an operation fails to compile instead of silently skipping it.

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
    /// The dumped format carries no shared metadata binding to rebind.
    #[error("dump format is not postgres-backed")]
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
#[derive(Debug, Clone, PartialEq, Eq)]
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

/// One shared counter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharedCounterRecord {
    /// Counter name.
    pub name: String,
    /// Counter value.
    pub value: i64,
}

/// One shared event-log row.
#[derive(Debug, Clone, PartialEq, Eq)]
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

/// Everything `studiofs dump` reads, taken from one consistent backend snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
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
}

/// One validated dump to restore with `studiofs load`.
#[derive(Debug, Clone, Copy)]
pub struct SharedVolumeRestore<'a> {
    /// Volume name.
    pub name: &'a str,
    /// Volume UUID; an existing target with this UUID is replaced.
    pub uuid: &'a str,
    /// Block size in bytes.
    pub block_size: i32,
    /// Shared metadata state to install; its format is rebound to the target ID.
    pub state: &'a SharedMetadataStateRecord,
    /// Volume policy recorded in the dump.
    pub volume_protocol: &'a VolumeProtocol,
    /// Shared counters to install.
    pub counters: &'a [SharedCounterRecord],
    /// Event-log rows to install.
    pub events: &'a [SharedEventRecord],
    /// How often the restore renews its publication lease while writing events.
    pub lease_renew_interval: Duration,
}

/// Shared head of one volume.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SharedVolumeHead {
    /// Stored volume format, or `None` when absent or out of range.
    pub format: Option<u16>,
    /// Shared head version.
    pub head_version: i64,
}

/// One recorded backend schema component.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaComponentRecord {
    /// Component name.
    pub component: String,
    /// Highest applied version.
    pub version: i32,
}

/// Backend schema status: what is recorded and which steps would apply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharedSchemaStatus {
    /// Recorded components.
    pub recorded: Vec<SchemaComponentRecord>,
    /// Display names of the migration steps an upgrade would apply, in order.
    pub pending: Vec<String>,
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

    /// Evaluates a feature cutover without changing anything.
    fn inspect_feature_cutover<'a>(
        &'a mut self,
        volume_id: i64,
        request: &'a CutoverRequest,
        actor: &'a ClientCapabilities,
        local: &'a CutoverLocalState,
    ) -> AdminFuture<'a, MetaResult<CutoverDryRunReport>>;

    /// Applies a feature cutover with a policy epoch compare-and-set.
    fn execute_feature_cutover<'a>(
        &'a mut self,
        volume_id: i64,
        expected_epoch: Option<u64>,
        request: &'a CutoverRequest,
        actor: &'a ClientCapabilities,
        actor_id: &'a str,
        local: &'a CutoverLocalState,
    ) -> AdminFuture<'a, MetaResult<CutoverDryRunReport>>;

    /// Reads the persisted shared metadata size of a volume in bytes.
    fn remote_metadata_size(&mut self, volume_id: i64) -> AdminFuture<'_, MetaResult<u64>>;

    /// Closes the session and waits for its transport task to stop.
    fn close(self: Box<Self>) -> AdminFuture<'static, ()>;
}

/// Rewrites the shared volume ID inside serialized [`FormatInfo`] for a restore target.
pub fn rebind_shared_volume_id(
    format_info: &[u8],
    volume_id: i64,
) -> Result<Vec<u8>, SharedAdminError> {
    let mut format = crate::decode_format_info(format_info)?;
    let binding = format
        .metadata
        .postgres
        .as_mut()
        .ok_or(SharedAdminError::UnboundFormat)?;
    binding.volume_id = volume_id;
    serde_json::to_vec(&format).map_err(|error| MetaError::Serialization(error.to_string()).into())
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
    fn admin_trait_methods_have_no_default_bodies() {
        let source = include_str!("admin.rs");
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
