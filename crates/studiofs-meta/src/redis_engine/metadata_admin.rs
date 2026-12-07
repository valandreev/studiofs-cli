//! Redis implementation of the backend-neutral CLI administration port
//! [`SharedMetadataAdminBackend`] (SFS-1048).
//!
//! Each method delegates to an existing Redis engine helper. Operations with no
//! helper yet, such as volume-ID allocation or dump/load, fail closed with a
//! typed [`MetaError::Storage`] that names the gap instead of inventing protocol.

use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use crate::client_sessions::ClientSession;
use crate::compat::ClientCapabilities;
use crate::engine::{BootstrapCheckpointDescriptor, MetaError, MetaResult};
use crate::schema::FormatInfo;
use crate::shared_metadata::admin::{
    AdminFuture, SchemaComponentRecord, SharedAdminError, SharedMetadataAdminBackend,
    SharedSchemaStatus, SharedVolumeExport, SharedVolumeHead, SharedVolumeRestore,
};
use crate::shared_metadata::error::{SharedMetadataError, SharedMetadataResult};
use crate::shared_metadata::lifecycle::crypto::VolumeIdentityProvisioning;
use crate::shared_metadata::ports::SharedSessionPort;
use crate::shared_metadata::replication::remote_apply::RemoteApplyCoordinator;
use crate::shared_metadata::types::{
    CompatibleCheckpointQuery, RemoteCallContext, ReplayPageRequest,
};
use crate::snapshot::ServingCheckpoint;
use crate::trash::{CompressionPolicy, VolumeSettings};
use crate::version::{SERVING_CHECKPOINT_FORMAT, SERVING_CHECKPOINT_SCHEMA};
use crate::volume_protocol::{
    CutoverDryRunReport, CutoverLocalState, CutoverRequest, CutoverSharedState, VolumeProtocol,
};

use super::binding::connect_redis_adapter;
use super::bootstrap::{
    install_layout_and_library, unlink_volume_keys, validate_layout_and_library,
};
use super::checkpoint::read_compatible_checkpoint;
use super::diagnostics::RedisDiagnosticsRecorder;
use super::keyspace::{GlobalKeys, LayoutComponentRecord};
use super::lua_library::{decode_release_volume_identity_reply, release_volume_identity_cmd};
use super::replay::{read_event_page, read_head_state};
use super::settings::{HashFields, bytes_of, execute_fcall, integrity, query, read_hash};
use super::shared_adapter::RedisEventLogAdapter;
use super::transport::query_typed;

/// Bound on one admin round trip; the CLI enforces its own overall deadline.
const ADMIN_CALL_TIMEOUT: Duration = Duration::from_secs(30);
/// Replay tail page limits, matching the PostgreSQL discovery path.
const REPLAY_PAGE_BATCHES: usize = 64;
const REPLAY_PAGE_BYTES: usize = 8 * 1024 * 1024;
/// Step name reported for the explicit layout and library install.
const INSTALL_STEP: &str = "install_layout_and_library";

const OP_PING: &str = "ping redis";
const OP_VOLUME_LOOKUP: &str = "lookup volume name";
const OP_DISCOVER: &str = "read discovery checkpoint";
const OP_DELETE: &str = "delete volume identity";
const OP_SCHEMA: &str = "read layout registry";

/// Shared Redis admin session for one CLI step.
///
/// `Debug` omits the adapter: its transport endpoint carries credentials.
pub struct RedisMetadataAdminBackend {
    adapter: Arc<RedisEventLogAdapter>,
}

impl std::fmt::Debug for RedisMetadataAdminBackend {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RedisMetadataAdminBackend")
            .finish_non_exhaustive()
    }
}

impl RedisMetadataAdminBackend {
    /// Connects to a Redis-compatible metadata URL under `key_prefix`.
    ///
    /// Errors never echo the URL.
    pub async fn connect(url: &str, key_prefix: &str) -> MetaResult<Self> {
        Ok(Self {
            adapter: connect_redis_adapter(url, key_prefix).await?,
        })
    }

    #[cfg(test)]
    fn from_adapter(adapter: Arc<RedisEventLogAdapter>) -> Self {
        Self { adapter }
    }
}

fn admin_ctx() -> RemoteCallContext {
    RemoteCallContext::with_timeout(ADMIN_CALL_TIMEOUT, CancellationToken::new())
}

/// Fails closed for an operation with no Redis helper yet.
fn gap(operation: &str) -> MetaError {
    MetaError::Storage(format!(
        "{operation} is not supported for Redis-backed volumes yet (SFS-1048 gap)"
    ))
}

fn dump_gap() -> MetaError {
    MetaError::Storage(
        "metadata dump/load for Redis-backed volumes is not supported yet (SFS-1165)".to_owned(),
    )
}

/// Reads one `HGET` field as text, `None` when absent.
async fn hget_text(
    adapter: &RedisEventLogAdapter,
    key: &str,
    field: &str,
    operation: &'static str,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<Option<String>> {
    let mut cmd = redis::cmd("HGET");
    cmd.arg(key).arg(field);
    let raw = query(adapter.transport(), &cmd, operation, ctx).await?;
    Ok(bytes_of(&raw).map(|bytes| String::from_utf8_lossy(&bytes).into_owned()))
}

async fn check_reachable(adapter: &RedisEventLogAdapter) -> MetaResult<()> {
    let ctx = admin_ctx();
    let cmd = redis::cmd("PING");
    let reply: String = query_typed(adapter.transport(), &cmd, OP_PING, &ctx).await?;
    if reply != "PONG" {
        return Err(MetaError::Storage(
            "redis health probe returned an unexpected reply".to_owned(),
        ));
    }
    Ok(())
}

async fn volume_name_exists(adapter: &RedisEventLogAdapter, name: &str) -> MetaResult<bool> {
    let ctx = admin_ctx();
    let globals = adapter.global_keys();
    // A missing registry hash reports 0, so an uninstalled schema reads as absent.
    let mut cmd = redis::cmd("HEXISTS");
    cmd.arg(&globals.vol_names).arg(name);
    let exists: i64 = query_typed(adapter.transport(), &cmd, OP_VOLUME_LOOKUP, &ctx).await?;
    Ok(exists != 0)
}

/// Reads the layout registry as schema component records.
async fn recorded_components(
    adapter: &RedisEventLogAdapter,
    global: &GlobalKeys,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<Vec<SchemaComponentRecord>> {
    let fields: HashFields = read_hash(adapter.transport(), &global.layout, OP_SCHEMA, ctx).await?;
    fields
        .into_iter()
        .map(|(name, value)| {
            let component = String::from_utf8(name)
                .map_err(|_| integrity(OP_SCHEMA, "layout component name is not UTF-8"))?;
            let record = std::str::from_utf8(&value)
                .ok()
                .and_then(LayoutComponentRecord::parse)
                .ok_or_else(|| integrity(OP_SCHEMA, "layout component record is malformed"))?;
            let version = i32::try_from(record.version)
                .map_err(|_| integrity(OP_SCHEMA, "layout component version out of range"))?;
            Ok(SchemaComponentRecord { component, version })
        })
        .collect()
}

async fn schema_status(adapter: &RedisEventLogAdapter) -> MetaResult<SharedSchemaStatus> {
    let ctx = admin_ctx();
    let global = adapter.global_keys();
    let recorded = recorded_components(adapter, &global, &ctx).await?;
    if recorded.is_empty() {
        // Absent layout: the explicit install is the single pending step.
        return Ok(SharedSchemaStatus {
            recorded,
            pending: vec![INSTALL_STEP.to_owned()],
        });
    }
    // A present but different or partial layout fails closed here.
    validate_layout_and_library(adapter.transport(), &global, &ctx).await?;
    Ok(SharedSchemaStatus {
        recorded,
        pending: Vec::new(),
    })
}

async fn migrate_schema(adapter: &RedisEventLogAdapter) -> MetaResult<Vec<String>> {
    let ctx = admin_ctx();
    let global = adapter.global_keys();
    if recorded_components(adapter, &global, &ctx)
        .await?
        .is_empty()
    {
        install_layout_and_library(adapter.transport(), &global, &ctx).await?;
        return Ok(vec![INSTALL_STEP.to_owned()]);
    }
    // Any recorded layout must already validate; a different version is never rewritten.
    validate_layout_and_library(adapter.transport(), &global, &ctx).await?;
    Ok(Vec::new())
}

async fn read_discovery_checkpoint(
    adapter: &RedisEventLogAdapter,
    name: &str,
) -> Result<BootstrapCheckpointDescriptor, SharedAdminError> {
    let ctx = admin_ctx();
    let globals = adapter.global_keys();
    let volume_text = hget_text(adapter, &globals.vol_names, name, OP_DISCOVER, &ctx)
        .await
        .map_err(|error| SharedAdminError::Meta(error.into()))?
        .ok_or_else(|| SharedAdminError::VolumeNameNotFound {
            name: name.to_owned(),
        })?;
    let volume_id: i64 = volume_text.parse().map_err(|_| {
        SharedAdminError::Meta(MetaError::Storage(
            "volume name index holds a malformed volume ID".to_owned(),
        ))
    })?;
    let keys = adapter
        .volume_keys(volume_id)
        .map_err(|error| SharedAdminError::Meta(error.into()))?;
    let query_spec = CompatibleCheckpointQuery {
        min_format: SERVING_CHECKPOINT_FORMAT.min_supported as i16,
        max_format: ServingCheckpoint::FORMAT_VERSION,
        min_schema: SERVING_CHECKPOINT_SCHEMA.min_supported as i16,
        max_schema: ServingCheckpoint::SCHEMA_VERSION,
        excluded: Vec::new(),
    };
    let descriptor = read_compatible_checkpoint(adapter.transport(), &keys, &query_spec, &ctx)
        .await
        .map_err(|error| SharedAdminError::Meta(error.into()))?
        .descriptor;

    // Replay the frozen tail with the same continuity rules as the PostgreSQL path.
    let diagnostics = RedisDiagnosticsRecorder::default();
    let target = descriptor.remote_head_version;
    let mut cursor = descriptor.checkpoint_version;
    while cursor < target {
        let request = ReplayPageRequest {
            volume_id,
            after_version: cursor,
            target_version: target,
            max_batches: REPLAY_PAGE_BATCHES,
            max_response_bytes: REPLAY_PAGE_BYTES,
        };
        let page = read_event_page(adapter.transport(), &keys, &request, &diagnostics, &ctx)
            .await
            .map_err(|error| SharedAdminError::Meta(error.into()))?;
        let batches = RemoteApplyCoordinator::decode_replayed_rows(&page.rows, "")
            .map_err(SharedAdminError::Meta)?;
        let Some(last) = batches.last() else {
            return Err(SharedAdminError::Meta(MetaError::ReplayGap {
                local_version: cursor,
                first_available_version: cursor,
                target_version: target,
            }));
        };
        RemoteApplyCoordinator::validate_decoded_batch_continuity(cursor, &batches, target)
            .map_err(SharedAdminError::Meta)?;
        cursor = last.batch_version;
    }
    Ok(descriptor)
}

/// Deletes one volume: verifies its identity, releases its global registry
/// entries atomically, then unlinks its `{v:<id>}` keys.
///
/// Release runs before unlink so a released name can be reused at once; the
/// unlinked keys are never discoverable again. A failed unlink leaves orphaned
/// keys that this call cannot re-find, because the identity is already released.
async fn delete_volume(adapter: &RedisEventLogAdapter, volume_id: i64) -> MetaResult<u64> {
    let ctx = admin_ctx();
    let transport = adapter.transport();
    let keys = adapter.volume_keys(volume_id)?;
    let globals = adapter.global_keys();

    let mut get = redis::cmd("GET");
    get.arg(&keys.format_info);
    let format_bytes =
        bytes_of(&query(transport, &get, OP_DELETE, &ctx).await?).ok_or_else(|| {
            MetaError::Storage(format!(
                "volume {volume_id} has no stored format; its identity cannot be verified"
            ))
        })?;
    // Never echo the format bytes: they carry S3 credentials.
    let format: FormatInfo = serde_json::from_slice(&format_bytes)
        .map_err(|_| MetaError::Storage("stored volume format is not valid JSON".to_owned()))?;

    let owner = hget_text(
        adapter,
        &globals.vol_init_owner,
        &volume_id.to_string(),
        OP_DELETE,
        &ctx,
    )
    .await?;
    let name_id = hget_text(adapter, &globals.vol_names, &format.name, OP_DELETE, &ctx).await?;
    let uuid_id = hget_text(adapter, &globals.vol_uuids, &format.uuid, OP_DELETE, &ctx).await?;
    let id_text = volume_id.to_string();
    let (Some(owner), true, true) = (
        owner,
        name_id.as_deref() == Some(id_text.as_str()),
        uuid_id.as_deref() == Some(id_text.as_str()),
    ) else {
        return Err(MetaError::Storage(format!(
            "volume {volume_id} identity does not match its global registry entries; refusing to delete"
        )));
    };

    // The script re-checks owner, name, and UUID atomically before removing them.
    let release = release_volume_identity_cmd(
        globals.volume_identity_keys(),
        volume_id,
        &format.name,
        &format.uuid,
        &owner,
    );
    decode_release_volume_identity_reply(
        execute_fcall(transport, &release, OP_DELETE, &ctx).await?,
    )?;
    unlink_volume_keys(transport, &keys, &ctx).await?;
    Ok(1)
}

async fn read_volume_head(
    adapter: &RedisEventLogAdapter,
    volume_id: i64,
) -> MetaResult<Option<SharedVolumeHead>> {
    let ctx = admin_ctx();
    let keys = adapter.volume_keys(volume_id)?;
    match read_head_state(adapter.transport(), &keys, &ctx).await {
        Ok(state) => Ok(Some(SharedVolumeHead {
            format: Some(state.metadata_format_version),
            head_version: state.head_version,
        })),
        Err(SharedMetadataError::NotFound { .. }) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

async fn read_client_sessions(
    adapter: &RedisEventLogAdapter,
    volume_id: i64,
) -> MetaResult<Vec<ClientSession>> {
    let ctx = admin_ctx();
    Ok(SharedSessionPort::list_sessions(adapter, volume_id, &ctx).await?)
}

impl SharedMetadataAdminBackend for RedisMetadataAdminBackend {
    fn check_reachable(&mut self) -> AdminFuture<'_, MetaResult<()>> {
        Box::pin(async move { check_reachable(&self.adapter).await })
    }

    /// Installs the layout registry and `studiofs_meta_v1` library explicitly.
    fn provision_schema(&mut self) -> AdminFuture<'_, MetaResult<()>> {
        Box::pin(async move {
            let ctx = admin_ctx();
            install_layout_and_library(self.adapter.transport(), &self.adapter.global_keys(), &ctx)
                .await?;
            Ok(())
        })
    }

    fn volume_name_exists<'a>(&'a mut self, name: &'a str) -> AdminFuture<'a, MetaResult<bool>> {
        Box::pin(async move { volume_name_exists(&self.adapter, name).await })
    }

    /// Unsupported: no volume-ID allocator exists, and `initialize_volume`
    /// needs the ID, `FormatInfo`, and settings together.
    fn create_volume<'a>(
        &'a mut self,
        _name: &'a str,
        _uuid: &'a str,
        _encryption_enabled: bool,
        _identity: &'a VolumeIdentityProvisioning<'a>,
    ) -> AdminFuture<'a, MetaResult<i64>> {
        Box::pin(async move { Err(gap("creating a volume")) })
    }

    /// Unsupported: `initialize_volume` publishes the initial state atomically.
    fn seed_initial_metadata_state<'a>(
        &'a mut self,
        _volume_id: i64,
        _checkpoint: &'a [u8],
        _format_info: &'a [u8],
    ) -> AdminFuture<'a, MetaResult<()>> {
        Box::pin(async move { Err(gap("seeding initial metadata state")) })
    }

    /// Unsupported: `initialize_volume` stages the initial settings atomically.
    fn set_initial_volume_settings<'a>(
        &'a mut self,
        _volume_id: i64,
        _compression: CompressionPolicy,
        _trash_days: u32,
        _client_id: &'a str,
        _now_ms: i64,
    ) -> AdminFuture<'a, MetaResult<Option<VolumeSettings>>> {
        Box::pin(async move { Err(gap("setting initial volume settings")) })
    }

    fn read_discovery_checkpoint<'a>(
        &'a mut self,
        name: &'a str,
    ) -> AdminFuture<'a, Result<BootstrapCheckpointDescriptor, SharedAdminError>> {
        Box::pin(async move { read_discovery_checkpoint(&self.adapter, name).await })
    }

    fn delete_volume(&mut self, volume_id: i64) -> AdminFuture<'_, MetaResult<u64>> {
        Box::pin(async move { delete_volume(&self.adapter, volume_id).await })
    }

    fn export_volume(
        &mut self,
        _volume_id: i64,
    ) -> AdminFuture<'_, Result<SharedVolumeExport, SharedAdminError>> {
        Box::pin(async move { Err(SharedAdminError::Meta(dump_gap())) })
    }

    fn restore_volume<'a>(
        &'a mut self,
        _restore: SharedVolumeRestore<'a>,
    ) -> AdminFuture<'a, Result<i64, SharedAdminError>> {
        Box::pin(async move { Err(SharedAdminError::Meta(dump_gap())) })
    }

    /// `repair_baseline` has no separate Redis meaning: the explicit install is
    /// the only repair, and it already runs for an absent layout.
    fn schema_status(
        &mut self,
        _repair_baseline: bool,
    ) -> AdminFuture<'_, MetaResult<SharedSchemaStatus>> {
        Box::pin(async move { schema_status(&self.adapter).await })
    }

    fn migrate_schema(
        &mut self,
        _repair_baseline: bool,
    ) -> AdminFuture<'_, MetaResult<Vec<String>>> {
        Box::pin(async move { migrate_schema(&self.adapter).await })
    }

    fn read_volume_head(
        &mut self,
        volume_id: i64,
    ) -> AdminFuture<'_, MetaResult<Option<SharedVolumeHead>>> {
        Box::pin(async move { read_volume_head(&self.adapter, volume_id).await })
    }

    /// Unsupported: cutover shared-state collection needs a checkpoint-encoding
    /// listing and maintenance wiring that Redis does not expose yet.
    fn collect_cutover_shared_state(
        &mut self,
        _volume_id: i64,
    ) -> AdminFuture<'_, MetaResult<(VolumeProtocol, CutoverSharedState)>> {
        Box::pin(async move { Err(gap("collecting cutover shared state")) })
    }

    fn read_client_sessions(
        &mut self,
        volume_id: i64,
    ) -> AdminFuture<'_, MetaResult<Vec<ClientSession>>> {
        Box::pin(async move { read_client_sessions(&self.adapter, volume_id).await })
    }

    fn upgrade_shared_format5<'a>(
        &'a mut self,
        _volume_id: i64,
        _expected_uuid: &'a str,
    ) -> AdminFuture<'a, MetaResult<()>> {
        Box::pin(async move { Err(gap("the format 5 to 6 upgrade")) })
    }

    fn upgrade_shared_format6<'a>(
        &'a mut self,
        _volume_id: i64,
        _expected_uuid: &'a str,
    ) -> AdminFuture<'a, MetaResult<FormatInfo>> {
        Box::pin(async move { Err(gap("the format 6 upgrade")) })
    }

    fn inspect_feature_cutover<'a>(
        &'a mut self,
        _volume_id: i64,
        _request: &'a CutoverRequest,
        _actor: &'a ClientCapabilities,
        _local: &'a CutoverLocalState,
    ) -> AdminFuture<'a, MetaResult<CutoverDryRunReport>> {
        Box::pin(async move { Err(gap("a feature cutover dry run")) })
    }

    fn execute_feature_cutover<'a>(
        &'a mut self,
        _volume_id: i64,
        _expected_epoch: Option<u64>,
        _request: &'a CutoverRequest,
        _actor: &'a ClientCapabilities,
        _actor_id: &'a str,
        _local: &'a CutoverLocalState,
    ) -> AdminFuture<'a, MetaResult<CutoverDryRunReport>> {
        Box::pin(async move { Err(gap("a feature cutover")) })
    }

    fn remote_metadata_size(&mut self, _volume_id: i64) -> AdminFuture<'_, MetaResult<u64>> {
        Box::pin(async move { Err(gap("reading the remote metadata size")) })
    }

    fn abort(self: Box<Self>) -> AdminFuture<'static, ()> {
        Box::pin(async move { drop(self) })
    }

    fn close(self: Box<Self>) -> AdminFuture<'static, MetaResult<()>> {
        Box::pin(async move {
            drop(self);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use redis::{Arg, Value};

    use super::*;
    use crate::redis_engine::keyspace::RedisKeyPrefix;
    use crate::redis_engine::transport::{RedisCommandTransport, RedisTransportFuture};
    use crate::redis_transport::{DurableWriteOutcome, RedisAdmission};
    use crate::schema::{FormatInfo, FormatInfoDataStore};
    use crate::shared_metadata::admin::{
        SharedCounterView, SharedEventView, SharedMetadataStateView, SharedVolumeRestore,
        SharedVolumeRestoreRows,
    };
    use crate::volume_protocol::VolumeProtocol;

    /// Replays scripted query replies in order, recording each command line.
    /// An unscripted query or any write panics, so a test proves no further I/O ran.
    struct Scripted {
        replies: Mutex<VecDeque<Value>>,
        commands: Mutex<Vec<String>>,
    }

    impl RedisCommandTransport for Scripted {
        fn admission(&self) -> RedisAdmission {
            RedisAdmission::ReadWrite
        }

        fn query_value<'a>(
            &'a self,
            cmd: &'a redis::Cmd,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, Value> {
            let line = cmd
                .args_iter()
                .filter_map(|arg| match arg {
                    Arg::Simple(bytes) => Some(String::from_utf8_lossy(bytes).into_owned()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join(" ");
            self.commands.lock().unwrap().push(line.clone());
            let reply = self
                .replies
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| panic!("unexpected query: {line}"));
            Box::pin(async move { Ok(reply) })
        }

        fn execute_fcall_waitaof<'a>(
            &'a self,
            _cmd: &'a redis::Cmd,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, (Value, DurableWriteOutcome)> {
            panic!("unexpected FCALL")
        }

        fn execute_durable_write<'a>(
            &'a self,
            _cmd: &'a redis::Cmd,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, (Value, DurableWriteOutcome)> {
            panic!("unexpected durable write")
        }

        fn execute_waitaof<'a>(
            &'a self,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, DurableWriteOutcome> {
            panic!("unexpected WAITAOF")
        }

        fn reprove_admission<'a>(
            &'a self,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, RedisAdmission> {
            panic!("unexpected admission probe")
        }
    }

    fn scripted_backend(replies: Vec<Value>) -> (RedisMetadataAdminBackend, Arc<Scripted>) {
        let scripted = Arc::new(Scripted {
            replies: Mutex::new(replies.into()),
            commands: Mutex::new(Vec::new()),
        });
        let adapter = Arc::new(RedisEventLogAdapter::new(
            Arc::clone(&scripted) as Arc<dyn RedisCommandTransport>,
            RedisKeyPrefix::default_v1(),
        ));
        (RedisMetadataAdminBackend::from_adapter(adapter), scripted)
    }

    fn bulk(text: &str) -> Value {
        Value::BulkString(text.as_bytes().to_vec())
    }

    struct NoRows;

    impl SharedVolumeRestoreRows for NoRows {
        fn counters(&self) -> Box<dyn ExactSizeIterator<Item = SharedCounterView<'_>> + Send + '_> {
            Box::new(std::iter::empty())
        }

        fn events(&self) -> Box<dyn ExactSizeIterator<Item = SharedEventView<'_>> + Send + '_> {
            Box::new(std::iter::empty())
        }
    }

    #[tokio::test]
    async fn export_and_restore_fail_closed_without_redis_io() {
        let (mut backend, scripted) = scripted_backend(Vec::new());

        let export = SharedMetadataAdminBackend::export_volume(&mut backend, 1).await;
        let Err(SharedAdminError::Meta(MetaError::Storage(message))) = export else {
            panic!("export must fail closed with a storage gap error");
        };
        assert!(message.contains("SFS-1165"), "{message}");

        let protocol = VolumeProtocol::baseline();
        let restore = SharedVolumeRestore {
            name: "v",
            uuid: "u-1",
            block_size: 4096,
            state: SharedMetadataStateView {
                format_version: 6,
                head_version: 0,
                checkpoint_version: 0,
                checkpoint: &[],
                checkpoint_sha256: &[],
                format_info: &[],
                publication_state: "published",
                generation: 1,
            },
            volume_protocol: &protocol,
            rows: &NoRows,
            lease_renew_interval: Duration::ZERO,
        };
        let restored = SharedMetadataAdminBackend::restore_volume(&mut backend, restore).await;
        let Err(SharedAdminError::Meta(MetaError::Storage(message))) = restored else {
            panic!("restore must fail closed with a storage gap error");
        };
        assert!(message.contains("SFS-1165"), "{message}");

        assert!(scripted.commands.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn delete_volume_refuses_identity_mismatch_before_release_or_unlink() {
        let format = FormatInfo::new(
            "v".to_owned(),
            "u-1".to_owned(),
            FormatInfoDataStore {
                endpoint: "https://s3.example.com".to_owned(),
                bucket: "bucket".to_owned(),
                access_key: "ak".to_owned(),
                secret_key: "sk-delete-secret".to_owned(),
                region: "us-east-1".to_owned(),
            },
            4,
        )
        .expect("format info");
        let format_json = serde_json::to_vec(&format).expect("format json");
        // Replies: format_info GET, owner HGET, name HGET (wrong ID), uuid HGET.
        let (mut backend, scripted) = scripted_backend(vec![
            Value::BulkString(format_json),
            bulk("owner-token"),
            bulk("2"),
            bulk("1"),
        ]);

        let error = SharedMetadataAdminBackend::delete_volume(&mut backend, 1)
            .await
            .expect_err("identity mismatch must refuse deletion");
        let rendered = error.to_string();
        assert!(rendered.contains("does not match"), "{rendered}");
        assert!(!rendered.contains("sk-delete-secret"), "{rendered}");
        // Only the four identity reads ran: no release FCALL and no unlink.
        assert_eq!(scripted.commands.lock().unwrap().len(), 4);
    }

    #[test]
    fn debug_never_prints_the_connection_url() {
        let (backend, _) = scripted_backend(Vec::new());
        assert_eq!(format!("{backend:?}"), "RedisMetadataAdminBackend { .. }");
    }
}
