//! `studiofs dump` / `studiofs load` — portable shared-metadata backup and
//! restore between PostgreSQL and Redis-compatible servers.

use clap::Args;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use studiofs_meta::compat::{
    CheckpointDescriptor, ClientCapabilities, Operation, VolumeRequirements,
};
use studiofs_meta::shared_metadata::admin::{
    RestoreTargetStateKind, SharedAdminError, SharedCounterView, SharedEventView,
    SharedMetadataAdminBackend, SharedMetadataStateView, SharedVolumeRestore,
    SharedVolumeRestoreRows, validate_event_batch_client,
};
use studiofs_meta::version::{
    EVENT_CODEC_WIRE, LOCAL_METADATA_LAYOUT, SERVING_CHECKPOINT_FORMAT, SERVING_CHECKPOINT_SCHEMA,
};
use studiofs_meta::volume_protocol::VolumeProtocol;
use studiofs_meta::{
    BootstrapCheckpointDescriptor, CheckpointEncoding, MetaError, MetadataBackend, RedbMetaEngine,
    check_pg_volume_format, decode_format_info, open_meta_engine, validate_checkpoint_descriptor,
    validate_restore_schema_revisions,
};
use thiserror::Error;

/// A third of the 60 s publication lease; tests renew before every event.
const RESTORE_LEASE_RENEW_INTERVAL: std::time::Duration = if cfg!(test) {
    std::time::Duration::ZERO
} else {
    std::time::Duration::from_secs(20)
};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DumpVolume {
    vol: i64,
    name: String,
    uuid: String,
    block_size: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DumpCounter {
    name: String,
    value: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DumpEvent {
    batch_version: i64,
    event_type: String,
    #[serde(with = "dump_bytes")]
    event_payload: Vec<u8>,
    client_id: Option<String>,
    client_timestamp: Option<i64>,
}

/// Oldest loadable dump version, written by StudioFS 0.2.5: PostgreSQL only,
/// byte fields as integer arrays. Older dumps are refused.
const DUMP_V5: u16 = 5;
/// Dump version this binary writes: adds `manifest.source_backend` and writes
/// byte fields as base64 strings.
const DUMP_VERSION: u16 = 6;

/// Byte fields of a dump. Version 6 writes standard base64 strings; version 5
/// wrote JSON integer arrays, which a load still reads.
mod dump_bytes {
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use serde::de::{Error, SeqAccess, Visitor};
    use serde::{Deserializer, Serializer};

    pub(super) fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&STANDARD.encode(bytes))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<u8>, D::Error> {
        struct Bytes;
        impl<'de> Visitor<'de> for Bytes {
            type Value = Vec<u8>;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a base64 string or a byte array")
            }

            fn visit_str<E: Error>(self, text: &str) -> Result<Vec<u8>, E> {
                STANDARD.decode(text).map_err(E::custom)
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Vec<u8>, A::Error> {
                let mut bytes = Vec::with_capacity(seq.size_hint().unwrap_or(0).min(1 << 20));
                while let Some(byte) = seq.next_element()? {
                    bytes.push(byte);
                }
                Ok(bytes)
            }
        }
        deserializer.deserialize_any(Bytes)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DumpManifest {
    schema_revisions: BTreeMap<String, i32>,
    volume_protocol: VolumeProtocol,
    /// Encoding of the published baseline checkpoint in `metadata_state_snapshot`.
    checkpoint: CheckpointEncoding,
    event_codec_revisions: BTreeSet<u8>,
    source_local_redb_revision: u16,
    /// Backend the dump was read from; absent in version 5, which only
    /// PostgreSQL wrote. `schema_revisions` belong to this backend.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source_backend: Option<MetadataBackend>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MetadataDump {
    dump_version: u16,
    manifest: DumpManifest,
    volume: DumpVolume,
    metadata_state_format_version: i16,
    metadata_state_version: i64,
    metadata_state_checkpoint_version: i64,
    #[serde(with = "dump_bytes")]
    metadata_state_snapshot: Vec<u8>,
    #[serde(with = "dump_bytes")]
    metadata_state_checkpoint_sha256: Vec<u8>,
    #[serde(with = "dump_bytes")]
    metadata_state_format_info: Vec<u8>,
    metadata_state_publication_state: String,
    metadata_state_generation: i64,
    counters: Vec<DumpCounter>,
    event_log: Vec<DumpEvent>,
}

#[derive(Debug, Deserialize)]
struct DumpHeader {
    dump_version: u16,
}

/// Typed failures found while validating a metadata dump.
#[derive(Debug, Clone, Copy, Error, PartialEq, Eq)]
pub enum DumpValidationError {
    #[error(
        "metadata state versions cannot be negative (checkpoint: {checkpoint_version}, head: {head_version})"
    )]
    NegativeMetadataVersions {
        checkpoint_version: i64,
        head_version: i64,
    },
    #[error("checkpoint version {checkpoint_version} is ahead of metadata head {head_version}")]
    CheckpointAheadOfHead {
        checkpoint_version: i64,
        head_version: i64,
    },
    #[error("event log contains a negative batch version {batch_version}")]
    NegativeEventBatchVersion { batch_version: i64 },
    #[error(
        "event log batches are not ordered by version (previous: {previous}, current: {current})"
    )]
    UnorderedEventBatches { previous: i64, current: i64 },
    #[error("event batch {batch_version} is ahead of metadata head {head_version}")]
    BatchAheadOfHead {
        batch_version: i64,
        head_version: i64,
    },
    #[error("event log is missing tail batch {expected_version} before batch {batch_version}")]
    MissingTailBatch {
        expected_version: i64,
        batch_version: i64,
    },
    #[error(
        "event log is missing tail batch {expected_version} to reach metadata head {head_version}"
    )]
    MissingHeadTailBatch {
        expected_version: i64,
        head_version: i64,
    },
}

#[derive(Debug, Error)]
pub enum DumpLoadError {
    #[error("input/output error: {0}")]
    Io(#[from] std::io::Error),
    #[error("postgres operation '{operation}' failed ({diagnostic})")]
    PostgresOperation {
        operation: String,
        diagnostic: String,
    },
    #[error("metadata operation failed: {0}")]
    Meta(#[from] MetaError),
    #[error("json serialization failed: {0}")]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Validation(#[from] DumpValidationError),
    #[error(
        "cannot load metadata over existing Snapshot v2 state ({}); remove snapshots and policy first",
        .tables.join(", ")
    )]
    TargetHasSnapshotV2State { tables: Vec<&'static str> },
    #[error(
        "cannot load metadata over existing reachability or payload upload state ({}); stop every client and the old metadata server, then load into a new, empty metadata database",
        .tables.join(", ")
    )]
    TargetHasAccountingState { tables: Vec<&'static str> },
    #[error(
        "cannot load metadata over existing trash authority state ({}); a replacement would drop terminal receipts that delayed clients rely on, so load into a new, empty metadata database",
        .tables.join(", ")
    )]
    TargetHasTrashAuthorityState { tables: Vec<&'static str> },
    #[error("write dump output '{}': {source:#}", .path.display())]
    WriteOutput {
        path: PathBuf,
        #[source]
        source: anyhow::Error,
    },
    #[error(
        "dump version {found} was written by StudioFS 0.2.4 or earlier; load it with the 0.2.4 binary, then with the 0.2.5 binary, run `studiofs upgrade <volume> --dry-run` and complete adoption before dumping again with StudioFS 0.2.5 or later"
    )]
    LegacyDump { found: u16 },
    #[error(
        "dump {identity} {found} is newer than this binary supports ({newest}); upgrade studiofs"
    )]
    ComponentNewer {
        identity: &'static str,
        found: u16,
        newest: u16,
    },
    #[error(
        "dump {identity} {found} is older than this binary supports ({oldest}); preview the source migration with `studiofs mupdate <volume> --dry-run`, complete it and dump again"
    )]
    ComponentOlder {
        identity: &'static str,
        found: u16,
        oldest: u16,
    },
    #[error(
        "volume {volume} has no published checkpoint yet (state: {state}); mount the volume read-write until the checkpoint coordinator publishes a baseline checkpoint, then retry the dump"
    )]
    CheckpointNotPublished { volume: i64, state: String },
    #[error(
        "volume {volume} has {count} live client session(s); unmount every client, or wait until their leases expire, then retry the dump"
    )]
    LiveClientSessions { volume: i64, count: usize },
    #[error(
        "volume {volume} has {count} Snapshot v2 catalog entries, which a dump does not carry; delete them first, or pass --allow-snapshots and keep the destination Janitor stopped while the old backend's snapshots still pin S3 objects"
    )]
    SnapshotsPresent { volume: i64, count: u64 },
    #[error("{0}")]
    Message(String),
}

type DumpLoadResult<T> = std::result::Result<T, DumpLoadError>;

impl From<SharedAdminError> for DumpLoadError {
    fn from(error: SharedAdminError) -> Self {
        match error {
            SharedAdminError::Operation(failure) => Self::PostgresOperation {
                operation: failure.operation,
                diagnostic: failure.code.map_or_else(
                    || "connection error".to_owned(),
                    |code| format!("SQLSTATE {code}"),
                ),
            },
            SharedAdminError::Meta(error) => Self::Meta(error),
            SharedAdminError::UnboundFormat => {
                Self::Message("dump format is not bound to the target metadata backend".to_owned())
            }
            SharedAdminError::VolumeNotFound { volume } => {
                Self::Message(format!("volume {volume} not found in the shared metadata"))
            }
            SharedAdminError::CheckpointNotPublished { volume, state } => {
                Self::CheckpointNotPublished { volume, state }
            }
            SharedAdminError::RestoreTargetHasState { kind, tables } => match kind {
                RestoreTargetStateKind::SnapshotV2 => Self::TargetHasSnapshotV2State { tables },
                RestoreTargetStateKind::Accounting => Self::TargetHasAccountingState { tables },
                RestoreTargetStateKind::TrashAuthority => {
                    Self::TargetHasTrashAuthorityState { tables }
                }
            },
            other => Self::Message(other.to_string()),
        }
    }
}

#[derive(Debug, Args)]
#[command(about = "Dump a volume's shared metadata (PostgreSQL or Redis) to a portable file")]
pub(crate) struct DumpArgs {
    /// Disk/volume name
    name: String,

    /// Output dump path (JSON)
    #[arg(long = "path-to-dump")]
    path_to_dump: PathBuf,

    /// Dump although the volume has Snapshot v2 entries, which the dump does not
    /// carry. Keep the destination Janitor stopped while the old backend's
    /// snapshots still pin S3 objects: it cannot see them and would delete them.
    #[arg(long = "allow-snapshots")]
    allow_snapshots: bool,
}

impl DumpArgs {
    pub(crate) fn dispatch(self) -> anyhow::Result<()> {
        let meta_dir = super::utils::get_default_meta_dir(&self.name)?;
        dump(
            &self.name,
            &meta_dir,
            &self.path_to_dump,
            self.allow_snapshots,
        )?;
        Ok(())
    }
}

#[derive(Debug, Args)]
#[command(about = "Load a metadata dump into PostgreSQL or a Redis-compatible server")]
pub(crate) struct LoadArgs {
    /// Input dump path (JSON)
    #[arg(long = "path-to-dump")]
    path_to_dump: PathBuf,

    /// Target metadata URL: postgres://, redis:// or rediss://. The scheme
    /// selects the backend; a dump from either backend loads into either.
    #[arg(long = "meta", aliases = ["postgresql-address", "postgresql-adress"])]
    meta: String,
}

impl LoadArgs {
    pub(crate) fn dispatch(self) -> anyhow::Result<()> {
        load(&self.path_to_dump, &self.meta)?;
        Ok(())
    }
}

#[cfg(test)]
fn load_remote_dump(
    meta_dsn: &str,
    volume_id: i64,
    local_revision: u16,
) -> DumpLoadResult<MetadataDump> {
    crate::runtime_bridge::block_on(async move {
        let admin = studiofs_meta::connect_shared_metadata_admin(meta_dsn)
            .await?
            .backend;
        let source = studiofs_meta::schema::shared_metadata_config(meta_dsn, volume_id).backend;
        export_dump(admin, source, volume_id, local_revision, false).await
    })
}

/// Refuses a dump while any client session of `volume_id` is live.
async fn refuse_live_sessions(
    admin: &mut dyn SharedMetadataAdminBackend,
    volume_id: i64,
) -> DumpLoadResult<()> {
    let live = admin
        .read_client_sessions(volume_id)
        .await?
        .iter()
        .filter(|session| session.active)
        .count();
    if live > 0 {
        return Err(DumpLoadError::LiveClientSessions {
            volume: volume_id,
            count: live,
        });
    }
    Ok(())
}

/// Reads one volume through `admin` into a dump, after the safety gates.
async fn export_dump(
    mut admin: Box<dyn SharedMetadataAdminBackend>,
    source_backend: MetadataBackend,
    volume_id: i64,
    local_revision: u16,
    allow_snapshots: bool,
) -> DumpLoadResult<MetadataDump> {
    let export = async {
        refuse_live_sessions(admin.as_mut(), volume_id).await?;
        let export = admin.export_volume(volume_id).await?;
        // A client that mounted during the export could already have taken a
        // slot or namespace the exported counters do not cover. The export
        // reads one consistent head (a PostgreSQL MVCC snapshot, a Redis final
        // head re-check), so a later publish lands past the dump, and a client
        // still registered then is refused here. A client that registers,
        // publishes and deregisters entirely in between only writes past the
        // dump, which stopping every client first (the documented procedure)
        // excludes.
        refuse_live_sessions(admin.as_mut(), volume_id).await?;
        if export.snapshot_entries > 0 && !allow_snapshots {
            return Err(DumpLoadError::SnapshotsPresent {
                volume: volume_id,
                count: export.snapshot_entries,
            });
        }
        Ok(export)
    }
    .await;
    admin.abort().await;
    let export = export?;
    let event_log = export
        .events
        .into_iter()
        .map(|event| DumpEvent {
            batch_version: event.batch_version,
            event_type: event.event_type,
            event_payload: event.event_payload,
            client_id: event.client_id,
            client_timestamp: event.client_timestamp,
        })
        .collect::<Vec<_>>();
    let state = export.state;
    let mut dump = MetadataDump {
        dump_version: DUMP_VERSION,
        manifest: DumpManifest {
            schema_revisions: export.schema_revisions,
            volume_protocol: export.volume_protocol,
            // Filled from the validated checkpoint bytes below.
            checkpoint: CheckpointEncoding {
                format: 0,
                schema: 0,
            },
            event_codec_revisions: dump_event_revisions(&event_log)?,
            source_local_redb_revision: local_revision,
            source_backend: Some(source_backend),
        },
        volume: DumpVolume {
            vol: export.volume.volume_id,
            name: export.volume.name,
            uuid: export.volume.uuid,
            block_size: export.volume.block_size,
        },
        metadata_state_format_version: state.format_version,
        metadata_state_version: state.head_version,
        metadata_state_checkpoint_version: state.checkpoint_version,
        metadata_state_snapshot: state.checkpoint,
        metadata_state_checkpoint_sha256: state.checkpoint_sha256,
        metadata_state_format_info: state.format_info,
        metadata_state_publication_state: state.publication_state,
        metadata_state_generation: state.generation,
        counters: export
            .counters
            .into_iter()
            .map(|counter| DumpCounter {
                name: counter.name,
                value: counter.value,
            })
            .collect(),
        event_log,
    };
    dump.manifest.checkpoint = dump_checkpoint(&dump).validated_encoding()?;
    Ok(dump)
}

pub fn dump(
    name: &str,
    meta_dir: &Path,
    output: &Path,
    allow_snapshots: bool,
) -> DumpLoadResult<()> {
    let db_path = meta_dir.join(format!("{name}.db"));
    if !db_path.exists() {
        return Err(DumpLoadError::Message(format!(
            "local metadata DB not found: {}",
            db_path.display()
        )));
    }
    let local = RedbMetaEngine::read_format_info_readonly(&db_path)?;
    super::utils::validate_local_volume(name, &local)?;
    let metadata = local.metadata;
    let source = match metadata.backend {
        MetadataBackend::Postgres => {
            // Flush local pending mutations to PostgreSQL before dumping from it.
            let meta = open_meta_engine(&db_path)?;
            meta.flush_metadata()?;
            meta.sync_metadata()?;
            meta.prepare_for_close()?;
            drop(meta);
            "PostgreSQL"
        }
        // A Redis volume is dumped through its stored binding, key prefix
        // included; unmounting every client is the flush.
        MetadataBackend::RedisCompatible => "Redis",
        MetadataBackend::RedbLocal => {
            return Err(DumpLoadError::Message(
                "volume has no shared metadata backend to dump".to_owned(),
            ));
        }
    };
    let local_revision = RedbMetaEngine::read_local_revision(&db_path)?;
    let dump = crate::runtime_bridge::block_on(async move {
        let (admin, volume_id) = match (&metadata.postgres, &metadata.redis) {
            (Some(pg), _) if metadata.backend == MetadataBackend::Postgres => (
                studiofs_meta::connect_shared_metadata_admin(&pg.url)
                    .await?
                    .backend,
                pg.volume_id,
            ),
            (_, Some(redis)) if metadata.backend == MetadataBackend::RedisCompatible => (
                studiofs_meta::open_redis_volume_admin(redis).await?,
                redis.volume_id,
            ),
            _ => {
                return Err(DumpLoadError::Message(
                    "volume format has no binding for its metadata backend".to_owned(),
                ));
            }
        };
        export_dump(
            admin,
            metadata.backend,
            volume_id,
            local_revision,
            allow_snapshots,
        )
        .await
    })?;
    if dump.volume.name != name || dump.volume.uuid != local.uuid {
        return Err(DumpLoadError::Message(
            "Shared volume identity does not match the local volume".into(),
        ));
    }
    validate_dump(&dump)?;
    validate_manifest(&dump, false)?;

    write_dump_output(output, &dump)?;

    println!("✓ Dump created from {source}");
    println!("  Volume: {}", dump.volume.name);
    println!("  Output: {}", output.display());
    Ok(())
}

fn write_dump_output(output: &Path, dump: &MetadataDump) -> DumpLoadResult<()> {
    if let Some(parent) = output.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    super::utils::write_json_file_atomically(output, dump).map_err(|source| {
        DumpLoadError::WriteOutput {
            path: output.to_path_buf(),
            source,
        }
    })
}

impl SharedVolumeRestoreRows for MetadataDump {
    fn counters(&self) -> Box<dyn ExactSizeIterator<Item = SharedCounterView<'_>> + Send + '_> {
        Box::new(self.counters.iter().map(|counter| SharedCounterView {
            name: &counter.name,
            value: counter.value,
        }))
    }

    fn events(&self) -> Box<dyn ExactSizeIterator<Item = SharedEventView<'_>> + Send + '_> {
        Box::new(self.event_log.iter().map(|event| SharedEventView {
            batch_version: event.batch_version,
            event_type: &event.event_type,
            event_payload: &event.event_payload,
            client_id: event.client_id.as_deref(),
            client_timestamp: event.client_timestamp,
        }))
    }
}

impl MetadataDump {
    fn restore_view(&self) -> SharedVolumeRestore<'_> {
        SharedVolumeRestore {
            name: &self.volume.name,
            uuid: &self.volume.uuid,
            block_size: self.volume.block_size,
            state: SharedMetadataStateView {
                format_version: self.metadata_state_format_version,
                head_version: self.metadata_state_version,
                checkpoint_version: self.metadata_state_checkpoint_version,
                checkpoint: &self.metadata_state_snapshot,
                checkpoint_sha256: &self.metadata_state_checkpoint_sha256,
                format_info: &self.metadata_state_format_info,
                publication_state: &self.metadata_state_publication_state,
                generation: self.metadata_state_generation,
            },
            volume_protocol: &self.manifest.volume_protocol,
            rows: self,
            lease_renew_interval: RESTORE_LEASE_RENEW_INTERVAL,
        }
    }
}

fn apply_dump(meta_url: &str, dump: &MetadataDump) -> DumpLoadResult<i64> {
    crate::runtime_bridge::block_on(async move {
        let admin = studiofs_meta::connect_shared_metadata_admin(meta_url)
            .await?
            .backend;
        restore_dump(admin, dump).await
    })
}

/// Restores a validated, rebound dump through `admin`.
async fn restore_dump(
    mut admin: Box<dyn SharedMetadataAdminBackend>,
    dump: &MetadataDump,
) -> DumpLoadResult<i64> {
    let result = admin.restore_volume(dump.restore_view()).await;
    admin.abort().await;
    Ok(result?)
}

/// Points the dumped format at the target backend `meta_url` selects, so a
/// dump from either backend loads into either. Identity, data store, block
/// size and encryption are kept; the restore sets the target volume ID.
fn rebind_dump_target(dump: &mut MetadataDump, meta_url: &str) -> DumpLoadResult<()> {
    let mut format = decode_format_info(&dump.metadata_state_format_info)?;
    studiofs_meta::schema::rebind_metadata_backend(&mut format.metadata, meta_url);
    dump.metadata_state_format_info = serde_json::to_vec(&format)?;
    Ok(())
}

impl MetadataDump {
    /// Backend the dump was read from; version 5 only came from PostgreSQL.
    fn source_backend(&self) -> DumpLoadResult<MetadataBackend> {
        match (self.dump_version, self.manifest.source_backend) {
            (DUMP_V5, None) => Ok(MetadataBackend::Postgres),
            (
                DUMP_VERSION,
                Some(backend @ (MetadataBackend::Postgres | MetadataBackend::RedisCompatible)),
            ) => Ok(backend),
            _ => Err(DumpLoadError::Message(
                "dump manifest names no supported source backend".to_owned(),
            )),
        }
    }
}

fn dump_event_revisions(events: &[DumpEvent]) -> DumpLoadResult<BTreeSet<u8>> {
    events
        .iter()
        .map(|event| {
            studiofs_meta::events::persisted_event_revision(&event.event_type, &event.event_payload)
                .map_err(DumpLoadError::from)
        })
        .collect()
}

fn dump_checkpoint(dump: &MetadataDump) -> BootstrapCheckpointDescriptor {
    BootstrapCheckpointDescriptor {
        volume_id: dump.volume.vol,
        volume_uuid: dump.volume.uuid.clone(),
        format_info_bytes: dump.metadata_state_format_info.clone(),
        metadata_format_version: dump.metadata_state_format_version as u16,
        remote_head_version: dump.metadata_state_version,
        checkpoint_version: dump.metadata_state_checkpoint_version,
        checkpoint_encoding: None,
        checkpoint_bytes: dump.metadata_state_snapshot.clone(),
        checkpoint_sha256: dump.metadata_state_checkpoint_sha256.clone(),
        publication_state: dump.metadata_state_publication_state.clone(),
        publication_generation: dump.metadata_state_generation,
    }
}

fn check_manifest_version(
    identity: studiofs_meta::version::VersionIdentity,
    found: u16,
) -> DumpLoadResult<()> {
    if found > identity.current {
        return Err(DumpLoadError::ComponentNewer {
            identity: identity.name,
            found,
            newest: identity.current,
        });
    }
    if !identity.supports(found) {
        return Err(DumpLoadError::ComponentOlder {
            identity: identity.name,
            found,
            oldest: identity.min_supported,
        });
    }
    Ok(())
}

/// Checks every version the manifest records, then that the payload matches it.
fn validate_manifest(dump: &MetadataDump, for_restore: bool) -> DumpLoadResult<()> {
    let manifest = &dump.manifest;
    let source = dump.source_backend()?;
    // Declared versions come first so a newer dump names the component that
    // needs an upgrade instead of failing later while decoding its payload.
    validate_restore_schema_revisions(source, &manifest.schema_revisions)?;
    // A negative PostgreSQL smallint is corrupt; report it as unsupported.
    let checkpoint = CheckpointDescriptor {
        format: u16::try_from(manifest.checkpoint.format).unwrap_or(0),
        schema: u16::try_from(manifest.checkpoint.schema).unwrap_or(0),
    };
    check_manifest_version(SERVING_CHECKPOINT_FORMAT, checkpoint.format)?;
    check_manifest_version(SERVING_CHECKPOINT_SCHEMA, checkpoint.schema)?;
    for &revision in &manifest.event_codec_revisions {
        // Revision 0 is the legacy postcard event encoding.
        if revision != 0 {
            check_manifest_version(EVENT_CODEC_WIRE, u16::from(revision))?;
        }
    }
    check_manifest_version(LOCAL_METADATA_LAYOUT, manifest.source_local_redb_revision)?;
    if manifest.volume_protocol.epoch == 0 || i64::try_from(manifest.volume_protocol.epoch).is_err()
    {
        return Err(DumpLoadError::Message(
            "invalid volume protocol epoch in dump".into(),
        ));
    }
    let mut requirements = VolumeRequirements::baseline_for(source);
    requirements.format = dump.metadata_state_format_version as u16;
    if source == MetadataBackend::Postgres {
        let payload_gc = studiofs_meta::version::POSTGRES_PAYLOAD_GC_SCHEMA;
        requirements.schema_components.insert(
            payload_gc.name.to_owned(),
            manifest.schema_revisions["payload_gc"] as u16,
        );
    }
    let mut operations = vec![Operation::Bootstrap, Operation::Replay];
    if for_restore {
        operations.push(Operation::Publication);
        let required_checkpoint = manifest.volume_protocol.requirements.checkpoint;
        check_manifest_version(SERVING_CHECKPOINT_FORMAT, required_checkpoint.format)?;
        check_manifest_version(SERVING_CHECKPOINT_SCHEMA, required_checkpoint.schema)?;
    }
    let local_revisions = BTreeMap::from([(
        LOCAL_METADATA_LAYOUT.name.to_owned(),
        manifest.source_local_redb_revision,
    )]);
    manifest.volume_protocol.check_operations_with_client(
        &ClientCapabilities::for_backend(source),
        requirements,
        Some(checkpoint),
        &local_revisions,
        &operations,
    )?;

    if dump_checkpoint(dump).validated_encoding()? != manifest.checkpoint {
        return Err(DumpLoadError::Message(
            "dump manifest checkpoint does not match the checkpoint payload".into(),
        ));
    }
    if dump_event_revisions(&dump.event_log)? != manifest.event_codec_revisions {
        return Err(DumpLoadError::Message(
            "dump event codec revisions do not match its event log".into(),
        ));
    }
    Ok(())
}

fn validate_dump(dump: &MetadataDump) -> DumpLoadResult<()> {
    check_pg_volume_format(Some(dump.metadata_state_format_version))?;
    let restore = dump.restore_view();
    let format = restore.validated_format()?;
    super::utils::validate_volume_name(&dump.volume.name)
        .map_err(|err| DumpLoadError::Message(err.to_string()))?;
    if dump.volume.vol <= 0
        || format.metadata.shared_volume_id() != Some(dump.volume.vol)
        || format.metadata.backend != dump.source_backend()?
    {
        return Err(DumpLoadError::Message(
            "dump source binding disagrees with the volume record".into(),
        ));
    }
    validate_checkpoint_descriptor(
        &dump.metadata_state_snapshot,
        Some(&dump.metadata_state_checkpoint_sha256),
        Some(&dump.metadata_state_publication_state),
        Some(dump.metadata_state_generation),
    )?;

    let checkpoint_version = dump.metadata_state_checkpoint_version;
    let head_version = dump.metadata_state_version;
    if checkpoint_version < 0 || head_version < 0 {
        return Err(DumpValidationError::NegativeMetadataVersions {
            checkpoint_version,
            head_version,
        }
        .into());
    }
    if checkpoint_version > head_version {
        return Err(DumpValidationError::CheckpointAheadOfHead {
            checkpoint_version,
            head_version,
        }
        .into());
    }

    let mut last_event_version = None;
    let mut batch_client = None;
    let mut contiguous_through = checkpoint_version;
    for event in &dump.event_log {
        let batch_version = event.batch_version;
        if batch_version < 0 {
            return Err(DumpValidationError::NegativeEventBatchVersion { batch_version }.into());
        }
        if let Some(previous) = last_event_version
            && batch_version < previous
        {
            return Err(DumpValidationError::UnorderedEventBatches {
                previous,
                current: batch_version,
            }
            .into());
        }
        if last_event_version == Some(batch_version) {
            validate_event_batch_client(batch_client, event.client_id.as_deref())?;
        } else {
            batch_client = event.client_id.as_deref();
            last_event_version = Some(batch_version);
        }

        if batch_version <= checkpoint_version {
            continue;
        }
        if batch_version > head_version {
            return Err(DumpValidationError::BatchAheadOfHead {
                batch_version,
                head_version,
            }
            .into());
        }
        if batch_version == contiguous_through {
            continue;
        }

        let expected_version = contiguous_through + 1;
        if batch_version != expected_version {
            return Err(DumpValidationError::MissingTailBatch {
                expected_version,
                batch_version,
            }
            .into());
        }
        contiguous_through = batch_version;
    }
    if contiguous_through < head_version {
        return Err(DumpValidationError::MissingHeadTailBatch {
            expected_version: contiguous_through + 1,
            head_version,
        }
        .into());
    }
    restore.validate_allocators()?;
    Ok(())
}

pub fn load(input: &Path, meta_url: &str) -> DumpLoadResult<()> {
    let bytes = std::fs::read(input).map_err(|e| {
        DumpLoadError::Message(format!("failed to read dump {}: {e}", input.display()))
    })?;
    let mut dump = parse_dump(input, &bytes)?;

    // Validate the whole dump before any metadata write.
    validate_manifest(&dump, true)?;
    validate_dump(&dump)?;
    rebind_dump_target(&mut dump, meta_url)?;

    let volume_id = apply_dump(meta_url, &dump)?;

    let target = if studiofs_meta::schema::is_redis_meta_url(meta_url) {
        "Redis"
    } else {
        "PostgreSQL"
    };
    println!("✓ Dump loaded into {target}");
    println!("  Volume: {} (id {volume_id})", dump.volume.name);
    println!("  Source: {}", input.display());
    Ok(())
}

fn parse_dump(input: &Path, bytes: &[u8]) -> DumpLoadResult<MetadataDump> {
    let header: DumpHeader = serde_json::from_slice(bytes).map_err(|e| {
        DumpLoadError::Message(format!("failed to parse dump {}: {e}", input.display()))
    })?;

    if header.dump_version < DUMP_V5 {
        return Err(DumpLoadError::LegacyDump {
            found: header.dump_version,
        });
    }
    if header.dump_version > DUMP_VERSION {
        return Err(DumpLoadError::ComponentNewer {
            identity: "version",
            found: header.dump_version,
            newest: DUMP_VERSION,
        });
    }

    serde_json::from_slice(bytes).map_err(|e| {
        DumpLoadError::Message(format!("failed to parse dump {}: {e}", input.display()))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};
    use studiofs_meta::pg_engine::migrations::ensure_registered_schema;
    use studiofs_meta::{connect_studiofs_postgres, ensure_studiofs_database};

    /// Pinned version 4 dump in the pre-0.2.5 layout; `load` must refuse it.
    fn baseline_dump_fixture() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/dump-v4-0.2.5.json")
    }

    fn meta_baseline_fixture(name: &str) -> Vec<u8> {
        std::fs::read(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../studiofs-meta/tests/fixtures/baseline-0.2.5")
                .join(name),
        )
        .unwrap()
    }

    #[test]
    fn load_refuses_v4_dump_with_upgrade_instruction() {
        let error = load(&baseline_dump_fixture(), "postgres://unused").unwrap_err();
        assert!(
            matches!(error, DumpLoadError::LegacyDump { found: 4 }),
            "{error:?}"
        );
        let message = error.to_string();
        for step in [
            "0.2.4 binary",
            "0.2.5 binary",
            "studiofs upgrade <volume> --dry-run",
            "0.2.5 or later",
        ] {
            assert!(message.contains(step), "{message}");
        }
    }

    #[test]
    fn dump_parses_name_and_output_path() {
        let cli =
            crate::cli::parse_for_test(&["dump", "vol", "--path-to-dump", "reports/metadata.json"])
                .unwrap();

        match cli.command {
            crate::cli::Commands::Dump(DumpArgs {
                name,
                path_to_dump,
                allow_snapshots,
            }) => {
                assert_eq!(name, "vol");
                assert_eq!(path_to_dump, PathBuf::from("reports/metadata.json"));
                assert!(!allow_snapshots);
            }
            other => panic!("expected Dump, got {other:?}"),
        }
    }

    #[test]
    fn load_parses_meta_and_legacy_postgres_flags() {
        for flag in ["--meta", "--postgresql-address", "--postgresql-adress"] {
            for url in [
                "postgres://user:pass@127.0.0.1:5432",
                "rediss://cache:6380/0",
            ] {
                let cli = crate::cli::parse_for_test(&[
                    "load",
                    "--path-to-dump",
                    "reports/metadata.json",
                    flag,
                    url,
                ])
                .unwrap();
                match cli.command {
                    crate::cli::Commands::Load(LoadArgs { path_to_dump, meta }) => {
                        assert_eq!(path_to_dump, PathBuf::from("reports/metadata.json"));
                        assert_eq!(meta, url);
                    }
                    other => panic!("expected Load, got {other:?}"),
                }
            }
        }
        let cli = crate::cli::parse_for_test(&[
            "dump",
            "vol",
            "--path-to-dump",
            "out.json",
            "--allow-snapshots",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            crate::cli::Commands::Dump(DumpArgs {
                allow_snapshots: true,
                ..
            })
        ));
    }

    #[test]
    fn load_rejects_legacy_dump_before_full_deserialization() {
        let input = tempfile::NamedTempFile::new().unwrap();
        for found in [3, 4] {
            std::fs::write(input.path(), format!(r#"{{"dump_version":{found}}}"#)).unwrap();
            assert!(matches!(
                load(input.path(), "postgres://unused"),
                Err(DumpLoadError::LegacyDump { found: actual }) if actual == found
            ));
        }
        std::fs::write(input.path(), r#"{"dump_version":7}"#).unwrap();
        let error = load(input.path(), "postgres://unused").unwrap_err();
        assert!(matches!(
            error,
            DumpLoadError::ComponentNewer { found: 7, .. }
        ));
        assert!(error.to_string().contains("upgrade studiofs"), "{error}");
    }

    #[test]
    fn accounting_rejection_names_blocking_tables_and_migration_target() {
        let err = DumpLoadError::TargetHasAccountingState {
            tables: vec![
                "snapshot_reachability_batches",
                "snapshot_payload_upload_objects",
            ],
        };

        assert_eq!(
            err.to_string(),
            "cannot load metadata over existing reachability or payload upload state \
             (snapshot_reachability_batches, snapshot_payload_upload_objects); stop every \
             client and the old metadata server, then load into a new, empty metadata database"
        );
    }

    fn test_dump() -> MetadataDump {
        // An empty serving checkpoint: six empty postcard sequences.
        test_dump_with_checkpoint(vec![0; 6])
    }

    fn test_dump_with_checkpoint(snapshot: Vec<u8>) -> MetadataDump {
        let mut format_info = studiofs_meta::FormatInfo::new(
            "test".to_string(),
            "test".to_string(),
            studiofs_meta::FormatInfoDataStore {
                endpoint: "http://localhost:9000".to_string(),
                bucket: "test-bucket".to_string(),
                access_key: "test".to_string(),
                secret_key: "test".to_string(),
                region: "us-east-1".to_string(),
            },
            4,
        )
        .unwrap();
        format_info.metadata.backend = studiofs_meta::MetadataBackend::Postgres;
        format_info.metadata.postgres = Some(studiofs_meta::PostgresConfig {
            url: "postgres://localhost".to_string(),
            volume_id: 1,
        });
        let mut dump = MetadataDump {
            dump_version: DUMP_VERSION,
            manifest: DumpManifest {
                schema_revisions: BTreeMap::from([("core".into(), 1), ("payload_gc".into(), 2)]),
                volume_protocol: VolumeProtocol::baseline(),
                checkpoint: CheckpointEncoding {
                    format: 0,
                    schema: 0,
                },
                event_codec_revisions: BTreeSet::new(),
                source_local_redb_revision: LOCAL_METADATA_LAYOUT.min_supported,
                source_backend: Some(MetadataBackend::Postgres),
            },
            volume: DumpVolume {
                vol: 1,
                name: "test".to_string(),
                uuid: "test".to_string(),
                block_size: i32::try_from(format_info.block_size).unwrap(),
            },
            metadata_state_format_version: studiofs_meta::schema::CURRENT_FORMAT_VERSION as i16,
            metadata_state_version: 1,
            metadata_state_checkpoint_version: 1,
            metadata_state_snapshot: snapshot.clone(),
            metadata_state_checkpoint_sha256: Sha256::digest(&snapshot).to_vec(),
            metadata_state_format_info: serde_json::to_vec(&format_info).unwrap(),
            metadata_state_publication_state: "published".to_string(),
            metadata_state_generation: 1,
            counters: vec![
                DumpCounter {
                    name: "next_client_slot".into(),
                    value: 2,
                },
                DumpCounter {
                    name: "next_allocator_namespace".into(),
                    value: 5,
                },
            ],
            event_log: Vec::new(),
        };
        refresh_manifest(&mut dump);
        dump
    }

    /// Recompute the manifest fields that describe the checkpoint and event payloads.
    fn refresh_manifest(dump: &mut MetadataDump) {
        dump.manifest.checkpoint = dump_checkpoint(dump).validated_encoding().unwrap();
        dump.manifest.event_codec_revisions = dump_event_revisions(&dump.event_log).unwrap();
    }

    #[test]
    #[ignore = "requires the PostgreSQL test database"]
    fn load_refuses_to_adopt_an_existing_format6_volume() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let raw_dsn = test_pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required");
        let metadata_dsn = runtime
            .block_on(ensure_studiofs_database(&raw_dsn))
            .unwrap()
            .metadata_dsn;
        let schema = crate::cli::pg_test_schema::PgTestSchema::new(&metadata_dsn).unwrap();
        let mut dump = test_dump();
        let mut header = decode_format_info(&dump.metadata_state_format_info).unwrap();
        header.metadata.backend = studiofs_meta::MetadataBackend::Postgres;
        header.metadata.postgres = Some(studiofs_meta::PostgresConfig {
            url: "test-postgres-dsn".into(),
            volume_id: 1,
        });
        dump.metadata_state_format_info = serde_json::to_vec(&header).unwrap();
        let volume = apply_dump(schema.dsn(), &dump).unwrap();
        let (client, connection) = runtime
            .block_on(studiofs_meta::connect_studiofs_postgres(schema.dsn()))
            .unwrap();
        let task = runtime.spawn(connection);
        // A 0.2.4 volume has no policy row; the downgrade fence admits it.
        for sql in [
            "DELETE FROM volume_protocol WHERE vol = $1",
            "UPDATE metadata_state SET metadata_format_version = 6 WHERE vol = $1",
        ] {
            runtime.block_on(client.execute(sql, &[&volume])).unwrap();
        }
        assert!(matches!(
            apply_dump(schema.dsn(), &dump),
            Err(DumpLoadError::Meta(MetaError::NeedsMigration { found: 6 }))
        ));
        let row = runtime
            .block_on(client.query_one(
                "SELECT metadata_format_version FROM metadata_state WHERE vol = $1",
                &[&volume],
            ))
            .unwrap();
        assert_eq!(row.get::<_, i16>(0), 6);
        task.abort();
    }

    #[test]
    fn restore_rows_borrow_dump_fields_in_log_order() {
        let mut dump = test_dump();
        dump.counters.push(DumpCounter {
            name: "restore-counter".into(),
            value: 42,
        });
        dump.event_log.extend([3, 4].map(|batch_version| DumpEvent {
            batch_version,
            event_type: "Create".into(),
            event_payload: vec![11, 22],
            client_id: Some("writer".into()),
            client_timestamp: Some(150),
        }));

        let restore = dump.restore_view();
        let counter = restore.rows.counters().last().unwrap();
        assert!(std::ptr::eq(
            counter.name,
            dump.counters.last().unwrap().name.as_str()
        ));
        assert_eq!(counter.value, 42);
        for (event, original) in restore.rows.events().zip(&dump.event_log) {
            assert!(std::ptr::eq(
                event.event_payload,
                original.event_payload.as_slice()
            ));
            assert_eq!(event.batch_version, original.batch_version);
            assert_eq!(event.client_id, original.client_id.as_deref());
            assert_eq!(event.client_timestamp, original.client_timestamp);
        }
        assert_eq!(restore.rows.events().len(), dump.event_log.len());
    }

    #[test]
    fn dump_output_replaces_previous_backup_with_valid_dump() {
        let directory = studiofs_test_support::workspace_target_tempdir("dump-");
        let output = directory.path().join("dump.json");
        let mut previous = test_dump();
        previous.volume.name = "previous".to_string();
        std::fs::write(&output, serde_json::to_vec_pretty(&previous).unwrap()).unwrap();
        let dump = test_dump();

        write_dump_output(&output, &dump).unwrap();

        let bytes = std::fs::read(&output).unwrap();
        let restored: MetadataDump = serde_json::from_slice(&bytes).unwrap();
        validate_dump(&restored).unwrap();
        assert_eq!(bytes, serde_json::to_vec_pretty(&dump).unwrap());
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
    }

    #[test]
    fn dump_output_serialization_failure_preserves_previous_backup() {
        struct FailingSerialize;
        impl Serialize for FailingSerialize {
            fn serialize<S: serde::Serializer>(&self, _serializer: S) -> Result<S::Ok, S::Error> {
                Err(serde::ser::Error::custom("injected serialization failure"))
            }
        }
        let directory = studiofs_test_support::workspace_target_tempdir("dump-");
        let output = directory.path().join("dump.json");
        let previous = serde_json::to_vec_pretty(&test_dump()).unwrap();
        std::fs::write(&output, &previous).unwrap();

        let error = super::super::utils::write_json_file_atomically(&output, &FailingSerialize)
            .unwrap_err();

        let message = format!("{error:#}");
        assert!(
            message.contains("serialize temporary file for"),
            "{message}"
        );
        assert!(
            message.contains("injected serialization failure"),
            "{message}"
        );
        assert_eq!(std::fs::read(&output).unwrap(), previous);
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
    }

    #[test]
    fn dump_output_replace_failure_preserves_destination_and_reports_path() {
        let directory = studiofs_test_support::workspace_target_tempdir("dump-");
        // A non-empty directory at the destination makes the final rename fail
        // after the temporary file was fully written and synced.
        let output = directory.path().join("dump.json");
        std::fs::create_dir(&output).unwrap();
        let previous = serde_json::to_vec_pretty(&test_dump()).unwrap();
        std::fs::write(output.join("previous.json"), &previous).unwrap();

        let error = write_dump_output(&output, &test_dump()).unwrap_err();

        assert!(
            matches!(&error, DumpLoadError::WriteOutput { path, .. } if path == &output),
            "{error:?}"
        );
        let message = error.to_string();
        assert!(message.contains("replace file"), "{message}");
        assert!(message.contains(&output.display().to_string()), "{message}");
        assert_eq!(
            std::fs::read(output.join("previous.json")).unwrap(),
            previous
        );
        assert_eq!(std::fs::read_dir(&output).unwrap().count(), 1);
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
    }

    fn test_event(batch_version: i64) -> DumpEvent {
        DumpEvent {
            batch_version,
            event_type: "set_xattr".to_string(),
            event_payload: studiofs_meta::events::encode_event(
                &studiofs_meta::MetaEvent::SetXattr {
                    ino: 1,
                    name: b"user.test".to_vec(),
                    value: vec![1, 2, 3],
                    flags: 0,
                },
            )
            .unwrap(),
            client_id: None,
            client_timestamp: None,
        }
    }

    #[test]
    fn dump_checkpoint_validation_rejects_checksum_mismatch() {
        let mut dump = test_dump();
        dump.metadata_state_checkpoint_sha256[0] ^= 1;

        let err = validate_dump(&dump).unwrap_err();
        assert!(matches!(
            err,
            DumpLoadError::Meta(MetaError::InvalidCheckpointDescriptor {
                reason: studiofs_meta::CheckpointDescriptorFailure::Checksum
            })
        ));
    }

    #[test]
    fn dump_checkpoint_validation_rejects_legacy_metadata_format() {
        let mut dump = test_dump();
        dump.metadata_state_format_version = 4;

        let err = validate_dump(&dump).unwrap_err();
        assert!(matches!(
            err,
            DumpLoadError::Meta(MetaError::UnsupportedFormatVersion {
                found: 4,
                expected: studiofs_meta::schema::CURRENT_FORMAT_VERSION
            })
        ));
    }

    #[test]
    fn dump_checkpoint_validation_rejects_incomplete_publication() {
        let mut dump = test_dump();
        dump.metadata_state_publication_state = "pending".to_string();

        let err = validate_dump(&dump).unwrap_err();
        assert!(matches!(
            err,
            DumpLoadError::Meta(MetaError::InvalidCheckpointDescriptor {
                reason: studiofs_meta::CheckpointDescriptorFailure::PublicationState
            })
        ));
    }

    fn recovery_dump() -> MetadataDump {
        let dump = recovery_checkpoint(&[]);
        validate_dump(&dump).unwrap();
        dump
    }

    fn recovery_checkpoint(events: &[studiofs_meta::MetaEvent]) -> MetadataDump {
        let dir = tempfile::tempdir().unwrap();
        let engine = RedbMetaEngine::open(dir.path().join("metadata.redb")).unwrap();
        engine.apply_replica_events_to_base(events).unwrap();
        test_dump_with_checkpoint(engine.export_serving_checkpoint_bytes().unwrap())
    }

    #[test]
    fn recovery_checkpoint_covers_inode_and_payload_namespaces() {
        use studiofs_meta::schema::{
            ChunkId, InodeAttr, PayloadRef, PayloadRefState, SliceId, SliceOrder, SliceRange,
            SliceRecord,
        };
        let ino = 5 << 39;
        let mut dump = recovery_checkpoint(&[
            studiofs_meta::MetaEvent::SetAttr {
                attr: InodeAttr::new_file(ino, 1, 0, 0, 0o600),
            },
            studiofs_meta::MetaEvent::PublishRegularFileBaseSlices {
                ino,
                chunk_slices: vec![(
                    ChunkId(0),
                    vec![SliceRecord {
                        slice_id: SliceId(1),
                        order: SliceOrder(1),
                        range: SliceRange { start: 0, end: 4 },
                        payload: Some(PayloadRef::new_full(8 << 39, 4)),
                        payload_state: PayloadRefState::Published,
                    }],
                )],
            },
        ]);
        assert!(validate_dump(&dump).is_err());
        dump.counters[1].value = 7;
        assert!(validate_dump(&dump).is_err());
        dump.counters[1].value = 9;
        validate_dump(&dump).unwrap();
    }

    #[test]
    fn recovery_source_identity_must_agree_before_rebinding() {
        let dump = recovery_dump();
        for change in [
            |d: &mut MetadataDump| d.volume.name.push('x'),
            |d: &mut MetadataDump| d.volume.uuid.push('x'),
            |d: &mut MetadataDump| d.volume.vol += 1,
            |d: &mut MetadataDump| d.volume.block_size *= 2,
            |d: &mut MetadataDump| {
                d.manifest.source_backend = Some(MetadataBackend::RedisCompatible)
            },
        ] {
            let mut changed = dump.clone();
            change(&mut changed);
            assert!(validate_dump(&changed).is_err());
        }
    }

    #[test]
    fn recovery_current_sources_rebind_without_changing_allocations() {
        for (source, target) in [
            ("postgres://localhost", "redis://localhost"),
            ("redis://localhost", "postgres://localhost"),
        ] {
            let mut dump = recovery_dump();
            let mut format = decode_format_info(&dump.metadata_state_format_info).unwrap();
            format.metadata =
                studiofs_meta::schema::shared_metadata_config(source, dump.volume.vol);
            dump.manifest.source_backend = Some(format.metadata.backend);
            if format.metadata.backend == MetadataBackend::RedisCompatible {
                dump.manifest.schema_revisions = redis_layout_revisions();
            }
            dump.metadata_state_format_info = serde_json::to_vec(&format).unwrap();
            validate_manifest(&dump, true).unwrap();
            validate_dump(&dump).unwrap();
            rebind_dump_target(&mut dump, target).unwrap();
            let restore = dump.restore_view();
            let rebound = restore.validated_format().unwrap();
            assert_ne!(rebound.metadata.backend, format.metadata.backend);
            assert_eq!(rebound.metadata.shared_volume_id(), Some(0));
            restore.validate_allocators().unwrap();
        }
    }

    #[test]
    fn recovery_requires_unambiguous_allocator_counters() {
        let dump = recovery_dump();
        for index in 0..2 {
            let mut missing = dump.clone();
            missing.counters.remove(index);
            assert!(validate_dump(&missing).is_err());
            let mut duplicate = dump.clone();
            duplicate.counters.push(dump.counters[index].clone());
            assert!(validate_dump(&duplicate).is_err());
            let mut negative = dump.clone();
            negative.counters[index].value = -1;
            assert!(validate_dump(&negative).is_err());
        }
        for invalid in [0, 2, 1 << 24, i64::MAX] {
            let mut changed = dump.clone();
            changed.counters[1].value = invalid;
            assert!(validate_dump(&changed).is_err());
        }
        let mut empty = dump;
        empty.counters.clear();
        assert!(validate_dump(&empty).is_err());
        empty.metadata_state_version = 0;
        empty.metadata_state_checkpoint_version = 0;
        validate_dump(&empty).unwrap();
        let event = studiofs_meta::MetaEvent::SetVolumeSettings {
            settings: studiofs_meta::trash::VolumeSettings::default(),
        };
        let mut row = test_event(1);
        row.event_type = event.kind().into();
        row.event_payload = studiofs_meta::events::encode_event(&event).unwrap();
        empty.event_log.push(row);
        empty.metadata_state_version = 1;
        validate_dump(&empty).unwrap();
    }

    #[test]
    fn recovery_allows_client_reservation_before_the_first_namespace_pair() {
        let mut dump = recovery_dump();
        dump.metadata_state_version = 0;
        dump.metadata_state_checkpoint_version = 0;
        dump.counters.pop();
        dump.counters[0].value = 1;
        validate_dump(&dump).unwrap();
        let settings = studiofs_meta::MetaEvent::SetVolumeSettings {
            settings: studiofs_meta::trash::VolumeSettings::default(),
        };
        let mut row = test_event(1);
        row.event_type = settings.kind().into();
        row.event_payload = studiofs_meta::events::encode_event(&settings).unwrap();
        row.client_id = Some("client-slot:0".into());
        dump.event_log.push(row);
        dump.metadata_state_version = 1;
        validate_dump(&dump).unwrap();
        dump.event_log[0].client_id = Some("client-slot:1".into());
        assert!(validate_dump(&dump).is_err());
        let removal = studiofs_meta::MetaEvent::RemoveAttr { ino: 2 };
        dump.event_log[0].client_id = Some("client-slot:0".into());
        dump.event_log[0].event_type = removal.kind().into();
        dump.event_log[0].event_payload = studiofs_meta::events::encode_event(&removal).unwrap();
        assert!(validate_dump(&dump).is_err());
    }

    #[test]
    fn recovery_retained_receipts_reserve_referenced_namespaces() {
        use studiofs_meta::trash::{RetainedEntry, RetainedEntryState};
        for (inode, original_parent, parent) in [(5 << 39, 1, 1), (2, 5 << 39, 1), (2, 1, 5 << 39)]
        {
            let entry = RetainedEntry {
                version: 1,
                revision: 1,
                receipt: 3,
                inode,
                original_parent,
                original_name: b"file".to_vec(),
                deleted_at_unix_secs: 1,
                state: RetainedEntryState::Restored {
                    parent,
                    name: b"file".to_vec(),
                },
            };
            let event = studiofs_meta::MetaEvent::SetXattr {
                ino: entry.receipt,
                name: b"system.studiofs.retained.v1".to_vec(),
                value: serde_json::to_vec(&entry).unwrap(),
                flags: 0,
            };
            let mut tail = recovery_dump();
            tail.metadata_state_version = 2;
            let mut row = test_event(2);
            row.event_type = event.kind().into();
            row.event_payload = studiofs_meta::events::encode_event(&event).unwrap();
            tail.event_log.push(row);
            refresh_manifest(&mut tail);
            for mut dump in [tail, recovery_checkpoint(&[event])] {
                assert!(validate_dump(&dump).is_err());
                dump.counters[1].value = 7;
                validate_dump(&dump).unwrap();
            }
        }
    }

    #[test]
    fn recovery_counters_cover_tail_namespaces_and_client_slots() {
        let mut dump = recovery_dump();
        dump.metadata_state_version = 2;
        let mut row = test_event(2);
        let event = studiofs_meta::MetaEvent::RemoveAttr { ino: 5 << 39 };
        row.event_type = event.kind().to_owned();
        row.event_payload = studiofs_meta::events::encode_event(&event).unwrap();
        row.client_id = Some("client-slot:1".into());
        dump.event_log.push(row);
        refresh_manifest(&mut dump);
        assert!(validate_dump(&dump).is_err());
        dump.counters[1].value = 7;
        validate_dump(&dump).unwrap();
        dump.counters[0].value = 1;
        assert!(validate_dump(&dump).is_err());
    }

    #[test]
    fn valid_dump_passes_manifest_validation() {
        validate_dump(&test_dump()).expect("valid dump should pass manifest validation");
    }

    #[test]
    fn dump_validation_rejects_mixed_client_identities() {
        let mut dump = test_dump();
        let version = dump.metadata_state_checkpoint_version + 1;
        dump.metadata_state_version = version;
        let mut identified = test_event(version);
        identified.client_id = Some("writer".into());
        let mut anonymous = test_event(version);
        anonymous.client_id = None;
        dump.event_log = vec![identified, anonymous];
        refresh_manifest(&mut dump);
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("dump.json");
        write_dump_output(&input, &dump).unwrap();

        let error = load(&input, "invalid PostgreSQL DSN").unwrap_err();
        assert!(
            error.to_string().contains("mixed client identities"),
            "{error}"
        );
    }

    #[test]
    fn dump_validation_rejects_an_unsupported_event_before_restore() {
        let mut dump = test_dump();
        let version = dump.metadata_state_checkpoint_version + 1;
        dump.metadata_state_version = version;
        let mut event = test_event(version);
        event.event_payload[7] = 255;
        dump.event_log.push(event);
        assert!(matches!(
            validate_manifest(&dump, true),
            Err(DumpLoadError::Meta(MetaError::UpgradeRequired { .. }))
        ));
    }

    #[test]
    fn manifest_accepts_supported_versions_and_rejects_mismatched_bytes() {
        let mut dump = test_dump();
        validate_manifest(&dump, true).unwrap();
        let actual = dump.manifest.checkpoint;
        dump.manifest.checkpoint.format =
            studiofs_meta::version::BASELINE_SERVING_CHECKPOINT_FORMAT as i16;
        assert_ne!(dump.manifest.checkpoint, actual);
        assert!(
            validate_manifest(&dump, true)
                .unwrap_err()
                .to_string()
                .contains("does not match")
        );
        let mut dump = test_dump();
        dump.manifest.event_codec_revisions.insert(1);
        assert!(
            validate_manifest(&dump, true)
                .unwrap_err()
                .to_string()
                .contains("do not match")
        );
    }

    #[test]
    fn manifest_rejects_future_and_older_local_formats() {
        for revision in [
            LOCAL_METADATA_LAYOUT.min_supported - 1,
            LOCAL_METADATA_LAYOUT.current + 1,
        ] {
            let mut dump = test_dump();
            dump.manifest.source_local_redb_revision = revision;
            let error = validate_manifest(&dump, true).unwrap_err();
            assert!(error.to_string().contains(LOCAL_METADATA_LAYOUT.name));
        }
    }

    #[test]
    fn manifest_uses_required_capabilities_to_gate_restore() {
        let mut dump = test_dump();
        let cap = "event.required_future_capability";
        let requirements = &mut dump.manifest.volume_protocol.requirements;
        requirements.read.insert(cap.to_owned());
        requirements.features.insert(
            cap.to_owned(),
            studiofs_meta::volume_protocol::FeatureState::Required,
        );
        let error = validate_manifest(&dump, true).unwrap_err();
        assert!(matches!(
            error,
            DumpLoadError::Meta(MetaError::UpgradeRequired { .. })
        ));
        assert!(error.to_string().contains(cap));
    }

    #[test]
    fn manifest_refuses_newer_components_with_upgrade_instruction() {
        type Mutation = fn(&mut DumpManifest);
        let cases: [(&str, Mutation); 4] = [
            (SERVING_CHECKPOINT_FORMAT.name, |manifest| {
                manifest.checkpoint.format = SERVING_CHECKPOINT_FORMAT.current as i16 + 1;
            }),
            (SERVING_CHECKPOINT_SCHEMA.name, |manifest| {
                manifest.checkpoint.schema = SERVING_CHECKPOINT_SCHEMA.current as i16 + 1;
            }),
            (EVENT_CODEC_WIRE.name, |manifest| {
                let revision = u8::try_from(EVENT_CODEC_WIRE.current + 1).unwrap();
                manifest.event_codec_revisions.insert(revision);
            }),
            (LOCAL_METADATA_LAYOUT.name, |manifest| {
                manifest.source_local_redb_revision = LOCAL_METADATA_LAYOUT.current + 1;
            }),
        ];
        for (component, mutate) in cases {
            let mut dump = test_dump();
            mutate(&mut dump.manifest);
            let error = validate_manifest(&dump, true).unwrap_err();
            assert!(
                matches!(&error, DumpLoadError::ComponentNewer { identity, .. } if *identity == component),
                "{error:?}"
            );
            let message = error.to_string();
            assert!(message.contains(component), "{message}");
            assert!(message.contains("upgrade studiofs"), "{message}");
        }

        let mut dump = test_dump();
        dump.manifest
            .schema_revisions
            .insert("core".into(), i32::MAX);
        let error = validate_manifest(&dump, true).unwrap_err();
        assert!(
            matches!(
                error,
                DumpLoadError::Meta(MetaError::UpgradeRequired { .. })
            ),
            "{error:?}"
        );
        let message = error.to_string();
        assert!(message.contains("`core`"), "{message}");
        assert!(
            message.contains("install a newer StudioFS release"),
            "{message}"
        );
    }

    #[test]
    #[ignore = "requires the PostgreSQL test database"]
    fn dump_load_roundtrip_restores_the_published_baseline() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let dsn = test_pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required");
        let dsn = rt
            .block_on(ensure_studiofs_database(&dsn))
            .unwrap()
            .metadata_dsn;
        let source = crate::cli::pg_test_schema::PgTestSchema::new(&dsn).unwrap();
        let mut dump = test_dump();
        dump.metadata_state_snapshot = meta_baseline_fixture("serving-checkpoint.bin");
        dump.metadata_state_checkpoint_sha256 =
            Sha256::digest(&dump.metadata_state_snapshot).to_vec();
        dump.metadata_state_version = 3;
        dump.event_log = vec![test_event(2), test_event(3)];
        refresh_manifest(&mut dump);
        let source_vol = apply_dump(source.dsn(), &dump).unwrap();

        let captured =
            load_remote_dump(source.dsn(), source_vol, LOCAL_METADATA_LAYOUT.current).unwrap();
        validate_dump(&captured).unwrap();
        validate_manifest(&captured, true).unwrap();
        assert_eq!(captured.dump_version, DUMP_VERSION);
        assert_eq!(captured.manifest.checkpoint, dump.manifest.checkpoint);
        assert_eq!(
            captured.manifest.event_codec_revisions,
            dump.manifest.event_codec_revisions
        );
        assert!(captured.manifest.schema_revisions.contains_key("core"));
        assert_eq!(
            captured.metadata_state_snapshot,
            dump.metadata_state_snapshot
        );
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("dump.json");
        write_dump_output(&input, &captured).unwrap();

        let target = crate::cli::pg_test_schema::PgTestSchema::new(&dsn).unwrap();
        // Reserve volume ID 1 so load must rebind the restored FormatInfo to ID 2.
        rt.block_on(async {
            let (mut client, connection) = connect_studiofs_postgres(target.dsn()).await.unwrap();
            let task = tokio::spawn(connection);
            let tx = client.transaction().await.unwrap();
            ensure_registered_schema(&tx).await.unwrap();
            tx.query_one("SELECT nextval('volumes_vol_seq')", &[])
                .await
                .unwrap();
            // Statement triggers run in name order. Expire the stamped lease
            // after the fence accepts the first insert, before the next insert.
            tx.batch_execute(
                "CREATE FUNCTION test_expire_load_lease() RETURNS TRIGGER LANGUAGE plpgsql AS $$
                 BEGIN
                     UPDATE client_sessions SET lease_expires_at = clock_timestamp()
                     WHERE session_id = current_setting('studiofs.session_id');
                     RETURN NULL;
                 END $$;
                 CREATE TRIGGER zz_test_expire_load_lease AFTER INSERT ON event_log
                 FOR EACH STATEMENT EXECUTE FUNCTION test_expire_load_lease();",
            )
            .await
            .unwrap();
            tx.commit().await.unwrap();
            drop(client);
            task.await.unwrap().unwrap();
        });
        load(&input, target.dsn()).unwrap();
        // A compatible replacement clears and restores the existing replay tail.
        load(&input, target.dsn()).unwrap();

        let restored = load_remote_dump(target.dsn(), 2, LOCAL_METADATA_LAYOUT.current).unwrap();
        let format_info = decode_format_info(&restored.metadata_state_format_info).unwrap();
        assert_eq!(format_info.metadata.postgres.unwrap().volume_id, 2);
        assert_eq!(restored.metadata_state_publication_state, "published");
        assert_eq!(
            restored.metadata_state_snapshot,
            captured.metadata_state_snapshot
        );
        assert_eq!(restored.manifest.checkpoint, captured.manifest.checkpoint);
        assert_eq!(
            restored.manifest.volume_protocol,
            captured.manifest.volume_protocol
        );
        assert_eq!(
            (
                restored.metadata_state_checkpoint_version,
                restored.metadata_state_version
            ),
            (1, 3)
        );
        assert_eq!(restored.event_log.len(), 2);
        for (restored, captured) in restored.event_log.iter().zip(&captured.event_log) {
            assert_eq!(restored.event_payload, captured.event_payload);
        }
        assert_pg_crypto_key(&rt, target.dsn(), 2, format_info.encryption.active_key_id);
    }

    /// The load writes the crypto key row and active key that `init` writes.
    fn assert_pg_crypto_key(rt: &tokio::runtime::Runtime, dsn: &str, vol: i64, key_id: u32) {
        let (active, rows) = rt.block_on(async {
            let (client, connection) = connect_studiofs_postgres(dsn).await.unwrap();
            let task = tokio::spawn(connection);
            let row = client
                .query_one(
                    "SELECT v.active_crypto_key_id,                      (SELECT count(*) FROM volume_crypto_keys k                       WHERE k.vol = v.vol AND k.key_id = v.active_crypto_key_id)                      FROM volumes v WHERE v.vol = $1",
                    &[&vol],
                )
                .await
                .unwrap();
            drop(client);
            task.await.unwrap().unwrap();
            (row.get::<_, Option<i32>>(0), row.get::<_, i64>(1))
        });
        assert_eq!((active, rows), (Some(i32::try_from(key_id).unwrap()), 1));
    }

    #[test]
    #[ignore = "requires the PostgreSQL test database"]
    fn dump_refuses_a_volume_without_a_published_checkpoint() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let dsn = test_pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required");
        let dsn = rt
            .block_on(ensure_studiofs_database(&dsn))
            .unwrap()
            .metadata_dsn;
        let schema = crate::cli::pg_test_schema::PgTestSchema::new(&dsn).unwrap();
        let vol = apply_dump(schema.dsn(), &test_dump()).unwrap();
        rt.block_on(async {
            let (client, connection) = connect_studiofs_postgres(schema.dsn()).await.unwrap();
            let task = tokio::spawn(connection);
            client
                .execute(
                    "UPDATE metadata_state SET checkpoint_publication_state = 'pending' WHERE vol = $1",
                    &[&vol],
                )
                .await
                .unwrap();
            drop(client);
            task.await.unwrap().unwrap();
        });

        let error = load_remote_dump(schema.dsn(), vol, LOCAL_METADATA_LAYOUT.current).unwrap_err();
        assert!(
            matches!(
                &error,
                DumpLoadError::CheckpointNotPublished { volume, state }
                    if *volume == vol && state == "pending"
            ),
            "{error:?}"
        );
        assert!(error.to_string().contains("mount the volume"), "{error}");
    }

    #[test]
    #[ignore = "requires the PostgreSQL test database"]
    fn discovery_refuses_unsupported_replay_before_installing_local_metadata() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let dsn = test_pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required");
        let dsn = rt
            .block_on(ensure_studiofs_database(&dsn))
            .unwrap()
            .metadata_dsn;
        let schema = crate::cli::pg_test_schema::PgTestSchema::new(&dsn).unwrap();
        let mut dump = test_dump();
        dump.metadata_state_snapshot = meta_baseline_fixture("serving-checkpoint.bin");
        dump.metadata_state_checkpoint_sha256 =
            Sha256::digest(&dump.metadata_state_snapshot).to_vec();
        let vol = apply_dump(schema.dsn(), &dump).unwrap();
        let mut event = test_event(dump.metadata_state_checkpoint_version + 1);
        event.event_payload[7] = 255;
        rt.block_on(async {
            let (mut client, connection) = connect_studiofs_postgres(schema.dsn()).await.unwrap();
            let task = tokio::spawn(connection);
            let tx = client.transaction().await.unwrap();
            let session = studiofs_meta::pg_engine::PublicationSession::begin(&tx, vol)
                .await.unwrap();
            tx.execute(
                "UPDATE metadata_state SET version = $2 WHERE vol = $1",
                &[&vol, &event.batch_version],
            ).await.unwrap();
            tx.execute(
                "INSERT INTO event_log (vol, batch_version, event_type, event_payload) VALUES ($1, $2, $3, $4)",
                &[&vol, &event.batch_version, &event.event_type, &event.event_payload],
            ).await.unwrap();
            session.finish(&tx, vol).await.unwrap();
            tx.commit().await.unwrap();
            drop(client);
            task.await.unwrap().unwrap();
        });
        let directory = tempfile::tempdir().unwrap();
        let error = crate::cli::discovery::run(&dump.volume.name, schema.dsn(), directory.path())
            .unwrap_err();
        assert!(matches!(
            error,
            crate::cli::discovery::DiscoveryError::Meta(MetaError::UpgradeRequired { .. })
        ));
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
    }

    #[test]
    #[ignore = "requires the PostgreSQL test database"]
    fn replacement_load_refuses_missing_maintenance_capability() {
        use studiofs_meta::compat::ReasonCode;
        use studiofs_meta::volume_protocol::{FeatureState, ProtocolRejection};

        let rt = tokio::runtime::Runtime::new().unwrap();
        let dsn = test_pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required");
        let dsn = rt
            .block_on(ensure_studiofs_database(&dsn))
            .unwrap()
            .metadata_dsn;
        let schema = crate::cli::pg_test_schema::PgTestSchema::new(&dsn).unwrap();
        let mut dump = test_dump();
        dump.metadata_state_version = 2;
        dump.event_log.push(test_event(2));
        let capability = "maintenance.payload_gc.v3";
        let protocol = &mut dump.manifest.volume_protocol;
        protocol.epoch = 2;
        protocol.requirements.maintain.insert(capability.into());
        protocol
            .requirements
            .features
            .insert(capability.into(), FeatureState::Required);
        refresh_manifest(&mut dump);
        let volume = apply_dump(schema.dsn(), &dump).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("dump.json");
        write_dump_output(&input, &dump).unwrap();

        let result = load(&input, schema.dsn());
        assert!(
            matches!(
                &result,
                Err(DumpLoadError::Meta(MetaError::VolumeProtocolRejected(
                    ProtocolRejection::MaintenanceForbidden { reason, capability: required }
                ))) if *reason == ReasonCode::MaintenanceCapabilityMissing.as_str()
                    && required == capability
            ),
            "expected a typed maintenance refusal, got {result:?}"
        );
        let preserved =
            load_remote_dump(schema.dsn(), volume, LOCAL_METADATA_LAYOUT.current).unwrap();
        assert_eq!(preserved.event_log.len(), 1);
    }

    #[test]
    #[ignore = "requires the PostgreSQL test database"]
    fn failed_load_rolls_back_all_volume_metadata_and_allows_retry() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let dsn = test_pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required");
        let dsn = rt
            .block_on(ensure_studiofs_database(&dsn))
            .unwrap()
            .metadata_dsn;
        let schema = crate::cli::pg_test_schema::PgTestSchema::new(&dsn).unwrap();
        let mut dump = test_dump();
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("dump.json");
        dump.counters.extend(vec![
            DumpCounter {
                name: "duplicate".into(),
                value: 1
            };
            2
        ]);
        write_dump_output(&input, &dump).unwrap();
        assert!(
            matches!(load(&input, schema.dsn()), Err(DumpLoadError::PostgresOperation { operation, .. }) if operation == "insert counter 'duplicate'")
        );

        rt.block_on(async {
            let (client, connection) = connect_studiofs_postgres(schema.dsn()).await.unwrap();
            let task = tokio::spawn(connection);
            let row = client.query_one(
                "SELECT (SELECT count(*) FROM volumes), (SELECT count(*) FROM metadata_state), (SELECT count(*) FROM volume_protocol), (SELECT count(*) FROM counters)",
                &[],
            ).await.unwrap();
            for column in 0..4 {
                assert_eq!(row.get::<_, i64>(column), 0);
            }
            drop(client);
            task.await.unwrap().unwrap();
        });

        dump.counters.pop();
        write_dump_output(&input, &dump).unwrap();
        load(&input, schema.dsn()).unwrap();
    }

    #[test]
    fn dump_validation_rejects_missing_event_log_tail() {
        let mut dump = test_dump();
        dump.metadata_state_checkpoint_version = 100;
        dump.metadata_state_version = 101;

        let err = validate_dump(&dump).unwrap_err();
        assert_eq!(
            err.to_string(),
            "event log is missing tail batch 101 to reach metadata head 101"
        );

        assert!(matches!(
            err,
            DumpLoadError::Validation(DumpValidationError::MissingHeadTailBatch {
                expected_version: 101,
                head_version: 101,
            })
        ));
    }

    #[test]
    fn dump_validation_rejects_gap_between_event_log_batches() {
        let mut dump = test_dump();
        dump.metadata_state_checkpoint_version = 100;
        dump.metadata_state_version = 103;
        dump.event_log = vec![test_event(101), test_event(103)];

        let err = validate_dump(&dump).unwrap_err();

        assert!(matches!(
            err,
            DumpLoadError::Validation(DumpValidationError::MissingTailBatch {
                expected_version: 102,
                batch_version: 103,
            })
        ));
    }

    #[test]
    fn dump_validation_accepts_contiguous_event_log_batches() {
        let mut dump = test_dump();
        dump.metadata_state_checkpoint_version = 1;
        dump.metadata_state_version = 3;
        dump.event_log = vec![test_event(1), test_event(2), test_event(2), test_event(3)];

        validate_dump(&dump).expect("complete event batches should pass validation");
    }

    #[test]
    fn dump_validation_rejects_negative_metadata_versions() {
        for (checkpoint_version, head_version) in [(-1, 0), (0, -1)] {
            let mut dump = test_dump();
            dump.metadata_state_checkpoint_version = checkpoint_version;
            dump.metadata_state_version = head_version;

            let err = validate_dump(&dump).unwrap_err();

            assert!(matches!(
                err,
                DumpLoadError::Validation(DumpValidationError::NegativeMetadataVersions {
                    checkpoint_version: actual_checkpoint,
                    head_version: actual_head,
                }) if actual_checkpoint == checkpoint_version && actual_head == head_version
            ));
        }
    }

    #[test]
    fn dump_validation_rejects_checkpoint_ahead_of_metadata_head() {
        let mut dump = test_dump();
        dump.metadata_state_checkpoint_version = 105;
        dump.metadata_state_version = 100;

        let err = validate_dump(&dump).unwrap_err();

        assert!(matches!(
            err,
            DumpLoadError::Validation(DumpValidationError::CheckpointAheadOfHead {
                checkpoint_version: 105,
                head_version: 100,
            })
        ));
    }

    #[test]
    fn dump_validation_rejects_negative_event_batch_version() {
        let mut dump = test_dump();
        dump.metadata_state_checkpoint_version = 0;
        dump.metadata_state_version = 1;
        dump.event_log = vec![test_event(-1)];

        let err = validate_dump(&dump).unwrap_err();

        assert!(matches!(
            err,
            DumpLoadError::Validation(DumpValidationError::NegativeEventBatchVersion {
                batch_version: -1,
            })
        ));
    }

    #[test]
    fn dump_validation_rejects_unordered_event_batches() {
        let mut dump = test_dump();
        dump.metadata_state_checkpoint_version = 100;
        dump.metadata_state_version = 102;
        dump.event_log = vec![test_event(101), test_event(102), test_event(101)];

        let err = validate_dump(&dump).unwrap_err();

        assert!(matches!(
            err,
            DumpLoadError::Validation(DumpValidationError::UnorderedEventBatches {
                previous: 102,
                current: 101,
            })
        ));
    }

    #[test]
    fn dump_validation_rejects_event_batch_ahead_of_metadata_head() {
        let mut dump = test_dump();
        dump.metadata_state_checkpoint_version = 100;
        dump.metadata_state_version = 101;
        dump.event_log = vec![test_event(101), test_event(102)];

        let err = validate_dump(&dump).unwrap_err();

        assert!(matches!(
            err,
            DumpLoadError::Validation(DumpValidationError::BatchAheadOfHead {
                batch_version: 102,
                head_version: 101,
            })
        ));
    }

    #[test]
    fn dump_validation_accepts_max_version_when_tail_is_complete() {
        let mut complete_dump = test_dump();
        complete_dump.metadata_state_checkpoint_version = i64::MAX - 1;
        complete_dump.metadata_state_version = i64::MAX;
        complete_dump.event_log = vec![test_event(i64::MAX)];
        validate_dump(&complete_dump).expect("maximum batch version should validate");
    }

    #[test]
    fn dump_validation_rejects_missing_tail_at_max_version() {
        let mut incomplete_dump = test_dump();
        incomplete_dump.metadata_state_checkpoint_version = i64::MAX - 1;
        incomplete_dump.metadata_state_version = i64::MAX;
        let err = validate_dump(&incomplete_dump).unwrap_err();
        assert!(matches!(
            err,
            DumpLoadError::Validation(DumpValidationError::MissingHeadTailBatch {
                expected_version,
                head_version,
            }) if expected_version == i64::MAX && head_version == i64::MAX
        ));
    }

    fn test_pg_dsn() -> Option<String> {
        if let Ok(dsn) = std::env::var("STUDIOFS_TEST_PG_DSN")
            && !dsn.trim().is_empty()
        {
            return Some(dsn);
        }

        dotenvy::from_path_iter(studiofs_test_support::workspace_root().join(".env"))
            .ok()?
            .filter_map(Result::ok)
            .find_map(|(key, value)| (key == "STUDIOFS_TEST_PG_DSN").then_some(value))
    }

    // Keep this guard in the synchronous test scope; Drop calls `Runtime::block_on`.
    struct PgDumpTasks<'a> {
        runtime: &'a tokio::runtime::Runtime,
        connection_tasks:
            Vec<tokio::task::JoinHandle<std::result::Result<(), tokio_postgres::Error>>>,
        loader: Option<std::thread::JoinHandle<DumpLoadResult<MetadataDump>>>,
    }

    impl Drop for PgDumpTasks<'_> {
        fn drop(&mut self) {
            let connection_tasks = std::mem::take(&mut self.connection_tasks);
            if !connection_tasks.is_empty() {
                self.runtime.block_on(async move {
                    for task in &connection_tasks {
                        task.abort();
                    }
                    for task in connection_tasks {
                        let _ = task.await;
                    }
                });
            }
            if let Some(loader) = self.loader.take() {
                let _ = loader.join();
            }
        }
    }

    #[test]
    #[ignore = "requires the PostgreSQL test database"]
    fn dump_snapshot_preserves_tail_pruned_after_metadata_read() {
        use std::time::Duration;

        let runtime = tokio::runtime::Runtime::new().expect("build PostgreSQL test runtime");

        let raw_dsn = test_pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required");
        let metadata_dsn = runtime
            .block_on(ensure_studiofs_database(&raw_dsn))
            .expect("resolve PostgreSQL test database")
            .metadata_dsn;
        let schema = crate::cli::pg_test_schema::PgTestSchema::new(&metadata_dsn)
            .expect("create isolated PostgreSQL schema");
        let metadata_dsn = schema.dsn().to_owned();

        let id = uuid::Uuid::new_v4().to_string();
        let mut dump = test_dump();
        dump.volume.name = format!("counter-{id}");
        dump.volume.uuid = id;
        dump.metadata_state_checkpoint_version = 100;
        dump.metadata_state_version = 101;
        dump.counters.push(DumpCounter {
            name: "test-counter".to_string(),
            value: 11,
        });
        dump.event_log = vec![test_event(99), test_event(101)];
        let mut format_info =
            decode_format_info(&dump.metadata_state_format_info).expect("test format info");
        format_info.name.clone_from(&dump.volume.name);
        format_info.uuid.clone_from(&dump.volume.uuid);
        format_info.metadata.backend = studiofs_meta::MetadataBackend::Postgres;
        format_info.metadata.postgres = Some(studiofs_meta::PostgresConfig {
            url: "test-postgres-dsn".to_string(),
            volume_id: 1,
        });
        dump.metadata_state_format_info =
            serde_json::to_vec(&format_info).expect("serialize test format info");
        let volume_id = apply_dump(&metadata_dsn, &dump).expect("seed PostgreSQL test volume");
        let mut cleanup = PgDumpTasks {
            runtime: &runtime,
            connection_tasks: Vec::new(),
            loader: None,
        };

        runtime.block_on(async {
            let (mut client, connection) = connect_studiofs_postgres(&metadata_dsn)
                .await
                .expect("connect to PostgreSQL test database");
            cleanup.connection_tasks.push(tokio::spawn(connection));

            let (mut lock_client, lock_connection) = connect_studiofs_postgres(&metadata_dsn)
                .await
                .expect("connect to PostgreSQL lock session");
            cleanup
                .connection_tasks
                .push(tokio::spawn(lock_connection));
            let lock_tx = lock_client
                .transaction()
                .await
                .expect("begin PostgreSQL lock transaction");
            lock_tx
                .batch_execute("LOCK TABLE counters IN ACCESS EXCLUSIVE MODE")
                .await
                .expect("lock counters for deterministic dump pause");

            let loader_dsn = metadata_dsn.clone();
            cleanup.loader = Some(std::thread::spawn(move || {
                load_remote_dump(&loader_dsn, volume_id, LOCAL_METADATA_LAYOUT.min_supported)
            }));
            let wait_for_counter_query = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let waiting: bool = client
                        .query_one(
                            "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE relation = 'counters'::regclass AND mode = 'AccessShareLock' AND NOT granted)",
                            &[],
                        )
                        .await
                        .expect("inspect PostgreSQL dump query state")
                        .try_get(0)
                        .expect("decode PostgreSQL dump query state");
                    if waiting {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await;
            wait_for_counter_query.expect("dump did not reach its counters query");

            let newer_snapshot = vec![4, 5, 6];
            let newer_checksum = Sha256::digest(&newer_snapshot).to_vec();
            let prune_tx = client
                .transaction()
                .await
                .expect("begin checkpoint publication and prune transaction");
            prune_tx
                .execute(
                    "UPDATE metadata_state SET checkpoint_version = 101, snapshot = $2, checkpoint_sha256 = $3, checkpoint_generation = 2, event_log_prune_floor = 101 WHERE vol = $1",
                    &[&volume_id, &newer_snapshot, &newer_checksum],
                )
                .await
                .expect("publish test checkpoint");
            let pruned = prune_tx
                .execute(
                    "DELETE FROM event_log WHERE vol = $1 AND batch_version <= 101",
                    &[&volume_id],
                )
                .await
                .expect("prune test event tail");
            prune_tx
                .commit()
                .await
                .expect("commit checkpoint publication and prune");
            assert_eq!(pruned, 2);
            lock_tx.commit().await.expect("release counters table lock");

            let captured = cleanup
                .loader
                .take()
                .expect("dump loader thread should be running")
                .join()
                .expect("dump loader thread panicked")
                .expect("load remote dump");
            validate_dump(&captured).expect("captured dump should be valid");
            assert_eq!(captured.metadata_state_checkpoint_version, 100);
            assert_eq!(captured.metadata_state_version, 101);
            assert_eq!(captured.event_log.len(), 1);
            assert_eq!(captured.event_log[0].batch_version, 101);
        });
    }

    #[test]
    #[ignore = "requires the PostgreSQL test database"]
    fn load_seeds_trash_authority_and_rejects_existing_trash_rows() {
        use studiofs_meta::schema::ROOT_INO;
        use studiofs_meta::trash::{MetaVolumeSettings, RetainedEntry, VolumeSettings};
        use studiofs_meta::{MetaFormat, MetaFsOps, MetaInodes, RedbMetaEngine};

        let runtime = tokio::runtime::Runtime::new().expect("build PostgreSQL test runtime");
        let raw_dsn = test_pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required");
        let metadata_dsn = runtime
            .block_on(ensure_studiofs_database(&raw_dsn))
            .expect("resolve PostgreSQL test database")
            .metadata_dsn;
        let schema = crate::cli::pg_test_schema::PgTestSchema::new(&metadata_dsn)
            .expect("create isolated PostgreSQL schema");
        let metadata_dsn = schema.dsn();

        // Source state: a still-retained receipt and a restored (terminal) one
        // in the checkpoint, plus a receipt admitted in the post-checkpoint tail.
        let temp = studiofs_test_support::workspace_target_tempdir("load-trash-");
        let source = RedbMetaEngine::open(temp.path().join("source")).unwrap();
        source.init_root(0, 0).unwrap();
        source
            .set_format_info(&decode_format_info(&test_dump().metadata_state_format_info).unwrap())
            .unwrap();
        // Settle the TTL into base so the serving checkpoint carries it.
        let checkpoint_settings = source.compare_and_set_trash_days(0, 7).unwrap().unwrap();
        source
            .apply_replica_events_to_base(&[studiofs_meta::MetaEvent::SetVolumeSettings {
                settings: checkpoint_settings,
            }])
            .unwrap();
        let store = source
            .create_dir(ROOT_INO, b"private", 0, 0, 0o700)
            .unwrap();
        let mut receipts = Vec::new();
        for name in [&b"kept"[..], b"done", b"tail"] {
            source.create_dir(ROOT_INO, name, 0, 0, 0o700).unwrap();
        }
        for name in [&b"kept"[..], b"done"] {
            let receipt = source.next_inode().unwrap();
            source
                .retain_namespace_entry(ROOT_INO, name, store.ino, receipt)
                .unwrap();
            receipts.push(receipt);
        }
        source
            .create_dir(receipts[1], b"stage", 0, 0, 0o700)
            .unwrap();
        let data = studiofs_meta::MetaNamespace::lookup(&source, receipts[1], b"data").unwrap();
        let data_attr = source.get_attr(data.ino).unwrap();
        let fence = studiofs_meta::trash::RetainedSourceFence {
            ino: data.ino,
            ctime: data_attr.ctime,
            size: data_attr.size,
            content_epoch: data_attr.content_epoch,
        };
        source
            .restore_retained_entry(receipts[1], ROOT_INO, b"restored", b"stage", &[fence])
            .unwrap();
        let snapshot = source.export_serving_checkpoint_bytes().unwrap();
        let tail_start = source
            .get_counter(studiofs_meta::schema::counters::NEXT_EVENT_SEQ)
            .unwrap();
        let tail_receipt = source.next_inode().unwrap();
        source
            .retain_namespace_entry(ROOT_INO, b"tail", store.ino, tail_receipt)
            .unwrap();
        receipts.push(tail_receipt);
        let tail = source.read_events_range(tail_start, u64::MAX).unwrap();
        assert!(!tail.is_empty());

        let id = uuid::Uuid::new_v4().to_string();
        let mut dump = test_dump();
        dump.volume.name = format!("trash-load-{id}");
        dump.volume.uuid = id;
        let mut format_info = decode_format_info(&dump.metadata_state_format_info).unwrap();
        format_info.name.clone_from(&dump.volume.name);
        format_info.uuid.clone_from(&dump.volume.uuid);
        format_info.metadata.backend = studiofs_meta::MetadataBackend::Postgres;
        format_info.metadata.postgres = Some(studiofs_meta::PostgresConfig {
            url: "test-postgres-dsn".to_string(),
            volume_id: 1,
        });
        dump.metadata_state_format_info = serde_json::to_vec(&format_info).unwrap();
        dump.metadata_state_checkpoint_version = 1;
        dump.metadata_state_version = 2;
        dump.metadata_state_checkpoint_sha256 = Sha256::digest(&snapshot).to_vec();
        dump.metadata_state_snapshot = snapshot;
        dump.event_log = tail
            .iter()
            .map(|event| DumpEvent {
                batch_version: 2,
                event_type: event.kind().to_string(),
                event_payload: studiofs_meta::events::encode_event(event).unwrap(),
                client_id: None,
                client_timestamp: None,
            })
            .collect();
        validate_dump(&dump).expect("synthetic dump is valid");

        let volume_id = apply_dump(metadata_dsn, &dump).expect("load dump");
        let stored_settings = |volume_id: i64| {
            runtime.block_on(async {
                let (client, connection) = connect_studiofs_postgres(metadata_dsn).await.unwrap();
                let task = tokio::spawn(connection);
                let bytes: Option<Vec<u8>> = client
                    .query_one(
                        "SELECT volume_settings FROM metadata_state WHERE vol = $1",
                        &[&volume_id],
                    )
                    .await
                    .unwrap()
                    .get(0);
                task.abort();
                bytes.map(|bytes| serde_json::from_slice::<VolumeSettings>(&bytes).unwrap())
            })
        };
        assert_eq!(
            stored_settings(volume_id),
            Some(checkpoint_settings),
            "load must seed the trash-days CAS row from the checkpoint"
        );
        let seeded = runtime.block_on(async {
            let (client, connection) = connect_studiofs_postgres(metadata_dsn).await.unwrap();
            let task = tokio::spawn(connection);
            let rows = client
                .query(
                    "SELECT receipt, record FROM trash_entry_authority WHERE vol = $1 ORDER BY receipt",
                    &[&volume_id],
                )
                .await
                .unwrap();
            task.abort();
            rows.iter()
                .map(|row| {
                    let record: RetainedEntry =
                        serde_json::from_slice(&row.get::<_, Vec<u8>>(1)).unwrap();
                    (row.get::<_, i64>(0) as u64, record)
                })
                .collect::<Vec<_>>()
        });
        let expected = receipts
            .iter()
            .map(|receipt| (*receipt, source.retained_entry(*receipt).unwrap().unwrap()))
            .collect::<Vec<_>>();
        assert_eq!(seeded, expected, "load must seed the receipt authority");

        // Reloading would replace the projection and its terminal tombstones.
        let error = apply_dump(metadata_dsn, &dump).unwrap_err();
        assert!(
            matches!(
                &error,
                DumpLoadError::TargetHasTrashAuthorityState { tables }
                    if tables == &vec!["trash_entry_authority"]
            ),
            "{error}"
        );

        // A tag-19 tail disabling trash supersedes the checkpoint and keeps
        // the last positive TTL; the shared CAS continues from its revision.
        let disabled = source
            .compare_and_set_trash_days(checkpoint_settings.revision, 0)
            .unwrap()
            .unwrap();
        let disable_event = studiofs_meta::MetaEvent::SetVolumeSettings { settings: disabled };
        let id = uuid::Uuid::new_v4().to_string();
        dump.volume.name = format!("trash-load-{id}");
        dump.volume.uuid = id;
        format_info.name.clone_from(&dump.volume.name);
        format_info.uuid.clone_from(&dump.volume.uuid);
        dump.metadata_state_format_info = serde_json::to_vec(&format_info).unwrap();
        dump.metadata_state_version = 3;
        dump.event_log.push(DumpEvent {
            batch_version: 3,
            event_type: disable_event.kind().to_string(),
            event_payload: studiofs_meta::events::encode_event(&disable_event).unwrap(),
            client_id: None,
            client_timestamp: None,
        });
        validate_dump(&dump).expect("synthetic dump with settings tail is valid");
        let tail_volume_id = apply_dump(metadata_dsn, &dump).expect("load dump with settings");
        assert_eq!(stored_settings(tail_volume_id), Some(disabled));
        assert_eq!(disabled.trash.existing_entry_days(), 7);
        let next = runtime.block_on(async {
            let (mut client, connection) = connect_studiofs_postgres(metadata_dsn).await.unwrap();
            let task = tokio::spawn(connection);
            let next = studiofs_meta::pg_engine::set_shared_trash_days(
                &mut client,
                tail_volume_id,
                Some(disabled.revision),
                3,
                "load-test",
                0,
            )
            .await
            .unwrap();
            task.abort();
            next
        });
        let next = next.expect("CAS from the loaded revision is not stale");
        assert_eq!(next.revision, disabled.revision + 1);
        assert_eq!(next.trash.days(), 3);
    }

    #[test]
    fn dump_v6_writes_base64_and_names_its_source_backend() {
        let dump = test_dump();
        let json: serde_json::Value = serde_json::to_value(&dump).unwrap();
        assert_eq!(json["dump_version"], 6);
        assert_eq!(json["manifest"]["source_backend"], "postgres");
        let encoded = json["metadata_state_snapshot"]
            .as_str()
            .expect("base64 string");
        assert_eq!(encoded, "AAAAAAAA");

        let bytes = serde_json::to_vec(&dump).unwrap();
        let parsed = parse_dump(Path::new("dump.json"), &bytes).unwrap();
        assert_eq!(parsed.metadata_state_snapshot, dump.metadata_state_snapshot);
        assert_eq!(
            parsed.metadata_state_format_info,
            dump.metadata_state_format_info
        );
        validate_manifest(&parsed, true).unwrap();
    }

    #[test]
    fn dump_v5_with_byte_arrays_loads_as_a_postgres_dump() {
        let fixture = std::fs::read(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/dump-v5-0.2.5.json"),
        )
        .unwrap();
        let dump = parse_dump(Path::new("dump-v5.json"), &fixture).unwrap();
        assert_eq!(dump.dump_version, DUMP_V5);
        assert_eq!(dump.manifest.source_backend, None);
        assert_eq!(dump.source_backend().unwrap(), MetadataBackend::Postgres);
        validate_manifest(&dump, true).unwrap();
        validate_dump(&dump).unwrap();
    }

    #[test]
    fn manifest_source_backend_must_match_the_dump_version() {
        let mut dump = test_dump();
        for (version, backend) in [
            (DUMP_VERSION, None),
            (DUMP_VERSION, Some(MetadataBackend::RedbLocal)),
            (DUMP_V5, Some(MetadataBackend::Postgres)),
        ] {
            dump.dump_version = version;
            dump.manifest.source_backend = backend;
            assert!(
                dump.source_backend().is_err(),
                "{version} {backend:?} must be refused"
            );
        }
    }

    fn redis_layout_revisions() -> BTreeMap<String, i32> {
        studiofs_meta::redis_engine::keyspace::RedisLayoutComponent::ALL
            .iter()
            .map(|component| {
                (
                    component.as_str().to_owned(),
                    i32::try_from(component.expected_version()).unwrap(),
                )
            })
            .collect()
    }

    #[test]
    fn redis_dump_validates_against_the_redis_layout_registry() {
        let mut dump = test_dump();
        dump.manifest.source_backend = Some(MetadataBackend::RedisCompatible);
        // PostgreSQL migration names are not Redis layout components.
        assert!(validate_manifest(&dump, true).is_err());
        dump.manifest.schema_revisions = redis_layout_revisions();
        validate_manifest(&dump, true).unwrap();
    }

    #[test]
    fn load_rebinds_the_format_to_the_target_backend_in_both_directions() {
        let mut dump = test_dump();
        let original = decode_format_info(&dump.metadata_state_format_info).unwrap();

        rebind_dump_target(&mut dump, "rediss://cache:6380/0").unwrap();
        let redis = decode_format_info(&dump.metadata_state_format_info).unwrap();
        assert_eq!(redis.metadata.backend, MetadataBackend::RedisCompatible);
        assert!(redis.metadata.postgres.is_none());
        let binding = redis.metadata.redis.as_ref().unwrap();
        assert_eq!(binding.url, "rediss://cache:6380/0");
        assert_eq!(
            binding.key_prefix,
            studiofs_meta::redis_engine::keyspace::DEFAULT_REDIS_KEY_PREFIX
        );

        rebind_dump_target(&mut dump, "postgres://db/x").unwrap();
        let pg = decode_format_info(&dump.metadata_state_format_info).unwrap();
        assert_eq!(pg.metadata.backend, MetadataBackend::Postgres);
        assert!(pg.metadata.redis.is_none());
        assert_eq!(
            pg.metadata.postgres.as_ref().unwrap().url,
            "postgres://db/x"
        );

        for format in [&redis, &pg] {
            assert_eq!(format.uuid, original.uuid);
            assert_eq!(format.name, original.name);
            assert_eq!(format.block_size, original.block_size);
            assert_eq!(format.data_prefix, original.data_prefix);
            assert_eq!(format.bucket, original.bucket);
            assert_eq!(format.encryption, original.encryption);
        }
    }

    #[test]
    fn dump_refusals_explain_the_way_out() {
        let sessions = DumpLoadError::LiveClientSessions {
            volume: 3,
            count: 2,
        }
        .to_string();
        assert!(sessions.contains("unmount every client"), "{sessions}");
        let snapshots = DumpLoadError::SnapshotsPresent {
            volume: 3,
            count: 1,
        }
        .to_string();
        assert!(snapshots.contains("--allow-snapshots"), "{snapshots}");
        assert!(snapshots.contains("Janitor"), "{snapshots}");
    }

    #[test]
    fn dump_of_a_local_only_volume_is_refused_before_io() {
        use studiofs_meta::MetaFormat as _;

        let dir = tempfile::tempdir().expect("create temp dir");
        let meta = RedbMetaEngine::open(dir.path().join("local-vol.db")).expect("open redb");
        meta.init_root(0, 0).expect("init root inode");
        let mut format_info = decode_format_info(&test_dump().metadata_state_format_info).unwrap();
        format_info.name = "local-vol".to_owned();
        format_info.metadata = studiofs_meta::schema::MetadataConfig::default();
        meta.set_format_info(&format_info).expect("set format info");
        drop(meta);

        let error = dump("local-vol", dir.path(), &dir.path().join("out.json"), false)
            .expect_err("dump must refuse a volume without shared metadata");
        assert!(error.to_string().contains("no shared metadata"), "{error}");
        assert!(!dir.path().join("out.json").exists());
    }

    fn test_env(key: &str) -> Option<String> {
        if let Ok(value) = std::env::var(key)
            && !value.trim().is_empty()
        {
            return Some(value);
        }
        dotenvy::from_path_iter(studiofs_test_support::workspace_root().join(".env"))
            .ok()?
            .filter_map(Result::ok)
            .find_map(|(name, value)| (name == key).then_some(value))
    }

    async fn redis_admin(url: &str, prefix: &str) -> Box<dyn SharedMetadataAdminBackend> {
        Box::new(
            studiofs_meta::redis_engine::metadata_admin::RedisMetadataAdminBackend::connect(
                url, prefix,
            )
            .await
            .expect("connect the admin backend to the test Redis server"),
        )
    }

    /// Deletes every key under `<prefix>:`, so no test key outlives the run.
    async fn redis_hash_keys(url: &str, key: &str) -> std::collections::BTreeSet<String> {
        let client = redis::Client::open(url).expect("test Redis URL");
        let mut conn = client
            .get_multiplexed_async_connection()
            .await
            .expect("connect to the test Redis server");
        redis::cmd("HKEYS")
            .arg(key)
            .query_async(&mut conn)
            .await
            .expect("read test hash keys")
    }

    async fn delete_redis_prefix(url: &str, prefix: &str) {
        let client = redis::Client::open(url).expect("test Redis URL");
        let mut conn = client
            .get_multiplexed_async_connection()
            .await
            .expect("connect to the test Redis server for cleanup");
        let mut cursor: u64 = 0;
        loop {
            let (next, keys): (u64, Vec<String>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(format!("{prefix}:*"))
                .arg("COUNT")
                .arg(500)
                .query_async(&mut conn)
                .await
                .expect("scan test keys");
            if !keys.is_empty() {
                let _: usize = redis::cmd("UNLINK")
                    .arg(&keys)
                    .query_async(&mut conn)
                    .await
                    .expect("unlink test keys");
            }
            if next == 0 {
                return;
            }
            cursor = next;
        }
    }

    /// Dump content that must survive a move between backends.
    fn portable_content(dump: &MetadataDump) -> impl PartialEq + std::fmt::Debug {
        (
            (&dump.volume.name, &dump.volume.uuid, dump.volume.block_size),
            (
                dump.metadata_state_version,
                dump.metadata_state_checkpoint_version,
            ),
            &dump.metadata_state_snapshot,
            &dump.manifest.volume_protocol,
            dump.event_log
                .iter()
                .map(|event| {
                    (
                        event.batch_version,
                        event.event_type.clone(),
                        event.event_payload.clone(),
                    )
                })
                .collect::<Vec<_>>(),
        )
    }

    /// Loads `dump` the way `load` does, into a private Redis prefix, and
    /// dumps it back.
    fn redis_round_trip(
        rt: &tokio::runtime::Runtime,
        url: &str,
        prefix: &str,
        dump: &MetadataDump,
    ) -> (i64, MetadataDump) {
        let mut target = dump.clone();
        validate_manifest(&target, true).unwrap();
        validate_dump(&target).unwrap();
        rebind_dump_target(&mut target, url).unwrap();
        let volume = rt
            .block_on(async { restore_dump(redis_admin(url, prefix).await, &target).await })
            .unwrap();
        let exported = rt
            .block_on(async {
                export_dump(
                    redis_admin(url, prefix).await,
                    MetadataBackend::RedisCompatible,
                    volume,
                    LOCAL_METADATA_LAYOUT.current,
                    false,
                )
                .await
            })
            .unwrap();
        validate_dump(&exported).unwrap();
        validate_manifest(&exported, true).unwrap();
        assert_eq!(
            exported.manifest.source_backend,
            Some(MetadataBackend::RedisCompatible)
        );
        let format = decode_format_info(&exported.metadata_state_format_info).unwrap();
        let binding = format.metadata.redis.expect("redis binding");
        assert_eq!(
            (binding.volume_id, binding.key_prefix.as_str()),
            (volume, prefix)
        );
        assert!(format.metadata.postgres.is_none());
        (volume, exported)
    }

    #[test]
    #[ignore = "requires the PostgreSQL and Redis test services"]
    fn dump_moves_a_volume_from_postgres_to_redis_and_back() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let dsn = test_pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required");
        let url = test_env("STUDIOFS_TEST_REDIS_URL").expect("STUDIOFS_TEST_REDIS_URL is required");
        let dsn = rt
            .block_on(ensure_studiofs_database(&dsn))
            .unwrap()
            .metadata_dsn;
        let source = crate::cli::pg_test_schema::PgTestSchema::new(&dsn).unwrap();
        let mut seed = test_dump();
        seed.metadata_state_snapshot = meta_baseline_fixture("serving-checkpoint.bin");
        seed.metadata_state_checkpoint_sha256 =
            Sha256::digest(&seed.metadata_state_snapshot).to_vec();
        seed.metadata_state_version = 3;
        seed.event_log = vec![test_event(2), test_event(3)];
        // Redis keeps the block size only in the format; real volumes agree.
        seed.volume.block_size = i32::try_from(
            decode_format_info(&seed.metadata_state_format_info)
                .unwrap()
                .block_size,
        )
        .unwrap();
        refresh_manifest(&mut seed);
        let source_vol = apply_dump(source.dsn(), &seed).unwrap();
        let from_pg =
            load_remote_dump(source.dsn(), source_vol, LOCAL_METADATA_LAYOUT.current).unwrap();
        assert_eq!(
            from_pg.manifest.source_backend,
            Some(MetadataBackend::Postgres)
        );
        // Through the file format, as an operator would move it.
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("dump.json");
        write_dump_output(&file, &from_pg).unwrap();
        let from_file = parse_dump(&file, &std::fs::read(&file).unwrap()).unwrap();

        let prefix = format!("sfs:test:{}", uuid::Uuid::new_v4().simple());
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let (redis_vol, from_redis) = redis_round_trip(&rt, &url, &prefix, &from_file);
            assert_eq!(portable_content(&from_redis), portable_content(&from_pg));
            // The Janitor protects only objects in `snap:refcnt`; every object
            // the loaded head references must be there, with an open interval.
            let keys = studiofs_meta::redis_engine::keyspace::VolumeKeys::new(
                &studiofs_meta::redis_engine::keyspace::RedisKeyPrefix::new(prefix.clone())
                    .unwrap(),
                redis_vol,
            )
            .unwrap();
            let refcnt = rt.block_on(redis_hash_keys(&url, &keys.snap_refcnt));
            let open = rt.block_on(redis_hash_keys(&url, &keys.snap_reach_open));
            assert!(!refcnt.is_empty(), "the loaded objects must be referenced");
            assert_eq!(refcnt, open);
            // The volume now exists in the target; a second load must not touch it.
            let mut again = from_file.clone();
            rebind_dump_target(&mut again, &url).unwrap();
            let refused =
                rt.block_on(async { restore_dump(redis_admin(&url, &prefix).await, &again).await });
            assert!(
                refused.is_err(),
                "a load over an existing volume must be refused"
            );

            let target = crate::cli::pg_test_schema::PgTestSchema::new(&dsn).unwrap();
            let mut back = from_redis.clone();
            validate_manifest(&back, true).unwrap();
            rebind_dump_target(&mut back, target.dsn()).unwrap();
            let pg_vol = apply_dump(target.dsn(), &back).unwrap();
            let restored =
                load_remote_dump(target.dsn(), pg_vol, LOCAL_METADATA_LAYOUT.current).unwrap();
            assert_eq!(portable_content(&restored), portable_content(&from_pg));
            let format = decode_format_info(&restored.metadata_state_format_info).unwrap();
            assert_eq!(format.metadata.postgres.unwrap().volume_id, pg_vol);
            assert!(format.metadata.redis.is_none());
            assert_pg_crypto_key(&rt, target.dsn(), pg_vol, format.encryption.active_key_id);
        }));
        rt.block_on(delete_redis_prefix(&url, &prefix));
        if let Err(panic) = outcome {
            std::panic::resume_unwind(panic);
        }
    }

    #[test]
    #[ignore = "requires the Redis test service"]
    fn dump_v5_fixture_loads_into_redis() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let url = test_env("STUDIOFS_TEST_REDIS_URL").expect("STUDIOFS_TEST_REDIS_URL is required");
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/dump-v5-0.2.5.json");
        let v5 = parse_dump(&path, &std::fs::read(&path).unwrap()).unwrap();

        let prefix = format!("sfs:test:{}", uuid::Uuid::new_v4().simple());
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let (_, from_redis) = redis_round_trip(&rt, &url, &prefix, &v5);
            assert_eq!(from_redis.dump_version, DUMP_VERSION);
            assert_eq!(portable_content(&from_redis), portable_content(&v5));
        }));
        rt.block_on(delete_redis_prefix(&url, &prefix));
        if let Err(panic) = outcome {
            std::panic::resume_unwind(panic);
        }
    }
}
