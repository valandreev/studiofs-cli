use super::client_sessions::{StampError, stamp_publication_session};
use super::*;
use crate::MetaEvent;
use crate::shared_metadata::lifecycle::volume_settings::{
    ResolvedSharedVolumeRef, SharedVolumeAdminBackend, VolumeSettingsCasEvaluation,
    VolumeSettingsChange, apply_shared_s3_settings_patch, evaluate_volume_settings_cas,
};
use crate::shared_metadata::{
    PublicationFence, RedactedBackendMessage, RemoteCallContext, SharedMetadataError,
    SharedMetadataFuture, SharedS3SettingsPatch, VolumeSettingsCasOutcome,
};
use crate::trash::{MetaVolumeSettings, VolumeSettings};
use crate::volume_protocol::VolumeProtocol;

#[derive(Default)]
/// Optional mutable S3 and trash values applied in one shared metadata transaction.
pub struct S3VolumeSettingsUpdate<'a> {
    /// Replacement S3 endpoint.
    pub endpoint: Option<&'a str>,
    /// Replacement object-storage bucket.
    pub bucket: Option<&'a str>,
    /// Replacement S3 access key.
    pub access_key: Option<&'a str>,
    /// Replacement S3 secret key.
    pub secret_key: Option<&'a str>,
    /// Replacement S3 region.
    pub region: Option<&'a str>,
    /// Replacement trash retention in whole days.
    pub trash_days: Option<u32>,
}

impl crate::trash::MetaRetainedStore for PgMetaEngine {
    fn protect_retained_file_payload(
        &self,
        receipt: Ino,
        source: crate::trash::RetainedSourceFence,
        stage: &[u8],
    ) -> MetaResult<InodeAttr> {
        self.mutate(|local| local.protect_retained_file_payload(receipt, source, stage))
    }
    fn retained_entry(&self, receipt: Ino) -> MetaResult<Option<crate::trash::RetainedEntry>> {
        self.local.retained_entry(receipt)
    }
    fn retain_namespace_entry(
        &self,
        parent: Ino,
        name: &[u8],
        store: Ino,
        receipt: Ino,
    ) -> MetaResult<crate::trash::RetainedEntry> {
        self.mutate(|local| local.retain_namespace_entry(parent, name, store, receipt))
    }
    fn restore_retained_entry(
        &self,
        receipt: Ino,
        parent: Ino,
        name: &[u8],
        stage: &[u8],
        sources: &[crate::trash::RetainedSourceFence],
    ) -> MetaResult<crate::trash::RetainedRestoreResult> {
        self.mutate(|local| local.restore_retained_entry(receipt, parent, name, stage, sources))
    }
    fn request_retained_purge(
        &self,
        receipt: Ino,
        reason: crate::trash::RetainedPurgeReason,
    ) -> MetaResult<crate::trash::RetainedEntry> {
        self.mutate(|local| local.request_retained_purge(receipt, reason))
    }
    fn purge_retained_child(
        &self,
        receipt: Ino,
        parent_source_ino: Ino,
        name: &[u8],
        expected_ino: Ino,
        is_dir: bool,
    ) -> MetaResult<crate::trash::RetainedChildPurgeOutcome> {
        self.mutate(|local| {
            local.purge_retained_child(receipt, parent_source_ino, name, expected_ino, is_dir)
        })
    }
}

impl MetaVolumeSettings for PgMetaEngine {
    fn volume_settings(&self) -> MetaResult<VolumeSettings> {
        self.local.volume_settings()
    }

    fn compare_and_set_trash_days(
        &self,
        expected_revision: u64,
        days: u32,
    ) -> MetaResult<Option<VolumeSettings>> {
        self.change_mounted_settings(expected_revision, move |settings| {
            settings.trash.set_days(days)
        })
    }

    fn compare_and_set_logical_quota_bytes(
        &self,
        expected_revision: u64,
        bytes: Option<u64>,
    ) -> MetaResult<Option<VolumeSettings>> {
        self.change_mounted_settings(expected_revision, move |settings| {
            settings.logical_quota_bytes = bytes
        })
    }

    fn compare_and_set_compression(
        &self,
        expected_revision: u64,
        compression: crate::trash::CompressionPolicy,
    ) -> MetaResult<Option<VolumeSettings>> {
        self.change_mounted_settings(expected_revision, move |settings| {
            settings.compression = compression
        })
    }
}

impl PgMetaEngine {
    fn change_mounted_settings(
        &self,
        expected_revision: u64,
        mut update: impl FnOnce(&mut VolumeSettings) + Send + 'static,
    ) -> MetaResult<Option<VolumeSettings>> {
        self.ensure_remote_format_validated()?;
        let mut session = self.acquire_publication_session()?;
        let client_id = self.current_client_id()?;
        let mut attempt = 0_u8;
        let accepted = loop {
            let pool = self.command_pool.clone();
            let timeout = self.command_timeout;
            let volume = self.volume_id;
            let current_client_id = client_id.clone();
            let now_ms = Self::now_millis();
            let current_session = session.clone();
            let current_update = update;
            let outcome = self.run_async(async move {
                Self::with_postgres_client_timeout(
                    pool,
                    timeout,
                    "update volume settings",
                    move |client| {
                        Box::pin(async move {
                            let tx = client.transaction().await.map_err(|error| {
                                Self::classify_pg_error("begin volume settings", error)
                            })?;
                            match current_session.stamp_checked(&tx, volume).await {
                                Ok(()) => {}
                                Err(
                                    error @ (super::client_sessions::StampError::SessionInactive
                                    | super::client_sessions::StampError::PolicyStale {
                                        ..
                                    }),
                                ) => {
                                    tx.rollback().await.map_err(|error| {
                                        Self::classify_pg_error(
                                            "rollback stale volume settings publication",
                                            error,
                                        )
                                    })?;
                                    return Ok(Err((error, current_update)));
                                }
                                Err(super::client_sessions::StampError::Other(error)) => {
                                    return Err(error);
                                }
                            }
                            let outcome = update_volume_settings_in_tx(
                                &tx,
                                current_session.protocol(),
                                volume,
                                Some(expected_revision),
                                &current_client_id,
                                now_ms,
                                current_update,
                            )
                            .await;
                            if matches!(outcome, Ok(None)) {
                                tx.rollback().await.map_err(|error| {
                                    Self::classify_pg_error(
                                        "rollback stale volume settings revision",
                                        error,
                                    )
                                })?;
                                return Ok(Ok(Ok(None)));
                            }
                            super::runtime::finish_pooled_transaction(
                                tx,
                                outcome,
                                |error| {
                                    super::volume_protocol::is_volume_read_policy_rejection(error)
                                        || matches!(error, MetaError::Storage(message) if message == MISSING_VOLUME_SETTINGS_ROW)
                                },
                                |error| Self::classify_pg_error("finish volume settings", error),
                            )
                            .await
                            .map(Ok)
                        })
                    },
                )
                .await
            });
            match outcome {
                Ok(Ok(accepted)) => break accepted?,
                Ok(Err((stamp_error, returned_update))) => {
                    if attempt == 0 {
                        attempt += 1;
                        update = returned_update;
                        session = self.force_refresh_publication_session(&session)?;
                        continue;
                    }
                    return Err(stamp_error.into_meta_error());
                }
                Err(error) => return Err(error),
            }
        };
        if let Some(settings) = accepted {
            let events = [MetaEvent::SetVolumeSettings { settings }];
            self.local.apply_replica_events_to_base(&events)?;
            self.local.apply_replica_serving_state(&events)?;
        }
        Ok(accepted)
    }
}

/// Update the shared compression policy and publish its settings revision atomically.
pub async fn set_shared_compression(
    client: &mut tokio_postgres::Client,
    volume: i64,
    expected_revision: Option<u64>,
    compression: crate::trash::CompressionPolicy,
    client_id: &str,
    now_ms: i64,
) -> MetaResult<Option<VolumeSettings>> {
    update_volume_settings(
        client,
        volume,
        expected_revision,
        client_id,
        now_ms,
        |settings| settings.compression = compression,
    )
    .await
}

/// Apply the initial shared settings for a newly initialized volume in one transaction.
pub async fn set_shared_initial_volume_settings(
    client: &mut tokio_postgres::Client,
    volume: i64,
    compression: crate::trash::CompressionPolicy,
    trash_days: u32,
    client_id: &str,
    now_ms: i64,
) -> MetaResult<Option<VolumeSettings>> {
    update_volume_settings(client, volume, Some(0), client_id, now_ms, |settings| {
        settings.compression = compression;
        if trash_days > 0 {
            settings.trash.set_days(trash_days);
        }
    })
    .await
}

/// Update the shared logical byte limit and publish its settings revision atomically.
pub async fn set_shared_logical_quota_bytes(
    client: &mut tokio_postgres::Client,
    volume: i64,
    expected_revision: Option<u64>,
    bytes: Option<u64>,
    client_id: &str,
    now_ms: i64,
) -> MetaResult<Option<VolumeSettings>> {
    update_volume_settings(
        client,
        volume,
        expected_revision,
        client_id,
        now_ms,
        |settings| settings.logical_quota_bytes = bytes,
    )
    .await
}

/// Authoritative online trash-days update, shared by mounted engines and CLI.
/// `expected_revision` None updates whatever revision holds the row lock;
/// `Some` is a compare-and-set returning `None` when stale. Peers converge
/// through the ordered tag-19 event inserted in the same transaction.
pub async fn set_shared_trash_days(
    client: &mut tokio_postgres::Client,
    volume: i64,
    expected_revision: Option<u64>,
    days: u32,
    client_id: &str,
    now_ms: i64,
) -> MetaResult<Option<VolumeSettings>> {
    update_volume_settings(
        client,
        volume,
        expected_revision,
        client_id,
        now_ms,
        |settings| settings.trash.set_days(days),
    )
    .await
}

async fn update_volume_settings(
    client: &mut tokio_postgres::Client,
    volume: i64,
    expected_revision: Option<u64>,
    client_id: &str,
    now_ms: i64,
    update: impl FnOnce(&mut VolumeSettings),
) -> MetaResult<Option<VolumeSettings>> {
    match update_volume_settings_with_session(
        client,
        volume,
        expected_revision,
        client_id,
        now_ms,
        None,
        update,
    )
    .await
    .map_err(StampError::into_meta_error)?
    {
        VolumeSettingsCasOutcome::Applied { settings, .. } => Ok(Some(settings)),
        VolumeSettingsCasOutcome::RevisionConflict { .. } => Ok(None),
    }
}

const MISSING_VOLUME_SETTINGS_ROW: &str =
    "lock volume settings: query returned an unexpected number of rows";

pub(super) async fn compare_and_set_volume_settings_with_client(
    client: &mut tokio_postgres::Client,
    volume: i64,
    expected_revision: u64,
    next_settings: VolumeSettings,
    client_id: &str,
    now_ms: i64,
    fence: &PublicationFence,
) -> Result<VolumeSettingsCasOutcome, StampError> {
    update_volume_settings_with_session(
        client,
        volume,
        Some(expected_revision),
        client_id,
        now_ms,
        Some(fence),
        |settings| {
            let revision = settings.revision;
            *settings = next_settings;
            settings.revision = revision;
        },
    )
    .await
}

async fn update_volume_settings_with_session(
    client: &mut tokio_postgres::Client,
    volume: i64,
    expected_revision: Option<u64>,
    client_id: &str,
    now_ms: i64,
    fence: Option<&PublicationFence>,
    update: impl FnOnce(&mut VolumeSettings),
) -> Result<VolumeSettingsCasOutcome, StampError> {
    let tx = client
        .transaction()
        .await
        .map_err(|error| PgMetaEngine::classify_pg_error("begin volume settings", error))?;
    let session = SettingsPublication::begin(&tx, volume, fence).await?;
    let outcome = update_volume_settings_in_tx_detailed(
        &tx,
        session.protocol(),
        volume,
        expected_revision,
        client_id,
        now_ms,
        update,
    )
    .await?;
    match &outcome {
        VolumeSettingsCasOutcome::Applied { .. } => {
            session.finish(&tx, volume).await?;
            tx.commit().await.map_err(|error| {
                PgMetaEngine::classify_pg_error("commit volume settings", error)
            })?;
        }
        VolumeSettingsCasOutcome::RevisionConflict { .. } => {
            tx.rollback().await.map_err(|error| {
                PgMetaEngine::classify_pg_error("rollback stale volume settings revision", error)
            })?;
        }
    }
    Ok(outcome)
}

enum SettingsPublication {
    ShortLived(PublicationSession),
    Fenced(VolumeProtocol),
}

impl SettingsPublication {
    async fn begin(
        tx: &tokio_postgres::Transaction<'_>,
        volume: i64,
        fence: Option<&PublicationFence>,
    ) -> Result<Self, StampError> {
        let Some(fence) = fence else {
            return Ok(Self::ShortLived(
                PublicationSession::begin(tx, volume).await?,
            ));
        };
        let epoch = i64::try_from(fence.policy_epoch)
            .map_err(|_| MetaError::Storage("policy epoch exceeds BIGINT".into()))?;
        stamp_publication_session(
            tx,
            volume,
            &fence.session_id.to_string(),
            &fence.session_owner,
            fence.session_fencing_token,
            epoch,
        )
        .await?;

        // Lock the publication gates after pinning the session. Recheck the
        // epoch after any wait for a concurrent policy activation, including
        // S3-only changes that do not bump the event-log head.
        let row = tx
            .query_opt(
                "SELECT metadata_format_version, write_requirement, publication_epoch FROM metadata_state WHERE vol=$1 FOR UPDATE",
                &[&volume],
            )
            .await
            .map_err(|error| PgMetaEngine::classify_pg_error("lock settings publication gates", error))?
            .ok_or_else(|| MetaError::Storage(MISSING_VOLUME_SETTINGS_ROW.into()))?;
        let format: Option<i16> = row.get(0);
        crate::check_pg_volume_format(format)?;
        if let Some(found) = format.and_then(|value| u16::try_from(value).ok())
            && found != fence.expected_format_version
        {
            return Err(MetaError::UnsupportedFormatVersion {
                found,
                expected: fence.expected_format_version,
            }
            .into());
        }
        let write_requirement: i16 = row.get(1);
        let found = u16::try_from(write_requirement)
            .map_err(|_| MetaError::Storage("shared write requirement is negative".into()))?;
        if found > fence.write_requirement {
            return Err(MetaError::UpgradeRequired {
                reason: crate::engine::UpgradeRequiredReason::WriteRequirementNewer {
                    found,
                    supported: fence.write_requirement,
                },
            }
            .into());
        }
        let found: i64 = row.get(2);
        if found != epoch {
            return Err(StampError::PolicyStale {
                expected: epoch,
                found,
            });
        }
        let (policy, _) = super::volume_protocol::read_volume_policy_and_head(tx, volume).await?;
        client_sessions::evaluate_protocol_for_role(&policy, client_sessions::SessionRole::Mount)?;
        Ok(Self::Fenced(policy))
    }

    fn protocol(&self) -> &VolumeProtocol {
        match self {
            Self::ShortLived(session) => session.protocol(),
            Self::Fenced(policy) => policy,
        }
    }

    async fn finish(self, tx: &tokio_postgres::Transaction<'_>, volume: i64) -> MetaResult<()> {
        if let Self::ShortLived(session) = self {
            session.finish(tx, volume).await?;
        }
        Ok(())
    }
}

async fn update_volume_settings_in_tx(
    tx: &tokio_postgres::Transaction<'_>,
    protocol: &crate::volume_protocol::VolumeProtocol,
    volume: i64,
    expected_revision: Option<u64>,
    client_id: &str,
    now_ms: i64,
    update: impl FnOnce(&mut VolumeSettings),
) -> MetaResult<Option<VolumeSettings>> {
    match update_volume_settings_in_tx_detailed(
        tx,
        protocol,
        volume,
        expected_revision,
        client_id,
        now_ms,
        update,
    )
    .await?
    {
        VolumeSettingsCasOutcome::Applied { settings, .. } => Ok(Some(settings)),
        VolumeSettingsCasOutcome::RevisionConflict { .. } => Ok(None),
    }
}

async fn update_volume_settings_in_tx_detailed(
    tx: &tokio_postgres::Transaction<'_>,
    protocol: &crate::volume_protocol::VolumeProtocol,
    volume: i64,
    expected_revision: Option<u64>,
    client_id: &str,
    now_ms: i64,
    update: impl FnOnce(&mut VolumeSettings),
) -> MetaResult<VolumeSettingsCasOutcome> {
    let row = tx
        .query_opt(
            "SELECT metadata_format_version, volume_settings FROM metadata_state WHERE vol=$1 FOR UPDATE",
            &[&volume],
        )
        .await
        .map_err(|error| PgMetaEngine::classify_pg_error("lock volume settings", error))?
        .ok_or_else(|| MetaError::Storage(MISSING_VOLUME_SETTINGS_ROW.to_string()))?;
    crate::check_pg_volume_format(
        row.try_get(0)
            .map_err(|error| PgMetaEngine::classify_pg_error("lock volume settings", error))?,
    )?;
    let bytes: Option<Vec<u8>> = row
        .try_get(1)
        .map_err(|error| PgMetaEngine::classify_pg_error("lock volume settings", error))?;
    let current = bytes
        .as_deref()
        .map(VolumeSettings::decode_json)
        .transpose()?
        .unwrap_or_default();
    let mut change_target = current;
    update(&mut change_target);
    let VolumeSettingsCasEvaluation::Ready {
        settings,
        event,
        encoded_payload: payload,
        settings_json: bytes,
    } = evaluate_volume_settings_cas(
        current,
        expected_revision,
        VolumeSettingsChange::Replace(change_target),
        protocol,
    )?
    else {
        return Ok(VolumeSettingsCasOutcome::RevisionConflict { current });
    };
    let payload_bytes = i64::try_from(payload.len())
        .map_err(|_| MetaError::Storage("volume settings payload too large".into()))?;
    let format = i16::try_from(crate::version::SHARED_VOLUME_FORMAT.current)
        .map_err(|_| MetaError::Storage("metadata format exceeds SMALLINT".into()))?;
    let row = tx
        .query_opt(
            sql::BUMP_METADATA_VERSION,
            &[
                &volume,
                &format,
                &payload_bytes,
                &super::volume_protocol::PUBLICATION_WRITE_REQUIREMENT,
            ],
        )
        .await
        .map_err(|error| PgMetaEngine::classify_pg_error("order volume settings", error))?;
    let Some(row) = row else {
        return Err(super::volume_protocol::refused_publication(tx, volume).await);
    };
    let version: i64 = row.get(0);
    tx.execute(
        sql::INSERT_EVENT_LOG_BATCH,
        &[
            &volume,
            &version,
            &client_id,
            &now_ms,
            &vec![event.kind()],
            &vec![payload],
        ],
    )
    .await
    .map_err(|error| PgMetaEngine::classify_pg_error("publish volume settings", error))?;
    tx.execute(
        "UPDATE metadata_state SET volume_settings=$2 WHERE vol=$1",
        &[&volume, &bytes],
    )
    .await
    .map_err(|error| PgMetaEngine::classify_pg_error("store volume settings", error))?;
    tx.execute(
        "SELECT pg_notify($1, $2)",
        &[
            &PgMetaEngine::metadata_notify_channel(volume),
            &version.to_string(),
        ],
    )
    .await
    .map_err(|error| PgMetaEngine::classify_pg_error("notify volume settings", error))?;
    Ok(VolumeSettingsCasOutcome::Applied {
        settings,
        batch_version: version,
    })
}

/// Atomically updates mutable object-store settings and, when requested, trash
/// retention. Immutable volume identity and encryption fields come from the
/// locked shared FormatInfo and are never supplied by the caller.
pub async fn update_shared_s3_settings(
    client: &mut tokio_postgres::Client,
    volume: i64,
    expected_uuid: &str,
    update: S3VolumeSettingsUpdate<'_>,
    client_id: &str,
    now_ms: i64,
) -> MetaResult<crate::FormatInfo> {
    update_shared_s3_settings_with_fence(
        client,
        volume,
        expected_uuid,
        update,
        client_id,
        now_ms,
        None,
    )
    .await
    .map_err(StampError::into_meta_error)
}

pub(super) async fn update_shared_s3_settings_with_fence(
    client: &mut tokio_postgres::Client,
    volume: i64,
    expected_uuid: &str,
    update: S3VolumeSettingsUpdate<'_>,
    client_id: &str,
    now_ms: i64,
    fence: Option<&PublicationFence>,
) -> Result<crate::FormatInfo, StampError> {
    let tx = client
        .transaction()
        .await
        .map_err(|error| PgMetaEngine::classify_pg_error("begin shared volume update", error))?;
    let session = SettingsPublication::begin(&tx, volume, fence).await?;
    let row = tx
        .query_one(
            "SELECT ms.metadata_format_version, ms.format_info, v.uuid FROM metadata_state ms JOIN volumes v ON v.vol=ms.vol WHERE ms.vol=$1 FOR UPDATE OF ms",
            &[&volume],
        )
        .await
        .map_err(|error| PgMetaEngine::classify_pg_error("lock shared volume update", error))?;
    crate::check_pg_volume_format(row.get(0))?;
    let uuid: String = row.get(2);
    let current: Vec<u8> = row.get(1);
    let current_format = crate::decode_format_info(&current)?;
    let patch = SharedS3SettingsPatch {
        endpoint: update.endpoint.map(ToOwned::to_owned),
        bucket: update.bucket.map(ToOwned::to_owned),
        access_key: update.access_key.map(ToOwned::to_owned),
        secret_key: update.secret_key.map(ToOwned::to_owned),
        region: update.region.map(ToOwned::to_owned),
        trash_days: update.trash_days,
    };
    let format = apply_shared_s3_settings_patch(&current_format, &uuid, expected_uuid, &patch)?;
    let format_bytes =
        serde_json::to_vec(&format).map_err(|error| MetaError::Serialization(error.to_string()))?;
    tx.execute(
        "UPDATE metadata_state SET format_info=$2 WHERE vol=$1",
        &[&volume, &format_bytes],
    )
    .await
    .map_err(|error| PgMetaEngine::classify_pg_error("store shared S3 settings", error))?;
    if let Some(days) = update.trash_days {
        update_volume_settings_in_tx(
            &tx,
            session.protocol(),
            volume,
            None,
            client_id,
            now_ms,
            |settings| settings.trash.set_days(days),
        )
        .await?
        .ok_or_else(|| MetaError::Storage("shared trash settings update was rejected".into()))?;
    }
    session.finish(&tx, volume).await?;
    tx.commit()
        .await
        .map_err(|error| PgMetaEngine::classify_pg_error("commit shared volume update", error))?;
    Ok(format)
}

/// PostgreSQL adapter implementing [`SharedVolumeAdminBackend`] for CLI
/// `volume-settings` and `umeta` commands without leaking SQL or `tokio_postgres`
/// into `crates/studiofs`.
pub(crate) struct PgVolumeAdminBackend {
    dsn: String,
}

impl PgVolumeAdminBackend {
    pub(crate) fn new(dsn: String) -> Self {
        Self { dsn }
    }

    async fn run_with_client<T, F>(
        &self,
        operation: &'static str,
        ctx: &RemoteCallContext,
        f: F,
    ) -> crate::shared_metadata::SharedMetadataResult<T>
    where
        F: for<'a> FnOnce(
            &'a mut tokio_postgres::Client,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = MetaResult<T>> + Send + 'a>,
        >,
    {
        ctx.check(operation)?;
        let Some(remaining) = ctx.remaining() else {
            return Err(SharedMetadataError::DeadlineExceeded {
                operation,
                detail: RedactedBackendMessage::new("operation deadline elapsed"),
            });
        };
        let dsn = self.dsn.clone();
        let fut = async move {
            let (mut client, connection) =
                crate::connect_studiofs_postgres(&dsn)
                    .await
                    .map_err(|error| SharedMetadataError::Unavailable {
                        operation,
                        detail: RedactedBackendMessage::new(error.to_string()),
                    })?;
            let conn_task = tokio::spawn(async move {
                let _ = connection.await;
            });
            let result = f(&mut client).await;
            conn_task.abort();
            let _ = conn_task.await;
            result.map_err(|error| super::shared_adapter::meta_error_to_shared(operation, error))
        };
        tokio::select! {
            biased;
            () = ctx.cancel.cancelled() => Err(SharedMetadataError::Cancelled {
                operation,
                cause: ctx.cancel_cause,
            }),
            () = tokio::time::sleep(remaining) => Err(SharedMetadataError::DeadlineExceeded {
                operation,
                detail: RedactedBackendMessage::new("operation deadline elapsed"),
            }),
            res = fut => res,
        }
    }
}

impl SharedVolumeAdminBackend for PgVolumeAdminBackend {
    fn resolve_volume_by_name<'a>(
        &'a self,
        name: &'a str,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, ResolvedSharedVolumeRef> {
        let name = name.to_owned();
        Box::pin(async move {
            self.run_with_client("resolve_volume_by_name", ctx, |client| {
                Box::pin(async move {
                    let rows = client
                        .query(
                            "SELECT v.vol, v.uuid, ms.format_info FROM volumes v JOIN metadata_state ms ON ms.vol=v.vol WHERE v.name=$1 LIMIT 2",
                            &[&name],
                        )
                        .await
                        .map_err(|error| {
                            PgMetaEngine::classify_pg_error("find shared volume metadata", error)
                        })?;
                    let row = match rows.as_slice() {
                        [] => {
                            return Err(MetaError::Storage(
                                "volume was not found in shared metadata".to_owned(),
                            ));
                        }
                        [row] => row,
                        _ => {
                            return Err(MetaError::Storage(
                                "volume name is ambiguous in shared metadata".to_owned(),
                            ));
                        }
                    };
                    let volume_id: i64 = row.get(0);
                    let volume_uuid: String = row.get(1);
                    let info = crate::decode_format_info(&row.get::<_, Vec<u8>>(2))?;
                    crate::shared_metadata::lifecycle::crypto::validate_volume_identity_match(
                        &volume_uuid,
                        Some(&name),
                        &info.uuid,
                        Some(&info.name),
                    )?;
                    Ok(ResolvedSharedVolumeRef {
                        volume_id,
                        volume_uuid,
                    })
                })
            })
            .await
        })
    }

    fn read_verified_volume_settings<'a>(
        &'a self,
        volume_id: i64,
        expected_uuid: &'a str,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, VolumeSettings> {
        let expected_uuid = expected_uuid.to_owned();
        Box::pin(async move {
            self.run_with_client("read_verified_volume_settings", ctx, |client| {
                Box::pin(async move {
                    let row = client
                        .query_one(
                            "SELECT uuid, volume_settings FROM volumes v JOIN metadata_state ms ON ms.vol=v.vol WHERE v.vol=$1",
                            &[&volume_id],
                        )
                        .await
                        .map_err(|error| {
                            PgMetaEngine::classify_pg_error("read verified volume settings", error)
                        })?;
                    let actual_uuid: String = row.get(0);
                    crate::shared_metadata::lifecycle::crypto::validate_volume_identity_match(
                        &expected_uuid,
                        None,
                        &actual_uuid,
                        None,
                    )?;
                    let bytes: Option<Vec<u8>> = row.get(1);
                    Ok(bytes
                        .as_deref()
                        .map(VolumeSettings::decode_json)
                        .transpose()?
                        .unwrap_or_default())
                })
            })
            .await
        })
    }

    fn update_volume_settings<'a>(
        &'a self,
        volume_id: i64,
        expected_revision: Option<u64>,
        change: VolumeSettingsChange,
        client_id: &'a str,
        now_ms: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Option<VolumeSettings>> {
        let client_id = client_id.to_owned();
        Box::pin(async move {
            self.run_with_client("update_volume_settings", ctx, |client| {
                Box::pin(async move {
                    update_volume_settings(
                        client,
                        volume_id,
                        expected_revision,
                        &client_id,
                        now_ms,
                        |settings| change.apply_to(settings),
                    )
                    .await
                })
            })
            .await
        })
    }

    fn update_s3_settings<'a>(
        &'a self,
        volume_id: i64,
        expected_uuid: &'a str,
        patch: &'a SharedS3SettingsPatch,
        client_id: &'a str,
        now_ms: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, crate::FormatInfo> {
        let expected_uuid = expected_uuid.to_owned();
        let patch = patch.clone();
        let client_id = client_id.to_owned();
        Box::pin(async move {
            self.run_with_client("update_s3_settings", ctx, |client| {
                Box::pin(async move {
                    let update = S3VolumeSettingsUpdate {
                        endpoint: patch.endpoint.as_deref(),
                        bucket: patch.bucket.as_deref(),
                        access_key: patch.access_key.as_deref(),
                        secret_key: patch.secret_key.as_deref(),
                        region: patch.region.as_deref(),
                        trash_days: patch.trash_days,
                    };
                    update_shared_s3_settings(
                        client,
                        volume_id,
                        &expected_uuid,
                        update,
                        &client_id,
                        now_ms,
                    )
                    .await
                })
            })
            .await
        })
    }
}
