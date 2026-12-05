//! Backend-neutral shared read/update path for the mutable volume settings commands.

use anyhow::Context;
use std::time::Duration;
use studiofs_meta::MetaError;
use studiofs_meta::shared_metadata::lifecycle::volume_settings::VolumeSettingsChange;
use studiofs_meta::shared_metadata::{RemoteCallContext, SharedMetadataError};
use studiofs_meta::trash::{CompressionPolicy, VolumeSettings};
use tokio_util::sync::CancellationToken;

const SETTINGS_TIMEOUT: Duration = Duration::from_secs(30);

/// One shared settings change, applied after the volume identity check.
pub(super) enum SettingsUpdate {
    /// Unconditionally replace the trash retention days.
    TrashDays(u32),
    /// Compare-and-set the logical quota against the revision just read.
    LogicalQuota(Option<u64>),
    /// Compare-and-set the compression policy against the revision just read.
    Compression(CompressionPolicy),
}

impl SettingsUpdate {
    fn client_id_prefix(&self) -> &'static str {
        match self {
            Self::TrashDays(_) => "cli-trash-days",
            Self::LogicalQuota(_) => "cli-quota",
            Self::Compression(_) => "cli-compression",
        }
    }

    fn missing_result_context(&self) -> &'static str {
        match self {
            Self::TrashDays(_) => "unconditional settings update returned no result",
            Self::LogicalQuota(_) | Self::Compression(_) => {
                "volume settings changed concurrently; retry the command"
            }
        }
    }

    fn into_change_and_expected_revision(
        self,
        current: &VolumeSettings,
    ) -> (VolumeSettingsChange, Option<u64>) {
        match self {
            Self::TrashDays(days) => (VolumeSettingsChange::TrashDays(days), None),
            Self::LogicalQuota(bytes) => (
                VolumeSettingsChange::LogicalQuotaBytes(bytes),
                Some(current.revision),
            ),
            Self::Compression(policy) => (
                VolumeSettingsChange::Compression(policy),
                Some(current.revision),
            ),
        }
    }
}

/// Reads the shared settings of a locally discovered volume, applying
/// `update` first when one is given. `unreachable_context` describes a
/// connection or query failure to the operator.
pub(super) fn read_or_update_shared_settings(
    name: &str,
    update: Option<SettingsUpdate>,
    unreachable_context: &'static str,
) -> anyhow::Result<VolumeSettings> {
    let format = super::trash::local_format_info(name)?;
    let volume = format
        .metadata
        .shared_volume_id()
        .context("This volume has no shared metadata authority binding")?;
    let uuid = format.uuid.clone();
    let backend = studiofs_meta::open_shared_volume_admin_backend(&format)?;
    let runtime = tokio::runtime::Runtime::new()?;
    let result: anyhow::Result<VolumeSettings> = runtime.block_on(async move {
        let ctx = RemoteCallContext::with_timeout(SETTINGS_TIMEOUT, CancellationToken::new());
        let current = backend
            .read_verified_volume_settings(volume, &uuid, &ctx)
            .await
            .map_err(map_shared_settings_error)?;
        let Some(update) = update else {
            return Ok(current);
        };
        let client_id = format!("{}-{}", update.client_id_prefix(), uuid::Uuid::new_v4());
        let now_ms = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_millis(),
        )?;
        let missing = update.missing_result_context();
        let (change, expected_revision) = update.into_change_and_expected_revision(&current);
        backend
            .update_volume_settings(volume, expected_revision, change, &client_id, now_ms, &ctx)
            .await
            .map_err(map_shared_settings_error)?
            .context(missing)
    });
    match result {
        Err(error)
            if matches!(
                error.downcast_ref::<MetaError>(),
                Some(MetaError::UpgradeRequired { .. } | MetaError::Timeout(_))
            ) =>
        {
            if matches!(
                error.downcast_ref::<MetaError>(),
                Some(MetaError::Timeout(_))
            ) {
                Err(error).context(
                    "Shared metadata backend did not answer in time; nothing is confirmed, retry the command",
                )
            } else {
                Err(error)
            }
        }
        other => other.context(unreachable_context),
    }
}

fn map_shared_settings_error(error: SharedMetadataError) -> anyhow::Error {
    anyhow::Error::new(error.into_meta_error())
}
