//! Backend-neutral shared read/update path for the mutable volume settings commands.

use anyhow::Context;
use std::time::Duration;
use studiofs_meta::MetaError;
use studiofs_meta::shared_metadata::lifecycle::volume_settings::{
    SharedVolumeSettingsReadError, VolumeSettingsChange,
};
use studiofs_meta::trash::{CompressionPolicy, VolumeSettings};
use tokio::time::timeout;

const SETTINGS_TIMEOUT: Duration = Duration::from_secs(30);
const SETTINGS_TIMEOUT_MESSAGE: &str =
    "PostgreSQL did not answer in time; nothing is confirmed, retry the command";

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
        .postgres
        .as_ref()
        .context("This volume has no PostgreSQL authority binding")?
        .volume_id;
    let uuid = &format.uuid;
    let runtime = tokio::runtime::Runtime::new()?;
    let result = runtime
        .block_on(async {
            timeout(SETTINGS_TIMEOUT, async {
                let mut session = studiofs_meta::open_shared_volume_admin_backend(&format).await?;
                let result = async {
                    let current = session
                        .read_verified_volume_settings(volume, uuid)
                        .await
                        .map_err(settings_read_error)?;
                    let Some(update) = update else {
                        return Ok(current);
                    };
                    let client_id =
                        format!("{}-{}", update.client_id_prefix(), uuid::Uuid::new_v4());
                    let now_ms = i64::try_from(
                        std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)?
                            .as_millis(),
                    )?;
                    let missing = update.missing_result_context();
                    let (change, expected_revision) =
                        update.into_change_and_expected_revision(&current);
                    session
                        .update_volume_settings(
                            volume,
                            expected_revision,
                            change,
                            &client_id,
                            now_ms,
                        )
                        .await?
                        .context(missing)
                }
                .await;
                session.close().await;
                result
            })
            .await
        })
        .context(SETTINGS_TIMEOUT_MESSAGE)?;
    match result {
        Err(error)
            if matches!(
                error.downcast_ref::<MetaError>(),
                Some(MetaError::UpgradeRequired { .. })
            ) =>
        {
            Err(error)
        }
        other => other.context(unreachable_context),
    }
}

/// Unwraps decode errors so `UpgradeRequired` stays downcastable to `MetaError`, as on `main`.
fn settings_read_error(error: SharedVolumeSettingsReadError) -> anyhow::Error {
    match error {
        SharedVolumeSettingsReadError::Metadata(error) => error.into(),
        other => other.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_read_error_keeps_upgrade_required_downcastable() {
        let error = settings_read_error(SharedVolumeSettingsReadError::Metadata(
            MetaError::UpgradeRequired {
                reason: studiofs_meta::UpgradeRequiredReason::LocalRedbUpgradePending,
            },
        ));
        assert!(matches!(
            error.downcast_ref::<MetaError>(),
            Some(MetaError::UpgradeRequired { .. })
        ));
    }

    #[test]
    fn volume_settings_updates_preserve_command_revision_checks() {
        let current = VolumeSettings {
            revision: 7,
            ..VolumeSettings::default()
        };
        let compression = CompressionPolicy::default();
        assert_eq!(
            SettingsUpdate::TrashDays(3).into_change_and_expected_revision(&current),
            (VolumeSettingsChange::TrashDays(3), None)
        );
        assert_eq!(
            SettingsUpdate::LogicalQuota(Some(1024)).into_change_and_expected_revision(&current),
            (VolumeSettingsChange::LogicalQuotaBytes(Some(1024)), Some(7))
        );
        assert_eq!(
            SettingsUpdate::Compression(compression).into_change_and_expected_revision(&current),
            (VolumeSettingsChange::Compression(compression), Some(7))
        );
    }
}
