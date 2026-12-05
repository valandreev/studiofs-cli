//! Update mutable S3 settings stored in shared PostgreSQL volume metadata.

use anyhow::{Context, bail};
use clap::{ArgGroup, Args};
use std::fmt;
use std::time::Duration;
use studiofs_data::normalize_s3_endpoint_transport;
use studiofs_meta::shared_metadata::{
    RemoteCallContext, SharedMetadataError, SharedS3SettingsPatch,
};
use tokio_util::sync::CancellationToken;

#[derive(Args)]
#[command(
    group(ArgGroup::new("authority").args(["meta", "disk"]).required(true)),
    group(ArgGroup::new("updates").args(["endpoint", "bucket", "access_key", "secret_key", "region", "trash_days"]).required(true).multiple(true))
)]
pub struct UmetaArgs {
    /// PostgreSQL connection string for the shared metadata database
    #[arg(long, group = "authority")]
    meta: Option<String>,

    /// Use PostgreSQL connection details from an existing local disk
    #[arg(long, group = "authority")]
    disk: Option<String>,

    /// Disk name; required with --meta and optional with --disk
    #[arg(required_unless_present = "disk")]
    name: Option<String>,

    #[arg(long)]
    endpoint: Option<String>,
    #[arg(long)]
    bucket: Option<String>,
    #[arg(long)]
    access_key: Option<String>,
    #[arg(long)]
    secret_key: Option<String>,
    #[arg(long)]
    region: Option<String>,
    #[arg(long)]
    trash_days: Option<u32>,
}

impl fmt::Debug for UmetaArgs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UmetaArgs")
            .field(
                "authority",
                &if self.disk.is_some() { "disk" } else { "meta" },
            )
            .field("name", &self.name.as_deref().or(self.disk.as_deref()))
            .field("updates", &self.updated_fields())
            .finish()
    }
}

impl UmetaArgs {
    fn updated_fields(&self) -> Vec<&'static str> {
        let mut fields = Vec::new();
        if self.endpoint.is_some() {
            fields.push("endpoint");
        }
        if self.bucket.is_some() {
            fields.push("bucket");
        }
        if self.access_key.is_some() {
            fields.push("access-key");
        }
        if self.secret_key.is_some() {
            fields.push("secret-key");
        }
        if self.region.is_some() {
            fields.push("region");
        }
        if self.trash_days.is_some() {
            fields.push("trash-days");
        }
        fields
    }

    pub fn dispatch(self) -> anyhow::Result<()> {
        let name = match (&self.meta, &self.disk, &self.name) {
            (Some(_), None, Some(name)) => name.clone(),
            (None, Some(disk), optional_name) => {
                if optional_name.as_ref().is_some_and(|name| name != disk) {
                    bail!("positional disk name must match --disk");
                }
                disk.clone()
            }
            _ => bail!("provide either --meta DSN <disk-name> or --disk <disk-name>"),
        };
        if self.updated_fields().is_empty() {
            bail!("provide at least one setting to update");
        }

        let local_authority = if self.disk.is_some() {
            let format = super::trash::local_format_info(&name)?;
            let volume_id = format
                .metadata
                .shared_volume_id()
                .context("This volume has no shared metadata authority binding")?;
            let uuid = format.uuid.clone();
            let backend = studiofs_meta::open_shared_volume_admin_backend(&format)?;
            Some((backend, volume_id, uuid))
        } else {
            None
        };
        let endpoint = self
            .endpoint
            .as_deref()
            .map(normalize_s3_endpoint_transport)
            .transpose()
            .context("invalid S3 endpoint")?;
        for (field, value) in [
            ("bucket", self.bucket.as_deref()),
            ("access key", self.access_key.as_deref()),
            ("secret key", self.secret_key.as_deref()),
            ("endpoint", endpoint.as_deref()),
        ] {
            if value.is_some_and(|value| value.trim().is_empty()) {
                bail!("{field} must not be empty");
            }
        }
        let region = self.region.as_deref().map(|region| {
            if region.trim().is_empty() {
                "us-east-1".to_owned()
            } else {
                region.to_owned()
            }
        });
        let patch = SharedS3SettingsPatch {
            endpoint,
            bucket: self.bucket.clone(),
            access_key: self.access_key.clone(),
            secret_key: self.secret_key.clone(),
            region,
            trash_days: self.trash_days,
        };
        let fields = self.updated_fields();
        let client_id = format!("cli-umeta-{}", uuid::Uuid::new_v4());
        let now_ms = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_millis(),
        )?;
        let backend = match local_authority.as_ref() {
            Some((backend, _, _)) => backend.clone(),
            None => {
                let dsn = self
                    .meta
                    .as_deref()
                    .context("missing shared metadata connection source")?;
                studiofs_meta::open_shared_volume_admin_backend_by_dsn(dsn, true)
                    .map_err(|_| anyhow::anyhow!("could not resolve shared metadata database"))?
            }
        };
        let runtime = tokio::runtime::Runtime::new()?;
        let lookup_name = name.clone();
        runtime.block_on(async move {
            let ctx =
                RemoteCallContext::with_timeout(Duration::from_secs(30), CancellationToken::new());
            let (volume, uuid) = if let Some((_, volume, uuid)) = local_authority {
                (volume, uuid)
            } else {
                let resolved = backend
                    .resolve_volume_by_name(&lookup_name, &ctx)
                    .await
                    .map_err(map_umeta_resolve_error)?;
                (resolved.volume_id, resolved.volume_uuid)
            };
            backend
                .update_s3_settings(volume, &uuid, &patch, &client_id, now_ms, &ctx)
                .await
                .map_err(map_umeta_update_error)?;
            Ok::<_, anyhow::Error>(())
        })?;
        println!(
            "Updated shared settings for volume '{name}': {}.",
            fields.join(", ")
        );
        println!(
            "Upgraded running mounts pick up access/secret key changes after their next successful metadata poll; endpoint, bucket, and region changes need a remount."
        );
        Ok(())
    }
}

fn map_umeta_resolve_error(error: SharedMetadataError) -> anyhow::Error {
    match error {
        SharedMetadataError::DeadlineExceeded { .. } => anyhow::anyhow!(
            "Shared metadata backend did not answer in time; nothing is confirmed, retry the command"
        ),
        SharedMetadataError::Unavailable { .. } => {
            anyhow::anyhow!("could not connect to shared metadata")
        }
        other => anyhow::anyhow!("{}", other.into_meta_error()),
    }
}

fn map_umeta_update_error(error: SharedMetadataError) -> anyhow::Error {
    match error {
        SharedMetadataError::DeadlineExceeded { .. } => anyhow::anyhow!(
            "Shared metadata backend did not answer in time; nothing is confirmed, retry the command"
        ),
        _ => anyhow::anyhow!("could not update shared volume settings"),
    }
}

#[cfg(test)]
mod tests {
    use super::super::parse_for_test;

    #[test]
    fn umeta_accepts_meta_and_disk_forms_and_hides_secrets_in_debug() {
        let meta = parse_for_test(&[
            "umeta",
            "--meta",
            "postgres://user:pass@db",
            "volume",
            "--access-key",
            "AKIA-secret",
            "--secret-key",
            "s3-secret",
        ])
        .unwrap();
        let crate::cli::Commands::Umeta(meta) = meta.command else {
            panic!("expected umeta")
        };
        let debug = format!("{meta:?}");
        assert!(
            !debug.contains("pass")
                && !debug.contains("AKIA-secret")
                && !debug.contains("s3-secret")
        );

        let disk = parse_for_test(&["umeta", "--disk", "volume", "--bucket", "new-bucket"])
            .expect("--disk form should parse");
        let crate::cli::Commands::Umeta(disk) = disk.command else {
            panic!("expected umeta")
        };
        assert!(format!("{disk:?}").contains("bucket"));
    }

    #[test]
    fn umeta_requires_exactly_one_authority_and_meta_name() {
        assert!(parse_for_test(&["umeta", "volume", "--bucket", "b"]).is_err());
        assert!(parse_for_test(&["umeta", "--meta", "postgres://db", "--bucket", "b"]).is_err());
        assert!(
            parse_for_test(&[
                "umeta",
                "--meta",
                "postgres://db",
                "--disk",
                "volume",
                "--bucket",
                "b"
            ])
            .is_err()
        );
        assert!(parse_for_test(&["umeta", "--disk", "volume", "other", "--bucket", "b"]).is_ok());
    }

    #[test]
    fn umeta_requires_an_update_during_argument_parsing() {
        assert!(parse_for_test(&["umeta", "--meta", "postgres://db", "volume"]).is_err());
    }

    #[test]
    fn umeta_rejects_a_positional_name_that_disagrees_with_disk() {
        let parsed = parse_for_test(&[
            "umeta",
            "--disk",
            "volume",
            "other",
            "--bucket",
            "new-bucket",
        ])
        .unwrap();
        let crate::cli::Commands::Umeta(args) = parsed.command else {
            panic!("expected umeta")
        };
        assert_eq!(
            args.dispatch().unwrap_err().to_string(),
            "positional disk name must match --disk"
        );
    }

    #[test]
    fn umeta_rejects_empty_s3_values_before_connecting() {
        for args in [
            ["umeta", "--meta", "postgres://db", "volume", "--bucket", ""],
            [
                "umeta",
                "--meta",
                "postgres://db",
                "volume",
                "--access-key",
                "",
            ],
            [
                "umeta",
                "--meta",
                "postgres://db",
                "volume",
                "--secret-key",
                "",
            ],
            [
                "umeta",
                "--meta",
                "postgres://db",
                "volume",
                "--access-key",
                "   ",
            ],
        ] {
            let parsed = parse_for_test(&args).expect("arguments should parse");
            let crate::cli::Commands::Umeta(args) = parsed.command else {
                panic!("expected umeta")
            };
            assert!(
                args.dispatch()
                    .unwrap_err()
                    .to_string()
                    .contains("must not be empty")
            );
        }
    }
}
