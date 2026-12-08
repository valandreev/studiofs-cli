//! Update mutable S3 settings stored in shared PostgreSQL volume metadata.

use anyhow::{Context, bail};
use clap::{ArgGroup, Args};
use std::fmt;
use std::time::Duration;
use studiofs_data::{
    DataStore, DataStoreConfig, VolumeMarkerBackend, VolumeMarkerClaim,
    normalize_s3_endpoint_transport,
};
use studiofs_meta::shared_metadata::SharedS3SettingsPatch;
use studiofs_meta::shared_metadata::lifecycle::volume_settings::apply_shared_s3_settings_patch;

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
                .context("This volume has no PostgreSQL authority binding")?;
            Some((format, volume_id))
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
        let runtime = tokio::runtime::Runtime::new()?;
        let lookup_name = &name;
        runtime.block_on(async {
            let mut session = match local_authority.as_ref() {
                Some((format, _)) => studiofs_meta::open_shared_volume_admin_backend(format).await,
                None => {
                    let raw_dsn = self
                        .meta
                        .as_deref()
                        .context("missing PostgreSQL connection source")?;
                    let dsn = studiofs_meta::resolve_shared_metadata_dsn(raw_dsn)
                        .context("could not resolve StudioFS PostgreSQL database")?;
                    studiofs_meta::open_shared_volume_admin_backend_by_dsn(&dsn).await
                }
            }
            .map_err(|_| anyhow::anyhow!("could not connect to StudioFS PostgreSQL metadata"))?;
            let timed_result = tokio::time::timeout(Duration::from_secs(30), async {
                let (volume, uuid) = if let Some((format, volume)) = local_authority {
                    (volume, format.uuid)
                } else {
                    let resolved = session.resolve_volume_by_name(lookup_name).await?;
                    (resolved.volume_id, resolved.volume_uuid)
                };
                let verified_target = if patch.endpoint.is_some() || patch.bucket.is_some() {
                    let current_format = session.read_verified_format_info(volume, &uuid).await?;
                    let target_format =
                        apply_shared_s3_settings_patch(current_format, &uuid, &patch)
                            .map_err(|_| anyhow::anyhow!("shared volume identity mismatch"))?;
                    let store = DataStore::new(&DataStoreConfig::from(&target_format))
                        .map_err(|err| anyhow::anyhow!("cannot build target S3 client: {err}"))?;
                    let newly_claimed =
                        verify_or_claim_umeta_marker(&store, &target_format).await?;
                    Some((
                        (target_format.endpoint, target_format.bucket),
                        newly_claimed.then_some(store),
                    ))
                } else {
                    None
                };
                let expected_s3_target = verified_target
                    .as_ref()
                    .map(|((endpoint, bucket), _)| (endpoint.as_str(), bucket.as_str()));
                let newly_claimed_store = verified_target
                    .as_ref()
                    .and_then(|(_, store)| store.as_ref());
                run_umeta_update_with_marker_cleanup(lookup_name, newly_claimed_store, || async {
                    session
                        .update_s3_settings(
                            volume,
                            &uuid,
                            &patch,
                            expected_s3_target,
                            &client_id,
                            now_ms,
                        )
                        .await
                        .map(|_| ())
                })
                .await?;
                Ok::<_, anyhow::Error>(())
            })
            .await;
            session.close().await;
            timed_result.map_err(|_| {
                anyhow::anyhow!(
                    "PostgreSQL did not answer in time; nothing is confirmed, retry the command"
                )
            })?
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

/// Verifies or claims the target bucket ownership marker.
///
/// Returns `Ok(true)` when this call newly claimed the marker (`Claimed`), and
/// `Ok(false)` when a matching marker already existed (`AlreadyOurs`).
async fn verify_or_claim_umeta_marker(
    store: &DataStore,
    format_info: &studiofs_meta::FormatInfo,
) -> anyhow::Result<bool> {
    let backend = VolumeMarkerBackend::from(format_info.metadata.backend);
    match store.ensure_volume_marker(backend).await? {
        VolumeMarkerClaim::Claimed(_) => Ok(true),
        VolumeMarkerClaim::AlreadyOurs(_) => Ok(false),
        VolumeMarkerClaim::Foreign(existing) => bail!(
            "target bucket '{}' already has a volume ownership marker for '{}' owned by volume UUID {} (backend: {}); refusing umeta for volume UUID {}",
            format_info.bucket,
            format_info.name,
            existing.uuid,
            existing.backend,
            format_info.uuid,
        ),
    }
}

fn map_umeta_update_error(err: studiofs_meta::MetaError) -> anyhow::Error {
    if let studiofs_meta::MetaError::Storage(message) = &err
        && message.contains("changed concurrently")
    {
        return anyhow::anyhow!("{message}");
    }
    anyhow::anyhow!("could not update shared volume settings")
}

async fn run_umeta_update_with_marker_cleanup<F, Fut>(
    volume_name: &str,
    newly_claimed_store: Option<&DataStore>,
    update: F,
) -> anyhow::Result<()>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<(), studiofs_meta::MetaError>>,
{
    if let Err(err) = update().await {
        if let Some(store) = newly_claimed_store
            && let Err(cleanup_err) = store.delete_volume_marker().await
        {
            tracing::warn!(
                volume = %volume_name,
                error = %cleanup_err,
                "failed to remove newly claimed bucket ownership marker after umeta update failure"
            );
        }
        return Err(map_umeta_update_error(err));
    }
    Ok(())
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

    #[tokio::test]
    async fn umeta_marker_guard_refuses_foreign_accepts_own_and_claims_missing() {
        use super::*;
        use studiofs_meta::{FormatInfo, FormatInfoDataStore};

        let make_format = |uuid: &str| {
            FormatInfo::new(
                "vol".into(),
                uuid.into(),
                FormatInfoDataStore {
                    endpoint: "https://s3.example.invalid".into(),
                    bucket: "target-bucket".into(),
                    access_key: "ak".into(),
                    secret_key: "sk".into(),
                    region: "us-east-1".into(),
                },
                4,
            )
            .unwrap()
        };

        let raw = opendal::Operator::new(opendal::services::Memory::default()).unwrap();
        let ours = make_format("uuid-ours");
        let foreign = make_format("uuid-foreign");

        let our_store =
            DataStore::with_operator_for_test(&DataStoreConfig::from(&ours), raw.clone()).unwrap();
        let foreign_store =
            DataStore::with_operator_for_test(&DataStoreConfig::from(&foreign), raw.clone())
                .unwrap();

        // Missing marker at target location -> claimed automatically.
        let claimed = verify_or_claim_umeta_marker(&our_store, &ours)
            .await
            .expect("missing marker should be claimed");
        assert!(claimed, "missing marker should report newly claimed");
        assert_eq!(
            our_store.read_volume_marker().await.unwrap().unwrap().uuid,
            "uuid-ours"
        );

        // Matching marker -> accepted without reporting newly claimed.
        let claimed_again = verify_or_claim_umeta_marker(&our_store, &ours)
            .await
            .expect("matching marker should be accepted");
        assert!(
            !claimed_again,
            "pre-existing marker must not report newly claimed"
        );

        // Foreign marker -> refused.
        let err = verify_or_claim_umeta_marker(&foreign_store, &foreign)
            .await
            .expect_err("foreign marker must be refused");
        assert!(err.to_string().contains("uuid-ours"), "{err}");
    }

    #[tokio::test]
    async fn umeta_update_failure_cleans_up_newly_claimed_marker_only() {
        use super::*;
        use studiofs_meta::{FormatInfo, FormatInfoDataStore, MetaError};

        let format = FormatInfo::new(
            "vol".into(),
            "uuid-ours".into(),
            FormatInfoDataStore {
                endpoint: "https://s3.example.invalid".into(),
                bucket: "target-bucket".into(),
                access_key: "ak".into(),
                secret_key: "sk".into(),
                region: "us-east-1".into(),
            },
            4,
        )
        .unwrap();

        let raw = opendal::Operator::new(opendal::services::Memory::default()).unwrap();
        let store = DataStore::with_operator_for_test(&DataStoreConfig::from(&format), raw.clone())
            .unwrap();

        // Newly claimed marker is deleted when update_s3_settings fails.
        let newly_claimed = verify_or_claim_umeta_marker(&store, &format).await.unwrap();
        assert!(newly_claimed);
        let err = run_umeta_update_with_marker_cleanup(
            &format.name,
            newly_claimed.then_some(&store),
            || async {
                Err(MetaError::Storage(
                    "shared S3 settings changed concurrently before commit; retry the umeta command"
                        .to_owned(),
                ))
            },
        )
        .await
        .expect_err("failed update must return error");
        assert!(err.to_string().contains("changed concurrently"), "{err}");
        assert_eq!(
            store.read_volume_marker().await.unwrap(),
            None,
            "newly claimed marker must be deleted on update failure"
        );

        // Pre-existing marker (AlreadyOurs) is preserved when update_s3_settings fails.
        assert!(verify_or_claim_umeta_marker(&store, &format).await.unwrap());
        let already_ours = verify_or_claim_umeta_marker(&store, &format).await.unwrap();
        assert!(!already_ours);
        let err = run_umeta_update_with_marker_cleanup(
            &format.name,
            already_ours.then_some(&store),
            || async {
                Err(MetaError::Storage(
                    "postgres://secret@host failed".to_owned(),
                ))
            },
        )
        .await
        .expect_err("failed update must return error");
        assert!(
            !err.to_string().contains("secret"),
            "generic backend error must stay redacted: {err}"
        );
        assert_eq!(
            store.read_volume_marker().await.unwrap().unwrap().uuid,
            "uuid-ours",
            "pre-existing marker must not be removed on update failure"
        );

        // Newly claimed marker is kept when update_s3_settings succeeds.
        store.delete_volume_marker().await.unwrap();
        let newly_claimed = verify_or_claim_umeta_marker(&store, &format).await.unwrap();
        assert!(newly_claimed);
        run_umeta_update_with_marker_cleanup(
            &format.name,
            newly_claimed.then_some(&store),
            || async { Ok(()) },
        )
        .await
        .expect("successful update must succeed");
        assert_eq!(
            store.read_volume_marker().await.unwrap().unwrap().uuid,
            "uuid-ours"
        );
    }
}
