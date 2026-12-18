//! Resolve the selected volume once, only when a network check is polled.
use super::{Finding, Status};
use crate::cli::utils;
use studiofs_meta::{
    FormatInfo, MetadataBackend, RedbMetaEngine,
    shared_metadata::doctor::{self, Failure},
};
use tokio::sync::OnceCell;

mod s3;

pub(super) struct Config<'a> {
    volume: &'a str,
    info: OnceCell<Result<FormatInfo, Failure>>,
}

impl<'a> Config<'a> {
    pub(super) fn new(volume: &'a str) -> Self {
        Self {
            volume,
            info: OnceCell::new(),
        }
    }

    async fn load(&self) -> Result<&FormatInfo, Failure> {
        self.info
            .get_or_init(|| async {
                let volume = self.volume.to_owned();
                tokio::task::spawn_blocking(move || {
                    let dir =
                        utils::get_default_meta_dir(&volume).map_err(|_| Failure::Configuration)?;
                    let info =
                        RedbMetaEngine::read_format_info_readonly(dir.join(format!("{volume}.db")))
                            .map_err(|_| Failure::Configuration)?;
                    if info.name != volume || info.uuid.is_empty() {
                        return Err(Failure::Configuration);
                    }
                    Ok(info)
                })
                .await
                .unwrap_or(Err(Failure::Inconclusive))
            })
            .await
            .as_ref()
            .map_err(|e| *e)
    }

    pub(super) async fn metadata(&self) -> Finding {
        let info = match self.load().await {
            Ok(info) => info,
            Err(error) => return failure(error),
        };
        let evidence = match info.metadata.backend {
            MetadataBackend::RedbLocal => {
                return Finding::new(
                    Status::Skipped,
                    "local_metadata",
                    "This volume uses local metadata.",
                    "No metadata service is required.",
                );
            }
            MetadataBackend::Postgres => "PostgreSQL schema and volume identity are readable.",
            MetadataBackend::RedisCompatible => {
                "Redis-compatible server, layout and volume identity checks passed."
            }
        };
        match doctor::inspect(info).await {
            Ok(()) => Finding::new(
                Status::Pass,
                "metadata_readable",
                evidence,
                "Check write permissions separately.",
            ),
            Err(error) => failure(error),
        }
    }

    pub(super) async fn s3(&self) -> Finding {
        match self.load().await {
            Ok(info) => s3::inspect(info).await.unwrap_or_else(failure),
            Err(error) => failure(error),
        }
    }
}

fn failure(error: Failure) -> Finding {
    use Failure::*;
    let (reason, evidence, action) = match error {
        Configuration => {
            return Finding::new(
                Status::Unknown,
                "configuration_unavailable",
                "No usable local service configuration.",
                "Check the volume name and local metadata. Retry with the volume unmounted if locked.",
            );
        }
        Inconclusive => {
            return Finding::new(
                Status::Unknown,
                "inconclusive",
                "The service check did not provide enough evidence.",
                "Review server health, read permissions and protocol settings.",
            );
        }
        Dns => (
            "dns_failed",
            "Service name resolution failed.",
            "Check DNS, VPN and the configured host.",
        ),
        Connection => (
            "connection_failed",
            "The service connection failed.",
            "Check service availability, port, routing and firewall rules.",
        ),
        Timeout => (
            "service_timeout",
            "The service timed out.",
            "Check network latency and server load, then retry.",
        ),
        Tls => (
            "tls_failed",
            "TLS setup or negotiation failed.",
            "Check the certificate chain, hostname, CA file and system clock.",
        ),
        Authentication => (
            "authentication_failed",
            "The service rejected authentication.",
            "Verify the configured credentials and authentication method.",
        ),
        Permission => (
            "permission_denied",
            "The service denied a required read.",
            "Check the account's read grants and access policy.",
        ),
        Incompatible => (
            "metadata_incompatible",
            "The service, schema or volume identity does not match this client.",
            "Verify the volume binding, server version and schema with the administrator.",
        ),
        Missing => (
            "metadata_missing",
            "No matching shared volume record was readable.",
            "Verify the metadata service and volume identifier.",
        ),
    };
    Finding::new(Status::Fail, reason, evidence, action)
}
