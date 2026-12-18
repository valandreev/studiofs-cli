//! Resolve the selected volume once, only when a network check is polled.
use super::{Finding, Status};
use crate::cli::utils;
use studiofs_meta::{
    FormatInfo, MetadataBackend, RedbMetaEngine,
    doctor::{self, Failure},
};
use tokio::sync::OnceCell;

mod s3;

// Reserve time for reporting inside the outer check deadline, including
// configuration lookup. Dropping the timed future also drops its socket driver.
async fn service<T>(
    started: tokio::time::Instant,
    work: impl Future<Output = Result<T, Failure>>,
) -> Result<T, Failure> {
    let deadline =
        started + super::DEFAULT_LIMITS.per_check - std::time::Duration::from_millis(200);
    tokio::time::timeout_at(deadline, work)
        .await
        .unwrap_or(Err(Failure::Timeout))
}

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
        let started = tokio::time::Instant::now();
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
        match service(started, doctor::inspect(info)).await {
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
        let started = tokio::time::Instant::now();
        match self.load().await {
            Ok(info) => service(started, s3::inspect(info))
                .await
                .unwrap_or_else(failure),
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
        Unsupported => (
            "metadata_unsupported",
            "The Redis-compatible server failed admission checks.",
            "Check standalone mode, supported version, AOF durability and noeviction policy.",
        ),
        DurabilityUnknown => {
            return Finding::new(
                Status::Unknown,
                "metadata_durability_unknown",
                "Metadata is readable, but AOF durability settings could not be verified.",
                "Check INFO persistence and CONFIG GET permissions for appendfsync and no-appendfsync-on-rewrite.",
            );
        }
        ReadOnly => {
            return Finding::new(
                Status::Unknown,
                "metadata_read_only",
                "Metadata is readable, but only read-only admission could be established.",
                "Check INFO and CONFIG GET permissions and verify persistence and eviction settings.",
            );
        }
        Missing => (
            "metadata_missing",
            "The metadata database, layout or volume record is missing.",
            "Verify the metadata service and volume identifier.",
        ),
    };
    Finding::new(Status::Fail, reason, evidence, action)
}

#[cfg(test)]
#[tokio::test]
async fn cancellation_drops_in_flight_metadata_socket() {
    use super::{Check, DEFAULT_LIMITS, run};
    use tokio::io::AsyncReadExt;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut info = FormatInfo::new(
        "demo".into(),
        uuid::Uuid::new_v4().to_string(),
        studiofs_meta::schema::FormatInfoDataStore {
            endpoint: String::new(),
            bucket: String::new(),
            access_key: String::new(),
            secret_key: String::new(),
            region: String::new(),
        },
        4,
    )
    .unwrap();
    info.metadata.backend = MetadataBackend::Postgres;
    info.metadata.postgres = Some(studiofs_meta::PostgresConfig {
        url: format!(
            "postgres://user@{}/postgres?sslmode=disable",
            listener.local_addr().unwrap()
        ),
        volume_id: 1,
    });
    let config = Config::new("demo");
    assert!(config.info.set(Ok(info)).is_ok());
    let mut peer = None;
    let cancel = async {
        let (mut socket, _) = listener.accept().await.unwrap();
        socket.read_u8().await.unwrap();
        peer = Some(socket);
    };
    let checks = vec![
        Check::network("network.metadata", config.metadata()),
        Check::network("network.s3", config.s3()),
    ];
    let report = run(checks, false, DEFAULT_LIMITS, cancel).await;
    assert!(
        report
            .checks
            .iter()
            .all(|row| row.finding.reason == "cancelled")
    );
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        peer.unwrap().read_to_end(&mut Vec::new()),
    )
    .await
    .unwrap()
    .unwrap();
}
