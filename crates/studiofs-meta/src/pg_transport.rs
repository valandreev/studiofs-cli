pub(crate) mod doctor;
use crate::shared_metadata::error::RedactedBackendMessage;
use crate::{MetaError, MetaResult};
use rustls::pki_types::ServerName;
use std::collections::HashSet;
use std::fmt::Display;
use std::future::Future;
use std::io;
use std::net::IpAddr;
use std::path::Path;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_postgres::config::{Host, SslMode};
use tokio_postgres::tls::{ChannelBinding, MakeTlsConnect, TlsConnect, TlsStream};
use tracing::info;

/// TLS stream type used by StudioFS PostgreSQL connections.
pub struct StudioPgTlsStream<S>(tokio_rustls::client::TlsStream<S>);

/// PostgreSQL connection type returned by the StudioFS transport helper.
pub type StudioPgConnection =
    tokio_postgres::Connection<tokio_postgres::Socket, StudioPgTlsStream<tokio_postgres::Socket>>;

/// `tokio-postgres` TLS connector with full certificate-chain and hostname
/// verification. There is no option to skip verification.
#[derive(Clone)]
pub struct StudioPgTls {
    config: Arc<rustls::ClientConfig>,
}

/// Per-connection handshake state of [`StudioPgTls`].
pub struct StudioPgTlsConnect {
    hostname: String,
    connector: tokio_rustls::TlsConnector,
}

type StudioPgTlsFuture<S> =
    Pin<Box<dyn Future<Output = io::Result<StudioPgTlsStream<S>>> + Send + 'static>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PgTargetClass {
    Local,
    Remote,
}

#[derive(Debug, Clone)]
struct PgTransportPolicy {
    target_class: PgTargetClass,
    display_host: String,
    sslmode: SslMode,
}

impl StudioPgTls {
    fn new() -> MetaResult<Self> {
        Ok(Self {
            config: shared_client_config()?,
        })
    }

    /// Trusts the WebPKI roots plus the PEM CAs in `ca_file`. Unlike the
    /// process-wide connector it ignores `STUDIOFS_TLS_CA_FILE` and is built
    /// fresh, so one process can trust a different CA per connection target.
    pub fn with_ca_file(ca_file: Option<&Path>) -> MetaResult<Self> {
        Ok(Self {
            config: build_client_config(ca_file).map_err(MetaError::Storage)?,
        })
    }
}

fn shared_client_config() -> MetaResult<Arc<rustls::ClientConfig>> {
    static CLIENT_CONFIG: OnceLock<Result<Arc<rustls::ClientConfig>, String>> = OnceLock::new();

    CLIENT_CONFIG
        .get_or_init(|| {
            let ca_file = std::env::var_os("STUDIOFS_TLS_CA_FILE").filter(|p| !p.is_empty());
            build_client_config(ca_file.as_deref().map(Path::new))
        })
        .as_ref()
        .map(Arc::clone)
        .map_err(|error| MetaError::Storage(error.clone()))
}

fn build_client_config(ca_file: Option<&Path>) -> Result<Arc<rustls::ClientConfig>, String> {
    let mut root_store = rustls::RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    if let Some(ca_file) = ca_file {
        add_extra_ca_roots(&mut root_store, ca_file)?;
    }
    let provider = rustls::crypto::ring::default_provider();
    let config = rustls::ClientConfig::builder_with_provider(provider.into())
        .with_safe_default_protocol_versions()
        .map_err(|error| format!("failed to configure postgres TLS versions: {error}"))?
        .with_root_certificates(root_store)
        .with_no_client_auth();
    Ok(Arc::new(config))
}

/// Adds the PEM CAs in `path` (`STUDIOFS_TLS_CA_FILE`: a private or local test
/// CA) to the WebPKI roots. Mirrors `studiofs_data::http::client_tls_config`.
fn add_extra_ca_roots(roots: &mut rustls::RootCertStore, path: &Path) -> Result<(), String> {
    use rustls::pki_types::{CertificateDer, pem::PemObject};
    let invalid =
        || "STUDIOFS_TLS_CA_FILE is unreadable or holds no valid PEM certificate".to_owned();
    let mut added = 0usize;
    for cert in CertificateDer::pem_file_iter(path).map_err(|_| invalid())? {
        roots
            .add(cert.map_err(|_| invalid())?)
            .map_err(|_| invalid())?;
        added += 1;
    }
    if added == 0 {
        return Err(invalid());
    }
    Ok(())
}

impl MakeTlsConnect<tokio_postgres::Socket> for StudioPgTls {
    type Stream = StudioPgTlsStream<tokio_postgres::Socket>;
    type TlsConnect = StudioPgTlsConnect;
    type Error = std::convert::Infallible;

    fn make_tls_connect(&mut self, domain: &str) -> Result<Self::TlsConnect, Self::Error> {
        Ok(StudioPgTlsConnect {
            hostname: domain.to_string(),
            connector: Arc::clone(&self.config).into(),
        })
    }
}

impl<S> TlsConnect<S> for StudioPgTlsConnect
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    type Stream = StudioPgTlsStream<S>;
    type Error = io::Error;
    type Future = StudioPgTlsFuture<S>;

    fn connect(self, stream: S) -> Self::Future {
        Box::pin(async move {
            let server_name = ServerName::try_from(self.hostname).map_err(|error| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("invalid postgres TLS server name: {error}"),
                )
            })?;
            self.connector
                .connect(server_name, stream)
                .await
                .map(StudioPgTlsStream)
        })
    }
}

impl<S> AsyncRead for StudioPgTlsStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl<S> AsyncWrite for StudioPgTlsStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

impl<S> TlsStream for StudioPgTlsStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    fn channel_binding(&self) -> ChannelBinding {
        ChannelBinding::none()
    }
}

/// Open a PostgreSQL connection using the StudioFS transport policy.
pub async fn connect_studiofs_postgres(
    dsn: &str,
) -> MetaResult<(tokio_postgres::Client, StudioPgConnection)> {
    let config = parse_postgres_config(dsn)?;
    let policy = inspect_postgres_transport_policy(&config);
    log_postgres_transport_policy(&policy);
    config
        .connect(StudioPgTls::new()?)
        .await
        .map_err(classify_postgres_connect_error)
}

fn classify_postgres_connect_error(error: tokio_postgres::Error) -> MetaError {
    // Startup 42501 is a lost CONNECT privilege on the target database: an
    // explicit denial. Only the mount access check acts on it by unmounting.
    classify_postgres_admin_error("postgres connect failed", error)
}

pub(crate) fn classify_postgres_error(
    context: impl Display,
    error: tokio_postgres::Error,
) -> MetaError {
    // Existing runtime operations retain their diagnostic text subject to the
    // shared metadata redaction policy.
    let detail = match error.as_db_error() {
        Some(db) => format!(
            "{context}: {} (sqlstate={})",
            db.message(),
            db.code().code()
        ),
        None => format!("{context}: {error}"),
    };
    let detail = RedactedBackendMessage::from_postgres_storage(detail);
    postgres_error_category(&error, detail.as_str().to_owned())
}

pub(crate) fn classify_postgres_admin_error(
    operation: impl Display,
    error: tokio_postgres::Error,
) -> MetaError {
    let detail = match error.code() {
        Some(code) => format!("{operation} (SQLSTATE {})", code.code()),
        None => format!("{operation} (connection error)"),
    };
    postgres_error_category(&error, detail)
}

fn postgres_error_category(error: &tokio_postgres::Error, detail: String) -> MetaError {
    if let Some(code) = error.code() {
        return postgres_server_error(code.code(), detail);
    }
    let source = postgres_io_source(error);
    let timed_out = source.is_some_and(is_transport_timeout);
    let unavailable = error.is_closed() || source.is_some_and(is_transport_unavailable);
    if timed_out {
        MetaError::Timeout(detail)
    } else if unavailable {
        MetaError::RemoteUnavailable(detail)
    } else {
        MetaError::Storage(detail)
    }
}

fn postgres_server_error(code: &str, detail: String) -> MetaError {
    match code {
        "28P01" | "28000" | "42501" => MetaError::ControllerAccessDenied,
        "57P01" | "57P02" | "57P03" | "53300" => MetaError::RemoteUnavailable(detail),
        _ => MetaError::Storage(detail),
    }
}

fn postgres_io_source(error: &tokio_postgres::Error) -> Option<&io::Error> {
    let mut source = std::error::Error::source(error);
    while let Some(candidate) = source {
        if let Some(io_error) = candidate.downcast_ref::<io::Error>() {
            return Some(io_error);
        }
        source = candidate.source();
    }
    None
}

fn is_transport_unavailable(error: &io::Error) -> bool {
    if is_transport_unavailable_kind(error.kind()) {
        return true;
    }
    #[cfg(windows)]
    if matches!(error.raw_os_error(), Some(11001..=11004)) {
        // WSAHOST_NOT_FOUND, WSATRY_AGAIN, WSANO_RECOVERY, WSANO_DATA.
        return true;
    }

    // tokio-postgres hardcodes the first message, while std::net::lookup_host
    // exposes Unix resolver failures as the second form without a typed DNS error.
    let message = error.to_string();
    (error.kind() == io::ErrorKind::InvalidInput && message == "could not resolve any addresses")
        || message.starts_with("failed to lookup address information")
}

fn is_transport_timeout(error: &io::Error) -> bool {
    is_transport_timeout_kind(error.kind())
}

fn is_transport_timeout_kind(kind: io::ErrorKind) -> bool {
    kind == io::ErrorKind::TimedOut
}

fn is_transport_unavailable_kind(kind: io::ErrorKind) -> bool {
    matches!(
        kind,
        io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::NotFound
            | io::ErrorKind::AddrNotAvailable
            | io::ErrorKind::NetworkUnreachable
            | io::ErrorKind::HostUnreachable
            | io::ErrorKind::NotConnected
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::UnexpectedEof
    )
}

fn parse_postgres_config(dsn: &str) -> MetaResult<tokio_postgres::Config> {
    tokio_postgres::Config::from_str(dsn)
        .map_err(|_| MetaError::Storage("invalid postgres DSN".to_string()))
}

fn log_postgres_transport_policy(policy: &PgTransportPolicy) {
    if policy.target_class != PgTargetClass::Remote {
        return;
    }

    let key = format!("{:?}:{}", policy.sslmode, policy.display_host);
    let logged_policies = logged_transport_policies();
    if !logged_policies
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(key)
    {
        return;
    }

    match policy.sslmode {
        SslMode::Require => {}
        SslMode::Disable => {
            info!(
                host = %policy.display_host,
                "PostgreSQL TLS is disabled by DSN; using cleartext transport"
            );
        }
        SslMode::Prefer => {
            info!(
                host = %policy.display_host,
                "PostgreSQL TLS is preferred; falling back to cleartext if the server does not support TLS"
            );
        }
        _ => {}
    }
}

fn logged_transport_policies() -> &'static Mutex<HashSet<String>> {
    static LOGGED_POLICIES: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    LOGGED_POLICIES.get_or_init(|| Mutex::new(HashSet::new()))
}

fn inspect_postgres_transport_policy(config: &tokio_postgres::Config) -> PgTransportPolicy {
    let targets = classify_targets(config);
    let target_class = if targets
        .iter()
        .all(|target| target.0 == PgTargetClass::Local)
    {
        PgTargetClass::Local
    } else {
        PgTargetClass::Remote
    };
    let display_host = targets
        .iter()
        .find(|target| target.0 == PgTargetClass::Remote)
        .or_else(|| targets.first())
        .map(|target| target.1.clone())
        .unwrap_or_else(|| "implicit local PostgreSQL socket".to_string());

    PgTransportPolicy {
        target_class,
        display_host,
        sslmode: config.get_ssl_mode(),
    }
}

fn classify_targets(config: &tokio_postgres::Config) -> Vec<(PgTargetClass, String)> {
    let hostaddrs = config.get_hostaddrs();
    if !hostaddrs.is_empty() {
        let hosts = config.get_hosts();
        return hostaddrs
            .iter()
            .enumerate()
            .map(|(index, addr)| {
                (
                    classify_ip(*addr),
                    display_host_for_hostaddr(hosts, index).unwrap_or_else(|| addr.to_string()),
                )
            })
            .collect();
    }

    let hosts = config.get_hosts();
    if hosts.is_empty() {
        return vec![(
            PgTargetClass::Local,
            "implicit local PostgreSQL socket".to_string(),
        )];
    }

    hosts
        .iter()
        .map(|host| match host {
            Host::Tcp(host) => (classify_host(host), normalize_host_display(host)),
            #[cfg(unix)]
            Host::Unix(path) => (PgTargetClass::Local, path.display().to_string()),
        })
        .collect()
}

fn display_host_for_hostaddr(hosts: &[Host], index: usize) -> Option<String> {
    match hosts.get(index) {
        Some(Host::Tcp(host)) => Some(normalize_host_display(host)),
        #[cfg(unix)]
        Some(Host::Unix(path)) => Some(path.display().to_string()),
        None => None,
    }
}

fn classify_host(host: &str) -> PgTargetClass {
    let normalized = host.trim_matches(['[', ']']);
    if normalized.eq_ignore_ascii_case("localhost") || normalized.eq_ignore_ascii_case("localhost.")
    {
        return PgTargetClass::Local;
    }
    normalized
        .parse::<IpAddr>()
        .map_or(PgTargetClass::Remote, classify_ip)
}

fn classify_ip(addr: IpAddr) -> PgTargetClass {
    match addr {
        IpAddr::V4(addr) if addr.is_loopback() => PgTargetClass::Local,
        IpAddr::V6(addr) if addr.is_loopback() => PgTargetClass::Local,
        IpAddr::V6(addr) => addr.to_ipv4().map_or(PgTargetClass::Remote, |ipv4| {
            if ipv4.is_loopback() {
                PgTargetClass::Local
            } else {
                PgTargetClass::Remote
            }
        }),
        IpAddr::V4(_) => PgTargetClass::Remote,
    }
}

fn normalize_host_display(host: &str) -> String {
    host.trim_matches(['[', ']']).to_string()
}

#[cfg(test)]
mod tests {
    use super::{
        PgTargetClass, PgTransportPolicy, classify_host, connect_studiofs_postgres,
        inspect_postgres_transport_policy, is_transport_timeout, is_transport_unavailable,
        parse_postgres_config,
    };
    use crate::resolve_studiofs_pg_dsns;
    use std::sync::OnceLock;
    use tokio_postgres::config::SslMode;

    async fn postgres_error_response(code: &str) -> tokio_postgres::Error {
        use tokio::io::AsyncWriteExt;
        // A PostgreSQL ErrorResponse exercises the driver and runtime error mapper.
        let (socket, mut peer) = tokio::io::duplex(1024);
        let fields = format!("SFATAL\0C{code}\0Msensitive detail\0\0");
        peer.write_all(b"E").await.unwrap();
        peer.write_all(&u32::try_from(fields.len() + 4).unwrap().to_be_bytes())
            .await
            .unwrap();
        peer.write_all(fields.as_bytes()).await.unwrap();
        tokio_postgres::Config::new()
            .user("test")
            .connect_raw(socket, tokio_postgres::NoTls)
            .await
            .err()
            .unwrap()
    }

    #[tokio::test]
    async fn mount_access_postgres_connect_rejection_is_denial() {
        // 42501 at startup is PostgreSQL's "permission denied for database" (no CONNECT).
        for code in ["28P01", "28000", "42501"] {
            let error = super::classify_postgres_connect_error(postgres_error_response(code).await);
            assert!(
                matches!(error, crate::MetaError::ControllerAccessDenied),
                "{code}: {error}"
            );
        }
        for code in ["53300", "57P03", "3D000"] {
            let error = super::classify_postgres_connect_error(postgres_error_response(code).await);
            assert!(
                !matches!(error, crate::MetaError::ControllerAccessDenied),
                "{code}"
            );
        }
    }

    #[tokio::test]
    async fn mount_access_postgres_classifies_only_explicit_denials() {
        use crate::engine::MetaError;
        for code in [
            "28P01", "28000", "42501", "3D000", "42P01", "53300", "57P01", "57P02", "57P03",
            "25006",
        ] {
            let error =
                super::classify_postgres_error("probe", postgres_error_response(code).await);
            match code {
                "3D000" | "42P01" | "25006" => assert!(matches!(error, MetaError::Storage(_))),
                "53300" | "57P01" | "57P02" | "57P03" => assert!(error.is_reachability_error()),
                _ => {
                    assert!(
                        matches!(error, MetaError::ControllerAccessDenied),
                        "{code}: {error}"
                    );
                    assert!(!error.is_reachability_error());
                    assert!(!format!("{error:?} {error}").contains("sensitive"));
                }
            }
        }
    }

    fn policy_for_dsn(dsn: &str) -> PgTransportPolicy {
        let config = parse_postgres_config(dsn).expect("parse postgres config");
        inspect_postgres_transport_policy(&config)
    }

    fn workspace_env_path() -> std::path::PathBuf {
        let manifest_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        manifest_dir
            .parent()
            .and_then(|path| path.parent())
            .map(std::path::Path::to_path_buf)
            .unwrap_or(manifest_dir)
            .join(".env")
    }

    fn load_test_env() {
        static ONCE: OnceLock<()> = OnceLock::new();
        let _ = ONCE.get_or_init(|| {
            let env_path = workspace_env_path();
            if env_path.is_file() {
                let _ = dotenvy::from_path(&env_path);
            } else {
                let _ = dotenvy::dotenv();
            }
        });
    }

    #[test]
    fn explicit_ca_file_must_hold_a_pem_certificate() {
        assert!(super::StudioPgTls::with_ca_file(None).is_ok());
        let dir = tempfile::tempdir().expect("tempdir");
        let missing = dir.path().join("missing.pem");
        let empty = dir.path().join("empty.pem");
        std::fs::write(&empty, "not a certificate").expect("write");
        for path in [missing, empty] {
            let error = super::StudioPgTls::with_ca_file(Some(&path))
                .err()
                .expect("an unusable CA file fails closed");
            assert!(
                error.to_string().contains("no valid PEM certificate"),
                "{error}"
            );
        }
    }

    #[test]
    fn remote_url_without_sslmode_is_accepted_as_tls_preferred() {
        let policy = policy_for_dsn("postgres://user:secret@db.example.com/studiofs");

        assert_eq!(policy.target_class, PgTargetClass::Remote);
        assert_eq!(policy.sslmode, SslMode::Prefer);
    }

    #[test]
    fn remote_keyword_dsn_with_disable_is_accepted_as_explicit_cleartext() {
        let policy =
            policy_for_dsn("host=db.example.com user=studiofs password=secret sslmode=disable");

        assert_eq!(policy.target_class, PgTargetClass::Remote);
        assert_eq!(policy.sslmode, SslMode::Disable);
    }

    #[test]
    fn remote_dsn_with_require_is_accepted() {
        let policy =
            policy_for_dsn("postgres://user:secret@db.example.com/studiofs?sslmode=require");

        assert_eq!(policy.target_class, PgTargetClass::Remote);
        assert_eq!(policy.sslmode, SslMode::Require);
    }

    #[test]
    fn transport_policy_uses_driver_parsed_sslmode() {
        let config = parse_postgres_config(
            "host=db.example.com user=studiofs sslmode=prefer sslmode=require",
        )
        .expect("parse postgres config");
        let policy = inspect_postgres_transport_policy(&config);

        assert_eq!(policy.sslmode, SslMode::Require);
    }

    #[test]
    fn loopback_dsn_with_disable_is_accepted() {
        let ipv4_policy =
            policy_for_dsn("postgres://user:secret@127.42.0.7:5432/studiofs?sslmode=disable");
        assert_eq!(ipv4_policy.target_class, PgTargetClass::Local);
        assert_eq!(ipv4_policy.sslmode, SslMode::Disable);

        let ipv6_policy =
            policy_for_dsn("host=::1 port=5432 user=studiofs password=secret sslmode=disable");
        assert_eq!(ipv6_policy.target_class, PgTargetClass::Local);
        assert_eq!(ipv6_policy.sslmode, SslMode::Disable);
    }

    #[test]
    fn ipv4_mapped_loopback_dsn_with_disable_is_accepted() {
        let policy = policy_for_dsn(
            "postgres://user:secret@[::ffff:127.0.0.1]:5432/studiofs?sslmode=disable",
        );

        assert_eq!(policy.target_class, PgTargetClass::Local);
        assert_eq!(policy.sslmode, SslMode::Disable);
    }

    #[test]
    fn ipv4_compatible_loopback_host_is_local() {
        assert_eq!(classify_host("::127.0.0.1"), PgTargetClass::Local);
    }

    #[test]
    fn hostaddr_classifies_by_address_but_displays_host_name() {
        let policy =
            policy_for_dsn("host=db.example.com hostaddr=10.1.2.3 user=studiofs sslmode=disable");

        assert_eq!(policy.target_class, PgTargetClass::Remote);
        assert_eq!(policy.display_host, "db.example.com");
    }

    #[test]
    fn rewritten_pg_dsns_preserve_interpretable_transport_options() {
        let url_dsns = resolve_studiofs_pg_dsns(
            "postgres://user:secret@db.example.com/original?sslmode=require",
        )
        .expect("resolve url dsn");
        let keyword_dsns = resolve_studiofs_pg_dsns(
            "host=127.0.0.1 user=studiofs password=secret dbname=original sslmode=disable",
        )
        .expect("resolve keyword dsn");

        for dsn in [&url_dsns.admin_dsn, &url_dsns.metadata_dsn] {
            let policy = policy_for_dsn(dsn);
            assert_eq!(policy.target_class, PgTargetClass::Remote);
            assert_eq!(policy.sslmode, SslMode::Require);
        }
        for dsn in [&keyword_dsns.admin_dsn, &keyword_dsns.metadata_dsn] {
            let policy = policy_for_dsn(dsn);
            assert_eq!(policy.target_class, PgTargetClass::Local);
            assert_eq!(policy.sslmode, SslMode::Disable);
        }
    }

    #[test]
    fn transport_unavailability_excludes_reachable_session_mismatch() {
        assert!(is_transport_unavailable(&std::io::Error::new(
            std::io::ErrorKind::ConnectionRefused,
            "connection refused",
        )));
        let timeout = std::io::Error::new(std::io::ErrorKind::TimedOut, "connection timed out");
        assert!(is_transport_timeout(&timeout));
        assert!(!is_transport_unavailable(&timeout));
        assert!(is_transport_unavailable(&std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "could not resolve any addresses",
        )));
        assert!(is_transport_unavailable(&std::io::Error::other(
            "failed to lookup address information",
        )));
        #[cfg(windows)]
        for code in [11001, 11002, 11003, 11004] {
            assert!(is_transport_unavailable(
                &std::io::Error::from_raw_os_error(code)
            ));
        }
        assert!(!is_transport_unavailable(&std::io::Error::other(
            "certificate verify failed",
        )));
        assert!(!is_transport_unavailable(&std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "database does not allow writes",
        )));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires TLS PostgreSQL backend (set STUDIOFS_TEST_PG_TLS_DSN or .env)"]
    async fn tls_postgres_fixture_connects_when_configured() {
        load_test_env();
        let Ok(dsn) = std::env::var("STUDIOFS_TEST_PG_TLS_DSN") else {
            eprintln!("skipping TLS PostgreSQL fixture: STUDIOFS_TEST_PG_TLS_DSN is not set");
            return;
        };
        if dsn.trim().is_empty() {
            eprintln!("skipping TLS PostgreSQL fixture: STUDIOFS_TEST_PG_TLS_DSN is empty");
            return;
        }

        let (client, connection) = connect_studiofs_postgres(&dsn)
            .await
            .expect("connect to TLS PostgreSQL fixture");
        let connection_task = tokio::spawn(connection);

        client
            .simple_query("SELECT 1")
            .await
            .expect("TLS PostgreSQL fixture query");
        drop(client);
        connection_task
            .await
            .expect("TLS PostgreSQL connection task should join")
            .expect("TLS PostgreSQL connection should close cleanly");
    }
}
