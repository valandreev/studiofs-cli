use super::{StudioPgTls, parse_postgres_config, postgres_io_source};
use crate::{
    MetaError, pg_engine::migrations, schema::FormatInfo, shared_metadata::doctor::Failure,
};

fn classify(error: tokio_postgres::Error) -> Failure {
    if let Some(code) = error.code() {
        return match code.code() {
            "42501" => Failure::Permission,
            "3D000" => Failure::Missing,
            "42P01" | "42703" | "3F000" => Failure::Incompatible,
            "57014" => Failure::Timeout,
            code if code.starts_with("28") => Failure::Authentication,
            _ => Failure::Inconclusive,
        };
    }
    // The driver uses a static configuration error for a password challenge
    // without a configured password. No SQLSTATE exists in that case.
    if error.to_string() == "authentication error"
        || (error.to_string() == "invalid configuration"
            && std::error::Error::source(&error)
                .is_some_and(|e| e.to_string() == "password missing"))
    {
        return Failure::Authentication;
    }
    if error
        .to_string()
        .starts_with("error performing TLS handshake")
    {
        return Failure::Tls;
    }
    if let Some(io) = postgres_io_source(&error) {
        if io.kind() == std::io::ErrorKind::TimedOut {
            return Failure::Timeout;
        }
        if crate::shared_metadata::doctor::is_resolution_error(io) {
            return Failure::Dns;
        }
    }
    Failure::Connection
}

pub(crate) async fn inspect(info: &FormatInfo) -> Result<(), Failure> {
    let pg = info
        .metadata
        .postgres
        .as_ref()
        .filter(|p| p.volume_id > 0)
        .ok_or(Failure::Configuration)?;
    let dsn = crate::resolve_studiofs_pg_dsns(&pg.url).map_err(|_| Failure::Configuration)?;
    let config = parse_postgres_config(&dsn.metadata_dsn).map_err(|_| Failure::Configuration)?;
    let tls = tokio::task::spawn_blocking(StudioPgTls::new)
        .await
        .map_err(|_| Failure::Inconclusive)?
        .map_err(|_| Failure::Tls)?;
    let (mut client, connection) = config.connect(tls).await.map_err(classify)?;
    let read = async {
        let tx = client
            .build_transaction()
            .read_only(true)
            .start()
            .await
            .map_err(classify)?;
        // Bound server work even if the socket disappears while waiting on DDL.
        tx.batch_execute("SET LOCAL statement_timeout = '1500ms'")
            .await
            .map_err(classify)?;
        let row = tx
            .query_opt(
                "SELECT v.name, v.uuid, m.metadata_format_version FROM volumes v
             JOIN metadata_state m ON m.vol = v.vol WHERE v.vol = $1",
                &[&pg.volume_id],
            )
            .await
            .map_err(classify)?
            .ok_or(Failure::Missing)?;
        if row.try_get::<_, &str>(0).ok() != Some(info.name.as_str())
            || row.try_get::<_, &str>(1).ok() != Some(info.uuid.as_str())
            || row
                .try_get::<_, i16>(2)
                .ok()
                .and_then(|v| u16::try_from(v).ok())
                != Some(info.format_version)
        {
            return Err(Failure::Incompatible);
        }
        let (_, pending) = migrations::registered_schema_status(&tx, false)
            .await
            .map_err(schema_failure)?;
        if !pending.is_empty() {
            return Err(Failure::Incompatible);
        }
        tx.rollback().await.map_err(classify)
    };
    tokio::select! {
        result = read => result,
        _ = connection => Err(Failure::Connection),
    }
}

fn schema_failure(error: MetaError) -> Failure {
    match error {
        MetaError::UpgradeRequired { .. } | MetaError::RepairRequired(_) => Failure::Incompatible,
        MetaError::Storage(detail) if detail.ends_with("(SQLSTATE 42501)") => Failure::Permission,
        MetaError::Storage(detail) if detail.ends_with("(SQLSTATE 57014)") => Failure::Timeout,
        MetaError::RemoteUnavailable(_) => Failure::Connection,
        MetaError::Timeout(_) => Failure::Timeout,
        _ => Failure::Inconclusive,
    }
}

#[test]
fn doctor_schema_failures() {
    assert_eq!(
        schema_failure(MetaError::Storage("opaque (SQLSTATE 42501)".into())),
        Failure::Permission
    );
    assert_eq!(
        schema_failure(MetaError::Storage("opaque (SQLSTATE 57014)".into())),
        Failure::Timeout
    );
}
#[test]
fn doctor_schema_disconnect() {
    assert_eq!(
        schema_failure(MetaError::RemoteUnavailable("opaque".into())),
        Failure::Connection
    );
}
