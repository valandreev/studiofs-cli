use super::{
    AsyncConnectionConfig, BoxedTransport, MultiplexedConnection, RedisAdmission, RedisEndpoint,
    RedisTransportError, build_tls, evaluate_admission, probe_server,
};
use crate::{
    redis_engine::{
        GlobalKeys, RedisKeyPrefix, VolumeKeys, keyspace::validate_layout_registry,
        lua_library::studiofs_meta_v1_checksum,
    },
    schema::FormatInfo,
    shared_metadata::doctor::Failure,
};

fn classify(error: redis::RedisError) -> Failure {
    match error.code() {
        Some("NOPERM") => Failure::Permission,
        Some("NOAUTH" | "WRONGPASS") => Failure::Authentication,
        Some("WRONGTYPE") => Failure::Incompatible,
        _ if error.kind() == redis::ErrorKind::AuthenticationFailed => Failure::Authentication,
        _ if error.is_timeout() => Failure::Timeout,
        _ if error.is_io_error() => Failure::Connection,
        _ => Failure::Inconclusive,
    }
}

pub(crate) async fn inspect(info: &FormatInfo) -> Result<(), Failure> {
    let config = info.metadata.redis.as_ref().ok_or(Failure::Configuration)?;
    let prefix = RedisKeyPrefix::new(&config.key_prefix).map_err(|_| Failure::Configuration)?;
    let keys = VolumeKeys::new(&prefix, config.volume_id).map_err(|_| Failure::Configuration)?;
    let endpoint = RedisEndpoint::parse(&config.url).map_err(|_| Failure::Configuration)?;
    let tls_endpoint = endpoint.clone();
    let tls = tokio::task::spawn_blocking(move || build_tls(&tls_endpoint))
        .await
        .map_err(|_| Failure::Inconclusive)?
        .map_err(|_| Failure::Tls)?;
    let addresses = tokio::net::lookup_host((endpoint.host(), endpoint.port()))
        .await
        .map_err(|_| Failure::Dns)?
        .collect::<Vec<_>>();
    let tcp = tokio::net::TcpStream::connect(&addresses[..])
        .await
        .map_err(|_| Failure::Connection)?;
    let stream: BoxedTransport = match tls {
        Some(tls) => Box::pin(
            tls.connector
                .connect(tls.server_name, tcp)
                .await
                .map_err(|_| Failure::Tls)?,
        ),
        None => Box::pin(tcp),
    };
    let (mut conn, driver) = MultiplexedConnection::new_with_config(
        &endpoint.connection_info(),
        stream,
        AsyncConnectionConfig::new(),
    )
    .await
    .map_err(classify)?;
    let read = async {
        let facts = probe_server(&mut conn, &endpoint)
            .await
            .map_err(|error| match error {
                RedisTransportError::Authentication { .. } => Failure::Permission,
                RedisTransportError::Unavailable { .. } => Failure::Connection,
                _ => Failure::Inconclusive,
            })?;
        let admission = evaluate_admission(&facts, &endpoint).map_err(|_| Failure::Incompatible)?;
        let layout = redis::cmd("HGETALL")
            .arg(GlobalKeys::new(&prefix).layout)
            .query_async(&mut conn)
            .await
            .map_err(classify)?;
        validate_layout_registry(&layout, &studiofs_meta_v1_checksum())
            .map_err(|_| Failure::Incompatible)?;
        let fields: Vec<Option<String>> = redis::cmd("HMGET")
            .arg(keys.meta)
            .arg(&["name", "uuid", "state", "metadata_format_version"])
            .query_async(&mut conn)
            .await
            .map_err(classify)?;
        if fields.iter().all(Option::is_none) {
            return Err(Failure::Missing);
        }
        if fields
            != [
                Some(info.name.clone()),
                Some(info.uuid.clone()),
                Some("active".into()),
                Some(info.format_version.to_string()),
            ]
        {
            return Err(Failure::Incompatible);
        }
        if matches!(admission, RedisAdmission::ReadOnly { .. }) {
            return Err(Failure::Inconclusive);
        }
        Ok(())
    };
    tokio::select! {
        result = read => result,
        () = driver => Err(Failure::Connection),
    }
}
