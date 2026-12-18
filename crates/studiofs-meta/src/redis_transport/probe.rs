//! Startup / per-connection server admission probe (fail closed).

use std::collections::HashMap;

use redis::aio::MultiplexedConnection;
use redis::{FromRedisValue, Value};

use super::{RedisEndpoint, RedisTransportError, RedisTransportResult};
use crate::shared_metadata::error::RedactedBackendMessage;

/// Minimum Redis OSS version (`redis_version`) for shared metadata.
const REDIS_MINIMUM: (u32, u32, u32) = (8, 0, 3);
/// Minimum Valkey version (`valkey_version`) for shared metadata.
const VALKEY_MINIMUM: (u32, u32, u32) = (8, 1, 3);

/// Identified server implementation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RedisServerKind {
    /// Redis OSS (`redis_version`, no `valkey_version`).
    Redis,
    /// Valkey (`valkey_version` or `server_name:valkey`).
    Valkey,
    /// Anything else. Always refused.
    Unknown,
}

/// Facts gathered from `INFO` and `CONFIG GET`. `None` means unreadable (ACL) or absent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedisServerFacts {
    /// Server implementation.
    pub kind: RedisServerKind,
    /// Implementation version `(major, minor, patch)`.
    pub version: Option<(u32, u32, u32)>,
    /// `redis_mode` from `INFO server` (`standalone`, `cluster`, `sentinel`).
    pub mode: Option<String>,
    /// `aof_enabled` from `INFO persistence`.
    pub aof_enabled: Option<bool>,
    /// `CONFIG GET appendfsync`.
    pub appendfsync: Option<String>,
    /// `CONFIG GET no-appendfsync-on-rewrite`.
    pub no_appendfsync_on_rewrite: Option<String>,
    /// `CONFIG GET maxmemory-policy`, else `maxmemory_policy` from `INFO memory`.
    pub maxmemory_policy: Option<String>,
    /// `used_memory` bytes from `INFO memory`; reported, never used for admission.
    pub used_memory: Option<u64>,
    /// `maxmemory` bytes from `INFO memory`; `Some(0)` means no limit.
    pub maxmemory: Option<u64>,
}

/// Admission decision for a server that passed the hard checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RedisAdmission {
    /// Every startup condition is proven; read-write mounts may proceed
    /// (each publication still needs its own `WAITAOF` proof).
    ReadWrite,
    /// The server is safe to read but a read-write condition is unprovable.
    ReadOnly {
        /// Actionable reason read-write was refused.
        reason: String,
    },
}

/// Applies the fail-closed admission rules to gathered facts.
pub fn evaluate_admission(
    facts: &RedisServerFacts,
    endpoint: &RedisEndpoint,
) -> RedisTransportResult<RedisAdmission> {
    evaluate_admission_for(facts, &endpoint.to_string())
}

/// Gathers [`RedisServerFacts`] on an established connection.
pub async fn probe_server(
    conn: &mut MultiplexedConnection,
    endpoint: &RedisEndpoint,
) -> RedisTransportResult<RedisServerFacts> {
    probe_server_raw(conn)
        .await
        .map_err(|error| classify_redis_error(endpoint, &error))
}

// Doctor needs the original reply code before transport admission combines
// credential rejection and ACL failures into one category.
pub(super) async fn probe_server_raw(
    conn: &mut MultiplexedConnection,
) -> redis::RedisResult<RedisServerFacts> {
    let server_text = redis::cmd("INFO")
        .arg("server")
        .query_async::<String>(conn)
        .await?;
    let server = parse_info(&server_text);
    let (kind, version) = identify(&server);
    let mode = server_mode(&server);

    // Unknown is refused by `evaluate_admission`; skip the optional probes.
    if kind == RedisServerKind::Unknown {
        return Ok(RedisServerFacts {
            kind,
            version,
            mode,
            aof_enabled: None,
            appendfsync: None,
            no_appendfsync_on_rewrite: None,
            maxmemory_policy: None,
            used_memory: None,
            maxmemory: None,
        });
    }

    let persistence: Option<String> =
        optional_reply(conn, redis::cmd("INFO").arg("persistence")).await?;
    let aof_enabled = persistence
        .as_deref()
        .and_then(|text| parse_info(text).get("aof_enabled").copied())
        .and_then(|value| match value {
            "1" => Some(true),
            "0" => Some(false),
            _ => None,
        });

    let memory: Option<String> = optional_reply(conn, redis::cmd("INFO").arg("memory")).await?;
    let memory_info = memory.as_deref().map(parse_info).unwrap_or_default();
    let info_policy = memory_info.get("maxmemory_policy").map(|v| (*v).to_owned());
    let memory_bytes = |key: &str| memory_info.get(key).and_then(|v| v.parse().ok());

    let appendfsync_reply: Option<Value> =
        optional_reply(conn, redis::cmd("CONFIG").arg("GET").arg("appendfsync")).await?;
    let no_rewrite_reply: Option<Value> = optional_reply(
        conn,
        redis::cmd("CONFIG")
            .arg("GET")
            .arg("no-appendfsync-on-rewrite"),
    )
    .await?;
    let policy_reply: Option<Value> = optional_reply(
        conn,
        redis::cmd("CONFIG").arg("GET").arg("maxmemory-policy"),
    )
    .await?;

    Ok(RedisServerFacts {
        kind,
        version,
        mode,
        aof_enabled,
        appendfsync: appendfsync_reply.and_then(|reply| config_value(&reply, "appendfsync")),
        no_appendfsync_on_rewrite: no_rewrite_reply
            .and_then(|reply| config_value(&reply, "no-appendfsync-on-rewrite")),
        maxmemory_policy: policy_reply
            .and_then(|reply| config_value(&reply, "maxmemory-policy"))
            .or(info_policy),
        used_memory: memory_bytes("used_memory"),
        maxmemory: memory_bytes("maxmemory"),
    })
}

/// Maps a redis-rs error to the transport taxonomy without leaking server text.
///
/// Transient failures become `Unavailable`. Credential or ACL rejections
/// become `Authentication`. Other error replies become `Server`.
pub(crate) fn classify_redis_error(
    endpoint: &RedisEndpoint,
    error: &redis::RedisError,
) -> RedisTransportError {
    let endpoint_text = endpoint.to_string();
    let detail = || RedactedBackendMessage::new(error.detail().unwrap_or(error.category()));
    if error.kind() == redis::ErrorKind::AuthenticationFailed
        || matches!(error.code(), Some("NOAUTH" | "WRONGPASS" | "NOPERM"))
    {
        return RedisTransportError::Authentication {
            endpoint: endpoint_text,
            user: endpoint.username().unwrap_or("default").to_owned(),
        };
    }
    let transient = error.is_io_error()
        || error.is_timeout()
        || error.is_connection_dropped()
        || error.is_connection_refusal()
        || matches!(error.code(), Some("LOADING" | "BUSY" | "TRYAGAIN"));
    if transient {
        RedisTransportError::Unavailable {
            endpoint: endpoint_text,
            detail: detail(),
        }
    } else {
        RedisTransportError::Server {
            endpoint: endpoint_text,
            detail: detail(),
        }
    }
}

/// Admission rules in order; `endpoint` is the redacted display text.
fn evaluate_admission_for(
    facts: &RedisServerFacts,
    endpoint: &str,
) -> RedisTransportResult<RedisAdmission> {
    let (name, minimum) = match facts.kind {
        RedisServerKind::Unknown => {
            return Err(unsupported(
                endpoint,
                "cannot identify server: grant INFO to the ACL user or use Redis OSS >= 8.0.3 \
                 or Valkey >= 8.1.3"
                    .to_owned(),
            ));
        }
        RedisServerKind::Redis => ("Redis OSS", REDIS_MINIMUM),
        RedisServerKind::Valkey => ("Valkey", VALKEY_MINIMUM),
    };

    match facts.mode.as_deref() {
        Some(mode) if mode.eq_ignore_ascii_case("standalone") => {}
        Some(mode) => {
            return Err(unsupported(
                endpoint,
                format!("redis_mode {mode} is not supported; use a standalone server"),
            ));
        }
        None => {
            return Err(unsupported(
                endpoint,
                "redis_mode is not reported; cannot prove a standalone server".to_owned(),
            ));
        }
    }

    match facts.version {
        Some(found) if found >= minimum => {}
        found => {
            return Err(unsupported(
                endpoint,
                format!(
                    "{name} version found {}, required >= {}",
                    version_text(found),
                    version_text(Some(minimum))
                ),
            ));
        }
    }

    if facts.aof_enabled == Some(false) {
        return Err(unsupported(
            endpoint,
            "AOF is disabled; set appendonly yes".to_owned(),
        ));
    }
    if let Some(fsync) = facts.appendfsync.as_deref()
        && !fsync.eq_ignore_ascii_case("always")
    {
        return Err(unsupported(
            endpoint,
            format!("appendfsync is {fsync}; set appendfsync always (everysec is not supported)"),
        ));
    }
    if let Some(rewrite) = facts.no_appendfsync_on_rewrite.as_deref()
        && rewrite.eq_ignore_ascii_case("yes")
    {
        return Err(unsupported(
            endpoint,
            "no-appendfsync-on-rewrite is yes; set no-appendfsync-on-rewrite no".to_owned(),
        ));
    }
    match facts.maxmemory_policy.as_deref() {
        Some(policy) if !policy.eq_ignore_ascii_case("noeviction") => Err(unsupported(
            endpoint,
            format!(
                "maxmemory-policy is {policy}; set maxmemory-policy noeviction; eviction can \
                 silently delete metadata"
            ),
        )),
        Some(_) => Ok(RedisAdmission::ReadWrite),
        None => Ok(RedisAdmission::ReadOnly {
            reason: "maxmemory-policy is unreadable; grant the ACL user INFO (for INFO memory) \
                     or CONFIG GET maxmemory-policy to allow read-write"
                .to_owned(),
        }),
    }
}

/// Parses an `INFO` reply into `key -> value`, skipping blank and `# Section` lines.
/// Valkey 9 reports `server_mode`; Redis and older Valkey report `redis_mode`.
fn server_mode(info: &HashMap<&str, &str>) -> Option<String> {
    info.get("redis_mode")
        .or_else(|| info.get("server_mode"))
        .map(|mode| (*mode).to_owned())
}

fn parse_info(text: &str) -> HashMap<&str, &str> {
    text.lines()
        .map(|line| line.trim_end_matches('\r').trim())
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .filter_map(|line| line.split_once(':'))
        .map(|(key, value)| (key.trim(), value.trim()))
        .collect()
}

/// Parses `major.minor[.patch]`; a missing patch counts as 0.
fn parse_version(text: &str) -> Option<(u32, u32, u32)> {
    let mut parts = text.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    let patch = match parts.next() {
        Some(patch) => patch.parse().ok()?,
        None => 0,
    };
    if parts.next().is_some() {
        return None;
    }
    Some((major, minor, patch))
}

/// Identifies the server from `INFO server`. Valkey's `redis_version` is a
/// compatibility string and is never used as the Valkey version.
fn identify(info_server: &HashMap<&str, &str>) -> (RedisServerKind, Option<(u32, u32, u32)>) {
    if info_server.contains_key("valkey_version")
        || info_server
            .get("server_name")
            .is_some_and(|name| name.eq_ignore_ascii_case("valkey"))
    {
        let version = info_server
            .get("valkey_version")
            .and_then(|v| parse_version(v));
        return (RedisServerKind::Valkey, version);
    }
    if let Some(version) = info_server.get("redis_version") {
        return (RedisServerKind::Redis, parse_version(version));
    }
    (RedisServerKind::Unknown, None)
}

/// Runs one optional probe. An ACL denial yields `None`; other errors abort.
async fn optional_reply<T: FromRedisValue>(
    conn: &mut MultiplexedConnection,
    command: &mut redis::Cmd,
) -> redis::RedisResult<Option<T>> {
    match command.query_async::<T>(conn).await {
        Ok(value) => Ok(Some(value)),
        Err(error) if is_acl_denial(&error) => Ok(None),
        Err(error) => Err(error),
    }
}

/// Reads `key` from a `CONFIG GET` reply (flat RESP2 array or RESP3 map).
fn config_value(reply: &Value, key: &str) -> Option<String> {
    let text = |value: &Value| String::from_redis_value_ref(value).ok();
    match reply {
        Value::Array(items) => items
            .as_chunks::<2>()
            .0
            .iter()
            .find(|[name, _]| text(name).is_some_and(|name| name.eq_ignore_ascii_case(key)))
            .and_then(|[_, value]| text(value)),
        Value::Map(pairs) => pairs
            .iter()
            .find(|(name, _)| text(name).is_some_and(|name| name.eq_ignore_ascii_case(key)))
            .and_then(|(_, value)| text(value)),
        _ => None,
    }
}

/// `true` when the server denied the command for the ACL user.
fn is_acl_denial(error: &redis::RedisError) -> bool {
    error.code() == Some("NOPERM")
}

/// Builds an `Unsupported` error for `endpoint`.
fn unsupported(endpoint: &str, reason: String) -> RedisTransportError {
    RedisTransportError::Unsupported {
        endpoint: endpoint.to_owned(),
        reason,
    }
}

/// Renders an optional version as `x.y.z`, or `missing`.
fn version_text(version: Option<(u32, u32, u32)>) -> String {
    version.map_or_else(
        || "missing".to_owned(),
        |(major, minor, patch)| format!("{major}.{minor}.{patch}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const REDIS_8_0_3: &str = "# Server\r\nredis_version:8.0.3\r\nredis_git_sha1:00000000\r\n\
        redis_mode:standalone\r\nos:Linux\r\n\r\n";
    const VALKEY_8_1_3: &str = "# Server\r\nredis_version:7.2.4\r\nserver_name:valkey\r\n\
        valkey_version:8.1.3\r\nredis_mode:standalone\r\n";
    const ENDPOINT: &str = "redis://127.0.0.1:6379";

    #[test]
    fn mount_access_redis_denials_survive_port_mapping() {
        use crate::engine::MetaError;
        use crate::redis_engine::transport::map_transport_error;
        use crate::shared_metadata::RemoteCallContext;
        let endpoint = RedisEndpoint::parse(ENDPOINT).unwrap();
        let ctx = RemoteCallContext::with_timeout(
            std::time::Duration::from_secs(1),
            tokio_util::sync::CancellationToken::new(),
        );
        for code in [
            "WRONGPASS",
            "NOAUTH",
            "NOPERM",
            "BUSY",
            "TRYAGAIN",
            "READONLY",
            "MASTERDOWN",
            "LOADING",
            "ERR",
        ] {
            let reply = format!("-{code} sensitive detail\r\n");
            let error = redis::parse_redis_value(reply.as_bytes())
                .unwrap()
                .extract_error()
                .unwrap_err();
            let error = map_transport_error("probe", classify_redis_error(&endpoint, &error), &ctx)
                .into_meta_error();
            match code {
                "BUSY" | "TRYAGAIN" | "LOADING" => assert!(error.is_reachability_error()),
                "READONLY" | "MASTERDOWN" | "ERR" => {
                    assert!(matches!(error, MetaError::Storage(_)))
                }
                _ => {
                    assert!(
                        matches!(error, MetaError::ControllerAccessDenied),
                        "{code}: {error}"
                    );
                    assert!(!format!("{error:?} {error}").contains("sensitive"));
                }
            }
        }
    }

    fn ready_redis() -> RedisServerFacts {
        RedisServerFacts {
            kind: RedisServerKind::Redis,
            version: Some((8, 0, 3)),
            mode: Some("standalone".to_owned()),
            aof_enabled: Some(true),
            appendfsync: Some("always".to_owned()),
            no_appendfsync_on_rewrite: Some("no".to_owned()),
            maxmemory_policy: Some("noeviction".to_owned()),
            used_memory: None,
            maxmemory: None,
        }
    }

    fn ready_valkey() -> RedisServerFacts {
        RedisServerFacts {
            kind: RedisServerKind::Valkey,
            version: Some((8, 1, 3)),
            ..ready_redis()
        }
    }

    fn reason_of(result: RedisTransportResult<RedisAdmission>) -> String {
        match result {
            Err(RedisTransportError::Unsupported { reason, .. }) => reason,
            other => panic!("expected Unsupported, got {other:?}"),
        }
    }

    #[test]
    fn parse_info_reads_crlf_fixture_and_skips_sections() {
        let info = parse_info(REDIS_8_0_3);
        assert_eq!(info.get("redis_version"), Some(&"8.0.3"));
        assert_eq!(info.get("redis_mode"), Some(&"standalone"));
        assert!(!info.contains_key("# Server"));
        assert_eq!(info.len(), 4);
    }

    #[test]
    fn server_mode_reads_redis_and_valkey_9_fields() {
        // Valkey 9 renamed `redis_mode` to `server_mode`.
        const VALKEY_9_2_1: &str = "# Server\r\nredis_version:7.2.4\r\nserver_name:valkey\r\n\
            valkey_version:9.2.1\r\nserver_mode:standalone\r\n";
        assert_eq!(
            server_mode(&parse_info(REDIS_8_0_3)).as_deref(),
            Some("standalone")
        );
        assert_eq!(
            server_mode(&parse_info(VALKEY_9_2_1)).as_deref(),
            Some("standalone")
        );
        assert_eq!(server_mode(&parse_info("# Server\r\nos:Linux\r\n")), None);
    }

    #[test]
    fn parse_version_handles_patch_and_garbage() {
        assert_eq!(parse_version("8.1.3"), Some((8, 1, 3)));
        assert_eq!(parse_version("8.1"), Some((8, 1, 0)));
        assert_eq!(parse_version("8.1.3.4"), None);
        assert_eq!(parse_version("8.x.3"), None);
        assert_eq!(parse_version(""), None);
    }

    #[test]
    fn identify_each_server_kind() {
        assert_eq!(
            identify(&parse_info(REDIS_8_0_3)),
            (RedisServerKind::Redis, Some((8, 0, 3)))
        );
        // Valkey reports redis_version 7.2.4 for compatibility; it must not be used.
        assert_eq!(
            identify(&parse_info(VALKEY_8_1_3)),
            (RedisServerKind::Valkey, Some((8, 1, 3)))
        );
        assert_eq!(
            identify(&parse_info("# Server\r\nos:Linux\r\n")),
            (RedisServerKind::Unknown, None)
        );
    }

    #[test]
    fn unknown_server_is_refused() {
        let facts = RedisServerFacts {
            kind: RedisServerKind::Unknown,
            version: None,
            ..ready_redis()
        };
        let reason = reason_of(evaluate_admission_for(&facts, ENDPOINT));
        assert!(reason.contains("grant INFO"));
    }

    #[test]
    fn absent_mode_is_refused_fail_closed() {
        let facts = RedisServerFacts {
            mode: None,
            ..ready_redis()
        };
        let reason = reason_of(evaluate_admission_for(&facts, ENDPOINT));
        assert_eq!(
            reason,
            "redis_mode is not reported; cannot prove a standalone server"
        );
    }

    #[test]
    fn cluster_mode_is_refused() {
        let facts = RedisServerFacts {
            mode: Some("cluster".to_owned()),
            ..ready_redis()
        };
        let reason = reason_of(evaluate_admission_for(&facts, ENDPOINT));
        assert!(reason.contains("cluster"));
    }

    #[test]
    fn valkey_8_1_2_is_refused_with_versions_named() {
        let facts = RedisServerFacts {
            version: Some((8, 1, 2)),
            ..ready_valkey()
        };
        let reason = reason_of(evaluate_admission_for(&facts, ENDPOINT));
        assert!(reason.contains("8.1.2"));
        assert!(reason.contains("8.1.3"));
    }

    #[test]
    fn missing_version_is_refused() {
        let facts = RedisServerFacts {
            version: None,
            ..ready_redis()
        };
        let reason = reason_of(evaluate_admission_for(&facts, ENDPOINT));
        assert!(reason.contains("missing"));
    }

    #[test]
    fn redis_8_0_3_is_accepted() {
        assert_eq!(
            evaluate_admission_for(&ready_redis(), ENDPOINT),
            Ok(RedisAdmission::ReadWrite)
        );
    }

    #[test]
    fn redis_below_minimum_is_refused() {
        let facts = RedisServerFacts {
            version: Some((8, 0, 2)),
            ..ready_redis()
        };
        assert!(reason_of(evaluate_admission_for(&facts, ENDPOINT)).contains("8.0.2"));
    }

    #[test]
    fn aof_disabled_is_refused() {
        let facts = RedisServerFacts {
            aof_enabled: Some(false),
            ..ready_redis()
        };
        assert!(reason_of(evaluate_admission_for(&facts, ENDPOINT)).contains("appendonly yes"));
    }

    #[test]
    fn everysec_is_refused_and_always_is_case_insensitive() {
        let everysec = RedisServerFacts {
            appendfsync: Some("everysec".to_owned()),
            ..ready_redis()
        };
        assert!(reason_of(evaluate_admission_for(&everysec, ENDPOINT)).contains("everysec"));

        let upper = RedisServerFacts {
            appendfsync: Some("ALWAYS".to_owned()),
            ..ready_redis()
        };
        assert_eq!(
            evaluate_admission_for(&upper, ENDPOINT),
            Ok(RedisAdmission::ReadWrite)
        );
    }

    #[test]
    fn rewrite_fsync_skip_is_refused() {
        let facts = RedisServerFacts {
            no_appendfsync_on_rewrite: Some("YES".to_owned()),
            ..ready_redis()
        };
        assert!(
            reason_of(evaluate_admission_for(&facts, ENDPOINT))
                .contains("no-appendfsync-on-rewrite no")
        );
    }

    #[test]
    fn eviction_policy_is_refused() {
        let facts = RedisServerFacts {
            maxmemory_policy: Some("allkeys-lru".to_owned()),
            ..ready_redis()
        };
        assert!(reason_of(evaluate_admission_for(&facts, ENDPOINT)).contains("noeviction"));
    }

    #[test]
    fn unreadable_policy_is_read_only() {
        let facts = RedisServerFacts {
            maxmemory_policy: None,
            appendfsync: None,
            no_appendfsync_on_rewrite: None,
            aof_enabled: None,
            ..ready_redis()
        };
        match evaluate_admission_for(&facts, ENDPOINT) {
            Ok(RedisAdmission::ReadOnly { reason }) => assert!(reason.contains("INFO")),
            other => panic!("expected ReadOnly, got {other:?}"),
        }
    }

    #[test]
    fn fully_readable_valid_valkey_is_read_write() {
        assert_eq!(
            evaluate_admission_for(&ready_valkey(), ENDPOINT),
            Ok(RedisAdmission::ReadWrite)
        );
    }

    #[test]
    fn config_value_reads_resp2_array_and_resp3_map() {
        let flat = Value::Array(vec![
            Value::BulkString(b"appendfsync".to_vec()),
            Value::BulkString(b"always".to_vec()),
        ]);
        assert_eq!(
            config_value(&flat, "appendfsync"),
            Some("always".to_owned())
        );
        let map = Value::Map(vec![(
            Value::BulkString(b"maxmemory-policy".to_vec()),
            Value::BulkString(b"noeviction".to_vec()),
        )]);
        assert_eq!(
            config_value(&map, "maxmemory-policy"),
            Some("noeviction".to_owned())
        );
        assert_eq!(config_value(&Value::Array(vec![]), "appendfsync"), None);
    }
}
