//! Redis transport durability and failure handling against the run's own
//! Compose Valkey (SFS-1167).
//!
//! A managed Redis database has no AOF, restricts `CLIENT`/`CONFIG` and cannot
//! be crashed, so these checks need the server the runner owns. The scenario
//! mounts nothing; it drives `studiofs_meta::redis_transport` directly:
//!
//! - durable write: `execute_durable_write` returns `numlocal >= 1` over plain
//!   TCP and over the TLS listener (per-run CA, full certificate validation);
//! - AOF off: `WAITAOF` is refused and the re-proof revokes read-write;
//! - reconnect: a `CLIENT KILL`ed pooled connection is discarded and the next
//!   command runs on a new connection;
//! - eviction policy: `allkeys-lru` revokes read-write and durable writes fail;
//!   `noeviction` brings read-write back after the next re-proof;
//! - subscriber: a killed Pub/Sub connection makes `next_message` return
//!   `Unavailable`.
//!
//! Server config is changed with a raw admin connection and always restored.
//! The summary holds only check names and redacted transport errors, never a
//! URL or password.

use redis::aio::MultiplexedConnection;
use studiofs_meta::redis_transport::{
    RedisAdmission, RedisEndpoint, RedisPool, RedisPoolConfig, RedisTransportError,
    RedisTransportResult,
};
use tokio_util::sync::CancellationToken;

use super::metadata_chaos::{manifest_port, read_manifest};
use super::*;
use crate::infra::{
    VALKEY_FIXTURE_USER, VALKEY_SERVICE_NAME, VALKEY_TLS_DIR, VALKEY_TLS_SERVICE_NAME,
};

/// Registered scenario name.
pub const REDIS_TRANSPORT_FAILURE_HANDLING: &str = "redis-transport-failure-handling";

const SUMMARY_FILE: &str = "redis-transport-summary.json";
const KEY_PREFIX: &str = "sfs-e2e:sfs1167:";
/// Bound for every observable-state wait: a message, a disconnect, a restored proof.
const STATE_TIMEOUT: Duration = Duration::from_secs(30);
const STATE_POLL: Duration = Duration::from_millis(100);
/// Short keepalive so a dead subscriber is noticed well inside [`STATE_TIMEOUT`].
const KEEPALIVE: Duration = Duration::from_millis(500);
const CHECKS: [&str; 6] = [
    "durable-write",
    "aof-off",
    "reconnect",
    "eviction-policy",
    "subscriber-disconnect",
    "restore-server-config",
];

/// Outcome of one check: a detail line on success, the failure otherwise.
type Check = Result<String, String>;

#[derive(Debug, Clone, Copy)]
pub(in crate::scenario) struct RedisTransportFailureHandling;

impl Scenario for RedisTransportFailureHandling {
    fn definition(&self) -> ScenarioDefinition {
        ScenarioDefinition {
            name: REDIS_TRANSPORT_FAILURE_HANDLING,
            description: "Redis transport durable writes (plain and TLS), AOF-off and eviction-policy revocation, reconnect after CLIENT KILL, and subscriber disconnect against the run's Valkey",
            requires_studiofs_bin: false,
        }
    }

    fn setup(&self, context: &ScenarioContext) -> Result<(), ScenarioError> {
        fs::create_dir_all(&context.scenario_dir)?;
        Ok(())
    }

    fn run(&self, context: &ScenarioContext) -> Result<(), ScenarioError> {
        let manifest = read_manifest(context)?;
        if manifest.compose_project.is_none() {
            return Err(ScenarioError::MissingComposeInfrastructure);
        }
        let plain_port = manifest_port(&manifest, VALKEY_SERVICE_NAME)?;
        let tls_port = manifest_port(&manifest, VALKEY_TLS_SERVICE_NAME)?;
        let urls = Urls {
            plain: format!(
                "redis://{VALKEY_FIXTURE_USER}:{VALKEY_FIXTURE_USER}@127.0.0.1:{plain_port}/0"
            ),
            tls: tls_url(
                tls_port,
                &context.sandbox.join(VALKEY_TLS_DIR).join("ca.pem"),
            )?,
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let checks = runtime.block_on(run_checks(&urls));

        let failed: Vec<&str> = checks
            .iter()
            .filter(|(_, check)| check.is_err())
            .map(|(name, _)| *name)
            .collect();
        let summary = json!({
            "passed": failed.is_empty(),
            "checks": checks
                .iter()
                .map(|(name, check)| match check {
                    Ok(detail) => json!({ "name": name, "passed": true, "detail": detail }),
                    Err(error) => json!({ "name": name, "passed": false, "detail": error }),
                })
                .collect::<Vec<_>>(),
        });
        fs::write(
            context.scenario_dir.join(SUMMARY_FILE),
            serde_json::to_vec_pretty(&summary)?,
        )?;
        if failed.is_empty() {
            Ok(())
        } else {
            Err(io::Error::other(format!(
                "Redis transport checks failed: {}; see {SUMMARY_FILE}",
                failed.join(", ")
            ))
            .into())
        }
    }

    fn validate(&self, context: &ScenarioContext) -> Result<Vec<String>, ScenarioError> {
        let summary: serde_json::Value =
            serde_json::from_slice(&fs::read(context.scenario_dir.join(SUMMARY_FILE))?)?;
        validate_summary(&summary).map_err(io::Error::other)?;
        Ok(vec![format!(
            "artifacts/scenarios/{REDIS_TRANSPORT_FAILURE_HANDLING}/{SUMMARY_FILE}"
        )])
    }

    fn cleanup(&self, _context: &ScenarioContext) -> Result<(), ScenarioError> {
        Ok(())
    }

    fn supported_meta_backends(&self) -> &'static [MetaBackend] {
        &[MetaBackend::Valkey]
    }
}

/// Requires every check, in order, to be present and passed.
fn validate_summary(summary: &serde_json::Value) -> Result<(), String> {
    let names: Vec<(&str, bool)> = summary["checks"]
        .as_array()
        .map(|checks| {
            checks
                .iter()
                .map(|check| {
                    (
                        check["name"].as_str().unwrap_or(""),
                        check["passed"].as_bool() == Some(true),
                    )
                })
                .collect()
        })
        .unwrap_or_default();
    let expected: Vec<(&str, bool)> = CHECKS.iter().map(|name| (*name, true)).collect();
    if summary["passed"].as_bool() == Some(true) && names == expected {
        Ok(())
    } else {
        Err(format!(
            "Redis transport summary does not pass every check {CHECKS:?}: {}",
            summary["checks"]
        ))
    }
}

/// Connection URLs of the run's Valkey. They carry the fixture password, so
/// they never reach a message, log or artifact.
struct Urls {
    plain: String,
    tls: String,
}

fn tls_url(port: u16, ca: &Path) -> Result<String, ScenarioError> {
    let ca = std::path::absolute(ca)?.display().to_string();
    // Percent-encoding, not form encoding: the DSN parser does not read `+` as a space.
    let ca = percent_encoding::utf8_percent_encode(&ca, percent_encoding::NON_ALPHANUMERIC);
    Ok(format!(
        "rediss://{VALKEY_FIXTURE_USER}:{VALKEY_FIXTURE_USER}@127.0.0.1:{port}/0?tls_ca_file={ca}"
    ))
}

async fn run_checks(urls: &Urls) -> Vec<(&'static str, Check)> {
    let cancel = CancellationToken::new();
    let mut checks = vec![
        (CHECKS[0], durable_write(urls, &cancel).await),
        (CHECKS[1], aof_off(&urls.plain, &cancel).await),
        (CHECKS[2], reconnect(&urls.plain, &cancel).await),
        (CHECKS[3], eviction_policy(&urls.plain, &cancel).await),
        (CHECKS[4], subscriber_disconnect(&urls.plain, &cancel).await),
    ];
    // The checks restore their own changes; this is the safety net for later scenarios.
    checks.push((CHECKS[5], restore_server_config(&urls.plain, &cancel).await));
    checks
}

fn pool_config() -> RedisPoolConfig {
    RedisPoolConfig {
        durability_anchor_key: format!("{KEY_PREFIX}anchor:{}", uuid::Uuid::new_v4()),
        keepalive_interval: KEEPALIVE,
        ..RedisPoolConfig::default()
    }
}

async fn connect(url: &str, config: RedisPoolConfig) -> RedisTransportResult<RedisPool> {
    let endpoint = RedisEndpoint::parse(url)?;
    RedisPool::connect(endpoint, config, &CancellationToken::new()).await
}

async fn connect_admitted(
    label: &str,
    url: &str,
    config: RedisPoolConfig,
) -> Result<RedisPool, String> {
    connect(url, config)
        .await
        .map_err(|error| format!("{label}: connect failed: {error}"))
}

/// A raw admin connection outside the product's admission rules, so it can
/// still restore the server config while the transport refuses it.
async fn admin(url: &str) -> Result<MultiplexedConnection, String> {
    let client =
        redis::Client::open(url).map_err(|error| format!("admin client: {:?}", error.kind()))?;
    bounded("admin connect", client.get_multiplexed_async_connection()).await
}

async fn bounded<T>(
    label: &str,
    future: impl std::future::Future<Output = redis::RedisResult<T>>,
) -> Result<T, String> {
    match tokio::time::timeout(STATE_TIMEOUT, future).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(error)) => Err(format!("{label} failed: {:?}", error.kind())),
        Err(_) => Err(format!("{label} timed out after {STATE_TIMEOUT:?}")),
    }
}

async fn admin_cmd<T: redis::FromRedisValue>(
    conn: &mut MultiplexedConnection,
    label: &str,
    cmd: &redis::Cmd,
) -> Result<T, String> {
    bounded(label, cmd.query_async::<T>(conn)).await
}

async fn config_set(
    conn: &mut MultiplexedConnection,
    name: &str,
    value: &str,
) -> Result<(), String> {
    let mut cmd = redis::cmd("CONFIG");
    cmd.arg("SET").arg(name).arg(value);
    admin_cmd::<String>(conn, &format!("CONFIG SET {name} {value}"), &cmd)
        .await
        .map(drop)
}

fn set_key() -> redis::Cmd {
    let mut cmd = redis::cmd("SET");
    cmd.arg(format!("{KEY_PREFIX}{}", uuid::Uuid::new_v4()))
        .arg("v");
    cmd
}

/// Polls until a re-proof admits read-write and a durable write confirms an
/// AOF fsync; returns the last `numlocal`.
async fn wait_read_write(pool: &RedisPool, cancel: &CancellationToken) -> Result<i64, String> {
    let deadline = tokio::time::Instant::now() + STATE_TIMEOUT;
    loop {
        let last = match pool.reprove_admission(cancel).await {
            Ok(RedisAdmission::ReadWrite) => {
                match pool.execute_durable_write(&set_key(), cancel).await {
                    Ok((_, outcome)) => return Ok(outcome.numlocal),
                    Err(error) => error.to_string(),
                }
            }
            Ok(other) => format!("admission {other:?}"),
            Err(error) => error.to_string(),
        };
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "read-write not restored within {STATE_TIMEOUT:?}: {last}"
            ));
        }
        tokio::time::sleep(STATE_POLL).await;
    }
}

async fn durable_write(urls: &Urls, cancel: &CancellationToken) -> Check {
    let mut details = Vec::new();
    for (label, url) in [("plain", &urls.plain), ("tls", &urls.tls)] {
        let pool = connect_admitted(label, url, pool_config()).await?;
        if !matches!(pool.admission(), RedisAdmission::ReadWrite) {
            return Err(format!("{label}: admission is {:?}", pool.admission()));
        }
        let key = format!("{KEY_PREFIX}{}", uuid::Uuid::new_v4());
        let mut set = redis::cmd("SET");
        set.arg(&key).arg(label);
        let (_, outcome) = pool
            .execute_durable_write(&set, cancel)
            .await
            .map_err(|error| format!("{label}: durable write failed: {error}"))?;
        if outcome.numlocal < 1 {
            return Err(format!("{label}: numlocal was {}", outcome.numlocal));
        }
        let mut get = redis::cmd("GET");
        get.arg(&key);
        let stored: Option<String> = pool
            .query(&get, cancel)
            .await
            .map_err(|error| format!("{label}: GET failed: {error}"))?;
        if stored.as_deref() != Some(label) {
            return Err(format!("{label}: durable write did not store the key"));
        }
        details.push(format!("{label} numlocal={}", outcome.numlocal));
    }
    Ok(details.join("; "))
}

async fn aof_off(url: &str, cancel: &CancellationToken) -> Check {
    let pool = connect_admitted("aof-off", url, pool_config()).await?;
    let mut admin = admin(url).await?;
    config_set(&mut admin, "appendonly", "no").await?;
    // Every observation is taken before the restore, so the restore always runs.
    let durable = pool.execute_durable_write(&set_key(), cancel).await;
    let reprove = pool.reprove_admission(cancel).await;
    let admission = pool.admission();
    let fresh = connect(url, pool_config()).await.map(drop);
    let restored = match config_set(&mut admin, "appendonly", "yes").await {
        Ok(()) => wait_read_write(&pool, cancel).await,
        Err(error) => Err(error),
    };

    match durable {
        Err(RedisTransportError::Unsupported { .. } | RedisTransportError::NotDurable { .. }) => {}
        other => {
            return Err(format!(
                "durable write with AOF off: expected Unsupported or NotDurable, got {}",
                outcome(&other)
            ));
        }
    }
    if !matches!(reprove, Err(RedisTransportError::Unsupported { .. })) {
        return Err(format!(
            "re-proof with AOF off: expected Unsupported, got {}",
            outcome(&reprove)
        ));
    }
    if !matches!(admission, RedisAdmission::ReadOnly { .. }) {
        return Err("admission stayed read-write with AOF off".to_owned());
    }
    if !matches!(fresh, Err(RedisTransportError::Unsupported { .. })) {
        return Err(format!(
            "fresh connect with AOF off: expected Unsupported, got {}",
            outcome(&fresh)
        ));
    }
    let numlocal = restored.map_err(|error| format!("after appendonly yes: {error}"))?;
    Ok(format!(
        "refused while AOF off; read-write restored (numlocal={numlocal})"
    ))
}

async fn reconnect(url: &str, cancel: &CancellationToken) -> Check {
    // One slot: the same pooled connection serves every command below.
    let config = RedisPoolConfig {
        max_connections: 1,
        ..pool_config()
    };
    let pool = connect_admitted("reconnect", url, config).await?;
    let mut admin = admin(url).await?;
    let mut client_id = redis::cmd("CLIENT");
    client_id.arg("ID");
    let killed_id: i64 = pool
        .query(&client_id, cancel)
        .await
        .map_err(|error| format!("CLIENT ID failed: {error}"))?;
    let mut kill = redis::cmd("CLIENT");
    kill.arg("KILL").arg("ID").arg(killed_id);
    let killed: i64 = admin_cmd(&mut admin, "CLIENT KILL ID", &kill).await?;
    if killed != 1 {
        return Err(format!(
            "CLIENT KILL matched {killed} connections, expected 1"
        ));
    }
    // The first command may observe the dead connection; it must then say Unavailable.
    let first: RedisTransportResult<String> = pool.query(&redis::cmd("PING"), cancel).await;
    if let Err(error) = &first
        && !matches!(error, RedisTransportError::Unavailable { .. })
    {
        return Err(format!(
            "first command after kill: expected Unavailable, got {error}"
        ));
    }
    let new_id: i64 = pool
        .query(&client_id, cancel)
        .await
        .map_err(|error| format!("command after reconnect failed: {error}"))?;
    if new_id == killed_id {
        return Err("the killed connection was reused".to_owned());
    }
    Ok(format!(
        "first command after kill: {}; next command ran on a new connection",
        if first.is_ok() { "ok" } else { "Unavailable" }
    ))
}

async fn eviction_policy(url: &str, cancel: &CancellationToken) -> Check {
    let pool = connect_admitted("eviction-policy", url, pool_config()).await?;
    let mut admin = admin(url).await?;
    config_set(&mut admin, "maxmemory-policy", "allkeys-lru").await?;
    let reprove = pool.reprove_admission(cancel).await;
    let admission = pool.admission();
    let durable = pool.execute_durable_write(&set_key(), cancel).await;
    let restored = match config_set(&mut admin, "maxmemory-policy", "noeviction").await {
        Ok(()) => wait_read_write(&pool, cancel).await,
        Err(error) => Err(error),
    };

    match &reprove {
        Err(RedisTransportError::Unsupported { reason, .. }) if reason.contains("noeviction") => {}
        other => {
            return Err(format!(
                "re-proof under allkeys-lru: expected Unsupported naming noeviction, got {}",
                outcome(other)
            ));
        }
    }
    if !matches!(admission, RedisAdmission::ReadOnly { .. }) {
        return Err("admission stayed read-write under allkeys-lru".to_owned());
    }
    if !matches!(durable, Err(RedisTransportError::Unsupported { .. })) {
        return Err(format!(
            "durable write under allkeys-lru: expected Unsupported, got {}",
            outcome(&durable)
        ));
    }
    let numlocal = restored.map_err(|error| format!("after noeviction: {error}"))?;
    Ok(format!(
        "revoked under allkeys-lru; read-write restored (numlocal={numlocal})"
    ))
}

async fn subscriber_disconnect(url: &str, cancel: &CancellationToken) -> Check {
    let pool = connect_admitted("subscriber", url, pool_config()).await?;
    let mut admin = admin(url).await?;
    let channel = format!("{KEY_PREFIX}{}", uuid::Uuid::new_v4());
    let mut subscriber = pool
        .subscribe(std::slice::from_ref(&channel), cancel)
        .await
        .map_err(|error| format!("subscribe failed: {error}"))?;

    // Delivery first, so the disconnect below hits a working subscription.
    let payload = format!("hello-{}", uuid::Uuid::new_v4());
    let mut publish = redis::cmd("PUBLISH");
    publish.arg(&channel).arg(&payload);
    let receivers: i64 = pool
        .query(&publish, cancel)
        .await
        .map_err(|error| format!("PUBLISH failed: {error}"))?;
    if receivers < 1 {
        return Err("PUBLISH reached no subscriber".to_owned());
    }
    let message = tokio::time::timeout(STATE_TIMEOUT, subscriber.next_message(cancel))
        .await
        .map_err(|_| format!("no message within {STATE_TIMEOUT:?}"))?
        .map_err(|error| format!("next_message failed: {error}"))?;
    let received: String = message
        .get_payload()
        .map_err(|_| "message payload is not a string".to_owned())?;
    if received != payload {
        return Err("received a different payload".to_owned());
    }

    let mut list = redis::cmd("CLIENT");
    list.arg("LIST");
    let clients: String = admin_cmd(&mut admin, "CLIENT LIST", &list).await?;
    let ids = subscriber_ids(&clients);
    let [id] = ids.as_slice() else {
        return Err(format!(
            "expected one subscribed client, found {}",
            ids.len()
        ));
    };
    let mut kill = redis::cmd("CLIENT");
    kill.arg("KILL").arg("ID").arg(*id);
    let killed: i64 = admin_cmd(&mut admin, "CLIENT KILL ID", &kill).await?;
    if killed != 1 {
        return Err(format!(
            "CLIENT KILL matched {killed} connections, expected 1"
        ));
    }
    match tokio::time::timeout(STATE_TIMEOUT, subscriber.next_message(cancel)).await {
        Ok(Err(RedisTransportError::Unavailable { .. })) => {
            Ok("killed subscriber reported Unavailable".to_owned())
        }
        Ok(Err(error)) => Err(format!(
            "killed subscriber: expected Unavailable, got {error}"
        )),
        Ok(Ok(_)) => Err("killed subscriber returned a message".to_owned()),
        Err(_) => Err(format!(
            "killed subscriber still waiting after {STATE_TIMEOUT:?}"
        )),
    }
}

/// IDs of `CLIENT LIST` entries subscribed to at least one channel.
fn subscriber_ids(client_list: &str) -> Vec<i64> {
    client_list
        .lines()
        .filter_map(|line| {
            let field = |name: &str| {
                line.split(' ')
                    .find_map(|pair| pair.strip_prefix(name)?.strip_prefix('='))
            };
            let subscribed = field("sub")?.parse::<u64>().ok()? > 0;
            subscribed.then(|| field("id")?.parse().ok()).flatten()
        })
        .collect()
}

async fn restore_server_config(url: &str, cancel: &CancellationToken) -> Check {
    let mut admin = admin(url).await?;
    config_set(&mut admin, "appendonly", "yes").await?;
    config_set(&mut admin, "maxmemory-policy", "noeviction").await?;
    let deadline = tokio::time::Instant::now() + STATE_TIMEOUT;
    let pool = loop {
        match connect(url, pool_config()).await {
            Ok(pool) => break pool,
            Err(error) if tokio::time::Instant::now() >= deadline => {
                return Err(format!("server not admitted after restore: {error}"));
            }
            Err(_) => tokio::time::sleep(STATE_POLL).await,
        }
    };
    let numlocal = wait_read_write(&pool, cancel).await?;
    Ok(format!("AOF and noeviction restored (numlocal={numlocal})"))
}

/// Short redacted description of a transport result for a failure message.
fn outcome<T>(result: &RedisTransportResult<T>) -> String {
    match result {
        Ok(_) => "success".to_owned(),
        Err(error) => error.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subscriber_ids_selects_only_subscribed_clients() {
        let list = "id=7 addr=127.0.0.1:1 fd=8 name= age=1 sub=0 psub=0 cmd=client|list\n\
                    id=9 addr=127.0.0.1:2 fd=9 name= age=1 sub=1 psub=0 cmd=subscribe\n\
                    id=11 addr=127.0.0.1:3 fd=10 name= age=1 sub=0 psub=0 ssub=0 cmd=ping\n";
        assert_eq!(subscriber_ids(list), vec![9]);
    }

    #[test]
    fn validate_summary_requires_every_check_in_order() {
        let passing = json!({
            "passed": true,
            "checks": CHECKS.iter().map(|name| json!({"name": name, "passed": true})).collect::<Vec<_>>(),
        });
        assert!(validate_summary(&passing).is_ok());

        let mut missing = passing.clone();
        missing["checks"].as_array_mut().unwrap().pop();
        assert!(validate_summary(&missing).is_err());

        let mut failed = passing.clone();
        failed["checks"][2]["passed"] = json!(false);
        assert!(validate_summary(&failed).is_err());
    }

    #[test]
    fn tls_url_keeps_the_ca_path_and_parses() {
        let url = tls_url(26380, Path::new("target/ca dir/ca.pem")).unwrap();
        let endpoint = RedisEndpoint::parse(&url).unwrap();
        let ca = endpoint.ca_file().unwrap();
        assert!(ca.is_absolute());
        assert!(ca.ends_with(Path::new("target/ca dir/ca.pem")));
    }
}
