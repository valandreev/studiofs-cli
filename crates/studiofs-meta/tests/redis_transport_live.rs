//! Env-gated live tests for the Redis-compatible transport (SFS-1042).
//!
//! Every test is `#[ignore]` and skips with an `eprintln!` note when its
//! `STUDIOFS_TEST_REDIS_URL` / `STUDIOFS_TEST_REDIS_TLS_URL` variables are unset.
//! The workspace `.env` is loaded first. URLs and passwords are never printed.
//! Before a test first uses a database, that database is wiped with `FLUSHDB`,
//! but only when it is empty or holds nothing but `sfs-test:` keys; any other
//! key aborts the run untouched. Run with:
//! `cargo test -p studiofs-meta --features redis --test redis_transport_live -- --ignored`
#![cfg(feature = "redis")]

use std::future::Future;
use std::sync::Once;
use std::time::Duration;

use studiofs_meta::redis_transport::{
    RedisAdmission, RedisEndpoint, RedisPool, RedisPoolConfig, RedisTransportError,
    RedisTransportResult,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const REDIS_VARS: [(&str, &str); 1] = [("redis", "STUDIOFS_TEST_REDIS_URL")];
const TLS_VARS: [(&str, &str); 1] = [("redis+tls", "STUDIOFS_TEST_REDIS_TLS_URL")];
const ALL_VARS: [(&str, &str); 2] = [REDIS_VARS[0], TLS_VARS[0]];

const WRONG_PASSWORD: &str = "wrong-s3cr3t-pa55";
const KEY_PREFIX: &str = "sfs-test:sfs1042:";
const MESSAGE_TIMEOUT: Duration = Duration::from_secs(5);

/// Only keys under this prefix may exist in a database the suite wipes.
const TEST_NAMESPACE: &[u8] = b"sfs-test:";

/// URLs already wiped by this process. Only the URLs a running test uses are wiped.
static RESET: tokio::sync::Mutex<Vec<String>> = tokio::sync::Mutex::const_new(Vec::new());

/// Server-wide exclusion: the eviction test and each first-use `FLUSHDB` hold it
/// exclusively (two URLs may name the same database), every other test shares it.
static SERVER_CONFIG: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

fn load_env() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let path = studiofs_test_support::workspace_root().join(".env");
        if path.is_file() {
            let _ = dotenvy::from_path(&path);
        } else {
            let _ = dotenvy::dotenv();
        }
    });
}

/// Configured `(label, url)` pairs for the given variables. Values are never printed.
fn configured(vars: &[(&'static str, &'static str)]) -> Vec<(&'static str, String)> {
    load_env();
    vars.iter()
        .filter_map(|&(label, var)| {
            std::env::var(var)
                .ok()
                .filter(|value| !value.trim().is_empty())
                .map(|url| (label, url))
        })
        .collect()
}

/// Returns the configured servers, or prints a skip note and returns `None`.
fn servers_or_skip(
    test: &str,
    vars: &[(&'static str, &'static str)],
) -> Option<Vec<(&'static str, String)>> {
    let found = configured(vars);
    if found.is_empty() {
        let names: Vec<&str> = vars.iter().map(|&(_, var)| var).collect();
        eprintln!("{test}: skipped, set {} to run it", names.join(" or "));
        return None;
    }
    Some(found)
}

/// Runs one test body against every configured server, one after another.
async fn each<F, Fut>(servers: Vec<(&'static str, String)>, mut body: F)
where
    F: FnMut(&'static str, String) -> Fut,
    Fut: Future<Output = ()>,
{
    for (label, url) in servers {
        body(label, url).await;
    }
}

/// Default pool config with the durability anchor inside the test namespace.
fn test_config() -> RedisPoolConfig {
    RedisPoolConfig {
        durability_anchor_key: format!("{KEY_PREFIX}durability-anchor"),
        ..RedisPoolConfig::default()
    }
}

async fn connect(url: &str, config: RedisPoolConfig) -> RedisTransportResult<RedisPool> {
    let endpoint = RedisEndpoint::parse(url).expect("configured Redis URL must parse");
    RedisPool::connect(endpoint, config, &CancellationToken::new()).await
}

async fn connect_or_panic(label: &str, url: &str, config: RedisPoolConfig) -> RedisPool {
    connect(url, config)
        .await
        .unwrap_or_else(|e| panic!("{label}: connect failed: {e}"))
}

/// Runs `FLUSHDB` on one URL after proving the database holds only test keys.
/// Errors name only the redacted endpoint, never a key.
async fn flush_db(url: &str) -> Result<(), String> {
    let endpoint =
        RedisEndpoint::parse(url).map_err(|_| "configured URL does not parse".to_owned())?;
    let endpoint_text = endpoint.to_string();
    let cancel = CancellationToken::new();
    let pool = RedisPool::connect(endpoint, test_config(), &cancel)
        .await
        .map_err(|error| format!("FLUSHDB reset could not connect to {endpoint_text}: {error}"))?;
    let mut cursor = 0_u64;
    loop {
        let mut scan = redis::cmd("SCAN");
        scan.arg(cursor).arg("COUNT").arg(1000);
        let (next, keys): (u64, Vec<Vec<u8>>) = pool
            .query(&scan, &cancel)
            .await
            .map_err(|error| format!("SCAN before FLUSHDB failed on {endpoint_text}: {error}"))?;
        if keys.iter().any(|key| !key.starts_with(TEST_NAMESPACE)) {
            return Err(format!(
                "{endpoint_text} holds keys outside sfs-test:; refusing FLUSHDB. \
                 Point the variable at a dedicated, empty test database"
            ));
        }
        if next == 0 {
            break;
        }
        cursor = next;
    }
    pool.query::<()>(&redis::cmd("FLUSHDB"), &cancel)
        .await
        .map_err(|error| format!("FLUSHDB reset failed on {endpoint_text}: {error}"))
}

/// Wipes each URL of `servers` once per process, before the calling test uses
/// it; panics if a database holds foreign keys or the reset fails.
async fn reset_once(servers: &[(&'static str, String)]) {
    let mut done = RESET.lock().await;
    for (label, url) in servers {
        if done.contains(url) {
            continue;
        }
        // Exclusive: an aliasing URL must not be wiped under a running test.
        let _exclusive = SERVER_CONFIG.write().await;
        if let Err(message) = flush_db(url).await {
            panic!("{label}: test database reset refused: {message}");
        }
        done.push(url.clone());
    }
}

/// Skips a scenario when the server refuses an admin command (Redis Cloud restricts
/// them). Any other error is a failure.
fn skip_if_refused<T>(label: &str, command: &str, result: RedisTransportResult<T>) -> Option<T> {
    match result {
        Ok(value) => Some(value),
        Err(RedisTransportError::Server { .. }) => {
            eprintln!("{label}: {command} refused by the server, skipping this check");
            None
        }
        Err(error) => panic!("{label}: {command} failed: {error}"),
    }
}

fn set_policy(policy: &str) -> redis::Cmd {
    let mut cmd = redis::cmd("CONFIG");
    cmd.arg("SET").arg("maxmemory-policy").arg(policy);
    cmd
}

#[tokio::test]
#[ignore = "requires STUDIOFS_TEST_REDIS_URL"]
async fn connect_admits_redis() {
    let Some(servers) = servers_or_skip("connect_admits_redis", &REDIS_VARS) else {
        return;
    };
    reset_once(&servers).await;
    let _config = SERVER_CONFIG.read().await;
    each(servers, check_connects).await;
}

#[tokio::test]
#[ignore = "requires STUDIOFS_TEST_REDIS_TLS_URL"]
async fn tls_variant_connects() {
    let Some(servers) = servers_or_skip("tls_variant_connects", &TLS_VARS) else {
        return;
    };
    reset_once(&servers).await;
    let _config = SERVER_CONFIG.read().await;
    each(servers, check_connects).await;
}

async fn check_connects(label: &'static str, url: String) {
    let pool = connect_or_panic(label, &url, test_config()).await;
    assert_eq!(pool.admission(), RedisAdmission::ReadWrite, "{label}");
    let pong: String = pool
        .query(&redis::cmd("PING"), &CancellationToken::new())
        .await
        .unwrap_or_else(|e| panic!("{label}: PING failed: {e}"));
    assert_eq!(pong, "PONG", "{label}");
}

#[tokio::test]
#[ignore = "requires STUDIOFS_TEST_REDIS_URL"]
async fn wrong_password_is_authentication_error_without_secret() {
    let Some(servers) = servers_or_skip(
        "wrong_password_is_authentication_error_without_secret",
        &REDIS_VARS,
    ) else {
        return;
    };
    reset_once(&servers).await;
    let _config = SERVER_CONFIG.read().await;
    let mut selected = None;
    for (label, url) in &servers {
        let parsed = url::Url::parse(url).expect("configured Redis URL must parse");
        if let Some(password) = parsed.password().filter(|password| !password.is_empty()) {
            selected = Some((*label, url.clone(), password.to_owned()));
            break;
        }
    }
    let Some((label, url, real)) = selected else {
        eprintln!(
            "wrong_password_is_authentication_error_without_secret: skipped, no configured URL has a password"
        );
        return;
    };
    let mut parsed = url::Url::parse(&url).expect("configured Redis URL must parse");
    parsed
        .set_password(Some(WRONG_PASSWORD))
        .expect("configured Redis URL must accept a password");

    let err = match connect(parsed.as_str(), test_config()).await {
        Err(err) => err,
        Ok(_) => panic!("{label}: wrong password was accepted"),
    };
    assert!(
        matches!(err, RedisTransportError::Authentication { .. }),
        "{label}: expected Authentication, got {err:?}"
    );
    let display = format!("{err}");
    let debug = format!("{err:?}");
    for text in [&display, &debug] {
        assert!(
            !text.contains(WRONG_PASSWORD),
            "{label}: error text leaked the wrong password"
        );
        assert!(
            !text.contains(&real),
            "{label}: error text leaked the real password"
        );
    }
}

#[tokio::test]
#[ignore = "requires STUDIOFS_TEST_REDIS_URL or STUDIOFS_TEST_REDIS_TLS_URL"]
async fn durable_write_waitaof() {
    let Some(servers) = servers_or_skip("durable_write_waitaof", &ALL_VARS) else {
        return;
    };
    reset_once(&servers).await;
    let _config = SERVER_CONFIG.read().await;
    each(servers, durable_write_once).await;
}

async fn durable_write_once(label: &'static str, url: String) {
    let pool = connect_or_panic(label, &url, test_config()).await;
    let cancel = CancellationToken::new();
    let key = format!("{KEY_PREFIX}{}", Uuid::new_v4());
    let mut set = redis::cmd("SET");
    set.arg(&key).arg("v");
    let written = pool.execute_durable_write(&set, &cancel).await;
    // Cleanup runs before any assertion so a failed write does not leave the key behind.
    let deleted: RedisTransportResult<i64> = pool.query(redis::cmd("DEL").arg(&key), &cancel).await;
    let (_, outcome) = written.unwrap_or_else(|e| panic!("{label}: durable write failed: {e}"));
    assert!(
        outcome.numlocal >= 1,
        "{label}: numlocal was {}",
        outcome.numlocal
    );
    assert_eq!(
        deleted.unwrap_or_else(|e| panic!("{label}: cleanup DEL failed: {e}")),
        1,
        "{label}: durable write did not store the key"
    );

    // A no-op reply (like an idempotent `duplicate`) writes nothing itself; the
    // proof must come from the anchor write on the same connection.
    let anchor = test_config().durability_anchor_key;
    let _: RedisTransportResult<i64> = pool.query(redis::cmd("DEL").arg(&anchor), &cancel).await;
    let (_, outcome) = pool
        .execute_durable_write(redis::cmd("GET").arg(&key), &cancel)
        .await
        .unwrap_or_else(|e| panic!("{label}: no-op durable write failed: {e}"));
    assert!(
        outcome.numlocal >= 1,
        "{label}: numlocal was {}",
        outcome.numlocal
    );
    let anchored: i64 = pool
        .query(redis::cmd("DEL").arg(&anchor), &cancel)
        .await
        .unwrap_or_else(|e| panic!("{label}: anchor DEL failed: {e}"));
    assert_eq!(
        anchored, 1,
        "{label}: no-op durable write did not set the anchor"
    );
}

#[tokio::test]
#[ignore = "requires STUDIOFS_TEST_REDIS_URL or STUDIOFS_TEST_REDIS_TLS_URL"]
async fn reconnect_after_connection_killed() {
    let Some(servers) = servers_or_skip("reconnect_after_connection_killed", &ALL_VARS) else {
        return;
    };
    reset_once(&servers).await;
    let _config = SERVER_CONFIG.read().await;
    each(servers, reconnect_once).await;
}

async fn reconnect_once(label: &'static str, url: String) {
    let config = RedisPoolConfig {
        max_connections: 1,
        ..test_config()
    };
    let pool = connect_or_panic(label, &url, config).await;
    let killer = connect_or_panic(label, &url, test_config()).await;
    let cancel = CancellationToken::new();

    // With one slot the same pooled connection serves every command below.
    let mut client_id = redis::cmd("CLIENT");
    client_id.arg("ID");
    let Some(id) =
        skip_if_refused::<i64>(label, "CLIENT ID", pool.query(&client_id, &cancel).await)
    else {
        return;
    };
    let mut kill = redis::cmd("CLIENT");
    kill.arg("KILL").arg("ID").arg(id);
    let Some(killed) =
        skip_if_refused::<i64>(label, "CLIENT KILL", killer.query(&kill, &cancel).await)
    else {
        return;
    };
    assert_eq!(
        killed, 1,
        "{label}: CLIENT KILL did not match the pooled connection"
    );

    // The first command may fail (the connection is gone) or may already recover.
    let first: RedisTransportResult<String> = pool.query(&redis::cmd("PING"), &cancel).await;
    if let Err(error) = &first {
        assert!(
            matches!(error, RedisTransportError::Unavailable { .. }),
            "{label}: expected Unavailable after kill, got {error:?}"
        );
    }
    // The broken connection must have been discarded, so this reconnects.
    let second: String = pool
        .query(&redis::cmd("PING"), &cancel)
        .await
        .unwrap_or_else(|e| panic!("{label}: PING after reconnect failed: {e}"));
    assert_eq!(second, "PONG", "{label}");
}

#[tokio::test]
#[ignore = "requires STUDIOFS_TEST_REDIS_URL or STUDIOFS_TEST_REDIS_TLS_URL"]
async fn unsafe_eviction_policy_revokes_read_write() {
    let Some(servers) = servers_or_skip("unsafe_eviction_policy_revokes_read_write", &ALL_VARS)
    else {
        return;
    };
    reset_once(&servers).await;
    let _config = SERVER_CONFIG.write().await;
    each(servers, eviction_once).await;
}

async fn eviction_once(label: &'static str, url: String) {
    let pool = connect_or_panic(label, &url, test_config()).await;
    let cancel = CancellationToken::new();

    let mut get = redis::cmd("CONFIG");
    get.arg("GET").arg("maxmemory-policy");
    let Some(original) =
        skip_if_refused::<Vec<String>>(label, "CONFIG GET", pool.query(&get, &cancel).await)
    else {
        return;
    };
    let policy = original
        .get(1)
        .cloned()
        .unwrap_or_else(|| panic!("{label}: CONFIG GET returned no policy value"));

    // A refused SET changed nothing, so there is nothing to restore.
    let changed: RedisTransportResult<String> =
        pool.query(&set_policy("allkeys-lru"), &cancel).await;
    if let Err(RedisTransportError::Server { .. }) = &changed {
        eprintln!(
            "{label}: CONFIG SET maxmemory-policy refused by the server, skipping eviction check"
        );
        return;
    }

    // Compute every observation before restoring, so restore always runs once SET succeeded.
    let reprove = pool.reprove_admission(&cancel).await;
    let admission_after = pool.admission();
    let mut set = redis::cmd("SET");
    set.arg(format!("{KEY_PREFIX}{}", Uuid::new_v4())).arg("v");
    let durable = pool.execute_durable_write(&set, &cancel).await;
    let fresh = connect(&url, test_config()).await;

    let restored: RedisTransportResult<String> = pool.query(&set_policy(&policy), &cancel).await;
    assert!(
        restored.is_ok(),
        "{label}: failed to restore maxmemory-policy to {policy}; restore it manually"
    );

    assert!(
        changed.is_ok(),
        "{label}: CONFIG SET maxmemory-policy allkeys-lru failed"
    );
    match reprove {
        Err(RedisTransportError::Unsupported { reason, .. }) => {
            assert!(
                reason.contains("noeviction"),
                "{label}: reason was {reason}"
            );
        }
        other => panic!("{label}: reprove_admission expected Unsupported, got {other:?}"),
    }
    assert!(
        matches!(admission_after, RedisAdmission::ReadOnly { .. }),
        "{label}: admission still ReadWrite after eviction policy change"
    );
    assert!(
        matches!(durable, Err(RedisTransportError::Unsupported { .. })),
        "{label}: durable write was not refused while read-only"
    );
    match fresh {
        Err(RedisTransportError::Unsupported { reason, .. }) => {
            assert!(
                reason.contains("noeviction"),
                "{label}: reason was {reason}"
            );
        }
        Err(other) => panic!("{label}: fresh connect expected Unsupported, got {other}"),
        Ok(_) => panic!("{label}: fresh connect admitted while policy is allkeys-lru"),
    }
}

#[tokio::test]
#[ignore = "requires STUDIOFS_TEST_REDIS_URL or STUDIOFS_TEST_REDIS_TLS_URL"]
async fn subscriber_receives_and_detects_disconnect() {
    let Some(servers) = servers_or_skip("subscriber_receives_and_detects_disconnect", &ALL_VARS)
    else {
        return;
    };
    reset_once(&servers).await;
    let _config = SERVER_CONFIG.read().await;
    each(servers, subscriber_once).await;
}

// The disconnect half is intentionally not exercised. A Pub/Sub connection
// carries no name we control, `CLIENT KILL TYPE pubsub` would hit other
// clients on a shared server, and diffing `CLIENT LIST` before and after
// subscribing races with concurrent clients. Only delivery is checked here.
async fn subscriber_once(label: &'static str, url: String) {
    let pool = connect_or_panic(label, &url, test_config()).await;
    let cancel = CancellationToken::new();
    let channel = format!("{KEY_PREFIX}{}", Uuid::new_v4());
    let mut subscriber = pool
        .subscribe(std::slice::from_ref(&channel), &cancel)
        .await
        .unwrap_or_else(|e| panic!("{label}: subscribe failed: {e}"));

    let payload = format!("hello-{}", Uuid::new_v4());
    let mut publish = redis::cmd("PUBLISH");
    publish.arg(&channel).arg(&payload);
    let receivers: i64 = pool
        .query(&publish, &cancel)
        .await
        .unwrap_or_else(|e| panic!("{label}: PUBLISH failed: {e}"));
    assert!(receivers >= 1, "{label}: PUBLISH reached no subscriber");

    let message = tokio::time::timeout(MESSAGE_TIMEOUT, subscriber.next_message(&cancel))
        .await
        .unwrap_or_else(|_| panic!("{label}: no message within {MESSAGE_TIMEOUT:?}"))
        .unwrap_or_else(|e| panic!("{label}: next_message failed: {e}"));
    assert_eq!(message.get_channel_name(), channel, "{label}");
    let received: String = message
        .get_payload()
        .unwrap_or_else(|e| panic!("{label}: payload decode failed: {e}"));
    assert_eq!(received, payload, "{label}");
}
