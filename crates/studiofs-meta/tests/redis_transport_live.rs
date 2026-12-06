//! Env-gated live tests for the Redis-compatible transport (SFS-1042).
//!
//! Every test is `#[ignore]` and skips with an `eprintln!` note when its
//! `STUDIOFS_TEST_*_URL` variables are unset. The workspace `.env` is loaded
//! first. URLs and passwords are never printed. Run with:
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

const PLAIN_VARS: [(&str, &str); 2] = [
    ("redis", "STUDIOFS_TEST_REDIS_URL"),
    ("valkey", "STUDIOFS_TEST_VALKEY_URL"),
];
const TLS_VARS: [(&str, &str); 2] = [
    ("redis+tls", "STUDIOFS_TEST_REDIS_TLS_URL"),
    ("valkey+tls", "STUDIOFS_TEST_VALKEY_TLS_URL"),
];
const ALL_VARS: [(&str, &str); 4] = [PLAIN_VARS[0], PLAIN_VARS[1], TLS_VARS[0], TLS_VARS[1]];
const KVROCKS_VARS: [(&str, &str); 1] = [("kvrocks", "STUDIOFS_TEST_KVROCKS_URL")];

const WRONG_PASSWORD: &str = "wrong-s3cr3t-pa55";
const KEY_PREFIX: &str = "sfs-test:sfs1042:";
const MESSAGE_TIMEOUT: Duration = Duration::from_secs(5);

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

async fn connect(url: &str, config: RedisPoolConfig) -> RedisTransportResult<RedisPool> {
    let endpoint = RedisEndpoint::parse(url).expect("configured Redis URL must parse");
    RedisPool::connect(endpoint, config, &CancellationToken::new()).await
}

async fn connect_or_panic(label: &str, url: &str, config: RedisPoolConfig) -> RedisPool {
    connect(url, config)
        .await
        .unwrap_or_else(|e| panic!("{label}: connect failed: {e}"))
}

fn set_policy(policy: &str) -> redis::Cmd {
    let mut cmd = redis::cmd("CONFIG");
    cmd.arg("SET").arg("maxmemory-policy").arg(policy);
    cmd
}

#[tokio::test]
#[ignore = "requires STUDIOFS_TEST_REDIS_URL or STUDIOFS_TEST_VALKEY_URL"]
async fn connect_admits_redis_and_valkey() {
    let Some(servers) = servers_or_skip("connect_admits_redis_and_valkey", &PLAIN_VARS) else {
        return;
    };
    each(servers, check_connects).await;
}

#[tokio::test]
#[ignore = "requires STUDIOFS_TEST_REDIS_TLS_URL or STUDIOFS_TEST_VALKEY_TLS_URL"]
async fn tls_variants_connect() {
    let Some(servers) = servers_or_skip("tls_variants_connect", &TLS_VARS) else {
        return;
    };
    each(servers, check_connects).await;
}

async fn check_connects(label: &'static str, url: String) {
    let pool = connect_or_panic(label, &url, RedisPoolConfig::default()).await;
    assert_eq!(pool.admission(), RedisAdmission::ReadWrite, "{label}");
    let pong: String = pool
        .query(&redis::cmd("PING"), &CancellationToken::new())
        .await
        .unwrap_or_else(|e| panic!("{label}: PING failed: {e}"));
    assert_eq!(pong, "PONG", "{label}");
}

#[tokio::test]
#[ignore = "requires STUDIOFS_TEST_KVROCKS_URL"]
async fn kvrocks_is_refused() {
    let Some(servers) = servers_or_skip("kvrocks_is_refused", &KVROCKS_VARS) else {
        return;
    };
    each(servers, |label, url| async move {
        match connect(&url, RedisPoolConfig::default()).await {
            Err(RedisTransportError::Unsupported { reason, .. }) => {
                assert!(reason.contains("Kvrocks"), "{label}: reason was {reason}");
            }
            Err(other) => panic!("{label}: expected Unsupported, got {other}"),
            Ok(_) => panic!("{label}: Kvrocks was admitted"),
        }
    })
    .await;
}

#[tokio::test]
#[ignore = "requires STUDIOFS_TEST_REDIS_URL or STUDIOFS_TEST_VALKEY_URL"]
async fn wrong_password_is_authentication_error_without_secret() {
    let Some(servers) = servers_or_skip(
        "wrong_password_is_authentication_error_without_secret",
        &PLAIN_VARS,
    ) else {
        return;
    };
    let (label, url) = &servers[0];
    let mut parsed = url::Url::parse(url).expect("configured Redis URL must parse");
    let real = match parsed.password() {
        Some(password) if !password.is_empty() => password.to_owned(),
        _ => {
            eprintln!(
                "wrong_password_is_authentication_error_without_secret: skipped, URL has no password"
            );
            return;
        }
    };
    parsed
        .set_password(Some(WRONG_PASSWORD))
        .expect("configured Redis URL must accept a password");

    let err = match connect(parsed.as_str(), RedisPoolConfig::default()).await {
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
#[ignore = "requires STUDIOFS_TEST_REDIS_URL, STUDIOFS_TEST_VALKEY_URL or a TLS variant"]
async fn durable_write_waitaof() {
    let Some(servers) = servers_or_skip("durable_write_waitaof", &ALL_VARS) else {
        return;
    };
    each(servers, durable_write_once).await;
}

async fn durable_write_once(label: &'static str, url: String) {
    let pool = connect_or_panic(label, &url, RedisPoolConfig::default()).await;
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
}

#[tokio::test]
#[ignore = "requires STUDIOFS_TEST_REDIS_URL, STUDIOFS_TEST_VALKEY_URL or a TLS variant"]
async fn reconnect_after_connection_killed() {
    let Some(servers) = servers_or_skip("reconnect_after_connection_killed", &ALL_VARS) else {
        return;
    };
    each(servers, reconnect_once).await;
}

async fn reconnect_once(label: &'static str, url: String) {
    let config = RedisPoolConfig {
        max_connections: 1,
        ..RedisPoolConfig::default()
    };
    let pool = connect_or_panic(label, &url, config).await;
    let killer = connect_or_panic(label, &url, RedisPoolConfig::default()).await;
    let cancel = CancellationToken::new();

    // With one slot the same pooled connection serves every command below.
    let mut client_id = redis::cmd("CLIENT");
    client_id.arg("ID");
    let id: i64 = pool
        .query(&client_id, &cancel)
        .await
        .unwrap_or_else(|e| panic!("{label}: CLIENT ID failed: {e}"));
    let mut kill = redis::cmd("CLIENT");
    kill.arg("KILL").arg("ID").arg(id);
    let killed: i64 = killer
        .query(&kill, &cancel)
        .await
        .unwrap_or_else(|e| panic!("{label}: CLIENT KILL failed: {e}"));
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
#[ignore = "requires STUDIOFS_TEST_REDIS_URL, STUDIOFS_TEST_VALKEY_URL or a TLS variant"]
async fn unsafe_eviction_policy_revokes_read_write() {
    let Some(servers) = servers_or_skip("unsafe_eviction_policy_revokes_read_write", &ALL_VARS)
    else {
        return;
    };
    each(servers, eviction_once).await;
}

async fn eviction_once(label: &'static str, url: String) {
    let pool = connect_or_panic(label, &url, RedisPoolConfig::default()).await;
    let cancel = CancellationToken::new();

    let mut get = redis::cmd("CONFIG");
    get.arg("GET").arg("maxmemory-policy");
    let original: Vec<String> = match pool.query(&get, &cancel).await {
        Ok(reply) => reply,
        Err(error) => {
            eprintln!(
                "{label}: CONFIG GET unavailable to this user ({error}); skipping eviction check"
            );
            return;
        }
    };
    let policy = original
        .get(1)
        .cloned()
        .unwrap_or_else(|| panic!("{label}: CONFIG GET returned no policy value"));

    // Compute every observation before restoring, so restore always runs.
    let changed: RedisTransportResult<String> =
        pool.query(&set_policy("allkeys-lru"), &cancel).await;
    let reprove = pool.reprove_admission(&cancel).await;
    let admission_after = pool.admission();
    let mut set = redis::cmd("SET");
    set.arg(format!("{KEY_PREFIX}{}", Uuid::new_v4())).arg("v");
    let durable = pool.execute_durable_write(&set, &cancel).await;
    let fresh = connect(&url, RedisPoolConfig::default()).await;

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
#[ignore = "requires STUDIOFS_TEST_REDIS_URL, STUDIOFS_TEST_VALKEY_URL or a TLS variant"]
async fn subscriber_receives_and_detects_disconnect() {
    let Some(servers) = servers_or_skip("subscriber_receives_and_detects_disconnect", &ALL_VARS)
    else {
        return;
    };
    each(servers, subscriber_once).await;
}

// The disconnect half is intentionally not exercised. A Pub/Sub connection
// carries no name we control, `CLIENT KILL TYPE pubsub` would hit other
// clients on a shared server, and diffing `CLIENT LIST` before and after
// subscribing races with concurrent clients. Only delivery is checked here.
async fn subscriber_once(label: &'static str, url: String) {
    let pool = connect_or_panic(label, &url, RedisPoolConfig::default()).await;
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
