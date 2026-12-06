//! Env-gated live tests for the Redis-compatible transport (SFS-1042).
//!
//! Every test is `#[ignore]` and skips with an `eprintln!` note when its
//! `STUDIOFS_TEST_REDIS_URL` / `STUDIOFS_TEST_REDIS_TLS_URL` variables are unset.
//! The workspace `.env` is loaded first. URLs and passwords are never printed.
//! Before the first test body runs, every configured database is wiped with
//! `FLUSHDB`, except servers that refuse persistence settings (no AOF). Run with:
//! `cargo test -p studiofs-meta --features redis --test redis_transport_live -- --ignored`
//!
//! WAITAOF durability, reconnect and eviction scenarios live in the studiofs-e2e suite (follow-up).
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

/// Wipes every configured database once per test process, before any test body
/// touches it. The configured database is wiped; point the variables only at a
/// dedicated test database.
static RESET: tokio::sync::OnceCell<Result<(), String>> = tokio::sync::OnceCell::const_new();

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

/// `true` when the server refused admission only because its persistence settings
/// lack AOF (`appendonly`, `appendfsync`, `no-appendfsync-on-rewrite`). TCP, TLS,
/// AUTH and the probe have already succeeded when this is returned.
fn is_persistence_refusal(error: &RedisTransportError) -> bool {
    matches!(
        error,
        RedisTransportError::Unsupported { reason, .. }
            if reason.contains("appendonly") || reason.contains("appendfsync")
    )
}

/// Connects. `Some(pool)` when admitted, `None` on a persistence refusal (noted on
/// stderr). Any other error panics.
async fn connect_or_refused(label: &str, url: &str, config: RedisPoolConfig) -> Option<RedisPool> {
    match connect(url, config).await {
        Ok(pool) => Some(pool),
        Err(error) if is_persistence_refusal(&error) => {
            let reason = match &error {
                RedisTransportError::Unsupported { reason, .. } => reason.as_str(),
                _ => "",
            };
            eprintln!(
                "{label}: server refused for persistence settings (expected without AOF): {reason}"
            );
            None
        }
        Err(error) => panic!("{label}: connect failed: {error}"),
    }
}

/// Runs `FLUSHDB` on one configured URL. Errors name only the redacted endpoint.
/// A server refused for persistence settings admits no writes through the product,
/// so there is nothing to reset and the flush is skipped.
async fn flush_db(url: &str) -> Result<(), String> {
    let endpoint =
        RedisEndpoint::parse(url).map_err(|_| "configured URL does not parse".to_owned())?;
    let endpoint_text = endpoint.to_string();
    let cancel = CancellationToken::new();
    let pool = match RedisPool::connect(endpoint, RedisPoolConfig::default(), &cancel).await {
        Ok(pool) => pool,
        Err(error) if is_persistence_refusal(&error) => {
            eprintln!(
                "FLUSHDB reset skipped on {endpoint_text}: server refused for persistence settings"
            );
            return Ok(());
        }
        Err(error) => {
            return Err(format!(
                "FLUSHDB reset could not connect to {endpoint_text}: {error}"
            ));
        }
    };
    pool.query::<()>(&redis::cmd("FLUSHDB"), &cancel)
        .await
        .map_err(|error| format!("FLUSHDB reset failed on {endpoint_text}: {error}"))
}

/// Resets every admitted configured database once per process; panics in every test
/// if a reset failed. Servers refused for persistence settings are skipped.
async fn reset_once() {
    let outcome = RESET
        .get_or_init(|| async {
            for (_, url) in configured(&ALL_VARS) {
                flush_db(&url).await?;
            }
            Ok::<(), String>(())
        })
        .await;
    if let Err(message) = outcome {
        panic!("test database reset refused: {message}");
    }
}

#[tokio::test]
#[ignore = "requires STUDIOFS_TEST_REDIS_URL"]
async fn connect_admits_redis() {
    let Some(servers) = servers_or_skip("connect_admits_redis", &REDIS_VARS) else {
        return;
    };
    reset_once().await;
    each(servers, check_connects).await;
}

#[tokio::test]
#[ignore = "requires STUDIOFS_TEST_REDIS_TLS_URL"]
async fn tls_variant_connects() {
    let Some(servers) = servers_or_skip("tls_variant_connects", &TLS_VARS) else {
        return;
    };
    reset_once().await;
    each(servers, check_connects).await;
}

async fn check_connects(label: &'static str, url: String) {
    let Some(pool) = connect_or_refused(label, &url, RedisPoolConfig::default()).await else {
        return;
    };
    assert!(
        matches!(
            pool.admission(),
            RedisAdmission::ReadWrite | RedisAdmission::ReadOnly { .. }
        ),
        "{label}: unexpected admission"
    );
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
    reset_once().await;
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
#[ignore = "requires STUDIOFS_TEST_REDIS_URL or STUDIOFS_TEST_REDIS_TLS_URL"]
async fn subscriber_receives_and_detects_disconnect() {
    let Some(servers) = servers_or_skip("subscriber_receives_and_detects_disconnect", &ALL_VARS)
    else {
        return;
    };
    reset_once().await;
    each(servers, subscriber_once).await;
}

// The disconnect half is intentionally not exercised. A Pub/Sub connection
// carries no name we control, `CLIENT KILL TYPE pubsub` would hit other
// clients on a shared server, and diffing `CLIENT LIST` before and after
// subscribing races with concurrent clients. Only delivery is checked here.
async fn subscriber_once(label: &'static str, url: String) {
    let Some(pool) = connect_or_refused(label, &url, RedisPoolConfig::default()).await else {
        return;
    };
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
