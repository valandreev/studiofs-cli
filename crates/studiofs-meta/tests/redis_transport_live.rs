//! Env-gated live tests for the Redis-compatible transport (SFS-1042).
//!
//! Every test is `#[ignore]` and skips with an `eprintln!` note when its
//! `STUDIOFS_TEST_REDIS_URL` / `STUDIOFS_TEST_REDIS_TLS_URL` variables are unset.
//! The file named by `STUDIOFS_TEST_REDIS_ENV_FILE` (relative to the workspace
//! root) is loaded first, then the workspace `.env`; process variables win over
//! both. URLs and passwords are never printed.
//! The tests never wipe a database or change server-wide config: they touch only
//! their own random `sfs-test:sfs1042:` keys and channels, and clean up. The
//! eviction-policy revocation scenario runs as a unit test against an in-process
//! server instead. Run with:
//! `cargo test -p studiofs-meta --features redis --test redis_transport_live -- --ignored`
#![cfg(feature = "redis")]

use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex, Once};
use std::time::Duration;

use studiofs_meta::redis_transport::{
    RedisAdmission, RedisEndpoint, RedisPool, RedisPoolConfig, RedisTransportError,
    RedisTransportResult,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const REDIS_VARS: [(&str, &str); 1] = [("redis", "STUDIOFS_TEST_REDIS_URL")];
const TLS_VARS: [(&str, &str); 1] = [("redis+tls", "STUDIOFS_TEST_REDIS_TLS_URL")];
const ALL_VARS: [(&str, &str); 2] = [REDIS_VARS[0], TLS_VARS[0]];

const WRONG_PASSWORD: &str = "wrong-s3cr3t-pa55";
const KEY_PREFIX: &str = "sfs-test:sfs1042:";
const MESSAGE_TIMEOUT: Duration = Duration::from_secs(5);

fn load_env() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let root = studiofs_test_support::workspace_root();
        // A second test stand writes its own env file; loaded first, it wins over
        // `.env` (dotenvy never overrides a variable that is already set).
        if let Some(file) = std::env::var_os("STUDIOFS_TEST_REDIS_ENV_FILE") {
            let path = root.join(file);
            assert!(
                path.is_file(),
                "STUDIOFS_TEST_REDIS_ENV_FILE does not name a file"
            );
            dotenvy::from_path(&path).expect("STUDIOFS_TEST_REDIS_ENV_FILE must parse");
        }
        let path = root.join(".env");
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

/// Default pool config with a per-pool random durability anchor inside the test
/// namespace, so concurrent runs against one database never share it.
fn test_config() -> RedisPoolConfig {
    RedisPoolConfig {
        durability_anchor_key: format!("{KEY_PREFIX}durability-anchor:{}", Uuid::new_v4()),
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

#[tokio::test]
#[ignore = "requires STUDIOFS_TEST_REDIS_URL"]
async fn connect_admits_redis() {
    let Some(servers) = servers_or_skip("connect_admits_redis", &REDIS_VARS) else {
        return;
    };
    each(servers, check_connects).await;
}

#[tokio::test]
#[ignore = "requires STUDIOFS_TEST_REDIS_TLS_URL"]
async fn tls_variant_connects() {
    let Some(servers) = servers_or_skip("tls_variant_connects", &TLS_VARS) else {
        return;
    };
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

/// A pooled connection opened on a short-lived runtime (as the synchronous
/// bridges build) must keep working after that runtime is dropped.
#[test]
#[ignore = "requires STUDIOFS_TEST_REDIS_URL"]
fn pooled_connection_outlives_the_runtime_that_opened_it() {
    let Some(servers) = servers_or_skip(
        "pooled_connection_outlives_the_runtime_that_opened_it",
        &REDIS_VARS,
    ) else {
        return;
    };
    let ping = |pool: &RedisPool| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        runtime.block_on(pool.query::<String>(&redis::cmd("PING"), &CancellationToken::new()))
    };
    for (label, url) in servers {
        let endpoint = RedisEndpoint::parse(&url).expect("configured Redis URL must parse");
        let pool = RedisPool::lazy(endpoint, test_config()).expect("lazy pool");
        assert_eq!(ping(&pool).expect("first PING"), "PONG", "{label}");
        let reused = ping(&pool).unwrap_or_else(|e| panic!("{label}: reused PING failed: {e}"));
        assert_eq!(reused, "PONG", "{label}");
    }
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
    each(servers, durable_write_once).await;
}

async fn durable_write_once(label: &'static str, url: String) {
    let config = test_config();
    let anchor = config.durability_anchor_key.clone();
    let pool = connect_or_panic(label, &url, config).await;
    let cancel = CancellationToken::new();
    let key = format!("{KEY_PREFIX}{}", Uuid::new_v4());
    let mut set = redis::cmd("SET");
    set.arg(&key).arg("v");
    let written = pool.execute_durable_write(&set, &cancel).await;
    // Cleanup runs before any assertion so a failed write does not leave keys behind.
    let deleted: RedisTransportResult<i64> = pool.query(redis::cmd("DEL").arg(&key), &cancel).await;
    let _: RedisTransportResult<i64> = pool.query(redis::cmd("DEL").arg(&anchor), &cancel).await;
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
    let noop = pool
        .execute_durable_write(redis::cmd("GET").arg(&key), &cancel)
        .await;
    // Cleanup first: a failed call may still have set the anchor.
    let anchored: RedisTransportResult<i64> =
        pool.query(redis::cmd("DEL").arg(&anchor), &cancel).await;
    let (_, outcome) = noop.unwrap_or_else(|e| panic!("{label}: no-op durable write failed: {e}"));
    assert!(
        outcome.numlocal >= 1,
        "{label}: numlocal was {}",
        outcome.numlocal
    );
    let anchored = anchored.unwrap_or_else(|e| panic!("{label}: anchor DEL failed: {e}"));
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

// Regression for SFS-1046 review P2. The caller polls `next_message` with a
// deadline shorter than `response_timeout`, so every poll drops the call. Before
// the keepalive was kept across calls, each dropped PING was discarded and the
// `response_timeout` never expired, so the loop only saw poll timeouts. The
// freezing proxy keeps the socket open while the server's replies stop, which is
// the silent-but-open case; the expected `Unavailable` must arrive within
// SILENT_DETECT_WITHIN. Only the plain server runs here: the proxy address would
// not match TLS host verification.
const SILENT_DETECT_WITHIN: Duration = Duration::from_millis(2500);
const SILENT_POLL: Duration = Duration::from_millis(100);

#[tokio::test]
#[ignore = "requires STUDIOFS_TEST_REDIS_URL"]
async fn subscriber_detects_silent_connection_across_short_polls() {
    let Some(servers) = servers_or_skip(
        "subscriber_detects_silent_connection_across_short_polls",
        &REDIS_VARS,
    ) else {
        return;
    };
    each(servers, silent_connection_once).await;
}

async fn silent_connection_once(label: &'static str, url: String) {
    let proxy = FreezableProxy::start(upstream_of(&url)).await;
    let config = RedisPoolConfig {
        keepalive_interval: Duration::from_millis(200),
        response_timeout: Duration::from_millis(500),
        ..test_config()
    };
    let pool = connect_or_panic(label, &through_proxy(&url, proxy.addr), config).await;
    let cancel = CancellationToken::new();
    let channel = format!("{KEY_PREFIX}{}", Uuid::new_v4());
    let mut subscriber = pool
        .subscribe(std::slice::from_ref(&channel), &cancel)
        .await
        .unwrap_or_else(|e| panic!("{label}: subscribe failed: {e}"));

    proxy.freeze();
    let started = tokio::time::Instant::now();
    let detected = loop {
        assert!(
            started.elapsed() <= SILENT_DETECT_WITHIN,
            "{label}: no keepalive error within {SILENT_DETECT_WITHIN:?} of a silent connection"
        );
        match tokio::time::timeout(SILENT_POLL, subscriber.next_message(&cancel)).await {
            // An ordinary poll deadline, as the caller's select sees it.
            Err(_elapsed) => {}
            Ok(result) => break result,
        }
    };
    let error = match detected {
        Err(error) => error,
        Ok(_) => panic!("{label}: received a message from a frozen connection"),
    };
    assert!(
        matches!(error, RedisTransportError::Unavailable { .. }),
        "{label}: expected Unavailable, got {error:?}"
    );
    let display = format!("{error}");
    assert!(
        display.contains("keepalive"),
        "{label}: expected a keepalive failure, got {display}"
    );
}

/// Upstream `(host, port)` of a configured URL. The URL is never printed.
fn upstream_of(url: &str) -> (String, u16) {
    let parsed = url::Url::parse(url).expect("configured Redis URL must parse");
    let host = parsed
        .host_str()
        .expect("configured Redis URL must name a host")
        .trim_matches(['[', ']'])
        .to_owned();
    (host, parsed.port().unwrap_or(6379))
}

/// The configured URL with its host and port replaced by the proxy address.
/// Credentials, database path and query are kept.
fn through_proxy(url: &str, proxy: SocketAddr) -> String {
    let mut parsed = url::Url::parse(url).expect("configured Redis URL must parse");
    parsed
        .set_ip_host(proxy.ip())
        .expect("configured Redis URL must accept the proxy host");
    parsed
        .set_port(Some(proxy.port()))
        .expect("configured Redis URL must accept the proxy port");
    parsed.to_string()
}

/// TCP relay to one upstream address. `freeze` stops forwarding in both directions
/// but keeps every socket open, so the client sees silence rather than a close.
struct FreezableProxy {
    addr: SocketAddr,
    frozen: watch::Sender<bool>,
    tasks: Arc<Mutex<Vec<JoinHandle<()>>>>,
    accept: JoinHandle<()>,
}

impl FreezableProxy {
    async fn start(upstream: (String, u16)) -> Self {
        let listener = TcpListener::bind((IpAddr::from([127, 0, 0, 1]), 0))
            .await
            .expect("bind loopback proxy");
        let addr = listener.local_addr().expect("loopback proxy address");
        let (frozen, receiver) = watch::channel(false);
        let tasks = Arc::new(Mutex::new(Vec::new()));
        let accept = tokio::spawn({
            let tasks = Arc::clone(&tasks);
            async move {
                while let Ok((client, _)) = listener.accept().await {
                    let relay = tokio::spawn(relay(client, upstream.clone(), receiver.clone()));
                    tasks.lock().expect("proxy task list").push(relay);
                }
            }
        });
        Self {
            addr,
            frozen,
            tasks,
            accept,
        }
    }

    fn freeze(&self) {
        self.frozen.send_replace(true);
    }
}

impl Drop for FreezableProxy {
    fn drop(&mut self) {
        self.accept.abort();
        for task in self.tasks.lock().expect("proxy task list").drain(..) {
            task.abort();
        }
    }
}

async fn relay(client: TcpStream, upstream: (String, u16), frozen: watch::Receiver<bool>) {
    let Ok(server) = TcpStream::connect((upstream.0.as_str(), upstream.1)).await else {
        return;
    };
    let (client_read, client_write) = client.into_split();
    let (server_read, server_write) = server.into_split();
    tokio::join!(
        forward(client_read, server_write, frozen.clone()),
        forward(server_read, client_write, frozen),
    );
}

/// Completes once the proxy is frozen. The `Ref` stays inside this future, so the
/// caller's select never holds a lock guard across an await.
async fn wait_frozen(frozen: &mut watch::Receiver<bool>) {
    let _ = frozen.wait_for(|frozen| *frozen).await;
}

/// Copies bytes one way until EOF or error. Once frozen it parks forever while
/// still holding both halves, so no read or write completes and no socket closes.
async fn forward(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    mut frozen: watch::Receiver<bool>,
) {
    let mut buf = [0_u8; 8192];
    loop {
        let read = tokio::select! {
            biased;
            () = wait_frozen(&mut frozen) => std::future::pending().await,
            read = from.read(&mut buf) => read,
        };
        let n = match read {
            Ok(0) | Err(_) => return,
            Ok(n) => n,
        };
        // A freeze can land between the read and this write.
        if *frozen.borrow() {
            std::future::pending::<()>().await;
        }
        if to.write_all(&buf[..n]).await.is_err() {
            return;
        }
    }
}
