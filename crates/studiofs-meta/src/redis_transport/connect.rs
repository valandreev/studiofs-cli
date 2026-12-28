//! TCP/TLS connection, bounded command pool, dedicated Pub/Sub subscribers,
//! and the same-connection `WAITAOF` durable-write primitive.

pub(crate) mod doctor;

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures::StreamExt;
use redis::AsyncConnectionConfig;
use redis::aio::{MultiplexedConnection, PubSub, PubSubSink, PubSubStream};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;

use super::probe::{RedisServerFacts, classify_redis_error, evaluate_admission, probe_server};
use super::{
    RedisAdmission, RedisEndpoint, RedisTlsMode, RedisTransportError, RedisTransportResult,
};
use crate::shared_metadata::error::RedactedBackendMessage;

/// Pool and timeout configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedisPoolConfig {
    /// Maximum concurrently checked-out command connections.
    pub max_connections: usize,
    /// Bound on TCP connect + TLS handshake + AUTH/SELECT for one attempt.
    pub connect_timeout: Duration,
    /// Bound on one command round trip.
    pub response_timeout: Duration,
    /// Total connect attempts (>= 1) for transient failures.
    pub connect_attempts: u32,
    /// First retry backoff; doubles per attempt.
    pub retry_base_delay: Duration,
    /// Backoff cap.
    pub retry_max_delay: Duration,
    /// Server-side timeout passed to `WAITAOF 1 0 <ms>`.
    pub waitaof_timeout: Duration,
    /// Key that every durable write also sets on its own connection before
    /// `WAITAOF`, so the proof holds even when the command itself wrote nothing
    /// (for example an idempotent `duplicate` reply). The pool user needs write
    /// access to it.
    pub durability_anchor_key: String,
    /// Subscriber keepalive `PING` interval.
    pub keepalive_interval: Duration,
}

impl Default for RedisPoolConfig {
    fn default() -> Self {
        Self {
            max_connections: 4,
            connect_timeout: Duration::from_secs(5),
            response_timeout: Duration::from_secs(10),
            connect_attempts: 3,
            retry_base_delay: Duration::from_millis(100),
            retry_max_delay: Duration::from_secs(2),
            waitaof_timeout: Duration::from_secs(1),
            durability_anchor_key: "studiofs:durability-anchor".to_owned(),
            keepalive_interval: Duration::from_secs(15),
        }
    }
}

/// `WAITAOF` reply proving a durable write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DurableWriteOutcome {
    /// Local AOF fsync acknowledgements (>= 1 on success).
    pub numlocal: i64,
    /// Replica AOF fsync acknowledgements.
    pub numreplicas: i64,
}

/// Bounded pool of command connections to one endpoint.
pub struct RedisPool {
    endpoint: RedisEndpoint,
    config: RedisPoolConfig,
    permits: Arc<Semaphore>,
    idle: Mutex<Vec<MultiplexedConnection>>,
    admission: Mutex<RedisAdmission>,
    tls: Option<TlsSetup>,
}

/// Transport abstraction over a plain or TLS TCP stream.
trait Transport: AsyncRead + AsyncWrite + Send + Unpin {}

impl<T: AsyncRead + AsyncWrite + Send + Unpin> Transport for T {}

type BoxedTransport = Pin<Box<dyn Transport>>;

/// Client TLS state built once per pool.
#[derive(Clone)]
struct TlsSetup {
    connector: tokio_rustls::TlsConnector,
    server_name: ServerName<'static>,
}

impl RedisPool {
    /// Connects, probes and admits the server. Fails closed on refusal.
    pub async fn connect(
        endpoint: RedisEndpoint,
        config: RedisPoolConfig,
        cancel: &CancellationToken,
    ) -> RedisTransportResult<Self> {
        let pool = Self::lazy(endpoint, config)?;
        let conn = pool.open_admitted(cancel).await?;
        lock(&pool.idle).push(conn);
        Ok(pool)
    }

    /// Builds the pool without contacting the server. The first command
    /// connects and proves admission; until then admission is `ReadOnly`.
    pub fn lazy(endpoint: RedisEndpoint, config: RedisPoolConfig) -> RedisTransportResult<Self> {
        let tls = build_tls(&endpoint)?;
        Ok(Self {
            permits: Arc::new(Semaphore::new(config.max_connections.max(1))),
            idle: Mutex::new(Vec::new()),
            // Replaced by the first admission proof inside `open_admitted`.
            admission: Mutex::new(RedisAdmission::ReadOnly {
                reason: "server admission has not been proven".to_owned(),
            }),
            endpoint,
            config,
            tls,
        })
    }

    /// Latest admission decision (refreshed on every new connection and [`Self::reprove_admission`]).
    #[must_use]
    pub fn admission(&self) -> RedisAdmission {
        lock(&self.admission).clone()
    }

    /// Returns the redacted display form of the configured Redis endpoint.
    #[must_use]
    pub fn endpoint_redacted(&self) -> String {
        self.endpoint.to_string()
    }

    /// Returns the pool configuration.
    #[must_use]
    pub fn config(&self) -> &RedisPoolConfig {
        &self.config
    }

    /// Runs one command on a pooled connection. Commands are never retried.
    /// Not a durable write: it neither checks admission nor issues `WAITAOF`,
    /// so metadata mutations must use [`Self::execute_durable_write`] or
    /// [`Self::execute_fcall_waitaof`].
    pub async fn query<T: redis::FromRedisValue>(
        &self,
        cmd: &redis::Cmd,
        cancel: &CancellationToken,
    ) -> RedisTransportResult<T> {
        let mut checkout = self.checkout(cancel).await?;
        let result = bounded(
            &self.endpoint,
            self.config.response_timeout,
            "command",
            cancel,
            async {
                cmd.query_async::<T>(&mut checkout.conn)
                    .await
                    .map_err(|e| classify_redis_error(&self.endpoint, &e))
            },
        )
        .await;
        checkout.observe(&result);
        result
    }

    /// Sends a mutating `FCALL` (or write command) followed immediately by
    /// `WAITAOF 1 0 <ms>` as one pipeline on one connection, without touching
    /// any external un-tagged anchor key.
    ///
    /// Requires [`RedisAdmission::ReadWrite`]. Accepts only `numlocal >= 1`.
    /// Callers handling a zero-write `duplicate` reply MUST follow up with a
    /// volume-scoped barrier write (such as `sfs_renew_session` or
    /// `sfs_touch_aof_barrier`) through this method so AOF ordering confirms
    /// the prior commit is on disk.
    pub async fn execute_fcall_waitaof(
        &self,
        cmd: &redis::Cmd,
        cancel: &CancellationToken,
    ) -> RedisTransportResult<(redis::Value, DurableWriteOutcome)> {
        self.execute_fcall_waitaof_tracked(cmd, cancel, &AtomicBool::new(false))
            .await
    }

    /// Exposes the dispatch boundary to the engine's outer deadline and cancellation guard.
    pub(crate) async fn execute_fcall_waitaof_tracked(
        &self,
        cmd: &redis::Cmd,
        cancel: &CancellationToken,
        dispatched: &AtomicBool,
    ) -> RedisTransportResult<(redis::Value, DurableWriteOutcome)> {
        let waitaof_ms = u64::try_from(self.config.waitaof_timeout.as_millis()).unwrap_or(u64::MAX);
        let mut waitaof = redis::cmd("WAITAOF");
        waitaof.arg(1).arg(0).arg(waitaof_ms);
        let mut pipe = redis::pipe();
        pipe.add_command(cmd.clone())
            .add_command(waitaof)
            .ignore_errors();

        let mut checkout = self.checkout(cancel).await?;
        if let RedisAdmission::ReadOnly { reason } = self.admission() {
            return Err(RedisTransportError::Unsupported {
                endpoint: self.endpoint.to_string(),
                reason,
            });
        }
        let result: RedisTransportResult<Vec<redis::Value>> = bounded(
            &self.endpoint,
            self.config.response_timeout,
            "durable fcall",
            cancel,
            async {
                // From the first pipeline poll onward the reply may be lost after execution.
                dispatched.store(true, Ordering::Relaxed);
                pipe.query_async::<Vec<redis::Value>>(&mut checkout.conn)
                    .await
                    .map_err(|e| classify_redis_error(&self.endpoint, &e))
            },
        )
        .await;
        checkout.observe(&result);
        parse_fcall_waitaof_replies(&self.endpoint, result?)
    }

    /// Runs `WAITAOF 1 0 <ms>` on a pooled connection to verify AOF fsync
    /// readiness. Requires [`RedisAdmission::ReadWrite`].
    pub async fn execute_waitaof(
        &self,
        cancel: &CancellationToken,
    ) -> RedisTransportResult<DurableWriteOutcome> {
        let waitaof_ms = u64::try_from(self.config.waitaof_timeout.as_millis()).unwrap_or(u64::MAX);
        let mut waitaof = redis::cmd("WAITAOF");
        waitaof.arg(1).arg(0).arg(waitaof_ms);

        let mut checkout = self.checkout(cancel).await?;
        if let RedisAdmission::ReadOnly { reason } = self.admission() {
            return Err(RedisTransportError::Unsupported {
                endpoint: self.endpoint.to_string(),
                reason,
            });
        }
        let result: RedisTransportResult<redis::Value> = bounded(
            &self.endpoint,
            self.config.response_timeout,
            "waitaof",
            cancel,
            async {
                waitaof
                    .query_async::<redis::Value>(&mut checkout.conn)
                    .await
                    .map_err(|e| classify_redis_error(&self.endpoint, &e))
            },
        )
        .await;
        checkout.observe(&result);
        parse_waitaof_reply(&self.endpoint, result?)
    }

    /// Sends `cmd`, a `SET` of the durability anchor key and `WAITAOF 1 0 <ms>`
    /// as one pipeline on one connection, and accepts only `numlocal >= 1`.
    /// Requires [`RedisAdmission::ReadWrite`].
    pub async fn execute_durable_write(
        &self,
        cmd: &redis::Cmd,
        cancel: &CancellationToken,
    ) -> RedisTransportResult<(redis::Value, DurableWriteOutcome)> {
        let waitaof_ms = u64::try_from(self.config.waitaof_timeout.as_millis()).unwrap_or(u64::MAX);
        let mut waitaof = redis::cmd("WAITAOF");
        waitaof.arg(1).arg(0).arg(waitaof_ms);
        // A `duplicate` reply writes nothing here, and `WAITAOF` only covers writes
        // made on this connection. The anchor write always lands after `cmd` (and
        // after any earlier write of the same data by another connection), and AOF
        // appends in execution order, so its fsync covers both.
        let mut anchor = redis::cmd("SET");
        anchor.arg(&self.config.durability_anchor_key).arg(1);
        // One pipeline is written in order on one connection; nothing is interleaved.
        let mut pipe = redis::pipe();
        pipe.add_command(cmd.clone())
            .add_command(anchor)
            .add_command(waitaof)
            .ignore_errors();

        // Checked after checkout so a revocation during the pool wait blocks the write.
        let mut checkout = self.checkout(cancel).await?;
        if let RedisAdmission::ReadOnly { reason } = self.admission() {
            return Err(RedisTransportError::Unsupported {
                endpoint: self.endpoint.to_string(),
                reason,
            });
        }
        let result: RedisTransportResult<Vec<redis::Value>> = bounded(
            &self.endpoint,
            self.config.response_timeout,
            "durable write",
            cancel,
            async {
                pipe.query_async::<Vec<redis::Value>>(&mut checkout.conn)
                    .await
                    .map_err(|e| classify_redis_error(&self.endpoint, &e))
            },
        )
        .await;
        checkout.observe(&result);
        parse_durable_replies(&self.endpoint, result?)
    }

    /// Re-runs the admission probe (poll-cycle `noeviction` re-proof).
    pub async fn reprove_admission(
        &self,
        cancel: &CancellationToken,
    ) -> RedisTransportResult<RedisAdmission> {
        let result: RedisTransportResult<RedisAdmission> = async {
            let mut checkout = self.checkout(cancel).await?;
            let result = bounded(
                &self.endpoint,
                self.config.response_timeout,
                "admission probe",
                cancel,
                self.prove_admission(&mut checkout.conn),
            )
            .await;
            checkout.observe(&result);
            result
        }
        .await;
        // Checkout, timeout and cancellation errors skip `prove_admission`'s own store,
        // so any failure revokes a prior ReadWrite proof here.
        if let Err(error) = &result {
            *lock(&self.admission) = RedisAdmission::ReadOnly {
                reason: error.to_string(),
            };
        }
        result
    }

    /// Opens a dedicated (unpooled) Pub/Sub connection subscribed to `channels`.
    pub async fn subscribe(
        &self,
        channels: &[String],
        cancel: &CancellationToken,
    ) -> RedisTransportResult<RedisSubscriber> {
        let mut pubsub = with_retry(&self.config, cancel, move || async move {
            let info = self.endpoint.connection_info();
            bounded(
                &self.endpoint,
                self.config.connect_timeout,
                "subscribe connect",
                cancel,
                async {
                    let stream = dial(&self.endpoint, self.tls.as_ref()).await?;
                    PubSub::new(&info, stream)
                        .await
                        .map_err(|e| classify_redis_error(&self.endpoint, &e))
                },
            )
            .await
        })
        .await?;

        for channel in channels {
            bounded(
                &self.endpoint,
                self.config.response_timeout,
                "subscribe",
                cancel,
                async {
                    pubsub
                        .subscribe(channel.as_str())
                        .await
                        .map_err(|e| classify_redis_error(&self.endpoint, &e))
                },
            )
            .await?;
        }

        let (sink, stream) = pubsub.split();
        // `interval` panics on a zero period; clamp so a zero config cannot abort.
        let keepalive = self.config.keepalive_interval.max(Duration::from_millis(1));
        let mut ticker =
            tokio::time::interval_at(tokio::time::Instant::now() + keepalive, keepalive);
        // A caller that stalls must not trigger a burst of back-to-back keepalives.
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        Ok(RedisSubscriber {
            endpoint: self.endpoint.clone(),
            sink,
            stream,
            ticker,
            response_timeout: self.config.response_timeout,
            pending_ping: None,
        })
    }

    /// Opens an admitted connection, retrying transient failures.
    /// Dedicated callers own the connection outside the idle pool and must
    /// bound their own concurrency.
    pub async fn open_admitted(
        &self,
        cancel: &CancellationToken,
    ) -> RedisTransportResult<MultiplexedConnection> {
        with_retry(&self.config, cancel, move || async move {
            let mut conn = self
                .open_multiplexed(self.config.connect_timeout, cancel)
                .await?;
            bounded(
                &self.endpoint,
                self.config.response_timeout,
                "admission probe",
                cancel,
                self.prove_admission(&mut conn),
            )
            .await?;
            Ok(conn)
        })
        .await
    }

    /// Reads [`RedisServerFacts`] on one fresh connection for an operator
    /// report. Unlike [`Self::connect`] it neither admits the server nor
    /// retries, so a misconfigured server still yields its facts.
    pub async fn probe_facts(
        &self,
        cancel: &CancellationToken,
    ) -> RedisTransportResult<RedisServerFacts> {
        let mut conn = self
            .open_multiplexed(self.config.connect_timeout, cancel)
            .await?;
        bounded(
            &self.endpoint,
            self.config.response_timeout,
            "server probe",
            cancel,
            probe_server(&mut conn, &self.endpoint),
        )
        .await
    }

    /// Probes the server, stores the admission decision, and returns it.
    async fn prove_admission(
        &self,
        conn: &mut MultiplexedConnection,
    ) -> RedisTransportResult<RedisAdmission> {
        let result = match probe_server(conn, &self.endpoint).await {
            Ok(facts) => evaluate_admission(&facts, &self.endpoint),
            Err(error) => Err(error),
        };
        // Any failed re-proof (refusal or transient) revokes an earlier ReadWrite
        // proof; the next successful probe restores it.
        *lock(&self.admission) = match &result {
            Ok(admission) => admission.clone(),
            Err(error) => RedisAdmission::ReadOnly {
                reason: error.to_string(),
            },
        };
        result
    }

    /// One unpooled connection and one read. Reuse the pool's TLS setup, never
    /// its authenticated connections, retry policy or admission state.
    #[cfg(feature = "postgres")]
    pub(crate) async fn probe_access(
        &self,
        cmd: &redis::Cmd,
        timeout: Duration,
        cancel: &CancellationToken,
    ) -> RedisTransportResult<()> {
        let mut conn = self.open_multiplexed(timeout, cancel).await?;
        cmd.query_async::<redis::Value>(&mut conn)
            .await
            .map(|_| ())
            .map_err(|error| classify_redis_error(&self.endpoint, &error))
    }

    /// Opens one multiplexed command connection for one attempt.
    async fn open_multiplexed(
        &self,
        connect_timeout: Duration,
        cancel: &CancellationToken,
    ) -> RedisTransportResult<MultiplexedConnection> {
        let info = self.endpoint.connection_info();
        let config = AsyncConnectionConfig::new()
            .set_connection_timeout(Some(connect_timeout))
            .set_response_timeout(Some(self.config.response_timeout));
        let (endpoint, tls) = (self.endpoint.clone(), self.tls.clone());
        bounded(&self.endpoint, connect_timeout, "connect", cancel, async {
            // Pooled connections outlive the caller's runtime (sync bridges
            // build short-lived ones), so the socket and its driver live on
            // the process-wide connection runtime instead.
            let task = connection_runtime(&self.endpoint)?.spawn(async move {
                let stream = dial(&endpoint, tls.as_ref()).await?;
                let (conn, driver) = MultiplexedConnection::new_with_config(&info, stream, config)
                    .await
                    .map_err(|e| classify_redis_connect_error(&endpoint, &e))?;
                // The driver ends by itself when the last connection handle is dropped.
                tokio::spawn(driver);
                Ok(conn)
            });
            // A timed-out or cancelled connect must not keep dialing.
            let _abort = AbortOnDrop(task.abort_handle());
            task.await
                .map_err(|_| unavailable(&self.endpoint, "connect task failed"))?
        })
        .await
    }

    /// Checks out a connection, opening one when the idle list is empty.
    async fn checkout(&self, cancel: &CancellationToken) -> RedisTransportResult<Checkout<'_>> {
        let permit = bounded(
            &self.endpoint,
            self.config.connect_timeout,
            "pool checkout",
            cancel,
            async {
                Arc::clone(&self.permits)
                    .acquire_owned()
                    .await
                    .map_err(|_| unavailable(&self.endpoint, "connection pool is closed"))
            },
        )
        .await?;
        let idle = lock(&self.idle).pop();
        let conn = match idle {
            Some(conn) => conn,
            None => self.open_admitted(cancel).await?,
        };
        Ok(Checkout {
            pool: self,
            conn,
            broken: false,
            _permit: permit,
        })
    }
}

/// Converts the `[cmd, WAITAOF]` replies of [`RedisPool::execute_fcall_waitaof`].
fn parse_fcall_waitaof_replies(
    endpoint: &RedisEndpoint,
    replies: Vec<redis::Value>,
) -> RedisTransportResult<(redis::Value, DurableWriteOutcome)> {
    let [write, waitaof]: [redis::Value; 2] = replies
        .try_into()
        .map_err(|_| server(endpoint, "unexpected durable fcall reply count"))?;
    let write = write
        .extract_error()
        .map_err(|e| classify_redis_error(endpoint, &e))?;
    let outcome = parse_waitaof_reply(endpoint, waitaof)?;
    Ok((write, outcome))
}

fn parse_waitaof_reply(
    endpoint: &RedisEndpoint,
    waitaof: redis::Value,
) -> RedisTransportResult<DurableWriteOutcome> {
    let as_unsupported =
        |e: &redis::RedisError, reason: &str| match classify_redis_error(endpoint, e) {
            RedisTransportError::Server { .. } => RedisTransportError::Unsupported {
                endpoint: endpoint.to_string(),
                reason: reason.to_owned(),
            },
            transient => transient,
        };
    let waitaof = waitaof.extract_error().map_err(|e| {
        as_unsupported(
            &e,
            "WAITAOF failed: enable appendonly yes and keep AOF on for shared metadata",
        )
    })?;
    let (numlocal, numreplicas): (i64, i64) = redis::FromRedisValue::from_redis_value(waitaof)
        .map_err(|_| server(endpoint, "unexpected WAITAOF reply"))?;
    if numlocal < 1 {
        return Err(RedisTransportError::NotDurable {
            endpoint: endpoint.to_string(),
            numlocal,
        });
    }
    Ok(DurableWriteOutcome {
        numlocal,
        numreplicas,
    })
}

/// Converts the `[cmd, anchor SET, WAITAOF]` replies of
/// [`RedisPool::execute_durable_write`] into the outcome. A failed anchor write
/// fails the call: without it, `WAITAOF` proves nothing for a no-op reply.
fn parse_durable_replies(
    endpoint: &RedisEndpoint,
    replies: Vec<redis::Value>,
) -> RedisTransportResult<(redis::Value, DurableWriteOutcome)> {
    let [write, anchor, waitaof]: [redis::Value; 3] = replies
        .try_into()
        .map_err(|_| server(endpoint, "unexpected durable write reply count"))?;
    let write = write
        .extract_error()
        .map_err(|e| classify_redis_error(endpoint, &e))?;
    let as_unsupported =
        |e: &redis::RedisError, reason: &str| match classify_redis_error(endpoint, e) {
            RedisTransportError::Server { .. } => RedisTransportError::Unsupported {
                endpoint: endpoint.to_string(),
                reason: reason.to_owned(),
            },
            transient => transient,
        };
    anchor.extract_error().map_err(|e| {
        as_unsupported(
            &e,
            "durability anchor write failed: grant the pool user write access to the anchor key",
        )
    })?;
    let waitaof = waitaof.extract_error().map_err(|e| {
        as_unsupported(
            &e,
            "WAITAOF failed: enable appendonly yes and keep AOF on for shared metadata",
        )
    })?;
    let (numlocal, numreplicas): (i64, i64) = redis::FromRedisValue::from_redis_value(waitaof)
        .map_err(|_| server(endpoint, "unexpected WAITAOF reply"))?;
    if numlocal < 1 {
        return Err(RedisTransportError::NotDurable {
            endpoint: endpoint.to_string(),
            numlocal,
        });
    }
    Ok((
        write,
        DurableWriteOutcome {
            numlocal,
            numreplicas,
        },
    ))
}

/// A checked-out command connection. Returns it to the idle list on drop unless broken.
struct Checkout<'a> {
    pool: &'a RedisPool,
    conn: MultiplexedConnection,
    broken: bool,
    _permit: OwnedSemaphorePermit,
}

impl Checkout<'_> {
    /// Marks the connection broken after a transient failure so it is discarded.
    fn observe<T>(&mut self, result: &RedisTransportResult<T>) {
        if matches!(result, Err(RedisTransportError::Unavailable { .. })) {
            self.broken = true;
        }
    }
}

impl Drop for Checkout<'_> {
    fn drop(&mut self) {
        if !self.broken {
            lock(&self.pool.idle).push(self.conn.clone());
        }
    }
}

/// One keepalive `PING` in flight; resolves to its failure, if any.
type KeepalivePing = Pin<Box<dyn Future<Output = RedisTransportResult<()>> + Send>>;

/// Dedicated Pub/Sub connection with keepalive `PING`.
pub struct RedisSubscriber {
    endpoint: RedisEndpoint,
    sink: PubSubSink,
    stream: PubSubStream,
    ticker: tokio::time::Interval,
    response_timeout: Duration,
    /// Keepalive started on a tick and not yet answered. It lives across
    /// `next_message` calls, so a caller that drops a call (its poll deadline
    /// fired first) keeps the deadline running instead of restarting it.
    pending_ping: Option<KeepalivePing>,
}

impl RedisSubscriber {
    /// Waits for the next message, sending a keepalive `PING` every
    /// `keepalive_interval`. A keepalive with no reply within `response_timeout`
    /// of its tick, or a closed stream, returns `Unavailable`; the caller
    /// resubscribes and polls (messages sent while disconnected are lost).
    /// Dropping this future does not cancel an in-flight keepalive.
    pub async fn next_message(
        &mut self,
        cancel: &CancellationToken,
    ) -> RedisTransportResult<redis::Msg> {
        let Self {
            endpoint,
            sink,
            stream,
            ticker,
            response_timeout,
            pending_ping,
        } = self;
        loop {
            tokio::select! {
                biased;
                () = cancel.cancelled() => return Err(RedisTransportError::Cancelled),
                // Keepalive branches come before the stream so steady or backlogged
                // traffic cannot starve them on a half-open connection.
                ping = async {
                    match pending_ping.as_mut() {
                        Some(ping) => ping.await,
                        // Disabled by the precondition below; never polled.
                        None => std::future::pending().await,
                    }
                }, if pending_ping.is_some() => {
                    *pending_ping = None;
                    ping?;
                }
                _ = ticker.tick(), if pending_ping.is_none() => {
                    *pending_ping = Some(keepalive_ping(sink, endpoint, *response_timeout));
                }
                message = stream.next() => {
                    return message.ok_or_else(|| RedisTransportError::Unavailable {
                        endpoint: endpoint.to_string(),
                        detail: RedactedBackendMessage::new("subscription stream closed"),
                    });
                }
            }
        }
    }
}

/// Starts one keepalive `PING` on a clone of the sink (clones share the
/// connection). The deadline is fixed here, at the tick, so it expires on
/// schedule even if the caller stops polling.
fn keepalive_ping(sink: &PubSubSink, endpoint: &RedisEndpoint, limit: Duration) -> KeepalivePing {
    let endpoint = endpoint.clone();
    let mut sink = sink.clone();
    // Computed now, not on first poll: the async block below is lazy.
    let deadline = tokio::time::Instant::now() + limit;
    Box::pin(async move {
        match tokio::time::timeout_at(deadline, sink.ping::<String>()).await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(e)) => Err(classify_redis_error(&endpoint, &e)),
            Err(_) => Err(unavailable(&endpoint, "keepalive PING timed out")),
        }
    })
}

/// Builds the pool's TLS state. Plain `redis://` endpoints need none.
fn build_tls(endpoint: &RedisEndpoint) -> RedisTransportResult<Option<TlsSetup>> {
    match endpoint.tls() {
        RedisTlsMode::Disabled => return Ok(None),
        RedisTlsMode::Enabled => {}
    }
    let mut roots = rustls::RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    if let Some(path) = endpoint.ca_file() {
        let mut added = 0usize;
        let certs = CertificateDer::pem_file_iter(path).map_err(|_| invalid_ca_file())?;
        for cert in certs {
            let cert = cert.map_err(|_| invalid_ca_file())?;
            roots.add(cert).map_err(|_| invalid_ca_file())?;
            added += 1;
        }
        if added == 0 {
            return Err(invalid_ca_file());
        }
    }
    let provider = rustls::crypto::ring::default_provider();
    let config = rustls::ClientConfig::builder_with_provider(provider.into())
        .with_safe_default_protocol_versions()
        .map_err(|_| {
            RedisTransportError::InvalidEndpoint("TLS protocol versions are unsupported".to_owned())
        })?
        .with_root_certificates(roots)
        .with_no_client_auth();
    let server_name = ServerName::try_from(endpoint.host().to_owned()).map_err(|_| {
        RedisTransportError::InvalidEndpoint("TLS server name is not a valid host".to_owned())
    })?;
    Ok(Some(TlsSetup {
        connector: tokio_rustls::TlsConnector::from(Arc::new(config)),
        server_name,
    }))
}

fn invalid_ca_file() -> RedisTransportError {
    RedisTransportError::InvalidEndpoint(
        "tls_ca_file is missing, unreadable, or holds no valid PEM certificate".to_owned(),
    )
}

/// Runs `attempt` up to `connect_attempts` times, backing off between transient failures.
async fn with_retry<T, F, Fut>(
    config: &RedisPoolConfig,
    cancel: &CancellationToken,
    mut attempt: F,
) -> RedisTransportResult<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = RedisTransportResult<T>>,
{
    let attempts = config.connect_attempts.max(1);
    let mut failures = 0u32;
    loop {
        match attempt().await {
            Ok(value) => return Ok(value),
            Err(error) if error.is_retryable() && failures + 1 < attempts => {
                let delay =
                    backoff_delay(config.retry_base_delay, config.retry_max_delay, failures);
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => return Err(RedisTransportError::Cancelled),
                    () = tokio::time::sleep(delay) => {}
                }
                failures += 1;
            }
            Err(error) => return Err(error),
        }
    }
}

/// `base * 2^retry`, capped at `max`.
fn backoff_delay(base: Duration, max: Duration, retry: u32) -> Duration {
    let factor = 1u32.checked_shl(retry).unwrap_or(u32::MAX);
    base.checked_mul(factor).map_or(max, |delay| delay.min(max))
}

/// Runs `fut` under cancellation and a deadline; expiry is a transient `Unavailable`.
struct AbortOnDrop(tokio::task::AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Runtime that owns every pooled connection's socket and driver task.
fn connection_runtime(
    endpoint: &RedisEndpoint,
) -> RedisTransportResult<&'static tokio::runtime::Runtime> {
    static RUNTIME: std::sync::LazyLock<std::io::Result<tokio::runtime::Runtime>> =
        std::sync::LazyLock::new(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .thread_name("studiofs-redis-io")
                .enable_all()
                .build()
        });
    RUNTIME
        .as_ref()
        .map_err(|e| unavailable(endpoint, format!("connection runtime: {e}")))
}

/// Opens TCP, then TLS when the endpoint requests it. No timeout here; callers bound it.
async fn dial(
    endpoint: &RedisEndpoint,
    tls: Option<&TlsSetup>,
) -> RedisTransportResult<BoxedTransport> {
    let tcp = TcpStream::connect((endpoint.host(), endpoint.port()))
        .await
        .map_err(|e| unavailable(endpoint, e.to_string()))?;
    tcp.set_nodelay(true)
        .map_err(|e| unavailable(endpoint, e.to_string()))?;
    match tls {
        None => {
            let stream: BoxedTransport = Box::pin(tcp);
            Ok(stream)
        }
        Some(tls) => {
            // Handshake failures are reported as Unavailable: the taxonomy has no
            // TLS variant, and the fixed detail never carries certificate contents.
            let stream = tls
                .connector
                .connect(tls.server_name.clone(), tcp)
                .await
                .map_err(|_| unavailable(endpoint, "TLS handshake failed"))?;
            let stream: BoxedTransport = Box::pin(stream);
            Ok(stream)
        }
    }
}

async fn bounded<T>(
    endpoint: &RedisEndpoint,
    limit: Duration,
    what: &str,
    cancel: &CancellationToken,
    fut: impl Future<Output = RedisTransportResult<T>>,
) -> RedisTransportResult<T> {
    tokio::select! {
        biased;
        () = cancel.cancelled() => Err(RedisTransportError::Cancelled),
        timed = tokio::time::timeout(limit, fut) => {
            timed.unwrap_or_else(|_| Err(unavailable(endpoint, format!("{what} timed out"))))
        }
    }
}

fn unavailable(endpoint: &RedisEndpoint, detail: impl AsRef<str>) -> RedisTransportError {
    RedisTransportError::Unavailable {
        endpoint: endpoint.to_string(),
        detail: RedactedBackendMessage::new(detail),
    }
}

fn classify_redis_connect_error(
    endpoint: &RedisEndpoint,
    error: &redis::RedisError,
) -> RedisTransportError {
    // A setup command can be forbidden even when the volume HGET is allowed.
    if error.code() == Some("NOPERM") {
        return server(endpoint, "Redis connection setup command denied");
    }
    classify_redis_error(endpoint, error)
}

fn server(endpoint: &RedisEndpoint, detail: impl AsRef<str>) -> RedisTransportError {
    RedisTransportError::Server {
        endpoint: endpoint.to_string(),
        detail: RedactedBackendMessage::new(detail),
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Instant;

    use super::*;

    fn closed_port() -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let port = listener.local_addr().expect("local addr").port();
        drop(listener);
        port
    }

    fn fast_config(attempts: u32) -> RedisPoolConfig {
        RedisPoolConfig {
            connect_attempts: attempts,
            retry_base_delay: Duration::from_millis(10),
            retry_max_delay: Duration::from_millis(50),
            ..RedisPoolConfig::default()
        }
    }

    #[tokio::test]
    async fn fcall_checkout_failure_is_not_dispatched() {
        use crate::redis_engine::RedisCommandTransport;
        use crate::shared_metadata::types::RemoteCallContext;

        let pool = RedisPool::lazy(
            endpoint(),
            RedisPoolConfig {
                max_connections: 1,
                connect_timeout: Duration::from_millis(50),
                ..fast_config(1)
            },
        )
        .unwrap();
        let _held = pool.permits.acquire().await.unwrap();
        let ctx = RemoteCallContext::with_timeout(Duration::from_secs(5), CancellationToken::new());
        let cmd = redis::cmd("FCALL");
        let mut waiting = RedisCommandTransport::execute_fcall_waitaof(&pool, &cmd, &ctx);
        assert!(futures::poll!(&mut waiting).is_pending());
        ctx.cancel.cancel();
        assert_eq!(
            waiting.await.unwrap_err(),
            RedisTransportError::NotDispatched(Box::new(RedisTransportError::Cancelled))
        );

        // Outer deadline, inner permit timeout, then a closed semaphore.
        for (timeout, closed) in [
            (Duration::from_millis(5), false),
            (Duration::from_secs(5), false),
            (Duration::from_secs(5), true),
        ] {
            if closed {
                pool.permits.close();
            }
            let ctx = RemoteCallContext::with_timeout(timeout, CancellationToken::new());
            let error =
                RedisCommandTransport::execute_fcall_waitaof(&pool, &redis::cmd("FCALL"), &ctx)
                    .await
                    .unwrap_err();
            assert!(error.is_retryable());
            assert!(
                matches!(error, RedisTransportError::NotDispatched(ref cause)
                if matches!(**cause, RedisTransportError::Unavailable { .. })),
                "{error:?}"
            );
        }
    }

    #[tokio::test]
    async fn saturated_checkout_times_out_and_respects_cancellation() {
        let pool = RedisPool::lazy(
            endpoint(),
            RedisPoolConfig {
                max_connections: 1,
                connect_timeout: Duration::from_millis(5),
                ..fast_config(1)
            },
        )
        .unwrap();
        let held = pool.permits.acquire().await.unwrap();
        let cancel = CancellationToken::new();
        assert!(matches!(
            pool.checkout(&cancel).await,
            Err(RedisTransportError::Unavailable { .. })
        ));
        cancel.cancel();
        assert!(matches!(
            pool.checkout(&cancel).await,
            Err(RedisTransportError::Cancelled)
        ));
        drop(held);
        assert_eq!(pool.permits.available_permits(), 1);
    }

    #[tokio::test]
    async fn refused_connect_retries_within_bounds_then_reports_unavailable() {
        let port = closed_port();
        let endpoint = RedisEndpoint::parse(&format!("redis://127.0.0.1:{port}")).expect("parse");
        let started = Instant::now();
        let result = RedisPool::connect(endpoint, fast_config(3), &CancellationToken::new())
            .await
            .map(|_| ());
        let elapsed = started.elapsed();
        assert!(
            matches!(&result, Err(e) if e.is_retryable()),
            "expected Unavailable, got {result:?}"
        );
        // Backoff sleeps 10 ms + 20 ms between the three attempts.
        assert!(elapsed >= Duration::from_millis(30), "elapsed {elapsed:?}");
        // A refused connect can take ~2 s to report on Windows hosts, so bound loosely.
        assert!(elapsed < Duration::from_secs(20), "elapsed {elapsed:?}");
    }

    #[tokio::test]
    async fn precancelled_token_returns_cancelled_quickly() {
        let port = closed_port();
        let endpoint = RedisEndpoint::parse(&format!("redis://127.0.0.1:{port}")).expect("parse");
        let cancel = CancellationToken::new();
        cancel.cancel();
        let started = Instant::now();
        let result = RedisPool::connect(endpoint, fast_config(3), &cancel).await;
        assert_eq!(result.err(), Some(RedisTransportError::Cancelled));
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    #[tokio::test]
    async fn silent_server_times_out_as_unavailable() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("local addr").port();
        // Accept and hold sockets without ever replying.
        let accept = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                held.push(socket);
            }
        });
        let endpoint = RedisEndpoint::parse(&format!("redis://127.0.0.1:{port}")).expect("parse");
        let config = RedisPoolConfig {
            connect_attempts: 1,
            connect_timeout: Duration::from_millis(200),
            response_timeout: Duration::from_millis(200),
            ..RedisPoolConfig::default()
        };
        let started = Instant::now();
        let result = RedisPool::connect(endpoint, config, &CancellationToken::new())
            .await
            .map(|_| ());
        accept.abort();
        assert!(
            matches!(&result, Err(RedisTransportError::Unavailable { .. })),
            "expected Unavailable, got {result:?}"
        );
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[tokio::test]
    async fn with_retry_counts_attempts_and_stops_on_non_retryable() {
        let config = fast_config(3);
        let cancel = CancellationToken::new();

        let calls = AtomicU32::new(0);
        let result: RedisTransportResult<()> = with_retry(&config, &cancel, || {
            calls.fetch_add(1, Ordering::SeqCst);
            async {
                Err(RedisTransportError::Unavailable {
                    endpoint: "e".to_owned(),
                    detail: RedactedBackendMessage::new("down"),
                })
            }
        })
        .await;
        assert!(result.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        let calls = AtomicU32::new(0);
        let result: RedisTransportResult<()> = with_retry(&config, &cancel, || {
            calls.fetch_add(1, Ordering::SeqCst);
            async {
                Err(RedisTransportError::Unsupported {
                    endpoint: "e".to_owned(),
                    reason: "no".to_owned(),
                })
            }
        })
        .await;
        assert!(result.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    fn endpoint() -> RedisEndpoint {
        RedisEndpoint::parse("redis://127.0.0.1:6379/0").expect("parse")
    }

    fn reply(raw: &[u8]) -> redis::Value {
        redis::parse_redis_value(raw).expect("valid RESP")
    }

    #[test]
    fn mount_access_redis_connect_requires_authentication_rejection() {
        for code in ["WRONGPASS", "NOAUTH", "NOPERM"] {
            let error = reply(format!("-{code} rejected\r\n").as_bytes())
                .extract_error()
                .unwrap_err();
            assert_eq!(
                matches!(
                    classify_redis_connect_error(&endpoint(), &error),
                    RedisTransportError::Authentication { .. }
                ),
                code != "NOPERM",
                "{code}"
            );
        }
    }

    #[test]
    fn noop_reply_counts_only_with_successful_anchor_write() {
        // A `duplicate` script reply writes nothing; the anchor SET carries the proof.
        let duplicate = reply(b"$9\r\nduplicate\r\n");
        let waitaof = reply(b"*2\r\n:1\r\n:0\r\n");
        let ok = parse_durable_replies(
            &endpoint(),
            vec![duplicate.clone(), reply(b"+OK\r\n"), waitaof.clone()],
        )
        .expect("anchor written and fsynced");
        assert_eq!(ok.1.numlocal, 1);

        let refused = parse_durable_replies(
            &endpoint(),
            vec![
                duplicate,
                reply(b"-NOPERM no permissions to access a key\r\n"),
                waitaof,
            ],
        );
        assert!(
            matches!(&refused, Err(RedisTransportError::Authentication { .. })),
            "a positive WAITAOF without the anchor write must not count, got {refused:?}"
        );
    }

    #[test]
    fn durable_replies_without_anchor_slot_are_rejected() {
        let result = parse_durable_replies(
            &endpoint(),
            vec![reply(b"+OK\r\n"), reply(b"*2\r\n:1\r\n:0\r\n")],
        );
        assert!(matches!(result, Err(RedisTransportError::Server { .. })));
    }

    #[derive(Clone, Copy, Default)]
    enum FakeAccess {
        #[default]
        Allow,
        Disconnect,
        ChannelsDenied,
        NoAuth,
        WrongPass,
        NoPerm,
    }

    #[derive(Default)]
    struct FakeRedisState {
        access: FakeAccess,
        connections: usize,
        probes: usize,
        uuid_reads: usize,
        admission_reads: usize,
        subscriptions: usize,
        retried: Arc<tokio::sync::Notify>,
    }

    /// Minimal RESP2 server owned by one test: it reports Redis 8.0.3 with the
    /// admission-safe config, except for a `maxmemory-policy` the test controls.
    /// Unknown commands (handshake `CLIENT SETINFO`, `SET`) get `+OK`.
    async fn fake_redis(policy: Arc<Mutex<String>>) -> (u16, tokio::task::JoinHandle<()>) {
        fake_redis_with_state(policy, Arc::default()).await
    }

    async fn fake_redis_with_state(
        policy: Arc<Mutex<String>>,
        state: Arc<Mutex<FakeRedisState>>,
    ) -> (u16, tokio::task::JoinHandle<()>) {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

        async fn read_command<R: tokio::io::AsyncBufRead + Unpin>(
            reader: &mut R,
        ) -> Option<Vec<String>> {
            let mut line = String::new();
            reader.read_line(&mut line).await.ok()?;
            let count: usize = line.trim().strip_prefix('*')?.parse().ok()?;
            let mut args = Vec::with_capacity(count);
            for _ in 0..count {
                line.clear();
                reader.read_line(&mut line).await.ok()?;
                let len: usize = line.trim().strip_prefix('$')?.parse().ok()?;
                let mut buf = vec![0; len + 2];
                reader.read_exact(&mut buf).await.ok()?;
                buf.truncate(len);
                args.push(String::from_utf8(buf).ok()?);
            }
            Some(args)
        }

        fn bulk(text: &str) -> String {
            format!("${}\r\n{text}\r\n", text.len())
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("local addr").port();
        let server = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let state = Arc::clone(&state);
                let access = {
                    let mut state = lock(&state);
                    state.connections += 1;
                    state.access
                };
                if matches!(access, FakeAccess::Disconnect) {
                    continue;
                }
                let policy = Arc::clone(&policy);
                tokio::spawn(async move {
                    let (read, mut write) = socket.into_split();
                    let mut reader = BufReader::new(read);
                    while let Some(args) = read_command(&mut reader).await {
                        if matches!(lock(&state).access, FakeAccess::Disconnect) {
                            break;
                        }
                        let upper: Vec<String> =
                            args.iter().map(|a| a.to_ascii_uppercase()).collect();
                        if matches!(upper.first().map(String::as_str), Some("INFO" | "CONFIG")) {
                            lock(&state).probes += 1;
                        }
                        let reply = match upper.iter().map(String::as_str).collect::<Vec<_>>()[..] {
                            ["AUTH", ..] if matches!(access, FakeAccess::NoAuth) => {
                                "-NOAUTH authentication required\r\n".to_owned()
                            }
                            ["CLIENT", "SETINFO", ..]
                                if matches!(access, FakeAccess::ChannelsDenied) =>
                            {
                                "-NOPERM no client info access\r\n".to_owned()
                            }
                            ["AUTH", ..] if matches!(access, FakeAccess::WrongPass) => {
                                "-WRONGPASS access revoked\r\n".to_owned()
                            }
                            ["SUBSCRIBE", ..] if matches!(access, FakeAccess::ChannelsDenied) => {
                                let mut state = lock(&state);
                                state.subscriptions += 1;
                                if state.subscriptions == 2 {
                                    state.retried.notify_one();
                                }
                                "-NOPERM no channel access\r\n".to_owned()
                            }
                            ["INFO", "SERVER"] => {
                                bulk("# Server\r\nredis_version:8.0.3\r\nredis_mode:standalone\r\n")
                            }
                            ["INFO", "PERSISTENCE"] => bulk("# Persistence\r\naof_enabled:1\r\n"),
                            ["INFO", "MEMORY"] => bulk(&format!(
                                "used_memory:1048576\r\nmaxmemory:0\r\nmaxmemory_policy:{}\r\n",
                                lock(&policy)
                            )),
                            ["CONFIG", "GET", _] => {
                                let value = match args[2].as_str() {
                                    "appendfsync" => "always".to_owned(),
                                    "no-appendfsync-on-rewrite" => "no".to_owned(),
                                    _ => lock(&policy).clone(),
                                };
                                format!("*2\r\n{}{}", bulk(&args[2]), bulk(&value))
                            }
                            ["WAITAOF", ..] => "*2\r\n:1\r\n:0\r\n".to_owned(),
                            ["PING", ..] => "+PONG\r\n".to_owned(),
                            ["HGET", "SFS:V1:{V:1}:META", "UUID"] => {
                                lock(&state).uuid_reads += 1;
                                if matches!(access, FakeAccess::NoPerm) {
                                    "-NOPERM access revoked\r\n".to_owned()
                                } else {
                                    bulk("unit-uuid")
                                }
                            }
                            ["HGETALL", "SFS:V1:{GLOBAL}:LAYOUT"] => {
                                use crate::redis_engine::{
                                    keyspace::RedisLayoutComponent,
                                    lua_library::studiofs_meta_v1_checksum,
                                };
                                lock(&state).admission_reads += 1;
                                let components = RedisLayoutComponent::ALL;
                                let mut reply = format!("*{}\r\n", components.len() * 2);
                                for c in components {
                                    reply += &bulk(c.as_str());
                                    reply += &bulk(&format!(
                                        "{}:{}:1",
                                        c.expected_version(),
                                        studiofs_meta_v1_checksum()
                                    ));
                                }
                                reply
                            }
                            ["FUNCTION", "LIST", ..] => {
                                use crate::redis_engine::lua_library::STUDIOFS_META_V1_SOURCE;
                                lock(&state).admission_reads += 1;
                                format!(
                                    "*1\r\n*4\r\n{}{}{}{}",
                                    bulk("library_name"),
                                    bulk("studiofs_meta_v1"),
                                    bulk("library_code"),
                                    bulk(STUDIOFS_META_V1_SOURCE)
                                )
                            }
                            ["HGETALL", "SFS:V1:{V:1}:META"] => {
                                lock(&state).admission_reads += 1;
                                let entries = [
                                    "metadata_format_version",
                                    "7",
                                    "publication_epoch",
                                    "0",
                                    "write_requirement",
                                    "1",
                                    "version",
                                    "0",
                                    "checkpoint_version",
                                    "0",
                                    "checkpoint_publication_state",
                                    "pending",
                                    "event_log_prune_floor",
                                    "0",
                                    "total_event_payload_bytes",
                                    "0",
                                    "checkpoint_total_event_bytes",
                                    "0",
                                ];
                                format!("*{}\r\n{}", entries.len(), entries.map(bulk).concat())
                            }
                            ["HGETALL", "SFS:V1:{V:1}:PROTO"] => {
                                lock(&state).admission_reads += 1;
                                "*0\r\n".to_owned()
                            }
                            ["HGET", ..] => "-NOPERM no access to this volume\r\n".to_owned(),
                            _ => "+OK\r\n".to_owned(),
                        };
                        if write.write_all(reply.as_bytes()).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        (port, server)
    }

    #[cfg(feature = "postgres")]
    fn seed_redis_mount(path: &std::path::Path, port: u16, volume_id: i64) {
        use crate::{FormatInfo, FormatInfoDataStore, MetaFormat, RedbMetaEngine};
        let mut info = FormatInfo::new(
            "demo".into(),
            "unit-uuid".into(),
            FormatInfoDataStore {
                endpoint: "http://127.0.0.1:9000".into(),
                bucket: "test".into(),
                access_key: "test".into(),
                secret_key: "test".into(),
                region: String::new(),
            },
            4,
        )
        .unwrap();
        info.metadata.backend = crate::schema::MetadataBackend::RedisCompatible;
        info.metadata.redis = Some(crate::schema::RedisConfig {
            url: format!("redis://:test@127.0.0.1:{port}/0"),
            volume_id,
            key_prefix: "sfs:v1".into(),
        });
        let local = RedbMetaEngine::open(path).unwrap();
        local.set_format_info(&info).unwrap();
        local.init_root(0, 0).unwrap();
        drop(local);
    }

    #[cfg(feature = "postgres")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn mount_access_redis_channel_denial_keeps_mount_until_auth_rejection() {
        use crate::{MetaError, MetaReplication, MountAccess, PgMetaEngine, PgOpenOptions};

        let state = Arc::new(Mutex::new(FakeRedisState {
            access: FakeAccess::ChannelsDenied,
            ..Default::default()
        }));
        let retried = lock(&state).retried.clone();
        let (port, server) =
            fake_redis_with_state(Arc::new(Mutex::new("noeviction".into())), state.clone()).await;
        let dir = studiofs_test_support::workspace_target_tempdir("mount-channels-");
        let path = dir.path().join("meta.db");
        seed_redis_mount(&path, port, 1);
        let access = Arc::new(MountAccess::default());
        let engine = PgMetaEngine::open_inner(
            &path,
            PgOpenOptions {
                background_poll: true,
                defer_remote_startup_probes: true,
                ..Default::default()
            },
            Some(access.clone()),
        )
        .unwrap();

        tokio::time::timeout(Duration::from_secs(5), retried.notified())
            .await
            .expect("notification listener must retry SUBSCRIBE");
        assert!(
            engine
                .metadata_invalidation_diagnostics()
                .listener_reconnects
                > 0
        );
        let reads = lock(&state).uuid_reads;
        engine.recheck_mount_access().unwrap();
        assert!(lock(&state).uuid_reads > reads);
        assert!(!access.is_revoked());

        lock(&state).access = FakeAccess::WrongPass;
        assert!(matches!(
            engine.recheck_mount_access(),
            Err(MetaError::ControllerAccessDenied)
        ));
        assert!(access.is_revoked());
        engine.prepare_for_close().unwrap();
        server.abort();
        let _ = server.await;
    }

    #[cfg(feature = "postgres")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn mount_access_redis_recheck_uses_one_fresh_connection_without_admission() {
        use crate::{MetaError, MetaReplication, MountAccess, PgMetaEngine, PgOpenOptions};

        for denial in [
            FakeAccess::WrongPass,
            FakeAccess::NoAuth,
            FakeAccess::NoPerm,
        ] {
            let state = Arc::new(Mutex::new(FakeRedisState::default()));
            let (port, server) =
                fake_redis_with_state(Arc::new(Mutex::new("noeviction".into())), state.clone())
                    .await;
            let dir = studiofs_test_support::workspace_target_tempdir("mount-recheck-");
            let path = dir.path().join("meta.db");
            seed_redis_mount(&path, port, 1);
            let access = Arc::new(MountAccess::default());
            let engine = PgMetaEngine::open_inner(
                &path,
                PgOpenOptions {
                    background_poll: false,
                    defer_remote_startup_probes: true,
                    ..Default::default()
                },
                Some(access.clone()),
            )
            .unwrap();
            let (tx, rx) = std::sync::mpsc::channel();
            access.on_revoked(move || tx.send(()).unwrap());
            let probes = lock(&state).probes;
            assert!(probes > 0);
            assert_eq!(lock(&state).uuid_reads, 1);

            lock(&state).access = FakeAccess::Disconnect;
            assert!(
                engine
                    .recheck_mount_access()
                    .unwrap_err()
                    .is_reachability_error()
            );
            assert!(!access.is_revoked());
            assert_eq!(lock(&state).connections, 2);

            lock(&state).access = FakeAccess::Allow;
            engine.recheck_mount_access().unwrap();
            assert_eq!(lock(&state).uuid_reads, 2);
            assert!(!access.is_revoked());

            lock(&state).access = denial;
            assert!(matches!(
                engine.recheck_mount_access(),
                Err(MetaError::ControllerAccessDenied)
            ));
            rx.try_recv().expect("fresh rejection requests unmount");
            assert_eq!(lock(&state).connections, 4);
            assert_eq!(lock(&state).probes, probes);
            engine.prepare_for_close().unwrap();
            server.abort();
            let _ = server.await;
        }
    }

    #[cfg(feature = "postgres")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn first_deferred_redis_mount_waits_for_the_allocator() {
        use crate::{MetaReplication, MountAccess, PgMetaEngine, PgOpenOptions, PgSyncLifecycle};

        let state = Arc::new(Mutex::new(FakeRedisState::default()));
        let (port, server) =
            fake_redis_with_state(Arc::new(Mutex::new("noeviction".into())), state).await;
        let dir = studiofs_test_support::workspace_target_tempdir("mount-first-");
        let path = dir.path().join("meta.db");
        seed_redis_mount(&path, port, 1);
        let engine = PgMetaEngine::open_inner(
            &path,
            PgOpenOptions {
                background_poll: false,
                defer_remote_startup_probes: true,
                ..Default::default()
            },
            Some(Arc::new(MountAccess::default())),
        )
        .unwrap();

        // Background sync bootstraps the allocator only from this state.
        assert_eq!(
            engine.pg_sync_status().lifecycle,
            PgSyncLifecycle::AllocatorPending
        );
        engine.prepare_for_close().unwrap();
        server.abort();
        let _ = server.await;
    }

    #[cfg(feature = "postgres")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn mount_access_redis_running_mount_keeps_local_io_during_outage() {
        use crate::allocator_state::{AllocatorRecord, AllocatorStateV1};
        use crate::types::ROOT_INO;
        use crate::{MetaOpenOptions, MountAccess, RedbMetaEngine};
        let state = Arc::new(Mutex::new(FakeRedisState::default()));
        let (port, server) =
            fake_redis_with_state(Arc::new(Mutex::new("noeviction".into())), state.clone()).await;
        let dir = studiofs_test_support::workspace_target_tempdir("mount-outage-");
        let path = dir.path().join("meta.db");
        seed_redis_mount(&path, port, 1);
        let local = RedbMetaEngine::open(&path).unwrap();
        crate::shared_metadata::replication::allocator::persist_client_slot(&local, 0).unwrap();
        local
            .replace_allocator_state(
                AllocatorStateV1::new(
                    AllocatorRecord::new(1, 0).unwrap(),
                    AllocatorRecord::new(2, 0).unwrap(),
                )
                .unwrap(),
            )
            .unwrap();
        drop(local);
        let access = Arc::new(MountAccess::default());
        let engine = crate::open_meta_engine_for_mount(
            &path,
            MetaOpenOptions {
                background_poll: false,
                defer_remote_startup_probes: true,
                ..Default::default()
            },
            access.clone(),
        )
        .unwrap();
        assert!(engine.pg_sync_status().allows_new_mutations());
        lock(&state).access = FakeAccess::Disconnect;
        assert!(engine.sync_metadata().unwrap_err().is_reachability_error());
        let created = engine
            .create_dir(ROOT_INO, b"offline", 0, 0, 0o755)
            .unwrap();
        assert_eq!(
            engine.lookup(ROOT_INO, b"offline").unwrap().ino,
            created.ino
        );
        assert!(engine.replication_backlog().pending_ops > 0);
        assert!(!access.is_revoked());
        engine.prepare_for_close().unwrap();
        server.abort();
        let _ = server.await;
    }

    #[cfg(feature = "postgres")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn mount_access_redis_proves_the_bound_volume_even_with_deferred_startup() {
        use crate::{MetaError, MetaOpenOptions, MountAccess};
        let state = Arc::new(Mutex::new(FakeRedisState::default()));
        let (port, server) =
            fake_redis_with_state(Arc::new(Mutex::new("noeviction".into())), state.clone()).await;
        let dir = studiofs_test_support::workspace_target_tempdir("mount-access-");
        for volume_id in [1, 2] {
            let path = dir.path().join(format!("{volume_id}.db"));
            seed_redis_mount(&path, port, volume_id);
            let result = crate::open_meta_engine_for_mount(
                path,
                MetaOpenOptions {
                    background_poll: false,
                    defer_remote_startup_probes: true,
                    ..Default::default()
                },
                Arc::new(MountAccess::default()),
            );
            if volume_id == 1 {
                let engine = result.unwrap();
                assert_eq!(engine.get_format_info().unwrap().uuid, "unit-uuid");
                assert_eq!(lock(&state).admission_reads, 4);
                engine.prepare_for_close().unwrap();
            } else {
                assert!(matches!(result, Err(MetaError::ControllerAccessDenied)));
            }
        }
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn eviction_policy_change_revokes_read_write() {
        let policy = Arc::new(Mutex::new("noeviction".to_owned()));
        let (port, server) = fake_redis(Arc::clone(&policy)).await;
        let endpoint = RedisEndpoint::parse(&format!("redis://127.0.0.1:{port}/0")).expect("parse");
        let cancel = CancellationToken::new();
        let pool = RedisPool::connect(endpoint.clone(), fast_config(1), &cancel)
            .await
            .expect("admits the safe fake server");
        assert_eq!(pool.admission(), RedisAdmission::ReadWrite);
        pool.execute_durable_write(redis::cmd("SET").arg("k").arg("v"), &cancel)
            .await
            .expect("durable write while ReadWrite");

        *lock(&policy) = "allkeys-lru".to_owned();
        let reprove = pool.reprove_admission(&cancel).await;
        assert!(
            matches!(&reprove, Err(RedisTransportError::Unsupported { reason, .. }) if reason.contains("noeviction")),
            "got {reprove:?}"
        );
        assert!(matches!(pool.admission(), RedisAdmission::ReadOnly { .. }));
        let refused = pool
            .execute_durable_write(redis::cmd("SET").arg("k").arg("v"), &cancel)
            .await;
        assert!(
            matches!(refused, Err(RedisTransportError::Unsupported { .. })),
            "got {refused:?}"
        );
        let fresh = RedisPool::connect(endpoint, fast_config(1), &cancel).await;
        assert!(
            matches!(&fresh, Err(RedisTransportError::Unsupported { reason, .. }) if reason.contains("noeviction")),
            "fresh connect must refuse allkeys-lru"
        );
        server.abort();
    }

    #[tokio::test]
    async fn probe_facts_reports_a_refused_server_without_admitting_it() {
        let policy = Arc::new(Mutex::new("allkeys-lru".to_owned()));
        let (port, server) = fake_redis(policy).await;
        let endpoint = RedisEndpoint::parse(&format!("redis://127.0.0.1:{port}/0")).expect("parse");
        let pool = RedisPool::lazy(endpoint, fast_config(1)).expect("lazy pool");
        let facts = pool
            .probe_facts(&CancellationToken::new())
            .await
            .expect("probe reads facts from a server admission would refuse");
        assert_eq!(facts.maxmemory_policy.as_deref(), Some("allkeys-lru"));
        assert_eq!(facts.used_memory, Some(1_048_576));
        assert_eq!(facts.maxmemory, Some(0));
        assert!(matches!(pool.admission(), RedisAdmission::ReadOnly { .. }));
        server.abort();
    }

    #[test]
    fn backoff_doubles_and_respects_cap() {
        let base = Duration::from_millis(10);
        let max = Duration::from_millis(50);
        assert_eq!(backoff_delay(base, max, 0), Duration::from_millis(10));
        assert_eq!(backoff_delay(base, max, 1), Duration::from_millis(20));
        assert_eq!(backoff_delay(base, max, 2), Duration::from_millis(40));
        assert_eq!(backoff_delay(base, max, 3), max);
        assert_eq!(backoff_delay(base, max, 200), max);
    }

    #[tokio::test]
    async fn rediss_with_missing_ca_file_is_invalid_endpoint() {
        let endpoint = RedisEndpoint::parse(
            "rediss://127.0.0.1:6380/0?tls_ca_file=E:/definitely/missing/ca.pem",
        )
        .expect("parse");
        let result = RedisPool::connect(endpoint, fast_config(1), &CancellationToken::new())
            .await
            .map(|_| ());
        assert!(
            matches!(&result, Err(RedisTransportError::InvalidEndpoint(_))),
            "expected InvalidEndpoint, got {result:?}"
        );
    }

    #[tokio::test]
    async fn rediss_with_empty_ca_file_is_invalid_endpoint() {
        let file = tempfile::NamedTempFile::new().expect("temp file");
        let url = format!(
            "rediss://127.0.0.1:6380/0?tls_ca_file={}",
            file.path().display()
        );
        let endpoint = RedisEndpoint::parse(&url).expect("parse");
        let result = RedisPool::connect(endpoint, fast_config(1), &CancellationToken::new())
            .await
            .map(|_| ());
        assert!(
            matches!(&result, Err(RedisTransportError::InvalidEndpoint(_))),
            "expected InvalidEndpoint, got {result:?}"
        );
    }
}
