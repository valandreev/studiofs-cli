//! Redis-compatible shared metadata transport.
//!
//! Connects to standalone Redis OSS (>= 8.0.3) and Valkey (>= 8.1.3) servers
//! over `redis://` or `rediss://` (certified on Valkey 9.2.1; the others are
//! admitted as compatible), proves the fail-closed admission rules from
//! `docs/architecture/redis-compatible-backend-feasibility.md` section 5.1, and
//! exposes a bounded command pool, dedicated Pub/Sub subscribers, and the
//! same-connection `WAITAOF` durable-write primitive.
//!
//! TLS always validates certificates through the workspace `rustls` + `ring`
//! stack (`webpki-roots`, plus an optional operator CA file). There is no
//! insecure mode. Sentinel and Cluster are refused; only Redis OSS and Valkey are admitted.

mod connect;
pub(crate) use connect::doctor::inspect;
mod dsn;
mod probe;

pub use connect::{DurableWriteOutcome, RedisPool, RedisPoolConfig, RedisSubscriber};
pub use dsn::{RedisEndpoint, RedisTlsMode};
pub use probe::{
    RedisAdmission, RedisServerFacts, RedisServerKind, evaluate_admission, probe_server,
};

use crate::shared_metadata::error::RedactedBackendMessage;

/// Errors raised by the Redis-compatible transport.
///
/// No variant carries a password, token, or full connection URL. Endpoint
/// references use [`RedisEndpoint`]'s redacted `Display`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RedisTransportError {
    /// The configured endpoint URL is malformed or requests an unsupported mode.
    #[error("invalid Redis endpoint: {0}")]
    InvalidEndpoint(String),
    /// Temporary failure (connect refused, reset, timeout, server `LOADING`/`BUSY`).
    /// The only retryable variant.
    #[error("Redis server {endpoint} is temporarily unavailable: {detail}")]
    Unavailable {
        /// Redacted endpoint display.
        endpoint: String,
        /// Redacted failure detail.
        detail: RedactedBackendMessage,
    },
    /// The server rejected authentication or command/key access.
    #[error("Redis server {endpoint} rejected authentication for user {user}")]
    Authentication {
        /// Redacted endpoint display.
        endpoint: String,
        /// ACL username (`default` when none was configured).
        user: String,
    },
    /// The server is reachable but cannot safely host shared metadata: wrong
    /// server kind or version, missing command, unsafe persistence/eviction
    /// configuration, or an unprovable safety condition. Fail closed.
    #[error("Redis server {endpoint} is not supported for shared metadata: {reason}")]
    Unsupported {
        /// Redacted endpoint display.
        endpoint: String,
        /// Actionable reason, including the configuration change to make.
        reason: String,
    },
    /// The server answered a command with an error reply (not auth, not transient).
    #[error("Redis server {endpoint} returned an error: {detail}")]
    Server {
        /// Redacted endpoint display.
        endpoint: String,
        /// Redacted error reply.
        detail: RedactedBackendMessage,
    },
    /// A write was acknowledged but `WAITAOF 1 0` did not confirm a local fsync.
    #[error("Redis server {endpoint} did not confirm a durable AOF fsync (numlocal={numlocal})")]
    NotDurable {
        /// Redacted endpoint display.
        endpoint: String,
        /// `numlocal` returned by `WAITAOF`.
        numlocal: i64,
    },
    /// The caller's cancellation token fired.
    #[error("Redis operation cancelled")]
    Cancelled,
    /// The wrapped failure happened before the command was handed to a
    /// connection, so the server cannot have executed it.
    #[error("{0} (command not dispatched)")]
    NotDispatched(Box<RedisTransportError>),
}

impl RedisTransportError {
    /// Returns `true` only for transient failures that a bounded retry may resolve.
    #[must_use]
    pub const fn is_retryable(&self) -> bool {
        match self {
            Self::Unavailable { .. } => true,
            Self::NotDispatched(inner) => inner.is_retryable(),
            _ => false,
        }
    }
}

/// Result alias for the Redis transport.
pub type RedisTransportResult<T> = Result<T, RedisTransportError>;
