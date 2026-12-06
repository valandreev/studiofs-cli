//! Transport abstraction and deadline/error mapping for the Redis engine (SFS-1043).
//!
//! Wraps [`RedisPool`] behind an object-safe [`RedisCommandTransport`] trait so
//! production callers talk directly to the admitted pool while fault-injection
//! tests can wrap a live pool to simulate stage-by-stage failures without
//! mocking away server-side Lua execution or `WAITAOF`.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::redis_transport::{
    DurableWriteOutcome, RedisAdmission, RedisPool, RedisTransportError, RedisTransportResult,
};
use crate::shared_metadata::error::{
    RedactedBackendMessage, SharedMetadataError, SharedMetadataResult,
};
use crate::shared_metadata::types::RemoteCallContext;

/// Boxed future returned by [`RedisCommandTransport`] methods.
pub type RedisTransportFuture<'a, T> =
    Pin<Box<dyn Future<Output = RedisTransportResult<T>> + Send + 'a>>;

/// Object-safe command transport used by [`super::RedisEventLogAdapter`].
///
/// Implemented directly for [`RedisPool`] (and `Arc<RedisPool>`) in production.
/// Test harnesses can wrap a live [`RedisPool`] to inject timeouts, dropped
/// replies, or `NotDurable` responses at specific write stages.
pub trait RedisCommandTransport: Send + Sync {
    /// Returns the latest cached admission decision for this transport.
    fn admission(&self) -> RedisAdmission;

    /// Executes a read-only or non-durable command returning a raw [`redis::Value`].
    fn query_value<'a>(
        &'a self,
        cmd: &'a redis::Cmd,
        ctx: &'a RemoteCallContext,
    ) -> RedisTransportFuture<'a, redis::Value>;

    /// Executes a mutating `FCALL` pipelined with `WAITAOF 1 0 <ms>` on one
    /// connection, returning the raw script reply and durability confirmation.
    fn execute_fcall_waitaof<'a>(
        &'a self,
        cmd: &'a redis::Cmd,
        ctx: &'a RemoteCallContext,
    ) -> RedisTransportFuture<'a, (redis::Value, DurableWriteOutcome)>;

    /// Executes a command using the anchored durable write pipeline
    /// (`[cmd, SET anchor, WAITAOF 1 0 <ms>]`), used for administrative writes
    /// such as `FUNCTION LOAD` and layout installation.
    fn execute_durable_write<'a>(
        &'a self,
        cmd: &'a redis::Cmd,
        ctx: &'a RemoteCallContext,
    ) -> RedisTransportFuture<'a, (redis::Value, DurableWriteOutcome)>;

    /// Runs `WAITAOF 1 0 <ms>` on a pooled connection.
    fn execute_waitaof<'a>(
        &'a self,
        ctx: &'a RemoteCallContext,
    ) -> RedisTransportFuture<'a, DurableWriteOutcome>;

    /// Re-runs the fail-closed admission probe (e.g. `noeviction` re-proof
    /// after reconnect or during poll cycles).
    fn reprove_admission<'a>(
        &'a self,
        ctx: &'a RemoteCallContext,
    ) -> RedisTransportFuture<'a, RedisAdmission>;
}

async fn bound_transport_call<T, F>(
    endpoint: &str,
    ctx: &RemoteCallContext,
    fut: F,
) -> RedisTransportResult<T>
where
    F: Future<Output = RedisTransportResult<T>>,
{
    if ctx.is_cancelled() {
        return Err(RedisTransportError::Cancelled);
    }
    let Some(remaining) = ctx.remaining() else {
        return Err(RedisTransportError::Unavailable {
            endpoint: endpoint.to_owned(),
            detail: RedactedBackendMessage::new("operation deadline elapsed"),
        });
    };
    tokio::select! {
        biased;
        () = ctx.cancel.cancelled() => Err(RedisTransportError::Cancelled),
        res = tokio::time::timeout(remaining, fut) => match res {
            Ok(inner) => inner,
            Err(_) => Err(RedisTransportError::Unavailable {
                endpoint: endpoint.to_owned(),
                detail: RedactedBackendMessage::new("operation deadline elapsed"),
            }),
        }
    }
}

impl RedisCommandTransport for RedisPool {
    fn admission(&self) -> RedisAdmission {
        RedisPool::admission(self)
    }

    fn query_value<'a>(
        &'a self,
        cmd: &'a redis::Cmd,
        ctx: &'a RemoteCallContext,
    ) -> RedisTransportFuture<'a, redis::Value> {
        Box::pin(async move {
            let endpoint = self.endpoint_redacted();
            bound_transport_call(&endpoint, ctx, self.query::<redis::Value>(cmd, &ctx.cancel)).await
        })
    }

    fn execute_fcall_waitaof<'a>(
        &'a self,
        cmd: &'a redis::Cmd,
        ctx: &'a RemoteCallContext,
    ) -> RedisTransportFuture<'a, (redis::Value, DurableWriteOutcome)> {
        Box::pin(async move {
            let endpoint = self.endpoint_redacted();
            bound_transport_call(
                &endpoint,
                ctx,
                RedisPool::execute_fcall_waitaof(self, cmd, &ctx.cancel),
            )
            .await
        })
    }

    fn execute_durable_write<'a>(
        &'a self,
        cmd: &'a redis::Cmd,
        ctx: &'a RemoteCallContext,
    ) -> RedisTransportFuture<'a, (redis::Value, DurableWriteOutcome)> {
        Box::pin(async move {
            let endpoint = self.endpoint_redacted();
            bound_transport_call(
                &endpoint,
                ctx,
                RedisPool::execute_durable_write(self, cmd, &ctx.cancel),
            )
            .await
        })
    }

    fn execute_waitaof<'a>(
        &'a self,
        ctx: &'a RemoteCallContext,
    ) -> RedisTransportFuture<'a, DurableWriteOutcome> {
        Box::pin(async move {
            let endpoint = self.endpoint_redacted();
            bound_transport_call(
                &endpoint,
                ctx,
                RedisPool::execute_waitaof(self, &ctx.cancel),
            )
            .await
        })
    }

    fn reprove_admission<'a>(
        &'a self,
        ctx: &'a RemoteCallContext,
    ) -> RedisTransportFuture<'a, RedisAdmission> {
        Box::pin(async move {
            let endpoint = self.endpoint_redacted();
            bound_transport_call(
                &endpoint,
                ctx,
                RedisPool::reprove_admission(self, &ctx.cancel),
            )
            .await
        })
    }
}

impl<T: RedisCommandTransport + ?Sized> RedisCommandTransport for Arc<T> {
    fn admission(&self) -> RedisAdmission {
        (**self).admission()
    }

    fn query_value<'a>(
        &'a self,
        cmd: &'a redis::Cmd,
        ctx: &'a RemoteCallContext,
    ) -> RedisTransportFuture<'a, redis::Value> {
        (**self).query_value(cmd, ctx)
    }

    fn execute_fcall_waitaof<'a>(
        &'a self,
        cmd: &'a redis::Cmd,
        ctx: &'a RemoteCallContext,
    ) -> RedisTransportFuture<'a, (redis::Value, DurableWriteOutcome)> {
        (**self).execute_fcall_waitaof(cmd, ctx)
    }

    fn execute_durable_write<'a>(
        &'a self,
        cmd: &'a redis::Cmd,
        ctx: &'a RemoteCallContext,
    ) -> RedisTransportFuture<'a, (redis::Value, DurableWriteOutcome)> {
        (**self).execute_durable_write(cmd, ctx)
    }

    fn execute_waitaof<'a>(
        &'a self,
        ctx: &'a RemoteCallContext,
    ) -> RedisTransportFuture<'a, DurableWriteOutcome> {
        (**self).execute_waitaof(ctx)
    }

    fn reprove_admission<'a>(
        &'a self,
        ctx: &'a RemoteCallContext,
    ) -> RedisTransportFuture<'a, RedisAdmission> {
        (**self).reprove_admission(ctx)
    }
}

/// Runs a read-only command via `transport` and converts its reply into `T`.
pub async fn query_typed<T: redis::FromRedisValue>(
    transport: &dyn RedisCommandTransport,
    cmd: &redis::Cmd,
    operation: &'static str,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<T> {
    ctx.check(operation)?;
    let value = transport
        .query_value(cmd, ctx)
        .await
        .map_err(|error| map_transport_error(operation, error, ctx))?;
    T::from_redis_value(value).map_err(|error| SharedMetadataError::Integrity {
        operation,
        detail: RedactedBackendMessage::new(format!("unexpected Redis reply type: {error}")),
    })
}

/// Maps a [`RedisTransportError`] into a typed [`SharedMetadataError`],
/// preserving cancellation cause, deadline expiry, retryability, and secret
/// redaction.
#[must_use]
pub fn map_transport_error(
    operation: &'static str,
    error: RedisTransportError,
    ctx: &RemoteCallContext,
) -> SharedMetadataError {
    match error {
        RedisTransportError::Cancelled => SharedMetadataError::Cancelled {
            operation,
            cause: ctx.cancel_cause,
        },
        RedisTransportError::Unavailable { detail, .. } => {
            if ctx.remaining().is_none() {
                SharedMetadataError::DeadlineExceeded { operation, detail }
            } else {
                SharedMetadataError::Unavailable { operation, detail }
            }
        }
        RedisTransportError::NotDurable { numlocal, .. } => SharedMetadataError::Unavailable {
            operation,
            detail: RedactedBackendMessage::new(format!(
                "WAITAOF did not confirm durable local fsync (numlocal={numlocal})"
            )),
        },
        RedisTransportError::Unsupported { reason, .. } => SharedMetadataError::Storage {
            operation,
            detail: RedactedBackendMessage::new(reason),
        },
        RedisTransportError::Authentication { user, .. } => SharedMetadataError::Storage {
            operation,
            detail: RedactedBackendMessage::new(format!(
                "Redis authentication rejected for user {user}"
            )),
        },
        RedisTransportError::InvalidEndpoint(reason) => SharedMetadataError::Storage {
            operation,
            detail: RedactedBackendMessage::new(reason),
        },
        RedisTransportError::Server { detail, .. } => {
            SharedMetadataError::Storage { operation, detail }
        }
    }
}
