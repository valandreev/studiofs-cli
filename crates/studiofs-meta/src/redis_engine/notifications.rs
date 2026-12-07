//! Redis Pub/Sub change notifications over `ch:meta` and `ch:lock` (SFS-1046).
//!
//! [`SharedChangeNotificationPort`](crate::shared_metadata::ports::SharedChangeNotificationPort) for [`RedisEventLogAdapter`]. Messages are
//! ephemeral hints: a payload is never trusted as data, malformed payloads still
//! wake the caller, and a dropped or disconnected subscription is surfaced as an
//! error so the backend-neutral notification loop reconnects and runs its
//! safety refresh. Durable Redis state stays the source of truth.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::sync::Arc;

use serde::Deserialize;

use crate::redis_transport::RedisSubscriber;
use crate::shared_metadata::SharedBackendPrimitive;
use crate::shared_metadata::error::{RedactedBackendMessage, SharedMetadataError};
use crate::shared_metadata::ports::{
    SharedChangeNotificationPort, SharedChangeSubscription, SharedMetadataFuture,
};
use crate::shared_metadata::types::{
    ChangeNotification, ChangeNotificationKind, ChangeNotificationScope, RemoteCallContext,
};
use crate::types::Ino;

use super::diagnostics::RedisDiagnosticsRecorder;
use super::shared_adapter::RedisEventLogAdapter;
use super::transport::{RedisCommandTransport, map_transport_error};

/// Metadata hint payload on `ch:meta`: `{"v":<version>}`, the last version of
/// the write confirmed durable (not a later head read).
pub(super) fn metadata_hint_payload(version: i64) -> String {
    serde_json::json!({ "v": version }).to_string()
}

/// File-lock hint payload on `ch:lock`: `{"i":<ino>,"g":<generation>}`. The
/// generation is omitted after a full release, whose reply carries no live lease
/// (the expired tombstone stays in `locks` until pruning).
pub(super) fn lock_hint_payload(ino: Ino, generation: Option<u64>) -> String {
    match generation {
        Some(generation) => format!(r#"{{"i":{ino},"g":{generation}}}"#),
        None => format!(r#"{{"i":{ino}}}"#),
    }
}

/// Publishes one change hint with `PUBLISH channel payload` and reports whether
/// it succeeded. Called only after the write is confirmed durable by `WAITAOF`.
/// Never fails the caller: a lost hint is covered by the poll fallback.
pub(super) async fn publish_hint(
    transport: &dyn RedisCommandTransport,
    channel: &str,
    payload: String,
    ctx: &RemoteCallContext,
) -> bool {
    let mut cmd = redis::cmd("PUBLISH");
    cmd.arg(channel).arg(payload);
    transport.query_value(&cmd, ctx).await.is_ok()
}

/// Metadata hint payload published on `ch:meta`: `{"v":<version>}`.
#[derive(Deserialize)]
struct MetadataHint {
    v: i64,
}

/// File-lock hint payload published on `ch:lock`: `{"i":<ino>,"g":<generation>}` (`g` optional).
#[derive(Deserialize)]
struct LockHint {
    i: Ino,
}

/// Decodes a `ch:meta` payload into its observed version; `None` when malformed.
fn decode_metadata_hint(payload: &[u8]) -> Option<i64> {
    serde_json::from_slice::<MetadataHint>(payload)
        .ok()
        .map(|hint| hint.v)
}

/// Decodes a `ch:lock` payload into the changed inode; `None` when malformed or
/// when the inode is zero (never a real lease).
fn decode_lock_hint(payload: &[u8]) -> Option<Ino> {
    serde_json::from_slice::<LockHint>(payload)
        .ok()
        .map(|hint| hint.i)
        .filter(|&ino| ino > 0)
}

/// Pub/Sub subscription for one volume channel.
struct RedisChangeSubscription {
    volume_id: i64,
    scope: ChangeNotificationScope,
    channel: String,
    subscriber: RedisSubscriber,
    diagnostics: Arc<RedisDiagnosticsRecorder>,
}

impl SharedChangeSubscription for RedisChangeSubscription {
    fn next_notification<'a>(
        &'a mut self,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, ChangeNotification> {
        const OPERATION: &str = "next_notification";
        Box::pin(async move {
            ctx.check(OPERATION)?;
            loop {
                let message = tokio::select! {
                    biased;
                    () = ctx.cancel.cancelled() => {
                        return Err(SharedMetadataError::Cancelled {
                            operation: OPERATION,
                            cause: ctx.cancel_cause,
                        });
                    }
                    () = tokio::time::sleep_until(ctx.deadline.into()) => {
                        return Err(SharedMetadataError::DeadlineExceeded {
                            operation: OPERATION,
                            detail: RedactedBackendMessage::new("notification poll interval elapsed"),
                        });
                    }
                    message = self.subscriber.next_message(&ctx.cancel) => {
                        message.map_err(|error| map_transport_error(OPERATION, error, ctx))?
                    }
                };
                if message.get_channel_name() != self.channel {
                    continue;
                }
                self.diagnostics.record_notification_received();
                let payload = message.get_payload_bytes();
                let kind = match self.scope {
                    ChangeNotificationScope::Metadata => {
                        let observed_version = decode_metadata_hint(payload);
                        if observed_version.is_none() {
                            self.diagnostics.record_malformed_notification();
                        }
                        ChangeNotificationKind::MetadataChanged { observed_version }
                    }
                    ChangeNotificationScope::FileLocks => {
                        // A malformed lock hint still wakes the caller as a broad invalidation.
                        let ino = decode_lock_hint(payload);
                        if ino.is_none() {
                            self.diagnostics.record_malformed_notification();
                        }
                        ChangeNotificationKind::FileLockChanged { ino }
                    }
                };
                return Ok(ChangeNotification {
                    volume_id: self.volume_id,
                    kind,
                });
            }
        })
    }
}

impl SharedChangeNotificationPort for RedisEventLogAdapter {
    fn subscribe<'a>(
        &'a self,
        volume_id: i64,
        scope: ChangeNotificationScope,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Box<dyn SharedChangeSubscription>> {
        const OPERATION: &str = "subscribe";
        Box::pin(async move {
            ctx.check(OPERATION)?;
            self.profile
                .require(SharedBackendPrimitive::ChangeNotification, OPERATION)?;
            let unsupported = SharedMetadataError::UnsupportedCapability {
                primitive: SharedBackendPrimitive::ChangeNotification,
                operation: OPERATION,
            };
            let pool = self.subscriber_pool.as_ref().ok_or(unsupported)?;
            let keys = self.volume_keys(volume_id)?;
            let channel = match scope {
                ChangeNotificationScope::Metadata => keys.ch_meta,
                ChangeNotificationScope::FileLocks => keys.ch_lock,
            };
            let remaining =
                ctx.remaining()
                    .ok_or_else(|| SharedMetadataError::DeadlineExceeded {
                        operation: OPERATION,
                        detail: RedactedBackendMessage::new(
                            "operation deadline elapsed before subscribe",
                        ),
                    })?;

            let subscriber = tokio::select! {
                biased;
                () = ctx.cancel.cancelled() => {
                    return Err(SharedMetadataError::Cancelled {
                        operation: OPERATION,
                        cause: ctx.cancel_cause,
                    });
                }
                connected = tokio::time::timeout(
                    remaining,
                    pool.subscribe(std::slice::from_ref(&channel), &ctx.cancel),
                ) => match connected {
                    Ok(result) => result.map_err(|error| map_transport_error(OPERATION, error, ctx))?,
                    Err(_) => {
                        return Err(SharedMetadataError::DeadlineExceeded {
                            operation: OPERATION,
                            detail: RedactedBackendMessage::new("subscribe deadline elapsed"),
                        });
                    }
                },
            };
            self.diagnostics.record_subscription_opened();
            Ok(Box::new(RedisChangeSubscription {
                volume_id,
                scope,
                channel,
                subscriber,
                diagnostics: Arc::clone(&self.diagnostics),
            }) as Box<dyn SharedChangeSubscription>)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn adapter_without_pool_does_not_advertise_or_subscribe() {
        use super::super::keyspace::RedisKeyPrefix;
        use super::super::publish::test_support::ScriptedTransport;
        use std::time::Duration;
        use tokio_util::sync::CancellationToken;

        let adapter = RedisEventLogAdapter::new(
            Arc::new(ScriptedTransport::new(Vec::new())),
            RedisKeyPrefix::default_v1(),
        );
        assert!(
            !adapter
                .backend_profile()
                .supports(SharedBackendPrimitive::ChangeNotification)
        );
        let ctx = RemoteCallContext::with_timeout(Duration::from_secs(5), CancellationToken::new());
        let result = adapter
            .subscribe(1, ChangeNotificationScope::Metadata, &ctx)
            .await;
        assert!(matches!(
            result,
            Err(SharedMetadataError::UnsupportedCapability {
                primitive: SharedBackendPrimitive::ChangeNotification,
                ..
            })
        ));
    }

    #[test]
    fn metadata_hint_decodes_version_and_ignores_epoch() {
        assert_eq!(decode_metadata_hint(br#"{"v":42,"e":7}"#), Some(42));
        assert_eq!(decode_metadata_hint(br#"{"v":-3}"#), Some(-3));
    }

    #[test]
    fn malformed_metadata_hint_is_none() {
        assert_eq!(decode_metadata_hint(b"not json"), None);
        assert_eq!(decode_metadata_hint(br#"{"e":7}"#), None);
        assert_eq!(decode_metadata_hint(br#"{"v":"4"}"#), None);
        assert_eq!(decode_metadata_hint(b""), None);
    }

    #[test]
    fn published_payloads_round_trip_through_decoders() {
        assert_eq!(
            decode_metadata_hint(metadata_hint_payload(17).as_bytes()),
            Some(17)
        );
        assert_eq!(
            decode_lock_hint(lock_hint_payload(9, Some(4)).as_bytes()),
            Some(9)
        );
        assert_eq!(
            decode_lock_hint(lock_hint_payload(9, None).as_bytes()),
            Some(9)
        );
    }

    #[test]
    fn lock_hint_decodes_positive_inode() {
        assert_eq!(decode_lock_hint(br#"{"i":9,"g":2}"#), Some(9));
    }

    #[test]
    fn malformed_or_zero_lock_hint_is_none() {
        assert_eq!(decode_lock_hint(b"{"), None);
        assert_eq!(decode_lock_hint(br#"{"g":2}"#), None);
        assert_eq!(decode_lock_hint(br#"{"i":0,"g":2}"#), None);
        assert_eq!(decode_lock_hint(br#"{"i":-1,"g":2}"#), None);
    }
}
