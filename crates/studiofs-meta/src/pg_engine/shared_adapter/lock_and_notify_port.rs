//! PostgreSQL implementations of [`SharedFileLockPort`] and
//! [`SharedChangeNotificationPort`] (SFS-1037).
//!
//! File-lock lease transitions (shared/exclusive compatibility, expiry,
//! monotonic generation, and stale-owner fencing) are delegated to
//! [`crate::shared_metadata::coordination::file_locks`]. PostgreSQL retains
//! `file_lock_leases` row locks (`FOR UPDATE`), `SELECT pg_notify(...)`, and
//! dedicated `LISTEN` connections here.

use std::sync::Arc;
use std::time::Duration;

use crate::engine::{MetaError, MetaResult};
use crate::pg_transport::connect_studiofs_postgres;
use crate::schema::{
    FileLockLease, FileLockLeaseAcquireOutcome, FileLockLeaseReleaseOutcome,
    FileLockLeaseRenewOutcome, HardLockKind,
};
use crate::shared_metadata::coordination::file_locks::{
    FileLockAcquireDecision, FileLockReleaseDecision, FileLockRenewDecision,
    evaluate_file_lock_acquire, evaluate_file_lock_release, evaluate_file_lock_renew,
};
use crate::shared_metadata::error::{RedactedBackendMessage, SharedMetadataError};
use crate::shared_metadata::ports::{
    SharedChangeNotificationPort, SharedChangeSubscription, SharedFileLockPort,
    SharedMetadataFuture,
};
use crate::shared_metadata::types::{
    ChangeNotification, ChangeNotificationKind, ChangeNotificationScope, RemoteCallContext,
};
use crate::types::Ino;

use super::super::{PgMetaEngine, PgTimeoutContext, runtime};
use super::{PgSharedMetadataAdapter, meta_error_to_shared};

const SELECT_FILE_LOCK_FOR_UPDATE_SQL: &str = r#"
    SELECT ino, kind, exclusive_owner, shared_owners, lease_expires_at_unix_ms, generation
    FROM file_lock_leases
    WHERE vol = $1 AND ino = $2
    FOR UPDATE
"#;

const UPSERT_EMPTY_FILE_LOCK_ROW_SQL: &str = r#"
    INSERT INTO file_lock_leases (
        vol,
        ino,
        kind,
        exclusive_owner,
        shared_owners,
        lease_expires_at_unix_ms,
        generation,
        updated_at
    )
    VALUES ($1, $2, $3, NULL, '{}', 0, 0, now())
    ON CONFLICT (vol, ino) DO NOTHING
"#;

const UPDATE_FILE_LOCK_ROW_SQL: &str = r#"
    UPDATE file_lock_leases
    SET kind = $3,
        exclusive_owner = $4,
        shared_owners = $5,
        lease_expires_at_unix_ms = $6,
        generation = $7,
        updated_at = now()
    WHERE vol = $1 AND ino = $2
"#;

async fn persist_file_lock_and_notify(
    tx: &tokio_postgres::Transaction<'_>,
    volume_id: i64,
    ino: Ino,
    next: &FileLockLease,
    update_context: &'static str,
) -> MetaResult<()> {
    let shared_owners: Vec<String> = next.shared_owners.iter().cloned().collect();
    tx.execute(
        UPDATE_FILE_LOCK_ROW_SQL,
        &[
            &volume_id,
            &(ino as i64),
            &(next.kind as i16),
            &next.exclusive_owner,
            &shared_owners,
            &next.lease_expires_at_unix_ms,
            &(i64::try_from(next.generation).unwrap_or(i64::MAX)),
        ],
    )
    .await
    .map_err(|e| PgMetaEngine::classify_pg_error(update_context, e))?;
    let channel = PgMetaEngine::lock_notify_channel(volume_id);
    let payload = PgMetaEngine::encode_file_lock_notify_payload(ino, next.generation);
    let _ = tx
        .execute("SELECT pg_notify($1, $2)", &[&channel, &payload])
        .await;
    Ok(())
}

impl SharedFileLockPort for PgSharedMetadataAdapter {
    fn read_file_lock<'a>(
        &'a self,
        volume_id: i64,
        ino: Ino,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Option<FileLockLease>> {
        const OPERATION: &str = "read_file_lock";
        let pool = Arc::clone(&self.command_pool);
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, OPERATION)?;
            Self::race_cancel(ctx, OPERATION, async move {
                Self::with_port_client(
                    ctx,
                    pool,
                    timeout,
                    "read current file lock lease",
                    move |client| {
                        Box::pin(async move {
                            PgMetaEngine::current_file_lock_lease_with_client(
                                client, volume_id, ino,
                            )
                            .await
                        })
                    },
                )
                .await
                .map_err(|error| meta_error_to_shared(OPERATION, error))
            })
            .await
        })
    }

    fn acquire_file_lock<'a>(
        &'a self,
        volume_id: i64,
        ino: Ino,
        owner: &'a str,
        kind: HardLockKind,
        ttl: Duration,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, FileLockLeaseAcquireOutcome> {
        const OPERATION: &str = "acquire_file_lock";
        let pool = Arc::clone(&self.command_pool);
        let owner = owner.to_owned();
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, OPERATION)?;
            Self::race_cancel(ctx, OPERATION, async move {
                Self::with_port_client(
                    ctx,
                    pool,
                    timeout,
                    "acquire file lock lease",
                    move |client| {
                        Box::pin(async move {
                            let tx = client.transaction().await.map_err(|e| {
                                PgMetaEngine::classify_pg_error(
                                    "postgres file lock acquire begin tx failed",
                                    e,
                                )
                            })?;
                            tx.execute(
                                UPSERT_EMPTY_FILE_LOCK_ROW_SQL,
                                &[&volume_id, &(ino as i64), &(HardLockKind::Shared as i16)],
                            )
                            .await
                            .map_err(|e| {
                                PgMetaEngine::classify_pg_error(
                                    "postgres file lock acquire ensure row failed",
                                    e,
                                )
                            })?;
                            let row = tx
                                .query_opt(
                                    SELECT_FILE_LOCK_FOR_UPDATE_SQL,
                                    &[&volume_id, &(ino as i64)],
                                )
                                .await
                                .map_err(|e| {
                                    PgMetaEngine::classify_pg_error(
                                        "postgres file lock acquire select failed",
                                        e,
                                    )
                                })?;
                            let Some(row) = row else {
                                // The owner can release the conflicting lease between the two statements.
                                return runtime::finish_pooled_transaction(
                                    tx,
                                    Err(MetaError::Storage(
                                        "postgres file lock acquire select failed: query returned an unexpected number of rows".to_string(),
                                    )),
                                    |_| true,
                                    |e| {
                                        PgMetaEngine::classify_pg_error(
                                            "postgres file lock acquire rollback failed",
                                            e,
                                        )
                                    },
                                )
                                .await;
                            };
                            // Read the clock after `FOR UPDATE` so a lock wait cannot use a stale time.
                            let now_ms = PgMetaEngine::now_millis();
                            let raw_lease = PgMetaEngine::raw_file_lock_lease_from_row(row)?;
                            let decision = evaluate_file_lock_acquire(
                                Some(&raw_lease),
                                raw_lease.generation,
                                ino,
                                &owner,
                                kind,
                                now_ms,
                                ttl,
                            );
                            match decision {
                                FileLockAcquireDecision::PersistAndNotify(next) => {
                                    persist_file_lock_and_notify(
                                        &tx,
                                        volume_id,
                                        ino,
                                        &next,
                                        "postgres file lock acquire update failed",
                                    )
                                    .await?;
                                    tx.commit().await.map_err(|e| {
                                        PgMetaEngine::classify_pg_error(
                                            "postgres file lock acquire commit failed",
                                            e,
                                        )
                                    })?;
                                    Ok(Ok(FileLockLeaseAcquireOutcome::Acquired(next)))
                                }
                                FileLockAcquireDecision::Blocked(conflict) => {
                                    tx.rollback().await.map_err(|e| {
                                        PgMetaEngine::classify_pg_error(
                                            "postgres file lock acquire rollback failed",
                                            e,
                                        )
                                    })?;
                                    Ok(Ok(FileLockLeaseAcquireOutcome::Blocked(conflict)))
                                }
                            }
                        })
                    },
                )
                .await
                .and_then(|inner| inner)
                .map_err(|error| meta_error_to_shared(OPERATION, error))
            })
            .await
        })
    }

    fn renew_file_lock<'a>(
        &'a self,
        volume_id: i64,
        ino: Ino,
        owner: &'a str,
        expected_generation: u64,
        ttl: Duration,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, FileLockLeaseRenewOutcome> {
        const OPERATION: &str = "renew_file_lock";
        let pool = Arc::clone(&self.command_pool);
        let owner = owner.to_owned();
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, OPERATION)?;
            Self::race_cancel(ctx, OPERATION, async move {
                Self::with_port_client(ctx, pool, timeout, "renew file lock lease", move |client| {
                    Box::pin(async move {
                        let tx = client.transaction().await.map_err(|e| {
                            PgMetaEngine::classify_pg_error(
                                "postgres file lock renew begin tx failed",
                                e,
                            )
                        })?;
                        let row = tx
                            .query_opt(
                                SELECT_FILE_LOCK_FOR_UPDATE_SQL,
                                &[&volume_id, &(ino as i64)],
                            )
                            .await
                            .map_err(|e| {
                                PgMetaEngine::classify_pg_error(
                                    "postgres file lock renew select failed",
                                    e,
                                )
                            })?;
                        // Read the clock after `FOR UPDATE` so a lock wait cannot use a stale time.
                        let now_ms = PgMetaEngine::now_millis();
                        let raw_lease = match row {
                            Some(row) => Some(PgMetaEngine::raw_file_lock_lease_from_row(row)?),
                            None => None,
                        };
                        let decision = evaluate_file_lock_renew(
                            raw_lease.as_ref(),
                            &owner,
                            Some(expected_generation),
                            now_ms,
                            ttl,
                        );
                        match decision {
                            FileLockRenewDecision::PersistAndNotify(next) => {
                                persist_file_lock_and_notify(
                                    &tx,
                                    volume_id,
                                    ino,
                                    &next,
                                    "postgres file lock renew update failed",
                                )
                                .await?;
                                tx.commit().await.map_err(|e| {
                                    PgMetaEngine::classify_pg_error(
                                        "postgres file lock renew commit failed",
                                        e,
                                    )
                                })?;
                                Ok(FileLockLeaseRenewOutcome::Renewed(next))
                            }
                            FileLockRenewDecision::Lost(current) => {
                                tx.rollback().await.map_err(|e| {
                                    PgMetaEngine::classify_pg_error(
                                        "postgres file lock renew rollback failed",
                                        e,
                                    )
                                })?;
                                Ok(FileLockLeaseRenewOutcome::Lost(current))
                            }
                        }
                    })
                })
                .await
                .map_err(|error| meta_error_to_shared(OPERATION, error))
            })
            .await
        })
    }

    fn release_file_lock<'a>(
        &'a self,
        volume_id: i64,
        ino: Ino,
        owner: &'a str,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, FileLockLeaseReleaseOutcome> {
        const OPERATION: &str = "release_file_lock";
        let pool = Arc::clone(&self.command_pool);
        let owner = owner.to_owned();
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, OPERATION)?;
            Self::race_cancel(ctx, OPERATION, async move {
                Self::with_port_client(
                    ctx,
                    pool,
                    timeout,
                    "release file lock lease",
                    move |client| {
                        Box::pin(async move {
                            let tx = client.transaction().await.map_err(|e| {
                                PgMetaEngine::classify_pg_error(
                                    "postgres file lock release begin tx failed",
                                    e,
                                )
                            })?;
                            let row = tx
                                .query_opt(
                                    SELECT_FILE_LOCK_FOR_UPDATE_SQL,
                                    &[&volume_id, &(ino as i64)],
                                )
                                .await
                                .map_err(|e| {
                                    PgMetaEngine::classify_pg_error(
                                        "postgres file lock release select failed",
                                        e,
                                    )
                                })?;
                            // Read the clock after `FOR UPDATE` so a lock wait cannot use a stale time.
                            let now_ms = PgMetaEngine::now_millis();
                            let raw_lease = match row {
                                Some(row) => Some(PgMetaEngine::raw_file_lock_lease_from_row(row)?),
                                None => None,
                            };
                            let decision =
                                evaluate_file_lock_release(raw_lease.as_ref(), &owner, now_ms);
                            match decision {
                                FileLockReleaseDecision::NotHeld(current) => {
                                    tx.rollback().await.map_err(|e| {
                                        PgMetaEngine::classify_pg_error(
                                            "postgres file lock release rollback failed",
                                            e,
                                        )
                                    })?;
                                    Ok(FileLockLeaseReleaseOutcome::NotHeld(current))
                                }
                                FileLockReleaseDecision::UpdateAndNotify(next) => {
                                    persist_file_lock_and_notify(
                                        &tx,
                                        volume_id,
                                        ino,
                                        &next,
                                        "postgres file lock release update failed",
                                    )
                                    .await?;
                                    tx.commit().await.map_err(|e| {
                                        PgMetaEngine::classify_pg_error(
                                            "postgres file lock release commit failed",
                                            e,
                                        )
                                    })?;
                                    Ok(FileLockLeaseReleaseOutcome::Released(Some(next)))
                                }
                                FileLockReleaseDecision::DeleteAndNotify { next_generation } => {
                                    tx.execute(
                                        "DELETE FROM file_lock_leases WHERE vol = $1 AND ino = $2",
                                        &[&volume_id, &(ino as i64)],
                                    )
                                    .await
                                    .map_err(|e| {
                                        PgMetaEngine::classify_pg_error(
                                            "postgres file lock release delete failed",
                                            e,
                                        )
                                    })?;
                                    let channel = PgMetaEngine::lock_notify_channel(volume_id);
                                    let payload = PgMetaEngine::encode_file_lock_notify_payload(
                                        ino,
                                        next_generation,
                                    );
                                    let _ = tx
                                        .execute("SELECT pg_notify($1, $2)", &[&channel, &payload])
                                        .await;
                                    tx.commit().await.map_err(|e| {
                                        PgMetaEngine::classify_pg_error(
                                            "postgres file lock release commit failed",
                                            e,
                                        )
                                    })?;
                                    Ok(FileLockLeaseReleaseOutcome::Released(None))
                                }
                            }
                        })
                    },
                )
                .await
                .map_err(|error| meta_error_to_shared(OPERATION, error))
            })
            .await
        })
    }
}

struct PgChangeSubscription {
    volume_id: i64,
    scope: ChangeNotificationScope,
    channel: String,
    _client: tokio_postgres::Client,
    connection: crate::pg_transport::StudioPgConnection,
}

impl SharedChangeSubscription for PgChangeSubscription {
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
                    msg = std::future::poll_fn(|cx| self.connection.poll_message(cx)) => msg,
                };
                match message {
                    Some(Ok(tokio_postgres::AsyncMessage::Notification(notification))) => {
                        if notification.channel() != self.channel {
                            continue;
                        }
                        let kind = match self.scope {
                            ChangeNotificationScope::Metadata => {
                                ChangeNotificationKind::MetadataChanged {
                                    observed_version: notification
                                        .payload()
                                        .trim()
                                        .parse::<i64>()
                                        .ok(),
                                }
                            }
                            ChangeNotificationScope::FileLocks => {
                                // Malformed PG payloads are ignored, as before; the safety
                                // refresh still reconciles any lease they referred to.
                                let Some(ino) = PgMetaEngine::parse_file_lock_notify_payload(
                                    notification.payload(),
                                ) else {
                                    continue;
                                };
                                ChangeNotificationKind::FileLockChanged { ino: Some(ino) }
                            }
                        };
                        return Ok(ChangeNotification {
                            volume_id: self.volume_id,
                            kind,
                        });
                    }
                    Some(Ok(tokio_postgres::AsyncMessage::Notice(_))) => {}
                    Some(Ok(_)) => {}
                    Some(Err(err)) => {
                        return Err(meta_error_to_shared(
                            OPERATION,
                            PgMetaEngine::classify_pg_error("postgres notify poll failed", err),
                        ));
                    }
                    None => {
                        return Err(SharedMetadataError::NotFound {
                            resource: "change_notification_stream",
                        });
                    }
                }
            }
        })
    }
}

impl SharedChangeNotificationPort for PgSharedMetadataAdapter {
    fn subscribe<'a>(
        &'a self,
        volume_id: i64,
        scope: ChangeNotificationScope,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Box<dyn SharedChangeSubscription>> {
        const OPERATION: &str = "subscribe_change_notifications";
        let postgres_url = self.command_pool.postgres_url().to_owned();
        let pool_connect_timeout = self.command_pool.connect_timeout();
        Box::pin(async move {
            ctx.check(OPERATION)?;
            let connect_timeout = ctx
                .remaining()
                .map(|remaining| remaining.min(pool_connect_timeout))
                .ok_or_else(|| SharedMetadataError::DeadlineExceeded {
                    operation: OPERATION,
                    detail: RedactedBackendMessage::new(
                        "operation deadline elapsed before subscribe",
                    ),
                })?;

            let connect_label = match scope {
                ChangeNotificationScope::Metadata => "metadata notify connect",
                ChangeNotificationScope::FileLocks => "lock notify connect",
            };
            let connect_result = tokio::select! {
                biased;
                () = ctx.cancel.cancelled() => {
                    return Err(SharedMetadataError::Cancelled {
                        operation: OPERATION,
                        cause: ctx.cancel_cause,
                    });
                }
                r = tokio::time::timeout(
                    connect_timeout,
                    connect_studiofs_postgres(&postgres_url),
                ) => r,
            };
            let (client, mut connection) = connect_result
                .map_err(|_| {
                    meta_error_to_shared(
                        OPERATION,
                        PgMetaEngine::pg_timeout_error(
                            PgTimeoutContext::Connection(connect_label),
                            connect_timeout,
                        ),
                    )
                })?
                .map_err(|error| meta_error_to_shared(OPERATION, error))?;

            let channel = match scope {
                ChangeNotificationScope::Metadata => {
                    PgMetaEngine::metadata_notify_channel(volume_id)
                }
                ChangeNotificationScope::FileLocks => PgMetaEngine::lock_notify_channel(volume_id),
            };
            let listen_cmd = format!("LISTEN {channel}");
            {
                let listen = client.batch_execute(&listen_cmd);
                tokio::pin!(listen);
                loop {
                    let message = tokio::time::timeout(
                        Duration::from_millis(PgMetaEngine::METADATA_NOTIFY_IDLE_POLL_INTERVAL_MS),
                        std::future::poll_fn(|cx| connection.poll_message(cx)),
                    );
                    tokio::select! {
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
                                detail: RedactedBackendMessage::new(
                                    "LISTEN did not complete before the subscribe deadline",
                                ),
                            });
                        }
                        r = &mut listen => {
                            r.map_err(|e| {
                                meta_error_to_shared(
                                    OPERATION,
                                    PgMetaEngine::classify_pg_error(
                                        format!("postgres LISTEN {channel} failed"),
                                        e,
                                    ),
                                )
                            })?;
                            break;
                        }
                        msg = message => {
                            match msg {
                                Ok(Some(Ok(tokio_postgres::AsyncMessage::Notice(_)))) => {}
                                Ok(Some(Ok(_))) => {}
                                Ok(Some(Err(err))) => {
                                    return Err(meta_error_to_shared(
                                        OPERATION,
                                        PgMetaEngine::classify_pg_error(
                                            "postgres notify LISTEN poll failed",
                                            err,
                                        ),
                                    ));
                                }
                                Ok(None) => {
                                    return Err(SharedMetadataError::NotFound {
                                        resource: "change_notification_stream",
                                    });
                                }
                                Err(_) => {}
                            }
                        }
                    }
                }
            }

            let subscription: Box<dyn SharedChangeSubscription> = Box::new(PgChangeSubscription {
                volume_id,
                scope,
                channel,
                _client: client,
                connection,
            });
            Ok(subscription)
        })
    }
}
