//! `SharedSessionPort` for the Redis backend (SFS-1045 WU3).
//!
//! Every lease decision runs inside `studiofs_meta_v1` on server `TIME`. This
//! module maps the typed script replies onto the port contract. When a write
//! outcome is ambiguous (its reply was lost or malformed), it re-reads the
//! stored record and reports success only if the record proves the write
//! applied. It never re-sends a write.

use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::Deserialize;
use uuid::Uuid;

use crate::client_sessions::{ClientSession, SessionCapabilities};
use crate::shared_metadata::capabilities::SharedBackendPrimitive;
use crate::shared_metadata::error::{
    PublicationFenceReason, RedactedBackendMessage, SharedMetadataError, SharedMetadataResult,
};
use crate::shared_metadata::ports::{SharedMetadataFuture, SharedSessionPort};
use crate::shared_metadata::types::{RemoteCallContext, SessionLease, SessionRegistrationRequest};

use super::bootstrap;
use super::keyspace::VolumeKeys;
use super::lua_library::{LuaSessionListing, MAX_PRUNE_SESSIONS};
use super::publish::{AOF_CONFIRM_TTL, ensure_aof_barrier};
use super::shared_adapter::{RedisEventLogAdapter, is_definite_no_write_error};
use super::transport::RedisCommandTransport;

const OP_LIST: &str = "list_sessions";
const OP_REGISTER: &str = "register_session";
const OP_RENEW: &str = "renew_session";

/// Strict JSON schema of a `sess:data` record written by `studiofs_meta_v1`.
///
/// Unknown fields are rejected so a schema drift fails closed as an integrity error.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredRecord {
    owner: String,
    build: String,
    capabilities: SessionCapabilities,
    policy_epoch: u64,
    fencing_token: i64,
    heartbeat_at_ms: i64,
    lease_expires_at_ms: i64,
    active: bool,
}

/// One decoded session. `session.active` is evaluated on the server clock.
#[derive(Debug, Clone)]
struct StoredSession {
    owner: String,
    /// The stored `active` flag, before the lease-expiry check.
    record_active: bool,
    session: ClientSession,
}

/// Every stored session, sorted by identity, with the server clock of the read.
#[derive(Debug, Clone)]
struct SessionListing {
    now_ms: i64,
    sessions: Vec<StoredSession>,
}

impl SessionListing {
    fn find(&self, session_id: Uuid) -> Option<&StoredSession> {
        self.sessions
            .iter()
            .find(|stored| stored.session.session_id == session_id)
    }
}

fn integrity(detail: &'static str) -> SharedMetadataError {
    SharedMetadataError::Integrity {
        operation: OP_LIST,
        detail: RedactedBackendMessage::new(detail),
    }
}

fn timestamp(ms: i64) -> SharedMetadataResult<DateTime<Utc>> {
    DateTime::<Utc>::from_timestamp_millis(ms)
        .ok_or_else(|| integrity("session timestamp out of range"))
}

/// Decodes every record of a listing reply strictly.
fn decode_listing(listing: LuaSessionListing) -> SharedMetadataResult<SessionListing> {
    let now_ms = listing.now_ms;
    let mut sessions = Vec::with_capacity(listing.records.len());
    for (session_id, json) in listing.records {
        let session_id =
            Uuid::parse_str(&session_id).map_err(|_| integrity("session id is not a UUID"))?;
        let record: StoredRecord = serde_json::from_str(&json)
            .map_err(|_| integrity("session record does not match the stored schema"))?;
        let StoredRecord {
            owner,
            build,
            capabilities,
            policy_epoch,
            fencing_token,
            heartbeat_at_ms,
            lease_expires_at_ms,
            active,
        } = record;
        if fencing_token < 1 || heartbeat_at_ms < 0 || lease_expires_at_ms < 0 {
            return Err(integrity("session record has out-of-range fields"));
        }
        let policy_epoch =
            i64::try_from(policy_epoch).map_err(|_| integrity("session policy epoch overflow"))?;
        let heartbeat_at = timestamp(heartbeat_at_ms)?;
        let lease_expires_at = timestamp(lease_expires_at_ms)?;
        sessions.push(StoredSession {
            owner,
            record_active: active,
            session: ClientSession {
                session_id,
                build,
                capabilities,
                policy_epoch,
                fencing_token,
                heartbeat_at,
                lease_expires_at,
                active: active && lease_expires_at_ms > now_ms,
            },
        });
    }
    sessions.sort_by_key(|stored| stored.session.session_id);
    Ok(SessionListing { now_ms, sessions })
}

async fn read_listing(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<SessionListing> {
    decode_listing(bootstrap::list_session_records(transport, keys, ctx).await?)
}

/// Returns the lease when the record proves this registration applied.
fn registration_applied(
    listing: &SessionListing,
    request: &SessionRegistrationRequest,
) -> Option<SessionLease> {
    let stored = listing.find(request.session_id)?;
    let applied = stored.owner == request.owner
        && stored.record_active
        && stored.session.fencing_token == 1
        && u64::try_from(stored.session.policy_epoch).ok() == Some(request.policy_epoch)
        && stored.session.lease_expires_at.timestamp_millis() > listing.now_ms;
    applied.then(|| SessionLease {
        session_id: request.session_id,
        owner: request.owner.clone(),
        fencing_token: 1,
        policy_epoch: request.policy_epoch,
        expires_at: stored.session.lease_expires_at,
    })
}

/// Returns the refreshed lease when the record proves this renewal applied.
///
/// The record must still belong to the caller, be live on the server clock,
/// carry the held token or the token+1 reacquire generation, and expire no
/// earlier than the lease the caller already held. A renewal that did not
/// apply leaves the old, still-live expiry in place. The lease returned is
/// the server's stored truth either way.
fn renewal_applied(
    listing: &SessionListing,
    lease: &SessionLease,
    policy_epoch: u64,
) -> Option<SessionLease> {
    let stored = listing.find(lease.session_id)?;
    let token = stored.session.fencing_token;
    let lease_ms = stored.session.lease_expires_at.timestamp_millis();
    let token_consistent = matches!(token.checked_sub(lease.fencing_token), Some(0 | 1));
    let applied = stored.owner == lease.owner
        && stored.record_active
        && token_consistent
        && u64::try_from(stored.session.policy_epoch).ok() == Some(policy_epoch)
        && lease_ms > listing.now_ms
        // An applied renewal always moves the expiry forward; an unchanged one
        // is the held lease, not proof that this renewal ran.
        && lease_ms > lease.expires_at.timestamp_millis();
    applied.then(|| SessionLease {
        session_id: lease.session_id,
        owner: lease.owner.clone(),
        fencing_token: token,
        policy_epoch,
        expires_at: stored.session.lease_expires_at,
    })
}

/// A close has applied when the record is absent or already inactive.
fn close_applied(listing: &SessionListing, session_id: Uuid) -> bool {
    listing
        .find(session_id)
        .is_none_or(|stored| !stored.record_active)
}

fn lease_lost(detail: &'static str) -> SharedMetadataError {
    SharedMetadataError::LeaseLost {
        lease_kind: "client_session",
        detail: RedactedBackendMessage::new(detail),
    }
}

impl SharedSessionPort for RedisEventLogAdapter {
    fn register_session<'a>(
        &'a self,
        request: &'a SessionRegistrationRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, SessionLease> {
        Box::pin(async move {
            self.profile.require(
                SharedBackendPrimitive::LeaseTtlWithFencingTokens,
                OP_REGISTER,
            )?;
            // Deterministic local refusals return before any command, so they
            // are never reconciled as unknown outcomes.
            bootstrap::lease_ttl_millis(request.ttl, OP_REGISTER)?;
            let keys = self.volume_keys(request.volume_id)?;
            let transport = self.transport();
            match bootstrap::register_session(transport, &keys, request, ctx).await {
                Ok(lease) => Ok(lease),
                Err(error) if is_definite_no_write_error(&error) => Err(error),
                Err(error) => match read_listing(transport, &keys, ctx)
                    .await
                    .ok()
                    .and_then(|listing| registration_applied(&listing, request))
                {
                    // The write applied in memory; confirm it on disk before
                    // reporting the grant.
                    Some(lease) => {
                        ensure_aof_barrier(transport, &keys, None, AOF_CONFIRM_TTL, ctx).await?;
                        Ok(lease)
                    }
                    None => Err(error),
                },
            }
        })
    }

    fn renew_session<'a>(
        &'a self,
        volume_id: i64,
        lease: &'a SessionLease,
        policy_epoch: u64,
        ttl: Duration,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, SessionLease> {
        Box::pin(async move {
            self.profile
                .require(SharedBackendPrimitive::LeaseTtlWithFencingTokens, OP_RENEW)?;
            bootstrap::lease_ttl_millis(ttl, OP_RENEW)?;
            let keys = self.volume_keys(volume_id)?;
            let transport = self.transport();
            // `require_live = false`: an expired lease reacquires with token + 1.
            let error = match bootstrap::renew_session(
                transport,
                &keys,
                lease,
                policy_epoch,
                ttl,
                false,
                ctx,
            )
            .await
            {
                Ok(renewed) => return Ok(renewed),
                Err(error) => error,
            };
            if !is_definite_no_write_error(&error)
                && let Some(renewed) = read_listing(transport, &keys, ctx)
                    .await
                    .ok()
                    .and_then(|listing| renewal_applied(&listing, lease, policy_epoch))
            {
                ensure_aof_barrier(transport, &keys, None, AOF_CONFIRM_TTL, ctx).await?;
                return Ok(renewed);
            }
            Err(match error {
                SharedMetadataError::PublicationFenced(
                    PublicationFenceReason::SessionFenceLost,
                ) => lease_lost("session expired, closed, or fenced by a newer lease"),
                other => other,
            })
        })
    }

    fn close_session<'a>(
        &'a self,
        volume_id: i64,
        session_id: Uuid,
        owner: &'a str,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, ()> {
        Box::pin(async move {
            let keys = self.volume_keys(volume_id)?;
            let transport = self.transport();
            let error =
                match bootstrap::close_session(transport, &keys, session_id, owner, ctx).await {
                    Ok(()) => return Ok(()),
                    // Absent, or not owned by `owner`: this owner holds no live
                    // lease to close. The in-memory and PostgreSQL adapters are
                    // no-ops here too.
                    Err(SharedMetadataError::PublicationFenced(
                        PublicationFenceReason::SessionFenceLost,
                    )) => return Ok(()),
                    Err(error) => error,
                };
            if !is_definite_no_write_error(&error)
                && read_listing(transport, &keys, ctx)
                    .await
                    .is_ok_and(|listing| close_applied(&listing, session_id))
            {
                return Ok(());
            }
            Err(error)
        })
    }

    fn list_sessions<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Vec<ClientSession>> {
        Box::pin(async move {
            let keys = self.volume_keys(volume_id)?;
            let listing = read_listing(self.transport(), &keys, ctx).await?;
            Ok(listing
                .sessions
                .into_iter()
                .map(|stored| stored.session)
                .collect())
        })
    }

    fn prune_expired_sessions<'a>(
        &'a self,
        volume_id: i64,
        retention: Duration,
        max_sessions: usize,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, u64> {
        Box::pin(async move {
            // The script bounds every call to MAX_PRUNE_SESSIONS; a larger
            // request is clamped, and zero issues no I/O.
            let bound = u64::try_from(max_sessions.min(MAX_PRUNE_SESSIONS)).unwrap_or(0);
            if bound == 0 {
                return Ok(0);
            }
            let keys = self.volume_keys(volume_id)?;
            bootstrap::prune_expired_sessions(self.transport(), &keys, retention, bound, ctx).await
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use chrono::{DateTime, Utc};
    use redis::Value;
    use tokio_util::sync::CancellationToken;
    use uuid::Uuid;

    use super::*;
    use crate::redis_engine::keyspace::RedisKeyPrefix;
    use crate::redis_engine::lua_library::{
        FN_CLOSE_SESSION, FN_REGISTER_SESSION, FN_RENEW_SESSION, FN_TOUCH_AOF_BARRIER,
    };
    use crate::redis_engine::publish::test_support::{
        ScriptedTransport, Step, array, bulk, durable, refusal, unavailable, unit_ok,
    };

    /// The durability barrier a reconciled grant must pass before it is reported.
    fn barrier_ok() -> Step {
        Step::Fcall {
            function: FN_TOUCH_AOF_BARRIER,
            reply: Ok((unit_ok(), durable(1))),
        }
    }
    use crate::redis_engine::transport::map_transport_error;

    const NOW: i64 = 1_700_000_010_000;
    const LEASE: i64 = 1_700_000_040_000;

    fn sid(n: u128) -> Uuid {
        Uuid::from_u128(n)
    }

    fn ctx() -> RemoteCallContext {
        RemoteCallContext::with_timeout(Duration::from_secs(30), CancellationToken::new())
    }

    fn caps() -> SessionCapabilities {
        SessionCapabilities {
            volume_format_min: 7,
            volume_format_max: 7,
            write_requirement_max: 1,
            read: Vec::new(),
            write: Vec::new(),
            maintain: Vec::new(),
        }
    }

    fn record_value(
        owner: &str,
        token: i64,
        epoch: u64,
        lease: i64,
        active: bool,
    ) -> serde_json::Value {
        serde_json::json!({
            "owner": owner,
            "build": "sfs-test",
            "capabilities": caps(),
            "policy_epoch": epoch,
            "fencing_token": token,
            "heartbeat_at_ms": lease - 30_000,
            "lease_expires_at_ms": lease,
            "active": active,
        })
    }

    fn record(owner: &str, token: i64, epoch: u64, lease: i64, active: bool) -> String {
        record_value(owner, token, epoch, lease, active).to_string()
    }

    fn int(value: i64) -> Value {
        Value::Int(value)
    }

    fn listing_reply(now: i64, records: &[(Uuid, String)]) -> Value {
        let mut items = vec![
            bulk("ok"),
            bulk(&now.to_string()),
            bulk(&records.len().to_string()),
        ];
        for (id, json) in records {
            items.push(bulk(&id.to_string()));
            items.push(bulk(json));
        }
        array(items)
    }

    fn session_reply(token: i64, epoch: i64, now: i64, lease: i64) -> Value {
        array(vec![
            bulk("ok"),
            int(token),
            int(epoch),
            int(now),
            int(lease),
        ])
    }

    fn query(reply: Value) -> Step {
        Step::Query {
            command: "FCALL",
            reply: Ok(reply),
        }
    }

    fn fcall(function: &'static str, reply: Value) -> Step {
        Step::Fcall {
            function,
            reply: Ok((reply, durable(1))),
        }
    }

    fn fcall_lost(function: &'static str) -> Step {
        Step::Fcall {
            function,
            reply: Err(unavailable()),
        }
    }

    fn port(steps: Vec<Step>) -> (RedisEventLogAdapter, Arc<ScriptedTransport>) {
        let script = Arc::new(ScriptedTransport::new(steps));
        (
            RedisEventLogAdapter::new(script.clone(), RedisKeyPrefix::default_v1()),
            script,
        )
    }

    fn request(owner: &str, epoch: u64) -> SessionRegistrationRequest {
        SessionRegistrationRequest {
            volume_id: 7,
            session_id: sid(1),
            owner: owner.to_owned(),
            build: "sfs-test".to_owned(),
            capabilities: caps(),
            policy_epoch: epoch,
            ttl: Duration::from_secs(60),
        }
    }

    fn held_lease(token: i64, expires_ms: i64) -> SessionLease {
        SessionLease {
            session_id: sid(1),
            owner: "client-slot:1".to_owned(),
            fencing_token: token,
            policy_epoch: 0,
            expires_at: DateTime::<Utc>::from_timestamp_millis(expires_ms).expect("timestamp"),
        }
    }

    fn own_record(token: i64, lease: i64, active: bool) -> Value {
        listing_reply(
            NOW,
            &[(sid(1), record("client-slot:1", token, 0, lease, active))],
        )
    }

    #[tokio::test]
    async fn list_decodes_records_and_evaluates_activity_on_server_clock() {
        let reply = listing_reply(
            NOW,
            &[
                (sid(3), record("client-slot:3", 2, 0, NOW - 1, true)),
                (sid(1), record("client-slot:1", 1, 0, LEASE, true)),
                (sid(2), record("client-slot:2", 4, 0, LEASE, false)),
            ],
        );
        let (adapter, script) = port(vec![query(reply)]);
        let sessions = adapter
            .list_sessions(7, &ctx())
            .await
            .expect("listing decodes");
        assert_eq!(script.remaining(), 0);
        let ids: Vec<Uuid> = sessions.iter().map(|s| s.session_id).collect();
        assert_eq!(ids, vec![sid(1), sid(2), sid(3)], "sorted by identity");
        let active: Vec<bool> = sessions.iter().map(|s| s.active).collect();
        assert_eq!(active, vec![true, false, false], "lapsed lease is inactive");
        assert_eq!(sessions[1].fencing_token, 4);
        assert_eq!(sessions[0].capabilities, caps());
        assert_eq!(sessions[0].lease_expires_at.timestamp_millis(), LEASE);
    }

    #[tokio::test]
    async fn list_rejects_malformed_replies_as_integrity_errors() {
        let good = record("client-slot:1", 1, 0, LEASE, true);
        let mut extra: serde_json::Value = serde_json::from_str(&good).expect("json");
        extra["unexpected"] = serde_json::json!(1);
        let id = sid(1).to_string();
        let replies = vec![
            // Declared count does not match the field layout.
            array(vec![
                bulk("ok"),
                bulk("1"),
                bulk("2"),
                bulk(&id),
                bulk(&good),
            ]),
            // Count above the listing bound.
            array(vec![bulk("ok"), bulk("1"), bulk("257")]),
            // Session identity is not a UUID.
            array(vec![
                bulk("ok"),
                bulk("1"),
                bulk("1"),
                bulk("nope"),
                bulk(&good),
            ]),
            // Record with an unknown field.
            array(vec![
                bulk("ok"),
                bulk("1"),
                bulk("1"),
                bulk(&id),
                bulk(&extra.to_string()),
            ]),
            // Truncated record JSON.
            array(vec![
                bulk("ok"),
                bulk("1"),
                bulk("1"),
                bulk(&id),
                bulk("{\"owner\":"),
            ]),
            // Unknown reply tag.
            array(vec![bulk("weird")]),
        ];
        for reply in replies {
            let (adapter, _) = port(vec![query(reply.clone())]);
            let error = adapter
                .list_sessions(7, &ctx())
                .await
                .expect_err("malformed listing must fail");
            assert!(
                matches!(error, SharedMetadataError::Integrity { .. }),
                "reply {reply:?} gave {error:?}"
            );
        }
    }

    #[tokio::test]
    async fn list_over_bound_refusal_is_typed_storage_error() {
        let (adapter, _) = port(vec![query(refusal("SESSION_LIMIT", &["300", "256"]))]);
        let error = adapter
            .list_sessions(7, &ctx())
            .await
            .expect_err("over-bound table is refused");
        assert!(
            matches!(error, SharedMetadataError::Storage { .. }),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn register_ambiguous_reply_reconciles_to_applied_session() {
        let (adapter, script) = port(vec![
            fcall_lost(FN_REGISTER_SESSION),
            query(own_record(1, LEASE, true)),
            barrier_ok(),
        ]);
        let lease = adapter
            .register_session(&request("client-slot:1", 0), &ctx())
            .await
            .expect("applied registration is reconciled");
        assert_eq!(lease.fencing_token, 1);
        assert_eq!(lease.owner, "client-slot:1");
        assert_eq!(lease.expires_at.timestamp_millis(), LEASE);
        assert_eq!(script.remaining(), 0);
    }

    #[tokio::test]
    async fn register_ambiguous_reply_without_record_propagates_original_error() {
        let (adapter, script) = port(vec![
            fcall_lost(FN_REGISTER_SESSION),
            query(listing_reply(NOW, &[])),
        ]);
        let error = adapter
            .register_session(&request("client-slot:1", 0), &ctx())
            .await
            .expect_err("no record means the registration is not proven");
        assert_eq!(
            error,
            map_transport_error(OP_REGISTER, unavailable(), &ctx()),
            "the original transport error propagates"
        );
        assert_eq!(script.remaining(), 0);
    }

    #[tokio::test]
    async fn register_definite_refusal_never_reads_back() {
        let (adapter, script) = port(vec![Step::Fcall {
            function: FN_REGISTER_SESSION,
            reply: Ok((refusal("POLICY_EPOCH_STALE", &["5", "0"]), durable(1))),
        }]);
        let error = adapter
            .register_session(&request("client-slot:1", 5), &ctx())
            .await
            .expect_err("stale epoch refused");
        assert!(matches!(
            error,
            SharedMetadataError::PublicationFenced(PublicationFenceReason::PolicyEpochStale { .. })
        ));
        assert_eq!(script.remaining(), 0, "no list was issued");
    }

    #[tokio::test]
    async fn renew_ambiguous_reply_reconciles_when_live_and_not_older() {
        let (adapter, script) = port(vec![
            fcall_lost(FN_RENEW_SESSION),
            query(own_record(1, LEASE, true)),
            barrier_ok(),
        ]);
        let renewed = adapter
            .renew_session(
                7,
                &held_lease(1, LEASE - 30_000),
                0,
                Duration::from_secs(60),
                &ctx(),
            )
            .await
            .expect("applied renewal is reconciled");
        assert_eq!(renewed.fencing_token, 1);
        assert_eq!(renewed.expires_at.timestamp_millis(), LEASE);
        assert_eq!(script.remaining(), 0);
    }

    #[tokio::test]
    async fn renew_ambiguous_reply_with_unchanged_expiry_is_not_a_renewal() {
        let (adapter, script) = port(vec![
            fcall_lost(FN_RENEW_SESSION),
            query(own_record(1, LEASE, true)),
        ]);
        let error = adapter
            .renew_session(7, &held_lease(1, LEASE), 0, Duration::from_secs(60), &ctx())
            .await
            .expect_err("the held lease is no proof that the renewal ran");
        assert_eq!(error, map_transport_error(OP_RENEW, unavailable(), &ctx()));
        assert_eq!(script.remaining(), 0);
    }

    #[tokio::test]
    async fn sub_millisecond_ttl_is_refused_before_any_command() {
        // An empty script panics on any command, proving nothing is sent.
        let (adapter, script) = port(vec![]);
        for ttl in [Duration::ZERO, Duration::from_micros(500)] {
            let error = adapter
                .renew_session(7, &held_lease(1, LEASE), 0, ttl, &ctx())
                .await
                .expect_err("a zero TTL is refused locally");
            assert!(
                matches!(error, SharedMetadataError::Storage { .. }),
                "{error:?}"
            );
        }
        assert_eq!(script.remaining(), 0);
    }

    #[tokio::test]
    async fn renew_ambiguous_reply_rejects_foreign_token_or_lapsed_lease() {
        let cases = [
            // Token drifted beyond the reacquire generation.
            own_record(5, LEASE, true),
            // Lease already expired on the server clock.
            listing_reply(
                NOW,
                &[(sid(1), record("client-slot:1", 1, 0, NOW - 1, true))],
            ),
            // Closed record.
            own_record(1, LEASE, false),
        ];
        for listed in cases {
            let (adapter, _) = port(vec![fcall_lost(FN_RENEW_SESSION), query(listed)]);
            let error = adapter
                .renew_session(
                    7,
                    &held_lease(1, LEASE - 30_000),
                    0,
                    Duration::from_secs(60),
                    &ctx(),
                )
                .await
                .expect_err("unproven renewal must propagate");
            assert_eq!(
                error,
                map_transport_error(OP_RENEW, unavailable(), &ctx()),
                "the original transport error propagates"
            );
        }
    }

    #[tokio::test]
    async fn renew_fence_refusal_maps_to_lease_lost() {
        let (adapter, _) = port(vec![Step::Fcall {
            function: FN_RENEW_SESSION,
            reply: Ok((refusal("SESSION_FENCE_LOST", &[]), durable(1))),
        }]);
        let error = adapter
            .renew_session(7, &held_lease(1, LEASE), 0, Duration::from_secs(60), &ctx())
            .await
            .expect_err("fenced renewal fails closed");
        assert!(matches!(
            error,
            SharedMetadataError::LeaseLost {
                lease_kind: "client_session",
                ..
            }
        ));
    }

    #[tokio::test]
    async fn renew_success_returns_script_token_and_expiry() {
        let (adapter, _) = port(vec![fcall(
            FN_RENEW_SESSION,
            session_reply(2, 0, NOW, LEASE),
        )]);
        let renewed = adapter
            .renew_session(
                7,
                &held_lease(1, NOW - 1),
                0,
                Duration::from_secs(60),
                &ctx(),
            )
            .await
            .expect("renewal succeeds");
        assert_eq!(
            renewed.fencing_token, 2,
            "expired lease reacquires with token + 1"
        );
        assert_eq!(renewed.expires_at.timestamp_millis(), LEASE);
    }

    #[tokio::test]
    async fn close_fence_refusal_is_idempotent_success() {
        let (adapter, _) = port(vec![Step::Fcall {
            function: FN_CLOSE_SESSION,
            reply: Ok((refusal("SESSION_FENCE_LOST", &[]), durable(1))),
        }]);
        adapter
            .close_session(7, sid(1), "client-slot:1", &ctx())
            .await
            .expect("closing an absent or foreign session is a no-op");
    }

    #[tokio::test]
    async fn close_ambiguous_reply_reconciles_inactive_or_absent() {
        let (adapter, script) = port(vec![
            fcall_lost(FN_CLOSE_SESSION),
            query(own_record(2, NOW, false)),
            fcall_lost(FN_CLOSE_SESSION),
            query(listing_reply(NOW, &[])),
        ]);
        adapter
            .close_session(7, sid(1), "client-slot:1", &ctx())
            .await
            .expect("inactive record reconciles");
        adapter
            .close_session(7, sid(1), "client-slot:1", &ctx())
            .await
            .expect("absent record reconciles");
        assert_eq!(script.remaining(), 0);
    }

    #[tokio::test]
    async fn close_ambiguous_reply_with_live_session_propagates() {
        let (adapter, _) = port(vec![
            fcall_lost(FN_CLOSE_SESSION),
            query(own_record(1, LEASE, true)),
        ]);
        adapter
            .close_session(7, sid(1), "client-slot:1", &ctx())
            .await
            .expect_err("a still-active session is not closed");
    }

    #[tokio::test]
    async fn prune_returns_deleted_count_and_zero_bound_issues_no_io() {
        let (adapter, script) = port(vec![Step::Fcall {
            function: "sfs_prune_expired_sessions",
            reply: Ok((array(vec![bulk("ok"), int(2)]), durable(1))),
        }]);
        let pruned = adapter
            .prune_expired_sessions(7, Duration::from_secs(0), 1_000, &ctx())
            .await
            .expect("prune succeeds");
        assert_eq!(pruned, 2);
        assert_eq!(script.remaining(), 0);

        let (idle, idle_script) = port(Vec::new());
        assert_eq!(
            idle.prune_expired_sessions(7, Duration::from_secs(0), 0, &ctx())
                .await
                .expect("zero bound is a no-op"),
            0
        );
        assert_eq!(idle_script.remaining(), 0);
    }

    #[tokio::test]
    async fn prune_malformed_reply_is_integrity_error() {
        let (adapter, _) = port(vec![Step::Fcall {
            function: "sfs_prune_expired_sessions",
            reply: Ok((array(vec![bulk("ok"), bulk("x")]), durable(1))),
        }]);
        let error = adapter
            .prune_expired_sessions(7, Duration::from_secs(0), 10, &ctx())
            .await
            .expect_err("malformed prune reply");
        assert!(
            matches!(error, SharedMetadataError::Integrity { .. }),
            "{error:?}"
        );
    }
}
