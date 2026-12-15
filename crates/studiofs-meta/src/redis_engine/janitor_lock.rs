//! Fenced global Janitor lock over `gc:lock` (SFS-1045 WU2).
//!
//! Implements [`SharedJanitorLockPort`](crate::shared_metadata::ports::SharedJanitorLockPort) for [`RedisEventLogAdapter`] on the
//! generic single-flight fenced lease in `studiofs_meta_v1.lua`. Lua decides
//! every grant, renewal, and release against server `TIME`. This module builds
//! the commands, decodes replies strictly, and returns a grant only after the AOF
//! barrier confirms the write.
//!
//! An ambiguous outcome (a transport failure or malformed reply after the
//! `FCALL` may have run) is resolved by the read-only `sfs_janitor_lock_read`.
//! A write is never re-sent. The Lua primitive is reused by SFS-1047 for
//! snapshot and deletion leases.

use std::time::Duration;

use redis::{Cmd, Value};

use crate::shared_metadata::capabilities::SharedBackendPrimitive;
use crate::shared_metadata::error::{SharedMetadataError, SharedMetadataResult};
use crate::shared_metadata::ports::{SharedJanitorLockPort, SharedMetadataFuture};
use crate::shared_metadata::types::{LeaseToken, RemoteCallContext};

use super::checkpoint::{timestamp, ttl_millis};
use super::file_locks::{LockWriteFailure, execute_lock_write};
use super::keyspace::VolumeKeys;
use super::lua_library::{
    ArgList, FN_JANITOR_LOCK_ACQUIRE, FN_JANITOR_LOCK_READ, FN_JANITOR_LOCK_RELEASE,
    FN_JANITOR_LOCK_RENEW, FN_JANITOR_LOCK_VALIDATE, exact, fcall, field_flag, field_i64,
    malformed, refusal, split, text_of,
};
use super::publish::{AOF_CONFIRM_TTL, ensure_aof_barrier};
use super::settings::{query, storage};
use super::shared_adapter::RedisEventLogAdapter;
use super::transport::RedisCommandTransport;

/// Longest Janitor lease the server accepts, matching checkpoint leases.
pub const MAX_JANITOR_LOCK_TTL: Duration = Duration::from_secs(24 * 60 * 60);

/// Longest lease owner identity in bytes, as enforced by the Lua primitive.
pub const MAX_LEASE_OWNER_BYTES: usize = 128;

/// Refusal code for renew and other holder-only operations.
const CODE_NOT_HELD: &str = "FENCED_LEASE_NOT_HELD";

const OP_ACQUIRE: &str = "try_acquire_janitor_lock";
const OP_RENEW: &str = "renew_janitor_lock";
const OP_RELEASE: &str = "release_janitor_lock";
const OP_VALIDATE: &str = "validate_janitor_lock";
const OP_READ: &str = "read_janitor_lock";

/// A stored `gc:lock` record. An expired record is a tombstone that keeps its token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredJanitorLease {
    /// Holder identity as stored.
    pub owner: String,
    /// Monotonic fencing token as stored (always at least 1).
    pub fencing_token: i64,
    /// Server-clock expiry in milliseconds.
    pub expires_at_ms: i64,
}

/// A read-only view of `gc:lock` together with the server time it was read at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JanitorLockSnapshot {
    /// The stored record, or `None` when the record was never written.
    pub record: Option<StoredJanitorLease>,
    /// Server `TIME` observed in the same script, in milliseconds.
    pub now_ms: i64,
}

/// Builds `FCALL sfs_janitor_lock_acquire` (2 keys: `meta`, `gc:lock`).
#[must_use]
pub fn janitor_lock_acquire_cmd(keys: [&str; 2], owner: &str, ttl_ms: u64) -> Cmd {
    let mut args = ArgList::default();
    args.text(owner).number(ttl_ms);
    fcall(FN_JANITOR_LOCK_ACQUIRE, &keys, args)
}

/// Builds `FCALL sfs_janitor_lock_renew` (2 keys).
#[must_use]
pub fn janitor_lock_renew_cmd(
    keys: [&str; 2],
    owner: &str,
    fencing_token: i64,
    ttl_ms: u64,
) -> Cmd {
    let mut args = ArgList::default();
    args.text(owner).number(fencing_token).number(ttl_ms);
    fcall(FN_JANITOR_LOCK_RENEW, &keys, args)
}

/// Builds `FCALL sfs_janitor_lock_release` (2 keys).
#[must_use]
pub fn janitor_lock_release_cmd(keys: [&str; 2], owner: &str, fencing_token: i64) -> Cmd {
    let mut args = ArgList::default();
    args.text(owner).number(fencing_token);
    fcall(FN_JANITOR_LOCK_RELEASE, &keys, args)
}

/// Builds `FCALL sfs_janitor_lock_validate` (2 keys, read-only).
#[must_use]
pub fn janitor_lock_validate_cmd(keys: [&str; 2], owner: &str, fencing_token: i64) -> Cmd {
    let mut args = ArgList::default();
    args.text(owner).number(fencing_token);
    fcall(FN_JANITOR_LOCK_VALIDATE, &keys, args)
}

/// Builds `FCALL sfs_janitor_lock_read` (2 keys, read-only, no arguments).
#[must_use]
pub fn janitor_lock_read_cmd(keys: [&str; 2]) -> Cmd {
    fcall(FN_JANITOR_LOCK_READ, &keys, ArgList::default())
}

/// Decodes `sfs_janitor_lock_acquire`: `ok token expires_ms` or `busy`.
///
/// # Errors
///
/// Returns the mapped refusal for `err`, or [`SharedMetadataError::Integrity`]
/// for a malformed reply.
pub fn decode_janitor_lock_acquire_reply(value: Value) -> SharedMetadataResult<Option<(i64, i64)>> {
    let (tag, fields) = split(value, OP_ACQUIRE)?;
    match tag.as_str() {
        "ok" => {
            exact(&fields, 2, OP_ACQUIRE)?;
            Ok(Some(decode_grant(&fields, OP_ACQUIRE)?))
        }
        "busy" => {
            exact(&fields, 0, OP_ACQUIRE)?;
            Ok(None)
        }
        "err" => Err(refusal(OP_ACQUIRE, &fields)),
        _ => Err(malformed(OP_ACQUIRE, "unknown reply tag")),
    }
}

/// Decodes `sfs_janitor_lock_renew`: `ok token expires_ms`, or `None` for the
/// `FENCED_LEASE_NOT_HELD` refusal (the lease is no longer held by this owner).
///
/// # Errors
///
/// Returns the mapped refusal for any other `err`, or
/// [`SharedMetadataError::Integrity`] for a malformed reply.
pub fn decode_janitor_lock_renew_reply(value: Value) -> SharedMetadataResult<Option<(i64, i64)>> {
    let (tag, fields) = split(value, OP_RENEW)?;
    match tag.as_str() {
        "ok" => {
            exact(&fields, 2, OP_RENEW)?;
            Ok(Some(decode_grant(&fields, OP_RENEW)?))
        }
        "err" if fields.first().and_then(text_of).as_deref() == Some(CODE_NOT_HELD) => {
            exact(&fields, 1, OP_RENEW)?;
            Ok(None)
        }
        "err" => Err(refusal(OP_RENEW, &fields)),
        _ => Err(malformed(OP_RENEW, "unknown reply tag")),
    }
}

/// Decodes `sfs_janitor_lock_release`: whether the live lease was tombstoned.
///
/// # Errors
///
/// Returns the mapped refusal for `err`, or [`SharedMetadataError::Integrity`]
/// for a malformed reply.
pub fn decode_janitor_lock_release_reply(value: Value) -> SharedMetadataResult<bool> {
    decode_flag_reply(value, OP_RELEASE)
}

/// Decodes `sfs_janitor_lock_validate`: whether `(owner, token)` is live.
///
/// # Errors
///
/// Returns the mapped refusal for `err`, or [`SharedMetadataError::Integrity`]
/// for a malformed reply.
pub fn decode_janitor_lock_validate_reply(value: Value) -> SharedMetadataResult<bool> {
    decode_flag_reply(value, OP_VALIDATE)
}

/// Decodes `sfs_janitor_lock_read`: `none now` or `ok owner token expires now`.
///
/// # Errors
///
/// Returns the mapped refusal for `err`, or [`SharedMetadataError::Integrity`]
/// for a malformed reply, including an empty owner or a non-positive token.
pub fn decode_janitor_lock_read_reply(value: Value) -> SharedMetadataResult<JanitorLockSnapshot> {
    let (tag, fields) = split(value, OP_READ)?;
    match tag.as_str() {
        "none" => {
            exact(&fields, 1, OP_READ)?;
            Ok(JanitorLockSnapshot {
                record: None,
                now_ms: field_i64(&fields, 0, OP_READ)?,
            })
        }
        "ok" => {
            exact(&fields, 4, OP_READ)?;
            let owner = fields
                .first()
                .and_then(text_of)
                .filter(|owner| !owner.is_empty())
                .ok_or_else(|| malformed(OP_READ, "stored lease owner is missing"))?;
            let fencing_token = field_i64(&fields, 1, OP_READ)?;
            if fencing_token < 1 {
                return Err(malformed(OP_READ, "stored fencing token is not positive"));
            }
            Ok(JanitorLockSnapshot {
                record: Some(StoredJanitorLease {
                    owner,
                    fencing_token,
                    expires_at_ms: field_i64(&fields, 2, OP_READ)?,
                }),
                now_ms: field_i64(&fields, 3, OP_READ)?,
            })
        }
        "err" => Err(refusal(OP_READ, &fields)),
        _ => Err(malformed(OP_READ, "unknown reply tag")),
    }
}

fn decode_grant(fields: &[Value], operation: &'static str) -> SharedMetadataResult<(i64, i64)> {
    let token = field_i64(fields, 0, operation)?;
    if token < 1 {
        return Err(malformed(
            operation,
            "granted fencing token is not positive",
        ));
    }
    Ok((token, field_i64(fields, 1, operation)?))
}

fn decode_flag_reply(value: Value, operation: &'static str) -> SharedMetadataResult<bool> {
    let (tag, fields) = split(value, operation)?;
    match tag.as_str() {
        "ok" => {
            exact(&fields, 1, operation)?;
            field_flag(&fields, 0, operation)
        }
        "err" => Err(refusal(operation, &fields)),
        _ => Err(malformed(operation, "unknown reply tag")),
    }
}

fn check_owner(owner: &str, operation: &'static str) -> SharedMetadataResult<()> {
    if owner.is_empty() || owner.len() > MAX_LEASE_OWNER_BYTES {
        return Err(storage(operation, "lease owner must be 1 to 128 bytes"));
    }
    Ok(())
}

fn check_token(token: i64, operation: &'static str) -> SharedMetadataResult<()> {
    if token < 1 {
        return Err(storage(operation, "fencing token must be positive"));
    }
    Ok(())
}

async fn read_snapshot(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    operation: &'static str,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<JanitorLockSnapshot> {
    let cmd = janitor_lock_read_cmd(keys.janitor_lock_keys());
    decode_janitor_lock_read_reply(query(transport, &cmd, operation, ctx).await?)
}

/// Returns `lease` only after the AOF barrier proves the write is on disk.
async fn confirm_grant(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    owner: &str,
    (fencing_token, expires_ms): (i64, i64),
    operation: &'static str,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<Option<LeaseToken>> {
    ensure_aof_barrier(transport, keys, None, AOF_CONFIRM_TTL, ctx).await?;
    Ok(Some(LeaseToken {
        owner: owner.to_owned(),
        fencing_token,
        expires_at: timestamp(expires_ms, operation)?,
    }))
}

/// Acquires or takes over the Janitor lock for `owner`.
///
/// # Errors
///
/// - [`SharedMetadataError::Storage`] for an empty or oversized owner or a zero
///   or oversized `ttl`, before any Redis call.
/// - Refusals and transport errors. When the outcome is unknown, the result is
///   resolved from `sfs_janitor_lock_read`; if that read also fails, the
///   original error is returned.
pub async fn acquire_janitor_lock(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    owner: &str,
    ttl: Duration,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<Option<LeaseToken>> {
    check_owner(owner, OP_ACQUIRE)?;
    let ttl_ms = ttl_millis(ttl, MAX_JANITOR_LOCK_TTL, OP_ACQUIRE)?;
    let cmd = janitor_lock_acquire_cmd(keys.janitor_lock_keys(), owner, ttl_ms);
    let decided = match execute_lock_write(transport, &cmd, OP_ACQUIRE, ctx).await {
        Ok(reply) => decode_janitor_lock_acquire_reply(reply)?,
        Err(LockWriteFailure::Definite(error)) => return Err(error),
        Err(LockWriteFailure::Ambiguous(error)) => {
            return reconcile_acquire(transport, keys, owner, error, ctx).await;
        }
    };
    match decided {
        Some(grant) => confirm_grant(transport, keys, owner, grant, OP_ACQUIRE, ctx).await,
        None => Ok(None),
    }
}

async fn reconcile_acquire(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    owner: &str,
    original: SharedMetadataError,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<Option<LeaseToken>> {
    // An unreadable record leaves the outcome unknown, so report the original error.
    let Ok(snapshot) = read_snapshot(transport, keys, OP_ACQUIRE, ctx).await else {
        return Err(original);
    };
    match snapshot.record {
        Some(lease) if lease.owner == owner && lease.expires_at_ms > snapshot.now_ms => {
            confirm_grant(
                transport,
                keys,
                owner,
                (lease.fencing_token, lease.expires_at_ms),
                OP_ACQUIRE,
                ctx,
            )
            .await
        }
        // Another owner's live lease: the acquire lost, whether or not it ran.
        Some(lease) if lease.expires_at_ms > snapshot.now_ms => Ok(None),
        // No live lease at all: the acquire did not apply and nobody holds it,
        // so `None` ("held by another") would be false. Report the original error.
        _ => Err(original),
    }
}

/// Renews a live Janitor lease held by exactly `lease.owner` and `lease.fencing_token`.
///
/// Returns `Ok(None)` when ownership or fencing was lost. The renewed expiry is
/// returned only after the AOF barrier confirms it.
///
/// # Errors
///
/// As [`acquire_janitor_lock`].
pub async fn renew_janitor_lock(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    lease: &LeaseToken,
    ttl: Duration,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<Option<LeaseToken>> {
    check_owner(&lease.owner, OP_RENEW)?;
    check_token(lease.fencing_token, OP_RENEW)?;
    let ttl_ms = ttl_millis(ttl, MAX_JANITOR_LOCK_TTL, OP_RENEW)?;
    let cmd = janitor_lock_renew_cmd(
        keys.janitor_lock_keys(),
        &lease.owner,
        lease.fencing_token,
        ttl_ms,
    );
    let renewed = match execute_lock_write(transport, &cmd, OP_RENEW, ctx).await {
        Ok(reply) => decode_janitor_lock_renew_reply(reply)?,
        Err(LockWriteFailure::Definite(error)) => return Err(error),
        Err(LockWriteFailure::Ambiguous(error)) => {
            return reconcile_renew(transport, keys, lease, error, ctx).await;
        }
    };
    match renewed {
        Some(grant) => confirm_grant(transport, keys, &lease.owner, grant, OP_RENEW, ctx).await,
        None => Ok(None),
    }
}

async fn reconcile_renew(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    lease: &LeaseToken,
    original: SharedMetadataError,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<Option<LeaseToken>> {
    let Ok(snapshot) = read_snapshot(transport, keys, OP_RENEW, ctx).await else {
        return Err(original);
    };
    match snapshot.record {
        Some(stored)
            if stored.owner == lease.owner
                && stored.fencing_token == lease.fencing_token
                && stored.expires_at_ms > snapshot.now_ms =>
        {
            // Still ours but not extended past the caller's lease: the old
            // lease is no proof that this renewal applied.
            if i128::from(stored.expires_at_ms) <= super::unix_millis(lease.expires_at) {
                return Err(original);
            }
            confirm_grant(
                transport,
                keys,
                &lease.owner,
                (stored.fencing_token, stored.expires_at_ms),
                OP_RENEW,
                ctx,
            )
            .await
        }
        // Expired, superseded, or absent: ownership is lost either way.
        _ => Ok(None),
    }
}

/// Releases a live Janitor lease held by exactly `lease.owner` and
/// `lease.fencing_token`. The record stays as an expired tombstone that keeps its
/// token, so a later acquisition advances past it.
///
/// Returns `Ok(false)` when the lease was already expired, absent, or owned by
/// another holder or token. A stale holder can never release a successor's lease.
///
/// # Errors
///
/// As [`acquire_janitor_lock`].
pub async fn release_janitor_lock(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    lease: &LeaseToken,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<bool> {
    check_owner(&lease.owner, OP_RELEASE)?;
    check_token(lease.fencing_token, OP_RELEASE)?;
    let cmd = janitor_lock_release_cmd(keys.janitor_lock_keys(), &lease.owner, lease.fencing_token);
    match execute_lock_write(transport, &cmd, OP_RELEASE, ctx).await {
        Ok(reply) => decode_janitor_lock_release_reply(reply),
        Err(LockWriteFailure::Definite(error)) => Err(error),
        Err(LockWriteFailure::Ambiguous(error)) => {
            reconcile_release(transport, keys, lease, error, ctx).await
        }
    }
}

/// Resolves an unacknowledged release without re-sending it. A record that no
/// longer carries the caller's `(owner, token)` proves the caller holds nothing,
/// so the answer is `false` as the port contract requires. A record that still
/// carries them is ambiguous: an expired one cannot tell this release's
/// tombstone from a natural expiry, and a live one means the release did not
/// apply. Both return the original error.
async fn reconcile_release(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    lease: &LeaseToken,
    original: SharedMetadataError,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<bool> {
    let Ok(snapshot) = read_snapshot(transport, keys, OP_RELEASE, ctx).await else {
        return Err(original);
    };
    match snapshot.record {
        Some(stored)
            if stored.owner == lease.owner && stored.fencing_token == lease.fencing_token =>
        {
            Err(original)
        }
        _ => Ok(false),
    }
}

/// Read-only check that `(lease.owner, lease.fencing_token)` holds a live Janitor lease.
///
/// # Errors
///
/// Storage errors for invalid identity, refusals, and transport errors.
pub async fn validate_janitor_lock(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    lease: &LeaseToken,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<bool> {
    check_owner(&lease.owner, OP_VALIDATE)?;
    check_token(lease.fencing_token, OP_VALIDATE)?;
    let cmd =
        janitor_lock_validate_cmd(keys.janitor_lock_keys(), &lease.owner, lease.fencing_token);
    decode_janitor_lock_validate_reply(query(transport, &cmd, OP_VALIDATE, ctx).await?)
}

impl SharedJanitorLockPort for RedisEventLogAdapter {
    fn try_acquire_janitor_lock<'a>(
        &'a self,
        volume_id: i64,
        owner: &'a str,
        ttl: Duration,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Option<LeaseToken>> {
        Box::pin(async move {
            self.profile.require(
                SharedBackendPrimitive::LeaseTtlWithFencingTokens,
                OP_ACQUIRE,
            )?;
            let keys = self.volume_keys(volume_id)?;
            acquire_janitor_lock(self.transport(), &keys, owner, ttl, ctx).await
        })
    }

    fn renew_janitor_lock<'a>(
        &'a self,
        volume_id: i64,
        lease: &'a LeaseToken,
        ttl: Duration,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Option<LeaseToken>> {
        Box::pin(async move {
            self.profile
                .require(SharedBackendPrimitive::LeaseTtlWithFencingTokens, OP_RENEW)?;
            let keys = self.volume_keys(volume_id)?;
            renew_janitor_lock(self.transport(), &keys, lease, ttl, ctx).await
        })
    }

    fn release_janitor_lock<'a>(
        &'a self,
        volume_id: i64,
        lease: &'a LeaseToken,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, bool> {
        Box::pin(async move {
            self.profile.require(
                SharedBackendPrimitive::LeaseTtlWithFencingTokens,
                OP_RELEASE,
            )?;
            let keys = self.volume_keys(volume_id)?;
            release_janitor_lock(self.transport(), &keys, lease, ctx).await
        })
    }
}

impl RedisEventLogAdapter {
    /// Read-only Janitor lock validation for `JanitorRemoteBackend::lock_is_held`.
    ///
    /// # Errors
    ///
    /// See [`validate_janitor_lock`].
    pub async fn validate_janitor_lock(
        &self,
        volume_id: i64,
        lease: &LeaseToken,
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<bool> {
        let keys = self.volume_keys(volume_id)?;
        validate_janitor_lock(self.transport(), &keys, lease, ctx).await
    }
}

#[cfg(test)]
mod tests {
    use redis::Value;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::redis_engine::keyspace::RedisKeyPrefix;
    use crate::redis_engine::lua_library::FN_TOUCH_AOF_BARRIER;
    use crate::redis_engine::publish::test_support::{
        ScriptedTransport, Step, array, bulk, command_args, durable, refusal as refusal_value,
        unavailable, unit_ok,
    };
    use crate::redis_transport::RedisTransportError;
    use crate::shared_metadata::error::RedactedBackendMessage;

    const EXPIRES_MS: i64 = 1_700_000_060_000;
    const NOW_MS: i64 = 1_700_000_000_000;

    fn keys() -> VolumeKeys {
        VolumeKeys::new(&RedisKeyPrefix::default_v1(), 7).expect("valid volume id")
    }

    fn ctx() -> RemoteCallContext {
        RemoteCallContext::with_timeout(Duration::from_secs(30), CancellationToken::new())
    }

    fn lease(owner: &str, token: i64) -> LeaseToken {
        LeaseToken {
            owner: owner.to_owned(),
            fencing_token: token,
            expires_at: timestamp(EXPIRES_MS, "test").expect("valid expiry"),
        }
    }

    fn int(value: i64) -> Value {
        Value::Int(value)
    }

    fn fcall_step(function: &'static str, reply: Value) -> Step {
        Step::Fcall {
            function,
            reply: Ok((reply, durable(1))),
        }
    }

    fn fcall_error(function: &'static str) -> Step {
        Step::Fcall {
            function,
            reply: Err(unavailable()),
        }
    }

    fn read_step(reply: Value) -> Step {
        Step::Query {
            command: "FCALL",
            reply: Ok(reply),
        }
    }

    fn barrier_ok() -> Step {
        fcall_step(FN_TOUCH_AOF_BARRIER, unit_ok())
    }

    fn read_ok(owner: &str, token: i64, expires: i64, now: i64) -> Value {
        array(vec![
            bulk("ok"),
            bulk(owner),
            bulk(&token.to_string()),
            bulk(&expires.to_string()),
            bulk(&now.to_string()),
        ])
    }

    fn read_absent(now: i64) -> Value {
        array(vec![bulk("none"), bulk(&now.to_string())])
    }

    fn acquired(token: i64) -> Value {
        array(vec![bulk("ok"), int(token), int(EXPIRES_MS)])
    }

    #[test]
    fn builders_order_keys_owner_token_and_ttl() {
        let args = |cmd: &redis::Cmd| command_args(cmd);
        let acquire = janitor_lock_acquire_cmd(keys().janitor_lock_keys(), "janitor-a", 60_000);
        let parts = args(&acquire);
        assert_eq!(parts[0], "FCALL");
        assert_eq!(parts[1], FN_JANITOR_LOCK_ACQUIRE);
        assert_eq!(parts[2], "2");
        assert!(parts[3].ends_with(":meta") && parts[4].ends_with(":gc:lock"));
        assert_eq!(&parts[5..], ["janitor-a", "60000"]);

        let renew = args(&janitor_lock_renew_cmd(
            keys().janitor_lock_keys(),
            "janitor-a",
            3,
            15_000,
        ));
        assert_eq!(renew[1], FN_JANITOR_LOCK_RENEW);
        assert_eq!(&renew[5..], ["janitor-a", "3", "15000"]);

        let release = args(&janitor_lock_release_cmd(
            keys().janitor_lock_keys(),
            "janitor-a",
            3,
        ));
        assert_eq!(release[1], FN_JANITOR_LOCK_RELEASE);
        assert_eq!(&release[5..], ["janitor-a", "3"]);

        let validate = args(&janitor_lock_validate_cmd(
            keys().janitor_lock_keys(),
            "janitor-a",
            3,
        ));
        assert_eq!(validate[1], FN_JANITOR_LOCK_VALIDATE);

        let read = args(&janitor_lock_read_cmd(keys().janitor_lock_keys()));
        assert_eq!(read[1], FN_JANITOR_LOCK_READ);
        assert_eq!(read.len(), 5, "read sends keys only");
    }

    #[test]
    fn acquire_decoder_maps_ok_busy_refusal_and_rejects_malformed() {
        assert_eq!(
            decode_janitor_lock_acquire_reply(acquired(1)).expect("grant"),
            Some((1, EXPIRES_MS))
        );
        assert_eq!(
            decode_janitor_lock_acquire_reply(array(vec![bulk("busy")])).expect("busy"),
            None
        );
        assert!(matches!(
            decode_janitor_lock_acquire_reply(refusal_value("VOLUME_NOT_ACTIVE", &["active"])),
            Err(SharedMetadataError::NotFound { .. })
        ));
        for malformed_reply in [
            array(vec![bulk("ok"), int(1)]),
            array(vec![bulk("ok"), int(0), int(EXPIRES_MS)]),
            array(vec![bulk("busy"), int(1)]),
            array(vec![bulk("mystery")]),
            Value::Nil,
        ] {
            assert!(matches!(
                decode_janitor_lock_acquire_reply(malformed_reply),
                Err(SharedMetadataError::Integrity { .. })
            ));
        }
    }

    #[test]
    fn renew_decoder_maps_not_held_to_none_and_other_refusals_to_errors() {
        assert_eq!(
            decode_janitor_lock_renew_reply(acquired(2)).expect("renewed"),
            Some((2, EXPIRES_MS))
        );
        assert_eq!(
            decode_janitor_lock_renew_reply(array(vec![bulk("err"), bulk(CODE_NOT_HELD)]))
                .expect("not held"),
            None
        );
        assert!(matches!(
            decode_janitor_lock_renew_reply(array(
                vec![bulk("err"), bulk("FENCED_LEASE_CORRUPT"),]
            )),
            Err(SharedMetadataError::Integrity { .. })
        ));
        assert!(matches!(
            decode_janitor_lock_renew_reply(array(vec![
                bulk("err"),
                bulk(CODE_NOT_HELD),
                bulk("x")
            ])),
            Err(SharedMetadataError::Integrity { .. })
        ));
    }

    #[test]
    fn release_and_validate_decoders_read_strict_flags() {
        assert!(decode_janitor_lock_release_reply(array(vec![bulk("ok"), int(1)])).unwrap());
        assert!(!decode_janitor_lock_release_reply(array(vec![bulk("ok"), int(0)])).unwrap());
        assert!(matches!(
            decode_janitor_lock_release_reply(array(vec![bulk("ok"), int(2)])),
            Err(SharedMetadataError::Integrity { .. })
        ));
        assert!(decode_janitor_lock_validate_reply(array(vec![bulk("ok"), int(1)])).unwrap());
        assert!(matches!(
            decode_janitor_lock_validate_reply(array(vec![bulk("ok")])),
            Err(SharedMetadataError::Integrity { .. })
        ));
    }

    #[test]
    fn read_decoder_returns_record_or_absence_with_server_time() {
        let absent = decode_janitor_lock_read_reply(read_absent(NOW_MS)).expect("absent");
        assert_eq!(absent.record, None);
        assert_eq!(absent.now_ms, NOW_MS);

        let present =
            decode_janitor_lock_read_reply(read_ok("a", 4, EXPIRES_MS, NOW_MS)).expect("present");
        assert_eq!(
            present.record,
            Some(StoredJanitorLease {
                owner: "a".to_owned(),
                fencing_token: 4,
                expires_at_ms: EXPIRES_MS,
            })
        );
        assert_eq!(present.now_ms, NOW_MS);

        for malformed_reply in [
            read_ok("", 4, EXPIRES_MS, NOW_MS),
            read_ok("a", 0, EXPIRES_MS, NOW_MS),
            array(vec![bulk("ok"), bulk("a"), bulk("1")]),
            array(vec![bulk("none")]),
        ] {
            assert!(matches!(
                decode_janitor_lock_read_reply(malformed_reply),
                Err(SharedMetadataError::Integrity { .. })
            ));
        }
    }

    #[test]
    fn non_positive_identity_and_zero_ttl_are_refused_before_any_call() {
        let transport = ScriptedTransport::new(Vec::new());
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        runtime.block_on(async {
            let zero_token = lease("a", 0);
            assert!(matches!(
                release_janitor_lock(&transport, &keys(), &zero_token, &ctx()).await,
                Err(SharedMetadataError::Storage { .. })
            ));
            assert!(matches!(
                acquire_janitor_lock(&transport, &keys(), "a", Duration::ZERO, &ctx()).await,
                Err(SharedMetadataError::Storage { .. })
            ));
            assert!(matches!(
                acquire_janitor_lock(
                    &transport,
                    &keys(),
                    "a",
                    MAX_JANITOR_LOCK_TTL + Duration::from_secs(1),
                    &ctx(),
                )
                .await,
                Err(SharedMetadataError::Storage { .. })
            ));
            assert!(matches!(
                acquire_janitor_lock(&transport, &keys(), "", Duration::from_secs(1), &ctx()).await,
                Err(SharedMetadataError::Storage { .. })
            ));
        });
        assert_eq!(transport.remaining(), 0);
    }

    #[test]
    fn acquire_grants_only_after_the_barrier_confirms() {
        let transport = ScriptedTransport::new(vec![
            fcall_step(FN_JANITOR_LOCK_ACQUIRE, acquired(1)),
            barrier_ok(),
        ]);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let granted = runtime
            .block_on(acquire_janitor_lock(
                &transport,
                &keys(),
                "janitor-a",
                Duration::from_secs(60),
                &ctx(),
            ))
            .expect("acquire succeeds")
            .expect("lock granted");
        assert_eq!(granted.owner, "janitor-a");
        assert_eq!(granted.fencing_token, 1);
        assert_eq!(transport.remaining(), 0);
    }

    #[test]
    fn busy_acquire_sends_no_barrier() {
        let transport = ScriptedTransport::new(vec![fcall_step(
            FN_JANITOR_LOCK_ACQUIRE,
            array(vec![bulk("busy")]),
        )]);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let outcome = runtime
            .block_on(acquire_janitor_lock(
                &transport,
                &keys(),
                "janitor-b",
                Duration::from_secs(60),
                &ctx(),
            ))
            .expect("busy is not an error");
        assert!(outcome.is_none());
        assert_eq!(transport.remaining(), 0);
    }

    #[test]
    fn barrier_failure_never_returns_a_grant() {
        let transport = ScriptedTransport::new(vec![
            fcall_step(FN_JANITOR_LOCK_ACQUIRE, acquired(1)),
            fcall_error(FN_TOUCH_AOF_BARRIER),
        ]);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let outcome = runtime.block_on(acquire_janitor_lock(
            &transport,
            &keys(),
            "janitor-a",
            Duration::from_secs(60),
            &ctx(),
        ));
        assert!(
            outcome.is_err(),
            "an unconfirmed grant must not be returned"
        );
    }

    #[test]
    fn ambiguous_acquire_resolves_to_a_live_grant_by_the_same_owner() {
        let transport = ScriptedTransport::new(vec![
            fcall_error(FN_JANITOR_LOCK_ACQUIRE),
            read_step(read_ok("janitor-a", 5, EXPIRES_MS, NOW_MS)),
            barrier_ok(),
        ]);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let granted = runtime
            .block_on(acquire_janitor_lock(
                &transport,
                &keys(),
                "janitor-a",
                Duration::from_secs(60),
                &ctx(),
            ))
            .expect("reconciled")
            .expect("owner holds the live lease");
        assert_eq!(granted.fencing_token, 5);
        assert_eq!(transport.remaining(), 0);
    }

    #[test]
    fn ambiguous_acquire_is_none_only_for_another_live_owner() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let run = |record| {
            let transport = ScriptedTransport::new(vec![
                fcall_error(FN_JANITOR_LOCK_ACQUIRE),
                read_step(record),
            ]);
            let outcome = runtime.block_on(acquire_janitor_lock(
                &transport,
                &keys(),
                "janitor-a",
                Duration::from_secs(60),
                &ctx(),
            ));
            assert_eq!(transport.remaining(), 0);
            outcome
        };
        assert!(
            run(read_ok("janitor-b", 5, EXPIRES_MS, NOW_MS))
                .expect("another live owner is a decision")
                .is_none()
        );
        // Nobody holds a live lease: the acquire did not apply, and "held by
        // another" would be false, so the original error is returned.
        assert!(run(read_ok("janitor-a", 5, NOW_MS, NOW_MS)).is_err());
        assert!(run(read_absent(NOW_MS)).is_err());
    }

    #[test]
    fn definite_refusals_are_returned_without_reconciliation() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        // A scripted read after these steps would panic as an unexpected command.
        let refused_acquire = ScriptedTransport::new(vec![fcall_step(
            FN_JANITOR_LOCK_ACQUIRE,
            refusal_value("VOLUME_NOT_ACTIVE", &[]),
        )]);
        assert!(
            runtime
                .block_on(acquire_janitor_lock(
                    &refused_acquire,
                    &keys(),
                    "janitor-a",
                    Duration::from_secs(60),
                    &ctx(),
                ))
                .is_err()
        );
        assert_eq!(refused_acquire.remaining(), 0);

        let server_error = |function| Step::Fcall {
            function,
            reply: Err(RedisTransportError::Server {
                endpoint: "redis".to_owned(),
                detail: RedactedBackendMessage::new("refused"),
            }),
        };
        let refused_renew = ScriptedTransport::new(vec![server_error(FN_JANITOR_LOCK_RENEW)]);
        assert!(
            runtime
                .block_on(renew_janitor_lock(
                    &refused_renew,
                    &keys(),
                    &lease("janitor-a", 2),
                    Duration::from_secs(60),
                    &ctx(),
                ))
                .is_err(),
            "a refused renewal is never masked by the old live lease"
        );
        assert_eq!(refused_renew.remaining(), 0);

        let refused_release = ScriptedTransport::new(vec![server_error(FN_JANITOR_LOCK_RELEASE)]);
        assert!(
            runtime
                .block_on(release_janitor_lock(
                    &refused_release,
                    &keys(),
                    &lease("janitor-a", 2),
                    &ctx(),
                ))
                .is_err()
        );
        assert_eq!(refused_release.remaining(), 0);
    }

    #[test]
    fn unreadable_record_after_ambiguous_acquire_returns_the_original_error() {
        let transport = ScriptedTransport::new(vec![
            fcall_error(FN_JANITOR_LOCK_ACQUIRE),
            Step::Query {
                command: "FCALL",
                reply: Err(unavailable()),
            },
        ]);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let outcome = runtime.block_on(acquire_janitor_lock(
            &transport,
            &keys(),
            "janitor-a",
            Duration::from_secs(60),
            &ctx(),
        ));
        assert!(outcome.is_err());
        assert_eq!(transport.remaining(), 0);
    }

    #[test]
    fn renew_not_held_is_none_and_ambiguous_renew_checks_the_same_token() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");

        let refused = ScriptedTransport::new(vec![fcall_step(
            FN_JANITOR_LOCK_RENEW,
            array(vec![bulk("err"), bulk(CODE_NOT_HELD)]),
        )]);
        assert!(
            runtime
                .block_on(renew_janitor_lock(
                    &refused,
                    &keys(),
                    &lease("janitor-a", 2),
                    Duration::from_secs(60),
                    &ctx(),
                ))
                .expect("not held is a decision")
                .is_none()
        );

        // The old live lease alone proves nothing: the renewal did not extend it.
        let unextended = ScriptedTransport::new(vec![
            fcall_error(FN_JANITOR_LOCK_RENEW),
            read_step(read_ok("janitor-a", 2, EXPIRES_MS, NOW_MS)),
        ]);
        assert!(
            runtime
                .block_on(renew_janitor_lock(
                    &unextended,
                    &keys(),
                    &lease("janitor-a", 2),
                    Duration::from_secs(60),
                    &ctx(),
                ))
                .is_err()
        );
        assert_eq!(unextended.remaining(), 0);

        let applied = ScriptedTransport::new(vec![
            fcall_error(FN_JANITOR_LOCK_RENEW),
            read_step(read_ok("janitor-a", 2, EXPIRES_MS + 60_000, NOW_MS)),
            barrier_ok(),
        ]);
        assert!(
            runtime
                .block_on(renew_janitor_lock(
                    &applied,
                    &keys(),
                    &lease("janitor-a", 2),
                    Duration::from_secs(60),
                    &ctx(),
                ))
                .expect("reconciled")
                .is_some()
        );
        assert_eq!(applied.remaining(), 0);

        let superseded = ScriptedTransport::new(vec![
            fcall_error(FN_JANITOR_LOCK_RENEW),
            read_step(read_ok("janitor-a", 3, EXPIRES_MS, NOW_MS)),
        ]);
        assert!(
            runtime
                .block_on(renew_janitor_lock(
                    &superseded,
                    &keys(),
                    &lease("janitor-a", 2),
                    Duration::from_secs(60),
                    &ctx(),
                ))
                .expect("reconciled")
                .is_none()
        );
    }

    #[test]
    fn ambiguous_release_is_false_only_when_our_token_is_gone() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let run = |transport: &ScriptedTransport| {
            runtime.block_on(release_janitor_lock(
                transport,
                &keys(),
                &lease("janitor-a", 2),
                &ctx(),
            ))
        };

        // An expired record with our token cannot tell our tombstone from a
        // natural expiry, so the original error is returned.
        let tombstone = ScriptedTransport::new(vec![
            fcall_error(FN_JANITOR_LOCK_RELEASE),
            read_step(read_ok("janitor-a", 2, NOW_MS, NOW_MS)),
        ]);
        assert!(run(&tombstone).is_err());
        assert_eq!(tombstone.remaining(), 0);

        // Still live with our token: the release did not apply.
        let still_live = ScriptedTransport::new(vec![
            fcall_error(FN_JANITOR_LOCK_RELEASE),
            read_step(read_ok("janitor-a", 2, EXPIRES_MS, NOW_MS)),
        ]);
        assert!(run(&still_live).is_err());
        assert_eq!(still_live.remaining(), 0);

        // A successor holds the lease: the caller holds nothing.
        let successor = ScriptedTransport::new(vec![
            fcall_error(FN_JANITOR_LOCK_RELEASE),
            read_step(read_ok("janitor-b", 3, EXPIRES_MS, NOW_MS)),
        ]);
        assert!(!run(&successor).expect("reconciled"));
        assert_eq!(successor.remaining(), 0);
    }

    #[test]
    fn validate_reads_flag_through_the_query_path() {
        let transport = ScriptedTransport::new(vec![Step::Query {
            command: "FCALL",
            reply: Ok(array(vec![bulk("ok"), int(1)])),
        }]);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        assert!(
            runtime
                .block_on(validate_janitor_lock(
                    &transport,
                    &keys(),
                    &lease("janitor-a", 2),
                    &ctx(),
                ))
                .expect("validated")
        );
        assert_eq!(transport.remaining(), 0);
    }
}
