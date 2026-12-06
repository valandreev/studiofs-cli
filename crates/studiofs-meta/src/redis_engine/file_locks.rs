//! Redis fenced file-lock leases (SFS-1045 WU1).
//!
//! [`SharedFileLockPort`] over the `studiofs_meta_v1` file-lock functions. Every
//! expiry decision is made by the server clock inside Lua. An `Acquired` or
//! `Renewed` grant is returned only after `WAITAOF` confirms it. An
//! unknown-outcome transport error is reconciled by re-reading the lease and
//! never by resending the write. Lock change hints (`ch:lock`) belong to
//! SFS-1046 and are intentionally not published here.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::collections::BTreeSet;
use std::time::Duration;

use redis::{Cmd, Value};
use serde::Deserialize;

use crate::redis_transport::RedisTransportError;
use crate::schema::{
    FileLockLease, FileLockLeaseAcquireOutcome, FileLockLeaseReleaseOutcome,
    FileLockLeaseRenewOutcome, HardLockKind, Ino,
};
use crate::shared_metadata::SharedBackendPrimitive;
use crate::shared_metadata::coordination::file_locks::{
    is_file_lock_owner, is_file_lock_owner_fenced,
};
use crate::shared_metadata::error::{SharedMetadataError, SharedMetadataResult};
use crate::shared_metadata::ports::{SharedFileLockPort, SharedMetadataFuture};
use crate::shared_metadata::types::RemoteCallContext;

use super::keyspace::VolumeKeys;
use super::lua_library::{
    ArgList, FN_ACQUIRE_FILE_LOCK, FN_PRUNE_EXPIRED_LOCKS, FN_READ_FILE_LOCK, FN_RELEASE_FILE_LOCK,
    FN_RENEW_FILE_LOCK, exact, fcall, malformed, refusal, split, text_of,
};
use super::publish::{AOF_CONFIRM_TTL, ensure_aof_barrier};
use super::settings::{execute_fcall, query, storage};
use super::shared_adapter::RedisEventLogAdapter;
use super::transport::{RedisCommandTransport, map_transport_error};

/// Longest file-lock lease TTL accepted before any write (matches checkpoint leases).
pub const MAX_FILE_LOCK_TTL: Duration = Duration::from_secs(24 * 60 * 60);
/// Expired file-lock records one `sfs_prune_expired_locks` call may remove.
pub const FILE_LOCK_PRUNE_BATCH: usize = 128;
/// Longest client id accepted as a lock owner (matches the Lua `MAX_CLIENT_ID_BYTES`).
const MAX_LOCK_OWNER_BYTES: usize = 128;

const OP_READ: &str = "read_file_lock";
const OP_ACQUIRE: &str = "acquire_file_lock";
const OP_RENEW: &str = "renew_file_lock";
const OP_RELEASE: &str = "release_file_lock";
const OP_PRUNE: &str = "prune_expired_file_locks";

fn kind_text(kind: HardLockKind) -> &'static str {
    match kind {
        HardLockKind::Shared => "shared",
        HardLockKind::Exclusive => "exclusive",
    }
}

fn validate_owner(owner: &str, operation: &'static str) -> SharedMetadataResult<()> {
    if owner.is_empty() || owner.len() > MAX_LOCK_OWNER_BYTES {
        return Err(storage(operation, "file lock owner must be 1 to 128 bytes"));
    }
    Ok(())
}

/// Converts a lease TTL to milliseconds, rejecting zero and anything above
/// [`MAX_FILE_LOCK_TTL`] before any write.
fn lock_ttl_millis(ttl: Duration, operation: &'static str) -> SharedMetadataResult<u64> {
    if ttl > MAX_FILE_LOCK_TTL {
        return Err(storage(operation, "file lock ttl is out of range"));
    }
    u64::try_from(ttl.as_millis())
        .ok()
        .filter(|millis| *millis > 0)
        .ok_or_else(|| storage(operation, "file lock ttl is out of range"))
}

/// Builds `FCALL_RO sfs_read_file_lock` (2 keys).
#[must_use]
pub fn read_file_lock_cmd(keys: [&str; 2], ino: Ino) -> Cmd {
    let mut cmd = redis::cmd("FCALL_RO");
    cmd.arg(FN_READ_FILE_LOCK).arg(keys.len());
    for key in keys {
        cmd.arg(key);
    }
    cmd.arg(ino);
    cmd
}

/// Builds `FCALL sfs_acquire_file_lock` (4 keys).
#[must_use]
pub fn acquire_file_lock_cmd(
    keys: [&str; 4],
    ino: Ino,
    owner: &str,
    kind: HardLockKind,
    ttl_ms: u64,
) -> Cmd {
    let mut args = ArgList::default();
    args.number(ino)
        .text(owner)
        .text(kind_text(kind))
        .number(ttl_ms);
    fcall(FN_ACQUIRE_FILE_LOCK, &keys, args)
}

/// Builds `FCALL sfs_renew_file_lock` (3 keys).
#[must_use]
pub fn renew_file_lock_cmd(
    keys: [&str; 3],
    ino: Ino,
    owner: &str,
    expected_generation: u64,
    ttl_ms: u64,
) -> Cmd {
    let mut args = ArgList::default();
    args.number(ino)
        .text(owner)
        .number(expected_generation)
        .number(ttl_ms);
    fcall(FN_RENEW_FILE_LOCK, &keys, args)
}

/// Builds `FCALL sfs_release_file_lock` (3 keys).
#[must_use]
pub fn release_file_lock_cmd(keys: [&str; 3], ino: Ino, owner: &str) -> Cmd {
    let mut args = ArgList::default();
    args.number(ino).text(owner);
    fcall(FN_RELEASE_FILE_LOCK, &keys, args)
}

/// Builds `FCALL sfs_prune_expired_locks` (4 keys, no arguments).
#[must_use]
pub fn prune_expired_file_locks_cmd(keys: [&str; 4]) -> Cmd {
    fcall(FN_PRUNE_EXPIRED_LOCKS, &keys, ArgList::default())
}

/// JSON record written by `lock_encode` in the Lua library. Numbers are decimal strings.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LuaFileLockRecord {
    kind: String,
    exclusive_owner: Option<String>,
    shared_owners: Vec<String>,
    generation: String,
    expires_at_ms: String,
}

/// Decodes one live lease record and checks that its holders match its kind.
fn decode_lease(
    json: &str,
    ino: Ino,
    operation: &'static str,
) -> SharedMetadataResult<FileLockLease> {
    let record: LuaFileLockRecord = serde_json::from_str(json)
        .map_err(|_| malformed(operation, "file lock record is not valid JSON"))?;
    let generation = record
        .generation
        .parse::<u64>()
        .map_err(|_| malformed(operation, "file lock generation is malformed"))?;
    let lease_expires_at_unix_ms = record
        .expires_at_ms
        .parse::<i64>()
        .map_err(|_| malformed(operation, "file lock expiry is malformed"))?;
    let shared_owners: BTreeSet<String> = record.shared_owners.into_iter().collect();
    let (kind, holders_match_kind) = match record.kind.as_str() {
        "shared" => (
            HardLockKind::Shared,
            record.exclusive_owner.is_none() && !shared_owners.is_empty(),
        ),
        "exclusive" => (
            HardLockKind::Exclusive,
            record.exclusive_owner.is_some() && shared_owners.is_empty(),
        ),
        _ => return Err(malformed(operation, "unknown file lock kind")),
    };
    if !holders_match_kind {
        return Err(malformed(
            operation,
            "file lock holders contradict its kind",
        ));
    }
    Ok(FileLockLease {
        ino,
        kind,
        generation,
        lease_expires_at_unix_ms,
        exclusive_owner: record.exclusive_owner,
        shared_owners,
    })
}

/// Reads the optional lease in `fields[index]`; an empty string means none.
fn optional_lease(
    fields: &[Value],
    index: usize,
    ino: Ino,
    operation: &'static str,
) -> SharedMetadataResult<Option<FileLockLease>> {
    let text = fields
        .get(index)
        .and_then(text_of)
        .ok_or_else(|| malformed(operation, "file lock reply field is not text"))?;
    if text.is_empty() {
        return Ok(None);
    }
    decode_lease(&text, ino, operation).map(Some)
}

fn required_lease(
    fields: &[Value],
    index: usize,
    ino: Ino,
    operation: &'static str,
) -> SharedMetadataResult<FileLockLease> {
    optional_lease(fields, index, ino, operation)?
        .ok_or_else(|| malformed(operation, "file lock reply has no lease"))
}

fn status_of(fields: &[Value], operation: &'static str) -> SharedMetadataResult<String> {
    fields
        .first()
        .and_then(text_of)
        .ok_or_else(|| malformed(operation, "file lock reply has no status"))
}

fn holds_as(lease: &FileLockLease, owner: &str, kind: HardLockKind) -> bool {
    match kind {
        HardLockKind::Exclusive => {
            lease.kind == HardLockKind::Exclusive && lease.exclusive_owner.as_deref() == Some(owner)
        }
        HardLockKind::Shared => {
            lease.kind == HardLockKind::Shared && lease.shared_owners.contains(owner)
        }
    }
}

/// Decodes `sfs_read_file_lock`: `(server_now_ms, live lease)`.
///
/// # Errors
///
/// Returns the mapped refusal or [`SharedMetadataError::Integrity`] for a malformed reply.
pub fn decode_read_file_lock_reply(
    value: Value,
    ino: Ino,
) -> SharedMetadataResult<(i64, Option<FileLockLease>)> {
    let (tag, fields) = split(value, OP_READ)?;
    match tag.as_str() {
        "ok" => {
            exact(&fields, 2, OP_READ)?;
            let now = fields
                .first()
                .and_then(crate::redis_engine::lua_library::int_of)
                .ok_or_else(|| malformed(OP_READ, "server time is not an integer"))?;
            Ok((now, optional_lease(&fields, 1, ino, OP_READ)?))
        }
        "err" => Err(refusal(OP_READ, &fields)),
        _ => Err(malformed(OP_READ, "unknown reply tag")),
    }
}

/// Decodes `sfs_acquire_file_lock`. `acquired` must list `owner` with `kind`.
///
/// # Errors
///
/// Returns the mapped refusal or [`SharedMetadataError::Integrity`] for a malformed reply.
pub fn decode_acquire_file_lock_reply(
    value: Value,
    ino: Ino,
    owner: &str,
    kind: HardLockKind,
) -> SharedMetadataResult<FileLockLeaseAcquireOutcome> {
    let (tag, fields) = split(value, OP_ACQUIRE)?;
    match tag.as_str() {
        "ok" => {
            exact(&fields, 2, OP_ACQUIRE)?;
            let status = status_of(&fields, OP_ACQUIRE)?;
            let lease = required_lease(&fields, 1, ino, OP_ACQUIRE)?;
            match status.as_str() {
                "acquired" if holds_as(&lease, owner, kind) => {
                    Ok(FileLockLeaseAcquireOutcome::Acquired(lease))
                }
                "acquired" => Err(malformed(
                    OP_ACQUIRE,
                    "acquired lease does not list the owner",
                )),
                "blocked" => Ok(FileLockLeaseAcquireOutcome::Blocked(lease)),
                _ => Err(malformed(OP_ACQUIRE, "unknown acquire status")),
            }
        }
        "err" => Err(refusal(OP_ACQUIRE, &fields)),
        _ => Err(malformed(OP_ACQUIRE, "unknown reply tag")),
    }
}

/// Decodes `sfs_renew_file_lock`. `renewed` must list `owner` as a holder.
///
/// # Errors
///
/// Returns the mapped refusal or [`SharedMetadataError::Integrity`] for a malformed reply.
pub fn decode_renew_file_lock_reply(
    value: Value,
    ino: Ino,
    owner: &str,
) -> SharedMetadataResult<FileLockLeaseRenewOutcome> {
    let (tag, fields) = split(value, OP_RENEW)?;
    match tag.as_str() {
        "ok" => {
            exact(&fields, 2, OP_RENEW)?;
            let status = status_of(&fields, OP_RENEW)?;
            match status.as_str() {
                "renewed" => {
                    let lease = required_lease(&fields, 1, ino, OP_RENEW)?;
                    if !is_file_lock_owner(&lease, owner) {
                        return Err(malformed(OP_RENEW, "renewed lease does not list the owner"));
                    }
                    Ok(FileLockLeaseRenewOutcome::Renewed(lease))
                }
                "lost" => Ok(FileLockLeaseRenewOutcome::Lost(optional_lease(
                    &fields, 1, ino, OP_RENEW,
                )?)),
                _ => Err(malformed(OP_RENEW, "unknown renew status")),
            }
        }
        "err" => Err(refusal(OP_RENEW, &fields)),
        _ => Err(malformed(OP_RENEW, "unknown reply tag")),
    }
}

/// Decodes `sfs_release_file_lock`. `released` and `not_held` must not list `owner`.
///
/// # Errors
///
/// Returns the mapped refusal or [`SharedMetadataError::Integrity`] for a malformed reply.
pub fn decode_release_file_lock_reply(
    value: Value,
    ino: Ino,
    owner: &str,
) -> SharedMetadataResult<FileLockLeaseReleaseOutcome> {
    let (tag, fields) = split(value, OP_RELEASE)?;
    match tag.as_str() {
        "ok" => {
            exact(&fields, 2, OP_RELEASE)?;
            let status = status_of(&fields, OP_RELEASE)?;
            let lease = optional_lease(&fields, 1, ino, OP_RELEASE)?;
            if lease
                .as_ref()
                .is_some_and(|lease| is_file_lock_owner(lease, owner))
            {
                return Err(malformed(
                    OP_RELEASE,
                    "lease still lists the released owner",
                ));
            }
            match status.as_str() {
                "released" => Ok(FileLockLeaseReleaseOutcome::Released(lease)),
                "not_held" => Ok(FileLockLeaseReleaseOutcome::NotHeld(lease)),
                _ => Err(malformed(OP_RELEASE, "unknown release status")),
            }
        }
        "err" => Err(refusal(OP_RELEASE, &fields)),
        _ => Err(malformed(OP_RELEASE, "unknown reply tag")),
    }
}

/// Decodes `sfs_prune_expired_locks`: the number of records removed.
///
/// # Errors
///
/// Returns the mapped refusal or [`SharedMetadataError::Integrity`] for a malformed reply.
pub fn decode_prune_expired_file_locks_reply(value: Value) -> SharedMetadataResult<u64> {
    let (tag, fields) = split(value, OP_PRUNE)?;
    match tag.as_str() {
        "ok" => {
            exact(&fields, 1, OP_PRUNE)?;
            let removed = fields
                .first()
                .and_then(crate::redis_engine::lua_library::uint_of)
                .ok_or_else(|| malformed(OP_PRUNE, "pruned count is not an unsigned integer"))?;
            if removed > FILE_LOCK_PRUNE_BATCH as u64 {
                return Err(malformed(OP_PRUNE, "pruned count exceeds the batch bound"));
            }
            Ok(removed)
        }
        "err" => Err(refusal(OP_PRUNE, &fields)),
        _ => Err(malformed(OP_PRUNE, "unknown reply tag")),
    }
}

/// Outcome of a lock-changing `FCALL`, split by whether the server may have applied it.
pub(super) enum LockWriteFailure {
    /// The command was rejected or never dispatched; nothing was applied.
    Definite(SharedMetadataError),
    /// The reply was lost or durability was unconfirmed; the write may have applied.
    Ambiguous(SharedMetadataError),
}

/// Sends one lock-changing `FCALL` pipelined with `WAITAOF` and classifies failures.
pub(super) async fn execute_lock_write(
    transport: &dyn RedisCommandTransport,
    cmd: &Cmd,
    operation: &'static str,
    ctx: &RemoteCallContext,
) -> Result<Value, LockWriteFailure> {
    ctx.check(operation).map_err(LockWriteFailure::Definite)?;
    match transport.execute_fcall_waitaof(cmd, ctx).await {
        Ok((reply, _durability)) => Ok(reply),
        Err(error) => {
            let unknown = matches!(
                error,
                RedisTransportError::Unavailable { .. }
                    | RedisTransportError::NotDurable { .. }
                    | RedisTransportError::Cancelled
            );
            let mapped = map_transport_error(operation, error, ctx);
            Err(if unknown {
                LockWriteFailure::Ambiguous(mapped)
            } else {
                LockWriteFailure::Definite(mapped)
            })
        }
    }
}

/// Reads the authoritative lease and the server time it was observed at.
async fn observe_file_lock(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    ino: Ino,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<(i64, Option<FileLockLease>)> {
    let cmd = read_file_lock_cmd(keys.read_file_lock_keys(), ino);
    let reply = query(transport, &cmd, OP_READ, ctx).await?;
    decode_read_file_lock_reply(reply, ino)
}

/// Reads the live lease for `ino`.
///
/// # Errors
///
/// Transport errors and malformed replies.
pub async fn read_file_lock(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    ino: Ino,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<Option<FileLockLease>> {
    observe_file_lock(transport, keys, ino, ctx)
        .await
        .map(|(_, lease)| lease)
}

/// Acquires a shared or exclusive lease. `Acquired` is returned only after
/// `WAITAOF` confirms the grant. After an unknown outcome the server is re-read,
/// and the write is never resent.
///
/// # Errors
///
/// Refusals, transport errors, and the original error when reconciliation does
/// not show `owner` holding `kind`.
pub async fn acquire_file_lock(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    ino: Ino,
    owner: &str,
    kind: HardLockKind,
    ttl: Duration,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<FileLockLeaseAcquireOutcome> {
    validate_owner(owner, OP_ACQUIRE)?;
    let ttl_ms = lock_ttl_millis(ttl, OP_ACQUIRE)?;
    let cmd = acquire_file_lock_cmd(keys.acquire_file_lock_keys(), ino, owner, kind, ttl_ms);
    match execute_lock_write(transport, &cmd, OP_ACQUIRE, ctx).await {
        Ok(reply) => decode_acquire_file_lock_reply(reply, ino, owner, kind),
        Err(LockWriteFailure::Definite(error)) => Err(error),
        Err(LockWriteFailure::Ambiguous(error)) => {
            match observe_file_lock(transport, keys, ino, ctx).await {
                Ok((_, Some(lease))) if holds_as(&lease, owner, kind) => {
                    // The grant was applied in server memory; confirm it on disk too.
                    ensure_aof_barrier(transport, keys, None, AOF_CONFIRM_TTL, ctx).await?;
                    Ok(FileLockLeaseAcquireOutcome::Acquired(lease))
                }
                _ => Err(error),
            }
        }
    }
}

/// Renews `owner`'s lease while `expected_generation` still fences it. `Renewed`
/// is returned only after `WAITAOF` confirms the renewal.
///
/// # Errors
///
/// Refusals, transport errors, and the original error when reconciliation does
/// not show the owner still fenced-in.
pub async fn renew_file_lock(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    ino: Ino,
    owner: &str,
    expected_generation: u64,
    ttl: Duration,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<FileLockLeaseRenewOutcome> {
    validate_owner(owner, OP_RENEW)?;
    let ttl_ms = lock_ttl_millis(ttl, OP_RENEW)?;
    let cmd = renew_file_lock_cmd(
        keys.renew_file_lock_keys(),
        ino,
        owner,
        expected_generation,
        ttl_ms,
    );
    match execute_lock_write(transport, &cmd, OP_RENEW, ctx).await {
        Ok(reply) => decode_renew_file_lock_reply(reply, ino, owner),
        Err(LockWriteFailure::Definite(error)) => Err(error),
        Err(LockWriteFailure::Ambiguous(error)) => {
            match observe_file_lock(transport, keys, ino, ctx).await {
                // Every applied renewal advances `generation`, so a lease still
                // at `expected_generation` is the old lease, not proof of this
                // renewal: reporting it would let the holder outlive its expiry.
                // Only an exclusive row is proof: on a shared row another
                // holder's acquire also advances `generation` (possibly with a
                // shorter TTL), so a shared renewal is never reconciled.
                Ok((now_ms, Some(lease)))
                    if lease.kind == HardLockKind::Exclusive
                        && lease.generation > expected_generation
                        && !is_file_lock_owner_fenced(
                            Some(&lease),
                            owner,
                            expected_generation,
                            now_ms,
                        ) =>
                {
                    ensure_aof_barrier(transport, keys, None, AOF_CONFIRM_TTL, ctx).await?;
                    Ok(FileLockLeaseRenewOutcome::Renewed(lease))
                }
                _ => Err(error),
            }
        }
    }
}

/// Releases `owner`'s hold. A non-holder gets `NotHeld` and the server state is
/// left unchanged.
///
/// # Errors
///
/// Refusals, transport errors, and the original error when reconciliation still
/// shows `owner` listed.
pub async fn release_file_lock(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    ino: Ino,
    owner: &str,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<FileLockLeaseReleaseOutcome> {
    validate_owner(owner, OP_RELEASE)?;
    let cmd = release_file_lock_cmd(keys.renew_file_lock_keys(), ino, owner);
    match execute_lock_write(transport, &cmd, OP_RELEASE, ctx).await {
        Ok(reply) => decode_release_file_lock_reply(reply, ino, owner),
        Err(LockWriteFailure::Definite(error)) => Err(error),
        Err(LockWriteFailure::Ambiguous(error)) => {
            match observe_file_lock(transport, keys, ino, ctx).await {
                Ok((_, None)) => {
                    ensure_aof_barrier(transport, keys, None, AOF_CONFIRM_TTL, ctx).await?;
                    Ok(FileLockLeaseReleaseOutcome::Released(None))
                }
                Ok((_, Some(lease))) if !is_file_lock_owner(&lease, owner) => {
                    // Confirm the release on disk so a restart cannot revive the holder.
                    ensure_aof_barrier(transport, keys, None, AOF_CONFIRM_TTL, ctx).await?;
                    Ok(FileLockLeaseReleaseOutcome::Released(Some(lease)))
                }
                _ => Err(error),
            }
        }
    }
}

/// Removes at most [`FILE_LOCK_PRUNE_BATCH`] expired lock records, raising the
/// per-volume generation floor so later acquires never reuse a pruned generation.
///
/// # Errors
///
/// Transport errors, refusals, and malformed replies.
pub async fn prune_expired_file_locks(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<u64> {
    let cmd = prune_expired_file_locks_cmd(keys.prune_expired_file_locks_keys());
    let reply = execute_fcall(transport, &cmd, OP_PRUNE, ctx).await?;
    decode_prune_expired_file_locks_reply(reply)
}

impl RedisEventLogAdapter {
    /// Removes at most [`FILE_LOCK_PRUNE_BATCH`] expired file-lock records and
    /// returns how many were removed. Not part of [`SharedFileLockPort`].
    ///
    /// # Errors
    ///
    /// See [`prune_expired_file_locks`].
    pub async fn prune_expired_file_locks(
        &self,
        volume_id: i64,
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<u64> {
        let keys = self.volume_keys(volume_id)?;
        prune_expired_file_locks(self.transport(), &keys, ctx).await
    }
}

impl SharedFileLockPort for RedisEventLogAdapter {
    fn read_file_lock<'a>(
        &'a self,
        volume_id: i64,
        ino: Ino,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Option<FileLockLease>> {
        Box::pin(async move {
            let keys = self.volume_keys(volume_id)?;
            read_file_lock(self.transport(), &keys, ino, ctx).await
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
        Box::pin(async move {
            self.backend_profile().require(
                SharedBackendPrimitive::CrossClientFileLocks,
                "acquire_file_lock",
            )?;
            let keys = self.volume_keys(volume_id)?;
            acquire_file_lock(self.transport(), &keys, ino, owner, kind, ttl, ctx).await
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
        Box::pin(async move {
            let keys = self.volume_keys(volume_id)?;
            renew_file_lock(
                self.transport(),
                &keys,
                ino,
                owner,
                expected_generation,
                ttl,
                ctx,
            )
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
        Box::pin(async move {
            let keys = self.volume_keys(volume_id)?;
            release_file_lock(self.transport(), &keys, ino, owner, ctx).await
        })
    }
}

// Lock change hints (`ch:lock` PUBLISH) are owned by SFS-1046 and are not sent here.

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use redis::Value;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::redis_engine::keyspace::RedisKeyPrefix;
    use crate::redis_engine::lua_library::{
        FN_ACQUIRE_FILE_LOCK as ACQUIRE, FN_PRUNE_EXPIRED_LOCKS as PRUNE,
        FN_RELEASE_FILE_LOCK as RELEASE, FN_RENEW_FILE_LOCK as RENEW, FN_TOUCH_AOF_BARRIER,
    };
    use crate::redis_engine::publish::test_support::{
        ScriptedTransport, Step, array, bulk, command_args, durable, unavailable, unit_ok,
    };
    use crate::schema::HardLockKind::{Exclusive, Shared};

    const INO: Ino = 42;
    const EXCL_JSON: &str = r#"{"kind":"exclusive","exclusive_owner":"client-a","shared_owners":[],"generation":"3","expires_at_ms":"1700000300000"}"#;
    const SHARED_JSON: &str = r#"{"kind":"shared","exclusive_owner":null,"shared_owners":["client-a","client-b"],"generation":"7","expires_at_ms":"1700000300000"}"#;

    fn keys() -> VolumeKeys {
        VolumeKeys::new(&RedisKeyPrefix::default_v1(), 7).expect("valid volume id")
    }

    fn ctx() -> RemoteCallContext {
        RemoteCallContext::with_timeout(Duration::from_secs(30), CancellationToken::new())
    }

    fn raw_args(cmd: &Cmd) -> Vec<String> {
        command_args(cmd)
    }

    fn fcall_ok(function: &'static str, status: &str, json: &str) -> Step {
        Step::Fcall {
            function,
            reply: Ok((
                array(vec![bulk("ok"), bulk(status), bulk(json)]),
                durable(1),
            )),
        }
    }

    fn read_ok(now: &str, json: &str) -> Step {
        Step::Query {
            command: "FCALL_RO",
            reply: Ok(array(vec![bulk("ok"), bulk(now), bulk(json)])),
        }
    }

    fn barrier_ok() -> Step {
        Step::Fcall {
            function: FN_TOUCH_AOF_BARRIER,
            reply: Ok((unit_ok(), durable(1))),
        }
    }

    fn parse_lease(json: &str) -> FileLockLease {
        decode_lease(json, INO, "test").expect("valid lease json")
    }

    #[test]
    fn builders_send_declared_keys_and_arguments() {
        let acquire = acquire_file_lock_cmd(
            keys().acquire_file_lock_keys(),
            INO,
            "client-a",
            Exclusive,
            300,
        );
        let args = raw_args(&acquire);
        assert_eq!(args[0], "FCALL");
        assert_eq!(args[1], ACQUIRE);
        assert_eq!(args[2], "4");
        assert_eq!(
            &args[3..7],
            [
                "sfs:v1:{v:7}:meta",
                "sfs:v1:{v:7}:locks",
                "sfs:v1:{v:7}:locks:exp",
                "sfs:v1:{v:7}:locks:floor"
            ]
        );
        assert_eq!(&args[7..], ["42", "client-a", "exclusive", "300"]);

        let read = read_file_lock_cmd(keys().read_file_lock_keys(), INO);
        let args = raw_args(&read);
        assert_eq!(args[0], "FCALL_RO");
        assert_eq!(args[1], FN_READ_FILE_LOCK);
        assert_eq!(args[2], "2");
        assert_eq!(&args[5..], ["42"]);

        let renew = renew_file_lock_cmd(keys().renew_file_lock_keys(), INO, "client-b", 9, 1000);
        let args = raw_args(&renew);
        assert_eq!(args[1], RENEW);
        assert_eq!(args[2], "3");
        assert_eq!(&args[6..], ["42", "client-b", "9", "1000"]);

        let release = release_file_lock_cmd(keys().renew_file_lock_keys(), INO, "client-a");
        let args = raw_args(&release);
        assert_eq!(args[1], RELEASE);
        assert_eq!(&args[6..], ["42", "client-a"]);

        let prune = prune_expired_file_locks_cmd(keys().prune_expired_file_locks_keys());
        let args = raw_args(&prune);
        assert_eq!(args[1], PRUNE);
        assert_eq!(args[2], "4");
        assert_eq!(args.len(), 7);
    }

    #[test]
    fn lease_decoder_maps_exclusive_and_shared_records_and_rejects_contradictions() {
        let exclusive = parse_lease(EXCL_JSON);
        assert_eq!(exclusive.kind, Exclusive);
        assert_eq!(exclusive.generation, 3);
        assert_eq!(exclusive.exclusive_owner.as_deref(), Some("client-a"));
        assert!(exclusive.shared_owners.is_empty());

        let shared = parse_lease(SHARED_JSON);
        assert_eq!(shared.kind, Shared);
        assert_eq!(shared.shared_owners.len(), 2);
        assert_eq!(shared.exclusive_owner, None);

        for bad in [
            "not json",
            r#"{"kind":"exclusive","exclusive_owner":null,"shared_owners":[],"generation":"1","expires_at_ms":"1"}"#,
            r#"{"kind":"shared","exclusive_owner":"a","shared_owners":["a"],"generation":"1","expires_at_ms":"1"}"#,
            r#"{"kind":"shared","exclusive_owner":null,"shared_owners":[],"generation":"1","expires_at_ms":"1"}"#,
            r#"{"kind":"weird","exclusive_owner":null,"shared_owners":["a"],"generation":"1","expires_at_ms":"1"}"#,
            r#"{"kind":"shared","exclusive_owner":null,"shared_owners":["a"],"generation":"x","expires_at_ms":"1"}"#,
            r#"{"kind":"shared","exclusive_owner":null,"shared_owners":["a"],"generation":"1","expires_at_ms":"1","extra":1}"#,
        ] {
            assert!(
                matches!(
                    decode_lease(bad, INO, "test"),
                    Err(SharedMetadataError::Integrity { .. })
                ),
                "accepted {bad}"
            );
        }
    }

    #[test]
    fn acquire_decoder_maps_acquired_blocked_refusal_and_malformed() {
        let acquired = decode_acquire_file_lock_reply(
            array(vec![bulk("ok"), bulk("acquired"), bulk(EXCL_JSON)]),
            INO,
            "client-a",
            Exclusive,
        )
        .expect("acquired");
        assert!(
            matches!(acquired, FileLockLeaseAcquireOutcome::Acquired(ref lease) if lease.generation == 3)
        );

        let blocked = decode_acquire_file_lock_reply(
            array(vec![bulk("ok"), bulk("blocked"), bulk(SHARED_JSON)]),
            INO,
            "client-c",
            Exclusive,
        )
        .expect("blocked");
        assert!(matches!(blocked, FileLockLeaseAcquireOutcome::Blocked(_)));

        // An acquired lease must list the owner with the requested kind.
        let wrong_owner = decode_acquire_file_lock_reply(
            array(vec![bulk("ok"), bulk("acquired"), bulk(EXCL_JSON)]),
            INO,
            "client-z",
            Exclusive,
        );
        assert!(matches!(
            wrong_owner,
            Err(SharedMetadataError::Integrity { .. })
        ));

        let wrong_kind = decode_acquire_file_lock_reply(
            array(vec![bulk("ok"), bulk("acquired"), bulk(EXCL_JSON)]),
            INO,
            "client-a",
            Shared,
        );
        assert!(matches!(
            wrong_kind,
            Err(SharedMetadataError::Integrity { .. })
        ));

        let unknown_status = decode_acquire_file_lock_reply(
            array(vec![bulk("ok"), bulk("maybe"), bulk(EXCL_JSON)]),
            INO,
            "client-a",
            Exclusive,
        );
        assert!(matches!(
            unknown_status,
            Err(SharedMetadataError::Integrity { .. })
        ));

        let missing_lease = decode_acquire_file_lock_reply(
            array(vec![bulk("ok"), bulk("acquired"), bulk("")]),
            INO,
            "client-a",
            Exclusive,
        );
        assert!(matches!(
            missing_lease,
            Err(SharedMetadataError::Integrity { .. })
        ));

        let refused = decode_acquire_file_lock_reply(
            array(vec![bulk("err"), bulk("VOLUME_NOT_ACTIVE"), bulk("layout")]),
            INO,
            "client-a",
            Exclusive,
        );
        assert!(matches!(refused, Err(SharedMetadataError::NotFound { .. })));

        let wrong_arity = decode_acquire_file_lock_reply(
            array(vec![bulk("ok"), bulk("acquired")]),
            INO,
            "client-a",
            Exclusive,
        );
        assert!(matches!(
            wrong_arity,
            Err(SharedMetadataError::Integrity { .. })
        ));
    }

    #[test]
    fn renew_decoder_distinguishes_renewed_lost_and_malformed() {
        let renewed = decode_renew_file_lock_reply(
            array(vec![bulk("ok"), bulk("renewed"), bulk(EXCL_JSON)]),
            INO,
            "client-a",
        )
        .expect("renewed");
        assert!(matches!(renewed, FileLockLeaseRenewOutcome::Renewed(_)));

        let lost_none = decode_renew_file_lock_reply(
            array(vec![bulk("ok"), bulk("lost"), bulk("")]),
            INO,
            "client-a",
        )
        .expect("lost");
        assert!(matches!(lost_none, FileLockLeaseRenewOutcome::Lost(None)));

        let lost_other = decode_renew_file_lock_reply(
            array(vec![bulk("ok"), bulk("lost"), bulk(EXCL_JSON)]),
            INO,
            "client-b",
        )
        .expect("lost to another owner");
        assert!(matches!(
            lost_other,
            FileLockLeaseRenewOutcome::Lost(Some(_))
        ));

        let renewed_not_owner = decode_renew_file_lock_reply(
            array(vec![bulk("ok"), bulk("renewed"), bulk(EXCL_JSON)]),
            INO,
            "client-b",
        );
        assert!(matches!(
            renewed_not_owner,
            Err(SharedMetadataError::Integrity { .. })
        ));

        let renewed_no_lease = decode_renew_file_lock_reply(
            array(vec![bulk("ok"), bulk("renewed"), bulk("")]),
            INO,
            "client-a",
        );
        assert!(matches!(
            renewed_no_lease,
            Err(SharedMetadataError::Integrity { .. })
        ));
    }

    #[test]
    fn release_decoder_rejects_replies_that_still_list_the_owner() {
        let released = decode_release_file_lock_reply(
            array(vec![bulk("ok"), bulk("released"), bulk("")]),
            INO,
            "client-a",
        )
        .expect("released");
        assert!(matches!(
            released,
            FileLockLeaseReleaseOutcome::Released(None)
        ));

        let partial = decode_release_file_lock_reply(
            array(vec![bulk("ok"), bulk("released"), bulk(SHARED_JSON)]),
            INO,
            "client-a",
        );
        assert!(matches!(
            partial,
            Err(SharedMetadataError::Integrity { .. })
        ));

        let partial_other = decode_release_file_lock_reply(
            array(vec![bulk("ok"), bulk("released"), bulk(SHARED_JSON)]),
            INO,
            "client-z",
        )
        .expect("released from a shared lease");
        assert!(matches!(
            partial_other,
            FileLockLeaseReleaseOutcome::Released(Some(_))
        ));

        let not_held = decode_release_file_lock_reply(
            array(vec![bulk("ok"), bulk("not_held"), bulk(EXCL_JSON)]),
            INO,
            "client-b",
        )
        .expect("not held");
        assert!(matches!(
            not_held,
            FileLockLeaseReleaseOutcome::NotHeld(Some(_))
        ));

        let not_held_holder = decode_release_file_lock_reply(
            array(vec![bulk("ok"), bulk("not_held"), bulk(EXCL_JSON)]),
            INO,
            "client-a",
        );
        assert!(matches!(
            not_held_holder,
            Err(SharedMetadataError::Integrity { .. })
        ));
    }

    #[test]
    fn read_and_prune_decoders_reject_malformed_replies() {
        let (now, lease) = decode_read_file_lock_reply(
            array(vec![bulk("ok"), bulk("1700000000000"), bulk(EXCL_JSON)]),
            INO,
        )
        .expect("read");
        assert_eq!(now, 1_700_000_000_000);
        assert_eq!(lease.map(|lease| lease.generation), Some(3));

        let (_, none) = decode_read_file_lock_reply(
            array(vec![bulk("ok"), bulk("1700000000000"), bulk("")]),
            INO,
        )
        .expect("read none");
        assert!(none.is_none());

        let bad_time =
            decode_read_file_lock_reply(array(vec![bulk("ok"), bulk("soon"), bulk("")]), INO);
        assert!(matches!(
            bad_time,
            Err(SharedMetadataError::Integrity { .. })
        ));

        assert_eq!(
            decode_prune_expired_file_locks_reply(array(vec![bulk("ok"), Value::Int(128)]))
                .expect("prune"),
            128
        );
        assert!(matches!(
            decode_prune_expired_file_locks_reply(array(vec![bulk("ok"), Value::Int(129)])),
            Err(SharedMetadataError::Integrity { .. })
        ));
        assert!(matches!(
            decode_prune_expired_file_locks_reply(array(vec![bulk("ok"), Value::Int(-1)])),
            Err(SharedMetadataError::Integrity { .. })
        ));
    }

    #[tokio::test]
    async fn acquire_rejects_bad_owner_and_ttl_without_transport_calls() {
        let transport = ScriptedTransport::new(Vec::new());
        let empty = acquire_file_lock(
            &transport,
            &keys(),
            INO,
            "",
            Exclusive,
            Duration::from_secs(1),
            &ctx(),
        )
        .await
        .expect_err("empty owner");
        assert!(matches!(empty, SharedMetadataError::Storage { .. }));

        let long_owner = "x".repeat(MAX_LOCK_OWNER_BYTES + 1);
        let oversized_owner = acquire_file_lock(
            &transport,
            &keys(),
            INO,
            &long_owner,
            Shared,
            Duration::from_secs(1),
            &ctx(),
        )
        .await
        .expect_err("oversized owner");
        assert!(matches!(
            oversized_owner,
            SharedMetadataError::Storage { .. }
        ));

        for ttl in [
            Duration::ZERO,
            Duration::from_micros(999),
            MAX_FILE_LOCK_TTL + Duration::from_millis(1),
        ] {
            let error =
                acquire_file_lock(&transport, &keys(), INO, "client-a", Exclusive, ttl, &ctx())
                    .await
                    .expect_err("ttl out of range");
            assert!(
                matches!(error, SharedMetadataError::Storage { .. }),
                "{ttl:?}"
            );
        }
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn acquire_success_is_one_fcall_and_returns_acquired() {
        let transport = ScriptedTransport::new(vec![fcall_ok(ACQUIRE, "acquired", EXCL_JSON)]);
        let outcome = acquire_file_lock(
            &transport,
            &keys(),
            INO,
            "client-a",
            Exclusive,
            Duration::from_secs(1),
            &ctx(),
        )
        .await
        .expect("acquired");
        assert!(
            matches!(outcome, FileLockLeaseAcquireOutcome::Acquired(ref lease) if lease.generation == 3)
        );
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn acquire_unknown_outcome_reconciles_as_acquired_when_owner_holds_kind() {
        let transport = ScriptedTransport::new(vec![
            Step::Fcall {
                function: ACQUIRE,
                reply: Err(unavailable()),
            },
            read_ok("1700000000000", EXCL_JSON),
            barrier_ok(),
        ]);
        let outcome = acquire_file_lock(
            &transport,
            &keys(),
            INO,
            "client-a",
            Exclusive,
            Duration::from_secs(1),
            &ctx(),
        )
        .await
        .expect("reconciled");
        assert!(
            matches!(outcome, FileLockLeaseAcquireOutcome::Acquired(ref lease) if lease.generation == 3)
        );
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn acquire_unknown_outcome_keeps_original_error_when_owner_absent() {
        let transport = ScriptedTransport::new(vec![
            Step::Fcall {
                function: ACQUIRE,
                reply: Err(unavailable()),
            },
            read_ok("1700000000000", SHARED_JSON),
        ]);
        let error = acquire_file_lock(
            &transport,
            &keys(),
            INO,
            "client-a",
            Exclusive,
            Duration::from_secs(1),
            &ctx(),
        )
        .await
        .expect_err("original error");
        assert!(
            matches!(error, SharedMetadataError::Unavailable { .. }),
            "{error:?}"
        );
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn acquire_not_dispatched_error_is_definite_and_never_reconciled() {
        let transport = ScriptedTransport::new(vec![Step::Fcall {
            function: ACQUIRE,
            reply: Err(RedisTransportError::NotDispatched(Box::new(unavailable()))),
        }]);
        let error = acquire_file_lock(
            &transport,
            &keys(),
            INO,
            "client-a",
            Exclusive,
            Duration::from_secs(1),
            &ctx(),
        )
        .await
        .expect_err("not dispatched");
        assert!(matches!(error, SharedMetadataError::Unavailable { .. }));
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn renew_unknown_outcome_reconciles_as_renewed_when_still_fenced_in() {
        let transport = ScriptedTransport::new(vec![
            Step::Fcall {
                function: RENEW,
                reply: Err(unavailable()),
            },
            read_ok("1700000000000", EXCL_JSON),
            barrier_ok(),
        ]);
        // The caller held generation 2; the stored 3 shows the renewal applied.
        let outcome = renew_file_lock(
            &transport,
            &keys(),
            INO,
            "client-a",
            2,
            Duration::from_secs(1),
            &ctx(),
        )
        .await
        .expect("reconciled renew");
        assert!(
            matches!(outcome, FileLockLeaseRenewOutcome::Renewed(ref lease) if lease.generation == 3)
        );
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn renew_unknown_outcome_is_not_renewed_when_generation_is_unchanged() {
        let transport = ScriptedTransport::new(vec![
            Step::Fcall {
                function: RENEW,
                reply: Err(unavailable()),
            },
            read_ok("1700000000000", EXCL_JSON),
        ]);
        // Still at the expected generation 3: the old lease, not this renewal.
        let error = renew_file_lock(
            &transport,
            &keys(),
            INO,
            "client-a",
            3,
            Duration::from_secs(1),
            &ctx(),
        )
        .await
        .expect_err("an unchanged lease is no proof of renewal");
        assert!(matches!(error, SharedMetadataError::Unavailable { .. }));
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn renew_unknown_outcome_on_shared_row_is_never_reconciled() {
        let transport = ScriptedTransport::new(vec![
            Step::Fcall {
                function: RENEW,
                reply: Err(unavailable()),
            },
            read_ok("1700000000000", SHARED_JSON),
        ]);
        // Stored generation 7 > expected 5, but on a shared row another
        // holder's acquire also advances it, so it proves nothing.
        let error = renew_file_lock(
            &transport,
            &keys(),
            INO,
            "client-a",
            5,
            Duration::from_secs(1),
            &ctx(),
        )
        .await
        .expect_err("a shared generation advance is no proof of renewal");
        assert!(matches!(error, SharedMetadataError::Unavailable { .. }));
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn renew_unknown_outcome_keeps_original_error_when_fenced_out() {
        let transport = ScriptedTransport::new(vec![
            Step::Fcall {
                function: RENEW,
                reply: Err(unavailable()),
            },
            read_ok("1700000000000", EXCL_JSON),
        ]);
        // Expected generation 4 is ahead of the stored 3, so the owner is fenced out.
        let error = renew_file_lock(
            &transport,
            &keys(),
            INO,
            "client-a",
            4,
            Duration::from_secs(1),
            &ctx(),
        )
        .await
        .expect_err("fenced out");
        assert!(matches!(error, SharedMetadataError::Unavailable { .. }));
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn release_unknown_outcome_reconciles_as_released_when_owner_gone() {
        let transport = ScriptedTransport::new(vec![
            Step::Fcall {
                function: RELEASE,
                reply: Err(unavailable()),
            },
            read_ok("1700000000000", ""),
            barrier_ok(),
        ]);
        let outcome = release_file_lock(&transport, &keys(), INO, "client-a", &ctx())
            .await
            .expect("reconciled release");
        assert_eq!(outcome, FileLockLeaseReleaseOutcome::Released(None));
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn release_unknown_outcome_keeps_original_error_when_owner_still_listed() {
        let transport = ScriptedTransport::new(vec![
            Step::Fcall {
                function: RELEASE,
                reply: Err(unavailable()),
            },
            read_ok("1700000000000", EXCL_JSON),
        ]);
        let error = release_file_lock(&transport, &keys(), INO, "client-a", &ctx())
            .await
            .expect_err("still held");
        assert!(matches!(error, SharedMetadataError::Unavailable { .. }));
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn prune_maps_removed_count() {
        let transport = ScriptedTransport::new(vec![Step::Fcall {
            function: PRUNE,
            reply: Ok((array(vec![bulk("ok"), Value::Int(2)]), durable(1))),
        }]);
        let removed = prune_expired_file_locks(&transport, &keys(), &ctx())
            .await
            .expect("pruned");
        assert_eq!(removed, 2);
        assert_eq!(transport.remaining(), 0);
    }

    /// Redis does not roll back a script that stops part-way, so the prune
    /// script must raise `locks:floor` before it deletes any record. An
    /// overstated floor is safe; a deleted generation the floor does not cover
    /// could be issued again.
    #[test]
    fn prune_script_raises_the_floor_before_deleting_records() {
        let source = crate::redis_engine::lua_library::STUDIOFS_META_V1_SOURCE;
        let start = source
            .find("local function prune_expired_locks_validate")
            .expect("prune script present");
        let body = &source[start..];
        let body = &body[..body.find("\nend\n").expect("prune script end")];
        let floor = body
            .find("redis.call('SET', keys[4]")
            .expect("prune writes the floor");
        let first_delete = body
            .find("redis.call('HDEL', keys[2]")
            .expect("prune deletes records");
        assert!(
            floor < first_delete,
            "locks:floor must be written before the first HDEL"
        );
    }
}
