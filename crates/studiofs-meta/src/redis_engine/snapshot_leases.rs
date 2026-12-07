//! Redis Snapshot v2 cleanup and mount-lease ports (SFS-1047 WU6).
//!
//! Each method is one `studiofs_meta_v1` function. The script validates before it
//! writes, so a refusal leaves no partial state, and it reads time from the server
//! (`TIME`). Refusal codes map to typed port errors and never carry key names.
//!
//! Cleanup is volume-wide single-flight: one fenced lease (`snap:cleanup`) names the
//! snapshot being deleted, and `snap:cleanup:lease_exp` indexes it while the lease
//! is live. The SFS-1016 publication epoch observed at claim is stored with the
//! lease, so a later epoch change refuses renew and finalize.
//!
//! Policies and evaluator leases live in `snapshot_policy.rs`.

use std::time::Duration;

use chrono::{DateTime, Utc};
use redis::{Cmd, Value};

use crate::compat::ClientCapabilities;
use crate::shared_metadata::error::{SharedMetadataError, SharedMetadataResult};
use crate::shared_metadata::lifecycle::snapshot_policy::validate_snapshot_lease_duration_ms;
use crate::shared_metadata::types::RemoteCallContext;
use crate::snapshot::{
    SnapshotCatalogEntry, SnapshotCleanupClaim, SnapshotCleanupLease, SnapshotId,
    SnapshotMountLease, SnapshotSha256,
};
use crate::snapshot_ports::{
    SnapshotCleanupStore, SnapshotMountStore, SnapshotPortError, SnapshotPortFuture,
    SnapshotWorkerId,
};

use super::checkpoint::ttl_millis;
use super::lua_library::{ArgList, exact, fcall, field_i64, malformed, refusal, split, text_of};
use super::settings::{execute_fcall, query};
use super::snapshots::backend::{RedisSnapshotBackend, call_context};
use super::snapshots::{MAX_SNAPSHOT_LEASE, SnapOutcome, delete_snapshot};

const FN_CLEANUP_CLAIM: &str = "sfs_snap_cleanup_claim";
const FN_CLEANUP_RENEW: &str = "sfs_snap_cleanup_renew";
const FN_CLEANUP_RELEASE: &str = "sfs_snap_cleanup_release";
const FN_CLEANUP_FINALIZE: &str = "sfs_snap_cleanup_finalize";
const FN_MOUNT_ACQUIRE: &str = "sfs_snap_mount_acquire";
const FN_MOUNT_RENEW: &str = "sfs_snap_mount_renew";
const FN_MOUNT_RELEASE: &str = "sfs_snap_mount_release";
const FN_MOUNT_ACTIVE: &str = "sfs_snap_mount_active";

pub(super) const OP_REQUEST_DELETE: &str = "request_snapshot_deletion";
pub(super) const OP_CLEANUP_CLAIM: &str = "claim_snapshot_cleanup";
pub(super) const OP_CLEANUP_RENEW: &str = "renew_snapshot_cleanup_lease";
pub(super) const OP_CLEANUP_RELEASE: &str = "release_snapshot_cleanup_lease";
pub(super) const OP_FINALIZE: &str = "finalize_snapshot_deletion";
pub(super) const OP_MOUNT_ACQUIRE: &str = "acquire_snapshot_mount_lease";
pub(super) const OP_MOUNT_RENEW: &str = "renew_snapshot_mount_lease";
pub(super) const OP_MOUNT_RELEASE: &str = "release_snapshot_mount_lease";
pub(super) const OP_MOUNT_ACTIVE: &str = "check_snapshot_mount_lease";

/// Domain refusals raised by the WU6 scripts. Any other `err` code takes the shared
/// refusal mapping, and unknown codes fail closed as integrity errors.
const LEASE_REFUSALS: [&str; 17] = [
    "SNAP_NOT_HELD",
    "SNAP_MOUNTED",
    "SNAP_CREATING",
    "SNAP_MOUNT_LIMIT",
    "SNAP_MOUNT_CORRUPT",
    "SNAP_TOKEN_EXHAUSTED",
    "SNAP_NOT_READY",
    "SNAP_POLICY_STALE",
    "SNAP_POLICY_NONE",
    "SNAP_LEASE_BUSY",
    "SNAPSHOT_NOT_FOUND",
    "SNAPSHOT_STATE",
    "SNAPSHOT_ID_TAKEN",
    "SNAPSHOT_NO_CHECKPOINT",
    "SNAPSHOT_CORRUPT",
    "FENCED_LEASE_NOT_HELD",
    "MAINTENANCE_FENCED",
];

/// Splits one WU6 reply into a success tag and fields, or a domain refusal code.
pub(super) fn lease_reply(
    value: Value,
    operation: &'static str,
) -> SharedMetadataResult<SnapOutcome<(String, Vec<Value>)>> {
    let (tag, fields) = split(value, operation)?;
    if tag != "err" {
        return Ok(SnapOutcome::Done((tag, fields)));
    }
    let code = fields.first().and_then(text_of).unwrap_or_default();
    if LEASE_REFUSALS.contains(&code.as_str()) {
        return Ok(SnapOutcome::Refused(code));
    }
    Err(refusal(operation, &fields))
}

/// Runs a write script and decodes its reply.
pub(super) async fn write_lease(
    transport: &dyn crate::redis_engine::transport::RedisCommandTransport,
    cmd: &Cmd,
    operation: &'static str,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<SnapOutcome<(String, Vec<Value>)>> {
    lease_reply(
        execute_fcall(transport, cmd, operation, ctx).await?,
        operation,
    )
}

/// Runs a read-only script and decodes its reply.
pub(super) async fn read_lease(
    transport: &dyn crate::redis_engine::transport::RedisCommandTransport,
    cmd: &Cmd,
    operation: &'static str,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<SnapOutcome<(String, Vec<Value>)>> {
    lease_reply(query(transport, cmd, operation, ctx).await?, operation)
}

/// Reads one text reply field.
pub(super) fn text_field(
    fields: &[Value],
    index: usize,
    operation: &'static str,
) -> SharedMetadataResult<String> {
    fields
        .get(index)
        .and_then(text_of)
        .ok_or_else(|| malformed(operation, "reply field is missing or not text"))
}

/// Reads one integer reply field.
pub(super) fn int_field(
    fields: &[Value],
    index: usize,
    operation: &'static str,
) -> SharedMetadataResult<i64> {
    field_i64(fields, index, operation)
}

/// Converts a server-clock millisecond value into a UTC instant.
pub(super) fn utc_from_millis(
    millis: i64,
    operation: &'static str,
) -> Result<DateTime<Utc>, SnapshotPortError> {
    DateTime::<Utc>::from_timestamp_millis(millis)
        .ok_or_else(|| SnapshotPortError::from_backend(operation, "server time is out of range"))
}

/// Maps a shared error onto the port seam.
pub(super) fn port_error(operation: &'static str, error: SharedMetadataError) -> SnapshotPortError {
    match error {
        SharedMetadataError::LeaseLost { .. } => {
            SnapshotPortError::permanent("stale_lease", "snapshot lease is no longer owned")
        }
        SharedMetadataError::NotFound { .. } => {
            SnapshotPortError::permanent("snapshot_not_found", "snapshot record does not exist")
        }
        SharedMetadataError::MaintenanceFenced(_) => SnapshotPortError::retryable(
            operation,
            "maintenance fence is active; cleanup retries later",
        ),
        other => SnapshotPortError::from_backend(operation, &other.to_string()),
    }
}

/// Maps a domain refusal code onto the port seam. Retryable codes are those that
/// clear when a mount, a creation, or the mount limit does.
pub(super) fn refused(operation: &'static str, code: &str) -> SnapshotPortError {
    match code {
        "SNAP_NOT_HELD" | "FENCED_LEASE_NOT_HELD" => {
            SnapshotPortError::permanent("stale_lease", "snapshot lease is no longer owned")
        }
        "SNAPSHOT_NOT_FOUND" => {
            SnapshotPortError::permanent("snapshot_not_found", "snapshot does not exist")
        }
        "SNAPSHOT_STATE" => SnapshotPortError::permanent(
            "snapshot_state_conflict",
            "snapshot lifecycle does not allow this operation",
        ),
        "SNAP_NOT_READY" => {
            SnapshotPortError::permanent("snapshot_not_ready", "snapshot is not ready")
        }
        "SNAP_TOKEN_EXHAUSTED" => {
            SnapshotPortError::permanent("lease_exhausted", "lease fencing token is exhausted")
        }
        "SNAP_MOUNTED" => SnapshotPortError::retryable(
            operation,
            "snapshot cleanup is waiting for an active mount lease",
        ),
        "SNAP_CREATING" => SnapshotPortError::retryable(
            operation,
            "snapshot cleanup is waiting for an active creation lease",
        ),
        "SNAP_MOUNT_LIMIT" => {
            SnapshotPortError::retryable(operation, "snapshot mount lease limit is reached")
        }
        "MAINTENANCE_FENCED" => SnapshotPortError::retryable(
            operation,
            "maintenance fence is active; cleanup retries later",
        ),
        "SNAP_POLICY_STALE" => SnapshotPortError::permanent(
            "stale_policy_generation",
            "snapshot policy generation is no longer current",
        ),
        "SNAP_LEASE_BUSY" => SnapshotPortError::permanent(
            "stale_evaluator_lease",
            "snapshot policy evaluator lease is no longer current",
        ),
        "SNAP_POLICY_NONE" => {
            SnapshotPortError::permanent("no_policy", "no active snapshot policy exists")
        }
        _ => SnapshotPortError::permanent("snapshot_refused", "snapshot operation was refused"),
    }
}

/// Validates a lease duration and converts it to whole milliseconds, capped at the
/// Redis lease maximum. A zero or sub-millisecond duration is rejected.
pub(super) fn lease_ttl_ms(
    lease_for: Duration,
    operation: &'static str,
) -> Result<u64, SnapshotPortError> {
    validate_snapshot_lease_duration_ms(lease_for)?;
    ttl_millis(
        lease_for.min(MAX_SNAPSHOT_LEASE),
        MAX_SNAPSHOT_LEASE,
        operation,
    )
    .map_err(|e| port_error(operation, e))
}

/// Capability names this binary declares for maintenance, in the order the SFS-1016
/// fence expects.
pub(super) fn maintain_caps() -> Vec<String> {
    ClientCapabilities::current()
        .maintain
        .into_iter()
        .map(str::to_owned)
        .collect()
}

/// Appends the capability count and names as the scripts' `take_caps` expects.
pub(super) fn push_caps(args: &mut ArgList, caps: &[String]) {
    args.number(caps.len());
    for cap in caps {
        args.text(cap);
    }
}

/// Builds `FCALL sfs_snap_cleanup_claim` (10 keys): owner, ttl, capabilities.
#[must_use]
pub fn cleanup_claim_cmd(keys: &[&str], owner: &str, ttl_ms: u64, caps: &[String]) -> Cmd {
    let mut args = ArgList::default();
    args.text(owner).number(ttl_ms);
    push_caps(&mut args, caps);
    fcall(FN_CLEANUP_CLAIM, keys, args)
}

/// Builds `FCALL sfs_snap_cleanup_renew` (4 keys): snapshot, owner, token, ttl, capabilities.
#[must_use]
pub fn cleanup_renew_cmd(
    keys: &[&str],
    snapshot_id: &str,
    owner: &str,
    token: i64,
    ttl_ms: u64,
    caps: &[String],
) -> Cmd {
    let mut args = ArgList::default();
    args.text(snapshot_id)
        .text(owner)
        .number(token)
        .number(ttl_ms);
    push_caps(&mut args, caps);
    fcall(FN_CLEANUP_RENEW, keys, args)
}

/// Builds `FCALL sfs_snap_cleanup_release` (2 keys): snapshot, owner, token.
#[must_use]
pub fn cleanup_release_cmd(keys: &[&str], snapshot_id: &str, owner: &str, token: i64) -> Cmd {
    let mut args = ArgList::default();
    args.text(snapshot_id).text(owner).number(token);
    fcall(FN_CLEANUP_RELEASE, keys, args)
}

/// Builds `FCALL sfs_snap_cleanup_finalize` (16 keys): snapshot, owner, token, capabilities.
#[must_use]
pub fn cleanup_finalize_cmd(
    keys: &[&str],
    snapshot_id: &str,
    owner: &str,
    token: i64,
    caps: &[String],
) -> Cmd {
    let mut args = ArgList::default();
    args.text(snapshot_id).text(owner).number(token);
    push_caps(&mut args, caps);
    fcall(FN_CLEANUP_FINALIZE, keys, args)
}

/// Builds `FCALL sfs_snap_mount_acquire` (4 keys).
#[must_use]
pub fn mount_acquire_cmd(
    keys: [&str; 4],
    snapshot_id: &str,
    owner: &str,
    cache_uuid: &str,
    cache_sha256_hex: &str,
    ttl_ms: u64,
) -> Cmd {
    let mut args = ArgList::default();
    args.text(snapshot_id)
        .text(owner)
        .text(cache_uuid)
        .text(cache_sha256_hex)
        .number(ttl_ms);
    fcall(FN_MOUNT_ACQUIRE, &keys, args)
}

/// Builds `FCALL sfs_snap_mount_renew` (5 keys): lease identity, fence, and ttl.
#[must_use]
pub fn mount_renew_cmd(keys: [&str; 5], lease: &SnapshotMountLease, ttl_ms: u64) -> Cmd {
    let mut args = ArgList::default();
    args.number(lease.lease_id)
        .text(&lease.owner)
        .text(&lease.cache_volume_uuid)
        .text(&lease.cache_sha256.to_hex())
        .number(lease.fencing_token)
        .number(ttl_ms);
    fcall(FN_MOUNT_RENEW, &keys, args)
}

/// Builds `FCALL sfs_snap_mount_release` (4 keys): lease identity and fence.
#[must_use]
pub fn mount_release_cmd(keys: [&str; 4], lease: &SnapshotMountLease) -> Cmd {
    let mut args = ArgList::default();
    args.number(lease.lease_id)
        .text(&lease.owner)
        .text(&lease.cache_volume_uuid)
        .text(&lease.cache_sha256.to_hex())
        .number(lease.fencing_token);
    fcall(FN_MOUNT_RELEASE, &keys, args)
}

/// Builds the read-only `FCALL sfs_snap_mount_active` (2 keys).
#[must_use]
pub fn mount_active_cmd(
    keys: [&str; 2],
    snapshot_id: &str,
    cache_uuid: &str,
    cache_sha256_hex: &str,
) -> Cmd {
    let mut args = ArgList::default();
    args.text(snapshot_id)
        .text(cache_uuid)
        .text(cache_sha256_hex);
    fcall(FN_MOUNT_ACTIVE, &keys, args)
}

/// Decodes a claim reply `ok id token expires epoch`, or `none`.
fn decode_claim(value: Value) -> SharedMetadataResult<SnapOutcome<Option<(String, i64, i64)>>> {
    Ok(match lease_reply(value, OP_CLEANUP_CLAIM)? {
        SnapOutcome::Refused(code) => SnapOutcome::Refused(code),
        SnapOutcome::Done((tag, fields)) => match tag.as_str() {
            "none" => {
                exact(&fields, 0, OP_CLEANUP_CLAIM)?;
                SnapOutcome::Done(None)
            }
            "ok" => {
                exact(&fields, 4, OP_CLEANUP_CLAIM)?;
                SnapOutcome::Done(Some((
                    text_field(&fields, 0, OP_CLEANUP_CLAIM)?,
                    int_field(&fields, 1, OP_CLEANUP_CLAIM)?,
                    int_field(&fields, 2, OP_CLEANUP_CLAIM)?,
                )))
            }
            _ => return Err(malformed(OP_CLEANUP_CLAIM, "unknown reply tag")),
        },
    })
}

/// Decodes a reply whose success tag is `ok` with exactly `count` fields.
pub(super) fn decode_ok_fields(
    value: Value,
    operation: &'static str,
    count: usize,
) -> SharedMetadataResult<SnapOutcome<Vec<Value>>> {
    Ok(match lease_reply(value, operation)? {
        SnapOutcome::Refused(code) => SnapOutcome::Refused(code),
        SnapOutcome::Done((tag, fields)) if tag == "ok" => {
            exact(&fields, count, operation)?;
            SnapOutcome::Done(fields)
        }
        SnapOutcome::Done(_) => return Err(malformed(operation, "unknown reply tag")),
    })
}

impl SnapshotCleanupStore for RedisSnapshotBackend {
    fn request_delete<'a>(
        &'a self,
        snapshot_id: &'a SnapshotId,
    ) -> SnapshotPortFuture<'a, SnapshotCatalogEntry> {
        Box::pin(async move {
            let keys = self.keys().map_err(|e| port_error(OP_REQUEST_DELETE, e))?;
            let ctx = call_context();
            match delete_snapshot(self.transport(), &keys, snapshot_id.as_str(), &ctx)
                .await
                .map_err(|e| port_error(OP_REQUEST_DELETE, e))?
            {
                SnapOutcome::Refused(code) => Err(refused(OP_REQUEST_DELETE, &code)),
                SnapOutcome::Done(()) => self.read_entry(&keys, snapshot_id, &ctx).await,
            }
        })
    }

    fn claim_next<'a>(
        &'a self,
        worker: &'a SnapshotWorkerId,
        lease_for: Duration,
    ) -> SnapshotPortFuture<'a, Option<SnapshotCleanupClaim>> {
        Box::pin(async move {
            let ttl = lease_ttl_ms(lease_for, OP_CLEANUP_CLAIM)?;
            let keys = self.keys().map_err(|e| port_error(OP_CLEANUP_CLAIM, e))?;
            let ctx = call_context();
            let cmd = cleanup_claim_cmd(
                &keys.snapshot_cleanup_claim_keys(),
                worker.as_str(),
                ttl,
                &maintain_caps(),
            );
            let claimed = match execute_claim(self, &cmd, &ctx).await? {
                SnapOutcome::Refused(code) => return Err(refused(OP_CLEANUP_CLAIM, &code)),
                SnapOutcome::Done(claimed) => claimed,
            };
            let Some((id, token, expires)) = claimed else {
                return Ok(None);
            };
            let snapshot_id = SnapshotId::parse(&id).map_err(|_| {
                SnapshotPortError::permanent("invalid_snapshot", "snapshot identity is malformed")
            })?;
            let catalog = self.read_entry(&keys, &snapshot_id, &ctx).await?;
            Ok(Some(SnapshotCleanupClaim {
                catalog,
                lease: SnapshotCleanupLease {
                    owner: worker.as_str().to_owned(),
                    expires_at: utc_from_millis(expires, OP_CLEANUP_CLAIM)?,
                    fencing_token: token,
                },
            }))
        })
    }

    fn renew_lease<'a>(
        &'a self,
        claim: &'a SnapshotCleanupClaim,
        lease_for: Duration,
    ) -> SnapshotPortFuture<'a, SnapshotCleanupClaim> {
        Box::pin(async move {
            let ttl = lease_ttl_ms(lease_for, OP_CLEANUP_RENEW)?;
            let keys = self.keys().map_err(|e| port_error(OP_CLEANUP_RENEW, e))?;
            let ctx = call_context();
            let cmd = cleanup_renew_cmd(
                &keys.snapshot_cleanup_renew_keys(),
                claim.catalog.snapshot_id.as_str(),
                &claim.lease.owner,
                claim.lease.fencing_token,
                ttl,
                &maintain_caps(),
            );
            match write_lease(self.transport(), &cmd, OP_CLEANUP_RENEW, &ctx)
                .await
                .map_err(|e| port_error(OP_CLEANUP_RENEW, e))?
            {
                SnapOutcome::Refused(code) => Err(refused(OP_CLEANUP_RENEW, &code)),
                SnapOutcome::Done((tag, fields)) if tag == "ok" => {
                    exact(&fields, 1, OP_CLEANUP_RENEW)
                        .map_err(|e| port_error(OP_CLEANUP_RENEW, e))?;
                    let expires = int_field(&fields, 0, OP_CLEANUP_RENEW)
                        .map_err(|e| port_error(OP_CLEANUP_RENEW, e))?;
                    let mut renewed = claim.clone();
                    renewed.lease.expires_at = utc_from_millis(expires, OP_CLEANUP_RENEW)?;
                    Ok(renewed)
                }
                SnapOutcome::Done(_) => Err(SnapshotPortError::from_backend(
                    OP_CLEANUP_RENEW,
                    "unknown reply tag",
                )),
            }
        })
    }

    fn release_lease<'a>(&'a self, claim: &'a SnapshotCleanupClaim) -> SnapshotPortFuture<'a, ()> {
        Box::pin(async move {
            let keys = self.keys().map_err(|e| port_error(OP_CLEANUP_RELEASE, e))?;
            let ctx = call_context();
            let cmd = cleanup_release_cmd(
                &keys.snapshot_cleanup_release_keys(),
                claim.catalog.snapshot_id.as_str(),
                &claim.lease.owner,
                claim.lease.fencing_token,
            );
            match decode_ok_fields(
                execute_fcall(self.transport(), &cmd, OP_CLEANUP_RELEASE, &ctx)
                    .await
                    .map_err(|e| port_error(OP_CLEANUP_RELEASE, e))?,
                OP_CLEANUP_RELEASE,
                0,
            )
            .map_err(|e| port_error(OP_CLEANUP_RELEASE, e))?
            {
                SnapOutcome::Refused(code) => Err(refused(OP_CLEANUP_RELEASE, &code)),
                SnapOutcome::Done(_) => Ok(()),
            }
        })
    }

    fn finalize_deleted<'a>(
        &'a self,
        claim: &'a SnapshotCleanupClaim,
    ) -> SnapshotPortFuture<'a, SnapshotCatalogEntry> {
        Box::pin(async move {
            let keys = self.keys().map_err(|e| port_error(OP_FINALIZE, e))?;
            let ctx = call_context();
            let snapshot_id = claim.catalog.snapshot_id.as_str();
            let owned = keys.snapshot_cleanup_finalize_keys(snapshot_id);
            let refs: Vec<&str> = owned.iter().map(String::as_str).collect();
            let cmd = cleanup_finalize_cmd(
                &refs,
                snapshot_id,
                &claim.lease.owner,
                claim.lease.fencing_token,
                &maintain_caps(),
            );
            match decode_ok_fields(
                execute_fcall(self.transport(), &cmd, OP_FINALIZE, &ctx)
                    .await
                    .map_err(|e| port_error(OP_FINALIZE, e))?,
                OP_FINALIZE,
                0,
            )
            .map_err(|e| port_error(OP_FINALIZE, e))?
            {
                SnapOutcome::Refused(code) => Err(refused(OP_FINALIZE, &code)),
                SnapOutcome::Done(_) => {
                    self.read_entry(&keys, &claim.catalog.snapshot_id, &ctx)
                        .await
                }
            }
        })
    }
}

/// Runs the claim script and decodes its reply.
async fn execute_claim(
    backend: &RedisSnapshotBackend,
    cmd: &Cmd,
    ctx: &RemoteCallContext,
) -> Result<SnapOutcome<Option<(String, i64, i64)>>, SnapshotPortError> {
    let value = execute_fcall(backend.transport(), cmd, OP_CLEANUP_CLAIM, ctx)
        .await
        .map_err(|e| port_error(OP_CLEANUP_CLAIM, e))?;
    decode_claim(value).map_err(|e| port_error(OP_CLEANUP_CLAIM, e))
}

impl SnapshotMountStore for RedisSnapshotBackend {
    fn acquire<'a>(
        &'a self,
        snapshot_id: &'a SnapshotId,
        owner: &'a str,
        cache_volume_uuid: &'a str,
        cache_sha256: &'a SnapshotSha256,
        lease_for: Duration,
    ) -> SnapshotPortFuture<'a, SnapshotMountLease> {
        Box::pin(async move {
            let ttl = lease_ttl_ms(lease_for, OP_MOUNT_ACQUIRE)?;
            let keys = self.keys().map_err(|e| port_error(OP_MOUNT_ACQUIRE, e))?;
            let ctx = call_context();
            let cmd = mount_acquire_cmd(
                keys.snapshot_mount_acquire_keys(),
                snapshot_id.as_str(),
                owner,
                cache_volume_uuid,
                &cache_sha256.to_hex(),
                ttl,
            );
            let fields = match write_lease(self.transport(), &cmd, OP_MOUNT_ACQUIRE, &ctx)
                .await
                .map_err(|e| port_error(OP_MOUNT_ACQUIRE, e))?
            {
                SnapOutcome::Refused(code) => return Err(refused(OP_MOUNT_ACQUIRE, &code)),
                SnapOutcome::Done((tag, fields)) if tag == "ok" => fields,
                SnapOutcome::Done(_) => {
                    return Err(SnapshotPortError::from_backend(
                        OP_MOUNT_ACQUIRE,
                        "unknown reply tag",
                    ));
                }
            };
            exact(&fields, 3, OP_MOUNT_ACQUIRE).map_err(|e| port_error(OP_MOUNT_ACQUIRE, e))?;
            let lease_id = int_field(&fields, 0, OP_MOUNT_ACQUIRE)
                .map_err(|e| port_error(OP_MOUNT_ACQUIRE, e))?;
            let now = int_field(&fields, 1, OP_MOUNT_ACQUIRE)
                .map_err(|e| port_error(OP_MOUNT_ACQUIRE, e))?;
            let expires = int_field(&fields, 2, OP_MOUNT_ACQUIRE)
                .map_err(|e| port_error(OP_MOUNT_ACQUIRE, e))?;
            Ok(SnapshotMountLease {
                lease_id,
                snapshot_id: snapshot_id.clone(),
                owner: owner.to_owned(),
                cache_volume_uuid: cache_volume_uuid.to_owned(),
                cache_sha256: *cache_sha256,
                expires_at: utc_from_millis(expires, OP_MOUNT_ACQUIRE)?,
                heartbeat_at: utc_from_millis(now, OP_MOUNT_ACQUIRE)?,
                fencing_token: lease_id,
                released: false,
            })
        })
    }

    fn renew<'a>(
        &'a self,
        lease: &'a SnapshotMountLease,
        lease_for: Duration,
    ) -> SnapshotPortFuture<'a, SnapshotMountLease> {
        Box::pin(async move {
            let ttl = lease_ttl_ms(lease_for, OP_MOUNT_RENEW)?;
            let keys = self.keys().map_err(|e| port_error(OP_MOUNT_RENEW, e))?;
            let ctx = call_context();
            let cmd = mount_renew_cmd(keys.snapshot_mount_renew_keys(), lease, ttl);
            let fields = match write_lease(self.transport(), &cmd, OP_MOUNT_RENEW, &ctx)
                .await
                .map_err(|e| port_error(OP_MOUNT_RENEW, e))?
            {
                SnapOutcome::Refused(code) => return Err(refused(OP_MOUNT_RENEW, &code)),
                SnapOutcome::Done((tag, fields)) if tag == "ok" => fields,
                SnapOutcome::Done(_) => {
                    return Err(SnapshotPortError::from_backend(
                        OP_MOUNT_RENEW,
                        "unknown reply tag",
                    ));
                }
            };
            exact(&fields, 2, OP_MOUNT_RENEW).map_err(|e| port_error(OP_MOUNT_RENEW, e))?;
            let now =
                int_field(&fields, 0, OP_MOUNT_RENEW).map_err(|e| port_error(OP_MOUNT_RENEW, e))?;
            let expires =
                int_field(&fields, 1, OP_MOUNT_RENEW).map_err(|e| port_error(OP_MOUNT_RENEW, e))?;
            let mut renewed = lease.clone();
            renewed.expires_at = utc_from_millis(expires, OP_MOUNT_RENEW)?;
            renewed.heartbeat_at = utc_from_millis(now, OP_MOUNT_RENEW)?;
            Ok(renewed)
        })
    }

    fn release<'a>(&'a self, lease: &'a SnapshotMountLease) -> SnapshotPortFuture<'a, ()> {
        Box::pin(async move {
            let keys = self.keys().map_err(|e| port_error(OP_MOUNT_RELEASE, e))?;
            let ctx = call_context();
            let cmd = mount_release_cmd(keys.snapshot_mount_release_keys(), lease);
            match decode_ok_fields(
                execute_fcall(self.transport(), &cmd, OP_MOUNT_RELEASE, &ctx)
                    .await
                    .map_err(|e| port_error(OP_MOUNT_RELEASE, e))?,
                OP_MOUNT_RELEASE,
                0,
            )
            .map_err(|e| port_error(OP_MOUNT_RELEASE, e))?
            {
                SnapOutcome::Refused(code) => Err(refused(OP_MOUNT_RELEASE, &code)),
                SnapOutcome::Done(_) => Ok(()),
            }
        })
    }

    fn has_active_lease<'a>(
        &'a self,
        snapshot_id: &'a SnapshotId,
        cache_volume_uuid: &'a str,
        cache_sha256: &'a SnapshotSha256,
    ) -> SnapshotPortFuture<'a, bool> {
        Box::pin(async move {
            let keys = self.keys().map_err(|e| port_error(OP_MOUNT_ACTIVE, e))?;
            let ctx = call_context();
            let cmd = mount_active_cmd(
                keys.snapshot_mount_keys(),
                snapshot_id.as_str(),
                cache_volume_uuid,
                &cache_sha256.to_hex(),
            );
            match decode_ok_fields(
                query(self.transport(), &cmd, OP_MOUNT_ACTIVE, &ctx)
                    .await
                    .map_err(|e| port_error(OP_MOUNT_ACTIVE, e))?,
                OP_MOUNT_ACTIVE,
                1,
            )
            .map_err(|e| port_error(OP_MOUNT_ACTIVE, e))?
            {
                SnapOutcome::Refused(code) => Err(refused(OP_MOUNT_ACTIVE, &code)),
                SnapOutcome::Done(fields) => Ok(text_field(&fields, 0, OP_MOUNT_ACTIVE)
                    .map_err(|e| port_error(OP_MOUNT_ACTIVE, e))?
                    == "1"),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::redis_engine::{RedisKeyPrefix, VolumeKeys};

    fn bulk(text: &str) -> Value {
        Value::BulkString(text.as_bytes().to_vec())
    }

    fn reply(parts: &[&str]) -> Value {
        Value::Array(parts.iter().map(|part| bulk(part)).collect())
    }

    fn keys() -> VolumeKeys {
        VolumeKeys::new(&RedisKeyPrefix::default_v1(), 9).unwrap()
    }

    #[test]
    fn domain_refusals_are_typed_and_unknown_codes_fail_closed() {
        assert_eq!(
            lease_reply(reply(&["err", "SNAP_NOT_HELD"]), OP_CLEANUP_RENEW).unwrap(),
            SnapOutcome::Refused("SNAP_NOT_HELD".to_owned())
        );
        assert!(lease_reply(reply(&["err", "NO_SUCH_CODE"]), OP_CLEANUP_RENEW).is_err());
    }

    #[test]
    fn claim_reply_decodes_none_and_ok_and_rejects_bad_shapes() {
        assert_eq!(
            decode_claim(reply(&["none"])).unwrap(),
            SnapOutcome::Done(None)
        );
        assert_eq!(
            decode_claim(reply(&[
                "ok",
                "vol.2026-01-01T00-00-00.000Z",
                "7",
                "1767780000000",
                "3"
            ]))
            .unwrap(),
            SnapOutcome::Done(Some((
                "vol.2026-01-01T00-00-00.000Z".to_owned(),
                7,
                1_767_780_000_000
            )))
        );
        assert!(decode_claim(reply(&["ok", "only-one"])).is_err());
        assert!(decode_claim(reply(&["mystery"])).is_err());
    }

    #[test]
    fn ok_fields_require_the_exact_arity() {
        assert!(decode_ok_fields(reply(&["ok", "1767780000000"]), OP_CLEANUP_RENEW, 1).is_ok());
        assert!(decode_ok_fields(reply(&["ok"]), OP_CLEANUP_RENEW, 1).is_err());
    }

    #[test]
    fn lease_ttl_is_positive_and_capped_to_the_maximum() {
        assert!(lease_ttl_ms(Duration::ZERO, OP_CLEANUP_CLAIM).is_err());
        assert_eq!(
            lease_ttl_ms(Duration::from_secs(60), OP_CLEANUP_CLAIM).unwrap(),
            60_000
        );
        assert_eq!(
            lease_ttl_ms(Duration::from_secs(90_000), OP_CLEANUP_CLAIM).unwrap(),
            u64::try_from(MAX_SNAPSHOT_LEASE.as_millis()).unwrap()
        );
    }

    #[test]
    fn delete_keys_end_with_the_maintenance_proto_for_the_fence() {
        let keys = keys();
        let owned = keys.snapshot_delete_keys();
        assert_eq!(owned.len(), 6);
        assert_eq!(owned.last(), Some(&keys.proto.as_str()));
    }

    #[test]
    fn finalize_keys_are_sixteen_and_end_with_the_snapshot_proof_hash() {
        let keys = keys();
        let owned = keys.snapshot_cleanup_finalize_keys("snap-1");
        assert_eq!(owned.len(), 16);
        assert_eq!(owned.last(), Some(&keys.snapshot_proofs_key("snap-1")));
        let tag = |key: &str| {
            key.find('{').and_then(|open| {
                key[open..]
                    .find('}')
                    .map(|close| key[open..open + close + 1].to_owned())
            })
        };
        let meta_tag = tag(&keys.meta).expect("meta key carries a hash tag");
        assert!(
            owned
                .iter()
                .all(|key| tag(key).as_deref() == Some(meta_tag.as_str()))
        );
    }
}
