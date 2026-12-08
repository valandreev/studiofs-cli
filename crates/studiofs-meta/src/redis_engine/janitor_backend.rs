//! Redis [`JanitorRemoteBackend`](crate::janitor::JanitorRemoteBackend) for one volume (SFS-1047 WU4).
//!
//! The Janitor lock delegates to [`SharedJanitorLockPort`](crate::shared_metadata::ports::SharedJanitorLockPort) (`janitor_lock.rs`);
//! every other operation is one `studiofs_meta_v1` function (`sfs_janitor_*`,
//! `sfs_claim_object_deletions`, `sfs_settle_object_deletions`,
//! `sfs_prune_deletion_fences`, `sfs_retire_abandoned_uploads`,
//! `sfs_gc_candidate_page`, `sfs_save_sweep_checkpoint`). Lua decides every
//! transition against server `TIME`; this module builds commands, decodes replies
//! strictly, and maps refusals onto [`JanitorMetadataError`](crate::janitor::JanitorMetadataError).
//!
//! A deletion claim is granted only when the object has no current reference
//! (`snap:refcnt`), no snapshot pin (`snap:cuts` against the reachability
//! intervals), no live lease, and a state that may be deleted. Protected objects
//! keep their state and write nothing.
//!
//! The trait is synchronous while the adapter is asynchronous, so each call runs
//! on a short-lived current-thread runtime in a scoped thread (the same bridge as
//! [`super::upload_ledger`](crate::redis_engine::upload_ledger)). Callers on a runtime worker block that worker for
//! the call, and no runtime is nested. A write is never re-sent after an unknown
//! outcome; a claim whose reply was lost keeps its lease until it expires.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use redis::{Cmd, Value};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use crate::compat::ClientCapabilities;
use crate::janitor::{
    JanitorDeletionSettlement, JanitorMetadataError, JanitorRemoteBackend, JanitorSweepCheckpoint,
    JanitorSweepScope, MAX_JANITOR_ELIGIBILITY_BATCH,
};
use crate::shared_metadata::coordination::leases::{
    DEFAULT_JANITOR_LOCK_RENEW_INTERVAL, DEFAULT_JANITOR_LOCK_TTL,
};
use crate::shared_metadata::error::{
    RedactedBackendMessage, SharedMetadataError, SharedMetadataResult,
};
use crate::shared_metadata::lifecycle::janitor_policy::{
    JANITOR_DELETION_FENCE_PRUNE_BATCH_ROWS, JANITOR_DELETION_FENCE_PRUNE_MAX_BATCHES,
    JanitorRemoteProtection, canonical_sweep_object_id, safe_sweep_key,
};
use crate::shared_metadata::ports::SharedJanitorLockPort;
use crate::shared_metadata::types::{LeaseToken, RemoteCallContext};
use crate::snapshot_ports::UploadedObjectDeletionOutcome;
use crate::{FormatInfo, JANITOR_DELETION_CLAIM_LEASE_SECS, MetaError, decode_format_info};

use super::keyspace::VolumeKeys;
use super::lua_library::{
    ArgList, FN_CLAIM_OBJECT_DELETIONS, FN_GC_CANDIDATE_PAGE, FN_JANITOR_PROTECTION,
    FN_PRUNE_DELETION_FENCES, FN_RETIRE_ABANDONED_UPLOADS, FN_SAVE_SWEEP_CHECKPOINT,
    FN_SETTLE_OBJECT_DELETIONS, exact, fcall, malformed, refusal, split, text_of,
};
use super::settings::{bytes_of, execute_fcall, query, read_hash};
use super::shared_adapter::RedisEventLogAdapter;

/// Bound on each synchronous Janitor call; the transport enforces its own deadlines.
const CALL_TIMEOUT: Duration = Duration::from_secs(60);
/// Janitor lock TTL and renewal cadence (policy defaults, `leases.rs`).
const LOCK_TTL: Duration = DEFAULT_JANITOR_LOCK_TTL;
const LOCK_RENEW: Duration = DEFAULT_JANITOR_LOCK_RENEW_INTERVAL;
/// Deletion claim lease in milliseconds, as the PostgreSQL claim uses it.
const DELETION_LEASE_TTL_MS: u64 = JANITOR_DELETION_CLAIM_LEASE_SECS as u64 * 1000;
/// Largest millisecond value the Lua numeric arguments accept (2^53 - 1).
const MAX_SAFE_MS: i64 = (1 << 53) - 1;
/// Hash field holding the single orphan-sweep checkpoint of a volume.
const SWEEP_FIELD: &str = "objects";
/// Checkpoint schema version written to and required from `gc:sweep`.
const SWEEP_SCHEMA_VERSION: u64 = 1;
/// Refusal text for a Janitor operation attempted without a live lock.
const LOCK_NOT_HELD: &str = "shared janitor lock is not held";

const OP_PROTECTION: &str = "janitor_protection";
const OP_CANDIDATES: &str = "gc_candidate_page";
const OP_CLAIM: &str = "claim_object_deletions";
const OP_SETTLE: &str = "settle_object_deletions";
const OP_PRUNE: &str = "prune_object_deletion_fences";
const OP_RETIRE: &str = "retire_abandoned_uploads";
const OP_SWEEP_SAVE: &str = "save_sweep_checkpoint";
const OP_SWEEP_LOAD: &str = "load_sweep_checkpoint";
const OP_VALIDATE: &str = "validate_protection";

/// Janitor lock lease with the local monotonic deadlines that bound its use.
///
/// `held_until` is `T_start + ttl - margin` and `renew_after` is `T_start + renew`,
/// where `T_start` is read before the request is sent (protocol §4.7.2).
#[derive(Debug, Clone)]
struct HeldLock {
    lease: LeaseToken,
    held_until: Instant,
    renew_after: Instant,
}

impl HeldLock {
    fn new(lease: LeaseToken, started: Instant) -> Self {
        Self {
            lease,
            held_until: started + LOCK_TTL.saturating_sub(LOCK_RENEW),
            renew_after: started + LOCK_RENEW,
        }
    }
}

/// Persisted form of [`JanitorSweepCheckpoint`] under `gc:sweep`.
#[derive(Debug, Serialize, Deserialize)]
struct StoredSweep {
    schema_version: u64,
    volume_uuid: String,
    endpoint: String,
    bucket: String,
    data_prefix: String,
    listing_strategy: String,
    after_key: Option<String>,
    pending_object_id: Option<u64>,
    pending_key: Option<String>,
}

/// Redis-backed [`JanitorRemoteBackend`] bound to one volume of a shared adapter.
pub struct RedisJanitorBackend {
    adapter: Arc<RedisEventLogAdapter>,
    volume_id: i64,
    keys: VolumeKeys,
    lock_owner: String,
    held: Option<HeldLock>,
}

impl std::fmt::Debug for RedisJanitorBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisJanitorBackend")
            .field("volume_id", &self.volume_id)
            .field("lock_held", &self.lock_is_held())
            .finish_non_exhaustive()
    }
}

impl RedisJanitorBackend {
    /// Binds a Janitor backend to `volume_id` of `adapter`. Opens no connection:
    /// the lock, schema, and protection checks run through the trait methods.
    ///
    /// # Errors
    ///
    /// Returns [`SharedMetadataError::Storage`] when `volume_id` is not positive.
    pub fn new(adapter: Arc<RedisEventLogAdapter>, volume_id: i64) -> SharedMetadataResult<Self> {
        let keys = adapter.volume_keys(volume_id)?;
        Ok(Self {
            adapter,
            volume_id,
            keys,
            lock_owner: lock_owner(),
            held: None,
        })
    }

    fn call_ctx() -> RemoteCallContext {
        RemoteCallContext::with_timeout(CALL_TIMEOUT, CancellationToken::new())
    }

    /// Returns the held lease, renewing it first when its renewal is due. A lost
    /// renewal drops the lease, and an expired local deadline refuses without I/O.
    fn live_lease(&mut self) -> Result<LeaseToken, JanitorMetadataError> {
        let Some(held) = self.held.clone() else {
            return Err(lock_not_held());
        };
        let now = Instant::now();
        if now >= held.held_until {
            self.held = None;
            return Err(lock_not_held());
        }
        if now < held.renew_after {
            return Ok(held.lease);
        }
        let adapter = Arc::clone(&self.adapter);
        let volume = self.volume_id;
        let lease = held.lease;
        let started = Instant::now();
        let renewed = run_shared(async move {
            let ctx = Self::call_ctx();
            adapter
                .renew_janitor_lock(volume, &lease, LOCK_TTL, &ctx)
                .await
        })?;
        match renewed {
            Some(lease) => {
                self.held = Some(HeldLock::new(lease.clone(), started));
                Ok(lease)
            }
            None => {
                self.held = None;
                Err(lock_not_held())
            }
        }
    }

    /// Runs one read-only `FCALL`/`QUERY` and returns the raw reply.
    fn read(&self, cmd: Cmd, operation: &'static str) -> Result<Value, JanitorMetadataError> {
        let adapter = Arc::clone(&self.adapter);
        run_shared(async move {
            let ctx = Self::call_ctx();
            query(adapter.transport(), &cmd, operation, &ctx).await
        })
    }

    /// Runs one mutating `FCALL` pipelined with `WAITAOF` and returns the reply.
    fn write(&self, cmd: Cmd, operation: &'static str) -> Result<Value, JanitorMetadataError> {
        let adapter = Arc::clone(&self.adapter);
        run_shared(async move {
            let ctx = Self::call_ctx();
            execute_fcall(adapter.transport(), &cmd, operation, &ctx).await
        })
    }

    fn protection_rows(
        &self,
        object_ids: &[u64],
    ) -> Result<Vec<(u64, String, Option<i64>)>, JanitorMetadataError> {
        let mut args = ArgList::default();
        args.number(object_ids.len());
        for object_id in object_ids {
            args.number(object_id);
        }
        let cmd = fcall(
            FN_JANITOR_PROTECTION,
            &self.keys.janitor_protection_keys(),
            args,
        );
        let reply = self.read(cmd, OP_PROTECTION)?;
        Ok(decode_protection_reply(reply)?)
    }
}

impl JanitorRemoteBackend for RedisJanitorBackend {
    fn try_acquire_global_janitor_lock(&mut self) -> Result<bool, JanitorMetadataError> {
        let started = Instant::now();
        let adapter = Arc::clone(&self.adapter);
        let (volume, owner) = (self.volume_id, self.lock_owner.clone());
        let grant = run_shared(async move {
            let ctx = Self::call_ctx();
            adapter
                .try_acquire_janitor_lock(volume, &owner, LOCK_TTL, &ctx)
                .await
        })?;
        self.held = grant.map(|lease| HeldLock::new(lease, started));
        Ok(self.held.is_some())
    }

    fn verify_payload_gc_schema(&mut self) -> Result<(), JanitorMetadataError> {
        let adapter = Arc::clone(&self.adapter);
        run_shared(async move {
            let ctx = Self::call_ctx();
            adapter.validate_layout_and_library(&ctx).await
        })
    }

    fn release_global_janitor_lock(&mut self) -> Result<(), JanitorMetadataError> {
        let Some(held) = self.held.take() else {
            return Ok(());
        };
        let adapter = Arc::clone(&self.adapter);
        let volume = self.volume_id;
        // A release that reports "not held" means the lease already lapsed; either way
        // this holder no longer owns the lock.
        run_shared(async move {
            let ctx = Self::call_ctx();
            adapter
                .release_janitor_lock(volume, &held.lease, &ctx)
                .await
        })
        .map(|_released| ())
    }

    fn lock_is_held(&self) -> bool {
        self.held
            .as_ref()
            .is_some_and(|held| Instant::now() < held.held_until)
    }

    fn validate_protection(
        &mut self,
        format_info: &FormatInfo,
        local_version: u64,
    ) -> Result<(), JanitorMetadataError> {
        self.live_lease()?;
        let adapter = Arc::clone(&self.adapter);
        let keys = self.keys.clone();
        let (meta, format) = run_shared(async move {
            let ctx = Self::call_ctx();
            let meta = read_hash(adapter.transport(), &keys.meta, OP_VALIDATE, &ctx).await?;
            let mut cmd = redis::cmd("GET");
            cmd.arg(&keys.format_info);
            let format = query(adapter.transport(), &cmd, OP_VALIDATE, &ctx).await?;
            Ok((meta, format))
        })?;
        let binding = |detail: &'static str| JanitorMetadataError::UnsafeToDelete(detail);
        let text = |name: &str| {
            meta.get(name.as_bytes())
                .and_then(|value| std::str::from_utf8(value).ok())
                .map(str::to_owned)
        };
        if text("state").as_deref() != Some("active") {
            return Err(binding("Redis volume is not active"));
        }
        let remote_version = text("version")
            .and_then(|value| value.parse::<u64>().ok())
            .ok_or_else(|| binding("Redis storage binding is incomplete"))?;
        let remote_format =
            bytes_of(&format).ok_or_else(|| binding("Redis storage binding is incomplete"))?;
        let remote = decode_format_info(&remote_format)
            .map_err(|_| binding("Redis storage binding is invalid"))?;
        if remote.uuid != format_info.uuid
            || remote.name != format_info.name
            || remote.endpoint != format_info.endpoint
            || remote.bucket != format_info.bucket
            || remote.data_prefix != format_info.data_prefix
        {
            return Err(binding(
                "Redis volume identity or storage binding does not match",
            ));
        }
        if local_version > remote_version {
            return Err(binding("local metadata is ahead of Redis"));
        }
        Ok(())
    }

    fn retire_abandoned_uploads(
        &mut self,
        marked: &[(u64, i64)],
        dry_run: bool,
    ) -> Result<u64, JanitorMetadataError> {
        let lease = self.live_lease()?;
        let caps = maintain_caps();
        let mut retired = 0_u64;
        for chunk in marked.chunks(MAX_JANITOR_ELIGIBILITY_BATCH) {
            let cmd = retire_abandoned_uploads_cmd(&self.keys, &lease, dry_run, &caps, chunk);
            // A dry run writes nothing, so it does not need the replicated write path.
            let reply = if dry_run {
                self.read(cmd, OP_RETIRE)?
            } else {
                self.write(cmd, OP_RETIRE)?
            };
            retired += decode_count_reply(reply, OP_RETIRE)?;
        }
        Ok(retired)
    }

    fn check_eligibility(
        &mut self,
        _format_info: &FormatInfo,
        _local_version: u64,
        object_ids: &[u64],
        eligible_before: i64,
    ) -> Result<JanitorRemoteProtection, JanitorMetadataError> {
        self.live_lease()?;
        let bound = eligible_bound_ms(eligible_before);
        let mut protection = JanitorRemoteProtection::default();
        for chunk in object_ids.chunks(MAX_JANITOR_ELIGIBILITY_BATCH) {
            for (object_id, flags, score_ms) in self.protection_rows(chunk)? {
                if flags.contains('r') || flags.contains('a') {
                    protection.referenced.insert(object_id);
                }
                if flags.contains('p') {
                    protection.snapshot_pins.insert(object_id);
                }
                if let Some(score_ms) = score_ms {
                    protection
                        .gc_candidates
                        .insert(object_id, (score_ms.div_euclid(1000), score_ms <= bound));
                }
            }
        }
        Ok(protection)
    }

    fn claim_object_deletions(
        &mut self,
        object_ids: &[u64],
        owner: &str,
    ) -> Result<HashMap<u64, i64>, JanitorMetadataError> {
        let lease = self.live_lease()?;
        let caps = maintain_caps();
        let mut claimed = HashMap::new();
        for chunk in object_ids.chunks(MAX_JANITOR_ELIGIBILITY_BATCH) {
            let mut args = ArgList::default();
            args.text(&lease.owner)
                .number(lease.fencing_token)
                .text(owner)
                .number(DELETION_LEASE_TTL_MS)
                .number(chunk.len());
            for object_id in chunk {
                args.number(object_id);
            }
            push_caps(&mut args, &caps);
            let cmd = fcall(
                FN_CLAIM_OBJECT_DELETIONS,
                &self.keys.claim_object_deletions_keys(),
                args,
            );
            // The reply of an unsent or unknown claim is never retried: a claim
            // whose reply was lost keeps its lease until the lease expires.
            let reply = self.write(cmd, OP_CLAIM)?;
            claimed.extend(decode_claim_reply(reply)?);
        }
        Ok(claimed)
    }

    fn settle_object_deletions(
        &mut self,
        settlements: &[JanitorDeletionSettlement],
        owner: &str,
    ) -> Result<HashSet<u64>, JanitorMetadataError> {
        // Like PostgreSQL settle_object_deletions, settlement requires the held Janitor lock.
        self.live_lease()?;
        let mut settled = HashSet::new();
        for chunk in settlements.chunks(MAX_JANITOR_ELIGIBILITY_BATCH) {
            let mut args = ArgList::default();
            args.text(owner).number(chunk.len());
            for settlement in chunk {
                let (kind, fence) = settlement_wire(settlement)?;
                args.text(kind).number(settlement.object_id()).number(fence);
            }
            let cmd = fcall(
                FN_SETTLE_OBJECT_DELETIONS,
                &self.keys.settle_object_deletions_keys(),
                args,
            );
            let reply = self.write(cmd, OP_SETTLE)?;
            settled.extend(decode_ids_reply(reply, OP_SETTLE)?);
        }
        Ok(settled)
    }

    fn gc_candidate_page(
        &mut self,
        after: Option<(i64, u64)>,
        limit: usize,
        eligible_before: i64,
        // Redis enqueues every delete_pending transition when it happens (claim,
        // retirement, reconcile settlement), so there is no legacy backlog to backfill.
        _backfill: bool,
    ) -> Result<Vec<(u64, i64)>, JanitorMetadataError> {
        self.live_lease()?;
        let limit = limit.min(MAX_JANITOR_ELIGIBILITY_BATCH);
        if limit == 0 {
            return Ok(Vec::new());
        }
        let (has_after, after_ms, after_oid) = match after {
            Some((micros, object_id)) => {
                let after_ms = u64::try_from(micros.div_euclid(1000)).map_err(|_| {
                    JanitorMetadataError::UnsafeToDelete("janitor candidate cursor is invalid")
                })?;
                (1_u8, after_ms, object_id.to_string())
            }
            None => (0, 0, "0".to_owned()),
        };
        let mut args = ArgList::default();
        args.number(has_after)
            .number(after_ms)
            .text(&after_oid)
            .number(limit)
            .number(eligible_bound_ms(eligible_before));
        let cmd = fcall(
            FN_GC_CANDIDATE_PAGE,
            &self.keys.gc_candidate_page_keys(),
            args,
        );
        let reply = self.read(cmd, OP_CANDIDATES)?;
        Ok(decode_pairs_reply(reply, OP_CANDIDATES)?
            .into_iter()
            .map(|(object_id, score_ms)| (object_id, score_ms.saturating_mul(1000)))
            .collect())
    }

    fn prune_object_deletion_fences(&mut self) -> Result<u64, JanitorMetadataError> {
        let lease = self.live_lease()?;
        let caps = maintain_caps();
        let mut pruned_total = 0_u64;
        for _ in 0..JANITOR_DELETION_FENCE_PRUNE_MAX_BATCHES {
            let mut args = ArgList::default();
            args.text(&lease.owner).number(lease.fencing_token);
            push_caps(&mut args, &caps);
            let cmd = fcall(
                FN_PRUNE_DELETION_FENCES,
                &self.keys.prune_deletion_fences_keys(),
                args,
            );
            let (pruned, inspected) = decode_prune_reply(self.write(cmd, OP_PRUNE)?)?;
            pruned_total += pruned;
            if inspected < JANITOR_DELETION_FENCE_PRUNE_BATCH_ROWS as u64 {
                break;
            }
        }
        Ok(pruned_total)
    }

    fn load_sweep_checkpoint(
        &mut self,
        scope: JanitorSweepScope<'_>,
        persist_initial: bool,
    ) -> Result<JanitorSweepCheckpoint, JanitorMetadataError> {
        self.live_lease()?;
        let mut cmd = redis::cmd("HGET");
        cmd.arg(&self.keys.gc_sweep).arg(SWEEP_FIELD);
        let stored = bytes_of(&self.read(cmd, OP_SWEEP_LOAD)?);
        if let Some(bytes) = stored {
            let stored: StoredSweep = serde_json::from_slice(&bytes).map_err(|_| {
                JanitorMetadataError::UnsafeToDelete(
                    "janitor sweep checkpoint schema is unsupported",
                )
            })?;
            if stored.schema_version == SWEEP_SCHEMA_VERSION && scope_matches(&stored, &scope) {
                let checkpoint = JanitorSweepCheckpoint {
                    after_key: stored.after_key,
                    pending_object_id: stored.pending_object_id,
                    pending_key: stored.pending_key,
                };
                validate_sweep_checkpoint(&scope, &checkpoint)?;
                return Ok(checkpoint);
            }
        }
        // No record, or one saved for another storage scope: the sweep starts over.
        let checkpoint = JanitorSweepCheckpoint::default();
        if persist_initial {
            self.save_sweep_checkpoint(scope, &checkpoint)?;
        }
        Ok(checkpoint)
    }

    fn save_sweep_checkpoint(
        &mut self,
        scope: JanitorSweepScope<'_>,
        checkpoint: &JanitorSweepCheckpoint,
    ) -> Result<(), JanitorMetadataError> {
        validate_sweep_checkpoint(&scope, checkpoint)?;
        let lease = self.live_lease()?;
        let json = serde_json::to_string(&StoredSweep {
            schema_version: SWEEP_SCHEMA_VERSION,
            volume_uuid: scope.volume_uuid.to_owned(),
            endpoint: scope.endpoint.to_owned(),
            bucket: scope.bucket.to_owned(),
            data_prefix: scope.data_prefix.to_owned(),
            listing_strategy: scope.listing_strategy.to_owned(),
            after_key: checkpoint.after_key.clone(),
            pending_object_id: checkpoint.pending_object_id,
            pending_key: checkpoint.pending_key.clone(),
        })
        .map_err(|_| JanitorMetadataError::UnsafeToDelete("janitor sweep checkpoint is invalid"))?;
        let caps = maintain_caps();
        let mut args = ArgList::default();
        args.text(&lease.owner).number(lease.fencing_token);
        push_caps(&mut args, &caps);
        args.text(&json);
        let cmd = fcall(
            FN_SAVE_SWEEP_CHECKPOINT,
            &self.keys.save_sweep_checkpoint_keys(),
            args,
        );
        self.write(cmd, OP_SWEEP_SAVE)?;
        Ok(())
    }
}

impl From<SharedMetadataError> for JanitorMetadataError {
    /// Maps a shared-metadata failure. A lost Janitor lease becomes the
    /// "not held" refusal, a protocol refusal keeps its typed reason, and any other
    /// failure is an unavailable backend with a redacted message.
    fn from(error: SharedMetadataError) -> Self {
        match error {
            SharedMetadataError::LeaseLost {
                lease_kind: "janitor_lock",
                ..
            } => lock_not_held(),
            other => match other.into_meta_error() {
                MetaError::VolumeProtocolRejected(reason) => Self::Policy(reason),
                other => Self::BackendUnavailable(other.to_string()),
            },
        }
    }
}

fn lock_not_held() -> JanitorMetadataError {
    JanitorMetadataError::UnsafeToDelete(LOCK_NOT_HELD)
}

/// Janitor lock owner: one per backend, bounded and unique per process run.
fn lock_owner() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("studiofs-janitor:{}:{nanos}", std::process::id())
}

/// Millisecond bound for `eligible_before` seconds, clamped to the Lua range.
fn eligible_bound_ms(eligible_before: i64) -> i64 {
    eligible_before.saturating_mul(1000).clamp(0, MAX_SAFE_MS)
}

/// Maintenance capabilities of this binary, as the PostgreSQL fence checks them.
fn maintain_caps() -> Vec<String> {
    ClientCapabilities::current()
        .maintain
        .into_iter()
        .map(str::to_owned)
        .collect()
}

fn push_caps(args: &mut ArgList, caps: &[String]) {
    args.number(caps.len());
    for cap in caps {
        args.text(cap);
    }
}

/// Builds `FCALL sfs_retire_abandoned_uploads` for one batch of
/// `(object_id, deleted_at_secs)` pairs under the janitor `lease`.
fn retire_abandoned_uploads_cmd(
    keys: &VolumeKeys,
    lease: &LeaseToken,
    dry_run: bool,
    caps: &[String],
    marked: &[(u64, i64)],
) -> Cmd {
    let mut args = ArgList::default();
    args.text(&lease.owner)
        .number(lease.fencing_token)
        .number(u8::from(dry_run));
    push_caps(&mut args, caps);
    args.number(marked.len());
    for (object_id, deleted_at_secs) in marked {
        args.number(object_id).number((*deleted_at_secs).max(0));
    }
    fcall(
        FN_RETIRE_ABANDONED_UPLOADS,
        &keys.retire_abandoned_uploads_keys(),
        args,
    )
}

/// Deletion time the mount sends for a retired upload: `u32::MAX` seconds (2106)
/// makes the script enqueue it at the server's own clock, as PostgreSQL's NULL does.
const MOUNT_RETIRE_DELETED_AT_SECS: i64 = u32::MAX as i64;

impl RedisEventLogAdapter {
    /// Mounted counterpart of the CLI Janitor's abandoned upload retirement.
    ///
    /// Like the PostgreSQL mount, it retires only `uploaded` objects: an
    /// `uploading` object may still have a PUT in flight in this process, and
    /// `sfs_frag_upload_begin` refuses an `uploaded` object, so one read as
    /// `uploaded` here can never be `uploading` when the script runs. The script
    /// re-checks the janitor `lease`, references, pins and upload leases.
    ///
    /// # Errors
    ///
    /// Returns the mapped refusal (for example a lost janitor lease or a
    /// maintenance fence), a transport error, or `Integrity` for a malformed record.
    pub async fn retire_mounted_abandoned_uploads(
        &self,
        volume_id: i64,
        lease: &LeaseToken,
        object_ids: &[u64],
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<u64> {
        let keys = self.volume_keys(volume_id)?;
        let caps = maintain_caps();
        let mut retired = 0_u64;
        for chunk in object_ids.chunks(MAX_JANITOR_ELIGIBILITY_BATCH) {
            let mut states = redis::cmd("HMGET");
            states.arg(&keys.gc_uploads).arg(chunk);
            let Value::Array(docs) = query(self.transport(), &states, OP_RETIRE, ctx).await? else {
                return Err(SharedMetadataError::Integrity {
                    operation: OP_RETIRE,
                    detail: RedactedBackendMessage::new("HMGET gc:uploads reply is not an array"),
                });
            };
            let mut uploaded = Vec::with_capacity(chunk.len());
            for (object_id, doc) in chunk.iter().zip(docs) {
                let Some(raw) = bytes_of(&doc) else {
                    continue;
                };
                let state = serde_json::from_slice::<serde_json::Value>(&raw)
                    .ok()
                    .and_then(|doc| doc.get("state")?.as_str().map(str::to_owned))
                    .ok_or_else(|| SharedMetadataError::Integrity {
                        operation: OP_RETIRE,
                        detail: RedactedBackendMessage::new("gc:uploads record is malformed"),
                    })?;
                if state == "uploaded" {
                    uploaded.push((*object_id, MOUNT_RETIRE_DELETED_AT_SECS));
                }
            }
            if uploaded.is_empty() {
                continue;
            }
            let cmd = retire_abandoned_uploads_cmd(&keys, lease, false, &caps, &uploaded);
            let reply = execute_fcall(self.transport(), &cmd, OP_RETIRE, ctx).await?;
            retired += decode_count_reply(reply, OP_RETIRE)?;
        }
        Ok(retired)
    }
}

fn settlement_wire(
    settlement: &JanitorDeletionSettlement,
) -> Result<(&'static str, u64), JanitorMetadataError> {
    let fence = |token: i64| {
        u64::try_from(token).ok().filter(|token| *token >= 1).ok_or(
            JanitorMetadataError::UnsafeToDelete("janitor settlement fence is invalid"),
        )
    };
    Ok(match settlement {
        JanitorDeletionSettlement::Finished {
            fencing_token,
            outcome,
            ..
        } => match outcome {
            UploadedObjectDeletionOutcome::Deleted => ("deleted", fence(*fencing_token)?),
            UploadedObjectDeletionOutcome::Retryable => ("retry", fence(*fencing_token)?),
        },
        JanitorDeletionSettlement::Released { fencing_token, .. } => {
            ("released", fence(*fencing_token)?)
        }
        JanitorDeletionSettlement::Deferred { .. } => ("deferred", 0),
    })
}

/// Runs one shared-metadata future on a scoped thread with its own current-thread
/// runtime, so the synchronous trait never nests a runtime in the caller's.
fn run_shared<T: Send>(
    future: impl Future<Output = SharedMetadataResult<T>> + Send,
) -> Result<T, JanitorMetadataError> {
    std::thread::scope(|scope| {
        scope
            .spawn(move || -> Result<T, JanitorMetadataError> {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|error| {
                        JanitorMetadataError::BackendUnavailable(format!(
                            "janitor runtime: {error}"
                        ))
                    })?;
                Ok(runtime.block_on(future)?)
            })
            .join()
            .unwrap_or_else(|_| {
                Err(JanitorMetadataError::BackendUnavailable(
                    "janitor worker panicked".to_owned(),
                ))
            })
    })
}

fn scope_matches(stored: &StoredSweep, scope: &JanitorSweepScope<'_>) -> bool {
    stored.volume_uuid == scope.volume_uuid
        && stored.endpoint == scope.endpoint
        && stored.bucket == scope.bucket
        && stored.data_prefix == scope.data_prefix
        && stored.listing_strategy == scope.listing_strategy
}

/// Rejects a scan position that is not a safe key under the scope's prefix or whose
/// pending object does not match its pending key (as the PostgreSQL checkpoint).
fn validate_sweep_checkpoint(
    scope: &JanitorSweepScope<'_>,
    checkpoint: &JanitorSweepCheckpoint,
) -> Result<(), JanitorMetadataError> {
    let prefix = scope.data_prefix;
    let after_key = checkpoint.after_key.as_deref();
    let pending_key = checkpoint.pending_key.as_deref();
    let valid = checkpoint.pending_object_id.is_some() == pending_key.is_some()
        && (pending_key.is_none() || after_key.is_some())
        && after_key.is_none_or(|key| {
            safe_sweep_key(prefix, key) && pending_key.is_none_or(|pending| key >= pending)
        })
        && pending_key.is_none_or(|key| {
            safe_sweep_key(prefix, key)
                && canonical_sweep_object_id(prefix, key) == checkpoint.pending_object_id
        });
    if valid {
        Ok(())
    } else {
        Err(JanitorMetadataError::UnsafeToDelete(
            "janitor sweep checkpoint position is invalid",
        ))
    }
}

fn ok_fields(value: Value, operation: &'static str) -> SharedMetadataResult<Vec<Value>> {
    let (tag, fields) = split(value, operation)?;
    match tag.as_str() {
        "ok" => Ok(fields),
        "err" => Err(refusal(operation, &fields)),
        _ => Err(malformed(operation, "unknown reply tag")),
    }
}

fn parse_field<T: FromStr>(
    fields: &[Value],
    index: usize,
    operation: &'static str,
) -> SharedMetadataResult<T> {
    fields
        .get(index)
        .and_then(text_of)
        .and_then(|text| text.parse::<T>().ok())
        .ok_or_else(|| malformed(operation, "reply field is not a valid number"))
}

/// Decodes `{"ok", n, (a, b) x n}` into typed pairs.
fn decode_pairs_fields<A: FromStr, B: FromStr>(
    value: Value,
    operation: &'static str,
) -> SharedMetadataResult<Vec<(A, B)>> {
    let fields = ok_fields(value, operation)?;
    let count: usize = parse_field(&fields, 0, operation)?;
    let expected = count
        .checked_mul(2)
        .and_then(|n| n.checked_add(1))
        .ok_or_else(|| malformed(operation, "reply count is out of range"))?;
    exact(&fields, expected, operation)?;
    (0..count)
        .map(|i| {
            Ok((
                parse_field(&fields, 1 + 2 * i, operation)?,
                parse_field(&fields, 2 + 2 * i, operation)?,
            ))
        })
        .collect()
}

/// Decodes a claim reply; a granted claim always carries a positive fence, so a
/// non-positive one is refused before any claimed map reaches the Janitor.
fn decode_claim_reply(value: Value) -> SharedMetadataResult<Vec<(u64, i64)>> {
    let pairs = decode_pairs_reply(value, OP_CLAIM)?;
    if pairs.iter().any(|(_, fence)| *fence <= 0) {
        return Err(malformed(
            OP_CLAIM,
            "claimed deletion fence is not positive",
        ));
    }
    Ok(pairs)
}

fn decode_pairs_reply(
    value: Value,
    operation: &'static str,
) -> SharedMetadataResult<Vec<(u64, i64)>> {
    decode_pairs_fields(value, operation)
}

fn decode_ids_reply(value: Value, operation: &'static str) -> SharedMetadataResult<Vec<u64>> {
    let fields = ok_fields(value, operation)?;
    let count: usize = parse_field(&fields, 0, operation)?;
    exact(&fields, count + 1, operation)?;
    (0..count)
        .map(|i| parse_field(&fields, 1 + i, operation))
        .collect()
}

fn decode_count_reply(value: Value, operation: &'static str) -> SharedMetadataResult<u64> {
    let fields = ok_fields(value, operation)?;
    exact(&fields, 1, operation)?;
    parse_field(&fields, 0, operation)
}

fn decode_prune_reply(value: Value) -> SharedMetadataResult<(u64, u64)> {
    let fields = ok_fields(value, OP_PRUNE)?;
    exact(&fields, 2, OP_PRUNE)?;
    Ok((
        parse_field(&fields, 0, OP_PRUNE)?,
        parse_field(&fields, 1, OP_PRUNE)?,
    ))
}

/// Decodes the protection rows: `{"ok", n, (oid, flags, score_ms or "") x n}`.
fn decode_protection_reply(value: Value) -> SharedMetadataResult<Vec<(u64, String, Option<i64>)>> {
    let fields = ok_fields(value, OP_PROTECTION)?;
    let count: usize = parse_field(&fields, 0, OP_PROTECTION)?;
    exact(&fields, 1 + 3 * count, OP_PROTECTION)?;
    (0..count)
        .map(|i| {
            let base = 1 + 3 * i;
            let object_id = parse_field(&fields, base, OP_PROTECTION)?;
            let flags = fields
                .get(base + 1)
                .and_then(text_of)
                .ok_or_else(|| malformed(OP_PROTECTION, "protection flags are not text"))?;
            let score = match fields.get(base + 2).and_then(text_of) {
                Some(text) if text.is_empty() => None,
                Some(text) => Some(
                    text.parse::<i64>()
                        .map_err(|_| malformed(OP_PROTECTION, "candidate score is invalid"))?,
                ),
                None => return Err(malformed(OP_PROTECTION, "candidate score is not text")),
            };
            Ok((object_id, flags, score))
        })
        .collect()
}

#[cfg(test)]
mod tests;
