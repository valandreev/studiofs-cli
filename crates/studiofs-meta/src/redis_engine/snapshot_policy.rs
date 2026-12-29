//! Redis Snapshot v2 automatic policies: generation CAS, evaluator lease, and the
//! idempotent slot map.
//!
//! The slot decision is the shared Rust policy module's (`latest_due_slot`,
//! `next_snapshot_policy_wake`), not a Redis copy of it. The Rust side loads the
//! policy, decides the slot, and then calls `sfs_snap_policy_evaluate`, which checks
//! the generation and the evaluator lease before it captures or records anything.
//! A slot already present in `snap:policy:slots` is followed, never re-captured, so
//! a retried evaluation is idempotent.

use std::time::Duration;

use jiff::{Timestamp, civil::Time};
use redis::{Cmd, Value};

use crate::shared_metadata::error::SharedMetadataResult;
use crate::shared_metadata::lifecycle::snapshot_policy::{
    next_snapshot_policy_poll, next_snapshot_policy_wake, parse_snapshot_policy_record,
    validate_snapshot_policy_retention_secs,
};
use crate::shared_metadata::types::RemoteCallContext;
use crate::snapshot::{
    SnapshotDailyPolicy, SnapshotId, SnapshotPolicyEvaluation, SnapshotPolicyEvaluatorLease,
    SnapshotPolicyRecord, SnapshotPolicySlot, SnapshotVolumeContext,
};
use crate::snapshot_ports::{
    SnapshotPolicyEvaluatorId, SnapshotPolicyStore, SnapshotPortError, SnapshotPortFuture,
};

use super::keyspace::VolumeKeys;
use super::lua_library::{ArgList, exact, fcall, malformed};
use super::snapshot_leases::{
    int_field, lease_reply, lease_ttl_ms, port_error, read_lease, refused, text_field,
    utc_from_millis, write_lease,
};
use super::snapshots::backend::{RedisSnapshotBackend, call_context};
use super::snapshots::{SnapOutcome, server_time_ms};

const FN_POLICY_LOAD: &str = "sfs_snap_policy_load";
const FN_POLICY_CANCEL: &str = "sfs_snap_policy_cancel";
const FN_EVAL_CLAIM: &str = "sfs_snap_policy_claim";
const FN_EVAL_RENEW: &str = "sfs_snap_policy_renew";
const FN_EVAL_RELEASE: &str = "sfs_snap_policy_release";

/// Snapshot identity candidates tried per evaluated slot before giving up.
const SNAPSHOT_ID_ATTEMPTS: u64 = 8;

const OP_SET: &str = "set_snapshot_policy";
const OP_LOAD: &str = "load_snapshot_policy";
const OP_CANCEL: &str = "cancel_snapshot_policy";
const OP_EVAL_CLAIM: &str = "claim_snapshot_policy_evaluator";
const OP_EVAL_RENEW: &str = "renew_snapshot_policy_evaluator";
const OP_EVAL_RELEASE: &str = "release_snapshot_policy_evaluator";
const OP_EVALUATE: &str = "evaluate_snapshot_policy_slot";

/// Wire format of the stored daily time, matching the Lua `HH:MM:SS` check.
const DAILY_AT_FORMAT: &str = "%H:%M:%S";

// The installed library is checksum-pinned by 0.2.8. Reuse its validators
// and capture plan in an EVAL chunk without installing any new functions.
// Only set and snapshot admission pay this cost, never the idle poll.
pub(super) fn policy_script(keys: &[&str]) -> Cmd {
    static SCRIPT: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        // Select complete definitions from the frozen v1 source. Lua 5.1
        // caps local variables per chunk, so omit unrelated operations.
        let mut script = String::new();
        for (start, end) in [
            ("local COUNTER_LIMIT =", "local function dup_reply("),
            ("local BASELINE_ENCODING =", "local function index_refs("),
            (
                "local FENCED_LEASE_MAX_TTL_MS =",
                "local function fenced_lease_grant(",
            ),
            ("local function snap_id(", "local function snap_queue_drop("),
            (
                "local function snap_capture_plan(",
                "local function snap_claim_validate(",
            ),
            (
                "local function snap_policy_set_validate(",
                "local function snap_policy_load_validate(",
            ),
            (
                "local function snap_policy_evaluate_validate(",
                "redis.register_function{",
            ),
        ] {
            if start == "local function snap_capture_plan(" {
                // Reuse just the bounded read branch. No mutation or credential
                // operations from the private stream script enter this chunk.
                script.push_str("local function read_stream(KEYS, ARGV)\n");
                script.push_str(
                    include_str!("lua/byos_v1.lua")
                        .split_once("if #ARGV < 5")
                        .expect("v1 read branch")
                        .0,
                );
                script.push_str("end\n");
                script.push_str(include_str!("lua/snapshot_roots.lua"));
            }
            let source = super::lua_library::STUDIOFS_META_V1_SOURCE;
            let section = &source[source.find(start).expect("v1 policy dependency")..];
            script.push_str(section.split_once(end).expect("v1 policy section end").0);
        }
        script.push_str(include_str!("lua/snapshot_activation.lua"));
        script
    });
    let mut cmd = redis::cmd("EVAL");
    cmd.arg(SCRIPT.as_str()).arg(keys.len()).arg(keys);
    cmd
}

/// Atomically set a policy and confirm its new generation using server time.
#[must_use]
pub fn policy_set_cmd(
    keys: [&str; 2],
    expected: &str,
    daily_at: &str,
    timezone: &str,
    retention_secs: u64,
) -> Cmd {
    let mut cmd = policy_script(&keys);
    let mut clock = String::new();
    if cfg!(debug_assertions)
        && let Some(now) = test_policy_time()
    {
        clock = slot_millis(now);
    }
    cmd.arg(expected)
        .arg(daily_at)
        .arg(timezone)
        .arg(retention_secs)
        .arg(clock);
    cmd
}

fn test_policy_time() -> Option<Timestamp> {
    let path = std::env::var_os("STUDIOFS_SNAPSHOT_TEST_CLOCK")?;
    std::fs::read_to_string(path).ok()?.trim().parse().ok()
}

/// Builds the read-only `FCALL sfs_snap_policy_load` (2 keys).
#[must_use]
pub fn policy_load_cmd(keys: [&str; 2]) -> Cmd {
    fcall(FN_POLICY_LOAD, &keys, ArgList::default())
}

/// Builds `FCALL sfs_snap_policy_cancel` (2 keys): expected generation.
#[must_use]
pub fn policy_cancel_cmd(keys: [&str; 2], expected_generation: i64) -> Cmd {
    let mut args = ArgList::default();
    args.number(expected_generation);
    fcall(FN_POLICY_CANCEL, &keys, args)
}

/// Builds `FCALL sfs_snap_policy_claim` (2 keys): owner and ttl.
#[must_use]
pub fn evaluator_claim_cmd(keys: [&str; 2], owner: &str, ttl_ms: u64) -> Cmd {
    let mut args = ArgList::default();
    args.text(owner).number(ttl_ms);
    fcall(FN_EVAL_CLAIM, &keys, args)
}

/// Builds `FCALL sfs_snap_policy_renew` (2 keys): owner, token, and ttl.
#[must_use]
pub fn evaluator_renew_cmd(keys: [&str; 2], owner: &str, token: i64, ttl_ms: u64) -> Cmd {
    let mut args = ArgList::default();
    args.text(owner).number(token).number(ttl_ms);
    fcall(FN_EVAL_RENEW, &keys, args)
}

/// Builds `FCALL sfs_snap_policy_release` (2 keys): owner and token.
#[must_use]
pub fn evaluator_release_cmd(keys: [&str; 2], owner: &str, token: i64) -> Cmd {
    let mut args = ArgList::default();
    args.text(owner).number(token);
    fcall(FN_EVAL_RELEASE, &keys, args)
}

/// One evaluation write: the evaluator identity, the generation the slot was decided
/// against, and the slot's key, kind, due instant, candidate id, and retention.
pub struct EvaluateRequest<'a> {
    /// Evaluator identity that must hold the lease.
    pub owner: &'a str,
    /// Evaluator fencing token.
    pub token: i64,
    /// Policy generation the slot was decided against.
    pub generation: i64,
    /// Slot map field `<generation>:<local_date>:<daily_at>`.
    pub slot_field: &'a str,
    /// `due` or `skipped`.
    pub kind: &'a str,
    /// Due instant in milliseconds; empty for a skipped slot.
    pub due_ms: &'a str,
    /// Candidate snapshot id; empty for a skipped slot.
    pub candidate: &'a str,
    /// Finite retention in seconds.
    pub retention_secs: u64,
}

/// Builds a fenced policy evaluation. Due slots also declare the stream key.
#[must_use]
pub fn evaluate_cmd(keys: [&str; 11], request: &EvaluateRequest<'_>) -> Cmd {
    let mut cmd = if request.kind == "due" {
        super::snapshots::roots::script(&keys)
    } else {
        policy_script(&keys)
    };
    cmd.arg(request.owner)
        .arg(request.token)
        .arg(request.generation)
        .arg(request.slot_field)
        .arg(request.kind)
        .arg(request.due_ms)
        .arg(request.candidate)
        .arg(request.retention_secs);
    cmd
}

/// Stored policy state read in one script: the active record and the latest
/// completed slot, used by the shared decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyState {
    /// The active policy, or `None` when disabled or never set.
    pub record: Option<SnapshotPolicyRecord>,
    /// Latest slot whose snapshot became Ready, when any.
    pub latest_completed: Option<Timestamp>,
}

/// Decodes a split `sfs_snap_policy_load` reply: `ok enabled generation daily_at timezone retention latest`.
fn policy_state(
    outcome: SnapOutcome<(String, Vec<Value>)>,
) -> SharedMetadataResult<SnapOutcome<PolicyState>> {
    Ok(match outcome {
        SnapOutcome::Refused(code) => SnapOutcome::Refused(code),
        SnapOutcome::Done((tag, fields)) if tag == "ok" => {
            exact(&fields, 6, OP_LOAD)?;
            // The load script emits "" for an absent flag; anything but "0"/"1" is corrupt.
            let enabled = text_field(&fields, 0, OP_LOAD)?;
            match enabled.as_str() {
                "1" => {}
                "" | "0" => {
                    return Ok(SnapOutcome::Done(PolicyState {
                        record: None,
                        latest_completed: None,
                    }));
                }
                _ => {
                    return Err(malformed(
                        OP_LOAD,
                        "stored policy enabled flag is malformed",
                    ));
                }
            }
            let generation = int_field(&fields, 1, OP_LOAD)?;
            let daily_at = Time::strptime(DAILY_AT_FORMAT, text_field(&fields, 2, OP_LOAD)?)
                .map_err(|_| malformed(OP_LOAD, "stored daily time is malformed"))?;
            let timezone = text_field(&fields, 3, OP_LOAD)?;
            let retention = int_field(&fields, 4, OP_LOAD)?;
            let record = parse_snapshot_policy_record(generation, daily_at, timezone, retention)
                .map_err(|_| malformed(OP_LOAD, "stored snapshot policy is malformed"))?;
            let latest_text = text_field(&fields, 5, OP_LOAD)?;
            let latest_completed = if latest_text.is_empty() {
                None
            } else {
                let millis = latest_text
                    .parse::<i64>()
                    .map_err(|_| malformed(OP_LOAD, "stored latest slot is malformed"))?;
                Some(
                    Timestamp::from_millisecond(millis)
                        .map_err(|_| malformed(OP_LOAD, "stored latest slot is out of range"))?,
                )
            };
            SnapOutcome::Done(PolicyState {
                record: Some(record),
                latest_completed,
            })
        }
        SnapOutcome::Done(_) => return Err(malformed(OP_LOAD, "unknown reply tag")),
    })
}

/// Maps an evaluator-lease refusal to its port error. A stale evaluator fence is
/// reported as `stale_evaluator_lease`, not the generic `stale_lease`.
fn evaluator_refused(operation: &'static str, code: &str) -> SnapshotPortError {
    match code {
        "FENCED_LEASE_NOT_HELD" => SnapshotPortError::permanent(
            "stale_evaluator_lease",
            "snapshot policy evaluator lease is no longer current",
        ),
        other => refused(operation, other),
    }
}

/// An evaluate refusal that means the policy was cancelled or replaced between the
/// load and evaluate scripts. PostgreSQL re-reads under FOR UPDATE and reports no
/// policy, so this is `NoPolicy` (the next poll reloads), not a permanent error.
fn vanished_policy(code: &str, poll: Timestamp) -> Option<SnapshotPolicyEvaluation> {
    matches!(code, "SNAP_POLICY_NONE" | "SNAP_POLICY_STALE")
        .then_some(SnapshotPolicyEvaluation::NoPolicy { next_wake_at: poll })
}

/// Checks the context names the volume this backend is bound to.
fn check_volume(
    backend: &RedisSnapshotBackend,
    context: &SnapshotVolumeContext,
) -> Result<(), SnapshotPortError> {
    if context.volume_id == backend.volume_id() {
        Ok(())
    } else {
        Err(SnapshotPortError::permanent(
            "volume_mismatch",
            "snapshot policy volume context does not match the backend",
        ))
    }
}

fn slot_millis(due_at: Timestamp) -> String {
    super::unix_millis(due_at).to_string()
}

/// The slot map field for one resolved local slot.
fn slot_field(
    generation: i64,
    local_date: jiff::civil::Date,
    policy: &SnapshotDailyPolicy,
) -> String {
    format!(
        "{generation}:{local_date}:{}",
        policy.daily_at().strftime(DAILY_AT_FORMAT)
    )
}

/// Retention in whole seconds, validated against the automatic-origin rule.
fn retention_secs(policy: &SnapshotDailyPolicy) -> Result<u64, SnapshotPortError> {
    let secs = validate_snapshot_policy_retention_secs(policy)?;
    u64::try_from(secs)
        .map_err(|_| SnapshotPortError::permanent("invalid_policy", "policy retention is invalid"))
}

async fn load_state(
    backend: &RedisSnapshotBackend,
    keys: &VolumeKeys,
    ctx: &RemoteCallContext,
) -> Result<PolicyState, SnapshotPortError> {
    let cmd = policy_load_cmd(keys.snapshot_policy_keys());
    let outcome = read_lease(backend.transport(), &cmd, OP_LOAD, ctx)
        .await
        .map_err(|e| port_error(OP_LOAD, e))?;
    match policy_state(outcome).map_err(|e| port_error(OP_LOAD, e))? {
        SnapOutcome::Refused(code) => Err(refused(OP_LOAD, &code)),
        SnapOutcome::Done(state) => Ok(state),
    }
}

/// Outcome of one `sfs_snap_policy_evaluate` call.
#[derive(Debug, Clone, PartialEq, Eq)]
enum EvaluateReply {
    Created,
    Followed,
    Skipped,
    AlreadySkipped,
}

fn decode_evaluate(value: Value) -> SharedMetadataResult<SnapOutcome<EvaluateReply>> {
    Ok(match lease_reply(value, OP_EVALUATE)? {
        SnapOutcome::Refused(code) => SnapOutcome::Refused(code),
        SnapOutcome::Done((tag, fields)) => match tag.as_str() {
            "created" => {
                exact(&fields, 1, OP_EVALUATE)?;
                SnapOutcome::Done(EvaluateReply::Created)
            }
            "followed" => {
                exact(&fields, 1, OP_EVALUATE)?;
                SnapOutcome::Done(EvaluateReply::Followed)
            }
            "skipped" => {
                exact(&fields, 0, OP_EVALUATE)?;
                SnapOutcome::Done(EvaluateReply::Skipped)
            }
            "none" => {
                exact(&fields, 0, OP_EVALUATE)?;
                SnapOutcome::Done(EvaluateReply::AlreadySkipped)
            }
            _ => return Err(malformed(OP_EVALUATE, "unknown reply tag")),
        },
    })
}

async fn evaluate_once(
    backend: &RedisSnapshotBackend,
    keys: &VolumeKeys,
    ctx: &RemoteCallContext,
    request: &EvaluateRequest<'_>,
) -> Result<SnapOutcome<EvaluateReply>, SnapshotPortError> {
    let cmd = evaluate_cmd(keys.snapshot_policy_evaluate_keys(), request);
    let value = super::snapshots::roots::execute(
        backend.transport(),
        keys,
        request.candidate,
        cmd,
        OP_EVALUATE,
        ctx,
    )
    .await
    .map_err(|e| port_error(OP_EVALUATE, e))?;
    decode_evaluate(value).map_err(|e| port_error(OP_EVALUATE, e))
}

async fn activation(
    backend: &RedisSnapshotBackend,
    generation: i64,
) -> Result<Option<Timestamp>, SnapshotPortError> {
    let keys = backend.keys().map_err(|e| port_error(OP_LOAD, e))?;
    let mut cmd = redis::cmd("HMGET");
    cmd.arg(&keys.snap_policy)
        .arg("enabled")
        .arg("generation")
        .arg("activation_generation")
        .arg("activation_ms");
    let value = super::settings::query(backend.transport(), &cmd, OP_LOAD, &call_context())
        .await
        .map_err(|e| port_error(OP_LOAD, e))?;
    let (enabled, current, confirmed, cutoff): (
        Option<String>,
        Option<i64>,
        Option<i64>,
        Option<i64>,
    ) = redis::from_redis_value(value)
        .map_err(|_| SnapshotPortError::from_backend(OP_LOAD, "invalid policy activation"))?;
    if enabled.as_deref() != Some("1") || current != Some(generation) || confirmed != current {
        return Ok(None);
    }
    Ok(cutoff
        .filter(|ms| *ms >= 0)
        .and_then(|ms| Timestamp::from_millisecond(ms).ok()))
}

impl SnapshotPolicyStore for RedisSnapshotBackend {
    fn set_policy<'a>(
        &'a self,
        policy: &'a SnapshotDailyPolicy,
        expected_generation: Option<i64>,
    ) -> SnapshotPortFuture<'a, SnapshotPolicyRecord> {
        Box::pin(async move {
            let retention = retention_secs(policy)?;
            let keys = self.keys().map_err(|e| port_error(OP_SET, e))?;
            let ctx = call_context();
            let expected = expected_generation
                .map(|g| g.to_string())
                .unwrap_or_default();
            let daily_at = policy.daily_at().strftime(DAILY_AT_FORMAT).to_string();
            let cmd = policy_set_cmd(
                keys.snapshot_policy_keys(),
                &expected,
                &daily_at,
                policy.timezone(),
                retention,
            );
            let fields = match write_lease(self.transport(), &cmd, OP_SET, &ctx)
                .await
                .map_err(|e| port_error(OP_SET, e))?
            {
                SnapOutcome::Refused(code) => return Err(refused(OP_SET, &code)),
                SnapOutcome::Done((tag, fields)) if tag == "ok" => fields,
                SnapOutcome::Done(_) => {
                    return Err(SnapshotPortError::from_backend(OP_SET, "unknown reply tag"));
                }
            };
            exact(&fields, 1, OP_SET).map_err(|e| port_error(OP_SET, e))?;
            let generation = int_field(&fields, 0, OP_SET).map_err(|e| port_error(OP_SET, e))?;
            Ok(SnapshotPolicyRecord {
                generation,
                policy: policy.clone(),
            })
        })
    }

    fn load_policy<'a>(&'a self) -> SnapshotPortFuture<'a, Option<SnapshotPolicyRecord>> {
        Box::pin(async move {
            let keys = self.keys().map_err(|e| port_error(OP_LOAD, e))?;
            let ctx = call_context();
            Ok(load_state(self, &keys, &ctx).await?.record)
        })
    }

    fn policy_is_confirmed(&self, generation: i64) -> SnapshotPortFuture<'_, bool> {
        Box::pin(async move { Ok(activation(self, generation).await?.is_some()) })
    }

    fn cancel_policy<'a>(&'a self, expected_generation: i64) -> SnapshotPortFuture<'a, ()> {
        Box::pin(async move {
            let keys = self.keys().map_err(|e| port_error(OP_CANCEL, e))?;
            let ctx = call_context();
            let cmd = policy_cancel_cmd(keys.snapshot_policy_keys(), expected_generation);
            match write_lease(self.transport(), &cmd, OP_CANCEL, &ctx)
                .await
                .map_err(|e| port_error(OP_CANCEL, e))?
            {
                SnapOutcome::Refused(code) => Err(refused(OP_CANCEL, &code)),
                SnapOutcome::Done((tag, _)) if tag == "ok" => Ok(()),
                SnapOutcome::Done(_) => Err(SnapshotPortError::from_backend(
                    OP_CANCEL,
                    "unknown reply tag",
                )),
            }
        })
    }

    fn claim_evaluator_lease<'a>(
        &'a self,
        context: &'a SnapshotVolumeContext,
        owner: &'a SnapshotPolicyEvaluatorId,
        lease_for: Duration,
    ) -> SnapshotPortFuture<'a, SnapshotPolicyEvaluatorLease> {
        Box::pin(async move {
            check_volume(self, context)?;
            let ttl = lease_ttl_ms(lease_for, OP_EVAL_CLAIM)?;
            let keys = self.keys().map_err(|e| port_error(OP_EVAL_CLAIM, e))?;
            let ctx = call_context();
            let cmd = evaluator_claim_cmd(keys.snapshot_policy_keys(), owner.as_str(), ttl);
            let fields = match write_lease(self.transport(), &cmd, OP_EVAL_CLAIM, &ctx)
                .await
                .map_err(|e| port_error(OP_EVAL_CLAIM, e))?
            {
                SnapOutcome::Refused(code) => return Err(evaluator_refused(OP_EVAL_CLAIM, &code)),
                SnapOutcome::Done((tag, fields)) if tag == "ok" => fields,
                SnapOutcome::Done(_) => {
                    return Err(SnapshotPortError::from_backend(
                        OP_EVAL_CLAIM,
                        "unknown reply tag",
                    ));
                }
            };
            exact(&fields, 2, OP_EVAL_CLAIM).map_err(|e| port_error(OP_EVAL_CLAIM, e))?;
            let token =
                int_field(&fields, 0, OP_EVAL_CLAIM).map_err(|e| port_error(OP_EVAL_CLAIM, e))?;
            let expires =
                int_field(&fields, 1, OP_EVAL_CLAIM).map_err(|e| port_error(OP_EVAL_CLAIM, e))?;
            Ok(SnapshotPolicyEvaluatorLease {
                owner: owner.as_str().to_owned(),
                expires_at: utc_from_millis(expires, OP_EVAL_CLAIM)?,
                fencing_token: token,
            })
        })
    }

    fn renew_evaluator_lease<'a>(
        &'a self,
        lease: &'a SnapshotPolicyEvaluatorLease,
        lease_for: Duration,
    ) -> SnapshotPortFuture<'a, SnapshotPolicyEvaluatorLease> {
        Box::pin(async move {
            let ttl = lease_ttl_ms(lease_for, OP_EVAL_RENEW)?;
            let keys = self.keys().map_err(|e| port_error(OP_EVAL_RENEW, e))?;
            let ctx = call_context();
            let cmd = evaluator_renew_cmd(
                keys.snapshot_policy_keys(),
                &lease.owner,
                lease.fencing_token,
                ttl,
            );
            let fields = match write_lease(self.transport(), &cmd, OP_EVAL_RENEW, &ctx)
                .await
                .map_err(|e| port_error(OP_EVAL_RENEW, e))?
            {
                SnapOutcome::Refused(code) => return Err(evaluator_refused(OP_EVAL_RENEW, &code)),
                SnapOutcome::Done((tag, fields)) if tag == "ok" => fields,
                SnapOutcome::Done(_) => {
                    return Err(SnapshotPortError::from_backend(
                        OP_EVAL_RENEW,
                        "unknown reply tag",
                    ));
                }
            };
            exact(&fields, 1, OP_EVAL_RENEW).map_err(|e| port_error(OP_EVAL_RENEW, e))?;
            let expires =
                int_field(&fields, 0, OP_EVAL_RENEW).map_err(|e| port_error(OP_EVAL_RENEW, e))?;
            let mut renewed = lease.clone();
            renewed.expires_at = utc_from_millis(expires, OP_EVAL_RENEW)?;
            Ok(renewed)
        })
    }

    fn evaluate_due_slot<'a>(
        &'a self,
        context: &'a SnapshotVolumeContext,
        lease: &'a SnapshotPolicyEvaluatorLease,
        now: Timestamp,
    ) -> SnapshotPortFuture<'a, SnapshotPolicyEvaluation> {
        Box::pin(async move {
            check_volume(self, context)?;
            let keys = self.keys().map_err(|e| port_error(OP_EVALUATE, e))?;
            let ctx = call_context();
            let state = load_state(self, &keys, &ctx).await?;
            let poll = next_snapshot_policy_poll(now);
            let Some(record) = state.record else {
                return Ok(SnapshotPolicyEvaluation::NoPolicy { next_wake_at: poll });
            };
            let Some(cutoff) = activation(self, record.generation).await? else {
                return Ok(SnapshotPolicyEvaluation::NoPolicy { next_wake_at: poll });
            };
            let floor = Some(cutoff).max(state.latest_completed);
            let Some(slot) = record.policy.latest_due_slot(now, floor) else {
                return Ok(SnapshotPolicyEvaluation::NoPolicy { next_wake_at: poll });
            };
            let retention = retention_secs(&record.policy)?;
            match slot {
                SnapshotPolicySlot::SkippedDstGap { local_date } => {
                    let next_wake_at = next_snapshot_policy_wake(&record.policy, local_date, now);
                    let field = slot_field(record.generation, local_date, &record.policy);
                    let request = EvaluateRequest {
                        owner: &lease.owner,
                        token: lease.fencing_token,
                        generation: record.generation,
                        slot_field: &field,
                        kind: "skipped",
                        due_ms: "",
                        candidate: "",
                        retention_secs: retention,
                    };
                    match evaluate_once(self, &keys, &ctx, &request).await? {
                        SnapOutcome::Refused(code) => match vanished_policy(&code, poll) {
                            Some(evaluation) => Ok(evaluation),
                            None => Err(evaluator_refused(OP_EVALUATE, &code)),
                        },
                        SnapOutcome::Done(EvaluateReply::Skipped) => {
                            Ok(SnapshotPolicyEvaluation::SkippedDstGap { next_wake_at })
                        }
                        SnapOutcome::Done(EvaluateReply::Followed) => {
                            Ok(SnapshotPolicyEvaluation::Followed { next_wake_at })
                        }
                        SnapOutcome::Done(EvaluateReply::AlreadySkipped) => {
                            Ok(SnapshotPolicyEvaluation::NoPolicy { next_wake_at })
                        }
                        SnapOutcome::Done(_) => Err(SnapshotPortError::from_backend(
                            OP_EVALUATE,
                            "skipped slot produced a capture",
                        )),
                    }
                }
                SnapshotPolicySlot::Due { local_date, due_at } => {
                    let field = slot_field(record.generation, local_date, &record.policy);
                    let due_ms = slot_millis(due_at);
                    let server_now = utc_from_millis(
                        server_time_ms(self.transport(), &ctx)
                            .await
                            .map_err(|e| port_error(OP_EVALUATE, e))?,
                        OP_EVALUATE,
                    )?;
                    for ordinal in 1..=SNAPSHOT_ID_ATTEMPTS {
                        let id = if ordinal == 1 {
                            SnapshotId::from_cut(&context.volume_name, server_now)
                        } else {
                            SnapshotId::with_collision_suffix(
                                &context.volume_name,
                                server_now,
                                ordinal,
                            )
                        }
                        .map_err(|_| {
                            SnapshotPortError::permanent(
                                "invalid_snapshot",
                                "snapshot identity is malformed",
                            )
                        })?;
                        let request = EvaluateRequest {
                            owner: &lease.owner,
                            token: lease.fencing_token,
                            generation: record.generation,
                            slot_field: &field,
                            kind: "due",
                            due_ms: &due_ms,
                            candidate: id.as_str(),
                            retention_secs: retention,
                        };
                        match evaluate_once(self, &keys, &ctx, &request).await? {
                            SnapOutcome::Refused(code) if code == "SNAPSHOT_ID_TAKEN" => continue,
                            SnapOutcome::Refused(code) => {
                                if let Some(evaluation) = vanished_policy(&code, poll) {
                                    return Ok(evaluation);
                                }
                                return Err(evaluator_refused(OP_EVALUATE, &code));
                            }
                            SnapOutcome::Done(EvaluateReply::Created) => {
                                return Ok(SnapshotPolicyEvaluation::Created {
                                    next_wake_at: poll,
                                });
                            }
                            // Another evaluator may have used different time zone rules.
                            SnapOutcome::Done(EvaluateReply::AlreadySkipped) => {
                                return Ok(SnapshotPolicyEvaluation::SkippedDstGap {
                                    next_wake_at: poll,
                                });
                            }
                            SnapOutcome::Done(EvaluateReply::Followed) => {
                                return Ok(SnapshotPolicyEvaluation::Followed {
                                    next_wake_at: poll,
                                });
                            }
                            SnapOutcome::Done(_) => {
                                return Err(SnapshotPortError::from_backend(
                                    OP_EVALUATE,
                                    "due slot produced no snapshot",
                                ));
                            }
                        }
                    }
                    Err(SnapshotPortError::retryable(
                        OP_EVALUATE,
                        "no free snapshot identity for the due slot",
                    ))
                }
            }
        })
    }

    fn release_evaluator_lease<'a>(
        &'a self,
        lease: &'a SnapshotPolicyEvaluatorLease,
    ) -> SnapshotPortFuture<'a, ()> {
        Box::pin(async move {
            let keys = self.keys().map_err(|e| port_error(OP_EVAL_RELEASE, e))?;
            let ctx = call_context();
            let cmd = evaluator_release_cmd(
                keys.snapshot_policy_keys(),
                &lease.owner,
                lease.fencing_token,
            );
            match write_lease(self.transport(), &cmd, OP_EVAL_RELEASE, &ctx)
                .await
                .map_err(|e| port_error(OP_EVAL_RELEASE, e))?
            {
                SnapOutcome::Refused(code) => Err(evaluator_refused(OP_EVAL_RELEASE, &code)),
                SnapOutcome::Done((tag, _)) if tag == "ok" => Ok(()),
                SnapOutcome::Done(_) => Err(SnapshotPortError::from_backend(
                    OP_EVAL_RELEASE,
                    "unknown reply tag",
                )),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bulk(text: &str) -> Value {
        Value::BulkString(text.as_bytes().to_vec())
    }

    fn reply(parts: &[&str]) -> Value {
        Value::Array(parts.iter().map(|part| bulk(part)).collect())
    }

    fn policy_state_of(value: Value) -> SharedMetadataResult<SnapOutcome<PolicyState>> {
        policy_state(lease_reply(value, OP_LOAD)?)
    }

    #[test]
    fn policy_writes_assemble_the_activation_script_with_declared_key_counts() {
        let set = policy_set_cmd(["meta", "policy"], "", "09:00:00", "UTC", 86400);
        let evaluate = evaluate_cmd(
            ["key"; 11],
            &EvaluateRequest {
                owner: "evaluator",
                token: 1,
                generation: 2,
                slot_field: "2:2026-12-18:09:00:00",
                kind: "skipped",
                due_ms: "",
                candidate: "",
                retention_secs: 86400,
            },
        );
        for (command, count) in [(set, "2"), (evaluate, "11")] {
            let mut args = command.args_iter();
            assert!(matches!(args.next(), Some(redis::Arg::Simple(b"EVAL"))));
            let Some(redis::Arg::Simple(script)) = args.next() else {
                panic!("missing policy script");
            };
            assert!(script.ends_with(include_bytes!("lua/snapshot_activation.lua")));
            assert!(matches!(args.next(), Some(redis::Arg::Simple(n)) if n == count.as_bytes()));
        }
    }

    #[test]
    fn unknown_enabled_flag_is_malformed_not_disabled() {
        assert!(policy_state_of(reply(&["ok", "yes", "", "", "", "", ""])).is_err());
        assert!(policy_state_of(reply(&["ok", "2", "", "", "", "", ""])).is_err());
        let absent = policy_state_of(reply(&["ok", "", "", "", "", "", ""])).unwrap();
        assert_eq!(
            absent,
            SnapOutcome::Done(PolicyState {
                record: None,
                latest_completed: None
            })
        );
    }

    #[test]
    fn disabled_or_absent_policy_loads_as_none() {
        let disabled = policy_state_of(reply(&["ok", "0", "", "", "", "", ""])).unwrap();
        assert_eq!(
            disabled,
            SnapOutcome::Done(PolicyState {
                record: None,
                latest_completed: None
            })
        );
    }

    #[test]
    fn timestamp_contract_enabled_policy_round_trips_generation_daily_time_and_latest_slot() {
        let state = policy_state_of(reply(&[
            "ok",
            "1",
            "3",
            "02:30:00",
            "Europe/Kyiv",
            "86400",
            "1767780000000",
        ]))
        .unwrap();
        let SnapOutcome::Done(state) = state else {
            panic!("policy load must succeed");
        };
        let record = state.record.expect("enabled policy has a record");
        assert_eq!(record.generation, 3);
        assert_eq!(
            record
                .policy
                .daily_at()
                .strftime(DAILY_AT_FORMAT)
                .to_string(),
            "02:30:00"
        );
        assert_eq!(record.policy.timezone(), "Europe/Kyiv");
        assert_eq!(
            state.latest_completed,
            Timestamp::from_millisecond(1_767_780_000_000).ok()
        );
    }

    #[test]
    fn evaluate_reply_decodes_each_slot_outcome_and_rejects_unknown_tags() {
        assert_eq!(
            decode_evaluate(reply(&["created", "vol.x"])).unwrap(),
            SnapOutcome::Done(EvaluateReply::Created)
        );
        assert_eq!(
            decode_evaluate(reply(&["followed", "vol.x"])).unwrap(),
            SnapOutcome::Done(EvaluateReply::Followed)
        );
        assert_eq!(
            decode_evaluate(reply(&["skipped"])).unwrap(),
            SnapOutcome::Done(EvaluateReply::Skipped)
        );
        assert_eq!(
            decode_evaluate(reply(&["none"])).unwrap(),
            SnapOutcome::Done(EvaluateReply::AlreadySkipped)
        );
        assert_eq!(
            decode_evaluate(reply(&["err", "SNAP_POLICY_STALE"])).unwrap(),
            SnapOutcome::Refused("SNAP_POLICY_STALE".to_owned())
        );
        assert!(decode_evaluate(reply(&["mystery"])).is_err());
    }

    #[test]
    fn stale_evaluator_fence_is_reported_as_stale_evaluator_lease() {
        assert_eq!(
            evaluator_refused(OP_EVALUATE, "FENCED_LEASE_NOT_HELD"),
            SnapshotPortError::permanent(
                "stale_evaluator_lease",
                "snapshot policy evaluator lease is no longer current",
            )
        );
        assert_eq!(
            refused(OP_EVALUATE, "SNAP_POLICY_STALE"),
            SnapshotPortError::permanent(
                "stale_policy_generation",
                "snapshot policy generation is no longer current",
            )
        );
    }

    #[test]
    fn cancelled_or_replaced_policy_between_load_and_evaluate_is_no_policy() {
        let poll = "2026-12-07T10:00:00Z"
            .parse::<Timestamp>()
            .expect("fixture time");
        for code in ["SNAP_POLICY_NONE", "SNAP_POLICY_STALE"] {
            assert!(
                matches!(
                    vanished_policy(code, poll),
                    Some(SnapshotPolicyEvaluation::NoPolicy { next_wake_at }) if next_wake_at == poll
                ),
                "{code} is NoPolicy"
            );
        }
        assert!(
            vanished_policy("FENCED_LEASE_NOT_HELD", poll).is_none(),
            "a stale evaluator lease stays a permanent error"
        );
    }

    #[test]
    fn timestamp_contract_slot_field_is_generation_date_and_daily_time() {
        let policy = SnapshotDailyPolicy::new(
            Time::new(2, 30, 0, 0).unwrap(),
            "UTC",
            Duration::from_secs(3600),
        )
        .unwrap();
        assert_eq!(
            slot_millis("1969-12-31T23:59:59.999999999Z".parse().unwrap()),
            "-1"
        );
        let date = jiff::civil::Date::new(2026, 12, 7).unwrap();
        assert_eq!(slot_field(5, date, &policy), "5:2026-12-07:02:30:00");
    }
}
