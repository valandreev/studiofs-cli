//! Redis feature cutover: the readiness read and the atomic
//! `sfs_execute_feature_cutover` epoch compare-and-set.
//!
//! Readiness is the backend-neutral
//! [`evaluate_cutover_readiness`](crate::volume_protocol::evaluate_cutover_readiness)
//! over one read of the policy, head, checkpoints, maintenance and sessions.
//! The script then commits only while that read still holds (same epoch, head,
//! checkpoint and exactly the observed sessions with their fencing tokens, drained
//! maintenance). Checkpoint encodings are not re-checked: `chk:index` only
//! gains encodings, which can only remove a missing-checkpoint blocker.

use redis::{Cmd, Value};

use crate::client_sessions::ClientSession;
use crate::compat::{CheckpointDescriptor, ClientCapabilities};
use crate::schema::MetadataBackend;
use crate::shared_metadata::checkpoints::volume_policy::{
    advance_policy_epoch, maintenance_requirements_changed, require_cutover_ready,
};
use crate::shared_metadata::error::{
    RedactedBackendMessage, SharedMetadataError, SharedMetadataResult,
};
use crate::shared_metadata::ports::SharedSessionPort;
use crate::shared_metadata::types::RemoteCallContext;
use crate::volume_protocol::{
    CutoverDryRunReport, CutoverLocalState, CutoverPhase, CutoverRequest, CutoverSharedState,
    VolumeProtocol, evaluate_cutover_readiness,
};

use super::keyspace::VolumeKeys;
use super::lua_library::{
    ArgList, FN_EXECUTE_FEATURE_CUTOVER, decode_touch_reply, exact, fcall, field_u64, malformed,
    refusal, split, text_of, touch_aof_barrier_cmd,
};
use super::maintenance_probe::read_maintenance_activity;
use super::replay::read_head_state;
use super::settings::{execute_fcall, map_meta_error, query};
use super::shared_adapter::RedisEventLogAdapter;

const OP_COLLECT: &str = "collect_cutover_shared_state";
const OP_EXECUTE: &str = "execute_feature_cutover";

/// Arguments of one `sfs_execute_feature_cutover` call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LuaCutoverRequest {
    /// UUID the volume must still have (`meta.uuid`).
    pub volume_uuid: String,
    /// `meta.publication_epoch` the readiness read observed.
    pub expected_epoch: u64,
    /// `meta.version` the readiness read observed.
    pub expected_head_version: u64,
    /// `meta.checkpoint_version` the readiness read observed.
    pub expected_checkpoint_version: u64,
    /// Refuse while Janitor, cleanup or deletion leases are live.
    pub check_maintenance: bool,
    /// Refuse while a snapshot creation job is pending.
    pub check_snapshot_jobs: bool,
    /// Write requirement of the new policy.
    pub write_requirement: u16,
    /// Encoded requirements of the new policy.
    pub requirements_json: String,
    /// Audit actor recorded in `proto` and `proto:hist`.
    pub actor_id: String,
    /// `(session id, fencing token)` of every stored session the read observed,
    /// closed and expired ones included: readiness judged all of them.
    pub sessions: Vec<(String, u64)>,
}

/// Builds `FCALL sfs_execute_feature_cutover` (9 keys).
#[must_use]
pub fn execute_feature_cutover_cmd(keys: &VolumeKeys, request: &LuaCutoverRequest) -> Cmd {
    let flag = |value: bool| if value { "1" } else { "0" };
    let mut args = ArgList::default();
    args.text(&request.volume_uuid)
        .number(request.expected_epoch)
        .number(request.expected_head_version)
        .number(request.expected_checkpoint_version)
        .text(flag(request.check_maintenance))
        .text(flag(request.check_snapshot_jobs))
        .number(request.write_requirement)
        .text(&request.requirements_json)
        .text(&request.actor_id)
        .number(request.sessions.len());
    for (session_id, token) in &request.sessions {
        args.text(session_id).number(token);
    }
    let keys = [
        keys.meta.as_str(),
        keys.proto.as_str(),
        keys.proto_hist.as_str(),
        keys.sess_data.as_str(),
        keys.sess_exp.as_str(),
        keys.gc_lock.as_str(),
        keys.snap_cleanup_lease_exp.as_str(),
        keys.gc_uploads_lease_exp.as_str(),
        keys.snap_jobs_q.as_str(),
    ];
    fcall(FN_EXECUTE_FEATURE_CUTOVER, &keys, args)
}

/// Decodes `sfs_execute_feature_cutover`: `ok <new_epoch>` or a mapped refusal.
///
/// # Errors
///
/// The mapped refusal, or an integrity error for a malformed reply.
pub fn decode_execute_feature_cutover_reply(value: Value) -> SharedMetadataResult<u64> {
    let (tag, fields) = split(value, OP_EXECUTE)?;
    match tag.as_str() {
        "ok" => {
            exact(&fields, 1, OP_EXECUTE)?;
            field_u64(&fields, 0, OP_EXECUTE)
        }
        "err" => Err(refusal(OP_EXECUTE, &fields)),
        _ => Err(malformed(OP_EXECUTE, "unknown reply tag")),
    }
}

/// Reads the stored policy and readiness facts of a Redis volume.
///
/// An absent `proto` is the backend baseline at epoch 0, as mounted sessions
/// see it before the first cutover.
///
/// # Errors
///
/// Read, decode and transport errors.
pub async fn collect_cutover_shared_state(
    adapter: &RedisEventLogAdapter,
    volume_id: i64,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<(VolumeProtocol, CutoverSharedState)> {
    let transport = adapter.transport();
    let keys = adapter.volume_keys(volume_id)?;
    let head = read_head_state(transport, &keys, ctx).await?;
    let current = head.policy.unwrap_or_else(|| VolumeProtocol {
        epoch: 0,
        ..VolumeProtocol::baseline_for(MetadataBackend::RedisCompatible)
    });
    let checkpoint_ready = head.checkpoint_published && head.checkpoint_version > 0;
    let mut available_checkpoints = Vec::new();
    if checkpoint_ready {
        available_checkpoints.push(CheckpointDescriptor::BASELINE);
    }
    let mut hkeys = redis::cmd("HKEYS");
    hkeys.arg(&keys.chk_index);
    let Value::Array(encodings) = query(transport, &hkeys, OP_COLLECT, ctx).await? else {
        return Err(malformed(
            OP_COLLECT,
            "HKEYS chk:index reply is not an array",
        ));
    };
    for encoding in &encodings {
        let descriptor = text_of(encoding)
            .and_then(|text| {
                let (format, schema) = text.split_once(':')?;
                Some(CheckpointDescriptor {
                    format: format.parse().ok()?,
                    schema: schema.parse().ok()?,
                })
            })
            .ok_or_else(|| malformed(OP_COLLECT, "chk:index holds a malformed encoding"))?;
        if !available_checkpoints.contains(&descriptor) {
            available_checkpoints.push(descriptor);
        }
    }
    let mut zcard = redis::cmd("ZCARD");
    zcard.arg(&keys.snap_jobs_q);
    let snapshot_jobs: u64 = match query(transport, &zcard, OP_COLLECT, ctx).await? {
        Value::Int(count) => {
            u64::try_from(count).map_err(|_| malformed(OP_COLLECT, "ZCARD reply is negative"))?
        }
        _ => return Err(malformed(OP_COLLECT, "ZCARD reply is not an integer")),
    };
    let active_maintenance_detail = if snapshot_jobs > 0 {
        Some("snapshot creation job is queued, running or waiting to retry".to_owned())
    } else {
        read_maintenance_activity(transport, &keys, ctx)
            .await?
            .map(|reason| format!("{} is active", reason.as_str()))
    };
    Ok((
        current,
        CutoverSharedState {
            remote_head_version: head.head_version,
            checkpoint_version: head.checkpoint_version,
            checkpoint_ready,
            available_checkpoints,
            snapshot_or_gc_active: active_maintenance_detail.is_some(),
            active_maintenance_detail,
        },
    ))
}

/// Inspects cutover readiness without writing anything.
///
/// # Errors
///
/// Read, decode and transport errors.
pub async fn inspect_feature_cutover(
    adapter: &RedisEventLogAdapter,
    volume_id: i64,
    request: &CutoverRequest,
    actor: &ClientCapabilities,
    local: &CutoverLocalState,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<CutoverDryRunReport> {
    let (current, shared) = collect_cutover_shared_state(adapter, volume_id, ctx).await?;
    let sessions = adapter.list_sessions(volume_id, ctx).await?;
    Ok(evaluate_cutover_readiness(
        &current, request, actor, &sessions, local, &shared,
    ))
}

/// Validates readiness and applies the cutover with one atomic script.
///
/// The script refuses without writing when `meta.uuid` is not `volume_uuid`.
/// A request whose policy is already current succeeds only after a `WAITAOF`
/// barrier proves it durable, so a retry of an idempotent phase (Expand,
/// Migrate, Activate) after an ambiguous reply reconciles. Deactivate steps
/// one state per call and Contract refuses a retired feature, so their
/// retries must first re-read the epoch, as on PostgreSQL.
///
/// Refuses before any read when `meta.uuid` is not `volume_uuid`.
///
/// # Errors
///
/// `PolicyEpochConflict` for a stale `expected_epoch`, `ProtocolRejected`
/// (`CutoverRefused`, `MaintenanceInProgress`) for a blocker, retryable
/// `Unavailable` when the volume changed during evaluation, or read, decode
/// and transport errors.
#[expect(
    clippy::too_many_arguments,
    reason = "mirrors the backend-neutral cutover operation"
)]
pub async fn execute_feature_cutover(
    adapter: &RedisEventLogAdapter,
    volume_id: i64,
    volume_uuid: &str,
    expected_epoch: Option<u64>,
    request: &CutoverRequest,
    actor: &ClientCapabilities,
    actor_id: &str,
    local: &CutoverLocalState,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<CutoverDryRunReport> {
    // Covers the no-op path; the script re-checks the UUID before it writes.
    if adapter.fetch_volume_uuid(volume_id, ctx).await? != volume_uuid {
        return Err(malformed(OP_EXECUTE, "volume uuid does not match"));
    }
    let (current, shared) = collect_cutover_shared_state(adapter, volume_id, ctx).await?;
    if let Some(expected) = expected_epoch
        && current.epoch != expected
    {
        return Err(SharedMetadataError::PolicyEpochConflict {
            expected,
            found: current.epoch,
        });
    }
    let sessions = adapter.list_sessions(volume_id, ctx).await?;
    let report = evaluate_cutover_readiness(&current, request, actor, &sessions, local, &shared);
    require_cutover_ready(&report, request).map_err(SharedMetadataError::ProtocolRejected)?;
    let keys = adapter.volume_keys(volume_id)?;
    let Some(proposed) = report
        .proposed
        .as_ref()
        .filter(|_| report.next_epoch != report.current_epoch)
    else {
        // Nothing to write, but an earlier attempt may have committed this
        // policy without its WAITAOF reply: AOF order makes a confirmed
        // barrier write prove it durable before success is reported.
        let touch = touch_aof_barrier_cmd(keys.touch_aof_barrier_keys());
        decode_touch_reply(execute_fcall(adapter.transport(), &touch, OP_EXECUTE, ctx).await?)?;
        return Ok(report);
    };
    let next =
        advance_policy_epoch(&current, proposed).map_err(|e| map_meta_error(OP_EXECUTE, e))?;
    let mut cas = cutover_cas(&current, &next, &shared, &sessions, request.phase, actor_id)?;
    cas.volume_uuid = volume_uuid.to_owned();
    let cmd = execute_feature_cutover_cmd(&keys, &cas);
    let reply = execute_fcall(adapter.transport(), &cmd, OP_EXECUTE, ctx).await?;
    let new_epoch = conflict_without_expected_epoch_is_retryable(
        decode_execute_feature_cutover_reply(reply),
        expected_epoch,
    )?;
    if new_epoch != next.epoch {
        return Err(malformed(
            OP_EXECUTE,
            "cutover committed an unexpected epoch",
        ));
    }
    Ok(report)
}

/// PostgreSQL locks before reading, so a caller that named no epoch never sees
/// a conflict there. Here a concurrent cutover between the read and the script
/// does; report it as retryable instead of an epoch the caller never gave.
fn conflict_without_expected_epoch_is_retryable(
    result: SharedMetadataResult<u64>,
    expected_epoch: Option<u64>,
) -> SharedMetadataResult<u64> {
    match result {
        Err(SharedMetadataError::PolicyEpochConflict { .. }) if expected_epoch.is_none() => {
            Err(SharedMetadataError::Unavailable {
                operation: OP_EXECUTE,
                detail: RedactedBackendMessage::new(
                    "another cutover changed the volume policy; retry to re-evaluate readiness",
                ),
            })
        }
        other => other,
    }
}

/// The script arguments for committing `next` over the observed read.
fn cutover_cas(
    current: &VolumeProtocol,
    next: &VolumeProtocol,
    shared: &CutoverSharedState,
    sessions: &[ClientSession],
    phase: CutoverPhase,
    actor_id: &str,
) -> SharedMetadataResult<LuaCutoverRequest> {
    let negative = |_| malformed(OP_EXECUTE, "negative head, checkpoint or fencing token");
    let gates_maintenance = matches!(phase, CutoverPhase::Activate | CutoverPhase::Contract);
    Ok(LuaCutoverRequest {
        volume_uuid: String::new(),
        expected_epoch: current.epoch,
        expected_head_version: u64::try_from(shared.remote_head_version).map_err(negative)?,
        expected_checkpoint_version: u64::try_from(shared.checkpoint_version).map_err(negative)?,
        check_maintenance: gates_maintenance || maintenance_requirements_changed(current, next),
        check_snapshot_jobs: gates_maintenance,
        write_requirement: next.write_requirement,
        requirements_json: next
            .encode_requirements()
            .map_err(|e| map_meta_error(OP_EXECUTE, e))?,
        actor_id: actor_id.to_owned(),
        sessions: sessions
            .iter()
            .map(|session| {
                u64::try_from(session.fencing_token)
                    .map(|token| (session.session_id.to_string(), token))
                    .map_err(negative)
            })
            .collect::<SharedMetadataResult<_>>()?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::redis_engine::keyspace::RedisKeyPrefix;
    use crate::volume_protocol::ProtocolRejection;

    fn args_of(cmd: &Cmd) -> Vec<String> {
        cmd.args_iter()
            .map(|arg| match arg {
                redis::Arg::Simple(bytes) => String::from_utf8_lossy(bytes).into_owned(),
                _ => String::new(),
            })
            .collect()
    }

    fn shared(head: i64) -> CutoverSharedState {
        CutoverSharedState {
            remote_head_version: head,
            checkpoint_version: 3,
            checkpoint_ready: true,
            available_checkpoints: vec![CheckpointDescriptor::BASELINE],
            snapshot_or_gc_active: false,
            active_maintenance_detail: None,
        }
    }

    fn session(active: bool, token: i64) -> ClientSession {
        ClientSession {
            session_id: uuid::Uuid::new_v4(),
            build: "test".to_owned(),
            capabilities: crate::client_sessions::SessionCapabilities {
                volume_format_min: 7,
                volume_format_max: 7,
                write_requirement_max: 1,
                read: Vec::new(),
                write: Vec::new(),
                maintain: Vec::new(),
            },
            policy_epoch: 0,
            fencing_token: token,
            heartbeat_at: jiff::Timestamp::now(),
            lease_expires_at: jiff::Timestamp::now(),
            active,
        }
    }

    #[test]
    fn cas_pins_the_read_and_every_stored_session() {
        let current = VolumeProtocol {
            epoch: 0,
            ..VolumeProtocol::baseline_for(MetadataBackend::RedisCompatible)
        };
        let next = advance_policy_epoch(&current, &current).expect("advance");
        let live = session(true, 4);
        let lapsed = session(false, 9);
        let cas = cutover_cas(
            &current,
            &next,
            &shared(7),
            &[live.clone(), lapsed.clone()],
            CutoverPhase::Expand,
            "actor",
        )
        .expect("cas");
        assert_eq!(
            (
                cas.expected_epoch,
                cas.expected_head_version,
                cas.expected_checkpoint_version
            ),
            (0, 7, 3)
        );
        // A closed or expired session still blocks under BlockUnknownWork.
        assert_eq!(
            cas.sessions,
            vec![
                (live.session_id.to_string(), 4),
                (lapsed.session_id.to_string(), 9)
            ]
        );
        assert!(!cas.check_maintenance && !cas.check_snapshot_jobs);

        let activate = cutover_cas(
            &current,
            &next,
            &shared(7),
            &[],
            CutoverPhase::Activate,
            "a",
        )
        .unwrap();
        assert!(activate.check_maintenance && activate.check_snapshot_jobs);
        let mut stricter = next.clone();
        stricter
            .requirements
            .maintain
            .insert("future_gc".to_owned());
        let maint = cutover_cas(
            &current,
            &stricter,
            &shared(7),
            &[],
            CutoverPhase::Expand,
            "a",
        )
        .unwrap();
        assert!(maint.check_maintenance && !maint.check_snapshot_jobs);
    }

    #[test]
    fn command_lists_nine_keys_and_the_observed_sessions() {
        let keys = VolumeKeys::new(&RedisKeyPrefix::default_v1(), 7).expect("keys");
        let cmd = execute_feature_cutover_cmd(
            &keys,
            &LuaCutoverRequest {
                volume_uuid: "u-1".to_owned(),
                expected_epoch: 2,
                expected_head_version: 10,
                expected_checkpoint_version: 8,
                check_maintenance: true,
                check_snapshot_jobs: false,
                write_requirement: 1,
                requirements_json: "{}".to_owned(),
                actor_id: "op".to_owned(),
                sessions: vec![("s1".to_owned(), 3)],
            },
        );
        let args = args_of(&cmd);
        assert_eq!(args[..3], ["FCALL", FN_EXECUTE_FEATURE_CUTOVER, "9"]);
        assert_eq!(args[3], keys.meta);
        assert_eq!(args[11], keys.snap_jobs_q);
        assert_eq!(
            args[12..],
            [
                "u-1", "2", "10", "8", "1", "0", "1", "{}", "op", "1", "s1", "3"
            ]
        );
    }

    #[test]
    fn a_concurrent_cutover_is_retryable_only_without_an_expected_epoch() {
        let conflict = || {
            Err(SharedMetadataError::PolicyEpochConflict {
                expected: 2,
                found: 3,
            })
        };
        assert!(matches!(
            conflict_without_expected_epoch_is_retryable(conflict(), None),
            Err(SharedMetadataError::Unavailable { .. })
        ));
        assert!(matches!(
            conflict_without_expected_epoch_is_retryable(conflict(), Some(2)),
            Err(SharedMetadataError::PolicyEpochConflict { .. })
        ));
        assert_eq!(
            conflict_without_expected_epoch_is_retryable(Ok(3), None).expect("ok"),
            3
        );
    }

    #[test]
    fn replies_map_to_epoch_conflict_retry_and_maintenance() {
        let bulk = |text: &str| Value::BulkString(text.as_bytes().to_vec());
        let err = |parts: &[&str]| {
            Value::Array(
                std::iter::once(bulk("err"))
                    .chain(parts.iter().map(|part| bulk(part)))
                    .collect(),
            )
        };
        assert_eq!(
            decode_execute_feature_cutover_reply(Value::Array(vec![bulk("ok"), bulk("5")]))
                .expect("ok"),
            5
        );
        assert!(matches!(
            decode_execute_feature_cutover_reply(err(&["CUTOVER_EPOCH_CONFLICT", "2", "3"])),
            Err(SharedMetadataError::PolicyEpochConflict {
                expected: 2,
                found: 3
            })
        ));
        assert!(matches!(
            decode_execute_feature_cutover_reply(err(&["CUTOVER_STATE_CHANGED", "sessions"])),
            Err(SharedMetadataError::Unavailable { .. })
        ));
        assert!(matches!(
            decode_execute_feature_cutover_reply(err(&[
                "MAINTENANCE_IN_PROGRESS",
                "janitor_lease"
            ])),
            Err(SharedMetadataError::ProtocolRejected(
                ProtocolRejection::MaintenanceInProgress
            ))
        ));
    }
}

#[cfg(test)]
#[tokio::test]
#[ignore = "requires disposable STUDIOFS_TEST_REDIS_URL"]
async fn byos_policy_valkey() {
    use crate::redis_engine::{
        keyspace::RedisKeyPrefix,
        lua_library::{
            LuaPruneRequest, LuaRegisterSession, decode_prune_reply, decode_register_session_reply,
            decode_validate_reply, prune_event_log_cmd, register_session_cmd,
            validate_publication_session_cmd,
        },
        metadata_admin::RedisMetadataAdminBackend,
    };
    use crate::shared_metadata::{
        admin::SharedMetadataAdminBackend,
        error::{MaintenanceFenceReason, PublicationFenceReason},
        types::PublicationFence,
    };
    use uuid::Uuid;
    let url = std::env::var("STUDIOFS_TEST_REDIS_URL").expect("disposable Valkey required");
    let prefix = format!("sfs:test:{}", Uuid::new_v4());
    let mut admin = RedisMetadataAdminBackend::connect(&url, &prefix)
        .await
        .unwrap();
    admin.provision_schema().await.unwrap();
    let mut conn = redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let keys = VolumeKeys::new(&RedisKeyPrefix::new(&prefix).unwrap(), 1).unwrap();
    let uuid = Uuid::new_v4().to_string();
    // Minimal 0.2.7 head before the first policy materialization.
    redis::cmd("HSET")
        .arg(&keys.meta)
        .arg(&[
            "uuid",
            &uuid,
            "state",
            "active",
            "metadata_format_version",
            "7",
            "write_requirement",
            "1",
            "publication_epoch",
            "0",
            "checkpoint_publication_state",
            "published",
            "version",
            "0",
            "checkpoint_version",
            "0",
            "event_log_prune_floor",
            "0",
            "total_event_payload_bytes",
            "0",
            "checkpoint_total_event_bytes",
            "0",
        ])
        .query_async::<()>(&mut conn)
        .await
        .unwrap();
    let (actor, steps) =
        crate::volume_protocol::byos_policy::fixture(MetadataBackend::RedisCompatible);
    let mut epoch = 0;
    for step in steps {
        let report = admin
            .execute_feature_cutover(
                1,
                &uuid,
                Some(epoch),
                &step,
                &actor,
                "policy-proof",
                &CutoverLocalState::default(),
            )
            .await
            .unwrap();
        epoch = report.next_epoch;
    }
    assert_eq!(epoch, 5);
    let gates: (u64, u16, u64) = redis::cmd("HMGET")
        .arg(&keys.meta)
        .arg(&["publication_epoch", "write_requirement", "version"])
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(gates, (5, 2, 0));
    let session_id = Uuid::new_v4();
    let registered = register_session_cmd(keys.session_keys(), &LuaRegisterSession {
        session_id: session_id.to_string(), owner: "proof".into(), build: "proof".into(),
        capabilities_json: serde_json::json!({"volume_format_min":7,"volume_format_max":7,"write_requirement_max":2,"read":actor.read,"write":actor.write,"maintain":actor.maintain}).to_string(),
        ttl_ms: 60000, expected_policy_epoch: epoch,
    }).query_async(&mut conn).await.unwrap();
    let lease = decode_register_session_reply(registered).unwrap();
    let capable = PublicationFence {
        expected_format_version: 7,
        policy_epoch: epoch,
        write_requirement: 2,
        session_id,
        session_owner: "proof".into(),
        session_fencing_token: lease.fencing_token,
    };
    let admitted = validate_publication_session_cmd(keys.validate_session_keys(), &capable)
        .query_async(&mut conn)
        .await
        .unwrap();
    decode_validate_reply(admitted).unwrap();
    for (policy_epoch, write_requirement, reason) in [
        (
            4,
            2,
            PublicationFenceReason::PolicyEpochStale {
                expected: 4,
                found: 5,
            },
        ),
        (
            5,
            1,
            PublicationFenceReason::WriteRequirementNewer {
                found: 2,
                supported: 1,
            },
        ),
    ] {
        let value = validate_publication_session_cmd(
            keys.validate_session_keys(),
            &PublicationFence {
                policy_epoch,
                write_requirement,
                ..capable.clone()
            },
        )
        .query_async(&mut conn)
        .await
        .unwrap();
        assert!(
            matches!(decode_validate_reply(value), Err(SharedMetadataError::PublicationFenced(found)) if found == reason)
        );
    }
    let value = prune_event_log_cmd(
        keys.prune_event_log_keys(),
        &LuaPruneRequest {
            maintenance_epoch: 5,
            max_batches: 1,
            maintain_capabilities: vec!["maintenance.payload_gc.v2".into()],
        },
    )
    .query_async(&mut conn)
    .await
    .unwrap();
    assert!(matches!(
        decode_prune_reply(value),
        Err(SharedMetadataError::MaintenanceFenced(
            MaintenanceFenceReason::CapabilityMissing { .. }
        ))
    ));
}
