//! Redis retained trash authority: load seeding, the lifecycle sweep, and the
//! bounded pruners (SFS-1047 WU2).
//!
//! `trash:auth` holds one record per retained receipt. Lua validates every
//! write: a seed admits records only into an active volume and is idempotent,
//! and each pruner runs the SFS-1016 maintenance fence before it deletes.
//! Expiry, settlement and orphan finalization stay local (redb), exactly as on
//! PostgreSQL, so the sweep reads shared authority and never writes it.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;

use crate::engine::{MetaError, MetaResult, OrphanInodeFinalization};
use crate::events::{MetaEvent, decode_event_with_type};
use crate::redb_engine::{RedbMetaEngine, RetainedSettlement, UnackedChildPurges};
use crate::schema::Ino;
use crate::shared_metadata::error::{SharedMetadataError, SharedMetadataResult};
use crate::shared_metadata::lifecycle::trash_authority::{
    RetainedAuthorityAction, collect_removed_receipt_candidates,
    evaluate_retained_authority_transition, extract_checkpoint_retained_entries,
};
use crate::shared_metadata::replication::retained::{
    RetainedLifecycleSweep, apply_retained_lifecycle_sweep,
};
use crate::shared_metadata::types::RemoteCallContext;
use crate::snapshot::ServingCheckpoint;
use crate::trash::{
    MetaVolumeSettings, RETAINED_RECEIPT_XATTR, RetainedEntry, RetainedEntryState,
    decode_retained_entry,
};

use super::keyspace::VolumeKeys;
use super::lua_library::{
    LuaRetainedUpsert, decode_prune_receipts_reply, decode_prune_trash_orphans_reply,
    decode_seed_trash_reply, prune_receipts_cmd, prune_trash_orphans_cmd, seed_trash_authority_cmd,
};
use super::settings::{execute_fcall, integrity, list_retained_authority, storage};
use super::transport::RedisCommandTransport;

const OP_SEED: &str = "seed_retained_authority";
const OP_PRUNE_RECEIPTS: &str = "prune_retained_receipts";
const OP_PRUNE_ORPHANS: &str = "prune_trash_orphans";

/// Receipts removed per `sfs_prune_receipts` call (the script's own cap).
pub const MAX_PRUNE_RECEIPTS: usize = 256;

/// Finalized orphans removed per `sfs_prune_trash_orphans` call (`ORPHAN_FINALIZE_BATCH`).
pub const MAX_PRUNE_TRASH_ORPHANS: usize = 1_024;

/// Shortest age, in seconds, a finalized purge record must reach before it is
/// pruned. It matches the session retention window, so a client that still
/// holds an unsettled purge has retried or given up long before the record goes.
pub const MIN_TRASH_ORPHAN_AGE_SECS: u64 = 86_400;

/// Seeds the retained authority of a loaded volume (`studiofs load`).
///
/// Checkpoint records are admitted as they stand. Each later batch (version
/// above `checkpoint_version`) replays through the same transition rules that
/// publication applies, with the expiry revision check disabled, as on
/// PostgreSQL. The resulting records go to `sfs_seed_trash_authority` in one
/// script. A record already present must be identical, so a rerun writes
/// nothing.
///
/// Returns the number of records newly written.
///
/// # Errors
///
/// - [`SharedMetadataError::Integrity`] for an undecodable checkpoint, event, or
///   record, a removal of an admitted receipt, or a conflicting existing record.
/// - Typed refusals (`VOLUME_NOT_ACTIVE`, `RETAINED_CONFLICTING_TRANSITION`) and
///   transport errors.
pub async fn seed_retained_authority<'a, I>(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    checkpoint: &[u8],
    checkpoint_version: i64,
    events: I,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<u64>
where
    I: IntoIterator<Item = (i64, &'a str, &'a [u8])>,
{
    let checkpoint = ServingCheckpoint::decode(checkpoint)
        .map_err(|_| integrity(OP_SEED, "serving checkpoint does not decode"))?;
    let mut authority = BTreeMap::new();
    for entry in extract_checkpoint_retained_entries(&checkpoint.xattrs) {
        let (ino, value) =
            entry.map_err(|_| integrity(OP_SEED, "checkpoint receipt is invalid"))?;
        authority.insert(ino, decode_authority(ino, value)?);
    }

    let mut batch: Vec<MetaEvent> = Vec::new();
    let mut batch_version = None;
    for (version, event_type, payload) in events {
        if version <= checkpoint_version {
            continue;
        }
        if batch_version != Some(version) {
            admit_batch(&mut authority, &batch)?;
            batch.clear();
            batch_version = Some(version);
        }
        batch.push(
            decode_event_with_type(event_type, payload)
                .map_err(|_| integrity(OP_SEED, "retained replay event does not decode"))?,
        );
    }
    admit_batch(&mut authority, &batch)?;

    let mut upserts = Vec::with_capacity(authority.len());
    for entry in authority.values() {
        upserts.push(
            LuaRetainedUpsert::from_entry(entry)
                .map_err(|_| integrity(OP_SEED, "retained record cannot be encoded"))?,
        );
    }
    let cmd = seed_trash_authority_cmd(keys.seed_trash_authority_keys(), &upserts);
    let reply = execute_fcall(transport, &cmd, OP_SEED, ctx).await?;
    decode_seed_trash_reply(reply)
}

/// Decodes one stored retained record, failing closed without echoing its bytes.
fn decode_authority(ino: Ino, bytes: &[u8]) -> SharedMetadataResult<RetainedEntry> {
    decode_retained_entry(ino, bytes)
        .map_err(|_| integrity(OP_SEED, "invalid retained authority record"))
}

/// Applies one replayed batch to the seeded authority map, as publication does.
fn admit_batch(
    authority: &mut BTreeMap<Ino, RetainedEntry>,
    events: &[MetaEvent],
) -> SharedMetadataResult<()> {
    for event in events {
        let MetaEvent::SetXattr {
            ino, name, value, ..
        } = event
        else {
            continue;
        };
        if name != RETAINED_RECEIPT_XATTR {
            continue;
        }
        let incoming = decode_authority(*ino, value)?;
        match evaluate_retained_authority_transition(*ino, authority.get(ino), &incoming, false)
            .map_err(|_| integrity(OP_SEED, "retained replay transition is invalid"))?
        {
            RetainedAuthorityAction::AlreadyCurrent => {}
            RetainedAuthorityAction::Settle { .. } | RetainedAuthorityAction::Admit => {
                authority.insert(*ino, incoming);
            }
        }
    }
    let removed = collect_removed_receipt_candidates(events, Ok::<Ino, MetaError>)
        .map_err(|_| integrity(OP_SEED, "retained replay removal is invalid"))?;
    if removed.iter().any(|ino| authority.contains_key(ino)) {
        return Err(integrity(
            OP_SEED,
            "replay removes an admitted retained receipt",
        ));
    }
    Ok(())
}

/// Runs one retained-trash lifecycle sweep for a Redis volume.
///
/// Candidates come from `trash:auth` through [`list_retained_authority`]. The
/// backend-neutral [`apply_retained_lifecycle_sweep`] then decides expiry,
/// settlement, and orphan finalization against the local `redb` state, and the
/// caller-supplied closures perform those local mutations. Shared authority
/// changes only through the publication path, so the sweep never writes
/// `trash:auth`.
///
/// # Errors
///
/// Shared read failures surface as storage errors through
/// [`SharedMetadataError::into_meta_error`]. Local errors come from the sweep.
#[expect(
    clippy::too_many_arguments,
    reason = "mirrors the PostgreSQL sweep: local state, open handles, clock, and three local mutations"
)]
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "SFS-1048 wires the janitor loop that calls the sweep"
    )
)]
pub(crate) async fn run_retained_lifecycle_once<E, S, O>(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    local: &RedbMetaEngine,
    open_handle_inodes: &Mutex<HashMap<Ino, u32>>,
    retained_orphan_cursor: &AtomicU64,
    now_unix_secs: u64,
    ctx: &RemoteCallContext,
    mutate_expire: E,
    mutate_settle: S,
    mutate_orphan: O,
) -> MetaResult<RetainedLifecycleSweep>
where
    E: Fn(Ino, u64) -> MetaResult<()>,
    S: Fn(Ino, &HashSet<Ino>) -> MetaResult<RetainedSettlement>,
    O: Fn(Ino, i64, &mut UnackedChildPurges) -> MetaResult<OrphanInodeFinalization>,
{
    if local.volume_settings()?.trash.existing_entry_days() == 0 {
        return Ok(RetainedLifecycleSweep::default());
    }
    let shared = list_retained_authority(transport, keys, ctx)
        .await
        .map_err(SharedMetadataError::into_meta_error)?;
    apply_retained_lifecycle_sweep(
        local,
        open_handle_inodes,
        retained_orphan_cursor,
        now_unix_secs,
        shared,
        mutate_expire,
        mutate_settle,
        mutate_orphan,
    )
}

/// Prunes up to `max_receipts` (at most 256) publication receipts whose batches
/// lie below the safe prune floor, as `sfs_prune_receipts` decides.
///
/// # Errors
///
/// - [`SharedMetadataError::Storage`] when `max_receipts` is zero or above 256.
/// - Typed refusals (`MAINTENANCE_FENCED`, `VOLUME_NOT_ACTIVE`) and transport errors.
pub async fn prune_retained_receipts(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    maintenance_epoch: u64,
    capabilities: &[String],
    max_receipts: usize,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<u64> {
    if max_receipts == 0 || max_receipts > MAX_PRUNE_RECEIPTS {
        return Err(storage(OP_PRUNE_RECEIPTS, "receipt batch out of range"));
    }
    let max_receipts = u32::try_from(max_receipts)
        .map_err(|_| storage(OP_PRUNE_RECEIPTS, "receipt batch out of range"))?;
    let cmd = prune_receipts_cmd(
        keys.prune_receipts_keys(),
        maintenance_epoch,
        capabilities,
        max_receipts,
    );
    let reply = execute_fcall(transport, &cmd, OP_PRUNE_RECEIPTS, ctx).await?;
    decode_prune_receipts_reply(reply)
}

/// Lists the receipts a pruning pass may remove: finalized purges
/// (`PurgeRequested`, user or expired), in the order given, capped at
/// [`MAX_PRUNE_TRASH_ORPHANS`].
#[must_use]
pub fn finalized_orphan_candidates(entries: &[RetainedEntry]) -> Vec<Ino> {
    entries
        .iter()
        .filter(|entry| matches!(entry.state, RetainedEntryState::PurgeRequested { .. }))
        .map(|entry| entry.receipt)
        .take(MAX_PRUNE_TRASH_ORPHANS)
        .collect()
}

/// Deletes the given finalized orphan records from `trash:auth`.
///
/// The script re-checks each record: only a purge state whose
/// `deleted_at_unix_secs` is at least `min_age_secs` old, against server time,
/// is removed. Any other receipt stays in place.
///
/// # Errors
///
/// - [`SharedMetadataError::Storage`] when `receipts` exceeds 1,024 entries or
///   `min_age_secs` is below [`MIN_TRASH_ORPHAN_AGE_SECS`].
/// - Typed refusals (`MAINTENANCE_FENCED`, `VOLUME_NOT_ACTIVE`) and transport errors.
pub async fn prune_trash_orphans(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    maintenance_epoch: u64,
    capabilities: &[String],
    min_age_secs: u64,
    receipts: &[Ino],
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<u64> {
    if receipts.len() > MAX_PRUNE_TRASH_ORPHANS || min_age_secs < MIN_TRASH_ORPHAN_AGE_SECS {
        return Err(storage(
            OP_PRUNE_ORPHANS,
            "orphan prune request out of range",
        ));
    }
    let cmd = prune_trash_orphans_cmd(
        keys.prune_trash_orphans_keys(),
        maintenance_epoch,
        capabilities,
        min_age_secs,
        receipts,
    );
    let reply = execute_fcall(transport, &cmd, OP_PRUNE_ORPHANS, ctx).await?;
    decode_prune_trash_orphans_reply(reply)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::redis_engine::keyspace::RedisKeyPrefix;
    use crate::redis_engine::lua_library::{FN_PRUNE_RECEIPTS, FN_SEED_TRASH_AUTHORITY};
    use crate::redis_engine::publish::test_support::{
        ScriptedTransport, Step, array, bulk, command_args, durable,
    };
    use crate::trash::RetainedPurgeReason;

    const RECEIPT: Ino = 50;

    fn keys() -> VolumeKeys {
        VolumeKeys::new(&RedisKeyPrefix::default_v1(), 7).expect("valid volume id")
    }

    fn ctx() -> RemoteCallContext {
        RemoteCallContext::with_timeout(Duration::from_secs(30), CancellationToken::new())
    }

    fn entry(state: RetainedEntryState, revision: u64) -> RetainedEntry {
        RetainedEntry {
            version: 1,
            revision,
            receipt: RECEIPT,
            inode: 60,
            original_parent: 1,
            original_name: b"doc.txt".to_vec(),
            deleted_at_unix_secs: 1_700_000_000,
            state,
        }
    }

    fn purge_user() -> RetainedEntryState {
        RetainedEntryState::PurgeRequested {
            reason: RetainedPurgeReason::User,
        }
    }

    fn retained_event(entry: &RetainedEntry, value: Option<Vec<u8>>) -> MetaEvent {
        match value {
            Some(value) => MetaEvent::SetXattr {
                ino: entry.receipt,
                name: RETAINED_RECEIPT_XATTR.to_vec(),
                value,
                flags: 1,
            },
            None => MetaEvent::RemoveXattr {
                ino: entry.receipt,
                name: RETAINED_RECEIPT_XATTR.to_vec(),
            },
        }
    }

    fn fcall(function: &'static str, reply: redis::Value) -> Step {
        Step::Fcall {
            function,
            reply: Ok((reply, durable(1))),
        }
    }

    fn ok_count(count: i64) -> redis::Value {
        array(vec![bulk("ok"), redis::Value::Int(count)])
    }

    #[test]
    fn admission_accepts_retained_and_refuses_removal_of_admitted_receipt() {
        let mut authority = BTreeMap::new();
        let admitted = entry(RetainedEntryState::Retained, 0);
        let value = serde_json::to_vec(&admitted).expect("serializes");
        admit_batch(&mut authority, &[retained_event(&admitted, Some(value))])
            .expect("admission succeeds");
        assert_eq!(authority.get(&RECEIPT), Some(&admitted));

        let error = admit_batch(&mut authority, &[retained_event(&admitted, None)])
            .expect_err("removal of an admitted receipt is refused");
        assert!(matches!(error, SharedMetadataError::Integrity { .. }));
    }

    #[test]
    fn replayed_terminal_transition_replaces_admitted_record() {
        let mut authority = BTreeMap::new();
        authority.insert(RECEIPT, entry(RetainedEntryState::Retained, 0));
        let settled = entry(purge_user(), 1);
        let value = serde_json::to_vec(&settled).expect("serializes");
        admit_batch(&mut authority, &[retained_event(&settled, Some(value))])
            .expect("terminal transition accepted");
        assert_eq!(authority.get(&RECEIPT), Some(&settled));
    }

    #[tokio::test]
    async fn seed_sends_one_fcall_and_decodes_written_count() {
        let upsert = LuaRetainedUpsert::from_entry(&entry(RetainedEntryState::Retained, 0))
            .expect("encodes");
        let cmd = seed_trash_authority_cmd(keys().seed_trash_authority_keys(), &[upsert]);
        let args = command_args(&cmd);
        assert_eq!(args[1], FN_SEED_TRASH_AUTHORITY);
        assert_eq!(args[2], "2", "two KEYS");
        assert_eq!(args[5], "1", "one record");
        assert_eq!(args[6], "upsert");

        let transport = ScriptedTransport::new(vec![fcall(FN_SEED_TRASH_AUTHORITY, ok_count(1))]);
        let upsert = LuaRetainedUpsert::from_entry(&entry(RetainedEntryState::Retained, 0))
            .expect("encodes");
        let cmd = seed_trash_authority_cmd(keys().seed_trash_authority_keys(), &[upsert]);
        let written = execute_fcall(&transport, &cmd, OP_SEED, &ctx())
            .await
            .and_then(decode_seed_trash_reply)
            .expect("seed reply decodes");
        assert_eq!(written, 1);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn oversized_or_young_prune_requests_fail_before_any_command() {
        let transport = ScriptedTransport::new(vec![]);
        let error =
            prune_retained_receipts(&transport, &keys(), 0, &[], MAX_PRUNE_RECEIPTS + 1, &ctx())
                .await
                .expect_err("oversized receipt batch refused");
        assert!(matches!(error, SharedMetadataError::Storage { .. }));

        let receipts: Vec<Ino> = (1..=MAX_PRUNE_TRASH_ORPHANS as u64 + 1).collect();
        let error = prune_trash_orphans(
            &transport,
            &keys(),
            0,
            &[],
            MIN_TRASH_ORPHAN_AGE_SECS,
            &receipts,
            &ctx(),
        )
        .await
        .expect_err("oversized orphan batch refused");
        assert!(matches!(error, SharedMetadataError::Storage { .. }));

        let error = prune_trash_orphans(
            &transport,
            &keys(),
            0,
            &[],
            MIN_TRASH_ORPHAN_AGE_SECS - 1,
            &[RECEIPT],
            &ctx(),
        )
        .await
        .expect_err("too-young orphan prune refused");
        assert!(matches!(error, SharedMetadataError::Storage { .. }));
        assert_eq!(transport.remaining(), 0);
    }

    #[test]
    fn finalized_candidates_skip_retained_and_restored_records() {
        let entries = vec![
            entry(RetainedEntryState::Retained, 0),
            entry(purge_user(), 1),
            entry(
                RetainedEntryState::Restored {
                    parent: 1,
                    name: b"x".to_vec(),
                },
                1,
            ),
        ];
        assert_eq!(finalized_orphan_candidates(&entries), vec![RECEIPT]);
    }

    #[tokio::test]
    async fn stale_maintenance_epoch_maps_to_fenced_refusal() {
        let refusal = array(vec![
            bulk("err"),
            bulk("MAINTENANCE_FENCED"),
            bulk("policy_epoch_stale"),
            bulk("3"),
            bulk("4"),
        ]);
        let transport = ScriptedTransport::new(vec![fcall(FN_PRUNE_RECEIPTS, refusal)]);
        let error = prune_retained_receipts(&transport, &keys(), 3, &[], 8, &ctx())
            .await
            .expect_err("stale epoch refused");
        assert!(matches!(error, SharedMetadataError::MaintenanceFenced(_)));
        assert_eq!(transport.remaining(), 0);
    }

    fn local_engine(trash_days: u32) -> (tempfile::TempDir, RedbMetaEngine) {
        let temp = studiofs_test_support::workspace_target_tempdir("retained-sweep-");
        let engine = RedbMetaEngine::open(temp.path().join("meta.redb")).expect("open redb");
        use crate::engine::MetaFormat;
        let format = crate::schema::FormatInfo::new(
            "retained-sweep".to_string(),
            "retained-sweep-uuid".to_string(),
            crate::schema::FormatInfoDataStore {
                endpoint: "http://127.0.0.1:9000".to_string(),
                bucket: "retained-sweep-bucket".to_string(),
                access_key: "retained-sweep-access".to_string(),
                secret_key: "retained-sweep-secret".to_string(),
                region: String::new(),
            },
            4,
        )
        .expect("format info");
        engine.set_format_info(&format).expect("set format info");
        if trash_days > 0 {
            use crate::trash::MetaVolumeSettings;
            engine
                .compare_and_set_trash_days(0, trash_days)
                .expect("enable trash")
                .expect("settings revision advances");
        }
        (temp, engine)
    }

    /// `HGETALL` reply of `trash:auth` holding one record per entry (no companions).
    fn hgetall_reply(entries: &[RetainedEntry]) -> redis::Value {
        let mut items = Vec::new();
        for entry in entries {
            items.push(redis::Value::BulkString(
                entry.receipt.to_string().into_bytes(),
            ));
            items.push(redis::Value::BulkString(
                serde_json::to_vec(entry).expect("entry serializes"),
            ));
        }
        redis::Value::Array(items)
    }

    #[tokio::test]
    async fn lifecycle_sweep_settles_from_shared_authority_without_shared_writes() {
        let (_temp, local) = local_engine(7);
        let purged = RetainedEntry {
            version: 1,
            revision: 1,
            receipt: 60,
            inode: 1_060,
            original_parent: 1,
            original_name: b"gone.txt".to_vec(),
            deleted_at_unix_secs: 1_700_000_000,
            state: RetainedEntryState::PurgeRequested {
                reason: RetainedPurgeReason::User,
            },
        };
        // Only the HGETALL read is scripted: any shared write would panic the transport.
        let transport = ScriptedTransport::new(vec![Step::Query {
            command: "HGETALL",
            reply: Ok(hgetall_reply(std::slice::from_ref(&purged))),
        }]);
        let settled = Mutex::new(Vec::new());
        let sweep = run_retained_lifecycle_once(
            &transport,
            &keys(),
            &local,
            &Mutex::new(HashMap::new()),
            &AtomicU64::new(0),
            1_800_000_000,
            &ctx(),
            |_, _| panic!("no local retained entry exists, so nothing expires"),
            |receipt, _open| {
                settled.lock().expect("settled lock").push(receipt);
                Ok(RetainedSettlement::Settled)
            },
            |_, _, _| panic!("no local deferred orphans exist"),
        )
        .await
        .expect("sweep runs");

        assert_eq!(sweep.settled, 1, "the shared purge is settled locally");
        assert_eq!(*settled.lock().expect("settled lock"), vec![60]);
        assert_eq!(
            transport.remaining(),
            0,
            "the sweep issued no shared writes"
        );
    }

    #[tokio::test]
    async fn lifecycle_sweep_is_inert_when_trash_retention_is_disabled() {
        let (_temp, local) = local_engine(0);
        // No Redis command at all: the disabled policy returns before reading authority.
        let transport = ScriptedTransport::new(vec![]);
        let sweep = run_retained_lifecycle_once(
            &transport,
            &keys(),
            &local,
            &Mutex::new(HashMap::new()),
            &AtomicU64::new(0),
            1_800_000_000,
            &ctx(),
            |_, _| panic!("disabled trash never expires"),
            |_, _| panic!("disabled trash never settles"),
            |_, _, _| panic!("disabled trash never finalizes"),
        )
        .await
        .expect("sweep runs");
        assert_eq!(sweep, RetainedLifecycleSweep::default());
    }
}
