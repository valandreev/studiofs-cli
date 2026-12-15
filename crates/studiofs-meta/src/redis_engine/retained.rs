//! Redis retained trash authority: load seeding and the lifecycle sweep
//! (SFS-1047 WU2).
//!
//! `trash:auth` holds one record per retained receipt. Lua validates every
//! write: a seed admits records only into an active volume and is idempotent.
//! Expiry, settlement and orphan finalization stay local (redb), exactly as on
//! PostgreSQL, so the sweep reads shared authority and never writes it.
//!
//! Receipt and trash-orphan pruning is deferred (not implemented). PostgreSQL
//! never deletes `trash_entry_authority` or publication receipts in production,
//! and an age-only orphan rule could drop authority a client's unsettled purge
//! still needs.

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
    MetaVolumeSettings, RETAINED_RECEIPT_XATTR, RetainedEntry, decode_retained_entry,
};

use super::keyspace::VolumeKeys;
use super::lua_library::{LuaRetainedUpsert, decode_seed_trash_reply, seed_trash_authority_cmd};
use super::settings::{execute_fcall, integrity, list_retained_authority};
use super::transport::RedisCommandTransport;

const OP_SEED: &str = "seed_retained_authority";

/// Records per `sfs_seed_trash_authority` call (the script's own cap).
pub const MAX_SEED_TRASH_RECORDS: usize = 4_096;

/// Derives the retained authority records of a loaded volume (`studiofs load`).
///
/// Checkpoint records are admitted as they stand. Each later batch (version
/// above `checkpoint_version`) replays through the same transition rules that
/// publication applies, with the expiry revision check disabled, as on
/// PostgreSQL. The caller sends the records with [`send_seed_chunk`], one
/// [`seed_chunks`] item per call, so it can renew its lease between calls.
///
/// # Errors
///
/// [`SharedMetadataError::Integrity`] for an undecodable checkpoint, event, or
/// record, or a removal of an admitted receipt.
pub fn retained_authority_upserts<'a, I>(
    checkpoint: &[u8],
    checkpoint_version: i64,
    events: I,
) -> SharedMetadataResult<Vec<LuaRetainedUpsert>>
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
    Ok(upserts)
}

/// Splits records into `FCALL`s of at most [`MAX_SEED_TRASH_RECORDS`] each. An
/// empty authority still yields one call, so the volume state is checked.
pub fn seed_chunks(upserts: &[LuaRetainedUpsert]) -> Vec<&[LuaRetainedUpsert]> {
    if upserts.is_empty() {
        vec![upserts]
    } else {
        upserts.chunks(MAX_SEED_TRASH_RECORDS).collect()
    }
}

/// Sends one [`seed_chunks`] item to `sfs_seed_trash_authority` and returns the
/// number of records newly written. A record already present must be identical,
/// so a rerun after a partial failure writes nothing.
///
/// # Errors
///
/// Typed refusals (`VOLUME_NOT_ACTIVE`, `RETAINED_CONFLICTING_TRANSITION`), an
/// integrity error for a conflicting existing record, and transport errors.
pub async fn send_seed_chunk(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    chunk: &[LuaRetainedUpsert],
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<u64> {
    let cmd = seed_trash_authority_cmd(keys.seed_trash_authority_keys(), chunk);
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
        reason = "the janitor loop calls the sweep through the CLI adapter"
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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::redis_engine::keyspace::RedisKeyPrefix;
    use crate::redis_engine::lua_library::FN_SEED_TRASH_AUTHORITY;
    use crate::redis_engine::publish::test_support::{
        ScriptedTransport, Step, array, bulk, command_args, durable,
    };
    use crate::trash::{RetainedEntryState, RetainedPurgeReason};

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
    async fn seed_chunks_records_into_calls_of_at_most_the_script_cap() {
        let upserts: Vec<LuaRetainedUpsert> = (0..=MAX_SEED_TRASH_RECORDS as u64)
            .map(|i| {
                let record = RetainedEntry {
                    receipt: 1_000 + i,
                    ..entry(RetainedEntryState::Retained, 0)
                };
                LuaRetainedUpsert::from_entry(&record).expect("encodes")
            })
            .collect();
        let transport = ScriptedTransport::new(vec![
            fcall(FN_SEED_TRASH_AUTHORITY, ok_count(4_096)),
            fcall(FN_SEED_TRASH_AUTHORITY, ok_count(1)),
        ]);
        let chunks = seed_chunks(&upserts);
        assert_eq!(chunks.len(), 2, "one call per script cap");
        let mut written = 0;
        for chunk in chunks {
            written += send_seed_chunk(&transport, &keys(), chunk, &ctx())
                .await
                .expect("chunked seed succeeds");
        }
        assert_eq!(written, 4_097, "two calls, every record counted once");
        assert_eq!(transport.remaining(), 0, "exactly two FCALLs");
    }

    #[tokio::test]
    async fn empty_seed_still_sends_one_call() {
        let transport = ScriptedTransport::new(vec![fcall(FN_SEED_TRASH_AUTHORITY, ok_count(0))]);
        let chunks = seed_chunks(&[]);
        assert_eq!(chunks.len(), 1, "an empty seed still checks the volume");
        let written = send_seed_chunk(&transport, &keys(), chunks[0], &ctx())
            .await
            .expect("empty seed succeeds");
        assert_eq!(written, 0);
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
