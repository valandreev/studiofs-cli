//! Redis upload-fragment ledger and payload deletion claims (SFS-1047 WU3).
//!
//! The upload worker records each fragment proof with `sfs_frag_upload_begin`
//! before its remote PUT and `sfs_frag_upload_confirm` after it. The Janitor
//! reconciles unconfirmed proofs with `sfs_frag_reconcile_claim` and
//! `sfs_frag_reconcile_finish`. It deletes an unreferenced object only after
//! `sfs_claim_uploaded_object_deletion` grants a fenced claim, and settles that
//! claim with `sfs_finish_uploaded_object_deletion`. Lua decides every
//! transition, while this module builds the commands, decodes replies strictly,
//! and maps refusals onto typed errors.
//!
//! [`UploadedFragmentLedger`](crate::snapshot_ports::UploadedFragmentLedger) is volume-bound on the PostgreSQL side, and its
//! deletion claims carry no volume identity, so [`RedisUploadLedger`](crate::redis_engine::upload_ledger::RedisUploadLedger) binds one
//! volume of a [`RedisEventLogAdapter`]. The trait is synchronous while the
//! adapter is asynchronous, so each call runs its command on a short-lived
//! current-thread runtime in a scoped thread. Callers on a runtime worker block
//! that worker for the call. A write is never re-sent after an unknown outcome.
//! A lost claim leaves the object `delete_pending` under a lease that expires,
//! so a later claim takes it over.

use std::future::Future;
use std::time::Duration;

use redis::{Cmd, Value};
use tokio_util::sync::CancellationToken;

use crate::JANITOR_DELETION_CLAIM_LEASE_SECS;
use crate::MetaError;
use crate::MetaResult;
use crate::compat::ClientCapabilities;
use crate::shared_metadata::error::SharedMetadataResult;
use crate::shared_metadata::types::{LeaseToken, RemoteCallContext};
use crate::snapshot_ports::{
    UploadedFragmentLedger, UploadedFragmentLedgerEntry, UploadedFragmentReconciliationClaim,
    UploadedFragmentReconciliationOutcome, UploadedObjectDeletionClaim,
    UploadedObjectDeletionOutcome,
};

use super::checkpoint::ttl_millis;
use super::keyspace::VolumeKeys;
use super::lua_library::{
    ArgList, FN_CLAIM_UPLOADED_OBJECT_DELETION, FN_FINISH_UPLOADED_OBJECT_DELETION,
    FN_FRAG_RECONCILE_CLAIM, FN_FRAG_RECONCILE_FINISH, FN_FRAG_UPLOAD_BEGIN,
    FN_FRAG_UPLOAD_CONFIRM, exact, fcall, field_i64, field_u64, malformed, refusal, split, text_of,
};
use super::settings::{execute_fcall, storage};
use super::shared_adapter::RedisEventLogAdapter;

/// Lease and retry window for reconciliation and deletion claims, in seconds.
const LEDGER_LEASE_SECS: u64 = JANITOR_DELETION_CLAIM_LEASE_SECS as u64;
/// Largest lease the Lua fenced-lease policy accepts (24 h).
const MAX_LEDGER_TTL: Duration = Duration::from_secs(24 * 60 * 60);
/// Fragments one reconcile claim may return (mirrors Lua `MAX_RECONCILE_FRAGMENTS`).
pub const RECONCILE_FRAGMENT_LIMIT: u32 = 256;
/// Bound on each synchronous ledger call; the transport enforces its own deadlines.
const LEDGER_CALL_TIMEOUT: Duration = Duration::from_secs(60);
/// Payload object ids pack `namespace << 39 | counter`.
const PAYLOAD_COUNTER_BITS: u32 = 39;
/// Largest namespace the Lua library accepts (mirrors `MAX_NAMESPACE`).
const MAX_PAYLOAD_NAMESPACE: u64 = (1 << 24) - 1;
const SHA256_HEX_LEN: usize = 64;

const OP_BEGIN: &str = "begin_fragment_uploads";
const OP_CONFIRM: &str = "confirm_fragment_uploads";
const OP_RECONCILE_CLAIM: &str = "claim_uploaded_fragment_reconciliation";
const OP_RECONCILE_FINISH: &str = "finish_uploaded_fragment_reconciliation";
const OP_DELETION_CLAIM: &str = "claim_uploaded_object_deletion";
const OP_DELETION_FINISH: &str = "finish_uploaded_object_deletion";

/// Builds `FCALL sfs_frag_upload_begin` (5 keys) for `entries`, grouped by object.
///
/// # Errors
///
/// Returns [`SharedMetadataError::Storage`](crate::shared_metadata::error::SharedMetadataError::Storage) when an entry cannot be encoded:
/// an object id without a payload namespace, an empty object key, or a
/// duplicate fragment within one object.
pub fn frag_upload_begin_cmd(
    keys: [&str; 5],
    entries: &[UploadedFragmentLedgerEntry],
) -> SharedMetadataResult<Cmd> {
    let objects = group_by_object(entries, OP_BEGIN)?;
    let mut args = ArgList::default();
    args.number(objects.len());
    for (object_id, fragments) in &objects {
        let (namespace, counter) = split_object_id(*object_id, OP_BEGIN)?;
        args.number(object_id)
            .number(namespace)
            .number(counter)
            .number(fragments.len());
        for entry in fragments {
            args.number(entry.fragment_index)
                .number(entry.expected_byte_length)
                .text(&sha256_hex(&entry.expected_sha256))
                .text(&entry.object_key);
        }
    }
    Ok(fcall(FN_FRAG_UPLOAD_BEGIN, &keys, args))
}

/// Builds `FCALL sfs_frag_upload_confirm` (4 keys) for `entries`.
///
/// # Errors
///
/// Returns [`SharedMetadataError::Storage`](crate::shared_metadata::error::SharedMetadataError::Storage) when `entries` is empty.
pub fn frag_upload_confirm_cmd(
    keys: [&str; 4],
    entries: &[UploadedFragmentLedgerEntry],
) -> SharedMetadataResult<Cmd> {
    if entries.is_empty() {
        return Err(storage(OP_CONFIRM, "confirmation batch is empty"));
    }
    let mut args = ArgList::default();
    args.number(entries.len());
    for entry in entries {
        args.number(entry.object_id)
            .number(entry.fragment_index)
            .number(entry.expected_byte_length)
            .text(&sha256_hex(&entry.expected_sha256));
    }
    Ok(fcall(FN_FRAG_UPLOAD_CONFIRM, &keys, args))
}

/// Builds `FCALL sfs_frag_reconcile_claim` (5 keys).
#[must_use]
pub fn frag_reconcile_claim_cmd(
    keys: [&str; 5],
    owner: &str,
    ttl_ms: u64,
    max_fragments: u32,
) -> Cmd {
    let mut args = ArgList::default();
    args.text(owner).number(ttl_ms).number(max_fragments);
    fcall(FN_FRAG_RECONCILE_CLAIM, &keys, args)
}

/// Builds `FCALL sfs_frag_reconcile_finish` (5 keys) for one claimed fragment.
#[must_use]
pub fn frag_reconcile_finish_cmd(
    keys: [&str; 5],
    owner: &str,
    claim: &UploadedFragmentReconciliationClaim,
    outcome: UploadedFragmentReconciliationOutcome,
    retry_ms: u64,
) -> Cmd {
    let entry = &claim.entry;
    let outcome = match outcome {
        UploadedFragmentReconciliationOutcome::RemoteConfirmed => "confirmed",
        UploadedFragmentReconciliationOutcome::Retryable => "retry",
    };
    let mut args = ArgList::default();
    args.text(owner)
        .number(claim.fencing_token)
        .number(entry.object_id)
        .number(entry.fragment_index)
        .number(entry.expected_byte_length)
        .text(&sha256_hex(&entry.expected_sha256))
        .text(&entry.object_key)
        .text(outcome)
        .number(retry_ms);
    fcall(FN_FRAG_RECONCILE_FINISH, &keys, args)
}

/// Builds `FCALL sfs_claim_uploaded_object_deletion` (10 keys). `capabilities`
/// are the maintenance capabilities of this binary, checked against the volume
/// protocol inside the script (SFS-1016). The script refuses unless `janitor`
/// is the live janitor lease.
#[must_use]
pub fn claim_uploaded_object_deletion_cmd(
    keys: [&str; 10],
    janitor: &LeaseToken,
    owner: &str,
    ttl_ms: u64,
    object_id: u64,
    capabilities: &[String],
) -> Cmd {
    let mut args = ArgList::default();
    args.text(&janitor.owner)
        .number(janitor.fencing_token)
        .text(owner)
        .number(ttl_ms)
        .number(object_id)
        .number(capabilities.len());
    for capability in capabilities {
        args.text(capability);
    }
    fcall(FN_CLAIM_UPLOADED_OBJECT_DELETION, &keys, args)
}

/// Builds `FCALL sfs_finish_uploaded_object_deletion` (3 keys).
#[must_use]
pub fn finish_uploaded_object_deletion_cmd(
    keys: [&str; 3],
    owner: &str,
    fencing_token: i64,
    object_id: u64,
    outcome: UploadedObjectDeletionOutcome,
) -> Cmd {
    let outcome = match outcome {
        UploadedObjectDeletionOutcome::Deleted => "deleted",
        UploadedObjectDeletionOutcome::Retryable => "retry",
    };
    let mut args = ArgList::default();
    args.text(owner)
        .number(fencing_token)
        .number(object_id)
        .text(outcome);
    fcall(FN_FINISH_UPLOADED_OBJECT_DELETION, &keys, args)
}

/// Decodes a `{"ok", count}` reply from begin or confirm.
///
/// # Errors
///
/// Returns the mapped refusal for `err`, or [`SharedMetadataError::Integrity`](crate::shared_metadata::error::SharedMetadataError::Integrity)
/// for a malformed reply.
pub fn decode_count_reply(value: Value, operation: &'static str) -> SharedMetadataResult<u64> {
    let (tag, fields) = split(value, operation)?;
    match tag.as_str() {
        "ok" => {
            exact(&fields, 1, operation)?;
            field_u64(&fields, 0, operation)
        }
        "err" => Err(refusal(operation, &fields)),
        _ => Err(malformed(operation, "unknown reply tag")),
    }
}

/// Decodes `sfs_frag_reconcile_claim`: `ok count` followed by six fields per
/// fragment (object id, fragment index, object key, length, SHA-256 hex, fence).
///
/// # Errors
///
/// Returns the mapped refusal for `err`, or [`SharedMetadataError::Integrity`](crate::shared_metadata::error::SharedMetadataError::Integrity)
/// for a malformed reply, including a fence below 1 or a digest that is not 64 hex characters.
pub fn decode_reconcile_claim_reply(
    value: Value,
    volume_id: i64,
) -> SharedMetadataResult<Vec<UploadedFragmentReconciliationClaim>> {
    let (tag, fields) = split(value, OP_RECONCILE_CLAIM)?;
    match tag.as_str() {
        "ok" => {
            let count = usize::try_from(field_u64(&fields, 0, OP_RECONCILE_CLAIM)?)
                .map_err(|_| malformed(OP_RECONCILE_CLAIM, "claim count is out of range"))?;
            let expected = count
                .checked_mul(6)
                .and_then(|n| n.checked_add(1))
                .ok_or_else(|| malformed(OP_RECONCILE_CLAIM, "claim count is out of range"))?;
            exact(&fields, expected, OP_RECONCILE_CLAIM)?;
            let mut claims = Vec::with_capacity(count);
            for chunk in fields[1..].as_chunks::<6>().0 {
                let object_id = parse_text::<u64>(chunk, 0, OP_RECONCILE_CLAIM)?;
                let fragment_index = parse_text::<u32>(chunk, 1, OP_RECONCILE_CLAIM)?;
                let object_key = text_field(chunk, 2, OP_RECONCILE_CLAIM)?;
                let expected_byte_length = parse_text::<u64>(chunk, 3, OP_RECONCILE_CLAIM)?;
                let expected_sha256 = parse_sha256(chunk, 4, OP_RECONCILE_CLAIM)?;
                let fencing_token = parse_text::<i64>(chunk, 5, OP_RECONCILE_CLAIM)?;
                if fencing_token < 1 {
                    return Err(malformed(OP_RECONCILE_CLAIM, "fence is not positive"));
                }
                claims.push(UploadedFragmentReconciliationClaim {
                    entry: UploadedFragmentLedgerEntry {
                        volume_id,
                        object_id,
                        fragment_index,
                        object_key,
                        expected_byte_length,
                        expected_sha256,
                    },
                    fencing_token,
                });
            }
            Ok(claims)
        }
        "err" => Err(refusal(OP_RECONCILE_CLAIM, &fields)),
        _ => Err(malformed(OP_RECONCILE_CLAIM, "unknown reply tag")),
    }
}

/// Decodes `sfs_claim_uploaded_object_deletion`: `claimed fence` or `protected`.
///
/// # Errors
///
/// Returns the mapped refusal for `err`, or [`SharedMetadataError::Integrity`](crate::shared_metadata::error::SharedMetadataError::Integrity)
/// for a malformed reply.
pub fn decode_deletion_claim_reply(
    value: Value,
) -> SharedMetadataResult<UploadedObjectDeletionClaim> {
    let (tag, fields) = split(value, OP_DELETION_CLAIM)?;
    match tag.as_str() {
        "claimed" => {
            exact(&fields, 1, OP_DELETION_CLAIM)?;
            let fencing_token = field_i64(&fields, 0, OP_DELETION_CLAIM)?;
            if fencing_token < 1 {
                return Err(malformed(OP_DELETION_CLAIM, "fence is not positive"));
            }
            Ok(UploadedObjectDeletionClaim::Claimed { fencing_token })
        }
        "protected" => {
            exact(&fields, 0, OP_DELETION_CLAIM)?;
            Ok(UploadedObjectDeletionClaim::Protected)
        }
        "err" => Err(refusal(OP_DELETION_CLAIM, &fields)),
        _ => Err(malformed(OP_DELETION_CLAIM, "unknown reply tag")),
    }
}

/// Decodes a `{"ok", n}` settlement reply (`n` is 0 for a stale fence, 1 when applied).
///
/// # Errors
///
/// Returns the mapped refusal for `err`, or [`SharedMetadataError::Integrity`](crate::shared_metadata::error::SharedMetadataError::Integrity)
/// for a malformed reply.
pub fn decode_settlement_reply(
    value: Value,
    operation: &'static str,
) -> SharedMetadataResult<bool> {
    let count = decode_count_reply(value, operation)?;
    match count {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(malformed(operation, "settlement count is not 0 or 1")),
    }
}

fn group_by_object<'a>(
    entries: &'a [UploadedFragmentLedgerEntry],
    operation: &'static str,
) -> SharedMetadataResult<std::collections::BTreeMap<u64, Vec<&'a UploadedFragmentLedgerEntry>>> {
    if entries.is_empty() {
        return Err(storage(operation, "upload batch is empty"));
    }
    let mut objects: std::collections::BTreeMap<u64, Vec<&UploadedFragmentLedgerEntry>> =
        std::collections::BTreeMap::new();
    for entry in entries {
        if entry.object_key.is_empty() {
            return Err(storage(operation, "fragment object key is empty"));
        }
        let fragments = objects.entry(entry.object_id).or_default();
        if fragments
            .iter()
            .any(|other| other.fragment_index == entry.fragment_index)
        {
            return Err(storage(
                operation,
                "duplicate fragment in one upload object",
            ));
        }
        fragments.push(entry);
    }
    Ok(objects)
}

fn split_object_id(object_id: u64, operation: &'static str) -> SharedMetadataResult<(u64, u64)> {
    let namespace = object_id >> PAYLOAD_COUNTER_BITS;
    if namespace == 0 || namespace > MAX_PAYLOAD_NAMESPACE {
        return Err(storage(
            operation,
            "object id has no valid payload namespace",
        ));
    }
    Ok((namespace, object_id & ((1 << PAYLOAD_COUNTER_BITS) - 1)))
}

fn sha256_hex(digest: &[u8; 32]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(SHA256_HEX_LEN);
    for byte in digest {
        // Writing to a String cannot fail.
        let _ = write!(out, "{byte:02x}");
    }
    out
}

fn parse_sha256(
    fields: &[Value],
    index: usize,
    operation: &'static str,
) -> SharedMetadataResult<[u8; 32]> {
    let text = text_field(fields, index, operation)?;
    if text.len() != SHA256_HEX_LEN || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(malformed(operation, "digest is not 64 hex characters"));
    }
    let mut digest = [0_u8; 32];
    for (slot, pair) in digest.iter_mut().zip(text.as_bytes().as_chunks::<2>().0) {
        let pair =
            std::str::from_utf8(pair).map_err(|_| malformed(operation, "digest is not ASCII"))?;
        *slot = u8::from_str_radix(pair, 16)
            .map_err(|_| malformed(operation, "digest is not hexadecimal"))?;
    }
    Ok(digest)
}

fn text_field(
    fields: &[Value],
    index: usize,
    operation: &'static str,
) -> SharedMetadataResult<String> {
    fields
        .get(index)
        .and_then(text_of)
        .ok_or_else(|| malformed(operation, "reply field is not text"))
}

fn parse_text<T: std::str::FromStr>(
    fields: &[Value],
    index: usize,
    operation: &'static str,
) -> SharedMetadataResult<T> {
    text_field(fields, index, operation)?
        .parse::<T>()
        .map_err(|_| malformed(operation, "reply field is not a valid number"))
}

fn ledger_ctx() -> RemoteCallContext {
    RemoteCallContext::with_timeout(LEDGER_CALL_TIMEOUT, CancellationToken::new())
}

fn lease_ttl_ms() -> SharedMetadataResult<u64> {
    ttl_millis(
        Duration::from_secs(LEDGER_LEASE_SECS),
        MAX_LEDGER_TTL,
        OP_RECONCILE_CLAIM,
    )
}

/// Volume-bound [`UploadedFragmentLedger`] over one [`RedisEventLogAdapter`] volume.
#[derive(Clone, Copy)]
pub struct RedisUploadLedger<'a> {
    adapter: &'a RedisEventLogAdapter,
    volume_id: i64,
}

impl std::fmt::Debug for RedisUploadLedger<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisUploadLedger")
            .field("volume_id", &self.volume_id)
            .finish_non_exhaustive()
    }
}

impl RedisEventLogAdapter {
    /// Returns the upload ledger of `volume_id` on this adapter.
    #[must_use]
    pub fn upload_ledger(&self, volume_id: i64) -> RedisUploadLedger<'_> {
        RedisUploadLedger {
            adapter: self,
            volume_id,
        }
    }
}

impl RedisUploadLedger<'_> {
    fn keys(&self) -> SharedMetadataResult<VolumeKeys> {
        self.adapter.volume_keys(self.volume_id)
    }

    /// [`UploadedFragmentLedger::claim_uploaded_object_deletion`] fenced by the
    /// held janitor lease `janitor`. A stale or foreign lease is refused by the
    /// script as [`MetaError::JanitorLeaseLost`] with no write.
    ///
    /// # Errors
    ///
    /// Returns the mapped script refusal or transport error.
    pub fn claim_uploaded_object_deletion_under(
        &self,
        janitor: &LeaseToken,
        object_id: u64,
        owner: &str,
    ) -> MetaResult<UploadedObjectDeletionClaim> {
        let keys = self.keys()?;
        let transport = self.adapter.transport();
        let owner = owner.to_owned();
        run_sync(async move {
            let ttl_ms = lease_ttl_ms()?;
            // The binary's own maintenance capabilities, as the PostgreSQL fence uses.
            let capabilities: Vec<String> = ClientCapabilities::current()
                .maintain
                .into_iter()
                .map(str::to_owned)
                .collect();
            let cmd = claim_uploaded_object_deletion_cmd(
                keys.claim_uploaded_object_deletion_keys(),
                janitor,
                &owner,
                ttl_ms,
                object_id,
                &capabilities,
            );
            let reply = execute_fcall(transport, &cmd, OP_DELETION_CLAIM, &ledger_ctx()).await?;
            decode_deletion_claim_reply(reply)
        })
    }

    fn check_volume(&self, entries: &[UploadedFragmentLedgerEntry]) -> MetaResult<()> {
        if entries
            .iter()
            .any(|entry| entry.volume_id != self.volume_id)
        {
            return Err(MetaError::Storage(
                "snapshot upload volume identity mismatch".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Runs one ledger future on a scoped thread with its own current-thread runtime,
/// so the synchronous port never nests a runtime inside the caller's runtime.
pub(super) fn run_sync<T: Send>(
    future: impl Future<Output = SharedMetadataResult<T>> + Send,
) -> MetaResult<T> {
    std::thread::scope(|scope| {
        let worker = scope.spawn(move || -> MetaResult<T> {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|error| MetaError::Storage(format!("upload ledger runtime: {error}")))?;
            Ok(runtime.block_on(future)?)
        });
        worker.join().unwrap_or_else(|_| {
            Err(MetaError::Storage(
                "upload ledger worker panicked".to_owned(),
            ))
        })
    })
}

impl UploadedFragmentLedger for RedisUploadLedger<'_> {
    fn fragment_ledger_volume_id(&self) -> MetaResult<crate::snapshot::VolumeId> {
        Ok(self.volume_id)
    }

    fn claim_uploaded_fragment_reconciliation(
        &self,
        owner: &str,
    ) -> MetaResult<Vec<UploadedFragmentReconciliationClaim>> {
        let keys = self.keys()?;
        let transport = self.adapter.transport();
        let owner = owner.to_owned();
        let volume_id = self.volume_id;
        run_sync(async move {
            let ttl_ms = lease_ttl_ms()?;
            let cmd = frag_reconcile_claim_cmd(
                keys.frag_reconcile_claim_keys(),
                &owner,
                ttl_ms,
                RECONCILE_FRAGMENT_LIMIT,
            );
            let reply = execute_fcall(transport, &cmd, OP_RECONCILE_CLAIM, &ledger_ctx()).await?;
            decode_reconcile_claim_reply(reply, volume_id)
        })
    }

    fn finish_uploaded_fragment_reconciliation(
        &self,
        owner: &str,
        claim: &UploadedFragmentReconciliationClaim,
        outcome: UploadedFragmentReconciliationOutcome,
    ) -> MetaResult<()> {
        let keys = self.keys()?;
        let transport = self.adapter.transport();
        let owner = owner.to_owned();
        let claim = claim.clone();
        run_sync(async move {
            let retry_ms = lease_ttl_ms()?;
            let cmd = frag_reconcile_finish_cmd(
                keys.frag_reconcile_finish_keys(),
                &owner,
                &claim,
                outcome,
                retry_ms,
            );
            let reply = execute_fcall(transport, &cmd, OP_RECONCILE_FINISH, &ledger_ctx()).await?;
            // A stale claim is a zero-write no-op, as in the PostgreSQL ledger.
            decode_settlement_reply(reply, OP_RECONCILE_FINISH).map(|_| ())
        })
    }

    /// Claims are fenced by the janitor lease, which this binding does not hold;
    /// use [`RedisUploadLedger::claim_uploaded_object_deletion_under`].
    fn claim_uploaded_object_deletion(
        &self,
        _object_id: u64,
        _owner: &str,
    ) -> MetaResult<UploadedObjectDeletionClaim> {
        Err(MetaError::JanitorLeaseLost)
    }

    fn finish_uploaded_object_deletion(
        &self,
        object_id: u64,
        owner: &str,
        fencing_token: i64,
        outcome: UploadedObjectDeletionOutcome,
    ) -> MetaResult<()> {
        let keys = self.keys()?;
        let transport = self.adapter.transport();
        let owner = owner.to_owned();
        run_sync(async move {
            let cmd = finish_uploaded_object_deletion_cmd(
                keys.finish_uploaded_object_deletion_keys(),
                &owner,
                fencing_token,
                object_id,
                outcome,
            );
            let reply = execute_fcall(transport, &cmd, OP_DELETION_FINISH, &ledger_ctx()).await?;
            decode_settlement_reply(reply, OP_DELETION_FINISH).map(|_| ())
        })
    }

    fn begin_fragment_upload(&self, entry: &UploadedFragmentLedgerEntry) -> MetaResult<()> {
        self.begin_fragment_uploads(std::slice::from_ref(entry))
    }

    fn begin_fragment_uploads(&self, entries: &[UploadedFragmentLedgerEntry]) -> MetaResult<()> {
        self.check_volume(entries)?;
        if entries.is_empty() {
            return Ok(());
        }
        let keys = self.keys()?;
        let transport = self.adapter.transport();
        let owned = entries.to_vec();
        run_sync(async move {
            let cmd = frag_upload_begin_cmd(keys.frag_upload_begin_keys(), &owned)?;
            let reply = execute_fcall(transport, &cmd, OP_BEGIN, &ledger_ctx()).await?;
            decode_count_reply(reply, OP_BEGIN).map(|_| ())
        })
    }

    fn confirm_fragment_uploaded(&self, entry: &UploadedFragmentLedgerEntry) -> MetaResult<()> {
        self.confirm_fragment_uploads(std::slice::from_ref(entry))
    }

    fn confirm_fragment_uploads(&self, entries: &[UploadedFragmentLedgerEntry]) -> MetaResult<()> {
        self.check_volume(entries)?;
        if entries.is_empty() {
            return Ok(());
        }
        let keys = self.keys()?;
        let transport = self.adapter.transport();
        let owned = entries.to_vec();
        run_sync(async move {
            let cmd = frag_upload_confirm_cmd(keys.frag_upload_confirm_keys(), &owned)?;
            let reply = execute_fcall(transport, &cmd, OP_CONFIRM, &ledger_ctx()).await?;
            decode_count_reply(reply, OP_CONFIRM).map(|_| ())
        })
    }
}

#[cfg(test)]
mod tests;
