//! Redis Function library `studiofs_meta_v1`: the embedded Lua source, typed
//! `FCALL` builders for its twelve functions, and strict reply decoders that
//! map every refusal code onto its [`SharedMetadataError`](crate::shared_metadata::error::SharedMetadataError) variant.
//!
//! Protocol: `docs/architecture/redis-metadata-keyspace-protocol.md` sections
//! 3 and 4. Every ARGV layout here mirrors the positional cursor of
//! `lua/studiofs_meta_v1.lua`; change both together.

use std::fmt;

use redis::{Cmd, Value};

use super::keyspace::sha256_hex_16;
use crate::engine::UpgradeRequiredReason;
use crate::schema::Ino;
use crate::shared_metadata::error::{
    MaintenanceFenceReason, PublicationFenceReason, RedactedBackendMessage,
    RetainedAuthorityRejection, SharedMetadataError,
};
use crate::shared_metadata::types::PublicationFence;
use crate::trash::{RetainedEntry, RetainedEntryState, RetainedPurgeReason, VolumeSettings};

/// Embedded `studiofs_meta_v1` Redis Function library source.
pub const STUDIOFS_META_V1_SOURCE: &str = include_str!("lua/studiofs_meta_v1.lua");

/// `FCALL` name of the 19-key publication function.
pub const FN_PUBLISH_EVENT_BATCH: &str = "sfs_publish_event_batch";
/// `FCALL` name of the read-only publication-session validation.
pub const FN_VALIDATE_PUBLICATION_SESSION: &str = "sfs_validate_publication_session";
/// `FCALL` name of the AOF barrier touch.
pub const FN_TOUCH_AOF_BARRIER: &str = "sfs_touch_aof_barrier";
/// `FCALL` name of session registration.
pub const FN_REGISTER_SESSION: &str = "sfs_register_session";
/// `FCALL` name of session renewal.
pub const FN_RENEW_SESSION: &str = "sfs_renew_session";
/// `FCALL` name of session close.
pub const FN_CLOSE_SESSION: &str = "sfs_close_session";
/// `FCALL` name of the read-only session listing.
pub const FN_LIST_SESSIONS: &str = "sfs_list_sessions";
/// `FCALL` name of bounded expired-session pruning.
pub const FN_PRUNE_EXPIRED_SESSIONS: &str = "sfs_prune_expired_sessions";
/// Most session records one `sfs_list_sessions` reply may carry (mirrors Lua `MAX_LISTED_SESSIONS`).
pub const MAX_LISTED_SESSIONS: usize = 256;
/// Most sessions one `sfs_prune_expired_sessions` call may delete (mirrors Lua `MAX_PRUNE_SESSIONS`).
pub const MAX_PRUNE_SESSIONS: usize = 128;
/// `FCALL` name of the client-slot acknowledgement release.
pub const FN_RELEASE_CLIENT_ACK: &str = "sfs_release_client_ack";
/// `FCALL` name of client-slot and allocator-namespace reservation.
pub const FN_RESERVE_COUNTER: &str = "sfs_reserve_counter";
/// `FCALL` name of the payload upload watermark advance.
pub const FN_ADVANCE_WATERMARK: &str = "sfs_advance_watermark";
/// `FCALL` name of the volume-settings compare-and-set.
pub const FN_CAS_VOLUME_SETTINGS: &str = "sfs_cas_volume_settings";
/// `FCALL` name of the S3 settings update.
pub const FN_UPDATE_S3_SETTINGS: &str = "sfs_update_s3_settings";
/// `FCALL` name of the bounded event-log prune.
pub const FN_PRUNE_EVENT_LOG: &str = "sfs_prune_event_log";
/// `FCALL` name of the checkpoint publisher lease claim or renewal.
pub const FN_CLAIM_CHECKPOINT_LEASE: &str = "sfs_claim_checkpoint_lease";
/// `FCALL` name of the checkpoint publisher lease release.
pub const FN_RELEASE_CHECKPOINT_LEASE: &str = "sfs_release_checkpoint_lease";
/// `FCALL` name of the fenced checkpoint generation staging.
pub const FN_BEGIN_CHECKPOINT: &str = "sfs_begin_checkpoint";
/// `FCALL` name of one fenced 1 MiB checkpoint chunk upload.
pub const FN_PUT_CHECKPOINT_CHUNK: &str = "sfs_put_checkpoint_chunk";
/// `FCALL` name of the atomic checkpoint index switch.
pub const FN_COMMIT_CHECKPOINT: &str = "sfs_commit_checkpoint";
/// `FCALL` name of compatible checkpoint selection and reader pinning.
pub const FN_PIN_CHECKPOINT: &str = "sfs_pin_checkpoint";
/// `FCALL` name of the checkpoint reader pin release.
pub const FN_UNPIN_CHECKPOINT: &str = "sfs_unpin_checkpoint";
/// `FCALL` name of one bounded retired-checkpoint reclamation step.
pub const FN_REAP_CHECKPOINT: &str = "sfs_reap_checkpoint";
/// `FCALL_RO` name of the read-only atomic checkpoint commit classification.
pub const FN_CHECKPOINT_COMMIT_STATUS: &str = "sfs_checkpoint_commit_status";

/// Acquires or takes over the Janitor lock (`gc:lock`) with a fencing token.
pub const FN_JANITOR_LOCK_ACQUIRE: &str = "sfs_janitor_lock_acquire";
/// Renews a live Janitor lock held by `(owner, fencing_token)`.
pub const FN_JANITOR_LOCK_RENEW: &str = "sfs_janitor_lock_renew";
/// Releases a live Janitor lock held by `(owner, fencing_token)` as a tombstone.
pub const FN_JANITOR_LOCK_RELEASE: &str = "sfs_janitor_lock_release";
/// Read-only check that `(owner, fencing_token)` holds the Janitor lock.
pub const FN_JANITOR_LOCK_VALIDATE: &str = "sfs_janitor_lock_validate";
/// Read-only `gc:lock` snapshot with server time, for ambiguous-outcome reconciliation.
pub const FN_JANITOR_LOCK_READ: &str = "sfs_janitor_lock_read";
/// Read-only maintenance-activity probe over the Janitor and expiry indexes.
pub const FN_MAINTENANCE_ACTIVITY: &str = "sfs_maintenance_activity";
/// Atomic feature cutover: policy epoch CAS over a re-checked readiness read.
pub const FN_EXECUTE_FEATURE_CUTOVER: &str = "sfs_execute_feature_cutover";
/// `FCALL` name of the atomic `{global}` volume identity reservation.
pub const FN_RESERVE_VOLUME_IDENTITY: &str = "sfs_reserve_volume_identity";
/// `FCALL` name of the atomic `{global}` volume identity release (init rollback).
pub const FN_RELEASE_VOLUME_IDENTITY: &str = "sfs_release_volume_identity";
/// `FCALL` name of atomic `{v:<id>}` volume init staging (`format_info` + `settings` + `init_token`).
pub const FN_STAGE_VOLUME_INIT: &str = "sfs_stage_volume_init";
/// `FCALL` name of fenced `{v:<id>}` volume activation (`init_token` CAS -> `meta=active`).
pub const FN_ACTIVATE_VOLUME: &str = "sfs_activate_volume";
/// `FCALL` name of atomic `{v:<id>}` volume init abort / activation-status fence.
pub const FN_ABORT_VOLUME_INIT: &str = "sfs_abort_volume_init";
/// `FCALL` name of the `{v:<id>}` destroy fence (`meta.state` -> `destroying`).
pub const FN_BEGIN_DESTROY: &str = "sfs_begin_destroy";
/// `FCALL` name of atomic `{global}` layout registry commit with lock & downgrade check.
pub const FN_COMMIT_LAYOUT: &str = "sfs_commit_layout";
/// `FCALL_RO` name of the read-only file-lock lease lookup.
pub const FN_READ_FILE_LOCK: &str = "sfs_read_file_lock";
/// `FCALL` name of the fenced file-lock acquire.
pub const FN_ACQUIRE_FILE_LOCK: &str = "sfs_acquire_file_lock";
/// `FCALL` name of the fenced file-lock renew.
pub const FN_RENEW_FILE_LOCK: &str = "sfs_renew_file_lock";
/// `FCALL` name of the file-lock release.
pub const FN_RELEASE_FILE_LOCK: &str = "sfs_release_file_lock";
/// `FCALL` name of the bounded expired file-lock pruner.
pub const FN_PRUNE_EXPIRED_LOCKS: &str = "sfs_prune_expired_locks";
/// `FCALL` name of upload-fragment registration, with the watermark fence.
pub const FN_FRAG_UPLOAD_BEGIN: &str = "sfs_frag_upload_begin";
/// `FCALL` name of upload-fragment proof confirmation.
pub const FN_FRAG_UPLOAD_CONFIRM: &str = "sfs_frag_upload_confirm";
/// `FCALL` name of the bounded reconcile claim over uploading objects.
pub const FN_FRAG_RECONCILE_CLAIM: &str = "sfs_frag_reconcile_claim";
/// `FCALL` name of one fenced reconcile finish.
pub const FN_FRAG_RECONCILE_FINISH: &str = "sfs_frag_reconcile_finish";
/// `FCALL` name of the fenced object deletion claim.
pub const FN_CLAIM_UPLOADED_OBJECT_DELETION: &str = "sfs_claim_uploaded_object_deletion";
/// `FCALL` name of the fenced object deletion settlement.
pub const FN_FINISH_UPLOADED_OBJECT_DELETION: &str = "sfs_finish_uploaded_object_deletion";

/// Seeds `trash:auth` for a loaded volume (2 keys).
pub const FN_SEED_TRASH_AUTHORITY: &str = "sfs_seed_trash_authority";
/// Installs a loaded volume's policy, counters and head (6 keys).
pub const FN_RESTORE_VOLUME_BEGIN: &str = "sfs_restore_volume_begin";
/// Appends one page of a loaded volume's event tail (3 keys).
pub const FN_RESTORE_EVENT_PAGE: &str = "sfs_restore_event_page";
/// Seeds a loaded volume's current object references (4 keys).
pub const FN_RESTORE_REACHABILITY: &str = "sfs_restore_reachability";

/// Read-only Janitor eligibility flags per object.
pub const FN_JANITOR_PROTECTION: &str = "sfs_janitor_protection";
/// Read-only bounded page of GC candidates.
pub const FN_GC_CANDIDATE_PAGE: &str = "sfs_gc_candidate_page";
/// Batch fenced Janitor deletion claims.
pub const FN_CLAIM_OBJECT_DELETIONS: &str = "sfs_claim_object_deletions";
/// Batch deletion settlement under per-object fences.
pub const FN_SETTLE_OBJECT_DELETIONS: &str = "sfs_settle_object_deletions";
/// Bounded fence pruning under the Janitor lock.
pub const FN_PRUNE_DELETION_FENCES: &str = "sfs_prune_deletion_fences";
/// Abandoned-upload retirement, dry-run capable.
pub const FN_RETIRE_ABANDONED_UPLOADS: &str = "sfs_retire_abandoned_uploads";
/// Fenced Janitor sweep checkpoint save.
pub const FN_SAVE_SWEEP_CHECKPOINT: &str = "sfs_save_sweep_checkpoint";

/// Payload object ids pack `namespace << 39 | counter`.
const PAYLOAD_COUNTER_BITS: u32 = 39;
/// Mask extracting the payload counter from an object id.
const PAYLOAD_COUNTER_MASK: u64 = (1 << PAYLOAD_COUNTER_BITS) - 1;

const OP_PUBLISH: &str = "publish_event_batch";
const OP_VALIDATE: &str = "validate_publication_session";
const OP_TOUCH: &str = "touch_aof_barrier";
const OP_REGISTER: &str = "register_session";
const OP_RENEW: &str = "renew_session";
const OP_CLOSE: &str = "close_session";
const OP_RELEASE: &str = "release_client_ack";
const OP_RESERVE: &str = "reserve_counter";
const OP_WATERMARK: &str = "advance_watermark";
const OP_CAS: &str = "cas_volume_settings";
const OP_S3: &str = "update_s3_settings";
const OP_PRUNE: &str = "prune_event_log";
const OP_RESERVE_VOL_ID: &str = "reserve_volume_identity";
const OP_RELEASE_VOL_ID: &str = "release_volume_identity";
const OP_STAGE_VOL_INIT: &str = "stage_volume_init";
const OP_ACTIVATE_VOL: &str = "activate_volume";
const OP_ABORT_VOL_INIT: &str = "abort_volume_init";
const OP_BEGIN_DESTROY: &str = "begin_destroy";
const OP_COMMIT_LAYOUT: &str = "commit_layout";
const OP_SEED_TRASH: &str = "seed_retained_authority";
const OP_RESTORE_BEGIN: &str = "restore_volume_begin";
const OP_RESTORE_EVENTS: &str = "restore_event_page";
const OP_RESTORE_REACHABILITY: &str = "restore_reachability";

/// Returns the SHA-256 checksum (16 hex characters) of the embedded source.
///
/// Recorded in `P:{global}:layout` and compared on connect, so a changed
/// library is detected before any `FCALL` runs against it.
#[must_use]
pub fn studiofs_meta_v1_checksum() -> String {
    sha256_hex_16(STUDIOFS_META_V1_SOURCE.as_bytes())
}

/// One domain event in a publication batch, already encoded for the event log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LuaPublishEvent {
    /// Wire event-type tag (`et`).
    pub event_type: u16,
    /// Encoded event payload (`ep`), opaque to Lua.
    pub payload: Vec<u8>,
}

/// State of a retained-receipt authority record for one upsert.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LuaRetainedState {
    /// Initial shared admission (`Retained`, revision 0).
    Retained,
    /// Terminal transition to `Restored` (revision 1).
    Restored,
    /// Terminal transition to `PurgeRequested(User)` (revision 1).
    PurgeUser,
    /// Terminal transition to `PurgeRequested(Expired)` (revision 1).
    PurgeExpired {
        /// Shared settings revision the expiry was judged under.
        settings_revision: u64,
    },
}

impl LuaRetainedState {
    fn from_domain(state: &RetainedEntryState) -> Self {
        match state {
            RetainedEntryState::Retained => Self::Retained,
            RetainedEntryState::Restored { .. } => Self::Restored,
            RetainedEntryState::PurgeRequested {
                reason: RetainedPurgeReason::User,
            } => Self::PurgeUser,
            RetainedEntryState::PurgeRequested {
                reason: RetainedPurgeReason::Expired { settings_revision },
            } => Self::PurgeExpired {
                settings_revision: *settings_revision,
            },
        }
    }

    const fn wire_name(&self) -> &'static str {
        match self {
            Self::Retained => "retained",
            Self::Restored => "restored",
            Self::PurgeUser => "purge_user",
            Self::PurgeExpired { .. } => "purge_expired",
        }
    }

    const fn revision_text(&self) -> &'static str {
        match self {
            Self::Retained => "0",
            _ => "1",
        }
    }
}

/// One retained-receipt authority upsert (`trash:auth` single-winner CAS).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LuaRetainedUpsert {
    /// Receipt directory inode (the `trash:auth` field).
    pub receipt: Ino,
    /// Retained payload inode, indexed as `i:<inode>`.
    pub inode: Ino,
    /// Target authority state.
    pub state: LuaRetainedState,
    /// 16-hex digest of the immutable entry fields; see [`retained_base_hash`].
    pub base_hash: String,
    /// Raw serialized `RetainedEntry` stored at `trash:auth[receipt]`.
    pub record: Vec<u8>,
}

impl LuaRetainedUpsert {
    /// Builds the upsert for one `RetainedEntry` in its serialized form.
    ///
    /// # Errors
    ///
    /// Returns the serialization error if the entry cannot be encoded.
    pub fn from_entry(entry: &RetainedEntry) -> Result<Self, serde_json::Error> {
        Ok(Self {
            receipt: entry.receipt,
            inode: entry.inode,
            state: LuaRetainedState::from_domain(&entry.state),
            base_hash: retained_base_hash(entry),
            record: serde_json::to_vec(entry)?,
        })
    }
}

/// Digest of the immutable `RetainedEntry` fields, used by Lua to accept only a
/// `Retained(rev 0) -> Restored | PurgeRequested(rev 1)` change of state.
///
/// Lua cannot run SHA-256, so the digest is computed here from every field the
/// transition must not change: version, receipt, inode, original parent and
/// name, and deletion time.
#[must_use]
pub fn retained_base_hash(entry: &RetainedEntry) -> String {
    let name: String = entry
        .original_name
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let canonical = format!(
        "{}|{}|{}|{}|{}|{}",
        entry.version,
        entry.receipt,
        entry.inode,
        entry.original_parent,
        name,
        entry.deleted_at_unix_secs,
    );
    sha256_hex_16(canonical.as_bytes())
}

/// One trash-authority operation of a publication batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LuaTrashOp {
    /// Admit or settle one retained receipt.
    Upsert(LuaRetainedUpsert),
    /// Refuse removal of the retained receipt xattr on `ino`.
    RejectXattrRemoval {
        /// Inode losing the xattr.
        ino: Ino,
    },
    /// Refuse removal of `ino` when it is a receipt or a retained payload.
    CheckInodeRemoval {
        /// Inode being removed or displaced.
        ino: Ino,
    },
}

/// One ACL projection write of a publication batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LuaAclOp {
    /// Set `field` (`<ino>:<principal>`) to `access_level`.
    Set {
        /// ACL hash field.
        field: String,
        /// Access level byte.
        access_level: u8,
    },
    /// Remove `field`.
    Delete {
        /// ACL hash field.
        field: String,
    },
}

/// Full replacement of the payload object set referenced by one inode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LuaInodeObjectReplace {
    /// Inode whose object references are replaced.
    pub inode: Ino,
    /// Object ids referenced by the inode after this batch.
    pub object_ids: Vec<u64>,
}

/// One publication batch: its events and the projections they carry.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LuaPublishBatch {
    /// Events in application order.
    pub events: Vec<LuaPublishEvent>,
    /// Trash-authority operations.
    pub trash_ops: Vec<LuaTrashOp>,
    /// ACL projection writes.
    pub acl_ops: Vec<LuaAclOp>,
    /// Object-reference replacements, one per changed inode.
    pub inode_replacements: Vec<LuaInodeObjectReplace>,
}

/// Quiescent payload upload watermark to advance monotonically.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LuaPayloadWatermark {
    /// 24-bit payload allocator namespace.
    pub namespace: u32,
    /// Exclusive upper bound of counters whose upload begins are recorded.
    pub acked_through: u64,
}

/// Request for `sfs_publish_event_batch` (19 KEYS).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LuaPublishRequest {
    /// Publication fence (format, write requirement, epoch, session).
    pub fence: PublicationFence,
    /// Client slot whose acknowledgement proves idempotency.
    pub client_slot: u64,
    /// Sequence number of this publication within `client_slot`.
    pub slot_seq: u64,
    /// Canonical 16-hex-char SHA-256 fingerprint of the publication payload,
    /// stored in `client:ack[slot]` so reusing `slot_seq` with different events
    /// is rejected instead of returning a false duplicate acknowledgement.
    pub request_fingerprint: String,
    /// Client identity recorded on every event (at most 128 bytes).
    pub client_id: String,
    /// Client-observed timestamp in milliseconds.
    pub client_timestamp_ms: i64,
    /// Idempotency digest for retained trash publications, if any.
    pub retained_publication_digest: Option<[u8; 32]>,
    /// Optional quiescent payload upload watermark.
    pub payload_watermark: Option<LuaPayloadWatermark>,
    /// One or more batches published atomically.
    pub batches: Vec<LuaPublishBatch>,
}

/// Settings change carried by a volume-settings publication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LuaSettingsEvent {
    /// Replacement serialized `VolumeSettings` payload.
    pub next_payload: Vec<u8>,
    /// Client identity recorded on the `SetVolumeSettings` event.
    pub client_id: String,
    /// Client-observed timestamp in milliseconds.
    pub client_timestamp_ms: i64,
    /// Wire event-type tag of the `SetVolumeSettings` event.
    pub event_type: u16,
    /// Encoded `SetVolumeSettings` event payload.
    pub event_payload: Vec<u8>,
}

/// Request for `sfs_cas_volume_settings` (6 KEYS).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LuaSettingsCasRequest {
    /// Publication fence.
    pub fence: PublicationFence,
    /// Revision the caller read; the CAS commits only on an exact match.
    pub expected_revision: u64,
    /// Settings replacement and its event.
    pub change: LuaSettingsEvent,
}

/// Request for `sfs_update_s3_settings` (7 KEYS).
#[derive(Clone, PartialEq, Eq)]
pub struct LuaS3UpdateRequest {
    /// Publication fence.
    pub fence: PublicationFence,
    /// Immutable volume UUID the caller expects.
    pub expected_uuid: String,
    /// Exact serialized `FormatInfo` JSON previously read; compared atomically in Phase 1.
    pub expected_format_info: Vec<u8>,
    /// Replacement serialized `FormatInfo` JSON.
    pub next_format_info: Vec<u8>,
    /// Optional settings revision CAS + change (trash-days update) committed with it.
    pub settings: Option<(u64, LuaSettingsEvent)>,
}

impl std::fmt::Debug for LuaS3UpdateRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LuaS3UpdateRequest")
            .field("expected_format_info", &"<redacted>")
            .field("next_format_info", &"<redacted>")
            .field("has_settings", &self.settings.is_some())
            .finish_non_exhaustive()
    }
}

/// Request for `sfs_register_session` (3 KEYS).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LuaRegisterSession {
    /// New session identity.
    pub session_id: String,
    /// Owner label.
    pub owner: String,
    /// Client build identifier.
    pub build: String,
    /// Capabilities as a JSON array or object.
    pub capabilities_json: String,
    /// Lease duration in milliseconds.
    pub ttl_ms: u64,
    /// Policy epoch expected by the caller; validated atomically against `meta.publication_epoch`.
    pub expected_policy_epoch: u64,
}

/// Request for `sfs_renew_session` (4 KEYS).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LuaRenewSession {
    /// Session to renew.
    pub session_id: String,
    /// Owner that must match the stored session.
    pub owner: String,
    /// Fencing token the caller holds (enforced in barrier mode).
    pub fencing_token: i64,
    /// New lease duration in milliseconds.
    pub ttl_ms: u64,
    /// `true` fails closed on expiry or token mismatch instead of reacquiring.
    pub require_live: bool,
    /// Policy epoch expected by the caller; validated atomically against `meta.publication_epoch` and stored session.
    pub expected_policy_epoch: u64,
}

/// Request for `sfs_release_client_ack` (4 KEYS).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LuaReleaseClientAck {
    /// Publication fence of the releasing session.
    pub fence: PublicationFence,
    /// Client slot to release.
    pub client_slot: u64,
    /// Final sequence the owner confirmed; must equal the stored value.
    pub final_slot_seq: u64,
}

/// Request for `sfs_prune_event_log` (7 KEYS).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LuaPruneRequest {
    /// Policy epoch the maintenance actor validated.
    pub maintenance_epoch: u64,
    /// Maximum batches to prune in this step (the script caps it at 64).
    pub max_batches: u32,
    /// Maintenance capabilities declared by the acting binary, checked atomically
    /// against `proto.requirements_json.maintain` in Phase 1.
    pub maintain_capabilities: Vec<String>,
}

/// Which counter `sfs_reserve_counter` allocates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LuaCounterReservation {
    /// One client slot, seeded with `0:0:0:0` acknowledgement.
    ClientSlot,
    /// Two consecutive allocator namespaces.
    AllocatorNamespaces,
}

/// Successful `sfs_publish_event_batch` reply, or its idempotent duplicate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LuaPublishReply {
    /// `true` when the reply is an idempotent duplicate with zero writes.
    pub deduplicated: bool,
    /// `true` when `client:ack[slot]` is now at the requested `slot_seq`
    /// (`true` for fresh commits and slot-sequence duplicates; `false` for
    /// receipt-digest duplicates that performed zero writes to `client:ack`).
    pub slot_seq_acked: bool,
    /// First batch version of the publication.
    pub first_batch_version: i64,
    /// Last batch version of the publication.
    pub last_batch_version: i64,
    /// Number of batches in the publication.
    pub batch_count: u32,
    /// Volume head version after the publication.
    pub head_version: i64,
    /// Published checkpoint version.
    pub checkpoint_version: i64,
    /// Cumulative encoded event payload bytes.
    pub total_event_payload_bytes: i64,
    /// Event payload bytes covered by the checkpoint.
    pub checkpoint_total_event_bytes: i64,
    /// Checkpoint age in milliseconds, `None` when the script cannot know it.
    pub checkpoint_age_ms: Option<i64>,
    /// Exact RESP bytes of the stream entries published (zero for duplicates).
    pub total_wire_bytes: i64,
}

/// Reply of a volume-settings compare-and-set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LuaSettingsCasReply {
    /// The update committed at `batch_version`.
    Applied {
        /// Batch version of the `SetVolumeSettings` event.
        batch_version: i64,
    },
    /// The stored revision differed; nothing was written.
    RevisionConflict {
        /// Authoritative settings the caller must rebase on.
        current: VolumeSettings,
    },
}

/// Reply of `sfs_update_s3_settings`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LuaS3UpdateReply {
    /// The update committed.
    Applied {
        /// Batch version of the settings event, when one was appended.
        batch_version: Option<i64>,
        /// New settings revision, when settings changed.
        settings_revision: Option<u64>,
    },
    /// The stored `format_info` changed concurrently; nothing was written.
    FormatInfoConflict,
    /// The stored settings revision changed concurrently; nothing was written.
    SettingsRevisionConflict {
        /// Authoritative settings to rebase the `trash_days` patch on.
        current: VolumeSettings,
    },
}

/// Reply of register, renew and close.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LuaSessionReply {
    /// Fencing token now held by the session.
    pub fencing_token: i64,
    /// Policy epoch recorded on the session by the server.
    pub policy_epoch: u64,
    /// Server clock at the operation, in milliseconds.
    pub now_ms: i64,
    /// Lease expiry on the server clock, in milliseconds.
    pub lease_expires_at_ms: i64,
}

/// Reply of `sfs_reserve_counter`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LuaReserveReply {
    /// Newly reserved client slot.
    ClientSlot(u64),
    /// Two consecutive allocator namespaces.
    AllocatorNamespaces {
        /// First namespace.
        first: u64,
        /// Second namespace.
        second: u64,
    },
}

/// Request for `sfs_stage_volume_init` (3 `{v:<id>}` KEYS).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LuaStageVolumeInit {
    /// Unique per-attempt nonce fenced into `settings.init_token`.
    pub init_token: String,
    /// Serialized `FormatInfo` JSON bytes.
    pub format_json: Vec<u8>,
    /// Initial `VolumeSettings` revision.
    pub settings_revision: u64,
    /// Serialized `VolumeSettings` JSON bytes.
    pub settings_json: Vec<u8>,
}

/// Request for `sfs_activate_volume` (4 `{v:<id>}` KEYS).
#[derive(Clone, PartialEq, Eq)]
pub struct LuaActivateVolume {
    /// Unique per-attempt nonce that must match `settings.init_token`.
    pub init_token: String,
    /// Numeric volume ID.
    pub volume_id: i64,
    /// Volume name.
    pub name: String,
    /// Volume UUID string.
    pub uuid: String,
    /// Initial shared metadata format version.
    pub metadata_format_version: u16,
    /// Initial write requirement level.
    pub write_requirement: u16,
    /// Server-clock creation timestamp returned by `sfs_stage_volume_init`.
    pub created_at_ms: i64,
    /// Whether transparent encryption is enabled (`meta.encryption_enabled`).
    pub encryption_enabled: bool,
    /// Persisted encryption envelope format version.
    pub encryption_format_version: u16,
    /// Active key ID (`meta.active_crypto_key_id` and the `crypto:keys` field).
    pub active_crypto_key_id: u32,
    /// Canonical JSON of the active key record stored in `crypto:keys`.
    ///
    /// Contains key material, so the `Debug` implementation redacts it.
    pub crypto_key_json: String,
}

impl fmt::Debug for LuaActivateVolume {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LuaActivateVolume")
            .field("init_token", &"<redacted>")
            .field("volume_id", &self.volume_id)
            .field("name", &self.name)
            .field("uuid", &self.uuid)
            .field("metadata_format_version", &self.metadata_format_version)
            .field("write_requirement", &self.write_requirement)
            .field("created_at_ms", &self.created_at_ms)
            .field("encryption_enabled", &self.encryption_enabled)
            .field("encryption_format_version", &self.encryption_format_version)
            .field("active_crypto_key_id", &self.active_crypto_key_id)
            .field("crypto_key_json", &"<redacted>")
            .finish()
    }
}

/// Request for `sfs_abort_volume_init` (3 `{v:<id>}` KEYS).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LuaAbortVolumeInit {
    /// Unique per-attempt nonce that was staged into `settings.init_token`.
    pub init_token: String,
    /// Numeric volume ID.
    pub volume_id: i64,
    /// Volume name.
    pub name: String,
    /// Volume UUID string.
    pub uuid: String,
}

/// Outcome of `sfs_abort_volume_init`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LuaAbortVolumeInitReply {
    /// Server atomically deleted `format_info` and `settings` (destroying `init_token`),
    /// guaranteeing any delayed `sfs_activate_volume(init_token)` will be rejected.
    Aborted,
    /// Volume was already activated on the server (`meta.state == "active"` matching
    /// `(volume_id, name, uuid)`); zero keys were deleted.
    AlreadyActive,
}

/// One component entry committed into `P:{global}:layout` via `sfs_commit_layout`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LuaLayoutComponentEntry {
    /// Registry field name (e.g. `"redis_core"`).
    pub name: String,
    /// Expected layout version (`>= 1`).
    pub version: u32,
    /// Lowercase 16-hex SHA-256 checksum.
    pub checksum: String,
}

/// Request for `sfs_commit_layout` (2 `{global}` KEYS).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LuaCommitLayoutRequest {
    /// Exclusive install-lock token held in `P:{global}:layout:lock`.
    pub lock_token: String,
    /// Complete set of layout components to validate and stamp atomically.
    pub components: Vec<LuaLayoutComponentEntry>,
}

/// Reply of `sfs_prune_event_log`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LuaPruneReply {
    /// Event-stream rows removed by this step.
    pub pruned_rows: i64,
    /// Event-log prune floor after this step.
    pub event_log_prune_floor: i64,
    /// Safe target floor observed in the same atomic step: the published
    /// baseline checkpoint version bounded by retained snapshot sources and cuts.
    pub safe_target_floor: i64,
    /// Cumulative pruned event rows on the volume after this step.
    pub total_pruned_rows: i64,
    /// Whether this step deleted batches and advanced the floor. `false` means
    /// nothing was eligible and the script performed zero writes.
    pub advanced: bool,
}

#[derive(Default)]
pub(super) struct ArgList(Vec<Vec<u8>>);

impl ArgList {
    pub(super) fn bytes(&mut self, value: &[u8]) -> &mut Self {
        self.0.push(value.to_vec());
        self
    }

    pub(super) fn text(&mut self, value: &str) -> &mut Self {
        self.bytes(value.as_bytes())
    }

    pub(super) fn number(&mut self, value: impl std::fmt::Display) -> &mut Self {
        self.text(&value.to_string())
    }
}

pub(super) fn fcall(function: &str, keys: &[&str], args: ArgList) -> Cmd {
    let mut cmd = redis::cmd("FCALL");
    cmd.arg(function).arg(keys.len());
    for key in keys {
        cmd.arg(*key);
    }
    for arg in args.0 {
        cmd.arg(arg);
    }
    cmd
}

pub(super) fn push_fence(args: &mut ArgList, fence: &PublicationFence) {
    args.number(fence.expected_format_version)
        .number(fence.write_requirement)
        .number(fence.policy_epoch)
        .text(&fence.session_id.to_string())
        .text(&fence.session_owner)
        .number(fence.session_fencing_token);
}

/// Encodes one `upsert` trash record (eight arguments, as `parse_trash` reads them).
fn encode_upsert(args: &mut ArgList, upsert: &LuaRetainedUpsert) {
    args.text("upsert")
        .number(upsert.receipt)
        .number(upsert.inode)
        .text(upsert.state.wire_name());
    match &upsert.state {
        LuaRetainedState::PurgeExpired { settings_revision } => {
            args.number(settings_revision);
        }
        _ => {
            args.text("");
        }
    }
    args.text(upsert.state.revision_text())
        .text(&upsert.base_hash)
        .bytes(&upsert.record);
}

fn encode_trash(args: &mut ArgList, op: &LuaTrashOp) {
    match op {
        LuaTrashOp::Upsert(upsert) => encode_upsert(args, upsert),
        LuaTrashOp::RejectXattrRemoval { ino } => {
            args.text("reject_xattr_removal")
                .text("")
                .number(ino)
                .text("")
                .text("")
                .text("")
                .text("")
                .text("");
        }
        LuaTrashOp::CheckInodeRemoval { ino } => {
            args.text("check_inode_removal")
                .text("")
                .number(ino)
                .text("")
                .text("")
                .text("")
                .text("")
                .text("");
        }
    }
}

fn encode_acl(args: &mut ArgList, op: &LuaAclOp) {
    match op {
        LuaAclOp::Set {
            field,
            access_level,
        } => {
            args.text("set").text(field).number(access_level);
        }
        LuaAclOp::Delete { field } => {
            args.text("del").text(field).text("");
        }
    }
}

fn encode_publish(request: &LuaPublishRequest) -> ArgList {
    let mut args = ArgList::default();
    push_fence(&mut args, &request.fence);
    args.number(request.client_slot)
        .number(request.slot_seq)
        .text(&request.request_fingerprint)
        .text(&request.client_id)
        .number(request.client_timestamp_ms);
    match &request.retained_publication_digest {
        Some(digest) => args.bytes(digest),
        None => args.text(""),
    };
    match &request.payload_watermark {
        Some(watermark) => args
            .number(watermark.namespace)
            .number(watermark.acked_through),
        None => args.text("").text(""),
    };
    args.number(request.batches.len());
    for batch in &request.batches {
        args.number(batch.events.len());
        for event in &batch.events {
            args.number(event.event_type).bytes(&event.payload);
        }
        args.number(batch.trash_ops.len());
        for op in &batch.trash_ops {
            encode_trash(&mut args, op);
        }
        args.number(batch.acl_ops.len());
        for op in &batch.acl_ops {
            encode_acl(&mut args, op);
        }
        args.number(batch.inode_replacements.len());
        for replacement in &batch.inode_replacements {
            args.number(replacement.inode)
                .number(replacement.object_ids.len());
            for object_id in &replacement.object_ids {
                args.number(object_id)
                    .number(object_id >> PAYLOAD_COUNTER_BITS)
                    .number(object_id & PAYLOAD_COUNTER_MASK);
            }
        }
    }
    args
}

/// Builds `FCALL sfs_publish_event_batch` with the 19 keys in protocol order.
///
/// `keys` comes from `VolumeKeys::publish_event_batch_keys`.
#[must_use]
pub fn publish_event_batch_cmd(keys: [&str; 19], request: &LuaPublishRequest) -> Cmd {
    fcall(FN_PUBLISH_EVENT_BATCH, &keys, encode_publish(request))
}

// Reuse v1's exact validation and commit functions without changing the
// installed library checksum. Duplicate acknowledgements take precedence
// over the head condition when recovering a lost reply.
fn publication_script() -> String {
    let source = STUDIOFS_META_V1_SOURCE;
    let start = source.find("local COUNTER_LIMIT =").expect("v1 constants");
    let end = source
        .find("local function validate_session_validate(")
        .expect("v1 publication end");
    source[start..end].to_owned()
}

pub(super) fn publish_tier_cmd(keys: [&str; 19], request: &LuaPublishRequest, head: u64) -> Cmd {
    static SCRIPT: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        let mut script = publication_script();
        script.push_str(
            r#"
local expected = table.remove(ARGV)
return guarded(function(keys,args)
    local reply,commit = publish_validate(keys,args)
    if not commit then return reply end
    local found = redis.call('HGET',keys[1],'version')
    if found ~= expected then
        return {'err','CAS_CONFLICT','tier_head',expected,found}
    end
    return nil,commit
end)(KEYS,ARGV)
"#,
        );
        script
    });
    let mut cmd = redis::cmd("EVAL");
    cmd.arg(SCRIPT.as_str()).arg(keys.len()).arg(&keys[..]);
    for arg in encode_publish(request).0 {
        cmd.arg(arg);
    }
    cmd.arg(head);
    cmd
}

pub(super) fn publish_attachment_cmd(
    volume: &super::keyspace::VolumeKeys,
    request: &LuaPublishRequest,
    tier: Option<u64>,
    cut: crate::shared_metadata::types::AttachmentCut,
) -> Cmd {
    let keys = volume.publish_event_batch_keys();
    static SCRIPT: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        let mut script = publication_script();
        script.push_str(
            r#"
local revision = table.remove(ARGV)
local head = table.remove(ARGV)
local expected = table.remove(ARGV)
local state = table.remove(KEYS)
return guarded(function(keys,args)
    local reply,commit = publish_validate(keys,args)
    if not commit then return reply end
    local found = redis.call('HGET',keys[1],'version')
    if expected ~= '' and found ~= expected then
        return {'err','CAS_CONFLICT','tier_head',expected,found}
    end
    if found ~= head then return {'err','CAS_CONFLICT','attachment_head',head,found} end
    expect_type('attachment state',state,'string')
    local actual = redis.call('GETRANGE',state,0,19)
    local function decimal(header)
        if header == '' then return '0' end
        if #header ~= 20 or not header:match('^BYV1%d+$') then bad('attachment revision') end
        local digits = header:sub(5):gsub('^0+', '')
        return digits == '' and '0' or digits
    end
    if (revision == '' and redis.call('EXISTS',state) ~= 0)
       or (revision ~= '' and (actual ~= revision or redis.call('PTTL',state) ~= -1)) then
        return {'err','CAS_CONFLICT','attachment_revision',decimal(revision),decimal(actual)}
    end
    return nil,commit
end)(KEYS,ARGV)
"#,
        );
        script
    });
    let mut cmd = redis::cmd("EVAL");
    cmd.arg(SCRIPT.as_str()).arg(keys.len() + 1).arg(&keys[..]);
    cmd.arg(format!(
        "{}:byos:v1",
        volume
            .meta
            .strip_suffix(":meta")
            .expect("volume metadata key")
    ));
    for arg in encode_publish(request).0 {
        cmd.arg(arg);
    }
    cmd.arg(tier.map(|n| n.to_string()).unwrap_or_default())
        .arg(cut.head)
        .arg(
            cut.revision
                .map(|r| format!("BYV1{r:016}"))
                .unwrap_or_default(),
        );
    cmd
}

/// Builds `FCALL sfs_validate_publication_session` (3 keys, read-only).
#[must_use]
pub fn validate_publication_session_cmd(keys: [&str; 3], fence: &PublicationFence) -> Cmd {
    let mut args = ArgList::default();
    push_fence(&mut args, fence);
    fcall(FN_VALIDATE_PUBLICATION_SESSION, &keys, args)
}

/// Builds `FCALL sfs_touch_aof_barrier` (2 keys).
#[must_use]
pub fn touch_aof_barrier_cmd(keys: [&str; 2]) -> Cmd {
    fcall(FN_TOUCH_AOF_BARRIER, &keys, ArgList::default())
}

/// Builds `FCALL sfs_register_session` (3 keys).
#[must_use]
pub fn register_session_cmd(keys: [&str; 3], request: &LuaRegisterSession) -> Cmd {
    let mut args = ArgList::default();
    args.text(&request.session_id)
        .text(&request.owner)
        .text(&request.build)
        .text(&request.capabilities_json)
        .number(request.ttl_ms)
        .number(request.expected_policy_epoch);
    fcall(FN_REGISTER_SESSION, &keys, args)
}

/// Builds `FCALL sfs_renew_session` (4 keys).
#[must_use]
pub fn renew_session_cmd(keys: [&str; 4], request: &LuaRenewSession) -> Cmd {
    let mut args = ArgList::default();
    args.text(&request.session_id)
        .text(&request.owner)
        .number(request.fencing_token)
        .number(request.ttl_ms)
        .text(if request.require_live { "1" } else { "0" })
        .number(request.expected_policy_epoch);
    fcall(FN_RENEW_SESSION, &keys, args)
}

/// Builds `FCALL sfs_close_session` (3 keys).
#[must_use]
pub fn close_session_cmd(keys: [&str; 3], session_id: &str, owner: &str) -> Cmd {
    let mut args = ArgList::default();
    args.text(session_id).text(owner);
    fcall(FN_CLOSE_SESSION, &keys, args)
}

/// Builds `FCALL sfs_list_sessions` (2 keys: `meta`, `sess:data`; read-only).
#[must_use]
pub fn list_sessions_cmd(keys: [&str; 2]) -> Cmd {
    fcall(FN_LIST_SESSIONS, &keys, ArgList::default())
}

/// Builds `FCALL sfs_prune_expired_sessions` (3 keys: `meta`, `sess:data`, `sess:exp`).
#[must_use]
pub fn prune_expired_sessions_cmd(keys: [&str; 3], retention_ms: u64, max_sessions: u64) -> Cmd {
    let mut args = ArgList::default();
    args.number(retention_ms).number(max_sessions);
    fcall(FN_PRUNE_EXPIRED_SESSIONS, &keys, args)
}

/// Builds `FCALL sfs_release_client_ack` (4 keys).
#[must_use]
pub fn release_client_ack_cmd(keys: [&str; 4], request: &LuaReleaseClientAck) -> Cmd {
    let mut args = ArgList::default();
    push_fence(&mut args, &request.fence);
    args.number(request.client_slot)
        .number(request.final_slot_seq);
    fcall(FN_RELEASE_CLIENT_ACK, &keys, args)
}

/// Builds `FCALL sfs_reserve_counter` (3 keys).
#[must_use]
pub fn reserve_counter_cmd(keys: [&str; 3], reservation: LuaCounterReservation) -> Cmd {
    let mut args = ArgList::default();
    args.text(match reservation {
        LuaCounterReservation::ClientSlot => "client_slot",
        LuaCounterReservation::AllocatorNamespaces => "allocator_namespaces",
    });
    fcall(FN_RESERVE_COUNTER, &keys, args)
}

/// Builds `FCALL sfs_advance_watermark` (2 keys).
#[must_use]
pub fn advance_watermark_cmd(keys: [&str; 2], namespace: u32, acked_through: u64) -> Cmd {
    let mut args = ArgList::default();
    args.number(namespace).number(acked_through);
    fcall(FN_ADVANCE_WATERMARK, &keys, args)
}

/// Builds `FCALL sfs_cas_volume_settings` (6 keys).
#[must_use]
pub fn cas_volume_settings_cmd(keys: [&str; 6], request: &LuaSettingsCasRequest) -> Cmd {
    let mut args = ArgList::default();
    push_fence(&mut args, &request.fence);
    args.number(request.expected_revision)
        .text(&request.change.client_id)
        .number(request.change.client_timestamp_ms)
        .number(request.change.event_type)
        .bytes(&request.change.event_payload)
        .bytes(&request.change.next_payload);
    fcall(FN_CAS_VOLUME_SETTINGS, &keys, args)
}

/// Builds `FCALL sfs_update_s3_settings` (7 keys, always 16 ARGV).
#[must_use]
pub fn update_s3_settings_cmd(keys: [&str; 7], request: &LuaS3UpdateRequest) -> Cmd {
    let mut args = ArgList::default();
    push_fence(&mut args, &request.fence);
    args.text(&request.expected_uuid)
        .bytes(&request.expected_format_info)
        .bytes(&request.next_format_info);
    match &request.settings {
        Some((expected_revision, change)) => {
            args.text("1")
                .number(*expected_revision)
                .bytes(&change.next_payload)
                .text(&change.client_id)
                .number(change.client_timestamp_ms)
                .number(change.event_type)
                .bytes(&change.event_payload);
        }
        None => {
            args.text("0")
                .text("")
                .text("")
                .text("")
                .text("")
                .text("")
                .text("");
        }
    }
    fcall(FN_UPDATE_S3_SETTINGS, &keys, args)
}

/// Builds `FCALL sfs_prune_event_log` (7 keys).
#[must_use]
pub fn prune_event_log_cmd(keys: [&str; 7], request: &LuaPruneRequest) -> Cmd {
    let mut args = ArgList::default();
    args.number(request.maintenance_epoch)
        .number(request.max_batches)
        .number(request.maintain_capabilities.len());
    for capability in &request.maintain_capabilities {
        args.text(capability);
    }
    fcall(FN_PRUNE_EVENT_LOG, &keys, args)
}

/// Builds `FCALL sfs_seed_trash_authority` (2 keys: `meta`, `trash:auth`).
#[must_use]
pub fn seed_trash_authority_cmd(keys: [&str; 2], upserts: &[LuaRetainedUpsert]) -> Cmd {
    let mut args = ArgList::default();
    args.number(upserts.len());
    for upsert in upserts {
        encode_upsert(&mut args, upsert);
    }
    fcall(FN_SEED_TRASH_AUTHORITY, &keys, args)
}

/// Arguments of `sfs_restore_volume_begin`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LuaRestoreBegin {
    /// UUID the fresh target volume must have.
    pub volume_uuid: String,
    /// Dumped checkpoint version; head and prune floor move there.
    pub checkpoint_version: u64,
    /// Dumped policy epoch.
    pub policy_epoch: u64,
    /// Dumped write requirement.
    pub write_requirement: u16,
    /// Dumped policy requirements, encoded as `proto.requirements_json`.
    pub requirements_json: String,
    /// Audit actor recorded in `proto` and `proto:hist`.
    pub actor: String,
    /// Last issued client slot; `counters.next_client_slot`, which stores the
    /// last issued value, is raised to at least this.
    pub last_client_slot: u64,
    /// Last issued allocator namespace; `counters.next_allocator_namespace`,
    /// which stores the last issued value, is raised to at least this.
    pub last_allocator_namespace: u64,
}

/// Builds `FCALL sfs_restore_volume_begin` (6 keys).
#[must_use]
pub fn restore_volume_begin_cmd(keys: [&str; 6], request: &LuaRestoreBegin) -> Cmd {
    let mut args = ArgList::default();
    args.text(&request.volume_uuid)
        .number(request.checkpoint_version)
        .number(request.policy_epoch)
        .number(request.write_requirement)
        .text(&request.requirements_json)
        .text(&request.actor)
        .number(request.last_client_slot)
        .number(request.last_allocator_namespace);
    fcall(FN_RESTORE_VOLUME_BEGIN, &keys, args)
}

/// One restored event for `sfs_restore_event_page`. `Debug` omits the payload.
#[derive(Clone, PartialEq, Eq)]
pub struct LuaRestoredEvent<'a> {
    /// Dense batch version.
    pub batch_version: u64,
    /// Wire event type tag.
    pub event_type: u16,
    /// Encoded event payload.
    pub payload: &'a [u8],
    /// Publishing client, empty when unknown.
    pub client_id: &'a str,
    /// Publishing client's timestamp in ms, 0 when unknown.
    pub client_timestamp_ms: u64,
}

impl std::fmt::Debug for LuaRestoredEvent<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LuaRestoredEvent")
            .field("batch_version", &self.batch_version)
            .field("event_type", &self.event_type)
            .field("payload_len", &self.payload.len())
            .finish_non_exhaustive()
    }
}

/// Builds `FCALL sfs_restore_event_page` (3 keys) appending `events` after `expected_head`.
#[must_use]
pub fn restore_event_page_cmd(
    keys: [&str; 3],
    volume_uuid: &str,
    expected_head: u64,
    events: &[LuaRestoredEvent<'_>],
) -> Cmd {
    let mut args = ArgList::default();
    args.text(volume_uuid)
        .number(expected_head)
        .number(events.len());
    for event in events {
        args.number(event.batch_version)
            .number(event.event_type)
            .bytes(event.payload)
            .text(event.client_id)
            .number(event.client_timestamp_ms);
    }
    fcall(FN_RESTORE_EVENT_PAGE, &keys, args)
}

/// Builds `FCALL sfs_restore_reachability` (4 keys): the object IDs each inode
/// references at the restored head, as `(inode, objects)` pairs.
#[must_use]
pub fn restore_reachability_cmd(
    keys: [&str; 4],
    volume_uuid: &str,
    references: &[(u64, Vec<u64>)],
) -> Cmd {
    let mut args = ArgList::default();
    args.text(volume_uuid).number(references.len());
    for (inode, objects) in references {
        args.number(*inode).number(objects.len());
        for object in objects {
            args.number(*object);
        }
    }
    fcall(FN_RESTORE_REACHABILITY, &keys, args)
}

/// Builds `FCALL sfs_reserve_volume_identity` (4 `{global}` keys), recording
/// `owner` (the attempt's init token) as the reservation owner.
#[must_use]
pub fn reserve_volume_identity_cmd(
    keys: [&str; 4],
    volume_id: i64,
    name: &str,
    uuid: &str,
    owner: &str,
) -> Cmd {
    let mut args = ArgList::default();
    args.number(volume_id).text(name).text(uuid).text(owner);
    fcall(FN_RESERVE_VOLUME_IDENTITY, &keys, args)
}

/// Builds `FCALL sfs_release_volume_identity` (4 `{global}` keys); the script
/// refuses with zero writes unless `owner` still owns the reservation and a live
/// destroy claim, if any, is `claim` (`""` for an init rollback or reclaim).
#[must_use]
pub fn release_volume_identity_cmd(
    keys: [&str; 4],
    volume_id: i64,
    name: &str,
    uuid: &str,
    owner: &str,
) -> Cmd {
    let mut args = ArgList::default();
    args.number(volume_id).text(name).text(uuid).text(owner);
    fcall(FN_RELEASE_VOLUME_IDENTITY, &keys, args)
}

/// Builds `FCALL sfs_stage_volume_init` (3 `{v:<id>}` keys).
#[must_use]
pub fn stage_volume_init_cmd(keys: [&str; 3], request: &LuaStageVolumeInit) -> Cmd {
    let mut args = ArgList::default();
    args.text(&request.init_token)
        .bytes(&request.format_json)
        .number(request.settings_revision)
        .bytes(&request.settings_json);
    fcall(FN_STAGE_VOLUME_INIT, &keys, args)
}

/// Builds `FCALL sfs_activate_volume` (4 `{v:<id>}` keys, including `crypto:keys`).
#[must_use]
pub fn activate_volume_cmd(keys: [&str; 4], request: &LuaActivateVolume) -> Cmd {
    let mut args = ArgList::default();
    args.text(&request.init_token)
        .number(request.volume_id)
        .text(&request.name)
        .text(&request.uuid)
        .number(request.metadata_format_version)
        .number(request.write_requirement)
        .number(request.created_at_ms)
        .number(u8::from(request.encryption_enabled))
        .number(request.encryption_format_version)
        .number(request.active_crypto_key_id)
        .text(&request.crypto_key_json);
    fcall(FN_ACTIVATE_VOLUME, &keys, args)
}

/// Builds `FCALL sfs_abort_volume_init` (3 `{v:<id>}` keys).
#[must_use]
pub fn abort_volume_init_cmd(keys: [&str; 3], request: &LuaAbortVolumeInit) -> Cmd {
    let mut args = ArgList::default();
    args.text(&request.init_token)
        .number(request.volume_id)
        .text(&request.name)
        .text(&request.uuid);
    fcall(FN_ABORT_VOLUME_INIT, &keys, args)
}

/// What `sfs_begin_destroy` fences.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum DestroyFence<'a> {
    /// Any active volume without a live session lease (`studiofs destroy`),
    /// only while its stored `format_info` is exactly `expected_format`.
    Destroy {
        /// The stored `format_info` bytes the operator confirmed.
        expected_format: &'a [u8],
    },
    /// Only an init that stopped before its head-0 checkpoint and whose stage is
    /// at least `min_age_ms` old by server time.
    Reclaim {
        /// Minimum stage age, so an init that is still running is never fenced.
        min_age_ms: u64,
    },
}

/// Outcome of `sfs_begin_destroy`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BeginDestroyReply {
    /// The volume is `destroying` (now or already).
    Fenced,
    /// Reclaim mode only: the volume is seeded; nothing was written.
    Seeded,
}

// `format_info` carries S3 credentials, so the fence is never printed.
impl std::fmt::Debug for DestroyFence<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Destroy { .. } => formatter.write_str("Destroy { .. }"),
            Self::Reclaim { min_age_ms } => formatter
                .debug_struct("Reclaim")
                .field("min_age_ms", min_age_ms)
                .finish(),
        }
    }
}

/// Builds `FCALL sfs_begin_destroy` (4 keys: `meta`, `sess:exp`, `settings`,
/// `format_info`).
#[must_use]
pub fn begin_destroy_cmd(
    keys: [&str; 4],
    volume_id: i64,
    name: &str,
    uuid: &str,
    fence: DestroyFence<'_>,
) -> Cmd {
    let (mode, min_age_ms, expected_format): (_, _, &[u8]) = match fence {
        DestroyFence::Destroy { expected_format } => ("destroy", 0, expected_format),
        DestroyFence::Reclaim { min_age_ms } => ("reclaim", min_age_ms, b""),
    };
    let mut args = ArgList::default();
    args.number(volume_id)
        .text(name)
        .text(uuid)
        .text(mode)
        .number(min_age_ms)
        .bytes(expected_format);
    fcall(FN_BEGIN_DESTROY, &keys, args)
}

/// Decodes `sfs_begin_destroy`.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_begin_destroy_reply(value: Value) -> Result<BeginDestroyReply, SharedMetadataError> {
    let (tag, fields) = split(value, OP_BEGIN_DESTROY)?;
    match tag.as_str() {
        "ok" => exact(&fields, 0, OP_BEGIN_DESTROY).map(|()| BeginDestroyReply::Fenced),
        "seeded" => exact(&fields, 0, OP_BEGIN_DESTROY).map(|()| BeginDestroyReply::Seeded),
        "err" => Err(refusal(OP_BEGIN_DESTROY, &fields)),
        _ => Err(malformed(OP_BEGIN_DESTROY, "unknown reply tag")),
    }
}

/// Builds `FCALL sfs_commit_layout` (2 `{global}` keys).
#[must_use]
pub fn commit_layout_cmd(keys: [&str; 2], request: &LuaCommitLayoutRequest) -> Cmd {
    let mut args = ArgList::default();
    args.text(&request.lock_token)
        .number(request.components.len());
    for component in &request.components {
        args.text(&component.name)
            .number(component.version)
            .text(&component.checksum);
    }
    fcall(FN_COMMIT_LAYOUT, &keys, args)
}

// ---------------------------------------------------------------------------
// Reply decoding
// ---------------------------------------------------------------------------

pub(super) fn text_of(value: &Value) -> Option<String> {
    match value {
        Value::BulkString(bytes) => String::from_utf8(bytes.clone()).ok(),
        Value::SimpleString(text) => Some(text.clone()),
        _ => None,
    }
}

pub(super) fn int_of(value: &Value) -> Option<i64> {
    match value {
        Value::Int(number) => Some(*number),
        Value::BulkString(_) | Value::SimpleString(_) => text_of(value)?.parse().ok(),
        _ => None,
    }
}

pub(super) fn uint_of(value: &Value) -> Option<u64> {
    u64::try_from(int_of(value)?).ok()
}

pub(super) fn malformed(operation: &'static str, detail: &str) -> SharedMetadataError {
    SharedMetadataError::Integrity {
        operation,
        detail: RedactedBackendMessage::new(detail),
    }
}

/// Splits `[tag, fields...]` and returns the tag and the remaining fields.
pub(super) fn split(
    value: Value,
    operation: &'static str,
) -> Result<(String, Vec<Value>), SharedMetadataError> {
    let Value::Array(items) = value else {
        return Err(malformed(operation, "reply is not an array"));
    };
    let mut items = items.into_iter();
    let tag = items
        .next()
        .as_ref()
        .and_then(text_of)
        .ok_or_else(|| malformed(operation, "reply has no tag"))?;
    Ok((tag, items.collect()))
}

pub(super) fn exact(
    fields: &[Value],
    count: usize,
    operation: &'static str,
) -> Result<(), SharedMetadataError> {
    if fields.len() == count {
        Ok(())
    } else {
        Err(malformed(operation, "reply has an unexpected field count"))
    }
}

pub(super) fn field_i64(
    fields: &[Value],
    index: usize,
    operation: &'static str,
) -> Result<i64, SharedMetadataError> {
    fields
        .get(index)
        .and_then(int_of)
        .ok_or_else(|| malformed(operation, "reply field is not an integer"))
}

pub(super) fn field_u64(
    fields: &[Value],
    index: usize,
    operation: &'static str,
) -> Result<u64, SharedMetadataError> {
    fields
        .get(index)
        .and_then(uint_of)
        .ok_or_else(|| malformed(operation, "reply field is not an unsigned integer"))
}

pub(super) fn field_flag(
    fields: &[Value],
    index: usize,
    operation: &'static str,
) -> Result<bool, SharedMetadataError> {
    match field_i64(fields, index, operation)? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(malformed(operation, "reply flag is not 0 or 1")),
    }
}

/// Validates a reserved notify slot: the script must reply exactly 0 there
/// (hints are published by the client after WAITAOF).
fn reserved_notify_slot(
    fields: &[Value],
    index: usize,
    operation: &'static str,
) -> Result<(), SharedMetadataError> {
    match field_i64(fields, index, operation)? {
        0 => Ok(()),
        _ => Err(malformed(operation, "reserved notify slot is not 0")),
    }
}

fn static_resource(name: &str) -> Option<&'static str> {
    match name {
        "client_ack" => Some("client_ack"),
        "client_slot" => Some("client_slot"),
        "volume_settings" => Some("volume_settings"),
        "restore_head" => Some("restore_head"),
        "tier_head" => Some("tier_head"),
        "attachment_head" => Some("attachment_head"),
        "attachment_revision" => Some("attachment_revision"),
        _ => None,
    }
}

fn mapped_refusal(
    operation: &'static str,
    code: &str,
    args: &[Value],
) -> Option<SharedMetadataError> {
    let int = |index: usize| args.get(index).and_then(int_of);
    let uint = |index: usize| args.get(index).and_then(uint_of);
    let text = |index: usize| args.get(index).and_then(text_of);
    let ino = |index: usize| text(index)?.parse::<Ino>().ok();
    Some(match code {
        "VOLUME_NOT_FOUND" => SharedMetadataError::NotFound { resource: "volume" },
        "VOLUME_NOT_ACTIVE" => SharedMetadataError::NotFound {
            resource: "active volume",
        },
        "WRONGTYPE" => malformed(
            operation,
            &format!("key {} holds {}, expected {}", text(0)?, text(2)?, text(1)?),
        ),
        "FORMAT_MISMATCH" => {
            SharedMetadataError::PublicationFenced(PublicationFenceReason::FormatMismatch {
                expected: u16::try_from(uint(0)?).ok()?,
                found: u16::try_from(uint(1)?).ok()?,
            })
        }
        "WRITE_REQUIREMENT_NEWER" => {
            SharedMetadataError::PublicationFenced(PublicationFenceReason::WriteRequirementNewer {
                found: u16::try_from(uint(0)?).ok()?,
                supported: u16::try_from(uint(1)?).ok()?,
            })
        }
        "POLICY_EPOCH_STALE" => {
            SharedMetadataError::PublicationFenced(PublicationFenceReason::PolicyEpochStale {
                expected: uint(0)?,
                found: uint(1)?,
            })
        }
        "SESSION_FENCE_LOST" => {
            SharedMetadataError::PublicationFenced(PublicationFenceReason::SessionFenceLost)
        }
        "SESSION_LIMIT" => SharedMetadataError::Storage {
            operation,
            detail: RedactedBackendMessage::new(format!(
                "client session table holds {} records, above the {} listing bound",
                uint(0)?,
                uint(1)?
            )),
        },
        "SLOT_RETIRED" => SharedMetadataError::LeaseLost {
            lease_kind: "client_slot",
            detail: RedactedBackendMessage::new(format!("client slot {} retired", uint(0)?)),
        },
        "CAS_CONFLICT" => SharedMetadataError::CasConflict {
            resource: static_resource(&text(0)?)?,
            expected: uint(1)?,
            found: uint(2)?,
        },
        "EVENT_TOO_LARGE" => SharedMetadataError::EventTooLarge {
            estimated: int(0)?,
            limit: int(1)?,
        },
        "STREAM_TOP_MISMATCH" => SharedMetadataError::RepairRequired {
            detail: RedactedBackendMessage::new(format!(
                "event stream top {} does not match head {}",
                int(1)?,
                int(0)?
            )),
        },
        "PAYLOAD_PUBLICATION_FENCED" => {
            SharedMetadataError::PublicationFenced(PublicationFenceReason::PayloadObjectFenced)
        }
        "REACHABILITY_INVARIANT" => SharedMetadataError::RepairRequired {
            detail: RedactedBackendMessage::new(text(0)?),
        },
        "RETAINED_STALE_EXPIRY" => SharedMetadataError::PublicationFenced(
            PublicationFenceReason::RetainedAuthorityRejected {
                reason: RetainedAuthorityRejection::StaleExpiry { receipt: ino(0)? },
            },
        ),
        "RETAINED_NO_SHARED_ADMISSION" => SharedMetadataError::PublicationFenced(
            PublicationFenceReason::RetainedAuthorityRejected {
                reason: RetainedAuthorityRejection::NoSharedAdmission,
            },
        ),
        "RETAINED_CONFLICTING_TRANSITION" => SharedMetadataError::PublicationFenced(
            PublicationFenceReason::RetainedAuthorityRejected {
                reason: RetainedAuthorityRejection::ConflictingTransition { ino: ino(0)? },
            },
        ),
        "RETAINED_RECEIPT_REMOVAL" => SharedMetadataError::PublicationFenced(
            PublicationFenceReason::RetainedAuthorityRejected {
                reason: RetainedAuthorityRejection::ReceiptRemoval { ino: ino(0)? },
            },
        ),
        "VOLUME_UUID_MISMATCH" => malformed(operation, "volume uuid does not match"),
        "VOLUME_CRYPTO_KEY_CONFLICT" => malformed(
            operation,
            "active crypto key record differs from the stored record",
        ),
        "FORMAT_INFO_NOT_FOUND" => SharedMetadataError::NotFound {
            resource: "redis format info",
        },
        "VOLUME_ALREADY_EXISTS" => SharedMetadataError::Storage {
            operation,
            detail: RedactedBackendMessage::new(format!("volume {} already registered", text(0)?)),
        },
        "RESTORE_TARGET_PUBLISHED" => SharedMetadataError::Storage {
            operation,
            detail: RedactedBackendMessage::new(
                "the load target already published a checkpoint; it is no longer a fresh load target",
            ),
        },
        "RESTORE_TARGET_NOT_EMPTY" => SharedMetadataError::Storage {
            operation,
            detail: RedactedBackendMessage::new(
                "the load target already holds events, a policy or a client session",
            ),
        },
        "VOLUME_SESSIONS_LIVE" => SharedMetadataError::Storage {
            operation,
            detail: RedactedBackendMessage::new(format!(
                "volume has {} live client session lease(s); stop its clients or wait for the leases to expire",
                uint(0)?
            )),
        },
        "VOLUME_INIT_RECENT" => SharedMetadataError::Storage {
            operation,
            detail: RedactedBackendMessage::new(
                "an initialization of this volume started recently and may still be running; retry after it finishes or fails",
            ),
        },
        "VOLUME_INIT_ABORTED" => SharedMetadataError::Storage {
            operation,
            detail: RedactedBackendMessage::new(
                "volume initialization token was aborted or superseded",
            ),
        },
        "STORAGE_BINDING_CHANGED" => SharedMetadataError::Storage {
            operation,
            detail: RedactedBackendMessage::new(
                "the volume's stored S3 binding changed after it was shown; nothing was deleted, rerun destroy",
            ),
        },
        "LAYOUT_LOCK_LOST" => SharedMetadataError::LeaseLost {
            lease_kind: "redis_layout_install",
            detail: RedactedBackendMessage::new(
                "redis layout install lock expired or was superseded",
            ),
        },
        "LAYOUT_COMPONENT_UNKNOWN" => SharedMetadataError::RepairRequired {
            detail: RedactedBackendMessage::new(
                "unknown redis layout component; refusing to overwrite",
            ),
        },
        "LAYOUT_COMPONENT_MALFORMED" => SharedMetadataError::RepairRequired {
            detail: RedactedBackendMessage::new(
                "malformed redis layout component record; refusing to overwrite",
            ),
        },
        "LAYOUT_COMPONENT_NEWER" => SharedMetadataError::UpgradeRequired {
            reason: UpgradeRequiredReason::SchemaComponentNewer {
                component: text(0)?,
                found: i32::try_from(uint(1)?).unwrap_or(i32::MAX),
                known: i32::try_from(uint(2)?).unwrap_or(i32::MAX),
            },
        },
        "INVALID_ARGUMENT" => malformed(operation, &text(0)?),
        "CUTOVER_EPOCH_CONFLICT" => SharedMetadataError::PolicyEpochConflict {
            expected: uint(0)?,
            found: uint(1)?,
        },
        "CUTOVER_STATE_CHANGED" => SharedMetadataError::Unavailable {
            operation,
            detail: RedactedBackendMessage::new(format!(
                "volume {} changed while the cutover was evaluated; retry to re-evaluate readiness",
                text(0)?
            )),
        },
        "MAINTENANCE_IN_PROGRESS" => SharedMetadataError::ProtocolRejected(
            crate::volume_protocol::ProtocolRejection::MaintenanceInProgress,
        ),
        "MAINTENANCE_FENCED" => SharedMetadataError::MaintenanceFenced(match text(0)?.as_str() {
            "policy_epoch_stale" => MaintenanceFenceReason::PolicyEpochStale {
                expected: uint(1)?,
                found: uint(2)?,
            },
            "maintenance_capability_missing" => MaintenanceFenceReason::CapabilityMissing {
                capability: text(1)?,
            },
            "gc_lock_not_held" => MaintenanceFenceReason::SchemaGuardUnavailable {
                component: "gc_lock".to_owned(),
                detail: RedactedBackendMessage::new("janitor lock not held"),
            },
            _ => MaintenanceFenceReason::RetentionGuardActive {
                detail: RedactedBackendMessage::new("maintenance fenced"),
            },
        }),
        "COUNTER_OVERFLOW" => malformed(operation, &format!("counter overflow {}", text(0)?)),
        "CHECKPOINT_LEASE_LOST" => SharedMetadataError::LeaseLost {
            lease_kind: "checkpoint",
            detail: RedactedBackendMessage::new("checkpoint lease expired or was superseded"),
        },
        // Renew maps this code to "not held" itself; any other operation that
        // reaches it fails the same way, as a lost single-flight lease.
        "FENCED_LEASE_NOT_HELD" => SharedMetadataError::LeaseLost {
            lease_kind: "janitor_lock",
            detail: RedactedBackendMessage::new("lease is not live for this owner and token"),
        },
        // A damaged record fails closed and is never repaired by resetting the token.
        "FENCED_LEASE_CORRUPT" => malformed(operation, "stored fenced lease record is malformed"),
        "CHECKPOINT_STAGING_LOST" => SharedMetadataError::LeaseLost {
            lease_kind: "checkpoint",
            detail: RedactedBackendMessage::new(format!(
                "checkpoint generation {} is no longer staged",
                uint(0)?
            )),
        },
        // Mirrors PostgreSQL: a superseded or equal version is a lost
        // coordination race, not a conflict the caller can repair.
        "CHECKPOINT_SUPERSEDED" => SharedMetadataError::LeaseLost {
            lease_kind: "checkpoint",
            detail: RedactedBackendMessage::new(format!(
                "checkpoint version {} does not advance published version {}",
                uint(1)?,
                uint(0)?
            )),
        },
        "CHECKPOINT_AHEAD_OF_HEAD" => SharedMetadataError::Storage {
            operation,
            detail: RedactedBackendMessage::new(format!(
                "checkpoint version {} is ahead of head {}",
                uint(0)?,
                uint(1)?
            )),
        },
        "CHECKPOINT_TOTAL_AHEAD" => SharedMetadataError::Storage {
            operation,
            detail: RedactedBackendMessage::new(format!(
                "checkpoint event bytes {} exceed volume event bytes {}",
                uint(0)?,
                uint(1)?
            )),
        },
        "CHECKPOINT_CHUNK_CONFLICT" => SharedMetadataError::Storage {
            operation,
            detail: RedactedBackendMessage::new(format!(
                "checkpoint generation {} chunk {} already holds different bytes",
                uint(0)?,
                uint(1)?
            )),
        },
        "CHECKPOINT_ENCODING_LIMIT" => SharedMetadataError::Storage {
            operation,
            detail: RedactedBackendMessage::new(format!(
                "checkpoint index already holds the maximum of {} encodings",
                uint(0)?
            )),
        },
        "CHECKPOINT_INCOMPLETE" => SharedMetadataError::Storage {
            operation,
            detail: RedactedBackendMessage::new(format!(
                "checkpoint has {} of {} chunks staged",
                uint(0)?,
                uint(1)?
            )),
        },
        "NEED_COMPATIBLE_CHECKPOINT" => SharedMetadataError::NeedCompatibleCheckpoint {
            replay_floor: int(0)?,
        },
        // Upload ledger refusals. Each writes nothing.
        "UPLOAD_STATE_CONFLICT" => SharedMetadataError::Storage {
            operation,
            detail: RedactedBackendMessage::new(format!(
                "upload object {} is in state {}, which does not accept fragments",
                text(0)?,
                text(1)?
            )),
        },
        "FRAGMENT_PROOF_MISMATCH" => SharedMetadataError::Storage {
            operation,
            detail: RedactedBackendMessage::new(format!(
                "upload object {} fragment {} differs from its recorded proof",
                text(0)?,
                text(1)?
            )),
        },
        "FRAGMENT_PROOF_MISSING" => SharedMetadataError::Storage {
            operation,
            detail: RedactedBackendMessage::new(format!(
                "upload object {} fragment {} has no recorded proof",
                text(0)?,
                text(1)?
            )),
        },
        _ => return None,
    })
}

/// Maps a `{"err", CODE, fields...}` refusal onto its typed error.
///
/// Unknown or malformed refusals fail closed as [`SharedMetadataError::Integrity`].
pub(super) fn refusal(operation: &'static str, fields: &[Value]) -> SharedMetadataError {
    let code = fields.first().and_then(text_of).unwrap_or_default();
    let args = fields.get(1..).unwrap_or(&[]);
    mapped_refusal(operation, &code, args)
        .unwrap_or_else(|| malformed(operation, "unrecognized refusal from studiofs_meta_v1"))
}

/// Decodes `sfs_publish_event_batch`: `ok` (11 items), `dup` (10 items), or `err`.
///
/// # Errors
///
/// Returns the mapped refusal for `err`, or [`SharedMetadataError::Integrity`]
/// for a malformed reply.
pub fn decode_publish_reply(value: Value) -> Result<LuaPublishReply, SharedMetadataError> {
    let (tag, fields) = split(value, OP_PUBLISH)?;
    match tag.as_str() {
        "ok" => {
            exact(&fields, 10, OP_PUBLISH)?;
            reserved_notify_slot(&fields, 8, OP_PUBLISH)?;
            let age = field_i64(&fields, 7, OP_PUBLISH)?;
            Ok(LuaPublishReply {
                deduplicated: false,
                slot_seq_acked: true,
                first_batch_version: field_i64(&fields, 0, OP_PUBLISH)?,
                last_batch_version: field_i64(&fields, 1, OP_PUBLISH)?,
                batch_count: u32::try_from(field_u64(&fields, 2, OP_PUBLISH)?)
                    .map_err(|_| malformed(OP_PUBLISH, "batch count out of range"))?,
                head_version: field_i64(&fields, 3, OP_PUBLISH)?,
                checkpoint_version: field_i64(&fields, 4, OP_PUBLISH)?,
                total_event_payload_bytes: field_i64(&fields, 5, OP_PUBLISH)?,
                checkpoint_total_event_bytes: field_i64(&fields, 6, OP_PUBLISH)?,
                checkpoint_age_ms: (age >= 0).then_some(age),
                total_wire_bytes: field_i64(&fields, 9, OP_PUBLISH)?,
            })
        }
        "dup" => {
            exact(&fields, 9, OP_PUBLISH)?;
            let age = field_i64(&fields, 7, OP_PUBLISH)?;
            Ok(LuaPublishReply {
                deduplicated: true,
                slot_seq_acked: field_flag(&fields, 8, OP_PUBLISH)?,
                first_batch_version: field_i64(&fields, 0, OP_PUBLISH)?,
                last_batch_version: field_i64(&fields, 1, OP_PUBLISH)?,
                batch_count: u32::try_from(field_u64(&fields, 2, OP_PUBLISH)?)
                    .map_err(|_| malformed(OP_PUBLISH, "batch count out of range"))?,
                head_version: field_i64(&fields, 3, OP_PUBLISH)?,
                checkpoint_version: field_i64(&fields, 4, OP_PUBLISH)?,
                total_event_payload_bytes: field_i64(&fields, 5, OP_PUBLISH)?,
                checkpoint_total_event_bytes: field_i64(&fields, 6, OP_PUBLISH)?,
                checkpoint_age_ms: (age >= 0).then_some(age),
                total_wire_bytes: 0,
            })
        }
        "err" => Err(refusal(OP_PUBLISH, &fields)),
        _ => Err(malformed(OP_PUBLISH, "unknown reply tag")),
    }
}

/// Decodes a unit-result function (`validate`, `touch`, `release`).
///
/// # Errors
///
/// Returns the mapped refusal for `err`, or an integrity error for a malformed reply.
pub fn decode_ok_reply(value: Value, operation: &'static str) -> Result<(), SharedMetadataError> {
    let (tag, fields) = split(value, operation)?;
    match tag.as_str() {
        "ok" => exact(&fields, 0, operation),
        "err" => Err(refusal(operation, &fields)),
        _ => Err(malformed(operation, "unknown reply tag")),
    }
}

/// Decodes `sfs_validate_publication_session`.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_validate_reply(value: Value) -> Result<(), SharedMetadataError> {
    decode_ok_reply(value, OP_VALIDATE)
}

/// Decodes `sfs_touch_aof_barrier`.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_touch_reply(value: Value) -> Result<(), SharedMetadataError> {
    decode_ok_reply(value, OP_TOUCH)
}

/// Decodes `sfs_release_client_ack`.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_release_reply(value: Value) -> Result<(), SharedMetadataError> {
    decode_ok_reply(value, OP_RELEASE)
}

fn decode_session_reply(
    value: Value,
    operation: &'static str,
) -> Result<LuaSessionReply, SharedMetadataError> {
    let (tag, fields) = split(value, operation)?;
    match tag.as_str() {
        "ok" => {
            exact(&fields, 4, operation)?;
            Ok(LuaSessionReply {
                fencing_token: field_i64(&fields, 0, operation)?,
                policy_epoch: field_u64(&fields, 1, operation)?,
                now_ms: field_i64(&fields, 2, operation)?,
                lease_expires_at_ms: field_i64(&fields, 3, operation)?,
            })
        }
        "err" => Err(refusal(operation, &fields)),
        _ => Err(malformed(operation, "unknown reply tag")),
    }
}

/// Decodes `sfs_register_session`.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_register_session_reply(value: Value) -> Result<LuaSessionReply, SharedMetadataError> {
    decode_session_reply(value, OP_REGISTER)
}

/// Decodes `sfs_renew_session`.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_renew_session_reply(value: Value) -> Result<LuaSessionReply, SharedMetadataError> {
    decode_session_reply(value, OP_RENEW)
}

/// Decodes `sfs_close_session`.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_close_session_reply(value: Value) -> Result<LuaSessionReply, SharedMetadataError> {
    decode_session_reply(value, OP_CLOSE)
}

/// Reply of `sfs_list_sessions`: the server clock and every stored record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LuaSessionListing {
    /// Server `TIME` at the listing, in milliseconds.
    pub now_ms: i64,
    /// `(session_id, record JSON)` pairs, in hash storage order.
    pub records: Vec<(String, String)>,
}

/// Decodes `sfs_list_sessions`, rejecting any count above the bound or any
/// field layout that does not match the declared count.
///
/// # Errors
///
/// Returns the mapped refusal for `err`, or [`SharedMetadataError::Integrity`]
/// for a malformed reply.
pub fn decode_list_sessions_reply(value: Value) -> Result<LuaSessionListing, SharedMetadataError> {
    const OP: &str = "list_sessions";
    let (tag, fields) = split(value, OP)?;
    match tag.as_str() {
        "ok" => {
            let count = usize::try_from(field_u64(&fields, 1, OP)?)
                .map_err(|_| malformed(OP, "session count out of range"))?;
            if count > MAX_LISTED_SESSIONS {
                return Err(malformed(OP, "session count above the listing bound"));
            }
            if fields.len() != 2 + 2 * count {
                return Err(malformed(
                    OP,
                    "session listing has a mismatched field count",
                ));
            }
            let mut records = Vec::with_capacity(count);
            for pair in fields[2..].as_chunks::<2>().0 {
                let session_id =
                    text_of(&pair[0]).ok_or_else(|| malformed(OP, "session id is not text"))?;
                let record =
                    text_of(&pair[1]).ok_or_else(|| malformed(OP, "session record is not text"))?;
                records.push((session_id, record));
            }
            Ok(LuaSessionListing {
                now_ms: field_i64(&fields, 0, OP)?,
                records,
            })
        }
        "err" => Err(refusal(OP, &fields)),
        _ => Err(malformed(OP, "unknown reply tag")),
    }
}

/// Decodes `sfs_prune_expired_sessions`: the number of session records deleted.
///
/// # Errors
///
/// Returns the mapped refusal for `err`, or [`SharedMetadataError::Integrity`]
/// for a malformed reply.
pub fn decode_prune_sessions_reply(value: Value) -> Result<u64, SharedMetadataError> {
    const OP: &str = "prune_expired_sessions";
    let (tag, fields) = split(value, OP)?;
    match tag.as_str() {
        "ok" => {
            exact(&fields, 1, OP)?;
            field_u64(&fields, 0, OP)
        }
        "err" => Err(refusal(OP, &fields)),
        _ => Err(malformed(OP, "unknown reply tag")),
    }
}

/// Decodes `sfs_reserve_counter` for the reservation kind that was requested.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_reserve_reply(
    value: Value,
    reservation: LuaCounterReservation,
) -> Result<LuaReserveReply, SharedMetadataError> {
    let (tag, fields) = split(value, OP_RESERVE)?;
    match (tag.as_str(), reservation) {
        ("ok", LuaCounterReservation::ClientSlot) => {
            exact(&fields, 1, OP_RESERVE)?;
            Ok(LuaReserveReply::ClientSlot(field_u64(
                &fields, 0, OP_RESERVE,
            )?))
        }
        ("ok", LuaCounterReservation::AllocatorNamespaces) => {
            exact(&fields, 2, OP_RESERVE)?;
            Ok(LuaReserveReply::AllocatorNamespaces {
                first: field_u64(&fields, 0, OP_RESERVE)?,
                second: field_u64(&fields, 1, OP_RESERVE)?,
            })
        }
        ("err", _) => Err(refusal(OP_RESERVE, &fields)),
        _ => Err(malformed(OP_RESERVE, "unknown reply tag")),
    }
}

/// Decodes `sfs_advance_watermark`, returning the watermark after the call.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_advance_watermark_reply(value: Value) -> Result<u64, SharedMetadataError> {
    let (tag, fields) = split(value, OP_WATERMARK)?;
    match tag.as_str() {
        "ok" => {
            exact(&fields, 1, OP_WATERMARK)?;
            field_u64(&fields, 0, OP_WATERMARK)
        }
        "err" => Err(refusal(OP_WATERMARK, &fields)),
        _ => Err(malformed(OP_WATERMARK, "unknown reply tag")),
    }
}

/// Decodes `sfs_cas_volume_settings`.
///
/// A revision mismatch returns the authoritative settings, decoded from the
/// payload the script echoes back.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error, including an undecodable
/// current payload.
pub fn decode_cas_settings_reply(value: Value) -> Result<LuaSettingsCasReply, SharedMetadataError> {
    let (tag, fields) = split(value, OP_CAS)?;
    match tag.as_str() {
        "ok" => {
            exact(&fields, 2, OP_CAS)?;
            reserved_notify_slot(&fields, 1, OP_CAS)?;
            Ok(LuaSettingsCasReply::Applied {
                batch_version: field_i64(&fields, 0, OP_CAS)?,
            })
        }
        "err"
            if fields.first().and_then(text_of).as_deref()
                == Some("SETTINGS_REVISION_CONFLICT") =>
        {
            exact(&fields, 3, OP_CAS)?;
            let revision = field_u64(&fields, 1, OP_CAS)?;
            let payload = match fields.get(2) {
                Some(Value::BulkString(bytes)) => bytes.as_slice(),
                _ => return Err(malformed(OP_CAS, "conflict payload is not bytes")),
            };
            let current = VolumeSettings::decode_json(payload)
                .map_err(|_| malformed(OP_CAS, "current settings payload is not decodable"))?;
            if current.revision != revision {
                return Err(malformed(
                    OP_CAS,
                    "current settings revision disagrees with payload",
                ));
            }
            Ok(LuaSettingsCasReply::RevisionConflict { current })
        }
        "err" => Err(refusal(OP_CAS, &fields)),
        _ => Err(malformed(OP_CAS, "unknown reply tag")),
    }
}

/// Decodes `sfs_update_s3_settings`; zero means "not applied" in the reply.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_update_s3_reply(value: Value) -> Result<LuaS3UpdateReply, SharedMetadataError> {
    let (tag, fields) = split(value, OP_S3)?;
    match tag.as_str() {
        "ok" => {
            exact(&fields, 3, OP_S3)?;
            let batch_version = field_i64(&fields, 0, OP_S3)?;
            if batch_version < 0 {
                return Err(malformed(OP_S3, "batch version cannot be negative"));
            }
            let revision = field_u64(&fields, 1, OP_S3)?;
            if (batch_version > 0) != (revision > 0) {
                return Err(malformed(
                    OP_S3,
                    "batch version and settings revision presence disagree",
                ));
            }
            reserved_notify_slot(&fields, 2, OP_S3)?;
            Ok(LuaS3UpdateReply::Applied {
                batch_version: (batch_version > 0).then_some(batch_version),
                settings_revision: (revision > 0).then_some(revision),
            })
        }
        "err" if fields.first().and_then(text_of).as_deref() == Some("FORMAT_INFO_CONFLICT") => {
            exact(&fields, 1, OP_S3)?;
            Ok(LuaS3UpdateReply::FormatInfoConflict)
        }
        "err"
            if fields.first().and_then(text_of).as_deref()
                == Some("SETTINGS_REVISION_CONFLICT") =>
        {
            exact(&fields, 3, OP_S3)?;
            let revision = field_u64(&fields, 1, OP_S3)?;
            let payload = match fields.get(2) {
                Some(Value::BulkString(bytes)) => bytes.as_slice(),
                _ => return Err(malformed(OP_S3, "conflict payload is not bytes")),
            };
            let current = VolumeSettings::decode_json(payload)
                .map_err(|_| malformed(OP_S3, "current settings payload is not decodable"))?;
            if current.revision != revision {
                return Err(malformed(
                    OP_S3,
                    "current settings revision disagrees with payload",
                ));
            }
            Ok(LuaS3UpdateReply::SettingsRevisionConflict { current })
        }
        "err" => Err(refusal(OP_S3, &fields)),
        _ => Err(malformed(OP_S3, "unknown reply tag")),
    }
}

/// Decodes `sfs_reserve_volume_identity`.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_reserve_volume_identity_reply(value: Value) -> Result<(), SharedMetadataError> {
    decode_ok_reply(value, OP_RESERVE_VOL_ID)
}

/// Decodes `sfs_release_volume_identity`.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_release_volume_identity_reply(value: Value) -> Result<(), SharedMetadataError> {
    decode_ok_reply(value, OP_RELEASE_VOL_ID)
}

/// Decodes `sfs_stage_volume_init`, returning the server-clock `now_ms`.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_stage_volume_init_reply(value: Value) -> Result<i64, SharedMetadataError> {
    let (tag, fields) = split(value, OP_STAGE_VOL_INIT)?;
    match tag.as_str() {
        "ok" => {
            exact(&fields, 1, OP_STAGE_VOL_INIT)?;
            field_i64(&fields, 0, OP_STAGE_VOL_INIT)
        }
        "err" => Err(refusal(OP_STAGE_VOL_INIT, &fields)),
        _ => Err(malformed(OP_STAGE_VOL_INIT, "unknown reply tag")),
    }
}

/// Decodes `sfs_activate_volume`.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_activate_volume_reply(value: Value) -> Result<(), SharedMetadataError> {
    decode_ok_reply(value, OP_ACTIVATE_VOL)
}

/// Decodes `sfs_abort_volume_init`.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_abort_volume_init_reply(
    value: Value,
) -> Result<LuaAbortVolumeInitReply, SharedMetadataError> {
    let (tag, fields) = split(value, OP_ABORT_VOL_INIT)?;
    match tag.as_str() {
        "aborted" => {
            exact(&fields, 0, OP_ABORT_VOL_INIT)?;
            Ok(LuaAbortVolumeInitReply::Aborted)
        }
        "active" => {
            exact(&fields, 0, OP_ABORT_VOL_INIT)?;
            Ok(LuaAbortVolumeInitReply::AlreadyActive)
        }
        "err" => Err(refusal(OP_ABORT_VOL_INIT, &fields)),
        _ => Err(malformed(OP_ABORT_VOL_INIT, "unknown reply tag")),
    }
}

/// Decodes `sfs_commit_layout`.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_commit_layout_reply(value: Value) -> Result<(), SharedMetadataError> {
    decode_ok_reply(value, OP_COMMIT_LAYOUT)
}

/// Decodes `sfs_prune_event_log`.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_prune_reply(value: Value) -> Result<LuaPruneReply, SharedMetadataError> {
    let (tag, fields) = split(value, OP_PRUNE)?;
    match tag.as_str() {
        "ok" => {
            exact(&fields, 5, OP_PRUNE)?;
            Ok(LuaPruneReply {
                pruned_rows: field_i64(&fields, 0, OP_PRUNE)?,
                event_log_prune_floor: field_i64(&fields, 1, OP_PRUNE)?,
                safe_target_floor: field_i64(&fields, 2, OP_PRUNE)?,
                total_pruned_rows: field_i64(&fields, 3, OP_PRUNE)?,
                advanced: field_flag(&fields, 4, OP_PRUNE)?,
            })
        }
        "err" => Err(refusal(OP_PRUNE, &fields)),
        _ => Err(malformed(OP_PRUNE, "unknown reply tag")),
    }
}

/// Decodes the `ok <count>` reply of one retained-authority script.
fn decode_count_reply(value: Value, operation: &'static str) -> Result<u64, SharedMetadataError> {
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

/// Decodes `sfs_restore_volume_begin`.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_restore_begin_reply(value: Value) -> Result<(), SharedMetadataError> {
    decode_ok_reply(value, OP_RESTORE_BEGIN)
}

/// Decodes `sfs_restore_event_page`: the new head version.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_restore_event_page_reply(value: Value) -> Result<u64, SharedMetadataError> {
    decode_count_reply(value, OP_RESTORE_EVENTS)
}

/// Decodes `sfs_restore_reachability`: the number of references written.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_restore_reachability_reply(value: Value) -> Result<u64, SharedMetadataError> {
    decode_count_reply(value, OP_RESTORE_REACHABILITY)
}

/// Decodes `sfs_seed_trash_authority`: the number of records newly written.
///
/// # Errors
///
/// Returns the mapped refusal or an integrity error.
pub fn decode_seed_trash_reply(value: Value) -> Result<u64, SharedMetadataError> {
    decode_count_reply(value, OP_SEED_TRASH)
}

#[cfg(test)]
mod tests {
    use redis::Arg;
    use uuid::Uuid;

    use super::super::keyspace::REDIS_LUA_LIBRARY_NAME;
    use super::super::wire_bytes::{
        MAX_CLIENT_ID_BYTES, MAX_EVENTS_PER_PUBLISHED_BATCH, MAX_PUBLISH_BATCH_BYTES,
        REPLAY_MAX_BYTES_PER_PAGE,
    };
    use super::*;

    fn bulk(text: &str) -> Value {
        Value::BulkString(text.as_bytes().to_vec())
    }

    fn array(items: Vec<Value>) -> Value {
        Value::Array(items)
    }

    fn refusal_value(code: &str, fields: &[&str]) -> Value {
        let mut items = vec![bulk("err"), bulk(code)];
        items.extend(fields.iter().map(|field| bulk(field)));
        array(items)
    }

    #[test]
    fn s3_request_debug_hides_raw_payloads() {
        let request = LuaS3UpdateRequest {
            fence: fence(),
            expected_uuid: "volume".into(),
            expected_format_info: b"expected-marker".to_vec(),
            next_format_info: b"next-marker".to_vec(),
            settings: Some((
                1,
                LuaSettingsEvent {
                    next_payload: b"settings-marker".to_vec(),
                    client_id: "client".into(),
                    client_timestamp_ms: 1,
                    event_type: 19,
                    event_payload: b"event-marker".to_vec(),
                },
            )),
        };
        for debug in [format!("{request:?}"), format!("{request:#?}")] {
            let compact: String = debug.split_whitespace().collect();
            for marker in [
                "expected-marker",
                "next-marker",
                "settings-marker",
                "event-marker",
            ] {
                let bytes = marker
                    .bytes()
                    .map(|b| b.to_string())
                    .collect::<Vec<_>>()
                    .join(",");
                assert!(!debug.contains(marker) && !compact.contains(&bytes));
            }
        }
    }

    fn fence() -> PublicationFence {
        PublicationFence {
            expected_format_version: 7,
            write_requirement: 1,
            policy_epoch: 3,
            session_id: Uuid::nil(),
            session_owner: "owner-a".to_owned(),
            session_fencing_token: 5,
        }
    }

    fn args_of(cmd: &Cmd) -> Vec<String> {
        cmd.args_iter()
            .map(|arg| match arg {
                Arg::Simple(bytes) => String::from_utf8_lossy(bytes).into_owned(),
                _ => String::new(),
            })
            .collect()
    }

    fn sample_publish(batches: Vec<LuaPublishBatch>) -> LuaPublishRequest {
        LuaPublishRequest {
            fence: fence(),
            client_slot: 2,
            slot_seq: 9,
            request_fingerprint: "0123456789abcdef".to_owned(),
            client_id: "c1".to_owned(),
            client_timestamp_ms: 1_000,
            retained_publication_digest: None,
            payload_watermark: None,
            batches,
        }
    }

    fn sample_entry(revision: u64, state: RetainedEntryState) -> RetainedEntry {
        RetainedEntry {
            version: 1,
            revision,
            receipt: 50,
            inode: 100,
            original_parent: 1,
            original_name: b"a".to_vec(),
            deleted_at_unix_secs: 9,
            state,
        }
    }

    #[test]
    fn source_declares_library_header_and_all_functions() {
        let first_line = STUDIOFS_META_V1_SOURCE.lines().next().unwrap_or_default();
        assert_eq!(first_line, format!("#!lua name={REDIS_LUA_LIBRARY_NAME}"));
        for name in [
            FN_PUBLISH_EVENT_BATCH,
            FN_VALIDATE_PUBLICATION_SESSION,
            FN_TOUCH_AOF_BARRIER,
            FN_REGISTER_SESSION,
            FN_RENEW_SESSION,
            FN_CLOSE_SESSION,
            FN_RELEASE_CLIENT_ACK,
            FN_RESERVE_COUNTER,
            FN_ADVANCE_WATERMARK,
            FN_CAS_VOLUME_SETTINGS,
            FN_UPDATE_S3_SETTINGS,
            FN_PRUNE_EVENT_LOG,
            FN_RESERVE_VOLUME_IDENTITY,
            FN_RELEASE_VOLUME_IDENTITY,
            FN_STAGE_VOLUME_INIT,
            FN_ACTIVATE_VOLUME,
            FN_ABORT_VOLUME_INIT,
            FN_BEGIN_DESTROY,
            FN_COMMIT_LAYOUT,
            FN_CLAIM_CHECKPOINT_LEASE,
            FN_RELEASE_CHECKPOINT_LEASE,
            FN_BEGIN_CHECKPOINT,
            FN_PUT_CHECKPOINT_CHUNK,
            FN_COMMIT_CHECKPOINT,
            FN_PIN_CHECKPOINT,
            FN_UNPIN_CHECKPOINT,
            FN_REAP_CHECKPOINT,
            FN_CHECKPOINT_COMMIT_STATUS,
            FN_LIST_SESSIONS,
            FN_PRUNE_EXPIRED_SESSIONS,
            FN_JANITOR_LOCK_ACQUIRE,
            FN_JANITOR_LOCK_RENEW,
            FN_JANITOR_LOCK_RELEASE,
            FN_JANITOR_LOCK_VALIDATE,
            FN_JANITOR_LOCK_READ,
            FN_MAINTENANCE_ACTIVITY,
            FN_EXECUTE_FEATURE_CUTOVER,
            FN_SEED_TRASH_AUTHORITY,
            FN_RESTORE_VOLUME_BEGIN,
            FN_RESTORE_EVENT_PAGE,
            FN_RESTORE_REACHABILITY,
        ] {
            assert!(
                STUDIOFS_META_V1_SOURCE.contains(&format!("function_name = '{name}'")),
                "missing registration for {name}"
            );
        }
    }

    #[test]
    fn restore_reachability_validates_refcounts_before_writing() {
        let start = STUDIOFS_META_V1_SOURCE
            .find(&format!("function_name = '{FN_RESTORE_REACHABILITY}'"))
            .expect("restore reachability is registered");
        let body = &STUDIOFS_META_V1_SOURCE[start..];
        // The registration table closes with `}` at column 0.
        let body = &body[..body.find("\n}").expect("registration closes")];
        // A failing HINCRBY would leave the earlier commit writes in place.
        assert!(
            !body.contains("'HINCRBY'"),
            "refcounts must be set, not incremented"
        );
        let (validate, commit) = body
            .split_once("return nil, function()")
            .expect("validate-then-commit closure");
        assert!(validate.contains("'refcount is malformed'"));
        assert!(validate.contains("'refcount overflow'"));
        assert!(!validate.contains("'HSET'"), "validation writes nothing");
        assert!(commit.contains("num(counts[oid])"));
    }

    #[test]
    fn source_stays_lua_51_and_mirrors_wire_limits() {
        for forbidden in [
            "goto ",
            "string.pack",
            "table.unpack",
            " // ",
            " >> ",
            " << ",
        ] {
            assert!(
                !STUDIOFS_META_V1_SOURCE.contains(forbidden),
                "Lua 5.3 token {forbidden:?}"
            );
        }
        assert!(
            STUDIOFS_META_V1_SOURCE
                .contains(&format!("MAX_CLIENT_ID_BYTES = {MAX_CLIENT_ID_BYTES}"))
        );
        assert!(
            STUDIOFS_META_V1_SOURCE
                .contains(&format!("MAX_EVENTS = {MAX_EVENTS_PER_PUBLISHED_BATCH}"))
        );
        assert!(STUDIOFS_META_V1_SOURCE.contains(&format!(
            "MAX_EVENT_PAYLOAD_BYTES = {MAX_PUBLISH_BATCH_BYTES}"
        )));
        assert!(
            STUDIOFS_META_V1_SOURCE
                .contains(&format!("MAX_WIRE_BYTES = {REPLAY_MAX_BYTES_PER_PAGE}"))
        );
        assert!(
            STUDIOFS_META_V1_SOURCE
                .contains(&format!("MAX_LISTED_SESSIONS = {MAX_LISTED_SESSIONS}"))
        );
        assert!(
            STUDIOFS_META_V1_SOURCE.contains(&format!("MAX_PRUNE_SESSIONS = {MAX_PRUNE_SESSIONS}"))
        );
    }

    #[test]
    fn checksum_is_deterministic_sixteen_hex_digits() {
        let checksum = studiofs_meta_v1_checksum();
        assert_eq!(checksum, studiofs_meta_v1_checksum());
        assert_eq!(checksum.len(), 16);
        assert!(checksum.bytes().all(|byte| byte.is_ascii_hexdigit()));
        assert_eq!(checksum, sha256_hex_16(STUDIOFS_META_V1_SOURCE.as_bytes()));
    }

    #[test]
    fn attachment_revision_checks_type_before_reading_binary_state() {
        let prefix = crate::redis_engine::keyspace::RedisKeyPrefix::new("fixture").unwrap();
        let keys = crate::redis_engine::keyspace::VolumeKeys::new(&prefix, 1).unwrap();
        let cmd = publish_attachment_cmd(
            &keys,
            &sample_publish(vec![]),
            None,
            crate::shared_metadata::types::AttachmentCut {
                head: 4,
                revision: Some(1),
            },
        );
        let args = args_of(&cmd);
        let wrapper = args[1]
            .rsplit_once("local state = table.remove(KEYS)")
            .unwrap()
            .1;
        assert!(
            wrapper
                .split_once("GETRANGE")
                .unwrap()
                .0
                .contains("expect_type")
        );
        assert!(!wrapper.contains("tonumber(actual"));
    }

    #[test]
    fn publish_fcall_declares_keys_then_header_then_batches() {
        let request = sample_publish(vec![LuaPublishBatch {
            events: vec![LuaPublishEvent {
                event_type: 7,
                payload: b"pay".to_vec(),
            }],
            ..LuaPublishBatch::default()
        }]);
        let args = args_of(&publish_event_batch_cmd(["k"; 19], &request));
        assert_eq!(&args[..3], ["FCALL", FN_PUBLISH_EVENT_BATCH, "19"]);
        assert_eq!(
            args.len(),
            3 + 19 + 15 + 6,
            "keys, 15 header ARGV, 6 batch ARGV"
        );
        let session_id = fence().session_id.to_string();
        assert_eq!(
            &args[22..],
            [
                "7",
                "1",
                "3",
                session_id.as_str(),
                "owner-a",
                "5",
                "2",
                "9",
                "0123456789abcdef",
                "c1",
                "1000",
                "",
                "",
                "",
                "1",
                "1",
                "7",
                "pay",
                "0",
                "0",
                "0",
            ]
        );
    }

    #[test]
    fn publish_batch_encodes_trash_acl_and_object_split() {
        let oid = (5_u64 << PAYLOAD_COUNTER_BITS) | 7;
        let entry = sample_entry(0, RetainedEntryState::Retained);
        let record = String::from_utf8(serde_json::to_vec(&entry).unwrap()).unwrap();
        let base_hash = retained_base_hash(&entry);
        let oid_text = oid.to_string();
        let batch = LuaPublishBatch {
            events: Vec::new(),
            trash_ops: vec![
                LuaTrashOp::Upsert(LuaRetainedUpsert::from_entry(&entry).unwrap()),
                LuaTrashOp::RejectXattrRemoval { ino: 50 },
            ],
            acl_ops: vec![
                LuaAclOp::Set {
                    field: "100:bob".to_owned(),
                    access_level: 3,
                },
                LuaAclOp::Delete {
                    field: "100:eve".to_owned(),
                },
            ],
            inode_replacements: vec![LuaInodeObjectReplace {
                inode: 100,
                object_ids: vec![oid],
            }],
        };
        let args = args_of(&publish_event_batch_cmd(
            ["k"; 19],
            &sample_publish(vec![batch]),
        ));
        assert_eq!(
            &args[3 + 19 + 15..],
            [
                "0",
                "2",
                "upsert",
                "50",
                "100",
                "retained",
                "",
                "0",
                base_hash.as_str(),
                record.as_str(),
                "reject_xattr_removal",
                "",
                "50",
                "",
                "",
                "",
                "",
                "",
                "2",
                "set",
                "100:bob",
                "3",
                "del",
                "100:eve",
                "",
                "1",
                "100",
                "1",
                oid_text.as_str(),
                "5",
                "7",
            ]
        );
    }

    #[test]
    fn retained_state_maps_settle_expiry_and_user_purge() {
        let expired = sample_entry(
            1,
            RetainedEntryState::PurgeRequested {
                reason: RetainedPurgeReason::Expired {
                    settings_revision: 4,
                },
            },
        );
        let user = sample_entry(
            1,
            RetainedEntryState::PurgeRequested {
                reason: RetainedPurgeReason::User,
            },
        );
        let expired_op = LuaRetainedUpsert::from_entry(&expired).unwrap();
        assert_eq!(
            expired_op.state,
            LuaRetainedState::PurgeExpired {
                settings_revision: 4
            }
        );
        assert_eq!(expired_op.state.revision_text(), "1");
        assert_eq!(
            LuaRetainedUpsert::from_entry(&user).unwrap().state,
            LuaRetainedState::PurgeUser
        );
    }

    #[test]
    fn retained_base_hash_ignores_state_and_revision_only() {
        let retained = sample_entry(0, RetainedEntryState::Retained);
        let restored = sample_entry(
            1,
            RetainedEntryState::Restored {
                parent: 1,
                name: b"b".to_vec(),
            },
        );
        let renamed = RetainedEntry {
            original_name: b"z".to_vec(),
            ..retained.clone()
        };
        assert_eq!(retained_base_hash(&retained), retained_base_hash(&restored));
        assert_ne!(retained_base_hash(&retained), retained_base_hash(&renamed));
        assert_eq!(retained_base_hash(&retained).len(), 16);
    }

    #[test]
    fn nonzero_reserved_notify_slot_is_an_integrity_error() {
        let publish = |slot: Value| {
            decode_publish_reply(array(vec![
                bulk("ok"),
                Value::Int(4),
                Value::Int(5),
                Value::Int(2),
                Value::Int(5),
                Value::Int(3),
                Value::Int(100),
                Value::Int(90),
                Value::Int(-1),
                slot,
                Value::Int(270),
            ]))
        };
        assert!(publish(Value::Int(1)).is_err());
        assert!(publish(bulk("x")).is_err());
        assert!(
            decode_cas_settings_reply(array(vec![bulk("ok"), Value::Int(3), Value::Int(1)]))
                .is_err()
        );
        assert!(
            decode_update_s3_reply(array(vec![
                bulk("ok"),
                Value::Int(0),
                Value::Int(0),
                Value::Int(2),
            ]))
            .is_err()
        );
        assert!(
            decode_cas_settings_reply(array(vec![bulk("ok"), Value::Int(3), Value::Int(0)]))
                .is_ok()
        );
    }

    #[test]
    fn publish_ok_and_dup_decode_into_typed_reply() {
        let ok = array(vec![
            bulk("ok"),
            Value::Int(4),
            Value::Int(5),
            Value::Int(2),
            Value::Int(5),
            Value::Int(3),
            Value::Int(100),
            Value::Int(90),
            Value::Int(-1),
            Value::Int(0),
            Value::Int(270),
        ]);
        let reply = decode_publish_reply(ok).unwrap();
        assert!(!reply.deduplicated);
        assert_eq!(
            (reply.first_batch_version, reply.last_batch_version),
            (4, 5)
        );
        assert_eq!(reply.batch_count, 2);
        assert_eq!(reply.checkpoint_age_ms, None);
        assert_eq!(reply.total_wire_bytes, 270);

        let dup = array(vec![
            bulk("dup"),
            bulk("4"),
            bulk("5"),
            bulk("2"),
            Value::Int(5),
            Value::Int(3),
            Value::Int(100),
            Value::Int(90),
            Value::Int(42),
            Value::Int(0),
        ]);
        let reply = decode_publish_reply(dup).unwrap();
        assert!(reply.deduplicated);
        assert!(!reply.slot_seq_acked);
        assert_eq!(reply.checkpoint_age_ms, Some(42));
        assert_eq!(reply.total_wire_bytes, 0);
    }

    #[test]
    fn publish_refusals_map_to_exact_variants() {
        let cases: Vec<(Value, SharedMetadataError)> = vec![
            (
                refusal_value("FORMAT_MISMATCH", &["6", "7"]),
                SharedMetadataError::PublicationFenced(PublicationFenceReason::FormatMismatch {
                    expected: 6,
                    found: 7,
                }),
            ),
            (
                refusal_value("WRITE_REQUIREMENT_NEWER", &["3", "1"]),
                SharedMetadataError::PublicationFenced(
                    PublicationFenceReason::WriteRequirementNewer {
                        found: 3,
                        supported: 1,
                    },
                ),
            ),
            (
                refusal_value("POLICY_EPOCH_STALE", &["2", "4"]),
                SharedMetadataError::PublicationFenced(PublicationFenceReason::PolicyEpochStale {
                    expected: 2,
                    found: 4,
                }),
            ),
            (
                refusal_value("SESSION_FENCE_LOST", &[]),
                SharedMetadataError::PublicationFenced(PublicationFenceReason::SessionFenceLost),
            ),
            (
                refusal_value("PAYLOAD_PUBLICATION_FENCED", &["999"]),
                SharedMetadataError::PublicationFenced(PublicationFenceReason::PayloadObjectFenced),
            ),
            (
                refusal_value("RETAINED_STALE_EXPIRY", &["50", "1", "2"]),
                SharedMetadataError::PublicationFenced(
                    PublicationFenceReason::RetainedAuthorityRejected {
                        reason: RetainedAuthorityRejection::StaleExpiry { receipt: 50 },
                    },
                ),
            ),
            (
                refusal_value("RETAINED_NO_SHARED_ADMISSION", &["60"]),
                SharedMetadataError::PublicationFenced(
                    PublicationFenceReason::RetainedAuthorityRejected {
                        reason: RetainedAuthorityRejection::NoSharedAdmission,
                    },
                ),
            ),
            (
                refusal_value("RETAINED_CONFLICTING_TRANSITION", &["100"]),
                SharedMetadataError::PublicationFenced(
                    PublicationFenceReason::RetainedAuthorityRejected {
                        reason: RetainedAuthorityRejection::ConflictingTransition { ino: 100 },
                    },
                ),
            ),
            (
                refusal_value("RETAINED_RECEIPT_REMOVAL", &["100"]),
                SharedMetadataError::PublicationFenced(
                    PublicationFenceReason::RetainedAuthorityRejected {
                        reason: RetainedAuthorityRejection::ReceiptRemoval { ino: 100 },
                    },
                ),
            ),
            (
                refusal_value("CAS_CONFLICT", &["client_ack", "2", "3"]),
                SharedMetadataError::CasConflict {
                    resource: "client_ack",
                    expected: 2,
                    found: 3,
                },
            ),
            (
                refusal_value("EVENT_TOO_LARGE", &["129", "128"]),
                SharedMetadataError::EventTooLarge {
                    estimated: 129,
                    limit: 128,
                },
            ),
            (
                refusal_value("VOLUME_NOT_FOUND", &[]),
                SharedMetadataError::NotFound { resource: "volume" },
            ),
            (
                refusal_value("MAINTENANCE_FENCED", &["gc_lock_not_held"]),
                SharedMetadataError::MaintenanceFenced(
                    MaintenanceFenceReason::SchemaGuardUnavailable {
                        component: "gc_lock".to_owned(),
                        detail: RedactedBackendMessage::new("janitor lock not held"),
                    },
                ),
            ),
            (
                refusal_value(
                    "MAINTENANCE_FENCED",
                    &["maintenance_capability_missing", "payload_gc_v2"],
                ),
                SharedMetadataError::MaintenanceFenced(MaintenanceFenceReason::CapabilityMissing {
                    capability: "payload_gc_v2".to_owned(),
                }),
            ),
        ];
        for (value, expected) in cases {
            assert_eq!(decode_publish_reply(value).unwrap_err(), expected);
        }
    }

    #[test]
    fn unknown_or_malformed_refusals_fail_closed_as_integrity() {
        let unknown = decode_publish_reply(refusal_value("NOT_A_CODE", &[])).unwrap_err();
        assert!(matches!(unknown, SharedMetadataError::Integrity { .. }));
        let short = decode_publish_reply(array(vec![bulk("ok"), Value::Int(1)])).unwrap_err();
        assert!(matches!(short, SharedMetadataError::Integrity { .. }));
        let not_array = decode_publish_reply(Value::Int(1)).unwrap_err();
        assert!(matches!(not_array, SharedMetadataError::Integrity { .. }));
    }

    #[test]
    fn repair_and_integrity_codes_keep_their_category() {
        let stream =
            decode_publish_reply(refusal_value("STREAM_TOP_MISMATCH", &["10", "9"])).unwrap_err();
        assert!(matches!(stream, SharedMetadataError::RepairRequired { .. }));
        let wrong = decode_publish_reply(refusal_value("WRONGTYPE", &["acl", "hash", "string"]))
            .unwrap_err();
        assert!(matches!(wrong, SharedMetadataError::Integrity { .. }));
    }

    #[test]
    fn settings_conflict_decodes_authoritative_settings_payload() {
        let current = VolumeSettings {
            revision: 3,
            ..VolumeSettings::default()
        };
        let payload = serde_json::to_vec(&current).unwrap();
        let value = array(vec![
            bulk("err"),
            bulk("SETTINGS_REVISION_CONFLICT"),
            bulk("3"),
            Value::BulkString(payload),
        ]);
        match decode_cas_settings_reply(value).unwrap() {
            LuaSettingsCasReply::RevisionConflict { current: decoded } => {
                assert_eq!(decoded.revision, 3);
            }
            other @ LuaSettingsCasReply::Applied { .. } => {
                panic!("expected conflict, got {other:?}")
            }
        }
    }

    #[test]
    fn session_and_counter_replies_decode_all_shapes() {
        let session = decode_renew_session_reply(array(vec![
            bulk("ok"),
            Value::Int(2),
            Value::Int(5),
            Value::Int(100),
            Value::Int(160),
        ]))
        .unwrap();
        assert_eq!(session.fencing_token, 2);
        assert_eq!(session.policy_epoch, 5);
        assert_eq!(session.lease_expires_at_ms, 160);
        let slot = decode_reserve_reply(
            array(vec![bulk("ok"), Value::Int(7)]),
            LuaCounterReservation::ClientSlot,
        )
        .unwrap();
        assert_eq!(slot, LuaReserveReply::ClientSlot(7));
        let namespaces = decode_reserve_reply(
            array(vec![bulk("ok"), Value::Int(3), Value::Int(4)]),
            LuaCounterReservation::AllocatorNamespaces,
        )
        .unwrap();
        assert_eq!(
            namespaces,
            LuaReserveReply::AllocatorNamespaces {
                first: 3,
                second: 4
            }
        );
        assert_eq!(
            decode_advance_watermark_reply(array(vec![bulk("ok"), Value::Int(7)])).unwrap(),
            7
        );
        let prune = decode_prune_reply(array(vec![
            bulk("ok"),
            Value::Int(4),
            Value::Int(4),
            Value::Int(9),
            Value::Int(12),
            Value::Int(1),
        ]))
        .unwrap();
        assert_eq!(
            (
                prune.pruned_rows,
                prune.event_log_prune_floor,
                prune.safe_target_floor,
                prune.total_pruned_rows,
                prune.advanced
            ),
            (4, 4, 9, 12, true)
        );
        let s3 = decode_update_s3_reply(array(vec![
            bulk("ok"),
            Value::Int(0),
            Value::Int(0),
            Value::Int(0),
        ]))
        .unwrap();
        assert_eq!(
            s3,
            LuaS3UpdateReply::Applied {
                batch_version: None,
                settings_revision: None,
            }
        );
        assert_eq!(
            decode_update_s3_reply(refusal_value("FORMAT_INFO_CONFLICT", &[])).unwrap(),
            LuaS3UpdateReply::FormatInfoConflict
        );
        let negative_bv = decode_update_s3_reply(array(vec![
            bulk("ok"),
            Value::Int(-1),
            Value::Int(0),
            Value::Int(0),
        ]))
        .unwrap_err();
        assert!(matches!(negative_bv, SharedMetadataError::Integrity { .. }));
        let mismatched_presence = decode_update_s3_reply(array(vec![
            bulk("ok"),
            Value::Int(1),
            Value::Int(0),
            Value::Int(0),
        ]))
        .unwrap_err();
        assert!(matches!(
            mismatched_presence,
            SharedMetadataError::Integrity { .. }
        ));
        decode_validate_reply(array(vec![bulk("ok")])).unwrap();
        decode_reserve_volume_identity_reply(array(vec![bulk("ok")])).unwrap();
        decode_release_volume_identity_reply(array(vec![bulk("ok")])).unwrap();
    }

    #[test]
    fn destroy_fence_and_release_commands_carry_no_claim() {
        let release = args_of(&release_volume_identity_cmd(
            ["n", "u", "v", "o"],
            7,
            "vol",
            "uuid",
            "owner",
        ));
        assert_eq!(&release[7..], ["7", "vol", "uuid", "owner"]);
        let destroy = DestroyFence::Destroy {
            expected_format: b"stored-format-secret",
        };
        let fence = args_of(&begin_destroy_cmd(
            ["m", "s", "st", "f"],
            7,
            "vol",
            "uuid",
            destroy,
        ));
        assert_eq!(fence[2], "4");
        assert_eq!(&fence[10..], ["destroy", "0", "stored-format-secret"]);
        assert!(!format!("{destroy:?}").contains("secret"));
        let reclaim = args_of(&begin_destroy_cmd(
            ["m", "s", "st", "f"],
            7,
            "vol",
            "uuid",
            DestroyFence::Reclaim { min_age_ms: 5 },
        ));
        assert_eq!(&reclaim[10..], ["reclaim", "5", ""]);
    }

    #[test]
    fn destroy_fence_refusals_are_typed() {
        let refusal = |code: &str| array(vec![bulk("err"), bulk(code)]);
        let changed = decode_begin_destroy_reply(refusal("STORAGE_BINDING_CHANGED")).unwrap_err();
        assert!(
            changed.to_string().contains("S3 binding changed"),
            "{changed}"
        );
    }

    #[test]
    fn reclaim_fence_never_adopts_a_full_destroy_fence() {
        // The fence records its mode; reclaim acts only on its own fence, so a
        // volume a full destroy fenced (or one with no recorded mode) is `seeded`.
        let source = STUDIOFS_META_V1_SOURCE;
        let body = &source[source
            .find("local function begin_destroy_validate")
            .unwrap()..];
        let body = &body[..body
            .find(
                "
end
",
            )
            .unwrap()];
        assert!(
            body.contains("(state == 'destroying' and by ~= 'reclaim')"),
            "{body}"
        );
        assert!(body.contains("'state', 'destroying', 'destroying_by', mode"));
        assert!(!source.contains("sfs_destroy_claim") && !source.contains("sfs_finish_destroy"));
    }

    #[test]
    fn s3_settings_update_requires_an_active_volume() {
        // `umeta` on a destroy-fenced volume must refuse: `meta_view` throws
        // VOLUME_NOT_ACTIVE for `state = destroying`.
        let source = STUDIOFS_META_V1_SOURCE;
        let body = &source[source.find("local function update_s3_validate").unwrap()..];
        let body = &body[..body
            .find(
                "
end
",
            )
            .unwrap()];
        assert!(body.contains("local mv = meta_view(K.meta)"), "{body}");
        let meta_view = &source[source.find("local function meta_view").unwrap()..];
        assert!(meta_view.contains("if state ~= 'active' then"));
    }

    #[test]
    fn cas_and_s3_commands_order_arguments_for_their_scripts() {
        let change = LuaSettingsEvent {
            next_payload: b"{}".to_vec(),
            client_id: "c".to_owned(),
            client_timestamp_ms: 5,
            event_type: 19,
            event_payload: b"ev".to_vec(),
        };
        let cas = args_of(&cas_volume_settings_cmd(
            ["k"; 6],
            &LuaSettingsCasRequest {
                fence: fence(),
                expected_revision: 2,
                change: change.clone(),
            },
        ));
        // FCALL, name, numkeys, 6 keys, then 6 fence + 6 CAS ARGV.
        assert_eq!(cas.len(), 3 + 6 + 12);
        assert_eq!(&cas[3 + 6 + 6..], ["2", "c", "5", "19", "ev", "{}"]);

        let s3_none = args_of(&update_s3_settings_cmd(
            ["k"; 7],
            &LuaS3UpdateRequest {
                fence: fence(),
                expected_uuid: "u".to_owned(),
                expected_format_info: b"{\"old\":1}".to_vec(),
                next_format_info: b"{}".to_vec(),
                settings: None,
            },
        ));
        // FCALL, name, numkeys, 7 keys, then 16 ARGV.
        assert_eq!(s3_none.len(), 3 + 7 + 16);
        // ARGV: 6 fence, uuid, expected format info, next format info, then the has-settings flag.
        assert_eq!(
            s3_none[3 + 7 + 6 + 1],
            "{\"old\":1}",
            "expected format info JSON"
        );
        assert_eq!(s3_none[3 + 7 + 6 + 2], "{}", "next format info JSON");
        assert_eq!(s3_none[3 + 7 + 6 + 3], "0", "has_settings_update flag");
    }

    #[test]
    fn fcall_numkeys_matches_declared_key_count() {
        let touch = args_of(&touch_aof_barrier_cmd(["a", "b"]));
        assert_eq!(touch[2], "2");
        let release = args_of(&release_client_ack_cmd(
            ["a", "b", "c", "d"],
            &LuaReleaseClientAck {
                fence: fence(),
                client_slot: 1,
                final_slot_seq: 2,
            },
        ));
        assert_eq!(release[2], "4");
        let prune = args_of(&prune_event_log_cmd(
            ["k"; 7],
            &LuaPruneRequest {
                maintenance_epoch: 3,
                max_batches: 64,
                maintain_capabilities: vec!["payload_gc_v2".to_owned()],
            },
        ));
        assert_eq!(
            &prune[3..],
            [
                "k",
                "k",
                "k",
                "k",
                "k",
                "k",
                "k",
                "3",
                "64",
                "1",
                "payload_gc_v2"
            ]
        );
    }

    #[test]
    fn packed_command_is_resp_fcall_for_publish() {
        let cmd = publish_event_batch_cmd(["k"; 19], &sample_publish(Vec::new()));
        let packed = String::from_utf8_lossy(&cmd.get_packed_command()).into_owned();
        assert!(packed.starts_with('*'));
        assert!(packed.contains("FCALL"));
        assert!(packed.contains(FN_PUBLISH_EVENT_BATCH));
    }
}
