//! Redis keyspace registry for the `studiofs_meta_v1` engine (SFS-1043).
//!
//! Every key carries exactly one hash tag: `{global}` for deployment keys and
//! `{v:<volume_id>}` for volume keys. The per-operation key slices below are the
//! exact `KEYS` lists each Lua entry point declares, in protocol order.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::collections::BTreeMap;
use std::fmt;

use sha2::{Digest, Sha256};

use crate::engine::UpgradeRequiredReason;
use crate::shared_metadata::error::{
    RedactedBackendMessage, SharedMetadataError, SharedMetadataResult,
};

/// Default namespace prefix `P` for deployment keys.
pub const DEFAULT_REDIS_KEY_PREFIX: &str = "sfs:v1";
/// Redis Function library that owns every mutating entry point.
pub const REDIS_LUA_LIBRARY_NAME: &str = "studiofs_meta_v1";
/// Layout version shared by every component in `P:{global}:layout`.
pub const REDIS_LAYOUT_VERSION: u32 = 1;

const MAX_PREFIX_BYTES: usize = 64;

fn keyspace_error(detail: &str) -> SharedMetadataError {
    // ponytail: Storage is the closest existing variant for a refused config value;
    // add a dedicated variant only if callers need to branch on it.
    SharedMetadataError::Storage {
        operation: "redis_keyspace",
        detail: RedactedBackendMessage::new(detail),
    }
}

/// Validated Redis namespace prefix `P`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedisKeyPrefix(String);

impl RedisKeyPrefix {
    /// Validates and wraps a namespace prefix.
    ///
    /// # Errors
    ///
    /// Returns [`SharedMetadataError::Storage`] when the prefix is empty, longer
    /// than 64 bytes, or contains anything outside `[A-Za-z0-9:._-]` (including
    /// whitespace and the hash-tag braces `{` and `}`).
    pub fn new(prefix: impl Into<String>) -> SharedMetadataResult<Self> {
        let prefix = prefix.into();
        let valid = !prefix.is_empty()
            && prefix.len() <= MAX_PREFIX_BYTES
            && prefix.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b':' | b'.' | b'_' | b'-')
            });
        if valid {
            Ok(Self(prefix))
        } else {
            Err(keyspace_error("invalid redis key prefix"))
        }
    }

    /// Returns the default `sfs:v1` prefix. Infallible because the literal is valid.
    #[must_use]
    pub fn default_v1() -> Self {
        Self(DEFAULT_REDIS_KEY_PREFIX.to_owned())
    }

    /// Returns the prefix text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for RedisKeyPrefix {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Returns the first 16 lowercase hex characters (8 bytes) of SHA-256 over `bytes`.
///
/// This is the checksum format recorded in `P:{global}:layout` and used for the
/// Lua library revision.
#[must_use]
pub fn sha256_hex_16(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .take(8)
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Deployment-global keys (`P:{global}:*`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GlobalKeys {
    /// `P:{global}:layout`, the layout component registry hash.
    pub layout: String,
    /// `P:{global}:layout:lock`, exclusive lease serializing layout/library installation.
    pub layout_lock: String,
    /// `P:{global}:vol:next_id`, the monotonic volume id counter.
    pub vol_next_id: String,
    /// `P:{global}:vol:names`, the unique volume name index.
    pub vol_names: String,
    /// `P:{global}:vol:uuids`, the unique volume UUID index.
    pub vol_uuids: String,
    /// `P:{global}:vols`, the authoritative volume membership set.
    pub vols: String,
    /// `P:{global}:vol:init_owner`, `<vol_id> -> <init token>` of the attempt
    /// owning the identity reservation.
    pub vol_init_owner: String,
}

impl GlobalKeys {
    /// Builds the global key set under `prefix`.
    #[must_use]
    pub fn new(prefix: &RedisKeyPrefix) -> Self {
        let key = |suffix: &str| format!("{}:{{global}}:{suffix}", prefix.as_str());
        Self {
            layout: key("layout"),
            layout_lock: key("layout:lock"),
            vol_next_id: key("vol:next_id"),
            vol_names: key("vol:names"),
            vol_uuids: key("vol:uuids"),
            vols: key("vols"),
            vol_init_owner: key("vol:init_owner"),
        }
    }

    /// `KEYS` for `sfs_commit_layout`.
    #[must_use]
    pub fn layout_commit_keys(&self) -> [&str; 2] {
        [self.layout.as_str(), self.layout_lock.as_str()]
    }

    /// `KEYS` for `sfs_reserve_volume_identity` and `sfs_release_volume_identity`.
    #[must_use]
    pub fn volume_identity_keys(&self) -> [&str; 4] {
        [
            self.vol_names.as_str(),
            self.vol_uuids.as_str(),
            self.vols.as_str(),
            self.vol_init_owner.as_str(),
        ]
    }
}

/// Volume-scoped keys (`P:{v:<volume_id>}:*`) and their per-operation key lists.
///
/// The struct covers the keys that Lua entry points declare plus the two
/// pub/sub channels. It does not cover the dynamic checkpoint blobs
/// (`chk:blob:*`) or snapshot proof hashes (`snap:proofs:*`); those are
/// reclaimed through their own index sets during destroy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeKeys {
    /// `meta`, the volume identity and state hash.
    pub meta: String,
    /// `meta:aof_barrier`, the idempotent `WAITAOF` fallback marker.
    pub meta_aof_barrier: String,
    /// `format_info`, the raw `FormatInfo` JSON (contains S3 credentials).
    pub format_info: String,
    /// `settings`, the CAS-protected volume settings hash.
    pub settings: String,
    /// `crypto:keys`, the volume crypto key hash.
    pub crypto_keys: String,
    /// `proto`, the volume protocol policy hash.
    pub proto: String,
    /// `proto:hist`, the append-only policy cutover history.
    pub proto_hist: String,
    /// `sess:data`, the client session hash.
    pub sess_data: String,
    /// `sess:exp`, the client session expiry index.
    pub sess_exp: String,
    /// `counters`, the monotonic allocator counters.
    pub counters: String,
    /// `watermarks`, the snapshot payload upload watermarks.
    pub watermarks: String,
    /// `events`, the event log stream.
    pub events: String,
    /// `events:idx`, the per-batch event count and wire byte index.
    pub events_idx: String,
    /// `client:ack`, the durable per-client-slot acknowledgement hash.
    pub client_ack: String,
    /// `receipts`, the publication idempotency receipts.
    pub receipts: String,
    /// `receipts:ver`, the receipt index by last batch (no pruner; see the protocol doc).
    pub receipts_ver: String,
    /// `trash:auth`, the trash entry authority records.
    pub trash_auth: String,
    /// `acl`, the ACL projection hash.
    pub acl: String,
    /// `chk:lease`, the single-flight checkpoint publisher lease.
    pub chk_lease: String,
    /// `chk:index`, the multi-format serving checkpoint manifest hash.
    pub chk_index: String,
    /// `chk:active`, the newest compatible checkpoint version per encoding.
    pub chk_active: String,
    /// `chk:staging`, the in-flight checkpoint chunk upload tracker.
    pub chk_staging: String,
    /// `chk:parts`, the per-chunk upload presence map.
    pub chk_parts: String,
    /// `chk:readers`, the server-`TIME` checkpoint download reader pins.
    pub chk_readers: String,
    /// `chk:reap`, the durable retired-checkpoint reclamation queue.
    pub chk_reap: String,
    /// `snap:cat`, the snapshot v2 catalog hash.
    pub snap_cat: String,
    /// `snap:cuts`, the snapshot cut positions.
    pub snap_cuts: String,
    /// `snap:src`, the snapshot source checkpoint descriptors.
    pub snap_src: String,
    /// `snap:src_floor`, the snapshot-retained event floors.
    pub snap_src_floor: String,
    /// `snap:iref`, the per-reference presence map.
    pub snap_iref: String,
    /// `snap:refcnt`, the per-object reference counts.
    pub snap_refcnt: String,
    /// `snap:reach:open`, the open reachability intervals.
    pub snap_reach_open: String,
    /// `snap:reach:hist`, the closed reachability intervals.
    pub snap_reach_hist: String,
    /// `snap:reach:batches`, the per-batch reachability idempotency guard.
    pub snap_reach_batches: String,
    /// `snap:reach:init`, the reachability initialization marker.
    pub snap_reach_init: String,
    /// `snap:jobs`, the snapshot creation job records.
    pub snap_jobs: String,
    /// `snap:jobs:q`, the snapshot creation job scheduling queue.
    pub snap_jobs_q: String,
    /// `snap:cleanup`, the snapshot cleanup leases.
    pub snap_cleanup: String,
    /// `snap:cleanup:q`, the snapshot cleanup queue.
    pub snap_cleanup_q: String,
    /// `snap:cleanup:lease_exp`, the live snapshot cleanup lease expiry index
    /// (maintained by SFS-1047 writers; read by the maintenance probe).
    pub snap_cleanup_lease_exp: String,
    /// `snap:mounts`, the snapshot mount leases.
    pub snap_mounts: String,
    /// `snap:mounts:exp`, the snapshot mount lease expiry index.
    pub snap_mounts_exp: String,
    /// `snap:art`, the published snapshot artifact descriptors.
    pub snap_art: String,
    /// `snap:art:att`, the in-flight snapshot artifact attempts.
    pub snap_art_att: String,
    /// `snap:policy`, the snapshot retention policy hash.
    pub snap_policy: String,
    /// `snap:policy:slots`, the snapshot policy daily slot map.
    pub snap_policy_slots: String,
    /// `gc:lock`, the Janitor lease.
    pub gc_lock: String,
    /// `gc:uploads`, the payload upload ledger.
    pub gc_uploads: String,
    /// `gc:uploads:open`, the reconcile candidate index of uploading and
    /// retry_wait objects, keyed by zero-padded object id (SFS-1047 WU3).
    pub gc_uploads_open: String,
    /// `gc:uploads:lease_exp`, the live object reconcile lease expiry index for
    /// `delete_pending` objects (maintained by SFS-1047 writers).
    pub gc_uploads_lease_exp: String,
    /// `gc:cand`, the GC candidate queue.
    pub gc_cand: String,
    /// `gc:fences`, the terminal deletion fences eligible for pruning.
    pub gc_fences: String,
    /// `gc:sweep`, the resumable Janitor sweep cursors.
    pub gc_sweep: String,
    /// `gc:reconcile_cur`, the resumable upload-reconciliation cursors.
    pub gc_reconcile_cur: String,
    /// `gc:frags`, the uploaded fragment reconciliation ledger.
    pub gc_frags: String,
    /// `locks`, the shared file-lock leases.
    pub locks: String,
    /// `locks:exp`, the shared file-lock lease expiry index.
    pub locks_exp: String,
    /// `locks:floor`, the largest generation of any pruned file-lock record.
    pub locks_floor: String,
    /// `ch:meta`, the metadata change hint channel (pub/sub, not a key).
    pub ch_meta: String,
    /// `ch:lock`, the file lock change hint channel (pub/sub, not a key).
    pub ch_lock: String,
}

fn volume_key(prefix: &RedisKeyPrefix, volume_id: i64, suffix: &str) -> String {
    format!("{}:{{v:{volume_id}}}:{suffix}", prefix.as_str())
}

impl VolumeKeys {
    /// Builds the volume key set for `volume_id` under `prefix`.
    ///
    /// # Errors
    ///
    /// Returns [`SharedMetadataError::Storage`] when `volume_id` is not positive.
    pub fn new(prefix: &RedisKeyPrefix, volume_id: i64) -> SharedMetadataResult<Self> {
        if volume_id <= 0 {
            return Err(keyspace_error("volume id must be positive"));
        }
        let key = |suffix: &str| volume_key(prefix, volume_id, suffix);
        Ok(Self {
            meta: key("meta"),
            meta_aof_barrier: key("meta:aof_barrier"),
            format_info: key("format_info"),
            settings: key("settings"),
            crypto_keys: key("crypto:keys"),
            proto: key("proto"),
            proto_hist: key("proto:hist"),
            sess_data: key("sess:data"),
            sess_exp: key("sess:exp"),
            counters: key("counters"),
            watermarks: key("watermarks"),
            events: key("events"),
            events_idx: key("events:idx"),
            client_ack: key("client:ack"),
            receipts: key("receipts"),
            receipts_ver: key("receipts:ver"),
            trash_auth: key("trash:auth"),
            acl: key("acl"),
            chk_lease: key("chk:lease"),
            chk_index: key("chk:index"),
            chk_active: key("chk:active"),
            chk_staging: key("chk:staging"),
            chk_parts: key("chk:parts"),
            chk_readers: key("chk:readers"),
            chk_reap: key("chk:reap"),
            snap_cat: key("snap:cat"),
            snap_cuts: key("snap:cuts"),
            snap_src: key("snap:src"),
            snap_src_floor: key("snap:src_floor"),
            snap_iref: key("snap:iref"),
            snap_refcnt: key("snap:refcnt"),
            snap_reach_open: key("snap:reach:open"),
            snap_reach_hist: key("snap:reach:hist"),
            snap_reach_batches: key("snap:reach:batches"),
            snap_reach_init: key("snap:reach:init"),
            snap_jobs: key("snap:jobs"),
            snap_jobs_q: key("snap:jobs:q"),
            snap_cleanup: key("snap:cleanup"),
            snap_cleanup_q: key("snap:cleanup:q"),
            snap_cleanup_lease_exp: key("snap:cleanup:lease_exp"),
            snap_mounts: key("snap:mounts"),
            snap_mounts_exp: key("snap:mounts:exp"),
            snap_art: key("snap:art"),
            snap_art_att: key("snap:art:att"),
            snap_policy: key("snap:policy"),
            snap_policy_slots: key("snap:policy:slots"),
            gc_lock: key("gc:lock"),
            gc_uploads: key("gc:uploads"),
            gc_uploads_open: key("gc:uploads:open"),
            gc_uploads_lease_exp: key("gc:uploads:lease_exp"),
            gc_cand: key("gc:cand"),
            gc_fences: key("gc:fences"),
            gc_sweep: key("gc:sweep"),
            gc_reconcile_cur: key("gc:reconcile_cur"),
            gc_frags: key("gc:frags"),
            locks: key("locks"),
            locks_exp: key("locks:exp"),
            locks_floor: key("locks:floor"),
            ch_meta: key("ch:meta"),
            ch_lock: key("ch:lock"),
        })
    }

    /// `KEYS` for `publish_event_batch`, in exact protocol order.
    #[must_use]
    pub fn publish_event_batch_keys(&self) -> [&str; 19] {
        [
            self.meta.as_str(),
            self.proto.as_str(),
            self.sess_data.as_str(),
            self.client_ack.as_str(),
            self.receipts.as_str(),
            self.receipts_ver.as_str(),
            self.settings.as_str(),
            self.trash_auth.as_str(),
            self.acl.as_str(),
            self.events.as_str(),
            self.events_idx.as_str(),
            self.snap_iref.as_str(),
            self.snap_refcnt.as_str(),
            self.snap_reach_open.as_str(),
            self.snap_reach_hist.as_str(),
            self.snap_reach_batches.as_str(),
            self.gc_uploads.as_str(),
            self.gc_cand.as_str(),
            self.watermarks.as_str(),
        ]
    }

    /// `KEYS` for session validation.
    #[must_use]
    pub fn validate_session_keys(&self) -> [&str; 3] {
        [
            self.meta.as_str(),
            self.proto.as_str(),
            self.sess_data.as_str(),
        ]
    }

    /// `KEYS` for touching the AOF barrier before `WAITAOF`.
    #[must_use]
    pub fn touch_aof_barrier_keys(&self) -> [&str; 2] {
        [self.meta.as_str(), self.meta_aof_barrier.as_str()]
    }

    /// `KEYS` for session acquisition.
    #[must_use]
    pub fn session_keys(&self) -> [&str; 3] {
        [
            self.meta.as_str(),
            self.sess_data.as_str(),
            self.sess_exp.as_str(),
        ]
    }

    /// `KEYS` for session lease renewal.
    #[must_use]
    pub fn renew_session_keys(&self) -> [&str; 4] {
        [
            self.meta.as_str(),
            self.sess_data.as_str(),
            self.sess_exp.as_str(),
            self.client_ack.as_str(),
        ]
    }

    /// `KEYS` for releasing a client slot acknowledgement.
    #[must_use]
    pub fn release_client_ack_keys(&self) -> [&str; 4] {
        [
            self.meta.as_str(),
            self.proto.as_str(),
            self.sess_data.as_str(),
            self.client_ack.as_str(),
        ]
    }

    /// `KEYS` for reserving a client slot and allocator counters.
    #[must_use]
    pub fn reserve_counter_keys(&self) -> [&str; 3] {
        [
            self.meta.as_str(),
            self.counters.as_str(),
            self.client_ack.as_str(),
        ]
    }

    /// `KEYS` for advancing a payload upload watermark.
    #[must_use]
    pub fn advance_watermark_keys(&self) -> [&str; 2] {
        [self.meta.as_str(), self.watermarks.as_str()]
    }

    /// `KEYS` for CAS-updating volume settings.
    #[must_use]
    pub fn cas_volume_settings_keys(&self) -> [&str; 6] {
        [
            self.meta.as_str(),
            self.proto.as_str(),
            self.sess_data.as_str(),
            self.settings.as_str(),
            self.events.as_str(),
            self.events_idx.as_str(),
        ]
    }

    /// `KEYS` for updating S3 settings (format info plus settings event).
    #[must_use]
    pub fn update_s3_settings_keys(&self) -> [&str; 7] {
        [
            self.meta.as_str(),
            self.proto.as_str(),
            self.sess_data.as_str(),
            self.format_info.as_str(),
            self.settings.as_str(),
            self.events.as_str(),
            self.events_idx.as_str(),
        ]
    }

    /// `KEYS` for `sfs_restore_volume_begin` (SFS-1165).
    #[must_use]
    pub fn restore_volume_begin_keys(&self) -> [&str; 6] {
        [
            self.meta.as_str(),
            self.proto.as_str(),
            self.proto_hist.as_str(),
            self.counters.as_str(),
            self.events.as_str(),
            self.sess_data.as_str(),
        ]
    }

    /// `KEYS` for `sfs_restore_event_page` (SFS-1165).
    #[must_use]
    pub fn restore_event_page_keys(&self) -> [&str; 3] {
        [
            self.meta.as_str(),
            self.events.as_str(),
            self.events_idx.as_str(),
        ]
    }

    /// `KEYS` for `sfs_restore_reachability` (SFS-1165).
    #[must_use]
    pub fn restore_reachability_keys(&self) -> [&str; 4] {
        [
            self.meta.as_str(),
            self.snap_iref.as_str(),
            self.snap_refcnt.as_str(),
            self.snap_reach_open.as_str(),
        ]
    }

    /// `KEYS` for `sfs_seed_trash_authority` (SFS-1047 WU2).
    #[must_use]
    pub fn seed_trash_authority_keys(&self) -> [&str; 2] {
        [self.meta.as_str(), self.trash_auth.as_str()]
    }

    /// `KEYS` for `sfs_prune_event_log`.
    #[must_use]
    pub fn prune_event_log_keys(&self) -> [&str; 7] {
        [
            self.meta.as_str(),
            self.proto.as_str(),
            self.events.as_str(),
            self.events_idx.as_str(),
            self.snap_src_floor.as_str(),
            self.snap_cuts.as_str(),
            self.snap_reach_batches.as_str(),
        ]
    }

    /// `KEYS` for claiming or renewing the checkpoint publisher lease.
    #[must_use]
    pub fn claim_checkpoint_lease_keys(&self) -> [&str; 2] {
        [self.meta.as_str(), self.chk_lease.as_str()]
    }

    /// `KEYS` for `sfs_janitor_lock_*` (acquire, renew, release, validate, read).
    #[must_use]
    pub fn janitor_lock_keys(&self) -> [&str; 2] {
        [self.meta.as_str(), self.gc_lock.as_str()]
    }

    /// `KEYS` for `sfs_frag_upload_begin` (SFS-1047 WU3), in script order.
    #[must_use]
    pub fn frag_upload_begin_keys(&self) -> [&str; 5] {
        [
            self.meta.as_str(),
            self.gc_uploads.as_str(),
            self.gc_frags.as_str(),
            self.gc_uploads_open.as_str(),
            self.watermarks.as_str(),
        ]
    }

    /// `KEYS` for `sfs_frag_upload_confirm`.
    #[must_use]
    pub fn frag_upload_confirm_keys(&self) -> [&str; 4] {
        [
            self.meta.as_str(),
            self.gc_uploads.as_str(),
            self.gc_frags.as_str(),
            self.gc_uploads_open.as_str(),
        ]
    }

    /// `KEYS` for `sfs_frag_reconcile_claim`.
    #[must_use]
    pub fn frag_reconcile_claim_keys(&self) -> [&str; 5] {
        [
            self.meta.as_str(),
            self.gc_uploads.as_str(),
            self.gc_frags.as_str(),
            self.gc_uploads_open.as_str(),
            self.gc_reconcile_cur.as_str(),
        ]
    }

    /// `KEYS` for `sfs_frag_reconcile_finish`.
    #[must_use]
    pub fn frag_reconcile_finish_keys(&self) -> [&str; 5] {
        [
            self.meta.as_str(),
            self.gc_uploads.as_str(),
            self.gc_frags.as_str(),
            self.gc_uploads_open.as_str(),
            self.gc_cand.as_str(),
        ]
    }

    /// `KEYS` for `sfs_claim_uploaded_object_deletion`: the maintenance fence,
    /// the object record and lease index, the pin inputs, the candidate queue,
    /// and the janitor lease the claim is fenced by.
    #[must_use]
    pub fn claim_uploaded_object_deletion_keys(&self) -> [&str; 10] {
        [
            self.meta.as_str(),
            self.proto.as_str(),
            self.gc_uploads.as_str(),
            self.gc_uploads_lease_exp.as_str(),
            self.snap_cuts.as_str(),
            self.snap_refcnt.as_str(),
            self.snap_reach_open.as_str(),
            self.snap_reach_hist.as_str(),
            self.gc_cand.as_str(),
            self.gc_lock.as_str(),
        ]
    }

    /// `KEYS` for `sfs_janitor_protection` (read-only eligibility inputs).
    #[must_use]
    pub fn janitor_protection_keys(&self) -> [&str; 7] {
        [
            self.meta.as_str(),
            self.gc_uploads.as_str(),
            self.snap_refcnt.as_str(),
            self.snap_cuts.as_str(),
            self.snap_reach_open.as_str(),
            self.snap_reach_hist.as_str(),
            self.gc_cand.as_str(),
        ]
    }

    /// `KEYS` for `sfs_gc_candidate_page` (read-only).
    #[must_use]
    pub fn gc_candidate_page_keys(&self) -> [&str; 2] {
        [self.meta.as_str(), self.gc_cand.as_str()]
    }

    /// `KEYS` for `sfs_claim_object_deletions`: the maintenance fence, the Janitor
    /// lock, the object record and lease index, the candidate queue, and the pins.
    #[must_use]
    pub fn claim_object_deletions_keys(&self) -> [&str; 10] {
        [
            self.meta.as_str(),
            self.proto.as_str(),
            self.gc_lock.as_str(),
            self.gc_uploads.as_str(),
            self.gc_uploads_lease_exp.as_str(),
            self.gc_cand.as_str(),
            self.snap_refcnt.as_str(),
            self.snap_cuts.as_str(),
            self.snap_reach_open.as_str(),
            self.snap_reach_hist.as_str(),
        ]
    }

    /// `KEYS` for `sfs_settle_object_deletions`.
    #[must_use]
    pub fn settle_object_deletions_keys(&self) -> [&str; 5] {
        [
            self.meta.as_str(),
            self.gc_uploads.as_str(),
            self.gc_uploads_lease_exp.as_str(),
            self.gc_cand.as_str(),
            self.gc_fences.as_str(),
        ]
    }

    /// `KEYS` for `sfs_prune_deletion_fences`.
    #[must_use]
    pub fn prune_deletion_fences_keys(&self) -> [&str; 8] {
        [
            self.meta.as_str(),
            self.proto.as_str(),
            self.gc_lock.as_str(),
            self.gc_uploads.as_str(),
            self.gc_frags.as_str(),
            self.gc_fences.as_str(),
            self.watermarks.as_str(),
            self.snap_reach_hist.as_str(),
        ]
    }

    /// `KEYS` for `sfs_retire_abandoned_uploads`.
    #[must_use]
    pub fn retire_abandoned_uploads_keys(&self) -> [&str; 10] {
        [
            self.meta.as_str(),
            self.proto.as_str(),
            self.gc_lock.as_str(),
            self.gc_uploads.as_str(),
            self.gc_uploads_open.as_str(),
            self.gc_cand.as_str(),
            self.snap_refcnt.as_str(),
            self.snap_cuts.as_str(),
            self.snap_reach_open.as_str(),
            self.snap_reach_hist.as_str(),
        ]
    }

    /// `KEYS` for `sfs_save_sweep_checkpoint`.
    #[must_use]
    pub fn save_sweep_checkpoint_keys(&self) -> [&str; 4] {
        [
            self.meta.as_str(),
            self.proto.as_str(),
            self.gc_lock.as_str(),
            self.gc_sweep.as_str(),
        ]
    }

    /// `KEYS` for `sfs_finish_uploaded_object_deletion`.
    #[must_use]
    pub fn finish_uploaded_object_deletion_keys(&self) -> [&str; 3] {
        [
            self.meta.as_str(),
            self.gc_uploads.as_str(),
            self.gc_uploads_lease_exp.as_str(),
        ]
    }

    /// `KEYS` for `sfs_maintenance_activity`: the Janitor lease and both expiry indexes.
    #[must_use]
    pub fn maintenance_activity_keys(&self) -> [&str; 4] {
        [
            self.meta.as_str(),
            self.gc_lock.as_str(),
            self.snap_cleanup_lease_exp.as_str(),
            self.gc_uploads_lease_exp.as_str(),
        ]
    }

    /// `KEYS` for releasing the checkpoint publisher lease.
    #[must_use]
    pub fn release_checkpoint_lease_keys(&self) -> [&str; 1] {
        [self.chk_lease.as_str()]
    }

    /// `KEYS` for reading one file-lock lease.
    #[must_use]
    pub fn read_file_lock_keys(&self) -> [&str; 2] {
        [self.meta.as_str(), self.locks.as_str()]
    }

    /// `KEYS` for acquiring a shared or exclusive file-lock lease.
    #[must_use]
    pub fn acquire_file_lock_keys(&self) -> [&str; 4] {
        [
            self.meta.as_str(),
            self.locks.as_str(),
            self.locks_exp.as_str(),
            self.locks_floor.as_str(),
        ]
    }

    /// `KEYS` for renewing or releasing a file-lock lease.
    #[must_use]
    pub fn renew_file_lock_keys(&self) -> [&str; 3] {
        [
            self.meta.as_str(),
            self.locks.as_str(),
            self.locks_exp.as_str(),
        ]
    }

    /// `KEYS` for pruning expired file-lock records.
    #[must_use]
    pub fn prune_expired_file_locks_keys(&self) -> [&str; 4] {
        self.acquire_file_lock_keys()
    }

    /// `KEYS` for staging a new checkpoint generation.
    #[must_use]
    pub fn begin_checkpoint_keys(&self) -> [&str; 8] {
        [
            self.meta.as_str(),
            self.sess_data.as_str(),
            self.chk_lease.as_str(),
            self.chk_index.as_str(),
            self.chk_staging.as_str(),
            self.chk_parts.as_str(),
            self.chk_reap.as_str(),
            self.chk_active.as_str(),
        ]
    }

    /// `KEYS` (without the chunk key) for uploading one checkpoint chunk.
    #[must_use]
    pub fn put_checkpoint_chunk_keys(&self) -> [&str; 3] {
        [
            self.chk_lease.as_str(),
            self.chk_staging.as_str(),
            self.chk_parts.as_str(),
        ]
    }

    /// `KEYS` for atomically publishing a fully staged checkpoint generation.
    #[must_use]
    pub fn commit_checkpoint_keys(&self) -> [&str; 9] {
        [
            self.meta.as_str(),
            self.sess_data.as_str(),
            self.chk_lease.as_str(),
            self.chk_index.as_str(),
            self.chk_active.as_str(),
            self.chk_staging.as_str(),
            self.chk_parts.as_str(),
            self.chk_reap.as_str(),
            self.format_info.as_str(),
        ]
    }

    /// `KEYS` for selecting and pinning a compatible checkpoint generation.
    #[must_use]
    pub fn pin_checkpoint_keys(&self) -> [&str; 4] {
        [
            self.meta.as_str(),
            self.chk_index.as_str(),
            self.chk_readers.as_str(),
            self.format_info.as_str(),
        ]
    }

    /// `KEYS` for releasing a checkpoint reader pin.
    #[must_use]
    pub fn unpin_checkpoint_keys(&self) -> [&str; 1] {
        [self.chk_readers.as_str()]
    }

    /// Leading `KEYS` (before the chunk keys) for reaping a retired generation.
    #[must_use]
    pub fn reap_checkpoint_keys(&self) -> [&str; 4] {
        [
            self.chk_active.as_str(),
            self.chk_reap.as_str(),
            self.chk_readers.as_str(),
            self.chk_index.as_str(),
        ]
    }

    /// `KEYS` for the read-only atomic classification of a checkpoint commit.
    #[must_use]
    pub fn checkpoint_commit_status_keys(&self) -> [&str; 6] {
        [
            self.meta.as_str(),
            self.chk_index.as_str(),
            self.chk_active.as_str(),
            self.chk_staging.as_str(),
            self.chk_parts.as_str(),
            self.format_info.as_str(),
        ]
    }

    /// Dynamic `chk:blob:<gen>:<idx>` key of one immutable checkpoint chunk,
    /// in the same `{v:<vol_id>}` hash slot as every other volume key.
    #[must_use]
    pub fn checkpoint_blob_key(&self, generation: u64, index: u64) -> String {
        let base = self
            .chk_staging
            .strip_suffix("chk:staging")
            .unwrap_or(self.chk_staging.as_str());
        format!("{base}chk:blob:{generation}:{index}")
    }

    /// Dynamic `snap:proofs:<snapshot_id>` hash of one snapshot's verified payload
    /// proofs, in the same `{v:<vol_id>}` hash slot. Reclaimed by snapshot cleanup
    /// (SFS-1047 WU6) or volume destroy through the `snap:cat` index, never `KEYS`.
    #[must_use]
    pub fn snapshot_proofs_key(&self, snapshot_id: &str) -> String {
        let base = self
            .snap_cat
            .strip_suffix("snap:cat")
            .unwrap_or(self.snap_cat.as_str());
        format!("{base}snap:proofs:{snapshot_id}")
    }

    /// `KEYS` for `sfs_snap_capture_cut` (9 keys).
    #[must_use]
    pub fn snapshot_capture_keys(&self) -> [&str; 9] {
        [
            self.meta.as_str(),
            self.chk_index.as_str(),
            self.chk_readers.as_str(),
            self.snap_cat.as_str(),
            self.snap_cuts.as_str(),
            self.snap_src.as_str(),
            self.snap_src_floor.as_str(),
            self.snap_jobs.as_str(),
            self.snap_jobs_q.as_str(),
        ]
    }

    /// `KEYS` for `sfs_snap_job_claim` (4 keys: meta, catalog, jobs, queue).
    #[must_use]
    pub fn snapshot_claim_keys(&self) -> [&str; 4] {
        [
            self.meta.as_str(),
            self.snap_cat.as_str(),
            self.snap_jobs.as_str(),
            self.snap_jobs_q.as_str(),
        ]
    }

    /// `KEYS` for the job lease functions renew, release, and retry-wait (3 keys).
    #[must_use]
    pub fn snapshot_lease_keys(&self) -> [&str; 3] {
        [
            self.meta.as_str(),
            self.snap_jobs.as_str(),
            self.snap_jobs_q.as_str(),
        ]
    }

    /// `KEYS` for `sfs_snap_job_fail` (4 keys).
    #[must_use]
    pub fn snapshot_fail_keys(&self) -> [&str; 4] {
        self.snapshot_claim_keys()
    }

    /// `KEYS` for `sfs_snap_delete` (6 keys: meta, catalog, jobs, jobs queue, cleanup queue, proto).
    #[must_use]
    pub fn snapshot_delete_keys(&self) -> [&str; 6] {
        [
            self.meta.as_str(),
            self.snap_cat.as_str(),
            self.snap_jobs.as_str(),
            self.snap_jobs_q.as_str(),
            self.snap_cleanup_q.as_str(),
            self.proto.as_str(),
        ]
    }

    /// `KEYS` for `sfs_snap_job_publish_ready` (8 keys: adds the policy hash and cleanup queue).
    #[must_use]
    pub fn snapshot_publish_keys(&self) -> [&str; 8] {
        [
            self.meta.as_str(),
            self.snap_cat.as_str(),
            self.snap_jobs.as_str(),
            self.snap_jobs_q.as_str(),
            self.snap_art.as_str(),
            self.snap_art_att.as_str(),
            self.snap_policy.as_str(),
            self.snap_cleanup_q.as_str(),
        ]
    }

    /// `KEYS` for `sfs_snap_cleanup_claim` (10 keys).
    #[must_use]
    pub fn snapshot_cleanup_claim_keys(&self) -> [&str; 10] {
        [
            self.meta.as_str(),
            self.proto.as_str(),
            self.snap_cleanup.as_str(),
            self.snap_cleanup_q.as_str(),
            self.snap_cleanup_lease_exp.as_str(),
            self.snap_cat.as_str(),
            self.snap_jobs.as_str(),
            self.snap_jobs_q.as_str(),
            self.snap_mounts.as_str(),
            self.snap_mounts_exp.as_str(),
        ]
    }

    /// `KEYS` for `sfs_snap_cleanup_renew` (4 keys).
    #[must_use]
    pub fn snapshot_cleanup_renew_keys(&self) -> [&str; 4] {
        [
            self.meta.as_str(),
            self.proto.as_str(),
            self.snap_cleanup.as_str(),
            self.snap_cleanup_lease_exp.as_str(),
        ]
    }

    /// `KEYS` for `sfs_snap_cleanup_release` (2 keys).
    #[must_use]
    pub fn snapshot_cleanup_release_keys(&self) -> [&str; 2] {
        [
            self.snap_cleanup.as_str(),
            self.snap_cleanup_lease_exp.as_str(),
        ]
    }

    /// `KEYS` for `sfs_snap_cleanup_finalize` (16 keys). The per-snapshot proof hash is
    /// dynamic and comes last; it is reclaimed with `UNLINK`, never by a scan.
    #[must_use]
    pub fn snapshot_cleanup_finalize_keys(&self, snapshot_id: &str) -> Vec<String> {
        let mut keys: Vec<String> = [
            self.meta.as_str(),
            self.proto.as_str(),
            self.snap_cleanup.as_str(),
            self.snap_cleanup_q.as_str(),
            self.snap_cleanup_lease_exp.as_str(),
            self.snap_cat.as_str(),
            self.snap_jobs.as_str(),
            self.snap_mounts.as_str(),
            self.snap_mounts_exp.as_str(),
            self.snap_cuts.as_str(),
            self.snap_src.as_str(),
            self.snap_src_floor.as_str(),
            self.snap_art.as_str(),
            self.snap_art_att.as_str(),
            self.chk_readers.as_str(),
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();
        keys.push(self.snapshot_proofs_key(snapshot_id));
        keys
    }

    /// `KEYS` for `sfs_snap_mount_acquire` (4 keys).
    #[must_use]
    pub fn snapshot_mount_acquire_keys(&self) -> [&str; 4] {
        [
            self.meta.as_str(),
            self.snap_cat.as_str(),
            self.snap_mounts.as_str(),
            self.snap_mounts_exp.as_str(),
        ]
    }

    /// `KEYS` for `sfs_snap_mount_renew` (5 keys, including the cleanup lease).
    #[must_use]
    pub fn snapshot_mount_renew_keys(&self) -> [&str; 5] {
        [
            self.meta.as_str(),
            self.snap_cat.as_str(),
            self.snap_mounts.as_str(),
            self.snap_mounts_exp.as_str(),
            self.snap_cleanup.as_str(),
        ]
    }

    /// `KEYS` for `sfs_snap_mount_active` (2 keys).
    #[must_use]
    pub fn snapshot_mount_keys(&self) -> [&str; 2] {
        [self.snap_mounts.as_str(), self.snap_mounts_exp.as_str()]
    }

    /// `KEYS` for `sfs_snap_mount_release` (4 keys: mounts, mounts index, cleanup queue, catalog).
    #[must_use]
    pub fn snapshot_mount_release_keys(&self) -> [&str; 4] {
        [
            self.snap_mounts.as_str(),
            self.snap_mounts_exp.as_str(),
            self.snap_cleanup_q.as_str(),
            self.snap_cat.as_str(),
        ]
    }

    /// `KEYS` for the policy set, load, cancel and evaluator-lease scripts (2 keys).
    #[must_use]
    pub fn snapshot_policy_keys(&self) -> [&str; 2] {
        [self.meta.as_str(), self.snap_policy.as_str()]
    }

    /// `KEYS` for `sfs_snap_policy_evaluate` (11 keys: capture keys, then policy and slots).
    #[must_use]
    pub fn snapshot_policy_evaluate_keys(&self) -> [&str; 11] {
        [
            self.meta.as_str(),
            self.chk_index.as_str(),
            self.chk_readers.as_str(),
            self.snap_cat.as_str(),
            self.snap_cuts.as_str(),
            self.snap_src.as_str(),
            self.snap_src_floor.as_str(),
            self.snap_jobs.as_str(),
            self.snap_jobs_q.as_str(),
            self.snap_policy.as_str(),
            self.snap_policy_slots.as_str(),
        ]
    }

    /// `KEYS` for the read-only catalog functions (4 keys: meta, catalog, jobs, artifacts).
    #[must_use]
    pub fn snapshot_read_keys(&self) -> [&str; 4] {
        [
            self.meta.as_str(),
            self.snap_cat.as_str(),
            self.snap_jobs.as_str(),
            self.snap_art.as_str(),
        ]
    }

    /// `KEYS` for `sfs_put_snapshot_proofs` (4 keys, with the dynamic proof hash last).
    #[must_use]
    pub fn snapshot_put_proofs_keys(&self, snapshot_id: &str) -> [String; 4] {
        [
            self.meta.clone(),
            self.snap_cat.clone(),
            self.snap_jobs.clone(),
            self.snapshot_proofs_key(snapshot_id),
        ]
    }

    /// `KEYS` for fenced 2-phase volume initialization (`stage`, `abort`).
    #[must_use]
    pub fn volume_init_keys(&self) -> [&str; 3] {
        [
            self.meta.as_str(),
            self.format_info.as_str(),
            self.settings.as_str(),
        ]
    }

    /// `KEYS` for `sfs_activate_volume`: the init keys plus `crypto:keys`, so the
    /// active key record commits with `meta` in one script.
    #[must_use]
    pub fn volume_activate_keys(&self) -> [&str; 4] {
        [
            self.meta.as_str(),
            self.format_info.as_str(),
            self.settings.as_str(),
            self.crypto_keys.as_str(),
        ]
    }

    /// Every static volume key from `docs/architecture/redis-metadata-keyspace-protocol.md` §3.2
    /// that is a Redis key (ephemeral pub/sub channels and dynamic `chk:blob:*` /
    /// `snap:proofs:*` keys excluded), for explicit teardown without `KEYS *` or `SCAN`.
    #[must_use]
    pub fn all_volume_keys(&self) -> Vec<&str> {
        vec![
            self.meta.as_str(),
            self.meta_aof_barrier.as_str(),
            self.format_info.as_str(),
            self.settings.as_str(),
            self.crypto_keys.as_str(),
            self.proto.as_str(),
            self.proto_hist.as_str(),
            self.sess_data.as_str(),
            self.sess_exp.as_str(),
            self.counters.as_str(),
            self.watermarks.as_str(),
            self.events.as_str(),
            self.events_idx.as_str(),
            self.client_ack.as_str(),
            self.receipts.as_str(),
            self.receipts_ver.as_str(),
            self.trash_auth.as_str(),
            self.acl.as_str(),
            self.chk_lease.as_str(),
            self.chk_index.as_str(),
            self.chk_active.as_str(),
            self.chk_staging.as_str(),
            self.chk_parts.as_str(),
            self.chk_readers.as_str(),
            self.chk_reap.as_str(),
            self.snap_cat.as_str(),
            self.snap_cuts.as_str(),
            self.snap_src.as_str(),
            self.snap_src_floor.as_str(),
            self.snap_iref.as_str(),
            self.snap_refcnt.as_str(),
            self.snap_reach_open.as_str(),
            self.snap_reach_hist.as_str(),
            self.snap_reach_batches.as_str(),
            self.snap_reach_init.as_str(),
            self.snap_jobs.as_str(),
            self.snap_jobs_q.as_str(),
            self.snap_cleanup.as_str(),
            self.snap_cleanup_q.as_str(),
            self.snap_cleanup_lease_exp.as_str(),
            self.snap_mounts.as_str(),
            self.snap_mounts_exp.as_str(),
            self.snap_art.as_str(),
            self.snap_art_att.as_str(),
            self.snap_policy.as_str(),
            self.snap_policy_slots.as_str(),
            self.gc_lock.as_str(),
            self.gc_uploads.as_str(),
            self.gc_uploads_open.as_str(),
            self.gc_uploads_lease_exp.as_str(),
            self.gc_cand.as_str(),
            self.gc_fences.as_str(),
            self.gc_sweep.as_str(),
            self.gc_reconcile_cur.as_str(),
            self.gc_frags.as_str(),
            self.locks.as_str(),
            self.locks_exp.as_str(),
            self.locks_floor.as_str(),
        ]
    }
}

/// One component recorded in the `P:{global}:layout` registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RedisLayoutComponent {
    /// Global directory, volume metadata, settings, events, and ACL keys.
    RedisCore,
    /// The `studiofs_meta_v1` Redis Function library revision.
    RedisLuaLibrary,
    /// Client session leases (`sess:data`, `sess:exp`).
    RedisClientSessions,
    /// Chunked serving checkpoint manifests and blobs.
    RedisCheckpointEncodings,
    /// Event publication fence (`proto`, publication epoch).
    RedisEventPublicationFence,
    /// Maintenance capability and epoch fence.
    RedisMaintenanceFence,
    /// Payload upload ledger, GC candidates, and watermarks.
    RedisPayloadGc,
    /// Snapshot v2 catalog, cuts, and reachability.
    RedisSnapshotV2,
}

impl RedisLayoutComponent {
    /// Every registry component, in registry order.
    pub const ALL: [Self; 8] = [
        Self::RedisCore,
        Self::RedisLuaLibrary,
        Self::RedisClientSessions,
        Self::RedisCheckpointEncodings,
        Self::RedisEventPublicationFence,
        Self::RedisMaintenanceFence,
        Self::RedisPayloadGc,
        Self::RedisSnapshotV2,
    ];

    /// Returns the registry field name for this component.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::RedisCore => "redis_core",
            Self::RedisLuaLibrary => "redis_lua_library",
            Self::RedisClientSessions => "redis_client_sessions",
            Self::RedisCheckpointEncodings => "redis_checkpoint_encodings",
            Self::RedisEventPublicationFence => "redis_event_publication_fence",
            Self::RedisMaintenanceFence => "redis_maintenance_fence",
            Self::RedisPayloadGc => "redis_payload_gc",
            Self::RedisSnapshotV2 => "redis_snapshot_v2",
        }
    }

    /// Parses a registry field name, returning `None` for unrecognized components.
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|component| component.as_str() == name)
    }

    /// Returns the layout version this binary maintains for the component.
    #[must_use]
    pub const fn expected_version(self) -> u32 {
        REDIS_LAYOUT_VERSION
    }
}

/// Parsed `<version>:<checksum>:<applied_at_ms>` value of one registry field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LayoutComponentRecord {
    /// Recorded component version.
    pub version: u32,
    /// Lowercase 16-character SHA-256 prefix recorded at install time.
    pub checksum: String,
    /// Unix milliseconds when the component was installed.
    pub applied_at_ms: i64,
}

fn parse_digits<T: std::str::FromStr>(text: &str) -> Option<T> {
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

impl LayoutComponentRecord {
    /// Encodes the record as `<version>:<checksum>:<applied_at_ms>`.
    #[must_use]
    pub fn encode(&self) -> String {
        format!("{}:{}:{}", self.version, self.checksum, self.applied_at_ms)
    }

    /// Parses a registry value. Rejects anything not exactly in the encoded form.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        let mut parts = value.splitn(3, ':');
        let version = parse_digits::<u32>(parts.next()?)?;
        let checksum = parts.next()?;
        let applied_at_ms = parse_digits::<i64>(parts.next()?)?;
        let checksum_ok = checksum.len() == 16
            && checksum
                .bytes()
                .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'));
        checksum_ok.then(|| Self {
            version,
            checksum: checksum.to_owned(),
            applied_at_ms,
        })
    }
}

fn layout_error(detail: &str) -> SharedMetadataError {
    // ponytail: RepairRequired stands in for missing/outdated/unknown components
    // because UpgradeRequiredReason has no such variants; revisit if engine.rs gains them.
    SharedMetadataError::RepairRequired {
        detail: RedactedBackendMessage::new(detail),
    }
}

/// Validates the `P:{global}:layout` registry before any mount or write.
///
/// Fails closed: an unknown field, a missing or malformed component, a version
/// below the expected one, or a Lua library checksum that differs from
/// `expected_lua_checksum` is refused. Nothing is repaired or upgraded here.
///
/// # Errors
///
/// - [`SharedMetadataError::UpgradeRequired`] with
///   [`UpgradeRequiredReason::SchemaComponentNewer`] when a component is newer
///   than this binary maintains.
/// - [`SharedMetadataError::RepairRequired`] for a missing, outdated, malformed,
///   or unknown component, or a Lua library checksum mismatch.
pub fn validate_layout_registry(
    entries: &BTreeMap<String, String>,
    expected_lua_checksum: &str,
) -> SharedMetadataResult<()> {
    if entries
        .keys()
        .any(|name| RedisLayoutComponent::from_name(name).is_none())
    {
        return Err(layout_error("unknown redis layout component"));
    }
    for component in RedisLayoutComponent::ALL {
        let name = component.as_str();
        let Some(raw) = entries.get(name) else {
            return Err(layout_error(
                "redis layout component missing; provisioning required",
            ));
        };
        let Some(record) = LayoutComponentRecord::parse(raw) else {
            return Err(layout_error("malformed redis layout component record"));
        };
        let expected = component.expected_version();
        if record.version < expected {
            return Err(layout_error(
                "redis layout component outdated; upgrade required",
            ));
        }
        if record.version > expected {
            return Err(SharedMetadataError::UpgradeRequired {
                reason: UpgradeRequiredReason::SchemaComponentNewer {
                    component: name.to_owned(),
                    found: i32::try_from(record.version).unwrap_or(i32::MAX),
                    known: i32::try_from(expected).unwrap_or(i32::MAX),
                },
            });
        }
        if component == RedisLayoutComponent::RedisLuaLibrary
            && record.checksum != expected_lua_checksum
        {
            return Err(layout_error("redis lua library checksum mismatch"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn prefix() -> RedisKeyPrefix {
        RedisKeyPrefix::default_v1()
    }

    fn full_registry(lua_checksum: &str) -> BTreeMap<String, String> {
        RedisLayoutComponent::ALL
            .into_iter()
            .map(|component| {
                let checksum = if component == RedisLayoutComponent::RedisLuaLibrary {
                    lua_checksum.to_owned()
                } else {
                    "0123456789abcdef".to_owned()
                };
                let record = LayoutComponentRecord {
                    version: 1,
                    checksum,
                    applied_at_ms: 1_700_000_000_000,
                };
                (component.as_str().to_owned(), record.encode())
            })
            .collect()
    }

    #[test]
    fn prefix_accepts_default_and_valid_shapes() {
        assert_eq!(RedisKeyPrefix::default_v1().as_str(), "sfs:v1");
        assert_eq!(
            RedisKeyPrefix::default_v1(),
            RedisKeyPrefix::new("sfs:v1").unwrap()
        );
        assert!(RedisKeyPrefix::new("a").is_ok());
        assert!(RedisKeyPrefix::new("A-z_0.9:x").is_ok());
        assert!(RedisKeyPrefix::new("x".repeat(64)).is_ok());
        assert_eq!(RedisKeyPrefix::default_v1().to_string(), "sfs:v1");
    }

    #[test]
    fn prefix_rejects_invalid_shapes() {
        assert!(RedisKeyPrefix::new("").is_err());
        assert!(RedisKeyPrefix::new("x".repeat(65)).is_err());
        assert!(RedisKeyPrefix::new("a b").is_err());
        assert!(RedisKeyPrefix::new("a\tb").is_err());
        assert!(RedisKeyPrefix::new("a{b").is_err());
        assert!(RedisKeyPrefix::new("a}b").is_err());
        assert!(RedisKeyPrefix::new("a/b").is_err());
        assert!(RedisKeyPrefix::new("sfs\u{e9}").is_err());
    }

    #[test]
    fn sha256_hex_16_matches_known_vectors() {
        assert_eq!(sha256_hex_16(b""), "e3b0c44298fc1c14");
        assert_eq!(sha256_hex_16(b"abc"), "ba7816bf8f01cfea");
        assert_eq!(sha256_hex_16(b"abc").len(), 16);
    }

    #[test]
    fn global_keys_use_global_hash_tag() {
        let keys = GlobalKeys::new(&prefix());
        assert_eq!(keys.layout, "sfs:v1:{global}:layout");
        assert_eq!(keys.layout_lock, "sfs:v1:{global}:layout:lock");
        assert_eq!(keys.vol_next_id, "sfs:v1:{global}:vol:next_id");
        assert_eq!(keys.vol_names, "sfs:v1:{global}:vol:names");
        assert_eq!(keys.vol_uuids, "sfs:v1:{global}:vol:uuids");
        assert_eq!(keys.vols, "sfs:v1:{global}:vols");
        assert_eq!(keys.vol_init_owner, "sfs:v1:{global}:vol:init_owner");
    }

    #[test]
    fn volume_keys_reject_non_positive_ids() {
        assert!(VolumeKeys::new(&prefix(), 0).is_err());
        assert!(VolumeKeys::new(&prefix(), -1).is_err());
        assert!(VolumeKeys::new(&prefix(), i64::MIN).is_err());
        assert!(VolumeKeys::new(&prefix(), 1).is_ok());
    }

    #[test]
    fn publish_event_batch_keys_are_in_protocol_order() {
        let keys = VolumeKeys::new(&prefix(), 7).unwrap();
        let expected = [
            "meta",
            "proto",
            "sess:data",
            "client:ack",
            "receipts",
            "receipts:ver",
            "settings",
            "trash:auth",
            "acl",
            "events",
            "events:idx",
            "snap:iref",
            "snap:refcnt",
            "snap:reach:open",
            "snap:reach:hist",
            "snap:reach:batches",
            "gc:uploads",
            "gc:cand",
            "watermarks",
        ];
        let actual = keys.publish_event_batch_keys();
        assert_eq!(actual.len(), 19);
        for (actual_key, suffix) in actual.iter().zip(expected) {
            assert_eq!(*actual_key, format!("sfs:v1:{{v:7}}:{suffix}"));
        }
    }

    #[test]
    fn named_operation_key_lists_match_protocol() {
        let keys = VolumeKeys::new(&prefix(), 3).unwrap();
        let p = |suffix: &str| format!("sfs:v1:{{v:3}}:{suffix}");
        assert_eq!(
            keys.validate_session_keys(),
            [p("meta"), p("proto"), p("sess:data")]
        );
        assert_eq!(
            keys.touch_aof_barrier_keys(),
            [p("meta"), p("meta:aof_barrier")]
        );
        assert_eq!(
            keys.session_keys(),
            [p("meta"), p("sess:data"), p("sess:exp")]
        );
        assert_eq!(
            keys.renew_session_keys(),
            [p("meta"), p("sess:data"), p("sess:exp"), p("client:ack")]
        );
        assert_eq!(
            keys.release_client_ack_keys(),
            [p("meta"), p("proto"), p("sess:data"), p("client:ack")]
        );
        assert_eq!(
            keys.reserve_counter_keys(),
            [p("meta"), p("counters"), p("client:ack")]
        );
        assert_eq!(keys.advance_watermark_keys(), [p("meta"), p("watermarks")]);
        assert_eq!(
            keys.cas_volume_settings_keys(),
            [
                p("meta"),
                p("proto"),
                p("sess:data"),
                p("settings"),
                p("events"),
                p("events:idx")
            ]
        );
        assert_eq!(
            keys.update_s3_settings_keys(),
            [
                p("meta"),
                p("proto"),
                p("sess:data"),
                p("format_info"),
                p("settings"),
                p("events"),
                p("events:idx"),
            ]
        );
        assert_eq!(
            keys.prune_event_log_keys(),
            [
                p("meta"),
                p("proto"),
                p("events"),
                p("events:idx"),
                p("snap:src_floor"),
                p("snap:cuts"),
                p("snap:reach:batches"),
            ]
        );
        assert_eq!(keys.read_file_lock_keys(), [p("meta"), p("locks")]);
        assert_eq!(
            keys.acquire_file_lock_keys(),
            [p("meta"), p("locks"), p("locks:exp"), p("locks:floor")]
        );
        assert_eq!(
            keys.renew_file_lock_keys(),
            [p("meta"), p("locks"), p("locks:exp")]
        );
    }

    #[test]
    fn operation_keys_are_subset_of_teardown_list_and_hash_tagged() {
        let keys = VolumeKeys::new(&prefix(), 42).unwrap();
        let all = keys.all_volume_keys();
        assert_eq!(all.len(), 58);
        let mut unique = all.clone();
        unique.sort_unstable();
        unique.dedup();
        assert_eq!(unique.len(), all.len(), "teardown keys must be distinct");
        assert!(!all.contains(&keys.ch_meta.as_str()));
        assert!(!all.contains(&keys.ch_lock.as_str()));
        for key in all.iter().chain(keys.publish_event_batch_keys().iter()) {
            assert_eq!(key.matches('{').count(), 1, "{key} must have one hash tag");
            assert!(key.contains("{v:42}"), "{key} must use the volume hash tag");
        }
        for key in keys
            .publish_event_batch_keys()
            .into_iter()
            .chain(keys.prune_event_log_keys())
            .chain(keys.begin_checkpoint_keys())
            .chain(keys.commit_checkpoint_keys())
            .chain(keys.pin_checkpoint_keys())
            .chain(keys.claim_checkpoint_lease_keys())
            .chain(keys.reap_checkpoint_keys())
            .chain(keys.acquire_file_lock_keys())
            .chain(keys.janitor_lock_keys())
            .chain(keys.maintenance_activity_keys())
        {
            assert!(all.contains(&key), "{key} must be torn down");
        }
    }

    #[test]
    fn snapshot_proof_and_capture_keys_share_the_volume_hash_tag() {
        let keys = VolumeKeys::new(&prefix(), 42).unwrap();
        let all = keys.all_volume_keys();
        let proof = keys.snapshot_proofs_key("snap-1");
        assert!(proof.ends_with("{v:42}:snap:proofs:snap-1"), "{proof}");
        assert_eq!(proof.matches('{').count(), 1);
        for key in keys
            .snapshot_claim_keys()
            .into_iter()
            .chain(keys.snapshot_publish_keys())
            .chain(keys.snapshot_read_keys())
        {
            assert!(all.contains(&key), "{key} must be torn down");
        }
        for key in keys.snapshot_put_proofs_keys("snap-1") {
            assert!(key.contains("{v:42}"), "{key} must use the volume hash tag");
        }
    }

    #[test]
    fn checkpoint_blob_keys_share_the_volume_hash_tag() {
        let keys = VolumeKeys::new(&prefix(), 42).unwrap();
        let blob = keys.checkpoint_blob_key(7, 3);
        assert!(blob.ends_with("{v:42}:chk:blob:7:3"), "{blob}");
        assert_eq!(blob.matches('{').count(), 1);
        assert_eq!(
            blob.strip_suffix("chk:blob:7:3"),
            keys.chk_staging.strip_suffix("chk:staging")
        );
    }

    #[test]
    fn layout_component_registry_is_complete() {
        assert_eq!(RedisLayoutComponent::ALL.len(), 8);
        for component in RedisLayoutComponent::ALL {
            assert_eq!(
                RedisLayoutComponent::from_name(component.as_str()),
                Some(component)
            );
            assert_eq!(component.expected_version(), 1);
        }
        assert_eq!(RedisLayoutComponent::from_name("redis_unknown"), None);
        assert_eq!(
            RedisLayoutComponent::RedisLuaLibrary.as_str(),
            "redis_lua_library"
        );
    }

    #[test]
    fn layout_record_round_trips_and_rejects_malformed_values() {
        let record = LayoutComponentRecord {
            version: 1,
            checksum: "0123456789abcdef".to_owned(),
            applied_at_ms: 42,
        };
        assert_eq!(record.encode(), "1:0123456789abcdef:42");
        assert_eq!(LayoutComponentRecord::parse(&record.encode()), Some(record));
        assert_eq!(LayoutComponentRecord::parse("1:0123456789abcdef"), None);
        assert_eq!(LayoutComponentRecord::parse("x:0123456789abcdef:42"), None);
        assert_eq!(LayoutComponentRecord::parse("+1:0123456789abcdef:42"), None);
        assert_eq!(LayoutComponentRecord::parse("1:0123456789ABCDEF:42"), None);
        assert_eq!(LayoutComponentRecord::parse("1:short:42"), None);
        assert_eq!(LayoutComponentRecord::parse("1:0123456789abcdef:-1"), None);
        assert_eq!(
            LayoutComponentRecord::parse("1:0123456789abcdef:42:extra"),
            None
        );
    }

    #[test]
    fn validate_accepts_complete_current_registry() {
        let registry = full_registry("aaaaaaaaaaaaaaaa");
        assert_eq!(
            validate_layout_registry(&registry, "aaaaaaaaaaaaaaaa"),
            Ok(())
        );
    }

    #[test]
    fn validate_refuses_missing_component() {
        let mut registry = full_registry("aaaaaaaaaaaaaaaa");
        registry.remove("redis_snapshot_v2");
        assert!(matches!(
            validate_layout_registry(&registry, "aaaaaaaaaaaaaaaa"),
            Err(SharedMetadataError::RepairRequired { .. })
        ));
    }

    #[test]
    fn validate_refuses_outdated_component() {
        let mut registry = full_registry("aaaaaaaaaaaaaaaa");
        registry.insert("redis_core".to_owned(), "0:0123456789abcdef:1".to_owned());
        assert!(matches!(
            validate_layout_registry(&registry, "aaaaaaaaaaaaaaaa"),
            Err(SharedMetadataError::RepairRequired { .. })
        ));
    }

    #[test]
    fn validate_reports_newer_component_as_upgrade_required() {
        let mut registry = full_registry("aaaaaaaaaaaaaaaa");
        registry.insert(
            "redis_payload_gc".to_owned(),
            "2:0123456789abcdef:1".to_owned(),
        );
        assert_eq!(
            validate_layout_registry(&registry, "aaaaaaaaaaaaaaaa"),
            Err(SharedMetadataError::UpgradeRequired {
                reason: UpgradeRequiredReason::SchemaComponentNewer {
                    component: "redis_payload_gc".to_owned(),
                    found: 2,
                    known: 1,
                },
            })
        );
    }

    #[test]
    fn validate_refuses_unknown_component() {
        let mut registry = full_registry("aaaaaaaaaaaaaaaa");
        registry.insert(
            "redis_mystery".to_owned(),
            "1:0123456789abcdef:1".to_owned(),
        );
        assert!(matches!(
            validate_layout_registry(&registry, "aaaaaaaaaaaaaaaa"),
            Err(SharedMetadataError::RepairRequired { .. })
        ));
    }

    #[test]
    fn validate_refuses_lua_checksum_mismatch_and_malformed_record() {
        let registry = full_registry("aaaaaaaaaaaaaaaa");
        assert!(matches!(
            validate_layout_registry(&registry, "bbbbbbbbbbbbbbbb"),
            Err(SharedMetadataError::RepairRequired { .. })
        ));
        let mut malformed = full_registry("aaaaaaaaaaaaaaaa");
        malformed.insert("redis_core".to_owned(), "garbage".to_owned());
        assert!(matches!(
            validate_layout_registry(&malformed, "aaaaaaaaaaaaaaaa"),
            Err(SharedMetadataError::RepairRequired { .. })
        ));
    }

    #[test]
    fn invalid_prefix_and_volume_errors_are_storage_errors() {
        assert!(matches!(
            RedisKeyPrefix::new("bad prefix"),
            Err(SharedMetadataError::Storage {
                operation: "redis_keyspace",
                ..
            })
        ));
        assert!(matches!(
            VolumeKeys::new(&prefix(), 0),
            Err(SharedMetadataError::Storage {
                operation: "redis_keyspace",
                ..
            })
        ));
    }
}
