//! Bounded metadata eligibility checks used by standalone object cleanup.

use std::collections::{HashMap, HashSet};
use std::fmt;

use crate::{MetaGc, MetaInodes, RedbMetaEngine};
use std::path::Path;

/// Maximum number of candidates accepted by one authoritative janitor query: one
/// S3 listing page, so a scan pays one eligibility round trip per page.
pub const MAX_JANITOR_ELIGIBILITY_BATCH: usize = 1_000;

/// Seconds a deletion claim stays leased; an object's deletes must finish inside it.
pub const JANITOR_DELETION_CLAIM_LEASE_SECS: i64 =
    crate::shared_metadata::lifecycle::janitor_policy::JANITOR_DELETION_CLAIM_LEASE_SECS;

/// Backend-neutral remote metadata contract for standalone CLI Janitor sessions.
///
/// PostgreSQL implements this trait on `PgJanitorSession` using its session-bound
/// advisory lock and SQL queries; non-SQL shared metadata backends (or in-memory
/// tests) implement the same safety contract without PostgreSQL dependencies.
pub trait JanitorRemoteBackend: Send {
    /// Attempts to acquire the exclusive per-volume janitor lock.
    fn try_acquire_global_janitor_lock(&mut self) -> Result<bool, JanitorMetadataError>;

    /// Verifies that the backend's payload GC schema/guards are intact.
    fn verify_payload_gc_schema(&mut self) -> Result<(), JanitorMetadataError>;

    /// Releases the exclusive per-volume janitor lock and closes any session resources.
    fn release_global_janitor_lock(&mut self) -> Result<(), JanitorMetadataError>;

    /// Returns `true` while this backend currently holds the per-volume janitor lock.
    fn lock_is_held(&self) -> bool;

    /// Validates that shared volume identity, policy, and version ordering match `format_info`.
    fn validate_protection(
        &mut self,
        format_info: &crate::FormatInfo,
        local_version: u64,
    ) -> Result<(), JanitorMetadataError>;

    /// Retires unreferenced local abandoned uploads in the shared upload ledger.
    fn retire_abandoned_uploads(
        &mut self,
        marked: &[(u64, i64)],
        dry_run: bool,
    ) -> Result<u64, JanitorMetadataError>;

    /// Queries authoritative remote references, snapshot pins, and GC candidates.
    fn check_eligibility(
        &mut self,
        format_info: &crate::FormatInfo,
        local_version: u64,
        object_ids: &[u64],
        eligible_before: i64,
    ) -> Result<
        crate::shared_metadata::lifecycle::janitor_policy::JanitorRemoteProtection,
        JanitorMetadataError,
    >;

    /// Claims eligible objects under object-level deletion fences.
    fn claim_object_deletions(
        &mut self,
        object_ids: &[u64],
        owner: &str,
    ) -> Result<HashMap<u64, i64>, JanitorMetadataError>;

    /// Records remote deletion outcomes and updates the durable GC queue.
    fn settle_object_deletions(
        &mut self,
        settlements: &[JanitorDeletionSettlement],
        owner: &str,
    ) -> Result<HashSet<u64>, JanitorMetadataError>;

    /// Reads one bounded keyset page of durable GC candidates.
    fn gc_candidate_page(
        &mut self,
        after: Option<(i64, u64)>,
        limit: usize,
        eligible_before: i64,
        backfill: bool,
    ) -> Result<Vec<(u64, i64)>, JanitorMetadataError>;

    /// Prunes finished deletion fences below their payload namespace watermark.
    fn prune_object_deletion_fences(&mut self) -> Result<u64, JanitorMetadataError>;

    /// Loads the persisted provider-independent orphan sweep checkpoint.
    fn load_sweep_checkpoint(
        &mut self,
        scope: JanitorSweepScope<'_>,
        persist_initial: bool,
    ) -> Result<JanitorSweepCheckpoint, JanitorMetadataError>;

    /// Persists a completely processed sweep boundary under the held janitor lock.
    fn save_sweep_checkpoint(
        &mut self,
        scope: JanitorSweepScope<'_>,
        checkpoint: &JanitorSweepCheckpoint,
    ) -> Result<(), JanitorMetadataError>;
}

/// One object's entry for [`JanitorMetadataSession::settle_deletions`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JanitorDeletionSettlement {
    /// Records the remote deletion outcome of a claim. A confirmed deletion
    /// acknowledges the GC queue row; any other outcome defers it.
    Finished {
        /// Claimed object.
        object_id: u64,
        /// Token from [`JanitorMetadataSession::claim_deletions`].
        fencing_token: i64,
        /// Remote deletion outcome.
        outcome: crate::snapshot_ports::UploadedObjectDeletionOutcome,
    },
    /// Releases a claim whose deletes never started, as retryable, without
    /// deferring the GC queue row.
    Released {
        /// Claimed object.
        object_id: u64,
        /// Token from [`JanitorMetadataSession::claim_deletions`].
        fencing_token: i64,
    },
    /// Defers a protected object's GC queue row so it does not re-occupy the head
    /// of every later page.
    Deferred {
        /// Protected object.
        object_id: u64,
    },
}

impl JanitorDeletionSettlement {
    /// The settled object.
    pub fn object_id(&self) -> &u64 {
        match self {
            Self::Finished { object_id, .. }
            | Self::Released { object_id, .. }
            | Self::Deferred { object_id } => object_id,
        }
    }

    /// The claim's fencing token; `None` for a queue-only deferral.
    pub fn fencing_token(&self) -> Option<i64> {
        match self {
            Self::Finished { fencing_token, .. } | Self::Released { fencing_token, .. } => {
                Some(*fencing_token)
            }
            Self::Deferred { .. } => None,
        }
    }
}

/// Durable provider-independent position for one CLI orphan scan.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JanitorSweepCheckpoint {
    /// Last listed key; pending object state retains unfinished canonical groups.
    pub after_key: Option<String>,
    /// Object whose listed keys are still being collected across bounded runs.
    pub pending_object_id: Option<u64>,
    /// Last canonical key observed for the pending object.
    pub pending_key: Option<String>,
}

/// Storage identity the persisted orphan scan belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JanitorSweepScope<'a> {
    /// Stable UUID from volume format metadata.
    pub volume_uuid: &'a str,
    /// Configured object storage endpoint.
    pub endpoint: &'a str,
    /// Configured bucket.
    pub bucket: &'a str,
    /// Normalized data key prefix.
    pub data_prefix: &'a str,
    /// Versioned provider-neutral listing strategy.
    pub listing_strategy: &'a str,
}

/// A categorized error from the standalone janitor's read-only metadata gate.
#[derive(Debug, thiserror::Error)]
pub enum JanitorMetadataError {
    /// The current shared policy refuses this maintenance operation.
    #[error(transparent)]
    Policy(#[from] crate::volume_protocol::ProtocolRejection),
    /// The available metadata does not prove that deletion is safe.
    #[error("unsafe_to_delete: {0}")]
    UnsafeToDelete(&'static str),
    /// A metadata backend or bounded query was unavailable.
    #[error("backend_unavailable: {0}")]
    BackendUnavailable(String),
    /// PostgreSQL rejected a janitor statement for a missing table, column or privilege.
    #[error("schema_unavailable: {0}")]
    SchemaUnavailable(String),
    /// The deletion claim was fenced out before completion; the object is retried later.
    #[error("stale_claim: deletion claim is no longer current")]
    StaleClaim,
}

fn backend_unavailable(error: impl fmt::Display) -> JanitorMetadataError {
    JanitorMetadataError::BackendUnavailable(error.to_string())
}

/// Read-only metadata session used only by the standalone CLI janitor.
///
/// Unlike the normal shared metadata engine, opening this session does not
/// repair, synchronize, or create local metadata. Remote operations are
/// limited to the global janitor exclusion lock, read-only safety queries,
/// retirement of this client's abandoned uploads, and fenced object-level
/// deletion claims in the upload ledger.
pub struct JanitorMetadataSession {
    local: RedbMetaEngine,
    format_info: crate::FormatInfo,
    remote: Box<dyn JanitorRemoteBackend>,
    validated_local_version: Option<u64>,
    /// Local references read once per cycle; this process owns the redb file exclusively,
    /// and `validated_local_version` rejects any batch checked after local state moved.
    // ponytail: holds every locally referenced ID (8 B each); switch to an object-ID index if local graphs outgrow memory.
    local_referenced: HashSet<u64>,
    /// Owner recorded on object-level deletion claims made by this session.
    deletion_owner: String,
}

impl JanitorMetadataSession {
    /// Opens local metadata read-only and prepares the required shared metadata gate.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, JanitorMetadataError> {
        let mut format_info = RedbMetaEngine::read_format_info_readonly(path.as_ref())
            .map_err(backend_unavailable)?;
        crate::ensure_supported_format_version(&format_info).map_err(|_| {
            JanitorMetadataError::UnsafeToDelete("local volume format is unsupported")
        })?;
        let local = RedbMetaEngine::open_read_only(path.as_ref()).map_err(backend_unavailable)?;
        let remote: Box<dyn JanitorRemoteBackend> = match format_info.metadata.backend {
            crate::schema::MetadataBackend::Postgres => {
                let config = format_info.metadata.postgres.as_ref().ok_or(
                    JanitorMetadataError::UnsafeToDelete(
                        "PostgreSQL metadata is required for destructive janitor work",
                    ),
                )?;
                // Adopt rotated credentials and region only from a valid matching shared format.
                // The endpoint and bucket stay local so `validate_protection` still fails closed
                // while the local copy and the shared storage binding disagree.
                if let Ok(Some(shared)) =
                    crate::pg_engine::read_shared_volume_format_info(&config.url, config.volume_id)
                    && shared.uuid == format_info.uuid
                    && shared.name == format_info.name
                {
                    format_info.access_key = shared.access_key;
                    format_info.secret_key = shared.secret_key;
                    format_info.region = shared.region;
                }
                Box::new(crate::pg_engine::PgJanitorSession::new(
                    config.url.clone(),
                    config.volume_id,
                ))
            }
            crate::schema::MetadataBackend::RedbLocal => {
                return Err(JanitorMetadataError::UnsafeToDelete(
                    "shared remote metadata is required for destructive janitor work",
                ));
            }
        };
        Ok(Self::from_parts(local, format_info, remote))
    }

    /// Opens local metadata read-only paired with an explicit [`JanitorRemoteBackend`].
    #[cfg(test)]
    pub fn open_with_backend(
        path: impl AsRef<Path>,
        remote: Box<dyn JanitorRemoteBackend>,
    ) -> Result<Self, JanitorMetadataError> {
        let format_info = RedbMetaEngine::read_format_info_readonly(path.as_ref())
            .map_err(backend_unavailable)?;
        crate::ensure_supported_format_version(&format_info).map_err(|_| {
            JanitorMetadataError::UnsafeToDelete("local volume format is unsupported")
        })?;
        let local = RedbMetaEngine::open_read_only(path.as_ref()).map_err(backend_unavailable)?;
        Ok(Self::from_parts(local, format_info, remote))
    }

    fn from_parts(
        local: RedbMetaEngine,
        format_info: crate::FormatInfo,
        remote: Box<dyn JanitorRemoteBackend>,
    ) -> Self {
        Self {
            local,
            format_info,
            remote,
            validated_local_version: None,
            local_referenced: HashSet::new(),
            deletion_owner: format!(
                "studiofs-cli-janitor:{}:{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_nanos()
            ),
        }
    }

    /// The locally persisted format information used to configure object access.
    pub fn format_info(&self) -> &crate::FormatInfo {
        &self.format_info
    }

    /// Loads the versioned scan state after validating volume protection.
    pub fn load_sweep_checkpoint(
        &mut self,
        scope: JanitorSweepScope<'_>,
        persist_initial: bool,
    ) -> Result<JanitorSweepCheckpoint, JanitorMetadataError> {
        self.ensure_validated_cycle()?;
        self.remote.load_sweep_checkpoint(scope, persist_initial)
    }

    /// Persists a completely processed scan boundary under the held volume lock.
    pub fn save_sweep_checkpoint(
        &mut self,
        scope: JanitorSweepScope<'_>,
        checkpoint: &JanitorSweepCheckpoint,
    ) -> Result<(), JanitorMetadataError> {
        self.ensure_validated_cycle()?;
        self.remote.save_sweep_checkpoint(scope, checkpoint)
    }

    /// Acquires the per-volume shared janitor lock.
    ///
    /// The lock is released again when the deployed payload GC schema/guards are
    /// missing, incomplete or of another version, so no cycle runs against it.
    pub fn try_acquire_global_janitor_lock(&mut self) -> Result<bool, JanitorMetadataError> {
        let acquired = self.remote.try_acquire_global_janitor_lock()?;
        if acquired && let Err(error) = self.remote.verify_payload_gc_schema() {
            let _ = self.remote.release_global_janitor_lock();
            return Err(error);
        }
        Ok(acquired)
    }

    /// Releases the lock and closes its remote session.
    pub fn release_global_janitor_lock(&mut self) -> Result<(), JanitorMetadataError> {
        self.remote.release_global_janitor_lock()
    }

    /// Validates the metadata binding before the janitor lists object-store entries.
    pub fn validate_protection(&mut self) -> Result<(), JanitorMetadataError> {
        if self
            .local
            .has_pending_uploaded_regular_file_recoveries()
            .map_err(backend_unavailable)?
        {
            return Err(JanitorMetadataError::UnsafeToDelete(
                "local metadata has pending file recovery state",
            ));
        }
        if !self.remote.lock_is_held() {
            return Err(JanitorMetadataError::UnsafeToDelete(
                "shared janitor lock is not held",
            ));
        }
        let local_version = self
            .local
            .get_counter(crate::shared_metadata::replication::local_state::LOCAL_PG_VERSION_COUNTER)
            .map_err(backend_unavailable)?;
        // Normalized positions: an absent `NEXT_EVENT_SEQ` is the empty log (end 1).
        let (local_event_end, durable_cursor) = self
            .local
            .local_outbound_ack_positions()
            .map_err(backend_unavailable)?;
        if self
            .local
            .get_counter(
                crate::shared_metadata::replication::local_state::LOCAL_PG_REPAIR_LOCAL_GRAPH_RECOVERY_COUNTER,
            )
            .map_err(backend_unavailable)?
            != 0
            || self
                .local
                .get_counter(
                    crate::shared_metadata::replication::local_state::LOCAL_PG_FRESH_CLIENT_PENDING_COUNTER,
                )
                .map_err(backend_unavailable)?
                != 0
            || local_event_end != durable_cursor
            || !self
                .local
                .pending_local_upload_ledger(1)
                .map_err(backend_unavailable)?
                .is_empty()
        {
            return Err(JanitorMetadataError::UnsafeToDelete(
                "local shared metadata has pending sync or recovery state",
            ));
        }
        self.remote
            .validate_protection(&self.format_info, local_version)?;
        self.local_referenced = self
            .local
            .get_local_referenced_object_ids()
            .map_err(backend_unavailable)?;
        self.validated_local_version = Some(local_version);
        Ok(())
    }

    /// Retires the uploads this client abandoned before publication (written and
    /// deleted before their metadata reached the shared backend), so this cycle can delete
    /// them. Returns the retired count; a dry run only counts.
    ///
    /// Only the owning client can prove an upload abandoned: `validate_protection`
    /// showed its whole local journal acknowledged, and its pending-deletion
    /// markers are local-only. Unpublished uploads of other clients have no marker
    /// here and stay protected. A failure fails the cycle before any deletion.
    // ponytail: resends every unreferenced local marker each cycle (1,000 per transaction);
    // the read-only redb cannot drop them. Track retired IDs if marker sets grow large.
    pub fn retire_abandoned_uploads(&mut self, dry_run: bool) -> Result<u64, JanitorMetadataError> {
        self.ensure_validated_cycle()?;
        let marked: Vec<(u64, i64)> = self
            .local
            .get_pending_deletions()
            .map_err(backend_unavailable)?
            .into_iter()
            .filter(|(object_id, _)| !self.local_referenced.contains(object_id))
            .collect();
        if marked.is_empty() {
            return Ok(0);
        }
        self.remote.retire_abandoned_uploads(&marked, dry_run)
    }

    /// Checks only the supplied object IDs against authoritative local and shared metadata.
    pub fn check_eligibility(
        &mut self,
        object_ids: &[u64],
        eligible_before: i64,
    ) -> Result<JanitorProtection, JanitorMetadataError> {
        if object_ids.len() > MAX_JANITOR_ELIGIBILITY_BATCH {
            return Err(JanitorMetadataError::UnsafeToDelete(
                "janitor eligibility batch exceeds the configured limit",
            ));
        }
        let local_version = self.ensure_validated_cycle()?;
        let pending_deletions = self
            .local
            .get_pending_deletions_for(object_ids)
            .map_err(backend_unavailable)?;
        let remote = self.remote.check_eligibility(
            &self.format_info,
            local_version,
            object_ids,
            eligible_before,
        )?;
        Ok(
            crate::shared_metadata::lifecycle::janitor_policy::evaluate_janitor_eligibility(
                object_ids,
                &self.local_referenced,
                &pending_deletions,
                &remote,
            ),
        )
    }

    /// Claims eligible objects immediately before their remote deletion.
    ///
    /// Returns the fencing token of each claimed object for [`Self::settle_deletions`];
    /// an object missing from the result is now protected by metadata. Untracked
    /// objects are fenced too.
    /// Shared-metadata backends must verify the maintenance epoch and required capabilities
    /// atomically with each batch of deletion claims.
    pub fn claim_deletions(
        &mut self,
        object_ids: &[u64],
    ) -> Result<HashMap<u64, i64>, JanitorMetadataError> {
        self.ensure_validated_cycle()?;
        let unreferenced: Vec<u64> = object_ids
            .iter()
            .copied()
            .filter(|object_id| !self.local_referenced.contains(object_id))
            .collect();
        if unreferenced.is_empty() {
            return Ok(HashMap::new());
        }
        self.remote
            .claim_object_deletions(&unreferenced, &self.deletion_owner)
    }

    /// Records remote deletion outcomes and updates the durable GC queue.
    ///
    /// Returns the objects whose claim the shared backend confirmed. A claim missing from
    /// the result was fenced out, so a caller never reports success that the backend
    /// did not confirm.
    pub fn settle_deletions(
        &mut self,
        settlements: &[JanitorDeletionSettlement],
    ) -> Result<HashSet<u64>, JanitorMetadataError> {
        if settlements.is_empty() {
            return Ok(HashSet::new());
        }
        self.remote
            .settle_object_deletions(settlements, &self.deletion_owner)
    }

    /// Reads a bounded keyset page of durable GC candidates after the `(eligible_at_micros, object_id)` cursor.
    ///
    /// With `backfill`, it first enqueues legacy `delete_pending` ledger rows; dry runs pass `false`.
    pub fn gc_candidate_page(
        &mut self,
        after: Option<(i64, u64)>,
        limit: usize,
        eligible_before: i64,
        backfill: bool,
    ) -> Result<Vec<(u64, i64)>, JanitorMetadataError> {
        self.ensure_validated_cycle()?;
        self.remote
            .gc_candidate_page(after, limit, eligible_before, backfill)
    }

    /// Prunes finished deletion fences below their payload namespace watermark.
    ///
    /// Runs under the held Janitor lock in bounded batches; returns the pruned row count.
    pub fn prune_deletion_fences(&mut self) -> Result<u64, JanitorMetadataError> {
        self.ensure_validated_cycle()?;
        self.remote.prune_object_deletion_fences()
    }

    /// Requires the held lock and unchanged local state since `validate_protection`.
    fn ensure_validated_cycle(&self) -> Result<u64, JanitorMetadataError> {
        if !self.remote.lock_is_held() {
            return Err(JanitorMetadataError::UnsafeToDelete(
                "shared janitor lock is not held",
            ));
        }
        let Some(validated_local_version) = self.validated_local_version else {
            return Err(JanitorMetadataError::UnsafeToDelete(
                "janitor protection was not validated",
            ));
        };
        let local_version = self
            .local
            .get_counter(crate::shared_metadata::replication::local_state::LOCAL_PG_VERSION_COUNTER)
            .map_err(backend_unavailable)?;
        if local_version != validated_local_version {
            return Err(JanitorMetadataError::UnsafeToDelete(
                "local metadata changed during janitor cycle",
            ));
        }
        Ok(local_version)
    }
}

impl Drop for JanitorMetadataSession {
    fn drop(&mut self) {
        let _ = self.release_global_janitor_lock();
    }
}

/// Authoritative outcome for one standalone janitor candidate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JanitorEligibility {
    /// Metadata still reaches or leases this object.
    Protected,
    /// A durable PG GC candidate is too young or has a retry delay still active.
    Deferred,
    /// Metadata proves the object is not reachable.
    Eligible {
        /// Timestamp of the local pending deletion marker, when one exists.
        pending_deletion: Option<i64>,
    },
    /// Metadata could not prove either result; callers must retain the object.
    Unknown,
}

/// Per-object authoritative results. Missing IDs are Unknown.
pub type JanitorProtection = HashMap<u64, JanitorEligibility>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::MetaFormat;
    use crate::schema::{FormatInfo, FormatInfoDataStore};
    use crate::shared_metadata::lifecycle::janitor_policy::JanitorRemoteProtection;

    #[derive(Default)]
    struct InMemoryJanitorBackend {
        held: bool,
        protected: HashSet<u64>,
        pruned: u64,
    }

    impl JanitorRemoteBackend for InMemoryJanitorBackend {
        fn try_acquire_global_janitor_lock(&mut self) -> Result<bool, JanitorMetadataError> {
            self.held = true;
            Ok(true)
        }

        fn verify_payload_gc_schema(&mut self) -> Result<(), JanitorMetadataError> {
            Ok(())
        }

        fn release_global_janitor_lock(&mut self) -> Result<(), JanitorMetadataError> {
            self.held = false;
            Ok(())
        }

        fn lock_is_held(&self) -> bool {
            self.held
        }

        fn validate_protection(
            &mut self,
            _format_info: &FormatInfo,
            _local_version: u64,
        ) -> Result<(), JanitorMetadataError> {
            Ok(())
        }

        fn retire_abandoned_uploads(
            &mut self,
            _marked: &[(u64, i64)],
            _dry_run: bool,
        ) -> Result<u64, JanitorMetadataError> {
            Ok(0)
        }

        fn check_eligibility(
            &mut self,
            _format_info: &FormatInfo,
            _local_version: u64,
            _object_ids: &[u64],
            _eligible_before: i64,
        ) -> Result<JanitorRemoteProtection, JanitorMetadataError> {
            Ok(JanitorRemoteProtection {
                referenced: self.protected.clone(),
                snapshot_pins: HashSet::new(),
                gc_candidates: HashMap::new(),
            })
        }

        fn claim_object_deletions(
            &mut self,
            object_ids: &[u64],
            _owner: &str,
        ) -> Result<HashMap<u64, i64>, JanitorMetadataError> {
            Ok(object_ids
                .iter()
                .filter(|id| !self.protected.contains(id))
                .map(|id| (*id, 1))
                .collect())
        }

        fn settle_object_deletions(
            &mut self,
            settlements: &[JanitorDeletionSettlement],
            _owner: &str,
        ) -> Result<HashSet<u64>, JanitorMetadataError> {
            Ok(settlements.iter().map(|s| *s.object_id()).collect())
        }

        fn gc_candidate_page(
            &mut self,
            _after: Option<(i64, u64)>,
            _limit: usize,
            _eligible_before: i64,
            _backfill: bool,
        ) -> Result<Vec<(u64, i64)>, JanitorMetadataError> {
            Ok(Vec::new())
        }

        fn prune_object_deletion_fences(&mut self) -> Result<u64, JanitorMetadataError> {
            self.pruned += 3;
            Ok(3)
        }

        fn load_sweep_checkpoint(
            &mut self,
            _scope: JanitorSweepScope<'_>,
            _persist_initial: bool,
        ) -> Result<JanitorSweepCheckpoint, JanitorMetadataError> {
            Ok(JanitorSweepCheckpoint::default())
        }

        fn save_sweep_checkpoint(
            &mut self,
            _scope: JanitorSweepScope<'_>,
            _checkpoint: &JanitorSweepCheckpoint,
        ) -> Result<(), JanitorMetadataError> {
            Ok(())
        }
    }

    #[test]
    fn janitor_metadata_session_works_with_backend_neutral_remote_trait() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("janitor-test.db");
        {
            let engine = RedbMetaEngine::open(&db_path).expect("create redb");
            let info = FormatInfo::new(
                "vol".to_owned(),
                "uuid-janitor".to_owned(),
                FormatInfoDataStore {
                    endpoint: "https://s3.example.com".to_owned(),
                    bucket: "bucket".to_owned(),
                    access_key: "ak".to_owned(),
                    secret_key: "sk".to_owned(),
                    region: "us-east-1".to_owned(),
                },
                4,
            )
            .expect("format info");
            engine.set_format_info(&info).expect("init volume");
        }

        let mut backend = InMemoryJanitorBackend::default();
        backend.protected.insert(10);
        let mut session = JanitorMetadataSession::open_with_backend(&db_path, Box::new(backend))
            .expect("open janitor session with in-memory backend");
        assert!(session.try_acquire_global_janitor_lock().expect("lock"));
        session.validate_protection().expect("validate protection");

        let eligibility = session
            .check_eligibility(&[10, 20], 1_000)
            .expect("check eligibility");
        assert_eq!(eligibility[&10], JanitorEligibility::Protected);
        assert_eq!(
            eligibility[&20],
            JanitorEligibility::Eligible {
                pending_deletion: None
            }
        );

        let claimed = session.claim_deletions(&[10, 20]).expect("claim deletions");
        assert!(!claimed.contains_key(&10));
        assert_eq!(claimed.get(&20), Some(&1));
        assert_eq!(session.prune_deletion_fences().expect("prune"), 3);
        session.release_global_janitor_lock().expect("release");
    }
}
