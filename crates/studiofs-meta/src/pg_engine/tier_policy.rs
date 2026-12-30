//! Shared tier mutations use the existing session, replay and durability gates.
#[path = "tier_reference.rs"]
mod reference;
use super::PgMetaEngine;
use crate::MetaError;
use crate::engine::MetaEngineCore;
use crate::schema::{FileLockLeaseAcquireOutcome, HardLockKind};
use crate::tier::CONTROL_INO;
use crate::tier::{TierChange, TierCommit, TierError, TierPolicyStore, TierSnapshot, TierTarget};

impl TierPolicyStore for PgMetaEngine {
    fn preference(&self, ino: u64) -> Result<Option<crate::tier::TierChoice>, TierError> {
        self.local.preference(ino)
    }
    fn configured(&self) -> Result<bool, TierError> {
        self.local.configured()
    }
    fn start_index(
        &self,
        volume: &TierSnapshot,
        token: uuid::Uuid,
    ) -> Result<crate::tier::TierIndex, TierError> {
        if volume.target != TierTarget::Volume {
            return Err(TierError::Unsupported);
        }
        self.check_coordinator()?;
        self.validate(volume, token)?;
        let mut index = self.local.tier_index(volume.clone(), token)?;
        index.reader = self.local.tier_capture.subscribe()?;
        Ok(index)
    }
    fn index_page(&self, scan: &mut crate::tier::TierIndex) -> Result<bool, TierError> {
        reference::page(self, scan)
    }
    fn publication_tail(
        &self,
        index: &mut crate::tier::TierIndex,
        current: &TierSnapshot,
    ) -> Result<Vec<u64>, TierError> {
        reference::publication_tail(self, index, current)
    }
    fn base_mtime(&self, ino: u64) -> Result<Option<i64>, TierError> {
        Ok(self.local.get_base_attr(ino)?.map(|a| a.mtime))
    }
    fn binding(&self, ino: u64) -> Result<Option<TierTarget>, TierError> {
        self.local.tier_binding(ino)
    }
    fn qualify(
        &self,
        owner: &TierSnapshot,
        token: uuid::Uuid,
        object: u64,
    ) -> Result<(), TierError> {
        reference::qualify(self, owner, token, object)
    }

    fn acquire_coordinator(&self) -> Result<bool, TierError> {
        self.recheck_mount_access()?;
        self.sample(TierTarget::Volume)?;
        Ok(matches!(
            self.acquire_file_lock_lease(
                CONTROL_INO,
                HardLockKind::Exclusive,
                std::time::Duration::from_secs(30)
            )?,
            FileLockLeaseAcquireOutcome::Acquired(_)
        ))
    }

    fn release_coordinator(&self) -> Result<(), TierError> {
        self.release_file_lock_lease(CONTROL_INO)?;
        Ok(())
    }

    fn check_coordinator(&self) -> Result<(), TierError> {
        let owner = self.current_client_id()?;
        if !self
            .current_file_lock_lease(CONTROL_INO)?
            .is_some_and(|lease| {
                lease.kind == HardLockKind::Exclusive
                    && lease.exclusive_owner.as_ref() == Some(&owner)
            })
        {
            return Err(TierError::Stale);
        }
        Ok(())
    }

    fn sample(&self, target: TierTarget) -> Result<TierSnapshot, TierError> {
        self.local.sample(target)
    }

    fn published_range(
        &self,
        expected: &TierSnapshot,
        object: u64,
        file: u64,
        payload: u32,
        len: u64,
    ) -> Result<bool, TierError> {
        self.local
            .published_range(expected, object, file, payload, len)
    }

    fn published_objects(
        &self,
        expected: &TierSnapshot,
        limit: usize,
    ) -> Result<Vec<u64>, TierError> {
        self.local.published_objects(expected, limit)
    }

    fn compare_and_set(
        &self,
        expected: &TierSnapshot,
        change: TierChange,
    ) -> Result<TierCommit, TierError> {
        // The lease elects the worker. The conditional publication head below
        // fences takeover. Neither is a provider cancellation guarantee.
        if matches!(
            change,
            TierChange::Begin(..)
                | TierChange::Reconcile(..)
                | TierChange::Settle(..)
                | TierChange::Reprotect(..)
                | TierChange::Resume(..)
                | TierChange::Recall(..)
                | TierChange::Journal(..)
                | TierChange::Retire(..)
        ) {
            self.check_coordinator()?;
        }
        let _guard = self
            .replication_lock
            .lock()
            .map_err(|_| MetaError::Storage("replication lock poisoned".into()))?;
        crate::RedbMetaEngine::validate_tier_change(
            &self.local.begin_write_txn()?,
            expected,
            &change,
        )?;
        self.recheck_mount_access()?;
        let journal = |id: u64| -> Result<_, TierError> {
            Ok(self
                .local
                .tier_receipts(id.checked_sub(1).ok_or(TierError::Stale)?)?
                .into_iter()
                .next()
                .filter(|r| r.object == id))
        };
        match &change {
            TierChange::Begin(_, item) if journal(item.object)?.is_some() => {
                return Err(TierError::Protected);
            }
            TierChange::Recall(_, item, _) => {
                let inline = expected.receipts().iter().find(|r| r.object == item.object);
                let disk = journal(item.object)?;
                if inline.is_some() == disk.is_some()
                    || inline.or(disk.as_ref()) != Some(item.as_ref())
                {
                    return Err(TierError::Stale);
                }
            }
            TierChange::Resume(_, item)
                if journal(item.object)?.as_ref() != Some(item.as_ref()) =>
            {
                return Err(TierError::Stale);
            }
            TierChange::Settle(..)
                if journal(expected.pending().ok_or(TierError::Stale)?.object)?.is_some() =>
            {
                return Err(TierError::Stale);
            }
            TierChange::Retire(..) => {
                let item = expected.pending().ok_or(TierError::Stale)?;
                if journal(item.object)?.as_ref() != Some(item) {
                    return Err(TierError::Stale);
                }
            }
            _ => (),
        }
        let (event, receipt) = expected.event(change, true)?;
        let stale = |err| match err {
            MetaError::TargetChanged => TierError::Stale,
            other => other.into(),
        };
        let cut = self.publication_image().map_err(stale)?.map(|(cut, _)| cut);
        #[cfg(feature = "test-byos")]
        crate::contract_harness::attachments::interleave_publication();
        let version = self
            .push_projected_event_log_batch_locked(vec![event], None, cut, &mut None)
            .map_err(stale)?;
        // Replay the confirmed event as foreign. Never install a speculative
        // local policy that could later be published over a competing writer.
        self.pull_foreign_events_locked_to_target(None, version, None)?;
        if self.local_version.load(std::sync::atomic::Ordering::SeqCst) < version {
            return Err(TierError::Stale);
        }
        Ok(receipt)
    }

    fn validate(&self, expected: &TierSnapshot, token: uuid::Uuid) -> Result<(), TierError> {
        self.recheck_mount_access()?;
        if u64::try_from(self.remote_metadata_head_version()?).ok() != Some(expected.head) {
            return Err(TierError::Stale);
        }
        self.local.validate_tier_snapshot(expected, token)
    }
}
