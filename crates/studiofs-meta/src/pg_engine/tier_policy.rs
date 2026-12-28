//! Shared tier mutations use the existing session, replay and durability gates.
use super::PgMetaEngine;
use crate::MetaError;
use crate::tier::{TierChange, TierCommit, TierError, TierPolicyStore, TierSnapshot, TierTarget};

impl TierPolicyStore for PgMetaEngine {
    fn sample(&self, target: TierTarget) -> Result<TierSnapshot, TierError> {
        self.local.sample(target)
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
        let _guard = self
            .replication_lock
            .lock()
            .map_err(|_| MetaError::Storage("replication lock poisoned".into()))?;
        if &self.sample(expected.target.clone())? != expected {
            return Err(TierError::Stale);
        }
        self.recheck_mount_access()?;
        let (event, receipt) = expected.event(change, true)?;
        let version = self
            .push_projected_event_log_batch_locked(vec![event], None, &mut None)
            .map_err(|err| match err {
                MetaError::TargetChanged => TierError::Stale,
                other => other.into(),
            })?;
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
