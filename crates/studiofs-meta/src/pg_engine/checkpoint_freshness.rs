//! PostgreSQL engine glue for the backend-neutral checkpoint freshness policy.

use crate::engine::MetadataCheckpointFreshnessDiagnostics;
pub(super) use crate::shared_metadata::checkpoints::freshness::{
    CheckpointFreshnessObservation, CheckpointFreshnessPolicy, CheckpointFreshnessState,
    DEFAULT_MAX_CHECKPOINT_AGE_SECS, DEFAULT_MAX_EVENT_PAYLOAD_BYTES, DEFAULT_MAX_VERSION_LAG,
};
use tracing::warn;

impl super::PgMetaEngine {
    pub(super) fn observe_checkpoint_freshness(&self) -> bool {
        if let Err(error) = self.ensure_remote_format_validated() {
            warn!(
                error = %error,
                volume_id = self.volume_id,
                "checkpoint freshness observation could not validate postgres format"
            );
            return false;
        }

        let observation = match self.read_remote_checkpoint_freshness() {
            Ok(observation) => observation,
            Err(error) => {
                warn!(
                    error = %error,
                    volume_id = self.volume_id,
                    "checkpoint freshness observation failed"
                );
                return false;
            }
        };
        self.record_checkpoint_freshness_observation(observation);
        true
    }

    pub(super) fn record_checkpoint_freshness_observation(
        &self,
        observation: CheckpointFreshnessObservation,
    ) {
        if observation.head_version < observation.checkpoint_version {
            warn!(
                volume_id = self.volume_id,
                head_version = observation.head_version,
                checkpoint_version = observation.checkpoint_version,
                "postgres metadata checkpoint version exceeds metadata head"
            );
        }

        let refresh_needed = {
            let mut state = self
                .checkpoint_freshness_state
                .lock()
                .unwrap_or_else(|poisoned| {
                    warn!(
                        volume_id = self.volume_id,
                        "checkpoint freshness state lock was poisoned; recovering state"
                    );
                    poisoned.into_inner()
                });
            state.observe(&self.checkpoint_freshness_policy, observation.into());
            state.diagnostics().refresh_needed
        };
        if refresh_needed {
            self.request_checkpoint_refresh();
        } else {
            self.checkpoint_coordinator_state.clear();
        }
    }

    pub(super) fn record_checkpoint_performance(
        &self,
        payload_bytes: u64,
        build_duration_us: u64,
        publish_duration_us: u64,
        total_duration_us: u64,
    ) {
        let mut state = self
            .checkpoint_freshness_state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.record_checkpoint_performance(
            payload_bytes,
            build_duration_us,
            publish_duration_us,
            total_duration_us,
        );
    }

    pub(super) fn checkpoint_freshness_diagnostics(
        &self,
    ) -> MetadataCheckpointFreshnessDiagnostics {
        self.checkpoint_freshness_state
            .lock()
            .map(|state| state.diagnostics())
            .unwrap_or_else(|poisoned| {
                warn!(
                    volume_id = self.volume_id,
                    "checkpoint freshness state lock was poisoned; recovering state"
                );
                poisoned.into_inner().diagnostics()
            })
    }
}
