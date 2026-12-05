//! Backend-neutral checkpoint freshness policy and diagnostics state.
//!
//! The policy decides when a published serving checkpoint lags the event-log
//! head enough (by version, encoded payload bytes, or age) that a new checkpoint
//! should be generated. Backends only supply a [`CheckpointFreshnessObservation`]
//! read in one consistent step.

use crate::engine::{MetadataCheckpointFreshnessDiagnostics, MetadataCheckpointRefreshReason};
use std::time::Duration;

pub(crate) const DEFAULT_MAX_VERSION_LAG: u64 = 10_000;
pub(crate) const DEFAULT_MAX_EVENT_PAYLOAD_BYTES: u64 = 64 * 1024 * 1024;
pub(crate) const DEFAULT_MAX_CHECKPOINT_AGE_SECS: u64 = 60 * 60;

#[derive(Clone, Copy, Debug)]
pub(crate) struct CheckpointFreshnessPolicy {
    pub(crate) max_version_lag: u64,
    pub(crate) max_event_payload_bytes: u64,
    pub(crate) max_checkpoint_age: Duration,
}

impl CheckpointFreshnessPolicy {
    pub(crate) const fn new(
        max_version_lag: u64,
        max_event_payload_bytes: u64,
        max_checkpoint_age: Duration,
    ) -> Self {
        Self {
            max_version_lag,
            max_event_payload_bytes,
            max_checkpoint_age,
        }
    }

    pub(crate) fn checkpoint_refresh_needed(
        self,
        input: CheckpointFreshnessInput,
    ) -> CheckpointFreshnessDecision {
        let version_lag = input.head_version.saturating_sub(input.checkpoint_version);
        let volume_changed = version_lag > 0;
        let checkpoint_age = volume_changed.then_some(input.checkpoint_age);

        let reason = if !volume_changed {
            None
        } else if version_lag >= self.max_version_lag {
            Some(MetadataCheckpointRefreshReason::VersionLag)
        } else if input.event_payload_bytes >= self.max_event_payload_bytes {
            Some(MetadataCheckpointRefreshReason::EventPayloadBytes)
        } else if input.checkpoint_age >= self.max_checkpoint_age {
            Some(MetadataCheckpointRefreshReason::Age)
        } else {
            None
        };

        CheckpointFreshnessDecision {
            head_version: input.head_version,
            checkpoint_version: input.checkpoint_version,
            version_lag,
            event_payload_bytes: input.event_payload_bytes,
            reason,
            checkpoint_age_ms: checkpoint_age
                .map(|age| age.as_millis().try_into().unwrap_or(u64::MAX)),
        }
    }
}

impl Default for CheckpointFreshnessPolicy {
    fn default() -> Self {
        Self::new(
            DEFAULT_MAX_VERSION_LAG,
            DEFAULT_MAX_EVENT_PAYLOAD_BYTES,
            Duration::from_secs(DEFAULT_MAX_CHECKPOINT_AGE_SECS),
        )
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct CheckpointFreshnessInput {
    pub(crate) head_version: u64,
    pub(crate) checkpoint_version: u64,
    pub(crate) event_payload_bytes: u64,
    pub(crate) checkpoint_age: Duration,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct CheckpointFreshnessDecision {
    pub(crate) head_version: u64,
    pub(crate) checkpoint_version: u64,
    pub(crate) version_lag: u64,
    pub(crate) event_payload_bytes: u64,
    pub(crate) reason: Option<MetadataCheckpointRefreshReason>,
    pub(crate) checkpoint_age_ms: Option<u64>,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct CheckpointFreshnessState {
    diagnostics: MetadataCheckpointFreshnessDiagnostics,
}

impl CheckpointFreshnessState {
    pub(crate) fn new(policy: &CheckpointFreshnessPolicy) -> Self {
        let mut state = Self::default();
        state.diagnostics.max_version_lag = policy.max_version_lag;
        state.diagnostics.max_event_payload_bytes = policy.max_event_payload_bytes;
        state.diagnostics.max_checkpoint_age_ms = policy
            .max_checkpoint_age
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX);
        state
    }

    pub(crate) fn observe(
        &mut self,
        policy: &CheckpointFreshnessPolicy,
        input: CheckpointFreshnessInput,
    ) {
        let decision = policy.checkpoint_refresh_needed(input);
        let was_needed = self.diagnostics.refresh_needed;
        let refresh_needed = decision.reason.is_some();
        let refresh_requests = self
            .diagnostics
            .refresh_requests
            .saturating_add(u64::from(!was_needed && refresh_needed));
        let last_checkpoint_payload_bytes = self.diagnostics.last_checkpoint_payload_bytes;
        let last_checkpoint_build_duration_us = self.diagnostics.last_checkpoint_build_duration_us;
        let last_checkpoint_publish_duration_us =
            self.diagnostics.last_checkpoint_publish_duration_us;
        let last_checkpoint_total_duration_us = self.diagnostics.last_checkpoint_total_duration_us;
        self.diagnostics = MetadataCheckpointFreshnessDiagnostics {
            head_version: Some(decision.head_version),
            checkpoint_version: Some(decision.checkpoint_version),
            version_lag: decision.version_lag,
            event_payload_bytes_since_checkpoint: decision.event_payload_bytes,
            checkpoint_age_ms: decision.checkpoint_age_ms,
            max_version_lag: policy.max_version_lag,
            max_event_payload_bytes: policy.max_event_payload_bytes,
            max_checkpoint_age_ms: policy
                .max_checkpoint_age
                .as_millis()
                .try_into()
                .unwrap_or(u64::MAX),
            refresh_needed,
            refresh_reason: decision.reason,
            refresh_requests,
            last_checkpoint_payload_bytes,
            last_checkpoint_build_duration_us,
            last_checkpoint_publish_duration_us,
            last_checkpoint_total_duration_us,
        };
    }

    pub(crate) fn record_checkpoint_performance(
        &mut self,
        payload_bytes: u64,
        build_duration_us: u64,
        publish_duration_us: u64,
        total_duration_us: u64,
    ) {
        self.diagnostics.last_checkpoint_payload_bytes = Some(payload_bytes);
        self.diagnostics.last_checkpoint_build_duration_us = Some(build_duration_us);
        self.diagnostics.last_checkpoint_publish_duration_us = Some(publish_duration_us);
        self.diagnostics.last_checkpoint_total_duration_us = Some(total_duration_us);
    }

    pub(crate) fn diagnostics(&self) -> MetadataCheckpointFreshnessDiagnostics {
        self.diagnostics.clone()
    }
}

/// Head, checkpoint, and byte counters observed in one consistent backend read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CheckpointFreshnessObservation {
    pub(crate) head_version: u64,
    pub(crate) checkpoint_version: u64,
    pub(crate) total_event_payload_bytes: u64,
    pub(crate) format_info_present: bool,
    pub(crate) event_payload_bytes: u64,
    pub(crate) checkpoint_age: Duration,
}

impl From<CheckpointFreshnessObservation> for CheckpointFreshnessInput {
    fn from(observation: CheckpointFreshnessObservation) -> Self {
        Self {
            head_version: observation.head_version,
            checkpoint_version: observation.checkpoint_version,
            event_payload_bytes: observation.event_payload_bytes,
            checkpoint_age: observation.checkpoint_age,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::MetadataCheckpointRefreshReason;
    use std::time::Duration;

    fn input(
        head_version: u64,
        checkpoint_version: u64,
        event_payload_bytes: u64,
        checkpoint_age: Duration,
    ) -> CheckpointFreshnessInput {
        CheckpointFreshnessInput {
            head_version,
            checkpoint_version,
            event_payload_bytes,
            checkpoint_age,
        }
    }

    fn policy() -> CheckpointFreshnessPolicy {
        CheckpointFreshnessPolicy::new(10, 100, Duration::from_secs(60))
    }

    #[test]
    fn version_lag_requests_checkpoint_refresh() {
        let decision = policy().checkpoint_refresh_needed(input(15, 5, 0, Duration::ZERO));

        assert!(decision.reason.is_some());
        assert_eq!(
            decision.reason,
            Some(MetadataCheckpointRefreshReason::VersionLag)
        );
        assert_eq!(decision.version_lag, 10);
    }

    #[test]
    fn event_payload_bytes_request_checkpoint_refresh() {
        let decision = policy().checkpoint_refresh_needed(input(2, 1, 100, Duration::ZERO));

        assert!(decision.reason.is_some());
        assert_eq!(
            decision.reason,
            Some(MetadataCheckpointRefreshReason::EventPayloadBytes)
        );
        assert_eq!(decision.event_payload_bytes, 100);
    }

    #[test]
    fn checkpoint_age_requests_refresh_only_after_volume_change() {
        let stale = policy().checkpoint_refresh_needed(input(2, 1, 0, Duration::from_secs(60)));
        let quiet = policy().checkpoint_refresh_needed(input(1, 1, 0, Duration::from_secs(600)));

        assert!(stale.reason.is_some());
        assert_eq!(stale.reason, Some(MetadataCheckpointRefreshReason::Age));
        assert_eq!(stale.checkpoint_age_ms, Some(60_000));
        assert!(quiet.reason.is_none());
        assert_eq!(quiet.checkpoint_age_ms, None);
    }

    #[test]
    fn freshness_thresholds_are_inclusive_and_ordered_by_version_then_bytes_then_age() {
        let version =
            policy().checkpoint_refresh_needed(input(10, 0, 100, Duration::from_secs(60)));
        let bytes = policy().checkpoint_refresh_needed(input(2, 1, 100, Duration::from_secs(60)));
        let age = policy().checkpoint_refresh_needed(input(2, 1, 0, Duration::from_secs(60)));

        assert_eq!(
            version.reason,
            Some(MetadataCheckpointRefreshReason::VersionLag)
        );
        assert_eq!(
            bytes.reason,
            Some(MetadataCheckpointRefreshReason::EventPayloadBytes)
        );
        assert_eq!(age.reason, Some(MetadataCheckpointRefreshReason::Age));
    }

    #[test]
    fn inverted_versions_fail_closed_without_age_or_refresh_request() {
        let decision =
            policy().checkpoint_refresh_needed(input(4, 5, 100, Duration::from_secs(60)));

        assert_eq!(decision.version_lag, 0);
        assert_eq!(decision.reason, None);
        assert_eq!(decision.checkpoint_age_ms, None);
    }

    #[test]
    fn quiet_up_to_date_volume_does_not_repeat_refresh_requests() {
        let mut tracker = CheckpointFreshnessState::default();

        tracker.observe(&policy(), input(15, 5, 0, Duration::ZERO));
        tracker.observe(&policy(), input(15, 5, 0, Duration::ZERO));
        assert_eq!(tracker.diagnostics().refresh_requests, 1);

        tracker.observe(&policy(), input(5, 5, 0, Duration::from_secs(600)));
        assert!(!tracker.diagnostics().refresh_needed);

        tracker.observe(&policy(), input(16, 5, 0, Duration::ZERO));
        assert_eq!(tracker.diagnostics().refresh_requests, 2);
    }

    #[test]
    fn checkpoint_performance_survives_later_freshness_observation() {
        let mut tracker = CheckpointFreshnessState::default();
        tracker.record_checkpoint_performance(4096, 12, 34, 56);

        tracker.observe(&policy(), input(15, 5, 0, Duration::ZERO));

        let diagnostics = tracker.diagnostics();
        assert_eq!(diagnostics.last_checkpoint_payload_bytes, Some(4096));
        assert_eq!(diagnostics.last_checkpoint_build_duration_us, Some(12));
        assert_eq!(diagnostics.last_checkpoint_publish_duration_us, Some(34));
        assert_eq!(diagnostics.last_checkpoint_total_duration_us, Some(56));
    }
}
