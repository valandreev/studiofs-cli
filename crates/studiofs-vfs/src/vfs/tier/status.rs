//! Local mounted tier telemetry. Never fetch metadata or provider data here.
use super::StudioVfs;
use serde::{Deserialize, Serialize};
use std::sync::Mutex;

/// Last verified phase, independent of operator intent.
#[derive(Default, Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    /// No automatic policy on this mount.
    #[default]
    Disabled,
    /// Another mount holds the lease.
    Standby,
    /// Inventory is being collected.
    Scanning,
    /// Complete estimate available.
    Observed,
    /// Awaiting a fresh observation after a change.
    Reconciling,
    /// Placement paused until a prerequisite recovers.
    Blocked,
}

/// Bounded reason codes only. Never include provider errors or URLs.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Blocked {
    /// Missing or invalid operator rule or provider response.
    Provider,
    /// Current controller authority could not be established.
    Authority,
    /// The demand sidecar was unavailable.
    Demand,
    /// Insufficient fresh coverage.
    Uncertain,
    /// Protected objects or insufficient eligible bytes.
    Protected,
}

/// Immutable local copy. None represents unavailable evidence.
#[derive(Default, Clone, Debug, Serialize, Deserialize)]
pub struct TierStatus {
    /// Scheduler phase.
    pub phase: Phase,
    /// Reason for a pause or reduced service.
    pub blocked: Option<Blocked>,
    /// Shared encoded-byte soft target.
    pub target_bytes: Option<u64>,
    /// Attested provider plus successfully checked lifecycle and versioning.
    pub rustfs_1_1_0_verified: bool,
    /// Controller cut for these totals.
    pub cut: Option<u64>,
    /// Completion of this local observation in Unix seconds.
    pub updated_unix: Option<u64>,
    /// Exclusive limit for displaying a current estimate in Unix seconds.
    pub valid_until_unix: Option<u64>,
    /// Oldest original-key evidence in Unix seconds.
    pub oldest_unix: Option<u64>,
    /// Confirmed logical hot encoded bytes.
    pub hot_bytes: Option<u64>,
    /// Confirmed original-key remote service bytes.
    pub remote_bytes: Option<u64>,
    /// Reserved operations without settled evidence.
    pub pending_bytes: Option<u64>,
    /// Other unresolved charges.
    pub unknown_bytes: Option<u64>,
    /// Keys with active provider-confirmed temporary service.
    pub restored_keys: Option<u64>,
    /// Earliest active provider deadline. No release is inferred from it.
    pub earliest_expiry_unix: Option<u64>,
    /// Published single-owner keys with requested cold policy.
    pub requested_cold_keys: Option<u64>,
    /// Published single-owner keys with requested hot policy.
    pub requested_hot_keys: Option<u64>,
}

#[derive(Default)]
pub(in crate::vfs) struct RuntimeStatus {
    pub(super) snapshot: Mutex<TierStatus>,
    #[cfg(feature = "local-demand")]
    pub(in crate::vfs) paused: std::sync::atomic::AtomicBool,
    pub(super) changed: tokio::sync::Notify,
}
impl StudioVfs {
    /// Read-only local status for diagnostics and dashboard adapters.
    pub fn tier_status(&self) -> TierStatus {
        self.tier_runtime
            .snapshot
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}
