//! Backend-neutral checkpoints, bootstrap selection, event-log pruning, and
//! volume version policy decisions (SFS-1036).
//!
//! These state machines decide *when* and *whether* to act; every remote step
//! goes through the SFS-1034 ports in [`crate::shared_metadata::ports`]. A
//! backend adapter supplies only the atomic primitives:
//!
//! - fenced checkpoint publication under a single-flight checkpoint lease
//!   ([`crate::shared_metadata::SharedCheckpointPort`]);
//! - maintenance-fenced event-log pruning that never deletes a batch a replay
//!   reader can still need, and that replay observes atomically with its page
//!   read ([`crate::shared_metadata::SharedEventLogPort::read_event_page`]);
//! - compare-version policy updates ([`crate::shared_metadata::SharedVolumeBootstrapPort`]).
//!
//! This module has no backend transport, driver, or SQL dependency.

/// Startup checkpoint download and post-download import decisions.
pub(crate) mod bootstrap;
/// Checkpoint freshness policy, observation, and diagnostics state.
pub(crate) mod freshness;
/// Checkpoint generation: request coalescing, retry backoff, source-cut
/// eligibility, and the lease-fenced publication state machine.
pub(crate) mod generation;
/// Event-log retention decisions and the maintenance-fenced prune driver.
pub(crate) mod pruning;
/// Compatible checkpoint selection with excluded-candidate retry.
pub(crate) mod selection;
/// Volume version policy decisions shared by cutover and maintenance.
pub(crate) mod volume_policy;
