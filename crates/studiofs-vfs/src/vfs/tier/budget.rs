//! Pure feedback limits for a soft logical hot target. No limit authorizes I/O.
use std::time::Duration;

/// Byte limits for one serialized batch, subject to separate eligibility,
/// protection, demand, health and coordinator checks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Decision {
    /// Reconcile the inventory or observations before considering more work.
    Refresh,
    /// No budget-driven action.
    Hold,
    /// Maximum known hot bytes to select for transition.
    Drain(u64),
    /// Maximum additional bytes for selective, repeated-demand recall.
    RecallRoom(u64),
}

/// Evaluate one complete, deduplicated inventory at a single controller revision.
/// Callers must discard incomplete or invalidated inventories. Count each key
/// once in known hot, unresolved, or confirmed remote service. Pending actions
/// (including reserved recalls), expired restores and ambiguous evidence belong
/// in unresolved. Age covers the oldest evidence through decision time.
///
/// Start only above 110% and drain toward 95% using the lower bound.
/// Persist the draining flag across batches, clearing it at 95%. Account for
/// each intent before reevaluating. Neither endpoint estimates physical usage.
pub fn decide(
    target: u64,
    hot: u64,
    unresolved: u64,
    age: Duration,
    max_age: Duration,
    draining: bool,
) -> Decision {
    let tolerance = target / 10;
    let Some(upper) = hot.checked_add(unresolved) else {
        return Decision::Refresh;
    };
    if target == 0 || age >= max_age || unresolved > tolerance {
        return Decision::Refresh;
    }
    let high = target.saturating_add(tolerance);
    let low = target - target / 20;
    if hot > high || (draining && hot > low) {
        Decision::Drain(hot - low)
    } else if upper > high {
        Decision::Refresh
    } else if upper < target {
        Decision::RecallRoom(target - upper)
    } else {
        Decision::Hold
    }
}

use std::time::SystemTime;
use studiofs_data::store::tier::{Observation, Placement, RestoreState};

/// Durable control evidence for this immutable key under exclusive authority.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum History {
    /// No outstanding intent and no known or possible prior restoration.
    Settled,
    /// A previous restore is recorded and no operation is outstanding.
    Restored,
    /// Any unsettled request, missing baseline or uncertain outcome.
    PendingOrUnknown,
}

/// Logical service category for a single qualified observation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Service {
    /// Count the full encoded length in the lower and upper bounds.
    Hot,
    /// Count the full encoded length only in the upper bound.
    Unresolved,
    /// No logical hot charge at the observation time.
    Remote,
}

/// The caller binds the observation to a qualified deployment, immutable
/// identity and length. A failed HEAD with known length is unresolved.
pub fn service(
    sample: &Observation,
    history: History,
    now: SystemTime,
    max_age: Duration,
) -> Service {
    if !now.duration_since(sample.at).is_ok_and(|age| age < max_age) {
        return Service::Unresolved;
    }
    match (history, &sample.placement, &sample.restore) {
        (History::Settled, Placement::Transitioned, RestoreState::Absent) => Service::Remote,
        (History::Settled, Placement::Standard, RestoreState::Absent) => Service::Hot,
        (History::Restored, Placement::Transitioned, RestoreState::Temporary(until))
            if *until > now =>
        {
            Service::Hot
        }
        _ => Service::Unresolved,
    }
}

#[cfg(test)]
#[path = "budget_tests.rs"]
mod tests;
