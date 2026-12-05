//! Backend-neutral volume version policy decisions (SFS-1007, SFS-1016, SFS-1017).
//!
//! The policy record format, readiness evaluation, and transition rules are
//! defined in [`crate::volume_protocol`] and [`crate::compat`]. This module
//! holds the decisions a policy store makes around them, so every backend
//! applies them identically:
//!
//! - whether this binary may run maintenance or bootstrap/replay under a policy;
//! - whether a cutover is ready, and the refusal reported when it is not;
//! - whether a change alters maintenance requirements, which requires the
//!   backend to prove previously admitted maintenance has drained first
//!   (otherwise it refuses with `MaintenanceInProgress`);
//! - the epoch compare-and-set outcome of a policy update.
//!
//! The backend performs the atomic part: it serializes the update with
//! publication and maintenance, compares the stored epoch, and commits the
//! policy, the mirrored write requirement, and the audit record together.

use crate::compat::{CheckpointDescriptor, ClientCapabilities, Operation, VolumeRequirements};
use crate::engine::{BootstrapCheckpointDescriptor, MetaError, MetaResult};
use crate::volume_protocol::{
    CutoverDryRunReport, CutoverRequest, ProtocolRejection, VolumeProtocol, check_update,
};

/// Refuses maintenance when `actor` lacks a capability `policy` requires.
pub(crate) fn evaluate_maintenance(
    policy: &VolumeProtocol,
    actor: &ClientCapabilities,
    baseline: VolumeRequirements,
) -> MetaResult<()> {
    let mut requirements = baseline;
    policy.apply_to(&mut requirements);
    let decision = crate::compat::evaluate(actor, &requirements, &Default::default());
    if let Some(refusal) = decision.refusal(Operation::Maintenance) {
        return Err(ProtocolRejection::MaintenanceForbidden {
            reason: refusal.reason.as_str(),
            capability: refusal.subject.clone(),
        }
        .into());
    }
    Ok(())
}

/// Verifies this binary may bootstrap from `checkpoint` and replay under `protocol`.
pub(crate) fn check_read_operations(
    protocol: &VolumeProtocol,
    baseline: VolumeRequirements,
    checkpoint: Option<&BootstrapCheckpointDescriptor>,
) -> MetaResult<()> {
    protocol.check_operations(
        baseline,
        checkpoint.map(|descriptor| {
            descriptor
                .checkpoint_encoding
                .map_or(CheckpointDescriptor::BASELINE, |encoding| {
                    CheckpointDescriptor {
                        format: encoding.format as u16,
                        schema: encoding.schema as u16,
                    }
                })
        }),
        &Default::default(),
        &[Operation::Bootstrap, Operation::Replay],
    )
}

/// Whether applying `proposed` changes the maintenance capability requirements.
pub(crate) fn maintenance_requirements_changed(
    current: &VolumeProtocol,
    proposed: &VolumeProtocol,
) -> bool {
    current.requirements.maintain != proposed.requirements.maintain
}

/// Refuses a cutover whose readiness report has blockers.
pub(crate) fn require_cutover_ready(
    report: &CutoverDryRunReport,
    request: &CutoverRequest,
) -> Result<(), ProtocolRejection> {
    if report.is_ready() {
        return Ok(());
    }
    let summary = report
        .blockers
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("; ");
    Err(ProtocolRejection::CutoverRefused(format!(
        "`{}` ({}) blocked: {summary}",
        request.feature,
        request.phase.as_str()
    )))
}

/// The policy to commit for `proposed`: one epoch past `current`.
pub(crate) fn advance_policy_epoch(
    current: &VolumeProtocol,
    proposed: &VolumeProtocol,
) -> MetaResult<VolumeProtocol> {
    Ok(VolumeProtocol {
        epoch: current
            .epoch
            .checked_add(1)
            .ok_or_else(|| MetaError::Storage("volume policy epoch overflow".into()))?,
        ..proposed.clone()
    })
}

/// Outcome of the epoch compare-and-set for a policy update.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum PolicyUpdate {
    /// Nothing to write: the change already committed or alters nothing.
    Unchanged,
    /// Write `proposed` at the next epoch.
    Apply,
}

/// Decides a policy update against the stored policy.
///
/// A stale `expected_epoch` is accepted only when the stored policy already
/// equals `proposed` (an ambiguous retry whose change committed); otherwise it
/// is an `EpochConflict`. At the expected epoch, [`check_update`] validates the
/// transition for `actor`.
pub(crate) fn resolve_policy_update(
    current: &VolumeProtocol,
    expected_epoch: u64,
    proposed: &VolumeProtocol,
    actor: &ClientCapabilities,
) -> MetaResult<PolicyUpdate> {
    let same = current.write_requirement == proposed.write_requirement
        && current.requirements == proposed.requirements;
    if current.epoch != expected_epoch {
        if same {
            return Ok(PolicyUpdate::Unchanged);
        }
        return Err(ProtocolRejection::EpochConflict {
            expected: expected_epoch,
            found: current.epoch,
        }
        .into());
    }
    if !check_update(current, proposed, actor)? {
        return Ok(PolicyUpdate::Unchanged);
    }
    Ok(PolicyUpdate::Apply)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn with_maintain(policy: &VolumeProtocol, capability: &str) -> VolumeProtocol {
        let mut next = policy.clone();
        next.requirements.maintain.insert(capability.to_owned());
        next
    }

    #[test]
    fn stale_epoch_is_accepted_only_for_an_already_committed_change() {
        let current = VolumeProtocol::baseline();
        let actor = ClientCapabilities::current();
        let stale = current.epoch + 1;
        assert_eq!(
            resolve_policy_update(&current, stale, &current, &actor).expect("committed retry"),
            PolicyUpdate::Unchanged
        );
        let changed = VolumeProtocol {
            write_requirement: current.write_requirement + 1,
            ..current.clone()
        };
        assert!(matches!(
            resolve_policy_update(&current, stale, &changed, &actor),
            Err(MetaError::VolumeProtocolRejected(
                ProtocolRejection::EpochConflict { .. }
            ))
        ));
        assert_eq!(
            resolve_policy_update(&current, current.epoch, &current, &actor).expect("no-op update"),
            PolicyUpdate::Unchanged
        );
    }

    #[test]
    fn epoch_advances_by_one_and_refuses_overflow() {
        let current = VolumeProtocol::baseline();
        let next = advance_policy_epoch(&current, &current).expect("advance");
        assert_eq!(next.epoch, current.epoch + 1);
        let saturated = VolumeProtocol {
            epoch: u64::MAX,
            ..current.clone()
        };
        assert!(advance_policy_epoch(&saturated, &current).is_err());
    }

    #[test]
    fn maintenance_change_detection_and_capability_refusal() {
        let current = VolumeProtocol::baseline();
        let stricter = with_maintain(&current, "future_gc_v9");
        assert!(maintenance_requirements_changed(&current, &stricter));
        assert!(!maintenance_requirements_changed(&current, &current));

        let actor = ClientCapabilities::current();
        evaluate_maintenance(&current, &actor, VolumeRequirements::baseline())
            .expect("current binary maintains the baseline policy");
        assert!(matches!(
            evaluate_maintenance(&stricter, &actor, VolumeRequirements::baseline()),
            Err(MetaError::VolumeProtocolRejected(
                ProtocolRejection::MaintenanceForbidden { .. }
            ))
        ));
    }
}
