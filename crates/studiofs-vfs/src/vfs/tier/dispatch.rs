//! One background-only step. The caller owns election, exclusive tag authority,
//! complete budget evidence, demand priority and the durable accounting handoff.
//! Never run this from a mounted read/write callback.
use super::budget::Decision;
use studiofs_data::{
    DataStore,
    store::tier::{Capabilities, Placement, RestoreState, TierError as ProviderError},
};
use studiofs_meta::tier::{TierChange, TierError, TierOperation, TierPolicyStore, TierTarget};
use uuid::Uuid;

/// One terminal observation or intermediate state. The slot stays occupied until
/// the caller durably accounts for the result and conditionally retires it.
#[derive(Debug, PartialEq, Eq)]
pub enum Progress {
    /// Reobserve. Never assume tag acceptance caused a transition.
    Pending,
    /// Observed the configured class after fresh qualification.
    Transitioned,
    /// Selection absent, standard service observed. Late transition remains possible.
    Withdrawn,
    /// The requested hot policy still needs a recall reservation.
    NeedsRecall,
    /// A completed temporary restore with a future provider deadline.
    Temporary(std::time::SystemTime),
}

/// A changed sample or provider error leaves any prior intent in place.
#[derive(Debug, thiserror::Error)]
pub enum DispatchError {
    /// A paced batch ended with work outstanding. Start the next batch
    /// with a fresh inventory and the same still-valid lease.
    #[error("tier batch budget exhausted")]
    BatchPending,
    /// Authority, eligibility or identity changed.
    #[error(transparent)]
    Control(#[from] TierError),
    /// Reobserve before retrying an ambiguous write.
    #[error(transparent)]
    Provider(#[from] ProviderError),
}

/// One explicitly qualified background worker. Recreate with the original
/// configuration on takeover. Never adopt another worker's claim from storage.
pub struct Worker<'a> {
    /// Shared volume port.
    pub port: &'a dyn TierPolicyStore,
    /// Receipt from a fresh post-election claim.
    pub token: Uuid,
    /// Original-key store.
    pub store: &'a DataStore,
    /// Operator attestation including exclusive tag authority.
    pub capabilities: Capabilities,
}

#[derive(Clone, Copy)]
pub(super) struct DispatchEvidence<'a> {
    pub volume: &'a studiofs_meta::tier::TierSnapshot,
    pub deadline: std::time::Instant,
    pub original: Option<&'a studiofs_meta::tier::TierObservation>,
}

impl Worker<'_> {
    /// Start one eligible selection or resume the matching durable slot. A
    /// caller must not reuse a decision across batches or a configuration change.
    pub async fn step(
        &self,
        target: TierTarget,
        object: u64,
        budget: Decision,
    ) -> Result<Progress, DispatchError> {
        self.step_at(Some(target), object, budget, None).await
    }

    pub(super) async fn step_at(
        &self,
        target: Option<TierTarget>,
        object: u64,
        budget: Decision,
        evidence: Option<DispatchEvidence<'_>>,
    ) -> Result<Progress, DispatchError> {
        let fresh = || evidence.is_none_or(|e| std::time::Instant::now() < e.deadline);
        let port = self.port;
        let token = self.token;
        let volume = || port.sample(TierTarget::Volume);
        let before = volume()?;
        if !fresh() || evidence.is_some_and(|e| e.volume != &before) {
            return Err(TierError::Stale.into());
        }
        port.check_coordinator()?;
        port.validate(&before, token)?;
        let tier = self
            .capabilities
            .rustfs
            .as_ref()
            .filter(|r| r.restore)
            .ok_or(TierError::Unsupported)?;
        if before.volume_uuid() != self.store.volume_uuid() {
            return Err(TierError::Stale.into());
        }
        let ino = match &target {
            Some(TierTarget::Entry { ino, .. }) => *ino,
            None => before.pending().ok_or(TierError::Stale)?.ino,
            _ => return Err(TierError::Unsupported.into()),
        };
        if let Some(p) = before.pending() {
            if p.object != object || p.ino != ino {
                return Err(TierError::Stale.into());
            }
        } else {
            if before.mapping() != Some(tier.tier.as_str()) || !matches!(budget, Decision::Drain(_))
            {
                return Err(TierError::Unsupported.into());
            }
            port.qualify(
                &port.sample(target.clone().ok_or(TierError::Stale)?)?,
                token,
                object,
            )?;
        }
        let provider = self.store.tier_provider(self.capabilities.clone())?;
        let payload = self.store.inspect_published_object(object).await?.payload;
        let binding = provider.recovery_binding(&payload.key)?;
        let len = payload.encoded_len;
        if before.pending().is_none()
            && let Some(e) = evidence
        {
            let row = e.original.ok_or(TierError::Stale)?;
            if row.object != object
                || row.binding != binding
                || row.len.get() != len
                || row.selection.is_some()
            {
                return Err(TierError::Stale.into());
            }
        }
        let seen = provider.observe(&payload).await?;
        let selected = seen.selected?;
        let pending = if let Some(p) = before.pending() {
            if p.binding != binding || p.digest != payload.stfs_sha256 || p.encoded_len.get() != len
            {
                return Err(TierError::Stale.into());
            }
            p.clone()
        } else {
            if !matches!(budget,Decision::Drain(n) if n>=len)
                || selected
                || seen.placement != Placement::Standard
                || seen.restore != RestoreState::Absent
            {
                return Err(TierError::Protected.into());
            }
            let owner = port.sample(target.clone().ok_or(TierError::Stale)?)?;
            port.qualify(&owner, token, object)?;
            let intent = owner.intent(
                object,
                len.try_into().map_err(|_| TierError::Unsupported)?,
                payload.stfs_sha256,
                binding,
                TierOperation::Select,
            )?;
            port.compare_and_set(&before, TierChange::Begin(token, Box::new(intent.clone())))?;
            intent
        };
        let current = volume()?;
        if current.pending() != Some(&pending)
            || (evidence.is_some()
                && !super::cycle::same_inventory(
                    before.cut(),
                    current.cut(),
                    before.pending().is_none(),
                ))
        {
            return Err(TierError::Stale.into());
        }
        let valid = || {
            port.check_coordinator().is_ok() && port.validate(&current, token).is_ok() && fresh()
        };
        let advance =
            |op| port.compare_and_set(&current, TierChange::Reconcile(token, pending.id, Some(op)));
        match pending.operation {
            TierOperation::Select => {
                let owner = match target.ok_or(TierError::Stale).and_then(|t| port.sample(t)) {
                    Ok(owner) => owner,
                    // Published binding disappeared after dispatch. The durable
                    // operation still identifies the original key, even if a
                    // different inode now occupies this path.
                    Err(TierError::Stale) if valid() => {
                        advance(TierOperation::Protect)?;
                        return Ok(Progress::Pending);
                    }
                    Err(e) => return Err(e.into()),
                };
                let eligible =
                    (current.hot_quota().is_some() || owner.cold_requested() || selected)
                        && owner.published_epoch() == Some(pending.epoch)
                        && owner.revision() == pending.policy_revision
                        && current.mapping() == Some(tier.tier.as_str())
                        && match port.qualify(&owner, token, object) {
                            Ok(()) => true,
                            Err(TierError::Protected) => false,
                            Err(e) => return Err(e.into()),
                        };
                if !eligible {
                    advance(TierOperation::Protect)?;
                    return Ok(Progress::Pending);
                }
                if !valid() {
                    return Err(TierError::Stale.into());
                }
                if seen.placement == Placement::Transitioned
                    && seen.restore == RestoreState::Absent
                    && selected
                {
                    return Ok(Progress::Transitioned);
                }
                if !selected
                    && seen.placement == Placement::Standard
                    && seen.restore == RestoreState::Absent
                    && matches!(budget,Decision::Drain(n) if n>=len)
                {
                    provider
                        .select_checked(&payload, true, || {
                            valid() && port.qualify(&owner, token, object).is_ok() && fresh()
                        })
                        .await?;
                }
            }
            TierOperation::Protect => {
                if selected {
                    provider.select_checked(&payload, false, valid).await?;
                } else if seen.placement == Placement::Standard
                    && seen.restore == RestoreState::Absent
                    && valid()
                {
                    return Ok(Progress::Withdrawn);
                } else if seen.placement == Placement::Transitioned {
                    if !matches!(budget,Decision::RecallRoom(n) if n>=len) {
                        return Ok(Progress::NeedsRecall);
                    }
                    if seen.restore != RestoreState::Absent {
                        return Ok(Progress::Pending);
                    }
                    advance(TierOperation::Restore)?;
                    let reserved = volume()?;
                    if (evidence.is_some()
                        && !super::cycle::same_inventory(current.cut(), reserved.cut(), true))
                        || !reserved.pending().is_some_and(|p| {
                            p.id == pending.id && p.operation == TierOperation::Restore
                        })
                    {
                        return Err(TierError::Stale.into());
                    }
                    provider
                        .restore_checked(&payload, 1, None, || {
                            port.check_coordinator().is_ok()
                                && port.validate(&reserved, token).is_ok()
                                && fresh()
                        })
                        .await?;
                }
            }
            TierOperation::Recall {
                previous,
                selected: expected,
            } => {
                // A later explicit protection can withdraw a selection.
                // Keep the old deadline so it can never trigger a second POST.
                if !expected && selected {
                    provider.select_checked(&payload, false, valid).await?;
                    return Ok(Progress::Pending);
                }
                if let RestoreState::Temporary(until) = seen.restore
                    && selected == expected
                    && seen.placement == Placement::Transitioned
                    && until > std::time::SystemTime::now()
                    && until
                        .duration_since(std::time::UNIX_EPOCH)
                        .is_ok_and(|d| d.as_secs() > previous)
                    && valid()
                {
                    return Ok(Progress::Temporary(until));
                }
            }
            TierOperation::Restore => {
                // An absent header after timeout or takeover cannot prove a POST
                // failed. Never replay a potentially charged restore blindly.
                if let RestoreState::Temporary(until) = seen.restore
                    && until > std::time::SystemTime::now()
                    && seen.placement == Placement::Transitioned
                    && !selected
                    && valid()
                {
                    return Ok(Progress::Temporary(until));
                }
            }
        }
        Ok(Progress::Pending)
    }
}
