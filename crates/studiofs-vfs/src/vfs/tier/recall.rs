//! Background only. Demand ranks immutable ranges. It grants no authority.
use super::*;
use crate::vfs::demand::shared::{RangeKey, View, controller::Controller};
use uuid::Uuid;

pub(super) struct Demand {
    view: View,
    ranked: Vec<RangeKey>,
}

impl Demand {
    fn new(view: View) -> Self {
        let mut scores = std::collections::HashMap::new();
        for key in view.reads() {
            if let Some(hit) = view.sample(key).filter(|hit| hit.score != 0) {
                scores.insert(key, hit.score);
            }
        }
        let mut ranked = scores.keys().copied().collect::<Vec<_>>();
        ranked.sort_unstable_by_key(|key| std::cmp::Reverse(scores[key]));
        Self { view, ranked }
    }
    fn recent(&self, key: RangeKey) -> bool {
        self.view.sample(key).is_some_and(|e| e.score != 0)
    }
    pub(super) fn active(&self, id: u64, owner: u64) -> bool {
        self.ranked.iter().any(|&k| {
            matches!(k,RangeKey::Read{ino,object,..} if ino==owner && object==id) && self.recent(k)
        })
    }
}

impl Worker<'_> {
    /// One opt-in background pass. Fetch advisory evidence after inventory
    /// so long scans cannot expire all new observations. No read-side IO.
    pub async fn cycle_with_demand(
        &self,
        controller: &mut Controller<'_>,
    ) -> Result<Estimate, DispatchError> {
        self.scheduled_cycle(Some(controller)).await
    }

    pub(in crate::vfs::tier) async fn scheduled_cycle(
        &self,
        mut controller: Option<&mut Controller<'_>>,
    ) -> Result<Estimate, DispatchError> {
        let mut sweep = self.start_sweep()?;
        while !sweep.collect_page().await? {
            tokio::task::yield_now().await;
        }
        if sweep.volume.hot_quota().is_some()
            && sweep.volume.pending().is_none()
            && sweep.protect.is_none()
        {
            let uuid = Uuid::parse_str(self.store.volume_uuid()).map_err(|_| TierError::Stale)?;
            if let Some(c) = controller.as_mut()
                && let Ok(Ok(view)) =
                    tokio::time::timeout(Duration::from_secs(2), c.read(uuid)).await
            {
                sweep.demand = Some(Demand::new(view));
            } else {
                sweep.result.demand_unavailable = true;
            }
        }
        sweep.carry = true;
        sweep.tick().await?.ok_or_else(|| TierError::Stale.into())
    }
}

// A one-day restore rounds up to midnight. A three-day renewal then
// leaves the window. An elapsed deadline cannot authorize another POST.
pub(super) fn due(until: SystemTime, now: SystemTime) -> bool {
    until
        .duration_since(now)
        .is_ok_and(|d| !d.is_zero() && d <= Duration::from_secs(2 * 86400))
}

impl Sweep<'_, '_> {
    pub(super) async fn recall(
        &self,
        decision: Decision,
        deadline: Instant,
    ) -> Result<(), DispatchError> {
        if let Some(item) = &self.manual {
            return self.request(item, None, deadline).await.map(|_| ());
        }
        let demand = self.demand.as_ref().ok_or(TierError::Stale)?;
        let mut probed = std::collections::HashSet::new();
        for &key in &demand.ranked {
            if probed.len() >= 4 {
                break;
            }
            let RangeKey::Read {
                ino,
                object,
                file,
                payload,
                len,
            } = key
            else {
                continue;
            };
            if Instant::now() >= deadline {
                return Err(TierError::Stale.into());
            }
            let Some(item) = self.index.sole_receipt(object, ino)? else {
                continue;
            };
            if item.ino != ino
                || item.object != object
                || !item.operation.selected()
                || item.encoded_len.get() > MAX_PAYLOAD
                || (item.operation == TierOperation::Select
                    && !matches!(decision,Decision::RecallRoom(room) if room>=item.encoded_len.get()))
                || !demand.recent(key)
            {
                continue;
            }
            let worker = self.worker;
            let Some(binding) = worker.port.binding(ino)? else {
                continue;
            };
            let owner = worker.port.sample(binding)?;
            if owner.cold_requested()
                || owner.published_epoch() != Some(item.epoch)
                || owner.revision() != item.policy_revision
                || !worker
                    .port
                    .published_range(&owner, object, file, payload, len)?
            {
                continue;
            }
            if !probed.insert(object) {
                continue;
            }
            match worker.port.qualify(&owner, worker.token, object) {
                Ok(()) => (),
                Err(TierError::Protected) => continue,
                Err(e) => return Err(e.into()),
            }
            if self.request(&item, Some(key), deadline).await? {
                break;
            }
        }
        Ok(())
    }

    async fn request(
        &self,
        item: &TierIntent,
        key: Option<RangeKey>,
        deadline: Instant,
    ) -> Result<bool, DispatchError> {
        let worker = self.worker;
        let port = worker.port;
        let token = worker.token;
        let provider = worker.store.tier_provider(worker.capabilities.clone())?;
        let payload = worker
            .store
            .inspect_published_object(item.object)
            .await?
            .payload;
        if payload.encoded_len != item.encoded_len.get()
            || payload.encoded_len > MAX_PAYLOAD
            || payload.stfs_sha256 != item.digest
            || provider.recovery_binding(&payload.key)? != item.binding
        {
            return Err(TierError::Stale.into());
        }
        let seen = provider.observe(&payload).await?;
        if seen.placement != Placement::Transitioned || seen.selected? != item.operation.selected()
        {
            return Err(TierError::Stale.into());
        }
        let (days, renew, previous) = match (item.operation, seen.restore) {
            (TierOperation::Select, RestoreState::Absent) => (1, None, 0),
            (
                TierOperation::Recall { .. } | TierOperation::Restore,
                RestoreState::Temporary(old),
            ) if due(old, SystemTime::now()) => (
                3,
                Some(old),
                old.duration_since(SystemTime::UNIX_EPOCH)
                    .map_err(|_| TierError::Stale)?
                    .as_secs(),
            ),
            _ => return Ok(false),
        };
        if matches!(item.operation,TierOperation::Recall{previous:prior,..} if previous<=prior) {
            return Ok(false);
        }
        let valid = || {
            Instant::now() < deadline
                && key.is_none_or(|k| self.demand.as_ref().is_some_and(|d| d.recent(k)))
        };
        if !valid() {
            return Err(TierError::Stale.into());
        }
        port.compare_and_set(
            &self.volume,
            TierChange::Recall(token, Box::new(item.clone()), previous),
        )?;
        let reserved = port.sample(TierTarget::Volume)?;
        let mut expected = item.clone();
        expected.operation = TierOperation::Recall {
            previous,
            selected: item.operation.selected(),
        };
        if !same_inventory(self.volume.cut(), reserved.cut(), true)
            || reserved.pending() != Some(&expected)
        {
            return Err(TierError::Stale.into());
        }
        provider
            .restore_checked(&payload, days, renew, || {
                valid()
                    && port.check_coordinator().is_ok()
                    && port.validate(&reserved, token).is_ok()
                    && valid()
            })
            .await?;
        Ok(true)
    }
}
