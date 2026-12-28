//! Background feedback for complete operator-qualified volumes only.
//! No sampler runs during normal IO. Only the lease owner can reuse a complete aggregate.
use super::budget::{self, Decision, History, Service};
use super::dispatch::{DispatchError, DispatchEvidence, Progress, Worker};
use std::ops::ControlFlow;
use std::time::{Duration, Instant, SystemTime};
use studiofs_data::store::tier::{Observation, Placement, RestoreState};
use studiofs_meta::tier::{
    TierChange, TierError, TierIndex, TierIntent, TierObservation, TierObservations, TierOperation,
    TierSnapshot, TierTarget,
};

// Immutable under exclusive tag authority until a new intent appears.
// Refresh halfway through the horizon so old pages cannot force a full retry.
pub(super) const HORIZON: Duration = Duration::from_secs(24 * 60 * 60);
const AGE: Duration = Duration::from_secs(15);
const MAX_PAYLOAD: u64 = 8 * 1024 * 1024;

/// Pre-action logical service estimate. Discard it after a change or timeout.
#[derive(Clone, Debug)]
pub struct Estimate {
    /// Metadata version of the inventory.
    pub cut: u64,
    /// Conservative start time of the observation window.
    pub observed: SystemTime,
    /// Number of unique original keys.
    pub keys: usize,
    /// Settled keys reused from this client’s durable HEAD cache.
    pub reused: usize,
    /// Encoded bytes positively observed hot.
    pub hot: u64,
    /// Encoded bytes held for the durable operation. No savings yet.
    pub pending: u64,
    /// Other uncertain encoded bytes.
    pub unknown: u64,
    /// Encoded bytes with current settled remote evidence.
    pub remote: u64,
    /// Original keys under temporary restore.
    pub restored: u64,
    /// First future deadline observed.
    pub expiry: Option<SystemTime>,
    /// Current single-owner hot requests.
    pub requested_hot: u64,
    /// Current single-owner cold requests.
    pub requested_cold: u64,
    /// Advisory reads unavailable. No discretionary movement.
    pub demand_unavailable: bool,
    /// The budget asks for a drain but protection or size precludes it.
    pub constrained: bool,
    /// Decision before protecting or resuming the outstanding slot.
    pub decision: Decision,
}

/// Owner-held continuation, never a transferable grant. Dropping a partial
/// scan releases its scratch file. A successor rebuilds against its own head.
pub struct Sweep<'w, 's> {
    worker: &'w Worker<'s>,
    volume: TierSnapshot,
    index: TierIndex,
    ready: bool,
    samples: TierObservations,
    deadline: Option<Instant>,
    result: Estimate,
    smallest: u64,
    resume: Option<(Option<TierTarget>, bool)>,
    protect: Option<TierIntent>,
    late: Option<TierIntent>,
    in_journal: bool,
    carry: bool,
    deferred_check: bool,
    settled: Vec<u64>,
    #[cfg(feature = "shared-demand")]
    demand: Option<recall::Demand>,
    #[cfg(feature = "shared-demand")]
    manual: Option<TierIntent>,
}

impl<'s> Worker<'s> {
    /// Run at most twelve serialized cycles, pacing requests between passes.
    /// The owner supplies a dedicated background context and releases the
    /// lease on return. Cancellation never erases an in-flight reservation.
    /// Return an estimate only at a quiet cut. A busy batch is retryable.
    pub async fn run_batch(
        &self,
        stop: &tokio_util::sync::CancellationToken,
    ) -> Result<Estimate, DispatchError> {
        let mut sweep: Option<Sweep<'_, '_>> = None;
        for round in 0..12 {
            if round != 0 {
                tokio::select! {
                    _=stop.cancelled()=>return Err(TierError::Stale.into()),
                    _=tokio::time::sleep(Duration::from_secs(2))=>()
                }
            }
            if stop.is_cancelled() {
                return Err(TierError::Stale.into());
            }
            let mut pass = match sweep.take() {
                Some(previous) if self.port.sample(TierTarget::Volume)? == previous.volume => {
                    previous
                }
                previous => {
                    drop(previous);
                    self.start_sweep()?
                }
            };
            let report = loop {
                if stop.is_cancelled() {
                    return Err(TierError::Stale.into());
                }
                if let Some(report) = pass.tick().await? {
                    break report;
                }
                tokio::task::yield_now().await;
            };
            if pass.carry {
                sweep = Some(pass)
            }
            let current = self.port.sample(TierTarget::Volume)?;
            if current.pending().is_none() && current.cut() == report.cut {
                self.port.validate(&current, self.token)?;
                return Ok(report);
            }
        }
        Err(DispatchError::BatchPending)
    }

    /// One serialized background cycle. Requires a dedicated blocking worker,
    /// exclusive provider control since bootstrap and a current controller claim.
    /// Never run two cycles concurrently using the same lease. No partial totals.
    pub async fn cycle(&self) -> Result<Estimate, DispatchError> {
        let mut sweep = self.start_sweep()?;
        loop {
            match sweep.advance().await? {
                ControlFlow::Break(report) => return Ok(report),
                ControlFlow::Continue(next) => sweep = next,
            }
            tokio::task::yield_now().await;
        }
    }

    /// Open one cut. A caller with other work can advance one page per turn.
    pub fn start_sweep(&self) -> Result<Sweep<'_, 's>, DispatchError> {
        let volume = self.port.sample(TierTarget::Volume)?;
        if volume.hot_quota().is_none() && volume.rustfs_tag().is_none() {
            return Err(TierError::Unsupported.into());
        }
        let tier = self
            .capabilities
            .rustfs
            .as_ref()
            .filter(|r| r.restore)
            .ok_or(TierError::Unsupported)?;
        if volume.volume_uuid() != self.store.volume_uuid()
            || volume.mapping() != Some(tier.tier.as_str())
        {
            return Err(TierError::Stale.into());
        }
        let index = self.port.start_index(&volume, self.token)?;
        let scope = self
            .store
            .tier_provider(self.capabilities.clone())?
            .recovery_binding(self.store.data_prefix())?;
        let samples = index.observations(scope)?;
        let result = Estimate {
            cut: volume.cut(),
            observed: SystemTime::now(),
            keys: 0,
            reused: 0,
            hot: 0,
            pending: 0,
            unknown: 0,
            remote: 0,
            restored: 0,
            expiry: None,
            requested_hot: 0,
            requested_cold: 0,
            demand_unavailable: false,
            constrained: false,
            decision: Decision::Refresh,
        };
        Ok(Sweep {
            worker: self,
            index,
            volume,
            result,
            ready: false,
            samples,
            deadline: None,
            smallest: u64::MAX,
            resume: None,
            protect: None,
            late: None,
            in_journal: false,
            carry: false,
            deferred_check: false,
            settled: Vec::new(),
            #[cfg(feature = "shared-demand")]
            demand: None,
            #[cfg(feature = "shared-demand")]
            manual: None,
        })
    }
}

impl Sweep<'_, '_> {
    /// Progress only. The partial byte totals cannot authorize a selection.
    pub fn observed_keys(&self) -> usize {
        self.result.keys
    }
    /// Consume the cursor so that errors, timeouts or cancellation cannot skip
    /// a key. No partial totals escape. Only the final step can mutate.
    pub async fn advance(mut self) -> Result<ControlFlow<Estimate, Self>, DispatchError> {
        Ok(match self.tick().await? {
            Some(report) => ControlFlow::Break(report),
            None => ControlFlow::Continue(self),
        })
    }

    async fn collect_page(&mut self) -> Result<bool, DispatchError> {
        if !self.ready {
            self.ready = self.worker.port.index_page(&mut self.index)?;
            self.volume = self.index.snapshot().clone();
            self.result.cut = self.volume.cut();
            return Ok(false);
        }
        Ok(std::mem::take(&mut self.carry)
            || tokio::time::timeout(AGE, self.observe_page())
                .await
                .map_err(|_| TierError::Stale)??)
    }

    async fn tick(&mut self) -> Result<Option<Estimate>, DispatchError> {
        if self.collect_page().await? {
            let deadline = self
                .deadline
                .map_or_else(|| Instant::now() + AGE, |d| d.min(Instant::now() + AGE));
            let remaining = deadline
                .checked_duration_since(Instant::now())
                .ok_or(TierError::Stale)?;
            let result = tokio::time::timeout(remaining, self.finish(deadline))
                .await
                .map_err(|_| TierError::Stale)??;
            Ok(Some(result))
        } else {
            Ok(None)
        }
    }

    async fn observe_page(&mut self) -> Result<bool, DispatchError> {
        let worker = self.worker;
        worker.port.check_coordinator()?;
        let current = worker.port.sample(TierTarget::Volume)?;
        let provider = worker.store.tier_provider(worker.capabilities.clone())?;
        let mut remaining = 32usize;
        if current != self.volume {
            // The original disk graph remains fixed. New IDs can sort behind
            // its cursor. Reserve them separately and never rank them here.
            let additions = worker.port.publication_tail(&mut self.index, &current)?;
            remaining = remaining
                .checked_sub(additions.len())
                .ok_or(TierError::Stale)?;
            for id in additions {
                let (len, _, _) = provider.inventory_head(id).await?;
                self.result.unknown = add(self.result.unknown, len)?;
                self.result.keys += 1;
            }
            worker.port.validate(&current, worker.token)?;
            self.result.cut = current.cut();
            self.volume = current;
        }
        worker.port.validate(&self.volume, worker.token)?;
        let pending = self.volume.pending();
        let result = &mut self.result;
        let mut recorded = Vec::new();
        let mut ranking = Vec::with_capacity(32);
        let mut end = false;
        for _ in 0..remaining {
            let Some(key) = self.index.next_key()? else {
                end = true;
                break;
            };
            result.keys += 1;
            let id = key.object;

            let preference = if self.volume.rustfs_tag().is_some()
                && let Some(ino) = key.owner
            {
                worker.port.preference(ino)?
            } else {
                None
            };
            let cold = matches!(preference.as_ref(),Some(studiofs_meta::tier::TierChoice::Cold(name)) if self.volume.mapping()==Some(name.as_str()));
            result.requested_cold += u64::from(cold);
            result.requested_hot += u64::from(matches!(
                preference,
                Some(studiofs_meta::tier::TierChoice::Hot)
            ));
            let receipt = key.receipt.as_ref();
            // Outstanding work takes priority over checking other archived
            // keys. A full pass must revisit any such deferred checks.
            self.deferred_check |= pending.is_some() && receipt.is_some();
            let outstanding = pending.filter(|p| p.object == id);
            let cached = self.samples.get(id)?.filter(|r| {
                outstanding.is_none() && reusable(r, id, result.cut, receipt, SystemTime::now())
            });
            let (len, identity, seen) = if let Some(row) = cached {
                result.reused += 1;
                (
                    row.len.get(),
                    row.binding,
                    Observation {
                        at: row.at,
                        placement: if row.selection.is_some() {
                            Placement::Transitioned
                        } else {
                            Placement::Standard
                        },
                        restore: RestoreState::Absent,
                        selected: Err(studiofs_data::store::tier::TierError::Unknown),
                    },
                )
            } else {
                let (len, identity, seen) = provider.inventory_head(id).await?;
                if outstanding.is_none()
                    && seen.restore == RestoreState::Absent
                    && matches!(
                        (receipt.map(|r| r.operation), &seen.placement),
                        (None, Placement::Standard)
                            | (Some(TierOperation::Select), Placement::Transitioned)
                    )
                {
                    recorded.push(TierObservation {
                        object: id,
                        cut: result.cut,
                        binding: identity,
                        len: len.try_into().map_err(|_| TierError::Unsupported)?,
                        selection: receipt.map(|r| r.id),
                        at: seen.at,
                    });
                }
                (len, identity, seen)
            };
            result.observed = result.observed.min(seen.at);
            for item in receipt.into_iter().chain(outstanding) {
                if item.binding != identity || item.encoded_len.get() != len {
                    return Err(TierError::Stale.into());
                }
            }
            let binding = if receipt.is_some() || outstanding.is_some() {
                key.owner
                    .map(|ino| worker.port.binding(ino))
                    .transpose()?
                    .flatten()
            } else {
                None
            };
            let now = SystemTime::now();
            if let Some(item) = outstanding {
                let owner =
                    binding.filter(|t| matches!(t,TierTarget::Entry{ino,..} if *ino==item.ino));
                self.resume = Some((
                    owner,
                    seen.placement == Placement::Standard && seen.restore == RestoreState::Absent,
                ));
                self.in_journal = receipt.is_some();
                result.pending = add(result.pending, len)?;
                continue;
            }
            if let Some(item) = receipt.filter(|r| r.operation == TierOperation::Protect) {
                result.pending = add(result.pending, len)?;
                if seen.placement == Placement::Transitioned
                    && seen.restore == RestoreState::Absent
                    && self.late.is_none()
                {
                    self.late = Some(item.clone());
                }
                continue;
            }
            let history = match receipt.map(|r| r.operation) {
                Some(TierOperation::Restore | TierOperation::Recall { .. }) => History::Restored,
                Some(TierOperation::Select) if seen.placement == Placement::Transitioned => {
                    History::Settled
                }
                None if seen.placement == Placement::Standard => History::Settled,
                _ => History::PendingOrUnknown,
            };
            let service = budget::service(&seen, history, now, HORIZON);
            if service == Service::Hot
                && let RestoreState::Temporary(until) = seen.restore
            {
                result.restored += 1;
                result.expiry = Some(result.expiry.map_or(until, |v| v.min(until)));
                let left = until.duration_since(now).map_err(|_| TierError::Stale)?;
                if let Some(end) = Instant::now().checked_add(left) {
                    self.deadline = Some(self.deadline.map_or(end, |d| d.min(end)));
                }
            }
            // A parked recall is still fully charged, including after a
            // crash before the POST. Seeing the old deadline proves no renewal.
            let unconfirmed=receipt.is_some_and(|r|matches!(r.operation,TierOperation::Recall{previous,..}
                if !matches!(seen.restore,RestoreState::Temporary(until) if until.duration_since(SystemTime::UNIX_EPOCH).is_ok_and(|age|age.as_secs()>previous))));
            match service {
                _ if unconfirmed => result.pending = add(result.pending, len)?,
                Service::Hot => result.hot = add(result.hot, len)?,
                Service::Unresolved => result.unknown = add(result.unknown, len)?,
                Service::Remote => result.remote = add(result.remote, len)?,
            }
            if let Some(r) = receipt {
                #[cfg(feature = "shared-demand")]
                if !unconfirmed
                    && self.manual.is_none()
                    && pending.is_none()
                    && service == Service::Hot
                    && !r.operation.selected()
                    && matches!(seen.restore,RestoreState::Temporary(until) if recall::due(until,now))
                    && let Some(t @ TierTarget::Entry { ino, .. }) = binding.as_ref()
                    && *ino == r.ino
                    && worker.port.sample(t.clone())?.choice()
                        == Some(&studiofs_meta::tier::TierChoice::Hot)
                {
                    self.manual = Some(r.clone());
                }
                if r.operation.selected() && pending.is_none() && self.protect.is_none() {
                    let eligible = if let Some(t @ TierTarget::Entry { ino, .. }) = binding.as_ref()
                        && *ino == r.ino
                    {
                        match worker.port.sample(t.clone()) {
                            Ok(owner)
                                if owner.published_epoch() == Some(r.epoch)
                                    && owner.revision() == r.policy_revision =>
                            {
                                match worker.port.qualify(&owner, worker.token, id) {
                                    Ok(()) => true,
                                    Err(TierError::Protected) => false,
                                    Err(e) => return Err(e.into()),
                                }
                            }
                            Ok(_) | Err(TierError::Stale) => false,
                            Err(e) => return Err(e.into()),
                        }
                    } else {
                        false
                    };
                    if !eligible {
                        self.protect = Some(r.clone())
                    }
                }
            } else if service == Service::Hot
                && len <= MAX_PAYLOAD
                && let Some(ino) = key.owner
                && let Some(mtime) = worker.port.base_mtime(ino)?
            {
                self.smallest = self.smallest.min(len);
                ranking.push((cold, mtime, id, ino, len));
            }
        }
        self.samples.record(&recorded)?;
        self.samples.retire(&self.index)?;
        self.index.rank(&ranking)?;
        Ok(end && worker.port.sample(TierTarget::Volume)? == self.volume)
    }

    async fn finish(&mut self, deadline: Instant) -> Result<Estimate, DispatchError> {
        let worker = self.worker;
        let volume = self.volume.clone();
        let mut result = self.result.clone();
        let pending_only = self.deadline.is_none() && !self.deferred_check && result.unknown == 0;
        worker.port.validate(&volume, worker.token)?;
        let observed = result.observed;
        // Without a target only explicit policy applies. There is no
        // discretionary drain or demand allowance, even during retries.
        let automatic = volume.hot_quota().is_some();
        let target = volume.hot_quota().map_or(u64::MAX, |n| n.get());
        let pending = volume.pending();
        let age = observed.elapsed().map_err(|_| TierError::Stale)?;
        let deadline =
            deadline.min(Instant::now() + HORIZON.checked_sub(age).ok_or(TierError::Stale)?);
        if age >= HORIZON || Instant::now() >= deadline {
            return Err(TierError::Stale.into());
        }
        let hot = result.hot;
        let reserved = add(result.unknown, result.pending)?;
        result.decision = if automatic {
            budget::decide(target, hot, reserved, age, HORIZON, volume.draining())
        } else {
            Decision::Hold
        };
        let guard = |original| {
            Some(DispatchEvidence {
                volume: &volume,
                deadline,
                original,
            })
        };
        if let Some(item) = pending {
            let (owner, standard) = self.resume.clone().ok_or(TierError::Stale)?;
            let len = item.encoded_len.get();
            if len > MAX_PAYLOAD {
                return Err(TierError::Unsupported.into());
            }
            // For a retry only, ask whether this very same still-standard
            // object would fit. Never spend its reservation on another key.
            let allowance = match item.operation {
                TierOperation::Select
                    if standard
                        && owner.as_ref().is_some_and(|t| {
                            worker
                                .port
                                .sample(t.clone())
                                .is_ok_and(|s| s.cold_requested())
                        })
                        && reserved - len <= target / 10 =>
                {
                    Decision::Drain(len)
                }
                TierOperation::Select if standard && automatic => budget::decide(
                    target,
                    add(hot, len)?,
                    reserved - len,
                    age,
                    HORIZON,
                    volume.draining(),
                ),
                TierOperation::Protect
                    if reserved - len <= target / 10
                        && add(hot, reserved)? <= target.saturating_add(target / 10) =>
                {
                    Decision::RecallRoom(len)
                }
                _ => Decision::Hold,
            };
            let progress = worker
                .step_at(owner, item.object, allowance, guard(None))
                .await?;
            let terminal = matches!(progress, Progress::Transitioned | Progress::Temporary(_));
            let draining = self.smallest <= hot.saturating_sub(target - target / 20);
            let park = matches!(progress, Progress::Withdrawn | Progress::NeedsRecall)
                || (progress == Progress::Pending
                    && matches!(item.operation, TierOperation::Recall { .. }));
            if park || (terminal && (self.in_journal || volume.receipts().len() >= 32)) {
                // Write ahead of release. The volume slot wins during a crash
                // between these two conditional publications.
                worker
                    .port
                    .compare_and_set(&volume, TierChange::Journal(worker.token, item.id))?;
                let next = worker.port.sample(TierTarget::Volume)?;
                if next.pending() != Some(item) || !same_inventory(volume.cut(), next.cut(), true) {
                    return Err(TierError::Stale.into());
                }
                worker
                    .port
                    .compare_and_set(&next, TierChange::Retire(worker.token, item.id, draining))?;
            } else if terminal {
                worker.port.compare_and_set(
                    &volume,
                    TierChange::Settle(worker.token, item.id, draining),
                )?;
            }
            // A completed transition is counted exactly once, after the
            // durable settlement. No tag acknowledgement earns any credit.
            if pending_only && item.operation == TierOperation::Select && result.pending == len {
                if progress == Progress::Transitioned {
                    let events = if self.in_journal || volume.receipts().len() >= 32 {
                        2
                    } else {
                        1
                    };
                    let next = worker.port.sample(TierTarget::Volume)?;
                    if volume.cut().checked_add(events) == Some(next.cut())
                        && next.pending().is_none()
                    {
                        worker.port.validate(&next, worker.token)?;
                        self.result.pending = 0;
                        self.result.remote = add(result.remote, len)?;
                        self.settled.push(item.object);
                        self.resume = None;
                        self.retain(next);
                    }
                } else if progress == Progress::Pending
                    && worker.port.sample(TierTarget::Volume)? == volume
                {
                    self.carry = true;
                }
            }
        } else if let Some(item) = self.protect.take() {
            result.constrained = matches!(result.decision, Decision::Drain(_));
            let change = if volume.receipts().contains(&item) {
                TierChange::Reprotect(worker.token, item.id)
            } else {
                TierChange::Resume(worker.token, Box::new(item))
            };
            worker.port.compare_and_set(&volume, change)?;
        } else if let Some(item) = self.late.take()
            && reserved - item.encoded_len.get() <= target / 10
            && add(hot, reserved)? <= target.saturating_add(target / 10)
        {
            worker
                .port
                .compare_and_set(&volume, TierChange::Resume(worker.token, Box::new(item)))?;
        } else if !matches!(result.decision, Decision::Refresh)
            && (result.requested_cold != 0 || matches!(result.decision, Decision::Drain(_)))
        {
            let room = match result.decision {
                Decision::Drain(n) if !result.demand_unavailable => n,
                _ => 0,
            };
            result.constrained = room > 0;
            let mut candidate = None;
            self.index.ranked(|manual, id, ino, len| {
                if !manual && room == 0 {
                    return Ok(false);
                }
                if Instant::now() >= deadline {
                    return Err(TierError::Stale);
                }
                #[cfg(feature = "shared-demand")]
                if !manual && self.demand.as_ref().is_some_and(|d| d.active(id, ino)) {
                    return Ok(true);
                }
                if (!manual && len > room) || self.settled.contains(&id) {
                    return Ok(true);
                }
                let Some(t) = worker.port.binding(ino)? else {
                    return Ok(true);
                };
                let owner = match worker.port.sample(t.clone()) {
                    Ok(owner) => owner,
                    Err(TierError::Stale | TierError::Unsupported) => return Ok(true),
                    Err(e) => return Err(e),
                };
                match worker.port.qualify(&owner, worker.token, id) {
                    Ok(()) => {
                        if manual != owner.cold_requested() {
                            return Ok(true);
                        }
                        candidate = Some((t, id, if manual { len } else { room }));
                        Ok(false)
                    }
                    Err(TierError::Protected | TierError::Unsupported) => Ok(true),
                    Err(e) => Err(e),
                }
            })?;
            if let Some((t, id, room)) = candidate {
                let original = self.samples.get(id)?.ok_or(TierError::Stale)?;
                worker
                    .step_at(
                        Some(t.clone()),
                        id,
                        Decision::Drain(room),
                        guard(Some(&original)),
                    )
                    .await?;
                result.constrained = false;
                if pending_only && result.pending == 0 {
                    let next = worker.port.sample(TierTarget::Volume)?;
                    if same_inventory(volume.cut(), next.cut(), true)
                        && next.pending().is_some_and(|p| {
                            p.operation == TierOperation::Select
                                && p.object == id
                                && p.binding == original.binding
                                && p.encoded_len == original.len
                        })
                    {
                        worker.port.validate(&next, worker.token)?;
                        self.result.hot = hot
                            .checked_sub(original.len.get())
                            .ok_or(TierError::Stale)?;
                        self.result.pending = original.len.get();
                        self.resume = Some((Some(t), true));
                        self.retain(next);
                    }
                }
            }
        }
        #[cfg(feature = "shared-demand")]
        if (self.demand.is_some() || (self.manual.is_some() && volume.rustfs_tag().is_some()))
            && matches!(result.decision, Decision::Hold | Decision::RecallRoom(_))
            && add(hot, reserved)? <= target
            && worker.port.sample(TierTarget::Volume)? == volume
        {
            self.recall(result.decision.clone(), deadline).await?;
        }
        Ok(result)
    }
    // Retained only within the twelve-turn batch. Never persisted as a grant.
    fn retain(&mut self, next: TierSnapshot) {
        self.volume = next;
        self.result.cut = self.volume.cut();
        self.carry = true;
    }
}

fn reusable(
    row: &TierObservation,
    id: u64,
    cut: u64,
    receipt: Option<&TierIntent>,
    now: SystemTime,
) -> bool {
    row.object == id
        && row.cut <= cut
        && now
            .duration_since(row.at)
            .is_ok_and(|age| age < HORIZON / 2)
        && match (row.selection, receipt) {
            (None, None) => true,
            (Some(selected), Some(item)) => {
                item.operation == TierOperation::Select
                    && item.object == id
                    && selected == item.id
                    && item.binding == row.binding
                    && item.encoded_len == row.len
            }
            _ => false,
        }
}

fn add(a: u64, b: u64) -> Result<u64, TierError> {
    a.checked_add(b).ok_or(TierError::Unsupported)
}

// A worker may publish its own single control event while keeping evidence.
pub(super) fn same_inventory(sample: u64, current: u64, own_event: bool) -> bool {
    sample.checked_add(u64::from(own_event)) == Some(current)
}

#[cfg(feature = "shared-demand")]
#[path = "recall.rs"]
mod recall;

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn observations_never_renew_or_cross_intent_and_clock_boundaries() {
        let at = SystemTime::UNIX_EPOCH + HORIZON;
        let now = at + Duration::from_secs(300);
        let mut row = TierObservation {
            object: 7,
            cut: 9,
            at,
            selection: None,
            len: std::num::NonZeroU64::MIN,
            binding: [5; 32],
        };
        assert!(reusable(&row, 7, 12, None, now));
        assert!(!reusable(&row, 7, 8, None, now));
        assert!(!reusable(&row, 8, 12, None, now));
        assert!(!reusable(&row, 7, 12, None, at - Duration::from_secs(1)));
        assert!(!reusable(&row, 7, 12, None, at + HORIZON / 2));
        let mut r = TierIntent {
            id: [1; 16],
            ino: 2,
            object: 7,
            head: 5,
            epoch: 1,
            policy_revision: 1,
            encoded_len: row.len,
            digest: [2; 32],
            binding: row.binding,
            operation: TierOperation::Select,
        };
        assert!(!reusable(&row, 7, 12, Some(&r), now));
        row.selection = Some(r.id);
        assert!(!reusable(&row, 7, 12, None, now));
        assert!(reusable(&row, 7, 12, Some(&r), now));
        r.operation = TierOperation::Restore;
        assert!(!reusable(&row, 7, 12, Some(&r), now));
        r.operation = TierOperation::Select;
        r.id = [3; 16];
        assert!(!reusable(&row, 7, 12, Some(&r), now));
        r.id = [1; 16];
        r.object = 8;
        assert!(!reusable(&row, 7, 12, Some(&r), now));
    }

    #[test]
    fn only_the_workers_own_single_event_can_advance_an_inventory() {
        assert!(same_inventory(12, 12, false));
        assert!(same_inventory(12, 13, true));
        assert!(!same_inventory(12, 13, false));
        assert!(!same_inventory(12, 14, true));
        assert!(!same_inventory(u64::MAX, 0, true));
    }
}
