//! Match a remote self batch against the earliest eligible local prefix.
use super::*;

impl RemoteApplyCoordinator<'_> {
    pub(crate) fn matching_local_prefix(
        local_events: &[MetaEvent],
        batch_events: &[MetaEvent],
        execution: Option<&RemoteReplayExecution<'_>>,
    ) -> MetaResult<Option<usize>> {
        Self::matching_local_prefix_omitting(
            local_events,
            batch_events,
            &BTreeSet::new(),
            execution,
        )
    }

    /// `lost` holds local indices proven to have lost their shared outcome
    /// (see `retained::lost_terminal_records_in_txn`). No successful self batch
    /// can carry them, so they are never visible and never compared.
    pub(crate) fn matching_local_prefix_omitting(
        local_events: &[MetaEvent],
        batch_events: &[MetaEvent],
        lost: &BTreeSet<usize>,
        execution: Option<&RemoteReplayExecution<'_>>,
    ) -> MetaResult<Option<usize>> {
        if batch_events.is_empty() || local_events.len() < batch_events.len() {
            return Ok(None);
        }
        let mut states = HashMap::new();
        let mut hidden = HashSet::new();
        let mut dependencies: HashMap<Ino, Vec<usize>> = HashMap::new();
        let mut visible = BTreeSet::new();
        for (index, event) in local_events.iter().enumerate() {
            if let Some(execution) = execution {
                execution.check()?;
            }
            let dependent_ino = match event {
                MetaEvent::SetAttr { attr } => Some(attr.ino),
                MetaEvent::RemoveAttr { ino } => Some(*ino),
                MetaEvent::AddEntry { entry, .. } if entry.kind == FileType::RegularFile => {
                    Some(entry.ino)
                }
                MetaEvent::RenameEntry { entry, .. } if entry.kind == FileType::RegularFile => {
                    Some(entry.ino)
                }
                _ => None,
            };
            if let Some(ino) = dependent_ino {
                dependencies.entry(ino).or_default().push(index);
            }
            let parent_index = match (index.checked_sub(1), event) {
                (Some(previous), MetaEvent::AddEntry { parent, entry, .. })
                    if entry.kind == FileType::RegularFile =>
                {
                    let updates_parent = matches!(
                        &local_events[previous],
                        MetaEvent::SetAttr { attr } if attr.ino == *parent
                    );
                    if updates_parent {
                        dependencies.entry(entry.ino).or_default().push(previous);
                        Some(previous)
                    } else {
                        None
                    }
                }
                // A rename's draft status comes from the SetAttr that follows it.
                (Some(previous), MetaEvent::SetAttr { attr })
                    if matches!(
                        &local_events[previous],
                        MetaEvent::RenameEntry { entry, .. } if entry.ino == attr.ino
                    ) =>
                {
                    Some(previous)
                }
                _ => None,
            };
            let changed_ino = Self::observe_local_projection_event(&mut states, &mut hidden, event);
            let prefix = &local_events[..=index];
            // A lost record is never a dependent, so skipping it here is enough.
            let mut changed = !lost.contains(&index)
                && Self::update_prefix_event_visibility(prefix, index, &hidden, &mut visible);
            if let Some(previous) = parent_index {
                changed |=
                    Self::update_prefix_event_visibility(prefix, previous, &hidden, &mut visible);
            }
            // Each monotonic context fact arrives once, so an inode's hidden
            // state flips at most four times; old prefixes are never reprojected.
            if let Some(indices) = changed_ino.and_then(|ino| dependencies.get(&ino)) {
                for &dependent in indices {
                    // The current event was already checked above.
                    if dependent == index {
                        continue;
                    }
                    if let Some(execution) = execution {
                        execution.check()?;
                    }
                    changed |= Self::update_prefix_event_visibility(
                        prefix,
                        dependent,
                        &hidden,
                        &mut visible,
                    );
                }
            }
            if !changed || visible.len() != batch_events.len() {
                continue;
            }
            // ponytail: exact comparisons are bounded by the producer's response
            // byte cap; use a sequence index if that cap stops being practical.
            let mut matches = true;
            for (&source_index, remote_event) in visible.iter().zip(batch_events) {
                if let Some(execution) = execution {
                    execution.check()?;
                }
                #[cfg(test)]
                LOCAL_PROJECTION_WORK.with(|work| work.set(work.get() + 1));
                if !Self::project_remote_event(&local_events[source_index])
                    .as_deref()
                    .is_some_and(|projected| {
                        Self::events_match_for_self_ack(projected, remote_event)
                    })
                {
                    matches = false;
                    break;
                }
            }
            if matches {
                return Ok(Some(index + 1));
            }
        }
        Ok(None)
    }

    fn events_match_for_self_ack(local_event: &MetaEvent, remote_event: &MetaEvent) -> bool {
        if local_event == remote_event {
            return true;
        }
        matches!(
            (local_event.base_slices(), remote_event.base_slices()),
            (Some(local), Some(remote)) if local == remote
        )
    }

    fn update_prefix_event_visibility(
        events: &[MetaEvent],
        index: usize,
        hidden: &HashSet<Ino>,
        visible: &mut BTreeSet<usize>,
    ) -> bool {
        if !Self::remote_event_is_projectable(&events[index]) {
            return false;
        }
        #[cfg(test)]
        LOCAL_PROJECTION_TREE_WORK.with(|work| work.set(work.get() + 1));
        if Self::local_event_is_contextually_visible(events, index, hidden) {
            visible.insert(index)
        } else {
            visible.remove(&index)
        }
    }
}
