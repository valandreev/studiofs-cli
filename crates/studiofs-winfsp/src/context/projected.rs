//! Retain a cursor per projected transition, separately from the inode queue.
//! A redb sweep cannot reconstruct names from a retired attachment.
use std::{collections::VecDeque, time::Instant};

pub(super) const FILE_SUPERSEDE_DISPOSITION: u32 = 0;
pub(super) const FILE_OVERWRITE_DISPOSITION: u32 = 4;
pub(super) const FILE_OVERWRITE_IF_DISPOSITION: u32 = 5;

// OverwriteCheck may strip access bits before the Open callback. The
// disposition alone determines whether a supersede is destructive.
pub(super) fn destructive(disposition: u32) -> bool {
    matches!(
        disposition,
        FILE_SUPERSEDE_DISPOSITION | FILE_OVERWRITE_DISPOSITION | FILE_OVERWRITE_IF_DISPOSITION
    )
}

#[derive(Debug)]
pub(super) struct Pending<T> {
    jobs: VecDeque<(Instant, T)>,
    in_flight: bool,
}

impl<T> Default for Pending<T> {
    fn default() -> Self {
        Self {
            jobs: VecDeque::new(),
            in_flight: false,
        }
    }
}

impl<T: Clone> Pending<T> {
    pub(super) fn push(
        &mut self,
        item: T,
        limit: usize,
        same: impl FnOnce(&T, &T) -> bool,
    ) -> bool {
        if self.jobs.len() > usize::from(self.in_flight)
            && let Some((_, old)) = self.jobs.back_mut()
            && same(old, &item)
        {
            *old = item;
            return true;
        }
        if self.jobs.len() >= limit {
            return false;
        }
        self.jobs.push_back((Instant::now(), item));
        true
    }

    pub(super) fn since(&self) -> Option<Instant> {
        self.jobs.front().map(|(when, _)| *when)
    }

    pub(super) fn begin(&mut self) -> Option<T> {
        if self.in_flight {
            return None;
        }
        let (_, current) = self.jobs.front()?;
        self.in_flight = true;
        Some(current.clone())
    }

    pub(super) fn finish(&mut self, published: bool, next: Option<T>) {
        self.in_flight = false;
        if !published {
            // NotifyBegin declined this batch. The front cursor still
            // points to the unsubmitted page, ahead of any reattachment.
            return;
        }
        if let Some(next) = next {
            if let Some((_, current)) = self.jobs.front_mut() {
                *current = next;
            }
        } else {
            self.jobs.pop_front();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byos_supersede_cannot_depend_on_granted_rights() {
        for disposition in [0, 4, 5] {
            assert!(destructive(disposition));
        }
        for disposition in [1, 2, 3] {
            assert!(!destructive(disposition));
        }
    }

    #[test]
    fn byos_rejected_removal_precedes_replacement_even_at_capacity() {
        let mut pending = Pending::default();
        let same = |a: &u32, b: &u32| a == b;
        assert!(pending.push(1, 2, same));
        let original = pending.since().unwrap();
        assert_eq!(pending.begin(), Some(1));
        assert!(pending.push(2, 2, same));
        assert!(pending.push(2, 2, same));
        assert!(!pending.push(3, 2, same));
        assert_eq!(pending.begin(), None);
        pending.finish(false, None);
        assert_eq!(pending.since(), Some(original));
        assert_eq!(pending.begin(), Some(1));
        pending.finish(true, Some(10));
        assert_eq!(pending.begin(), Some(10));
        pending.finish(true, None);
        assert_eq!(pending.begin(), Some(2));
        pending.finish(true, None);
        assert_eq!(pending.since(), None);
    }
}
