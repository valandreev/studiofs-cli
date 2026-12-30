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

// Store only the earliest preceding transition for each slot. Matching
// walks path components and never scans all jobs for each ordinary key.
pub(super) struct Barriers(std::collections::HashMap<String, usize>);

fn folded(path: &str) -> String {
    use unicode_normalization::UnicodeNormalization;
    let mut result = String::with_capacity(path.len());
    for part in path.split('\\').skip(1) {
        result.push('\\');
        let part = part.trim_end_matches([' ', '.']);
        if part.is_ascii() {
            result.extend(part.chars().map(|c| c.to_ascii_lowercase()));
        } else {
            result.push_str(&part.nfc().collect::<String>().to_lowercase());
        }
    }
    result
}

impl Barriers {
    pub(super) fn new(slots: Vec<(usize, String)>) -> Self {
        let mut first = std::collections::HashMap::new();
        for (offset, path) in slots {
            first.entry(folded(&path)).or_insert(offset);
        }
        Self(first)
    }

    pub(super) fn allows(&self, index: usize, path: &str) -> bool {
        let path = folded(path);
        let mut prefix = path.as_str();
        while !prefix.is_empty() {
            if self.0.get(prefix).is_some_and(|offset| *offset <= index) {
                return false;
            }
            let Some((parent, _)) = prefix.rsplit_once('\\') else {
                break;
            };
            prefix = parent;
        }
        true
    }
}

#[derive(Debug)]
struct Job<T> {
    since: Instant,
    // Number of ordinary targets between this transition and its predecessor.
    ahead: usize,
    cursor: T,
    started: bool,
}

#[derive(Debug)]
pub(super) struct Pending<T> {
    jobs: VecDeque<Job<T>>,
    // Sum of the remaining ordinary prefixes. Enqueuing an ordinary
    // notification requires no sequence numbers or extra allocations.
    covered: usize,
    in_flight: bool,
    recovery_left: usize,
}

impl<T> Default for Pending<T> {
    fn default() -> Self {
        Self {
            jobs: VecDeque::new(),
            covered: 0,
            in_flight: false,
            recovery_left: 0,
        }
    }
}

impl<T: Clone> Pending<T> {
    pub(super) fn push(
        &mut self,
        item: T,
        ordinary: usize,
        limit: usize,
        same: impl FnOnce(&T, &T) -> bool,
    ) -> bool {
        let ahead = ordinary - self.covered;
        if ahead == 0
            && let Some(old) = self.jobs.back_mut()
            && !old.started
            && same(&old.cursor, &item)
        {
            old.cursor = item;
            return true;
        }
        if self.jobs.len() >= limit {
            return false;
        }
        self.jobs.push_back(Job {
            since: Instant::now(),
            ahead,
            cursor: item,
            started: false,
        });
        self.covered = ordinary;
        true
    }

    pub(super) fn since(&self) -> Option<Instant> {
        self.jobs.front().map(|job| job.since)
    }

    // New refreshes after the end of the redb sweep do not extend that sweep.
    pub(super) fn mark_recovery(&mut self) {
        self.recovery_left = self.jobs.len();
    }

    pub(super) fn recovering(&self) -> bool {
        self.recovery_left != 0
    }

    // Drain only the ordinary prefix that was already present at enqueue.
    // Later ordinary paths must be checked against the active cursor.
    pub(super) fn begin(&mut self, ordinary: usize) -> (usize, Option<T>) {
        if self.in_flight {
            return (0, None);
        }
        let Some(current) = self.jobs.front_mut() else {
            return (ordinary, None);
        };
        self.in_flight = true;
        current.started = true;
        let count = std::mem::take(&mut current.ahead);
        self.covered -= count;
        (count, Some(current.cursor.clone()))
    }

    // Ordinary work may fill the remaining slots up to the next transition.
    pub(super) fn following(&self, available: usize) -> usize {
        self.jobs
            .get(1)
            .map_or(available, |job| job.ahead.min(available))
    }

    pub(super) fn took_following(&mut self, count: usize) {
        if let Some(job) = self.jobs.get_mut(1) {
            job.ahead -= count;
            self.covered -= count;
        }
    }

    // Snapshot only transitions preceding at least one candidate. Offsets
    // are stable during path resolution because producers append at the tail.
    pub(super) fn slots(
        &self,
        available: usize,
        path: impl Fn(&T) -> String,
    ) -> Vec<(usize, String)> {
        let mut slots = Vec::new();
        let mut offset = 0;
        for job in &self.jobs {
            offset += job.ahead;
            if offset >= available {
                break;
            }
            slots.push((offset, path(&job.cursor)));
        }
        slots
    }

    // Each bit represents one ordinary key in FIFO order. The caller has
    // already resolved paths outside the queue lock. Keep conflicting keys
    // in their original interval until the last page of its predecessor.
    pub(super) fn choose(
        &mut self,
        outside: &mut [bool],
        more: bool,
        same: impl Fn(&T, &T) -> bool,
    ) {
        let limit = outside.len();
        let first = self.following(limit);
        if !more {
            outside[..first].fill(true);
        }
        self.took_following(outside[..first].iter().filter(|take| **take).count());
        let mut offset = first;
        for job in self.jobs.iter_mut().skip(2) {
            if offset >= limit {
                break;
            }
            let end = (offset + job.ahead).min(limit);
            let count = outside[offset..end].iter().filter(|take| **take).count();
            job.ahead -= count;
            self.covered -= count;
            offset = end;
        }
        // Removing the unrelated intervals can make two waiting refreshes
        // adjacent. Keep the newest index, the original age and its barrier.
        // Never replace the started cursor at the front.
        while self.jobs.len() >= 3
            && self.jobs[2].ahead == 0
            && same(&self.jobs[1].cursor, &self.jobs[2].cursor)
        {
            let Some(old) = self.jobs.remove(1) else {
                break;
            };
            self.jobs[1].ahead = old.ahead;
            self.jobs[1].since = old.since;
            if self.recovery_left > 2 {
                self.recovery_left -= 1;
            }
        }
    }

    pub(super) fn finish(&mut self, published: bool, next: Option<T>) {
        self.in_flight = false;
        if !published {
            // The caller retains any declined ordinary prefix separately.
            return;
        }
        if let Some(next) = next {
            if let Some(current) = self.jobs.front_mut() {
                current.cursor = next;
            }
        } else {
            self.jobs.pop_front();
            self.recovery_left = self.recovery_left.saturating_sub(1);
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
        assert!(pending.push(1, 0, 2, same));
        let original = pending.since().unwrap();
        assert_eq!(pending.begin(0).1, Some(1));
        assert!(pending.push(2, 0, 2, same));
        assert!(pending.push(2, 0, 2, same));
        assert!(!pending.push(3, 0, 2, same));
        assert_eq!(pending.begin(0).1, None);
        pending.finish(false, None);
        assert_eq!(pending.since(), Some(original));
        assert_eq!(pending.begin(0).1, Some(1));
        pending.finish(true, Some(10));
        assert_eq!(pending.begin(0).1, Some(10));
        pending.finish(true, None);
        assert_eq!(pending.begin(0).1, Some(2));
        pending.finish(true, None);
        assert_eq!(pending.since(), None);
    }

    #[test]
    fn byos_refresh_cannot_restart_a_started_page() {
        let mut pending = Pending::default();
        let mut seen = std::collections::BTreeSet::new();
        for tick in 0..12 {
            assert!(pending.push(0usize, 0, 2, |_, _| true));
            if tick == 0 {
                pending.mark_recovery();
            }
            let (_, start) = pending.begin(0);
            let start = start.unwrap();
            let end = (start + 256).min(604);
            seen.extend(start..end);
            pending.finish(true, (end < 604).then_some(end));
            assert!(pending.jobs.len() <= 2);
            if tick == 2 {
                assert_eq!(seen.len(), 604);
                assert!(!pending.recovering());
            }
        }
        assert_eq!(seen.len(), 604);
    }

    #[test]
    fn byos_decline_preserves_the_ordinary_prefix_at_page_boundary() {
        let mut pending = Pending::default();
        let mut ordinary: VecDeque<_> = (0..7937).collect();
        assert!(pending.push(1, ordinary.len(), 2, |_, _| false));
        let (count, _) = pending.begin(ordinary.len());
        let rejected: Vec<_> = ordinary.drain(..count).collect();
        pending.finish(false, None);
        assert!(ordinary.is_empty());
        assert_eq!(rejected.first(), Some(&0));
        assert_eq!(rejected.last(), Some(&7936));
        assert_eq!(pending.begin(ordinary.len()), (0, Some(1)));
    }

    #[test]
    fn byos_tracked_replacement_waits_for_retired_pages_and_retries() {
        let mut pending = Pending::default();
        assert!(pending.push(1, 0, 2, |_, _| false));
        assert_eq!(pending.begin(0), (0, Some(1)));
        pending.finish(false, None);
        assert_eq!(
            pending.begin(1),
            (0, Some(1)),
            "a tracked replacement arrived during retry"
        );
        pending.finish(true, Some(2));
        assert_eq!(pending.begin(1), (0, Some(2)));
        pending.finish(true, None);
        assert_eq!(pending.begin(1), (1, None));
    }

    #[test]
    fn byos_boundaries_preserve_ordinary_intervals_and_declined_first_page() {
        let mut pending = Pending::default();
        let same = |_: &usize, _: &usize| true;
        assert!(pending.push(1, 3, 4, same));
        assert!(pending.push(2, 5, 4, same));
        assert_eq!(pending.begin(6), (3, Some(1)));
        pending.finish(false, None);
        assert!(pending.push(3, 3, 4, same));
        assert_eq!(pending.begin(3), (0, Some(1)));
        pending.finish(true, None);
        assert_eq!(pending.begin(3), (2, Some(2)));
        pending.finish(true, None);
        assert_eq!(pending.begin(1), (1, Some(3)));
        pending.finish(true, None);
        assert_eq!(pending.begin(4), (4, None));
    }

    #[test]
    fn byos_filling_a_page_never_overtakes_a_second_transition() {
        let mut pending = Pending::default();
        assert!(pending.push(1, 0, 3, |_, _| false));
        assert!(pending.push(2, 8192, 3, |_, _| false));
        assert_eq!(pending.begin(8192), (0, Some(1)));
        assert_eq!(pending.following(7936), 7936);
        pending.took_following(7936);
        assert_eq!(pending.following(8192), 256);
        pending.finish(true, None);
        assert_eq!(pending.begin(500), (256, Some(2)));
        assert_eq!(pending.following(244), 244);
    }

    #[test]
    fn byos_unrelated_ordinary_work_bypasses_blocked_descendants() {
        let mut q = Pending::default();
        let same = |a: &u32, b: &u32| a == b;
        assert!(q.push(1, 0, 8192, same));
        let mut blocked = 0;
        for _ in 0..200 {
            assert_eq!(q.begin(blocked), (0, Some(1)));
            let mut batch = vec![true; 102];
            batch[..2].fill(false);
            q.choose(&mut batch, true, same);
            assert!(!batch[0] && !batch[1]);
            assert_eq!(batch.iter().filter(|x| **x).count(), 100);
            blocked = 2;
            q.finish(true, Some(1));
        }
        assert!(q.push(2, blocked, 8192, same));
        assert_eq!(q.begin(blocked), (0, Some(1)));
        let slots = Barriers::new(q.slots(3, |id| format!("\\slot{id}")));
        let mut batch = [
            slots.allows(0, r"\slot1"),
            slots.allows(1, r"\slot1\child"),
            slots.allows(2, r"\slot2"),
        ];
        q.choose(&mut batch, false, same);
        assert_eq!(batch, [true, true, false]);
        q.finish(true, None);
        assert_eq!(q.begin(1), (0, Some(2)));
    }

    #[test]
    fn byos_alternating_ordinary_and_refresh_drain_without_backlog() {
        let mut q = Pending::default();
        let same = |_: &usize, _: &usize| true;
        let mut ordinary = 0;
        let mut delivered = 0;
        for tick in 0..300 {
            ordinary += 1;
            assert!(q.push(0, ordinary, 8192, same));
            let (before, cursor) = q.begin(ordinary);
            ordinary -= before;
            let page = cursor.unwrap();
            let mut batch = vec![true; ordinary];
            q.choose(&mut batch, page < 2, same);
            let n = batch.iter().filter(|x| **x).count();
            ordinary -= n;
            delivered += before + n;
            q.finish(true, (page < 2).then_some(page + 1));
            assert_eq!(delivered, tick + 1);
            assert!(q.jobs.len() <= 2);
        }
        for _ in 0..3 {
            let Some(page) = q.begin(0).1 else { break };
            q.finish(true, (page < 2).then_some(page + 1));
        }
        assert!(q.since().is_none());
    }

    #[test]
    fn byos_slot_fences_only_same_path_and_descendants() {
        let slots = Barriers::new(vec![(0, r"\Média".into()), (0, r"\media".into())]);
        for path in [r"\MÉDIA", "\\Me\u{301}dia\\clip.mov", r"\Média\nested\file"] {
            assert!(!slots.allows(0, path));
        }
        for path in [r"\Média-local", r"\MÉDIAS\file", r"\其他", r"\"] {
            assert!(slots.allows(0, path));
        }
        assert!(slots.allows(0, r"\media2"));
    }

    #[test]
    fn byos_unrelated_work_also_passes_a_waiting_replacement() {
        let mut q = Pending::default();
        let same = |a: &usize, b: &usize| a == b;
        assert!(q.push(1, 0, 4, same));
        assert!(q.push(2, 1, 4, same));
        assert_eq!(q.begin(3), (0, Some(1)));
        let slots = Barriers::new(q.slots(3, |id| format!("\\slot{id}")));
        assert!(slots.allows(0, r"\slot2"));
        let mut batch = [
            slots.allows(0, r"\slot1"),
            slots.allows(1, r"\slot2\child"),
            slots.allows(2, r"\other"),
        ];
        q.choose(&mut batch, true, same);
        assert_eq!(batch, [false, false, true]);
        q.finish(true, None);
        assert_eq!(q.begin(2), (1, Some(2)));
    }
}
