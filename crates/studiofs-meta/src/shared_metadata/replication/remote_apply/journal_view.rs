//! A page-local view of the pending journal. Foreign-only pages with no
//! appended events or namespace rebasing never need to decode it.
use super::*;
use std::cell::OnceCell;

pub(super) struct ReplayJournal {
    start: u64,
    end: u64,
    rows: OnceCell<(Vec<u64>, Vec<MetaEvent>)>,
}

impl ReplayJournal {
    pub(super) fn new(start: u64, end: u64) -> Self {
        Self {
            start,
            end,
            rows: OnceCell::new(),
        }
    }

    pub(super) fn invalidate(&mut self) {
        self.rows.take();
    }

    pub(super) fn range(
        &self,
        txn: &RedbWriteTransaction<'_>,
        start: u64,
        end: u64,
        execution: Option<&RemoteReplayExecution<'_>>,
    ) -> MetaResult<&[MetaEvent]> {
        if end <= start {
            return Ok(&[]);
        }
        if self.rows.get().is_none() {
            let rows = RedbMetaEngine::read_events_range_in_write_txn_with_check(
                txn,
                self.start,
                self.end,
                || execution.map_or(Ok(()), RemoteReplayExecution::check),
            )?;
            let _ = self.rows.set(rows);
        }
        let (seqs, events) = self.rows.get().expect("journal initialized above");
        // Keep actual keys so sparse or pruned ranges retain redb range semantics.
        Ok(&events
            [seqs.partition_point(|seq| *seq < start)..seqs.partition_point(|seq| *seq < end)])
    }

    pub(super) fn into_suffix(
        self,
        txn: &RedbWriteTransaction<'_>,
        start: u64,
        execution: Option<&RemoteReplayExecution<'_>>,
    ) -> MetaResult<Vec<MetaEvent>> {
        let len = self.range(txn, start, self.end, execution)?.len();
        let (_, mut events) = self.rows.into_inner().unwrap_or_default();
        events.drain(..events.len() - len);
        Ok(events)
    }
}
