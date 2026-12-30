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

    // range() initializes the same keyed page before these keys are used.
    pub(super) fn keys(&self, start: u64, end: u64) -> &[u64] {
        if start >= end {
            return &[];
        }
        let (seqs, _) = self.rows.get().expect("range initialized journal");
        &seqs[seqs.partition_point(|seq| *seq < start)..seqs.partition_point(|seq| *seq < end)]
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

#[cfg(test)]
mod tests {
    use super::*;
    const EVENT_LOG_TABLE: redb::TableDefinition<u64, &[u8]> =
        redb::TableDefinition::new("event_log");

    #[test]
    fn replay_journal_reuses_sparse_suffixes_until_a_purge_rewrites_rows() {
        let tmp = studiofs_test_support::workspace_target_tempdir("journal-view-");
        let engine = RedbMetaEngine::open(tmp.path().join("journal.redb")).unwrap();
        let txn = engine.begin_write_txn().unwrap();
        let encoded = |ino| crate::events::encode_event(&MetaEvent::RemoveAttr { ino }).unwrap();
        {
            let mut table = txn.open_table(EVENT_LOG_TABLE).unwrap();
            for seq in [10_u64, 12, 14] {
                table.insert(seq, encoded(seq).as_slice()).unwrap();
            }
        }
        let mut journal = ReplayJournal::new(10, 15);
        assert_eq!(journal.range(&txn, 10, 15, None).unwrap().len(), 3);
        {
            // Holding this table open would make a second redb scan fail.
            let mut table = txn.open_table(EVENT_LOG_TABLE).unwrap();
            for _ in 0..64 {
                assert_eq!(
                    journal.range(&txn, 11, 14, None).unwrap(),
                    &[MetaEvent::RemoveAttr { ino: 12 }]
                );
            }
            table.insert(12, encoded(99).as_slice()).unwrap();
        }
        journal.invalidate();
        assert_eq!(
            journal.into_suffix(&txn, 12, None).unwrap(),
            vec![
                MetaEvent::RemoveAttr { ino: 99 },
                MetaEvent::RemoveAttr { ino: 14 }
            ]
        );
    }
}
