//! Local-only diagnostics. Only the renderer below knows about the terminal.
use std::io::Write;
use std::path::Path;
use std::time::Instant;

use serde::Serialize;
use studiofs_cache::runtime::{CacheIndex, CacheIndexError, LocalPayloadLayout};
use studiofs_meta::{FileType, MetaError, MetaFormat, MetaInodes, ROOT_INO, RedbMetaEngine};

use super::{FsckArgs, FsckReport, collect_metadata, collect_scratch_metadata, compare_payloads};
use crate::cli::utils;

#[derive(Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Outcome {
    Clean,
    Findings,
    Incomplete,
}

#[derive(Debug, Serialize, Default)]
pub(crate) struct Coverage {
    pub metadata: bool,
    pub scratch: bool,
    pub payload: bool,
}

#[derive(Debug, Serialize)]
pub(crate) struct Finding {
    pub kind: &'static str,
    pub count: usize,
    pub sample_ids: Vec<u64>,
}

#[derive(Debug, Serialize)]
pub(crate) struct CheckReport {
    pub version: u8,
    pub outcome: Outcome,
    pub coverage: Coverage,
    pub findings: Vec<Finding>,
    pub reason: Option<&'static str>,
}

impl FsckReport {
    fn findings(&self) -> Vec<Finding> {
        let mut rows = Vec::new();
        let mut add = |kind, count, sample_ids| {
            if count > 0 {
                rows.push(Finding {
                    kind,
                    count,
                    sample_ids,
                });
            }
        };
        fn sample(ids: impl Iterator<Item = u64>) -> Vec<u64> {
            ids.take(8).collect()
        }
        add(
            "dangling_dentry",
            self.dangling.len(),
            sample(self.dangling.iter().map(|r| r.ino)),
        );
        add(
            "orphan_inode",
            self.orphan_inodes.len(),
            sample(self.orphan_inodes.iter().map(|r| r.ino)),
        );
        add(
            "nlink_mismatch",
            self.nlink_mismatches.len(),
            sample(self.nlink_mismatches.iter().map(|r| r.ino)),
        );
        add("pending_create", self.pending_creates, vec![]);
        add("deferred_delete", self.deferred_deletes, vec![]);
        add("undo_pending_create", self.undo_pending_create, vec![]);
        add("undo_deferred_delete", self.undo_deferred_delete, vec![]);
        add(
            "scratch_dangling_dentry",
            self.scratch_dangling_dentries.len(),
            sample(self.scratch_dangling_dentries.iter().map(|r| r.ino)),
        );
        add(
            "scratch_orphan_inode",
            self.scratch_orphan_inodes.len(),
            sample(self.scratch_orphan_inodes.iter().map(|r| r.ino)),
        );
        add(
            "scratch_orphan_aux_row",
            self.scratch_orphan_aux_rows.len(),
            sample(self.scratch_orphan_aux_rows.iter().map(|r| r.ino)),
        );
        add(
            "scratch_payload_without_entry",
            self.scratch_payload_without_entry.len(),
            sample(self.scratch_payload_without_entry.iter().copied()),
        );
        add(
            "scratch_entry_without_payload",
            self.scratch_entry_without_payload.len(),
            sample(
                self.scratch_entry_without_payload
                    .iter()
                    .map(|r| r.object_id),
            ),
        );
        rows
    }
}

fn metadata_reason(error: MetaError) -> &'static str {
    match error {
        MetaError::NotFormatted => "metadata_missing_or_unformatted",
        MetaError::NeedsMigration { .. } => "metadata_needs_migration",
        MetaError::LocalAdoptionPending => "metadata_local_adoption_pending",
        MetaError::RedbLockProtocolMismatch => "metadata_lock_protocol_mismatch",
        MetaError::RedbDatabaseBusy => "metadata_busy",
        MetaError::RedbRepairRequired => "metadata_repair_required",
        MetaError::UnsupportedFormatVersion { .. } | MetaError::UpgradeRequired { .. } => {
            "metadata_incompatible"
        }
        _ => "metadata_unreadable",
    }
}

fn index_reason(error: CacheIndexError) -> &'static str {
    match error {
        CacheIndexError::LockProtocolMismatch => "index_lock_protocol_mismatch",
        CacheIndexError::DatabaseBusy => "index_busy",
        CacheIndexError::RepairRequired => "index_repair_required",
        CacheIndexError::UnsupportedFormat { .. } => "index_incompatible",
        _ => "index_unreadable",
    }
}

/// Doctor may supply an already expired deadline to skip all I/O. Cancellation
/// is cooperative between reads; individual database calls can take longer.
pub(crate) fn inspect_local(
    name: &str,
    meta_dir: &Path,
    cache_dir: Option<&Path>,
    deadline: Option<Instant>,
) -> CheckReport {
    let mut coverage = Coverage::default();
    let mut report = FsckReport::default();
    let expired = || deadline.is_some_and(|end| Instant::now() >= end);
    let mut inspect = || -> Result<(), &'static str> {
        if expired() {
            return Err("deadline");
        }
        utils::validate_volume_name(name).map_err(|_| "invalid_volume")?;
        let meta = RedbMetaEngine::open_read_only(meta_dir.join(format!("{name}.db")))
            .map_err(metadata_reason)?;
        if expired() {
            return Err("deadline");
        }
        let format = meta.get_format_info().map_err(metadata_reason)?;
        if format.name != name {
            return Err("volume_name_mismatch");
        }
        if expired() {
            return Err("deadline");
        }
        if meta.get_attr(ROOT_INO).map_err(metadata_reason)?.kind != FileType::Directory {
            return Err("invalid_root");
        }
        if expired() {
            return Err("deadline");
        }
        report = collect_metadata(&meta, false, deadline).map_err(|_| "metadata_unreadable")?;
        coverage.metadata = true;
        if expired() {
            return Err("deadline");
        }
        let references =
            collect_scratch_metadata(&meta, &mut report).map_err(|_| "scratch_unreadable")?;
        coverage.scratch = true;
        if expired() {
            return Err("deadline");
        }
        uuid::Uuid::parse_str(&format.uuid).map_err(|_| "invalid_volume_id")?;
        let base = cache_dir.map_or_else(|| meta_dir.join("cache"), Path::to_path_buf);
        let layout = LocalPayloadLayout::from_cache_root(base.join(format.uuid));
        if !layout
            .redb_index_path
            .try_exists()
            .map_err(|_| "index_unreadable")?
        {
            return Err("index_missing");
        }
        if expired() {
            return Err("deadline");
        }
        let ids = CacheIndex::inspect_objects(&layout.redb_index_path, deadline)
            .map_err(index_reason)?
            .ok_or("deadline")?;
        compare_payloads(
            &meta,
            &layout,
            references,
            &ids.scratch,
            &ids.all,
            &mut report,
            deadline,
        )
        .map_err(|_| "payload_unreadable")?;
        coverage.payload = true;
        Ok(())
    };
    let reason = inspect()
        .err()
        .map(|reason| if expired() { "deadline" } else { reason });
    let findings = report.findings();
    let outcome = if reason.is_some() {
        Outcome::Incomplete
    } else if findings.is_empty() {
        Outcome::Clean
    } else {
        Outcome::Findings
    };
    CheckReport {
        version: 1,
        outcome,
        coverage,
        findings,
        reason,
    }
}

impl FsckArgs {
    pub(crate) fn check(&self) -> anyhow::Result<i32> {
        let report = match utils::get_default_meta_dir(&self.name) {
            Ok(dir) => inspect_local(&self.name, &dir, self.cache_dir.as_deref(), None),
            Err(_) => CheckReport {
                version: 1,
                outcome: Outcome::Incomplete,
                coverage: Coverage::default(),
                findings: Vec::new(),
                reason: Some("invalid_metadata_path"),
            },
        };
        if self.write_report(&report).is_err() {
            let _ = writeln!(std::io::stderr(), "fsck: failed to write check-only report");
            return Ok(3);
        }
        Ok(match report.outcome {
            Outcome::Clean => 0,
            Outcome::Findings => 1,
            Outcome::Incomplete => 3,
        })
    }

    fn write_report(&self, report: &CheckReport) -> anyhow::Result<()> {
        let mut out = std::io::stdout().lock();
        if self.json {
            serde_json::to_writer(&mut out, report)?;
            writeln!(out)?;
        } else {
            writeln!(out, "Local fsck: {:?}", report.outcome)?;
            if let Some(reason) = report.reason {
                writeln!(out, "Incomplete inspection: {reason}")?;
            }
            for row in &report.findings {
                writeln!(out, "{}: {}", row.kind, row.count)?;
            }
        }
        out.flush()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn specific_reasons_are_distinct_from_busy_and_unreadable() {
        assert_eq!(
            metadata_reason(MetaError::NeedsMigration { found: 1 }),
            "metadata_needs_migration"
        );
        assert_eq!(
            metadata_reason(MetaError::LocalAdoptionPending),
            "metadata_local_adoption_pending"
        );
        assert_eq!(
            metadata_reason(MetaError::RedbLockProtocolMismatch),
            "metadata_lock_protocol_mismatch"
        );
        assert_eq!(
            index_reason(CacheIndexError::LockProtocolMismatch),
            "index_lock_protocol_mismatch"
        );
    }

    #[test]
    fn expired_budget_skips_even_path_validation() {
        let report = inspect_local("../invalid", Path::new(""), None, Some(Instant::now()));
        assert_eq!(report.outcome, Outcome::Incomplete);
        assert_eq!(report.reason, Some("deadline"));
        assert!(!report.coverage.metadata && !report.coverage.scratch && !report.coverage.payload);
        assert!(report.findings.is_empty());
    }
}
