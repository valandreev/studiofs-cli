use super::{Report, Status};
use std::io::{self, Write};

impl Status {
    fn label(self) -> &'static str {
        match self {
            Self::Pass => "pass",
            Self::Warning => "warning",
            Self::Fail => "fail",
            Self::Unknown => "unknown",
            Self::Skipped => "skipped",
        }
    }
}

impl Report {
    pub(super) fn exit(&self) -> i32 {
        match self.result {
            Status::Pass | Status::Warning => 0,
            Status::Fail => 1,
            Status::Unknown | Status::Skipped => 3,
        }
    }

    pub(super) fn write(&self, out: &mut impl Write, json: bool) -> io::Result<()> {
        if json {
            serde_json::to_writer(&mut *out, self)?;
            return writeln!(out);
        }
        writeln!(
            out,
            "Doctor {} ({} ms, observed_at_unix_ms={})",
            self.result.label(),
            self.elapsed_ms,
            self.observed_at_unix_ms
        )?;
        for row in &self.checks {
            let f = &row.finding;
            writeln!(
                out,
                "[{}] {} ({} ms, {}) {} {}",
                f.status.label(),
                row.id,
                row.elapsed_ms,
                f.reason,
                f.evidence,
                f.action
            )?;
            if let Some(s) = &f.storage {
                let count =
                    |n: Option<u64>| n.map_or_else(|| "unknown".to_owned(), |n| n.to_string());
                writeln!(
                    out,
                    "  source={} index_ready={} dirty_bytes={} dirty_objects={} pinned_bytes={} pending_bytes={} pending_bytes_lower_bound={} pending_uploads={}",
                    s.source,
                    s.index_ready
                        .map_or("unknown", |v| if v { "yes" } else { "no" }),
                    count(s.dirty_bytes),
                    count(s.dirty_objects.map(|n| n as u64)),
                    count(s.pinned_bytes),
                    count(s.pending_bytes),
                    count(s.pending_bytes_lower_bound),
                    count(s.pending_uploads)
                )?;
            }
            if let Some(s) = &f.space {
                writeln!(
                    out,
                    "  available_bytes={} total_bytes={}",
                    s.available_bytes, s.total_bytes
                )?;
            }
            if let Some(s) = &f.scan {
                writeln!(
                    out,
                    "  metadata={} scratch={} payload={} reason={}",
                    s.coverage.metadata,
                    s.coverage.scratch,
                    s.coverage.payload,
                    s.reason.unwrap_or("none")
                )?;
                for finding in &s.findings {
                    writeln!(out, "  {} count={}", finding.kind, finding.count)?;
                }
            }
            if let Some(sample) = &f.sync_health {
                let age = sample
                    .age_ms
                    .map_or_else(|| "unknown".to_owned(), |ms| format!("{ms} ms"));
                use crate::diagnostics::model::Validity;
                let validity = match sample.validity {
                    Validity::Missing => "missing",
                    Validity::Incompatible => "incompatible",
                    Validity::Restarted => "restarted",
                    Validity::Reset => "reset",
                    Validity::Future => "future",
                    Validity::Stale => "stale",
                    Validity::Retained => "retained",
                    Validity::Conflict => "conflict",
                    Validity::Fresh => "fresh",
                };
                writeln!(out, "  Sample {validity}, age {age}")?;
            }
        }
        Ok(())
    }
}
