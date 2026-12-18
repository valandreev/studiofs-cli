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
