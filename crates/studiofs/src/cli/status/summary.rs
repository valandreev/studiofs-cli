//! One point-in-time observation. Cached write metrics never enter the classifier.
use super::{MetadataBackend, format_sync_backend};
use crate::diagnostics::{
    DiagnosticsHealthSnapshot,
    model::{
        self, Action, Inbound, Outbound, Phase, Sample, Service, Source, SyncHealth, Validity,
    },
};
use studiofs_meta::PgSyncLifecycle;

#[cfg(test)]
mod tests;

pub(super) fn classify(
    health: Option<&DiagnosticsHealthSnapshot>,
    selected_backend: Option<MetadataBackend>,
    now: u64,
) -> SyncHealth {
    model::classify(
        Sample {
            health,
            selected_backend,
            source: Source::Live,
            compatible: true,
            restarted: false,
            counters_reset: false,
            previous_generation: None,
        },
        now,
    )
}

fn phase(p: Phase) -> &'static str {
    match p {
        Phase::Unknown => "unknown",
        Phase::Observed => "observed",
        Phase::Pending => "pending",
    }
}

pub(super) fn render(
    sample: &SyncHealth,
    raw: Option<&DiagnosticsHealthSnapshot>,
    unavailable: Option<&str>,
) -> String {
    let backend = format_sync_backend(sample.backend);
    let p = &sample.phases;
    let historical = if matches!(sample.validity, Validity::Fresh | Validity::Missing) {
        ""
    } else {
        "last known "
    };
    let publication = match sample.outbound {
        Outbound::Failed => "failed (blocked)",
        Outbound::Pending => "pending",
        Outbound::Synchronized => "synchronized at sample time",
        Outbound::Unknown => "unknown",
    };
    let mut steps = Vec::new();
    if let Some(reason) = unavailable {
        steps.push(reason);
    } else {
        for (action, text) in [
            (
                Action::InvestigateFailure,
                "keep the cache and investigate upload or metadata errors",
            ),
            (
                Action::CheckConnection,
                "check the connection to the metadata service",
            ),
            (
                Action::WaitForPublication,
                "keep the mount running and refresh status",
            ),
            (Action::WaitForCatchUp, "wait for this mount to catch up"),
            (
                Action::Refresh,
                "check the mount and clock, then refresh status",
            ),
        ] {
            if sample.actions.contains(&action) {
                steps.push(text);
            }
        }
        if steps.is_empty() {
            steps.push("no action needed for this sample");
        }
    }
    let next = steps.join("; ");
    let age = sample
        .age_ms
        .map_or_else(|| "unknown".to_string(), |age| format!("{age} ms"));
    let source = match sample.source {
        Source::Live => "live",
        Source::Missing => "missing",
        Source::Retained => "cached",
    };
    let validity = format!("{:?}", sample.validity).to_ascii_lowercase();
    let service = match sample.metadata_service {
        Service::Connected => "connected",
        Service::Disconnected => "offline",
        Service::Unknown => "unknown",
    };
    let inbound = match sample.inbound {
        Inbound::CaughtUp => "caught up",
        Inbound::CatchingUp => "catching up",
        Inbound::Unknown => "unknown",
    };
    let retry = if raw.is_some_and(|h| {
        h.upload.pending_retry_count > 0 || h.write_path.upload.pending_retry_count > 0
    }) {
        " (retrying)"
    } else {
        ""
    };
    let condition = match raw.map(|h| &h.synchronization.state.pg_sync) {
        Some(pg) if pg.rebootstrap_required => " (blocked, rebootstrap required)",
        Some(pg) if pg.lifecycle == PgSyncLifecycle::Fatal => " (blocked, fatal sync error)",
        Some(pg) if pg.lifecycle == PgSyncLifecycle::Degraded || pg.last_sync_error.is_some() => {
            " (degraded)"
        }
        _ => "",
    };
    let mut report = format!(
        "Local durability: {historical}{} (accepted writes: {})\n\
        Shared publication ({backend}): {historical}{publication}\n\
        Next: {next}\n\
        Sample: {source}, age {age}, {validity}\n\
        Staging: {}, upload: {}{retry}, S3 completion: {}, metadata publication: {}\n\
        Metadata service: {service}{condition}, this mount's catch-up: {inbound}\n\
        Observed activity does not confirm individual writes or delivery to peers.",
        phase(p.local_durability),
        phase(p.accepted_writes),
        phase(p.staging),
        phase(p.upload),
        phase(p.s3_completion),
        phase(p.metadata_publication)
    );
    if let Some(tier) = raw.and_then(|h| h.tier) {
        report.push_str(&format!(
            "\n{}",
            tier.view(
                sample.validity == Validity::Fresh,
                crate::diagnostics::now_unix_millis()
            )
        ));
    }
    if let Some(h) = raw {
        for row in &h.byos {
            report.push_str(&format!(
                "\nBYOS {:?}  id={} generation={} bucket={:?} prefix={:?} credentials={} health={} skipped incompatible names={}",
                row.path, row.attachment_id, row.generation, row.bucket, row.prefix,
                row.credential_state.as_str(), row.health.as_str(), row.skipped_incompatible_names
            ));
            if row.omissions_partial {
                report.push_str(" (partial, first 64 visited directories in path order)");
            }
            for example in &row.omission_examples {
                report.push_str(&format!("\n  omitted {example:?}"));
            }
        }
        report.push_str("\n\n");
        report.push_str(&super::format_sync_progress(
            &h.synchronization.state.pg_sync,
        ));
    }
    report
}
