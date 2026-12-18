use super::*;
use studiofs_vfs::VfsSyncSafetySnapshot;

fn health() -> DiagnosticsHealthSnapshot {
    DiagnosticsHealthSnapshot {
        generated_unix_ms: 1000,
        sync_safety: VfsSyncSafetySnapshot {
            state: State::Safe,
            generation: 4,
            reasons: vec![],
        }
        .into(),
        ..Default::default()
    }
}

fn live(health: &DiagnosticsHealthSnapshot) -> Sample<'_> {
    Sample {
        health: Some(health),
        source: Source::Live,
        selected_backend: None,
        compatible: true,
        restarted: false,
        counters_reset: false,
        previous_generation: None,
    }
}

#[test]
fn outbound_transitions() {
    for (state, reasons, now, expected) in [
        (State::Safe, vec![], 3000, Outbound::Synchronized),
        (State::Safe, vec![], 3001, Outbound::Unknown),
        (State::Safe, vec![], 999, Outbound::Unknown),
        (State::Unknown, vec![], 1000, Outbound::Unknown),
        (
            State::Syncing,
            vec![Reason::PublishingMetadata],
            1000,
            Outbound::Pending,
        ),
        (
            State::Unknown,
            vec![Reason::SyncFailed, Reason::StatusUnavailable],
            4000,
            Outbound::Failed,
        ),
    ] {
        let mut h = health();
        h.synchronization.state.pg_sync.backend = Some(MetadataBackend::Postgres);
        h.sync_safety.state = state;
        h.sync_safety.reasons = reasons;
        assert_eq!(classify(live(&h), now).outbound, expected);
    }
}

#[test]
fn continuity_and_time_gate_confirmation() {
    let h = health();
    for (sample, now, validity) in [
        (
            Sample {
                health: None,
                ..live(&h)
            },
            1000,
            Validity::Missing,
        ),
        (
            Sample {
                compatible: false,
                ..live(&h)
            },
            1000,
            Validity::Incompatible,
        ),
        (
            Sample {
                restarted: true,
                previous_generation: Some(8),
                ..live(&h)
            },
            1000,
            Validity::Restarted,
        ),
        (
            Sample {
                previous_generation: Some(5),
                ..live(&h)
            },
            1000,
            Validity::Reset,
        ),
        (
            Sample {
                counters_reset: true,
                ..live(&h)
            },
            1000,
            Validity::Reset,
        ),
        (
            Sample {
                source: Source::Retained,
                ..live(&h)
            },
            1000,
            Validity::Retained,
        ),
        (live(&h), 999, Validity::Future),
        (live(&h), 3001, Validity::Stale),
    ] {
        let result = classify(sample, now);
        assert_eq!(result.validity, validity);
        assert_eq!(result.outbound, Outbound::Unknown);
        assert!(result.actions.contains(&Action::Refresh));
    }
}

#[test]
fn upload_completed_before_publication() {
    let mut h = health();
    h.sync_safety.state = State::Syncing;
    h.sync_safety.reasons = vec![Reason::PublishingMetadata];
    h.upload.completed_uploads = 1;
    let result = classify(live(&h), 1000);
    assert_eq!(result.phases.s3_completion, Phase::Observed);
    assert_eq!(result.phases.metadata_publication, Phase::Pending);
    assert_eq!(result.outbound, Outbound::Pending);
}

#[test]
fn outbound_is_independent_of_inbound_and_connection() {
    for backend in [MetadataBackend::Postgres, MetadataBackend::RedisCompatible] {
        for connected in [false, true] {
            let mut h = health();
            let pg = &mut h.synchronization.state.pg_sync;
            pg.backend = Some(backend);
            pg.local_applied_version = Some(8);
            pg.remote_head_version = Some(10);
            pg.source_connected = connected;
            let result = classify(live(&h), 1000);
            assert_eq!(result.backend, Some(backend));
            assert_eq!(result.outbound, Outbound::Synchronized);
            assert_eq!(result.inbound, Inbound::CatchingUp);
            assert_eq!(
                result.metadata_service,
                if connected {
                    Service::Connected
                } else {
                    Service::Disconnected
                }
            );
        }
    }
}

#[test]
fn contradictions_preserve_work() {
    let mut h = health();
    h.upload.pending_uploads = 1;
    h.synchronization.state.inflight_metadata_ops = 1;
    let result = classify(live(&h), 1000);
    assert_eq!(result.outbound, Outbound::Pending);
    assert_eq!(result.validity, Validity::Conflict);
    assert_eq!(result.phases.upload, Phase::Pending);
    assert_eq!(result.phases.metadata_publication, Phase::Pending);
    h.sync_safety.reasons = vec![Reason::SyncFailed];
    let retained = classify(
        Sample {
            source: Source::Retained,
            ..live(&h)
        },
        1001,
    );
    assert_eq!(retained.outbound, Outbound::Failed);
    assert_eq!(retained.phases.upload, Phase::Pending);
    assert!(retained.actions.contains(&Action::InvestigateFailure));
}

#[test]
fn local_work_and_flush_are_not_remote_proof() {
    let mut h = health();
    h.sync_safety = Default::default();
    h.write_path.flush_barrier_calls = 1;
    assert_eq!(classify(live(&h), 1000).outbound, Outbound::Unknown);
    h.ingress.dirty_mem_bytes = 5;
    h.write_path.drain_lag.local_sync_unsynced_bytes = 4;
    h.write_path.dirty_pressure.pending_local_dirty_bytes = 3;
    let result = classify(live(&h), 1000);
    assert_eq!(result.phases.accepted_writes, Phase::Observed);
    assert_eq!(result.phases.local_durability, Phase::Pending);
    assert_eq!(result.phases.staging, Phase::Pending);
    assert_eq!(result.outbound, Outbound::Pending);
}

#[test]
fn partial_legacy_proof_cannot_confirm() {
    for field in ["generation", "state", "reasons"] {
        let mut wire = serde_json::to_value(health()).unwrap();
        wire["sync_safety"].as_object_mut().unwrap().remove(field);
        let h: DiagnosticsHealthSnapshot = serde_json::from_value(wire).unwrap();
        assert_ne!(h.sync_safety.state, State::Safe);
        assert_eq!(classify(live(&h), 1000).outbound, Outbound::Unknown);
    }
}

#[test]
fn golden_reports_round_trip() {
    let mut h = health();
    h.sync_safety.state = State::Syncing;
    h.sync_safety.reasons = vec![Reason::PublishingMetadata];
    let pg = &mut h.synchronization.state.pg_sync;
    pg.backend = Some(MetadataBackend::RedisCompatible);
    pg.source_connected = true;
    pg.lifecycle = studiofs_meta::PgSyncLifecycle::Live;
    pg.local_applied_version = Some(7);
    pg.remote_head_version = Some(7);
    for (sample, fixture) in [
        (
            Sample {
                health: None,
                source: Source::Missing,
                ..live(&h)
            },
            include_str!("fixtures/unknown.json"),
        ),
        (live(&h), include_str!("fixtures/publishing.json")),
    ] {
        let report = classify(sample, 1250);
        let expected: serde_json::Value = serde_json::from_str(fixture).unwrap();
        assert_eq!(serde_json::to_value(&report).unwrap(), expected);
        assert_eq!(
            serde_json::from_value::<SyncHealth>(expected).unwrap(),
            report
        );
    }
}

#[test]
fn selected_backend_mismatch_and_unavailable_reason_block_success() {
    let mut h = health();
    h.synchronization.state.pg_sync.backend = Some(MetadataBackend::Postgres);
    let selected_backend = Some(MetadataBackend::RedisCompatible);
    let report = classify(
        Sample {
            selected_backend,
            ..live(&h)
        },
        1000,
    );
    assert_eq!(report.backend, selected_backend);
    assert_eq!(report.validity, Validity::Conflict);
    assert_eq!(report.outbound, Outbound::Unknown);
    h.sync_safety.reasons = vec![Reason::StatusUnavailable];
    assert_eq!(classify(live(&h), 1000).outbound, Outbound::Unknown);
}

#[test]
fn lost_reply_retains_pending_but_no_current_service_claim() {
    let mut h = health();
    h.sync_safety.state = State::Unknown;
    h.sync_safety.reasons = vec![Reason::StatusUnavailable, Reason::MetadataSyncPending];
    h.synchronization.state.pg_sync.backend = Some(MetadataBackend::Postgres);
    let report = classify(
        Sample {
            source: Source::Retained,
            ..live(&h)
        },
        999,
    );
    assert_eq!(report.age_ms, None);
    assert_eq!(report.outbound, Outbound::Pending);
    assert_eq!(report.metadata_service, Service::Unknown);
    assert_eq!(report.reasons, h.sync_safety.reasons);
}

#[test]
fn zero_generation_is_valid_only_with_explicit_confirmation() {
    let mut h = health();
    h.synchronization.state.pg_sync.backend = Some(MetadataBackend::Postgres);
    h.sync_safety.generation = Some(0);
    let report = classify(live(&h), 1000);
    assert_eq!(report.generation, Some(0));
    assert_eq!(report.outbound, Outbound::Synchronized);
    h.generated_unix_ms = 0;
    let report = classify(live(&h), 1000);
    assert_eq!(report.validity, Validity::Missing);
    assert_eq!(report.outbound, Outbound::Unknown);
    h = DiagnosticsHealthSnapshot {
        generated_unix_ms: 1000,
        ..Default::default()
    };
    let report = classify(live(&h), 1000);
    assert_eq!(report.generation, None);
    assert_eq!(report.outbound, Outbound::Unknown);
    assert_eq!(report.inbound, Inbound::Unknown);
    assert_eq!(report.metadata_service, Service::Unknown);
}

#[test]
fn historical_activity_is_never_a_barrier() {
    let mut h = health();
    h.sync_safety = Default::default();
    h.write_path.vfs_write_path.write_bytes = 1024;
    h.write_path.payload_store_sync_data.synced_bytes = 1024;
    h.upload.completed_uploads = 1;
    let report = classify(live(&h), 1000);
    assert_eq!(report.phases.accepted_writes, Phase::Observed);
    assert_eq!(report.phases.local_durability, Phase::Observed);
    assert_eq!(report.phases.s3_completion, Phase::Observed);
    assert_eq!(report.outbound, Outbound::Unknown);
}

#[test]
fn reasons_survive_incomplete_samples() {
    for reason in [
        Reason::PendingWrites,
        Reason::Uploading,
        Reason::PublishingMetadata,
        Reason::MetadataSyncPending,
    ] {
        let mut h = health();
        h.sync_safety.state = State::Unknown;
        h.sync_safety.reasons = vec![reason, Reason::StatusUnavailable];
        let report = classify(
            Sample {
                compatible: false,
                ..live(&h)
            },
            1000,
        );
        assert_eq!(report.validity, Validity::Incompatible);
        assert_eq!(report.reasons, h.sync_safety.reasons);
        assert_eq!(report.outbound, Outbound::Pending);
    }
}

#[test]
fn later_write_path_sample_can_contradict_earlier_empty_queues() {
    let mut h = health();
    h.write_path.upload.active_uploads = 1;
    let report = classify(live(&h), 1000);
    assert_eq!(report.validity, Validity::Conflict);
    assert_eq!(report.phases.upload, Phase::Pending);
    assert_eq!(report.outbound, Outbound::Pending);
    h.write_path.upload.active_uploads = 0;
    h.write_path.dirty_pressure.total_dirty_bytes = 1;
    assert_eq!(classify(live(&h), 1000).outbound, Outbound::Pending);
}

#[test]
fn old_heads_do_not_certify_blocked_sync() {
    use studiofs_meta::PgSyncLifecycle::*;
    for lifecycle in [
        Fatal,
        Degraded,
        LocalReady,
        TargetReached,
        AllocatorPending,
        ReadOnlyCompatible,
        Live,
    ] {
        for cause in 0..4 {
            let mut h = health();
            let pg = &mut h.synchronization.state.pg_sync;
            pg.backend = Some(MetadataBackend::Postgres);
            pg.lifecycle = lifecycle;
            pg.source_connected = cause != 1;
            pg.rebootstrap_required = cause == 2;
            pg.last_sync_error = (cause == 3).then_some(studiofs_meta::PgSyncFailure::Timeout);
            pg.local_applied_version = Some(7);
            pg.remote_head_version = Some(7);
            let r = classify(live(&h), 1000);
            assert_eq!(r.outbound, Outbound::Synchronized);
            if lifecycle == Live && cause == 0 {
                assert_eq!(r.inbound, Inbound::CaughtUp);
            } else {
                assert_eq!(r.inbound, Inbound::Unknown);
                let expected = if cause == 1 {
                    Action::CheckConnection
                } else if cause >= 2 || matches!(lifecycle, Fatal | Degraded) {
                    Action::InvestigateFailure
                } else {
                    Action::Refresh
                };
                assert!(r.actions.contains(&expected));
            }
            h.synchronization.state.pg_sync.remote_head_version = Some(8);
            assert_eq!(classify(live(&h), 1000).inbound, Inbound::CatchingUp);
        }
    }
}

#[test]
fn worker_in_either_sample_blocks_success() {
    for later in [false, true] {
        let mut h = health();
        let stats = if later {
            &mut h.write_path.upload
        } else {
            &mut h.upload
        };
        stats.active_upload_workers = 1;
        let r = classify(live(&h), 1000);
        assert_eq!(r.phases.upload, Phase::Pending);
        assert_eq!(r.outbound, Outbound::Pending);
    }
}

#[test]
fn missing_source_retains_negative_evidence() {
    let mut h = health();
    h.sync_safety.reasons = vec![Reason::SyncFailed];
    let r = classify(
        Sample {
            source: Source::Missing,
            ..live(&h)
        },
        1000,
    );
    assert_eq!(r.source, Source::Retained);
    assert_eq!(r.validity, Validity::Retained);
    assert_eq!(r.outbound, Outbound::Failed);
}

#[test]
fn local_backend_has_no_shared_confirmation() {
    let mut h = health();
    h.synchronization.state.pg_sync.backend = Some(MetadataBackend::RedbLocal);
    let r = classify(live(&h), 1000);
    assert_eq!(r.metadata_service, Service::Unknown);
    assert_eq!(r.inbound, Inbound::Unknown);
    assert_eq!(r.outbound, Outbound::Unknown);
}

#[test]
fn partial_syncing_generation_survives_both_wire_formats() {
    use crate::diagnostics::DiagnosticsRuntimeSnapshot;
    for generation in [None, Some(0_u64)] {
        let mut wire = serde_json::to_value(health()).unwrap();
        let mut proof = serde_json::json!({"state":"syncing","reasons":["pending_writes"]});
        if let Some(g) = generation {
            proof["generation"] = g.into();
        }
        wire["sync_safety"] = proof.clone();
        let h: DiagnosticsHealthSnapshot = serde_json::from_value(wire).unwrap();
        let r = classify(
            Sample {
                previous_generation: Some(5),
                ..live(&h)
            },
            1000,
        );
        assert_eq!(r.generation, generation);
        assert_eq!(
            r.validity,
            if generation.is_some() {
                Validity::Reset
            } else {
                Validity::Fresh
            }
        );
        assert_eq!(r.reasons, [Reason::PendingWrites]);
        assert_eq!(
            serde_json::to_value(&r).unwrap()["generation"],
            serde_json::json!(generation)
        );
        assert_eq!(serde_json::to_value(&h).unwrap()["sync_safety"], proof);
        let mut runtime = serde_json::to_value(DiagnosticsRuntimeSnapshot::default()).unwrap();
        runtime["sync_safety"] = proof.clone();
        let decoded: DiagnosticsRuntimeSnapshot = serde_json::from_value(runtime).unwrap();
        assert_eq!(serde_json::to_value(decoded).unwrap()["sync_safety"], proof);
    }
}

#[test]
fn safe_requires_known_backend() {
    let h = health();
    assert_eq!(classify(live(&h), 1000).outbound, Outbound::Unknown);
}

#[test]
fn selected_shared_backend_confirms_legacy_sample() {
    let h = health();
    let report = classify(
        Sample {
            selected_backend: Some(MetadataBackend::RedisCompatible),
            ..live(&h)
        },
        1000,
    );
    assert_eq!(report.backend, Some(MetadataBackend::RedisCompatible));
    assert_eq!(report.outbound, Outbound::Synchronized);
}

#[test]
fn safe_requires_generation_even_without_decoding() {
    let mut h = health();
    h.synchronization.state.pg_sync.backend = Some(MetadataBackend::Postgres);
    h.sync_safety.generation = None;
    assert_eq!(classify(live(&h), 1000).outbound, Outbound::Unknown);
}

#[test]
fn legacy_service_requires_real_telemetry() {
    use serde_json::json;
    for backend in [MetadataBackend::Postgres, MetadataBackend::RedisCompatible] {
        for (fields, service, inbound, action) in [
            (json!(null), Service::Unknown, Inbound::Unknown, None),
            (json!({}), Service::Unknown, Inbound::Unknown, None),
            (
                json!({"source_connected":true,"lifecycle":"live","local_applied_version":8,"remote_head_version":8}),
                Service::Connected,
                Inbound::CaughtUp,
                None,
            ),
            (
                json!({"source_connected":true,"lifecycle":"catching_up"}),
                Service::Connected,
                Inbound::CatchingUp,
                Some(Action::WaitForCatchUp),
            ),
            (
                json!({"last_sync_error":"timeout","source_connected":false}),
                Service::Disconnected,
                Inbound::Unknown,
                Some(Action::InvestigateFailure),
            ),
        ] {
            let mut wire = serde_json::to_value(health()).unwrap();
            let state = wire["synchronization"]["state"].as_object_mut().unwrap();
            if let Some(fields) = fields.as_object() {
                let pg = state.get_mut("pg_sync").unwrap().as_object_mut().unwrap();
                pg.remove("backend");
                pg.extend(fields.clone());
            } else {
                state.remove("pg_sync");
            }
            let h: DiagnosticsHealthSnapshot = serde_json::from_value(wire).unwrap();
            let report = classify(
                Sample {
                    selected_backend: Some(backend),
                    ..live(&h)
                },
                1000,
            );
            assert_eq!(report.metadata_service, service);
            assert_eq!(report.inbound, inbound);
            assert_eq!(report.outbound, Outbound::Synchronized);
            assert_eq!(
                report.actions.contains(&Action::CheckConnection),
                service == Service::Disconnected
            );
            if let Some(action) = action {
                assert!(report.actions.contains(&action));
            }
        }
    }
}
