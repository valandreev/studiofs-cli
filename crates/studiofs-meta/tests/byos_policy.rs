//! Integration tests link the shipping library without cfg(test).
use studiofs_meta::compat::ClientCapabilities;
use studiofs_meta::schema::MetadataBackend;
use studiofs_meta::version::SHARED_WRITE_REQUIREMENT;
use studiofs_meta::volume_protocol::{
    CapabilityRole, CutoverLocalState, CutoverPhase, CutoverRequest, CutoverSharedState,
    OfflineClientPolicy, VolumeProtocol, evaluate_cutover_readiness,
};

#[test]
fn byos_policy_shipping_build_advertises_both_capabilities_and_level_two() {
    assert_eq!(SHARED_WRITE_REQUIREMENT.current, 2);
    for backend in [MetadataBackend::Postgres, MetadataBackend::RedisCompatible] {
        let actor = ClientCapabilities::for_backend(backend);
        for name in ["byos.namespace.v1", "byos.history.v1"] {
            assert!(
                actor.read.contains(name)
                    && actor.write.contains(name)
                    && actor.maintain.contains(name),
                "shipping {backend:?} build must advertise {name}"
            );
        }
        let oldest = ClientCapabilities::oldest_supported(backend);
        for name in ["byos.namespace.v1", "byos.history.v1"] {
            assert!(
                !oldest.read.contains(name)
                    && !oldest.write.contains(name)
                    && !oldest.maintain.contains(name),
                "oldest_supported {backend:?} must remain non-BYOS"
            );
        }
    }
}

#[test]
fn byos_policy_shipping_library_evaluates_guarded_activation_sequence() {
    let steps = [
        CutoverRequest {
            feature: "byos.namespace.v1".into(),
            phase: CutoverPhase::Expand,
            roles: Default::default(),
            write_requirement: None,
            offline_client_policy: OfflineClientPolicy::BlockUnknownWork,
        },
        CutoverRequest {
            feature: "byos.namespace.v1".into(),
            phase: CutoverPhase::Migrate,
            roles: Default::default(),
            write_requirement: None,
            offline_client_policy: OfflineClientPolicy::BlockUnknownWork,
        },
        CutoverRequest {
            feature: "byos.history.v1".into(),
            phase: CutoverPhase::Expand,
            roles: Default::default(),
            write_requirement: None,
            offline_client_policy: OfflineClientPolicy::BlockUnknownWork,
        },
        CutoverRequest {
            feature: "byos.history.v1".into(),
            phase: CutoverPhase::Migrate,
            roles: Default::default(),
            write_requirement: None,
            offline_client_policy: OfflineClientPolicy::BlockUnknownWork,
        },
        CutoverRequest {
            feature: "byos.namespace.v1".into(),
            phase: CutoverPhase::Activate,
            roles: [
                CapabilityRole::Read,
                CapabilityRole::Write,
                CapabilityRole::Maintain,
            ]
            .into(),
            write_requirement: Some(2),
            offline_client_policy: OfflineClientPolicy::AcceptFence,
        },
    ];
    for backend in [MetadataBackend::Postgres, MetadataBackend::RedisCompatible] {
        let actor = ClientCapabilities::for_backend(backend);
        let mut policy = VolumeProtocol::baseline();
        let shared = CutoverSharedState {
            remote_head_version: 0,
            checkpoint_version: 0,
            checkpoint_ready: true,
            available_checkpoints: vec![policy.requirements.checkpoint],
            snapshot_or_gc_active: false,
            active_maintenance_detail: None,
        };
        for step in &steps {
            let report = evaluate_cutover_readiness(
                &policy,
                step,
                &actor,
                &[],
                &CutoverLocalState::default(),
                &shared,
            );
            assert!(report.is_ready(), "{backend:?}: {:?}", report.blockers);
            policy = report.proposed.expect("proposed protocol");
            policy.epoch = report.next_epoch;
        }
        assert!(policy.byos_activated());
        assert_eq!(policy.write_requirement, 2);

        // Safeguard: deactivation/rollback remains refused after activation.
        let deactivate = CutoverRequest {
            feature: "byos.namespace.v1".into(),
            phase: CutoverPhase::Deactivate,
            roles: [
                CapabilityRole::Read,
                CapabilityRole::Write,
                CapabilityRole::Maintain,
            ]
            .into(),
            write_requirement: Some(1),
            offline_client_policy: OfflineClientPolicy::AcceptFence,
        };
        let blocked = evaluate_cutover_readiness(
            &policy,
            &deactivate,
            &actor,
            &[],
            &CutoverLocalState::default(),
            &shared,
        );
        assert!(!blocked.is_ready());
        assert!(blocked.proposed.is_none());

        // Unrelated feature cutovers remain allowed after BYOS activation while
        // preserving both BYOS capabilities and the level-2 floor.
        let mut future_actor = actor.clone();
        future_actor.read.insert("metadata.future_feature.v1");
        for (phase, roles) in [
            (CutoverPhase::Expand, Default::default()),
            (CutoverPhase::Migrate, Default::default()),
            (CutoverPhase::Activate, [CapabilityRole::Read].into()),
            (CutoverPhase::Deactivate, Default::default()),
            (CutoverPhase::Deactivate, Default::default()),
            (CutoverPhase::Contract, Default::default()),
        ] {
            let unrelated = CutoverRequest {
                feature: "metadata.future_feature.v1".into(),
                phase,
                roles,
                write_requirement: None,
                offline_client_policy: OfflineClientPolicy::AcceptFence,
            };
            let report = evaluate_cutover_readiness(
                &policy,
                &unrelated,
                &future_actor,
                &[],
                &CutoverLocalState::default(),
                &shared,
            );
            assert!(
                report.is_ready(),
                "{backend:?} {phase:?}: {:?}",
                report.blockers
            );
            policy = report.proposed.expect("proposed protocol");
            policy.epoch = report.next_epoch;
            assert!(policy.byos_activated());
            assert_eq!(policy.write_requirement, 2);
        }
    }
}
