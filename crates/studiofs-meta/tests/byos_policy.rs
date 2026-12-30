//! Integration tests link the shipping library without cfg(test).
#[cfg(feature = "test-byos")]
#[test]
fn byos_policy_test_build_advertises_both_capabilities() {
    let actor = studiofs_meta::compat::ClientCapabilities::current();
    for name in ["byos.namespace.v1", "byos.history.v1"] {
        assert!(
            actor.read.contains(name)
                && actor.write.contains(name)
                && actor.maintain.contains(name)
        );
    }
}
#[cfg(not(feature = "test-byos"))]
mod shipping {
    use studiofs_meta::compat::ClientCapabilities;
    use studiofs_meta::volume_protocol::{
        CapabilityRole, CutoverLocalState, CutoverPhase, CutoverRequest, CutoverSharedState,
        FeatureState, OfflineClientPolicy, VolumeProtocol, evaluate_cutover_readiness,
    };

    #[test]
    fn byos_policy_shipping_library_refuses_even_a_self_declared_actor() {
        let mut actor = ClientCapabilities::current();
        let mut current = VolumeProtocol::baseline();
        for name in ["byos.namespace.v1", "byos.history.v1"] {
            actor.read.insert(name);
            actor.write.insert(name);
            actor.maintain.insert(name);
            current
                .requirements
                .features
                .insert(name.into(), FeatureState::Compatible);
        }
        let request = CutoverRequest {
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
        };
        let shared = CutoverSharedState {
            remote_head_version: 0,
            checkpoint_version: 0,
            checkpoint_ready: false,
            available_checkpoints: vec![],
            snapshot_or_gc_active: false,
            active_maintenance_detail: None,
        };
        let report = evaluate_cutover_readiness(
            &current,
            &request,
            &actor,
            &[],
            &CutoverLocalState::default(),
            &shared,
        );
        assert!(!report.is_ready());
        assert!(report.proposed.is_none());
        assert_eq!(report.next_epoch, current.epoch);
        assert!(
            report
                .blockers
                .iter()
                .any(|b| b.to_string().contains("BYOS is unavailable"))
        );
    }
}
