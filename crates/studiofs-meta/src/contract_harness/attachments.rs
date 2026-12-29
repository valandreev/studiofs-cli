//! Disposable shared volumes for the external attachment contract. Activation
//! exists only in test-byos builds, which release profiles refuse.

use super::contract_format_info;
use crate::compat::ClientCapabilities;
use crate::engine::MetaFormat;
use crate::schema::{FormatInfo, shared_metadata_config};
use crate::shared_metadata::lifecycle::crypto::validate_volume_crypto_provisioning;
use crate::volume_protocol::{
    CapabilityRole, CutoverBlocker, CutoverLocalState, CutoverPhase, CutoverRequest,
    OfflineClientPolicy,
};
use crate::{MetaResult, RedbMetaEngine, connect_shared_metadata_admin};
use std::path::Path;

/// Provisions one ordinary volume on a disposable loopback server. Returns its
/// format and the serving checkpoint that seeds each client.
///
/// # Errors
///
/// Returns the first backend or local fixture failure.
///
/// # Panics
///
/// Panics unless the server is addressed as 127.0.0.1.
pub async fn provision_attachment_volume(
    dsn: &str,
    seed: &Path,
) -> MetaResult<(FormatInfo, Vec<u8>)> {
    let host = url::Url::parse(dsn).ok();
    let host = host.as_ref().and_then(url::Url::host_str);
    assert_eq!(host, Some("127.0.0.1"), "a disposable server is required");
    let mut admin = connect_shared_metadata_admin(dsn).await?;
    admin.backend.provision_schema().await?;
    let mut format = contract_format_info("attachments");
    format.uuid = uuid::Uuid::new_v4().to_string();
    format.name = format!("attachments-{}", format.uuid);
    format.data_prefix = format!("{}/objects/", format.name);
    let identity = validate_volume_crypto_provisioning(format.block_size, &format.encryption)
        .expect("fixture encryption is valid");
    let id = admin
        .backend
        .create_volume(
            &format.name,
            &format.uuid,
            format.encryption.enabled,
            &identity,
        )
        .await?;
    format.metadata = shared_metadata_config(&admin.metadata_dsn, id);
    let local = RedbMetaEngine::open(seed)?;
    local.set_format_info(&format)?;
    local.init_root(0, 0)?;
    let checkpoint = local.export_serving_checkpoint_bytes()?;
    let encoded = serde_json::to_vec(&format).expect("fixture format serializes");
    admin
        .backend
        .seed_initial_metadata_state(id, &checkpoint, &encoded)
        .await?;
    admin.backend.abort().await;
    Ok((format, checkpoint))
}

fn step(
    feature: &str,
    phase: CutoverPhase,
    roles: &[CapabilityRole],
    offline_client_policy: OfflineClientPolicy,
) -> CutoverRequest {
    CutoverRequest {
        feature: feature.into(),
        phase,
        roles: roles.iter().copied().collect(),
        write_requirement: None,
        offline_client_policy,
    }
}

/// Whether a mount has published the serving checkpoint that activation needs.
/// A volume created by the CLI has none until then.
///
/// # Errors
///
/// Returns the first backend failure.
///
/// # Panics
///
/// Panics if the format does not name a shared volume.
pub async fn attachment_checkpoint_published(dsn: &str, format: &FormatInfo) -> MetaResult<bool> {
    let mut admin = connect_shared_metadata_admin(dsn).await?;
    let report = admin
        .backend
        .inspect_feature_cutover(
            format.metadata.shared_volume_id().expect("shared volume"),
            &format.uuid,
            &step(
                "byos.namespace.v1",
                CutoverPhase::Expand,
                &[],
                OfflineClientPolicy::BlockUnknownWork,
            ),
            &ClientCapabilities::for_backend(format.metadata.backend),
            &CutoverLocalState::default(),
        )
        .await?;
    admin.backend.abort().await;
    Ok(!report
        .blockers
        .iter()
        .any(|blocker| matches!(blocker, CutoverBlocker::MissingCompatibleCheckpoint { .. })))
}

/// Runs the irreversible policy cutover that admits external attachments.
///
/// # Errors
///
/// Returns the first refused cutover step.
///
/// # Panics
///
/// Panics if the format does not name a shared volume.
pub async fn activate_attachments(dsn: &str, format: &FormatInfo) -> MetaResult<()> {
    let mut admin = connect_shared_metadata_admin(dsn).await?;
    let id = format.metadata.shared_volume_id().expect("shared volume");
    let actor = ClientCapabilities::for_backend(format.metadata.backend);
    let mut steps = Vec::new();
    for name in ["byos.namespace.v1", "byos.history.v1"] {
        for phase in [CutoverPhase::Expand, CutoverPhase::Migrate] {
            steps.push(step(
                name,
                phase,
                &[],
                OfflineClientPolicy::BlockUnknownWork,
            ));
        }
    }
    steps.push(step(
        "byos.namespace.v1",
        CutoverPhase::Activate,
        &[
            CapabilityRole::Read,
            CapabilityRole::Write,
            CapabilityRole::Maintain,
        ],
        OfflineClientPolicy::AcceptFence,
    ));
    let mut epoch = None;
    for request in &steps {
        let report = admin
            .backend
            .execute_feature_cutover(
                id,
                &format.uuid,
                epoch,
                request,
                &actor,
                "attachments-test",
                &CutoverLocalState::default(),
            )
            .await?;
        epoch = Some(report.next_epoch);
    }
    admin.backend.abort().await;
    Ok(())
}
