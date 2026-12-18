//! Mounted acceptance for the metadata controller access gate.
//!
//! The controller (PostgreSQL or Valkey) is an access fuse. One scenario per
//! backend proves, against the run's own Compose services:
//!
//! 1. a running mount survives a controller outage longer than two access
//!    rechecks and keeps accepting writes;
//! 2. a cold mount is refused while the controller is unreachable; on Valkey,
//!    denying only channel subscription (`resetchannels`) is not a revocation
//!    and the mount keeps working;
//! 3. revoking the client's credentials unmounts the running mount by itself,
//!    and a cold mount is then refused as access denied;
//! 4. after access is restored, the write accepted just before revocation (while
//!    object storage was down, so still unpublished) survives the remount and
//!    publishes to a peer.
//!
//! Credentials are changed through the container's admin channel: PostgreSQL's
//! trusted unix socket, and `valkey-cli` inside the Valkey container. They are
//! always restored, so later scenarios in the same run see the fixture account.

use super::*;
use crate::infra::{VALKEY_FIXTURE_USER, VALKEY_SERVICE_NAME};

/// PostgreSQL scenario name.
pub const METADATA_ACCESS_REVOCATION_POSTGRES: &str = "mounted-metadata-access-revocation-postgres";
/// Valkey scenario name.
pub const METADATA_ACCESS_REVOCATION_VALKEY: &str = "mounted-metadata-access-revocation-valkey";

const SUMMARY_FILE: &str = "access-revocation-summary.json";
const WRITER: &str = "client-a";
const PEER: &str = "client-b";
const OUTAGE_FILE: &str = "access-gate-outage.txt";
const OUTAGE_PAYLOAD: &[u8] = b"accepted while the metadata controller was down\n";
const PARTIAL_DENIAL_FILE: &str = "access-gate-partial-denial.txt";
const PARTIAL_DENIAL_PAYLOAD: &[u8] = b"accepted while channel subscription was denied\n";
const PENDING_FILE: &str = "access-gate-pending.txt";
const PENDING_PAYLOAD: &[u8] = b"accepted before revocation, published after restore\n";
/// The product rechecks access once per 15 s heartbeat; hold an outage across two.
const OUTAGE_HOLD: Duration = Duration::from_secs(35);
/// One heartbeat plus a bounded connect, with generous slack for slow hosts.
const REVOCATION_UNMOUNT_TIMEOUT: Duration = Duration::from_secs(120);
const PUBLICATION_TIMEOUT: Duration = Duration::from_secs(120);
const POLL: Duration = Duration::from_millis(250);
const REVOKED_SECRET: &str = "sfs-e2e-revoked";
const FIXTURE_SECRET: &str = "studiofs";
const UNAVAILABLE_MESSAGE: &str = "metadata controller unavailable; mount refused";
const DENIED_MESSAGE: &str = "access to volume metadata was revoked/denied";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::scenario) enum MetadataAccessRevocation {
    Postgres,
    Valkey,
}

impl MetadataAccessRevocation {
    fn name(self) -> &'static str {
        match self {
            Self::Postgres => METADATA_ACCESS_REVOCATION_POSTGRES,
            Self::Valkey => METADATA_ACCESS_REVOCATION_VALKEY,
        }
    }

    fn service(self) -> &'static str {
        match self {
            Self::Postgres => POSTGRES_SERVICE_NAME,
            Self::Valkey => VALKEY_SERVICE_NAME,
        }
    }

    /// Replaces the fixture account's secret through the admin channel.
    fn set_secret(
        self,
        compose: &ComposeServiceControl,
        current: &str,
        next: &str,
    ) -> Result<(), ScenarioError> {
        match self {
            Self::Postgres => {
                let sql = format!("ALTER ROLE studiofs PASSWORD '{next}'");
                compose.exec_service(
                    POSTGRES_SERVICE_NAME,
                    &[
                        "psql",
                        "--username",
                        "studiofs",
                        "--dbname",
                        "studiofs",
                        "--command",
                        &sql,
                    ],
                    &SystemCommandExecutor,
                )?;
            }
            Self::Valkey => {
                valkey_acl_setuser(compose, current, &["resetpass", &format!(">{next}")])?
            }
        }
        Ok(())
    }

    pub(super) fn revoke(self, compose: &ComposeServiceControl) -> Result<(), ScenarioError> {
        self.set_secret(compose, FIXTURE_SECRET, REVOKED_SECRET)
    }

    /// Restores the fixture secret. Valkey's ACL lives only in memory and comes
    /// from the container command, so a restart is the fallback.
    pub(super) fn restore(self, compose: &ComposeServiceControl) -> Result<(), ScenarioError> {
        match self.set_secret(compose, REVOKED_SECRET, FIXTURE_SECRET) {
            Ok(()) => Ok(()),
            Err(error) if self == Self::Valkey => {
                eprintln!("access revocation: ACL restore failed ({error}); restarting Valkey");
                compose.stop_service(VALKEY_SERVICE_NAME, &SystemCommandExecutor)?;
                compose.start_service(VALKEY_SERVICE_NAME, &SystemCommandExecutor)?;
                Ok(())
            }
            Err(error) => Err(error),
        }
    }
}

/// Runs `ACL SETUSER` for the fixture user through the Valkey container.
fn valkey_acl_setuser(
    compose: &ComposeServiceControl,
    password: &str,
    rules: &[&str],
) -> Result<(), ScenarioError> {
    let mut args = vec![
        "valkey-cli",
        "--user",
        VALKEY_FIXTURE_USER,
        "--pass",
        password,
        "--no-auth-warning",
        "ACL",
        "SETUSER",
        VALKEY_FIXTURE_USER,
    ];
    args.extend_from_slice(rules);
    let reply = compose.exec_service(VALKEY_SERVICE_NAME, &args, &SystemCommandExecutor)?;
    // valkey-cli exits 0 on an error reply; only `OK` proves the change.
    if reply.trim() != "OK" {
        return Err(scenario_io(
            "Valkey refused ACL SETUSER for the fixture user",
        ));
    }
    Ok(())
}

/// Puts back the channel permission a partial denial removed; a restart is the
/// fallback because the ACL comes from the container command.
fn restore_valkey_channels(compose: &ComposeServiceControl) -> Result<(), ScenarioError> {
    if let Err(error) = valkey_acl_setuser(compose, FIXTURE_SECRET, &["allchannels"]) {
        eprintln!("access revocation: channel restore failed ({error}); restarting Valkey");
        compose.stop_service(VALKEY_SERVICE_NAME, &SystemCommandExecutor)?;
        compose.start_service(VALKEY_SERVICE_NAME, &SystemCommandExecutor)?;
    }
    Ok(())
}

impl Scenario for MetadataAccessRevocation {
    fn definition(&self) -> ScenarioDefinition {
        ScenarioDefinition {
            name: self.name(),
            description: match self {
                Self::Postgres => {
                    "PostgreSQL controller access gate: outage tolerance, cold-mount refusal, unmount on revoked credentials, publication after restore"
                }
                Self::Valkey => {
                    "Valkey controller access gate: outage tolerance, cold-mount refusal, unmount on revoked ACL credentials, publication after restore"
                }
            },
            requires_studiofs_bin: true,
        }
    }

    fn setup(&self, context: &ScenarioContext) -> Result<(), ScenarioError> {
        fs::create_dir_all(&context.scenario_dir)?;
        Ok(())
    }

    fn run(&self, context: &ScenarioContext) -> Result<(), ScenarioError> {
        let Some(config) = &context.client_controller_config else {
            return Err(ScenarioError::MissingComposeInfrastructure);
        };
        let compose = compose_control_from_manifest(context)?;
        let mut controller =
            MultiClientController::new(config.clone(), SystemClientProcessExecutor);
        let mut state = Restore::default();
        let result = self.probe(context, &compose, &mut controller, &mut state);

        let mut recovery_errors = Vec::new();
        if state.revoked
            && let Err(error) = self.restore(&compose)
        {
            recovery_errors.push(format!("restore credentials: {error}"));
        }
        if state.channels_denied
            && let Err(error) = restore_valkey_channels(&compose)
        {
            recovery_errors.push(format!("restore channel permission: {error}"));
        }
        for service in state.stopped.drain(..) {
            if let Err(error) = compose.start_service(service, &SystemCommandExecutor) {
                recovery_errors.push(format!("restart {service}: {error}"));
            }
        }
        if state.bootstrapped
            && let Err(error) = controller.unmount_all()
        {
            recovery_errors.push(format!("unmount clients: {error}"));
        }
        match (result, recovery_errors.is_empty()) {
            (Ok(()), true) => Ok(()),
            (Err(error), true) => Err(error),
            (Ok(()), false) => Err(scenario_io(&recovery_errors.join("; "))),
            (Err(error), false) => Err(scenario_io(&format!(
                "{error}; recovery also failed: {}",
                recovery_errors.join("; ")
            ))),
        }
    }

    fn validate(&self, context: &ScenarioContext) -> Result<Vec<String>, ScenarioError> {
        let summary: serde_json::Value =
            serde_json::from_slice(&fs::read(context.scenario_dir.join(SUMMARY_FILE))?)?;
        validate_summary(&summary).map_err(|error| scenario_io(&error))?;
        Ok(vec![format!(
            "artifacts/scenarios/{}/{SUMMARY_FILE}",
            self.name()
        )])
    }

    fn cleanup(&self, _context: &ScenarioContext) -> Result<(), ScenarioError> {
        Ok(())
    }

    fn supported_meta_backends(&self) -> &'static [MetaBackend] {
        match self {
            Self::Postgres => &[MetaBackend::Postgres],
            Self::Valkey => &[MetaBackend::Valkey],
        }
    }
}

/// What the run changed and must put back, whatever the outcome.
#[derive(Default)]
struct Restore {
    bootstrapped: bool,
    revoked: bool,
    channels_denied: bool,
    stopped: Vec<&'static str>,
}

impl Restore {
    fn stop(
        &mut self,
        compose: &ComposeServiceControl,
        service: &'static str,
    ) -> Result<(), ScenarioError> {
        // A stop can change the service state even when it returns an error.
        self.stopped.push(service);
        compose.stop_service(service, &SystemCommandExecutor)?;
        Ok(())
    }

    fn start(
        &mut self,
        compose: &ComposeServiceControl,
        service: &'static str,
    ) -> Result<(), ScenarioError> {
        compose.start_service(service, &SystemCommandExecutor)?;
        self.stopped.retain(|stopped| *stopped != service);
        Ok(())
    }
}

type Controller = MultiClientController<SystemClientProcessExecutor>;

impl MetadataAccessRevocation {
    fn probe(
        self,
        context: &ScenarioContext,
        compose: &ComposeServiceControl,
        controller: &mut Controller,
        state: &mut Restore,
    ) -> Result<(), ScenarioError> {
        let service = self.service();
        controller.bootstrap_volume(VolumeBootstrapOptions {
            client_names: vec![WRITER.into(), PEER.into()],
            clean_existing_local_metadata: true,
        })?;
        state.bootstrapped = true;
        controller.mount_all()?;
        let mount = |client: &str| -> Result<PathBuf, ScenarioError> {
            controller
                .clients()
                .into_iter()
                .find(|spec| spec.name == client)
                .map(|spec| spec.mount_point.clone())
                .ok_or_else(|| scenario_io(&format!("{client} was not bootstrapped")))
        };
        let writer_mount = mount(WRITER)?;
        let peer_mount = mount(PEER)?;

        // 1. A controller outage does not interrupt a running mount.
        state.stop(compose, service)?;
        bounded_mounted_write(
            writer_mount.join(OUTAGE_FILE),
            OUTAGE_PAYLOAD.to_vec(),
            "write during controller outage",
            MOUNTED_WRITE_READBACK_TIMEOUT,
        )?;
        expect_alive_for(controller, WRITER, OUTAGE_HOLD)?;
        wait_for_mounted_payload_readback(
            &writer_mount.join(OUTAGE_FILE),
            OUTAGE_PAYLOAD,
            MOUNTED_WRITE_READBACK_TIMEOUT,
            POLL,
        )?;
        eprintln!("access revocation: running mount survived a {OUTAGE_HOLD:?} controller outage");

        // 2. A cold mount is refused while the controller is unreachable.
        controller.unmount(PEER)?;
        let unavailable = expect_mount_refused(controller, PEER, UNAVAILABLE_MESSAGE)?;
        state.start(compose, service)?;
        eprintln!("access revocation: cold mount refused while the controller was down");

        // 2b. Valkey: denying only channel subscription is not a revocation.
        let partial_denial_survived = if self == Self::Valkey {
            state.channels_denied = true;
            valkey_acl_setuser(compose, FIXTURE_SECRET, &["resetchannels"])?;
            bounded_mounted_write(
                writer_mount.join(PARTIAL_DENIAL_FILE),
                PARTIAL_DENIAL_PAYLOAD.to_vec(),
                "write while channels are denied",
                MOUNTED_WRITE_READBACK_TIMEOUT,
            )?;
            expect_alive_for(controller, WRITER, OUTAGE_HOLD)?;
            restore_valkey_channels(compose)?;
            state.channels_denied = false;
            eprintln!(
                "access revocation: mount survived a {OUTAGE_HOLD:?} channel-only ACL denial"
            );
            Some(true)
        } else {
            None
        };

        // 3. Revocation unmounts the running mount; its pending write stays local.
        state.stop(compose, RUSTFS_SERVICE_NAME)?;
        bounded_mounted_write(
            writer_mount.join(PENDING_FILE),
            PENDING_PAYLOAD.to_vec(),
            "write before revocation",
            MOUNTED_WRITE_READBACK_TIMEOUT,
        )?;
        state.revoked = true;
        self.revoke(compose)?;
        let revoked_at = Instant::now();
        let exit_status = wait_for_self_exit(controller, WRITER, REVOCATION_UNMOUNT_TIMEOUT)?;
        let unmount_ms = revoked_at.elapsed().as_millis();
        let denied = expect_mount_refused(controller, WRITER, DENIED_MESSAGE)?;
        eprintln!("access revocation: revoked mount exited after {unmount_ms} ms; remount refused");

        // 4. Restored access remounts with the pending write, which then publishes.
        self.restore(compose)?;
        state.revoked = false;
        controller.remount(WRITER)?;
        let local = wait_for_mounted_payload_readback(
            &writer_mount.join(PENDING_FILE),
            PENDING_PAYLOAD,
            MOUNTED_WRITE_READBACK_TIMEOUT,
            POLL,
        )?;
        state.start(compose, RUSTFS_SERVICE_NAME)?;
        controller.remount(PEER)?;
        let published = wait_for_mounted_payload_readback(
            &peer_mount.join(PENDING_FILE),
            PENDING_PAYLOAD,
            PUBLICATION_TIMEOUT,
            POLL,
        )?;
        let peer_outage = wait_for_mounted_payload_readback(
            &peer_mount.join(OUTAGE_FILE),
            OUTAGE_PAYLOAD,
            PUBLICATION_TIMEOUT,
            POLL,
        )?;
        if partial_denial_survived.is_some() {
            wait_for_mounted_payload_readback(
                &peer_mount.join(PARTIAL_DENIAL_FILE),
                PARTIAL_DENIAL_PAYLOAD,
                PUBLICATION_TIMEOUT,
                POLL,
            )?;
        }
        eprintln!("access revocation: pending write survived revocation and reached the peer");

        let summary = json!({
            "scenario": self.name(),
            "run_id": context.run_id,
            "controller": service,
            "outage_mount_survived": true,
            "outage_hold_ms": OUTAGE_HOLD.as_millis(),
            "partial_denial_mount_survived": partial_denial_survived,
            "cold_mount_refused_unavailable": unavailable,
            "revoked_mount_exited": true,
            "revoked_mount_exit_status": exit_status,
            "revocation_unmount_ms": unmount_ms,
            "cold_mount_refused_denied": denied,
            "pending_sha256_local": bytes_sha256(&local),
            "pending_sha256_peer": bytes_sha256(&published),
            "outage_sha256_peer": bytes_sha256(&peer_outage),
            "expected_pending_sha256": bytes_sha256(PENDING_PAYLOAD),
            "expected_outage_sha256": bytes_sha256(OUTAGE_PAYLOAD),
        });
        fs::write(
            context.scenario_dir.join(SUMMARY_FILE),
            serde_json::to_vec_pretty(&summary)?,
        )?;
        Ok(())
    }
}

/// Fails if the client's mount process exits within `hold`.
fn expect_alive_for(
    controller: &mut Controller,
    client: &str,
    hold: Duration,
) -> Result<(), ScenarioError> {
    let deadline = Instant::now() + hold;
    while Instant::now() < deadline {
        if let Some(status) = controller.mount_process_exit(client)? {
            return Err(scenario_io(&format!(
                "{client} mount exited with status {status} during a controller outage"
            )));
        }
        std::thread::sleep(POLL);
    }
    Ok(())
}

/// Waits for the client's mount process to exit on its own.
fn wait_for_self_exit(
    controller: &mut Controller,
    client: &str,
    timeout: Duration,
) -> Result<i32, ScenarioError> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = controller.mount_process_exit(client)? {
            return Ok(status);
        }
        if Instant::now() >= deadline {
            return Err(scenario_io(&format!(
                "{client} mount was still running {timeout:?} after its credentials were revoked"
            )));
        }
        std::thread::sleep(POLL);
    }
}

/// Requires a mount attempt to fail and its client logs to name `message`.
fn expect_mount_refused(
    controller: &mut Controller,
    client: &str,
    message: &str,
) -> Result<bool, ScenarioError> {
    let spec = controller
        .clients()
        .into_iter()
        .find(|spec| spec.name == client)
        .cloned()
        .ok_or_else(|| scenario_io(&format!("{client} was not bootstrapped")))?;
    let logs = [spec.stderr_log, spec.tracing_log];
    let offsets = logs.each_ref().map(|path| log_len(path));
    match controller.remount(client) {
        Ok(()) => Err(scenario_io(&format!(
            "{client} mounted although it expected refusal: {message}"
        ))),
        Err(ClientControllerError::CommandFailed { .. }) => {
            if logs
                .iter()
                .zip(offsets)
                .any(|(path, offset)| log_since(path, offset).contains(message))
            {
                Ok(true)
            } else {
                Err(scenario_io(&format!(
                    "{client} mount failed without the expected refusal: {message}"
                )))
            }
        }
        Err(error) => Err(error.into()),
    }
}

fn log_len(path: &Path) -> u64 {
    fs::metadata(path).map_or(0, |metadata| metadata.len())
}

fn log_since(path: &Path, offset: u64) -> String {
    let Ok(mut file) = fs::File::open(path) else {
        return String::new();
    };
    let mut text = Vec::new();
    if file.seek(SeekFrom::Start(offset)).is_err() || file.read_to_end(&mut text).is_err() {
        return String::new();
    }
    String::from_utf8_lossy(&text).into_owned()
}

fn validate_summary(summary: &serde_json::Value) -> Result<(), String> {
    let flags = [
        "outage_mount_survived",
        "cold_mount_refused_unavailable",
        "revoked_mount_exited",
        "cold_mount_refused_denied",
    ];
    if let Some(flag) = flags.iter().find(|flag| summary[**flag] != true) {
        return Err(format!("access revocation summary: {flag} is not true"));
    }
    if summary["controller"] == VALKEY_SERVICE_NAME
        && summary["partial_denial_mount_survived"] != true
    {
        return Err("access revocation summary: channel-only denial was not survived".to_owned());
    }
    let expected_pending = &summary["expected_pending_sha256"];
    if summary["pending_sha256_local"] != *expected_pending
        || summary["pending_sha256_peer"] != *expected_pending
        || summary["outage_sha256_peer"] != summary["expected_outage_sha256"]
    {
        return Err("access revocation summary: payload digests do not match".to_owned());
    }
    Ok(())
}

fn scenario_io(message: &str) -> ScenarioError {
    ScenarioError::Io(io::Error::other(message.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn passing() -> serde_json::Value {
        json!({
            "outage_mount_survived": true,
            "cold_mount_refused_unavailable": true,
            "revoked_mount_exited": true,
            "cold_mount_refused_denied": true,
            "pending_sha256_local": "p",
            "pending_sha256_peer": "p",
            "expected_pending_sha256": "p",
            "outage_sha256_peer": "o",
            "expected_outage_sha256": "o",
        })
    }

    #[test]
    fn validate_summary_requires_every_gate_and_matching_digests() {
        assert!(validate_summary(&passing()).is_ok());
        for flag in ["outage_mount_survived", "cold_mount_refused_denied"] {
            let mut failed = passing();
            failed[flag] = json!(false);
            assert!(validate_summary(&failed).is_err(), "{flag}");
        }
        let mut lost = passing();
        lost["pending_sha256_peer"] = json!("other");
        assert!(validate_summary(&lost).is_err());

        let mut valkey = passing();
        valkey["controller"] = json!(VALKEY_SERVICE_NAME);
        assert!(validate_summary(&valkey).is_err());
        valkey["partial_denial_mount_survived"] = json!(true);
        assert!(validate_summary(&valkey).is_ok());
    }

    #[test]
    fn log_since_reads_only_text_appended_after_the_offset() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stderr.log");
        fs::write(
            &path,
            "old refusal: access to volume metadata was revoked/denied\n",
        )
        .unwrap();
        let offset = log_len(&path);
        assert!(!log_since(&path, offset).contains(DENIED_MESSAGE));
        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        file.write_all(b"Error: metadata controller unavailable; mount refused\n")
            .unwrap();
        assert!(log_since(&path, offset).contains(UNAVAILABLE_MESSAGE));
        assert_eq!(log_since(&dir.path().join("missing.log"), 0), "");
    }

    #[test]
    fn each_kind_runs_only_on_its_backend() {
        assert_eq!(
            MetadataAccessRevocation::Postgres.supported_meta_backends(),
            &[MetaBackend::Postgres]
        );
        assert_eq!(
            MetadataAccessRevocation::Valkey.supported_meta_backends(),
            &[MetaBackend::Valkey]
        );
    }
}
