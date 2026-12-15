//! Backend-neutral client session lifecycle, heartbeats, policy-epoch
//! revalidation, and single-flight refresh (SFS-1035).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use uuid::Uuid;

use crate::client_sessions::SessionCapabilities;
use crate::compat::{ClientCapabilities, Operation, VolumeRequirements};
use crate::engine::{MetaError, MetaResult};
use crate::schema::MetadataBackend;
use crate::shared_metadata::{
    PublicationFence, RemoteCallContext, SessionLease as PortSessionLease,
    SessionRegistrationRequest, SharedMetadataError, SharedSessionPort, SharedVolumeBootstrapPort,
};
use crate::version::{CLIENT_RELEASE, SHARED_WRITE_REQUIREMENT};
use crate::volume_protocol::VolumeProtocol;

/// Interval between background client session heartbeats.
pub(crate) const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);
/// Minimum backoff after a failed refresh before publication retries.
pub(crate) const FAILED_REFRESH_BACKOFF: Duration = Duration::from_millis(250);
/// Server-enforced lease TTL for registered client sessions.
pub(crate) const LEASE_TTL: Duration = Duration::from_secs(60);
/// Retention window before expired sessions become eligible for pruning.
pub(crate) const INACTIVE_SESSION_RETENTION: Duration = Duration::from_secs(86_400);
/// Maximum expired sessions pruned per opportunistic registration sweep.
pub(crate) const PRUNE_INACTIVE_BATCH_LIMIT: usize = 128;

/// Test hook run before refresh network I/O, used to force refresh interleavings.
#[cfg(test)]
pub(crate) static REFRESH_IO_HOOK: Mutex<Option<Arc<dyn Fn() + Send + Sync>>> = Mutex::new(None);

/// Role used when evaluating volume protocol compatibility for a client session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SessionRole {
    Mount,
    Maintenance,
}

/// Result of validating a volume's protocol policy for a given [`SessionRole`].
#[derive(Debug, Clone)]
pub(crate) enum PolicyValidation {
    /// The validated epoch (0 without a policy row) and the policy publication
    /// negotiates event encodings against.
    Compatible(i64, Arc<VolumeProtocol>),
    /// The volume's protocol policy rejects this client binary for the role.
    Incompatible(MetaError),
}

/// Error returned by a session registration or renewal heartbeat.
#[derive(Debug)]
pub(crate) enum HeartbeatError {
    /// Ownership or fencing token diverged; caller should rotate to a fresh identity.
    Fenced,
    /// Any other transport, deadline, or storage failure.
    Other(MetaError),
}

impl HeartbeatError {
    pub(crate) fn into_meta_error(self) -> MetaError {
        match self {
            Self::Fenced => MetaError::Storage("client session ownership changed".into()),
            Self::Other(error) => error,
        }
    }
}

/// Error returned when stamping a publication fence inside a backend transaction.
#[derive(Debug)]
pub(crate) enum StampError {
    /// The session lease expired, was closed, or its fencing token advanced.
    SessionInactive,
    /// The volume policy epoch advanced after this session validated it.
    PolicyStale { expected: i64, found: i64 },
    /// Any other backend error.
    Other(MetaError),
}

impl From<MetaError> for StampError {
    fn from(error: MetaError) -> Self {
        Self::Other(error)
    }
}

impl StampError {
    pub(crate) fn into_meta_error(self) -> MetaError {
        match self {
            Self::SessionInactive => {
                MetaError::Storage("publication client session is inactive".into())
            }
            Self::PolicyStale { expected, found } => {
                let (Ok(expected), Ok(found)) = (u64::try_from(expected), u64::try_from(found))
                else {
                    return MetaError::Storage("shared policy epoch is negative".into());
                };
                crate::volume_protocol::ProtocolRejection::EpochConflict { expected, found }.into()
            }
            Self::Other(error) => error,
        }
    }
}

/// Builds the current binary's declared [`SessionCapabilities`].
pub(crate) fn current_session_capabilities(backend: MetadataBackend) -> SessionCapabilities {
    let capabilities = session_backend_capabilities(backend);
    SessionCapabilities {
        volume_format_min: capabilities.volume_format.min_supported,
        volume_format_max: capabilities.volume_format.current,
        write_requirement_max: SHARED_WRITE_REQUIREMENT.current,
        read: capabilities.read.into_iter().map(str::to_owned).collect(),
        write: capabilities.write.into_iter().map(str::to_owned).collect(),
        maintain: capabilities
            .maintain
            .into_iter()
            .map(str::to_owned)
            .collect(),
    }
}

fn session_backend_capabilities(backend: MetadataBackend) -> ClientCapabilities {
    ClientCapabilities::for_backend(backend)
}

#[test]
fn session_capabilities_match_non_postgres_backend() {
    let backend = MetadataBackend::RedbLocal;
    let capabilities = session_backend_capabilities(backend);
    assert_eq!(capabilities, ClientCapabilities::for_backend(backend));
    assert!(capabilities.schema_components.is_empty());
    evaluate_protocol_for_role(
        &VolumeProtocol::baseline_for(backend),
        SessionRole::Mount,
        backend,
    )
    .expect("session policy must accept the local backend schema profile");
}

/// Encodes [`current_session_capabilities`] as JSON for backends that persist it as text/JSONB.
pub(crate) fn encode_session_capabilities_json(backend: MetadataBackend) -> MetaResult<String> {
    serde_json::to_string(&current_session_capabilities(backend))
        .map_err(|error| MetaError::Serialization(error.to_string()))
}

/// Evaluates whether `protocol` allows this binary to operate in `role`.
pub(crate) fn evaluate_protocol_for_role(
    protocol: &VolumeProtocol,
    role: SessionRole,
    backend: MetadataBackend,
) -> Result<(), MetaError> {
    let required_ops: &[Operation] = match role {
        SessionRole::Mount => &[
            Operation::Bootstrap,
            Operation::Replay,
            Operation::Publication,
        ],
        SessionRole::Maintenance => &[
            Operation::Bootstrap,
            Operation::Replay,
            Operation::Maintenance,
        ],
    };
    protocol.check_operations_with_client(
        &session_backend_capabilities(backend),
        VolumeRequirements::baseline_for(backend),
        None,
        &BTreeMap::new(),
        required_ops,
    )
}

/// Formats 5 and 6 need a publication session to install the first policy during adoption.
pub(crate) fn missing_policy_validation(format: Option<u16>) -> PolicyValidation {
    match format {
        Some(5 | 6) => PolicyValidation::Compatible(0, Arc::new(VolumeProtocol::baseline())),
        _ => PolicyValidation::Incompatible(
            crate::volume_protocol::ProtocolRejection::Missing.into(),
        ),
    }
}

/// Validates a volume's protocol policy through [`SharedVolumeBootstrapPort`].
///
/// Undecodable or structurally invalid policy records (for example an unknown
/// future policy field or negative epoch) are reported as
/// [`PolicyValidation::Incompatible`] so background session heartbeats stay
/// alive at epoch 0 while publication refuses with the typed error.
pub(crate) async fn validate_volume_protocol_via_port(
    bootstrap: &dyn SharedVolumeBootstrapPort,
    volume_id: i64,
    role: SessionRole,
    backend: MetadataBackend,
    ctx: &RemoteCallContext,
) -> MetaResult<PolicyValidation> {
    let protocol = match bootstrap.read_volume_protocol(volume_id, ctx).await {
        Ok(protocol) => protocol,
        Err(
            error @ (SharedMetadataError::UpgradeRequired { .. }
            | SharedMetadataError::RepairRequired { .. }
            | SharedMetadataError::ProtocolRejected(_)
            | SharedMetadataError::NeedsMigration { .. }
            | SharedMetadataError::PublicationFenced(_)
            | SharedMetadataError::Integrity { .. }),
        ) => {
            return Ok(PolicyValidation::Incompatible(error.into_meta_error()));
        }
        Err(error) => return Err(error.into_meta_error()),
    };
    let Some(protocol) = protocol else {
        let identity = bootstrap
            .resolve_volume(volume_id, ctx)
            .await
            .map_err(SharedMetadataError::into_meta_error)?;
        return Ok(missing_policy_validation(Some(
            identity.metadata_format_version,
        )));
    };
    let epoch = i64::try_from(protocol.epoch)
        .map_err(|_| MetaError::Storage("volume policy epoch exceeds BIGINT".into()))?;
    match evaluate_protocol_for_role(&protocol, role, backend) {
        Ok(()) => Ok(PolicyValidation::Compatible(epoch, Arc::new(protocol))),
        Err(error) => Ok(PolicyValidation::Incompatible(error)),
    }
}

/// Process-local identity pair `(session_id, owner)` for one client session.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct SessionOwner {
    id: Uuid,
    id_text: String,
    owner: String,
}

impl SessionOwner {
    pub(crate) fn new() -> Self {
        let id = Uuid::new_v4();
        Self {
            id,
            id_text: id.to_string(),
            owner: Uuid::new_v4().to_string(),
        }
    }

    pub(crate) fn uuid(&self) -> Uuid {
        self.id
    }

    pub(crate) fn id(&self) -> &str {
        &self.id_text
    }

    pub(crate) fn owner(&self) -> &str {
        &self.owner
    }
}

/// Active client session lease paired with the validated volume protocol policy.
#[derive(Clone)]
pub(crate) struct ManagedSessionLease {
    owner: SessionOwner,
    lease: PortSessionLease,
    /// Epoch of `protocol`; a stamp under any other epoch is stale.
    validated_epoch: i64,
    protocol: Arc<VolumeProtocol>,
    #[cfg(test)]
    policy_epoch: i64,
}

impl ManagedSessionLease {
    pub(crate) fn from_parts(
        owner: SessionOwner,
        lease: PortSessionLease,
        validated_epoch: i64,
        protocol: Arc<VolumeProtocol>,
        #[cfg(test)] policy_epoch: i64,
    ) -> Self {
        Self {
            owner,
            lease,
            validated_epoch,
            protocol,
            #[cfg(test)]
            policy_epoch,
        }
    }

    pub(crate) fn token(&self) -> i64 {
        self.lease.fencing_token
    }

    pub(crate) fn validated_epoch(&self) -> i64 {
        self.validated_epoch
    }

    pub(crate) fn port_lease(&self) -> &PortSessionLease {
        &self.lease
    }

    /// Policy this lease validated. After a successful stamp it is the
    /// volume's current policy for the rest of the transaction's checks.
    pub(crate) fn protocol(&self) -> &VolumeProtocol {
        &self.protocol
    }

    pub(crate) fn owner(&self) -> &SessionOwner {
        &self.owner
    }

    #[cfg(test)]
    pub(crate) fn policy_epoch(&self) -> i64 {
        self.policy_epoch
    }

    /// Builds a server-enforced [`PublicationFence`] for [`crate::shared_metadata::SharedEventLogPort::publish_event_batch`].
    pub(crate) fn to_publication_fence(
        &self,
        expected_format_version: u16,
        write_requirement: u16,
    ) -> MetaResult<PublicationFence> {
        let policy_epoch = u64::try_from(self.validated_epoch)
            .map_err(|_| MetaError::Storage("validated policy epoch is negative".into()))?;
        Ok(PublicationFence {
            expected_format_version,
            write_requirement,
            policy_epoch,
            session_id: self.owner.uuid(),
            session_owner: self.owner.owner().to_owned(),
            session_fencing_token: self.lease.fencing_token,
        })
    }
}

/// Registers (`expected_lease == None`) or renews (`expected_lease == Some(...)`)
/// a session through [`SharedSessionPort`] + [`SharedVolumeBootstrapPort`].
///
/// Never stamps an unvalidated `policy_epoch`; if the volume's policy is
/// incompatible, returns the compatibility error alongside the lease so
/// background heartbeats stay alive at their last validated epoch while
/// publication refuses with the typed error.
pub(crate) async fn heartbeat_via_port(
    owner: &SessionOwner,
    session_port: &dyn SharedSessionPort,
    bootstrap_port: &dyn SharedVolumeBootstrapPort,
    volume_id: i64,
    expected_lease: Option<&PortSessionLease>,
    backend: MetadataBackend,
    ctx: &RemoteCallContext,
) -> Result<(ManagedSessionLease, Option<MetaError>), HeartbeatError> {
    let (validated_epoch, protocol, policy_error) = match validate_volume_protocol_via_port(
        bootstrap_port,
        volume_id,
        SessionRole::Mount,
        backend,
        ctx,
    )
    .await
    {
        Ok(PolicyValidation::Compatible(epoch, protocol)) => (epoch, protocol, None),
        // Publication refuses with `policy_error` before it uses this lease.
        Ok(PolicyValidation::Incompatible(error)) => (
            0,
            Arc::new(VolumeProtocol::baseline_for(backend)),
            Some(error),
        ),
        Err(error) => return Err(HeartbeatError::Other(error)),
    };
    let validated_epoch_u64 = u64::try_from(validated_epoch)
        .map_err(|_| HeartbeatError::Other(MetaError::Storage("policy epoch negative".into())))?;

    let port_lease = match expected_lease {
        None => {
            let request = SessionRegistrationRequest {
                volume_id,
                session_id: owner.uuid(),
                owner: owner.owner().to_owned(),
                build: CLIENT_RELEASE.to_owned(),
                capabilities: current_session_capabilities(backend),
                policy_epoch: validated_epoch_u64,
                ttl: LEASE_TTL,
            };
            session_port
                .register_session(&request, ctx)
                .await
                .map_err(|error| match error {
                    SharedMetadataError::LeaseLost { .. } => HeartbeatError::Fenced,
                    other => HeartbeatError::Other(other.into_meta_error()),
                })?
        }
        Some(existing) => session_port
            .renew_session(volume_id, existing, validated_epoch_u64, LEASE_TTL, ctx)
            .await
            .map_err(|error| match error {
                SharedMetadataError::LeaseLost { .. } => HeartbeatError::Fenced,
                other => HeartbeatError::Other(other.into_meta_error()),
            })?,
    };

    if expected_lease.is_none() {
        // Opportunistic bounded retention sweep on initial registration.
        let _ = session_port
            .prune_expired_sessions(
                volume_id,
                INACTIVE_SESSION_RETENTION,
                PRUNE_INACTIVE_BATCH_LIMIT,
                ctx,
            )
            .await;
    }

    #[cfg(test)]
    let policy_epoch = i64::try_from(port_lease.policy_epoch).unwrap_or(i64::MAX);

    Ok((
        ManagedSessionLease {
            owner: owner.clone(),
            lease: port_lease,
            validated_epoch,
            protocol,
            #[cfg(test)]
            policy_epoch,
        },
        policy_error,
    ))
}

/// Mutable state for one mounted client's session lifecycle.
pub(crate) struct ClientSessionState {
    owner: SessionOwner,
    lease: Option<ManagedSessionLease>,
    next_heartbeat: Option<Instant>,
    retry_after: Option<Instant>,
    registration_attempted: bool,
    closed: bool,
    last_error: Option<MetaError>,
    policy_error: Option<MetaError>,
}

impl Default for ClientSessionState {
    fn default() -> Self {
        Self::new()
    }
}

impl ClientSessionState {
    pub(crate) fn new() -> Self {
        Self {
            owner: SessionOwner::new(),
            lease: None,
            next_heartbeat: None,
            retry_after: None,
            registration_attempted: false,
            closed: false,
            last_error: None,
            policy_error: None,
        }
    }
}

/// Mode controlling fast-path reuse and error handling during session refresh.
#[derive(Clone, Copy)]
pub(crate) enum RefreshMode<'a> {
    Background,
    Publication,
    /// Refresh past `stale` unless a concurrent refresh already replaced it.
    ForcePublication(&'a ManagedSessionLease),
}

/// Single-flight manager for a client's session lease and policy-epoch revalidation.
///
/// Lock order: acquire `refresh_lock` before `state`; never hold `state` across
/// network I/O; `release_session` never acquires `refresh_lock` so close is
/// never blocked by in-flight heartbeats.
pub(crate) struct ClientSessionManager {
    backend: MetadataBackend,
    state: Mutex<ClientSessionState>,
    refresh_lock: Mutex<()>,
}

impl ClientSessionManager {
    pub(crate) fn new(backend: MetadataBackend) -> Self {
        Self {
            backend,
            state: Mutex::new(ClientSessionState::new()),
            refresh_lock: Mutex::new(()),
        }
    }

    /// Invalidates the next-heartbeat schedule when a reconnected or observed
    /// volume policy changes epoch or re-enables write compatibility.
    pub(crate) fn observe_session_policy(&self, epoch: u64, write_allowed: bool) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if (write_allowed && state.policy_error.is_some())
            || (state.policy_error.is_none()
                && state
                    .lease
                    .as_ref()
                    .is_some_and(|lease| lease.protocol.epoch != epoch))
        {
            state.next_heartbeat = None;
        }
    }

    /// Single-flight session registration/renewal driven by [`SharedSessionPort`]
    /// and [`SharedVolumeBootstrapPort`].
    #[expect(
        clippy::too_many_arguments,
        reason = "backend-neutral single-flight refresh coordinates ports, shutdown, and caller runner"
    )]
    pub(crate) fn refresh_session<R>(
        &self,
        session_port: Arc<dyn SharedSessionPort>,
        bootstrap_port: Arc<dyn SharedVolumeBootstrapPort>,
        volume_id: i64,
        command_timeout: Duration,
        shutdown: &AtomicBool,
        mode: RefreshMode<'_>,
        run_async: R,
    ) -> MetaResult<ManagedSessionLease>
    where
        R: Fn(
            std::pin::Pin<
                Box<
                    dyn std::future::Future<
                            Output = MetaResult<(
                                SessionOwner,
                                (ManagedSessionLease, Option<MetaError>),
                            )>,
                        > + Send,
                >,
            >,
        ) -> MetaResult<(SessionOwner, (ManagedSessionLease, Option<MetaError>))>,
    {
        // Single-flight: concurrent refreshes would fence each other and race
        // their state writes. Waiters re-check the fast path below and reuse
        // the lease the previous refresh produced. `release_session` never
        // takes this guard, so close is not blocked by in-flight I/O.
        let _refresh = self
            .refresh_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (initial_owner, expected_lease) = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.closed || shutdown.load(Ordering::Acquire) {
                return Err(MetaError::WorkerShutdownCancelled);
            }
            let now = Instant::now();
            match mode {
                RefreshMode::Background => {
                    if state.next_heartbeat.is_some_and(|next| now < next) {
                        if let Some(lease) = state.lease.clone() {
                            return Ok(lease);
                        }
                        return Err(state.last_error.clone().unwrap_or_else(|| {
                            MetaError::RemoteUnavailable(
                                "client session refresh is backing off".into(),
                            )
                        }));
                    }
                }
                RefreshMode::Publication => {
                    if state.next_heartbeat.is_some_and(|next| now < next)
                        && let Some(lease) = state.lease.clone()
                    {
                        if let Some(policy_error) = state.policy_error.clone() {
                            return Err(policy_error);
                        }
                        return Ok(lease);
                    }
                    if state.lease.is_none() && state.retry_after.is_some_and(|retry| now < retry) {
                        return Err(state.last_error.clone().unwrap_or_else(|| {
                            MetaError::RemoteUnavailable(
                                "client session refresh is backing off".into(),
                            )
                        }));
                    }
                }
                RefreshMode::ForcePublication(stale) => {
                    if state.next_heartbeat.is_some_and(|next| now < next)
                        && let Some(lease) = state.lease.clone()
                        && (lease.owner != stale.owner || lease.token() != stale.token())
                    {
                        if let Some(policy_error) = state.policy_error.clone() {
                            return Err(policy_error);
                        }
                        return Ok(lease);
                    }
                }
            }
            state.registration_attempted = true;
            (
                state.owner.clone(),
                state.lease.as_ref().map(|lease| lease.port_lease().clone()),
            )
        };

        #[cfg(test)]
        if let Some(hook) = REFRESH_IO_HOOK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
        {
            hook();
        }

        // Never hold `state` across remote network I/O.
        let session_port_for_io = Arc::clone(&session_port);
        let bootstrap_port_for_io = Arc::clone(&bootstrap_port);
        let backend = self.backend;
        let network_result = run_async(Box::pin(async move {
            let ctx = RemoteCallContext::with_timeout(
                command_timeout,
                tokio_util::sync::CancellationToken::new(),
            );
            match heartbeat_via_port(
                &initial_owner,
                session_port_for_io.as_ref(),
                bootstrap_port_for_io.as_ref(),
                volume_id,
                expected_lease.as_ref(),
                backend,
                &ctx,
            )
            .await
            {
                Ok(ok) => Ok((initial_owner, ok)),
                Err(HeartbeatError::Fenced) => {
                    // Generation diverged (e.g., ambiguous timeout bumped server token).
                    // Close the diverged owner and rotate to a fresh session identity.
                    let _ = session_port_for_io
                        .close_session(volume_id, initial_owner.uuid(), initial_owner.owner(), &ctx)
                        .await;
                    let rotated = SessionOwner::new();
                    let ok = heartbeat_via_port(
                        &rotated,
                        session_port_for_io.as_ref(),
                        bootstrap_port_for_io.as_ref(),
                        volume_id,
                        None,
                        backend,
                        &ctx,
                    )
                    .await
                    .map_err(HeartbeatError::into_meta_error)?;
                    Ok((rotated, ok))
                }
                Err(HeartbeatError::Other(error)) => Err(error),
            }
        }));

        let (close_orphan, result) = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let shutting_down = state.closed || shutdown.load(Ordering::Acquire);
            if shutting_down {
                let orphan = match &network_result {
                    Ok((used_owner, _)) => Some(used_owner.clone()),
                    Err(_) => None,
                };
                (orphan, Err(MetaError::WorkerShutdownCancelled))
            } else {
                let now = Instant::now();
                match network_result {
                    Ok((used_owner, (lease, policy_error))) => {
                        state.owner = used_owner;
                        state.lease = Some(lease.clone());
                        state.next_heartbeat = Some(now + HEARTBEAT_INTERVAL);
                        state.retry_after = None;
                        state.last_error = None;
                        state.policy_error = policy_error.clone();
                        let out = if !matches!(mode, RefreshMode::Background) {
                            if let Some(error) = policy_error {
                                Err(error)
                            } else {
                                Ok(lease)
                            }
                        } else {
                            Ok(lease)
                        };
                        (None, out)
                    }
                    Err(error) => {
                        tracing::debug!(%error, "client session heartbeat deferred");
                        state.next_heartbeat = Some(now + HEARTBEAT_INTERVAL);
                        state.retry_after = Some(now + FAILED_REFRESH_BACKOFF);
                        state.last_error = Some(error.clone());
                        (None, Err(error))
                    }
                }
            }
        };

        if let Some(orphan) = close_orphan {
            let timeout = command_timeout.min(Duration::from_secs(2));
            let _ = run_async(Box::pin(async move {
                let ctx = RemoteCallContext::with_timeout(
                    timeout,
                    tokio_util::sync::CancellationToken::new(),
                );
                let _ = session_port
                    .close_session(volume_id, orphan.uuid(), orphan.owner(), &ctx)
                    .await;
                Err(MetaError::WorkerShutdownCancelled)
            }));
        }
        result
    }

    /// Marks the session closed and attempts a bounded remote close through [`SharedSessionPort`].
    pub(crate) fn release_session<R>(
        &self,
        session_port: Arc<dyn SharedSessionPort>,
        volume_id: i64,
        deadline: Instant,
        run_close: R,
    ) where
        R: FnOnce(
            std::pin::Pin<Box<dyn std::future::Future<Output = MetaResult<()>> + Send>>,
        ) -> MetaResult<()>,
    {
        let (owner, should_close) = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.closed = true;
            let should_close = state.registration_attempted || state.lease.is_some();
            state.lease = None;
            (state.owner.clone(), should_close)
        };
        if !should_close {
            return;
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return;
        }
        let result = run_close(Box::pin(async move {
            let ctx = RemoteCallContext::with_timeout(
                remaining,
                tokio_util::sync::CancellationToken::new(),
            );
            tokio::time::timeout(
                remaining,
                session_port.close_session(volume_id, owner.uuid(), owner.owner(), &ctx),
            )
            .await
            .map_err(|_| MetaError::Timeout("release client session".into()))?
            .map_err(SharedMetadataError::into_meta_error)
        }));
        if let Err(error) = result {
            tracing::debug!(%error, "client session will expire on the server clock");
        }
    }
}
