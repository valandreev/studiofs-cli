use std::sync::Arc;
use std::time::{Duration, Instant};

use jiff::Timestamp;
use tokio_postgres::{GenericClient, Row, Transaction, types::ToSql};
use uuid::Uuid;

use super::PgMetaEngine;
use super::runtime::PgConnectionPool;
use super::sql;
#[cfg(test)]
use super::volume_protocol::PUBLICATION_WRITE_REQUIREMENT;
use crate::client_sessions::ClientSession;
use crate::engine::{MetaError, MetaResult};
use crate::schema::MetadataBackend;
use crate::shared_metadata::replication::sessions;
#[cfg(test)]
pub(super) use crate::shared_metadata::replication::sessions::REFRESH_IO_HOOK;
pub(super) use crate::shared_metadata::replication::sessions::{
    ClientSessionManager, HEARTBEAT_INTERVAL, HeartbeatError, ManagedSessionLease as SessionLease,
    PolicyValidation, RefreshMode, SessionOwner, SessionRole, StampError,
};
use crate::version::CLIENT_RELEASE;
use crate::volume_protocol::VolumeProtocol;

const LEASE_SECONDS: i32 = 60;
pub(super) const INACTIVE_SESSION_RETENTION_SECONDS: i32 = 86_400;
const PRUNE_INACTIVE_BATCH_LIMIT: i64 = 128;

pub(super) const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS client_sessions (
        vol BIGINT NOT NULL REFERENCES volumes(vol) ON DELETE CASCADE,
        session_id TEXT NOT NULL,
        owner TEXT NOT NULL,
        build TEXT NOT NULL,
        capabilities JSONB NOT NULL,
        policy_epoch BIGINT NOT NULL CHECK (policy_epoch >= 0),
        fencing_token BIGINT NOT NULL CHECK (fencing_token > 0),
        heartbeat_at TIMESTAMPTZ NOT NULL,
        lease_expires_at TIMESTAMPTZ NOT NULL,
        PRIMARY KEY (vol, session_id)
    );
    CREATE INDEX IF NOT EXISTS idx_client_sessions_vol_lease_expires_at
        ON client_sessions (vol, lease_expires_at);";

pub(super) const SELECT_VOLUME_PROTOCOL_FOR_SESSION: &str = "
    SELECT p.policy_epoch,
           COALESCE(m.write_requirement, 1::SMALLINT),
           p.requirements::TEXT
    FROM volume_protocol p
    LEFT JOIN metadata_state m ON m.vol = p.vol
    WHERE p.vol = $1";

pub(super) const REGISTER: &str = "
    WITH observed AS MATERIALIZED (SELECT clock_timestamp() AS now_ts)
    INSERT INTO client_sessions (
        vol, session_id, owner, build, capabilities, policy_epoch,
        fencing_token, heartbeat_at, lease_expires_at
    )
    SELECT $1, $2, $3, $4, $5::TEXT::JSONB, $6,
           1, observed.now_ts, observed.now_ts + ($7::INT * interval '1 second')
    FROM observed
    ON CONFLICT (vol, session_id) DO NOTHING
    RETURNING fencing_token, policy_epoch, lease_expires_at";

pub(super) const RENEW: &str = "
    WITH observed AS MATERIALIZED (SELECT clock_timestamp() AS now_ts)
    UPDATE client_sessions AS s
    SET fencing_token = s.fencing_token
            + CASE WHEN s.lease_expires_at <= observed.now_ts THEN 1 ELSE 0 END,
        heartbeat_at = observed.now_ts,
        lease_expires_at = observed.now_ts + ($6::INT * interval '1 second'),
        policy_epoch = GREATEST(s.policy_epoch, $5)
    FROM observed
    WHERE s.vol = $1 AND s.session_id = $2 AND s.owner = $3 AND s.fencing_token = $4
    RETURNING s.fencing_token, s.policy_epoch, s.lease_expires_at";

#[cfg(test)]
const RELEASE_LEASE: &str = "
    WITH observed AS MATERIALIZED (SELECT clock_timestamp() AS now_ts)
    UPDATE client_sessions AS s
    SET lease_expires_at = observed.now_ts,
        fencing_token = s.fencing_token + 1,
        owner = ''
    FROM observed
    WHERE s.vol = $1 AND s.session_id = $2 AND s.owner = $3 AND s.fencing_token = $4";

pub(super) const CLOSE_OWNER: &str = "
    WITH observed AS MATERIALIZED (SELECT clock_timestamp() AS now_ts)
    INSERT INTO client_sessions AS s (
        vol, session_id, owner, build, capabilities, policy_epoch,
        fencing_token, heartbeat_at, lease_expires_at
    )
    SELECT $1, $2, '', $4, $5::TEXT::JSONB, 0, 1, observed.now_ts, observed.now_ts
    FROM observed
    ON CONFLICT (vol, session_id) DO UPDATE
    SET lease_expires_at = EXCLUDED.lease_expires_at,
        fencing_token = s.fencing_token + 1,
        owner = ''
    WHERE s.owner = $3";

const DELETE_SHORT_LIVED: &str = "
    DELETE FROM client_sessions
    WHERE vol = $1 AND session_id = $2 AND owner = $3 AND fencing_token = $4";

pub(super) const PRUNE_EXPIRED: &str = "
    WITH observed AS MATERIALIZED (SELECT clock_timestamp() AS now_ts),
    expired AS (
        SELECT s.vol, s.session_id
        FROM client_sessions s CROSS JOIN observed
        WHERE s.vol = $1
          AND s.lease_expires_at < observed.now_ts - ($2::INT * interval '1 second')
        ORDER BY s.lease_expires_at ASC
        LIMIT $3
    )
    DELETE FROM client_sessions s
    USING expired, observed
    WHERE s.vol = expired.vol AND s.session_id = expired.session_id
      -- Rechecked on the latest row version so a concurrent renewal survives.
      AND s.lease_expires_at < observed.now_ts - ($2::INT * interval '1 second')";

pub(super) fn classify_session_pg_error(context: &str, error: tokio_postgres::Error) -> MetaError {
    if error.code().is_some_and(|code| code.code() == "42P01") {
        return MetaError::Storage(format!(
            "{context} failed: client_sessions schema is missing (SQLSTATE 42P01); stop mounts and janitors, then run `studiofs mupdate <volume> --dry-run` (add `--repair-schema` to restore dropped tables)"
        ));
    }
    PgMetaEngine::classify_pg_error(context, error)
}

pub(super) fn encode_capabilities() -> MetaResult<String> {
    sessions::encode_session_capabilities_json(MetadataBackend::Postgres)
}

pub(super) fn evaluate_protocol_for_role(
    protocol: &VolumeProtocol,
    role: SessionRole,
) -> MetaResult<()> {
    sessions::evaluate_protocol_for_role(protocol, role, MetadataBackend::Postgres)
}

pub(super) async fn validate_volume_protocol_for_role<C: GenericClient + Sync>(
    client: &C,
    volume: i64,
    role: SessionRole,
) -> MetaResult<PolicyValidation> {
    let row = client
        .query_opt(SELECT_VOLUME_PROTOCOL_FOR_SESSION, &[&volume])
        .await
        .map_err(|error| classify_session_pg_error("read volume protocol for session", error))?;
    let Some(row) = row else {
        let format = client
            .query_opt(super::sql::SELECT_METADATA_FORMAT_VERSION, &[&volume])
            .await
            .map_err(|error| classify_session_pg_error("read session volume format", error))?
            .and_then(|row| row.get::<_, Option<i16>>(0))
            .and_then(|version| u16::try_from(version).ok());
        return Ok(sessions::missing_policy_validation(format));
    };
    let epoch: i64 = row.get(0);
    let write_requirement: i16 = row.get(1);
    let requirements: String = row.get(2);
    let protocol = match VolumeProtocol::decode(epoch, write_requirement, &requirements) {
        Ok(protocol) => protocol,
        Err(error) => return Ok(PolicyValidation::Incompatible(error)),
    };
    match evaluate_protocol_for_role(&protocol, role) {
        Ok(()) => Ok(PolicyValidation::Compatible(epoch, Arc::new(protocol))),
        Err(error) => Ok(PolicyValidation::Incompatible(error)),
    }
}

/// Registers a client session row (INSERT-only) and returns the token, epoch, and expiry
/// or `None` when the session was already registered/closed by another owner.
#[expect(
    clippy::too_many_arguments,
    reason = "mirrors REGISTER SQL bind parameters"
)]
pub(super) async fn register_session_row<C: GenericClient + Sync>(
    client: &C,
    volume: i64,
    session_id: &str,
    owner: &str,
    build: &str,
    capabilities_json: &str,
    validated_epoch: i64,
    lease_seconds: i32,
) -> MetaResult<Option<(i64, i64, Timestamp)>> {
    let row = client
        .query_opt(
            REGISTER,
            &[
                &volume,
                &session_id,
                &owner,
                &build,
                &capabilities_json,
                &validated_epoch,
                &lease_seconds,
            ],
        )
        .await
        .map_err(|error| classify_session_pg_error("register client session", error))?;
    row.map(|row| Ok((row.get(0), row.get(1), super::read_pg_time(&row, 2)?)))
        .transpose()
}

/// Renews an active client session row (fenced UPDATE-only) and returns
/// the token, epoch, and expiry or `None` when ownership/token changed.
pub(super) async fn renew_session_row<C: GenericClient + Sync>(
    client: &C,
    volume: i64,
    session_id: &str,
    owner: &str,
    expected_token: i64,
    validated_epoch: i64,
    lease_seconds: i32,
) -> MetaResult<Option<(i64, i64, Timestamp)>> {
    let row = client
        .query_opt(
            RENEW,
            &[
                &volume,
                &session_id,
                &owner,
                &expected_token,
                &validated_epoch,
                &lease_seconds,
            ],
        )
        .await
        .map_err(|error| classify_session_pg_error("refresh client session", error))?;
    row.map(|row| Ok((row.get(0), row.get(1), super::read_pg_time(&row, 2)?)))
        .transpose()
}

/// Permanently closes a client session owner row.
pub(super) async fn close_session_row<C: GenericClient + Sync>(
    client: &C,
    volume: i64,
    session_id: &str,
    owner: &str,
    build: &str,
    capabilities_json: &str,
) -> MetaResult<()> {
    client
        .execute(
            CLOSE_OWNER,
            &[&volume, &session_id, &owner, &build, &capabilities_json],
        )
        .await
        .map_err(|error| classify_session_pg_error("close client session", error))?;
    Ok(())
}

/// Prunes expired `client_sessions` rows older than `retention_seconds` in a
/// single bounded batch up to `limit`.
pub(super) async fn prune_expired_client_sessions_with_limit<C: GenericClient + Sync>(
    client: &C,
    volume: i64,
    retention_seconds: i32,
    limit: i64,
) -> MetaResult<u64> {
    client
        .execute(PRUNE_EXPIRED, &[&volume, &retention_seconds, &limit])
        .await
        .map_err(|error| classify_session_pg_error("prune expired client sessions", error))
}

/// Prunes expired `client_sessions` rows older than `retention_seconds` in a
/// single bounded batch. Preserves recently expired sessions for inspection.
pub(super) async fn prune_expired_client_sessions<C: GenericClient + Sync>(
    client: &C,
    volume: i64,
    retention_seconds: i32,
) -> MetaResult<u64> {
    prune_expired_client_sessions_with_limit(
        client,
        volume,
        retention_seconds,
        PRUNE_INACTIVE_BATCH_LIMIT,
    )
    .await
}

impl SessionOwner {
    pub(super) async fn heartbeat_on_pool(
        &self,
        pool: Arc<PgConnectionPool>,
        timeout: Duration,
        volume: i64,
        expected_token: Option<i64>,
        role: SessionRole,
    ) -> Result<(SessionLease, Option<MetaError>), HeartbeatError> {
        let owner = self.clone();
        let outcome = PgMetaEngine::with_postgres_client_timeout(
            pool,
            timeout,
            "refresh client session",
            move |client| {
                Box::pin(async move {
                    match owner.heartbeat(client, volume, expected_token, role).await {
                        Ok(ok) => Ok(Ok(ok)),
                        Err(HeartbeatError::Fenced) => Ok(Err(HeartbeatError::Fenced)),
                        Err(HeartbeatError::Other(error)) => Err(error),
                    }
                })
            },
        )
        .await;
        match outcome {
            Ok(inner) => inner,
            Err(error) => Err(HeartbeatError::Other(error)),
        }
    }

    /// Registers (`expected_token == None`, INSERT-only) or renews
    /// (`expected_token == Some(token)`, strictly fenced UPDATE-only) this
    /// session. Never stamps an unvalidated `policy_epoch`; if the volume's
    /// policy is incompatible, returns the compatibility error alongside the
    /// lease so background heartbeats stay alive at their last validated epoch
    /// while publication refuses with the typed error.
    pub(super) async fn heartbeat<C: GenericClient + Sync>(
        &self,
        client: &C,
        volume: i64,
        expected_token: Option<i64>,
        role: SessionRole,
    ) -> Result<(SessionLease, Option<MetaError>), HeartbeatError> {
        let (validated_epoch, protocol, policy_error) =
            match validate_volume_protocol_for_role(client, volume, role).await {
                Ok(PolicyValidation::Compatible(epoch, protocol)) => (epoch, protocol, None),
                // Publication refuses with `policy_error` before it uses this lease.
                Ok(PolicyValidation::Incompatible(error)) => {
                    (0, Arc::new(VolumeProtocol::baseline()), Some(error))
                }
                Err(error) => return Err(HeartbeatError::Other(error)),
            };
        let id_text = self.id().to_owned();
        let owner_text = self.owner().to_owned();
        let (fencing_token, returned_epoch, expires_at) = match expected_token {
            None => {
                let capabilities = encode_capabilities().map_err(HeartbeatError::Other)?;
                register_session_row(
                    client,
                    volume,
                    &id_text,
                    &owner_text,
                    CLIENT_RELEASE,
                    &capabilities,
                    validated_epoch,
                    LEASE_SECONDS,
                )
                .await
                .map_err(HeartbeatError::Other)?
                .ok_or(HeartbeatError::Fenced)?
            }
            Some(token) => renew_session_row(
                client,
                volume,
                &id_text,
                &owner_text,
                token,
                validated_epoch,
                LEASE_SECONDS,
            )
            .await
            .map_err(HeartbeatError::Other)?
            .ok_or(HeartbeatError::Fenced)?,
        };
        if expected_token.is_none() {
            // Opportunistic bounded retention sweep on initial registration.
            let _ =
                prune_expired_client_sessions(client, volume, INACTIVE_SESSION_RETENTION_SECONDS)
                    .await;
        }
        let port_lease = crate::shared_metadata::SessionLease {
            session_id: self.uuid(),
            owner: self.owner().to_owned(),
            fencing_token,
            policy_epoch: u64::try_from(returned_epoch).unwrap_or_default(),
            expires_at,
        };
        Ok((
            SessionLease::from_parts(
                self.clone(),
                port_lease,
                validated_epoch,
                protocol,
                #[cfg(test)]
                returned_epoch,
            ),
            policy_error,
        ))
    }

    /// Permanently closes this owner so neither delayed initial registration
    /// nor delayed renewals can resurrect it.
    pub(super) async fn close<C: GenericClient + Sync>(
        &self,
        client: &C,
        volume: i64,
    ) -> MetaResult<()> {
        let capabilities = encode_capabilities()?;
        close_session_row(
            client,
            volume,
            self.id(),
            self.owner(),
            CLIENT_RELEASE,
            &capabilities,
        )
        .await
    }

    pub(super) async fn close_on_pool(
        &self,
        pool: Arc<PgConnectionPool>,
        timeout: Duration,
        volume: i64,
    ) -> MetaResult<()> {
        let owner = self.clone();
        PgMetaEngine::with_postgres_client_timeout(
            pool,
            timeout,
            "close client session",
            move |client| Box::pin(async move { owner.close(client, volume).await }),
        )
        .await
    }
}

impl SessionLease {
    /// Releases this exact generation; a stale token cannot release a newer one.
    #[cfg(test)]
    pub(super) async fn release<C: GenericClient + Sync>(
        &self,
        client: &C,
        volume: i64,
    ) -> MetaResult<()> {
        let id = self.owner().id();
        let owner = self.owner().owner();
        let token = self.token();
        client
            .execute(RELEASE_LEASE, &[&volume, &id, &owner, &token])
            .await
            .map_err(|error| classify_session_pg_error("release client session", error))?;
        Ok(())
    }

    async fn delete_short_lived<C: GenericClient + Sync>(
        &self,
        client: &C,
        volume: i64,
    ) -> MetaResult<()> {
        let id = self.owner().id();
        let owner = self.owner().owner();
        let token = self.token();
        client
            .execute(DELETE_SHORT_LIVED, &[&volume, &id, &owner, &token])
            .await
            .map_err(|error| classify_session_pg_error("remove publication session", error))?;
        Ok(())
    }

    pub(super) async fn stamp_checked(
        &self,
        tx: &Transaction<'_>,
        volume: i64,
    ) -> Result<(), StampError> {
        stamp_publication_session(
            tx,
            volume,
            self.owner().id(),
            self.owner().owner(),
            self.token(),
            self.validated_epoch(),
        )
        .await
    }

    #[cfg(test)]
    pub(super) async fn stamp_and_bump(
        &self,
        tx: &Transaction<'_>,
        volume: i64,
        format: i16,
        payload_bytes: i64,
    ) -> Result<Option<Row>, StampError> {
        let id = self.owner().id();
        let owner = self.owner().owner();
        let token = self.token();
        let epoch = self.validated_epoch();
        let row = stamp_query(
            tx,
            sql::STAMP_AND_BUMP_METADATA_VERSION,
            epoch,
            &[
                &volume,
                &id,
                &owner,
                &token,
                &epoch,
                &format,
                &payload_bytes,
                &PUBLICATION_WRITE_REQUIREMENT,
            ],
        )
        .await?;
        Ok(stamped_state_row(row))
    }

    pub(super) async fn stamp(&self, tx: &Transaction<'_>, volume: i64) -> MetaResult<()> {
        self.stamp_checked(tx, volume)
            .await
            .map_err(StampError::into_meta_error)
    }
}

pub(super) async fn stamp_publication_session(
    tx: &Transaction<'_>,
    volume: i64,
    id: &str,
    owner: &str,
    token: i64,
    epoch: i64,
) -> Result<(), StampError> {
    stamp_query(
        tx,
        sql::STAMP_PUBLICATION_SESSION,
        epoch,
        &[&volume, &id, &owner, &token, &epoch],
    )
    .await
    .map(|_| ())
}

async fn stamp_query(
    tx: &Transaction<'_>,
    query: &str,
    epoch: i64,
    params: &[&(dyn ToSql + Sync)],
) -> Result<Row, StampError> {
    let row = tx.query_opt(query, params).await.map_err(|error| {
        StampError::Other(classify_session_pg_error(
            "stamp publication session and check publication state",
            error,
        ))
    })?;
    classify_stamp_row(row, epoch)
}

pub(super) fn classify_stamp_row(row: Option<Row>, epoch: i64) -> Result<Row, StampError> {
    let row = row.ok_or(StampError::SessionInactive)?;
    if !row.get::<_, bool>("lease_active") {
        return Err(StampError::SessionInactive);
    }
    if !row.get::<_, bool>("policy_current") {
        return Err(StampError::PolicyStale {
            expected: epoch,
            found: row.get("current_epoch"),
        });
    }
    Ok(row)
}

/// A passed stamp joins the bumped or locked `metadata_state` row. Its
/// `version` column is NULL when the stamp passed but no row matched the
/// publication predicate.
#[cfg(test)]
fn stamped_state_row(row: Row) -> Option<Row> {
    row.get::<_, Option<i64>>("version").map(|_| row)
}

/// A short-lived session for a command publishing within one transaction.
pub struct PublicationSession(SessionLease);

impl PublicationSession {
    /// Validate the volume policy, register, and stamp a session for this
    /// transaction.
    ///
    /// # Errors
    ///
    /// Returns `UpgradeRequired` / `RepairRequired` if the volume's policy is
    /// incompatible with this binary, or a classified PostgreSQL error if
    /// registration or stamping fails.
    pub async fn begin(tx: &Transaction<'_>, volume: i64) -> MetaResult<Self> {
        let (validated_epoch, protocol) =
            match validate_volume_protocol_for_role(tx, volume, SessionRole::Mount).await? {
                PolicyValidation::Compatible(epoch, protocol) => (epoch, protocol),
                PolicyValidation::Incompatible(error) => return Err(error),
            };
        let owner = SessionOwner::new();
        let capabilities = encode_capabilities()?;
        let id = owner.id().to_owned();
        let owner_text = owner.owner().to_owned();
        let row = tx
            .query_opt(
                REGISTER,
                &[
                    &volume,
                    &id,
                    &owner_text,
                    &CLIENT_RELEASE,
                    &capabilities,
                    &validated_epoch,
                    &LEASE_SECONDS,
                ],
            )
            .await
            .map_err(|error| classify_session_pg_error("register publication session", error))?
            .ok_or_else(|| MetaError::Storage("publication session identity conflict".into()))?;
        let fencing_token: i64 = row.get(0);
        let returned_epoch: i64 = row.get(1);
        let port_lease = crate::shared_metadata::SessionLease {
            session_id: owner.uuid(),
            owner: owner.owner().to_owned(),
            fencing_token,
            policy_epoch: u64::try_from(returned_epoch).unwrap_or_default(),
            expires_at: super::read_pg_time(&row, 2)?,
        };
        let lease = SessionLease::from_parts(
            owner,
            port_lease,
            validated_epoch,
            protocol,
            #[cfg(test)]
            returned_epoch,
        );
        lease.stamp(tx, volume).await?;
        Ok(Self(lease))
    }

    /// Renews and restamps the lease before the next write in a long transaction.
    ///
    /// # Errors
    ///
    /// Returns an error if the session lost ownership, its policy epoch is
    /// stale, or PostgreSQL rejects the renewal or stamp.
    pub async fn renew(&mut self, tx: &Transaction<'_>, volume: i64) -> MetaResult<()> {
        let id = self.0.owner().id().to_owned();
        let owner_text = self.0.owner().owner().to_owned();
        let token = self.0.token();
        let epoch = self.0.validated_epoch();
        let row = tx
            .query_opt(
                RENEW,
                &[&volume, &id, &owner_text, &token, &epoch, &LEASE_SECONDS],
            )
            .await
            .map_err(|error| classify_session_pg_error("renew publication session", error))?
            .ok_or_else(|| HeartbeatError::Fenced.into_meta_error())?;
        let mut updated_port = self.0.port_lease().clone();
        updated_port.fencing_token = row.get(0);
        let returned_epoch: i64 = row.get(1);
        updated_port.policy_epoch = u64::try_from(returned_epoch).unwrap_or_default();
        updated_port.expires_at = super::read_pg_time(&row, 2)?;
        self.0 = SessionLease::from_parts(
            self.0.owner().clone(),
            updated_port,
            epoch,
            Arc::new(self.0.protocol().clone()),
            #[cfg(test)]
            returned_epoch,
        );
        self.0.stamp(tx, volume).await
    }

    /// Removes the short-lived transactional session row after its last write
    /// and before committing, avoiding unbounded session-table growth.
    ///
    /// # Errors
    ///
    /// Returns a classified PostgreSQL error if cleanup fails.
    pub async fn finish(self, tx: &Transaction<'_>, volume: i64) -> MetaResult<()> {
        self.0.delete_short_lived(tx, volume).await
    }

    /// Policy validated and stamped for this transaction.
    pub(super) fn protocol(&self) -> &VolumeProtocol {
        self.0.protocol()
    }
}

impl PgMetaEngine {
    pub(super) fn observe_session_policy(&self, epoch: u64, write_allowed: bool) {
        self.client_session_manager
            .observe_session_policy(epoch, write_allowed);
    }

    pub(super) fn heartbeat_client_session(&self) {
        let _ = self.refresh_client_session_inner(RefreshMode::Background);
    }

    /// Refresh the session for a background heartbeat or test probe. A failed
    /// attempt leaves local serving and allocator authority untouched.
    #[cfg(test)]
    pub(super) fn refresh_client_session(&self) -> MetaResult<SessionLease> {
        self.refresh_client_session_inner(RefreshMode::Publication)
    }

    pub(super) fn acquire_publication_session(&self) -> MetaResult<SessionLease> {
        self.refresh_client_session_inner(RefreshMode::Publication)
    }

    pub(super) fn force_refresh_publication_session(
        &self,
        stale: &SessionLease,
    ) -> MetaResult<SessionLease> {
        self.refresh_client_session_inner(RefreshMode::ForcePublication(stale))
    }

    fn refresh_client_session_inner(&self, mode: RefreshMode<'_>) -> MetaResult<SessionLease> {
        let adapter = self.shared_adapter();
        self.client_session_manager.refresh_session(
            Arc::clone(&adapter) as Arc<dyn crate::shared_metadata::SharedSessionPort>,
            adapter as Arc<dyn crate::shared_metadata::SharedVolumeBootstrapPort>,
            self.volume_id,
            self.port_deadline_budget(),
            self.background_workers.poll_shutdown_ref(),
            mode,
            |future| self.run_async(future),
        )
    }

    pub(super) fn release_client_session(&self, deadline: Instant) {
        let adapter = self.shared_adapter();
        self.client_session_manager.release_session(
            adapter as Arc<dyn crate::shared_metadata::SharedSessionPort>,
            self.volume_id,
            deadline,
            |future| self.run_async(future),
        );
    }
}

/// Observe the active and inactive sessions for one volume in one MVCC
/// snapshot. All rows use the same PostgreSQL clock reading for expiry.
/// A closed session has an empty owner and stays inactive even if that clock
/// steps back before its recorded close time.
///
/// # Errors
///
/// Returns a classified PostgreSQL error or an error decoding stored session data.
pub async fn read_client_sessions<C: GenericClient + Sync>(
    client: &C,
    volume: i64,
) -> MetaResult<Vec<ClientSession>> {
    client
        .query(
            "WITH observed AS MATERIALIZED (SELECT clock_timestamp() AS as_of)
         SELECT session_id, build, capabilities::TEXT, policy_epoch, fencing_token,
                heartbeat_at, lease_expires_at,
                owner <> '' AND lease_expires_at > observed.as_of
         FROM client_sessions CROSS JOIN observed WHERE vol = $1 ORDER BY session_id",
            &[&volume],
        )
        .await
        .map_err(|error| classify_session_pg_error("read client sessions", error))?
        .into_iter()
        .map(|row| {
            let session_id = Uuid::parse_str(row.get(0))
                .map_err(|_| MetaError::Storage("invalid client session identity".into()))?;
            let capabilities = serde_json::from_str(row.get(2))
                .map_err(|_| MetaError::Storage("invalid client session capabilities".into()))?;
            Ok(ClientSession {
                session_id,
                build: row.get(1),
                capabilities,
                policy_epoch: row.get(3),
                fencing_token: row.get(4),
                heartbeat_at: super::read_pg_time(&row, 5)?,
                lease_expires_at: super::read_pg_time(&row, 6)?,
                active: row.get(7),
            })
        })
        .collect()
}
