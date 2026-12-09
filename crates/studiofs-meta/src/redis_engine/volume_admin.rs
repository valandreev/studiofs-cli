//! Redis `SharedVolumeAdminBackend` for the `quota`, `trash-days`,
//! `compression` and `umeta` CLI commands (SFS-1048).
//!
//! Mirrors `PgVolumeAdminBackend`: name lookup verifies the stored format
//! identity, reads verify the volume UUID, and a revision conflict yields
//! `Ok(None)`. Mutations run under a short-lived admin session because the
//! settings Lua functions require a server-verified publication fence.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::binding;
use super::settings::{map_meta_error, read_raw_format_info, read_volume_protocol};
use super::shared_adapter::RedisEventLogAdapter;
use super::transport::query_typed;
use crate::engine::{MetaError, MetaResult};
use crate::schema::{FormatInfo, MetadataBackend};
use crate::shared_metadata::error::{SharedMetadataError, SharedMetadataResult};
use crate::shared_metadata::lifecycle::volume_settings::{
    ResolvedSharedVolumeRef, SharedVolumeAdminBackend, SharedVolumeLookupError,
    SharedVolumeSettingsReadError, VolumeAdminFuture, VolumeSettingsCasEvaluation,
    VolumeSettingsChange, apply_shared_s3_settings_patch, evaluate_volume_settings_cas,
    verify_patched_s3_target,
};
use crate::shared_metadata::ports::{SharedSessionPort, SharedVolumeSettingsPort};
use crate::shared_metadata::replication::sessions::current_session_capabilities;
use crate::shared_metadata::types::{
    PublicationFence, RemoteCallContext, SessionLease, SessionRegistrationRequest,
    SharedS3SettingsPatch, SharedS3SettingsUpdateRequest, VolumeSettingsCasOutcome,
    VolumeSettingsCasRequest,
};
use crate::trash::VolumeSettings;
use crate::version::{CLIENT_RELEASE, SHARED_VOLUME_FORMAT, SHARED_WRITE_REQUIREMENT};

const OP_RESOLVE: &str = "resolve_volume_by_name";
const OP_ADMIN_READ: &str = "read_volume_admin_format";
const OP_ADMIN_UPDATE: &str = "update_volume_settings";
const ADMIN_COMMAND_TIMEOUT: Duration = Duration::from_secs(30);
const ADMIN_SESSION_TTL: Duration = Duration::from_secs(60);

/// One Redis connection pool for a CLI volume admin command.
pub struct RedisVolumeAdminBackend {
    pub(super) adapter: Arc<RedisEventLogAdapter>,
}

impl RedisVolumeAdminBackend {
    /// Connects to `url` under `key_prefix`. Errors never echo the URL.
    pub async fn connect(url: &str, key_prefix: &str) -> MetaResult<Self> {
        Ok(Self {
            adapter: binding::connect_redis_adapter(url, key_prefix).await?,
        })
    }

    /// Wraps a shared adapter so the metadata admin backend reuses the settings CAS (SFS-1048).
    pub(super) fn over(adapter: Arc<RedisEventLogAdapter>) -> Self {
        Self { adapter }
    }

    #[cfg(test)]
    fn from_adapter(adapter: Arc<RedisEventLogAdapter>) -> Self {
        Self { adapter }
    }

    /// Reads and decodes the stored `format_info` for `volume_id`.
    async fn stored_format_info(
        &self,
        volume_id: i64,
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<FormatInfo> {
        let keys = self.adapter.volume_keys(volume_id)?;
        let bytes = read_raw_format_info(self.adapter.transport(), &keys, ctx).await?;
        crate::decode_format_info(&bytes).map_err(|error| map_meta_error(OP_ADMIN_READ, error))
    }

    async fn resolve_by_name(
        &self,
        name: &str,
    ) -> Result<ResolvedSharedVolumeRef, SharedVolumeLookupError> {
        let ctx = admin_context();
        let globals = self.adapter.global_keys();
        let transport = self.adapter.transport();
        let mut by_name = redis::cmd("HGET");
        by_name.arg(&globals.vol_names).arg(name);
        let id: Option<String> = query_typed(transport, &by_name, OP_RESOLVE, &ctx)
            .await
            .map_err(|_| SharedVolumeLookupError::Query)?;
        let id = id.ok_or(SharedVolumeLookupError::NotFound)?;
        let volume_id: i64 = id
            .parse()
            .map_err(|_| SharedVolumeLookupError::InvalidFormat)?;
        let info = self
            .stored_format_info(volume_id, &ctx)
            .await
            .map_err(|error| match error {
                SharedMetadataError::Integrity { .. } => SharedVolumeLookupError::InvalidFormat,
                _ => SharedVolumeLookupError::Query,
            })?;
        if info.name != name {
            return Err(SharedVolumeLookupError::IdentityMismatch);
        }
        // The UUID index must agree with the stored format, or the identity is split.
        let mut by_uuid = redis::cmd("HGET");
        by_uuid.arg(&globals.vol_uuids).arg(&info.uuid);
        let indexed: Option<String> = query_typed(transport, &by_uuid, OP_RESOLVE, &ctx)
            .await
            .map_err(|_| SharedVolumeLookupError::Query)?;
        if indexed.as_deref() != Some(id.as_str()) {
            return Err(SharedVolumeLookupError::IdentityMismatch);
        }
        Ok(ResolvedSharedVolumeRef {
            volume_id,
            volume_uuid: info.uuid,
        })
    }

    async fn read_verified(
        &self,
        volume_id: i64,
        expected_uuid: &str,
    ) -> Result<VolumeSettings, SharedVolumeSettingsReadError> {
        let ctx = admin_context();
        let info = self
            .stored_format_info(volume_id, &ctx)
            .await
            .map_err(settings_read_error)?;
        if info.uuid != expected_uuid {
            return Err(SharedVolumeSettingsReadError::IdentityMismatch);
        }
        self.adapter
            .read_volume_settings(volume_id, &ctx)
            .await
            .map_err(settings_read_error)
    }

    pub(super) async fn apply_change(
        &self,
        volume_id: i64,
        expected_revision: Option<u64>,
        change: VolumeSettingsChange,
        client_id: &str,
        now_ms: i64,
    ) -> MetaResult<Option<VolumeSettings>> {
        let ctx = admin_context();
        let current = self
            .adapter
            .read_volume_settings(volume_id, &ctx)
            .await
            .map_err(SharedMetadataError::into_meta_error)?;
        let expected = current.revision;
        let keys = self
            .adapter
            .volume_keys(volume_id)
            .map_err(SharedMetadataError::into_meta_error)?;
        let protocol = read_volume_protocol(self.adapter.transport(), &keys, OP_ADMIN_UPDATE, &ctx)
            .await
            .map_err(SharedMetadataError::into_meta_error)?;
        // Stale revisions are refused locally before any session is registered.
        let next =
            match evaluate_volume_settings_cas(current, expected_revision, change, &protocol)? {
                VolumeSettingsCasEvaluation::RevisionConflict { .. } => return Ok(None),
                VolumeSettingsCasEvaluation::Ready { settings, .. } => settings,
            };
        let session = self.open_session(volume_id, &ctx).await?;
        let outcome = self
            .adapter
            .compare_and_set_volume_settings(
                &VolumeSettingsCasRequest {
                    volume_id,
                    expected_revision: expected,
                    next_settings: next,
                    client_id: client_id.to_owned(),
                    client_timestamp_ms: now_ms,
                    fence: session.fence.clone(),
                },
                &ctx,
            )
            .await;
        self.close_session(&session, &ctx).await;
        match outcome.map_err(SharedMetadataError::into_meta_error)? {
            VolumeSettingsCasOutcome::Applied { settings, .. } => Ok(Some(settings)),
            VolumeSettingsCasOutcome::RevisionConflict { .. } => Ok(None),
        }
    }

    async fn apply_s3(
        &self,
        volume_id: i64,
        expected_uuid: &str,
        patch: &SharedS3SettingsPatch,
        expected_s3_target: Option<(&str, &str)>,
        client_id: &str,
        now_ms: i64,
    ) -> MetaResult<FormatInfo> {
        let ctx = admin_context();
        let stored = self
            .stored_format_info(volume_id, &ctx)
            .await
            .map_err(SharedMetadataError::into_meta_error)?;
        let preview = apply_shared_s3_settings_patch(stored, expected_uuid, patch)?;
        verify_patched_s3_target(&preview, expected_s3_target)?;
        let session = self.open_session(volume_id, &ctx).await?;
        let outcome = self
            .adapter
            .update_shared_s3_settings(
                &SharedS3SettingsUpdateRequest {
                    volume_id,
                    expected_uuid: expected_uuid.to_owned(),
                    patch: patch.clone(),
                    expected_s3_target: expected_s3_target
                        .map(|(endpoint, bucket)| (endpoint.to_owned(), bucket.to_owned())),
                    client_id: client_id.to_owned(),
                    client_timestamp_ms: now_ms,
                    fence: session.fence.clone(),
                },
                &ctx,
            )
            .await;
        self.close_session(&session, &ctx).await;
        outcome.map_err(SharedMetadataError::into_meta_error)
    }

    /// Registers a short-lived admin session and derives the fence it proves.
    pub(super) async fn open_session(
        &self,
        volume_id: i64,
        ctx: &RemoteCallContext,
    ) -> MetaResult<AdminSession> {
        // Sessions register at the server's `meta.publication_epoch`; a volume
        // with no adopted `proto` policy is at 0, not the baseline policy epoch.
        let keys = self.adapter.volume_keys(volume_id)?;
        let mut epoch_cmd = redis::cmd("HGET");
        epoch_cmd.arg(&keys.meta).arg("publication_epoch");
        let policy_epoch: Option<u64> =
            query_typed(self.adapter.transport(), &epoch_cmd, OP_ADMIN_UPDATE, ctx)
                .await
                .map_err(SharedMetadataError::into_meta_error)?;
        let policy_epoch = policy_epoch
            .ok_or_else(|| MetaError::Storage("Redis volume metadata is missing".to_owned()))?;
        let session_id = Uuid::new_v4();
        let owner = format!("volume-admin:{}", std::process::id());
        let request = SessionRegistrationRequest {
            volume_id,
            session_id,
            owner: owner.clone(),
            build: CLIENT_RELEASE.to_owned(),
            capabilities: current_session_capabilities(MetadataBackend::RedisCompatible),
            policy_epoch,
            ttl: ADMIN_SESSION_TTL,
        };
        let lease = self
            .adapter
            .register_session(&request, ctx)
            .await
            .map_err(SharedMetadataError::into_meta_error)?;
        let fence = PublicationFence {
            expected_format_version: SHARED_VOLUME_FORMAT.current,
            write_requirement: SHARED_WRITE_REQUIREMENT.current,
            policy_epoch: lease.policy_epoch,
            session_id,
            session_owner: owner.clone(),
            session_fencing_token: lease.fencing_token,
        };
        Ok(AdminSession {
            volume_id,
            session_id,
            owner,
            fence,
            lease,
        })
    }

    /// Renews the admin session lease in place.
    ///
    /// # Errors
    ///
    /// Fails when the renewal is refused, or when the lease had lapsed and the
    /// server reissued it with a new fencing token: anything that relied on the
    /// session being live, such as the reclaim fence, may already have acted.
    pub(super) async fn renew_session(
        &self,
        session: &mut AdminSession,
        ctx: &RemoteCallContext,
    ) -> MetaResult<()> {
        let renewed = self
            .adapter
            .renew_session(
                session.volume_id,
                &session.lease,
                session.lease.policy_epoch,
                ADMIN_SESSION_TTL,
                ctx,
            )
            .await
            .map_err(SharedMetadataError::into_meta_error)?;
        if renewed.fencing_token != session.lease.fencing_token {
            return Err(MetaError::Storage(
                "the admin session lease lapsed before it was renewed".to_owned(),
            ));
        }
        session.lease = renewed;
        Ok(())
    }

    /// Releases the admin session. A failed close is not reported: the write
    /// outcome is already decided, and the lease expires on its TTL.
    pub(super) async fn close_session(&self, session: &AdminSession, ctx: &RemoteCallContext) {
        let _ = self
            .adapter
            .close_session(session.volume_id, session.session_id, &session.owner, ctx)
            .await;
    }
}

/// A registered admin lease and the publication fence it proves.
pub(super) struct AdminSession {
    pub(super) volume_id: i64,
    pub(super) session_id: Uuid,
    pub(super) owner: String,
    pub(super) fence: PublicationFence,
    lease: SessionLease,
}

fn admin_context() -> RemoteCallContext {
    RemoteCallContext::with_timeout(ADMIN_COMMAND_TIMEOUT, CancellationToken::new())
}

fn settings_read_error(error: SharedMetadataError) -> SharedVolumeSettingsReadError {
    match error {
        SharedMetadataError::Integrity { .. } => {
            SharedVolumeSettingsReadError::Metadata(error.into_meta_error())
        }
        other => SharedVolumeSettingsReadError::Query(Box::new(other)),
    }
}

impl fmt::Debug for RedisVolumeAdminBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RedisVolumeAdminBackend")
            .field("adapter", &self.adapter)
            .finish()
    }
}

impl SharedVolumeAdminBackend for RedisVolumeAdminBackend {
    fn resolve_volume_by_name<'a>(
        &'a mut self,
        name: &'a str,
    ) -> VolumeAdminFuture<'a, Result<ResolvedSharedVolumeRef, SharedVolumeLookupError>> {
        Box::pin(async move { self.resolve_by_name(name).await })
    }

    fn read_verified_format_info<'a>(
        &'a mut self,
        volume_id: i64,
        expected_uuid: &'a str,
    ) -> VolumeAdminFuture<'a, Result<FormatInfo, SharedVolumeLookupError>> {
        Box::pin(async move {
            let ctx = admin_context();
            let info =
                self.stored_format_info(volume_id, &ctx)
                    .await
                    .map_err(|error| match error {
                        SharedMetadataError::NotFound { .. } => SharedVolumeLookupError::NotFound,
                        SharedMetadataError::Integrity { .. } => {
                            SharedVolumeLookupError::InvalidFormat
                        }
                        _ => SharedVolumeLookupError::Query,
                    })?;
            if info.uuid != expected_uuid {
                return Err(SharedVolumeLookupError::IdentityMismatch);
            }
            Ok(info)
        })
    }

    fn read_verified_volume_settings<'a>(
        &'a mut self,
        volume_id: i64,
        expected_uuid: &'a str,
    ) -> VolumeAdminFuture<'a, Result<VolumeSettings, SharedVolumeSettingsReadError>> {
        Box::pin(async move { self.read_verified(volume_id, expected_uuid).await })
    }

    fn update_volume_settings<'a>(
        &'a mut self,
        volume_id: i64,
        expected_revision: Option<u64>,
        change: VolumeSettingsChange,
        client_id: &'a str,
        now_ms: i64,
    ) -> VolumeAdminFuture<'a, MetaResult<Option<VolumeSettings>>> {
        Box::pin(async move {
            self.apply_change(volume_id, expected_revision, change, client_id, now_ms)
                .await
        })
    }

    fn update_s3_settings<'a>(
        &'a mut self,
        volume_id: i64,
        expected_uuid: &'a str,
        patch: &'a SharedS3SettingsPatch,
        expected_s3_target: Option<(&'a str, &'a str)>,
        client_id: &'a str,
        now_ms: i64,
    ) -> VolumeAdminFuture<'a, MetaResult<FormatInfo>> {
        Box::pin(async move {
            self.apply_s3(
                volume_id,
                expected_uuid,
                patch,
                expected_s3_target,
                client_id,
                now_ms,
            )
            .await
        })
    }

    fn close(self: Box<Self>) -> VolumeAdminFuture<'static, ()> {
        // Dropping the adapter releases its pool; nothing else is spawned here.
        Box::pin(async move { drop(self) })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use redis::{Arg, Value};

    use super::*;
    use crate::baseline_fixtures::fixture_format_info;
    use crate::redis_engine::keyspace::RedisKeyPrefix;
    use crate::redis_engine::transport::{RedisCommandTransport, RedisTransportFuture};
    use crate::redis_transport::{DurableWriteOutcome, RedisAdmission};

    /// Replays scripted replies in call order and records every command.
    struct ScriptedTransport {
        replies: Mutex<VecDeque<Value>>,
        commands: Mutex<Vec<Vec<String>>>,
    }

    impl ScriptedTransport {
        fn new(replies: Vec<Value>) -> Arc<Self> {
            Arc::new(Self {
                replies: Mutex::new(replies.into()),
                commands: Mutex::new(Vec::new()),
            })
        }

        fn next(&self, cmd: &redis::Cmd) -> Value {
            self.commands.lock().expect("commands").push(args_of(cmd));
            self.replies
                .lock()
                .expect("replies")
                .pop_front()
                .expect("unexpected Redis command")
        }

        fn commands(&self) -> Vec<Vec<String>> {
            self.commands.lock().expect("commands").clone()
        }
    }

    impl RedisCommandTransport for ScriptedTransport {
        fn admission(&self) -> RedisAdmission {
            RedisAdmission::ReadWrite
        }

        fn query_value<'a>(
            &'a self,
            cmd: &'a redis::Cmd,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, Value> {
            let reply = self.next(cmd);
            Box::pin(async move { Ok(reply) })
        }

        fn execute_fcall_waitaof<'a>(
            &'a self,
            cmd: &'a redis::Cmd,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, (Value, DurableWriteOutcome)> {
            let reply = self.next(cmd);
            Box::pin(async move {
                Ok((
                    reply,
                    DurableWriteOutcome {
                        numlocal: 1,
                        numreplicas: 0,
                    },
                ))
            })
        }

        fn execute_durable_write<'a>(
            &'a self,
            cmd: &'a redis::Cmd,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, (Value, DurableWriteOutcome)> {
            let reply = self.next(cmd);
            Box::pin(async move {
                Ok((
                    reply,
                    DurableWriteOutcome {
                        numlocal: 1,
                        numreplicas: 0,
                    },
                ))
            })
        }

        fn execute_waitaof<'a>(
            &'a self,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, DurableWriteOutcome> {
            unreachable!("volume admin reads issue no bare WAITAOF")
        }

        fn reprove_admission<'a>(
            &'a self,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, RedisAdmission> {
            unreachable!("volume admin reads issue no admission probe")
        }
    }

    fn args_of(cmd: &redis::Cmd) -> Vec<String> {
        cmd.args_iter()
            .map(|arg| match arg {
                Arg::Simple(bytes) => String::from_utf8_lossy(bytes).into_owned(),
                _ => String::new(),
            })
            .collect()
    }

    fn backend(replies: Vec<Value>) -> (RedisVolumeAdminBackend, Arc<ScriptedTransport>) {
        let transport = ScriptedTransport::new(replies);
        let adapter = RedisEventLogAdapter::new(transport.clone(), RedisKeyPrefix::default_v1());
        (
            RedisVolumeAdminBackend::from_adapter(Arc::new(adapter)),
            transport,
        )
    }

    fn format_reply(info: &FormatInfo) -> Value {
        Value::BulkString(serde_json::to_vec(info).expect("format json"))
    }

    #[tokio::test]
    async fn read_verified_settings_refuses_uuid_mismatch_before_reading_settings() {
        let info = fixture_format_info();
        let (mut backend, transport) = backend(vec![format_reply(&info)]);

        let result = backend
            .read_verified_volume_settings(7, "00000000-not-the-volume")
            .await;

        assert!(matches!(
            result,
            Err(SharedVolumeSettingsReadError::IdentityMismatch)
        ));
        assert_eq!(
            transport.commands().len(),
            1,
            "only the format read is issued"
        );
    }

    #[tokio::test]
    async fn update_s3_settings_refuses_uuid_mismatch_without_registering_a_session() {
        let info = fixture_format_info();
        let (mut backend, transport) = backend(vec![format_reply(&info)]);
        let patch = SharedS3SettingsPatch {
            bucket: Some("rotated".to_owned()),
            ..SharedS3SettingsPatch::default()
        };

        let error = backend
            .update_s3_settings(7, "00000000-not-the-volume", &patch, None, "client", 1)
            .await
            .expect_err("mismatched UUID must be refused");

        assert!(
            matches!(&error, MetaError::Storage(message) if message == "shared format identity mismatch"),
            "{error:?}"
        );
        assert_eq!(
            transport.commands().len(),
            1,
            "no session or write is issued"
        );
    }

    #[tokio::test]
    async fn update_s3_settings_refuses_concurrent_target_change_without_registering_a_session() {
        let mut info = fixture_format_info();
        info.endpoint = "https://changed-concurrently.example.test".to_owned();
        let (mut backend, transport) = backend(vec![format_reply(&info)]);
        let patch = SharedS3SettingsPatch {
            bucket: Some("rotated".to_owned()),
            ..SharedS3SettingsPatch::default()
        };

        let error = backend
            .update_s3_settings(
                7,
                &info.uuid,
                &patch,
                Some(("https://verified-before.example.test", "rotated")),
                "client",
                1,
            )
            .await
            .expect_err("concurrent endpoint change must be refused");

        assert!(
            error.to_string().contains("changed concurrently"),
            "{error:?}"
        );
        assert_eq!(
            transport.commands().len(),
            1,
            "no session or write is issued"
        );
    }

    #[tokio::test]
    async fn stale_revision_returns_none_without_registering_a_session() {
        // Settings hash empty and `meta` present means defaults at revision 0.
        let (mut backend, transport) = backend(vec![
            Value::Array(Vec::new()),
            Value::Int(1),
            Value::Array(Vec::new()),
        ]);

        let outcome = backend
            .update_volume_settings(7, Some(2), VolumeSettingsChange::TrashDays(7), "client", 1)
            .await
            .expect("stale revision is a conflict, not an error");

        assert_eq!(outcome, None);
        let commands = transport.commands();
        assert_eq!(commands.len(), 3, "settings, meta, and protocol reads only");
        assert!(
            commands.iter().all(|args| !args[0].starts_with("FCALL")),
            "no fenced write may be attempted: {commands:?}"
        );
    }

    #[tokio::test]
    async fn debug_output_never_contains_the_connection_url() {
        let (backend, _transport) = backend(Vec::new());
        let rendered = format!("{backend:?}");
        assert!(rendered.contains("RedisVolumeAdminBackend"));
        assert!(!rendered.contains("redis://"));
        assert!(!rendered.contains("password"));
    }

    #[tokio::test]
    async fn connect_errors_do_not_echo_the_url() {
        let url = "redis-bogus://:S3CRET-PW-DO-NOT-LEAK@host:6379/0";
        let Err(error) = RedisVolumeAdminBackend::connect(url, "sfs:v1").await else {
            panic!("unsupported scheme must be refused");
        };
        let rendered = format!("{error:?} {error}");
        assert!(!rendered.contains("S3CRET-PW-DO-NOT-LEAK"), "{rendered}");
    }
}
