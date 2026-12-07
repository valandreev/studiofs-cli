//! Maintenance-activity probe for the Redis feature cutover (SFS-1045 WU4).
//!
//! Mirrors the PostgreSQL gate in `pg_engine/volume_protocol.rs`
//! (`apply_locked_volume_protocol_update`). A volume is under maintenance while
//! the Janitor lease is live, a snapshot cleanup lease is live, or a
//! `delete_pending` payload object has a live reconcile lease.
//!
//! The probe reads only the Janitor lease and two expiry indexes, each with one
//! `ZRANGEBYSCORE ... LIMIT 0 1`. It never scans `snap:cleanup` or `gc:uploads`.
//! The SFS-1048 cutover calls the same Lua helper inside its own script, so the
//! answer and the policy write are atomic.

use redis::Cmd;

use crate::shared_metadata::error::SharedMetadataResult;
use crate::shared_metadata::types::RemoteCallContext;
use crate::volume_protocol::ProtocolRejection;

use super::keyspace::VolumeKeys;
use super::lua_library::{
    ArgList, FN_MAINTENANCE_ACTIVITY, exact, fcall, malformed, refusal, split, text_of,
};
use super::settings::query;
use super::shared_adapter::RedisEventLogAdapter;
use super::transport::RedisCommandTransport;

const OP_MAINTENANCE: &str = "maintenance_activity";

/// The first active reason a volume is under maintenance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RedisMaintenanceActivity {
    /// The global Janitor lease (`gc:lock`) is live.
    JanitorLease,
    /// A snapshot cleanup lease is live (`snap:cleanup:lease_exp`).
    SnapshotCleanupLease,
    /// A `delete_pending` object has a live reconcile lease (`gc:uploads:lease_exp`).
    ObjectDeletionLease,
}

impl RedisMaintenanceActivity {
    /// Stable reason name shared with the Lua helper.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::JanitorLease => "janitor_lease",
            Self::SnapshotCleanupLease => "snapshot_cleanup_lease",
            Self::ObjectDeletionLease => "object_deletion_lease",
        }
    }

    fn parse(text: &str) -> Option<Self> {
        match text {
            "janitor_lease" => Some(Self::JanitorLease),
            "snapshot_cleanup_lease" => Some(Self::SnapshotCleanupLease),
            "object_deletion_lease" => Some(Self::ObjectDeletionLease),
            _ => None,
        }
    }
}

/// Builds `FCALL sfs_maintenance_activity` (4 keys, read-only, no arguments).
#[must_use]
pub fn maintenance_activity_cmd(keys: [&str; 4]) -> Cmd {
    fcall(FN_MAINTENANCE_ACTIVITY, &keys, ArgList::default())
}

/// Decodes `sfs_maintenance_activity`: `idle`, `active <reason>`, or `err`.
///
/// # Errors
///
/// Returns the mapped refusal for `err`, or [`SharedMetadataError::Integrity`](crate::shared_metadata::error::SharedMetadataError::Integrity)
/// for a malformed reply or an unknown reason.
pub fn decode_maintenance_activity_reply(
    value: redis::Value,
) -> SharedMetadataResult<Option<RedisMaintenanceActivity>> {
    let (tag, fields) = split(value, OP_MAINTENANCE)?;
    match tag.as_str() {
        "idle" => {
            exact(&fields, 0, OP_MAINTENANCE)?;
            Ok(None)
        }
        "active" => {
            exact(&fields, 1, OP_MAINTENANCE)?;
            let reason = fields
                .first()
                .and_then(text_of)
                .and_then(|text| RedisMaintenanceActivity::parse(&text))
                .ok_or_else(|| malformed(OP_MAINTENANCE, "unknown maintenance reason"))?;
            Ok(Some(reason))
        }
        "err" => Err(refusal(OP_MAINTENANCE, &fields)),
        _ => Err(malformed(OP_MAINTENANCE, "unknown reply tag")),
    }
}

/// Reads the maintenance activity of one volume (read-only).
///
/// # Errors
///
/// Refusals (for example a volume that is not active), malformed replies, and
/// transport errors.
pub async fn read_maintenance_activity(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<Option<RedisMaintenanceActivity>> {
    let cmd = maintenance_activity_cmd(keys.maintenance_activity_keys());
    decode_maintenance_activity_reply(query(transport, &cmd, OP_MAINTENANCE, ctx).await?)
}

/// Maps an active maintenance reason to [`ProtocolRejection::MaintenanceInProgress`],
/// the rejection SFS-1048 returns for a policy change that must wait for
/// maintenance to drain.
///
/// # Errors
///
/// Returns [`ProtocolRejection::MaintenanceInProgress`] whenever `activity` is `Some`.
pub const fn require_no_maintenance(
    activity: Option<RedisMaintenanceActivity>,
) -> Result<(), ProtocolRejection> {
    match activity {
        None => Ok(()),
        Some(_) => Err(ProtocolRejection::MaintenanceInProgress),
    }
}

impl RedisEventLogAdapter {
    /// Reports the first active maintenance reason for `volume_id`, if any.
    ///
    /// # Errors
    ///
    /// See [`read_maintenance_activity`].
    pub async fn maintenance_activity(
        &self,
        volume_id: i64,
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<Option<RedisMaintenanceActivity>> {
        let keys = self.volume_keys(volume_id)?;
        read_maintenance_activity(self.transport(), &keys, ctx).await
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use redis::Value;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::redis_engine::keyspace::RedisKeyPrefix;
    use crate::redis_engine::publish::test_support::{
        ScriptedTransport, Step, array, bulk, command_args,
    };
    use crate::shared_metadata::error::SharedMetadataError;

    fn keys() -> VolumeKeys {
        VolumeKeys::new(&RedisKeyPrefix::default_v1(), 7).expect("valid volume id")
    }

    fn ctx() -> RemoteCallContext {
        RemoteCallContext::with_timeout(Duration::from_secs(30), CancellationToken::new())
    }

    #[test]
    fn builder_sends_four_keys_in_protocol_order() {
        let parts = command_args(&maintenance_activity_cmd(
            keys().maintenance_activity_keys(),
        ));
        assert_eq!(parts[1], FN_MAINTENANCE_ACTIVITY);
        assert_eq!(parts[2], "4");
        assert!(parts[3].ends_with(":meta"));
        assert!(parts[4].ends_with(":gc:lock"));
        assert!(parts[5].ends_with(":snap:cleanup:lease_exp"));
        assert!(parts[6].ends_with(":gc:uploads:lease_exp"));
        assert_eq!(parts.len(), 7, "no ARGV");
    }

    #[test]
    fn decoder_maps_idle_each_reason_and_rejects_unknown_values() {
        assert_eq!(
            decode_maintenance_activity_reply(array(vec![bulk("idle")])).expect("idle"),
            None
        );
        for (text, expected) in [
            ("janitor_lease", RedisMaintenanceActivity::JanitorLease),
            (
                "snapshot_cleanup_lease",
                RedisMaintenanceActivity::SnapshotCleanupLease,
            ),
            (
                "object_deletion_lease",
                RedisMaintenanceActivity::ObjectDeletionLease,
            ),
        ] {
            assert_eq!(
                decode_maintenance_activity_reply(array(vec![bulk("active"), bulk(text)]))
                    .expect("reason"),
                Some(expected)
            );
        }
        for malformed_reply in [
            array(vec![bulk("active"), bulk("mystery")]),
            array(vec![bulk("active")]),
            array(vec![bulk("idle"), bulk("x")]),
            Value::Nil,
        ] {
            assert!(matches!(
                decode_maintenance_activity_reply(malformed_reply),
                Err(SharedMetadataError::Integrity { .. })
            ));
        }
    }

    #[test]
    fn any_active_reason_maps_to_maintenance_in_progress() {
        assert_eq!(require_no_maintenance(None), Ok(()));
        for reason in [
            RedisMaintenanceActivity::JanitorLease,
            RedisMaintenanceActivity::SnapshotCleanupLease,
            RedisMaintenanceActivity::ObjectDeletionLease,
        ] {
            assert_eq!(
                require_no_maintenance(Some(reason)),
                Err(ProtocolRejection::MaintenanceInProgress)
            );
        }
    }

    #[test]
    fn read_issues_one_query_and_decodes_the_reason() {
        let transport = ScriptedTransport::new(vec![Step::Query {
            command: "FCALL",
            reply: Ok(array(vec![bulk("active"), bulk("janitor_lease")])),
        }]);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let activity = runtime
            .block_on(read_maintenance_activity(&transport, &keys(), &ctx()))
            .expect("probe reads");
        assert_eq!(activity, Some(RedisMaintenanceActivity::JanitorLease));
        assert_eq!(transport.remaining(), 0);
    }
}
