//! Deployment layout validation, explicit init/upgrade installation, session and
//! allocator helpers, and volume creation/teardown over `studiofs_meta_v1` (SFS-1043).
//!
//! Mount, read, and write paths call only [`validate_layout_and_library`]. It
//! never installs or replaces anything. [`install_layout_and_library`],
//! [`initialize_volume`], and [`unlink_volume_keys`] are explicit init, admin,
//! or test operations.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::collections::BTreeMap;
use std::time::Duration;

use chrono::{DateTime, Utc};
use redis::Value;
use uuid::Uuid;

use crate::engine::UpgradeRequiredReason;
use crate::schema::FormatInfo;
use crate::shared_metadata::error::{
    PublicationFenceReason, RedactedBackendMessage, SharedMetadataError, SharedMetadataResult,
};
use crate::shared_metadata::types::{
    AllocatorNamespacePair, PayloadUploadWatermark, RemoteCallContext, SessionLease,
    SessionRegistrationRequest,
};
use crate::trash::VolumeSettings;
use crate::version::{SHARED_VOLUME_FORMAT, SHARED_WRITE_REQUIREMENT};

use super::keyspace::{
    GlobalKeys, LayoutComponentRecord, REDIS_LUA_LIBRARY_NAME, RedisKeyPrefix,
    RedisLayoutComponent, VolumeKeys, sha256_hex_16, validate_layout_registry,
};
use super::lua_library::{
    LuaCounterReservation, LuaPruneRequest, LuaRegisterSession, LuaRenewSession, LuaReserveReply,
    LuaSessionReply, STUDIOFS_META_V1_SOURCE, advance_watermark_cmd, close_session_cmd,
    decode_advance_watermark_reply, decode_close_session_reply, decode_prune_reply,
    decode_register_session_reply, decode_release_volume_identity_reply,
    decode_renew_session_reply, decode_reserve_reply, decode_reserve_volume_identity_reply,
    prune_event_log_cmd, register_session_cmd, release_volume_identity_cmd, renew_session_cmd,
    reserve_counter_cmd, reserve_volume_identity_cmd, studiofs_meta_v1_checksum,
};
use super::publish::{AOF_CONFIRM_TTL, ensure_aof_barrier};
use super::settings::{
    HashFields, bytes_of, execute_durable, execute_fcall, int_of, integrity, query, read_hash,
    storage,
};
use super::transport::{RedisCommandTransport, query_typed};

const OP_VALIDATE: &str = "validate_layout_and_library";
const OP_INSTALL: &str = "install_layout_and_library";
const OP_INIT_VOLUME: &str = "initialize_volume";
const OP_REGISTER: &str = "register_session";
const OP_RENEW: &str = "renew_session";
const OP_CLOSE: &str = "close_session";
const OP_RESERVE: &str = "reserve_counter";
const OP_WATERMARK: &str = "advance_watermark";
const OP_PRUNE: &str = "prune_event_log";
const OP_UNLINK: &str = "unlink_volume_keys";
const OP_TIME: &str = "server_time";

/// Fails closed unless `P:{global}:layout` is complete and the library is loaded.
///
/// Reads `HGETALL <layout>`, validates it against this binary's expected
/// components and library checksum, then confirms with
/// `FUNCTION LIST LIBRARYNAME studiofs_meta_v1` that the library is loaded.
/// Nothing is repaired, upgraded, or installed.
///
/// # Errors
///
/// - [`SharedMetadataError::RepairRequired`] when a layout component is missing,
///   outdated, or malformed, the library checksum differs, or the library is
///   not loaded on the server.
/// - [`SharedMetadataError::UpgradeRequired`] when a component is newer than this binary.
/// - [`SharedMetadataError::Integrity`] for an unexpected reply shape.
/// - Transport errors mapped through [`super::transport::map_transport_error`].
pub async fn validate_layout_and_library(
    transport: &dyn RedisCommandTransport,
    global: &GlobalKeys,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<()> {
    let fields = read_hash(transport, &global.layout, OP_VALIDATE, ctx).await?;
    let mut entries = BTreeMap::new();
    for (name, value) in fields {
        let name = String::from_utf8(name)
            .map_err(|_| integrity(OP_VALIDATE, "layout component name is not UTF-8"))?;
        let value = String::from_utf8(value)
            .map_err(|_| integrity(OP_VALIDATE, "layout component record is not UTF-8"))?;
        entries.insert(name, value);
    }
    validate_layout_registry(&entries, &studiofs_meta_v1_checksum())?;
    ensure_library_loaded(transport, ctx).await
}

/// Confirms `studiofs_meta_v1` is loaded AND its actual loaded source code
/// checksum matches this binary's [`studiofs_meta_v1_checksum`].
///
/// `FUNCTION LIST LIBRARYNAME` matches a glob, so the returned name is compared
/// exactly, and `WITHCODE` fetches the live source currently registered on the
/// server so an interrupted upgrade or same-name library replacement cannot
/// silently pass validation.
async fn ensure_library_loaded(
    transport: &dyn RedisCommandTransport,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<()> {
    let mut cmd = redis::cmd("FUNCTION");
    cmd.arg("LIST")
        .arg("LIBRARYNAME")
        .arg(REDIS_LUA_LIBRARY_NAME)
        .arg("WITHCODE");
    let Value::Array(libraries) = query(transport, &cmd, OP_VALIDATE, ctx).await? else {
        return Err(integrity(
            OP_VALIDATE,
            "FUNCTION LIST reply is not an array",
        ));
    };
    let Some(entry) = libraries.iter().find(|library| {
        library_field(library, b"library_name").as_deref()
            == Some(REDIS_LUA_LIBRARY_NAME.as_bytes())
    }) else {
        return Err(SharedMetadataError::RepairRequired {
            detail: RedactedBackendMessage::new(
                "studiofs_meta_v1 Redis Function library is not loaded; explicit install required",
            ),
        });
    };
    let Some(loaded_code) = library_field(entry, b"library_code") else {
        return Err(integrity(
            OP_VALIDATE,
            "FUNCTION LIST WITHCODE reply omitted library_code",
        ));
    };
    let loaded_checksum = sha256_hex_16(&loaded_code);
    let expected_checksum = studiofs_meta_v1_checksum();
    if loaded_checksum != expected_checksum {
        return Err(SharedMetadataError::RepairRequired {
            detail: RedactedBackendMessage::new(format!(
                "loaded studiofs_meta_v1 library checksum {loaded_checksum} disagrees with expected {expected_checksum}; explicit install or upgrade required"
            )),
        });
    }
    Ok(())
}

/// Extracts a named field from one `FUNCTION LIST` entry (RESP2 array or RESP3 map).
fn library_field(library: &Value, field_name: &[u8]) -> Option<Vec<u8>> {
    let pairs: Vec<(&Value, &Value)> = match library {
        Value::Map(pairs) => pairs.iter().map(|(name, value)| (name, value)).collect(),
        Value::Array(items) => items
            .as_chunks::<2>()
            .0
            .iter()
            .map(|[a, b]| (a, b))
            .collect(),
        _ => return None,
    };
    pairs
        .into_iter()
        .find(|(name, _)| bytes_of(name).as_deref() == Some(field_name))
        .and_then(|(_, value)| bytes_of(value))
}

/// Loads the Redis Function library and records every layout component.
///
/// **Explicit init, upgrade, and test path only.** Before modifying the server,
/// it reads `P:{global}:layout` and fails closed with
/// [`SharedMetadataError::UpgradeRequired`] if any installed component is newer
/// than this binary knows (or [`SharedMetadataError::RepairRequired`] on an
/// unknown or malformed layout record), preventing an older binary from
/// downgrading a newer deployment. It then runs `FUNCTION LOAD REPLACE` and
/// writes all eight `P:{global}:layout` records stamped with the server clock.
/// The layout is written after the library, so a failure in between leaves the
/// registry unchanged and validation still fails closed.
///
/// # Errors
///
/// - [`SharedMetadataError::UpgradeRequired`] when an existing layout component
///   is newer than this binary supports.
/// - [`SharedMetadataError::RepairRequired`] when an existing layout component
///   is unknown or malformed.
/// - Transport errors mapped through [`super::transport::map_transport_error`].
/// - [`SharedMetadataError::Integrity`] for an unexpected `HGETALL` or `TIME` reply.
pub async fn install_layout_and_library(
    transport: &dyn RedisCommandTransport,
    global: &GlobalKeys,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<()> {
    let existing = read_hash(transport, &global.layout, OP_INSTALL, ctx).await?;
    for (name, value) in existing {
        let name = String::from_utf8(name)
            .map_err(|_| integrity(OP_INSTALL, "layout component name is not UTF-8"))?;
        let value = String::from_utf8(value)
            .map_err(|_| integrity(OP_INSTALL, "layout component record is not UTF-8"))?;
        let Some(component) = RedisLayoutComponent::from_name(&name) else {
            return Err(SharedMetadataError::RepairRequired {
                detail: RedactedBackendMessage::new(
                    "unknown redis layout component; refusing to overwrite",
                ),
            });
        };
        let Some(record) = LayoutComponentRecord::parse(&value) else {
            return Err(SharedMetadataError::RepairRequired {
                detail: RedactedBackendMessage::new(
                    "malformed redis layout component record; refusing to overwrite",
                ),
            });
        };
        let expected = component.expected_version();
        if record.version > expected {
            return Err(SharedMetadataError::UpgradeRequired {
                reason: UpgradeRequiredReason::SchemaComponentNewer {
                    component: name,
                    found: i32::try_from(record.version).unwrap_or(i32::MAX),
                    known: i32::try_from(expected).unwrap_or(i32::MAX),
                },
            });
        }
    }

    let mut load = redis::cmd("FUNCTION");
    load.arg("LOAD").arg("REPLACE").arg(STUDIOFS_META_V1_SOURCE);
    execute_durable(transport, &load, OP_INSTALL, ctx).await?;

    let applied_at_ms = server_time_ms(transport, OP_INSTALL, ctx).await?;
    let lua_checksum = studiofs_meta_v1_checksum();
    let mut layout = redis::cmd("HSET");
    layout.arg(&global.layout);
    for component in RedisLayoutComponent::ALL {
        let checksum = match component {
            RedisLayoutComponent::RedisLuaLibrary => lua_checksum.clone(),
            _ => sha256_hex_16(component.as_str().as_bytes()),
        };
        let record = LayoutComponentRecord {
            version: component.expected_version(),
            checksum,
            applied_at_ms,
        };
        layout.arg(component.as_str()).arg(record.encode());
    }
    execute_durable(transport, &layout, OP_INSTALL, ctx).await?;
    Ok(())
}

/// Reads the server clock in Unix milliseconds from `TIME`.
async fn server_time_ms(
    transport: &dyn RedisCommandTransport,
    operation: &'static str,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<i64> {
    let Value::Array(parts) = query(transport, &redis::cmd("TIME"), OP_TIME, ctx).await? else {
        return Err(integrity(operation, "TIME reply is not an array"));
    };
    let [seconds, micros] = parts.as_slice() else {
        return Err(integrity(operation, "TIME reply has an unexpected shape"));
    };
    let seconds = int_of(seconds).ok_or_else(|| integrity(operation, "TIME seconds invalid"))?;
    let micros = int_of(micros).ok_or_else(|| integrity(operation, "TIME micros invalid"))?;
    seconds
        .checked_mul(1000)
        .and_then(|ms| ms.checked_add(micros / 1000))
        .ok_or_else(|| integrity(operation, "TIME is out of range"))
}

/// Returns `true` when `fields` matches an active `meta` hash for `(volume_id, format_info)`.
fn meta_matches_active_volume(
    fields: &HashFields,
    volume_id: i64,
    format_info: &FormatInfo,
) -> bool {
    let expected_id = volume_id.to_string();
    fields.get(b"volume_id".as_slice()).map(Vec::as_slice) == Some(expected_id.as_bytes())
        && fields.get(b"name".as_slice()).map(Vec::as_slice) == Some(format_info.name.as_bytes())
        && fields.get(b"uuid".as_slice()).map(Vec::as_slice) == Some(format_info.uuid.as_bytes())
        && fields.get(b"state".as_slice()).map(Vec::as_slice) == Some(b"active".as_slice())
}

/// Writes `format_info` and `settings` before the activation marker `meta`.
async fn write_pre_activation_payloads(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    format_info: &FormatInfo,
    initial_settings: &VolumeSettings,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<i64> {
    let now_ms = server_time_ms(transport, OP_INIT_VOLUME, ctx).await?;

    // Payloads first. `meta` is the activation marker and comes after them.
    let format_json = serde_json::to_vec(format_info)
        .map_err(|_| storage(OP_INIT_VOLUME, "format info serialization failed"))?;
    let mut set_format = redis::cmd("SET");
    set_format.arg(&keys.format_info).arg(format_json);
    execute_durable(transport, &set_format, OP_INIT_VOLUME, ctx).await?;

    let settings_json = serde_json::to_vec(initial_settings)
        .map_err(|_| storage(OP_INIT_VOLUME, "settings serialization failed"))?;
    let mut settings = redis::cmd("HSET");
    settings
        .arg(&keys.settings)
        .arg("revision")
        .arg(initial_settings.revision)
        .arg("payload")
        .arg(settings_json)
        .arg("updated_at_ms")
        .arg(now_ms);
    execute_durable(transport, &settings, OP_INIT_VOLUME, ctx).await?;

    Ok(now_ms)
}

/// Builds the atomic `HSET` command that activates `keys.meta`.
fn build_meta_hset_cmd(
    keys: &VolumeKeys,
    volume_id: i64,
    format_info: &FormatInfo,
    now_ms: i64,
) -> redis::Cmd {
    let meta_fields: [(&str, String); 17] = [
        ("volume_id", volume_id.to_string()),
        ("name", format_info.name.clone()),
        ("uuid", format_info.uuid.clone()),
        ("state", "active".to_owned()),
        (
            "metadata_format_version",
            SHARED_VOLUME_FORMAT.current.to_string(),
        ),
        (
            "write_requirement",
            SHARED_WRITE_REQUIREMENT.current.to_string(),
        ),
        ("publication_epoch", "0".to_owned()),
        ("version", "0".to_owned()),
        ("checkpoint_version", "0".to_owned()),
        ("checkpoint_generation", "0".to_owned()),
        ("checkpoint_publication_state", "pending".to_owned()),
        ("checkpoint_sha256", String::new()),
        ("checkpoint_total_event_bytes", "0".to_owned()),
        ("event_log_prune_floor", "0".to_owned()),
        ("event_log_pruned_rows", "0".to_owned()),
        ("total_event_payload_bytes", "0".to_owned()),
        ("created_at_ms", now_ms.to_string()),
    ];
    let mut meta = redis::cmd("HSET");
    meta.arg(&keys.meta);
    for (field, value) in &meta_fields {
        meta.arg(*field).arg(value);
    }
    meta
}

/// Cleans up partial unactivated payload keys and releases the `{global}`
/// reservation. Must ONLY be called when `keys.meta` is proven absent (either
/// before `HSET meta` was sent or after `HGETALL meta` returned empty).
async fn rollback_unactivated_volume(
    transport: &dyn RedisCommandTransport,
    globals: &GlobalKeys,
    keys: &VolumeKeys,
    volume_id: i64,
    format_info: &FormatInfo,
    ctx: &RemoteCallContext,
) {
    let mut unlink = redis::cmd("UNLINK");
    unlink.arg(&keys.format_info).arg(&keys.settings);
    let _ = execute_durable(transport, &unlink, OP_INIT_VOLUME, ctx).await;

    let release_cmd = release_volume_identity_cmd(
        globals.volume_identity_keys(),
        volume_id,
        &format_info.name,
        &format_info.uuid,
    );
    if let Ok(reply) = execute_fcall(transport, &release_cmd, OP_INIT_VOLUME, ctx).await {
        let _ = decode_release_volume_identity_reply(reply);
    }
}

/// Creates a fresh active volume under `prefix` and `volume_id`.
///
/// **Explicit init, admin, and test path only.** It refuses an existing `meta`
/// hash, then atomically reserves `(volume_id, name, uuid)` in the `{global}`
/// slot via `sfs_reserve_volume_identity` so concurrent creations cannot
/// register duplicate names, UUIDs, or IDs. Volume payloads (`format_info`,
/// `settings`) are written before `meta` (the activation marker).
///
/// If writing `format_info` or `settings` fails before `meta` is sent, partial
/// payload keys are unlinked and the `{global}` reservation is released. If
/// writing `meta` returns an error (for example a lost reply after Redis
/// committed `meta=active`), this function probes `keys.meta` BEFORE deciding:
/// - if `keys.meta` is proven absent, it cleans up and releases `{global}`;
/// - if `keys.meta` is active for this volume, it confirms AOF durability via
///   [`ensure_aof_barrier`] and succeeds without releasing `{global}`;
/// - if the activation state cannot be verified, it fails closed while keeping
///   the `{global}` registration intact so an active volume is never orphaned.
///
/// # Errors
///
/// - [`SharedMetadataError::Storage`] when the volume, its name, or its UUID already exists.
/// - [`SharedMetadataError::Integrity`] for an unexpected reply shape.
/// - Transport errors mapped through [`super::transport::map_transport_error`].
pub async fn initialize_volume(
    transport: &dyn RedisCommandTransport,
    prefix: &RedisKeyPrefix,
    volume_id: i64,
    format_info: &FormatInfo,
    initial_settings: &VolumeSettings,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<VolumeKeys> {
    let keys = VolumeKeys::new(prefix, volume_id)?;
    let globals = GlobalKeys::new(prefix);

    let mut exists = redis::cmd("EXISTS");
    exists.arg(&keys.meta);
    if query_typed::<i64>(transport, &exists, OP_INIT_VOLUME, ctx).await? != 0 {
        return Err(storage(OP_INIT_VOLUME, "volume metadata already exists"));
    }

    // Atomically check and reserve (volume_id, name, uuid) in the {global} slot.
    let reserve_cmd = reserve_volume_identity_cmd(
        globals.volume_identity_keys(),
        volume_id,
        &format_info.name,
        &format_info.uuid,
    );
    let reserve_reply = execute_fcall(transport, &reserve_cmd, OP_INIT_VOLUME, ctx).await?;
    decode_reserve_volume_identity_reply(reserve_reply)?;

    let now_ms =
        match write_pre_activation_payloads(transport, &keys, format_info, initial_settings, ctx)
            .await
        {
            Ok(now_ms) => now_ms,
            Err(error) => {
                rollback_unactivated_volume(
                    transport,
                    &globals,
                    &keys,
                    volume_id,
                    format_info,
                    ctx,
                )
                .await;
                return Err(error);
            }
        };

    let meta_cmd = build_meta_hset_cmd(&keys, volume_id, format_info, now_ms);
    if let Err(error) = execute_durable(transport, &meta_cmd, OP_INIT_VOLUME, ctx).await {
        // Never release `{global}` on an uncertain activation write until
        // `keys.meta` is positively proven absent.
        match read_hash(transport, &keys.meta, OP_INIT_VOLUME, ctx).await {
            Ok(fields) if fields.is_empty() => {
                rollback_unactivated_volume(
                    transport,
                    &globals,
                    &keys,
                    volume_id,
                    format_info,
                    ctx,
                )
                .await;
                return Err(error);
            }
            Ok(fields) if meta_matches_active_volume(&fields, volume_id, format_info) => {
                ensure_aof_barrier(transport, &keys, None, AOF_CONFIRM_TTL, ctx).await?;
                return Ok(keys);
            }
            Ok(_) | Err(_) => {
                return Err(error);
            }
        }
    }

    Ok(keys)
}

/// Converts a `Duration` lease TTL into the milliseconds the Lua functions take.
fn ttl_millis(ttl: Duration, operation: &'static str) -> SharedMetadataResult<u64> {
    u64::try_from(ttl.as_millis()).map_err(|_| storage(operation, "lease ttl out of range"))
}

/// Converts the server's lease expiry into a UTC timestamp.
fn lease_expiry(
    session: &LuaSessionReply,
    operation: &'static str,
) -> SharedMetadataResult<DateTime<Utc>> {
    DateTime::<Utc>::from_timestamp_millis(session.lease_expires_at_ms)
        .ok_or_else(|| integrity(operation, "lease expiry out of range"))
}

/// Registers a client session lease, atomically checking `request.policy_epoch`
/// against the server's `publication_epoch` inside `sfs_register_session`.
///
/// # Errors
///
/// - [`SharedMetadataError::PublicationFenced`] with `PolicyEpochStale` when the epochs differ.
/// - [`SharedMetadataError::Storage`] when the TTL does not fit in milliseconds.
/// - Typed refusals and transport errors from the session function.
pub async fn register_session(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    request: &SessionRegistrationRequest,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<SessionLease> {
    let capabilities_json = serde_json::to_string(&request.capabilities)
        .map_err(|_| storage(OP_REGISTER, "capabilities serialization failed"))?;
    let cmd = register_session_cmd(
        keys.session_keys(),
        &LuaRegisterSession {
            session_id: request.session_id.to_string(),
            owner: request.owner.clone(),
            build: request.build.clone(),
            capabilities_json,
            ttl_ms: ttl_millis(request.ttl, OP_REGISTER)?,
            expected_policy_epoch: request.policy_epoch,
        },
    );
    let reply = execute_fcall(transport, &cmd, OP_REGISTER, ctx).await?;
    let session = decode_register_session_reply(reply)?;
    Ok(SessionLease {
        session_id: request.session_id,
        owner: request.owner.clone(),
        fencing_token: session.fencing_token,
        policy_epoch: session.policy_epoch,
        expires_at: lease_expiry(&session, OP_REGISTER)?,
    })
}

/// Renews a session lease and returns the refreshed lease.
///
/// The lease's stored policy epoch and the server's live `publication_epoch`
/// must both equal `policy_epoch` (enforced atomically inside
/// `sfs_renew_session`). `require_live` makes the script fail closed on
/// expiry or a fencing-token mismatch, instead of reacquiring.
///
/// # Errors
///
/// - [`SharedMetadataError::PublicationFenced`] with `PolicyEpochStale` when the lease or server epoch differs.
/// - Typed refusals (`SESSION_FENCE_LOST`, etc.) and transport errors.
pub async fn renew_session(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    lease: &SessionLease,
    policy_epoch: u64,
    ttl: Duration,
    require_live: bool,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<SessionLease> {
    if lease.policy_epoch != policy_epoch {
        return Err(SharedMetadataError::PublicationFenced(
            PublicationFenceReason::PolicyEpochStale {
                expected: policy_epoch,
                found: lease.policy_epoch,
            },
        ));
    }
    let cmd = renew_session_cmd(
        keys.renew_session_keys(),
        &LuaRenewSession {
            session_id: lease.session_id.to_string(),
            owner: lease.owner.clone(),
            fencing_token: lease.fencing_token,
            ttl_ms: ttl_millis(ttl, OP_RENEW)?,
            require_live,
            expected_policy_epoch: policy_epoch,
        },
    );
    let reply = execute_fcall(transport, &cmd, OP_RENEW, ctx).await?;
    let session = decode_renew_session_reply(reply)?;
    Ok(SessionLease {
        session_id: lease.session_id,
        owner: lease.owner.clone(),
        fencing_token: session.fencing_token,
        policy_epoch: session.policy_epoch,
        expires_at: lease_expiry(&session, OP_RENEW)?,
    })
}

/// Closes a session owned by `owner`, releasing its lease.
///
/// # Errors
///
/// Typed refusals and transport errors from the session function.
pub async fn close_session(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    session_id: Uuid,
    owner: &str,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<()> {
    let cmd = close_session_cmd(keys.session_keys(), &session_id.to_string(), owner);
    let reply = execute_fcall(transport, &cmd, OP_CLOSE, ctx).await?;
    decode_close_session_reply(reply).map(|_| ())
}

/// Reserves one client slot from the monotonic `counters` hash.
///
/// # Errors
///
/// Typed refusals (`COUNTER_OVERFLOW`, etc.) and transport errors.
pub async fn reserve_client_slot(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<u64> {
    let cmd = reserve_counter_cmd(
        keys.reserve_counter_keys(),
        LuaCounterReservation::ClientSlot,
    );
    let reply = execute_fcall(transport, &cmd, OP_RESERVE, ctx).await?;
    match decode_reserve_reply(reply, LuaCounterReservation::ClientSlot)? {
        LuaReserveReply::ClientSlot(slot) => Ok(slot),
        LuaReserveReply::AllocatorNamespaces { .. } => Err(integrity(
            OP_RESERVE,
            "client slot reply carried namespaces",
        )),
    }
}

/// Reserves a consecutive pair of allocator namespaces (inode, then payload).
///
/// # Errors
///
/// - [`SharedMetadataError::Integrity`] when a namespace does not fit in 32 bits.
/// - Typed refusals and transport errors.
pub async fn reserve_allocator_namespaces(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<AllocatorNamespacePair> {
    let cmd = reserve_counter_cmd(
        keys.reserve_counter_keys(),
        LuaCounterReservation::AllocatorNamespaces,
    );
    let reply = execute_fcall(transport, &cmd, OP_RESERVE, ctx).await?;
    match decode_reserve_reply(reply, LuaCounterReservation::AllocatorNamespaces)? {
        LuaReserveReply::AllocatorNamespaces { first, second } => Ok(AllocatorNamespacePair {
            inode_namespace: namespace(first)?,
            payload_namespace: namespace(second)?,
        }),
        LuaReserveReply::ClientSlot(_) => Err(integrity(
            OP_RESERVE,
            "allocator reply carried a client slot",
        )),
    }
}

/// Converts a reserved namespace into its 24-bit `u32` form.
fn namespace(value: u64) -> SharedMetadataResult<u32> {
    u32::try_from(value).map_err(|_| integrity(OP_RESERVE, "allocator namespace out of range"))
}

/// Advances the payload upload watermark for one namespace, monotonically.
///
/// Returns the watermark after the call.
///
/// # Errors
///
/// Typed refusals and transport errors from the watermark function.
pub async fn advance_payload_upload_watermark(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    watermark: PayloadUploadWatermark,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<u64> {
    let cmd = advance_watermark_cmd(
        keys.advance_watermark_keys(),
        watermark.namespace,
        watermark.acked_through,
    );
    let reply = execute_fcall(transport, &cmd, OP_WATERMARK, ctx).await?;
    decode_advance_watermark_reply(reply)
}

/// Runs one bounded event-log prune step and returns `(pruned_rows, prune_floor)`.
///
/// `sfs_prune_event_log` fences on the Janitor lock, policy epoch, and the
/// `maintain` capability set required by `proto.requirements_json`. The script
/// caps `max_batches` at 64.
///
/// # Errors
///
/// - [`SharedMetadataError::Storage`] when `max_batches` does not fit in `u32`.
/// - [`SharedMetadataError::Integrity`] for a negative row count from the script.
/// - Typed refusals (`MAINTENANCE_FENCED`, etc.) and transport errors.
#[expect(
    clippy::too_many_arguments,
    reason = "pruning requires transport, keys, epoch, lock owner/token, batch cap, maintain capabilities, and call context"
)]
pub async fn prune_event_log_step(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    maintenance_epoch: u64,
    owner: &str,
    fencing_token: i64,
    max_batches: usize,
    maintain_capabilities: &[String],
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<(usize, i64)> {
    let max_batches =
        u32::try_from(max_batches).map_err(|_| storage(OP_PRUNE, "max batches out of range"))?;
    let cmd = prune_event_log_cmd(
        keys.prune_event_log_keys(),
        &LuaPruneRequest {
            maintenance_epoch,
            owner: owner.to_owned(),
            fencing_token,
            max_batches,
            maintain_capabilities: maintain_capabilities.to_vec(),
        },
    );
    let reply = execute_fcall(transport, &cmd, OP_PRUNE, ctx).await?;
    let pruned = decode_prune_reply(reply)?;
    let rows = usize::try_from(pruned.pruned_rows)
        .map_err(|_| integrity(OP_PRUNE, "pruned row count out of range"))?;
    Ok((rows, pruned.event_log_prune_floor))
}

/// Removes every static key of one volume with a single bounded `UNLINK`.
///
/// **Explicit admin and test teardown only.** It uses the fixed key list from
/// [`VolumeKeys::all_volume_keys`], never `KEYS`, `SCAN`, or `FLUSHDB`. It does
/// not touch the dynamic `chk:*` and `snap:proofs:*` keys, nor the global
/// indexes. The caller removes those.
///
/// # Errors
///
/// Transport errors mapped through [`super::transport::map_transport_error`].
pub async fn unlink_volume_keys(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<()> {
    let mut cmd = redis::cmd("UNLINK");
    for key in keys.all_volume_keys() {
        cmd.arg(key);
    }
    execute_durable(transport, &cmd, OP_UNLINK, ctx)
        .await
        .map(|_| ())
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use redis::Arg;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::client_sessions::SessionCapabilities;
    use crate::redis_engine::keyspace::RedisKeyPrefix;
    use crate::redis_engine::transport::RedisTransportFuture;
    use crate::redis_transport::{
        DurableWriteOutcome, RedisAdmission, RedisTransportError, RedisTransportResult,
    };
    use crate::schema::FormatInfoDataStore;

    /// Replays scripted replies in call order and records every command.
    struct RecordingTransport {
        replies: Mutex<VecDeque<RedisTransportResult<Value>>>,
        commands: Mutex<Vec<Vec<String>>>,
    }

    impl RecordingTransport {
        fn new(replies: Vec<Value>) -> Self {
            Self::new_results(replies.into_iter().map(Ok).collect())
        }

        fn new_results(replies: Vec<RedisTransportResult<Value>>) -> Self {
            Self {
                replies: Mutex::new(replies.into()),
                commands: Mutex::new(Vec::new()),
            }
        }

        fn next(&self, cmd: &redis::Cmd) -> RedisTransportResult<Value> {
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

    fn durable() -> DurableWriteOutcome {
        DurableWriteOutcome {
            numlocal: 1,
            numreplicas: 0,
        }
    }

    fn unavailable() -> RedisTransportError {
        RedisTransportError::Unavailable {
            endpoint: "redis://test".to_owned(),
            detail: RedactedBackendMessage::new("connection dropped"),
        }
    }

    impl RedisCommandTransport for RecordingTransport {
        fn admission(&self) -> RedisAdmission {
            RedisAdmission::ReadWrite
        }

        fn query_value<'a>(
            &'a self,
            cmd: &'a redis::Cmd,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, Value> {
            let reply = self.next(cmd);
            Box::pin(async move { reply })
        }

        fn execute_fcall_waitaof<'a>(
            &'a self,
            cmd: &'a redis::Cmd,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, (Value, DurableWriteOutcome)> {
            let reply = self.next(cmd);
            Box::pin(async move { reply.map(|value| (value, durable())) })
        }

        fn execute_durable_write<'a>(
            &'a self,
            cmd: &'a redis::Cmd,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, (Value, DurableWriteOutcome)> {
            let reply = self.next(cmd);
            Box::pin(async move { reply.map(|value| (value, durable())) })
        }

        fn execute_waitaof<'a>(
            &'a self,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, DurableWriteOutcome> {
            unreachable!("bootstrap tests issue no bare WAITAOF")
        }

        fn reprove_admission<'a>(
            &'a self,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, RedisAdmission> {
            unreachable!("bootstrap tests issue no admission probe")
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

    fn bulk(text: &str) -> Value {
        Value::BulkString(text.as_bytes().to_vec())
    }

    fn keys() -> VolumeKeys {
        VolumeKeys::new(&RedisKeyPrefix::default_v1(), 7).expect("valid volume id")
    }

    fn global() -> GlobalKeys {
        GlobalKeys::new(&RedisKeyPrefix::default_v1())
    }

    fn ctx() -> RemoteCallContext {
        RemoteCallContext::with_timeout(Duration::from_secs(30), CancellationToken::new())
    }

    fn full_layout_reply() -> Value {
        let lua = studiofs_meta_v1_checksum();
        let items = RedisLayoutComponent::ALL
            .into_iter()
            .flat_map(|component| {
                let checksum = if component == RedisLayoutComponent::RedisLuaLibrary {
                    lua.clone()
                } else {
                    sha256_hex_16(component.as_str().as_bytes())
                };
                let record = LayoutComponentRecord {
                    version: 1,
                    checksum,
                    applied_at_ms: 1_700_000_000_000,
                };
                [bulk(component.as_str()), bulk(&record.encode())]
            })
            .collect();
        Value::Array(items)
    }

    fn library_list_with_code(name: &str, code: &str) -> Value {
        Value::Array(vec![Value::Map(vec![
            (bulk("library_name"), bulk(name)),
            (bulk("library_code"), bulk(code)),
        ])])
    }

    fn library_list(name: &str) -> Value {
        library_list_with_code(name, STUDIOFS_META_V1_SOURCE)
    }

    fn time_reply(seconds: i64, micros: i64) -> Value {
        Value::Array(vec![bulk(&seconds.to_string()), bulk(&micros.to_string())])
    }

    fn format_info() -> FormatInfo {
        FormatInfo::new(
            "vol".to_owned(),
            "uuid-1".to_owned(),
            FormatInfoDataStore {
                endpoint: "https://s3.example.com".to_owned(),
                bucket: "bucket".to_owned(),
                access_key: "ak".to_owned(),
                secret_key: "sk-bootstrap-secret".to_owned(),
                region: "us-east-1".to_owned(),
            },
            4,
        )
        .expect("format info")
    }

    fn fence_epoch(epoch: u64) -> PublicationFenceReason {
        PublicationFenceReason::PolicyEpochStale {
            expected: epoch,
            found: 0,
        }
    }

    #[tokio::test]
    async fn validate_layout_passes_with_full_registry_and_loaded_library() {
        let transport = RecordingTransport::new(vec![
            full_layout_reply(),
            library_list(REDIS_LUA_LIBRARY_NAME),
        ]);
        validate_layout_and_library(&transport, &global(), &ctx())
            .await
            .unwrap();
        let commands = transport.commands();
        assert_eq!(commands.len(), 2);
        assert_eq!(
            commands[1],
            vec![
                "FUNCTION",
                "LIST",
                "LIBRARYNAME",
                REDIS_LUA_LIBRARY_NAME,
                "WITHCODE",
            ]
        );
    }

    #[tokio::test]
    async fn validate_layout_fails_closed_when_loaded_library_code_differs_from_registry() {
        let transport = RecordingTransport::new(vec![
            full_layout_reply(),
            library_list_with_code(
                REDIS_LUA_LIBRARY_NAME,
                "#!lua name=studiofs_meta_v1\n-- tampered",
            ),
        ]);
        let err = validate_layout_and_library(&transport, &global(), &ctx())
            .await
            .unwrap_err();
        assert!(matches!(err, SharedMetadataError::RepairRequired { .. }));
    }

    #[tokio::test]
    async fn validate_layout_fails_closed_when_library_code_field_is_missing() {
        let transport = RecordingTransport::new(vec![
            full_layout_reply(),
            Value::Array(vec![Value::Map(vec![(
                bulk("library_name"),
                bulk(REDIS_LUA_LIBRARY_NAME),
            )])]),
        ]);
        let err = validate_layout_and_library(&transport, &global(), &ctx())
            .await
            .unwrap_err();
        assert!(matches!(err, SharedMetadataError::Integrity { .. }));
    }

    #[tokio::test]
    async fn validate_layout_fails_closed_when_function_list_is_empty() {
        let transport =
            RecordingTransport::new(vec![full_layout_reply(), Value::Array(Vec::new())]);
        let error = validate_layout_and_library(&transport, &global(), &ctx())
            .await
            .unwrap_err();
        assert!(matches!(error, SharedMetadataError::RepairRequired { .. }));
    }

    #[tokio::test]
    async fn validate_layout_ignores_glob_matches_that_are_not_the_exact_library() {
        let transport = RecordingTransport::new(vec![
            full_layout_reply(),
            library_list("studiofs_meta_v1_old"),
        ]);
        let error = validate_layout_and_library(&transport, &global(), &ctx())
            .await
            .unwrap_err();
        assert!(matches!(error, SharedMetadataError::RepairRequired { .. }));
    }

    #[tokio::test]
    async fn validate_layout_rejects_empty_registry_before_library_check() {
        let transport = RecordingTransport::new(vec![Value::Array(Vec::new())]);
        let error = validate_layout_and_library(&transport, &global(), &ctx())
            .await
            .unwrap_err();
        assert!(matches!(error, SharedMetadataError::RepairRequired { .. }));
        assert_eq!(
            transport.commands().len(),
            1,
            "no FUNCTION LIST after failure"
        );
    }

    #[tokio::test]
    async fn install_loads_library_then_writes_all_eight_components() {
        let transport = RecordingTransport::new(vec![
            Value::Array(Vec::new()),
            bulk(REDIS_LUA_LIBRARY_NAME),
            time_reply(1_700_000_000, 123_456),
            Value::Int(8),
        ]);
        install_layout_and_library(&transport, &global(), &ctx())
            .await
            .unwrap();
        let commands = transport.commands();
        assert_eq!(commands[0][0], "HGETALL");
        assert_eq!(&commands[1][..3], ["FUNCTION", "LOAD", "REPLACE"]);
        assert_eq!(commands[2][0], "TIME");
        assert_eq!(commands[3][0], "HSET");
        // HSET, key, then 8 field/value pairs.
        assert_eq!(commands[3].len(), 2 + 16);
        let lua_record = commands[3]
            .windows(2)
            .find(|pair| pair[0] == "redis_lua_library")
            .expect("lua library record");
        assert_eq!(
            lua_record[1],
            format!("1:{}:1700000000123", studiofs_meta_v1_checksum())
        );
    }

    #[tokio::test]
    async fn install_refuses_to_downgrade_newer_layout_before_loading_library() {
        let transport = RecordingTransport::new(vec![Value::Array(vec![
            bulk("redis_core"),
            bulk("2:0123456789abcdef:1700000000000"),
        ])]);
        let error = install_layout_and_library(&transport, &global(), &ctx())
            .await
            .unwrap_err();
        assert_eq!(
            error,
            SharedMetadataError::UpgradeRequired {
                reason: UpgradeRequiredReason::SchemaComponentNewer {
                    component: "redis_core".to_owned(),
                    found: 2,
                    known: 1,
                },
            }
        );
        assert_eq!(
            transport.commands().len(),
            1,
            "FUNCTION LOAD REPLACE must not run when layout is newer"
        );
    }

    #[tokio::test]
    async fn initialize_volume_reserves_identity_atomically_then_activates_meta_after_payloads() {
        let transport = RecordingTransport::new(vec![
            Value::Int(0),
            Value::Array(vec![bulk("ok")]),
            time_reply(1_700_000_000, 0),
            Value::Int(1),
            Value::Int(1),
            Value::Int(1),
        ]);
        let keys = initialize_volume(
            &transport,
            &RedisKeyPrefix::default_v1(),
            7,
            &format_info(),
            &VolumeSettings::default(),
            &ctx(),
        )
        .await
        .unwrap();
        assert_eq!(keys.meta, "sfs:v1:{v:7}:meta");

        let writes: Vec<String> = transport
            .commands()
            .iter()
            .filter(|args| args[0] != "EXISTS" && args[0] != "TIME")
            .map(|args| format!("{} {}", args[0], args[1]))
            .collect();
        assert_eq!(
            writes,
            vec![
                "FCALL sfs_reserve_volume_identity".to_owned(),
                "SET sfs:v1:{v:7}:format_info".to_owned(),
                "HSET sfs:v1:{v:7}:settings".to_owned(),
                "HSET sfs:v1:{v:7}:meta".to_owned(),
            ]
        );
    }

    #[tokio::test]
    async fn initialize_volume_refuses_existing_meta_without_writing() {
        let transport = RecordingTransport::new(vec![Value::Int(1)]);
        let error = initialize_volume(
            &transport,
            &RedisKeyPrefix::default_v1(),
            7,
            &format_info(),
            &VolumeSettings::default(),
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, SharedMetadataError::Storage { .. }));
        assert_eq!(transport.commands().len(), 1);
        assert!(!format!("{error:?}").contains("sk-bootstrap-secret"));
    }

    #[tokio::test]
    async fn initialize_volume_refuses_duplicate_identity_from_atomic_reservation() {
        let transport = RecordingTransport::new(vec![
            Value::Int(0),
            Value::Array(vec![
                bulk("err"),
                bulk("VOLUME_ALREADY_EXISTS"),
                bulk("name"),
            ]),
        ]);
        let error = initialize_volume(
            &transport,
            &RedisKeyPrefix::default_v1(),
            7,
            &format_info(),
            &VolumeSettings::default(),
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, SharedMetadataError::Storage { .. }));
        assert_eq!(transport.commands().len(), 2);
    }

    #[tokio::test]
    async fn initialize_volume_reconciles_unknown_meta_write_when_active_without_releasing_global()
    {
        let active_meta = Value::Array(vec![
            bulk("volume_id"),
            bulk("7"),
            bulk("name"),
            bulk("vol"),
            bulk("uuid"),
            bulk("uuid-1"),
            bulk("state"),
            bulk("active"),
        ]);
        let transport = RecordingTransport::new_results(vec![
            Ok(Value::Int(0)),                  // EXISTS meta
            Ok(Value::Array(vec![bulk("ok")])), // sfs_reserve_volume_identity
            Ok(time_reply(1_700_000_000, 0)),   // TIME
            Ok(Value::Int(1)),                  // SET format_info
            Ok(Value::Int(1)),                  // HSET settings
            Err(unavailable()),                 // HSET meta (lost reply after commit)
            Ok(active_meta),                    // HGETALL meta -> active!
            Ok(Value::Array(vec![bulk("ok")])), // sfs_touch_aof_barrier
        ]);
        let keys = initialize_volume(
            &transport,
            &RedisKeyPrefix::default_v1(),
            7,
            &format_info(),
            &VolumeSettings::default(),
            &ctx(),
        )
        .await
        .expect("reconciled active meta must succeed");
        assert_eq!(keys.meta, "sfs:v1:{v:7}:meta");
        let commands = transport.commands();
        assert!(
            commands
                .iter()
                .all(|args| args.get(1).map(String::as_str) != Some("sfs_release_volume_identity")),
            "must NOT release global reservation when meta is active"
        );
        assert_eq!(
            commands
                .last()
                .and_then(|args| args.get(1))
                .map(String::as_str),
            Some("sfs_touch_aof_barrier")
        );
    }

    #[tokio::test]
    async fn initialize_volume_preserves_global_registration_when_meta_probe_fails() {
        let transport = RecordingTransport::new_results(vec![
            Ok(Value::Int(0)),                  // EXISTS meta
            Ok(Value::Array(vec![bulk("ok")])), // sfs_reserve_volume_identity
            Ok(time_reply(1_700_000_000, 0)),   // TIME
            Ok(Value::Int(1)),                  // SET format_info
            Ok(Value::Int(1)),                  // HSET settings
            Err(unavailable()),                 // HSET meta (unknown outcome)
            Err(unavailable()),                 // HGETALL meta (cannot verify absence)
        ]);
        let error = initialize_volume(
            &transport,
            &RedisKeyPrefix::default_v1(),
            7,
            &format_info(),
            &VolumeSettings::default(),
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, SharedMetadataError::Unavailable { .. }));
        assert!(
            transport
                .commands()
                .iter()
                .all(|args| args.get(1).map(String::as_str) != Some("sfs_release_volume_identity")),
            "must NOT release global registration while meta outcome is still unknown"
        );
    }

    #[tokio::test]
    async fn initialize_volume_releases_global_registration_only_after_proving_meta_absent() {
        let transport = RecordingTransport::new_results(vec![
            Ok(Value::Int(0)),                  // EXISTS meta
            Ok(Value::Array(vec![bulk("ok")])), // sfs_reserve_volume_identity
            Ok(time_reply(1_700_000_000, 0)),   // TIME
            Ok(Value::Int(1)),                  // SET format_info
            Ok(Value::Int(1)),                  // HSET settings
            Err(unavailable()),                 // HSET meta (failed before commit)
            Ok(Value::Array(Vec::new())),       // HGETALL meta -> empty (proven absent)
            Ok(Value::Int(2)),                  // UNLINK format_info settings
            Ok(Value::Array(vec![bulk("ok")])), // sfs_release_volume_identity
        ]);
        let error = initialize_volume(
            &transport,
            &RedisKeyPrefix::default_v1(),
            7,
            &format_info(),
            &VolumeSettings::default(),
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, SharedMetadataError::Unavailable { .. }));
        let commands = transport.commands();
        assert_eq!(commands[7][0], "UNLINK");
        assert_eq!(commands[8][1], "sfs_release_volume_identity");
    }

    #[tokio::test]
    async fn initialize_volume_rolls_back_on_pre_activation_failure() {
        let transport = RecordingTransport::new_results(vec![
            Ok(Value::Int(0)),                  // EXISTS meta
            Ok(Value::Array(vec![bulk("ok")])), // sfs_reserve_volume_identity
            Ok(time_reply(1_700_000_000, 0)),   // TIME
            Err(unavailable()),                 // SET format_info fails before meta is sent
            Ok(Value::Int(0)),                  // UNLINK format_info settings
            Ok(Value::Array(vec![bulk("ok")])), // sfs_release_volume_identity
        ]);
        let error = initialize_volume(
            &transport,
            &RedisKeyPrefix::default_v1(),
            7,
            &format_info(),
            &VolumeSettings::default(),
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, SharedMetadataError::Unavailable { .. }));
        let commands = transport.commands();
        assert_eq!(commands[4][0], "UNLINK");
        assert_eq!(commands[5][1], "sfs_release_volume_identity");
    }

    #[tokio::test]
    async fn unlink_uses_one_bounded_command_over_known_keys() {
        let transport = RecordingTransport::new(vec![Value::Int(54)]);
        unlink_volume_keys(&transport, &keys(), &ctx())
            .await
            .unwrap();
        let commands = transport.commands();
        assert_eq!(commands.len(), 1);
        assert_eq!(commands[0][0], "UNLINK");
        assert_eq!(commands[0].len(), 1 + keys().all_volume_keys().len());
        for forbidden in ["KEYS", "SCAN", "FLUSHDB", "FLUSHALL"] {
            assert!(commands.iter().all(|args| args[0] != forbidden));
        }
    }

    #[tokio::test]
    async fn session_lifecycle_decodes_fencing_token_policy_epoch_and_expiry() {
        let request = SessionRegistrationRequest {
            volume_id: 7,
            session_id: Uuid::nil(),
            owner: "client-slot:1".to_owned(),
            build: "test".to_owned(),
            capabilities: SessionCapabilities {
                volume_format_min: 7,
                volume_format_max: 7,
                write_requirement_max: 1,
                read: Vec::new(),
                write: Vec::new(),
                maintain: Vec::new(),
            },
            policy_epoch: 0,
            ttl: Duration::from_secs(30),
        };
        let ok = |token: i64, epoch: i64| {
            Value::Array(vec![
                bulk("ok"),
                Value::Int(token),
                Value::Int(epoch),
                Value::Int(1_700_000_000_000),
                Value::Int(1_700_000_030_000),
            ])
        };
        let transport = RecordingTransport::new(vec![ok(7, 0), ok(8, 0), ok(9, 0)]);
        let lease = register_session(&transport, &keys(), &request, &ctx())
            .await
            .unwrap();
        assert_eq!(lease.fencing_token, 7);
        assert_eq!(lease.policy_epoch, 0);
        assert_eq!(lease.expires_at.timestamp_millis(), 1_700_000_030_000);

        let renewed = renew_session(
            &transport,
            &keys(),
            &lease,
            0,
            Duration::from_secs(30),
            true,
            &ctx(),
        )
        .await
        .unwrap();
        assert_eq!(renewed.fencing_token, 8);
        assert_eq!(renewed.policy_epoch, 0);

        close_session(&transport, &keys(), lease.session_id, &lease.owner, &ctx())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn register_refuses_epoch_mismatch_atomically_in_script() {
        let request = SessionRegistrationRequest {
            volume_id: 7,
            session_id: Uuid::nil(),
            owner: "o".to_owned(),
            build: "b".to_owned(),
            capabilities: SessionCapabilities {
                volume_format_min: 7,
                volume_format_max: 7,
                write_requirement_max: 1,
                read: Vec::new(),
                write: Vec::new(),
                maintain: Vec::new(),
            },
            policy_epoch: 5,
            ttl: Duration::from_secs(30),
        };
        let transport = RecordingTransport::new(vec![Value::Array(vec![
            bulk("err"),
            bulk("POLICY_EPOCH_STALE"),
            Value::Int(5),
            Value::Int(0),
        ])]);
        let error = register_session(&transport, &keys(), &request, &ctx())
            .await
            .unwrap_err();
        assert_eq!(
            error,
            SharedMetadataError::PublicationFenced(fence_epoch(5))
        );
        assert_eq!(transport.commands().len(), 1, "only one atomic FCALL ran");
        assert_eq!(transport.commands()[0][0], "FCALL");
    }

    #[tokio::test]
    async fn renew_refuses_stale_lease_epoch_without_io() {
        let lease = SessionLease {
            session_id: Uuid::nil(),
            owner: "o".to_owned(),
            fencing_token: 1,
            policy_epoch: 2,
            expires_at: DateTime::<Utc>::from_timestamp_millis(1_700_000_000_000).unwrap(),
        };
        let transport = RecordingTransport::new(Vec::new());
        let error = renew_session(
            &transport,
            &keys(),
            &lease,
            3,
            Duration::from_secs(30),
            true,
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, SharedMetadataError::PublicationFenced(_)));
        assert!(transport.commands().is_empty());
    }

    #[tokio::test]
    async fn reserve_and_watermark_decode_typed_replies() {
        let transport = RecordingTransport::new(vec![
            Value::Array(vec![bulk("ok"), Value::Int(5)]),
            Value::Array(vec![bulk("ok"), Value::Int(3), Value::Int(4)]),
            Value::Array(vec![bulk("ok"), Value::Int(10)]),
            Value::Array(vec![bulk("ok"), Value::Int(2), Value::Int(9)]),
        ]);
        assert_eq!(
            reserve_client_slot(&transport, &keys(), &ctx())
                .await
                .unwrap(),
            5
        );
        let pair = reserve_allocator_namespaces(&transport, &keys(), &ctx())
            .await
            .unwrap();
        assert_eq!(
            pair,
            AllocatorNamespacePair {
                inode_namespace: 3,
                payload_namespace: 4,
            }
        );
        let watermark = advance_payload_upload_watermark(
            &transport,
            &keys(),
            PayloadUploadWatermark {
                namespace: 3,
                acked_through: 10,
            },
            &ctx(),
        )
        .await
        .unwrap();
        assert_eq!(watermark, 10);
        let (rows, floor) =
            prune_event_log_step(&transport, &keys(), 0, "janitor:1", 9, 64, &[], &ctx())
                .await
                .unwrap();
        assert_eq!((rows, floor), (2, 9));
    }
}
