//! Deployment layout validation, explicit init/upgrade installation, session and
//! allocator helpers, and volume creation/teardown over `studiofs_meta_v1`.
//!
//! Mount, read, and write paths call only [`validate_layout_and_library`](crate::redis_engine::bootstrap::validate_layout_and_library). It
//! never installs or replaces anything. [`install_layout_and_library`](crate::redis_engine::bootstrap::install_layout_and_library),
//! [`initialize_volume`](crate::redis_engine::bootstrap::initialize_volume), [`recover_volume_init`](crate::redis_engine::bootstrap::recover_volume_init), and [`unlink_volume_keys`](crate::redis_engine::bootstrap::unlink_volume_keys)
//! are explicit init, admin, or test operations.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::collections::BTreeMap;
use std::time::Duration;

use jiff::Timestamp;
use redis::Value;
use uuid::Uuid;

use crate::engine::UpgradeRequiredReason;
use crate::schema::FormatInfo;
use crate::shared_metadata::error::{
    PublicationFenceReason, RedactedBackendMessage, SharedMetadataError, SharedMetadataResult,
};
use crate::shared_metadata::lifecycle::crypto::VolumeIdentityProvisioning;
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
    LuaAbortVolumeInit, LuaAbortVolumeInitReply, LuaActivateVolume, LuaCommitLayoutRequest,
    LuaCounterReservation, LuaLayoutComponentEntry, LuaPruneReply, LuaPruneRequest,
    LuaRegisterSession, LuaRenewSession, LuaReserveReply, LuaSessionListing, LuaSessionReply,
    LuaStageVolumeInit, STUDIOFS_META_V1_SOURCE, abort_volume_init_cmd, activate_volume_cmd,
    advance_watermark_cmd, close_session_cmd, commit_layout_cmd, decode_abort_volume_init_reply,
    decode_activate_volume_reply, decode_advance_watermark_reply, decode_close_session_reply,
    decode_commit_layout_reply, decode_list_sessions_reply, decode_prune_reply,
    decode_prune_sessions_reply, decode_register_session_reply,
    decode_release_volume_identity_reply, decode_renew_session_reply, decode_reserve_reply,
    decode_reserve_volume_identity_reply, decode_stage_volume_init_reply, list_sessions_cmd,
    prune_event_log_cmd, prune_expired_sessions_cmd, register_session_cmd,
    release_volume_identity_cmd, renew_session_cmd, reserve_counter_cmd,
    reserve_volume_identity_cmd, stage_volume_init_cmd, studiofs_meta_v1_checksum,
};
use super::publish::{AOF_CONFIRM_TTL, ensure_aof_barrier};
use super::settings::{
    bytes_of, encode_crypto_key_json, execute_durable, execute_fcall, integrity, query, read_hash,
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

/// Exclusive lease TTL for `P:{global}:layout:lock` while installing/upgrading layout & library.
const LAYOUT_INSTALL_LOCK_TTL_MS: u64 = 60_000;
const RELEASE_LOCK_EVAL: &str = "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end";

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

enum LoadedLibraryState {
    Absent,
    MatchesExpected,
    Mismatch,
}

/// Inspects `FUNCTION LIST LIBRARYNAME studiofs_meta_v1 WITHCODE` and compares
/// the live source checksum against this binary's [`studiofs_meta_v1_checksum`].
///
/// `FUNCTION LIST LIBRARYNAME` matches a glob, so the returned name is compared
/// exactly.
async fn inspect_loaded_library(
    transport: &dyn RedisCommandTransport,
    operation: &'static str,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<LoadedLibraryState> {
    let mut cmd = redis::cmd("FUNCTION");
    cmd.arg("LIST")
        .arg("LIBRARYNAME")
        .arg(REDIS_LUA_LIBRARY_NAME)
        .arg("WITHCODE");
    let Value::Array(libraries) = query(transport, &cmd, operation, ctx).await? else {
        return Err(integrity(operation, "FUNCTION LIST reply is not an array"));
    };
    let Some(entry) = libraries.iter().find(|library| {
        library_field(library, b"library_name").as_deref()
            == Some(REDIS_LUA_LIBRARY_NAME.as_bytes())
    }) else {
        return Ok(LoadedLibraryState::Absent);
    };
    let Some(loaded_code) = library_field(entry, b"library_code") else {
        return Err(integrity(
            operation,
            "FUNCTION LIST WITHCODE reply omitted library_code",
        ));
    };
    let loaded_checksum = sha256_hex_16(&loaded_code);
    if loaded_checksum == studiofs_meta_v1_checksum() {
        Ok(LoadedLibraryState::MatchesExpected)
    } else {
        Ok(LoadedLibraryState::Mismatch)
    }
}

/// Confirms `studiofs_meta_v1` is loaded AND its actual loaded source code
/// checksum matches this binary's [`studiofs_meta_v1_checksum`].
pub(super) async fn ensure_library_loaded(
    transport: &dyn RedisCommandTransport,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<()> {
    match inspect_loaded_library(transport, OP_VALIDATE, ctx).await? {
        LoadedLibraryState::MatchesExpected => Ok(()),
        LoadedLibraryState::Absent => Err(SharedMetadataError::RepairRequired {
            detail: RedactedBackendMessage::new(
                "studiofs_meta_v1 Redis Function library is not loaded; explicit install required",
            ),
        }),
        LoadedLibraryState::Mismatch => Err(SharedMetadataError::RepairRequired {
            detail: RedactedBackendMessage::new(
                "loaded studiofs_meta_v1 library checksum differs - explicit install or upgrade required",
            ),
        }),
    }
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

/// Best-effort compare-and-delete release of `P:{global}:layout:lock`.
/// Uses built-in `EVAL` so it works even before `studiofs_meta_v1` is loaded.
async fn release_layout_lock(
    transport: &dyn RedisCommandTransport,
    lock_key: &str,
    lock_token: &str,
    ctx: &RemoteCallContext,
) {
    let mut cmd = redis::cmd("EVAL");
    cmd.arg(RELEASE_LOCK_EVAL)
        .arg(1_i64)
        .arg(lock_key)
        .arg(lock_token);
    let _ = execute_durable(transport, &cmd, OP_INSTALL, ctx).await;
}

/// Checks that no existing record in `P:{global}:layout` is unknown, malformed, or newer.
async fn check_layout_not_newer(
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
    Ok(())
}

/// Loads the Redis Function library (without replacing any differing server-wide
/// revision) and records every layout component for this prefix.
///
/// **Explicit init and test path only.** Because Redis Functions are
/// instance-global while `P:{global}:layout` and `P:{global}:layout:lock` are
/// prefix-scoped, this function **never** executes `FUNCTION LOAD REPLACE`:
///
/// 1. Acquires the prefix lock `P:{global}:layout:lock` (`SET NX PX`) and
///    validates that no existing component in `P:{global}:layout` is newer,
///    unknown, or malformed.
/// 2. Inspects `FUNCTION LIST LIBRARYNAME studiofs_meta_v1 WITHCODE`:
///    - if already loaded with this binary's exact checksum, reuses it with
///      zero `FUNCTION LOAD` calls (safe across prefixes on one instance);
///    - if absent, loads it with non-replacing `FUNCTION LOAD` (Redis
///      atomically rejects concurrent cross-prefix loads; a concurrent load of
///      the identical revision is accepted, while a differing revision fails
///      closed);
///    - if already loaded with a different checksum, fails closed with
///      [`SharedMetadataError::RepairRequired`] instead of overwriting
///      server-wide functions used by another prefix or newer binary.
/// 3. Commits all eight `P:{global}:layout` records atomically via
///    `sfs_commit_layout` (re-checking lock ownership and versions) and
///    releases `P:{global}:layout:lock`.
///
/// # Errors
///
/// - [`SharedMetadataError::LeaseLost`] when another installation holds the
///   prefix install lock or the lock expires before commit.
/// - [`SharedMetadataError::UpgradeRequired`] when an existing layout component
///   is newer than this binary supports.
/// - [`SharedMetadataError::RepairRequired`] when an existing layout component
///   is unknown or malformed, or a different `studiofs_meta_v1` library revision
///   is already loaded on the Redis instance.
/// - Transport errors mapped through [`super::transport::map_transport_error`].
/// - [`SharedMetadataError::Integrity`] for an unexpected reply shape.
pub async fn install_layout_and_library(
    transport: &dyn RedisCommandTransport,
    global: &GlobalKeys,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<()> {
    let lock_token = Uuid::new_v4().to_string();
    let mut acquire = redis::cmd("SET");
    acquire
        .arg(&global.layout_lock)
        .arg(&lock_token)
        .arg("NX")
        .arg("PX")
        .arg(LAYOUT_INSTALL_LOCK_TTL_MS);
    let acquired = execute_durable(transport, &acquire, OP_INSTALL, ctx).await?;
    if matches!(acquired, Value::Nil) {
        return Err(SharedMetadataError::LeaseLost {
            lease_kind: "redis_layout_install",
            detail: RedactedBackendMessage::new(
                "another redis layout installation or upgrade is already in progress",
            ),
        });
    }

    let install_result: SharedMetadataResult<()> = async {
        check_layout_not_newer(transport, global, ctx).await?;

        match inspect_loaded_library(transport, OP_INSTALL, ctx).await? {
            LoadedLibraryState::MatchesExpected => {}
            LoadedLibraryState::Mismatch => {
                return Err(SharedMetadataError::RepairRequired {
                    detail: RedactedBackendMessage::new(
                        "loaded studiofs_meta_v1 library checksum differs - refusing to replace server-wide functions",
                    ),
                });
            }
            LoadedLibraryState::Absent => {
                // Non-replacing `FUNCTION LOAD`: Redis atomically refuses any
                // concurrent load of the same library name with zero overwrites.
                let mut load = redis::cmd("FUNCTION");
                load.arg("LOAD").arg(STUDIOFS_META_V1_SOURCE);
                if let Err(load_err) = execute_durable(transport, &load, OP_INSTALL, ctx).await {
                    match inspect_loaded_library(transport, OP_INSTALL, ctx).await {
                        Ok(LoadedLibraryState::MatchesExpected) => {}
                        Ok(LoadedLibraryState::Mismatch) => {
                            return Err(SharedMetadataError::RepairRequired {
                                detail: RedactedBackendMessage::new(
                                    "concurrent installer loaded a different studiofs_meta_v1 revision - refusing to replace server-wide functions",
                                ),
                            });
                        }
                        Ok(LoadedLibraryState::Absent) | Err(_) => return Err(load_err),
                    }
                }
            }
        }

        let lua_checksum = studiofs_meta_v1_checksum();
        let components = RedisLayoutComponent::ALL
            .into_iter()
            .map(|component| {
                let checksum = match component {
                    RedisLayoutComponent::RedisLuaLibrary => lua_checksum.clone(),
                    _ => sha256_hex_16(component.as_str().as_bytes()),
                };
                LuaLayoutComponentEntry {
                    name: component.as_str().to_owned(),
                    version: component.expected_version(),
                    checksum,
                }
            })
            .collect();
        let commit_cmd = commit_layout_cmd(
            global.layout_commit_keys(),
            &LuaCommitLayoutRequest {
                lock_token: lock_token.clone(),
                components,
            },
        );
        let commit_reply = execute_fcall(transport, &commit_cmd, OP_INSTALL, ctx).await?;
        decode_commit_layout_reply(commit_reply)
    }
    .await;

    if let Err(error) = install_result {
        release_layout_lock(transport, &global.layout_lock, &lock_token, ctx).await;
        return Err(error);
    }
    Ok(())
}

/// Releases the `{global}` volume identity reservation best-effort.
///
/// Must ONLY be called when activation cannot occur: either after a definite
/// no-write refusal before activation, or after `sfs_abort_volume_init`
/// atomically destroyed `init_token` on the server.
async fn release_global_identity(
    transport: &dyn RedisCommandTransport,
    globals: &GlobalKeys,
    volume_id: i64,
    format_info: &FormatInfo,
    owner: &str,
    ctx: &RemoteCallContext,
) {
    let release_cmd = release_volume_identity_cmd(
        globals.volume_identity_keys(),
        volume_id,
        &format_info.name,
        &format_info.uuid,
        owner,
    );
    if let Ok(reply) = execute_fcall(transport, &release_cmd, OP_INIT_VOLUME, ctx).await {
        let _ = decode_release_volume_identity_reply(reply);
    }
}

/// Creates a fresh active volume under `prefix` and `volume_id`.
///
/// **Explicit init, admin, and test path only.** Uses a server-fenced 2-phase
/// protocol so a delayed in-flight activation packet can never orphan an active
/// volume outside the `{global}` registry:
///
/// 1. Refuses an existing `meta` hash and validates serialization locally.
/// 2. Atomically reserves `(volume_id, name, uuid)` in `{global}` via
///    `sfs_reserve_volume_identity`. An unknown outcome is not resumed: it
///    returns `RepairRequired`, so only the attempt that won the reservation
///    ever stages under it.
/// 3. Atomically stages `format_info` + `settings` with a unique per-attempt
///    `init_token` via `sfs_stage_volume_init`. On a definite Phase-1 refusal
///    (zero writes), the `{global}` release is attempted. On an unknown outcome
///    (`Unavailable`, `Cancelled`, `DeadlineExceeded`) the attempt's token is
///    fenced with `sfs_abort_volume_init`, which rolls back a committed stage and
///    also fences an empty slot, so a delayed stage of that token is refused;
///    the `{global}` release is then attempted. When the abort does not confirm,
///    `{global}` stays reserved until [`recover_volume_init`].
/// 4. Atomically activates `meta=active` and clears `init_token` via
///    `sfs_activate_volume`, which requires `settings.init_token == init_token`
///    and `meta` absent.
/// 5. If `sfs_activate_volume` returns an error (including a timeout while the
///    command is still in flight on another connection), calls the atomic
///    server-side fence `sfs_abort_volume_init`:
///    - `AlreadyActive`: `meta=active` already committed; proves AOF durability
///      via [`ensure_aof_barrier`] and returns `Ok(keys)` with `{global}` intact.
///    - `Aborted`: the server atomically deleted `format_info` and `settings`
///      (destroying `init_token`), permanently preventing any delayed in-flight
///      `sfs_activate_volume(init_token)` from activating the volume; the
///      `{global}` release is then attempted and the original error is returned.
///    - `Err(_)`: the server-side abort did not confirm; fails closed while
///      preserving `{global}` until [`recover_volume_init`].
///
/// Every `{global}` release above is a separate, best-effort request: its
/// transport and reply errors are ignored, so a connection lost between the
/// fence and the release can leave the identity reserved even though
/// activation is already impossible. [`recover_volume_init`] releases it.
///
/// # Errors
///
/// - [`SharedMetadataError::Storage`] when the volume, its name, or its UUID already exists.
/// - [`SharedMetadataError::RepairRequired`] when the outcome stays unknown and
///   the identity stays reserved; resolve it with [`recover_volume_init`].
/// - [`SharedMetadataError::Integrity`] for an unexpected reply shape.
/// - Transport errors mapped through [`super::transport::map_transport_error`].
pub async fn initialize_volume(
    transport: &dyn RedisCommandTransport,
    prefix: &RedisKeyPrefix,
    volume_id: i64,
    format_info: &FormatInfo,
    initial_settings: &VolumeSettings,
    identity: &VolumeIdentityProvisioning<'_>,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<VolumeKeys> {
    let keys = VolumeKeys::new(prefix, volume_id)?;
    let globals = GlobalKeys::new(prefix);

    let mut exists = redis::cmd("EXISTS");
    exists.arg(&keys.meta);
    if query_typed::<i64>(transport, &exists, OP_INIT_VOLUME, ctx).await? != 0 {
        return Err(storage(OP_INIT_VOLUME, "volume metadata already exists"));
    }

    let format_json = serde_json::to_vec(format_info)
        .map_err(|_| storage(OP_INIT_VOLUME, "format info serialization failed"))?;
    let settings_json = serde_json::to_vec(initial_settings)
        .map_err(|_| storage(OP_INIT_VOLUME, "settings serialization failed"))?;
    let crypto_key_json = encode_crypto_key_json(&identity.active_key)
        .map_err(|_| storage(OP_INIT_VOLUME, "crypto key serialization failed"))?;

    // Atomically check and reserve (volume_id, name, uuid) in the {global} slot.
    // An unknown outcome is never resumed here: only the call that saw the
    // reservation succeed may stage under it, so no competing attempt can
    // activate after this call releases it. `recover_volume_init` resolves it.
    // One token per attempt: it owns the `{global}` reservation and the staging.
    let init_token = Uuid::new_v4().to_string();
    let reserve_cmd = reserve_volume_identity_cmd(
        globals.volume_identity_keys(),
        volume_id,
        &format_info.name,
        &format_info.uuid,
        &init_token,
    );
    match execute_fcall(transport, &reserve_cmd, OP_INIT_VOLUME, ctx)
        .await
        .and_then(decode_reserve_volume_identity_reply)
    {
        Ok(()) => {}
        Err(error) if is_unknown_init_outcome(&error) => {
            return Err(init_recovery_required(volume_id));
        }
        Err(error) => return Err(error),
    }

    let stage_cmd = stage_volume_init_cmd(
        keys.volume_init_keys(),
        &LuaStageVolumeInit {
            init_token: init_token.clone(),
            format_json,
            settings_revision: initial_settings.revision,
            settings_json,
        },
    );
    let now_ms = match execute_fcall(transport, &stage_cmd, OP_INIT_VOLUME, ctx)
        .await
        .and_then(decode_stage_volume_init_reply)
    {
        Ok(now_ms) => now_ms,
        Err(error) if is_unknown_init_outcome(&error) => {
            // A committed stage is fenced and rolled back in place; a stage that
            // may still land keeps the reservation for `recover_volume_init`.
            match resolve_volume_init(
                transport,
                &keys,
                volume_id,
                &format_info.name,
                &format_info.uuid,
                &init_token,
                ctx,
            )
            .await
            {
                Ok(InitResolution::Active) => return Ok(keys),
                Ok(InitResolution::Aborted) => {
                    release_global_identity(
                        transport,
                        &globals,
                        volume_id,
                        format_info,
                        &init_token,
                        ctx,
                    )
                    .await;
                    return Err(error);
                }
                Ok(InitResolution::Unstaged) | Err(_) => {
                    return Err(init_recovery_required(volume_id));
                }
            }
        }
        Err(error) => {
            release_global_identity(
                transport,
                &globals,
                volume_id,
                format_info,
                &init_token,
                ctx,
            )
            .await;
            return Err(error);
        }
    };

    let activate_cmd = activate_volume_cmd(
        keys.volume_activate_keys(),
        &LuaActivateVolume {
            init_token: init_token.clone(),
            volume_id,
            name: format_info.name.clone(),
            uuid: format_info.uuid.clone(),
            metadata_format_version: SHARED_VOLUME_FORMAT.current,
            // Provision the baseline floor. Only an explicit cutover raises it.
            write_requirement: SHARED_WRITE_REQUIREMENT.min_supported,
            created_at_ms: now_ms,
            encryption_enabled: identity.encryption_enabled,
            encryption_format_version: identity.encryption_format_version,
            active_crypto_key_id: identity.active_key.key_id,
            crypto_key_json,
        },
    );
    if let Err(error) = execute_fcall(transport, &activate_cmd, OP_INIT_VOLUME, ctx)
        .await
        .and_then(decode_activate_volume_reply)
    {
        let abort_cmd = abort_volume_init_cmd(
            keys.volume_init_keys(),
            &LuaAbortVolumeInit {
                init_token: init_token.clone(),
                volume_id,
                name: format_info.name.clone(),
                uuid: format_info.uuid.clone(),
            },
        );
        match execute_fcall(transport, &abort_cmd, OP_INIT_VOLUME, ctx)
            .await
            .and_then(decode_abort_volume_init_reply)
        {
            Ok(LuaAbortVolumeInitReply::AlreadyActive) => {
                ensure_aof_barrier(transport, &keys, None, AOF_CONFIRM_TTL, ctx).await?;
                return Ok(keys);
            }
            Ok(LuaAbortVolumeInitReply::Aborted) => {
                release_global_identity(
                    transport,
                    &globals,
                    volume_id,
                    format_info,
                    &init_token,
                    ctx,
                )
                .await;
                return Err(error);
            }
            Err(_) => {
                return Err(init_recovery_required(volume_id));
            }
        }
    }

    Ok(keys)
}

/// Server-confirmed state of one volume initialization attempt.
enum InitResolution {
    /// `meta=active` matches the identity (AOF barrier confirmed).
    Active,
    /// Staging carrying the token was atomically deleted; activation is fenced.
    Aborted,
    /// Neither `meta`, `format_info`, nor `settings` exists.
    Unstaged,
}

/// Fences one attempt's `init_token` with `sfs_abort_volume_init`, probing
/// `{v:<id>}` when the token is not staged. Never touches `{global}`.
async fn resolve_volume_init(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    volume_id: i64,
    name: &str,
    uuid: &str,
    init_token: &str,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<InitResolution> {
    let abort_cmd = abort_volume_init_cmd(
        keys.volume_init_keys(),
        &LuaAbortVolumeInit {
            init_token: init_token.to_owned(),
            volume_id,
            name: name.to_owned(),
            uuid: uuid.to_owned(),
        },
    );
    match execute_fcall(transport, &abort_cmd, OP_INIT_VOLUME, ctx)
        .await
        .and_then(decode_abort_volume_init_reply)
    {
        Ok(LuaAbortVolumeInitReply::AlreadyActive) => {
            ensure_aof_barrier(transport, keys, None, AOF_CONFIRM_TTL, ctx).await?;
            Ok(InitResolution::Active)
        }
        Ok(LuaAbortVolumeInitReply::Aborted) => Ok(InitResolution::Aborted),
        Err(error @ SharedMetadataError::Storage { .. }) => {
            // Token not staged (or another attempt's state): only an empty slot
            // is a conclusive answer; anything else stays fail-closed.
            let mut exists = redis::cmd("EXISTS");
            exists.arg(&keys.volume_init_keys()[..]);
            if query_typed::<i64>(transport, &exists, OP_INIT_VOLUME, ctx).await? == 0 {
                Ok(InitResolution::Unstaged)
            } else {
                Err(error)
            }
        }
        Err(error) => Err(error),
    }
}

/// Transport outcomes after which an init `FCALL` may or may not have run.
const fn is_unknown_init_outcome(error: &SharedMetadataError) -> bool {
    matches!(
        error,
        SharedMetadataError::Unavailable { .. }
            | SharedMetadataError::Cancelled { .. }
            | SharedMetadataError::DeadlineExceeded { .. }
    )
}

/// Error for an initialization whose outcome is unknown and whose `{global}`
/// identity stays reserved until [`recover_volume_init`] resolves it.
fn init_recovery_required(volume_id: i64) -> SharedMetadataError {
    SharedMetadataError::RepairRequired {
        detail: RedactedBackendMessage::new(format!(
            "volume {volume_id} initialization outcome is unknown and its identity stays reserved; run recover_volume_init"
        )),
    }
}

/// Result of [`recover_volume_init`].
#[derive(Debug)]
pub enum VolumeInitRecovery {
    /// The attempt had committed: the volume is active and registered.
    Active(Box<VolumeKeys>),
    /// This call fenced the attempt and released its `{global}` reservation, so
    /// a plain [`initialize_volume`] retry can proceed.
    RolledBack,
    /// No reservation owner was found; any staging left for the volume ID was
    /// fenced. This is not proof that none can appear: a reservation request
    /// still in flight may commit later, and a retry then reports the identity
    /// as already registered. Run this function again in that case.
    NotReserved,
}

/// Resolves an initialization that [`initialize_volume`] left unknown (its
/// [`SharedMetadataError::RepairRequired`]), so the identity is not wedged.
///
/// **Explicit admin path.** Precondition: no `initialize_volume` for this
/// volume is in progress, and no new one starts until this call returns
/// successfully (rerun it after an unknown outcome). The reservation owner is
/// read from `P:{global}:vol:init_owner`, and release is conditional on that
/// owner, so a delayed or repeated release never removes a newer reservation. A committed activation is reported as `Active`; a staged token
/// is atomically aborted (fencing any delayed activation); an empty `{v:<id>}`
/// slot proves no activation can occur. In the last two cases the `{global}`
/// reservation is released. Idempotent: if a delayed stage lands afterwards and
/// blocks a retry, rerun this function.
///
/// # Errors
///
/// - [`SharedMetadataError::Storage`] when the slot holds another attempt's state
///   or a different volume.
/// - Transport errors mapped through [`super::transport::map_transport_error`].
pub async fn recover_volume_init(
    transport: &dyn RedisCommandTransport,
    prefix: &RedisKeyPrefix,
    volume_id: i64,
    format_info: &FormatInfo,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<VolumeInitRecovery> {
    recover_volume_init_by_identity(
        transport,
        prefix,
        volume_id,
        &format_info.name,
        &format_info.uuid,
        ctx,
    )
    .await
}

/// [`recover_volume_init`] by the reserved name and UUID, for a reservation
/// whose `format_info` was never staged.
///
/// # Errors
///
/// As [`recover_volume_init`].
pub async fn recover_volume_init_by_identity(
    transport: &dyn RedisCommandTransport,
    prefix: &RedisKeyPrefix,
    volume_id: i64,
    name: &str,
    uuid: &str,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<VolumeInitRecovery> {
    let keys = VolumeKeys::new(prefix, volume_id)?;
    let globals = GlobalKeys::new(prefix);
    let hget_text = |key: &str, field: String| {
        let mut cmd = redis::cmd("HGET");
        cmd.arg(key).arg(field);
        async move {
            Ok::<_, SharedMetadataError>(
                bytes_of(&query(transport, &cmd, OP_INIT_VOLUME, ctx).await?)
                    .map(|raw| String::from_utf8_lossy(&raw).into_owned()),
            )
        }
    };
    let owner = hget_text(&globals.vol_init_owner, volume_id.to_string()).await?;
    let staged = hget_text(&keys.settings, "init_token".to_owned()).await?;
    // A staged token from an older attempt (its stage landed late) is fenced too;
    // with neither token a fresh one never matches, so abort only reports active
    // or falls through to the empty-slot probe.
    let abort_token = staged
        .or_else(|| owner.clone())
        .unwrap_or_else(|| Uuid::new_v4().to_string());
    match resolve_volume_init(transport, &keys, volume_id, name, uuid, &abort_token, ctx).await? {
        InitResolution::Active => Ok(VolumeInitRecovery::Active(Box::new(keys))),
        InitResolution::Aborted | InitResolution::Unstaged => {
            // Release only the reservation read above: a delayed or repeated
            // release cannot remove a newer attempt's reservation.
            let Some(owner) = owner else {
                return Ok(VolumeInitRecovery::NotReserved);
            };
            let release_cmd = release_volume_identity_cmd(
                globals.volume_identity_keys(),
                volume_id,
                name,
                uuid,
                &owner,
            );
            decode_release_volume_identity_reply(
                execute_fcall(transport, &release_cmd, OP_INIT_VOLUME, ctx).await?,
            )?;
            Ok(VolumeInitRecovery::RolledBack)
        }
    }
}

/// Converts a `Duration` lease TTL into the milliseconds the Lua functions take.
fn ttl_millis(ttl: Duration, operation: &'static str) -> SharedMetadataResult<u64> {
    u64::try_from(ttl.as_millis()).map_err(|_| storage(operation, "lease ttl out of range"))
}

/// Converts a session lease TTL to milliseconds, refusing zero.
///
/// A zero or sub-millisecond TTL truncates to 0 ms, which the script refuses.
/// Callers check it before any I/O, so a deterministic refusal can never be
/// mistaken for an unknown outcome and reconciled.
///
/// # Errors
///
/// [`SharedMetadataError::Storage`] for a TTL below 1 ms or out of range.
pub(super) fn lease_ttl_millis(
    ttl: Duration,
    operation: &'static str,
) -> SharedMetadataResult<u64> {
    match ttl_millis(ttl, operation)? {
        0 => Err(storage(operation, "lease ttl out of range")),
        millis => Ok(millis),
    }
}

/// Converts the server's lease expiry into a UTC timestamp.
fn lease_expiry(
    session: &LuaSessionReply,
    operation: &'static str,
) -> SharedMetadataResult<Timestamp> {
    Timestamp::from_millisecond(session.lease_expires_at_ms)
        .map_err(|_| integrity(operation, "lease expiry out of range"))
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
            ttl_ms: lease_ttl_millis(request.ttl, OP_REGISTER)?,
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
/// `sfs_renew_session`). The caller's fencing token must match the stored one
/// in both modes. `require_live = true` fails closed on expiry. `false`
/// reacquires an expired lease with `fencing_token + 1`, as the port contract
/// requires.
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
    // `require_live` (publication refresh) needs the exact epoch; a port
    // renewal may carry an older lease epoch, which the script advances.
    let stale = if require_live {
        lease.policy_epoch != policy_epoch
    } else {
        lease.policy_epoch > policy_epoch
    };
    if stale {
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
            ttl_ms: lease_ttl_millis(ttl, OP_RENEW)?,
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

const OP_LIST_SESSIONS: &str = "list_sessions";
const OP_PRUNE_SESSIONS: &str = "prune_expired_sessions";

/// Reads every stored session record and the server clock with `sfs_list_sessions`.
///
/// Read-only: a query, never a durable write, so it is safe to repeat.
///
/// # Errors
///
/// - [`SharedMetadataError::Storage`] when the table exceeds the listing bound.
/// - [`SharedMetadataError::Integrity`] for a malformed reply.
/// - Transport errors mapped through [`super::transport::map_transport_error`].
pub async fn list_session_records(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<LuaSessionListing> {
    let [meta, sess_data, _] = keys.session_keys();
    let cmd = list_sessions_cmd([meta, sess_data]);
    let reply = query(transport, &cmd, OP_LIST_SESSIONS, ctx).await?;
    decode_list_sessions_reply(reply)
}

/// Deletes up to `max_sessions` session records expired strictly before
/// `now - retention`, in one atomic `sfs_prune_expired_sessions` call.
///
/// Touches only `meta`, `sess:data` and `sess:exp`; `client:ack` is never named.
/// Returns the number of session records deleted.
///
/// # Errors
///
/// - [`SharedMetadataError::Storage`] when `retention` does not fit in milliseconds.
/// - Typed refusals (`VOLUME_NOT_ACTIVE`, `INVALID_ARGUMENT`) and transport errors.
pub async fn prune_expired_sessions(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    retention: Duration,
    max_sessions: u64,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<u64> {
    let retention_ms = ttl_millis(retention, OP_PRUNE_SESSIONS)?;
    let cmd = prune_expired_sessions_cmd(keys.session_keys(), retention_ms, max_sessions);
    let reply = execute_fcall(transport, &cmd, OP_PRUNE_SESSIONS, ctx).await?;
    decode_prune_sessions_reply(reply)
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

/// Runs one bounded event-log prune step.
///
/// `sfs_prune_event_log` fences on the policy epoch and the `maintain`
/// capability set required by `proto.requirements_json`, then deletes at most
/// `min(max_batches, 64)` complete batches at or below the safe target: the
/// published baseline checkpoint version bounded by retained snapshot sources
/// and cuts. Deletion and the floor advance are one atomic script, so replay
/// readers either see the batches or the advanced floor, never a hole.
///
/// # Errors
///
/// - [`SharedMetadataError::Storage`] when `max_batches` is zero or does not fit in `u32`.
/// - Typed refusals (`MAINTENANCE_FENCED`, etc.) and transport errors.
pub async fn prune_event_log_step(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    maintenance_epoch: u64,
    max_batches: usize,
    maintain_capabilities: &[String],
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<LuaPruneReply> {
    let max_batches = u32::try_from(max_batches)
        .ok()
        .filter(|batches| *batches > 0)
        .ok_or_else(|| storage(OP_PRUNE, "max batches out of range"))?;
    let cmd = prune_event_log_cmd(
        keys.prune_event_log_keys(),
        &LuaPruneRequest {
            maintenance_epoch,
            max_batches,
            maintain_capabilities: maintain_capabilities.to_vec(),
        },
    );
    let reply = execute_fcall(transport, &cmd, OP_PRUNE, ctx).await?;
    let pruned = decode_prune_reply(reply)?;
    if pruned.pruned_rows < 0 || pruned.total_pruned_rows < pruned.pruned_rows {
        return Err(integrity(OP_PRUNE, "pruned row count out of range"));
    }
    Ok(pruned)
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
    use crate::schema::{EncryptionConfig, FormatInfoDataStore};
    use crate::shared_metadata::lifecycle::crypto::validate_volume_crypto_provisioning;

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
        assert!(
            err.to_string()
                .contains("explicit install or upgrade required")
        );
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
    async fn install_acquires_lock_loads_library_without_replace_then_commits_all_eight_components()
    {
        let transport = RecordingTransport::new(vec![
            Value::SimpleString("OK".to_owned()), // SET layout:lock NX PX
            Value::Array(Vec::new()),             // HGETALL layout
            Value::Array(Vec::new()),             // FUNCTION LIST WITHCODE (absent)
            bulk(REDIS_LUA_LIBRARY_NAME),         // FUNCTION LOAD (no REPLACE!)
            Value::Array(vec![bulk("ok")]),       // FCALL sfs_commit_layout
        ]);
        install_layout_and_library(&transport, &global(), &ctx())
            .await
            .unwrap();
        let commands = transport.commands();
        assert_eq!(commands[0][0], "SET");
        assert_eq!(commands[0][1], global().layout_lock);
        assert_eq!(commands[1][0], "HGETALL");
        assert_eq!(commands[2][0], "FUNCTION");
        assert_eq!(commands[2][1], "LIST");
        assert_eq!(&commands[3][..2], ["FUNCTION", "LOAD"]);
        assert_ne!(
            commands[3][2], "REPLACE",
            "install_layout_and_library must NEVER pass REPLACE"
        );
        assert_eq!(commands[4][0], "FCALL");
        assert_eq!(commands[4][1], "sfs_commit_layout");
        // FCALL, name, numkeys(2), 2 keys, lock_token, count(8), then 8 * 3 triples.
        assert_eq!(commands[4].len(), 3 + 2 + 2 + 24);
        let lua_entry = commands[4]
            .windows(3)
            .find(|triple| triple[0] == "redis_lua_library")
            .expect("lua library component");
        assert_eq!(lua_entry[1], "1");
        assert_eq!(lua_entry[2], studiofs_meta_v1_checksum());
    }

    #[tokio::test]
    async fn install_reuses_identical_loaded_library_without_calling_function_load() {
        let transport = RecordingTransport::new(vec![
            Value::SimpleString("OK".to_owned()), // SET layout:lock NX PX
            Value::Array(Vec::new()),             // HGETALL layout
            library_list(REDIS_LUA_LIBRARY_NAME), // FUNCTION LIST WITHCODE (exact match)
            Value::Array(vec![bulk("ok")]),       // FCALL sfs_commit_layout
        ]);
        install_layout_and_library(&transport, &global(), &ctx())
            .await
            .unwrap();
        let commands = transport.commands();
        assert_eq!(commands.len(), 4);
        assert!(
            commands
                .iter()
                .all(|args| !(args[0] == "FUNCTION"
                    && args.get(1).map(String::as_str) == Some("LOAD"))),
            "matching loaded library must be reused without FUNCTION LOAD"
        );
    }

    #[tokio::test]
    async fn install_refuses_to_overwrite_differing_server_wide_library_and_releases_lock() {
        let transport = RecordingTransport::new(vec![
            Value::SimpleString("OK".to_owned()), // SET layout:lock NX PX
            Value::Array(Vec::new()),             // HGETALL layout
            library_list_with_code(
                REDIS_LUA_LIBRARY_NAME,
                "#!lua name=studiofs_meta_v1\n-- different prefix revision",
            ), // FUNCTION LIST WITHCODE (different checksum!)
            Value::Int(1),                        // EVAL release layout:lock
        ]);
        let error = install_layout_and_library(&transport, &global(), &ctx())
            .await
            .unwrap_err();
        assert!(matches!(error, SharedMetadataError::RepairRequired { .. }));
        assert!(
            error
                .to_string()
                .contains("refusing to replace server-wide functions")
        );
        let commands = transport.commands();
        assert_eq!(commands.len(), 4);
        assert!(
            commands
                .iter()
                .all(|args| !(args[0] == "FUNCTION"
                    && args.get(1).map(String::as_str) == Some("LOAD"))),
            "must never call FUNCTION LOAD when a different library revision is already loaded"
        );
        assert_eq!(commands[3][0], "EVAL");
    }

    #[tokio::test]
    async fn install_refuses_when_concurrent_cross_prefix_load_installs_different_revision() {
        let transport = RecordingTransport::new_results(vec![
            Ok(Value::SimpleString("OK".to_owned())), // SET layout:lock NX PX
            Ok(Value::Array(Vec::new())),             // HGETALL layout
            Ok(Value::Array(Vec::new())),             // FUNCTION LIST WITHCODE (absent)
            Err(unavailable()), // FUNCTION LOAD rejected because another prefix won
            Ok(library_list_with_code(
                REDIS_LUA_LIBRARY_NAME,
                "#!lua name=studiofs_meta_v1\n-- newer concurrent revision",
            )), // re-read FUNCTION LIST WITHCODE -> different checksum!
            Ok(Value::Int(1)),  // EVAL release layout:lock
        ]);
        let error = install_layout_and_library(&transport, &global(), &ctx())
            .await
            .unwrap_err();
        assert!(matches!(error, SharedMetadataError::RepairRequired { .. }));
        assert!(
            error
                .to_string()
                .contains("refusing to replace server-wide functions")
        );
        assert_eq!(transport.commands().last().unwrap()[0], "EVAL");
    }

    #[tokio::test]
    async fn install_refuses_concurrent_installer_when_layout_lock_is_held() {
        let transport = RecordingTransport::new(vec![Value::Nil]);
        let error = install_layout_and_library(&transport, &global(), &ctx())
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            SharedMetadataError::LeaseLost {
                lease_kind: "redis_layout_install",
                ..
            }
        ));
        assert_eq!(transport.commands().len(), 1);
    }

    #[tokio::test]
    async fn install_refuses_to_downgrade_newer_layout_before_loading_library_and_releases_lock() {
        let transport = RecordingTransport::new(vec![
            Value::SimpleString("OK".to_owned()), // SET layout:lock NX PX
            Value::Array(vec![
                bulk("redis_core"),
                bulk("2:0123456789abcdef:1700000000000"),
            ]), // HGETALL layout
            Value::Int(1),                        // EVAL release layout:lock
        ]);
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
        let commands = transport.commands();
        assert_eq!(commands.len(), 3);
        assert!(
            commands.iter().all(|args| args[0] != "FUNCTION"),
            "FUNCTION must not run when layout is newer"
        );
        assert_eq!(commands[2][0], "EVAL");
    }

    #[tokio::test]
    async fn initialize_volume_never_stages_under_unknown_identity_reservation() {
        let transport = RecordingTransport::new_results(vec![
            Ok(Value::Int(0)),  // EXISTS meta
            Err(unavailable()), // sfs_reserve_volume_identity (reply lost)
        ]);
        let err = init_volume_7(&transport).await.unwrap_err();
        assert!(matches!(err, SharedMetadataError::RepairRequired { .. }));
        assert_eq!(
            transport.commands().len(),
            2,
            "an unconfirmed reservation must not be resumed, staged, or released"
        );
    }

    #[tokio::test]
    async fn initialize_volume_reserves_identity_stages_then_activates_fenced() {
        let transport = RecordingTransport::new(vec![
            Value::Int(0),
            Value::Array(vec![bulk("ok")]),
            Value::Array(vec![bulk("ok"), Value::Int(1_700_000_000_000)]),
            Value::Array(vec![bulk("ok")]),
        ]);
        let keys = initialize_volume(
            &transport,
            &RedisKeyPrefix::default_v1(),
            7,
            &format_info(),
            &VolumeSettings::default(),
            &validate_volume_crypto_provisioning(4096, &encryption_fixture()).expect("identity"),
            &ctx(),
        )
        .await
        .unwrap();
        assert_eq!(keys.meta, "sfs:v1:{v:7}:meta");

        let writes: Vec<String> = transport
            .commands()
            .iter()
            .filter(|args| args[0] != "EXISTS")
            .map(|args| format!("{} {}", args[0], args[1]))
            .collect();
        assert_eq!(
            writes,
            vec![
                "FCALL sfs_reserve_volume_identity".to_owned(),
                "FCALL sfs_stage_volume_init".to_owned(),
                "FCALL sfs_activate_volume".to_owned(),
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
            &validate_volume_crypto_provisioning(4096, &encryption_fixture()).expect("identity"),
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
            &validate_volume_crypto_provisioning(4096, &encryption_fixture()).expect("identity"),
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, SharedMetadataError::Storage { .. }));
        assert_eq!(transport.commands().len(), 2);
    }

    #[tokio::test]
    async fn initialize_volume_reconciles_when_abort_fence_observes_active_volume() {
        let transport = RecordingTransport::new_results(vec![
            Ok(Value::Int(0)),                  // EXISTS meta
            Ok(Value::Array(vec![bulk("ok")])), // sfs_reserve_volume_identity
            Ok(Value::Array(vec![
                bulk("ok"),
                Value::Int(1_700_000_000_000),
            ])), // sfs_stage_volume_init
            Err(unavailable()),                 // sfs_activate_volume (lost reply after commit)
            Ok(Value::Array(vec![bulk("active")])), // sfs_abort_volume_init -> already active!
            Ok(Value::Array(vec![bulk("ok")])), // sfs_touch_aof_barrier
        ]);
        let keys = initialize_volume(
            &transport,
            &RedisKeyPrefix::default_v1(),
            7,
            &format_info(),
            &VolumeSettings::default(),
            &validate_volume_crypto_provisioning(4096, &encryption_fixture()).expect("identity"),
            &ctx(),
        )
        .await
        .expect("reconciled active volume must succeed");
        assert_eq!(keys.meta, "sfs:v1:{v:7}:meta");
        let commands = transport.commands();
        assert!(
            commands
                .iter()
                .all(|args| args.get(1).map(String::as_str) != Some("sfs_release_volume_identity")),
            "must NOT release global reservation when abort fence sees active volume"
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
    async fn initialize_volume_preserves_global_registration_when_abort_fence_fails() {
        let transport = RecordingTransport::new_results(vec![
            Ok(Value::Int(0)),                  // EXISTS meta
            Ok(Value::Array(vec![bulk("ok")])), // sfs_reserve_volume_identity
            Ok(Value::Array(vec![
                bulk("ok"),
                Value::Int(1_700_000_000_000),
            ])), // sfs_stage_volume_init
            Err(unavailable()),                 // sfs_activate_volume (unknown outcome)
            Err(unavailable()),                 // sfs_abort_volume_init (cannot fence server)
        ]);
        let error = initialize_volume(
            &transport,
            &RedisKeyPrefix::default_v1(),
            7,
            &format_info(),
            &VolumeSettings::default(),
            &validate_volume_crypto_provisioning(4096, &encryption_fixture()).expect("identity"),
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, SharedMetadataError::RepairRequired { .. }));
        assert!(
            transport
                .commands()
                .iter()
                .all(|args| args.get(1).map(String::as_str) != Some("sfs_release_volume_identity")),
            "must NOT release global registration without server-side abort fence confirmation"
        );
    }

    #[tokio::test]
    async fn initialize_volume_releases_global_only_after_server_abort_fence_confirms() {
        let transport = RecordingTransport::new_results(vec![
            Ok(Value::Int(0)),                  // EXISTS meta
            Ok(Value::Array(vec![bulk("ok")])), // sfs_reserve_volume_identity
            Ok(Value::Array(vec![
                bulk("ok"),
                Value::Int(1_700_000_000_000),
            ])), // sfs_stage_volume_init
            Err(unavailable()),                 // sfs_activate_volume (timed out / delayed)
            Ok(Value::Array(vec![bulk("aborted")])), // sfs_abort_volume_init destroyed init_token
            Ok(Value::Array(vec![bulk("ok")])), // sfs_release_volume_identity
        ]);
        let error = initialize_volume(
            &transport,
            &RedisKeyPrefix::default_v1(),
            7,
            &format_info(),
            &VolumeSettings::default(),
            &validate_volume_crypto_provisioning(4096, &encryption_fixture()).expect("identity"),
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, SharedMetadataError::Unavailable { .. }));
        let commands = transport.commands();
        assert_eq!(commands[4][1], "sfs_abort_volume_init");
        assert_eq!(commands[5][1], "sfs_release_volume_identity");
    }

    fn init_aborted() -> Value {
        Value::Array(vec![bulk("err"), bulk("VOLUME_INIT_ABORTED")])
    }

    async fn init_volume_7(transport: &RecordingTransport) -> SharedMetadataResult<VolumeKeys> {
        initialize_volume(
            transport,
            &RedisKeyPrefix::default_v1(),
            7,
            &format_info(),
            &VolumeSettings::default(),
            &validate_volume_crypto_provisioning(4096, &encryption_fixture()).expect("identity"),
            &ctx(),
        )
        .await
    }

    #[tokio::test]
    async fn initialize_volume_rolls_back_committed_stage_after_unknown_staging_outcome() {
        let transport = RecordingTransport::new_results(vec![
            Ok(Value::Int(0)),                       // EXISTS meta
            Ok(Value::Array(vec![bulk("ok")])),      // sfs_reserve_volume_identity
            Err(unavailable()), // sfs_stage_volume_init (committed, reply lost)
            Ok(Value::Array(vec![bulk("aborted")])), // sfs_abort_volume_init with own token
            Ok(Value::Array(vec![bulk("ok")])), // sfs_release_volume_identity
        ]);
        let err = init_volume_7(&transport).await.unwrap_err();
        assert!(matches!(err, SharedMetadataError::Unavailable { .. }));
        let commands = transport.commands();
        assert_eq!(commands[3][1], "sfs_abort_volume_init");
        assert_eq!(
            commands[3][6], commands[2][6],
            "abort must fence this attempt's token"
        );
        assert_eq!(commands[4][1], "sfs_release_volume_identity");
        assert_eq!(
            commands[1].last(),
            Some(&commands[2][6]),
            "reservation owner is the attempt's init token"
        );
        assert_eq!(commands[4].last(), Some(&commands[2][6]));
    }

    #[tokio::test]
    async fn initialize_volume_keeps_reservation_when_stage_may_still_be_in_flight() {
        let transport = RecordingTransport::new_results(vec![
            Ok(Value::Int(0)),                  // EXISTS meta
            Ok(Value::Array(vec![bulk("ok")])), // sfs_reserve_volume_identity
            Err(unavailable()),                 // sfs_stage_volume_init unknown
            Ok(init_aborted()),                 // token not staged (yet)
            Ok(Value::Int(0)),                  // EXISTS meta format_info settings
        ]);
        let err = init_volume_7(&transport).await.unwrap_err();
        assert!(matches!(err, SharedMetadataError::RepairRequired { .. }));
        assert_eq!(
            transport.commands().len(),
            5,
            "no release while stage may land"
        );
    }

    async fn recover_volume_7(
        transport: &RecordingTransport,
    ) -> SharedMetadataResult<VolumeInitRecovery> {
        recover_volume_init(
            transport,
            &RedisKeyPrefix::default_v1(),
            7,
            &format_info(),
            &ctx(),
        )
        .await
    }

    #[tokio::test]
    async fn recover_volume_init_aborts_staged_token_and_releases_only_owned_reservation() {
        let transport = RecordingTransport::new(vec![
            bulk("owner-attempt"),               // HGET vol:init_owner 7
            bulk("staged-attempt"),              // HGET settings init_token
            Value::Array(vec![bulk("aborted")]), // sfs_abort_volume_init
            Value::Array(vec![bulk("ok")]),      // sfs_release_volume_identity
        ]);
        let outcome = recover_volume_7(&transport).await.unwrap();
        assert!(matches!(outcome, VolumeInitRecovery::RolledBack));
        let commands = transport.commands();
        assert_eq!(
            commands[2][6], "staged-attempt",
            "abort fences the staged token"
        );
        assert_eq!(commands[3][1], "sfs_release_volume_identity");
        assert_eq!(
            commands[3].last().map(String::as_str),
            Some("owner-attempt"),
            "release is conditional on the owner read from {{global}}"
        );
    }

    #[tokio::test]
    async fn recover_volume_init_releases_owned_identity_for_empty_slot() {
        let transport = RecordingTransport::new(vec![
            bulk("owner-attempt"),          // HGET vol:init_owner 7
            Value::Nil,                     // HGET settings init_token
            init_aborted(),                 // sfs_abort_volume_init (owner token not staged)
            Value::Int(0),                  // EXISTS meta format_info settings
            Value::Array(vec![bulk("ok")]), // sfs_release_volume_identity
        ]);
        let outcome = recover_volume_7(&transport).await.unwrap();
        assert!(matches!(outcome, VolumeInitRecovery::RolledBack));
        let commands = transport.commands();
        assert_eq!(commands[2][6], "owner-attempt");
        assert_eq!(
            commands[4].last().map(String::as_str),
            Some("owner-attempt")
        );
    }

    #[tokio::test]
    async fn recover_volume_init_without_owner_never_releases() {
        let transport = RecordingTransport::new(vec![
            Value::Nil,     // HGET vol:init_owner 7
            Value::Nil,     // HGET settings init_token
            init_aborted(), // sfs_abort_volume_init (fresh token)
            Value::Int(0),  // EXISTS
        ]);
        let outcome = recover_volume_7(&transport).await.unwrap();
        assert!(matches!(outcome, VolumeInitRecovery::NotReserved));
        assert_eq!(
            transport.commands().len(),
            4,
            "nothing owned, nothing released"
        );
    }

    #[tokio::test]
    async fn recover_volume_init_fails_closed_on_unexplained_slot_state() {
        let transport = RecordingTransport::new(vec![
            bulk("owner-attempt"), // HGET vol:init_owner 7
            Value::Nil,            // HGET settings init_token
            init_aborted(),        // sfs_abort_volume_init
            Value::Int(1),         // EXISTS: format_info without a staged token
        ]);
        let err = recover_volume_7(&transport).await.unwrap_err();
        assert!(matches!(err, SharedMetadataError::Storage { .. }));
        assert_eq!(transport.commands().len(), 4, "must not release identity");
    }

    #[tokio::test]
    async fn initialize_volume_preserves_global_on_unknown_staging_outcome_and_releases_on_definite_refusal()
     {
        let unknown = RecordingTransport::new_results(vec![
            Ok(Value::Int(0)),                  // EXISTS meta
            Ok(Value::Array(vec![bulk("ok")])), // sfs_reserve_volume_identity
            Err(unavailable()),                 // sfs_stage_volume_init unknown outcome
            Err(unavailable()),                 // sfs_abort_volume_init also unknown
        ]);
        let err = initialize_volume(
            &unknown,
            &RedisKeyPrefix::default_v1(),
            7,
            &format_info(),
            &VolumeSettings::default(),
            &validate_volume_crypto_provisioning(4096, &encryption_fixture()).expect("identity"),
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, SharedMetadataError::RepairRequired { .. }));
        assert_eq!(
            unknown.commands().len(),
            4,
            "unknown staging outcome must not speculatively release global identity"
        );

        let refused = RecordingTransport::new_results(vec![
            Ok(Value::Int(0)),                  // EXISTS meta
            Ok(Value::Array(vec![bulk("ok")])), // sfs_reserve_volume_identity
            Ok(Value::Array(vec![
                bulk("err"),
                bulk("VOLUME_ALREADY_EXISTS"),
                bulk("staging"),
            ])), // definite Phase-1 refusal (0 writes)
            Ok(Value::Array(vec![bulk("ok")])), // sfs_release_volume_identity
        ]);
        let err = initialize_volume(
            &refused,
            &RedisKeyPrefix::default_v1(),
            7,
            &format_info(),
            &VolumeSettings::default(),
            &validate_volume_crypto_provisioning(4096, &encryption_fixture()).expect("identity"),
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, SharedMetadataError::Storage { .. }));
        assert_eq!(refused.commands()[3][1], "sfs_release_volume_identity");
    }

    fn encryption_fixture() -> EncryptionConfig {
        EncryptionConfig::new([0xAB; 32])
    }

    #[tokio::test]
    async fn initialize_volume_activation_commits_crypto_record_with_meta() {
        use base64::Engine as _;
        let encryption = encryption_fixture();
        let identity = validate_volume_crypto_provisioning(4096, &encryption).expect("identity");
        let transport = RecordingTransport::new(vec![
            Value::Int(0),
            Value::Array(vec![bulk("ok")]),
            Value::Array(vec![bulk("ok"), Value::Int(1_700_000_000_000)]),
            Value::Array(vec![bulk("ok")]),
        ]);
        initialize_volume(
            &transport,
            &RedisKeyPrefix::default_v1(),
            7,
            &format_info(),
            &VolumeSettings::default(),
            &identity,
            &ctx(),
        )
        .await
        .expect("volume initializes");

        let activate = transport
            .commands()
            .into_iter()
            .find(|args| args[1] == "sfs_activate_volume")
            .expect("activation command");
        // FCALL, function, numkeys, then the four KEYS, then the arguments.
        assert_eq!(activate[2], "4");
        assert_eq!(activate[6], "sfs:v1:{v:7}:crypto:keys");
        assert_eq!(activate[14], "1", "encryption_enabled");
        assert_eq!(activate[15], "1", "encryption_format_version");
        assert_eq!(activate[16], "1", "active_crypto_key_id");
        let json = &activate[17];
        assert!(json.contains("\"state\":\"active\""));
        assert!(json.contains("\"algorithm\":\"xchacha20poly1305-v1\""));
        let material = base64::engine::general_purpose::STANDARD.encode([0xAB; 32]);
        assert!(json.contains(&material), "record carries the key material");
    }

    #[tokio::test]
    async fn initialize_volume_takes_the_encryption_flag_from_the_config() {
        // Disabled encryption still writes the active key record, as PostgreSQL does.
        let mut encryption = encryption_fixture();
        encryption.enabled = false;
        let identity = validate_volume_crypto_provisioning(4096, &encryption).expect("identity");
        let transport = RecordingTransport::new(vec![
            Value::Int(0),
            Value::Array(vec![bulk("ok")]),
            Value::Array(vec![bulk("ok"), Value::Int(1_700_000_000_000)]),
            Value::Array(vec![bulk("ok")]),
        ]);
        initialize_volume(
            &transport,
            &RedisKeyPrefix::default_v1(),
            7,
            &format_info(),
            &VolumeSettings::default(),
            &identity,
            &ctx(),
        )
        .await
        .expect("volume initializes");

        let activate = transport
            .commands()
            .into_iter()
            .find(|args| args[1] == "sfs_activate_volume")
            .expect("activation command");
        assert_eq!(activate[14], "0", "encryption_enabled follows the config");
        assert_eq!(activate[16], "1", "active_crypto_key_id");
        assert!(activate[17].contains("\"state\":\"active\""));
    }

    #[tokio::test]
    async fn initialize_volume_maps_conflicting_crypto_key_refusal_to_integrity() {
        let encryption = encryption_fixture();
        let identity = validate_volume_crypto_provisioning(4096, &encryption).expect("identity");
        let transport = RecordingTransport::new(vec![
            Value::Int(0),
            Value::Array(vec![bulk("ok")]),
            Value::Array(vec![bulk("ok"), Value::Int(1_700_000_000_000)]),
            Value::Array(vec![
                bulk("err"),
                bulk("VOLUME_CRYPTO_KEY_CONFLICT"),
                bulk("1"),
            ]),
            Value::Array(vec![bulk("aborted")]),
            Value::Array(vec![bulk("ok")]),
        ]);
        let err = initialize_volume(
            &transport,
            &RedisKeyPrefix::default_v1(),
            7,
            &format_info(),
            &VolumeSettings::default(),
            &identity,
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, SharedMetadataError::Integrity { .. }),
            "a conflicting key record is an integrity failure, got {err:?}"
        );
    }

    #[test]
    fn activate_request_debug_redacts_key_material() {
        let request = LuaActivateVolume {
            init_token: "token".to_owned(),
            volume_id: 7,
            name: "vol".to_owned(),
            uuid: "uuid-1".to_owned(),
            metadata_format_version: 7,
            write_requirement: 1,
            created_at_ms: 1,
            encryption_enabled: true,
            encryption_format_version: 1,
            active_crypto_key_id: 1,
            crypto_key_json: "{\"key_material_b64\":\"SECRET-KEY-BYTES\"}".to_owned(),
        };
        let rendered = format!("{request:?}");
        assert!(rendered.contains("<redacted>"));
        assert!(!rendered.contains("SECRET-KEY-BYTES"));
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
        assert_eq!(lease.expires_at.as_millisecond(), 1_700_000_030_000);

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
            expires_at: Timestamp::from_millisecond(1_700_000_000_000).unwrap(),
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
            Value::Array(vec![
                bulk("ok"),
                Value::Int(2),
                Value::Int(9),
                Value::Int(12),
                Value::Int(5),
                Value::Int(1),
            ]),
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
        let pruned = prune_event_log_step(&transport, &keys(), 0, 64, &[], &ctx())
            .await
            .unwrap();
        assert_eq!(
            (
                pruned.pruned_rows,
                pruned.event_log_prune_floor,
                pruned.safe_target_floor,
                pruned.total_pruned_rows
            ),
            (2, 9, 12, 5)
        );
    }
}
