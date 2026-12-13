//! Volume settings, S3 settings, and retained-authority inspection over the
//! `studiofs_meta_v1` engine (SFS-1043).
//!
//! Settings CAS and S3 updates go through the Lua functions, which fence and
//! append the `SetVolumeSettings` event (wire tags 19-21) atomically. The Rust
//! side only reads, negotiates the protocol, and decodes replies. Errors never
//! carry `format_info` or any other credential-bearing text.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::collections::BTreeMap;
use std::fmt;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use redis::Value;
use zeroize::Zeroizing;

use crate::engine::MetaError;
use crate::redis_transport::DurableWriteOutcome;
use crate::schema::{ENCRYPTION_KEY_LENGTH, EncryptionAlgorithm, FormatInfo, Ino};
use crate::shared_metadata::error::{
    RedactedBackendMessage, SharedMetadataError, SharedMetadataResult,
};
use crate::shared_metadata::lifecycle::crypto::{ACTIVE_CRYPTO_KEY_STATE, VolumeCryptoKeyRecord};
use crate::shared_metadata::lifecycle::volume_settings::{
    VolumeSettingsCasEvaluation, VolumeSettingsChange, apply_shared_s3_settings_patch,
    evaluate_volume_settings_cas, verify_patched_s3_target,
};
use crate::shared_metadata::types::{
    RemoteCallContext, SharedS3SettingsUpdateRequest, VolumeSettingsCasOutcome,
    VolumeSettingsCasRequest,
};
use crate::trash::{RetainedEntry, VolumeSettings, decode_retained_entry};
use crate::volume_protocol::VolumeProtocol;

use super::keyspace::VolumeKeys;
use super::lua_library::{
    LuaS3UpdateReply, LuaS3UpdateRequest, LuaSettingsCasReply, LuaSettingsCasRequest,
    LuaSettingsEvent, cas_volume_settings_cmd, decode_cas_settings_reply, decode_update_s3_reply,
    update_s3_settings_cmd,
};
use super::notifications::{metadata_hint_payload, publish_hint};
use super::transport::{RedisCommandTransport, map_transport_error, query_typed};

const OP_READ_SETTINGS: &str = "read_volume_settings";
const OP_CAS: &str = "compare_and_set_volume_settings";
const OP_S3: &str = "update_shared_s3_settings";
const OP_LIST_AUTHORITY: &str = "list_retained_authority";
const OP_READ_RECEIPTS: &str = "read_retained_authority_receipts";
const OP_READ_CRYPTO: &str = "read_active_crypto_key";

/// Every field of a hash, keyed by raw field name, in deterministic order.
pub(crate) type HashFields = BTreeMap<Vec<u8>, Vec<u8>>;

/// Builds an [`SharedMetadataError::Integrity`] with a fixed, redacted detail.
pub(crate) fn integrity(operation: &'static str, detail: &str) -> SharedMetadataError {
    SharedMetadataError::Integrity {
        operation,
        detail: RedactedBackendMessage::new(detail),
    }
}

/// Builds a [`SharedMetadataError::Storage`] with a fixed, redacted detail.
pub(crate) fn storage(operation: &'static str, detail: &str) -> SharedMetadataError {
    SharedMetadataError::Storage {
        operation,
        detail: RedactedBackendMessage::new(detail),
    }
}

/// Maps a domain [`MetaError`] onto its typed shared error, keeping upgrade and
/// protocol refusals as their own categories.
pub(crate) fn map_meta_error(operation: &'static str, error: MetaError) -> SharedMetadataError {
    match error {
        MetaError::UpgradeRequired { reason } => SharedMetadataError::UpgradeRequired { reason },
        MetaError::VolumeProtocolRejected(rejection) => {
            SharedMetadataError::ProtocolRejected(rejection)
        }
        other => storage(operation, &other.to_string()),
    }
}

/// Extracts the bytes of a bulk or simple-string reply.
pub(crate) fn bytes_of(value: &Value) -> Option<Vec<u8>> {
    match value {
        Value::BulkString(bytes) => Some(bytes.clone()),
        Value::SimpleString(text) => Some(text.clone().into_bytes()),
        _ => None,
    }
}

/// Runs one read-only command and returns its raw reply.
pub(crate) async fn query(
    transport: &dyn RedisCommandTransport,
    cmd: &redis::Cmd,
    operation: &'static str,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<Value> {
    query_typed::<Value>(transport, cmd, operation, ctx).await
}

/// Runs a mutating `FCALL` pipelined with `WAITAOF` and returns the script reply.
pub(crate) async fn execute_fcall(
    transport: &dyn RedisCommandTransport,
    cmd: &redis::Cmd,
    operation: &'static str,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<Value> {
    ctx.check(operation)?;
    let (reply, _durability): (Value, DurableWriteOutcome) = transport
        .execute_fcall_waitaof(cmd, ctx)
        .await
        .map_err(|error| map_transport_error(operation, error, ctx))?;
    Ok(reply)
}

/// Runs an administrative write through the anchored durable pipeline and
/// returns the raw reply. Only init, upgrade, admin, and test paths use it.
pub(crate) async fn execute_durable(
    transport: &dyn RedisCommandTransport,
    cmd: &redis::Cmd,
    operation: &'static str,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<Value> {
    ctx.check(operation)?;
    let (reply, _durability): (Value, DurableWriteOutcome) = transport
        .execute_durable_write(cmd, ctx)
        .await
        .map_err(|error| map_transport_error(operation, error, ctx))?;
    Ok(reply)
}

/// Converts a `HGETALL`-style reply (RESP2 flat array, RESP3 map, or nil) into fields.
pub(crate) fn hash_fields(
    value: Value,
    operation: &'static str,
) -> SharedMetadataResult<HashFields> {
    let flat: Vec<Value> = match value {
        Value::Nil => Vec::new(),
        Value::Array(items) => items,
        Value::Map(pairs) => pairs
            .into_iter()
            .flat_map(|(name, value)| [name, value])
            .collect(),
        _ => return Err(integrity(operation, "unexpected hash reply type")),
    };
    if !flat.len().is_multiple_of(2) {
        return Err(integrity(operation, "hash reply has an odd element count"));
    }
    let mut fields = HashFields::new();
    let mut items = flat.into_iter();
    while let (Some(name), Some(value)) = (items.next(), items.next()) {
        let name =
            bytes_of(&name).ok_or_else(|| integrity(operation, "hash field is not bytes"))?;
        let value =
            bytes_of(&value).ok_or_else(|| integrity(operation, "hash value is not bytes"))?;
        fields.insert(name, value);
    }
    Ok(fields)
}

/// Visit bounded hash pages. Redis may repeat fields and return empty nonterminal pages.
/// Callers accumulate sets, so repeats cannot double-count references.
pub(super) async fn scan_hash(
    transport: &dyn RedisCommandTransport,
    key: &str,
    operation: &'static str,
    ctx: &RemoteCallContext,
    mut visit: impl FnMut(Vec<u8>, Vec<u8>) -> SharedMetadataResult<()>,
) -> SharedMetadataResult<()> {
    let mut cursor = 0_u64;
    loop {
        let mut cmd = redis::cmd("HSCAN");
        cmd.arg(key).arg(cursor).arg("COUNT").arg(512_u32);
        let Value::Array(reply) = query(transport, &cmd, operation, ctx).await? else {
            return Err(integrity(operation, "invalid HSCAN response"));
        };
        let [next, rows]: [Value; 2] = reply
            .try_into()
            .map_err(|_| integrity(operation, "invalid HSCAN shape"))?;
        cursor = bytes_of(&next)
            .and_then(|v| std::str::from_utf8(&v).ok()?.parse().ok())
            .ok_or_else(|| integrity(operation, "invalid HSCAN cursor"))?;
        if !matches!(rows, Value::Array(_) | Value::Map(_)) {
            return Err(integrity(operation, "invalid HSCAN rows"));
        }
        for (field, value) in hash_fields(rows, operation)? {
            visit(field, value)?;
        }
        if cursor == 0 {
            return Ok(());
        }
    }
}

/// Reads every field of the hash at `key` with `HGETALL`.
pub(crate) async fn read_hash(
    transport: &dyn RedisCommandTransport,
    key: &str,
    operation: &'static str,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<HashFields> {
    let mut cmd = redis::cmd("HGETALL");
    cmd.arg(key);
    hash_fields(query(transport, &cmd, operation, ctx).await?, operation)
}

/// Returns the raw bytes of a required hash field.
pub(crate) fn field<'a>(
    fields: &'a HashFields,
    name: &str,
    operation: &'static str,
) -> SharedMetadataResult<&'a [u8]> {
    fields
        .get(name.as_bytes())
        .map(Vec::as_slice)
        .ok_or_else(|| integrity(operation, "required hash field is missing"))
}

/// Returns a required hash field as UTF-8 text.
pub(crate) fn field_str<'a>(
    fields: &'a HashFields,
    name: &str,
    operation: &'static str,
) -> SharedMetadataResult<&'a str> {
    std::str::from_utf8(field(fields, name, operation)?)
        .map_err(|_| integrity(operation, "hash field is not UTF-8"))
}

/// Parses a required hash field as an unsigned decimal integer.
pub(crate) fn field_u64(
    fields: &HashFields,
    name: &str,
    operation: &'static str,
) -> SharedMetadataResult<u64> {
    field_str(fields, name, operation)?
        .parse()
        .map_err(|_| integrity(operation, "hash field is not an unsigned integer"))
}

/// Decodes the `settings` hash, failing closed when its revision disagrees with its payload.
fn decode_settings_fields(fields: &HashFields) -> SharedMetadataResult<VolumeSettings> {
    let revision = field_u64(fields, "revision", OP_READ_SETTINGS)?;
    let settings = VolumeSettings::decode_json(field(fields, "payload", OP_READ_SETTINGS)?)
        .map_err(|error| map_meta_error(OP_READ_SETTINGS, error))?;
    if settings.revision != revision {
        return Err(integrity(
            OP_READ_SETTINGS,
            "settings revision disagrees with payload",
        ));
    }
    Ok(settings)
}

/// Reads the authoritative `VolumeSettings` for the volume at `keys`.
///
/// An empty `settings` hash returns [`VolumeSettings::default`] only when the
/// volume `meta` hash exists; otherwise the volume is reported as not found.
///
/// # Errors
///
/// - [`SharedMetadataError::NotFound`] when neither `settings` nor `meta` exists.
/// - [`SharedMetadataError::Integrity`] for a malformed or inconsistent payload.
/// - [`SharedMetadataError::UpgradeRequired`] for settings fields this client cannot represent.
/// - Transport errors mapped through [`map_transport_error`].
pub async fn read_volume_settings(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<VolumeSettings> {
    let fields = read_hash(transport, &keys.settings, OP_READ_SETTINGS, ctx).await?;
    if fields.is_empty() {
        let mut exists = redis::cmd("EXISTS");
        exists.arg(&keys.meta);
        let count: i64 = query_typed(transport, &exists, OP_READ_SETTINGS, ctx).await?;
        if count == 0 {
            return Err(SharedMetadataError::NotFound {
                resource: "redis volume metadata",
            });
        }
        return Ok(VolumeSettings::default());
    }
    decode_settings_fields(&fields)
}

/// Reads the volume protocol policy from `proto`.
///
/// An absent `proto` hash means no policy has been adopted, so the baseline
/// policy applies. This matches the replay reader's `None` case.
pub(crate) async fn read_volume_protocol(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    operation: &'static str,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<VolumeProtocol> {
    let fields = read_hash(transport, &keys.proto, operation, ctx).await?;
    if fields.is_empty() {
        return Ok(VolumeProtocol::baseline());
    }
    let epoch = i64::try_from(field_u64(&fields, "policy_epoch", operation)?)
        .map_err(|_| integrity(operation, "policy epoch out of range"))?;
    let write_requirement = i16::try_from(field_u64(&fields, "write_requirement", operation)?)
        .map_err(|_| integrity(operation, "write requirement out of range"))?;
    let requirements = field_str(&fields, "requirements_json", operation)?;
    VolumeProtocol::decode(epoch, write_requirement, requirements)
        .map_err(|error| map_meta_error(operation, error))
}

/// Compare-and-sets the volume settings at `expected_revision`.
///
/// Evaluates the transition locally first, which refuses a stale revision and
/// any event the volume protocol cannot carry (wire tag 19, 20, or 21) before
/// any write is attempted. The Lua `FCALL` repeats the revision check
/// atomically and performs the write.
///
/// # Errors
///
/// - [`SharedMetadataError::Storage`] when `next_settings.revision` is not
///   `expected_revision + 1` or the revision overflows.
/// - [`SharedMetadataError::ProtocolRejected`] when the protocol cannot carry
///   the event's wire tag.
/// - Read, fence, and transport errors from the underlying calls.
pub async fn compare_and_set_volume_settings(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    request: &VolumeSettingsCasRequest,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<VolumeSettingsCasOutcome> {
    let next_revision = request
        .expected_revision
        .checked_add(1)
        .ok_or_else(|| storage(OP_CAS, "settings revision overflow"))?;
    if request.next_settings.revision != next_revision {
        return Err(storage(
            OP_CAS,
            "replacement settings must carry expected_revision + 1",
        ));
    }
    let current = read_volume_settings(transport, keys, ctx).await?;
    let protocol = read_volume_protocol(transport, keys, OP_CAS, ctx).await?;
    let evaluation = evaluate_volume_settings_cas(
        current,
        Some(request.expected_revision),
        VolumeSettingsChange::Replace(request.next_settings),
        &protocol,
    )
    .map_err(|error| map_meta_error(OP_CAS, error))?;
    let (settings, event, encoded_payload, settings_json) = match evaluation {
        VolumeSettingsCasEvaluation::RevisionConflict { current } => {
            return Ok(VolumeSettingsCasOutcome::RevisionConflict { current });
        }
        VolumeSettingsCasEvaluation::Ready {
            settings,
            event,
            encoded_payload,
            settings_json,
        } => (settings, event, encoded_payload, settings_json),
    };
    let change = LuaSettingsEvent {
        next_payload: settings_json,
        client_id: request.client_id.clone(),
        client_timestamp_ms: request.client_timestamp_ms,
        event_type: u16::from(event.wire_tag()),
        event_payload: encoded_payload,
    };
    let cmd = cas_volume_settings_cmd(
        keys.cas_volume_settings_keys(),
        &LuaSettingsCasRequest {
            fence: request.fence.clone(),
            expected_revision: request.expected_revision,
            change,
        },
    );
    let reply = execute_fcall(transport, &cmd, OP_CAS, ctx).await?;
    match decode_cas_settings_reply(reply)? {
        LuaSettingsCasReply::Applied { batch_version, .. } => {
            // Durable (execute_fcall waited on WAITAOF); the hint is best effort.
            publish_hint(
                transport,
                &keys.ch_meta,
                metadata_hint_payload(batch_version),
                ctx,
            )
            .await;
            Ok(VolumeSettingsCasOutcome::Applied {
                settings,
                batch_version,
            })
        }
        LuaSettingsCasReply::RevisionConflict { current } => {
            Ok(VolumeSettingsCasOutcome::RevisionConflict { current })
        }
    }
}

/// Reads the raw `format_info` JSON bytes from Redis, returning `NotFound` if absent.
pub(crate) async fn read_raw_format_info(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<Vec<u8>> {
    let mut get = redis::cmd("GET");
    get.arg(&keys.format_info);
    match query(transport, &get, OP_S3, ctx).await? {
        Value::Nil => Err(SharedMetadataError::NotFound {
            resource: "redis format info",
        }),
        value => {
            bytes_of(&value).ok_or_else(|| integrity(OP_S3, "stored format info is not bytes"))
        }
    }
}

/// Atomically updates mutable S3 fields in `format_info`, optionally with a trash-days change.
///
/// A patch without `trash_days` emits no settings event and no notification.
/// A patch with `trash_days` commits the new `format_info` and a
/// `SetVolumeSettings` event in the same script.
///
/// Both `format_info` (raw-bytes compare-and-set) and `settings` (when
/// `patch.trash_days` is present) are guarded atomically in `sfs_update_s3_settings`
/// so concurrent disjoint S3 patches or settings updates never overwrite each
/// other. On either conflict, this function rebases onto the authoritative
/// state up to a bounded retry cap.
///
/// # Errors
///
/// - [`SharedMetadataError::NotFound`] when `format_info` is absent.
/// - [`SharedMetadataError::CasConflict`] when concurrent updates exhaust the rebase cap.
/// - [`SharedMetadataError::Integrity`] when the stored format info cannot be
///   decoded, or the UUID does not match. The error never includes raw JSON
///   or credentials.
/// - Transport and fence errors from the underlying calls.
pub async fn update_shared_s3_settings(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    request: &SharedS3SettingsUpdateRequest,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<FormatInfo> {
    const MAX_REBASE_ATTEMPTS: usize = 4;

    let mut stored_format_info = read_raw_format_info(transport, keys, ctx).await?;
    let mut settings_state = match request.patch.trash_days {
        Some(days) => {
            let current_settings = read_volume_settings(transport, keys, ctx).await?;
            let protocol = read_volume_protocol(transport, keys, OP_S3, ctx).await?;
            Some((days, current_settings, protocol))
        }
        None => None,
    };

    for attempt in 0..MAX_REBASE_ATTEMPTS {
        let current_format: FormatInfo = serde_json::from_slice(&stored_format_info)
            .map_err(|_| integrity(OP_S3, "stored format info is not decodable"))?;
        let updated =
            apply_shared_s3_settings_patch(current_format, &request.expected_uuid, &request.patch)
                .map_err(|error| map_meta_error(OP_S3, error))?;
        verify_patched_s3_target(
            &updated,
            request
                .expected_s3_target
                .as_ref()
                .map(|(endpoint, bucket)| (endpoint.as_str(), bucket.as_str())),
        )
        .map_err(|error| map_meta_error(OP_S3, error))?;
        let next_format_info = serde_json::to_vec(&updated)
            .map_err(|_| storage(OP_S3, "format info serialization failed"))?;

        let lua_settings = match &settings_state {
            Some((days, current_settings, protocol)) => {
                let expected_revision = current_settings.revision;
                let VolumeSettingsCasEvaluation::Ready {
                    event,
                    encoded_payload,
                    settings_json,
                    ..
                } = evaluate_volume_settings_cas(
                    *current_settings,
                    None,
                    VolumeSettingsChange::TrashDays(*days),
                    protocol,
                )
                .map_err(|error| map_meta_error(OP_S3, error))?
                else {
                    return Err(integrity(
                        OP_S3,
                        "settings evaluation refused without revision",
                    ));
                };
                Some((
                    expected_revision,
                    LuaSettingsEvent {
                        next_payload: settings_json,
                        client_id: request.client_id.clone(),
                        client_timestamp_ms: request.client_timestamp_ms,
                        event_type: u16::from(event.wire_tag()),
                        event_payload: encoded_payload,
                    },
                ))
            }
            None => None,
        };

        let expected_settings_revision = lua_settings.as_ref().map(|(rev, _)| *rev);
        let cmd = update_s3_settings_cmd(
            keys.update_s3_settings_keys(),
            &LuaS3UpdateRequest {
                fence: request.fence.clone(),
                expected_uuid: request.expected_uuid.clone(),
                expected_format_info: stored_format_info.clone(),
                next_format_info,
                settings: lua_settings,
            },
        );
        let reply = execute_fcall(transport, &cmd, OP_S3, ctx).await?;
        match decode_update_s3_reply(reply)? {
            LuaS3UpdateReply::Applied { batch_version, .. } => {
                if batch_version.is_some() != settings_state.is_some() {
                    return Err(integrity(
                        OP_S3,
                        "settings event state disagrees with request",
                    ));
                }
                if let Some(version) = batch_version {
                    publish_hint(
                        transport,
                        &keys.ch_meta,
                        metadata_hint_payload(version),
                        ctx,
                    )
                    .await;
                }
                return Ok(updated);
            }
            LuaS3UpdateReply::FormatInfoConflict => {
                if attempt + 1 == MAX_REBASE_ATTEMPTS {
                    return Err(SharedMetadataError::CasConflict {
                        resource: "format_info",
                        expected: 0,
                        found: 1,
                    });
                }
                stored_format_info = read_raw_format_info(transport, keys, ctx).await?;
            }
            LuaS3UpdateReply::SettingsRevisionConflict { current } => {
                let Some((_, current_settings, _)) = &mut settings_state else {
                    return Err(integrity(
                        OP_S3,
                        "unexpected settings revision conflict for S3-only update",
                    ));
                };
                if attempt + 1 == MAX_REBASE_ATTEMPTS {
                    return Err(SharedMetadataError::CasConflict {
                        resource: "volume_settings",
                        expected: expected_settings_revision.unwrap_or(0),
                        found: current.revision,
                    });
                }
                *current_settings = current;
            }
        }
    }
    Err(storage(OP_S3, "settings rebase attempts exhausted"))
}

/// Decodes one retained-authority record, omitting its bytes from any error.
///
/// Records carry user file names, so the error detail names only the failure class.
fn decode_authority_record(
    receipt: Ino,
    bytes: &[u8],
    operation: &'static str,
) -> SharedMetadataResult<RetainedEntry> {
    decode_retained_entry(receipt, bytes)
        .map_err(|_| integrity(operation, "invalid retained authority record"))
}

/// Parses a `trash:auth` receipt field name as a decimal receipt id.
fn parse_receipt(name: &[u8], operation: &'static str) -> SharedMetadataResult<Ino> {
    std::str::from_utf8(name)
        .ok()
        .and_then(|text| text.parse::<Ino>().ok())
        .ok_or_else(|| integrity(operation, "trash authority receipt field is not decimal"))
}

/// Lists every retained-authority entry in `trash:auth`, ordered by receipt.
///
/// Companion fields `m:<receipt>` and `i:<inode>` are skipped, so the result
/// holds only the receipt records.
///
/// # Errors
///
/// - [`SharedMetadataError::Integrity`] for a non-decimal receipt field or an
///   invalid record.
/// - Transport errors mapped through [`map_transport_error`].
pub async fn list_retained_authority(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<Vec<RetainedEntry>> {
    let fields = read_hash(transport, &keys.trash_auth, OP_LIST_AUTHORITY, ctx).await?;
    let mut entries = Vec::with_capacity(fields.len());
    for (name, bytes) in &fields {
        if name.starts_with(b"m:") || name.starts_with(b"i:") {
            continue;
        }
        let receipt = parse_receipt(name, OP_LIST_AUTHORITY)?;
        entries.push(decode_authority_record(receipt, bytes, OP_LIST_AUTHORITY)?);
    }
    entries.sort_by_key(|entry| entry.receipt);
    Ok(entries)
}

/// Reads specific retained-authority receipts with `HMGET`, never a scan.
///
/// Absent receipts are skipped. Present entries are returned in the order of
/// `receipts`. An empty request issues no command.
///
/// # Errors
///
/// - [`SharedMetadataError::Integrity`] for a malformed reply or record.
/// - Transport errors mapped through [`map_transport_error`].
pub async fn read_retained_authority_receipts(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    receipts: &[u64],
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<Vec<RetainedEntry>> {
    if receipts.is_empty() {
        return Ok(Vec::new());
    }
    let mut cmd = redis::cmd("HMGET");
    cmd.arg(&keys.trash_auth);
    for receipt in receipts {
        cmd.arg(*receipt);
    }
    let Value::Array(values) = query(transport, &cmd, OP_READ_RECEIPTS, ctx).await? else {
        return Err(integrity(OP_READ_RECEIPTS, "HMGET reply is not an array"));
    };
    if values.len() != receipts.len() {
        return Err(integrity(OP_READ_RECEIPTS, "HMGET reply length mismatch"));
    }
    let mut entries = Vec::new();
    for (receipt, value) in receipts.iter().zip(values) {
        if matches!(value, Value::Nil) {
            continue;
        }
        let bytes = bytes_of(&value)
            .ok_or_else(|| integrity(OP_READ_RECEIPTS, "trash authority record is not bytes"))?;
        entries.push(decode_authority_record(*receipt, &bytes, OP_READ_RECEIPTS)?);
    }
    Ok(entries)
}

/// Canonical JSON stored in `crypto:keys` for one active key record.
#[derive(serde::Serialize)]
struct StoredCryptoKey<'a> {
    algorithm: &'a str,
    key_material_b64: String,
    state: &'a str,
}

/// Owned form of [`StoredCryptoKey`] read back from `crypto:keys`.
#[derive(serde::Deserialize)]
struct StoredCryptoKeyOwned {
    algorithm: String,
    // Wrapped as soon as it is parsed, so a later field error still scrubs it.
    #[serde(deserialize_with = "zeroizing_string")]
    key_material_b64: Zeroizing<String>,
    state: String,
}

fn zeroizing_string<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Zeroizing<String>, D::Error> {
    <String as serde::Deserialize>::deserialize(deserializer).map(Zeroizing::new)
}

/// Encodes an active key record as the canonical `crypto:keys` JSON value.
///
/// # Errors
///
/// Returns the serializer error; the message never contains key material.
pub fn encode_crypto_key_json(
    record: &VolumeCryptoKeyRecord<'_>,
) -> Result<String, serde_json::Error> {
    serde_json::to_string(&StoredCryptoKey {
        algorithm: record.algorithm,
        key_material_b64: STANDARD.encode(record.key_material),
        state: record.state,
    })
}

/// Active volume crypto key read back from `crypto:keys`.
///
/// [`fmt::Debug`] redacts `key_material`, so key bytes never reach logs or errors.
pub struct ActiveVolumeCryptoKey {
    /// Active key identifier from `meta.active_crypto_key_id`.
    pub key_id: u32,
    /// Cipher algorithm identifier (for example `xchacha20poly1305-v1`).
    pub algorithm: String,
    /// Raw volume master key bytes, zeroized on drop.
    pub key_material: Zeroizing<Vec<u8>>,
}

impl fmt::Debug for ActiveVolumeCryptoKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ActiveVolumeCryptoKey")
            .field("key_id", &self.key_id)
            .field("algorithm", &self.algorithm)
            .field("key_material", &"<redacted>")
            .finish()
    }
}

async fn read_field(
    transport: &dyn RedisCommandTransport,
    key: &str,
    field: &str,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<Option<Vec<u8>>> {
    let mut cmd = redis::cmd("HGET");
    cmd.arg(key).arg(field);
    Ok(bytes_of(
        &query(transport, &cmd, OP_READ_CRYPTO, ctx).await?,
    ))
}

/// Reads the active volume crypto key: `meta.active_crypto_key_id` selects the
/// `crypto:keys` record, which must be `state == "active"`.
///
/// # Errors
///
/// - [`SharedMetadataError::Integrity`] when the active key ID, the record, or its
///   encoding is missing or malformed, or the record is not active. Messages never
///   include key bytes.
/// - Transport errors mapped through [`map_transport_error`].
pub async fn read_active_crypto_key(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<ActiveVolumeCryptoKey> {
    let id_raw = read_field(transport, &keys.meta, "active_crypto_key_id", ctx)
        .await?
        .ok_or_else(|| integrity(OP_READ_CRYPTO, "active crypto key id is missing"))?;
    let key_id = std::str::from_utf8(&id_raw)
        .ok()
        .and_then(|text| text.parse::<u32>().ok().filter(|id| id.to_string() == text))
        .ok_or_else(|| integrity(OP_READ_CRYPTO, "active crypto key id is malformed"))?;

    let record_raw = read_field(transport, &keys.crypto_keys, &key_id.to_string(), ctx)
        .await?
        .map(Zeroizing::new)
        .ok_or_else(|| integrity(OP_READ_CRYPTO, "active crypto key record is missing"))?;
    let StoredCryptoKeyOwned {
        algorithm,
        key_material_b64,
        state,
    } = serde_json::from_slice(&record_raw)
        .map_err(|_| integrity(OP_READ_CRYPTO, "active crypto key record is malformed"))?;
    if state != ACTIVE_CRYPTO_KEY_STATE {
        return Err(integrity(
            OP_READ_CRYPTO,
            "active crypto key record is not active",
        ));
    }
    if algorithm != EncryptionAlgorithm::XChaCha20Poly1305V1.as_str() {
        return Err(integrity(
            OP_READ_CRYPTO,
            "active crypto key algorithm is unsupported",
        ));
    }
    // Decode into a pre-sized zeroizing buffer, so a failed decode is scrubbed too.
    let mut key_material = Zeroizing::new(Vec::with_capacity(base64::decoded_len_estimate(
        key_material_b64.len(),
    )));
    STANDARD
        .decode_vec(key_material_b64.as_bytes(), &mut key_material)
        .map_err(|_| integrity(OP_READ_CRYPTO, "active crypto key material is malformed"))?;
    if key_material.len() != ENCRYPTION_KEY_LENGTH {
        return Err(integrity(
            OP_READ_CRYPTO,
            "active crypto key material has the wrong length",
        ));
    }
    Ok(ActiveVolumeCryptoKey {
        key_id,
        algorithm,
        key_material,
    })
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;
    use std::time::Duration;

    use redis::Arg;
    use tokio_util::sync::CancellationToken;
    use uuid::Uuid;

    use super::*;
    use crate::events::MetaEvent;
    use crate::redis_engine::keyspace::RedisKeyPrefix;
    use crate::redis_engine::transport::RedisTransportFuture;
    use crate::redis_transport::RedisAdmission;
    use crate::schema::FormatInfoDataStore;
    use crate::shared_metadata::types::PublicationFence;
    use crate::trash::{CompressionPolicy, RetainedEntryState, TrashPolicy};

    const SECRET: &str = "S3-SECRET-DO-NOT-LEAK";

    /// Replays scripted replies in call order and records every command.
    struct RecordingTransport {
        replies: Mutex<VecDeque<Value>>,
        commands: Mutex<Vec<Vec<String>>>,
    }

    impl RecordingTransport {
        fn new(replies: Vec<Value>) -> Self {
            Self {
                replies: Mutex::new(replies.into()),
                commands: Mutex::new(Vec::new()),
            }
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

    fn durable() -> DurableWriteOutcome {
        DurableWriteOutcome {
            numlocal: 1,
            numreplicas: 0,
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
            Box::pin(async move { Ok(reply) })
        }

        fn execute_fcall_waitaof<'a>(
            &'a self,
            cmd: &'a redis::Cmd,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, (Value, DurableWriteOutcome)> {
            let reply = self.next(cmd);
            Box::pin(async move { Ok((reply, durable())) })
        }

        fn execute_durable_write<'a>(
            &'a self,
            cmd: &'a redis::Cmd,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, (Value, DurableWriteOutcome)> {
            let reply = self.next(cmd);
            Box::pin(async move { Ok((reply, durable())) })
        }

        fn execute_waitaof<'a>(
            &'a self,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, DurableWriteOutcome> {
            unreachable!("settings paths issue no bare WAITAOF")
        }

        fn reprove_admission<'a>(
            &'a self,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, RedisAdmission> {
            unreachable!("settings paths issue no admission probe")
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

    fn hash_reply(pairs: &[(&str, &[u8])]) -> Value {
        Value::Array(
            pairs
                .iter()
                .flat_map(|(name, value)| [bulk(name), Value::BulkString(value.to_vec())])
                .collect(),
        )
    }

    fn keys() -> VolumeKeys {
        VolumeKeys::new(&RedisKeyPrefix::default_v1(), 7).expect("valid volume id")
    }

    fn ctx() -> RemoteCallContext {
        RemoteCallContext::with_timeout(Duration::from_secs(30), CancellationToken::new())
    }

    fn fence() -> PublicationFence {
        PublicationFence {
            expected_format_version: 7,
            write_requirement: 1,
            policy_epoch: 0,
            session_id: Uuid::nil(),
            session_owner: "owner-a".to_owned(),
            session_fencing_token: 5,
        }
    }

    fn settings_json(settings: &VolumeSettings) -> Vec<u8> {
        serde_json::to_vec(settings).expect("settings json")
    }

    fn settings_reply(settings: &VolumeSettings) -> Value {
        let payload = settings_json(settings);
        let revision = settings.revision.to_string();
        hash_reply(&[
            ("revision", revision.as_bytes()),
            ("payload", &payload),
            ("updated_at_ms", b"1"),
        ])
    }

    fn format_info() -> FormatInfo {
        FormatInfo::new(
            "vol".to_owned(),
            "uuid-1".to_owned(),
            FormatInfoDataStore {
                endpoint: "https://old.example.com".to_owned(),
                bucket: "old-bucket".to_owned(),
                access_key: "old-ak".to_owned(),
                secret_key: SECRET.to_owned(),
                region: "us-east-1".to_owned(),
            },
            4,
        )
        .expect("format info")
    }

    fn entry(receipt: u64) -> RetainedEntry {
        RetainedEntry {
            version: 1,
            revision: 0,
            receipt,
            inode: receipt + 100,
            original_parent: 1,
            original_name: b"file.txt".to_vec(),
            deleted_at_unix_secs: 1_700_000_000,
            state: RetainedEntryState::Retained,
        }
    }

    fn entry_bytes(receipt: u64) -> Vec<u8> {
        serde_json::to_vec(&entry(receipt)).expect("entry json")
    }

    /// `sfs_update_s3_settings` reply: `ok`, batch version, settings revision, notify flag.
    fn s3_ok(batch: i64, revision: i64) -> Value {
        Value::Array(vec![
            bulk("ok"),
            Value::Int(batch),
            Value::Int(revision),
            Value::Int(0),
        ])
    }

    #[test]
    fn settings_event_tags_follow_compression_then_quota() {
        let base = VolumeSettings::default();
        let quota = VolumeSettings {
            logical_quota_bytes: Some(1024),
            ..base
        };
        let zstd = VolumeSettings {
            compression: CompressionPolicy::zstd_default(),
            ..base
        };
        assert_eq!(
            MetaEvent::SetVolumeSettings { settings: base }.wire_tag(),
            19
        );
        assert_eq!(
            MetaEvent::SetVolumeSettings { settings: quota }.wire_tag(),
            20
        );
        assert_eq!(
            MetaEvent::SetVolumeSettings { settings: zstd }.wire_tag(),
            21
        );
    }

    #[tokio::test]
    async fn read_settings_returns_default_when_meta_exists_and_hash_is_empty() {
        let transport = RecordingTransport::new(vec![Value::Array(Vec::new()), Value::Int(1)]);
        let settings = read_volume_settings(&transport, &keys(), &ctx())
            .await
            .unwrap();
        assert_eq!(settings, VolumeSettings::default());
    }

    #[tokio::test]
    async fn read_settings_reports_missing_volume_as_not_found() {
        let transport = RecordingTransport::new(vec![Value::Array(Vec::new()), Value::Int(0)]);
        let error = read_volume_settings(&transport, &keys(), &ctx())
            .await
            .unwrap_err();
        assert_eq!(
            error,
            SharedMetadataError::NotFound {
                resource: "redis volume metadata"
            }
        );
    }

    #[tokio::test]
    async fn read_settings_fails_closed_on_revision_payload_disagreement() {
        let stored = VolumeSettings {
            revision: 4,
            ..VolumeSettings::default()
        };
        let mut reply = settings_reply(&stored);
        if let Value::Array(items) = &mut reply {
            items[1] = bulk("5");
        }
        let transport = RecordingTransport::new(vec![reply]);
        let error = read_volume_settings(&transport, &keys(), &ctx())
            .await
            .unwrap_err();
        assert!(matches!(error, SharedMetadataError::Integrity { .. }));
    }

    #[tokio::test]
    async fn cas_refuses_stale_revision_without_any_write() {
        let current = VolumeSettings {
            revision: 3,
            ..VolumeSettings::default()
        };
        // Protocol read returns empty, so baseline applies; then no FCALL may run.
        let transport =
            RecordingTransport::new(vec![settings_reply(&current), Value::Array(Vec::new())]);
        let request = VolumeSettingsCasRequest {
            volume_id: 7,
            expected_revision: 2,
            next_settings: VolumeSettings {
                revision: 3,
                ..VolumeSettings::default()
            },
            client_id: "client".to_owned(),
            client_timestamp_ms: 10,
            fence: fence(),
        };
        let outcome = compare_and_set_volume_settings(&transport, &keys(), &request, &ctx())
            .await
            .unwrap();
        assert_eq!(
            outcome,
            VolumeSettingsCasOutcome::RevisionConflict { current }
        );
        assert!(
            transport.commands().iter().all(|args| args[0] != "FCALL"),
            "stale revision must not reach the script"
        );
    }

    #[tokio::test]
    async fn cas_compression_event_selects_tag_21_under_baseline_protocol() {
        // Tags 19-21 all share CAP_EVENT_CODEC_V1, which the baseline protocol
        // requires, so a compression change is representable and must reach
        // the script carrying wire tag 21.
        let current = VolumeSettings::default();
        let transport = RecordingTransport::new(vec![
            settings_reply(&current),
            Value::Array(Vec::new()),
            Value::Array(vec![bulk("ok"), Value::Int(5), Value::Int(0)]),
            Value::Int(1),
        ]);
        let next = VolumeSettings {
            revision: 1,
            compression: CompressionPolicy::zstd_default(),
            ..VolumeSettings::default()
        };
        let request = VolumeSettingsCasRequest {
            volume_id: 7,
            expected_revision: 0,
            next_settings: next,
            client_id: "client".to_owned(),
            client_timestamp_ms: 10,
            fence: fence(),
        };
        compare_and_set_volume_settings(&transport, &keys(), &request, &ctx())
            .await
            .unwrap();
        let fcall = transport
            .commands()
            .into_iter()
            .find(|args| args[0] == "FCALL")
            .expect("cas FCALL");
        assert_eq!(
            fcall[3 + 6 + 6 + 3],
            "21",
            "compression settings encode as tag 21"
        );
    }

    #[tokio::test]
    async fn cas_applied_sends_tag_19_and_returns_next_settings() {
        let current = VolumeSettings::default();
        let transport = RecordingTransport::new(vec![
            settings_reply(&current),
            Value::Array(Vec::new()),
            Value::Array(vec![bulk("ok"), Value::Int(42), Value::Int(0)]),
            Value::Int(1),
        ]);
        let next = VolumeSettings {
            revision: 1,
            trash: TrashPolicy::default(),
            ..VolumeSettings::default()
        };
        let request = VolumeSettingsCasRequest {
            volume_id: 7,
            expected_revision: 0,
            next_settings: next,
            client_id: "client".to_owned(),
            client_timestamp_ms: 10,
            fence: fence(),
        };
        let outcome = compare_and_set_volume_settings(&transport, &keys(), &request, &ctx())
            .await
            .unwrap();
        assert_eq!(
            outcome,
            VolumeSettingsCasOutcome::Applied {
                settings: next,
                batch_version: 42,
            }
        );
        let fcall = transport
            .commands()
            .into_iter()
            .find(|args| args[0] == "FCALL")
            .expect("cas FCALL");
        assert_eq!(fcall[1], "sfs_cas_volume_settings");
        // FCALL, name, numkeys, 6 keys, 6 fence args, then expected revision and the event.
        let event_type = &fcall[3 + 6 + 6 + 3];
        assert_eq!(event_type, "19", "default settings encode as tag 19");
        // The hint goes out after the durable CAS, carrying the committed version.
        let hint = transport.commands().last().cloned().expect("hint");
        assert_eq!(hint, ["PUBLISH", "sfs:v1:{v:7}:ch:meta", r#"{"v":42}"#]);
    }

    #[tokio::test]
    async fn s3_update_without_trash_days_emits_no_settings_event() {
        let info = format_info();
        let transport = RecordingTransport::new(vec![
            bulk(&serde_json::to_string(&info).expect("info json")),
            s3_ok(0, 0),
        ]);
        let request = SharedS3SettingsUpdateRequest {
            volume_id: 7,
            expected_uuid: "uuid-1".to_owned(),
            patch: crate::shared_metadata::types::SharedS3SettingsPatch {
                bucket: Some("new-bucket".to_owned()),
                ..Default::default()
            },
            expected_s3_target: None,
            client_id: "client".to_owned(),
            client_timestamp_ms: 10,
            fence: fence(),
        };
        let updated = update_shared_s3_settings(&transport, &keys(), &request, &ctx())
            .await
            .unwrap();
        assert_eq!(updated.bucket, "new-bucket");
        let commands = transport.commands();
        assert_eq!(commands.len(), 2, "GET and FCALL only: no settings read");
        // FCALL, name, numkeys, 7 keys, 6 fence, uuid, expected_info, next_info, then the flag.
        assert_eq!(commands[1][3 + 7 + 6 + 3], "0", "has_settings_update");
    }

    #[tokio::test]
    async fn s3_update_rebases_on_concurrent_format_info_cas_conflict() {
        let initial = format_info();
        let mut concurrent = initial.clone();
        concurrent.region = "eu-central-1".to_owned();
        let conflict = Value::Array(vec![bulk("err"), bulk("FORMAT_INFO_CONFLICT")]);
        let transport = RecordingTransport::new(vec![
            bulk(&serde_json::to_string(&initial).expect("initial json")),
            conflict,
            bulk(&serde_json::to_string(&concurrent).expect("concurrent json")),
            s3_ok(0, 0),
        ]);
        let request = SharedS3SettingsUpdateRequest {
            volume_id: 7,
            expected_uuid: "uuid-1".to_owned(),
            patch: crate::shared_metadata::types::SharedS3SettingsPatch {
                bucket: Some("new-bucket".to_owned()),
                ..Default::default()
            },
            expected_s3_target: None,
            client_id: "client".to_owned(),
            client_timestamp_ms: 10,
            fence: fence(),
        };
        let updated = update_shared_s3_settings(&transport, &keys(), &request, &ctx())
            .await
            .unwrap();
        assert_eq!(updated.bucket, "new-bucket");
        assert_eq!(
            updated.region, "eu-central-1",
            "concurrent disjoint region update must be preserved after rebase"
        );
    }

    #[tokio::test]
    async fn s3_update_with_trash_days_sets_flag_and_next_revision() {
        let info = format_info();
        let current = VolumeSettings::default();
        let transport = RecordingTransport::new(vec![
            bulk(&serde_json::to_string(&info).expect("info json")),
            settings_reply(&current),
            Value::Array(Vec::new()),
            s3_ok(9, 1),
            Value::Int(1),
        ]);
        let request = SharedS3SettingsUpdateRequest {
            volume_id: 7,
            expected_uuid: "uuid-1".to_owned(),
            patch: crate::shared_metadata::types::SharedS3SettingsPatch {
                trash_days: Some(3),
                ..Default::default()
            },
            expected_s3_target: None,
            client_id: "client".to_owned(),
            client_timestamp_ms: 10,
            fence: fence(),
        };
        update_shared_s3_settings(&transport, &keys(), &request, &ctx())
            .await
            .unwrap();
        let fcall = transport
            .commands()
            .into_iter()
            .find(|args| args[0] == "FCALL")
            .expect("s3 FCALL");
        assert_eq!(fcall[3 + 7 + 6 + 3], "1", "has_settings_update");
        assert_eq!(fcall[3 + 7 + 6 + 4], "0", "expected_settings_revision");
        let hint = transport.commands().last().cloned().expect("hint");
        assert_eq!(hint, ["PUBLISH", "sfs:v1:{v:7}:ch:meta", r#"{"v":9}"#]);
    }

    #[tokio::test]
    async fn s3_update_with_trash_days_rebases_on_concurrent_settings_cas_conflict() {
        let info = format_info();
        let initial = VolumeSettings::default();
        let concurrent = VolumeSettings {
            revision: 1,
            ..VolumeSettings::default()
        };
        let conflict = Value::Array(vec![
            bulk("err"),
            bulk("SETTINGS_REVISION_CONFLICT"),
            Value::Int(1),
            Value::BulkString(serde_json::to_vec(&concurrent).expect("json")),
        ]);
        let transport = RecordingTransport::new(vec![
            bulk(&serde_json::to_string(&info).expect("info json")),
            settings_reply(&initial),
            Value::Array(Vec::new()),
            conflict,
            s3_ok(10, 2),
            Value::Int(1),
        ]);
        let request = SharedS3SettingsUpdateRequest {
            volume_id: 7,
            expected_uuid: "uuid-1".to_owned(),
            patch: crate::shared_metadata::types::SharedS3SettingsPatch {
                trash_days: Some(3),
                ..Default::default()
            },
            expected_s3_target: None,
            client_id: "client".to_owned(),
            client_timestamp_ms: 10,
            fence: fence(),
        };
        update_shared_s3_settings(&transport, &keys(), &request, &ctx())
            .await
            .unwrap();
        let fcalls: Vec<_> = transport
            .commands()
            .into_iter()
            .filter(|args| args[0] == "FCALL")
            .collect();
        assert_eq!(fcalls.len(), 2, "initial attempt + rebased retry");
        assert_eq!(fcalls[0][3 + 7 + 6 + 4], "0");
        assert_eq!(fcalls[1][3 + 7 + 6 + 4], "1");
    }

    #[tokio::test]
    async fn s3_update_errors_never_contain_secrets_or_raw_json() {
        let transport = RecordingTransport::new(vec![bulk(&format!(
            "{{\"secret_key\":\"{SECRET}\" not-json"
        ))]);
        let request = SharedS3SettingsUpdateRequest {
            volume_id: 7,
            expected_uuid: "uuid-1".to_owned(),
            patch: Default::default(),
            expected_s3_target: None,
            client_id: "client".to_owned(),
            client_timestamp_ms: 10,
            fence: fence(),
        };
        let error = update_shared_s3_settings(&transport, &keys(), &request, &ctx())
            .await
            .unwrap_err();
        assert!(!format!("{error:?}").contains(SECRET));
        assert!(!format!("{error}").contains(SECRET));
    }

    #[tokio::test]
    async fn s3_update_refuses_when_concurrent_change_alters_verified_target() {
        let initial = format_info();
        let mut concurrent = initial.clone();
        concurrent.endpoint = "https://concurrent.example.test".to_owned();
        let conflict = Value::Array(vec![bulk("err"), bulk("FORMAT_INFO_CONFLICT")]);
        let transport = RecordingTransport::new(vec![
            bulk(&serde_json::to_string(&initial).expect("initial json")),
            conflict,
            bulk(&serde_json::to_string(&concurrent).expect("concurrent json")),
        ]);
        let request = SharedS3SettingsUpdateRequest {
            volume_id: 7,
            expected_uuid: "uuid-1".to_owned(),
            patch: crate::shared_metadata::types::SharedS3SettingsPatch {
                bucket: Some("new-bucket".to_owned()),
                ..Default::default()
            },
            expected_s3_target: Some((initial.endpoint.clone(), "new-bucket".to_owned())),
            client_id: "client".to_owned(),
            client_timestamp_ms: 10,
            fence: fence(),
        };
        let error = update_shared_s3_settings(&transport, &keys(), &request, &ctx())
            .await
            .expect_err("concurrent endpoint change must be refused without writing");
        assert!(
            error.to_string().contains("changed concurrently"),
            "{error:?}"
        );
        let fcalls: Vec<_> = transport
            .commands()
            .into_iter()
            .filter(|args| args[0] == "FCALL")
            .collect();
        assert_eq!(
            fcalls.len(),
            1,
            "rebase must refuse before issuing a second FCALL"
        );
    }

    #[test]
    fn s3_patch_debug_redacts_credentials() {
        let patch = crate::shared_metadata::types::SharedS3SettingsPatch {
            access_key: Some("AKIA-LEAK".to_owned()),
            secret_key: Some(SECRET.to_owned()),
            ..Default::default()
        };
        let rendered = format!("{patch:?}");
        assert!(!rendered.contains(SECRET));
        assert!(!rendered.contains("AKIA-LEAK"));
    }

    #[tokio::test]
    async fn list_authority_skips_companion_fields_and_sorts_by_receipt() {
        let reply = hash_reply(&[
            ("20", &entry_bytes(20)),
            ("m:20", b"Retained:0:120:deadbeef"),
            ("i:120", b"20"),
            ("10", &entry_bytes(10)),
        ]);
        let transport = RecordingTransport::new(vec![reply]);
        let entries = list_retained_authority(&transport, &keys(), &ctx())
            .await
            .unwrap();
        let receipts: Vec<u64> = entries.iter().map(|entry| entry.receipt).collect();
        assert_eq!(receipts, vec![10, 20]);
    }

    #[tokio::test]
    async fn list_authority_rejects_record_whose_receipt_disagrees_with_field() {
        let reply = hash_reply(&[("30", &entry_bytes(31))]);
        let transport = RecordingTransport::new(vec![reply]);
        let error = list_retained_authority(&transport, &keys(), &ctx())
            .await
            .unwrap_err();
        assert!(matches!(error, SharedMetadataError::Integrity { .. }));
        assert!(!format!("{error:?}").contains("file.txt"));
    }

    fn bytes(text: &str) -> Value {
        Value::BulkString(text.as_bytes().to_vec())
    }

    /// Canonical `crypto:keys` JSON for a 32-byte key, with `state` overridden.
    fn active_key_json(state: &str) -> String {
        let encryption = crate::schema::EncryptionConfig::new([0xAB; 32]);
        let record = VolumeCryptoKeyRecord::from_encryption(&encryption);
        encode_crypto_key_json(&record)
            .expect("encodes")
            .replace("\"state\":\"active\"", &format!("\"state\":\"{state}\""))
    }

    #[tokio::test]
    async fn read_active_crypto_key_follows_meta_pointer_and_redacts_debug() {
        let keys = VolumeKeys::new(&RedisKeyPrefix::default_v1(), 7).expect("keys");
        let transport =
            RecordingTransport::new(vec![bytes("1"), bytes(&active_key_json("active"))]);
        let key = read_active_crypto_key(&transport, &keys, &ctx())
            .await
            .expect("active key reads");
        assert_eq!(key.key_id, 1);
        assert_eq!(key.algorithm, "xchacha20poly1305-v1");
        assert_eq!(key.key_material.as_slice(), &[0xAB; 32][..]);
        let rendered = format!("{key:?}");
        assert!(rendered.contains("<redacted>"));
        assert!(!rendered.contains("171"), "key bytes leaked: {rendered}");
        let commands = transport.commands();
        assert_eq!(
            commands[0],
            ["HGET", keys.meta.as_str(), "active_crypto_key_id"]
        );
        assert_eq!(commands[1], ["HGET", keys.crypto_keys.as_str(), "1"]);
    }

    #[tokio::test]
    async fn read_active_crypto_key_refuses_inactive_missing_or_malformed_records() {
        let keys = VolumeKeys::new(&RedisKeyPrefix::default_v1(), 7).expect("keys");
        let cases = [
            RecordingTransport::new(vec![bytes("1"), bytes(&active_key_json("pending"))]),
            RecordingTransport::new(vec![Value::Nil]),
            RecordingTransport::new(vec![bytes("2"), Value::Nil]),
            RecordingTransport::new(vec![
                bytes("1"),
                bytes(r#"{"algorithm":"x","key_material_b64":"!!!","state":"active"}"#),
            ]),
        ];
        for transport in &cases {
            let err = read_active_crypto_key(transport, &keys, &ctx())
                .await
                .unwrap_err();
            assert!(
                matches!(err, SharedMetadataError::Integrity { .. }),
                "expected integrity, got {err:?}"
            );
            assert!(!format!("{err:?}").contains("!!!"));
        }
    }

    #[tokio::test]
    async fn read_active_crypto_key_rejects_unexpected_algorithm_or_key_length() {
        let keys = VolumeKeys::new(&RedisKeyPrefix::default_v1(), 7).expect("keys");
        let wrong_algorithm = format!(
            r#"{{"algorithm":"aes-gcm-v9","key_material_b64":"{}","state":"active"}}"#,
            STANDARD.encode([0xAB; 32])
        );
        let short_key = format!(
            r#"{{"algorithm":"xchacha20poly1305-v1","key_material_b64":"{}","state":"active"}}"#,
            STANDARD.encode([0xAB; 31])
        );
        for record in [wrong_algorithm, short_key] {
            let transport = RecordingTransport::new(vec![bytes("1"), bytes(&record)]);
            let err = read_active_crypto_key(&transport, &keys, &ctx())
                .await
                .unwrap_err();
            assert!(
                matches!(err, SharedMetadataError::Integrity { .. }),
                "expected integrity, got {err:?}"
            );
            let rendered = format!("{err:?}");
            assert!(!rendered.contains(&STANDARD.encode([0xAB; 32])));
            assert!(!rendered.contains(&STANDARD.encode([0xAB; 31])));
        }
    }

    #[tokio::test]
    async fn receipt_read_with_no_receipts_issues_no_command() {
        let transport = RecordingTransport::new(Vec::new());
        let entries = read_retained_authority_receipts(&transport, &keys(), &[], &ctx())
            .await
            .unwrap();
        assert!(entries.is_empty());
        assert!(transport.commands().is_empty());
    }

    #[tokio::test]
    async fn receipt_read_uses_hmget_and_skips_absent_fields() {
        let transport = RecordingTransport::new(vec![Value::Array(vec![
            Value::Nil,
            Value::BulkString(entry_bytes(40)),
        ])]);
        let entries = read_retained_authority_receipts(&transport, &keys(), &[30, 40], &ctx())
            .await
            .unwrap();
        assert_eq!(entries, vec![entry(40)]);
        let commands = transport.commands();
        assert_eq!(commands.len(), 1);
        assert_eq!(commands[0][0], "HMGET");
        assert_eq!(&commands[0][2..], ["30", "40"]);
    }
}
