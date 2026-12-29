//! Snapshot v2 domain contracts.

/// Immutable BYOS root identities for a snapshot cut.
pub mod root_manifest;
use jiff::{
    Timestamp,
    civil::{Date, DateTime, Time},
    tz::{AmbiguousOffset, TimeZone},
};
use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter};
use std::str::FromStr;
use std::time::Duration;
use thiserror::Error;

/// PostgreSQL's durable identifier for a StudioFS volume.
pub type VolumeId = i64;

/// Maximum finite retention accepted by Snapshot v2.
///
/// The bound keeps the PostgreSQL `TIMESTAMPTZ` expiry calculation within a
/// practical range and prevents a durable job from becoming a poison pill.
pub const MAX_RETENTION_SECS: u64 = u32::MAX as u64;

/// Errors raised while constructing a Snapshot v2 value object.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Error)]
pub enum SnapshotValidationError {
    /// A required text value was empty or contained an unsupported character.
    #[error("invalid snapshot text value")]
    InvalidText,
    /// A volume identifier was not positive.
    #[error("invalid snapshot volume id")]
    InvalidVolumeId,
    /// A cut version was negative.
    #[error("invalid snapshot cut version")]
    InvalidCutVersion,
    /// A volume UUID was not canonical.
    #[error("invalid snapshot volume uuid")]
    InvalidVolumeUuid,
    /// A retention duration was zero or could not be represented.
    #[error("invalid snapshot retention")]
    InvalidRetention,
    /// A retention duration could not be added to its Ready timestamp.
    #[error("invalid snapshot expiration")]
    InvalidExpiration,
    /// A policy slot was outside the representable UTC range.
    #[error("snapshot policy time out of range")]
    InvalidPolicyTime,
    /// An artifact descriptor contained an invalid field.
    #[error("invalid snapshot artifact descriptor")]
    InvalidArtifact,
}

/// Whether a snapshot was requested manually or by the automatic policy.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub enum SnapshotOrigin {
    /// A user explicitly requested the snapshot.
    Manual,
    /// The volume's daily policy requested the snapshot.
    Automatic,
}

impl SnapshotOrigin {
    /// Returns the stable PostgreSQL representation of this origin.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Manual => "manual",
            Self::Automatic => "automatic",
        }
    }
}

impl Display for SnapshotOrigin {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for SnapshotOrigin {
    type Err = SnapshotValidationError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "manual" => Ok(Self::Manual),
            "automatic" => Ok(Self::Automatic),
            _ => Err(SnapshotValidationError::InvalidText),
        }
    }
}

/// Error returned for a malformed allocated public snapshot identifier.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Error)]
pub enum SnapshotIdError {
    /// The identifier did not contain the required volume and timestamp.
    #[error("invalid snapshot id")]
    Invalid,
    /// The volume name portion was invalid.
    #[error("invalid snapshot volume name")]
    InvalidVolumeName,
    /// The collision suffix was not allocated by PostgreSQL's ordinal scheme.
    #[error("invalid snapshot collision suffix")]
    InvalidSuffix,
}

/// A validated, PostgreSQL-allocated public snapshot identifier.
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize)]
pub struct SnapshotId(String);

impl SnapshotId {
    /// Builds the unsuffixed identifier for a PostgreSQL cut-registration time.
    pub fn from_cut(volume_name: &str, captured_at: Timestamp) -> Result<Self, SnapshotIdError> {
        validate_volume_name(volume_name)?;
        Ok(Self(format!(
            "{volume_name}.{}",
            captured_at.strftime("%Y-%m-%dT%H-%M-%S%.3fZ")
        )))
    }

    /// Parses the only public identifier shape accepted by Snapshot v2.
    pub fn parse(value: &str) -> Result<Self, SnapshotIdError> {
        const TIMESTAMP_LEN: usize = 24;
        for (separator, _) in value.match_indices('.') {
            let volume_name = &value[..separator];
            if validate_volume_name(volume_name).is_err() {
                continue;
            }
            let timestamp_and_suffix = &value[separator + 1..];
            if timestamp_and_suffix.len() < TIMESTAMP_LEN {
                continue;
            }
            let (timestamp, suffix) = if timestamp_and_suffix.len() == TIMESTAMP_LEN {
                (timestamp_and_suffix, None)
            } else {
                let Some((timestamp, suffix)) =
                    timestamp_and_suffix.split_at_checked(TIMESTAMP_LEN)
                else {
                    continue;
                };
                let Ok(suffix) = parse_collision_suffix(suffix) else {
                    continue;
                };
                (timestamp, Some(suffix))
            };
            let Some(timestamp_without_z) = timestamp.strip_suffix('Z') else {
                continue;
            };
            if DateTime::strptime("%Y-%m-%dT%H-%M-%S%.3f", timestamp_without_z).is_err() {
                continue;
            }
            let canonical = match suffix {
                None => format!("{volume_name}.{timestamp}"),
                Some(suffix) => format!("{volume_name}.{timestamp}-{suffix}"),
            };
            if canonical == value {
                return Ok(Self(canonical));
            }
        }
        Err(SnapshotIdError::Invalid)
    }

    /// Returns the canonical public identifier text.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Returns a PostgreSQL collision allocation derived from this base ID.
    pub(crate) fn with_collision_suffix(
        volume_name: &str,
        captured_at: Timestamp,
        suffix: u64,
    ) -> Result<Self, SnapshotIdError> {
        if suffix < 2 {
            return Err(SnapshotIdError::InvalidSuffix);
        }
        let base = Self::from_cut(volume_name, captured_at)?;
        Ok(Self(format!("{}-{suffix}", base.0)))
    }
}

impl<'de> Deserialize<'de> for SnapshotId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Self::parse(&value).map_err(serde::de::Error::custom)
    }
}

impl Display for SnapshotId {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for SnapshotId {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl FromStr for SnapshotId {
    type Err = SnapshotIdError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}

// Snapshot v2 writes fractions in groups of three digits, including trailing zeros.
fn fraction_digits(nanos: i32) -> usize {
    if nanos == 0 {
        0
    } else if nanos % 1_000_000 == 0 {
        3
    } else if nanos % 1_000 == 0 {
        6
    } else {
        9
    }
}

fn timestamp_z(value: Timestamp) -> String {
    format!(
        "{value:.width$}",
        width = fraction_digits(value.subsec_nanosecond())
    )
}

/// Formats a UTC instant for the snapshot CLI and cache sidecars.
pub fn format_timestamp(value: Timestamp) -> String {
    format!(
        "{:.width$}+00:00",
        TimeZone::UTC.to_datetime(value),
        width = fraction_digits(value.subsec_nanosecond())
    )
}

pub(crate) fn serialize_timestamp<S: serde::Serializer>(
    value: &Timestamp,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&timestamp_z(*value))
}

fn serialize_optional_timestamp<S: serde::Serializer>(
    value: &Option<Timestamp>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    value.map(timestamp_z).serialize(serializer)
}

fn serialize_time<S: serde::Serializer>(value: &Time, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.collect_str(&format_args!(
        "{value:.width$}",
        width = fraction_digits(value.subsec_nanosecond())
    ))
}

/// The single immutable metadata cut identified by a snapshot.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize)]
pub struct SnapshotCut {
    volume_id: VolumeId,
    cut_version: i64,
    #[serde(serialize_with = "serialize_timestamp")]
    captured_at: Timestamp,
}

impl<'de> Deserialize<'de> for SnapshotCut {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct SnapshotCutFields {
            volume_id: VolumeId,
            cut_version: i64,
            captured_at: Timestamp,
        }

        let fields = SnapshotCutFields::deserialize(deserializer)?;
        Self::new(fields.volume_id, fields.cut_version, fields.captured_at)
            .map_err(serde::de::Error::custom)
    }
}

impl SnapshotCut {
    /// Creates a cut with a positive volume ID and non-negative published version.
    pub fn new(
        volume_id: VolumeId,
        cut_version: i64,
        captured_at: Timestamp,
    ) -> Result<Self, SnapshotValidationError> {
        if volume_id <= 0 {
            return Err(SnapshotValidationError::InvalidVolumeId);
        }
        if cut_version < 0 {
            return Err(SnapshotValidationError::InvalidCutVersion);
        }
        Ok(Self {
            volume_id,
            cut_version,
            captured_at,
        })
    }

    /// Returns the authoritative PostgreSQL volume ID.
    pub const fn volume_id(&self) -> VolumeId {
        self.volume_id
    }

    /// Returns the published metadata high-water mark included in the cut.
    pub const fn cut_version(&self) -> i64 {
        self.cut_version
    }

    /// Returns the PostgreSQL cut-registration timestamp in UTC.
    pub const fn captured_at(&self) -> Timestamp {
        self.captured_at
    }
}

/// Serving metadata copied into the live replication checkpoint.
///
/// This is deliberately smaller than the local redb export. It contains only
/// the shared read model needed to rebuild a historical view; local counters,
/// pending cleanup, event journals, snapshot control rows, and client-local
/// state remain outside the checkpoint bytes.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize, Default)]
pub(crate) struct ServingCheckpoint {
    /// Remote-visible inode attributes.
    pub(crate) inodes: Vec<(u64, Vec<u8>)>,
    /// Remote-visible directory entries.
    pub(crate) dentries: Vec<(Vec<u8>, Vec<u8>)>,
    /// Remote-visible regular-file chunk mappings.
    pub(crate) regular_file_base: Vec<(u64, Vec<u8>)>,
    /// Remote-visible symlink targets.
    pub(crate) symlinks: Vec<(u64, Vec<u8>)>,
    /// Remote-visible extended attributes.
    pub(crate) xattrs: Vec<(Vec<u8>, Vec<u8>)>,
    /// Remote-visible ACL rules.
    pub(crate) acl_rules: Vec<(Vec<u8>, u8)>,
    /// Replay-derived directory merges as `(alias_ino, canonical_ino)` pairs.
    ///
    /// Appended in format version 2; peers that created an alias may still
    /// publish events naming it after this checkpoint's cut.
    pub(crate) directory_aliases: Vec<(u64, u64)>,
    /// Shared mutable settings, appended in checkpoint format version 3
    /// (with compression appended in format version 4).
    pub(crate) volume_settings: crate::trash::VolumeSettings,
}

/// Format version 1 layout: the version 2 fields without directory aliases.
#[derive(Deserialize)]
struct ServingCheckpointV1 {
    inodes: Vec<(u64, Vec<u8>)>,
    dentries: Vec<(Vec<u8>, Vec<u8>)>,
    regular_file_base: Vec<(u64, Vec<u8>)>,
    symlinks: Vec<(u64, Vec<u8>)>,
    xattrs: Vec<(Vec<u8>, Vec<u8>)>,
    acl_rules: Vec<(Vec<u8>, u8)>,
}

// Eleven continuation bytes cannot begin an untagged postcard vector length.
const CHECKPOINT_ENVELOPE_MAGIC: &[u8] = b"\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xffSFS-CHK";
const CHECKPOINT_ENVELOPE_HEADER_LEN: usize = 20;

/// Registry entry for a tagged `SFS-CHK` serving checkpoint encoding.
struct TaggedCheckpointDecoder {
    encoding: crate::CheckpointEncoding,
    decode: fn(&[u8]) -> Result<ServingCheckpoint, crate::CheckpointDescriptorFailure>,
}

#[cfg(feature = "test-successor")]
fn decode_successor_v5_payload(
    payload: &[u8],
) -> Result<ServingCheckpoint, crate::CheckpointDescriptorFailure> {
    let (checkpoint, payload_format) = ServingCheckpoint::decode_legacy(payload)
        .map_err(|_| crate::CheckpointDescriptorFailure::CheckpointBytes)?;
    if payload_format != ServingCheckpoint::BASELINE_FORMAT_VERSION {
        return Err(crate::CheckpointDescriptorFailure::CheckpointBytes);
    }
    Ok(checkpoint)
}

const TAGGED_CHECKPOINT_DECODERS: &[TaggedCheckpointDecoder] = &[
    #[cfg(feature = "test-successor")]
    TaggedCheckpointDecoder {
        encoding: crate::CheckpointEncoding {
            format: 5,
            schema: ServingCheckpoint::BASELINE_SCHEMA_VERSION,
        },
        decode: decode_successor_v5_payload,
    },
];

// Every supported format above the legacy untagged range (1..=4) must have a
// registered tagged decoder for the current schema.
const _: () = {
    let mut format = ServingCheckpoint::BASELINE_FORMAT_VERSION + 1;
    while format <= ServingCheckpoint::FORMAT_VERSION {
        let mut found = false;
        let mut index = 0;
        while index < TAGGED_CHECKPOINT_DECODERS.len() {
            let entry = &TAGGED_CHECKPOINT_DECODERS[index];
            if entry.encoding.format == format
                && entry.encoding.schema == ServingCheckpoint::SCHEMA_VERSION
            {
                found = true;
                break;
            }
            index += 1;
        }
        assert!(
            found,
            "every supported serving checkpoint format above baseline must register a tagged decoder"
        );
        format += 1;
    }
};

impl ServingCheckpoint {
    /// The persisted checkpoint format version.
    pub(crate) const FORMAT_VERSION: i16 =
        crate::version::SERVING_CHECKPOINT_FORMAT.current_pg_smallint();
    pub(crate) const BASELINE_FORMAT_VERSION: i16 =
        crate::version::BASELINE_SERVING_CHECKPOINT_FORMAT as i16;
    pub(crate) const BASELINE_SCHEMA_VERSION: i16 =
        crate::version::BASELINE_SERVING_CHECKPOINT_SCHEMA as i16;
    /// The serving-state schema version.
    pub(crate) const SCHEMA_VERSION: i16 =
        crate::version::SERVING_CHECKPOINT_SCHEMA.current_pg_smallint();

    /// Whether checkpoints written with `version` can be decoded.
    pub(crate) fn supports_format_version(version: i16) -> bool {
        crate::version::SERVING_CHECKPOINT_FORMAT.supports_i16(version)
    }

    /// Whether checkpoints written with serving-state schema `version` can be decoded.
    pub(crate) fn supports_schema_version(version: i16) -> bool {
        crate::version::SERVING_CHECKPOINT_SCHEMA.supports_i16(version)
    }

    /// Decodes format versions 1 through 4.
    ///
    /// Format 1 holds the core serving tables, format 2 appends directory
    /// aliases, format 3 appends volume settings without compression, and
    /// format 4 appends the compression policy.
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, postcard::Error> {
        Self::decode_legacy(bytes).map(|(checkpoint, _)| checkpoint)
    }

    #[cfg(feature = "test-successor")]
    pub(crate) fn encode_successor(baseline_bytes: &[u8], volume_id: i64, cut: i64) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(
            CHECKPOINT_ENVELOPE_MAGIC.len() + CHECKPOINT_ENVELOPE_HEADER_LEN + baseline_bytes.len(),
        );
        bytes.extend_from_slice(CHECKPOINT_ENVELOPE_MAGIC);
        bytes.extend_from_slice(&Self::FORMAT_VERSION.to_be_bytes());
        bytes.extend_from_slice(&Self::SCHEMA_VERSION.to_be_bytes());
        bytes.extend_from_slice(&volume_id.to_be_bytes());
        bytes.extend_from_slice(&cut.to_be_bytes());
        bytes.extend_from_slice(baseline_bytes);
        bytes
    }

    pub(crate) fn published_encoding(bytes: &[u8]) -> crate::MetaResult<crate::CheckpointEncoding> {
        let corrupt = || crate::MetaError::InvalidCheckpointDescriptor {
            reason: crate::CheckpointDescriptorFailure::CheckpointBytes,
        };
        if let Some(envelope) = bytes.strip_prefix(CHECKPOINT_ENVELOPE_MAGIC) {
            let [a, b, c, d] = *envelope.first_chunk::<4>().ok_or_else(corrupt)?;
            return Ok(crate::CheckpointEncoding {
                format: i16::from_be_bytes([a, b]),
                schema: i16::from_be_bytes([c, d]),
            });
        }
        let (_, format) = Self::decode_legacy(bytes).map_err(|_| corrupt())?;
        Ok(crate::CheckpointEncoding {
            format,
            schema: Self::BASELINE_SCHEMA_VERSION,
        })
    }

    pub(crate) fn check_encoding(encoding: crate::CheckpointEncoding) -> crate::MetaResult<()> {
        if !Self::supports_format_version(encoding.format)
            || !Self::supports_schema_version(encoding.schema)
        {
            return Err(crate::MetaError::UnsupportedCheckpointEncoding {
                format: encoding.format,
                schema: encoding.schema,
            });
        }
        Ok(())
    }

    pub(crate) fn decode_published(
        bytes: &[u8],
        declared: Option<crate::CheckpointEncoding>,
        volume_id: i64,
        cut: i64,
    ) -> crate::MetaResult<Self> {
        use crate::{CheckpointDescriptorFailure as Failure, CheckpointEncoding, MetaError};

        let invalid = |reason| MetaError::InvalidCheckpointDescriptor { reason };
        if let Some(encoding) = declared {
            Self::check_encoding(encoding)?;
        }
        let Some(envelope) = bytes.strip_prefix(CHECKPOINT_ENVELOPE_MAGIC) else {
            let (checkpoint, format) =
                Self::decode_legacy(bytes).map_err(|_| invalid(Failure::CheckpointBytes))?;
            let actual = CheckpointEncoding {
                format,
                schema: Self::BASELINE_SCHEMA_VERSION,
            };
            Self::check_encoding(actual)?;
            if declared.is_some_and(|encoding| encoding != actual) {
                return Err(invalid(Failure::EnvelopeIdentity));
            }
            return Ok(checkpoint);
        };
        let (header, payload) = envelope
            .split_at_checked(CHECKPOINT_ENVELOPE_HEADER_LEN)
            .ok_or_else(|| invalid(Failure::CheckpointBytes))?;
        let encoding = CheckpointEncoding {
            format: i16::from_be_bytes([header[0], header[1]]),
            schema: i16::from_be_bytes([header[2], header[3]]),
        };
        Self::check_encoding(encoding)?;
        if declared.is_some_and(|expected| expected != encoding)
            || header[4..12] != volume_id.to_be_bytes()
            || header[12..20] != cut.to_be_bytes()
        {
            return Err(invalid(Failure::EnvelopeIdentity));
        }
        let Some(decoder) = TAGGED_CHECKPOINT_DECODERS
            .iter()
            .find(|entry| entry.encoding == encoding)
        else {
            return Err(invalid(Failure::CheckpointBytes));
        };
        (decoder.decode)(payload).map_err(invalid)
    }

    pub(crate) fn decode_snapshot_source(
        bytes: &[u8],
        encoding: crate::CheckpointEncoding,
        volume_id: i64,
        cut: i64,
    ) -> crate::MetaResult<Self> {
        Self::check_encoding(encoding)?;
        // Historical snapshot capture stamped the writer's format (4) even
        // when it copied an older untagged checkpoint out of metadata_state.
        let declared = if encoding.format == Self::BASELINE_FORMAT_VERSION
            && !bytes.starts_with(CHECKPOINT_ENVELOPE_MAGIC)
        {
            None
        } else {
            Some(encoding)
        };
        Self::decode_published(bytes, declared, volume_id, cut)
    }

    fn decode_legacy(bytes: &[u8]) -> Result<(Self, i16), postcard::Error> {
        let (v1, suffix) = postcard::take_from_bytes::<ServingCheckpointV1>(bytes)?;
        let mut format = 1;
        let (directory_aliases, suffix) = if suffix.is_empty() {
            (Vec::new(), suffix)
        } else {
            format = 2;
            postcard::take_from_bytes(suffix)?
        };
        let volume_settings = if suffix.is_empty() {
            crate::trash::VolumeSettings::default()
        } else {
            format = 3;
            let ((revision, trash, logical_quota_bytes), suffix) =
                postcard::take_from_bytes::<(u64, crate::trash::TrashPolicy, Option<u64>)>(suffix)?;
            let compression = if suffix.is_empty() {
                crate::trash::CompressionPolicy::off()
            } else {
                format = Self::BASELINE_FORMAT_VERSION;
                let (compression, remainder) =
                    postcard::take_from_bytes::<crate::trash::CompressionPolicy>(suffix)?;
                if !remainder.is_empty() {
                    return Err(postcard::Error::DeserializeBadEncoding);
                }
                compression
            };
            crate::trash::VolumeSettings {
                revision,
                trash,
                logical_quota_bytes,
                compression,
            }
        };
        Ok((
            Self {
                inodes: v1.inodes,
                dentries: v1.dentries,
                regular_file_base: v1.regular_file_base,
                symlinks: v1.symlinks,
                xattrs: v1.xattrs,
                acl_rules: v1.acl_rules,
                directory_aliases,
                volume_settings,
            },
            format,
        ))
    }
}

/// Retention attached to a snapshot. `None` means infinite manual retention.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize)]
pub struct SnapshotRetention {
    ttl: Option<Duration>,
}

impl SnapshotRetention {
    /// Creates manual retention, where `None` means retain forever.
    pub fn manual(ttl: Option<Duration>) -> Result<Self, SnapshotValidationError> {
        validate_retention(ttl)?;
        Ok(Self { ttl })
    }

    /// Creates automatic retention, which must be finite and positive.
    pub fn automatic(retention: Duration) -> Result<Self, SnapshotValidationError> {
        validate_retention(Some(retention))?;
        Ok(Self {
            ttl: Some(retention),
        })
    }

    /// Rejects infinite retention for automatic snapshots.
    pub fn validate_for_origin(
        &self,
        origin: SnapshotOrigin,
    ) -> Result<(), SnapshotValidationError> {
        if matches!(origin, SnapshotOrigin::Automatic) && self.ttl.is_none() {
            return Err(SnapshotValidationError::InvalidRetention);
        }
        Ok(())
    }

    /// Returns the configured duration, or `None` for infinite retention.
    pub const fn ttl(&self) -> Option<Duration> {
        self.ttl
    }

    /// Computes expiry from the durable Ready timestamp.
    ///
    /// Returns `Ok(None)` only for infinite manual retention.
    ///
    /// # Errors
    ///
    /// Returns [`SnapshotValidationError::InvalidExpiration`] if the timestamp
    /// range cannot represent the computed expiry.
    pub fn expires_at(
        &self,
        ready_at: Timestamp,
    ) -> Result<Option<Timestamp>, SnapshotValidationError> {
        let Some(ttl) = self.ttl else {
            return Ok(None);
        };

        ready_at
            .checked_add(ttl)
            .map(Some)
            .map_err(|_| SnapshotValidationError::InvalidExpiration)
    }
}

impl<'de> Deserialize<'de> for SnapshotRetention {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct SnapshotRetentionFields {
            ttl: Option<Duration>,
        }

        let fields = SnapshotRetentionFields::deserialize(deserializer)?;
        Self::manual(fields.ttl).map_err(serde::de::Error::custom)
    }
}

/// One automatic daily snapshot policy for a volume.
#[derive(Debug, Clone, Eq, PartialEq, Serialize)]
pub struct SnapshotDailyPolicy {
    /// Local wall-clock time at which the policy becomes due.
    #[serde(serialize_with = "serialize_time")]
    daily_at: Time,
    /// Persisted IANA timezone name, with `UTC` as the default.
    timezone: String,
    /// Finite automatic retention beginning at Ready publication.
    retention: SnapshotRetention,
}

/// The resolved local slot considered by an automatic snapshot policy.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub enum SnapshotPolicySlot {
    /// A valid or ambiguous local time, resolved to its earlier UTC instant.
    Due {
        /// Local calendar date of the slot.
        local_date: Date,
        /// UTC instant at which the slot became due.
        #[serde(serialize_with = "serialize_timestamp")]
        due_at: Timestamp,
    },
    /// A local time that does not exist because of a spring-forward gap.
    SkippedDstGap {
        /// Local calendar date whose scheduled time was nonexistent.
        local_date: Date,
    },
}

impl<'de> Deserialize<'de> for SnapshotDailyPolicy {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct SnapshotDailyPolicyFields {
            daily_at: Time,
            timezone: String,
            retention: SnapshotRetention,
        }

        let fields = SnapshotDailyPolicyFields::deserialize(deserializer)?;
        let retention = fields
            .retention
            .ttl()
            .ok_or_else(|| serde::de::Error::custom("automatic policy retention is infinite"))?;
        Self::new(fields.daily_at, fields.timezone, retention).map_err(serde::de::Error::custom)
    }
}

// Use bundled IANA rules so policy evaluation is independent of host tzdata.
fn policy_timezone(name: &str) -> Result<TimeZone, SnapshotValidationError> {
    let (canonical, data) = jiff_tzdb::get(name)
        .filter(|(canonical, _)| *canonical == name && name != "Factory")
        .ok_or(SnapshotValidationError::InvalidText)?;
    TimeZone::tzif(canonical, data).map_err(|_| SnapshotValidationError::InvalidText)
}

impl SnapshotDailyPolicy {
    /// The deterministic timezone used when a caller omits one.
    pub const DEFAULT_TIMEZONE: &'static str = "UTC";

    /// Creates a daily policy using UTC as its persisted timezone.
    pub fn with_default_timezone(
        daily_at: Time,
        retention: Duration,
    ) -> Result<Self, SnapshotValidationError> {
        Self::new(daily_at, Self::DEFAULT_TIMEZONE, retention)
    }

    /// Creates a policy value without claiming PostgreSQL authority.
    pub fn new(
        daily_at: Time,
        timezone: impl Into<String>,
        retention: Duration,
    ) -> Result<Self, SnapshotValidationError> {
        let timezone = timezone.into();
        if timezone.is_empty() || timezone.len() > 128 || !timezone.is_ascii() {
            return Err(SnapshotValidationError::InvalidText);
        }
        policy_timezone(&timezone)?;
        Ok(Self {
            daily_at,
            timezone,
            retention: SnapshotRetention::automatic(retention)?,
        })
    }

    /// Returns the local scheduled time.
    pub const fn daily_at(&self) -> Time {
        self.daily_at
    }

    /// Returns the persisted timezone name.
    pub fn timezone(&self) -> &str {
        &self.timezone
    }

    /// Returns the finite automatic retention.
    pub const fn retention(&self) -> SnapshotRetention {
        self.retention
    }

    /// Resolves one local calendar date into its deterministic UTC slot.
    pub fn resolve_local_slot(
        &self,
        local_date: Date,
    ) -> Result<SnapshotPolicySlot, SnapshotValidationError> {
        self.resolve_local_slot_in_timezone(&policy_timezone(&self.timezone)?, local_date)
    }

    fn resolve_local_slot_in_timezone(
        &self,
        timezone: &TimeZone,
        local_date: Date,
    ) -> Result<SnapshotPolicySlot, SnapshotValidationError> {
        let slot = timezone.to_ambiguous_timestamp(local_date.to_datetime(self.daily_at));
        if matches!(slot.offset(), AmbiguousOffset::Gap { .. }) {
            return Ok(SnapshotPolicySlot::SkippedDstGap { local_date });
        }
        let due_at = slot
            .earlier()
            .map_err(|_| SnapshotValidationError::InvalidPolicyTime)?;
        Ok(SnapshotPolicySlot::Due { local_date, due_at })
    }

    /// Returns the latest eligible due slot, at most one, after downtime.
    pub fn latest_due_slot(
        &self,
        now: Timestamp,
        latest_completed: Option<Timestamp>,
    ) -> Option<SnapshotPolicySlot> {
        let timezone = policy_timezone(&self.timezone).ok()?;
        let today = timezone.to_datetime(now).date();
        let today_slot = self.resolve_local_slot_in_timezone(&timezone, today).ok()?;
        let slot = match today_slot {
            SnapshotPolicySlot::Due { due_at, .. } if due_at <= now => SnapshotPolicySlot::Due {
                local_date: today,
                due_at,
            },
            SnapshotPolicySlot::SkippedDstGap { .. } => {
                if let Some(yesterday_slot) = today
                    .yesterday()
                    .ok()
                    .and_then(|date| self.resolve_local_slot_in_timezone(&timezone, date).ok())
                    && let SnapshotPolicySlot::Due { due_at, .. } = yesterday_slot
                    && due_at <= now
                    && latest_completed.is_none_or(|completed| due_at > completed)
                {
                    return Some(yesterday_slot);
                }
                SnapshotPolicySlot::SkippedDstGap { local_date: today }
            }
            _ => {
                let yesterday = today.yesterday().ok()?;
                match self
                    .resolve_local_slot_in_timezone(&timezone, yesterday)
                    .ok()?
                {
                    SnapshotPolicySlot::Due { due_at, .. }
                        if due_at <= now
                            && latest_completed.is_none_or(|completed| due_at > completed) =>
                    {
                        SnapshotPolicySlot::Due {
                            local_date: yesterday,
                            due_at,
                        }
                    }
                    _ => return None,
                }
            }
        };
        let SnapshotPolicySlot::Due { local_date, due_at } = slot else {
            return Some(slot);
        };
        if due_at > now || latest_completed.is_some_and(|completed| due_at <= completed) {
            return None;
        }
        Some(SnapshotPolicySlot::Due { local_date, due_at })
    }
}

/// PostgreSQL-assigned generation and policy projection.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotPolicyRecord {
    /// Monotonically increasing policy generation.
    pub generation: i64,
    /// Active automatic policy value.
    pub policy: SnapshotDailyPolicy,
}

/// Fenced PostgreSQL lease owned by one mounted policy evaluator.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotPolicyEvaluatorLease {
    /// Evaluator identity that owns the lease.
    pub owner: String,
    /// UTC expiry of the lease.
    #[serde(serialize_with = "serialize_timestamp")]
    pub expires_at: Timestamp,
    /// Monotonically increasing fencing token.
    pub fencing_token: i64,
}

/// Result of one policy evaluation transaction.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub enum SnapshotPolicyEvaluation {
    /// No active policy exists; the evaluator should poll again later.
    NoPolicy {
        /// Earliest next evaluation instant.
        #[serde(serialize_with = "serialize_timestamp")]
        next_wake_at: Timestamp,
    },
    /// A new automatic snapshot job was queued for the slot.
    Created {
        /// Earliest next evaluation instant.
        #[serde(serialize_with = "serialize_timestamp")]
        next_wake_at: Timestamp,
    },
    /// The slot already existed and its durable job should be followed.
    Followed {
        /// Earliest next evaluation instant.
        #[serde(serialize_with = "serialize_timestamp")]
        next_wake_at: Timestamp,
    },
    /// A spring-forward gap was recorded without creating a snapshot.
    SkippedDstGap {
        /// Earliest next evaluation instant.
        #[serde(serialize_with = "serialize_timestamp")]
        next_wake_at: Timestamp,
    },
}

fn validate_retention(ttl: Option<Duration>) -> Result<(), SnapshotValidationError> {
    if ttl.is_some_and(|duration| {
        duration.is_zero()
            || duration.subsec_nanos() != 0
            || duration.as_secs() > MAX_RETENTION_SECS
            || i64::try_from(duration.as_secs()).is_err()
    }) {
        return Err(SnapshotValidationError::InvalidRetention);
    }
    Ok(())
}

/// Durable catalog lifecycle. This state controls mount and deletion admission.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub enum SnapshotLifecycle {
    /// The cut is registered and its artifact is being materialized.
    Creating,
    /// The artifact and all payload proofs are ready to mount.
    Ready,
    /// The attempt cannot produce a usable artifact without repair or retry.
    Failed,
    /// New mounts are rejected while existing leases drain.
    Deleting,
    /// Catalog and artifact cleanup is complete.
    Deleted,
}

impl SnapshotLifecycle {
    /// Returns the stable PostgreSQL representation of this lifecycle.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Creating => "creating",
            Self::Ready => "ready",
            Self::Failed => "failed",
            Self::Deleting => "deleting",
            Self::Deleted => "deleted",
        }
    }
}

/// Durable creation-job execution state, distinct from [`SnapshotLifecycle`].
#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub enum SnapshotCreationState {
    /// The job is waiting for a worker claim.
    Queued,
    /// A fenced worker owns the job.
    Running,
    /// The worker recorded a retry deadline.
    RetryWait,
    /// Artifact publication completed.
    Completed,
    /// The worker recorded an unrecoverable creation failure.
    Failed,
}

impl SnapshotCreationState {
    /// Returns the stable PostgreSQL representation of this execution state.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::RetryWait => "retry_wait",
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }
}

/// Error for an illegal persisted state transition.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Error)]
#[error("illegal snapshot state transition")]
pub struct SnapshotTransitionError;

/// Validates a catalog lifecycle compare-and-set transition.
pub fn validate_snapshot_lifecycle_transition(
    from: SnapshotLifecycle,
    to: SnapshotLifecycle,
) -> Result<(), SnapshotTransitionError> {
    let legal = from == to
        || matches!(
            (from, to),
            (SnapshotLifecycle::Creating, SnapshotLifecycle::Ready)
                | (SnapshotLifecycle::Creating, SnapshotLifecycle::Failed)
                | (SnapshotLifecycle::Creating, SnapshotLifecycle::Deleting)
                | (SnapshotLifecycle::Ready, SnapshotLifecycle::Deleting)
                | (SnapshotLifecycle::Failed, SnapshotLifecycle::Creating)
                | (SnapshotLifecycle::Failed, SnapshotLifecycle::Deleting)
                | (SnapshotLifecycle::Deleting, SnapshotLifecycle::Deleted)
        );
    legal.then_some(()).ok_or(SnapshotTransitionError)
}

/// Validates a creation-job execution compare-and-set transition.
pub fn validate_snapshot_creation_transition(
    from: SnapshotCreationState,
    to: SnapshotCreationState,
) -> Result<(), SnapshotTransitionError> {
    let legal = from == to
        || matches!(
            (from, to),
            (
                SnapshotCreationState::Queued,
                SnapshotCreationState::Running
            ) | (SnapshotCreationState::Queued, SnapshotCreationState::Failed)
                | (
                    SnapshotCreationState::Running,
                    SnapshotCreationState::RetryWait
                )
                | (
                    SnapshotCreationState::Running,
                    SnapshotCreationState::Completed
                )
                | (
                    SnapshotCreationState::Running,
                    SnapshotCreationState::Failed
                )
                | (
                    SnapshotCreationState::RetryWait,
                    SnapshotCreationState::Running
                )
                | (
                    SnapshotCreationState::RetryWait,
                    SnapshotCreationState::Failed
                )
                | (SnapshotCreationState::Failed, SnapshotCreationState::Queued)
        );
    legal.then_some(()).ok_or(SnapshotTransitionError)
}

/// A local identity hint that has not yet been checked against PostgreSQL.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotVolumeIdentityHint {
    /// Locally discovered numeric volume identifier.
    pub volume_id: VolumeId,
    /// Locally discovered human-readable volume name.
    pub volume_name: String,
    /// Locally discovered immutable volume UUID.
    pub volume_uuid: String,
}

impl SnapshotVolumeIdentityHint {
    /// Validates a local hint without treating it as authoritative.
    pub fn new(
        volume_id: VolumeId,
        volume_name: impl Into<String>,
        volume_uuid: impl Into<String>,
    ) -> Result<Self, SnapshotValidationError> {
        let hint = Self {
            volume_id,
            volume_name: volume_name.into(),
            volume_uuid: volume_uuid.into(),
        };
        hint.validate()?;
        Ok(hint)
    }

    /// Validates all identity fields.
    pub fn validate(&self) -> Result<(), SnapshotValidationError> {
        if self.volume_id <= 0 {
            return Err(SnapshotValidationError::InvalidVolumeId);
        }
        validate_volume_name(&self.volume_name)
            .map_err(|_| SnapshotValidationError::InvalidText)?;
        uuid::Uuid::parse_str(&self.volume_uuid)
            .map_err(|_| SnapshotValidationError::InvalidVolumeUuid)?;
        Ok(())
    }
}

/// PostgreSQL-verified identity required by every catalog operation.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotVolumeContext {
    /// Authoritative numeric volume identifier.
    pub volume_id: VolumeId,
    /// Authoritative volume name used in public IDs.
    pub volume_name: String,
    /// Authoritative immutable volume UUID used for artifact isolation.
    pub volume_uuid: String,
}

impl SnapshotVolumeContext {
    /// Creates a verified context from PostgreSQL row values.
    pub fn new(
        volume_id: VolumeId,
        volume_name: impl Into<String>,
        volume_uuid: impl Into<String>,
    ) -> Result<Self, SnapshotValidationError> {
        let hint = SnapshotVolumeIdentityHint::new(volume_id, volume_name, volume_uuid)?;
        Ok(Self {
            volume_id: hint.volume_id,
            volume_name: hint.volume_name,
            volume_uuid: hint.volume_uuid,
        })
    }
}

/// A validated SHA-256 checksum stored with an immutable artifact descriptor.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct SnapshotSha256([u8; 32]);

impl SnapshotSha256 {
    /// Creates a checksum from its raw 32-byte digest.
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Returns the raw digest.
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Returns lowercase hexadecimal checksum text.
    pub fn to_hex(self) -> String {
        self.0.iter().map(|byte| format!("{byte:02x}")).collect()
    }
}

/// Thin immutable artifact metadata stored in the PostgreSQL catalog.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotArtifactDescriptor {
    /// Final immutable object key, never an attempt key.
    pub object_key: String,
    /// Artifact envelope format version.
    pub format_version: u16,
    /// Read-only artifact schema version.
    pub schema_version: u16,
    /// Exact artifact checksum.
    pub sha256: SnapshotSha256,
    /// Artifact byte length.
    pub byte_length: u64,
    /// Cut represented by the artifact.
    pub cut: SnapshotCut,
    /// Time at which the final object was verified.
    #[serde(serialize_with = "serialize_timestamp")]
    pub verified_at: Timestamp,
}

impl SnapshotArtifactDescriptor {
    /// Validates and creates an immutable artifact descriptor.
    pub fn new(
        object_key: impl Into<String>,
        format_version: u16,
        schema_version: u16,
        sha256: SnapshotSha256,
        byte_length: u64,
        cut: SnapshotCut,
        verified_at: Timestamp,
    ) -> Result<Self, SnapshotValidationError> {
        let object_key = object_key.into();
        if object_key.is_empty() || object_key.contains("..") || object_key.contains('\0') {
            return Err(SnapshotValidationError::InvalidArtifact);
        }
        if format_version == 0 || schema_version == 0 {
            return Err(SnapshotValidationError::InvalidArtifact);
        }
        Ok(Self {
            object_key,
            format_version,
            schema_version,
            sha256,
            byte_length,
            cut,
            verified_at,
        })
    }
}

/// Catalog projection used by list, inspect, and worker readiness checks.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotCatalogEntry {
    /// Public PostgreSQL-allocated identifier.
    pub snapshot_id: SnapshotId,
    /// Verified volume identity.
    pub volume: SnapshotVolumeContext,
    /// Explicit manual or automatic origin.
    pub origin: SnapshotOrigin,
    /// Immutable metadata cut.
    pub cut: SnapshotCut,
    /// Catalog lifecycle.
    pub lifecycle: SnapshotLifecycle,
    /// Worker execution state.
    pub creation_state: SnapshotCreationState,
    /// Retention policy.
    pub retention: SnapshotRetention,
    /// Durable Ready timestamp, if published.
    #[serde(serialize_with = "serialize_optional_timestamp")]
    pub ready_at: Option<Timestamp>,
    /// Durable expiry timestamp, if finite.
    #[serde(serialize_with = "serialize_optional_timestamp")]
    pub expires_at: Option<Timestamp>,
    /// Final artifact descriptor, only after publication.
    pub artifact: Option<SnapshotArtifactDescriptor>,
    /// Redacted latest failure, if any.
    pub failure: Option<String>,
}

/// Durable snapshot creation job state.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotCreationJob {
    /// Snapshot whose artifact is being created.
    pub snapshot_id: SnapshotId,
    /// Current execution state.
    pub state: SnapshotCreationState,
    /// Number of retry attempts already recorded.
    pub retry_count: u32,
    /// Current worker owner, if claimed.
    pub owner: Option<String>,
    /// Current lease expiry.
    #[serde(serialize_with = "serialize_optional_timestamp")]
    pub lease_expires_at: Option<Timestamp>,
    /// Fencing token for conditional writes.
    pub fencing_token: i64,
    /// Earliest next retry time.
    #[serde(serialize_with = "serialize_optional_timestamp")]
    pub next_retry_at: Option<Timestamp>,
    /// Redacted latest failure.
    pub failure: Option<String>,
}

/// Fenced creation lease returned by a conditional claim.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotCreationLease {
    /// Worker that owns the lease.
    pub owner: String,
    /// Lease expiry in UTC.
    #[serde(serialize_with = "serialize_timestamp")]
    pub expires_at: Timestamp,
    /// Monotonically increasing fencing token.
    pub fencing_token: i64,
}

/// Fenced cleanup lease for one snapshot lifecycle row.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotCleanupLease {
    /// Worker that owns the cleanup lease.
    pub owner: String,
    /// Lease expiry in UTC.
    #[serde(serialize_with = "serialize_timestamp")]
    pub expires_at: Timestamp,
    /// Monotonically increasing fencing token.
    pub fencing_token: i64,
}

/// A snapshot selected for artifact and source cleanup.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotCleanupClaim {
    /// Authoritative catalog projection at claim time.
    pub catalog: SnapshotCatalogEntry,
    /// Lease that fences cleanup finalization.
    pub lease: SnapshotCleanupLease,
}

/// Fenced mount lease for a verified Ready snapshot.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotMountLease {
    /// Durable PostgreSQL lease row identity.
    pub lease_id: i64,
    /// Mounted snapshot identifier.
    pub snapshot_id: SnapshotId,
    /// Mount owner identity.
    pub owner: String,
    /// Immutable volume UUID used to fence cache identity.
    pub cache_volume_uuid: String,
    /// Immutable artifact checksum used to fence cache identity.
    pub cache_sha256: SnapshotSha256,
    /// Lease expiry in UTC.
    #[serde(serialize_with = "serialize_timestamp")]
    pub expires_at: Timestamp,
    /// Last successful heartbeat.
    #[serde(serialize_with = "serialize_timestamp")]
    pub heartbeat_at: Timestamp,
    /// Monotonically increasing fencing token.
    pub fencing_token: i64,
    /// Whether release has been durably requested.
    pub released: bool,
}

fn validate_volume_name(value: &str) -> Result<(), SnapshotIdError> {
    if value.is_empty() || value.len() > 255 || value.chars().any(char::is_control) {
        return Err(SnapshotIdError::InvalidVolumeName);
    }
    Ok(())
}

fn parse_collision_suffix(value: &str) -> Result<u64, SnapshotIdError> {
    let digits = value
        .strip_prefix('-')
        .ok_or(SnapshotIdError::InvalidSuffix)?;
    if digits.is_empty() || (digits.len() > 1 && digits.starts_with('0')) {
        return Err(SnapshotIdError::InvalidSuffix);
    }
    let suffix = digits
        .parse::<u64>()
        .map_err(|_| SnapshotIdError::InvalidSuffix)?;
    (suffix >= 2)
        .then_some(suffix)
        .ok_or(SnapshotIdError::InvalidSuffix)
}

#[cfg(test)]
mod tests {

    #[test]
    fn serving_checkpoint_rejects_truncated_alias_suffix() {
        // Six empty v1 tables followed by one incomplete v2 alias pair.
        assert!(ServingCheckpoint::decode(&[0, 0, 0, 0, 0, 0, 1, 40]).is_err());
    }

    #[test]
    fn serving_checkpoint_rejects_trailing_bytes() {
        // Six empty tables, one alias pair, and an extra byte.
        assert!(ServingCheckpoint::decode(&[0, 0, 0, 0, 0, 0, 1, 40, 30, 0]).is_err());
    }

    #[test]
    fn serving_checkpoint_envelope_rejects_unknown_format_and_schema() {
        let mut bytes = CHECKPOINT_ENVELOPE_MAGIC.to_vec();
        bytes.extend_from_slice(&7_i16.to_be_bytes());
        bytes.extend_from_slice(&1_i16.to_be_bytes());
        bytes.extend_from_slice(&1_i64.to_be_bytes());
        bytes.extend_from_slice(&2_i64.to_be_bytes());
        assert!(matches!(
            ServingCheckpoint::decode_published(&bytes, None, 1, 2),
            Err(crate::MetaError::UnsupportedCheckpointEncoding {
                format: 7,
                schema: 1
            })
        ));
        assert!(matches!(
            ServingCheckpoint::decode_published(
                &[0; 6],
                Some(crate::CheckpointEncoding {
                    format: 1,
                    schema: 7,
                }),
                1,
                2,
            ),
            Err(crate::MetaError::UnsupportedCheckpointEncoding {
                format: 1,
                schema: 7
            })
        ));
        // Tagged envelopes claiming a legacy untagged format must fail closed.
        let mut legacy_tagged = CHECKPOINT_ENVELOPE_MAGIC.to_vec();
        legacy_tagged.extend_from_slice(&4_i16.to_be_bytes());
        legacy_tagged.extend_from_slice(&1_i16.to_be_bytes());
        legacy_tagged.extend_from_slice(&1_i64.to_be_bytes());
        legacy_tagged.extend_from_slice(&2_i64.to_be_bytes());
        legacy_tagged.extend_from_slice(&[0; 6]);
        assert!(matches!(
            ServingCheckpoint::decode_published(&legacy_tagged, None, 1, 2),
            Err(crate::MetaError::InvalidCheckpointDescriptor {
                reason: crate::CheckpointDescriptorFailure::CheckpointBytes
            })
        ));
        assert_eq!(
            ServingCheckpoint::decode_snapshot_source(
                &[0; 6],
                crate::CheckpointEncoding {
                    format: 4,
                    schema: 1,
                },
                1,
                2,
            )
            .unwrap(),
            ServingCheckpoint::default()
        );
    }

    #[cfg(feature = "test-successor")]
    #[test]
    fn serving_checkpoint_successor_envelope_is_bound_to_descriptor_and_cut() {
        let payload = postcard::to_stdvec(&ServingCheckpoint::default()).unwrap();
        let bytes = ServingCheckpoint::encode_successor(&payload, 7, 9);
        let encoding = Some(crate::CheckpointEncoding {
            format: 5,
            schema: 1,
        });
        assert_eq!(
            ServingCheckpoint::decode_published(&bytes, encoding, 7, 9).unwrap(),
            ServingCheckpoint::default()
        );
        assert!(ServingCheckpoint::decode(&bytes).is_err());
        for (encoding, volume_id, cut) in [
            (encoding, 8, 9),
            (encoding, 7, 10),
            (
                Some(crate::CheckpointEncoding {
                    format: 4,
                    schema: 1,
                }),
                7,
                9,
            ),
        ] {
            assert!(matches!(
                ServingCheckpoint::decode_published(&bytes, encoding, volume_id, cut),
                Err(crate::MetaError::InvalidCheckpointDescriptor {
                    reason: crate::CheckpointDescriptorFailure::EnvelopeIdentity
                })
            ));
        }
        assert!(
            ServingCheckpoint::decode_published(&bytes[..bytes.len() - 1], encoding, 7, 9).is_err()
        );
    }

    #[test]
    fn serving_checkpoint_decodes_all_format_versions() {
        let mut checkpoint = ServingCheckpoint {
            inodes: vec![(1, vec![7])],
            dentries: vec![(vec![1, 2], vec![3])],
            directory_aliases: vec![(40, 30)],
            ..ServingCheckpoint::default()
        };
        checkpoint.volume_settings.revision = 1;
        checkpoint.volume_settings.trash.set_days(7);
        let v3 = postcard::to_stdvec(&checkpoint).unwrap();
        assert_eq!(ServingCheckpoint::decode(&v3).unwrap(), checkpoint);
        let v2 = postcard::to_stdvec(&(
            &checkpoint.inodes,
            &checkpoint.dentries,
            &checkpoint.regular_file_base,
            &checkpoint.symlinks,
            &checkpoint.xattrs,
            &checkpoint.acl_rules,
            &checkpoint.directory_aliases,
        ))
        .unwrap();
        checkpoint.volume_settings = Default::default();
        assert_eq!(ServingCheckpoint::decode(&v2).unwrap(), checkpoint);
        let v1 = postcard::to_stdvec(&(
            &checkpoint.inodes,
            &checkpoint.dentries,
            &checkpoint.regular_file_base,
            &checkpoint.symlinks,
            &checkpoint.xattrs,
            &checkpoint.acl_rules,
        ))
        .unwrap();
        let without_aliases = ServingCheckpoint {
            directory_aliases: Vec::new(),
            ..checkpoint
        };
        assert_eq!(ServingCheckpoint::decode(&v1).unwrap(), without_aliases);
        assert!(ServingCheckpoint::decode(&v1[..v1.len() - 1]).is_err());
        assert!(ServingCheckpoint::supports_format_version(1));
        assert!(ServingCheckpoint::supports_format_version(2));
        assert!(ServingCheckpoint::supports_format_version(3));
        assert!(ServingCheckpoint::supports_format_version(4));
        assert!(!ServingCheckpoint::supports_format_version(6));
    }
    use super::*;

    fn assert_encoding<T>(value: &T, json: &str, bytes: &[u8])
    where
        T: Serialize + serde::de::DeserializeOwned + Eq + std::fmt::Debug,
    {
        assert_eq!(serde_json::to_string(value).unwrap(), json);
        assert_eq!(&serde_json::from_str::<T>(json).unwrap(), value);
        assert_eq!(postcard::to_allocvec(value).unwrap(), bytes);
        assert_eq!(&postcard::from_bytes::<T>(bytes).unwrap(), value);
    }

    #[test]
    fn timestamp_contract_cut_and_id() {
        for (stamp, id) in [
            (
                "1969-12-31T23:59:59.999999999Z",
                "vol.1969-12-31T23-59-59.999Z",
            ),
            ("1970-01-01T00:00:00Z", "vol.1970-01-01T00-00-00.000Z"),
            ("1970-01-01T00:00:00.120Z", "vol.1970-01-01T00-00-00.120Z"),
            (
                "1970-01-01T00:00:00.123400Z",
                "vol.1970-01-01T00-00-00.123Z",
            ),
            (
                "1970-01-01T00:00:00.123456700Z",
                "vol.1970-01-01T00-00-00.123Z",
            ),
        ] {
            let cut = SnapshotCut::new(1, 2, stamp.parse().unwrap()).unwrap();
            let json = format!(r#"{{"volume_id":1,"cut_version":2,"captured_at":"{stamp}"}}"#);
            assert_eq!(
                format_timestamp(cut.captured_at()),
                stamp.replace('Z', "+00:00")
            );
            let mut bytes = vec![2, 4, u8::try_from(stamp.len()).unwrap()];
            bytes.extend_from_slice(stamp.as_bytes());
            assert_encoding(&cut, &json, &bytes);
            assert_eq!(
                SnapshotId::from_cut("vol", cut.captured_at()).unwrap(),
                SnapshotId::parse(id).unwrap()
            );
        }
    }

    #[test]
    fn timestamp_contract_policy_and_nullable_job() {
        let policy = SnapshotDailyPolicy::with_default_timezone(
            "02:30:00.120".parse().unwrap(),
            Duration::from_secs(60),
        )
        .unwrap();
        assert_encoding(
            &policy,
            r#"{"daily_at":"02:30:00.120","timezone":"UTC","retention":{"ttl":{"secs":60,"nanos":0}}}"#,
            b"\x0c02:30:00.120\x03UTC\x01\x3c\x00",
        );
        let slot = policy
            .resolve_local_slot("2026-12-01".parse().unwrap())
            .unwrap();
        assert_encoding(
            &slot,
            r#"{"Due":{"local_date":"2026-12-01","due_at":"2026-12-01T02:30:00.120Z"}}"#,
            b"\x00\x0a2026-12-01\x182026-12-01T02:30:00.120Z",
        );
        let job = SnapshotCreationJob {
            snapshot_id: SnapshotId::parse("vol.1970-01-01T00-00-00.000Z").unwrap(),
            state: SnapshotCreationState::Queued,
            retry_count: 0,
            owner: None,
            lease_expires_at: None,
            fencing_token: 1,
            next_retry_at: Some("1970-01-01T00:00:00.123400Z".parse().unwrap()),
            failure: None,
        };
        assert_encoding(&job,
            r#"{"snapshot_id":"vol.1970-01-01T00-00-00.000Z","state":"Queued","retry_count":0,"owner":null,"lease_expires_at":null,"fencing_token":1,"next_retry_at":"1970-01-01T00:00:00.123400Z","failure":null}"#,
            b"\x1cvol.1970-01-01T00-00-00.000Z\x00\x00\x00\x00\x02\x01\x1b1970-01-01T00:00:00.123400Z\x00");
    }

    #[test]
    fn timestamp_contract_out_of_range_values_are_rejected() {
        let policy =
            SnapshotDailyPolicy::with_default_timezone(Time::MIN, Duration::from_secs(1)).unwrap();
        assert_eq!(
            policy.resolve_local_slot(Date::MIN),
            Err(SnapshotValidationError::InvalidPolicyTime)
        );
        assert!(SnapshotId::parse("vol.2026-08-12T14-07-09.000é-2").is_err());
        assert!(
            serde_json::from_str::<SnapshotCut>(
                r#"{"volume_id":1,"cut_version":2,"captured_at":"+010000-01-01T00:00:00Z"}"#
            )
            .is_err()
        );
    }

    #[test]
    fn timestamp_contract_policy_zone_names_and_vancouver() {
        let policy = |name| {
            SnapshotDailyPolicy::new("01:01:00".parse().unwrap(), name, Duration::from_secs(60))
        };
        for invalid in ["america/vancouver", "Factory"] {
            assert!(policy(invalid).is_err());
        }
        let date = "2026-11-15".parse().unwrap();
        assert_eq!(
            policy("America/Vancouver")
                .unwrap()
                .resolve_local_slot(date)
                .unwrap(),
            SnapshotPolicySlot::Due {
                local_date: date,
                due_at: "2026-11-15T08:01:00Z".parse().unwrap()
            }
        );
        assert_eq!(jiff_tzdb::VERSION, "2026f");
    }

    #[test]
    fn origin_is_explicit_and_creation_state_is_not_lifecycle() {
        let manual = SnapshotOrigin::Manual;
        let automatic = SnapshotOrigin::Automatic;

        assert_ne!(manual, automatic);
        assert!(
            validate_snapshot_lifecycle_transition(
                SnapshotLifecycle::Creating,
                SnapshotLifecycle::Ready
            )
            .is_ok()
        );
        assert!(
            validate_snapshot_lifecycle_transition(
                SnapshotLifecycle::Ready,
                SnapshotLifecycle::Creating
            )
            .is_err()
        );
        assert!(
            validate_snapshot_creation_transition(
                SnapshotCreationState::Queued,
                SnapshotCreationState::Running
            )
            .is_ok()
        );
        assert!(
            validate_snapshot_creation_transition(
                SnapshotCreationState::Completed,
                SnapshotCreationState::Running
            )
            .is_err()
        );
    }

    #[test]
    fn cut_uses_only_cut_version_and_captured_at() {
        let captured_at = "2026-08-12T14:07:09Z".parse::<jiff::Timestamp>().unwrap();
        let cut = SnapshotCut::new(7, 42, captured_at).expect("valid snapshot cut");

        assert_eq!(cut.volume_id(), 7);
        assert_eq!(cut.cut_version(), 42);
        assert_eq!(cut.captured_at(), captured_at);
        assert!(SnapshotCut::new(7, -1, captured_at).is_err());
        assert!(SnapshotRetention::manual(None).is_ok());
        assert!(SnapshotRetention::manual(Some(Duration::ZERO)).is_err());
        assert!(SnapshotRetention::manual(Some(Duration::MAX)).is_err());
        assert!(SnapshotRetention::automatic(Duration::from_secs(60)).is_ok());
    }

    #[test]
    fn snapshot_id_uses_volume_and_millisecond_utc_cut_timestamp() {
        let captured_at = "2026-08-12T14:07:09Z".parse::<jiff::Timestamp>().unwrap();
        let id = SnapshotId::from_cut("projectfs", captured_at).expect("valid snapshot id");

        assert_eq!(id.as_str(), "projectfs.2026-08-12T14-07-09.000Z");
        assert_eq!(id.to_string(), "projectfs.2026-08-12T14-07-09.000Z");
        assert_eq!(SnapshotId::parse(id.as_str()).expect("parse id"), id);
        assert!(SnapshotId::parse("projectfs.2026-08-12-14-07-09").is_err());
        assert!(SnapshotId::parse("projectfs.2026-08-12T14-07-09.000Z-1").is_err());
        assert!(SnapshotId::parse("projectfs.2026-08-12T14-07-09.000Z-02").is_err());
        assert!(SnapshotId::parse("projectfs.2026-08-12T14-07-09.000Z-2").is_ok());
    }

    #[test]
    fn snapshot_id_round_trips_volume_names_accepted_by_initialization() {
        let captured_at = "2026-08-12T14:07:09Z".parse::<jiff::Timestamp>().unwrap();

        for volume_name in ["client.1", "client volume", "клиент"] {
            let id = SnapshotId::from_cut(volume_name, captured_at)
                .expect("initialized volume name must produce a snapshot id");
            assert_eq!(
                SnapshotId::parse(id.as_str()).expect("parse snapshot id"),
                id
            );
            assert!(
                SnapshotVolumeContext::new(1, volume_name, "00000000-0000-0000-0000-000000000001",)
                    .is_ok()
            );
        }
    }

    #[test]
    fn automatic_origin_rejects_infinite_retention() {
        let infinite = SnapshotRetention::manual(None).expect("manual infinite retention");
        assert!(infinite.validate_for_origin(SnapshotOrigin::Manual).is_ok());
        assert!(
            infinite
                .validate_for_origin(SnapshotOrigin::Automatic)
                .is_err()
        );
        assert!(
            SnapshotRetention::automatic(Duration::from_secs(60))
                .expect("automatic retention")
                .validate_for_origin(SnapshotOrigin::Automatic)
                .is_ok()
        );
    }

    #[test]
    fn retention_accepts_the_postgres_safe_upper_bound() {
        assert!(SnapshotRetention::automatic(Duration::from_secs(MAX_RETENTION_SECS)).is_ok());
    }

    #[test]
    fn retention_rejects_values_that_can_overflow_postgres_timestamptz() {
        assert!(SnapshotRetention::automatic(Duration::from_secs(MAX_RETENTION_SECS + 1)).is_err());
    }

    #[test]
    fn retention_rejects_subsecond_values_that_postgres_truncates() {
        assert!(SnapshotRetention::automatic(Duration::from_millis(900)).is_err());
        assert!(SnapshotRetention::automatic(Duration::new(1, 1)).is_err());
    }

    #[test]
    fn retention_expiration_reports_datetime_overflow() {
        let retention =
            SnapshotRetention::automatic(Duration::from_secs(60)).expect("finite retention");

        assert_eq!(
            retention.expires_at(Timestamp::MAX),
            Err(SnapshotValidationError::InvalidExpiration)
        );
    }

    #[test]
    fn infinite_retention_has_no_expiration() {
        let retention = SnapshotRetention::manual(None).expect("infinite retention");

        assert_eq!(retention.expires_at(Timestamp::MIN), Ok(None));
    }

    #[test]
    fn finite_retention_starts_at_durable_ready_time() {
        let ready_at = "2026-08-14T09:00:00Z".parse::<jiff::Timestamp>().unwrap();
        let retention = SnapshotRetention::manual(Some(Duration::from_secs(90)))
            .expect("finite manual retention");
        assert_eq!(
            retention.expires_at(ready_at),
            Ok(Some(ready_at + jiff::SignedDuration::from_secs(90)))
        );
        assert_eq!(
            SnapshotRetention::automatic(Duration::from_secs(90))
                .expect("automatic retention")
                .expires_at(ready_at),
            Ok(Some(ready_at + jiff::SignedDuration::from_secs(90)))
        );
    }

    #[test]
    fn policy_value_requires_finite_retention_and_nonempty_timezone() {
        let daily_at = Time::new(2, 30, 0, 0).expect("valid daily time");
        let policy = SnapshotDailyPolicy::new(daily_at, "UTC", Duration::from_secs(24 * 60 * 60))
            .expect("valid policy");
        assert_eq!(policy.timezone(), "UTC");
        assert!(
            SnapshotDailyPolicy::new(daily_at, "America/New_York", Duration::from_secs(60),)
                .is_ok()
        );
        assert!(SnapshotDailyPolicy::new(daily_at, "", Duration::from_secs(60)).is_err());
        assert!(SnapshotDailyPolicy::new(daily_at, "Not/AZone", Duration::from_secs(60)).is_err());
        assert!(SnapshotDailyPolicy::new(daily_at, "UTC", Duration::ZERO).is_err());
    }

    #[test]
    fn policy_default_timezone_is_utc() {
        let daily_at = Time::new(2, 30, 0, 0).expect("valid policy time");
        let policy = SnapshotDailyPolicy::with_default_timezone(daily_at, Duration::from_secs(60))
            .expect("valid UTC policy");

        assert_eq!(policy.timezone(), "UTC");
    }

    #[test]
    fn dst_gap_records_skipped_slot() {
        let policy = SnapshotDailyPolicy::new(
            Time::new(2, 30, 0, 0).expect("valid policy time"),
            "America/New_York",
            Duration::from_secs(60),
        )
        .expect("valid policy");

        let slot = policy
            .resolve_local_slot(Date::new(2026, 3, 8).expect("valid local date"))
            .expect("valid local slot");

        assert_eq!(
            slot,
            SnapshotPolicySlot::SkippedDstGap {
                local_date: Date::new(2026, 3, 8).expect("valid local date"),
            }
        );
    }

    #[test]
    fn dst_gap_catches_up_previous_due_slot_after_downtime() {
        let policy = SnapshotDailyPolicy::new(
            Time::new(2, 30, 0, 0).expect("valid policy time"),
            "America/New_York",
            Duration::from_secs(60),
        )
        .expect("valid policy");

        let slot = policy
            .latest_due_slot(
                "2026-03-08T07:00:00Z".parse::<jiff::Timestamp>().unwrap(),
                None,
            )
            .expect("previous due slot is eligible");

        assert_eq!(
            slot,
            SnapshotPolicySlot::Due {
                local_date: Date::new(2026, 3, 7).expect("valid local date"),
                due_at: "2026-03-07T07:30:00Z".parse::<jiff::Timestamp>().unwrap(),
            }
        );
    }

    #[test]
    fn skipped_dst_gap_yesterday_is_not_due_before_today_slot() {
        let policy = SnapshotDailyPolicy::new(
            Time::new(2, 30, 0, 0).expect("valid policy time"),
            "America/New_York",
            Duration::from_secs(60),
        )
        .expect("valid policy");

        assert!(
            policy
                .latest_due_slot(
                    "2026-03-09T05:00:00Z".parse::<jiff::Timestamp>().unwrap(),
                    None,
                )
                .is_none()
        );
    }

    #[test]
    fn dst_ambiguity_uses_earlier_utc_occurrence() {
        let policy = SnapshotDailyPolicy::new(
            Time::new(1, 30, 0, 0).expect("valid policy time"),
            "America/New_York",
            Duration::from_secs(60),
        )
        .expect("valid policy");

        let slot = policy
            .resolve_local_slot(Date::new(2026, 11, 1).expect("valid local date"))
            .expect("valid local slot");

        assert_eq!(
            slot,
            SnapshotPolicySlot::Due {
                local_date: Date::new(2026, 11, 1).expect("valid local date"),
                due_at: "2026-11-01T05:30:00Z".parse::<jiff::Timestamp>().unwrap(),
            }
        );
    }

    #[test]
    fn catch_up_claims_only_latest_eligible_slot() {
        let policy = SnapshotDailyPolicy::new(
            Time::new(2, 30, 0, 0).expect("valid policy time"),
            "UTC",
            Duration::from_secs(60),
        )
        .expect("valid policy");

        let slot = policy
            .latest_due_slot(
                "2026-08-14T09:00:00Z".parse::<jiff::Timestamp>().unwrap(),
                None,
            )
            .expect("one catch-up slot");

        assert_eq!(
            slot,
            SnapshotPolicySlot::Due {
                local_date: Date::new(2026, 8, 14).expect("valid local date"),
                due_at: "2026-08-14T02:30:00Z".parse::<jiff::Timestamp>().unwrap(),
            }
        );
    }

    #[test]
    fn catch_up_before_today_time_uses_previous_local_date() {
        let policy = SnapshotDailyPolicy::new(
            Time::new(2, 30, 0, 0).expect("valid policy time"),
            "UTC",
            Duration::from_secs(60),
        )
        .expect("valid policy");

        let slot = policy
            .latest_due_slot(
                "2026-08-14T01:00:00Z".parse::<jiff::Timestamp>().unwrap(),
                None,
            )
            .expect("previous local date is eligible");

        assert_eq!(
            slot,
            SnapshotPolicySlot::Due {
                local_date: Date::new(2026, 8, 13).expect("valid local date"),
                due_at: "2026-08-13T02:30:00Z".parse::<jiff::Timestamp>().unwrap(),
            }
        );
    }

    #[test]
    fn serde_deserialization_revalidates_snapshot_values() {
        let invalid_id = serde_json::from_str::<SnapshotId>("\"projectfs.2026-08-12-14-07-09\"");
        assert!(invalid_id.is_err());

        let invalid_cut = serde_json::from_str::<SnapshotCut>(
            "{\"volume_id\":0,\"cut_version\":1,\"captured_at\":\"2026-08-12T14:07:09Z\"}",
        );
        assert!(invalid_cut.is_err());

        let invalid_retention =
            serde_json::from_str::<SnapshotRetention>("{\"ttl\":{\"secs\":0,\"nanos\":0}}");
        assert!(invalid_retention.is_err());
    }

    #[test]
    fn snapshot_port_error_redacts_sentinel_credentials() {
        let error = crate::snapshot_ports::SnapshotPortError::from_backend(
            "capture snapshot",
            "postgres://snapshot-user-sentinel:snapshot-password-sentinel@db.example/
             ?access_key=snapshot-access-sentinel&secret_key=snapshot-secret-sentinel",
        );
        let rendered = format!("{error:?} {error}");

        assert!(!rendered.contains("snapshot-user-sentinel"));
        assert!(!rendered.contains("snapshot-password-sentinel"));
        assert!(!rendered.contains("snapshot-access-sentinel"));
        assert!(!rendered.contains("snapshot-secret-sentinel"));
        assert!(rendered.contains("capture snapshot"));
    }

    #[test]
    fn serving_checkpoint_decodes_v3_as_compression_off_and_roundtrips_v4() {
        use crate::trash::{CompressionPolicy, TrashPolicy, VolumeSettings};

        assert_eq!(ServingCheckpoint::BASELINE_FORMAT_VERSION, 4);
        for version in 1..=4 {
            assert!(ServingCheckpoint::supports_format_version(version));
        }
        assert!(!ServingCheckpoint::supports_format_version(0));
        assert_eq!(
            ServingCheckpoint::supports_format_version(5),
            cfg!(feature = "test-successor")
        );
        assert!(!ServingCheckpoint::supports_format_version(6));

        let mut trash = TrashPolicy::default();
        trash.set_days(7);

        // Build a v3 fixture: v1 fields + directory_aliases + 3-field VolumeSettings (no compression).
        let v3_bytes = postcard::to_stdvec(&(
            Vec::<(u64, Vec<u8>)>::new(),
            Vec::<(Vec<u8>, Vec<u8>)>::new(),
            Vec::<(u64, Vec<u8>)>::new(),
            Vec::<(u64, Vec<u8>)>::new(),
            Vec::<(Vec<u8>, Vec<u8>)>::new(),
            Vec::<(Vec<u8>, u8)>::new(),
            vec![(10_u64, 2_u64)],
            (5_u64, trash, Some(4096_u64)),
        ))
        .unwrap();
        let decoded_v3 = ServingCheckpoint::decode(&v3_bytes).unwrap();
        assert_eq!(decoded_v3.directory_aliases, vec![(10, 2)]);
        assert_eq!(
            decoded_v3.volume_settings,
            VolumeSettings {
                revision: 5,
                trash,
                logical_quota_bytes: Some(4096),
                compression: CompressionPolicy::off(),
            }
        );

        // v4 checkpoint round-trips compression policy.
        let v4 = ServingCheckpoint {
            directory_aliases: vec![(10, 2)],
            volume_settings: VolumeSettings {
                revision: 6,
                trash,
                logical_quota_bytes: Some(4096),
                compression: CompressionPolicy::zstd(9).unwrap(),
            },
            ..Default::default()
        };
        let mut v4_bytes = postcard::to_stdvec(&v4).unwrap();
        assert_eq!(ServingCheckpoint::decode(&v4_bytes).unwrap(), v4);

        // Trailing bytes after v4 payload are rejected.
        v4_bytes.push(0);
        assert!(ServingCheckpoint::decode(&v4_bytes).is_err());

        // Invalid compression level in v4 payload is rejected.
        let mut bad_v4 = v3_bytes;
        bad_v4.extend(postcard::to_stdvec(&(1_u8, 20_u8)).unwrap());
        assert!(ServingCheckpoint::decode(&bad_v4).is_err());
    }
}
