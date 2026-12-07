//! Backend-primitive capability descriptor for shared metadata adapters.
//!
//! Protocol-level read, write, and maintenance capabilities remain owned by
//! ADR 0018 and [`crate::compat`] (`ClientCapabilities`, `VolumeRequirements`,
//! `VolumeProtocol`, and backend-parameterized schema components via
//! `compat::shared_schema_components`). This module describes only the
//! **backend storage primitives** that a shared metadata adapter provides so
//! callers fail closed whenever a required primitive is absent.

use std::collections::BTreeSet;

use super::error::{SharedMetadataError, SharedMetadataResult};

/// Low-level storage or coordination primitive provided by a shared metadata backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SharedBackendPrimitive {
    /// Atomically commits a multi-record event batch together with its version
    /// advance, side-effect projections, and idempotency receipt.
    AtomicMultiRecordPublication,
    /// Enforces publication fences (format version, write requirement, policy
    /// epoch, and active session lease + fencing token) server-side in the same
    /// atomic step as the head version advance.
    ServerSidePublicationFencing,
    /// Enforces maintenance fences (policy epoch, maintenance capabilities,
    /// and retention/watermark guards) server-side on destructive operations.
    ServerSideMaintenanceFencing,
    /// Assigns dense, strictly monotonic per-volume batch versions without gaps.
    MonotonicPerVolumeVersion,
    /// Delivers best-effort push change notifications (for example `LISTEN`/`NOTIFY`
    /// or pub/sub) with reconnect detection.
    ChangeNotification,
    /// Supports server-clock TTL leases with monotonic fencing tokens.
    LeaseTtlWithFencingTokens,
    /// Supports cross-client shared/exclusive file lock leases with generations.
    CrossClientFileLocks,
    /// Supports atomic monotonically increasing counters and non-regressing watermarks.
    MonotonicCountersAndWatermarks,
}

impl SharedBackendPrimitive {
    /// Stable machine-readable identifier for diagnostics and error messages.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AtomicMultiRecordPublication => "atomic_multi_record_publication",
            Self::ServerSidePublicationFencing => "server_side_publication_fencing",
            Self::ServerSideMaintenanceFencing => "server_side_maintenance_fencing",
            Self::MonotonicPerVolumeVersion => "monotonic_per_volume_version",
            Self::ChangeNotification => "change_notification",
            Self::LeaseTtlWithFencingTokens => "lease_ttl_with_fencing_tokens",
            Self::CrossClientFileLocks => "cross_client_file_locks",
            Self::MonotonicCountersAndWatermarks => "monotonic_counters_and_watermarks",
        }
    }

    /// Complete set of primitives required for full read-write replicated operation.
    pub const ALL_REQUIRED_FOR_RW: [Self; 7] = [
        Self::AtomicMultiRecordPublication,
        Self::ServerSidePublicationFencing,
        Self::ServerSideMaintenanceFencing,
        Self::MonotonicPerVolumeVersion,
        Self::LeaseTtlWithFencingTokens,
        Self::CrossClientFileLocks,
        Self::MonotonicCountersAndWatermarks,
    ];
}

impl std::fmt::Display for SharedBackendPrimitive {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Static profile describing the primitives provided by one shared metadata adapter.
///
/// This does **not** replace [`crate::compat::ClientCapabilities`] or
/// [`crate::volume_protocol::VolumeProtocol`]. Protocol capabilities decide
/// whether a StudioFS binary may read, write, or maintain a volume; this
/// profile decides whether the underlying backend adapter can safely uphold a
/// port's atomicity, fencing, or coordination contract.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharedBackendProfile {
    /// Stable adapter identifier (for example `"postgres"` or `"redis"`).
    backend_name: &'static str,
    /// Set of primitives implemented by this adapter.
    primitives: BTreeSet<SharedBackendPrimitive>,
}

impl SharedBackendProfile {
    /// Builds a backend profile from an adapter name and supported primitives.
    #[must_use]
    pub fn new(
        backend_name: &'static str,
        primitives: impl IntoIterator<Item = SharedBackendPrimitive>,
    ) -> Self {
        Self {
            backend_name,
            primitives: primitives.into_iter().collect(),
        }
    }

    /// Profile for the baseline PostgreSQL adapter, which supports every primitive.
    #[must_use]
    pub fn postgres_baseline() -> Self {
        let mut primitives: BTreeSet<SharedBackendPrimitive> =
            SharedBackendPrimitive::ALL_REQUIRED_FOR_RW
                .into_iter()
                .collect();
        primitives.insert(SharedBackendPrimitive::ChangeNotification);
        Self {
            backend_name: "postgres",
            primitives,
        }
    }

    /// Returns this profile without `primitive`, for adapters that lack one optional primitive.
    #[must_use]
    pub fn without(mut self, primitive: SharedBackendPrimitive) -> Self {
        self.primitives.remove(&primitive);
        self
    }

    /// Profile for the Redis OSS (>= 8.0.3) / Valkey (>= 8.1.3) adapter under
    /// ADR 0020 (`studiofs_meta_v1` Lua functions + `WAITAOF 1 0`).
    #[must_use]
    pub fn redis_v1() -> Self {
        let mut primitives: BTreeSet<SharedBackendPrimitive> =
            SharedBackendPrimitive::ALL_REQUIRED_FOR_RW
                .into_iter()
                .collect();
        primitives.insert(SharedBackendPrimitive::ChangeNotification);
        Self {
            backend_name: "redis",
            primitives,
        }
    }

    /// Returns the adapter's static name.
    #[must_use]
    pub const fn backend_name(&self) -> &'static str {
        self.backend_name
    }

    /// Returns `true` if the adapter provides `primitive`.
    #[must_use]
    pub fn supports(&self, primitive: SharedBackendPrimitive) -> bool {
        self.primitives.contains(&primitive)
    }

    /// Fails closed with [`SharedMetadataError::UnsupportedCapability`] if
    /// `primitive` is not provided by this backend.
    pub fn require(
        &self,
        primitive: SharedBackendPrimitive,
        operation: &'static str,
    ) -> SharedMetadataResult<()> {
        if self.supports(primitive) {
            Ok(())
        } else {
            Err(SharedMetadataError::UnsupportedCapability {
                primitive,
                operation,
            })
        }
    }

    /// Fails closed on the first missing primitive in `primitives`.
    pub fn require_all(
        &self,
        primitives: &[SharedBackendPrimitive],
        operation: &'static str,
    ) -> SharedMetadataResult<()> {
        for &primitive in primitives {
            self.require(primitive, operation)?;
        }
        Ok(())
    }
}
