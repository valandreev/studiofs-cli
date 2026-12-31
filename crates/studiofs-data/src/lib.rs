#![forbid(unsafe_code)]
//! StudioFS Data Layer
//!
//! Handles reading/writing StudioFS payload objects to S3-compatible storage via OpenDAL.
//! Logical payloads are stored as fixed-size cloud fragments where needed.

pub mod compression;
pub mod crypto;
pub mod envelope;
pub mod http;
/// OpenDAL-backed object listing and mutation used by the standalone janitor.
pub mod janitor;
pub mod object;
mod observations;
pub mod payload_throttle;
pub mod snapshot_key;
pub mod store;

pub use store::{
    DataStore, DataStoreConfig, DataStoreCryptoConfig, IoProfile, S3CredentialHolder,
    VOLUME_MARKER_FILENAME, VolumeMarker, VolumeMarkerBackend, VolumeMarkerClaim,
    canonical_data_prefix, normalize_s3_endpoint_transport, validate_s3_endpoint_transport,
};
/// Verified headless backup reads.
pub mod backup_source;

/// Dedicated local directory mirror.
#[cfg(any(windows, target_os = "linux", target_os = "macos"))]
pub mod backup_target;
