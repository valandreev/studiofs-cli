//! Backend-neutral Snapshot v2, Janitor/GC, recoverable trash authority,
//! mutable volume settings, ACL projection, and volume identity/crypto
//! lifecycle policies (SFS-1038).
//!
//! Every submodule here is strictly free of PostgreSQL client drivers and SQL.
//! The PostgreSQL adapter enforces payload watermark monotonicity, deletion-fence
//! and GC-queue pruning, snapshot pins and mount admission, retention expiry,
//! and cleanup blockers atomically in SQL. Future backends must provide
//! equivalent atomic guarantees under their port contracts.

/// Backend-neutral ACL projection delta extraction.
pub mod acl;
/// Backend-neutral volume identity and active encryption key policy.
pub mod crypto;
/// Backend-neutral Janitor/GC eligibility and sweep policies.
pub mod janitor_policy;
/// Backend-neutral Snapshot v2 catalog, job, policy scheduling, and remote backend contracts.
pub mod snapshot_policy;
/// Backend-neutral recoverable trash authority CAS, expiry revision, receipt removal, and load seeding policies.
pub mod trash_authority;
/// Backend-neutral mutable `VolumeSettings` CAS, `umeta` S3 settings patch, and admin backend contracts.
pub mod volume_settings;
