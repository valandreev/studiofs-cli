//! Backend-neutral Snapshot v2, Janitor/GC, recoverable trash authority,
//! mutable volume settings, ACL projection, and volume identity/crypto
//! lifecycle policies (SFS-1038).
//!
//! Every submodule here is strictly free of PostgreSQL client drivers and SQL.
//! Backend adapters (PostgreSQL in `crate::pg_engine`, or future Redis/Kvrocks
//! adapters) own transport, schema, and atomic storage execution while
//! delegating all policy decisions to these modules.

/// Backend-neutral ACL projection delta extraction.
pub mod acl;
/// Backend-neutral volume identity and active encryption key policy.
pub mod crypto;
/// Backend-neutral Janitor/GC eligibility, deletion-fence pruning, watermark monotonicity, and sweep policies.
pub mod janitor_policy;
/// Backend-neutral Snapshot v2 catalog, job, cleanup/retention, policy scheduling, and remote backend contracts.
pub mod snapshot_policy;
/// Backend-neutral recoverable trash authority CAS, expiry revision, receipt removal, and load seeding policies.
pub mod trash_authority;
/// Backend-neutral mutable `VolumeSettings` CAS, `umeta` S3 settings patch, and admin backend contracts.
pub mod volume_settings;
