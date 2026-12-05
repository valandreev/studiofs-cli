//! Backend-neutral distributed lock leases, notification lifecycle, and
//! background worker management (SFS-1037).
//!
//! This module contains the transport-agnostic coordination primitives shared
//! across metadata backends:
//!
//! - [`leases`]: canonical lease inventory across all seven shared-metadata
//!   lease families and pure single-flight fenced lease evaluation (used by
//!   [`crate::shared_metadata::SharedJanitorLockPort`] and future non-SQL
//!   maintenance leases).
//! - [`file_locks`]: pure shared/exclusive per-inode file-lock lease policy
//!   (compatibility, upgrade/downgrade, ownership, expiry, monotonic
//!   generation, and fencing), local known-lease cache, held-lease renewal
//!   tracker, and async coordinator helpers over
//!   [`crate::shared_metadata::SharedFileLockPort`].
//! - [`notifications`]: notification-as-hint subscription drivers with
//!   exponential reconnect backoff, mandatory post-connect and reconnect
//!   safety refreshes, and fallback-poll reconciliation for metadata
//!   invalidation (`VolumeSettings`, namespace/attr events, and S3 credential
//!   convergence) and cross-client file-lock caches.
//! - [`workers`]: owned background worker thread lifecycle (idempotent start,
//!   cooperative cancellation, bounded shutdown join, and drop reaping).
//!
//! This module has no database driver, SQL, or backend transport dependency.

/// Pure per-inode file-lock lease policy, local cache, renewal tracker, and port coordinator.
pub mod file_locks;
/// Shared lease inventory and pure single-flight fenced lease policy (including janitor lock).
pub mod leases;
/// Notification-as-hint subscription loops, reconnect backoff, and safety-refresh drivers.
pub(crate) mod notifications;
/// Backend-neutral owned background worker lifecycle registry.
pub(crate) mod workers;
