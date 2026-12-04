//! Backend-neutral synchronization diagnostic aliases.
//!
//! Existing IPC, CLI status, and architecture-vocabulary contracts pin the
//! serialized names and types of [`crate::engine::PgSyncLifecycle`],
//! [`crate::engine::PgSyncStatus`], [`crate::engine::PgSyncFailure`],
//! [`crate::engine::PgSyncDiagnostics`], [`crate::engine::PgSyncPageDiagnostics`], and
//! [`crate::engine::PgSyncWriteAuthorityReason`]. These aliases expose a
//! backend-neutral "shared sync" vocabulary for new replication and adapter
//! code without renaming or breaking any existing public or wire contract.

/// Backend-neutral alias for [`crate::engine::PgSyncLifecycle`].
pub type SharedSyncLifecycle = crate::engine::PgSyncLifecycle;

/// Backend-neutral alias for [`crate::engine::PgSyncStatus`].
pub type SharedSyncStatus = crate::engine::PgSyncStatus;

/// Backend-neutral alias for [`crate::engine::PgSyncFailure`].
pub type SharedSyncFailure = crate::engine::PgSyncFailure;

/// Backend-neutral alias for [`crate::engine::PgSyncDiagnostics`].
pub type SharedSyncDiagnostics = crate::engine::PgSyncDiagnostics;

/// Backend-neutral alias for [`crate::engine::PgSyncPageDiagnostics`].
pub type SharedSyncPageDiagnostics = crate::engine::PgSyncPageDiagnostics;

/// Backend-neutral alias for [`crate::engine::PgSyncWriteAuthorityReason`].
pub type SharedSyncWriteAuthorityReason = crate::engine::PgSyncWriteAuthorityReason;
