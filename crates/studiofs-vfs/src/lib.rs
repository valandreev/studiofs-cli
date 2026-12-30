#![forbid(unsafe_code)]
//! StudioFS VFS Layer
//!
//! Platform-agnostic virtual filesystem operations. Bridges metadata, data, and cache layers.

/// Access control and permission checks shared by VFS entry points.
pub mod access;
pub mod aimd;
/// Bridge integration utilities for error normalization and VFS boundary conversions.
pub mod bridge;
pub mod coherence;
pub mod contract_harness;
pub mod fetch;
pub mod find;
/// File incarnation and upload state tracking for durable VFS metadata.
pub mod incarnation;
mod landing_zone;
pub mod lock_order;
mod ordered_mutex;
/// Quality-of-service policies and controller plumbing for write-path behavior.
pub mod qos;
pub mod readahead;
mod runtime;
pub mod scratch_rules;
pub mod snapshot_mount;
mod snapshot_worker;
pub mod upload;
pub mod utils;
pub mod vfs;

pub use aimd::{AimdConfig, AimdController};
pub use bridge::{BridgeAttrTimes, BridgeVfsErrorKind, classify_vfs_error, normalize_attr_times};
pub use coherence::{
    CoherenceCachePolicy, CoherenceHealthBudget, CoherenceHealthReason, CoherenceHealthSnapshot,
    CoherenceHealthState, InvalidationAcceptance,
};
pub use fetch::FetchScheduler;
pub use incarnation::{
    CommittedIncarnation, InodeIncarnationState, PendingIncarnation, VfsUploadState,
};
pub use lock_order::{LockOrderGuard, LockTier, debug_lock_stack, is_validation_enabled};
pub use ordered_mutex::OrderedMutex;
pub use qos::QosController;
pub use readahead::{DirAccessTracker, ReadAheadTracker};
pub use runtime::{
    AclMeta, JanitorMeta, ReadPathMeta, UploadMeta, VfsCommitMeta, VfsMeta, into_vfs_meta,
};
pub use snapshot_mount::{
    SnapshotArtifactCacheKey, SnapshotMount, SnapshotMountConfig, SnapshotMountError,
    SnapshotMountSession,
};
pub use snapshot_worker::SystemSnapshotClock;
pub use snapshot_worker::{
    DataStoreSnapshotArtifactStore, DataStoreSnapshotPayloadReader, SnapshotWorker,
    SnapshotWorkerConfig,
};
pub use studiofs_meta::types::{SetattrArgs, TimeSpec};
pub use upload::UploadScheduler;
pub use utils::parse_size_bytes;
pub use vfs::{
    AttributeObservation, CacheGranularity, DirEntryWithAttr, DirectoryEnumerationObservation,
    KernelInvalidator, LocalSyncPolicy, LockKind, LogicalQuotaStatus, NamespaceParent,
    NamespacePathStyle, NamespaceResolver, NativeTrashProfile, OpenFile, OpenFlags, PathByteCounts,
    PathSyncDetail, PathSyncState, PathSyncStatus, RUNTIME_STATS_FILE_INO, RUNTIME_STATS_FILE_NAME,
    RUNTIME_STATS_FILE_NAME_STR, RUNTIME_STATS_FILE_REPORTED_SIZE, RUNTIME_STATS_SCHEMA_VERSION,
    RUNTIME_STATS_SECTIONS, ReadAheadOwner, RuntimeLatencyBucket, RuntimeLatencyHistogram,
    RuntimeScalarMetric, RuntimeStatsParseError, RuntimeStatsSection, RuntimeStatsSnapshot,
    ScratchCleanOutcome, ScratchConflictSummary, ScratchListEntry, ScratchOrphanSummary,
    ScratchPromoteOverLimitEntry, ScratchPromotePathOutcome, ScratchRestoreOutcome,
    ScratchRuleFileWarning, StatFs, StudioVfs, VFS_RUNTIME_EVENT_CAPACITY,
    VfsAttrReadCacheSnapshot, VfsCachePipelineMaterializeStats, VfsCachePipelineStats,
    VfsCacheScrubCorruption, VfsCacheScrubProgress, VfsCacheScrubSnapshot, VfsCacheStateSnapshot,
    VfsConfig, VfsConfigRaw, VfsConfigValidated, VfsError, VfsFetchStats,
    VfsForegroundReadProtectionStats, VfsFuseAsyncReadSnapshot, VfsFuseAsyncWriteSnapshot,
    VfsFuseConnectionSnapshot, VfsFuseInvalidationSnapshot, VfsIngressLane, VfsIngressPressure,
    VfsIngressStats, VfsLatencyHistogramSnapshot, VfsLinuxFuseOpenCacheStats, VfsLocalCacheBytes,
    VfsMacFuseOpenCacheDecision, VfsMacFuseOpenCacheStats, VfsMacFuseOpenMemoryDirectIo,
    VfsNamespaceCacheSnapshot, VfsPortableAllocatorStats, VfsResult, VfsRuntimeEvent,
    VfsScratchAutoPromoteSnapshot, VfsScratchStatusSnapshot, VfsSyncSafetyReason,
    VfsSyncSafetySnapshot, VfsSyncSafetyState, VfsSynchronizationStateSnapshot,
    VfsTransitMemorySnapshot, VfsUploadStats, VfsWritePathBackpressureStats,
    VfsWritePathBurstStats, VfsWritePathDirtyPressureStats, VfsWritePathDrainLagStats,
    VfsWritePathEagerFlushStats, VfsWritePathLandingZoneStats, VfsWritePathLatencyQuantilesMs,
    VfsWritePathLatencyQuantilesSaturated, VfsWritePathLocalCacheIoStats,
    VfsWritePathObservabilitySnapshot, VfsWritePathStageLatencyStats, VfsWritePathSyncDataStats,
    VfsWritePathTuningStats, VfsWritePathWinfspCallbackStats,
    VfsWritePathWinfspForegroundFlushStats, VfsZeroIoCacheBytesSnapshot, VfsZeroIoDrilldownEntry,
    VfsZeroIoHealthSignal, VfsZeroIoRuntimeSnapshot, VfsZeroIoShutdownSnapshot,
    VfsZeroIoStartupReplaySnapshot, VolumeCapacity, clean_scratch_offline,
    find_over_limit_scratch_directories, inspect_scratch_status,
    is_hidden_platform_root_metadata_name, list_scratch_entries_offline,
    list_scratch_orphans_offline, promote_scratch_path_offline, read_runtime_stats_buffer,
    restore_scratch_orphan_offline, scratch_promote_entry_limit_from_env,
};
pub use vfs::{
    BarrierError, BarrierOutcome, BarrierProgress, BarrierToken, DEFAULT_SUBTREE_NODE_BUDGET,
    SubtreeEntry, SubtreeStatus, WalkEntry, WalkOptions, WalkSummary,
};
pub use vfs::{
    ExternalAttachment, ExternalCredential, ExternalError, ExternalHealth, ProjectedChange,
    ProjectedInvalidation,
};
