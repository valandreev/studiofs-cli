//! Metadata index for the current `v3` local cache backend, backed by redb.
//!
//! The index is the source of truth for payload-object lifecycle state, replay
//! ordering, and space accounting. Accounting counters are updated atomically
//! with row mutations so budget checks never require payload scans.

use std::array;
use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use lru::LruCache;
use parking_lot::Mutex;
use redb::{
    Database, DatabaseError, Error as RedbError, ReadOnlyDatabase, ReadTransaction,
    ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition,
};

use crate::local::{LocalPayloadLifecycleState, LocalPayloadOrigin, LocalPayloadUploadState};

/// Oldest index format still opened; it is migrated in place.
pub const LEGACY_INDEX_FORMAT_VERSION: u64 = 1;
/// Index format this binary writes.
pub const INDEX_FORMAT_VERSION: u64 = 2;
const LEGACY_ENTRY_ENCODING_VERSION: u8 = 1;
const ENTRY_ENCODING_VERSION_V2: u8 = 2;
const ENTRY_ENCODING_VERSION: u8 = 3;
const NO_DIRTY_ORDER: u64 = u64::MAX;
const NO_ACCESS_ORDER: u64 = u64::MAX;
// allocate_sequence checks the increment before returning, so MAX is never a link.
const EVICTION_READY: u64 = NO_ACCESS_ORDER;

const PAYLOAD_OBJECTS_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("payload_objects");
const DIRTY_ORDER_TABLE: TableDefinition<u64, u64> = TableDefinition::new("dirty_order");
const EVICTION_ORDER_TABLE: TableDefinition<u64, u64> = TableDefinition::new("eviction_order");
const ACCESS_ORDER_TABLE: TableDefinition<u64, u64> = TableDefinition::new("access_order");
const COUNTERS_TABLE: TableDefinition<&str, u64> = TableDefinition::new("counters");

const COUNTER_INDEX_FORMAT: &str = "index_format_version";
const COUNTER_SCRATCH_BYTES: &str = "scratch_bytes";
const COUNTER_SCRATCH_EXCLUDED_FROM_ACCESS_ORDER: &str = "scratch_excluded_from_access_order";
const COUNTER_CURRENT_BYTES: &str = "current_bytes";
const COUNTER_DIRTY_BYTES: &str = "dirty_bytes";
const COUNTER_EVICTABLE_BYTES: &str = "evictable_bytes";
const COUNTER_NEXT_DIRTY_SEQ: &str = "next_dirty_seq";
const COUNTER_NEXT_ACCESS_SEQ: &str = "next_access_seq";
const SCRUB_LAST_OBJECT: &str = "scrub_last_object_id";
const SCRUB_STARTED: &str = "scrub_pass_started_ms";
const SCRUB_LAST_COMPLETED: &str = "scrub_last_completed_ms";
const SCRUB_COMPLETED: &str = "scrub_pass_completed_ms";

/// Progress of the local payload scrub, stored independently of cache accounting.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ScrubCursor {
    /// Last visited object ID, or `None` when there is no saved scan position.
    pub last_object_id: Option<u64>,
    /// Start of the most recent pass in Unix milliseconds, or zero before the first pass.
    pub started_ms: u64,
    /// Completion of the most recent pass in Unix milliseconds, or zero until it completes.
    pub completed_ms: u64,
    /// Most recent completion, retained when a new pass clears `completed_ms`.
    pub last_completed_ms: u64,
}

const LIST_PAGE_SIZE: usize = 4_096;
#[cfg(not(test))]
const TOUCH_ACCESS_LRU_CAPACITY: usize = 200_000;
#[cfg(test)]
const TOUCH_ACCESS_LRU_CAPACITY: usize = 128;
const TOUCH_ACCESS_LRU_SHARDS: usize = 16;

const ENTRY_OFFSET_VERSION: usize = 0;
const ENTRY_OFFSET_LIFECYCLE: usize = 1;
const ENTRY_OFFSET_EVICTABLE: usize = 2;
const ENTRY_OFFSET_ORIGIN: usize = 3;
const ENTRY_OFFSET_UPLOAD_STATE: usize = 4;
const ENTRY_OFFSET_HAS_XXH64: usize = 5;
const ENTRY_OFFSET_PAYLOAD_LEN: usize = 8;
const ENTRY_OFFSET_DIRTY_ORDER: usize = 16;
const ENTRY_OFFSET_ACCESS_ORDER: usize = 24;
const ENTRY_OFFSET_LAST_ACCESS_UNIX_MILLIS: usize = 32;
const ENTRY_OFFSET_PAYLOAD_KEY_LEN: usize = 40;
const ENTRY_HEADER_LEN_V2: usize = 44;
const ENTRY_HEADER_LEN: usize = ENTRY_HEADER_LEN_V2 + 8;
const LEGACY_ENTRY_OFFSET_LIFECYCLE: usize = 1;
const LEGACY_ENTRY_OFFSET_EVICTABLE: usize = 2;
const LEGACY_ENTRY_OFFSET_PAYLOAD_LEN: usize = 4;
const LEGACY_ENTRY_OFFSET_DIRTY_ORDER: usize = 12;
const LEGACY_ENTRY_OFFSET_ACCESS_ORDER: usize = 20;
const LEGACY_ENTRY_OFFSET_PAYLOAD_KEY_LEN: usize = 28;
const LEGACY_ENTRY_HEADER_LEN: usize = 32;

#[derive(Debug, thiserror::Error)]
/// Errors returned by [`CacheIndex`] operations.
pub enum CacheIndexError {
    /// I/O error while creating/opening or writing the index file.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// Error reported by the underlying `redb` storage engine.
    #[error("index storage error: {0}")]
    Storage(#[source] RedbError),
    /// The payload index is held open by another handle.
    #[error(
        "cache index is already open; unmount the volume or close the process using this cache"
    )]
    DatabaseBusy,
    /// Another redb lock protocol is active on this index.
    #[error(
        "cache index locking protocol mismatch; stop the other process before reopening this cache"
    )]
    LockProtocolMismatch,
    /// Read-only inspection cannot recover an interrupted writer.
    #[error("cache index requires repair; start the volume normally to recover the stopped cache")]
    RepairRequired,
    /// The on-disk index contents are internally inconsistent or malformed.
    #[error("index corruption: {0}")]
    Corruption(String),
    /// The on-disk index format is not supported by this binary.
    #[error("unsupported cache index format: expected {expected}, found {found}")]
    UnsupportedFormat {
        /// The index format version this binary requires.
        expected: u64,
        /// The index format version stored in the on-disk index.
        found: u64,
    },
}

impl CacheIndexError {
    pub(crate) fn is_database_busy(&self) -> bool {
        matches!(self, Self::DatabaseBusy)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
/// Snapshot of the index accounting counters.
pub struct CacheIndexStats {
    /// Total bytes currently tracked in the index.
    pub current_bytes: u64,
    /// Bytes owned by local-only scratch, outside the cache budget.
    pub scratch_bytes: u64,
    /// Bytes currently considered dirty (pending upload / not evictable).
    pub dirty_bytes: u64,
    /// Bytes that are eligible for eviction (uploaded + evictable).
    pub evictable_bytes: u64,
}

impl CacheIndexStats {
    pub(super) fn budgeted_bytes(self) -> u64 {
        self.current_bytes.saturating_sub(self.scratch_bytes)
    }
}

#[derive(Clone, PartialEq, Eq)]
/// Public view of a payload-index row for a single object id.
pub struct CacheIndexEntry {
    /// Verified XXH64 of the exact cached payload bytes, when available.
    pub xxh64: Option<u64>,
    /// The unique object id for the payload object.
    pub object_id: u64,
    /// Opaque payload key (storage key / content key bytes).
    pub payload_key: Vec<u8>,
    /// Payload length in bytes.
    pub payload_len: u64,
    /// Current local lifecycle state for the object.
    pub lifecycle: LocalPayloadLifecycleState,
    /// Origin classification for the payload (local vs downloaded).
    pub origin: LocalPayloadOrigin,
    /// Upload state for the payload (pending/uploading/none).
    pub upload_state: LocalPayloadUploadState,
    /// Last access timestamp in Unix milliseconds.
    pub last_access_unix_millis: u64,
    /// Whether this object is currently eligible for eviction.
    pub evictable: bool,
    /// Dirty-order sequence number if the object is dirty-like.
    pub dirty_order: Option<u64>,
    /// Access-order sequence number used for deterministic eviction ordering.
    pub access_order: u64,
}

#[derive(Clone, PartialEq, Eq)]
/// Input for inserting or updating a payload-index row.
pub struct CacheIndexUpsert {
    /// The unique object id for the payload object.
    pub object_id: u64,
    /// Opaque payload key (storage key / content key bytes).
    pub payload_key: Vec<u8>,
    /// Payload length in bytes.
    pub payload_len: u64,
    /// Desired lifecycle state for the row.
    pub lifecycle: LocalPayloadLifecycleState,
    /// Desired origin classification for the row.
    pub origin: LocalPayloadOrigin,
    /// Desired upload state for the row.
    pub upload_state: LocalPayloadUploadState,
    /// Whether the row should be marked evictable (subject to normalization).
    pub evictable: bool,
}

#[derive(Clone, PartialEq, Eq)]
/// Entry returned by dirty/uploading replay enumeration.
pub struct DirtyReplayEntry {
    /// The unique object id for the payload object.
    pub object_id: u64,
    /// Opaque payload key (storage key / content key bytes).
    pub payload_key: Vec<u8>,
    /// Payload length in bytes.
    pub payload_len: u64,
    /// Current local lifecycle state for the object.
    pub lifecycle: LocalPayloadLifecycleState,
    /// Origin classification for the payload (local vs downloaded).
    pub origin: LocalPayloadOrigin,
    /// Upload state for the payload (pending/uploading/none).
    pub upload_state: LocalPayloadUploadState,
    /// Dirty-order sequence number for deterministic replay ordering.
    pub dirty_order: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
/// Single eviction candidate row, ordered by access sequence.
pub struct EvictionCandidateEntry {
    /// Origin observed in the scan transaction, revalidated before eviction.
    pub origin: LocalPayloadOrigin,
    /// The unique object id for the payload object.
    pub object_id: u64,
    /// Payload length in bytes.
    pub payload_len: u64,
    /// Access-order sequence number used for ordering eviction candidates.
    pub access_order: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
/// A page of eviction candidates along with scan statistics.
pub struct EvictionCandidatePage {
    /// Eviction-candidate entries returned for this page.
    pub entries: Vec<EvictionCandidateEntry>,
    /// Total rows scanned from the access-order table while building the page.
    pub scanned_rows: u64,
    /// Rows skipped because they were not uploaded+evictable at scan time.
    pub skipped_non_evictable: u64,
    /// Access-order sequence of the last scanned row, including skipped rows.
    pub next_cursor: Option<u64>,
}

#[derive(Debug)]
/// Persistent on-disk index for local cache payload objects.
pub struct CacheIndex {
    db_path: PathBuf,
    db: Arc<Database>,
    last_touch_access_shards: [Mutex<LruCache<u64, Instant>>; TOUCH_ACCESS_LRU_SHARDS],
    #[cfg(test)]
    fail_next_write: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    fail_next_read: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    pub(crate) lookup_read_transactions: std::sync::atomic::AtomicU64,
}

fn normalized_lifecycle(update: &CacheIndexUpsert) -> LocalPayloadLifecycleState {
    if update.origin == LocalPayloadOrigin::Scratch {
        LocalPayloadLifecycleState::Uploaded
    } else if update.upload_state == LocalPayloadUploadState::Uploading {
        LocalPayloadLifecycleState::Uploading
    } else if update.upload_state == LocalPayloadUploadState::Pending {
        LocalPayloadLifecycleState::Dirty
    } else if update.origin == LocalPayloadOrigin::Downloaded {
        LocalPayloadLifecycleState::Uploaded
    } else {
        update.lifecycle
    }
}

fn normalize_upsert(mut update: CacheIndexUpsert) -> CacheIndexUpsert {
    if is_dirty_like(update.lifecycle) || update.origin == LocalPayloadOrigin::Scratch {
        update.evictable = false;
    }
    update.lifecycle = normalized_lifecycle(&update);
    if update.origin == LocalPayloadOrigin::Scratch {
        update.upload_state = LocalPayloadUploadState::None;
    }
    update
}

/// Object identities from a stopped index. Retain the shared lock while the
/// caller compares the snapshot with files on disk.
pub struct InspectedObjects {
    _db: ReadOnlyDatabase,
    /// All payload object IDs, including scratch.
    pub all: HashSet<u64>,
    /// Only objects recorded with scratch origin.
    pub scratch: HashSet<u64>,
}

impl CacheIndex {
    /// Inspect existing rows without opening a writer, recovering or migrating.
    /// Returns None if the caller's deadline interrupts the scan.
    pub fn inspect_objects(
        path: &Path,
        deadline: Option<Instant>,
    ) -> Result<Option<InspectedObjects>, CacheIndexError> {
        let db = ReadOnlyDatabase::open(path).map_err(storage_error)?;
        let txn = db.begin_read().map_err(storage_error)?;
        Self::check_format(&txn)?;
        let counters = txn.open_table(COUNTERS_TABLE).map_err(storage_error)?;
        required_counter(&counters, COUNTER_INDEX_FORMAT)?;
        Self::stats_from(&txn)?;
        Self::dirty_object_count_from(&txn)?;
        let payloads = txn
            .open_table(PAYLOAD_OBJECTS_TABLE)
            .map_err(storage_error)?;
        let mut all = HashSet::new();
        let mut scratch = HashSet::new();
        for pair in payloads.iter().map_err(storage_error)? {
            if deadline.is_some_and(|end| Instant::now() >= end) {
                return Ok(None);
            }
            let (key, value) = pair.map_err(storage_error)?;
            let id = key.value();
            if decode_entry(value.value(), id)?.origin == LocalPayloadOrigin::Scratch {
                scratch.insert(id);
            }
            all.insert(id);
        }
        Ok(Some(InspectedObjects {
            _db: db,
            all,
            scratch,
        }))
    }

    /// Open (or create) a cache index database at `path`.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, CacheIndexError> {
        Self::open_checked(path.as_ref(), true)
    }

    /// Upgrade a stopped, existing index in place without creating a cache.
    pub fn upgrade_existing(path: impl AsRef<Path>) -> Result<(), CacheIndexError> {
        Self::open_checked(path.as_ref(), false)?;
        Ok(())
    }

    fn open_checked(path: &Path, create: bool) -> Result<Self, CacheIndexError> {
        let db = match ReadOnlyDatabase::open(path) {
            Ok(readonly) => {
                Self::check_format(&readonly.begin_read().map_err(storage_error)?)?;
                drop(readonly);
                Database::open(path)
            }
            Err(DatabaseError::RepairAborted) => Database::open(path),
            Err(DatabaseError::Storage(redb::StorageError::Io(error)))
                if error.kind() == std::io::ErrorKind::NotFound && create =>
            {
                if let Some(parent) = path.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                Database::create(path)
            }
            // An interrupted create can leave a zero-byte file. redb samples the
            // length under its exclusive lock, so create() only initializes it
            // while it is still empty.
            Err(DatabaseError::Storage(redb::StorageError::Io(error)))
                if error.kind() == std::io::ErrorKind::InvalidData
                    && create
                    && is_zero_byte_file(path) =>
            {
                Database::create(path)
            }
            Err(error) => return Err(storage_error(error)),
        }
        .map_err(storage_error)?;
        Self::open_database(path.to_path_buf(), db)
    }

    /// Check a stopped index before creating a writable volume marker. Leave new
    /// and interrupted empty caches for normal initialization. An unclean redb
    /// file needs its normal exclusive recovery before the revision can be read.
    pub fn check_mount_format(path: &Path) -> Result<(), CacheIndexError> {
        if !path.try_exists()? || is_zero_byte_file(path) {
            return Ok(());
        }
        match ReadOnlyDatabase::open(path) {
            Ok(db) => Self::check_format(&db.begin_read().map_err(storage_error)?),
            Err(DatabaseError::RepairAborted) => {
                let db = Database::open(path).map_err(storage_error)?;
                Self::check_format(&db.begin_read().map_err(storage_error)?)
            }
            Err(error) => Err(storage_error(error)),
        }
    }

    fn check_format(txn: &ReadTransaction) -> Result<(), CacheIndexError> {
        let counters = match txn.open_table(COUNTERS_TABLE) {
            Ok(counters) => counters,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(()),
            Err(error) => return Err(storage_error(error)),
        };
        if let Some(revision) = counters.get(COUNTER_INDEX_FORMAT).map_err(storage_error)? {
            let found = revision.value();
            if !matches!(found, LEGACY_INDEX_FORMAT_VERSION | INDEX_FORMAT_VERSION) {
                return Err(CacheIndexError::UnsupportedFormat {
                    expected: INDEX_FORMAT_VERSION,
                    found,
                });
            }
        }
        Ok(())
    }

    /// Read usage counters and the pending-upload count from an existing stopped index.
    pub fn read_status(
        path: impl AsRef<Path>,
    ) -> Result<(CacheIndexStats, usize), CacheIndexError> {
        let db = ReadOnlyDatabase::open(path).map_err(storage_error)?;
        let txn = db.begin_read().map_err(storage_error)?;
        Self::check_format(&txn)?;
        Ok((
            Self::stats_from(&txn)?,
            Self::dirty_object_count_from(&txn)?,
        ))
    }

    fn open_database(path: PathBuf, db: Database) -> Result<Self, CacheIndexError> {
        let index = Self {
            db_path: path,
            db: Arc::new(db),
            last_touch_access_shards: array::from_fn(|_| {
                Mutex::new(LruCache::new(touch_access_lru_cap()))
            }),
            #[cfg(test)]
            fail_next_write: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            fail_next_read: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            lookup_read_transactions: std::sync::atomic::AtomicU64::new(0),
        };
        index.initialize_schema()?;
        Ok(index)
    }

    /// Return the filesystem path backing this index.
    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    /// Read current accounting counters from the index.
    pub fn stats(&self) -> Result<CacheIndexStats, CacheIndexError> {
        #[cfg(test)]
        if self
            .fail_next_read
            .swap(false, std::sync::atomic::Ordering::Relaxed)
        {
            return Err(CacheIndexError::Storage(RedbError::DatabaseClosed));
        }
        let txn = self.db.begin_read().map_err(storage_error)?;
        Self::stats_from(&txn)
    }

    fn stats_from(txn: &ReadTransaction) -> Result<CacheIndexStats, CacheIndexError> {
        let counters = txn.open_table(COUNTERS_TABLE).map_err(storage_error)?;
        let format_version = counters
            .get(COUNTER_INDEX_FORMAT)
            .map_err(storage_error)?
            .map(|value| value.value());
        // Format-1 indexes predate scratch accounting and cannot contain scratch rows.
        let scratch_bytes = if format_version == Some(LEGACY_INDEX_FORMAT_VERSION) {
            counters
                .get(COUNTER_SCRATCH_BYTES)
                .map_err(storage_error)?
                .map(|value| value.value())
                .unwrap_or(0)
        } else {
            required_counter(&counters, COUNTER_SCRATCH_BYTES)?
        };
        Ok(CacheIndexStats {
            current_bytes: required_counter(&counters, COUNTER_CURRENT_BYTES)?,
            scratch_bytes,
            dirty_bytes: required_counter(&counters, COUNTER_DIRTY_BYTES)?,
            evictable_bytes: required_counter(&counters, COUNTER_EVICTABLE_BYTES)?,
        })
    }

    /// Return the number of objects currently present in dirty order.
    pub fn dirty_object_count(&self) -> Result<usize, CacheIndexError> {
        let txn = self.db.begin_read().map_err(storage_error)?;
        Self::dirty_object_count_from(&txn)
    }

    fn dirty_object_count_from(txn: &ReadTransaction) -> Result<usize, CacheIndexError> {
        let dirty_order = txn.open_table(DIRTY_ORDER_TABLE).map_err(storage_error)?;
        usize::try_from(dirty_order.len().map_err(storage_error)?).map_err(|_| {
            CacheIndexError::Corruption("dirty order length overflowed usize".to_string())
        })
    }

    /// Load the most recent committed scrub checkpoint.
    pub fn scrub_cursor(&self) -> Result<ScrubCursor, CacheIndexError> {
        let txn = self.db.begin_read().map_err(storage_error)?;
        let counters = txn.open_table(COUNTERS_TABLE).map_err(storage_error)?;
        let read = |key: &str| {
            counters
                .get(key)
                .map(|value| value.map(|v| v.value()))
                .map_err(storage_error)
        };
        let completed_ms = read(SCRUB_COMPLETED)?.unwrap_or_default();
        Ok(ScrubCursor {
            last_object_id: read(SCRUB_LAST_OBJECT)?,
            started_ms: read(SCRUB_STARTED)?.unwrap_or_default(),
            completed_ms,
            last_completed_ms: if completed_ms == 0 {
                read(SCRUB_LAST_COMPLETED)?.unwrap_or_default()
            } else {
                completed_ms
            },
        })
    }

    /// Save the cursor and pass timestamps in the same transaction.
    pub fn save_scrub_cursor(&self, cursor: ScrubCursor) -> Result<(), CacheIndexError> {
        let last_completed_ms = if cursor.completed_ms == 0 {
            cursor.last_completed_ms
        } else {
            cursor.completed_ms
        };
        let txn = self.db.begin_write().map_err(storage_error)?;
        {
            let mut counters = txn.open_table(COUNTERS_TABLE).map_err(storage_error)?;
            if let Some(id) = cursor.last_object_id {
                counters
                    .insert(SCRUB_LAST_OBJECT, id)
                    .map_err(storage_error)?;
            } else {
                counters.remove(SCRUB_LAST_OBJECT).map_err(storage_error)?;
            }
            counters
                .insert(SCRUB_STARTED, cursor.started_ms)
                .map_err(storage_error)?;
            counters
                .insert(SCRUB_COMPLETED, cursor.completed_ms)
                .map_err(storage_error)?;
            counters
                .insert(SCRUB_LAST_COMPLETED, last_completed_ms)
                .map_err(storage_error)?;
        }
        txn.commit().map_err(storage_error)
    }

    /// Take a bounded page in object id order, without touching access order.
    pub fn scrub_page(
        &self,
        after: Option<u64>,
        limit: usize,
    ) -> Result<Vec<CacheIndexEntry>, CacheIndexError> {
        use std::ops::Bound;
        let txn = self.db.begin_read().map_err(storage_error)?;
        let payloads = txn
            .open_table(PAYLOAD_OBJECTS_TABLE)
            .map_err(storage_error)?;
        let start = after.map_or(Bound::Unbounded, Bound::Excluded);
        payloads
            .range((start, Bound::Unbounded))
            .map_err(storage_error)?
            .take(limit)
            .map(|pair| {
                let (key, value) = pair.map_err(storage_error)?;
                let id = key.value();
                Ok(decode_entry(value.value(), id)?.into_public(id))
            })
            .collect()
    }

    /// Validate the row without allocating a copy of its variable-length key.
    pub(crate) fn contains(&self, object_id: u64) -> Result<bool, CacheIndexError> {
        #[cfg(test)]
        self.note_lookup_read_for_test()?;
        let txn = self.db.begin_read().map_err(storage_error)?;
        let payloads = txn
            .open_table(PAYLOAD_OBJECTS_TABLE)
            .map_err(storage_error)?;
        let Some(row) = payloads.get(object_id).map_err(storage_error)? else {
            return Ok(false);
        };
        decode_entry_fields(row.value(), object_id, false)?;
        Ok(true)
    }

    /// Look up a single object id and return its current index entry, if present.
    pub fn get_entry(&self, object_id: u64) -> Result<Option<CacheIndexEntry>, CacheIndexError> {
        #[cfg(test)]
        self.note_lookup_read_for_test()?;
        let txn = self.db.begin_read().map_err(storage_error)?;
        let payloads = txn
            .open_table(PAYLOAD_OBJECTS_TABLE)
            .map_err(storage_error)?;
        Ok(read_entry_from_payloads(&payloads, object_id)?
            .map(|entry| entry.into_public(object_id)))
    }

    /// Look up a batch of object ids using one read snapshot.
    pub(crate) fn get_entries(
        &self,
        object_ids: &[u64],
    ) -> Result<Vec<Option<CacheIndexEntry>>, CacheIndexError> {
        #[cfg(test)]
        self.note_lookup_read_for_test()?;
        let txn = self.db.begin_read().map_err(storage_error)?;
        let payloads = txn
            .open_table(PAYLOAD_OBJECTS_TABLE)
            .map_err(storage_error)?;
        object_ids
            .iter()
            .map(|&object_id| {
                Ok(read_entry_from_payloads(&payloads, object_id)?
                    .map(|entry| entry.into_public(object_id)))
            })
            .collect()
    }

    /// Checks a batch for any indexed object using one read snapshot.
    pub(crate) fn any_present(&self, object_ids: &[u64]) -> Result<bool, CacheIndexError> {
        #[cfg(test)]
        self.note_lookup_read_for_test()?;
        let txn = self.db.begin_read().map_err(storage_error)?;
        let payloads = txn
            .open_table(PAYLOAD_OBJECTS_TABLE)
            .map_err(storage_error)?;
        for &object_id in object_ids {
            if read_entry_from_payloads(&payloads, object_id)?.is_some() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Insert or update a single entry, updating accounting counters atomically.
    pub fn upsert(&self, update: CacheIndexUpsert) -> Result<(), CacheIndexError> {
        self.upsert_with_xxh64(update, None)
    }

    pub(crate) fn upsert_with_xxh64(
        &self,
        mut update: CacheIndexUpsert,
        xxh64: Option<u64>,
    ) -> Result<(), CacheIndexError> {
        #[cfg(test)]
        self.maybe_fail_write_for_test()?;
        update = normalize_upsert(update);

        let txn = self.db.begin_write().map_err(storage_error)?;
        {
            let mut payloads = txn
                .open_table(PAYLOAD_OBJECTS_TABLE)
                .map_err(storage_error)?;
            let mut dirty_order = txn.open_table(DIRTY_ORDER_TABLE).map_err(storage_error)?;
            let mut access_order = AccessOrders::open(&txn)?;
            let mut counters = txn.open_table(COUNTERS_TABLE).map_err(storage_error)?;

            let old = read_entry_write(&payloads, update.object_id)?;
            let mut new = StoredEntry {
                xxh64: xxh64.filter(|_| {
                    update.origin != LocalPayloadOrigin::Scratch
                        && update.lifecycle == LocalPayloadLifecycleState::Uploaded
                        && update.upload_state == LocalPayloadUploadState::None
                }),
                payload_key: update.payload_key,
                payload_len: update.payload_len,
                lifecycle: update.lifecycle,
                origin: update.origin,
                upload_state: update.upload_state,
                last_access_unix_millis: now_unix_millis(),
                evictable: update.evictable,
                dirty_order: None,
                access_order: initial_access_order(update.origin, &mut counters)?,
            };
            if is_dirty_like(new.lifecycle) {
                new.dirty_order = Some(allocate_sequence(&mut counters, COUNTER_NEXT_DIRTY_SEQ)?);
            }

            apply_entry_change(
                update.object_id,
                old.as_ref(),
                Some(&new),
                &mut payloads,
                &mut dirty_order,
                &mut access_order,
                &mut counters,
            )?;
        }

        txn.commit().map_err(storage_error)?;
        Ok(())
    }

    /// Insert or update many entries in a single transaction.
    pub fn upsert_many(&self, updates: &[CacheIndexUpsert]) -> Result<(), CacheIndexError> {
        if updates.is_empty() {
            return Ok(());
        }
        #[cfg(test)]
        self.maybe_fail_write_for_test()?;

        let txn = self.db.begin_write().map_err(storage_error)?;
        {
            let mut payloads = txn
                .open_table(PAYLOAD_OBJECTS_TABLE)
                .map_err(storage_error)?;
            let mut dirty_order = txn.open_table(DIRTY_ORDER_TABLE).map_err(storage_error)?;
            let mut access_order = AccessOrders::open(&txn)?;
            let mut counters = txn.open_table(COUNTERS_TABLE).map_err(storage_error)?;

            let mut delta = AccountingDelta::default();
            let mut access = reserve_sequences(
                &mut counters,
                COUNTER_NEXT_ACCESS_SEQ,
                updates
                    .iter()
                    .filter(|u| u.origin != LocalPayloadOrigin::Scratch)
                    .count(),
            )?;
            let mut dirty = reserve_sequences(
                &mut counters,
                COUNTER_NEXT_DIRTY_SEQ,
                updates
                    .iter()
                    .filter(|u| is_dirty_like(normalized_lifecycle(u)))
                    .count(),
            )?;
            for update in updates.iter().cloned().map(normalize_upsert) {
                let old = read_entry_write(&payloads, update.object_id)?;
                let mut new = StoredEntry {
                    xxh64: None,
                    payload_key: update.payload_key,
                    payload_len: update.payload_len,
                    lifecycle: update.lifecycle,
                    origin: update.origin,
                    upload_state: update.upload_state,
                    last_access_unix_millis: now_unix_millis(),
                    evictable: update.evictable,
                    dirty_order: None,
                    access_order: if update.origin == LocalPayloadOrigin::Scratch {
                        NO_ACCESS_ORDER
                    } else {
                        access.next().ok_or_else(|| {
                            CacheIndexError::Corruption("access reservation exhausted".into())
                        })?
                    },
                };
                if is_dirty_like(new.lifecycle) {
                    new.dirty_order = Some(dirty.next().ok_or_else(|| {
                        CacheIndexError::Corruption("dirty reservation exhausted".into())
                    })?);
                }

                change_entry_rows(
                    update.object_id,
                    old.as_ref(),
                    Some(&new),
                    &mut payloads,
                    &mut dirty_order,
                    &mut access_order,
                    &mut delta,
                )?;
            }
            apply_accounting_delta_values(&mut counters, delta)?;
        }

        txn.commit().map_err(storage_error)?;
        Ok(())
    }

    /// Update the access order for a single object id.
    pub fn touch_access(&self, object_id: u64) -> Result<(), CacheIndexError> {
        self.touch_access_batch(&[object_id])
    }

    /// Batch access-order updates in a single transaction.
    pub fn touch_access_many(
        &self,
        object_ids: &[u64],
        min_interval: Duration,
    ) -> Result<usize, CacheIndexError> {
        self.touch_access_many_impl(object_ids, min_interval, false)
    }

    /// Variant for callers that already guarantee uniqueness.
    pub fn touch_access_many_unique(
        &self,
        object_ids: &[u64],
        min_interval: Duration,
    ) -> Result<usize, CacheIndexError> {
        self.touch_access_many_impl(object_ids, min_interval, true)
    }

    fn touch_access_many_impl(
        &self,
        object_ids: &[u64],
        min_interval: Duration,
        assume_unique: bool,
    ) -> Result<usize, CacheIndexError> {
        if object_ids.is_empty() {
            return Ok(0);
        }

        let now = Instant::now();
        let mut due = Vec::with_capacity(object_ids.len().min(256));
        if assume_unique {
            for object_id in object_ids {
                if self.mark_touch_due(*object_id, now, min_interval) {
                    due.push(*object_id);
                }
            }
        } else {
            let mut seen = HashSet::with_capacity(object_ids.len().min(256));
            for object_id in object_ids {
                if !seen.insert(*object_id) {
                    continue;
                }
                if self.mark_touch_due(*object_id, now, min_interval) {
                    due.push(*object_id);
                }
            }
        }

        if due.is_empty() {
            return Ok(0);
        }
        if let Err(error) = self.touch_access_batch(&due) {
            self.rollback_touch_due(&due);
            return Err(error);
        }
        Ok(due.len())
    }

    /// Touch the access order if `min_interval` has elapsed since the last touch.
    pub fn touch_access_if_stale(
        &self,
        object_id: u64,
        min_interval: Duration,
    ) -> Result<bool, CacheIndexError> {
        Ok(self.touch_access_many(&[object_id], min_interval)? == 1)
    }

    fn touch_access_batch(&self, object_ids: &[u64]) -> Result<(), CacheIndexError> {
        if object_ids.is_empty() {
            return Ok(());
        }

        let txn = self.db.begin_write().map_err(storage_error)?;
        {
            let mut payloads = txn
                .open_table(PAYLOAD_OBJECTS_TABLE)
                .map_err(storage_error)?;
            let mut dirty_order = txn.open_table(DIRTY_ORDER_TABLE).map_err(storage_error)?;
            let mut access_order = AccessOrders::open(&txn)?;
            let mut counters = txn.open_table(COUNTERS_TABLE).map_err(storage_error)?;

            for object_id in object_ids {
                let Some(old) = read_entry_write(&payloads, *object_id)? else {
                    continue;
                };
                if old.origin == LocalPayloadOrigin::Scratch {
                    continue;
                }
                let mut new = old.clone();
                new.access_order = allocate_sequence(&mut counters, COUNTER_NEXT_ACCESS_SEQ)?;
                new.last_access_unix_millis = now_unix_millis();

                apply_entry_change(
                    *object_id,
                    Some(&old),
                    Some(&new),
                    &mut payloads,
                    &mut dirty_order,
                    &mut access_order,
                    &mut counters,
                )?;
            }
        }

        txn.commit().map_err(storage_error)?;
        Ok(())
    }

    /// Transition a local-only scratch payload row to a tracked dirty object
    /// awaiting upload (used by offline `studiofs scratch promote`).
    ///
    /// Returns `Ok(true)` when a scratch row was transitioned, or `Ok(false)`
    /// when the object is absent or already non-scratch.
    pub fn mark_scratch_dirty(&self, object_id: u64) -> Result<bool, CacheIndexError> {
        self.maybe_fail_write_for_test()?;
        let txn = self.db.begin_write().map_err(storage_error)?;
        let transitioned = {
            let mut payloads = txn
                .open_table(PAYLOAD_OBJECTS_TABLE)
                .map_err(storage_error)?;
            let mut dirty_order = txn.open_table(DIRTY_ORDER_TABLE).map_err(storage_error)?;
            let mut access_order = AccessOrders::open(&txn)?;
            let mut counters = txn.open_table(COUNTERS_TABLE).map_err(storage_error)?;

            let Some(old) = read_entry_write(&payloads, object_id)? else {
                return Ok(false);
            };
            if old.origin != LocalPayloadOrigin::Scratch {
                return Ok(false);
            }

            let mut new = old.clone();
            new.origin = LocalPayloadOrigin::Local;
            new.access_order = allocate_sequence(&mut counters, COUNTER_NEXT_ACCESS_SEQ)?;
            new.lifecycle = LocalPayloadLifecycleState::Dirty;
            new.upload_state = LocalPayloadUploadState::Pending;
            new.evictable = false;
            if new.dirty_order.is_none() {
                new.dirty_order = Some(allocate_sequence(&mut counters, COUNTER_NEXT_DIRTY_SEQ)?);
            }

            apply_entry_change(
                object_id,
                Some(&old),
                Some(&new),
                &mut payloads,
                &mut dirty_order,
                &mut access_order,
                &mut counters,
            )?;
            true
        };

        txn.commit().map_err(storage_error)?;
        Ok(transitioned)
    }

    /// Return all indexed object IDs owned by the local-only scratch layer,
    /// in ascending object-id order.
    pub fn scratch_object_ids(&self) -> Result<Vec<u64>, CacheIndexError> {
        let txn = self.db.begin_read().map_err(storage_error)?;
        let payloads = txn
            .open_table(PAYLOAD_OBJECTS_TABLE)
            .map_err(storage_error)?;
        let mut ids = Vec::new();
        for pair in payloads.iter().map_err(storage_error)? {
            let (key, value) = pair.map_err(storage_error)?;
            let entry = decode_entry(value.value(), key.value())?;
            if entry.origin == LocalPayloadOrigin::Scratch {
                ids.push(key.value());
            }
        }
        Ok(ids)
    }

    /// Mark a dirty object as uploading.
    pub fn mark_uploading(&self, object_id: u64) -> Result<(), CacheIndexError> {
        self.mark_uploading_with_order(object_id).map(|_| ())
    }

    pub(crate) fn mark_uploading_with_order(
        &self,
        object_id: u64,
    ) -> Result<Option<u64>, CacheIndexError> {
        self.maybe_fail_write_for_test()?;
        let txn = self.db.begin_write().map_err(storage_error)?;
        let order = {
            let mut payloads = txn
                .open_table(PAYLOAD_OBJECTS_TABLE)
                .map_err(storage_error)?;
            let mut dirty_order = txn.open_table(DIRTY_ORDER_TABLE).map_err(storage_error)?;
            let mut access_order = AccessOrders::open(&txn)?;
            let mut counters = txn.open_table(COUNTERS_TABLE).map_err(storage_error)?;

            let Some(old) = read_entry_write(&payloads, object_id)? else {
                return Ok(None);
            };
            if old.lifecycle != LocalPayloadLifecycleState::Dirty
                && old.origin != LocalPayloadOrigin::Scratch
            {
                return Ok(if old.lifecycle == LocalPayloadLifecycleState::Uploading {
                    old.dirty_order
                } else {
                    None
                });
            }

            let mut new = old.clone();
            if new.origin == LocalPayloadOrigin::Scratch {
                new.origin = LocalPayloadOrigin::Local;
                new.access_order = allocate_sequence(&mut counters, COUNTER_NEXT_ACCESS_SEQ)?;
            }
            new.lifecycle = LocalPayloadLifecycleState::Uploading;
            new.upload_state = LocalPayloadUploadState::Uploading;
            new.evictable = false;
            if new.dirty_order.is_none() {
                new.dirty_order = Some(allocate_sequence(&mut counters, COUNTER_NEXT_DIRTY_SEQ)?);
            }

            apply_entry_change(
                object_id,
                Some(&old),
                Some(&new),
                &mut payloads,
                &mut dirty_order,
                &mut access_order,
                &mut counters,
            )?;
            new.dirty_order
        };

        txn.commit().map_err(storage_error)?;
        Ok(order)
    }

    /// Mark a previously uploading object as upload-failed / pending (dirty).
    pub fn mark_upload_failed(&self, object_id: u64) -> Result<(), CacheIndexError> {
        self.maybe_fail_write_for_test()?;
        let txn = self.db.begin_write().map_err(storage_error)?;
        {
            let mut payloads = txn
                .open_table(PAYLOAD_OBJECTS_TABLE)
                .map_err(storage_error)?;
            let mut dirty_order = txn.open_table(DIRTY_ORDER_TABLE).map_err(storage_error)?;
            let mut access_order = AccessOrders::open(&txn)?;
            let mut counters = txn.open_table(COUNTERS_TABLE).map_err(storage_error)?;

            let Some(old) = read_entry_write(&payloads, object_id)? else {
                return Ok(());
            };
            if old.lifecycle != LocalPayloadLifecycleState::Uploading {
                return Ok(());
            }

            let mut new = old.clone();
            new.lifecycle = LocalPayloadLifecycleState::Dirty;
            new.upload_state = LocalPayloadUploadState::Pending;
            new.evictable = false;
            new.dirty_order = Some(allocate_sequence(&mut counters, COUNTER_NEXT_DIRTY_SEQ)?);

            apply_entry_change(
                object_id,
                Some(&old),
                Some(&new),
                &mut payloads,
                &mut dirty_order,
                &mut access_order,
                &mut counters,
            )?;
        }

        txn.commit().map_err(storage_error)?;
        Ok(())
    }

    /// Mark an object as uploaded and eligible for eviction.
    pub fn mark_uploaded(&self, object_id: u64) -> Result<(), CacheIndexError> {
        self.mark_uploaded_with_xxh64(object_id, None)
    }

    pub(crate) fn mark_uploaded_with_xxh64(
        &self,
        object_id: u64,
        verified: Option<(u64, u64, u64)>,
    ) -> Result<(), CacheIndexError> {
        self.maybe_fail_write_for_test()?;
        let txn = self.db.begin_write().map_err(storage_error)?;
        {
            let mut payloads = txn
                .open_table(PAYLOAD_OBJECTS_TABLE)
                .map_err(storage_error)?;
            let mut dirty_order = txn.open_table(DIRTY_ORDER_TABLE).map_err(storage_error)?;
            let mut access_order = AccessOrders::open(&txn)?;
            let mut counters = txn.open_table(COUNTERS_TABLE).map_err(storage_error)?;

            let Some(old) = read_entry_write(&payloads, object_id)? else {
                return Ok(());
            };
            if old.origin == LocalPayloadOrigin::Scratch {
                return Ok(());
            }
            let mut new = old.clone();
            if let Some((dirty_order, payload_len, xxh64)) = verified
                && old.dirty_order == Some(dirty_order)
                && old.payload_len == payload_len
            {
                new.xxh64 = Some(xxh64);
            }
            new.lifecycle = LocalPayloadLifecycleState::Uploaded;
            new.upload_state = LocalPayloadUploadState::None;
            new.evictable = true;
            new.dirty_order = None;

            apply_entry_change(
                object_id,
                Some(&old),
                Some(&new),
                &mut payloads,
                &mut dirty_order,
                &mut access_order,
                &mut counters,
            )?;
        }

        txn.commit().map_err(storage_error)?;
        Ok(())
    }

    pub(crate) fn clear_checksums_before_put(
        &self,
        object_ids: &[u64],
    ) -> Result<(), CacheIndexError> {
        let with_checksum: Vec<_> = object_ids
            .iter()
            .zip(self.get_entries(object_ids)?)
            .filter_map(|(id, entry)| entry.and_then(|entry| entry.xxh64.map(|_| *id)))
            .collect();
        if with_checksum.is_empty() {
            return Ok(());
        }
        let txn = self.db.begin_write().map_err(storage_error)?;
        {
            let mut payloads = txn
                .open_table(PAYLOAD_OBJECTS_TABLE)
                .map_err(storage_error)?;
            for id in with_checksum {
                if let Some(mut entry) = read_entry_write(&payloads, id)? {
                    entry.xxh64 = None;
                    let encoded = encode_entry(&entry)?;
                    payloads
                        .insert(id, encoded.as_slice())
                        .map_err(storage_error)?;
                }
            }
        }
        txn.commit().map_err(storage_error)
    }

    /// Remove a single object id from the index.
    pub fn remove(&self, object_id: u64) -> Result<(), CacheIndexError> {
        self.maybe_fail_write_for_test()?;
        let txn = self.db.begin_write().map_err(storage_error)?;
        {
            let mut payloads = txn
                .open_table(PAYLOAD_OBJECTS_TABLE)
                .map_err(storage_error)?;
            let mut dirty_order = txn.open_table(DIRTY_ORDER_TABLE).map_err(storage_error)?;
            let mut access_order = AccessOrders::open(&txn)?;
            let mut counters = txn.open_table(COUNTERS_TABLE).map_err(storage_error)?;

            let Some(old) = read_entry_write(&payloads, object_id)? else {
                return Ok(());
            };

            apply_entry_change(
                object_id,
                Some(&old),
                None,
                &mut payloads,
                &mut dirty_order,
                &mut access_order,
                &mut counters,
            )?;
        }

        txn.commit().map_err(storage_error)?;
        self.rollback_touch_due(&[object_id]);
        Ok(())
    }

    /// Remove many objects in a single write transaction.
    pub fn remove_batch(&self, object_ids: &[u64]) -> Result<(), CacheIndexError> {
        self.maybe_fail_write_for_test()?;
        if object_ids.is_empty() {
            return Ok(());
        }

        let txn = self.db.begin_write().map_err(storage_error)?;
        {
            let mut payloads = txn
                .open_table(PAYLOAD_OBJECTS_TABLE)
                .map_err(storage_error)?;
            let mut dirty_order = txn.open_table(DIRTY_ORDER_TABLE).map_err(storage_error)?;
            let mut access_order = AccessOrders::open(&txn)?;
            let mut counters = txn.open_table(COUNTERS_TABLE).map_err(storage_error)?;
            let mut batch_delta = AccountingDelta::default();

            for object_id in object_ids {
                let Some(old) = read_entry_write(&payloads, *object_id)? else {
                    continue;
                };
                remove_order_link(&mut dirty_order, old.dirty_order, *object_id, "dirty")?;
                remove_order_link(
                    &mut access_order.tracked,
                    stored_access_link(&old),
                    *object_id,
                    "access",
                )?;
                remove_order_link(
                    &mut access_order.eviction,
                    eviction_link(&old),
                    *object_id,
                    "eviction",
                )?;
                let _ = payloads.remove(object_id).map_err(storage_error)?;
                batch_delta.subtract_entry(&old)?;
            }

            if !batch_delta.is_zero() {
                apply_accounting_delta_values(&mut counters, batch_delta)?;
            }
        }

        txn.commit().map_err(storage_error)?;
        self.rollback_touch_due(object_ids);
        Ok(())
    }

    /// Return all dirty/uploading entries ordered by dirty sequence.
    pub fn dirty_uploading_entries(&self) -> Result<Vec<DirtyReplayEntry>, CacheIndexError> {
        let mut cursor = None;
        let mut out = Vec::new();
        loop {
            let page = self.dirty_uploading_entries_page(cursor, LIST_PAGE_SIZE)?;
            if page.is_empty() {
                break;
            }
            cursor = page.last().map(|entry| entry.dirty_order);
            out.extend(page);
        }
        Ok(out)
    }

    /// Page dirty/uploading entries by dirty order sequence.
    pub fn dirty_uploading_entries_page(
        &self,
        start_after: Option<u64>,
        limit: usize,
    ) -> Result<Vec<DirtyReplayEntry>, CacheIndexError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let txn = self.db.begin_read().map_err(storage_error)?;
        let payloads = txn
            .open_table(PAYLOAD_OBJECTS_TABLE)
            .map_err(storage_error)?;
        let dirty_order = txn.open_table(DIRTY_ORDER_TABLE).map_err(storage_error)?;

        let start = match start_after {
            Some(last_seen) => match last_seen.checked_add(1) {
                Some(next) => next,
                None => return Ok(Vec::new()),
            },
            None => 0,
        };

        let mut ordered = Vec::with_capacity(limit.min(256));
        let iter = dirty_order.range(start..).map_err(storage_error)?;
        for pair in iter {
            if ordered.len() >= limit {
                break;
            }
            let (order, object_id) = pair.map_err(storage_error)?;
            let order = order.value();
            let object_id = object_id.value();

            let Some(entry) = read_entry_from_payloads(&payloads, object_id)? else {
                return Err(CacheIndexError::Corruption(format!(
                    "dirty order references missing payload object_id={object_id}"
                )));
            };
            if entry.dirty_order != Some(order) {
                return Err(CacheIndexError::Corruption(format!(
                    "dirty order mismatch for object_id={object_id}: table={order}, row={:?}",
                    entry.dirty_order
                )));
            }
            if !is_dirty_like(entry.lifecycle) {
                return Err(CacheIndexError::Corruption(format!(
                    "dirty order contains non-dirty lifecycle for object_id={object_id}: {:?}",
                    entry.lifecycle
                )));
            }

            ordered.push(DirtyReplayEntry {
                object_id,
                payload_key: entry.payload_key,
                payload_len: entry.payload_len,
                lifecycle: entry.lifecycle,
                origin: entry.origin,
                upload_state: entry.upload_state,
                dirty_order: order,
            });
        }

        Ok(ordered)
    }

    /// Return all indexed object ids in ascending object-id order, including scratch rows.
    pub fn all_object_ids(&self) -> Result<Vec<u64>, CacheIndexError> {
        let mut cursor = None;
        let mut out = Vec::new();
        loop {
            let page = self.object_ids_page(cursor, LIST_PAGE_SIZE)?;
            if page.is_empty() {
                break;
            }
            cursor = page.last().copied();
            out.extend(page);
        }
        Ok(out)
    }

    /// Page all indexed object ids in ascending object-id order, including scratch rows.
    pub fn object_ids_page(
        &self,
        start_after: Option<u64>,
        limit: usize,
    ) -> Result<Vec<u64>, CacheIndexError> {
        use std::ops::Bound;

        if limit == 0 {
            return Ok(Vec::new());
        }
        let txn = self.db.begin_read().map_err(storage_error)?;
        let payloads = txn
            .open_table(PAYLOAD_OBJECTS_TABLE)
            .map_err(storage_error)?;
        let start = start_after.map_or(Bound::Unbounded, Bound::Excluded);
        let mut ids = Vec::with_capacity(limit.min(256));
        for pair in payloads
            .range((start, Bound::Unbounded))
            .map_err(storage_error)?
            .take(limit)
        {
            let (key, _) = pair.map_err(storage_error)?;
            ids.push(key.value());
        }
        Ok(ids)
    }

    /// Return all tracked (non-scratch) object ids ordered by access sequence.
    pub fn access_order_object_ids(&self) -> Result<Vec<u64>, CacheIndexError> {
        let mut cursor = None;
        let mut out = Vec::new();
        loop {
            let page = self.access_order_page(cursor, LIST_PAGE_SIZE)?;
            if page.is_empty() {
                break;
            }
            cursor = page.last().map(|(_, order)| *order);
            out.extend(page.into_iter().map(|(object_id, _)| object_id));
        }
        Ok(out)
    }

    /// Page tracked (non-scratch) access-order ids by sequence; returns `(object_id, access_order_seq)`.
    pub fn access_order_page(
        &self,
        start_after: Option<u64>,
        limit: usize,
    ) -> Result<Vec<(u64, u64)>, CacheIndexError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let txn = self.db.begin_read().map_err(storage_error)?;
        let payloads = txn
            .open_table(PAYLOAD_OBJECTS_TABLE)
            .map_err(storage_error)?;
        let access_order = txn.open_table(ACCESS_ORDER_TABLE).map_err(storage_error)?;

        let start = match start_after {
            Some(last_seen) => match last_seen.checked_add(1) {
                Some(next) => next,
                None => return Ok(Vec::new()),
            },
            None => 0,
        };

        let mut ordered = Vec::with_capacity(limit.min(256));
        let iter = access_order.range(start..).map_err(storage_error)?;
        for pair in iter {
            if ordered.len() >= limit {
                break;
            }
            let (order, object_id) = pair.map_err(storage_error)?;
            let order = order.value();
            let object_id = object_id.value();
            if read_entry_from_payloads(&payloads, object_id)?.is_some() {
                ordered.push((object_id, order));
            }
        }
        Ok(ordered)
    }

    /// Alias for [`CacheIndex::access_order_page`].
    pub fn access_order_object_ids_page(
        &self,
        start_after: Option<u64>,
        limit: usize,
    ) -> Result<Vec<(u64, u64)>, CacheIndexError> {
        self.access_order_page(start_after, limit)
    }

    pub(crate) fn last_eviction_order(&self) -> Result<Option<u64>, CacheIndexError> {
        let txn = self.db.begin_read().map_err(storage_error)?;
        let order = txn
            .open_table(EVICTION_ORDER_TABLE)
            .map_err(storage_error)?;
        Ok(order
            .range(..EVICTION_READY)
            .map_err(storage_error)?
            .next_back()
            .transpose()
            .map_err(storage_error)?
            .map(|(seq, _)| seq.value()))
    }

    /// Page uploaded+evictable candidates in deterministic access order.
    pub fn eviction_candidates_page(
        &self,
        start_after: Option<u64>,
        limit: usize,
    ) -> Result<Vec<EvictionCandidateEntry>, CacheIndexError> {
        Ok(self
            .eviction_candidates_page_stats(start_after, limit)?
            .entries)
    }

    /// Page uploaded+evictable candidates and include scan stats.
    pub fn eviction_candidates_page_stats(
        &self,
        start_after: Option<u64>,
        limit: usize,
    ) -> Result<EvictionCandidatePage, CacheIndexError> {
        self.eviction_candidates_page_inner(start_after, limit, EVICTION_ORDER_TABLE)
    }

    /// Scan at most `limit` access-order rows for uploaded, evictable payloads.
    pub(crate) fn eviction_candidates_scan_page(
        &self,
        start_after: Option<u64>,
        limit: usize,
    ) -> Result<EvictionCandidatePage, CacheIndexError> {
        self.eviction_candidates_page_inner(start_after, limit, ACCESS_ORDER_TABLE)
    }

    fn eviction_candidates_page_inner(
        &self,
        start_after: Option<u64>,
        limit: usize,
        table: TableDefinition<'_, u64, u64>,
    ) -> Result<EvictionCandidatePage, CacheIndexError> {
        if limit == 0 {
            return Ok(EvictionCandidatePage::default());
        }
        let txn = self.db.begin_read().map_err(storage_error)?;
        let payloads = txn
            .open_table(PAYLOAD_OBJECTS_TABLE)
            .map_err(storage_error)?;
        let access_order = txn.open_table(table).map_err(storage_error)?;

        let start = match start_after {
            Some(last_seen) => match last_seen.checked_add(1) {
                Some(next) => next,
                None => return Ok(EvictionCandidatePage::default()),
            },
            None => 0,
        };

        let mut ordered = Vec::with_capacity(limit);
        let mut scanned_rows = 0_u64;
        let mut skipped_non_evictable = 0_u64;
        let mut next_cursor = None;
        for pair in access_order
            .range(start..EVICTION_READY)
            .map_err(storage_error)?
            .take(limit)
        {
            let (order, object_id) = pair.map_err(storage_error)?;
            let order = order.value();
            let object_id = object_id.value();
            scanned_rows = scanned_rows.saturating_add(1);
            next_cursor = Some(order);

            let Some(entry) = read_entry_from_payloads(&payloads, object_id)? else {
                continue;
            };
            if entry.access_order != order {
                return Err(CacheIndexError::Corruption(format!(
                    "access order mismatch for object_id={object_id}: table={order}, row={}",
                    entry.access_order
                )));
            }
            if eviction_link(&entry).is_some() {
                ordered.push(EvictionCandidateEntry {
                    origin: entry.origin,
                    object_id,
                    payload_len: entry.payload_len,
                    access_order: order,
                });
            } else {
                skipped_non_evictable = skipped_non_evictable.saturating_add(1);
            }
        }

        Ok(EvictionCandidatePage {
            entries: ordered,
            scanned_rows,
            skipped_non_evictable,
            next_cursor,
        })
    }

    fn initialize_schema(&self) -> Result<(), CacheIndexError> {
        let txn = self.db.begin_write().map_err(storage_error)?;
        {
            let payloads = txn
                .open_table(PAYLOAD_OBJECTS_TABLE)
                .map_err(storage_error)?;
            let payloads_exist = payloads.first().map_err(storage_error)?.is_some();
            let _ = txn.open_table(DIRTY_ORDER_TABLE).map_err(storage_error)?;
            let mut access_order = txn.open_table(ACCESS_ORDER_TABLE).map_err(storage_error)?;

            let mut counters = txn.open_table(COUNTERS_TABLE).map_err(storage_error)?;

            let found_index_format = counters
                .get(COUNTER_INDEX_FORMAT)
                .map_err(storage_error)?
                .map(|value| value.value());
            if let Some(found) = found_index_format {
                if found == LEGACY_INDEX_FORMAT_VERSION {
                    // Format 2 changes index bookkeeping only. Publish the
                    // revision and bookkeeping in this same redb transaction.
                    counters
                        .insert(COUNTER_INDEX_FORMAT, &INDEX_FORMAT_VERSION)
                        .map_err(storage_error)?;
                } else if found != INDEX_FORMAT_VERSION {
                    return Err(CacheIndexError::UnsupportedFormat {
                        expected: INDEX_FORMAT_VERSION,
                        found,
                    });
                }
            } else if payloads_exist {
                return Err(CacheIndexError::Corruption(format!(
                    "missing '{COUNTER_INDEX_FORMAT}' counter in non-empty index"
                )));
            } else {
                counters
                    .insert(COUNTER_INDEX_FORMAT, &INDEX_FORMAT_VERSION)
                    .map_err(storage_error)?;
            }

            // Older indexes cannot contain scratch rows.
            let had_scratch_counter = counters
                .get(COUNTER_SCRATCH_BYTES)
                .map_err(storage_error)?
                .is_some();
            if !had_scratch_counter {
                counters
                    .insert(COUNTER_SCRATCH_BYTES, 0)
                    .map_err(storage_error)?;
            }

            for (name, default) in [
                (COUNTER_CURRENT_BYTES, 0_u64),
                (COUNTER_DIRTY_BYTES, 0_u64),
                (COUNTER_EVICTABLE_BYTES, 0_u64),
                (COUNTER_NEXT_DIRTY_SEQ, 0_u64),
                (COUNTER_NEXT_ACCESS_SEQ, 0_u64),
            ] {
                if counters.get(name).map_err(storage_error)?.is_none() {
                    if payloads_exist {
                        return Err(CacheIndexError::Corruption(format!(
                            "missing '{name}' counter in non-empty index"
                        )));
                    }
                    counters.insert(name, &default).map_err(storage_error)?;
                }
            }

            let scratch_marker = counters
                .get(COUNTER_SCRATCH_EXCLUDED_FROM_ACCESS_ORDER)
                .map_err(storage_error)?
                .map(|value| value.value());
            let mut eviction = txn
                .open_table(EVICTION_ORDER_TABLE)
                .map_err(storage_error)?;
            // v0.2.5 through v0.2.7 set a zero scratch marker to one before
            // allowing any writes. Arm that migration only for a downgrade.
            // The reserved row proves this table was built and scratch was
            // already pruned, even when there are no eviction candidates.
            let ready = eviction
                .get(EVICTION_READY)
                .map_err(storage_error)?
                .is_some_and(|value| value.value() == 1);
            if !ready || scratch_marker != Some(0) {
                if scratch_marker.unwrap_or_default() == 0 && had_scratch_counter && payloads_exist
                {
                    prune_scratch_access_order_links(&payloads, &mut access_order)?;
                }
                reconcile_eviction_order(&payloads, &access_order, &mut eviction)?;
                eviction.insert(EVICTION_READY, 1).map_err(storage_error)?;
                counters
                    .insert(COUNTER_SCRATCH_EXCLUDED_FROM_ACCESS_ORDER, 0)
                    .map_err(storage_error)?;
            }
        }

        txn.commit().map_err(storage_error)?;
        Ok(())
    }
}

#[cfg(test)]
thread_local! {
    static SCHEMA_ROWS_VISITED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn reconcile_eviction_order(
    payloads: &redb::Table<'_, u64, &[u8]>,
    access_order: &redb::Table<'_, u64, u64>,
    eviction: &mut redb::Table<'_, u64, u64>,
) -> Result<(), CacheIndexError> {
    eviction.remove(EVICTION_READY).map_err(storage_error)?;
    let mut expected = 0_u64;
    for pair in access_order.iter().map_err(storage_error)? {
        #[cfg(test)]
        SCHEMA_ROWS_VISITED.set(SCHEMA_ROWS_VISITED.get() + 1);
        let (seq, key) = pair.map_err(storage_error)?;
        let id = key.value();
        let Some(entry) = read_entry_write(payloads, id)? else {
            continue;
        };
        let seq = seq.value();
        if eviction_link(&entry) == Some(seq) {
            expected += 1;
            if eviction
                .get(seq)
                .map_err(storage_error)?
                .is_none_or(|value| value.value() != id)
            {
                eviction.insert(seq, id).map_err(storage_error)?;
            }
        }
    }
    // Missing links are now present, so any excess is stale after rollback.
    if eviction.len().map_err(storage_error)? > expected {
        let mut stale = Vec::new();
        for pair in eviction.iter().map_err(storage_error)? {
            let (seq, key) = pair.map_err(storage_error)?;
            if read_entry_write(payloads, key.value())?
                .as_ref()
                .and_then(eviction_link)
                != Some(seq.value())
            {
                stale.push(seq.value());
            }
        }
        for seq in stale {
            eviction.remove(seq).map_err(storage_error)?;
        }
    }
    Ok(())
}

fn prune_scratch_access_order_links(
    payloads: &redb::Table<'_, u64, &[u8]>,
    access_order: &mut redb::Table<'_, u64, u64>,
) -> Result<(), CacheIndexError> {
    let iter = payloads.iter().map_err(storage_error)?;
    for pair in iter {
        #[cfg(test)]
        SCHEMA_ROWS_VISITED.set(SCHEMA_ROWS_VISITED.get() + 1);
        let (key, value) = pair.map_err(storage_error)?;
        let object_id = key.value();
        let entry = decode_entry(value.value(), object_id)?;
        if entry.origin == LocalPayloadOrigin::Scratch {
            remove_order_link(
                access_order,
                stored_access_link(&entry),
                object_id,
                "access",
            )?;
        }
    }
    Ok(())
}

impl CacheIndex {
    #[cfg(test)]
    fn note_lookup_read_for_test(&self) -> Result<(), CacheIndexError> {
        if self
            .fail_next_read
            .swap(false, std::sync::atomic::Ordering::Relaxed)
        {
            return Err(CacheIndexError::Storage(RedbError::DatabaseClosed));
        }
        self.lookup_read_transactions
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }

    fn maybe_fail_write_for_test(&self) -> Result<(), CacheIndexError> {
        #[cfg(test)]
        if self
            .fail_next_write
            .swap(false, std::sync::atomic::Ordering::Relaxed)
        {
            return Err(CacheIndexError::Storage(RedbError::DatabaseClosed));
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn fail_next_write_for_test(&self) {
        self.fail_next_write
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn fail_next_read_for_test(&self) {
        self.fail_next_read
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    fn mark_touch_due(&self, object_id: u64, now: Instant, min_interval: Duration) -> bool {
        let mut gate = self.last_touch_access_shards[touch_access_lru_shard(object_id)].lock();
        if let Some(last) = gate.get(&object_id)
            && last.elapsed() < min_interval
        {
            return false;
        }
        gate.put(object_id, now);
        true
    }

    fn rollback_touch_due(&self, object_ids: &[u64]) {
        for object_id in object_ids {
            self.last_touch_access_shards[touch_access_lru_shard(*object_id)]
                .lock()
                .pop(object_id);
        }
    }

    #[cfg(test)]
    fn touch_lru_len(&self) -> usize {
        self.last_touch_access_shards
            .iter()
            .map(|shard| shard.lock().len())
            .sum()
    }
}

#[derive(Clone, PartialEq, Eq)]
struct StoredEntry {
    xxh64: Option<u64>,
    payload_key: Vec<u8>,
    payload_len: u64,
    lifecycle: LocalPayloadLifecycleState,
    origin: LocalPayloadOrigin,
    upload_state: LocalPayloadUploadState,
    last_access_unix_millis: u64,
    evictable: bool,
    dirty_order: Option<u64>,
    access_order: u64,
}

impl StoredEntry {
    fn into_public(self, object_id: u64) -> CacheIndexEntry {
        CacheIndexEntry {
            xxh64: self.xxh64,
            object_id,
            payload_key: self.payload_key,
            payload_len: self.payload_len,
            lifecycle: self.lifecycle,
            origin: self.origin,
            upload_state: self.upload_state,
            last_access_unix_millis: self.last_access_unix_millis,
            evictable: self.evictable,
            dirty_order: self.dirty_order,
            access_order: self.access_order,
        }
    }
}

fn read_entry_from_payloads(
    payloads: &redb::ReadOnlyTable<u64, &[u8]>,
    object_id: u64,
) -> Result<Option<StoredEntry>, CacheIndexError> {
    payloads
        .get(&object_id)
        .map_err(storage_error)?
        .map(|value| decode_entry(value.value(), object_id))
        .transpose()
}

fn read_entry_write(
    payloads: &redb::Table<'_, u64, &[u8]>,
    object_id: u64,
) -> Result<Option<StoredEntry>, CacheIndexError> {
    payloads
        .get(&object_id)
        .map_err(storage_error)?
        .map(|value| decode_entry(value.value(), object_id))
        .transpose()
}

struct AccessOrders<'txn> {
    tracked: redb::Table<'txn, u64, u64>,
    eviction: redb::Table<'txn, u64, u64>,
}

impl<'txn> AccessOrders<'txn> {
    fn open(txn: &'txn redb::WriteTransaction) -> Result<Self, CacheIndexError> {
        Ok(Self {
            tracked: txn.open_table(ACCESS_ORDER_TABLE).map_err(storage_error)?,
            eviction: txn
                .open_table(EVICTION_ORDER_TABLE)
                .map_err(storage_error)?,
        })
    }
}

fn eviction_link(entry: &StoredEntry) -> Option<u64> {
    tracked_access_order(entry)
        .filter(|_| entry.lifecycle == LocalPayloadLifecycleState::Uploaded && entry.evictable)
}

fn apply_entry_change(
    object_id: u64,
    old: Option<&StoredEntry>,
    new: Option<&StoredEntry>,
    payloads: &mut redb::Table<'_, u64, &[u8]>,
    dirty_order: &mut redb::Table<'_, u64, u64>,
    access_order: &mut AccessOrders<'_>,
    counters: &mut redb::Table<'_, &str, u64>,
) -> Result<(), CacheIndexError> {
    let mut delta = AccountingDelta::default();
    change_entry_rows(
        object_id,
        old,
        new,
        payloads,
        dirty_order,
        access_order,
        &mut delta,
    )?;
    apply_accounting_delta_values(counters, delta)
}

fn change_entry_rows(
    object_id: u64,
    old: Option<&StoredEntry>,
    new: Option<&StoredEntry>,
    payloads: &mut redb::Table<'_, u64, &[u8]>,
    dirty_order: &mut redb::Table<'_, u64, u64>,
    access_order: &mut AccessOrders<'_>,
    delta: &mut AccountingDelta,
) -> Result<(), CacheIndexError> {
    let old_dirty_order = old.and_then(|entry| entry.dirty_order);
    let new_dirty_order = new.and_then(|entry| entry.dirty_order);
    if old_dirty_order != new_dirty_order {
        if let Some(old_dirty) = old_dirty_order {
            remove_order_link(dirty_order, Some(old_dirty), object_id, "dirty")?;
        }
        if let Some(dirty_seq) = new_dirty_order {
            dirty_order
                .insert(&dirty_seq, &object_id)
                .map_err(storage_error)?;
        }
    }

    for (table, previous, next, name) in [
        (
            &mut access_order.tracked,
            old.and_then(stored_access_link),
            new.and_then(tracked_access_order),
            "access",
        ),
        (
            &mut access_order.eviction,
            old.and_then(eviction_link),
            new.and_then(eviction_link),
            "eviction",
        ),
    ] {
        if previous != next {
            remove_order_link(table, previous, object_id, name)?;
            if let Some(seq) = next {
                table.insert(seq, object_id).map_err(storage_error)?;
            }
        }
    }

    let (current, dirty, evictable, scratch) = contribution(new);
    if let Some(entry) = old {
        delta.subtract_entry(entry)?;
    }
    delta.current_delta += i128::from(current);
    delta.dirty_delta += i128::from(dirty);
    delta.evictable_delta += i128::from(evictable);
    delta.scratch_delta += i128::from(scratch);

    match new {
        Some(new_entry) => {
            let encoded = encode_entry(new_entry)?;
            payloads
                .insert(&object_id, encoded.as_slice())
                .map_err(storage_error)?;
        }
        None => {
            let _ = payloads.remove(&object_id).map_err(storage_error)?;
        }
    }

    Ok(())
}

fn remove_order_link(
    table: &mut redb::Table<'_, u64, u64>,
    sequence: Option<u64>,
    object_id: u64,
    order_name: &str,
) -> Result<(), CacheIndexError> {
    let Some(sequence) = sequence else {
        return Ok(());
    };
    let removed = table.remove(&sequence).map_err(storage_error)?;
    if let Some(value) = removed {
        let found = value.value();
        if found != object_id {
            return Err(CacheIndexError::Corruption(format!(
                "{order_name} order sequence={sequence} points to object_id={found}, expected {object_id}"
            )));
        }
    }
    Ok(())
}

fn apply_accounting_delta_values(
    counters: &mut redb::Table<'_, &str, u64>,
    delta: AccountingDelta,
) -> Result<(), CacheIndexError> {
    adjust_counter(counters, COUNTER_CURRENT_BYTES, delta.current_delta)?;
    adjust_counter(counters, COUNTER_SCRATCH_BYTES, delta.scratch_delta)?;
    adjust_counter(counters, COUNTER_DIRTY_BYTES, delta.dirty_delta)?;
    adjust_counter(counters, COUNTER_EVICTABLE_BYTES, delta.evictable_delta)?;
    Ok(())
}

fn contribution(entry: Option<&StoredEntry>) -> (u64, u64, u64, u64) {
    let Some(entry) = entry else {
        return (0, 0, 0, 0);
    };
    let dirty = if is_dirty_like(entry.lifecycle) {
        entry.payload_len
    } else {
        0
    };
    let evictable = if entry.evictable {
        entry.payload_len
    } else {
        0
    };
    let scratch = if entry.origin == LocalPayloadOrigin::Scratch {
        entry.payload_len
    } else {
        0
    };
    (entry.payload_len, dirty, evictable, scratch)
}

#[derive(Debug, Default, Clone, Copy)]
struct AccountingDelta {
    scratch_delta: i128,
    current_delta: i128,
    dirty_delta: i128,
    evictable_delta: i128,
}

impl AccountingDelta {
    fn is_zero(self) -> bool {
        self.current_delta == 0
            && self.scratch_delta == 0
            && self.dirty_delta == 0
            && self.evictable_delta == 0
    }

    fn subtract_entry(&mut self, entry: &StoredEntry) -> Result<(), CacheIndexError> {
        let payload = i128::from(entry.payload_len);
        self.current_delta = self
            .current_delta
            .checked_sub(payload)
            .ok_or_else(|| CacheIndexError::Corruption("current_delta underflow".to_string()))?;
        if entry.origin == LocalPayloadOrigin::Scratch {
            self.scratch_delta = self.scratch_delta.checked_sub(payload).ok_or_else(|| {
                CacheIndexError::Corruption("scratch_delta underflow".to_string())
            })?;
        }
        if is_dirty_like(entry.lifecycle) {
            self.dirty_delta = self
                .dirty_delta
                .checked_sub(payload)
                .ok_or_else(|| CacheIndexError::Corruption("dirty_delta underflow".to_string()))?;
        }
        if entry.evictable {
            self.evictable_delta = self.evictable_delta.checked_sub(payload).ok_or_else(|| {
                CacheIndexError::Corruption("evictable_delta underflow".to_string())
            })?;
        }
        Ok(())
    }
}

fn adjust_counter(
    counters: &mut redb::Table<'_, &str, u64>,
    name: &'static str,
    delta: i128,
) -> Result<(), CacheIndexError> {
    if delta == 0 {
        return Ok(());
    }

    let current = required_counter(counters, name)?;
    let next = if delta > 0 {
        current.checked_add(u64::try_from(delta).map_err(|_| {
            CacheIndexError::Corruption(format!(
                "counter '{name}' positive delta overflow: {delta}"
            ))
        })?)
    } else {
        current.checked_sub(u64::try_from(-delta).map_err(|_| {
            CacheIndexError::Corruption(format!(
                "counter '{name}' negative delta overflow: {delta}"
            ))
        })?)
    }
    .ok_or_else(|| {
        CacheIndexError::Corruption(format!(
            "counter '{name}' underflow/overflow: current={current}, delta={delta}"
        ))
    })?;

    counters.insert(name, &next).map_err(storage_error)?;
    Ok(())
}

fn required_counter<T>(table: &T, key: &'static str) -> Result<u64, CacheIndexError>
where
    T: ReadableTable<&'static str, u64>,
{
    table
        .get(key)
        .map_err(storage_error)?
        .map(|value| value.value())
        .ok_or_else(|| CacheIndexError::Corruption(format!("missing required counter '{key}'")))
}

fn reserve_sequences(
    counters: &mut redb::Table<'_, &str, u64>,
    name: &'static str,
    count: usize,
) -> Result<std::ops::Range<u64>, CacheIndexError> {
    if count == 0 {
        return Ok(0..0);
    }
    let first = counters
        .get(name)
        .map_err(storage_error)?
        .map_or(0, |v| v.value());
    let end = first.checked_add(count as u64).ok_or_else(|| {
        CacheIndexError::Corruption(format!(
            "counter '{name}' overflow while reserving sequences"
        ))
    })?;
    counters.insert(name, end).map_err(storage_error)?;
    Ok(first..end)
}

fn allocate_sequence(
    counters: &mut redb::Table<'_, &str, u64>,
    counter_name: &'static str,
) -> Result<u64, CacheIndexError> {
    let current = counters
        .get(counter_name)
        .map_err(storage_error)?
        .map(|value| value.value())
        .unwrap_or(0);
    let next = current.checked_add(1).ok_or_else(|| {
        CacheIndexError::Corruption(format!(
            "counter '{counter_name}' overflow while allocating sequence"
        ))
    })?;
    counters
        .insert(counter_name, &next)
        .map_err(storage_error)?;
    Ok(current)
}

fn is_dirty_like(lifecycle: LocalPayloadLifecycleState) -> bool {
    matches!(
        lifecycle,
        LocalPayloadLifecycleState::Dirty | LocalPayloadLifecycleState::Uploading
    )
}

fn tracked_access_order(entry: &StoredEntry) -> Option<u64> {
    stored_access_link(entry).filter(|_| entry.origin != LocalPayloadOrigin::Scratch)
}

fn initial_access_order(
    origin: LocalPayloadOrigin,
    counters: &mut redb::Table<'_, &str, u64>,
) -> Result<u64, CacheIndexError> {
    if origin == LocalPayloadOrigin::Scratch {
        Ok(NO_ACCESS_ORDER)
    } else {
        allocate_sequence(counters, COUNTER_NEXT_ACCESS_SEQ)
    }
}

/// Link this row may still own: a scratch row keeps a legacy sequence after
/// migration, and an older binary can relink it, so removals must not trust origin.
fn stored_access_link(entry: &StoredEntry) -> Option<u64> {
    (entry.access_order != NO_ACCESS_ORDER).then_some(entry.access_order)
}

fn encode_entry(entry: &StoredEntry) -> Result<Vec<u8>, CacheIndexError> {
    let payload_key_len = u32::try_from(entry.payload_key.len())
        .map_err(|_| CacheIndexError::Corruption("payload key exceeds u32 length".to_string()))?;
    let mut out = Vec::with_capacity(ENTRY_HEADER_LEN + entry.payload_key.len());
    out.push(ENTRY_ENCODING_VERSION);
    out.push(encode_lifecycle(entry.lifecycle));
    out.push(u8::from(entry.evictable));
    out.push(encode_origin(entry.origin));
    out.push(encode_upload_state(entry.upload_state));
    out.extend_from_slice(&[u8::from(entry.xxh64.is_some()), 0, 0]);
    out.extend_from_slice(&entry.payload_len.to_le_bytes());
    out.extend_from_slice(&entry.dirty_order.unwrap_or(NO_DIRTY_ORDER).to_le_bytes());
    out.extend_from_slice(&entry.access_order.to_le_bytes());
    out.extend_from_slice(&entry.last_access_unix_millis.to_le_bytes());
    out.extend_from_slice(&payload_key_len.to_le_bytes());
    out.extend_from_slice(&entry.xxh64.unwrap_or_default().to_le_bytes());
    out.extend_from_slice(&entry.payload_key);
    Ok(out)
}

fn decode_entry(raw: &[u8], object_id: u64) -> Result<StoredEntry, CacheIndexError> {
    decode_entry_fields(raw, object_id, true)
}

fn decode_entry_fields(
    raw: &[u8],
    object_id: u64,
    copy_key: bool,
) -> Result<StoredEntry, CacheIndexError> {
    let Some(&version) = raw.get(ENTRY_OFFSET_VERSION) else {
        return Err(CacheIndexError::Corruption(format!(
            "entry too short for object_id={object_id}: len={}",
            raw.len()
        )));
    };
    match version {
        LEGACY_ENTRY_ENCODING_VERSION => decode_legacy_entry(raw, object_id, copy_key),
        ENTRY_ENCODING_VERSION_V2 | ENTRY_ENCODING_VERSION => {
            decode_current_entry(raw, object_id, copy_key)
        }
        _ => Err(CacheIndexError::Corruption(format!(
            "unknown entry encoding version for object_id={object_id}: {version}",
        ))),
    }
}

fn decode_current_entry(
    raw: &[u8],
    object_id: u64,
    copy_key: bool,
) -> Result<StoredEntry, CacheIndexError> {
    let has_checksum_field = raw[ENTRY_OFFSET_VERSION] == ENTRY_ENCODING_VERSION;
    let header_len = if has_checksum_field {
        ENTRY_HEADER_LEN
    } else {
        ENTRY_HEADER_LEN_V2
    };
    if raw.len() < header_len {
        return Err(CacheIndexError::Corruption(format!(
            "entry too short for object_id={object_id}: len={}",
            raw.len()
        )));
    }

    let lifecycle = decode_lifecycle(raw[ENTRY_OFFSET_LIFECYCLE]).ok_or_else(|| {
        CacheIndexError::Corruption(format!(
            "invalid lifecycle value for object_id={object_id}: {}",
            raw[ENTRY_OFFSET_LIFECYCLE]
        ))
    })?;
    let evictable = raw[ENTRY_OFFSET_EVICTABLE] != 0;
    let origin = decode_origin(raw[ENTRY_OFFSET_ORIGIN]).ok_or_else(|| {
        CacheIndexError::Corruption(format!(
            "invalid origin value for object_id={object_id}: {}",
            raw[ENTRY_OFFSET_ORIGIN]
        ))
    })?;
    let upload_state = decode_upload_state(raw[ENTRY_OFFSET_UPLOAD_STATE]).ok_or_else(|| {
        CacheIndexError::Corruption(format!(
            "invalid upload_state value for object_id={object_id}: {}",
            raw[ENTRY_OFFSET_UPLOAD_STATE]
        ))
    })?;
    let payload_len = read_u64_field(raw, ENTRY_OFFSET_PAYLOAD_LEN, object_id, "payload_len")?;
    let dirty_order_raw = read_u64_field(raw, ENTRY_OFFSET_DIRTY_ORDER, object_id, "dirty_order")?;
    let access_order = read_u64_field(raw, ENTRY_OFFSET_ACCESS_ORDER, object_id, "access_order")?;
    let last_access_unix_millis = read_u64_field(
        raw,
        ENTRY_OFFSET_LAST_ACCESS_UNIX_MILLIS,
        object_id,
        "last_access_unix_millis",
    )?;
    let payload_key_len = usize::try_from(read_u32_field(
        raw,
        ENTRY_OFFSET_PAYLOAD_KEY_LEN,
        object_id,
        "payload_key_len",
    )?)
    .map_err(|_| {
        CacheIndexError::Corruption(format!(
            "payload key length does not fit usize for object_id={object_id}"
        ))
    })?;

    if raw.len() != header_len + payload_key_len {
        return Err(CacheIndexError::Corruption(format!(
            "payload key length mismatch for object_id={object_id}: encoded={payload_key_len}, total_len={}",
            raw.len()
        )));
    }
    let payload_key = if copy_key {
        raw[header_len..].to_vec()
    } else {
        Vec::new()
    };

    let dirty_order = if dirty_order_raw == NO_DIRTY_ORDER {
        None
    } else {
        Some(dirty_order_raw)
    };

    Ok(StoredEntry {
        xxh64: if has_checksum_field && raw[ENTRY_OFFSET_HAS_XXH64] != 0 {
            Some(read_u64_field(
                raw,
                ENTRY_HEADER_LEN_V2,
                object_id,
                "xxh64",
            )?)
        } else {
            None
        },
        payload_key,
        payload_len,
        lifecycle,
        origin,
        upload_state,
        last_access_unix_millis,
        evictable,
        dirty_order,
        access_order,
    })
}

fn decode_legacy_entry(
    raw: &[u8],
    object_id: u64,
    copy_key: bool,
) -> Result<StoredEntry, CacheIndexError> {
    if raw.len() < LEGACY_ENTRY_HEADER_LEN {
        return Err(CacheIndexError::Corruption(format!(
            "entry too short for object_id={object_id}: len={}",
            raw.len()
        )));
    }

    let lifecycle = decode_lifecycle(raw[LEGACY_ENTRY_OFFSET_LIFECYCLE]).ok_or_else(|| {
        CacheIndexError::Corruption(format!(
            "invalid lifecycle value for object_id={object_id}: {}",
            raw[LEGACY_ENTRY_OFFSET_LIFECYCLE]
        ))
    })?;
    let evictable = raw[LEGACY_ENTRY_OFFSET_EVICTABLE] != 0;
    let payload_len = read_u64_field(
        raw,
        LEGACY_ENTRY_OFFSET_PAYLOAD_LEN,
        object_id,
        "payload_len",
    )?;
    let dirty_order_raw = read_u64_field(
        raw,
        LEGACY_ENTRY_OFFSET_DIRTY_ORDER,
        object_id,
        "dirty_order",
    )?;
    let access_order = read_u64_field(
        raw,
        LEGACY_ENTRY_OFFSET_ACCESS_ORDER,
        object_id,
        "access_order",
    )?;
    let payload_key_len = usize::try_from(read_u32_field(
        raw,
        LEGACY_ENTRY_OFFSET_PAYLOAD_KEY_LEN,
        object_id,
        "payload_key_len",
    )?)
    .map_err(|_| {
        CacheIndexError::Corruption(format!(
            "payload key length does not fit usize for object_id={object_id}"
        ))
    })?;

    if raw.len() != LEGACY_ENTRY_HEADER_LEN + payload_key_len {
        return Err(CacheIndexError::Corruption(format!(
            "payload key length mismatch for object_id={object_id}: encoded={payload_key_len}, total_len={}",
            raw.len()
        )));
    }
    let payload_key = if copy_key {
        raw[LEGACY_ENTRY_HEADER_LEN..].to_vec()
    } else {
        Vec::new()
    };
    let dirty_order = if dirty_order_raw == NO_DIRTY_ORDER {
        None
    } else {
        Some(dirty_order_raw)
    };

    Ok(StoredEntry {
        xxh64: None,
        payload_key,
        payload_len,
        lifecycle,
        origin: infer_legacy_origin(lifecycle, evictable),
        upload_state: infer_legacy_upload_state(lifecycle),
        last_access_unix_millis: 0,
        evictable,
        dirty_order,
        access_order,
    })
}

fn read_u64_field(
    raw: &[u8],
    offset: usize,
    object_id: u64,
    field_name: &'static str,
) -> Result<u64, CacheIndexError> {
    let bytes = raw.get(offset..offset + 8).ok_or_else(|| {
        CacheIndexError::Corruption(format!(
            "missing {field_name} bytes for object_id={object_id} at offset={offset}"
        ))
    })?;
    let array: [u8; 8] = bytes.try_into().map_err(|_| {
        CacheIndexError::Corruption(format!(
            "invalid {field_name} width for object_id={object_id}"
        ))
    })?;
    Ok(u64::from_le_bytes(array))
}

fn read_u32_field(
    raw: &[u8],
    offset: usize,
    object_id: u64,
    field_name: &'static str,
) -> Result<u32, CacheIndexError> {
    let bytes = raw.get(offset..offset + 4).ok_or_else(|| {
        CacheIndexError::Corruption(format!(
            "missing {field_name} bytes for object_id={object_id} at offset={offset}"
        ))
    })?;
    let array: [u8; 4] = bytes.try_into().map_err(|_| {
        CacheIndexError::Corruption(format!(
            "invalid {field_name} width for object_id={object_id}"
        ))
    })?;
    Ok(u32::from_le_bytes(array))
}

fn encode_lifecycle(lifecycle: LocalPayloadLifecycleState) -> u8 {
    match lifecycle {
        LocalPayloadLifecycleState::Missing => 0,
        LocalPayloadLifecycleState::Dirty => 1,
        LocalPayloadLifecycleState::Uploading => 2,
        LocalPayloadLifecycleState::Uploaded => 3,
    }
}

fn decode_lifecycle(raw: u8) -> Option<LocalPayloadLifecycleState> {
    match raw {
        0 => Some(LocalPayloadLifecycleState::Missing),
        1 => Some(LocalPayloadLifecycleState::Dirty),
        2 => Some(LocalPayloadLifecycleState::Uploading),
        3 => Some(LocalPayloadLifecycleState::Uploaded),
        _ => None,
    }
}

fn encode_origin(origin: LocalPayloadOrigin) -> u8 {
    match origin {
        LocalPayloadOrigin::Local => 1,
        LocalPayloadOrigin::Downloaded => 2,
        LocalPayloadOrigin::Scratch => 3,
    }
}

fn decode_origin(raw: u8) -> Option<LocalPayloadOrigin> {
    match raw {
        1 => Some(LocalPayloadOrigin::Local),
        2 => Some(LocalPayloadOrigin::Downloaded),
        3 => Some(LocalPayloadOrigin::Scratch),
        _ => None,
    }
}

fn encode_upload_state(upload_state: LocalPayloadUploadState) -> u8 {
    match upload_state {
        LocalPayloadUploadState::None => 0,
        LocalPayloadUploadState::Pending => 1,
        LocalPayloadUploadState::Uploading => 2,
    }
}

fn decode_upload_state(raw: u8) -> Option<LocalPayloadUploadState> {
    match raw {
        0 => Some(LocalPayloadUploadState::None),
        1 => Some(LocalPayloadUploadState::Pending),
        2 => Some(LocalPayloadUploadState::Uploading),
        _ => None,
    }
}

fn infer_legacy_origin(
    lifecycle: LocalPayloadLifecycleState,
    evictable: bool,
) -> LocalPayloadOrigin {
    if matches!(
        lifecycle,
        LocalPayloadLifecycleState::Dirty | LocalPayloadLifecycleState::Uploading
    ) || !evictable
    {
        LocalPayloadOrigin::Local
    } else {
        LocalPayloadOrigin::Downloaded
    }
}

fn infer_legacy_upload_state(lifecycle: LocalPayloadLifecycleState) -> LocalPayloadUploadState {
    match lifecycle {
        LocalPayloadLifecycleState::Missing => LocalPayloadUploadState::None,
        LocalPayloadLifecycleState::Dirty => LocalPayloadUploadState::Pending,
        LocalPayloadLifecycleState::Uploading => LocalPayloadUploadState::Uploading,
        LocalPayloadLifecycleState::Uploaded => LocalPayloadUploadState::None,
    }
}

fn now_unix_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

fn is_zero_byte_file(path: &Path) -> bool {
    std::fs::metadata(path).is_ok_and(|metadata| metadata.is_file() && metadata.len() == 0)
}

fn storage_error<E: Into<RedbError>>(error: E) -> CacheIndexError {
    match error.into() {
        RedbError::DatabaseAlreadyOpen => CacheIndexError::DatabaseBusy,
        RedbError::LockProtocolMismatch => CacheIndexError::LockProtocolMismatch,
        RedbError::RepairAborted => CacheIndexError::RepairRequired,
        error => CacheIndexError::Storage(error),
    }
}

fn touch_access_lru_cap() -> NonZeroUsize {
    let cap = TOUCH_ACCESS_LRU_CAPACITY
        .div_ceil(TOUCH_ACCESS_LRU_SHARDS)
        .max(1);
    // A capacity of zero is never valid for LruCache; we clamp to 1 so behavior
    // stays defined even under pathological tuning values.
    #[expect(
        clippy::expect_used,
        reason = "capacity is clamped to a non-zero value"
    )]
    NonZeroUsize::new(cap).expect("touch access LRU capacity must be non-zero")
}

fn touch_access_lru_shard(object_id: u64) -> usize {
    let shard = object_id % u64::try_from(TOUCH_ACCESS_LRU_SHARDS).unwrap_or(u64::MAX);
    usize::try_from(shard).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::local::{LocalPayloadOrigin, LocalPayloadUploadState};
    use std::time::Duration;

    include!("payload_index_perf_ab.rs");

    fn open_index(path: &Path) -> CacheIndex {
        CacheIndex::open(path).expect("open cache index")
    }

    #[test]
    fn scrub_cursor_survives_index_reopen() {
        let tmp = studiofs_test_support::workspace_target_tempdir("scrub-cursor");
        let path = tmp.path().join("payload.redb");
        let cursor = ScrubCursor {
            last_object_id: Some(u64::MAX),
            started_ms: 42,
            completed_ms: 0,
            last_completed_ms: 41,
        };
        {
            let index = CacheIndex::open(&path).unwrap();
            assert_eq!(index.scrub_cursor().unwrap(), ScrubCursor::default());
            index.save_scrub_cursor(cursor).unwrap();
        }
        let index = CacheIndex::open(&path).unwrap();
        assert_eq!(index.scrub_cursor().unwrap(), cursor);
        assert!(
            index
                .scrub_page(cursor.last_object_id, 16)
                .unwrap()
                .is_empty()
        );
        index
            .save_scrub_cursor(ScrubCursor {
                last_object_id: None,
                completed_ms: 43,
                ..cursor
            })
            .unwrap();
        assert_eq!(index.scrub_cursor().unwrap().last_object_id, None);
        assert_eq!(index.scrub_cursor().unwrap().last_completed_ms, 43);
    }

    #[test]
    fn redb_access_only_same_protocol_contention_is_retryable() {
        assert!(storage_error(RedbError::DatabaseAlreadyOpen).is_database_busy());
        assert!(!storage_error(RedbError::LockProtocolMismatch).is_database_busy());
        assert!(!storage_error(RedbError::DatabaseClosed).is_database_busy());
    }

    #[test]
    fn entry_checksum_encoding_reads_legacy_rows_without_rewriting_them() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let path = temp.path().join("index.redb");
        let index = CacheIndex::open(&path).unwrap();
        let entry = StoredEntry {
            xxh64: Some(0),
            payload_key: b"payload".to_vec(),
            payload_len: 5,
            lifecycle: LocalPayloadLifecycleState::Uploaded,
            origin: LocalPayloadOrigin::Downloaded,
            upload_state: LocalPayloadUploadState::None,
            last_access_unix_millis: 1,
            evictable: true,
            dirty_order: None,
            access_order: 1,
        };
        let v3 = encode_entry(&entry).unwrap();
        assert!(decode_entry(&v3, 1).unwrap() == entry);

        let mut v2 = v3;
        v2[ENTRY_OFFSET_VERSION] = ENTRY_ENCODING_VERSION_V2;
        v2[ENTRY_OFFSET_HAS_XXH64] = 0;
        v2.drain(ENTRY_HEADER_LEN_V2..ENTRY_HEADER_LEN);

        let mut v1 = vec![
            LEGACY_ENTRY_ENCODING_VERSION,
            encode_lifecycle(entry.lifecycle),
            1,
            0,
        ];
        v1.extend_from_slice(&entry.payload_len.to_le_bytes());
        v1.extend_from_slice(&NO_DIRTY_ORDER.to_le_bytes());
        v1.extend_from_slice(&entry.access_order.to_le_bytes());
        v1.extend_from_slice(&7_u32.to_le_bytes());
        v1.extend_from_slice(&entry.payload_key);

        let txn = index.db.begin_write().unwrap();
        {
            let mut table = txn.open_table(PAYLOAD_OBJECTS_TABLE).unwrap();
            table.insert(1, v1.as_slice()).unwrap();
            table.insert(2, v2.as_slice()).unwrap();
        }
        txn.commit().unwrap();
        drop(index);

        let index = CacheIndex::open(&path).unwrap();
        let txn = index.db.begin_read().unwrap();
        let table = txn.open_table(PAYLOAD_OBJECTS_TABLE).unwrap();
        for (id, original) in [(1, v1), (2, v2)] {
            let decoded = index.get_entry(id).unwrap().unwrap();
            assert_eq!(decoded.xxh64, None);
            assert_eq!(decoded.payload_key, entry.payload_key);
            assert_eq!(table.get(id).unwrap().unwrap().value(), original);
        }
    }

    fn upsert_dirty(index: &CacheIndex, object_id: u64, payload_len: u64) {
        index
            .upsert(CacheIndexUpsert {
                object_id,
                payload_key: format!("payload/{object_id}.object").into_bytes(),
                payload_len,
                lifecycle: LocalPayloadLifecycleState::Dirty,
                origin: LocalPayloadOrigin::Local,
                upload_state: LocalPayloadUploadState::Pending,
                evictable: false,
            })
            .expect("upsert dirty payload object");
    }

    fn upsert_uploaded(index: &CacheIndex, object_id: u64, payload_len: u64) {
        index
            .upsert(CacheIndexUpsert {
                object_id,
                payload_key: format!("payload/{object_id}.object").into_bytes(),
                payload_len,
                lifecycle: LocalPayloadLifecycleState::Uploaded,
                origin: LocalPayloadOrigin::Downloaded,
                upload_state: LocalPayloadUploadState::None,
                evictable: true,
            })
            .expect("upsert uploaded payload object");
    }

    fn upsert_scratch(index: &CacheIndex, object_id: u64, payload_len: u64) {
        index
            .upsert(CacheIndexUpsert {
                object_id,
                payload_key: format!("payload/{object_id}.object").into_bytes(),
                payload_len,
                lifecycle: LocalPayloadLifecycleState::Uploaded,
                origin: LocalPayloadOrigin::Scratch,
                upload_state: LocalPayloadUploadState::None,
                evictable: false,
            })
            .expect("upsert scratch payload object");
    }

    /// baseline: index format 2, entry encoding 3, with a dirty, an
    /// uploading and an uploaded (evictable) payload.
    fn baseline_payload_index_fixture() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/payload-index-0.2.5.redb")
    }

    #[test]
    #[ignore = "rewrites pinned fixtures; set STUDIOFS_REGENERATE_BASELINE_FIXTURES=1"]
    fn regenerate_baseline_payload_index_fixture() {
        if std::env::var_os("STUDIOFS_REGENERATE_BASELINE_FIXTURES").is_none() {
            return;
        }
        let path = baseline_payload_index_fixture();
        let _ = std::fs::remove_file(&path);
        {
            let index = open_index(&path);
            upsert_dirty(&index, 41, 19);
            upsert_dirty(&index, 43, 23);
            index.mark_uploading(43).unwrap();
            upsert_uploaded(&index, 42, 50);
        }
        let mut db = Database::open(&path).unwrap();
        while db.compact(redb::CompactionMode::Balanced).unwrap() {}
    }

    /// Reference measurement: payload-index accounting churn, reopen,
    /// file size and redb 4.x compaction (5.x `CompactionMode::Balanced`).
    /// Asserts accounting, reports timings only.
    #[test]
    #[ignore = "manual redb reference measurement; see .agent/execplans/SFS-1137-redb-025-baseline.md"]
    fn payload_index_accounting_reference() {
        const OBJECTS: u64 = 4_096;
        const LEN: u64 = 4_096;
        let tmp = studiofs_test_support::workspace_target_tempdir("payload-index-reference-");
        let path = tmp.path().join("cache.redb");
        let per_op_us = |elapsed: Duration, ops: u64| elapsed.as_secs_f64() * 1e6 / ops as f64;
        let stats = {
            let index = open_index(&path);
            let started = Instant::now();
            for id in 1..=OBJECTS {
                upsert_dirty(&index, id, LEN);
            }
            let dirty = started.elapsed();
            assert_eq!(index.stats().unwrap().dirty_bytes, OBJECTS * LEN);
            let started = Instant::now();
            for id in 1..=OBJECTS {
                index.mark_uploading(id).unwrap();
                index.mark_uploaded(id).unwrap();
            }
            let uploaded = started.elapsed();
            let started = Instant::now();
            for id in 1..=OBJECTS {
                index.touch_access(id).unwrap();
            }
            let touched = started.elapsed();
            let started = Instant::now();
            for id in (1..=OBJECTS).step_by(2) {
                index.remove(id).unwrap();
            }
            let removed = started.elapsed();
            let stats = index.stats().unwrap();
            assert_eq!(stats.current_bytes, OBJECTS / 2 * LEN);
            assert_eq!(stats.dirty_bytes, 0);
            println!(
                "SFS-1137 cache_accounting objects={OBJECTS} upsert_dirty_us={:.1} \
                 uploading_uploaded_us={:.1} touch_access_us={:.1} remove_us={:.1} stats={stats:?}",
                per_op_us(dirty, OBJECTS),
                per_op_us(uploaded, OBJECTS),
                per_op_us(touched, OBJECTS),
                per_op_us(removed, OBJECTS / 2),
            );
            stats
        };
        let before_bytes = std::fs::metadata(&path).unwrap().len();
        let started = Instant::now();
        let index = open_index(&path);
        let reopen = started.elapsed();
        assert_eq!(index.stats().unwrap(), stats);
        drop(index);
        let mut db = Database::open(&path).unwrap();
        let started = Instant::now();
        let mut passes = 0;
        while db.compact(redb::CompactionMode::Balanced).unwrap() {
            passes += 1;
        }
        let compaction = started.elapsed();
        drop(db);
        println!(
            "SFS-1137 cache_reopen_us={} file_bytes_before={before_bytes} \
             compaction_ms={:.1} compaction_passes={passes} file_bytes_after={}",
            reopen.as_micros(),
            compaction.as_secs_f64() * 1e3,
            std::fs::metadata(&path).unwrap().len()
        );
        assert_eq!(open_index(&path).stats().unwrap(), stats);
    }

    #[test]
    fn baseline_payload_index_fixture_legacy_transition_rolls_back_as_one_transaction() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-legacy-payload-index-");
        let path = temp.path().join("cache.redb");
        assert!(CacheIndex::upgrade_existing(&path).is_err());
        assert!(!path.exists());
        studiofs_test_support::copy_file_contents(baseline_payload_index_fixture(), &path).unwrap();
        let dirty_bytes = {
            let db = Database::open(&path).unwrap();
            let txn = db.begin_write().unwrap();
            let dirty_bytes = {
                let mut counters = txn.open_table(COUNTERS_TABLE).unwrap();
                counters
                    .insert(COUNTER_INDEX_FORMAT, LEGACY_INDEX_FORMAT_VERSION)
                    .unwrap();
                counters
                    .remove(COUNTER_DIRTY_BYTES)
                    .unwrap()
                    .unwrap()
                    .value()
            };
            txn.commit().unwrap();
            dirty_bytes
        };
        assert!(matches!(
            CacheIndex::upgrade_existing(&path),
            Err(CacheIndexError::Corruption(_))
        ));
        {
            let db = Database::open(&path).unwrap();
            let txn = db.begin_write().unwrap();
            {
                let mut counters = txn.open_table(COUNTERS_TABLE).unwrap();
                assert_eq!(
                    counters.get(COUNTER_INDEX_FORMAT).unwrap().unwrap().value(),
                    LEGACY_INDEX_FORMAT_VERSION
                );
                counters.insert(COUNTER_DIRTY_BYTES, dirty_bytes).unwrap();
            }
            txn.commit().unwrap();
        }
        CacheIndex::upgrade_existing(&path).unwrap();
        CacheIndex::upgrade_existing(&path).unwrap();
        let index = CacheIndex::open(&path).unwrap();
        assert_eq!(index.stats().unwrap().dirty_bytes, dirty_bytes);
        assert_eq!(
            index.get_entry(43).unwrap().unwrap().upload_state,
            LocalPayloadUploadState::Uploading
        );
    }

    #[test]
    fn baseline_payload_index_fixture_admits_unclean_cache_without_losing_uploads() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-unclean-payload-index-");
        let path = temp.path().join("cache.redb");
        studiofs_test_support::copy_file_contents(baseline_payload_index_fixture(), &path).unwrap();
        let before = CacheIndex::read_status(&path).unwrap();
        assert!(before.0.dirty_bytes > 0 && before.1 > 0);
        studiofs_test_support::mark_redb_repair_required(&path).unwrap();
        assert!(matches!(
            CacheIndex::read_status(&path),
            Err(CacheIndexError::RepairRequired)
        ));
        CacheIndex::check_mount_format(&path).unwrap();
        assert_eq!(CacheIndex::read_status(&path).unwrap(), before);
    }

    #[test]
    fn baseline_payload_index_fixture_refuses_newer_revision() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-newer-payload-index-");
        let path = temp.path().join("cache.redb");
        studiofs_test_support::copy_file_contents(baseline_payload_index_fixture(), &path).unwrap();
        {
            let db = Database::open(&path).unwrap();
            let txn = db.begin_write().unwrap();
            txn.open_table(COUNTERS_TABLE)
                .unwrap()
                .insert(COUNTER_INDEX_FORMAT, INDEX_FORMAT_VERSION + 1)
                .unwrap();
            txn.commit().unwrap();
        }
        let before = std::fs::read(&path).unwrap();
        assert!(matches!(
            CacheIndex::check_mount_format(&path),
            Err(CacheIndexError::UnsupportedFormat { found: 3, .. })
        ));
        assert!(matches!(
            CacheIndex::open(&path),
            Err(CacheIndexError::UnsupportedFormat {
                expected: 2,
                found: 3
            })
        ));
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }

    #[test]
    fn baseline_payload_index_fixture_decodes_with_current_binary() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-baseline-payload-index-");
        let path = temp.path().join("cache.redb");
        studiofs_test_support::copy_file_contents(baseline_payload_index_fixture(), &path).unwrap();
        {
            let db = Database::open(&path).unwrap();
            let txn = db.begin_read().unwrap();
            let counters = txn.open_table(COUNTERS_TABLE).unwrap();
            let format = counters.get(COUNTER_INDEX_FORMAT).unwrap().unwrap().value();
            assert_eq!(format, INDEX_FORMAT_VERSION);
            let objects = txn.open_table(PAYLOAD_OBJECTS_TABLE).unwrap();
            for id in [41, 42, 43] {
                let row = objects.get(id).unwrap().unwrap();
                assert_eq!(row.value()[0], ENTRY_ENCODING_VERSION, "entry {id}");
            }
        }
        let index = open_index(&path);
        let dirty = index.get_entry(41).unwrap().unwrap();
        assert_eq!(dirty.lifecycle, LocalPayloadLifecycleState::Dirty);
        assert_eq!(dirty.upload_state, LocalPayloadUploadState::Pending);
        let uploading = index.get_entry(43).unwrap().unwrap();
        assert_eq!(uploading.lifecycle, LocalPayloadLifecycleState::Uploading);
        let uploaded = index.get_entry(42).unwrap().unwrap();
        assert_eq!(uploaded.lifecycle, LocalPayloadLifecycleState::Uploaded);
        assert!(uploaded.evictable);
        let stats = index.stats().unwrap();
        assert_eq!(
            (
                stats.current_bytes,
                stats.dirty_bytes,
                stats.evictable_bytes
            ),
            (92, 42, 50)
        );
        let replay: Vec<u64> = index
            .dirty_uploading_entries()
            .unwrap()
            .into_iter()
            .map(|entry| entry.object_id)
            .collect();
        assert_eq!(replay, vec![41, 43]);
    }

    /// redb 5 commits and a full compaction keep the 0.2.5 entries,
    /// replay order, accounting and format 2 / entry encoding 3.
    #[test]
    fn baseline_payload_index_fixture_round_trips_through_redb_5_compaction() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-baseline-payload-index-");
        let path = temp.path().join("cache.redb");
        studiofs_test_support::copy_file_contents(baseline_payload_index_fixture(), &path).unwrap();
        let before = {
            let index = open_index(&path);
            index.touch_access(42).unwrap();
            (
                [41, 42, 43].map(|id| index.get_entry(id).unwrap()),
                index.stats().unwrap(),
                index.dirty_uploading_entries().unwrap(),
            )
        };
        {
            let mut db = Database::open(&path).unwrap();
            while db.compact(redb::CompactionMode::Balanced).unwrap() {}
            let txn = db.begin_read().unwrap();
            let counters = txn.open_table(COUNTERS_TABLE).unwrap();
            let format = counters.get(COUNTER_INDEX_FORMAT).unwrap().unwrap().value();
            assert_eq!(format, INDEX_FORMAT_VERSION);
            let objects = txn.open_table(PAYLOAD_OBJECTS_TABLE).unwrap();
            for id in [41, 42, 43] {
                assert_eq!(
                    objects.get(id).unwrap().unwrap().value()[0],
                    ENTRY_ENCODING_VERSION
                );
            }
        }
        let index = open_index(&path);
        let after = (
            [41, 42, 43].map(|id| index.get_entry(id).unwrap()),
            index.stats().unwrap(),
            index.dirty_uploading_entries().unwrap(),
        );
        // Entries deliberately have no `Debug`.
        assert!(
            after == before,
            "payload index changed across the round trip"
        );
        assert_eq!(
            (
                before.1.current_bytes,
                before.1.dirty_bytes,
                before.1.evictable_bytes
            ),
            (92, 42, 50)
        );
    }

    /// A damaged redb header fails closed; open never recreates,
    /// resets or rewrites the index.
    #[test]
    fn damaged_payload_index_fails_closed_without_reset() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-damaged-payload-index-");
        let path = temp.path().join("cache.redb");
        let mut bytes = std::fs::read(baseline_payload_index_fixture()).unwrap();
        bytes[0] ^= 0xFF;
        std::fs::write(&path, &bytes).unwrap();
        assert!(CacheIndex::open(&path).is_err());
        assert!(CacheIndex::upgrade_existing(&path).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    }

    #[test]
    fn cache_index_opens_redb_4_1_database_and_preserves_rows() {
        check_cache_index_fixture("4.1");
    }

    #[test]
    fn cache_index_opens_redb_4_3_database_and_preserves_rows() {
        check_cache_index_fixture("4.3");
    }

    fn check_cache_index_fixture(version: &str) {
        let temp = studiofs_test_support::workspace_target_tempdir("test-redb-compat-cache-");
        let database_path = temp.path().join("cache.redb");
        let fixture_path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(format!("tests/fixtures/redb-{version}-cache-index.redb"));
        studiofs_test_support::copy_file_contents(&fixture_path, &database_path).unwrap_or_else(
            |err| panic!("failed to copy fixture {}: {err}", fixture_path.display()),
        );

        let index = open_index(&database_path);
        let entry = index.get_entry(41).unwrap().expect("fixture entry");
        assert_eq!(entry.payload_key, b"payload/41.object");
        assert_eq!(entry.payload_len, 19);
        assert_eq!(entry.lifecycle, LocalPayloadLifecycleState::Dirty);
        assert_eq!(entry.origin, LocalPayloadOrigin::Local);
        assert_eq!(entry.upload_state, LocalPayloadUploadState::Pending);

        let stats = index.stats().unwrap();
        assert_eq!(stats.current_bytes, 19);
        assert_eq!(stats.dirty_bytes, 19);
        assert_eq!(stats.evictable_bytes, 0);
        assert_eq!(index.dirty_object_count().unwrap(), 1);

        upsert_uploaded(&index, 42, 50);
        let uploaded = index.get_entry(42).unwrap().expect("new entry");
        assert_eq!(uploaded.object_id, 42);
        assert_eq!(uploaded.payload_key, b"payload/42.object");
        assert_eq!(uploaded.payload_len, 50);
        assert_eq!(uploaded.lifecycle, LocalPayloadLifecycleState::Uploaded);
        assert_eq!(uploaded.origin, LocalPayloadOrigin::Downloaded);
        assert_eq!(uploaded.upload_state, LocalPayloadUploadState::None);
        assert!(uploaded.evictable);
        let updated_stats = index.stats().unwrap();
        assert_eq!(updated_stats.current_bytes, 69);
        assert_eq!(updated_stats.dirty_bytes, 19);
        assert_eq!(updated_stats.evictable_bytes, 50);
        drop(index);

        let reopened = open_index(&database_path);
        assert_eq!(reopened.stats().unwrap(), updated_stats);
        assert_eq!(reopened.dirty_object_count().unwrap(), 1);
        assert!(
            reopened.get_entry(41).unwrap() == Some(entry),
            "redb {version}: fixture row changed"
        );
        assert!(
            reopened.get_entry(42).unwrap() == Some(uploaded),
            "redb {version}: new row changed"
        );
    }

    #[test]
    fn accounting_is_exact_across_lifecycle_transitions() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let db_path = temp.path().join("cache.redb");
        let index = open_index(&db_path);

        upsert_dirty(&index, 11, 100);
        upsert_uploaded(&index, 12, 25);

        let stats = index.stats().unwrap();
        assert_eq!(stats.current_bytes, 125);
        assert_eq!(stats.dirty_bytes, 100);
        assert_eq!(stats.evictable_bytes, 25);
        assert_eq!(index.dirty_object_count().unwrap(), 1);

        index.mark_uploading(11).unwrap();
        let stats = index.stats().unwrap();
        assert_eq!(stats.current_bytes, 125);
        assert_eq!(stats.dirty_bytes, 100);
        assert_eq!(stats.evictable_bytes, 25);
        assert_eq!(index.dirty_object_count().unwrap(), 1);

        index.mark_uploaded(11).unwrap();
        let stats = index.stats().unwrap();
        assert_eq!(stats.current_bytes, 125);
        assert_eq!(stats.dirty_bytes, 0);
        assert_eq!(stats.evictable_bytes, 125);
        assert_eq!(index.dirty_object_count().unwrap(), 0);

        index.remove(12).unwrap();
        let stats = index.stats().unwrap();
        assert_eq!(stats.current_bytes, 100);
        assert_eq!(stats.dirty_bytes, 0);
        assert_eq!(stats.evictable_bytes, 100);
        assert_eq!(index.dirty_object_count().unwrap(), 0);
    }

    #[test]
    fn upsert_many_batches_accounting_and_lifecycle_updates() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let db_path = temp.path().join("cache.redb");
        let index = open_index(&db_path);

        index
            .upsert_many(&[
                CacheIndexUpsert {
                    object_id: 21,
                    payload_key: b"payload/21.object".to_vec(),
                    payload_len: 64,
                    lifecycle: LocalPayloadLifecycleState::Dirty,
                    origin: LocalPayloadOrigin::Local,
                    upload_state: LocalPayloadUploadState::Pending,
                    evictable: false,
                },
                CacheIndexUpsert {
                    object_id: 22,
                    payload_key: b"payload/22.object".to_vec(),
                    payload_len: 32,
                    lifecycle: LocalPayloadLifecycleState::Uploaded,
                    origin: LocalPayloadOrigin::Downloaded,
                    upload_state: LocalPayloadUploadState::None,
                    evictable: true,
                },
            ])
            .expect("batch upsert");

        let stats = index.stats().expect("index stats after batch upsert");
        assert_eq!(stats.current_bytes, 96);
        assert_eq!(stats.dirty_bytes, 64);
        assert_eq!(stats.evictable_bytes, 32);
        assert_eq!(index.dirty_object_count().unwrap(), 1);

        let dirty = index
            .dirty_uploading_entries()
            .expect("dirty/uploading entries after batch upsert");
        assert_eq!(dirty.len(), 1);
        assert_eq!(dirty[0].object_id, 21);
        assert_eq!(dirty[0].payload_len, 64);
        assert_eq!(dirty[0].lifecycle, LocalPayloadLifecycleState::Dirty);
    }

    #[test]
    fn redb_recovery_index_batch_rolls_back_rows_order_and_accounting_on_malformed_entry() {
        let temp = studiofs_test_support::workspace_target_tempdir("cache-index-rollback-");
        let path = temp.path().join("cache.redb");
        let index = open_index(&path);
        upsert_uploaded(&index, 1, 10);
        upsert_dirty(&index, 2, 20);
        let before_stats = index.stats().unwrap();
        let before_dirty = index.dirty_uploading_entries().unwrap();
        let before_access = index.access_order_object_ids().unwrap();
        let before_uploaded = index.get_entry(1).unwrap().unwrap();

        let txn = index.db.begin_write().unwrap();
        txn.open_table(PAYLOAD_OBJECTS_TABLE)
            .unwrap()
            .insert(3, b"".as_slice())
            .unwrap();
        txn.commit().unwrap();

        let mut update = CacheIndexUpsert {
            object_id: 1,
            payload_key: b"replacement".to_vec(),
            payload_len: 30,
            lifecycle: LocalPayloadLifecycleState::Dirty,
            origin: LocalPayloadOrigin::Local,
            upload_state: LocalPayloadUploadState::Pending,
            evictable: false,
        };
        let replacement = update.clone();
        update.object_id = 3;
        assert!(matches!(
            index.upsert_many(&[replacement, update]),
            Err(CacheIndexError::Corruption(_))
        ));
        drop(index);

        let reopened = open_index(&path);
        assert!(
            reopened.get_entry(1).unwrap().unwrap() == before_uploaded,
            "the failed batch replaced the first payload"
        );
        assert_eq!(reopened.stats().unwrap(), before_stats);
        assert!(
            reopened.dirty_uploading_entries().unwrap() == before_dirty,
            "the failed batch changed the replay queue"
        );
        assert_eq!(reopened.access_order_object_ids().unwrap(), before_access);
    }

    #[test]
    fn reopening_restores_deterministic_dirty_upload_order() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let db_path = temp.path().join("cache.redb");

        {
            let index = open_index(&db_path);
            upsert_dirty(&index, 1, 10);
            upsert_dirty(&index, 2, 20);
            index.mark_uploading(1).unwrap();
            index.mark_upload_failed(1).unwrap();
            index.mark_uploading(2).unwrap();

            let before_restart = index.dirty_uploading_entries().unwrap();
            assert_eq!(before_restart.len(), 2);
            assert_eq!(before_restart[0].object_id, 2);
            assert_eq!(
                before_restart[0].lifecycle,
                LocalPayloadLifecycleState::Uploading
            );
            assert_eq!(before_restart[1].object_id, 1);
            assert_eq!(
                before_restart[1].lifecycle,
                LocalPayloadLifecycleState::Dirty
            );
        }

        let reopened = open_index(&db_path);
        let after_restart = reopened.dirty_uploading_entries().unwrap();
        assert_eq!(after_restart.len(), 2);
        assert_eq!(after_restart[0].object_id, 2);
        assert_eq!(
            after_restart[0].lifecycle,
            LocalPayloadLifecycleState::Uploading
        );
        assert_eq!(after_restart[1].object_id, 1);
        assert_eq!(
            after_restart[1].lifecycle,
            LocalPayloadLifecycleState::Dirty
        );

        let stats = reopened.stats().unwrap();
        assert_eq!(stats.current_bytes, 30);
        assert_eq!(stats.dirty_bytes, 30);
        assert_eq!(stats.evictable_bytes, 0);
    }

    #[test]
    fn touch_access_updates_lru_order_without_changing_accounting() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let db_path = temp.path().join("cache.redb");
        let index = open_index(&db_path);

        upsert_dirty(&index, 20, 50);
        upsert_uploaded(&index, 21, 30);
        index.touch_access(20).unwrap();

        assert_eq!(index.access_order_object_ids().unwrap(), vec![21, 20]);
        let stats = index.stats().unwrap();
        assert_eq!(stats.current_bytes, 80);
        assert_eq!(stats.dirty_bytes, 50);
        assert_eq!(stats.evictable_bytes, 30);
    }

    #[test]
    fn remove_batch_updates_counters_in_single_pass() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let db_path = temp.path().join("cache.redb");
        let index = open_index(&db_path);

        upsert_dirty(&index, 1, 10);
        upsert_dirty(&index, 2, 20);
        upsert_uploaded(&index, 3, 30);
        index.mark_uploading(2).unwrap();

        index.remove_batch(&[1, 3, 99]).unwrap();

        let stats = index.stats().unwrap();
        assert_eq!(stats.current_bytes, 20);
        assert_eq!(stats.dirty_bytes, 20);
        assert_eq!(stats.evictable_bytes, 0);
        let dirty = index.dirty_uploading_entries().unwrap();
        assert_eq!(dirty.len(), 1);
        assert_eq!(dirty[0].object_id, 2);
        assert_eq!(dirty[0].payload_key, b"payload/2.object".to_vec());
        assert_eq!(dirty[0].payload_len, 20);
        assert_eq!(dirty[0].lifecycle, LocalPayloadLifecycleState::Uploading);
    }

    #[test]
    fn failed_upload_requeues_to_dirty_tail_with_expected_state_accounting() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let db_path = temp.path().join("cache.redb");
        let index = open_index(&db_path);

        upsert_dirty(&index, 1, 10);
        upsert_dirty(&index, 2, 20);

        index.mark_uploading(1).unwrap();
        index.mark_upload_failed(1).unwrap();
        let dirty_after_failure = index.dirty_uploading_entries().unwrap();
        assert_eq!(
            dirty_after_failure
                .iter()
                .map(|entry| (entry.object_id, entry.lifecycle))
                .collect::<Vec<_>>(),
            vec![
                (2, LocalPayloadLifecycleState::Dirty),
                (1, LocalPayloadLifecycleState::Dirty)
            ]
        );

        index.mark_uploading(2).unwrap();
        let dirty_with_inflight = index.dirty_uploading_entries().unwrap();
        assert_eq!(
            dirty_with_inflight
                .iter()
                .map(|entry| (entry.object_id, entry.lifecycle))
                .collect::<Vec<_>>(),
            vec![
                (2, LocalPayloadLifecycleState::Uploading),
                (1, LocalPayloadLifecycleState::Dirty)
            ]
        );

        index.mark_uploaded(2).unwrap();
        let dirty_after_upload = index.dirty_uploading_entries().unwrap();
        assert_eq!(
            dirty_after_upload
                .iter()
                .map(|entry| (entry.object_id, entry.lifecycle))
                .collect::<Vec<_>>(),
            vec![(1, LocalPayloadLifecycleState::Dirty)]
        );

        let stats = index.stats().unwrap();
        assert_eq!(stats.current_bytes, 30);
        assert_eq!(stats.dirty_bytes, 10);
        assert_eq!(stats.evictable_bytes, 20);
    }

    #[test]
    fn remove_while_uploading_clears_entry_and_prevents_requeue() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let db_path = temp.path().join("cache.redb");
        let index = open_index(&db_path);

        upsert_dirty(&index, 42, 16);
        index.mark_uploading(42).unwrap();
        index.remove(42).unwrap();

        // A stale upload-failed callback after removal must be a no-op.
        index.mark_upload_failed(42).unwrap();

        assert!(index.get_entry(42).unwrap().is_none());
        assert!(
            index.dirty_uploading_entries().unwrap().is_empty(),
            "removed uploading entry should not remain in replay queue"
        );
        let stats = index.stats().unwrap();
        assert_eq!(stats.current_bytes, 0);
        assert_eq!(stats.dirty_bytes, 0);
        assert_eq!(stats.evictable_bytes, 0);
    }

    #[test]
    fn dirty_and_access_page_apis_allow_chunked_iteration() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let db_path = temp.path().join("cache.redb");
        let index = open_index(&db_path);

        for id in 1..=5 {
            upsert_dirty(&index, id, 1);
        }

        let page1 = index.dirty_uploading_entries_page(None, 2).unwrap();
        let cursor = page1.last().map(|entry| entry.dirty_order);
        let page2 = index.dirty_uploading_entries_page(cursor, 2).unwrap();
        assert_eq!(
            page1
                .iter()
                .map(|entry| entry.object_id)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_eq!(
            page2
                .iter()
                .map(|entry| entry.object_id)
                .collect::<Vec<_>>(),
            vec![3, 4]
        );

        let access1 = index.access_order_page(None, 3).unwrap();
        let access_cursor = access1.last().map(|(_, seq)| *seq);
        let access2 = index.access_order_page(access_cursor, 3).unwrap();
        assert_eq!(
            access1.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert_eq!(
            access2.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            vec![4, 5]
        );
    }

    #[test]
    fn touch_access_if_stale_skips_hot_retouches() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let db_path = temp.path().join("cache.redb");
        let index = open_index(&db_path);

        upsert_dirty(&index, 10, 5);
        upsert_uploaded(&index, 11, 5);
        assert_eq!(index.access_order_object_ids().unwrap(), vec![10, 11]);

        assert!(
            index
                .touch_access_if_stale(10, Duration::from_secs(60))
                .unwrap()
        );
        assert_eq!(index.access_order_object_ids().unwrap(), vec![11, 10]);

        assert!(
            !index
                .touch_access_if_stale(10, Duration::from_secs(60))
                .unwrap()
        );
        assert_eq!(index.access_order_object_ids().unwrap(), vec![11, 10]);
    }

    #[test]
    fn index_persists_origin_upload_state_and_last_access_across_reopen() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let db_path = temp.path().join("cache.redb");
        let index = open_index(&db_path);

        index
            .upsert(CacheIndexUpsert {
                object_id: 99,
                payload_key: b"payload/99.object".to_vec(),
                payload_len: 9,
                lifecycle: LocalPayloadLifecycleState::Dirty,
                origin: LocalPayloadOrigin::Local,
                upload_state: LocalPayloadUploadState::Pending,
                evictable: false,
            })
            .unwrap();
        let before_touch = index.get_entry(99).unwrap().unwrap();
        assert_eq!(before_touch.origin, LocalPayloadOrigin::Local);
        assert_eq!(before_touch.upload_state, LocalPayloadUploadState::Pending);
        assert!(before_touch.last_access_unix_millis > 0);

        std::thread::sleep(Duration::from_millis(1));
        index.touch_access(99).unwrap();
        let after_touch = index.get_entry(99).unwrap().unwrap();
        assert!(after_touch.last_access_unix_millis >= before_touch.last_access_unix_millis);

        drop(index);

        let reopened = open_index(&db_path);
        let reopened_entry = reopened.get_entry(99).unwrap().unwrap();
        assert_eq!(reopened_entry.origin, LocalPayloadOrigin::Local);
        assert_eq!(
            reopened_entry.upload_state,
            LocalPayloadUploadState::Pending
        );
        assert_eq!(
            reopened_entry.last_access_unix_millis,
            after_touch.last_access_unix_millis
        );
    }

    #[test]
    fn allocate_sequence_recovers_missing_sequence_counter() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let db_path = temp.path().join("cache.redb");
        let index = open_index(&db_path);

        let txn = index.db.begin_write().unwrap();
        {
            let mut counters = txn.open_table(COUNTERS_TABLE).unwrap();
            counters.remove(COUNTER_NEXT_ACCESS_SEQ).unwrap();
        }
        txn.commit().unwrap();

        upsert_uploaded(&index, 55, 5);
        let entry = index.get_entry(55).unwrap().unwrap();
        assert_eq!(entry.access_order, 0);
    }

    #[test]
    fn touch_access_if_stale_many_batches_unique_ids() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let db_path = temp.path().join("cache.redb");
        let index = open_index(&db_path);

        upsert_uploaded(&index, 1, 5);
        upsert_uploaded(&index, 2, 5);
        upsert_uploaded(&index, 3, 5);
        assert_eq!(index.access_order_object_ids().unwrap(), vec![1, 2, 3]);

        assert_eq!(
            index.touch_access_many(&[3, 3, 1], Duration::ZERO).unwrap(),
            2
        );
        assert_eq!(index.access_order_object_ids().unwrap(), vec![2, 3, 1]);

        assert_eq!(
            index
                .touch_access_many(&[3, 1], Duration::from_secs(60))
                .unwrap(),
            0
        );
        assert_eq!(index.access_order_object_ids().unwrap(), vec![2, 3, 1]);
    }

    #[test]
    fn touch_tracking_lru_is_bounded() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let db_path = temp.path().join("cache.redb");
        let index = open_index(&db_path);

        let count = TOUCH_ACCESS_LRU_CAPACITY + 32;
        for object_id in 0..count {
            assert!(
                index
                    .touch_access_if_stale(object_id as u64, Duration::ZERO)
                    .unwrap()
            );
        }

        assert_eq!(index.touch_lru_len(), TOUCH_ACCESS_LRU_CAPACITY);
    }

    #[test]
    fn missing_access_order_cannot_overwrite_eviction_readiness() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let index = open_index(&temp.path().join("cache.redb"));
        upsert_dirty(&index, 42, 10);
        // Simulate a decoded non-scratch row without a usable sequence.
        let txn = index.db.begin_write().unwrap();
        {
            let mut payloads = txn.open_table(PAYLOAD_OBJECTS_TABLE).unwrap();
            let mut entry = read_entry_write(&payloads, 42).unwrap().unwrap();
            txn.open_table(ACCESS_ORDER_TABLE)
                .unwrap()
                .remove(entry.access_order)
                .unwrap();
            entry.access_order = NO_ACCESS_ORDER;
            payloads
                .insert(42, encode_entry(&entry).unwrap().as_slice())
                .unwrap();
        }
        txn.commit().unwrap();

        index.mark_uploaded(42).unwrap();
        {
            let txn = index.db.begin_read().unwrap();
            let eviction = txn.open_table(EVICTION_ORDER_TABLE).unwrap();
            assert_eq!(eviction.get(EVICTION_READY).unwrap().unwrap().value(), 1);
        }
        assert!(index.access_order_object_ids().unwrap().is_empty());
        assert_eq!(index.last_eviction_order().unwrap(), None);

        index.touch_access(42).unwrap();
        assert_eq!(index.access_order_object_ids().unwrap(), vec![42]);
        assert_eq!(
            index.eviction_candidates_page(None, 1).unwrap()[0].object_id,
            42
        );
    }

    #[test]
    fn reopen_repairs_legacy_missing_and_stale_eviction_links() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let path = temp.path().join("cache.redb");
        let index = open_index(&path);
        upsert_dirty(&index, 1, 10);
        upsert_uploaded(&index, 2, 10);
        let seq = index.get_entry(1).unwrap().unwrap().access_order;
        let txn = index.db.begin_write().unwrap();
        txn.delete_table(EVICTION_ORDER_TABLE).unwrap();
        txn.open_table(COUNTERS_TABLE)
            .unwrap()
            .insert(COUNTER_SCRATCH_EXCLUDED_FROM_ACCESS_ORDER, 1)
            .unwrap();
        txn.commit().unwrap();
        drop(index);
        SCHEMA_ROWS_VISITED.set(0);
        let index = open_index(&path);
        assert_eq!(SCHEMA_ROWS_VISITED.get(), 2);
        assert_eq!(
            index.eviction_candidates_page(None, 1).unwrap()[0].object_id,
            2
        );
        // A replaced table of the same length lacks the readiness row.
        let txn = index.db.begin_write().unwrap();
        txn.delete_table(EVICTION_ORDER_TABLE).unwrap();
        txn.open_table(EVICTION_ORDER_TABLE)
            .unwrap()
            .insert(seq, 1)
            .unwrap();
        txn.commit().unwrap();
        drop(index);
        let index = open_index(&path);
        let page = index.eviction_candidates_page_stats(None, 1).unwrap();
        assert_eq!(page.entries[0].object_id, 2);
        assert_eq!(page.scanned_rows, 1);
        assert_eq!(index.access_order_object_ids().unwrap(), vec![1, 2]);
    }

    #[test]
    fn legacy_upload_and_remove_without_sequence_or_byte_changes() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let path = temp.path().join("cache.redb");
        let index = open_index(&path);
        upsert_dirty(&index, 1, 0);
        upsert_uploaded(&index, 2, 0);
        index
            .upsert(CacheIndexUpsert {
                object_id: 3,
                payload_key: b"zero".to_vec(),
                payload_len: 0,
                lifecycle: LocalPayloadLifecycleState::Uploaded,
                origin: LocalPayloadOrigin::Local,
                upload_state: LocalPayloadUploadState::None,
                evictable: false,
            })
            .unwrap();
        let stale = index.get_entry(2).unwrap().unwrap().access_order;
        // Reproduce the legacy writable open, then mark_uploaded on a dirty
        // and an already uploaded row, and remove the old candidate. The
        // legacy writer knows nothing about the derived table.
        let txn = index.db.begin_write().unwrap();
        {
            let mut counters = txn.open_table(COUNTERS_TABLE).unwrap();
            assert_eq!(
                required_counter(&counters, COUNTER_SCRATCH_EXCLUDED_FROM_ACCESS_ORDER).unwrap(),
                0
            );
            counters
                .insert(COUNTER_SCRATCH_EXCLUDED_FROM_ACCESS_ORDER, 1)
                .unwrap();
            let mut payloads = txn.open_table(PAYLOAD_OBJECTS_TABLE).unwrap();
            for id in [1, 3] {
                let mut entry = read_entry_write(&payloads, id).unwrap().unwrap();
                if let Some(seq) = entry.dirty_order.take() {
                    txn.open_table(DIRTY_ORDER_TABLE)
                        .unwrap()
                        .remove(seq)
                        .unwrap();
                }
                entry.lifecycle = LocalPayloadLifecycleState::Uploaded;
                entry.upload_state = LocalPayloadUploadState::None;
                entry.evictable = true;
                payloads
                    .insert(id, encode_entry(&entry).unwrap().as_slice())
                    .unwrap();
            }
            payloads.remove(2).unwrap();
            txn.open_table(ACCESS_ORDER_TABLE)
                .unwrap()
                .remove(stale)
                .unwrap();
        }
        txn.commit().unwrap();
        drop(index);

        let index = open_index(&path);
        let page = index.eviction_candidates_page_stats(None, 8).unwrap();
        assert_eq!(
            page.entries
                .iter()
                .map(|entry| entry.object_id)
                .collect::<Vec<_>>(),
            vec![1, 3]
        );
        assert_eq!(page.scanned_rows, 2);
        assert_eq!(index.dirty_object_count().unwrap(), 0);
        drop(index);
        SCHEMA_ROWS_VISITED.set(0);
        let index = open_index(&path);
        index.remove_batch(&[1, 3]).unwrap();
        assert_eq!(index.last_eviction_order().unwrap(), None);
        assert_eq!(
            index
                .eviction_candidates_page_stats(None, 8)
                .unwrap()
                .scanned_rows,
            0
        );
        assert_eq!(SCHEMA_ROWS_VISITED.get(), 0);
    }

    #[test]
    fn eviction_skips_dirty_prefix_on_reopen_and_transitions() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let path = temp.path().join("cache.redb");
        let index = open_index(&path);
        for id in 1..=64 {
            upsert_dirty(&index, id, 1);
        }
        upsert_uploaded(&index, 65, 1);
        SCHEMA_ROWS_VISITED.set(0);
        drop(index);
        let index = open_index(&path);
        let page = index.eviction_candidates_page_stats(None, 1).unwrap();
        assert_eq!(page.entries[0].object_id, 65);
        assert_eq!(SCHEMA_ROWS_VISITED.get(), 0);
        assert_eq!(page.scanned_rows, 1);
        index.mark_uploading(1).unwrap();
        index.mark_uploaded(1).unwrap();
        assert_eq!(
            index.eviction_candidates_page(None, 1).unwrap()[0].object_id,
            1
        );
        upsert_dirty(&index, 1, 1);
        index.remove_batch(&[65]).unwrap();
        assert_eq!(
            index
                .eviction_candidates_page_stats(None, 1)
                .unwrap()
                .scanned_rows,
            0
        );
    }

    #[test]
    fn eviction_candidates_filter_to_uploaded_evictable_rows() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let db_path = temp.path().join("cache.redb");
        let index = open_index(&db_path);

        upsert_uploaded(&index, 1, 10);
        upsert_dirty(&index, 2, 20);
        upsert_uploaded(&index, 3, 30);
        index.mark_uploading(2).unwrap();

        let ids = index
            .eviction_candidates_page(None, 16)
            .unwrap()
            .into_iter()
            .map(|entry| entry.object_id)
            .collect::<Vec<_>>();
        assert_eq!(ids, vec![1, 3]);

        index.touch_access(1).unwrap();
        let ids_after_touch = index
            .eviction_candidates_page(None, 16)
            .unwrap()
            .into_iter()
            .map(|entry| entry.object_id)
            .collect::<Vec<_>>();
        assert_eq!(ids_after_touch, vec![3, 1]);

        let page = index.eviction_candidates_page_stats(None, 16).unwrap();
        assert_eq!(page.skipped_non_evictable, 0);
        assert_eq!(page.scanned_rows, 2);
    }

    #[test]
    fn eviction_candidates_support_cursor_paging() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let db_path = temp.path().join("cache.redb");
        let index = open_index(&db_path);

        upsert_uploaded(&index, 10, 1);
        upsert_uploaded(&index, 11, 1);
        upsert_uploaded(&index, 12, 1);

        let page1 = index.eviction_candidates_page(None, 2).unwrap();
        assert_eq!(page1.len(), 2);
        let cursor = page1.last().map(|entry| entry.access_order);
        let page2 = index.eviction_candidates_page(cursor, 2).unwrap();
        assert_eq!(page2.len(), 1);
        assert_eq!(
            page1
                .iter()
                .chain(page2.iter())
                .map(|entry| entry.object_id)
                .collect::<Vec<_>>(),
            vec![10, 11, 12]
        );
    }

    #[test]
    fn eviction_candidate_scan_page_bounds_scans_and_advances_over_skipped_rows() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let db_path = temp.path().join("cache.redb");
        let index = open_index(&db_path);

        upsert_dirty(&index, 1, 10);
        upsert_dirty(&index, 2, 20);
        upsert_uploaded(&index, 3, 30);
        index
            .upsert(CacheIndexUpsert {
                object_id: 4,
                payload_key: b"payload/4.object".to_vec(),
                payload_len: 40,
                lifecycle: LocalPayloadLifecycleState::Uploaded,
                origin: LocalPayloadOrigin::Downloaded,
                upload_state: LocalPayloadUploadState::None,
                evictable: false,
            })
            .unwrap();

        let first = index.eviction_candidates_scan_page(None, 2).unwrap();
        assert!(first.entries.is_empty());
        assert!(first.scanned_rows <= 2);
        assert_eq!(
            first.next_cursor,
            Some(index.get_entry(2).unwrap().unwrap().access_order)
        );

        let second = index
            .eviction_candidates_scan_page(first.next_cursor, 2)
            .unwrap();
        assert!(second.scanned_rows <= 2);
        assert_eq!(
            second.next_cursor,
            Some(index.get_entry(4).unwrap().unwrap().access_order)
        );
        assert_eq!(second.skipped_non_evictable, 1);
        assert_eq!(
            second
                .entries
                .iter()
                .map(|entry| entry.object_id)
                .collect::<Vec<_>>(),
            vec![3]
        );
    }

    #[test]
    fn scratch_rows_are_excluded_from_access_order_and_eviction_scans() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-scratch-index-");
        let db_path = temp.path().join("cache.redb");
        let index = open_index(&db_path);

        let before_scratch: Vec<_> = (1..=500)
            .map(|object_id| CacheIndexUpsert {
                object_id,
                payload_key: format!("payload/{object_id}.object").into_bytes(),
                payload_len: if object_id % 10 == 0 { 0 } else { 8 },
                lifecycle: LocalPayloadLifecycleState::Uploaded,
                origin: LocalPayloadOrigin::Scratch,
                upload_state: LocalPayloadUploadState::None,
                evictable: false,
            })
            .collect();
        index.upsert_many(&before_scratch).unwrap();

        upsert_uploaded(&index, 1_001, 16);
        upsert_uploaded(&index, 1_002, 24);
        upsert_uploaded(&index, 1_003, 32);

        for object_id in 2_001..=2_500 {
            upsert_scratch(&index, object_id, if object_id % 10 == 0 { 0 } else { 8 });
        }

        assert!(index.contains(1).unwrap());
        assert!(!index.contains(999_999).unwrap());
        let before = index.get_entry(1).unwrap().unwrap();
        index.touch_access(1).unwrap();
        assert_eq!(
            index.get_entry(1).unwrap().unwrap().last_access_unix_millis,
            before.last_access_unix_millis
        );
        index
            .touch_access_many(&[500, 2_001, 2_500], Duration::ZERO)
            .unwrap();

        let stats = index.stats().unwrap();
        let expected_scratch_bytes = 900 * 8;
        assert_eq!(stats.scratch_bytes, expected_scratch_bytes);
        assert_eq!(stats.budgeted_bytes(), 72);
        assert_eq!(stats.evictable_bytes, 72);
        assert_eq!(stats.dirty_bytes, 0);

        assert_eq!(
            index.access_order_object_ids().unwrap(),
            vec![1_001, 1_002, 1_003]
        );
        let page = index.eviction_candidates_page_stats(None, 64).unwrap();
        assert_eq!(page.scanned_rows, 3);
        assert_eq!(page.skipped_non_evictable, 0);
        assert_eq!(
            page.entries
                .iter()
                .map(|entry| entry.object_id)
                .collect::<Vec<_>>(),
            vec![1_001, 1_002, 1_003]
        );

        let scan_page = index.eviction_candidates_scan_page(None, 64).unwrap();
        assert_eq!(scan_page.scanned_rows, 3);
        assert_eq!(scan_page.skipped_non_evictable, 0);

        let all_ids = index.all_object_ids().unwrap();
        assert_eq!(all_ids.len(), 1_003);
        assert_eq!(all_ids[0], 1);
        assert_eq!(all_ids[500], 1_001);
        assert_eq!(all_ids[1_002], 2_500);
        let page1 = index.object_ids_page(None, 502).unwrap();
        let page2 = index.object_ids_page(page1.last().copied(), 600).unwrap();
        assert_eq!(page1.len() + page2.len(), 1_003);
        assert_eq!(page2[0], 1_003);

        // Removing scratch rows via single and batch paths preserves tracked access_order links
        // (including sequence 0) and reconciles scratch_bytes back to zero.
        index.remove(1).unwrap();
        let batch_remove: Vec<_> = (2..=500).chain(2_001..=2_500).collect();
        index.remove_batch(&batch_remove).unwrap();

        assert_eq!(
            index.access_order_object_ids().unwrap(),
            vec![1_001, 1_002, 1_003]
        );
        let after_stats = index.stats().unwrap();
        assert_eq!(after_stats.scratch_bytes, 0);
        assert_eq!(after_stats.budgeted_bytes(), 72);
        assert_eq!(index.all_object_ids().unwrap(), vec![1_001, 1_002, 1_003]);
    }

    #[test]
    fn existing_index_with_scratch_rows_in_access_order_migrates_on_open() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-scratch-migrate-");
        let db_path = temp.path().join("cache.redb");
        let raw_tracked_1;
        {
            let index = open_index(&db_path);
            upsert_uploaded(&index, 1, 10);
            upsert_uploaded(&index, 2, 20);
            upsert_scratch(&index, 100, 30);
            upsert_scratch(&index, 101, 0);

            let txn = index.db.begin_write().unwrap();
            {
                let mut payloads = txn.open_table(PAYLOAD_OBJECTS_TABLE).unwrap();
                let mut access_order = txn.open_table(ACCESS_ORDER_TABLE).unwrap();
                let mut counters = txn.open_table(COUNTERS_TABLE).unwrap();

                raw_tracked_1 = payloads.get(1).unwrap().unwrap().value().to_vec();
                counters
                    .remove(COUNTER_SCRATCH_EXCLUDED_FROM_ACCESS_ORDER)
                    .unwrap();

                for (object_id, seq) in [(100_u64, 2_u64), (101_u64, 3_u64)] {
                    let mut entry = read_entry_write(&payloads, object_id).unwrap().unwrap();
                    entry.access_order = seq;
                    let encoded = encode_entry(&entry).unwrap();
                    payloads.insert(object_id, encoded.as_slice()).unwrap();
                    access_order.insert(seq, object_id).unwrap();
                }
                counters.insert(COUNTER_NEXT_ACCESS_SEQ, 4_u64).unwrap();
            }
            txn.commit().unwrap();
        }

        let reopened = open_index(&db_path);
        assert_eq!(reopened.access_order_object_ids().unwrap(), vec![1, 2]);
        assert_eq!(reopened.all_object_ids().unwrap(), vec![1, 2, 100, 101]);

        let page = reopened.eviction_candidates_page_stats(None, 64).unwrap();
        assert_eq!(page.scanned_rows, 2);
        assert_eq!(page.skipped_non_evictable, 0);
        assert_eq!(
            page.entries
                .iter()
                .map(|entry| entry.object_id)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );

        let stats = reopened.stats().unwrap();
        assert_eq!(stats.current_bytes, 60);
        assert_eq!(stats.scratch_bytes, 30);
        assert_eq!(stats.dirty_bytes, 0);
        assert_eq!(stats.evictable_bytes, 30);

        {
            let txn = reopened.db.begin_read().unwrap();
            let payloads = txn.open_table(PAYLOAD_OBJECTS_TABLE).unwrap();
            assert_eq!(
                payloads.get(1).unwrap().unwrap().value(),
                raw_tracked_1.as_slice()
            );
            assert_eq!(reopened.get_entry(100).unwrap().unwrap().access_order, 2);
            assert_eq!(reopened.get_entry(101).unwrap().unwrap().access_order, 3);
        }
        drop(reopened);

        // Reopening again stays idempotent.
        let reopened_twice = open_index(&db_path);
        assert_eq!(
            reopened_twice.access_order_object_ids().unwrap(),
            vec![1, 2]
        );
        assert_eq!(reopened_twice.stats().unwrap(), stats);

        // Post-migration transitions on legacy scratch rows work without access-order mismatches.
        reopened_twice.touch_access(100).unwrap();
        assert_eq!(
            reopened_twice.access_order_object_ids().unwrap(),
            vec![1, 2]
        );
        reopened_twice.remove(101).unwrap();
        reopened_twice.mark_uploading(100).unwrap();
        reopened_twice.mark_uploaded(100).unwrap();
        assert_eq!(
            reopened_twice.access_order_object_ids().unwrap(),
            vec![1, 2, 100]
        );
        assert_eq!(reopened_twice.stats().unwrap().scratch_bytes, 0);
    }

    #[test]
    fn stray_scratch_access_links_written_after_migration_are_dropped_on_transition() {
        // An older binary can reopen a migrated index and relink a scratch row.
        let temp = studiofs_test_support::workspace_target_tempdir("test-scratch-stray-link-");
        let db_path = temp.path().join("cache.redb");
        let index = open_index(&db_path);
        upsert_uploaded(&index, 1, 10);
        upsert_scratch(&index, 100, 30);
        upsert_scratch(&index, 101, 40);
        {
            let txn = index.db.begin_write().unwrap();
            {
                let mut payloads = txn.open_table(PAYLOAD_OBJECTS_TABLE).unwrap();
                let mut access_order = txn.open_table(ACCESS_ORDER_TABLE).unwrap();
                let mut counters = txn.open_table(COUNTERS_TABLE).unwrap();
                for (object_id, seq) in [(100_u64, 2_u64), (101_u64, 3_u64)] {
                    let mut entry = read_entry_write(&payloads, object_id).unwrap().unwrap();
                    entry.access_order = seq;
                    let encoded = encode_entry(&entry).unwrap();
                    payloads.insert(object_id, encoded.as_slice()).unwrap();
                    access_order.insert(seq, object_id).unwrap();
                }
                counters.insert(COUNTER_NEXT_ACCESS_SEQ, 4_u64).unwrap();
            }
            txn.commit().unwrap();
        }

        index.mark_uploading(100).unwrap();
        index.remove(101).unwrap();

        assert_eq!(index.access_order_object_ids().unwrap(), vec![1, 100]);
        let page = index.eviction_candidates_page_stats(None, 64).unwrap();
        assert_eq!(page.scanned_rows, 1);
    }

    #[test]
    fn promoting_scratch_rows_via_mark_uploading_joins_access_order_and_becomes_evictable() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-scratch-promote-");
        let db_path = temp.path().join("cache.redb");
        let index = open_index(&db_path);

        upsert_scratch(&index, 101, 12);
        upsert_scratch(&index, 102, 24);
        upsert_scratch(&index, 103, 36);

        let initial_page = index.eviction_candidates_page_stats(None, 64).unwrap();
        assert_eq!(initial_page.scanned_rows, 0);

        // Direct mark_uploaded on a Scratch row must be a no-op.
        index.mark_uploaded(103).unwrap();
        let entry_103 = index.get_entry(103).unwrap().unwrap();
        assert_eq!(entry_103.origin, LocalPayloadOrigin::Scratch);
        assert!(!entry_103.evictable);
        assert_eq!(index.stats().unwrap().scratch_bytes, 72);
        assert_eq!(
            index
                .eviction_candidates_page_stats(None, 64)
                .unwrap()
                .scanned_rows,
            0
        );

        let order_101 = index.mark_uploading_with_order(101).unwrap();
        let order_102 = index.mark_uploading_with_order(102).unwrap();
        assert!(order_101.is_some());
        assert!(order_102.is_some());

        let promoted_101 = index.get_entry(101).unwrap().unwrap();
        let promoted_102 = index.get_entry(102).unwrap().unwrap();
        assert_eq!(promoted_101.origin, LocalPayloadOrigin::Local);
        assert_eq!(promoted_102.origin, LocalPayloadOrigin::Local);
        assert_ne!(promoted_101.access_order, NO_ACCESS_ORDER);
        assert_ne!(promoted_102.access_order, NO_ACCESS_ORDER);
        assert_ne!(promoted_101.access_order, promoted_102.access_order);
        assert_eq!(index.access_order_object_ids().unwrap(), vec![101, 102]);
        assert_eq!(
            index
                .dirty_uploading_entries()
                .unwrap()
                .into_iter()
                .map(|entry| entry.object_id)
                .collect::<Vec<_>>(),
            vec![101, 102]
        );
        assert_eq!(index.stats().unwrap().scratch_bytes, 36);
        assert_eq!(index.stats().unwrap().dirty_bytes, 36);

        index.mark_uploaded(101).unwrap();
        index.mark_uploaded(102).unwrap();

        let page = index.eviction_candidates_page_stats(None, 64).unwrap();
        assert_eq!(page.scanned_rows, 2);
        assert_eq!(page.skipped_non_evictable, 0);
        assert_eq!(
            page.entries
                .iter()
                .map(|entry| entry.object_id)
                .collect::<Vec<_>>(),
            vec![101, 102]
        );
    }

    #[test]
    fn scratch_object_ids_and_mark_scratch_dirty_transition_accounting() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-scratch-dirty-");
        let index = CacheIndex::open(temp.path().join("index.redb")).unwrap();
        upsert_scratch(&index, 201, 16);
        upsert_scratch(&index, 202, 24);
        assert_eq!(index.scratch_object_ids().unwrap(), vec![201, 202]);
        let before = index.stats().unwrap();
        assert_eq!(before.scratch_bytes, 40);
        assert_eq!(before.dirty_bytes, 0);

        assert!(index.mark_scratch_dirty(201).unwrap());
        assert!(!index.mark_scratch_dirty(201).unwrap());
        assert!(!index.mark_scratch_dirty(999).unwrap());

        assert_eq!(index.scratch_object_ids().unwrap(), vec![202]);
        let after = index.stats().unwrap();
        assert_eq!(after.scratch_bytes, 24);
        assert_eq!(after.dirty_bytes, 16);
    }

    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    #[test]
    fn redb_access_payload_index_preserves_protocol_conflict() {
        let dir = studiofs_test_support::workspace_target_tempdir("redb-index-protocol-");
        let path = dir.path().join("index.redb");
        let writer = CacheIndex::open(&path).unwrap();
        #[cfg(not(windows))]
        let before = std::fs::read(&path).unwrap();
        assert!(matches!(
            CacheIndex::open(&path),
            Err(CacheIndexError::DatabaseBusy)
        ));
        assert!(matches!(
            CacheIndex::read_status(&path),
            Err(CacheIndexError::DatabaseBusy)
        ));
        #[cfg(not(windows))]
        assert_eq!(std::fs::read(&path).unwrap(), before);
        drop(writer);

        let before = std::fs::read(&path).unwrap();
        let holder = studiofs_test_support::hold_foreign_redb_lock_protocol(&path).unwrap();
        assert!(matches!(
            CacheIndex::read_status(&path),
            Err(CacheIndexError::LockProtocolMismatch)
        ));
        assert!(matches!(
            CacheIndex::open(&path),
            Err(CacheIndexError::LockProtocolMismatch)
        ));
        assert!(matches!(
            CacheIndex::upgrade_existing(&path),
            Err(CacheIndexError::LockProtocolMismatch)
        ));
        assert_eq!(std::fs::read(&path).unwrap(), before);
        drop(holder);

        assert_eq!(CacheIndex::read_status(&path).unwrap().1, 0);
        assert_eq!(std::fs::read(&path).unwrap(), before);
        drop(CacheIndex::open(&path).unwrap());
    }

    #[test]
    fn redb_access_payload_index_open_initializes_a_zero_byte_file() {
        let dir = studiofs_test_support::workspace_target_tempdir("redb-index-zero-byte-");
        let path = dir.path().join("index.redb");
        std::fs::write(&path, b"").unwrap();
        assert!(CacheIndex::read_status(&path).is_err());
        assert!(CacheIndex::upgrade_existing(&path).is_err());
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 0);

        let index = CacheIndex::open(&path).unwrap();
        assert_eq!(index.dirty_object_count().unwrap(), 0);
    }

    #[test]
    fn redb_access_read_status_supports_legacy_format_one_index_without_rewriting() {
        let dir = studiofs_test_support::workspace_target_tempdir("redb-index-legacy-status-");
        let path = dir.path().join("index.redb");
        let db = Database::create(&path).unwrap();
        let txn = db.begin_write().unwrap();
        {
            let _ = txn.open_table(PAYLOAD_OBJECTS_TABLE).unwrap();
            let _ = txn.open_table(DIRTY_ORDER_TABLE).unwrap();
            let _ = txn.open_table(ACCESS_ORDER_TABLE).unwrap();
            let mut counters = txn.open_table(COUNTERS_TABLE).unwrap();
            counters
                .insert(COUNTER_INDEX_FORMAT, LEGACY_INDEX_FORMAT_VERSION)
                .unwrap();
            counters.insert(COUNTER_CURRENT_BYTES, 128).unwrap();
            counters.insert(COUNTER_DIRTY_BYTES, 64).unwrap();
            counters.insert(COUNTER_EVICTABLE_BYTES, 64).unwrap();
        }
        txn.commit().unwrap();
        drop(db);

        let before = std::fs::read(&path).unwrap();
        let (stats, pending) = CacheIndex::read_status(&path).unwrap();
        assert_eq!(stats.current_bytes, 128);
        assert_eq!(stats.scratch_bytes, 0);
        assert_eq!(stats.dirty_bytes, 64);
        assert_eq!(stats.evictable_bytes, 64);
        assert_eq!(pending, 0);
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }
}
