use super::*;

// ─── Table Definitions ──────────────────────────────────────────────────────

/// Format info: "format" -> JSON bytes
pub(super) const SETTINGS_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("settings");

/// Mount-local last-good ignore rule sources, excluded from replication.
pub(super) const IGNORE_RULES_CACHE: TableDefinition<u8, &[u8]> =
    TableDefinition::new("ignore_rules_cache");

// Mount-local tables deliberately excluded from the replicated graph.
pub(super) const SCRATCH_INODES: TableDefinition<u64, &[u8]> =
    TableDefinition::new("scratch_inodes");
pub(super) const SCRATCH_DENTRIES: TableDefinition<&[u8], u64> =
    TableDefinition::new("scratch_dentries");
pub(super) const SCRATCH_OVERLAY: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("scratch_overlay");
pub(super) const SCRATCH_XATTRS: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("scratch_xattrs");
pub(super) const SCRATCH_SYMLINKS: TableDefinition<u64, &[u8]> =
    TableDefinition::new("scratch_symlinks");
pub(super) const SCRATCH_CONFLICTS: TableDefinition<u64, &[u8]> =
    TableDefinition::new("scratch_conflicts");
pub(super) const SCRATCH_ORPHANS: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("scratch_orphans");

/// Counters: counter_name -> u64 (as bytes)
pub(super) const COUNTERS_TABLE: TableDefinition<&str, u64> = TableDefinition::new("counters");

/// Paired local allocator state, intentionally excluded from exported snapshots.
pub(super) const LOCAL_ALLOCATOR_STATE_TABLE: TableDefinition<&str, &[u8]> =
    TableDefinition::new("local_allocator_state");

/// Inodes: ino (u64) -> InodeAttr (postcard)
pub(super) const INODES_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("inodes");

/// Remote-visible base attrs imported from checkpoint + foreign PG apply.
pub(super) const BASE_INODES_TABLE: TableDefinition<u64, &[u8]> =
    TableDefinition::new("base_inodes");

/// Explicit inode lifecycle metadata for locally durable regular files.
pub(super) const INODE_LIFECYCLE_TABLE: TableDefinition<u64, &[u8]> =
    TableDefinition::new("inode_lifecycle");

/// Recovery state for locally uploaded regular-file overlays awaiting publication.
pub(super) const PENDING_REGULAR_FILE_RECOVERY_TABLE: TableDefinition<u64, &[u8]> =
    TableDefinition::new("pending_regular_file_recovery");

/// Regular files whose next local publication replaces the peers' whole base
/// graph: set to `0` by the losing retained-restore rebase, bound to
/// the journal sequence of the resulting `PublishRegularFileBaseSlices` event
/// when authored, and cleared once that sequence is acknowledged or local inode
/// state is discarded. Local-only; 0.2.5/0.2.6 binaries ignore the table.
pub(super) const PENDING_BASE_REPLACEMENT_TABLE: TableDefinition<u64, u64> =
    TableDefinition::new("pending_base_replacement");

/// Local tombstones hiding remote-visible base attrs.
pub(super) const INODE_TOMBSTONES_TABLE: TableDefinition<u64, u8> =
    TableDefinition::new("inode_tombstones");

/// Directory entries: (parent_ino, name) as bytes -> DirEntryValue (postcard)
pub(super) const DENTRIES_TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("dentries");

/// Reverse index for serving dentries: (ino, parent_ino, name) -> marker.
pub(super) const DENTRIES_BY_INODE_TABLE: TableDefinition<&[u8], u8> =
    TableDefinition::new("dentries_by_inode");

/// Remote-visible base dentries imported from checkpoint + foreign PG apply.
pub(super) const BASE_DENTRIES_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("base_dentries");

/// Reverse index for base dentries: (ino, parent_ino, name) -> marker.
pub(super) const BASE_DENTRIES_BY_INODE_TABLE: TableDefinition<&[u8], u8> =
    TableDefinition::new("base_dentries_by_inode");

/// Case-folded index for serving dentries: (parent_ino, folded name, name) -> marker.
pub(super) const DENTRIES_BY_FOLDED_NAME_TABLE: TableDefinition<&[u8], u8> =
    TableDefinition::new("dentries_by_folded_name");

/// Case-folded index for base dentries: (parent_ino, folded name, name) -> marker.
pub(super) const BASE_DENTRIES_BY_FOLDED_NAME_TABLE: TableDefinition<&[u8], u8> =
    TableDefinition::new("base_dentries_by_folded_name");

/// A dentry table together with the secondary indexes derived from its rows.
#[derive(Clone, Copy)]
pub(super) struct DentryTables {
    pub(super) dentries: TableDefinition<'static, &'static [u8], &'static [u8]>,
    pub(super) by_inode: TableDefinition<'static, &'static [u8], u8>,
    pub(super) by_folded_name: TableDefinition<'static, &'static [u8], u8>,
}

/// Serving (overlay and mirror) dentries.
pub(super) const SERVING_DENTRY_TABLES: DentryTables = DentryTables {
    dentries: DENTRIES_TABLE,
    by_inode: DENTRIES_BY_INODE_TABLE,
    by_folded_name: DENTRIES_BY_FOLDED_NAME_TABLE,
};

/// Remote-visible base dentries.
pub(super) const BASE_DENTRY_TABLES: DentryTables = DentryTables {
    dentries: BASE_DENTRIES_TABLE,
    by_inode: BASE_DENTRIES_BY_INODE_TABLE,
    by_folded_name: BASE_DENTRIES_BY_FOLDED_NAME_TABLE,
};

/// Replay-derived merges: a directory created concurrently under an existing
/// directory's name (alias) -> the directory that kept the name (canonical).
pub(super) const DIRECTORY_ALIASES_TABLE: TableDefinition<u64, u64> =
    TableDefinition::new("directory_aliases");

/// Local tombstones hiding remote-visible base dentries.
pub(super) const DENTRY_TOMBSTONES_TABLE: TableDefinition<&[u8], u8> =
    TableDefinition::new("dentry_tombstones");

/// Compact local namespace authority retained when acknowledged events are pruned.
// ponytail: distinct removed names can accumulate; reclaim only with a proven remote-authority cutoff.
pub(super) const LOCAL_DENTRY_MUTATIONS_TABLE: TableDefinition<&[u8], u8> =
    TableDefinition::new("local_dentry_mutations");

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub(super) enum LocalDentryMutation {
    Created = 1,
    Removed = 2,
}

impl TryFrom<u8> for LocalDentryMutation {
    type Error = MetaError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Created),
            2 => Ok(Self::Removed),
            value => Err(MetaError::Storage(format!(
                "invalid local dentry mutation value: {value}"
            ))),
        }
    }
}

/// Local overlay regular-file chunk rows: (ino, chunk_id) -> RegularFileChunkState.
pub(super) const REGULAR_FILE_OVERLAY_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("regular_file_overlay");

/// Remote-visible base regular-file chunk rows: (ino, chunk_id) -> RegularFileChunkState.
pub(crate) const REGULAR_FILE_BASE_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("regular_file_base");

/// Pending overlay chunk compaction work: (ino, chunk_id) -> marker.
pub(super) const PENDING_REGULAR_FILE_COMPACTION_TABLE: TableDefinition<&[u8], u8> =
    TableDefinition::new("pending_regular_file_compaction");

pub(super) type RegularFileChunkSignature = Vec<(SliceRange, Option<PayloadRef>)>;
pub(super) type RegularFileGraphSignature = BTreeMap<ChunkId, RegularFileChunkSignature>;

/// Pending Deletions (GC): object_id (u64) -> deletion_timestamp (i64)
pub(super) const PENDING_DELETIONS_TABLE: TableDefinition<u64, i64> =
    TableDefinition::new("pending_deletions");

/// Pending create intents: ino -> CreateIntent (postcard)
pub(super) const PENDING_CREATES_TABLE: TableDefinition<u64, &[u8]> =
    TableDefinition::new("pending_creates");

/// Deferred deletes (open-unlink orphans): ino -> DeferredDeleteRecord (postcard)
pub(super) const DEFERRED_DELETES_TABLE: TableDefinition<u64, &[u8]> =
    TableDefinition::new("deferred_deletes");

/// Generic undo-log records: op_id -> UndoLogRecord (postcard)
pub(super) const UNDO_LOG_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("undo_log");
pub(super) const NEXT_UNDO_OP_ID_COUNTER: &str = "next_undo_op_id";

/// Symlink targets: ino (u64) -> target path (&[u8])
pub(super) const SYMLINKS_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("symlinks");

/// Remote-visible base symlink targets imported from checkpoint + foreign apply.
pub(super) const BASE_SYMLINKS_TABLE: TableDefinition<u64, &[u8]> =
    TableDefinition::new("base_symlinks");

/// Local tombstones hiding remote-visible base symlink targets.
pub(super) const SYMLINK_TOMBSTONES_TABLE: TableDefinition<u64, u8> =
    TableDefinition::new("symlink_tombstones");

/// Extended attributes: (ino(8) + name_bytes) -> value_bytes
pub(super) const XATTRS_TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("xattrs");

/// Remote-visible base xattrs imported from checkpoint + foreign apply.
pub(super) const BASE_XATTRS_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("base_xattrs");

/// Local tombstones hiding remote-visible base xattrs.
pub(super) const XATTR_TOMBSTONES_TABLE: TableDefinition<&[u8], u8> =
    TableDefinition::new("xattr_tombstones");

/// ACL rules: (ino(8) + principal_bytes) -> access level (u8).
pub(super) const ACL_RULES_TABLE: TableDefinition<&[u8], u8> = TableDefinition::new("acl_rules");

/// Remote-visible base ACL rules imported from checkpoint + foreign apply.
pub(super) const BASE_ACL_RULES_TABLE: TableDefinition<&[u8], u8> =
    TableDefinition::new("base_acl_rules");

/// Local tombstones hiding remote-visible base ACL rules.
pub(super) const ACL_RULE_TOMBSTONES_TABLE: TableDefinition<&[u8], u8> =
    TableDefinition::new("acl_rule_tombstones");

/// Event Log: sequence_id (u64) -> MetaEvent (postcard)
pub(super) const EVENT_LOG_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("event_log");

/// Local durable upload ledger: (volume, object, fragment) -> replication state.
pub(super) const LOCAL_UPLOAD_LEDGER_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("local_upload_ledger");

pub(super) const REMOTE_NAMESPACE_VISIBILITY_FILTER_SETTING: &str =
    "remote_namespace_visibility_filter";
pub(super) const DENTRY_BY_INODE_INDEX_VERSION_SETTING: &str = "dentry_by_inode_index_version";
/// Version 2 adds the case-folded name indexes; any other value rebuilds both.
pub(super) const CURRENT_DENTRY_BY_INODE_INDEX_VERSION: &[u8] = b"2";

/// Serializable full snapshot of redb metadata state.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, Default)]
pub struct RedbSnapshot {
    /// Settings table rows as `(key, raw_value)` pairs.
    pub settings: Vec<(String, Vec<u8>)>,
    /// Counter rows as `(name, value)` pairs.
    pub counters: Vec<(String, u64)>,
    /// Inode rows as `(ino, encoded_attr)` pairs.
    pub inodes: Vec<(u64, Vec<u8>)>,
    /// Dentry rows as `(encoded_key, encoded_value)` pairs.
    pub dentries: Vec<(Vec<u8>, Vec<u8>)>,
    #[serde(default)]
    /// Overlay regular-file chunk rows as `(ino, encoded_state)` pairs.
    pub regular_file_overlay: Vec<(u64, Vec<u8>)>,
    #[serde(default)]
    /// Base regular-file chunk rows as `(ino, encoded_state)` pairs.
    pub regular_file_base: Vec<(u64, Vec<u8>)>,
    /// Pending deletion rows as `(object_id, timestamp)` pairs.
    pub pending_deletions: Vec<(u64, i64)>,
    /// Symlink rows as `(ino, target_bytes)` pairs.
    pub symlinks: Vec<(u64, Vec<u8>)>,
    /// Xattr rows as `(encoded_key, decoded_value)` pairs.
    pub xattrs: Vec<(Vec<u8>, Vec<u8>)>,
    /// ACL rows as `(encoded_key, access_level)` pairs.
    pub acl_rules: Vec<(Vec<u8>, u8)>,
    /// Local event-log rows as `(sequence, encoded_event)` pairs.
    pub event_log: Vec<(u64, Vec<u8>)>,
    /// Compact local dentry mutation rows as `(encoded_key, status)` pairs.
    #[serde(default)]
    pub local_dentry_mutations: Vec<(Vec<u8>, u8)>,
    /// Replay-derived directory merges as `(alias_ino, canonical_ino)` pairs.
    #[serde(default)]
    pub directory_aliases: Vec<(u64, u64)>,
}

pub(crate) fn encode_dentry_key(parent: Ino, name: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(8 + name.len());
    key.extend_from_slice(&parent.to_le_bytes());
    key.extend_from_slice(name);
    key
}

pub(super) fn encode_scratch_orphan_key(timestamp_unix_ms: u64, root_old_path: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(8 + root_old_path.len());
    key.extend_from_slice(&timestamp_unix_ms.to_be_bytes());
    key.extend_from_slice(root_old_path);
    key
}

pub(super) fn encode_dentry_by_inode_key(ino: Ino, parent: Ino, name: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(16 + name.len());
    key.extend_from_slice(&ino.to_le_bytes());
    key.extend_from_slice(&parent.to_le_bytes());
    key.extend_from_slice(name);
    key
}

/// Case-folds a dentry name for case-insensitive lookup.
///
/// Two names fold equal exactly when the foreground lookup treats them as the
/// same name: ASCII names compare ignoring ASCII case, and any other name
/// compares by the Unicode lowercase of its lossy UTF-8 decoding.
pub fn fold_dentry_name(name: &[u8]) -> Cow<'_, [u8]> {
    if name.is_ascii() {
        if name.iter().any(u8::is_ascii_uppercase) {
            Cow::Owned(name.to_ascii_lowercase())
        } else {
            Cow::Borrowed(name)
        }
    } else {
        Cow::Owned(String::from_utf8_lossy(name).to_lowercase().into_bytes())
    }
}

/// The prefix shared by every stored name that folds to the same name as `name`.
///
/// Layout: parent (8 bytes LE) + folded length (4 bytes BE) + folded name. The
/// length keeps one folded name from prefixing a longer one.
pub(super) fn folded_dentry_prefix(parent: Ino, name: &[u8]) -> MetaResult<Vec<u8>> {
    let folded = fold_dentry_name(name);
    let folded_len = u32::try_from(folded.len()).map_err(|_| {
        MetaError::Storage(format!(
            "dentry name too long to index: {} folded bytes",
            folded.len()
        ))
    })?;
    let mut key = Vec::with_capacity(12 + folded.len() + name.len());
    key.extend_from_slice(&parent.to_le_bytes());
    key.extend_from_slice(&folded_len.to_be_bytes());
    key.extend_from_slice(&folded);
    Ok(key)
}

/// Encode a case-folded index key: [`folded_dentry_prefix`] + the stored name.
pub(super) fn encode_folded_dentry_key(parent: Ino, name: &[u8]) -> MetaResult<Vec<u8>> {
    let mut key = folded_dentry_prefix(parent, name)?;
    key.extend_from_slice(name);
    Ok(key)
}

fn invalid_redb_key_len(key_kind: &str, expected: &str, actual: usize) -> MetaError {
    MetaError::Storage(format!(
        "invalid redb {key_kind} key length: expected {expected}, got {actual}"
    ))
}

pub(super) fn decode_inode_prefix(key: &[u8], key_kind: &str) -> MetaResult<Ino> {
    let prefix = key
        .get(..8)
        .ok_or_else(|| invalid_redb_key_len(key_kind, "at least 8 bytes", key.len()))?;
    let mut ino_bytes = [0_u8; 8];
    ino_bytes.copy_from_slice(prefix);
    Ok(u64::from_le_bytes(ino_bytes))
}

/// Decode a dentry key back to (parent_ino, name).
pub(crate) fn decode_dentry_key(key: &[u8]) -> MetaResult<(Ino, &[u8])> {
    let parent = decode_inode_prefix(key, "dentry")?;
    let name = key
        .get(8..)
        .ok_or_else(|| invalid_redb_key_len("dentry", "at least 8 bytes", key.len()))?;
    Ok((parent, name))
}

pub(super) fn decode_dentry_by_inode_key(key: &[u8]) -> MetaResult<(Ino, Ino, &[u8])> {
    let ino = decode_inode_prefix(key, "dentry-by-inode")?;
    let parent_bytes = key
        .get(8..16)
        .ok_or_else(|| invalid_redb_key_len("dentry-by-inode", "at least 16 bytes", key.len()))?;
    let mut parent = [0_u8; 8];
    parent.copy_from_slice(parent_bytes);
    let name = key
        .get(16..)
        .ok_or_else(|| invalid_redb_key_len("dentry-by-inode", "at least 16 bytes", key.len()))?;
    Ok((ino, u64::from_le_bytes(parent), name))
}

/// The prefix for scanning all dentries of a parent inode.
pub(super) fn dentry_prefix(parent: Ino) -> [u8; 8] {
    parent.to_le_bytes()
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct BoundedPrefix8 {
    bytes: [u8; 8],
    len: usize,
}

impl AsRef<[u8]> for BoundedPrefix8 {
    fn as_ref(&self) -> &[u8] {
        &self.bytes[..self.len]
    }
}

pub(super) fn prefix_successor(prefix: &[u8; 8]) -> Option<BoundedPrefix8> {
    let mut bytes = *prefix;
    for index in (0..bytes.len()).rev() {
        if bytes[index] != u8::MAX {
            bytes[index] += 1;
            return Some(BoundedPrefix8 {
                bytes,
                len: index + 1,
            });
        }
    }
    None
}

pub(super) fn dentry_by_inode_prefix(ino: Ino) -> [u8; 8] {
    ino.to_le_bytes()
}

/// Encode a regular-file chunk key: ino (8 bytes LE) + chunk_id (8 bytes LE).
pub(super) fn encode_regular_file_chunk_key(ino: Ino, chunk_id: ChunkId) -> [u8; 16] {
    let mut buf = [0u8; 16];
    buf[..8].copy_from_slice(&ino.to_le_bytes());
    buf[8..16].copy_from_slice(&chunk_id.0.to_le_bytes());
    buf
}

/// Decode a regular-file chunk key back to (ino, chunk_id).
pub(super) fn decode_regular_file_chunk_key(key: &[u8]) -> MetaResult<(Ino, ChunkId)> {
    if key.len() != 16 {
        return Err(invalid_redb_key_len(
            "regular-file chunk",
            "exactly 16 bytes",
            key.len(),
        ));
    }

    let ino = decode_inode_prefix(key, "regular-file chunk")?;
    let mut chunk_bytes = [0_u8; 8];
    chunk_bytes.copy_from_slice(&key[8..16]);
    Ok((ino, ChunkId(u64::from_le_bytes(chunk_bytes))))
}

/// The prefix for scanning all chunk rows of an inode.
pub(super) fn regular_file_chunk_prefix(ino: Ino) -> [u8; 8] {
    ino.to_le_bytes()
}

/// Encode an xattr key: ino (8 bytes LE) + name bytes.
pub(crate) fn encode_xattr_key(ino: Ino, name: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(8 + name.len());
    key.extend_from_slice(&ino.to_le_bytes());
    key.extend_from_slice(name);
    key
}

/// The prefix for scanning all xattrs of an inode.
pub(super) fn xattr_prefix(ino: Ino) -> [u8; 8] {
    ino.to_le_bytes()
}

pub(super) fn xattr_name_from_key(key: &[u8]) -> &[u8] {
    &key[8..]
}

pub(super) const RESOURCE_FORK_XATTR_NAME: &[u8] = b"com.apple.ResourceFork";
pub(super) const RESOURCE_FORK_ENCODING_MAGIC: &[u8; 4] = b"SFRF";
pub(super) const RESOURCE_FORK_ENCODING_VERSION: u8 = 1;
pub(super) const RESOURCE_FORK_ENCODING_SCHEME_RLE: u8 = 1;
pub(super) const RESOURCE_FORK_REPEAT_RUN_THRESHOLD: usize = 4;

pub(super) fn resource_fork_checksum(bytes: &[u8]) -> u32 {
    // FNV-1a checksum for light framing validation.
    let mut hash = 0x811c_9dc5u32;
    for byte in bytes {
        hash ^= *byte as u32;
        hash = hash.wrapping_mul(0x0100_0193);
    }
    hash
}

pub(super) fn rle_compress(input: &[u8]) -> Vec<u8> {
    if input.is_empty() {
        return Vec::new();
    }

    let mut out = Vec::with_capacity(input.len());
    let mut i = 0usize;
    while i < input.len() {
        let run_byte = input[i];
        let mut run_len = 1usize;
        while i + run_len < input.len() && input[i + run_len] == run_byte && run_len < 128 {
            run_len += 1;
        }

        if run_len >= RESOURCE_FORK_REPEAT_RUN_THRESHOLD {
            out.push(0x80 | (run_len as u8 - 1));
            out.push(run_byte);
            i += run_len;
            continue;
        }

        let literal_start = i;
        let mut literal_len = run_len;
        i += run_len;
        while i < input.len() && literal_len < 128 {
            let probe_byte = input[i];
            let mut probe_run = 1usize;
            while i + probe_run < input.len()
                && input[i + probe_run] == probe_byte
                && probe_run < 128
            {
                probe_run += 1;
            }
            if probe_run >= RESOURCE_FORK_REPEAT_RUN_THRESHOLD {
                break;
            }
            let take = probe_run.min(128 - literal_len);
            literal_len += take;
            i += take;
        }
        out.push(literal_len as u8 - 1);
        out.extend_from_slice(&input[literal_start..literal_start + literal_len]);
    }

    out
}

pub(super) fn rle_decompress(input: &[u8], expected_len: usize) -> Option<Vec<u8>> {
    let initial_capacity = expected_len.min(64 * 1024);
    let mut out = Vec::with_capacity(initial_capacity);
    let mut i = 0usize;
    while i < input.len() {
        let token = input[i];
        i += 1;
        let len = ((token & 0x7f) as usize) + 1;
        if token & 0x80 != 0 {
            let value = *input.get(i)?;
            i += 1;
            out.extend(std::iter::repeat_n(value, len));
        } else {
            let end = i.checked_add(len)?;
            let literal = input.get(i..end)?;
            out.extend_from_slice(literal);
            i = end;
        }
        if out.len() > expected_len {
            return None;
        }
    }
    if out.len() == expected_len {
        Some(out)
    } else {
        None
    }
}

pub(super) fn encode_resource_fork_value_for_storage(value: &[u8]) -> Vec<u8> {
    let Ok(len_u32) = u32::try_from(value.len()) else {
        return value.to_vec();
    };
    let compressed = rle_compress(value);
    let header_len = 4 + 1 + 1 + 4 + 4;
    if compressed.len() + header_len >= value.len() {
        return value.to_vec();
    }

    let mut framed = Vec::with_capacity(header_len + compressed.len());
    framed.extend_from_slice(RESOURCE_FORK_ENCODING_MAGIC);
    framed.push(RESOURCE_FORK_ENCODING_VERSION);
    framed.push(RESOURCE_FORK_ENCODING_SCHEME_RLE);
    framed.extend_from_slice(&len_u32.to_le_bytes());
    framed.extend_from_slice(&resource_fork_checksum(value).to_le_bytes());
    framed.extend_from_slice(&compressed);
    framed
}

pub(super) fn decode_resource_fork_value_from_storage(stored: &[u8]) -> Vec<u8> {
    let header_len = 4 + 1 + 1 + 4 + 4;
    if stored.len() < header_len {
        return stored.to_vec();
    }
    if &stored[..4] != RESOURCE_FORK_ENCODING_MAGIC {
        return stored.to_vec();
    }
    if stored[4] != RESOURCE_FORK_ENCODING_VERSION || stored[5] != RESOURCE_FORK_ENCODING_SCHEME_RLE
    {
        return stored.to_vec();
    }
    let expected_len = u32::from_le_bytes([stored[6], stored[7], stored[8], stored[9]]) as usize;
    let expected_checksum = u32::from_le_bytes([stored[10], stored[11], stored[12], stored[13]]);
    let payload = &stored[header_len..];
    match rle_decompress(payload, expected_len) {
        Some(decoded) if resource_fork_checksum(&decoded) == expected_checksum => decoded,
        _ => stored.to_vec(),
    }
}

pub(super) fn decoded_resource_fork_value_size_from_storage(stored: &[u8]) -> usize {
    let header_len = 4 + 1 + 1 + 4 + 4;
    if stored.len() < header_len {
        return stored.len();
    }
    if &stored[..4] != RESOURCE_FORK_ENCODING_MAGIC {
        return stored.len();
    }
    if stored[4] != RESOURCE_FORK_ENCODING_VERSION || stored[5] != RESOURCE_FORK_ENCODING_SCHEME_RLE
    {
        return stored.len();
    }
    u32::from_le_bytes([stored[6], stored[7], stored[8], stored[9]]) as usize
}

pub(super) fn decoded_xattr_value_size_from_storage(name: &[u8], stored: &[u8]) -> usize {
    if name == RESOURCE_FORK_XATTR_NAME {
        decoded_resource_fork_value_size_from_storage(stored)
    } else {
        stored.len()
    }
}

pub(super) fn encode_xattr_value_for_storage<'a>(name: &[u8], value: &'a [u8]) -> Cow<'a, [u8]> {
    if name == RESOURCE_FORK_XATTR_NAME {
        Cow::Owned(encode_resource_fork_value_for_storage(value))
    } else {
        Cow::Borrowed(value)
    }
}

pub(super) fn decode_xattr_value_from_storage(name: &[u8], stored: &[u8]) -> Vec<u8> {
    if name == RESOURCE_FORK_XATTR_NAME {
        decode_resource_fork_value_from_storage(stored)
    } else {
        stored.to_vec()
    }
}

pub(super) fn decode_xattr_value_from_storage_owned(name: &[u8], stored: Vec<u8>) -> Vec<u8> {
    if name == RESOURCE_FORK_XATTR_NAME {
        decode_resource_fork_value_from_storage(stored.as_slice())
    } else {
        stored
    }
}

pub(crate) fn encode_acl_rule_key(ino: Ino, principal: &str) -> Vec<u8> {
    let principal_bytes = principal.as_bytes();
    let mut key = Vec::with_capacity(8 + principal_bytes.len());
    key.extend_from_slice(&ino.to_le_bytes());
    key.extend_from_slice(principal_bytes);
    key
}

pub(super) fn acl_rule_prefix(ino: Ino) -> [u8; 8] {
    ino.to_le_bytes()
}

// ─── Postcard helpers ────────────────────────────────────────────────────────

pub(super) fn encode<T: serde::Serialize>(val: &T) -> MetaResult<Vec<u8>> {
    postcard::to_stdvec(val).map_err(|e| MetaError::Serialization(e.to_string()))
}

pub(super) fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> MetaResult<T> {
    postcard::from_bytes(bytes).map_err(|e| MetaError::Serialization(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_dentry_key_rejects_short_key() {
        let err = decode_dentry_key(&[1, 2, 3, 4]).expect_err("short key must fail");
        assert!(matches!(
            err,
            MetaError::Storage(message)
                if message.contains("invalid redb dentry key length")
        ));
    }

    #[test]
    fn dentry_prefix_successor_carries_byte_prefix_bounds() {
        fn successor_bytes(prefix: [u8; 8]) -> Option<Vec<u8>> {
            prefix_successor(&prefix).map(|successor| successor.as_ref().to_vec())
        }

        assert_eq!(
            successor_bytes([0x12, 0x34, 0x56, 0, 0, 0, 0, 0]),
            Some(vec![0x12, 0x34, 0x56, 0, 0, 0, 0, 1])
        );
        assert_eq!(
            successor_bytes([0x12, 0x34, 0x56, 0, 0, 0, 0, 0xfe]),
            Some(vec![0x12, 0x34, 0x56, 0, 0, 0, 0, 0xff])
        );
        assert_eq!(
            successor_bytes([0x12, 0x34, 0x56, 0, 0, 0, 0, 0xff]),
            Some(vec![0x12, 0x34, 0x56, 0, 0, 0, 1])
        );
        assert_eq!(
            successor_bytes([0x12, 0x34, 0x56, 0, 0, 0, 0xfe, 0xff]),
            Some(vec![0x12, 0x34, 0x56, 0, 0, 0, 0xff])
        );
        assert_eq!(prefix_successor(&[0xff; 8]), None);
    }

    #[test]
    fn decode_regular_file_chunk_key_rejects_invalid_length() {
        let err = decode_regular_file_chunk_key(&[0_u8; 15]).expect_err("short key must fail");
        assert!(matches!(
            err,
            MetaError::Storage(message)
                if message.contains("invalid redb regular-file chunk key length")
        ));
    }

    #[test]
    fn legacy_meta_event_remove_attr_fixture_decodes() {
        let legacy_bytes = [1_u8, 42_u8];
        let event = crate::events::decode_event(&legacy_bytes)
            .expect("legacy remove-attr bytes should decode");

        assert!(matches!(
            event,
            crate::events::MetaEvent::RemoveAttr { ino: 42 }
        ));
    }
}
