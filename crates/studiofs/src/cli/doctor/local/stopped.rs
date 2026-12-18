use super::*;
use studiofs_cache::runtime::{CacheIndex, CacheIndexError, LocalPayloadLayout};
use studiofs_meta::{MetaError, RedbMetaEngine};

pub(super) fn inspect(
    dir: &Path,
    name: &str,
    base: Option<&Path>,
) -> (Finding, Option<PathBuf>, Option<PathBuf>) {
    let db = dir.join(format!("{name}.db"));
    let mut storage = Storage {
        source: "missing",
        ..Storage::default()
    };
    let mut disk = None;
    let mut recorded = None;
    // open_read_only builds a scratch index. Only the explicit deep scan
    // needs that walk. Read just the stopped header and association here.
    let mut read = || -> Result<Finding, MetaError> {
        let format = RedbMetaEngine::read_format_info_readonly(&db)?;
        if format.name != name || uuid::Uuid::parse_str(&format.uuid).is_err() {
            return Ok(unknown(
                "identity_mismatch",
                "Metadata does not identify the selected volume.",
            ));
        }
        let default = dir.join("cache");
        let root = base.unwrap_or(&default).join(&format.uuid);
        let last = RedbMetaEngine::read_last_payload_root(&db)?;
        recorded = last.as_deref().map(PathBuf::from);
        if !verified_root(&root, last.as_deref(), base.is_some()) {
            return Ok(unknown(
                "cache_mismatch",
                "Cannot verify the last writable cache at the selected location.",
            ));
        }
        let layout = LocalPayloadLayout::from_cache_root(&root);
        disk = Some(root);
        storage.source = "index";
        match layout.redb_index_path.try_exists() {
            Ok(true) => {}
            Ok(false) => {
                storage.index_ready = Some(false);
                return Ok(unknown(
                    "index_missing",
                    "No index at the selected cache location.",
                ));
            }
            Err(_) => {
                return Ok(unknown(
                    "index_unreadable",
                    "Cannot inspect the cache index.",
                ));
            }
        }
        let (stats, count) = match CacheIndex::read_status(&layout.redb_index_path) {
            Ok(status) => status,
            Err(error) => {
                return Ok(match error {
                    CacheIndexError::DatabaseBusy => {
                        unknown("index_busy", "Cache index locked. Counters unavailable.")
                    }
                    CacheIndexError::RepairRequired => Finding::new(
                        Status::Fail,
                        "index_repair_required",
                        "Cache index requires recovery.",
                        PROTECT,
                    ),
                    CacheIndexError::UnsupportedFormat { .. }
                    | CacheIndexError::LockProtocolMismatch => Finding::new(
                        Status::Fail,
                        "index_incompatible",
                        "Incompatible cache format or lock protocol.",
                        PROTECT,
                    ),
                    _ => unknown("index_unreadable", "Cannot read cache counters."),
                });
            }
        };
        storage.index_ready = Some(true);
        storage.dirty_bytes = Some(stats.dirty_bytes);
        storage.dirty_objects = Some(count);
        Ok(if count > 0 || stats.dirty_bytes > 0 {
            Finding::new(
                Status::Warning,
                "dirty_cache",
                "Index contains dirty objects.",
                PROTECT,
            )
        } else {
            Finding::new(
                Status::Pass,
                "index_ready",
                "Index readable with no dirty objects. Publication unconfirmed.",
                "Keep the cache until publication is verified.",
            )
        })
    };
    let mut f = read().unwrap_or_else(|error| match error {
        MetaError::NotFormatted => unknown("metadata_missing", "Metadata missing or unformatted."),
        MetaError::RedbDatabaseBusy => unknown(
            "metadata_busy",
            "Metadata locked. No verified live reply. Index scan skipped.",
        ),
        MetaError::RedbRepairRequired => Finding::new(
            Status::Fail,
            "metadata_repair_required",
            "Metadata requires recovery. Shutdown outcome unknown.",
            PROTECT,
        ),
        MetaError::LocalAdoptionPending => Finding::new(
            Status::Fail,
            "adoption_pending",
            "Local adoption incomplete.",
            PROTECT,
        ),
        MetaError::NeedsMigration { .. }
        | MetaError::UnsupportedFormatVersion { .. }
        | MetaError::UpgradeRequired { .. }
        | MetaError::RedbLockProtocolMismatch => Finding::new(
            Status::Fail,
            "metadata_incompatible",
            "Incompatible metadata format or lock protocol.",
            PROTECT,
        ),
        _ => unknown("metadata_unreadable", "Cannot read local metadata."),
    });
    f.storage = Some(storage);
    (f, disk, recorded)
}

// Resolve only existing components. A dangling link is an existing entry,
// so a failed canonicalization there must never count as a missing cache.
fn verified_root(root: &Path, last: Option<&str>, custom: bool) -> bool {
    use crate::cli::mounted_runtime::normalize_path_for_compare;
    if custom && last.is_none() {
        return false;
    }
    for path in root.ancestors().take(2) {
        match path.symlink_metadata() {
            Ok(meta) if meta.is_dir() => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            _ => return false,
        }
    }
    let Some(last) = last else {
        return true;
    };
    let Some(expected) = normalize_path_for_compare(Path::new(last)) else {
        return false;
    };
    for ancestor in root.ancestors() {
        let path = if ancestor.as_os_str().is_empty() {
            Path::new(".")
        } else {
            ancestor
        };
        match path.symlink_metadata() {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Ok(meta) if meta.is_dir() => {
                let Ok(existing) = path.canonicalize() else {
                    return false;
                };
                let Ok(rest) = root.strip_prefix(ancestor) else {
                    return false;
                };
                return normalize_path_for_compare(&existing.join(rest)).as_ref()
                    == Some(&expected);
            }
            _ => return false,
        }
    }
    false
}
