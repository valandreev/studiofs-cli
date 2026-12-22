//! Bounded synchronous reads of mount records and their lifecycle locks.
use super::RECORD_LIMIT;
use std::{fs, io, io::Read, path::Path};

pub(crate) fn read_record(path: &Path) -> Option<serde_json::Value> {
    let mut bytes = Vec::new();
    fs::File::open(path)
        .ok()?
        .take(RECORD_LIMIT + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    if bytes.len() as u64 > RECORD_LIMIT {
        return None;
    }
    serde_json::from_slice(&bytes).ok()
}

/// None means that ownership cannot be determined.
pub(crate) fn lock_held(record: &Path) -> Option<bool> {
    let lock = record.with_extension("lock");
    match fs::symlink_metadata(&lock) {
        Ok(meta) if meta.is_file() => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Some(false),
        _ => return None,
    }
    let file = fs::File::open(lock).ok()?;
    match file.try_lock_shared() {
        Ok(()) => Some(false),
        Err(fs::TryLockError::WouldBlock) => Some(true),
        Err(fs::TryLockError::Error(_)) => None,
    }
}
