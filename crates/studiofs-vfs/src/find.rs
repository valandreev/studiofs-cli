//! IO-free Find request model shared by the CLI and the mounted process.

use crate::{PathSyncState, PathSyncStatus};
use regex::bytes::{Regex, RegexBuilder};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use studiofs_meta::fold_dentry_name;
use studiofs_meta::schema::{FileType, InodeAttr};
use unicode_normalization::{UnicodeNormalization, is_nfc};

mod glob;

pub const FILTER_VERSION: u32 = 1;
const MAX_PATTERN_BYTES: usize = 16 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FindFilters {
    pub version: u32,
    pub name: Option<String>,
    pub iname: Option<String>,
    pub path: Option<String>,
    pub regex: Option<String>,
    pub types: Vec<FileType>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sync_states: Vec<PathSyncState>,
    pub min_size: Option<u64>,
    pub max_size: Option<u64>,
    pub newer_than_ns: Option<i64>,
    pub older_than_ns: Option<i64>,
    pub min_depth: Option<u32>,
    pub max_depth: Option<u32>,
}

impl Default for FindFilters {
    fn default() -> Self {
        Self {
            version: FILTER_VERSION,
            name: None,
            iname: None,
            path: None,
            regex: None,
            types: Vec::new(),
            sync_states: Vec::new(),
            min_size: None,
            max_size: None,
            newer_than_ns: None,
            older_than_ns: None,
            min_depth: None,
            max_depth: None,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum FilterError {
    #[error("invalid size")]
    Size,
    #[error("invalid modification time")]
    Time,
    #[error("unsupported find filter version {0}")]
    Version(u32),
    #[error("inconsistent {0} bounds")]
    Bounds(&'static str),
    #[error("invalid or oversized {0} pattern")]
    Pattern(&'static str),
}

/// Compile only once per query. Keep raw paths outside the matcher for lossless output.
pub struct FindMatcher {
    filters: FindFilters,
    name: Option<Regex>,
    iname: Option<Regex>,
    path: Option<Regex>,
    regex: Option<Regex>,
}

impl FindFilters {
    /// Required on both sides of the wire, including for locally constructed requests.
    pub fn compile(&self) -> Result<FindMatcher, FilterError> {
        if self.version != FILTER_VERSION {
            return Err(FilterError::Version(self.version));
        }
        if self
            .min_depth
            .zip(self.max_depth)
            .is_some_and(|(min, max)| min > max)
        {
            return Err(FilterError::Bounds("depth"));
        }
        if self
            .min_size
            .zip(self.max_size)
            .is_some_and(|(min, max)| min > max)
        {
            return Err(FilterError::Bounds("size"));
        }
        if self
            .newer_than_ns
            .zip(self.older_than_ns)
            .is_some_and(|(min, max)| min >= max)
        {
            return Err(FilterError::Bounds("mtime"));
        }
        // Bound per-entry work even for long lists of repeated flags.
        let mut filters = self.clone();
        filters.types.sort_unstable_by_key(|kind| *kind as u8);
        filters.types.dedup();
        filters
            .sync_states
            .sort_unstable_by_key(|state| *state as u8);
        filters.sync_states.dedup();
        Ok(FindMatcher {
            filters,
            name: pattern("name", self.name.as_deref())?,
            iname: pattern("iname", self.iname.as_deref())?,
            path: pattern("path", self.path.as_deref())?,
            regex: pattern("regex", self.regex.as_deref())?,
        })
    }
}

fn pattern(field: &'static str, raw: Option<&str>) -> Result<Option<Regex>, FilterError> {
    let Some(raw) = raw else { return Ok(None) };
    let invalid = || FilterError::Pattern(field);
    if raw.len() > MAX_PATTERN_BYTES {
        return Err(invalid());
    }
    let normalized: String = raw.nfc().collect();
    let expression = if field == "regex" {
        normalized
    } else {
        glob::expression(&normalized, field == "path", field == "iname").ok_or_else(invalid)?
    };
    RegexBuilder::new(&expression)
        .dot_matches_new_line(field != "regex")
        .size_limit(1 << 20)
        .nest_limit(64)
        .build()
        .map(Some)
        .map_err(|_| invalid())
}

fn nfc(bytes: &[u8]) -> Cow<'_, [u8]> {
    if bytes.is_ascii() || bytes.utf8_chunks().all(|chunk| is_nfc(chunk.valid())) {
        return Cow::Borrowed(bytes);
    }
    let mut result = Vec::with_capacity(bytes.len());
    for chunk in bytes.utf8_chunks() {
        result.extend(chunk.valid().nfc().collect::<String>().as_bytes());
        result.extend_from_slice(chunk.invalid());
    }
    Cow::Owned(result)
}

/// Final selection for a metadata match, after releasing the walk snapshot.
#[derive(Debug, PartialEq, Eq)]
pub enum SyncMatch {
    /// Emit the path without observing sync state.
    Plain,
    /// Emit this exact observation, even if publication advances before output.
    Selected(PathSyncStatus),
    /// The observed state was outside the requested set.
    Rejected,
}

impl FindMatcher {
    /// Evaluate only in the sink, once per path that passed `matches`.
    pub fn select_sync(&self, observe: impl FnOnce() -> PathSyncStatus) -> SyncMatch {
        let states = &self.filters.sync_states;
        if states.is_empty() {
            return SyncMatch::Plain;
        }
        let status = observe();
        if states.contains(&status.state) {
            SyncMatch::Selected(status)
        } else {
            SyncMatch::Rejected
        }
    }

    /// Pass this bound to the walker so it can skip opening deeper directories.
    pub fn max_depth(&self) -> Option<u32> {
        self.filters.max_depth
    }

    /// The root's relative path is ".". All other paths use "/" with no leading separator.
    pub fn matches(&self, name: &[u8], rel: &[u8], depth: u32, attr: &InodeAttr) -> bool {
        let f = &self.filters;
        if f.min_depth.is_some_and(|min| depth < min)
            || f.max_depth.is_some_and(|max| depth > max)
            || (!f.types.is_empty() && !f.types.contains(&attr.kind))
            || f.min_size.is_some_and(|min| attr.size < min)
            || f.max_size.is_some_and(|max| attr.size > max)
            || f.newer_than_ns.is_some_and(|t| attr.mtime <= t)
            || f.older_than_ns.is_some_and(|t| attr.mtime >= t)
        {
            return false;
        }
        if self.name.is_some() || self.iname.is_some() {
            let name = nfc(name);
            if self.name.as_ref().is_some_and(|g| !glob::matches(g, &name))
                || self
                    .iname
                    .as_ref()
                    .is_some_and(|glob| !glob.is_match(&fold_dentry_name(&name)))
            {
                return false;
            }
        }
        if self.path.is_none() && self.regex.is_none() {
            return true;
        }
        let rel = nfc(rel);
        self.path.as_ref().is_none_or(|g| glob::matches(g, &rel))
            && self.regex.as_ref().is_none_or(|re| re.is_match(&rel))
    }
}

fn quantity(raw: &str) -> Option<(u64, &str)> {
    let digits = raw.bytes().take_while(u8::is_ascii_digit).count();
    let (value, unit) = raw.split_at(digits);
    Some((value.parse().ok()?, unit))
}

/// Find uses decimal short suffixes, unlike the binary cache size parser.
pub fn parse_size(raw: &str) -> Result<u64, FilterError> {
    let (value, unit) = quantity(raw).ok_or(FilterError::Size)?;
    let multiplier = match unit {
        "" => 1,
        "K" => 1000,
        "M" => 1_000_000,
        "G" => 1_000_000_000,
        "KiB" => 1 << 10,
        "MiB" => 1 << 20,
        "GiB" => 1 << 30,
        _ => return Err(FilterError::Size),
    };
    value.checked_mul(multiplier).ok_or(FilterError::Size)
}

/// Client-side only. Pass the same sampled Unix time to both bounds.
pub fn resolve_time(raw: &str, now_ns: i64) -> Result<i64, FilterError> {
    if let Some((n, unit)) = quantity(raw) {
        let seconds = match unit {
            "s" => Some(1),
            "m" => Some(60),
            "h" => Some(3600),
            "d" => Some(86400),
            "w" => Some(604800),
            _ => None,
        };
        if let Some(seconds) = seconds {
            let ns = i128::from(n) * seconds * 1_000_000_000;
            return i64::try_from(i128::from(now_ns) - ns).map_err(|_| FilterError::Time);
        }
    }
    // Jiff also accepts broader Temporal syntax, including omitted seconds and zones.
    let rfc3339 = regex::Regex::new(
        r"(?i-u)^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)$",
    )
    .map_err(|_| FilterError::Time)?;
    if !rfc3339.is_match(raw) {
        return Err(FilterError::Time);
    }
    let timestamp = raw
        .parse::<jiff::Timestamp>()
        .map_err(|_| FilterError::Time)?;
    i64::try_from(timestamp.as_nanosecond()).map_err(|_| FilterError::Time)
}

#[cfg(test)]
mod tests;
