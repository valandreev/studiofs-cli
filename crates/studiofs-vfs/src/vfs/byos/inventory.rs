use super::*;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;
use studiofs_data::store::byos::{Entry, MAX_KEY_BYTES, MAX_LIST_NAME_BYTES};

const MAX_PAGES: usize = 256;
const MAX_ENTRIES: usize = 8192;
const REPORT_DIRECTORIES: usize = 64;
const EXAMPLES: usize = 8;
const DISPLAY_BYTES: usize = 160;

// Keep the last complete answer per stable directory in this epoch. Sorting
// directories and samples makes status independent of request and page order.
#[derive(Default)]
pub(super) struct Diagnostics {
    partial: bool,
    directories: BTreeMap<String, (usize, BTreeSet<String>)>,
}

impl Diagnostics {
    pub(super) fn record(&mut self, path: &str, listing: &mut Inventory) {
        let count = listing.omitted.total();
        // Include clean directories so a rescan cannot free a slot and
        // make the retained set depend on arrival order after overflow.
        self.directories.insert(
            path.to_owned(),
            (count, std::mem::take(&mut listing.examples)),
        );
        if self.directories.len() > REPORT_DIRECTORIES {
            self.directories.pop_last();
            self.partial = true;
        }
    }

    pub(super) fn status(&self) -> (u64, Vec<String>, bool) {
        let total = self
            .directories
            .values()
            .map(|(count, _)| *count as u64)
            .sum();
        let examples = self
            .directories
            .values()
            .flat_map(|(_, names)| names)
            .take(EXAMPLES)
            .cloned()
            .collect();
        (total, examples, self.partial)
    }
}

#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Omissions {
    pub(super) invalid: usize,
    pub(super) ambiguous: usize,
    pub(super) file_and_directory: usize,
}
impl Omissions {
    pub(super) fn total(self) -> usize {
        self.invalid + self.ambiguous + self.file_and_directory
    }
}
#[derive(Default)]
pub(super) struct Inventory {
    pub(super) children: BTreeMap<String, Option<u64>>,
    pub(super) omitted: Omissions,
    examples: BTreeSet<String>,
}

impl Inventory {
    fn example(&mut self, reason: &str, path: &str, name: &[u8], directory: bool) {
        // Percent-encode raw bytes once, including controls, bidi markers,
        // invalid UTF-8 and literal percent signs. Never include a source URL.
        let mut text = format!("{reason}: ");
        let slash = (!path.is_empty()).then_some(b'/');
        for byte in path
            .bytes()
            .chain(slash)
            .chain(name.iter().copied())
            .chain(directory.then_some(b'/'))
        {
            if text.len() >= DISPLAY_BYTES - 5 {
                text.push_str("...");
                break;
            }
            if byte.is_ascii_alphanumeric() || b"-._/".contains(&byte) {
                text.push(char::from(byte));
            } else {
                let _ = write!(text, "%{byte:02X}");
            }
        }
        self.examples.insert(text);
        if self.examples.len() > EXAMPLES {
            self.examples.pop_last();
        }
    }
}

pub(super) async fn scan(
    provider: &impl Provider,
    path: &str,
    authorize: impl Fn() -> Result<(), ErrorKind>,
    observe: impl Fn(Option<&Error>),
) -> Result<Inventory, ErrorKind> {
    let mut cursor = None;
    let mut groups = BTreeMap::<_, Vec<_>>::new();
    let mut inventory = Inventory::default();
    let mut remaining = MAX_ENTRIES;
    let mut bytes = MAX_LIST_NAME_BYTES;
    let mut charge = |len: usize| {
        if path.len() + usize::from(!path.is_empty()) + len > MAX_KEY_BYTES {
            return Err(ErrorKind::FileTooLarge);
        }
        bytes = bytes.checked_sub(len).ok_or(ErrorKind::FileTooLarge)?;
        Ok(())
    };
    for _ in 0..MAX_PAGES {
        authorize()?;
        let page = provider.list_page(path, cursor).await;
        observe(page.as_ref().err());
        let page = page.map_err(provider_error)?;
        remaining = remaining
            .checked_sub(page.entries.len())
            .and_then(|left| left.checked_sub(page.omitted_invalid))
            .ok_or(ErrorKind::FileTooLarge)?;
        inventory.omitted.invalid += page.omitted_invalid;
        for name in page.invalid_names {
            charge(name.len())?;
            inventory.example("invalid name", path, &name, false);
        }
        for entry in page.entries {
            let (name, size) = match entry {
                Entry::Directory(name) => (name, None),
                Entry::File(name, size) => (name, Some(size)),
            };
            charge(name.len() + usize::from(size.is_none()))?;
            // An overlong NFD spelling can still collide with a short NFC
            // spelling. Resolve ambiguity before validating singleton names.
            groups
                .entry(key(name.as_bytes()))
                .or_default()
                .push((name, size));
        }
        cursor = page.next;
        if cursor.is_none() {
            for group in groups.into_values() {
                if let [(name, size)] = group.as_slice() {
                    if super::super::validate_name(name.as_bytes()).is_err() {
                        inventory.omitted.invalid += 1;
                        inventory.example("invalid name", path, name.as_bytes(), size.is_none());
                    } else {
                        inventory.children.extend(group);
                    }
                    continue;
                }
                let reason = if group.iter().any(|(_, s)| s.is_none())
                    && group.iter().any(|(_, s)| s.is_some())
                {
                    inventory.omitted.file_and_directory += group.len();
                    "file/directory collision"
                } else {
                    inventory.omitted.ambiguous += group.len();
                    "case/Unicode collision"
                };
                for (name, size) in group {
                    inventory.example(reason, path, name.as_bytes(), size.is_none());
                }
            }
            return Ok(inventory);
        }
    }
    Err(ErrorKind::FileTooLarge)
}

#[cfg(test)]
#[test]
fn omission_report_limits_directories_independent_of_visit_order() {
    for reverse in [false, true] {
        let mut report = Diagnostics::default();
        for i in 0..65 {
            let i = if reverse { 64 - i } else { i };
            let mut listing = Inventory::default();
            listing.omitted.invalid = i + 1;
            report.record(&format!("{i:02}"), &mut listing);
        }
        assert_eq!(report.status().0, (1..=64).sum::<u64>());
        assert_eq!(report.directories.len(), 64);
        assert!(report.status().2);
    }
}
