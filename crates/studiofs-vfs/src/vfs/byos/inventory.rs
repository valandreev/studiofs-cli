use super::*;
use std::collections::BTreeMap;
use studiofs_data::store::byos::Entry;

const MAX_PAGES: usize = 256;
const MAX_ENTRIES: usize = 8192;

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
        for entry in page.entries {
            let (name, size) = match entry {
                Entry::Directory(name) => (name, None),
                Entry::File(name, size) => (name, Some(size)),
            };
            if super::super::validate_name(name.as_bytes()).is_err() {
                inventory.omitted.invalid += 1;
                continue;
            }
            groups
                .entry(key(name.as_bytes()))
                .or_default()
                .push((name, size));
        }
        cursor = page.next;
        if cursor.is_none() {
            for group in groups.into_values() {
                if group.len() == 1 {
                    inventory.children.extend(group);
                } else if group.iter().any(|(_, s)| s.is_none())
                    && group.iter().any(|(_, s)| s.is_some())
                {
                    inventory.omitted.file_and_directory += group.len();
                } else {
                    inventory.omitted.ambiguous += group.len();
                }
            }
            return Ok(inventory);
        }
    }
    Err(ErrorKind::FileTooLarge)
}
