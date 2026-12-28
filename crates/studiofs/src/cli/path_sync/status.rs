use super::*;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use studiofs_vfs::DEFAULT_SUBTREE_NODE_BUDGET;

const LIST_LIMIT: usize = 20;

#[derive(Clone, Copy, Deserialize, Serialize)]
struct Bytes {
    logical_bytes: Option<u64>,
    pending_bytes: Option<u64>,
    cached_bytes: Option<u64>,
}

#[derive(Clone, Deserialize, Serialize)]
struct State {
    state: String,
    detail: Option<String>,
}

#[derive(Deserialize)]
struct Entry {
    tier: Option<crate::tier_status::Tier>,
    parent: Option<usize>,
    name: Vec<u8>,
    status: State,
    bytes: Bytes,
}

#[derive(Deserialize, Serialize)]
struct Counts {
    local: usize,
    synced: usize,
    error: usize,
    unknown: usize,
}

#[derive(Deserialize)]
struct Aggregate {
    state: String,
    bytes: Bytes,
    visible_entries: usize,
    unique_inodes: usize,
    skipped: usize,
    truncated: bool,
    #[serde(flatten)]
    counts: Counts,
}

#[derive(Serialize)]
struct Row<P = String, T = crate::tier_status::View> {
    #[serde(skip_serializing_if = "Option::is_none")]
    tier: Option<T>,
    path: P,
    #[serde(flatten)]
    status: State,
    #[serde(flatten)]
    bytes: Bytes,
}

impl<P, T> Row<P, T> {
    fn new(path: P, status: State, mut bytes: Bytes) -> Result<Self, Failure> {
        match status.state.as_str() {
            "unknown" if bytes.pending_bytes == Some(0) => bytes.pending_bytes = None,
            "synced" | "error" | "local" | "unknown" => {}
            _ => return Err(UNAVAILABLE),
        }
        Ok(Self {
            tier: None,
            path,
            status,
            bytes,
        })
    }
}

impl Row {
    fn print(&self, out: &mut impl Write) -> io::Result<()> {
        let detail = self
            .status
            .detail
            .as_ref()
            .map_or_else(String::new, |d| format!(" ({d})"));
        write!(
            out,
            "{}  {}{}  logical {}  pending {}  cached {} (object)",
            self.path.escape_debug(),
            self.status.state,
            detail,
            count(self.bytes.logical_bytes),
            count(self.bytes.pending_bytes),
            count(self.bytes.cached_bytes)
        )?;
        if let Some(tier) = self.tier {
            write!(out, "  {tier}")?;
        }
        writeln!(out)
    }
}

#[derive(Serialize)]
struct Tree {
    visible_entries: usize,
    unique_inodes: usize,
    counts: Counts,
    entries: Listing,
    omitted: usize,
}

#[derive(Serialize)]
pub(super) struct Report {
    schema_version: u8,
    cached_bytes_granularity: &'static str,
    truncated: bool,
    skipped: usize,
    #[serde(flatten)]
    summary: Row,
    #[serde(flatten)]
    tree: Option<Tree>,
}

impl Report {
    pub(super) fn print(&self, out: &mut impl Write) -> io::Result<()> {
        self.summary.print(out)?;
        if let Some(tree) = &self.tree {
            let c = &tree.counts;
            writeln!(
                out,
                "entries {}  unique inodes {}  local {}  synced {}  error {}  unknown {}  skipped {}  truncated {}",
                tree.visible_entries,
                tree.unique_inodes,
                c.local,
                c.synced,
                c.error,
                c.unknown,
                self.skipped,
                self.truncated
            )?;
            for row in tree.entries.iter() {
                row.print(out)?;
            }
            if tree.omitted > 0 {
                let noun = if tree.omitted == 1 {
                    "entry"
                } else {
                    "entries"
                };
                writeln!(out, "{} more non-synced {noun} (use --all)", tree.omitted)?;
            }
        }
        Ok(())
    }
}

// Expand one path at a time even for --all. Storing each full path would
// require quadratic memory for a deeply nested directory.
struct Listing {
    root: String,
    names: Names,
    now: u64,
    rows: Vec<Row<usize, crate::tier_status::Tier>>,
}

impl Listing {
    fn iter(&self) -> impl Iterator<Item = Row> {
        self.rows.iter().map(|row| Row {
            tier: row.tier.map(|t| t.view(true, self.now)),
            path: self.names.path(&self.root, row.path),
            status: row.status.clone(),
            bytes: row.bytes,
        })
    }
}

impl Serialize for Listing {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.iter())
    }
}

// Keep one component per visible entry, including filtered parents on earlier
// pages. Only expand full names for paths that will actually be printed.
#[derive(Default)]
struct Names(Vec<(Option<usize>, String)>);

impl Names {
    fn push(&mut self, parent: Option<usize>, name: Vec<u8>) -> Result<(), Failure> {
        match parent {
            Some(p) if p < self.0.len() && !name.is_empty() => {}
            None if self.0.is_empty() && name.is_empty() => {}
            _ => return Err(UNAVAILABLE),
        }
        let name =
            String::from_utf8(name).unwrap_or_else(|e| e.as_bytes().escape_ascii().to_string());
        self.0.push((parent, name));
        Ok(())
    }

    fn path(&self, root: &str, mut index: usize) -> String {
        let mut parts = vec![];
        while let (Some(parent), name) = &self.0[index] {
            parts.push(name.as_str());
            index = *parent;
        }
        if root != "." || parts.is_empty() {
            parts.push(root);
        }
        parts.reverse();
        parts.join("/")
    }
}

fn decode<T: serde::de::DeserializeOwned>(value: Value) -> Result<T, Failure> {
    serde_json::from_value(value).map_err(|_| UNAVAILABLE)
}

pub(super) async fn collect(
    root: &Path,
    volume: Option<&str>,
    path: &Path,
    recursive: bool,
    all: bool,
) -> Result<Report, Failure> {
    let session = Session::open(root, volume, path).await?;
    let target = PathTarget::Start {
        path: &session.path,
        node_budget: None,
    };
    let mut page = session.client.path_status(target, recursive).await?;
    let original = page.aggregate.clone();
    let aggregate: Aggregate = decode(original.clone())?;
    if aggregate.visible_entries > DEFAULT_SUBTREE_NODE_BUDGET
        || (!recursive && aggregate.visible_entries != 1)
    {
        return Err(UNAVAILABLE);
    }
    let mut rows = vec![];
    let mut omitted = 0;
    let mut names = Names::default();
    loop {
        if page.aggregate != original
            || page.offset != names.0.len()
            || page.entries.is_empty()
            || page.offset + page.entries.len() > aggregate.visible_entries
        {
            return Err(UNAVAILABLE);
        }
        for value in page.entries {
            let entry: Entry = decode(value)?;
            names.push(entry.parent, entry.name)?;
            if recursive && !all {
                if entry.status.state == "synced" {
                    continue;
                }
                if rows.len() >= LIST_LIMIT {
                    omitted += 1;
                    continue;
                }
            }
            let mut row = Row::new(names.0.len() - 1, entry.status, entry.bytes)?;
            row.tier = entry.tier;
            rows.push(row);
        }
        let Some(cursor) = page.next_cursor else {
            break;
        };
        page = session
            .client
            .path_status(PathTarget::Resume(&cursor), false)
            .await?;
    }
    if names.0.len() != aggregate.visible_entries {
        return Err(UNAVAILABLE);
    }
    session.confirm().await?;
    let entries = Listing {
        now: crate::diagnostics::now_unix_millis(),
        root: session.path.clone(),
        names,
        rows,
    };
    let summary = if recursive {
        let state = if aggregate.truncated {
            "unknown".into()
        } else {
            aggregate.state
        };
        Row::new(
            session.path,
            State {
                state,
                detail: None,
            },
            aggregate.bytes,
        )?
    } else {
        entries.iter().next().ok_or(UNAVAILABLE)?
    };
    Ok(Report {
        schema_version: 1,
        cached_bytes_granularity: "object",
        truncated: aggregate.truncated,
        skipped: aggregate.skipped,
        summary,
        tree: recursive.then_some(Tree {
            visible_entries: aggregate.visible_entries,
            unique_inodes: aggregate.unique_inodes,
            counts: aggregate.counts,
            entries,
            omitted,
        }),
    })
}
