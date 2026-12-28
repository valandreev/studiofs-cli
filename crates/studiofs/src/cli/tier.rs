//! Policy changes use the same mount identity and target resolution as find.
use super::find;
use std::path::PathBuf;
use studiofs_vfs::vfs::tier::{MAX_PATHS, TierAction, TierQuery};

#[derive(Debug, clap::Args)]
#[command(about = "Inspect or configure mounted tier policy and automatic placement")]
pub(super) struct TierArgs {
    #[command(subcommand)]
    command: Operation,
}

#[derive(Debug, clap::Subcommand)]
enum Operation {
    /// Set a mapping, disable placement or change the soft target
    Configure {
        volume: PathBuf,
        #[arg(required_unless_present_any = ["disable", "hot_quota"], conflicts_with_all = ["disable", "hot_quota"])]
        mapping: Option<String>,
        /// Attest RustFS 1.1.0 and exclusive control of this lifecycle tag (KEY=VALUE).
        /// A hot quota requests background placement on writable shared mounts with shared-demand.
        #[arg(long="rustfs-1-1-0-tag",requires="mapping",value_parser=parse_tag)]
        rustfs_tag: Option<(String, String)>,
        #[arg(long)]
        disable: bool,
        /// Set the soft logical hot target (bytes or binary units), or off. Never caps writes.
        #[arg(long, conflicts_with = "disable", value_parser = parse_hot_quota, value_name = "SIZE|off")]
        hot_quota: Option<HotQuota>,
        #[arg(long)]
        dry_run: bool,
    },
    /// Show the current selection and visible published object counts
    Show {
        target: PathBuf,
        subpath: Option<PathBuf>,
        /// Verify up to 16 published objects with remote HEAD and GET
        #[arg(long)]
        observe: bool,
        #[command(flatten)]
        walk: Walk,
    },
    /// Set explicit policy on a file or directory
    Set {
        target: PathBuf,
        #[arg(value_parser=["hot","cold"])]
        policy: String,
        subpath: Option<PathBuf>,
        #[arg(long)]
        dry_run: bool,
        #[command(flatten)]
        walk: Walk,
    },
    /// Clear the explicit selection and return to default policy
    Reset {
        target: PathBuf,
        subpath: Option<PathBuf>,
        #[arg(long)]
        dry_run: bool,
        #[command(flatten)]
        walk: Walk,
    },
}

#[derive(Debug, clap::Args)]
struct Walk {
    /// Include existing descendants, preserving explicit selections
    #[arg(long)]
    recursive: bool,
    /// Count the root and visible names, including aliases
    #[arg(long,default_value_t=128,value_parser=clap::value_parser!(u64).range(1..=MAX_PATHS as u64))]
    node_budget: u64,
}

#[derive(Clone, Debug)]
struct HotQuota(Option<std::num::NonZeroU64>);

fn parse_tag(raw: &str) -> Result<(String, String), String> {
    raw.split_once('=')
        .filter(|(k, v)| {
            studiofs_meta::tier::valid_mapping(k) && studiofs_meta::tier::valid_mapping(v)
        })
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .ok_or_else(|| "expected an exclusive KEY=VALUE tag".into())
}

fn parse_hot_quota(raw: &str) -> Result<HotQuota, String> {
    if raw == "off" {
        return Ok(HotQuota(None));
    }
    studiofs_vfs::parse_size_bytes(raw)
        .and_then(std::num::NonZeroU64::new)
        .map(|bytes| HotQuota(Some(bytes)))
        .ok_or_else(|| "expected a positive size in bytes or binary units, or off".into())
}

impl TierArgs {
    pub(super) fn execute(&self) -> anyhow::Result<i32> {
        let (target, subpath, action, dry_run, observe, walk) = match &self.command {
            Operation::Configure {
                volume,
                mapping,
                rustfs_tag,
                hot_quota,
                dry_run,
                ..
            } => (
                volume,
                None,
                match hot_quota {
                    Some(HotQuota(bytes)) => TierAction::HotQuota(*bytes),
                    None => match (mapping, rustfs_tag) {
                        (Some(name), Some((key, value))) => {
                            TierAction::RustFs(name.clone(), key.clone(), value.clone())
                        }
                        _ => TierAction::Configure(mapping.clone()),
                    },
                },
                *dry_run,
                false,
                None,
            ),
            Operation::Show {
                target,
                subpath,
                observe,
                walk,
            } => (
                target,
                subpath.as_deref(),
                TierAction::Show,
                false,
                *observe,
                Some(walk),
            ),
            Operation::Set {
                target,
                subpath,
                policy,
                dry_run,
                walk,
            } => (
                target,
                subpath.as_deref(),
                TierAction::Set(policy.clone()),
                *dry_run,
                false,
                Some(walk),
            ),
            Operation::Reset {
                target,
                subpath,
                dry_run,
                walk,
            } => (
                target,
                subpath.as_deref(),
                TierAction::Set("default".into()),
                *dry_run,
                false,
                Some(walk),
            ),
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let report = runtime.block_on(async {
            let (client, root) = find::mounted_target(target, subpath).await?;
            client
                .tier(TierQuery {
                    action,
                    root,
                    dry_run,
                    observe,
                    recursive: walk.is_some_and(|w| w.recursive),
                    budget: walk.map_or(1, |w| w.node_budget as usize),
                })
                .await
        })?;
        println!("{}", serde_json::to_string_pretty(&report)?);
        Ok(if report.truncated {
            5
        } else if report.failed > 0 || (observe && report.encoded_bytes.is_none()) {
            1
        } else {
            0
        })
    }
}

#[cfg(test)]
#[test]
fn tier_cli_parses_only_qualified_provider_options() {
    use super::Cli;
    use clap::Parser;
    for args in [
        "configure vol archive --dry-run",
        "configure vol ARCH1242 --rustfs-1-1-0-tag tier=move",
        "configure vol --disable",
        "configure vol --hot-quota 6000000000000 --dry-run",
        "configure vol --hot-quota off",
        "configure vol --hot-quota 6TB",
        "show vol d --observe",
        "set vol cold d --recursive --node-budget 4",
        "reset ./dir",
    ] {
        Cli::try_parse_from(
            ["studiofs", "tier"]
                .into_iter()
                .chain(args.split_whitespace()),
        )
        .unwrap();
    }
    for args in [
        "configure vol",
        "configure vol --rustfs-1-1-0-tag tier=move",
        "configure vol ARCH --rustfs-1-1-0-tag tier=",
        "configure vol ARCH --rustfs-1-1-0-tag tier=x=y",
        "configure vol --hot-quota 0",
        "configure vol --hot-quota 18446744073709551616",
        "configure vol archive --hot-quota 10",
        "configure vol --disable --hot-quota 10",
        "set vol COLDTIER",
        "set vol hot --observe",
        "show vol --node-budget 513",
        "demote vol",
    ] {
        assert!(
            Cli::try_parse_from(
                ["studiofs", "tier"]
                    .into_iter()
                    .chain(args.split_whitespace())
            )
            .is_err()
        );
    }
}
