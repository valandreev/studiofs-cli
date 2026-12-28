//! Policy changes use the same mount identity and target resolution as find.
use super::find;
use std::path::PathBuf;
use studiofs_vfs::vfs::tier::{MAX_PATHS, TierAction, TierQuery};

#[derive(Debug, clap::Args)]
#[command(about = "Show or change mounted tier policy as JSON. No payload movement")]
pub(super) struct TierArgs {
    #[command(subcommand)]
    command: Operation,
}

#[derive(Debug, clap::Subcommand)]
enum Operation {
    /// Set a mapping, disable the mapping, or record an inactive soft target
    Configure {
        volume: PathBuf,
        #[arg(required_unless_present_any = ["disable", "hot_quota"], conflicts_with_all = ["disable", "hot_quota"])]
        mapping: Option<String>,
        #[arg(long)]
        disable: bool,
        /// Save a planning target (bytes or binary units), or off. No automatic placement or admission control.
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
                hot_quota,
                dry_run,
                ..
            } => (
                volume,
                None,
                match hot_quota {
                    Some(HotQuota(bytes)) => TierAction::HotQuota(*bytes),
                    None => TierAction::Configure(mapping.clone()),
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
fn tier_cli_parses_only_manual_policy_operations() {
    use super::Cli;
    use clap::Parser;
    for args in [
        "configure vol archive --dry-run",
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
