use super::{Finding, Status, SyncHealth};
use crate::{
    cli::{fsck::check, utils},
    diagnostics::{
        collector::LocalEvidenceReader,
        model::{Outbound, Validity},
    },
};
use mount::Mount;
use serde::Serialize;
use std::{
    cell::{Cell, OnceCell},
    path::{Path, PathBuf},
};
mod mount;
mod stopped;
#[cfg(test)]
mod tests;

const PROTECT: &str = "Preserve metadata and cache for unpublished work. Check the original owner before any recovery or restart.";

#[derive(Debug)]
struct Inventory {
    volume: String,
    owner: Mount,
    paths: Vec<PathBuf>,
}

#[derive(Default)]
pub(super) struct Checks {
    dir: OnceCell<PathBuf>,
    storage: Cell<Option<Finding>>,
    disk: OnceCell<PathBuf>,
    // For destination exclusion only. Never probe this unverified path.
    recorded: OnceCell<PathBuf>,
    inventory: OnceCell<Inventory>,
    scan: Cell<bool>,
}
impl Checks {
    pub(super) fn client_root(&self) -> Option<&Path> {
        self.dir.get()?.parent()?.parent()
    }

    pub(super) fn inventory_unchanged(&self) -> Option<()> {
        let initial = self.inventory.get()?;
        let root = self.client_root()?.to_owned();
        let volume = initial.volume.clone();
        // The runtime has shut down. A late reader must never be able to stage a file.
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        std::thread::Builder::new()
            .spawn(move || {
                let _ = sender.send(mount::discover(&root, &volume));
            })
            .ok()?;
        let (owner, mut paths) = receiver
            .recv_timeout(super::DEFAULT_LIMITS.per_check)
            .ok()?;
        let mut expected = initial.paths.clone();
        expected.sort_unstable();
        paths.sort_unstable();
        (owner != Mount::Uncertain && owner == initial.owner && paths == expected).then_some(())
    }

    pub(super) fn recorded_paths(&self) -> Option<impl Iterator<Item = &Path>> {
        let paths = self
            .inventory
            .get()?
            .paths
            .iter()
            .chain(self.recorded.get());
        // The writer's cwd and the original meaning of ".." across links
        // are unknown. Never resolve record paths in the Doctor process.
        if paths.clone().any(|path| {
            !path.is_absolute()
                || path
                    .components()
                    .any(|c| c == std::path::Component::ParentDir)
        }) {
            return None;
        }
        Some(paths.map(PathBuf::as_path))
    }

    pub(super) async fn directory(&self, volume: &str, local_only: bool) -> Finding {
        let volume = volume.to_owned();
        self.directory_with(move || {
            if !local_only {
                return utils::get_default_meta_dir(&volume);
            }
            // Platform home discovery may contact an account service.
            let root = utils::get_client_root_with_home(
                |key| std::env::var_os(key),
                || {
                    let key = if cfg!(windows) { "USERPROFILE" } else { "HOME" };
                    std::env::var_os(key)
                        .filter(|value| !value.is_empty())
                        .map(Into::into)
                },
            )?;
            utils::default_meta_dir_in_client_root(&root, &volume)
        })
        .await
    }

    pub(super) async fn directory_with(
        &self,
        resolve: impl FnOnce() -> anyhow::Result<std::path::PathBuf> + Send + 'static,
    ) -> Finding {
        let Ok((path, finding)) = tokio::task::spawn_blocking(move || {
            let path = resolve();
            let finding = inspect_directory(path.as_deref().ok());
            (path.ok(), finding)
        })
        .await
        else {
            return Finding::unavailable("Cannot inspect local metadata directory.");
        };
        if let Some(path) = path {
            let _ = self.dir.set(path);
        }
        finding
    }

    pub(super) async fn sample(&self, volume: &str, base: Option<&Path>) -> Finding {
        let Some(root) = self.client_root() else {
            return sync(None);
        };
        let Evidence {
            outbound,
            storage,
            disk,
            recorded,
            scan,
        } = probe(root, volume, base, &self.inventory).await;
        if let Some(path) = recorded {
            let _ = self.recorded.set(path);
        }
        self.storage.set(Some(storage));
        self.scan.set(scan);
        if let Some(path) = disk {
            let _ = self.disk.set(path);
        }
        outbound
    }

    pub(super) async fn storage(&self) -> Finding {
        self.storage
            .take()
            .unwrap_or_else(|| unknown("storage_unavailable", "Local evidence unavailable."))
    }

    pub(super) async fn space(&self) -> Finding {
        if let Some(path) = self.disk.get().cloned()
            && let Ok(Ok((available, total))) = tokio::task::spawn_blocking(move || {
                studiofs_cache::runtime::filesystem_space(&path)
            })
            .await
        {
            return classify_space(available, total);
        }
        unknown("space_unknown", "Cache filesystem space unavailable.")
    }

    pub(super) async fn consistency(
        &self,
        volume: &str,
        deep: bool,
        deadline: std::time::Instant,
    ) -> Finding {
        if !deep {
            return Finding::new(
                Status::Skipped,
                "scan_not_requested",
                "Consistency scan skipped.",
                "Use --deep on a stopped volume for a read-only scan.",
            );
        }
        let Some(dir) = self.dir.get().filter(|_| self.scan.get()).cloned() else {
            return unknown(
                "scan_busy",
                "Cannot verify a stopped volume and cache. Scan skipped.",
            );
        };
        let volume = volume.to_owned();
        let base = self
            .disk
            .get()
            .and_then(|root| root.parent())
            .map(Path::to_owned);
        let Ok(scan) = tokio::task::spawn_blocking(move || {
            check::inspect_local(&volume, &dir, base.as_deref(), Some(deadline))
        })
        .await
        else {
            return unknown("scan_unavailable", "Consistency scan unavailable.");
        };
        let mut f = match scan.outcome {
            check::Outcome::Clean => Finding::new(
                Status::Pass,
                "scan_clean",
                "No consistency findings in scanned data.",
                "None.",
            ),
            check::Outcome::Findings => Finding::new(
                Status::Warning,
                "scan_findings",
                "Consistency scan returned findings.",
                PROTECT,
            ),
            check::Outcome::Incomplete
                if matches!(scan.reason, Some("metadata_busy" | "index_busy")) =>
            {
                unknown("scan_busy", "A database is busy. Scan incomplete.")
            }
            check::Outcome::Incomplete => unknown(
                "scan_incomplete",
                "Incomplete scan. Review coverage before relying on findings.",
            ),
        };
        f.scan = Some(scan);
        f
    }
}

fn inspect_directory(path: Option<&Path>) -> Finding {
    let Some(path) = path else {
        return Finding::new(
            Status::Unknown,
            "root_unavailable",
            "Cannot locate client root.",
            "Check STUDIOFS_CLIENT_ROOT.",
        );
    };
    match std::fs::metadata(path) {
        Ok(meta) if meta.is_dir() => Finding::new(
            Status::Pass,
            "directory_present",
            "Local metadata directory exists.",
            "None.",
        ),
        Ok(_) => Finding::new(
            Status::Fail,
            "not_directory",
            "Local metadata path is not a directory.",
            "Verify the client root and volume name.",
        ),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Finding::new(
            Status::Fail,
            "directory_missing",
            "Local metadata directory missing.",
            "Verify the client root and volume name.",
        ),
        Err(_) => Finding::new(
            Status::Unknown,
            "directory_unreadable",
            "Cannot inspect local metadata directory.",
            "Check local permissions.",
        ),
    }
}

pub(super) fn sync(sample: Option<SyncHealth>) -> Finding {
    let Some(health) = sample else {
        return Finding::new(
            Status::Unknown,
            "no_sample",
            "No sync health sample.",
            "Keep unpublished data and check the original mount for fresh status.",
        );
    };
    let mut finding = match health.outbound {
        Outbound::Synchronized => Finding::new(
            Status::Pass,
            "synchronized",
            "Published at sample time.",
            "None.",
        ),
        Outbound::Pending => Finding::new(
            Status::Warning,
            "pending",
            "Last sample showed pending publication.",
            "Keep the mount running and refresh status.",
        ),
        Outbound::Failed => Finding::new(
            Status::Fail,
            "sync_failed",
            "Last sample showed publication failure.",
            "Keep the cache and investigate upload errors.",
        ),
        Outbound::Unknown => Finding::new(
            Status::Unknown,
            "unconfirmed",
            "Publication unconfirmed.",
            "Check the mount and refresh status.",
        ),
    };
    finding.sync_health = Some(health);
    finding
}

#[derive(Serialize, Default)]
pub(super) struct Storage {
    pub source: &'static str,
    pub index_ready: Option<bool>,
    pub dirty_bytes: Option<u64>,
    pub dirty_objects: Option<usize>,
    pub pinned_bytes: Option<u64>,
    pub pending_bytes: Option<u64>,
    pub pending_bytes_lower_bound: Option<u64>,
    pub pending_uploads: Option<u64>,
}

#[derive(Serialize)]
pub(super) struct Space {
    pub available_bytes: u64,
    pub total_bytes: u64,
}

fn unknown(reason: &'static str, evidence: &'static str) -> Finding {
    Finding::new(Status::Unknown, reason, evidence, PROTECT)
}

fn classify_space(available: u64, total: u64) -> Finding {
    if total == 0 || available > total {
        return unknown("space_unknown", "Invalid disk sample.");
    }
    let mut f = if available < total.div_ceil(10) {
        Finding::new(
            Status::Warning,
            "low_space",
            "Less than 10% of cache filesystem capacity available.",
            "Free unrelated files outside StudioFS. Protect unpublished work.",
        )
    } else {
        Finding::new(
            Status::Pass,
            "space_available",
            "Cache filesystem has at least 10% available.",
            "None.",
        )
    };
    f.space = Some(Space {
        available_bytes: available,
        total_bytes: total,
    });
    f
}

// Only the sample check discovers the owner. Later rows reuse its evidence,
// even if the owner changes while the report is being assembled.
struct Evidence {
    outbound: Finding,
    storage: Finding,
    disk: Option<PathBuf>,
    recorded: Option<PathBuf>,
    scan: bool,
}

impl Evidence {
    fn unavailable(mut storage: Finding) -> Self {
        storage.storage = Some(Storage {
            source: "missing",
            ..Storage::default()
        });
        Self {
            outbound: sync(None),
            storage,
            disk: None,
            recorded: None,
            scan: false,
        }
    }
}

async fn probe(
    root: &Path,
    volume: &str,
    base: Option<&Path>,
    inventory: &OnceCell<Inventory>,
) -> Evidence {
    let path = root.to_owned();
    let name = volume.to_owned();
    let mount = tokio::task::spawn_blocking(move || mount::discover(&path, &name))
        .await
        .map(|(owner, paths)| {
            if !matches!(owner, Mount::Uncertain) {
                let _ = inventory.set(Inventory {
                    volume: volume.to_owned(),
                    owner: owner.clone(),
                    paths,
                });
            }
            owner
        })
        .unwrap_or(Mount::Uncertain);
    let dir = root.join("meta").join(volume);
    match mount {
        Mount::Active(Some(uuid)) => live(root, &dir, volume, &uuid).await,
        Mount::Active(None) => unreachable_mount(),
        Mount::Failed => Evidence::unavailable(Finding::new(
            Status::Fail,
            "mount_failed",
            "Locked record reports mount failure. Shutdown outcome unknown.",
            PROTECT,
        )),
        Mount::Uncertain => Evidence::unavailable(unknown(
            "mount_uncertain",
            "Cannot identify a unique mount owner.",
        )),
        Mount::Stale | Mount::Absent => {
            let name = volume.to_owned();
            let base = base.map(Path::to_owned);
            let Ok((storage, disk, recorded)) =
                tokio::task::spawn_blocking(move || stopped::inspect(&dir, &name, base.as_deref()))
                    .await
            else {
                return Evidence::unavailable(unknown(
                    "metadata_unreadable",
                    "Cannot read local metadata.",
                ));
            };
            let outbound = if matches!(mount, Mount::Stale) {
                unknown(
                    "stale_record",
                    "Leftover mount record without an active lock. Shutdown outcome unknown.",
                )
            } else {
                sync(None)
            };
            Evidence {
                outbound,
                storage,
                scan: disk.is_some(),
                recorded,
                disk,
            }
        }
    }
}

fn unreachable_mount() -> Evidence {
    Evidence::unavailable(unknown(
        "mount_unreachable",
        "Mount lock held. Cannot verify diagnostics or publication.",
    ))
}

async fn live(root: &Path, dir: &Path, volume: &str, uuid: &str) -> Evidence {
    // A writable mount usually excludes header reads. When readable,
    // independently verify the record against the selected database.
    let db = dir.join(format!("{volume}.db"));
    let header = tokio::task::spawn_blocking(move || {
        studiofs_meta::RedbMetaEngine::read_format_info_readonly(db)
    })
    .await;
    let backend = match header {
        Ok(Ok(info)) if info.name == volume && info.uuid == uuid => Some(info.metadata.backend),
        Ok(Ok(_)) => {
            return Evidence::unavailable(unknown(
                "identity_mismatch",
                "Mount record disagrees with local metadata.",
            ));
        }
        _ => None,
    };
    live_sample(
        LocalEvidenceReader::new(root, volume, uuid, backend),
        dir,
        uuid,
    )
    .await
}

async fn live_sample(mut reader: LocalEvidenceReader, dir: &Path, uuid: &str) -> Evidence {
    let Some((sample, g)) = reader.health_with_gauges().await else {
        return unreachable_mount();
    };
    let fresh = sample.validity == Validity::Fresh;
    // Age, identity and protocol checks precede Conflict in the classifier.
    // Partial queue measurements do not invalidate explicit PG failures.
    let current = fresh || (sample.validity == Validity::Conflict && g.backend_matches);
    let mut f = if current && g.rebootstrap {
        Finding::new(
            Status::Fail,
            "rebootstrap_required",
            "Mount reports metadata rebootstrap required.",
            PROTECT,
        )
    } else if current && g.blocked {
        Finding::new(
            Status::Fail,
            "sync_blocked",
            "Mount reports fatal metadata synchronization failure.",
            PROTECT,
        )
    } else if !fresh {
        unknown(
            "sample_not_fresh",
            "Mount replied but the sample cannot establish current state.",
        )
    } else {
        Finding::new(
            Status::Pass,
            "live_mount",
            "Verified mount owns its local state. Database locks are expected.",
            "Leave the mount and its locks in place.",
        )
    };
    f.storage = Some(Storage {
        source: "live",
        dirty_bytes: g.dirty_bytes,
        pending_uploads: g.pending_uploads,
        pending_bytes: g.pending_bytes.filter(|_| g.complete == Some(true)),
        pending_bytes_lower_bound: g.pending_bytes.filter(|_| g.complete == Some(false)),
        ..Storage::default()
    });
    // Never follow an arbitrary IPC-supplied path for a space probe.
    let disk = uuid::Uuid::parse_str(uuid)
        .ok()
        .map(|_| dir.join("cache").join(uuid))
        .filter(|expected| *expected == g.cache_path);

    Evidence {
        outbound: sync(Some(sample)),
        storage: f,
        recorded: Some(g.cache_path),
        disk,
        scan: false,
    }
}
