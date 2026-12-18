use super::{Finding, Status, SyncHealth};
use crate::{cli::utils, diagnostics::model::Outbound};

pub(super) async fn directory(volume: &str, local_only: bool) -> Finding {
    let volume = volume.to_owned();
    directory_with(move || {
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
    resolve: impl FnOnce() -> anyhow::Result<std::path::PathBuf> + Send + 'static,
) -> Finding {
    tokio::task::spawn_blocking(move || inspect_directory(resolve()))
        .await
        .unwrap_or_else(|_| Finding::unavailable("Cannot inspect local metadata directory."))
}

fn inspect_directory(path: anyhow::Result<std::path::PathBuf>) -> Finding {
    let Ok(path) = path else {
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
            "Check the mount and request fresh status.",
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
