//! ADR 0024 permits a capability refusal only. A future connect may prompt
//! on stdin after authorization. Disconnect must never read provider input.
use super::{mounted_runtime::normalize_path_for_compare, utils};
use crate::diagnostics::{
    ByosOperation, LocalDiagnosticsClient, LocalDiagnosticsDiscovery,
    discover_local_sessions_read_only,
};
use anyhow::{Result, anyhow, ensure};
use std::path::{Component, Path, PathBuf};

#[derive(clap::Args)]
pub(crate) struct ByosArgs {
    /// Absolute path inside a live mount
    #[arg(value_name = "mounted-path")]
    path: PathBuf,
}

impl std::fmt::Debug for ByosArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ByosArgs").finish_non_exhaustive()
    }
}

impl ByosArgs {
    pub(super) fn execute(&self, operation: ByosOperation) -> Result<i32> {
        let sessions = discover_local_sessions_read_only()
            .map_err(|_| anyhow!("BYOS unavailable. Check live mount discovery."))?;
        let (session, path) = target(&self.path, sessions)?;
        let client = LocalDiagnosticsClient::new(session);
        crate::runtime_bridge::block_on(client.byos(operation, path))?;
        Ok(0)
    }
}

// Match lexically. Even canonicalizing a parent could trigger mounted IO.
fn target(
    path: &Path,
    sessions: Vec<LocalDiagnosticsDiscovery>,
) -> Result<(LocalDiagnosticsDiscovery, String)> {
    let invalid =
        || anyhow!("BYOS unavailable. Specify an absolute path inside a writable live mount.");
    ensure!(
        path.is_absolute() && !path.components().any(|c| c == Component::ParentDir),
        invalid()
    );
    let normalized = normalize_path_for_compare(path).ok_or_else(invalid)?;
    let (depth, session) = sessions
        .into_iter()
        .filter_map(|session| {
            let base = normalize_path_for_compare(Path::new(&session.mount_point))?;
            Path::new(&normalized)
                .starts_with(&base)
                .then(|| (Path::new(&base).components().count(), session))
        })
        .max_by_key(|(depth, _)| *depth)
        .ok_or_else(invalid)?;
    ensure!(
        utils::is_live_session(&session) && !session.read_only,
        invalid()
    );
    let original = utils::normalize_mount_point(path.to_str().ok_or_else(invalid)?);
    let components: Vec<_> = Path::new(&original)
        .components()
        .skip(depth)
        .filter_map(|part| match part {
            Component::Normal(name) => name.to_str(),
            _ => None,
        })
        .collect();
    ensure!(!components.is_empty(), invalid());
    Ok((session, components.join("/")))
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::diagnostics::LocalDiagnosticsEndpoint;

    #[test]
    fn byos_routes_only_inside_the_deepest_writable_live_mount() {
        let mut session = LocalDiagnosticsDiscovery {
            protocol_version: 5,
            session_id: "session".into(),
            volume: "volume".into(),
            volume_uuid: "id".into(),
            bridge: "test".into(),
            mount_point: "/mount".into(),
            pid: 1,
            cache_path: "/cache/id".into(),
            read_only: false,
            started_unix_ms: 0,
            endpoint: LocalDiagnosticsEndpoint::UnixSocket {
                path: "unused".into(),
            },
            auth_token: "fixture".into(),
        };
        for path in ["slot", "/mount", "/mount2/slot", "/mount/../slot"] {
            assert!(target(Path::new(path), vec![session.clone()]).is_err());
        }
        let outer = session.clone();
        session.mount_point = "/mount/nested".into();
        let path = Path::new("/mount/nested/Renders/Slot ");
        let resolve = |inner| target(path, vec![inner, outer.clone()]);
        assert_eq!(resolve(session.clone()).unwrap().1, "Renders/Slot ");
        session.read_only = true;
        assert!(resolve(session.clone()).is_err());
        session.read_only = false;
        session.cache_path = "/cache/snapshot-v2/mount-runtime/smount-test".into();
        assert!(resolve(session).is_err());
    }
}
