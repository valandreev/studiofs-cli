//! Detached snapshot mount admission, access heartbeat and credential refresh.
use super::{MetaError, MetaResult, MountAccess};
use crate::{PgMetaEngine, schema::FormatInfo};
use std::sync::{Arc, mpsc};
use std::thread::{self, JoinHandle};

/// Owns the snapshot's independent controller heartbeat until native teardown.
pub struct SnapshotAccessMonitor {
    stop: mpsc::Sender<()>,
    worker: Option<JoinHandle<()>>,
}

impl SnapshotAccessMonitor {
    /// Require fresh admission before serving and recheck until dropped.
    pub fn start(
        info: FormatInfo,
        access: Arc<MountAccess>,
        observer: crate::engine::SharedS3CredentialsObserver,
    ) -> MetaResult<Self> {
        PgMetaEngine::check_snapshot_access(&info)?;
        Self::spawn(move || {
            let result = PgMetaEngine::check_snapshot_access(&info);
            access.observe_snapshot_probe(&result);
            if result.is_err() {
                return !access.is_revoked();
            }
            // A format read is not an access probe. A failed refresh keeps
            // the last known pair and cannot revoke the mount.
            refresh(
                &info,
                || crate::read_remote_snapshot_format_info(&info).ok()?.1,
                &*observer,
            );
            true
        })
    }

    fn spawn(mut heartbeat: impl FnMut() -> bool + Send + 'static) -> MetaResult<Self> {
        let (stop, receiver) = mpsc::channel();
        let worker = thread::Builder::new()
            .name("snapshot-access".into())
            .spawn(move || {
                while matches!(
                    receiver.recv_timeout(
                        crate::shared_metadata::replication::sessions::HEARTBEAT_INTERVAL
                    ),
                    Err(mpsc::RecvTimeoutError::Timeout)
                ) {
                    if !heartbeat() {
                        break;
                    }
                }
            })
            .map_err(|_| MetaError::Storage("could not start snapshot access monitor".into()))?;
        Ok(Self {
            stop,
            worker: Some(worker),
        })
    }
}

fn refresh(
    info: &FormatInfo,
    read: impl FnOnce() -> Option<FormatInfo>,
    observer: &dyn Fn(&str, &str),
) {
    if let Some(shared) = read()
        && shared.uuid == info.uuid
        && shared.name == info.name
        && crate::ensure_supported_format_version(&shared).is_ok()
    {
        observer(&shared.access_key, &shared.secret_key);
    }
}

impl Drop for SnapshotAccessMonitor {
    fn drop(&mut self) {
        let _ = self.stop.send(());
        if let Some(worker) = self.worker.take()
            && worker.join().is_err()
        {
            tracing::warn!("snapshot access monitor exited unexpectedly");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::MetadataBackend;

    #[test]
    fn snapshot_monitor_joins_and_releases_its_state() {
        let state = Arc::new(());
        let held = state.clone();
        let monitor = SnapshotAccessMonitor::spawn(move || Arc::strong_count(&held) > 0).unwrap();
        drop(monitor);
        assert_eq!(Arc::strong_count(&state), 1);
    }

    #[test]
    fn snapshot_refresh_only_delivers_matching_credentials() {
        let mut info = FormatInfo::new(
            "demo".into(),
            "id".into(),
            crate::FormatInfoDataStore {
                endpoint: "mounted".into(),
                bucket: "bucket".into(),
                access_key: "a".into(),
                secret_key: "b".into(),
                region: String::new(),
            },
            4,
        )
        .unwrap();
        let mut shared = info.clone();
        shared.access_key = "rotated".into();
        shared.secret_key = "updated".into();
        shared.endpoint = "other".into();
        let delivered = std::cell::Cell::new(false);
        let observe = |a: &str, b: &str| delivered.set(a == "rotated" && b == "updated");
        let mut wrong = shared.clone();
        wrong.uuid.clear();
        for backend in [MetadataBackend::Postgres, MetadataBackend::RedisCompatible] {
            info.metadata.backend = backend;
            delivered.set(false);
            refresh(&info, || None, &observe);
            refresh(&info, || Some(wrong.clone()), &observe);
            assert!(!delivered.get());
            refresh(&info, || Some(shared.clone()), &observe);
            assert!(delivered.get(), "no credential refresh for {backend:?}");
            assert_eq!(info.endpoint, "mounted");
        }
    }
}
