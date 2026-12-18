//! Admission and one-shot shutdown notification for a single mount.

use crate::engine::{MetaError, MetaResult};
use std::sync::Mutex;

/// A mount-scoped denial latch. Workers can observe a rejection before the
/// native bridge has attached, so registering the shutdown handler also checks
/// for an earlier denial. Never retain the engine or VFS in the handler.
#[derive(Default)]
pub struct MountAccess {
    state: Mutex<State>,
    pub(crate) writable_live: bool,
    #[cfg(all(test, feature = "test-successor"))]
    pub(crate) expansion_barrier: Option<std::sync::Arc<tokio::sync::Barrier>>,
}

#[derive(Default)]
enum State {
    #[default]
    Starting,
    Attached(Box<dyn FnOnce() + Send>),
    Revoked,
}

impl MountAccess {
    /// Opt in to backward-compatible schema expansion on a writable live mount.
    /// Snapshot and read-only mounts use the default access latch.
    pub fn writable_live() -> Self {
        Self {
            writable_live: true,
            ..Self::default()
        }
    }

    /// Register the native bridge's nonblocking graceful shutdown request once.
    pub fn on_revoked(&self, request_shutdown: impl FnOnce() + Send + 'static) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        match *state {
            State::Starting => *state = State::Attached(Box::new(request_shutdown)),
            State::Revoked => {
                drop(state);
                request_shutdown();
            }
            // The newest bridge is the one serving; never panic a live mount here.
            State::Attached(_) => {
                tracing::warn!("mount shutdown handler registered twice; replacing it");
                *state = State::Attached(Box::new(request_shutdown));
            }
        }
    }

    /// An explicit rejection is final for this session, even after a later success.
    pub fn is_revoked(&self) -> bool {
        matches!(
            *self.state.lock().unwrap_or_else(|e| e.into_inner()),
            State::Revoked
        )
    }

    #[cfg(feature = "postgres")]
    pub(crate) fn observe_probe(&self, result: &MetaResult<()>) {
        if matches!(result, Err(MetaError::ControllerAccessDenied)) {
            self.revoke();
        }
    }

    #[cfg(feature = "postgres")]
    fn observe_snapshot_probe(&self, result: &MetaResult<()>) {
        if matches!(result, Err(MetaError::UuidMismatch { .. })) {
            self.revoke();
        } else {
            self.observe_probe(result);
        }
    }

    pub(crate) fn revoke(&self) {
        let previous = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            std::mem::replace(&mut *state, State::Revoked)
        };
        if let State::Attached(request_shutdown) = previous {
            tracing::warn!("access to volume metadata was revoked/denied; unmounting");
            request_shutdown();
        }
    }
}

pub(crate) fn admit(local: &str, result: MetaResult<String>) -> MetaResult<()> {
    let remote = result?;
    if local != remote {
        return Err(MetaError::UuidMismatch {
            local: local.to_owned(),
            remote,
        });
    }
    Ok(())
}

#[cfg(feature = "postgres")]
mod snapshot;
#[cfg(feature = "postgres")]
pub use snapshot::SnapshotAccessMonitor;

#[cfg(feature = "postgres")]
pub(crate) fn admit_snapshot(local: &str, result: MetaResult<Option<String>>) -> MetaResult<()> {
    // A blank identity cannot prove access, even if the local value matches.
    // Compare nonblank identifiers exactly as supplied by the controller.
    let remote = result?
        .filter(|uuid| !uuid.trim().is_empty())
        .ok_or_else(|| MetaError::UuidMismatch {
            local: local.to_owned(),
            remote: String::new(),
        })?;
    admit(local, Ok(remote))
}

#[cfg(all(test, feature = "postgres"))]
pub(crate) fn assert_snapshot_absence(result: MetaResult<Option<String>>) {
    let access = MountAccess::default();
    for error in [
        MetaError::Storage("missing".into()),
        MetaError::RemoteUnavailable(String::new()),
        MetaError::Timeout(String::new()),
        crate::shared_metadata::SharedMetadataError::NotFound {
            resource: "unrelated",
        }
        .into_meta_error(),
    ] {
        access.observe_snapshot_probe(&admit_snapshot("original", Err(error)));
        assert!(!access.is_revoked());
    }
    let missing = admit_snapshot("original", result);
    assert!(matches!(
        &missing,
        Err(MetaError::UuidMismatch { local, remote }) if local == "original" && remote.is_empty()
    ));
    access.observe_snapshot_probe(&missing);
    assert!(access.is_revoked());
    let (tx, rx) = std::sync::mpsc::channel();
    access.on_revoked(move || tx.send(()).unwrap());
    access.observe_snapshot_probe(&missing);
    access.observe_snapshot_probe(&Ok(()));
    assert!(access.is_revoked());
    assert_eq!(rx.try_iter().count(), 1);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "postgres")]
    #[test]
    fn snapshot_admission_requires_a_nonblank_exact_identity() {
        for blank in ["", " ", "\t\n"] {
            for (local, remote) in [(blank, blank), (blank, "volume"), ("volume", blank)] {
                assert!(matches!(
                    admit_snapshot(local, Ok(Some(remote.into()))),
                    Err(MetaError::UuidMismatch { .. })
                ));
            }
        }
        assert!(admit_snapshot("volume", Ok(Some("volume".into()))).is_ok());
        assert!(matches!(
            admit_snapshot("volume", Ok(Some(" volume".into()))),
            Err(MetaError::UuidMismatch { .. })
        ));
        assert!(matches!(
            admit_snapshot("", Err(MetaError::Timeout(String::new()))),
            Err(MetaError::Timeout(_))
        ));
    }

    #[cfg(feature = "postgres")]
    #[test]
    fn snapshot_access_identity_change_revokes_once() {
        let access = MountAccess::default();
        let (tx, rx) = std::sync::mpsc::channel();
        access.on_revoked(move || tx.send(()).unwrap());
        access.observe_snapshot_probe(&Err(MetaError::Timeout(String::new())));
        assert!(!access.is_revoked());
        let mismatch = admit("original", Ok("replacement".into()));
        access.observe_snapshot_probe(&mismatch);
        assert!(access.is_revoked());
        access.observe_snapshot_probe(&mismatch);
        access.observe_snapshot_probe(&Ok(()));
        assert!(access.is_revoked());
        assert_eq!(rx.try_iter().count(), 1);
    }

    #[cfg(feature = "postgres")]
    #[test]
    fn snapshot_access_outage_then_denial() {
        let access = MountAccess::default();
        let (tx, rx) = std::sync::mpsc::channel();
        access.on_revoked(move || tx.send(()).unwrap());
        access.observe_snapshot_probe(&Err(MetaError::Timeout(String::new())));
        assert!(!access.is_revoked());
        access.observe_snapshot_probe(&Ok(()));
        access.observe_snapshot_probe(&Err(MetaError::ControllerAccessDenied));
        rx.try_recv().unwrap();
        assert!(access.is_revoked());
    }

    #[test]
    fn mount_access_requires_positive_identity_proof() {
        assert!(admit("volume", Ok("volume".into())).is_ok());
        assert!(matches!(
            admit("volume", Ok("other".into())),
            Err(MetaError::UuidMismatch { .. })
        ));
        for error in [
            MetaError::RemoteUnavailable(String::new()),
            MetaError::Timeout(String::new()),
            MetaError::ControllerAccessDenied,
        ] {
            assert_eq!(
                admit("volume", Err(error.clone())).unwrap_err().to_string(),
                error.to_string()
            );
        }
    }

    #[test]
    fn mount_access_denial_before_attach_is_not_lost() {
        let access = MountAccess::default();
        access.revoke();
        let (tx, rx) = std::sync::mpsc::channel();
        access.on_revoked(move || tx.send(()).unwrap());
        rx.try_recv().expect("early denial must request shutdown");
    }

    #[test]
    fn mount_access_second_registration_replaces_handler() {
        let access = MountAccess::default();
        let (tx, rx) = std::sync::mpsc::channel();
        let first = tx.clone();
        access.on_revoked(move || first.send("first").unwrap());
        access.on_revoked(move || tx.send("second").unwrap());
        access.revoke();
        assert_eq!(rx.try_recv(), Ok("second"));
        assert!(rx.try_recv().is_err());
    }
}
