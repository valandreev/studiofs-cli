//! Backend-neutral startup checkpoint bootstrap decisions.
//!
//! A backend reads the remote head and checkpoint descriptor and imports the
//! checkpoint into its local store; these pure functions decide whether the
//! download is needed and whether a downloaded checkpoint may still be
//! imported. A mount whose local view is already within the replayable window
//! keeps replaying events instead of re-importing a checkpoint.

use crate::engine::{MetaError, MetaResult};
use crate::shared_metadata::replication::local_state::snapshot_replay_start_version;

/// Remote head, newest compatible checkpoint, and replay floor observed
/// before a startup checkpoint download.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RemoteHeadCheckpointState {
    pub(crate) remote_head_version: i64,
    pub(crate) checkpoint_version: i64,
    pub(crate) replay_floor: i64,
}

/// Decides whether startup must download the checkpoint.
///
/// Returns `false` when the local view is current or the checkpoint is older
/// than the local view while the local view is still replayable. Fails with
/// [`MetaError::NeedCompatibleCheckpoint`] when the checkpoint is older than
/// the local view and the local view is already below the replay floor.
pub(crate) fn should_download_startup_checkpoint(
    local_version: i64,
    head: RemoteHeadCheckpointState,
) -> MetaResult<bool> {
    if head.remote_head_version <= local_version {
        return Ok(false);
    }
    if head.checkpoint_version < local_version {
        if local_version < head.replay_floor {
            return Err(MetaError::NeedCompatibleCheckpoint {
                replay_floor: head.replay_floor,
            });
        }
        return Ok(false);
    }
    Ok(true)
}

/// Rechecks a downloaded checkpoint against the local view.
///
/// Returns the local replay start version to persist after import, or `None`
/// when the descriptor no longer advances the local view and the download must
/// be discarded.
pub(crate) fn downloaded_checkpoint_replay_start(
    local_version: i64,
    remote_head_version: i64,
    checkpoint_version: i64,
) -> Option<i64> {
    if remote_head_version <= local_version || checkpoint_version < local_version {
        return None;
    }
    Some(snapshot_replay_start_version(
        checkpoint_version,
        remote_head_version,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn head(remote: i64, checkpoint: i64, floor: i64) -> RemoteHeadCheckpointState {
        RemoteHeadCheckpointState {
            remote_head_version: remote,
            checkpoint_version: checkpoint,
            replay_floor: floor,
        }
    }

    #[test]
    fn startup_checkpoint_decision_skips_stale_only_when_above_replay_floor() {
        assert!(!should_download_startup_checkpoint(1, head(2, 0, 0)).unwrap());
        assert!(matches!(
            should_download_startup_checkpoint(2, head(6, 0, 5)),
            Err(MetaError::NeedCompatibleCheckpoint { replay_floor: 5 })
        ));
        assert!(should_download_startup_checkpoint(2, head(6, 5, 5)).unwrap());
    }

    #[test]
    fn startup_checkpoint_decision_skips_current_local_view() {
        assert!(!should_download_startup_checkpoint(6, head(6, 6, 6)).unwrap());
        assert!(!should_download_startup_checkpoint(7, head(6, 0, 9)).unwrap());
    }

    #[test]
    fn downloaded_checkpoint_recheck_discards_non_advancing_descriptor() {
        assert_eq!(downloaded_checkpoint_replay_start(6, 6, 6), None);
        assert_eq!(downloaded_checkpoint_replay_start(5, 9, 4), None);
        assert_eq!(downloaded_checkpoint_replay_start(5, 9, 5), Some(5));
        assert_eq!(downloaded_checkpoint_replay_start(2, 9, 7), Some(7));
        // A checkpoint past the advertised head is clamped to the head.
        assert_eq!(downloaded_checkpoint_replay_start(2, 9, 12), Some(9));
    }
}
