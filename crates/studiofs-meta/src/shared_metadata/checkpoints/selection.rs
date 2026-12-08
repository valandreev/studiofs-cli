//! Backend-neutral compatible serving checkpoint selection (SFS-1011).
//!
//! The baseline slot (byte format 4, schema 1) is always present once a
//! checkpoint is published and is the event-log prune anchor. Newer encodings
//! may exist beside it. Selection asks the backend for the newest compatible
//! cut, preferring the newer encoding on a tie. If a selected alternative
//! fails integrity or decode checks, it is excluded and selection retries, up
//! to [`MAX_ALTERNATIVE_CHECKPOINT_RETRIES`] times, before falling back to the
//! baseline slot. Every candidate must cover the replay floor, or selection
//! reports [`MetaError::NeedCompatibleCheckpoint`].
//!
//! The backend runs each candidate query; callers keep all queries inside one
//! consistent read so the baseline and alternatives describe the same state.

use std::future::Future;

use crate::engine::{
    BootstrapCheckpointDescriptor, CheckpointDescriptorFailure, CheckpointEncoding, MetaError,
    MetaResult,
};
use crate::shared_metadata::{
    CompatibleCheckpointQuery, RemoteCallContext, SharedMetadataError, SharedVolumeBootstrapPort,
};
use crate::snapshot::ServingCheckpoint;
use crate::version::{SERVING_CHECKPOINT_FORMAT, SERVING_CHECKPOINT_SCHEMA};

/// Alternatives tried before falling back to the baseline slot.
pub(crate) const MAX_ALTERNATIVE_CHECKPOINT_RETRIES: usize = 8;

/// An alternative encoding rejected during this selection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ExcludedCheckpoint {
    pub(crate) encoding: CheckpointEncoding,
    pub(crate) version: i64,
}

/// Which candidate the backend should return.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum CheckpointSelection {
    /// Newest compatible cut across the baseline slot and alternative encodings,
    /// skipping `excluded`.
    Compatible { excluded: Vec<ExcludedCheckpoint> },
    /// Only the baseline slot.
    BaselineOnly,
}

/// Rejects a candidate this binary cannot bootstrap from.
///
/// A cut below `replay_floor` cannot be continued by replay. When
/// `incompatible_alternative` is set, the backend saw a newer encoding this
/// binary cannot decode and no compatible cut covering the floor.
pub(crate) fn check_bootstrap_descriptor_compatibility(
    descriptor: &BootstrapCheckpointDescriptor,
    replay_floor: i64,
    incompatible_alternative: bool,
) -> MetaResult<()> {
    crate::check_volume_format(descriptor.metadata_format_version)?;
    if !descriptor.format_info_bytes.is_empty()
        && let Err(
            error @ (MetaError::UnsupportedFormatVersion { .. }
            | MetaError::UpgradeRequired { .. }
            | MetaError::NeedsMigration { .. }),
        ) = crate::decode_format_info(&descriptor.format_info_bytes)
    {
        return Err(error);
    }
    if incompatible_alternative
        || (descriptor.checkpoint_version >= 0 && descriptor.checkpoint_version < replay_floor)
    {
        return Err(MetaError::NeedCompatibleCheckpoint { replay_floor });
    }
    Ok(())
}

/// Selects and decodes a serving checkpoint.
///
/// `select` returns the backend's candidate for a selection, already checked
/// with [`check_bootstrap_descriptor_compatibility`]. `decode` validates and
/// decodes it. An alternative encoding that fails its checksum, payload, or
/// envelope identity check, or uses an unsupported encoding, is excluded and
/// selection retries. A repeated rejection or an exhausted budget falls back to
/// the baseline slot. Baseline failures are returned unchanged.
pub(crate) async fn select_and_decode_checkpoint<S, Fut, D, T>(
    has_alternatives: bool,
    mut select: S,
    decode: D,
) -> MetaResult<(BootstrapCheckpointDescriptor, T)>
where
    S: FnMut(CheckpointSelection) -> Fut,
    Fut: Future<Output = MetaResult<BootstrapCheckpointDescriptor>>,
    D: Fn(&BootstrapCheckpointDescriptor) -> MetaResult<T>,
{
    let mut excluded = Vec::new();
    loop {
        let selection = if has_alternatives && excluded.len() < MAX_ALTERNATIVE_CHECKPOINT_RETRIES {
            CheckpointSelection::Compatible {
                excluded: excluded.clone(),
            }
        } else {
            CheckpointSelection::BaselineOnly
        };
        let descriptor = select(selection).await?;
        match decode(&descriptor) {
            Err(
                MetaError::InvalidCheckpointDescriptor {
                    reason:
                        CheckpointDescriptorFailure::Checksum
                        | CheckpointDescriptorFailure::CheckpointBytes
                        | CheckpointDescriptorFailure::EnvelopeIdentity,
                }
                | MetaError::UnsupportedCheckpointEncoding { .. },
            ) if descriptor.checkpoint_encoding.is_some() => {
                if let Some(encoding) = descriptor.checkpoint_encoding {
                    let rejected = ExcludedCheckpoint {
                        encoding,
                        version: descriptor.checkpoint_version,
                    };
                    if !excluded.contains(&rejected) {
                        excluded.push(rejected);
                        continue;
                    }
                }
                let baseline = select(CheckpointSelection::BaselineOnly).await?;
                let checkpoint = decode(&baseline)?;
                return Ok((baseline, checkpoint));
            }
            result => return result.map(|checkpoint| (descriptor, checkpoint)),
        }
    }
}

/// Selects and decodes the serving checkpoint through a shared bootstrap
/// port, with the alternative-exclusion retry and baseline fallback of
/// [`select_and_decode_checkpoint`]. Each candidate is one port read.
pub(crate) async fn read_serving_checkpoint_via_port(
    port: &dyn SharedVolumeBootstrapPort,
    volume_id: i64,
    ctx: &RemoteCallContext,
) -> MetaResult<(BootstrapCheckpointDescriptor, ServingCheckpoint)> {
    select_and_decode_checkpoint(
        true,
        |selection| async move {
            let query = match selection {
                CheckpointSelection::Compatible { excluded } => CompatibleCheckpointQuery {
                    min_format: SERVING_CHECKPOINT_FORMAT.min_supported as i16,
                    max_format: ServingCheckpoint::FORMAT_VERSION,
                    min_schema: SERVING_CHECKPOINT_SCHEMA.min_supported as i16,
                    max_schema: ServingCheckpoint::SCHEMA_VERSION,
                    excluded: excluded
                        .iter()
                        .map(|item| (item.encoding.format, item.encoding.schema, item.version))
                        .collect(),
                },
                // An empty encoding range admits only the baseline slot.
                CheckpointSelection::BaselineOnly => CompatibleCheckpointQuery {
                    min_format: 1,
                    max_format: 0,
                    min_schema: 1,
                    max_schema: 0,
                    excluded: Vec::new(),
                },
            };
            port.read_compatible_checkpoint(volume_id, &query, ctx)
                .await
                .map(|result| result.descriptor)
                .map_err(SharedMetadataError::into_meta_error)
        },
        BootstrapCheckpointDescriptor::validate_and_decode,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    const BASELINE_VERSION: i64 = 10;

    fn descriptor(encoding: Option<(i16, i16)>, version: i64) -> BootstrapCheckpointDescriptor {
        BootstrapCheckpointDescriptor {
            volume_id: 1,
            volume_uuid: "00000000-0000-0000-0000-000000000001".to_owned(),
            format_info_bytes: Vec::new(),
            metadata_format_version: crate::version::SHARED_VOLUME_FORMAT.current,
            remote_head_version: 20,
            checkpoint_version: version,
            checkpoint_encoding: encoding
                .map(|(format, schema)| CheckpointEncoding { format, schema }),
            checkpoint_bytes: Vec::new(),
            checkpoint_sha256: Vec::new(),
            publication_state: "published".to_owned(),
            publication_generation: 1,
        }
    }

    /// Backend fake: returns alternatives newest first, skipping excluded ones.
    fn select_from(
        alternatives: &[(i16, i16, i64)],
        calls: &RefCell<Vec<CheckpointSelection>>,
        selection: CheckpointSelection,
    ) -> MetaResult<BootstrapCheckpointDescriptor> {
        calls.borrow_mut().push(selection.clone());
        Ok(match selection {
            CheckpointSelection::BaselineOnly => descriptor(None, BASELINE_VERSION),
            CheckpointSelection::Compatible { excluded } => alternatives
                .iter()
                .find(|(format, schema, version)| {
                    !excluded.contains(&ExcludedCheckpoint {
                        encoding: CheckpointEncoding {
                            format: *format,
                            schema: *schema,
                        },
                        version: *version,
                    })
                })
                .map_or_else(
                    || descriptor(None, BASELINE_VERSION),
                    |(format, schema, version)| descriptor(Some((*format, *schema)), *version),
                ),
        })
    }

    fn run(
        alternatives: &[(i16, i16, i64)],
        has_alternatives: bool,
        decode: impl Fn(&BootstrapCheckpointDescriptor) -> MetaResult<i64>,
    ) -> (MetaResult<i64>, Vec<CheckpointSelection>) {
        let calls = RefCell::new(Vec::new());
        let result = futures::executor::block_on(select_and_decode_checkpoint(
            has_alternatives,
            |selection| std::future::ready(select_from(alternatives, &calls, selection)),
            decode,
        ))
        .map(|(descriptor, decoded)| {
            assert_eq!(descriptor.checkpoint_version, decoded);
            decoded
        });
        (result, calls.into_inner())
    }

    #[test]
    fn newest_compatible_alternative_is_selected_without_retry() {
        let (result, calls) = run(&[(6, 2, 15)], true, |d| Ok(d.checkpoint_version));
        assert_eq!(result.expect("select alternative"), 15);
        assert_eq!(calls.len(), 1);
    }

    #[test]
    fn corrupt_alternative_is_excluded_and_the_next_candidate_selected() {
        let (result, calls) = run(&[(6, 2, 15), (5, 1, 12)], true, |d| {
            match d.checkpoint_encoding {
                Some(CheckpointEncoding { format: 6, .. }) => {
                    Err(MetaError::InvalidCheckpointDescriptor {
                        reason: CheckpointDescriptorFailure::Checksum,
                    })
                }
                _ => Ok(d.checkpoint_version),
            }
        });
        assert_eq!(result.expect("fall through to older encoding"), 12);
        assert_eq!(
            calls.last(),
            Some(&CheckpointSelection::Compatible {
                excluded: vec![ExcludedCheckpoint {
                    encoding: CheckpointEncoding {
                        format: 6,
                        schema: 2
                    },
                    version: 15,
                }],
            })
        );
    }

    #[test]
    fn unsupported_alternatives_fall_back_to_the_baseline_slot() {
        let (result, _) = run(&[(8, 1, 16)], true, |d| match d.checkpoint_encoding {
            Some(CheckpointEncoding { format, schema }) => {
                Err(MetaError::UnsupportedCheckpointEncoding { format, schema })
            }
            None => Ok(d.checkpoint_version),
        });
        assert_eq!(result.expect("baseline fallback"), BASELINE_VERSION);
    }

    #[test]
    fn exhausted_retry_budget_selects_the_baseline_slot() {
        let alternatives: Vec<_> = (0..20).map(|i| (6, 2, 30 - i)).collect();
        let (result, calls) = run(&alternatives, true, |d| match d.checkpoint_encoding {
            Some(_) => Err(MetaError::InvalidCheckpointDescriptor {
                reason: CheckpointDescriptorFailure::CheckpointBytes,
            }),
            None => Ok(d.checkpoint_version),
        });
        assert_eq!(result.expect("baseline after budget"), BASELINE_VERSION);
        assert_eq!(calls.len(), MAX_ALTERNATIVE_CHECKPOINT_RETRIES + 1);
        assert_eq!(calls.last(), Some(&CheckpointSelection::BaselineOnly));
    }

    #[test]
    fn baseline_failure_and_backend_refusals_are_not_retried() {
        let (result, calls) = run(&[], false, |_| {
            Err(MetaError::InvalidCheckpointDescriptor {
                reason: CheckpointDescriptorFailure::Checksum,
            })
        });
        assert!(matches!(
            result,
            Err(MetaError::InvalidCheckpointDescriptor { .. })
        ));
        assert_eq!(calls, vec![CheckpointSelection::BaselineOnly]);

        let calls = RefCell::new(0);
        let result = futures::executor::block_on(select_and_decode_checkpoint(
            true,
            |_| {
                *calls.borrow_mut() += 1;
                std::future::ready(Err(MetaError::NeedCompatibleCheckpoint { replay_floor: 9 }))
            },
            |d: &BootstrapCheckpointDescriptor| Ok(d.checkpoint_version),
        ));
        assert!(matches!(
            result,
            Err(MetaError::NeedCompatibleCheckpoint { replay_floor: 9 })
        ));
        assert_eq!(*calls.borrow(), 1);
    }

    #[test]
    fn cut_below_the_replay_floor_needs_a_compatible_checkpoint() {
        let candidate = descriptor(None, 4);
        assert!(matches!(
            check_bootstrap_descriptor_compatibility(&candidate, 5, false),
            Err(MetaError::NeedCompatibleCheckpoint { replay_floor: 5 })
        ));
        assert!(check_bootstrap_descriptor_compatibility(&candidate, 4, false).is_ok());
        assert!(matches!(
            check_bootstrap_descriptor_compatibility(&candidate, 0, true),
            Err(MetaError::NeedCompatibleCheckpoint { replay_floor: 0 })
        ));
    }
}
