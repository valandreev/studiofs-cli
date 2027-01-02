//! Single-key, read-only admission. No Janitor lease or deletion claim.
use crate::pg_engine::PgMetaEngine;
use crate::tier::{TierChoice, TierError, TierPolicyStore, TierSnapshot, TierTarget};

pub(super) fn qualify(
    engine: &PgMetaEngine,
    owner: &TierSnapshot,
    token: uuid::Uuid,
    object: u64,
) -> Result<(), TierError> {
    let TierTarget::Entry { ino, .. } = &owner.target else {
        return Err(TierError::Unsupported);
    };
    if (owner.choice() != Some(&TierChoice::Default) && !owner.cold_requested())
        || owner.mapping().is_none()
        || (owner.hot_quota().is_none() && owner.rustfs_tag().is_none())
        || owner.attr.as_ref().is_none_or(|a| a.nlink != 1)
        || !engine.published_objects(owner, 1024)?.contains(&object)
    {
        return Err(TierError::Protected);
    }
    engine.local.tier_ancestry(owner)?;
    engine.check_coordinator()?;
    engine.validate(owner, token)?;
    if !engine.sole_tier_reference(owner, *ino, object)? {
        return Err(TierError::Protected);
    }
    engine.validate(owner, token)
}

impl PgMetaEngine {
    fn sole_tier_reference(
        &self,
        owner: &TierSnapshot,
        ino: u64,
        object: u64,
    ) -> Result<bool, TierError> {
        let volume = self.volume_id;
        let uuid = owner.uuid.clone();
        let head = owner.head;
        #[cfg(feature = "redis")]
        if let Some(adapter) = self.backend.redis_adapter().cloned() {
            let ctx = crate::shared_metadata::RemoteCallContext::with_timeout(
                self.port_deadline_budget(),
                tokio_util::sync::CancellationToken::new(),
            );
            return Ok(self.run_async(async move {
                adapter
                    .sole_tier_reference(volume, &uuid, head, ino, object, &ctx)
                    .await
                    .map_err(crate::shared_metadata::SharedMetadataError::into_meta_error)
            })?);
        }
        let pg_id = |id| i64::try_from(id).map_err(|_| TierError::Unsupported);
        let (head, ino, object) = (pg_id(head)?, pg_id(ino)?, pg_id(object)?);
        let pool = self.require_pg_pool("tier qualification")?;
        let timeout = self.command_timeout;
        Ok(self.run_async(async move {
            Self::with_postgres_client_timeout(pool, timeout, "tier qualification", move |client| {
                Box::pin(async move {
                    client
                        .query_one(
                            include_str!("tier_reference.sql"),
                            &[&volume, &uuid, &head, &ino, &object],
                        )
                        .await
                        .map(|row| row.get(0))
                        .map_err(|e| Self::classify_pg_error("tier qualification failed", e))
                })
            })
            .await
        })?)
    }
}

use crate::tier::TierIndex;
pub(super) fn page(engine: &PgMetaEngine, scan: &mut TierIndex) -> Result<bool, TierError> {
    engine.check_coordinator()?;
    let current = engine.sample(crate::tier::TierTarget::Volume)?;
    if current != scan.volume {
        let edges = published_edges(engine, scan, &current)?;
        scan.extend_discovery(&edges, current)?;
        // If the graph cursors are exhausted, repeat the authority sentinel
        // and Valkey cardinality checks without advancing the journal.
        if scan.phase == 3 {
            engine.tier_page(scan)?;
        }
    }
    engine.validate(&scan.volume, scan.token)?;
    if scan.phase == 3 {
        let items = engine.local.tier_receipts(scan.cursor.0)?;
        if let Some(last) = items.last() {
            scan.cursor.0 = last.object;
            scan.merge(&[], &items)?;
        } else {
            scan.phase = 4
        }
    } else if scan.phase < 3 {
        engine.tier_page(scan)?;
    }
    engine.validate(&scan.volume, scan.token)?;
    Ok(scan.phase == 4)
}

impl PgMetaEngine {
    fn tier_page(&self, scan: &mut TierIndex) -> Result<(), TierError> {
        let volume = self.volume_id;
        let uuid = scan.volume.uuid.clone();
        let head = scan.volume.head;
        let (a, b) = scan.cursor;
        let phase = scan.phase;
        #[cfg(feature = "redis")]
        if let Some(adapter) = self.backend.redis_adapter().cloned() {
            let ctx = crate::shared_metadata::RemoteCallContext::with_timeout(
                self.port_deadline_budget(),
                tokio_util::sync::CancellationToken::new(),
            );
            let page = self.run_async(async move {
                adapter
                    .tier_inventory(volume, &uuid, head, (phase, a), &ctx)
                    .await
                    .map_err(crate::shared_metadata::SharedMetadataError::into_meta_error)
            })?;
            let [cursor, open, history, items @ ..] = page.as_slice() else {
                return Err(TierError::Stale);
            };
            let number = |v: &str| v.parse::<u64>().map_err(|_| TierError::Unsupported);
            let counts = (number(open)?, number(history)?);
            if scan
                .expected
                .replace(counts)
                .is_some_and(|old| old != counts)
            {
                return Err(TierError::Stale);
            }
            if phase == 3 {
                return Ok(());
            }
            let rows = items
                .iter()
                .map(|s| {
                    let (ino, id) = s.split_once(':').ok_or(TierError::Unsupported)?;
                    Ok((
                        ino.parse::<i64>().map_err(|_| TierError::Unsupported)?,
                        number(id)?,
                    ))
                })
                .collect::<Result<Vec<_>, TierError>>()?;
            scan.merge(&rows, &[])?;
            scan.cursor = (number(cursor)?, 0);
            if scan.cursor.0 == 0 {
                scan.phase += 1
            }
            return Ok(());
        }
        let signed = |n| i64::try_from(n).map_err(|_| TierError::Unsupported);
        let (head, phase, a, b) = (signed(head)?, i64::from(phase), signed(a)?, signed(b)?);
        let pool = self.require_pg_pool("tier inventory")?;
        let timeout = self.command_timeout;
        let mut rows = self.run_async(async move {
            Self::with_postgres_client_timeout(pool, timeout, "tier inventory", move |client| {
                Box::pin(async move {
                    client
                        .query(
                            include_str!("tier_inventory.sql"),
                            &[&volume, &uuid, &head, &phase, &a, &b],
                        )
                        .await
                        .map(|rows| {
                            rows.into_iter()
                                .map(|r| {
                                    (r.get::<_, i64>(0), r.get::<_, i64>(1), r.get::<_, i64>(2))
                                })
                                .collect::<Vec<_>>()
                        })
                        .map_err(|e| Self::classify_pg_error("tier inventory failed", e))
                })
            })
            .await
        })?;
        if !rows.contains(&(0, 0, 0)) {
            return Err(TierError::Stale);
        }
        if phase == 3 {
            return Ok(());
        }
        rows.retain(|r| *r != (0, 0, 0));
        let mut next = (a, b);
        let mut input = Vec::new();
        for &(ino, id, start) in &rows {
            if id <= 0 || start < 0 || (phase == 0 && ino <= 0) {
                return Err(TierError::Unsupported);
            }
            next = next.max(if phase == 0 { (ino, id) } else { (id, start) });
            input.push((ino, id as u64));
        }
        scan.merge(&input, &[])?;
        if rows.len() < 32 {
            scan.phase = if phase == 0 { 1 } else { 3 };
            scan.cursor = (0, 0);
        } else {
            scan.cursor = (next.0 as u64, next.1 as u64)
        }
        Ok(())
    }
}

// Bridge only complete ordinary publication tails, with no policy writes.
pub(super) fn publication_tail(
    engine: &PgMetaEngine,
    index: &mut TierIndex,
    current: &TierSnapshot,
) -> Result<Vec<u64>, TierError> {
    if index.phase != 4 {
        return Err(TierError::Stale);
    }
    let mut ids = std::collections::BTreeSet::new();
    for (_, id) in published_edges(engine, index, current)? {
        if !index.contains(id)? {
            ids.insert(id);
        }
    }
    if ids.is_empty() {
        return Err(TierError::Stale);
    }
    index.reserve_tail(ids, current.clone())
}

fn published_edges(
    engine: &PgMetaEngine,
    index: &TierIndex,
    current: &TierSnapshot,
) -> Result<Vec<(u64, u64)>, TierError> {
    use crate::shared_metadata::{
        RemoteCallContext, ReplayPageRequest, SharedMetadataError,
        replication::remote_apply::RemoteApplyCoordinator,
    };
    use crate::tier::tail;
    let base = &index.volume;
    if !base.same_subject(current) || current.head <= base.head || current.head - base.head > 32 {
        return Err(TierError::Stale);
    }
    engine.check_coordinator()?;
    engine.validate(current, index.token)?;
    let adapter = engine.shared_adapter();
    let ctx = RemoteCallContext::with_timeout(
        engine.port_deadline_budget(),
        tokio_util::sync::CancellationToken::new(),
    );
    let request = ReplayPageRequest {
        volume_id: engine.volume_id,
        after_version: base.head.try_into().map_err(|_| TierError::Stale)?,
        target_version: current.head.try_into().map_err(|_| TierError::Stale)?,
        max_batches: 32,
        max_response_bytes: 1 << 20,
    };
    if let Some(edges) = tail::read(&index.reader, request.after_version, request.target_version) {
        return if edges.is_empty() {
            Err(TierError::Stale)
        } else {
            Ok(edges)
        };
    }
    let page = engine
        .run_async(async move {
            adapter
                .read_event_page(&request, &ctx)
                .await
                .map_err(SharedMetadataError::into_meta_error)
        })
        .map_err(tail_read_error)?;
    if page.oversized || page.response_bytes > request.max_response_bytes {
        return Err(TierError::Stale);
    }
    let batches = RemoteApplyCoordinator::decode_replayed_rows(&page.rows, "")?;
    RemoteApplyCoordinator::validate_decoded_batch_continuity(
        request.after_version,
        &batches,
        request.target_version,
    )?;
    if batches.last().map(|b| b.batch_version) != Some(request.target_version) {
        return Err(TierError::Stale);
    }
    let edges = tail::project(&batches)
        .ok_or(TierError::Stale)?
        .into_iter()
        .flat_map(|(_, e)| e)
        .collect::<Vec<_>>();
    if edges.is_empty() || edges.len() > 32 {
        return Err(TierError::Stale);
    }
    Ok(edges)
}

fn tail_read_error(error: crate::MetaError) -> TierError {
    // The scan can predate the replay floor even when the mount is current.
    // Restart inventory when the missing tail can no longer be verified.
    match error {
        crate::MetaError::RebootstrapRequired { .. } => TierError::Stale,
        other => TierError::Metadata(other),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MetaError;

    #[test]
    fn pruned_tier_tail_invalidates_scan_without_masking_storage_errors() {
        let pruned = MetaError::RebootstrapRequired {
            local_version: 44,
            retained_floor: 45,
            checkpoint_version: 45,
            target_version: 45,
        };
        assert!(matches!(tail_read_error(pruned), TierError::Stale));
        assert!(matches!(
            tail_read_error(MetaError::Storage("read failed".into())),
            TierError::Metadata(MetaError::Storage(_))
        ));
    }
}
