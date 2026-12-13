//! PostgreSQL-only `acl_rules` mirror projection helper (SFS-1038).
//!
//! Foreground ACL reads are served from local `redb` populated via `MetaEvent`
//! replay and serving checkpoints. PostgreSQL maintains the `acl_rules` mirror
//! table inside `publish_event_batch` for schema/startup backward compatibility.

use crate::engine::MetaResult;
use crate::shared_metadata::lifecycle::acl::AclProjectionOp;

use super::PgMetaEngine;

/// Applies an ordered stream of [`AclProjectionOp`] mutations to PostgreSQL's
/// `acl_rules` projection table within the caller's publication transaction.
pub(super) async fn apply_pg_acl_projection<'a>(
    tx: &tokio_postgres::Transaction<'_>,
    volume_id: i64,
    ops: impl IntoIterator<Item = AclProjectionOp<'a>>,
) -> MetaResult<()> {
    use std::collections::{BTreeMap, BTreeSet};
    let mut cleared = BTreeSet::new();
    let mut changes = BTreeMap::new();
    for op in ops {
        match op {
            AclProjectionOp::Clear { ino } => {
                cleared.insert(ino as i64);
                changes.remove(&ino);
            }
            AclProjectionOp::Upsert {
                ino,
                principal,
                access_level,
            } => {
                changes
                    .entry(ino)
                    .or_insert_with(BTreeMap::new)
                    .insert(principal, Some(access_level as i16));
            }
            AclProjectionOp::Remove { ino, principal } => {
                changes.entry(ino).or_default().insert(principal, None);
            }
        }
    }
    if !cleared.is_empty() {
        let ids = cleared.into_iter().collect::<Vec<_>>();
        tx.execute(
            "DELETE FROM acl_rules WHERE vol=$1 AND ino=ANY($2::BIGINT[])",
            &[&volume_id, &ids],
        )
        .await
        .map_err(|e| PgMetaEngine::classify_pg_error("postgres acl_rules clear failed", e))?;
    }
    let mut upserts = (Vec::new(), Vec::new(), Vec::new());
    let mut deletes = (Vec::new(), Vec::new());
    for (ino, rules) in changes {
        for (principal, level) in rules {
            if let Some(level) = level {
                upserts.0.push(ino as i64);
                upserts.1.push(principal);
                upserts.2.push(level);
            } else {
                deletes.0.push(ino as i64);
                deletes.1.push(principal);
            }
        }
    }
    if !deletes.0.is_empty() {
        tx.execute(
            "DELETE FROM acl_rules a USING UNNEST($2::BIGINT[], $3::TEXT[]) AS d(ino, principal)
            WHERE a.vol=$1 AND a.ino=d.ino AND a.principal=d.principal",
            &[&volume_id, &deletes.0, &deletes.1],
        )
        .await
        .map_err(|e| PgMetaEngine::classify_pg_error("postgres acl_rules delete failed", e))?;
    }
    if !upserts.0.is_empty() {
        tx.execute("INSERT INTO acl_rules (vol, ino, principal, access_level, updated_at)
            SELECT $1, ino, principal, level, now() FROM UNNEST($2::BIGINT[], $3::TEXT[], $4::SMALLINT[]) AS u(ino, principal, level)
            ON CONFLICT (vol, ino, principal) DO UPDATE SET access_level=EXCLUDED.access_level, updated_at=now()",
            &[&volume_id, &upserts.0, &upserts.1, &upserts.2]).await
            .map_err(|e| PgMetaEngine::classify_pg_error("postgres acl_rules upsert failed", e))?;
    }
    Ok(())
}
