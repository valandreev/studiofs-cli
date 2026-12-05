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
    for op in ops {
        match op {
            AclProjectionOp::Upsert {
                ino,
                principal,
                access_level,
            } => {
                tx.execute(
                    r#"
                    INSERT INTO acl_rules (vol, ino, principal, access_level, updated_at)
                    VALUES ($1, $2, $3, $4, now())
                    ON CONFLICT (vol, ino, principal) DO UPDATE
                    SET access_level = EXCLUDED.access_level,
                        updated_at = now()
                    "#,
                    &[
                        &volume_id,
                        &(ino as i64),
                        &principal,
                        &(access_level as i16),
                    ],
                )
                .await
                .map_err(|e| {
                    PgMetaEngine::classify_pg_error("postgres acl_rules upsert failed", e)
                })?;
            }
            AclProjectionOp::Remove { ino, principal } => {
                tx.execute(
                    "DELETE FROM acl_rules WHERE vol=$1 AND ino=$2 AND principal=$3",
                    &[&volume_id, &(ino as i64), &principal],
                )
                .await
                .map_err(|e| {
                    PgMetaEngine::classify_pg_error("postgres acl_rules delete failed", e)
                })?;
            }
        }
    }
    Ok(())
}
