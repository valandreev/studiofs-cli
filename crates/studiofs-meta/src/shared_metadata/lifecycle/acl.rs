//! Backend-neutral ACL projection delta extraction (SFS-1038).
//!
//! Foreground ACL reads are served from local `redb` (populated from
//! `MetaEvent::SetAclRule` / `MetaEvent::RemoveAclRule` and serving
//! checkpoints). Backends that maintain a mirrored ACL projection (such as
//! PostgreSQL's `acl_rules` table) consume [`AclProjectionOp`] values produced
//! by [`collect_acl_projection_ops`] rather than inspecting raw event batches
//! inline with storage SQL.

use crate::events::MetaEvent;
use crate::schema::AccessLevel;
use crate::types::Ino;

/// One mirrored ACL projection mutation derived from a committed event batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AclProjectionOp {
    /// Upsert an ACL rule for `(ino, principal)` with `access_level`.
    Upsert {
        /// Target inode.
        ino: Ino,
        /// Principal identifier.
        principal: String,
        /// Access level assigned to `(ino, principal)`.
        access_level: AccessLevel,
    },
    /// Remove an ACL rule for `(ino, principal)`.
    Remove {
        /// Target inode.
        ino: Ino,
        /// Principal identifier.
        principal: String,
    },
}

/// Extracts the ordered ACL projection mutations carried by `events`.
///
/// Order is preserved so later rules in the same batch supersede earlier ones
/// for the same `(ino, principal)`.
#[must_use]
pub fn collect_acl_projection_ops<'a>(
    events: impl IntoIterator<Item = &'a MetaEvent>,
) -> Vec<AclProjectionOp> {
    let mut ops = Vec::new();
    for event in events {
        match event {
            MetaEvent::SetAclRule {
                ino,
                principal,
                access_level,
            } => ops.push(AclProjectionOp::Upsert {
                ino: *ino,
                principal: principal.clone(),
                access_level: *access_level,
            }),
            MetaEvent::RemoveAclRule { ino, principal } => ops.push(AclProjectionOp::Remove {
                ino: *ino,
                principal: principal.clone(),
            }),
            _ => {}
        }
    }
    ops
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collects_acl_upserts_and_removes_in_batch_order() {
        let events = vec![
            MetaEvent::RemoveAttr { ino: 10 },
            MetaEvent::SetAclRule {
                ino: 42,
                principal: "alice".to_owned(),
                access_level: AccessLevel::ReadWrite,
            },
            MetaEvent::RemoveAclRule {
                ino: 42,
                principal: "bob".to_owned(),
            },
            MetaEvent::SetAclRule {
                ino: 42,
                principal: "alice".to_owned(),
                access_level: AccessLevel::ReadOnly,
            },
        ];
        let ops = collect_acl_projection_ops(&events);
        assert_eq!(
            ops,
            vec![
                AclProjectionOp::Upsert {
                    ino: 42,
                    principal: "alice".to_owned(),
                    access_level: AccessLevel::ReadWrite,
                },
                AclProjectionOp::Remove {
                    ino: 42,
                    principal: "bob".to_owned(),
                },
                AclProjectionOp::Upsert {
                    ino: 42,
                    principal: "alice".to_owned(),
                    access_level: AccessLevel::ReadOnly,
                },
            ]
        );
    }
}
