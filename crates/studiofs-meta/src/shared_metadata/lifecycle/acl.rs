//! Backend-neutral ACL projection delta extraction (SFS-1038).
//!
//! Foreground ACL reads are served from local `redb` (populated from
//! `MetaEvent::SetAclRule` / `MetaEvent::RemoveAclRule` and serving
//! checkpoints). Backends that maintain a mirrored ACL projection (such as
//! PostgreSQL's `acl_rules` table) consume [`AclProjectionOp`](crate::shared_metadata::lifecycle::acl::AclProjectionOp) values produced
//! by [`collect_acl_projection_ops`](crate::shared_metadata::lifecycle::acl::collect_acl_projection_ops) rather than inspecting raw event batches
//! inline with storage SQL.

use crate::events::MetaEvent;
use crate::schema::AccessLevel;
use crate::types::Ino;

/// One mirrored ACL projection mutation derived from a committed event batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AclProjectionOp<'a> {
    /// Remove all rules when the inode itself disappears.
    Clear {
        /// Removed inode.
        ino: Ino,
    },
    /// Upsert an ACL rule for `(ino, principal)` with `access_level`.
    Upsert {
        /// Target inode.
        ino: Ino,
        /// Principal identifier.
        principal: &'a str,
        /// Access level assigned to `(ino, principal)`.
        access_level: AccessLevel,
    },
    /// Remove an ACL rule for `(ino, principal)`.
    Remove {
        /// Target inode.
        ino: Ino,
        /// Principal identifier.
        principal: &'a str,
    },
}

/// Extracts the ordered ACL projection mutations carried by `events`.
///
/// Order is preserved so later rules in the same batch supersede earlier ones
/// for the same `(ino, principal)`.
pub fn collect_acl_projection_ops<'a>(
    events: impl IntoIterator<Item = &'a MetaEvent>,
) -> impl Iterator<Item = AclProjectionOp<'a>> {
    events.into_iter().filter_map(|event| match event {
        MetaEvent::RemoveAttr { ino }
        | MetaEvent::RenameEntry {
            displaced_remove_attr_ino: Some(ino),
            ..
        } => Some(AclProjectionOp::Clear { ino: *ino }),
        MetaEvent::SetAclRule {
            ino,
            principal,
            access_level,
        } => Some(AclProjectionOp::Upsert {
            ino: *ino,
            principal,
            access_level: *access_level,
        }),
        MetaEvent::RemoveAclRule { ino, principal } => Some(AclProjectionOp::Remove {
            ino: *ino,
            principal,
        }),
        _ => None,
    })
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
        let ops: Vec<_> = collect_acl_projection_ops(&events).collect();
        assert_eq!(
            ops,
            vec![
                AclProjectionOp::Clear { ino: 10 },
                AclProjectionOp::Upsert {
                    ino: 42,
                    principal: "alice",
                    access_level: AccessLevel::ReadWrite,
                },
                AclProjectionOp::Remove {
                    ino: 42,
                    principal: "bob",
                },
                AclProjectionOp::Upsert {
                    ino: 42,
                    principal: "alice",
                    access_level: AccessLevel::ReadOnly,
                },
            ]
        );
    }
}
