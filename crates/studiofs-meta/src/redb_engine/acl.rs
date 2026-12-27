use super::*;

type AclRuleResult = MetaResult<Option<AccessLevel>>;

/// Use the same principal, wildcard and tombstone rules in readdir and Find.
pub(super) fn open_acl_lookup(
    txn: &ReadTransaction,
) -> MetaResult<Option<impl Fn(Ino, &str) -> AclRuleResult>> {
    use redb::ReadableTableMetadata;
    let rules = txn
        .open_table(ACL_RULES_TABLE)
        .map_err(|e| MetaError::Storage(e.to_string()))?;
    let base = txn
        .open_table(BASE_ACL_RULES_TABLE)
        .map_err(|e| MetaError::Storage(e.to_string()))?;
    // Test both layers in the same snapshot as the lookups. Tombstones alone grant nothing.
    if rules.is_empty()? && base.is_empty()? {
        return Ok(None);
    }
    let tombstones = txn
        .open_table(ACL_RULE_TOMBSTONES_TABLE)
        .map_err(|e| MetaError::Storage(e.to_string()))?;
    let lookup = move |ino, who: &str| -> AclRuleResult {
        let key = encode_acl_rule_key(ino, who);
        if tombstones.get(key.as_slice())?.is_some() {
            return Ok(None);
        }
        let value = match rules.get(key.as_slice())? {
            Some(value) => Some(value),
            None => base.get(key.as_slice())?,
        };
        value
            .map(|v| {
                AccessLevel::from_u8(v.value())
                    .ok_or_else(|| MetaError::Serialization("invalid ACL access_level".into()))
            })
            .transpose()
    };
    Ok(Some(move |ino, principal: &str| {
        match lookup(ino, principal)? {
            None if principal != "*" => lookup(ino, "*"),
            level => Ok(level),
        }
    }))
}

impl MetaAcl for RedbMetaEngine {
    fn set_acl_rule(&self, ino: Ino, principal: &str, access_level: AccessLevel) -> MetaResult<()> {
        let _ = self.get_attr(ino)?;
        let key = encode_acl_rule_key(ino, principal);
        let txn = self.begin_write_txn()?;
        {
            let mut rules = txn
                .open_table(ACL_RULES_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            rules
                .insert(key.as_slice(), access_level as u8)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            let mut tombstones = txn
                .open_table(ACL_RULE_TOMBSTONES_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            tombstones.remove(key.as_slice())?;
            Self::append_event_in_txn(
                &txn,
                &crate::events::MetaEvent::SetAclRule {
                    ino,
                    principal: principal.to_string(),
                    access_level,
                },
            )?;
        }
        txn.commit()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(())
    }

    fn remove_acl_rule(&self, ino: Ino, principal: &str) -> MetaResult<()> {
        let key = encode_acl_rule_key(ino, principal);
        let txn = self.begin_write_txn()?;
        {
            let mut rules = txn
                .open_table(ACL_RULES_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            rules.remove(key.as_slice())?;
            let mut tombstones = txn
                .open_table(ACL_RULE_TOMBSTONES_TABLE)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            tombstones
                .insert(key.as_slice(), 1)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            Self::append_event_in_txn(
                &txn,
                &crate::events::MetaEvent::RemoveAclRule {
                    ino,
                    principal: principal.to_string(),
                },
            )?;
        }
        txn.commit()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(())
    }

    fn get_acl_rules_batch(
        &self,
        inos: &[Ino],
        principal: &str,
    ) -> MetaResult<HashMap<Ino, AccessLevel>> {
        let mut result = HashMap::new();
        if inos.is_empty() {
            return Ok(result);
        }
        let txn = self.begin_read_txn()?;
        if let Some(lookup) = open_acl_lookup(&txn)? {
            for &ino in inos {
                if let Some(level) = lookup(ino, principal)? {
                    result.insert(ino, level);
                }
            }
        }
        Ok(result)
    }

    fn get_acl_rule(&self, ino: Ino, principal: &str) -> MetaResult<Option<AccessLevel>> {
        let key = encode_acl_rule_key(ino, principal);
        let txn = self.begin_read_txn()?;
        if Self::has_slice_marker(&txn, ACL_RULE_TOMBSTONES_TABLE, key.as_slice())? {
            return Ok(None);
        }
        let rules = txn
            .open_table(ACL_RULES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        if let Some(value) = rules
            .get(key.as_slice())
            .map_err(|e| MetaError::Storage(e.to_string()))?
        {
            return AccessLevel::from_u8(value.value())
                .ok_or_else(|| MetaError::Serialization("invalid ACL access_level".to_string()))
                .map(Some);
        }
        let base = txn
            .open_table(BASE_ACL_RULES_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        match base
            .get(key.as_slice())
            .map_err(|e| MetaError::Storage(e.to_string()))?
        {
            Some(value) => AccessLevel::from_u8(value.value())
                .ok_or_else(|| MetaError::Serialization("invalid ACL access_level".to_string()))
                .map(Some),
            None => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_honors_base_rules_and_local_tombstones() {
        let temp = studiofs_test_support::workspace_target_tempdir("acl-base-");
        let engine = RedbMetaEngine::open(temp.path().join("meta.redb")).unwrap();
        engine.init_root(0, 0).unwrap();
        let rule = |principal: &str, access_level| crate::MetaEvent::SetAclRule {
            ino: ROOT_INO,
            principal: principal.into(),
            access_level,
        };
        engine
            .apply_replica_events_to_base(&[
                rule("alice", AccessLevel::ReadWrite),
                rule("*", AccessLevel::NoAccess),
            ])
            .unwrap();
        let read = || engine.get_acl_rules_batch(&[ROOT_INO], "alice").unwrap();
        assert_eq!(read()[&ROOT_INO], AccessLevel::ReadWrite);
        engine.remove_acl_rule(ROOT_INO, "alice").unwrap();
        assert_eq!(read()[&ROOT_INO], AccessLevel::NoAccess);
        engine.remove_acl_rule(ROOT_INO, "*").unwrap();
        assert!(read().is_empty());
    }

    #[test]
    fn hot_path_acl_batch_uses_one_snapshot_with_or_without_rules() {
        let temp = studiofs_test_support::workspace_target_tempdir("acl-batch-");
        let engine = RedbMetaEngine::open(temp.path().join("meta.redb")).unwrap();
        engine.init_root(0, 0).unwrap();
        let inos = (ROOT_INO..ROOT_INO + 10000).collect::<Vec<_>>();
        let read = || {
            let before = READ_TXNS.get();
            let rules = engine.get_acl_rules_batch(&inos, "alice").unwrap();
            assert_eq!(READ_TXNS.get() - before, 1);
            rules
        };
        assert!(read().is_empty());
        engine
            .set_acl_rule(ROOT_INO, "*", AccessLevel::NoAccess)
            .unwrap();
        assert_eq!(read()[&ROOT_INO], AccessLevel::NoAccess);
        engine
            .set_acl_rule(ROOT_INO, "alice", AccessLevel::ReadOnly)
            .unwrap();
        assert_eq!(read()[&ROOT_INO], AccessLevel::ReadOnly);
        engine.remove_acl_rule(ROOT_INO, "alice").unwrap();
        assert_eq!(read()[&ROOT_INO], AccessLevel::NoAccess);
    }
}
