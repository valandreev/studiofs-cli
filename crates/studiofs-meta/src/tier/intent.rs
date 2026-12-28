//! One durable outstanding operation. No provider credentials, paths or URLs.
use super::*;

/// Reconcile the original key before acting, including after a failed reply.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TierOperation {
    /// A transition may have been requested.
    Select,
    /// Protection arrived. Withdraw only the owned tag and check late completion.
    Protect,
    /// Temporary recall is reserved, possibly already submitted.
    Restore,
    /// Native restore or renewal. No tag mutation. Zero means first request.
    Recall {
        /// Earlier provider deadline in Unix seconds, or zero on initial recall.
        previous: u64,
        /// Whether the operator-qualified selection remains attached.
        selected: bool,
    },
}

impl TierOperation {
    pub(super) fn protected(self) -> Self {
        match self {
            Self::Recall { previous, .. } => Self::Recall {
                previous,
                selected: false,
            },
            _ => Self::Protect,
        }
    }
    /// Whether late protection still requires withdrawal of our selection.
    pub fn selected(self) -> bool {
        matches!(self, Self::Select | Self::Recall { selected: true, .. })
    }
}

/// Recovery identity, never evidence of eligibility or residency.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TierIntent {
    /// Unique across retries and coordinator takeovers.
    pub id: [u8; 16],
    /// Sampled owning inode.
    pub ino: Ino,
    /// Published generation.
    pub epoch: u64,
    /// Immutable payload identifier.
    pub object: u64,
    /// Inode policy revision at selection.
    pub policy_revision: u64,
    /// Controller head at selection.
    pub head: u64,
    /// Reserve exactly this many encoded bytes.
    pub encoded_len: NonZeroU64,
    /// Verified STFS digest.
    pub digest: [u8; 32],
    /// Digest binding volume, operator configuration and exact canonical key.
    pub binding: [u8; 32],
    /// Latest durable intent.
    pub operation: TierOperation,
}

impl TierSnapshot {
    /// Volume identity to compare with the qualified provider.
    pub fn volume_uuid(&self) -> &str {
        &self.uuid
    }
    /// Recover the volume's outstanding operation, including when targeting is off.
    pub fn pending(&self) -> Option<&TierIntent> {
        self.volume.pending.as_ref()
    }

    /// Prepare a recovery record from a settled owner. The caller must additionally
    /// verify payload membership, complete protection coverage and lease ownership.
    pub fn intent(
        &self,
        object: u64,
        encoded_len: NonZeroU64,
        digest: [u8; 32],
        binding: [u8; 32],
        operation: TierOperation,
    ) -> Result<TierIntent, TierError> {
        let epoch = self.published_epoch().ok_or(TierError::Stale)?;
        if !self.binding_published
            || self.pending().is_some()
            || (self.hot_quota().is_none() && !self.cold_requested())
            || self.mapping().is_none()
            || self.fence().is_none()
            || self.choice().is_none()
            || (operation == TierOperation::Select
                && self.choice() != Some(&TierChoice::Default)
                && !self.cold_requested())
            || (matches!(self.choice(), Some(TierChoice::Cold(_))) && !self.cold_requested())
            || !matches!(operation, TierOperation::Select | TierOperation::Restore)
        {
            return Err(TierError::Protected);
        }
        Ok(TierIntent {
            id: uuid::Uuid::new_v4().into_bytes(),
            ino: self.target.ino(),
            epoch,
            object,
            policy_revision: self.revision(),
            head: self.head,
            encoded_len,
            digest,
            binding,
            operation,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn intent() -> TierIntent {
        TierIntent {
            id: [1; 16],
            ino: 12,
            epoch: 1,
            object: 2,
            policy_revision: 1,
            head: 3,
            encoded_len: NonZeroU64::MIN,
            digest: [4; 32],
            binding: [5; 32],
            operation: TierOperation::Select,
        }
    }

    #[test]
    fn recovery_rejects_root_owner() {
        let mut value = vec![3];
        value.extend(
            postcard::to_stdvec(&TierIntent {
                ino: crate::types::ROOT_INO,
                ..intent()
            })
            .unwrap(),
        );
        value.extend([1, 1, 0, 0, 0, 0, 0]);
        assert!(matches!(
            Record::decode(&value, true),
            Err(TierError::Unsupported)
        ));
    }

    #[test]
    fn pending_intent_protects_mapping_and_tag() {
        check_binding(Some(intent()), Vec::new());
    }

    #[test]
    fn settled_receipt_protects_mapping_and_tag() {
        check_binding(None, vec![intent()]);
    }

    fn check_binding(pending: Option<TierIntent>, receipts: Vec<TierIntent>) {
        let mut snapshot = TierSnapshot {
            target: TierTarget::Volume,
            uuid: String::new(),
            attr: None,
            head: 3,
            sequence: 0,
            volume: Record {
                mapping: Some("ARCH".into()),
                rustfs_tag: Some(("tier".into(), "move".into())),
                pending,
                receipts,
                ..Default::default()
            },
            inode: Record::default(),
            published: false,
            binding_published: true,
        };
        for change in [
            TierChange::Configure(None),
            TierChange::Configure(Some("ARCH".into())),
            TierChange::RustFs("OTHER".into(), "tier".into(), "move".into()),
            TierChange::RustFs("ARCH".into(), "tier".into(), "other".into()),
        ] {
            assert!(matches!(
                snapshot.event(change, true),
                Err(TierError::Stale)
            ));
        }
        assert!(
            snapshot
                .event(TierChange::HotQuota(Some(NonZeroU64::MIN)), true)
                .is_ok()
        );

        snapshot.volume.rustfs_tag = None;
        for change in [
            TierChange::Configure(None),
            TierChange::Configure(Some("OTHER".into())),
            TierChange::RustFs("OTHER".into(), "tier".into(), "move".into()),
        ] {
            assert!(matches!(
                snapshot.event(change, true),
                Err(TierError::Stale)
            ));
        }
        assert!(snapshot.event(TierChange::HotQuota(None), true).is_ok());
        assert!(
            snapshot
                .event(
                    TierChange::RustFs("ARCH".into(), "tier".into(), "move".into()),
                    true
                )
                .is_ok()
        );
    }

    #[test]
    fn recovery_claim_without_mapping_cannot_begin() {
        let token = uuid::Uuid::new_v4();
        let snapshot = TierSnapshot {
            target: TierTarget::Volume,
            uuid: String::new(),
            attr: None,
            head: 3,
            sequence: 0,
            volume: Record {
                fence: Some(token.into_bytes()),
                hot_quota: Some(NonZeroU64::MIN),
                ..Default::default()
            },
            inode: Record::default(),
            published: false,
            binding_published: true,
        };
        assert!(matches!(
            snapshot.event(TierChange::Begin(token, Box::new(intent())), true),
            Err(TierError::Stale)
        ));
    }
}
