//! Presentation boundary for optional local Health and path-entry evidence.
//! No provider data, free-form errors or identifiers pass this projection.
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use std::fmt;

#[derive(Debug, Clone, Copy, Default, Serialize)]
pub(crate) struct Tier {
    desired: Option<&'static str>,
    observed: Option<&'static str>,
    sampled_unix_ms: Option<u64>,
    valid_until_unix_ms: Option<u64>,
    restore_expires_unix_ms: Option<u64>,
    reason: Option<&'static str>,
    target_bytes: Option<u64>,
    hot_bytes: Option<u64>,
    remote_bytes: Option<u64>,
    pending_bytes: Option<u64>,
    unknown_bytes: Option<u64>,
}

fn code(value: &Value, allowed: &[&'static str]) -> Option<&'static str> {
    let s = value.as_str()?;
    allowed.iter().copied().find(|v| *v == s)
}

impl<'de> Deserialize<'de> for Tier {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Ok(Self::read(&Value::deserialize(d)?))
    }
}

impl Tier {
    /// Project only the mount's cached volume evidence. No path or sync
    /// state can be inferred from these totals.
    pub(crate) fn from_worker(worker: studiofs_vfs::vfs::tier::status::TierStatus) -> Option<Self> {
        use studiofs_vfs::vfs::tier::status::{Blocked, Phase};
        if worker.phase == Phase::Blocked {
            // Failed passes have no inventory deadline. Bound the diagnostic
            // to one maximum retry interval and never copy residency evidence.
            let reason = match worker.blocked? {
                Blocked::Provider => "blocked_by_provider",
                Blocked::Authority => "blocked_by_authority",
                _ => return None,
            };
            let updated = worker.updated_unix?;
            let limit = updated.checked_add(30)?;
            let until = worker.valid_until_unix.unwrap_or(limit).min(limit);
            return Some(Self {
                sampled_unix_ms: Some(updated.checked_mul(1000)?),
                valid_until_unix_ms: Some(until.checked_mul(1000)?),
                reason: Some(reason),
                target_bytes: worker.target_bytes,
                ..Self::default()
            });
        }
        if worker.phase != Phase::Observed || !worker.rustfs_1_1_0_verified || worker.cut.is_none()
        {
            return None;
        }
        let sampled = worker.updated_unix?.checked_mul(1000)?;
        let deadline = worker.valid_until_unix?.checked_mul(1000)?;
        let expiry = match worker.earliest_expiry_unix {
            Some(t) => Some(t.checked_mul(1000)?),
            None if worker.restored_keys.is_some_and(|n| n > 0) => return None,
            None => None,
        };
        let distribution = |hot, cold| match (hot, cold) {
            (Some(1..), Some(1..)) => Some("mixed"),
            (Some(1..), Some(0)) => Some("hot"),
            (Some(0), Some(1..)) => Some("cold"),
            _ => None,
        };
        let observed = match (worker.unknown_bytes, worker.pending_bytes) {
            (Some(0), Some(0)) => distribution(worker.hot_bytes, worker.remote_bytes),
            (Some(0), Some(1..)) => Some("pending"),
            _ => None,
        };
        Some(Self {
            desired: distribution(worker.requested_hot_keys, worker.requested_cold_keys),
            observed,
            sampled_unix_ms: Some(sampled),
            valid_until_unix_ms: Some(deadline),
            restore_expires_unix_ms: expiry,
            reason: worker.blocked.map(|b| match b {
                Blocked::Protected => "protected",
                Blocked::Uncertain => "incomplete",
                Blocked::Demand => "unavailable",
                Blocked::Authority | Blocked::Provider => "blocked",
            }),
            target_bytes: worker.target_bytes,
            hot_bytes: worker.hot_bytes,
            remote_bytes: worker.remote_bytes,
            pending_bytes: worker.pending_bytes,
            unknown_bytes: worker.unknown_bytes,
        })
    }

    pub(crate) fn read(v: &Value) -> Self {
        let expiry = &v["restore_expires_unix_ms"];
        Self {
            desired: code(&v["desired"], &["hot", "cold", "default", "mixed"]),
            observed: code(
                &v["observed"],
                &["hot", "cold", "mixed", "pending", "restoring"],
            ),
            sampled_unix_ms: v["sampled_unix_ms"].as_u64(),
            valid_until_unix_ms: if expiry.is_null() || expiry.is_u64() {
                v["valid_until_unix_ms"].as_u64()
            } else {
                None
            },
            restore_expires_unix_ms: expiry.as_u64(),
            reason: code(
                &v["reason"],
                &[
                    "budget",
                    "cooldown",
                    "pending",
                    "restoring",
                    "protected",
                    "offline",
                    "paused",
                    "incomplete",
                    "unavailable",
                    "disabled",
                    "no_coordinator",
                    "blocked",
                    "blocked_by_provider",
                    "blocked_by_authority",
                    "retry",
                    "manual",
                    "unknown",
                ],
            ),
            target_bytes: v["target_bytes"].as_u64(),
            hot_bytes: v["hot_bytes"].as_u64(),
            remote_bytes: v["remote_bytes"].as_u64(),
            pending_bytes: v["pending_bytes"].as_u64(),
            unknown_bytes: v["unknown_bytes"].as_u64(),
        }
    }
    pub(crate) fn view(self, live: bool, now: u64) -> View {
        let freshness = match (live, self.sampled_unix_ms, self.valid_until_unix_ms) {
            (true, Some(t), Some(end)) if t > 0 && t <= now && end > t => {
                if now >= end || self.restore_expires_unix_ms.is_some_and(|e| e <= now) {
                    "stale"
                } else {
                    "fresh"
                }
            }
            _ => "unknown",
        };
        let mut data = if freshness == "fresh" {
            self
        } else {
            Self {
                sampled_unix_ms: self.sampled_unix_ms,
                ..Default::default()
            }
        };
        data.desired.get_or_insert("unknown");
        data.observed.get_or_insert("unknown");
        View { freshness, data }
    }
}

#[derive(Clone, Copy, Serialize)]
pub(crate) struct View {
    freshness: &'static str,
    #[serde(flatten)]
    data: Tier,
}

fn number(n: Option<u64>) -> String {
    n.map_or_else(|| "unknown".into(), |v| v.to_string())
}
impl fmt::Display for View {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let t = self.data;
        write!(
            f,
            "Tier desired {}, observed {} ({}, sampled {} Unix ms)",
            t.desired.unwrap_or("unknown"),
            t.observed.unwrap_or("unknown"),
            self.freshness,
            number(t.sampled_unix_ms)
        )?;
        if self.freshness != "fresh" {
            return Ok(());
        }
        write!(
            f,
            ", logical encoded bytes: hot {}, remote {}, pending {}, unknown {}, hot target {}",
            number(t.hot_bytes),
            number(t.remote_bytes),
            number(t.pending_bytes),
            number(t.unknown_bytes),
            number(t.target_bytes)
        )?;
        if let Some((hot, target)) = t.hot_bytes.zip(t.target_bytes)
            && hot > target
        {
            write!(f, " (over target by {})", hot - target)?;
        }
        if let Some(reason) = t.reason {
            write!(f, ", reason {}", reason.replace('_', " "))?;
        }
        if let Some(expiry) = t.restore_expires_unix_ms {
            write!(f, ", restore expires {expiry} Unix ms")?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn tier_presentation_expiry_and_untrusted_fields() {
        let mut raw = json!({"sampled_unix_ms":100, "valid_until_unix_ms":200,
            "restore_expires_unix_ms":150, "observed":"hot", "hot_bytes":0,
            "reason":"private diagnostic", "desired":"unrecognized", "pending_bytes":-1});
        let sample = Tier::read(&raw);
        let fresh = serde_json::to_value(sample.view(true, 149)).unwrap();
        assert_eq!(fresh["desired"], "unknown");
        assert_eq!(fresh["observed"], "hot");
        assert_eq!(fresh["hot_bytes"], 0);
        assert!(fresh["reason"].is_null());
        assert!(fresh["pending_bytes"].is_null());
        for (live, now, expected) in [
            (true, 99, "unknown"),
            (false, 101, "unknown"),
            (true, 150, "stale"),
            (true, 200, "stale"),
        ] {
            let v = serde_json::to_value(sample.view(live, now)).unwrap();
            assert_eq!(v["freshness"], expected);
            assert_eq!(v["observed"], "unknown");
            assert!(v["hot_bytes"].is_null());
        }
        raw["restore_expires_unix_ms"] = json!("bad");
        assert_eq!(Tier::read(&raw).view(true, 101).freshness, "unknown");
    }
    #[test]
    fn tier_presentation_blocked_worker_reports_only_current_diagnostic() {
        use studiofs_vfs::vfs::tier::status::{Blocked, Phase, TierStatus};
        for (blocked, reason, target) in [
            (Blocked::Provider, "blocked_by_provider", Some(12)),
            (Blocked::Authority, "blocked_by_authority", None),
        ] {
            let worker = TierStatus {
                phase: Phase::Blocked,
                blocked: Some(blocked),
                updated_unix: Some(10),
                target_bytes: target,
                hot_bytes: Some(0),
                remote_bytes: Some(9),
                pending_bytes: Some(1),
                unknown_bytes: Some(2),
                requested_cold_keys: Some(1),
                requested_hot_keys: Some(0),
                ..Default::default()
            };
            let sample = Tier::from_worker(worker).expect("current diagnostic");
            let tier: Tier = serde_json::from_value(serde_json::to_value(sample).unwrap()).unwrap();
            let fresh = tier.view(true, 11_000);
            assert_eq!(fresh.freshness, "fresh");
            assert_eq!(fresh.data.reason, Some(reason));
            assert_eq!(fresh.data.target_bytes, target);
            assert!(fresh.to_string().contains(&reason.replace('_', " ")));
            for view in [
                fresh,
                tier.view(false, 11_000),
                tier.view(true, 40_000),
                tier.view(true, 9_999),
            ] {
                let data = view.data;
                assert_eq!(data.observed, Some("unknown"));
                assert_eq!(data.desired, Some("unknown"));
                assert_eq!(
                    [
                        data.hot_bytes,
                        data.remote_bytes,
                        data.pending_bytes,
                        data.unknown_bytes
                    ],
                    [None; 4]
                );
                if view.freshness != "fresh" {
                    assert!(data.reason.is_none());
                    assert!(data.target_bytes.is_none());
                }
            }
            assert_eq!(tier.view(true, 40_000).freshness, "stale");
            assert_eq!(tier.view(false, 11_000).freshness, "unknown");
        }
    }

    #[test]
    fn tier_presentation_worker_requires_current_observed_evidence() {
        use studiofs_vfs::vfs::tier::status::{Blocked, Phase, TierStatus};
        let mut worker = TierStatus {
            phase: Phase::Observed,
            cut: Some(4),
            rustfs_1_1_0_verified: true,
            updated_unix: Some(10),
            oldest_unix: Some(9),
            valid_until_unix: Some(40),
            earliest_expiry_unix: Some(20),
            target_bytes: Some(12),
            hot_bytes: Some(0),
            remote_bytes: Some(8),
            pending_bytes: Some(0),
            unknown_bytes: Some(0),
            requested_hot_keys: Some(0),
            requested_cold_keys: Some(1),
            ..Default::default()
        };
        let sample = Tier::from_worker(worker.clone()).expect("observed worker");
        let v = serde_json::to_value(sample.view(true, 19_999)).unwrap();
        assert_eq!(v["observed"], "cold");
        assert_eq!(v["desired"], "cold");
        assert_eq!(v["hot_bytes"], 0);
        assert_eq!(v["remote_bytes"], 8);
        assert_eq!(v["sampled_unix_ms"], 10_000);
        assert_eq!(sample.view(true, 20_000).freshness, "stale");
        assert!(sample.view(false, 11_000).data.hot_bytes.is_none());
        worker.hot_bytes = Some(4);
        worker.requested_hot_keys = Some(1);
        let mixed = Tier::from_worker(worker.clone()).unwrap();
        assert_eq!(mixed.observed, Some("mixed"));
        assert_eq!(mixed.desired, Some("mixed"));
        worker.unknown_bytes = Some(1);
        worker.blocked = Some(Blocked::Uncertain);
        let partial = Tier::from_worker(worker.clone()).unwrap();
        assert!(partial.observed.is_none());
        assert_eq!(partial.reason, Some("incomplete"));
        worker.earliest_expiry_unix = Some(u64::MAX);
        assert!(Tier::from_worker(worker.clone()).is_none());
        worker.earliest_expiry_unix = None;
        for phase in [
            Phase::Standby,
            Phase::Scanning,
            Phase::Reconciling,
            Phase::Blocked,
            Phase::Disabled,
        ] {
            worker.phase = phase;
            assert!(Tier::from_worker(worker.clone()).is_none());
        }
    }
}
