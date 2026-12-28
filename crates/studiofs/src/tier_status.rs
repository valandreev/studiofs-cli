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
}
