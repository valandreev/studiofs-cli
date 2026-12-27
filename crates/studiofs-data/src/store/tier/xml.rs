//! Narrow S3 XML subset. Reject unrecognized filters, versioning, lifecycle
//! actions and duplicate fields instead of guessing at operator intent.
use super::{ExclusiveTag, Result, TierError};
use opendal::Buffer;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "PascalCase")]
struct Versioning {
    #[serde(rename = "@xmlns")]
    ns: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "PascalCase")]
struct Lifecycle {
    #[serde(rename = "@xmlns")]
    ns: String,
    rule: Vec<Rule>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "PascalCase")]
struct Rule {
    #[serde(rename = "ID")]
    _id: String,
    status: String,
    filter: Filter,
    transition: Transition,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "PascalCase")]
struct Transition {
    days: u32,
    storage_class: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "PascalCase")]
struct Filter {
    prefix: Option<String>,
    and: Option<And>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "PascalCase")]
struct And {
    prefix: String,
    object_size_greater_than: u64,
    tag: Tag,
}

fn document<'a, T: Deserialize<'a>>(bytes: &'a [u8], root: &str) -> Result<T> {
    let s = std::str::from_utf8(bytes).map_err(|_| TierError::Unknown)?;
    let mut reader = quick_xml::Reader::from_str(s);
    use quick_xml::events::Event;
    let mut done = false;
    loop {
        match reader.read_event().map_err(|_| TierError::Unknown)? {
            Event::Decl(_) if !done => {}
            Event::Text(t) if t.as_ref().trim().is_empty() => {}
            Event::Start(e) if !done && e.name().as_ref() == root => {
                reader
                    .read_to_end(e.name())
                    .map_err(|_| TierError::Unknown)?;
                done = true;
            }
            Event::Empty(e) if !done && e.name().as_ref() == root => done = true,
            Event::Eof if done => break,
            _ => return Err(TierError::Unknown),
        }
    }
    quick_xml::de::from_str(s).map_err(|_| TierError::Unsupported)
}

const NS: &str = "http://s3.amazonaws.com/doc/2006-03-01/";

pub(super) fn verify_rule(
    versioning: &[u8],
    rules: &[u8],
    prefix: &str,
    tag: &ExclusiveTag,
    tier: &str,
) -> Result<()> {
    let versioning: Versioning = document(versioning, "VersioningConfiguration")?;
    let lifecycle: Lifecycle = document(rules, "LifecycleConfiguration")?;
    if versioning.ns != NS || lifecycle.ns != NS {
        return Err(TierError::Unsupported);
    }
    let mut matched = false;
    for rule in lifecycle.rule {
        if rule.status == "Disabled" {
            continue;
        }
        if rule.status != "Enabled" {
            return Err(TierError::Unsupported);
        }
        match (rule.filter.prefix, rule.filter.and) {
            (Some(p), None) if !prefix.starts_with(&p) && !p.starts_with(prefix) => continue,
            (None, Some(and))
                if !matched
                    && and.prefix == prefix
                    && and.object_size_greater_than == 0
                    && and.tag.key == tag.key
                    && and.tag.value == tag.value
                    && rule.transition.days == 0
                    && rule.transition.storage_class == tier =>
            {
                matched = true
            }
            _ => return Err(TierError::Unsupported),
        }
    }
    matched.then_some(()).ok_or(TierError::Unsupported)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "PascalCase")]
struct Tag {
    key: String,
    value: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "PascalCase")]
struct TagSet {
    #[serde(default)]
    tag: Vec<Tag>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "PascalCase")]
struct Tagging {
    #[serde(rename = "@xmlns")]
    ns: String,
    tag_set: TagSet,
}

#[derive(PartialEq, Eq)]
pub(super) struct Tags(BTreeMap<String, String>);
impl Tags {
    pub(super) fn parse(bytes: &[u8]) -> Result<Self> {
        let input: Tagging = document(bytes, "Tagging")?;
        if input.ns != NS {
            return Err(TierError::Unknown);
        }
        let mut tags = BTreeMap::new();
        for tag in input.tag_set.tag {
            if tag.key.is_empty() || tags.insert(tag.key, tag.value).is_some() || tags.len() > 10 {
                return Err(TierError::Conflict);
            }
        }
        Ok(Self(tags))
    }

    pub(super) fn selected(&self, tag: &ExclusiveTag) -> Result<bool> {
        match self.0.get(&tag.key) {
            Some(v) if v != &tag.value => Err(TierError::Conflict),
            Some(_) => Ok(true),
            None => Ok(false),
        }
    }

    pub(super) fn update(&mut self, tag: &ExclusiveTag, select: bool) -> Result<()> {
        if select {
            if self.0.len() >= 10 {
                return Err(TierError::Conflict);
            }
            self.0.insert(tag.key.clone(), tag.value.clone());
        } else {
            self.0.remove(&tag.key);
        }
        Ok(())
    }

    pub(super) fn body(&self) -> Result<Buffer> {
        let tag = self
            .0
            .iter()
            .map(|(k, v)| Tag {
                key: k.clone(),
                value: v.clone(),
            })
            .collect();
        let body = Tagging {
            ns: NS.into(),
            tag_set: TagSet { tag },
        };
        quick_xml::se::to_string(&body)
            .map(Buffer::from)
            .map_err(|_| TierError::Unknown)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn selector() -> ExclusiveTag {
        ExclusiveTag {
            key: "tier".into(),
            value: "move".into(),
        }
    }

    #[test]
    fn only_exact_isolated_transition_rule_is_eligible() {
        let config =
            r#"<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"/>"#;
        let rule = "<Rule><ID>matched</ID><Status>Enabled</Status><Filter><And><Prefix>vol/objects/</Prefix><Tag><Key>tier</Key><Value>move</Value></Tag><ObjectSizeGreaterThan>0</ObjectSizeGreaterThan></And></Filter><Transition><Days>0</Days><StorageClass>ARCH1242</StorageClass></Transition></Rule>";
        let check = |config: &str, rules: &str| {
            verify_rule(config.as_bytes(),format!(r#"<LifecycleConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">{rules}</LifecycleConfiguration>"#).as_bytes(),"vol/objects/",&selector(),"ARCH1242")
        };
        check(config, rule).unwrap();
        for invalid in [
            rule.replace("vol/objects/", "vol/"),
            rule.replace("tier", "owner"),
            rule.replace("ARCH1242", "other"),
            rule.replace(">0<", ">1<"),
            rule.replace("</Rule>", "<Expiration><Days>1</Days></Expiration></Rule>"),
            rule.repeat(2),
        ] {
            assert!(check(config, &invalid).is_err());
        }
        assert!(
            check(
                &config.replace("/>", "><Status>Enabled</Status></VersioningConfiguration>"),
                rule
            )
            .is_err()
        );
    }

    #[test]
    fn tag_roundtrip_preserves_unrelated_values_and_refuses_conflicts() {
        let parse = |tags: &str| {
            Tags::parse(format!(r#"<Tagging xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><TagSet>{tags}</TagSet></Tagging>"#).as_bytes())
        };
        let pair = |k: &str, v: &str| format!("<Tag><Key>{k}</Key><Value>{v}</Value></Tag>");
        let tag = selector();
        let mut tags = parse(&pair("owner", "  a &amp; β  ")).unwrap();
        assert_eq!(tags.0["owner"], "  a & β  ");
        tags.update(&tag, true).unwrap();
        let mut again = Tags::parse(&tags.body().unwrap().to_bytes()).unwrap();
        assert!(again == tags);
        again.update(&tag, false).unwrap();
        assert_eq!(again.0["owner"], "  a & β  ");
        assert!(
            parse(&pair("tier", "keep"))
                .unwrap()
                .selected(&tag)
                .is_err()
        );
        assert!(parse(&pair("owner", "q").repeat(2)).is_err());
        let all = (0..10)
            .map(|i| pair(&format!("k{i}"), "q"))
            .collect::<String>();
        assert!(parse(&all).unwrap().update(&tag, true).is_err());
    }

    #[test]
    fn malformed_tags_cannot_be_replaced_as_an_empty_set() {
        let empty =
            r#"<Tagging xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><TagSet/></Tagging>"#;
        assert!(Tags::parse(empty.as_bytes()).is_ok());
        for bad in [
            empty.repeat(2),
            empty.replace("s3.amazonaws.com", "wrong.invalid"),
            empty.replace("<TagSet/>", "<TagSet><Tag/></TagSet>"),
        ] {
            assert!(Tags::parse(bad.as_bytes()).is_err());
        }
    }
}
