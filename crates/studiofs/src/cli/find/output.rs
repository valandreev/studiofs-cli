use super::*;
use crate::diagnostics::find::{FindEntry, FindStats};
use serde_json::{Value, json};
use std::io::Write;

pub(super) struct Output<'a> {
    args: &'a FindArgs,
    base: Vec<u8>,
    entries: Vec<Value>,
    stdout: io::StdoutLock<'static>,
}

fn native(base: &[u8], rel: &[u8], windows: bool) -> Vec<u8> {
    let mut path = base.to_vec();
    if !base.is_empty() && rel != b"." {
        if !(path.ends_with(b"/") || (windows && path.ends_with(b"\\"))) {
            path.push(b'/');
        }
        path.extend_from_slice(rel);
    } else if base.is_empty() {
        path.extend_from_slice(rel);
    } else if windows && base.len() == 2 && base[1] == b':' {
        path.push(b'\\');
    }
    if windows {
        for b in &mut path {
            if *b == b'/' {
                *b = b'\\';
            }
        }
    }
    path
}

fn structured(path: &[u8], entry: &FindEntry) -> Result<Value, Failure> {
    let timestamp = jiff::Timestamp::from_nanosecond(i128::from(entry.mtime_ns))
        .map_err(|_| Failure::Search)?;
    let mut value = json!({
        "inode":entry.inode,"type":entry.kind,"size":entry.size,
        "mtime":{"ns":entry.mtime_ns,"rfc3339":timestamp.to_string()},
    });
    for (key, bytes_key, bytes) in [
        ("path", "path_bytes", path),
        ("rel_path", "rel_path_bytes", entry.rel_path.as_slice()),
    ] {
        let display = String::from_utf8_lossy(bytes);
        if matches!(display, std::borrow::Cow::Owned(_)) {
            value[bytes_key] = json!(bytes);
        }
        value[key] = Value::String(display.into_owned());
    }
    Ok(value)
}

impl<'a> Output<'a> {
    pub(super) fn new(args: &'a FindArgs, mount: &str, root: &[u8]) -> Self {
        let base = if args.relative {
            Vec::new()
        } else {
            native(mount.as_bytes(), root, cfg!(windows))
        };
        Self {
            args,
            base,
            entries: Vec::new(),
            stdout: io::stdout().lock(),
        }
    }

    fn line(&mut self, value: &Value) -> Result<(), Failure> {
        serde_json::to_writer(&mut self.stdout, value).map_err(|e| Failure::Output(e.into()))?;
        self.stdout.write_all(b"\n").map_err(Failure::Output)
    }

    pub(super) fn batch(&mut self, entries: Vec<FindEntry>) -> Result<(), Failure> {
        for entry in entries {
            // Treat a malformed peer path as a failed stream before joining it
            // to the local mount point or using it as a NUL-delimited record.
            if entry.rel_path != b"."
                && entry.rel_path.split(|b| *b == b'/').any(|part| {
                    part.is_empty()
                        || part == b"."
                        || part == b".."
                        || part.len() > 255
                        || part.contains(&0)
                        || (cfg!(windows) && (part.contains(&b'\\') || part.contains(&b':')))
                })
            {
                return Err(Failure::Search);
            }
            if !self.args.sync_states.is_empty()
                && !entry
                    .sync_state
                    .is_some_and(|state| self.args.sync_states.contains(&state))
            {
                return Err(Failure::Search);
            }
            let path = native(&self.base, &entry.rel_path, cfg!(windows));
            if self.args.json || self.args.jsonl {
                let mut value = structured(&path, &entry)?;
                if !self.args.sync_states.is_empty() {
                    value["sync_state"] = json!(entry.sync_state);
                    if let Some(detail) = entry.detail {
                        value["detail"] = json!(detail);
                    }
                }
                if self.args.json {
                    self.entries.push(value);
                } else {
                    value["event"] = json!("entry");
                    value["schema_version"] = json!(1);
                    self.line(&value)?;
                }
            } else {
                self.stdout.write_all(&path).map_err(Failure::Output)?;
                self.stdout
                    .write_all(if self.args.print0 { b"\0" } else { b"\n" })
                    .map_err(Failure::Output)?;
            }
        }
        self.stdout.flush().map_err(Failure::Output)
    }

    pub(super) fn finish(&mut self, stats: &FindStats) -> Result<(), Failure> {
        if self.args.json {
            let mut document = json!({"schema_version":1,"stats":stats});
            document["entries"] = Value::Array(std::mem::take(&mut self.entries));
            self.line(&document)?;
        } else if self.args.jsonl {
            let mut value = json!(stats);
            value["event"] = json!("stats");
            value["schema_version"] = json!(1);
            self.line(&value)?;
        }
        self.stdout.flush().map_err(Failure::Output)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_paths_render_drive_roots_unc_and_relative_names() {
        assert_eq!(native(b"Q:", b".", true), br"Q:\");
        assert_eq!(native(b"Q:", b"a/b", true), br"Q:\a\b");
        assert_eq!(
            native(br"\\host\share\", b"X/y", true),
            br"\\host\share\X\y"
        );
        assert_eq!(native(b"", b"X/y", true), br"X\y");
        assert_eq!(native(b"/", b"X/y", false), b"/X/y");
    }
}
