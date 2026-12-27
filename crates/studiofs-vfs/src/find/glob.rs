//! Translate Find globs once to bounded Unicode regexes. globset's byte
//! classes split UTF-8, and its recursive stars use the host's separators.

use super::{Regex, fold_dentry_name};
use std::str::Chars;

const MAX_FOLDED_MEMBERS: usize = 16 * 1024;

/// NUL cannot occur in a dentry or glob. In the matching copy only, give each
/// invalid byte one wildcard position without aliasing a literal U+FFFD.
pub(super) fn matches(glob: &Regex, bytes: &[u8]) -> bool {
    if str::from_utf8(bytes).is_ok() {
        return glob.is_match(bytes);
    }
    let mut text = Vec::with_capacity(bytes.len());
    for chunk in bytes.utf8_chunks() {
        text.extend_from_slice(chunk.valid().as_bytes());
        text.resize(text.len() + chunk.invalid().len(), 0);
    }
    glob.is_match(&text)
}

pub(super) fn expression(glob: &str, path: bool, fold: bool) -> Option<String> {
    if glob.contains('\0') {
        return None;
    }
    let mut chars = glob.chars();
    let mut out = String::from(r"\A");
    let mut literal = String::new();
    let mut braces = 0usize;
    let mut remaining = MAX_FOLDED_MEMBERS;
    let mut component_start = true;
    while let Some(c) = chars.next() {
        if !matches!(c, '*' | '?' | '[' | '{' | '}' | ',') {
            let c = if c == '\\' { chars.next()? } else { c };
            literal.push(c);
            component_start = c == '/';
            continue;
        }
        push_literal(&mut out, &literal, fold)?;
        literal.clear();
        let recursive = path && component_start;
        component_start = false;
        match c {
            '*' if recursive && chars.as_str() == "*" => {
                chars.next();
                out.push_str(".*");
            }
            '*' if recursive && chars.as_str().starts_with("*/") => {
                chars.next();
                chars.next();
                out.push_str("(?:[^/]+/)*");
                component_start = true;
            }
            '*' => {
                while chars.as_str().starts_with('*') {
                    chars.next();
                }
                out.push_str("[^/]*");
            }
            '?' => out.push_str("[^/]"),
            '[' => push_class(&mut out, &mut chars, fold, &mut remaining)?,
            '{' => {
                braces += 1;
                out.push_str("(?:");
            }
            '}' => {
                braces = braces.checked_sub(1)?;
                out.push(')');
            }
            ',' if braces > 0 => out.push('|'),
            _ => out.push(c),
        }
    }
    push_literal(&mut out, &literal, fold)?;
    out.push_str(r"\z");
    (braces == 0).then_some(out)
}

fn push_literal(out: &mut String, text: &str, fold: bool) -> Option<()> {
    if fold {
        let bytes = fold_dentry_name(text.as_bytes());
        out.push_str(&regex::escape(str::from_utf8(&bytes).ok()?));
    } else {
        out.push_str(&regex::escape(text));
    }
    Some(())
}

fn member(chars: &mut Chars<'_>) -> Option<char> {
    match chars.next()? {
        '\\' => chars.next(),
        c => Some(c),
    }
}

fn push_class(
    out: &mut String,
    chars: &mut Chars<'_>,
    fold: bool,
    remaining: &mut usize,
) -> Option<()> {
    let negated = chars.as_str().starts_with(['!', '^']);
    if negated {
        chars.next();
    }
    let mut members = String::new();
    let mut alternatives = Vec::new();
    loop {
        if (!members.is_empty() || !alternatives.is_empty()) && chars.as_str().starts_with(']') {
            chars.next();
            break;
        }
        if let Some(posix) = chars.as_str().strip_prefix("[:") {
            let (name, rest) = posix.split_once(":]")?;
            match name {
                // Never classify the invalid-byte placeholder as a control.
                "cntrl" => members.push_str(r"\x01-\x1f\x7f"),
                "upper" if fold => members.push_str("[:lower:]"),
                "alnum" | "alpha" | "blank" | "digit" | "graph" | "lower" | "print" | "punct"
                | "space" | "upper" | "xdigit" => {
                    members.push_str(&format!("[:{name}:]"));
                }
                _ => return None,
            }
            *chars = rest.chars();
            continue;
        }
        let start = member(chars)?;
        let end = if chars.as_str().starts_with('-') && !chars.as_str().starts_with("-]") {
            chars.next();
            member(chars)?
        } else {
            start
        };
        if start > end {
            return None;
        }
        if fold {
            // Folding endpoints alone changes which members a range contains.
            for c in start..=end {
                *remaining = remaining.checked_sub(1)?;
                let mut buf = [0; 4];
                let bytes = fold_dentry_name(c.encode_utf8(&mut buf).as_bytes());
                let text = str::from_utf8(&bytes).ok()?;
                if text.chars().count() == 1 {
                    members.push_str(&regex::escape(text));
                } else if negated {
                    return None;
                } else {
                    alternatives.push(regex::escape(text));
                }
            }
        } else {
            members.push_str(&regex::escape(&start.to_string()));
            if start != end {
                members.push('-');
                members.push_str(&regex::escape(&end.to_string()));
            }
        }
    }
    if !members.is_empty() {
        let invert = if negated { "^" } else { "" };
        alternatives.push(format!("[[{invert}{members}]&&[^/]]"));
    }
    out.push_str("(?:");
    out.push_str(&alternatives.join("|"));
    out.push(')');
    Some(())
}
