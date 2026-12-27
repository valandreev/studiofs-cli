use super::*;

fn attr() -> InodeAttr {
    let mut attr = InodeAttr::new_file(5, 1, 0, 0, 0o600);
    attr.size = 42;
    attr.mtime = 20;
    attr
}

#[test]
fn glob_and_regex_normalize_both_sides_and_keep_separator_semantics() {
    let filters = FindFilters {
        name: Some("Café.*".into()),
        iname: Some("CAFÉ.EXR".into()),
        path: Some("**/Cafe\u{301}.*".into()),
        regex: Some("é\\.ex".into()),
        ..Default::default()
    };
    let m = filters.compile().unwrap();
    let nfd = "Cafe\u{301}.exr".as_bytes();
    assert!(m.matches(nfd, "a/b/Cafe\u{301}.exr".as_bytes(), 3, &attr()));
    assert!(m.matches("Café.exr".as_bytes(), "a/Café.exr".as_bytes(), 2, &attr()));
    assert!(!m.matches("café.exr".as_bytes(), "a/café.exr".as_bytes(), 2, &attr()));
    assert!(!m.matches(nfd, b"other", 1, &attr()));
    let path = FindFilters {
        path: Some("a/*.exr".into()),
        ..Default::default()
    }
    .compile()
    .unwrap();
    assert!(path.matches(b"frame.exr", b"a/frame.exr", 2, &attr()));
    assert!(!path.matches(b"frame.exr", b"a/b/frame.exr", 3, &attr()));
    let regex = FindFilters {
        regex: Some("e\u{301}".into()),
        ..Default::default()
    }
    .compile()
    .unwrap();
    assert!(regex.matches(b"x", "réel/x".as_bytes(), 2, &attr()));
    assert!(!regex.matches(b"x", b"reel/x", 2, &attr()));
}

#[test]
fn iname_uses_dentry_lowercase_and_raw_globs_accept_non_utf8() {
    let m = FindFilters {
        iname: Some("Δİ*.EXR".into()),
        ..Default::default()
    }
    .compile()
    .unwrap();
    assert!(m.matches("δi\u{307}x.exr".as_bytes(), b".", 0, &attr()));
    assert!(!m.matches("δix.exr".as_bytes(), b".", 0, &attr()));
    let m = FindFilters {
        name: Some("*.exr".into()),
        ..Default::default()
    }
    .compile()
    .unwrap();
    assert!(m.matches(b"\xff\n.exr", b".", 0, &attr()));
    assert!(!m.matches(b"\xff.exra", b".", 0, &attr()));
    let raw = b"\xff.exr";
    let filtered = |filters: FindFilters| filters.compile().unwrap().matches(raw, raw, 1, &attr());
    assert!(filtered(FindFilters {
        name: Some("?.exr".into()),
        iname: Some("\u{fffd}.EXR".into()),
        regex: Some(r"^(?-u:\xFF)".into()),
        ..Default::default()
    }));
    assert!(!filtered(FindFilters {
        regex: Some("^.".into()),
        ..Default::default()
    }));
}

#[test]
fn type_union_and_size_depth_and_strict_time_intersect() {
    let m = FindFilters {
        types: vec![FileType::RegularFile, FileType::Symlink],
        min_depth: Some(1),
        max_depth: Some(2),
        min_size: Some(42),
        max_size: Some(43),
        newer_than_ns: Some(19),
        older_than_ns: Some(21),
        ..Default::default()
    }
    .compile()
    .unwrap();
    let mut a = attr();
    assert_eq!(m.max_depth(), Some(2));
    for depth in 0..=3 {
        assert_eq!(m.matches(b"x", b"x", depth, &a), (1..=2).contains(&depth));
    }
    a.kind = FileType::Directory;
    assert!(!m.matches(b"x", b"x", 1, &a));
    a.kind = FileType::Symlink;
    for size in 41..=44 {
        a.size = size;
        assert_eq!(m.matches(b"x", b"x", 1, &a), (42..=43).contains(&size));
    }
    a.size = 42;
    for time in 19..=21 {
        a.mtime = time;
        assert_eq!(m.matches(b"x", b"x", 1, &a), time == 20);
    }
}

#[test]
fn size_units_are_exact_and_checked() {
    for (s, n) in [
        ("0", 0),
        ("1K", 1000),
        ("2M", 2_000_000),
        ("1G", 1_000_000_000),
        ("3KiB", 3072),
        ("1MiB", 1 << 20),
        ("2GiB", 2 << 30),
        ("18446744073709551615", u64::MAX),
    ] {
        assert_eq!(parse_size(s).unwrap(), n);
    }
    for s in [
        "",
        "K",
        "-1",
        "+7",
        "1.2",
        "2KB",
        "1 GiB",
        "1g",
        "18446744073709551616",
        "18446744073709551615K",
    ] {
        assert!(parse_size(s).is_err(), "{s}");
    }
}

#[test]
fn relative_times_resolve_once_to_checked_unix_ns() {
    let now = 1234;
    for (s, seconds) in [
        ("0s", 0),
        ("1m", 60),
        ("36h", 129600),
        ("7d", 604800),
        ("1w", 604800),
    ] {
        assert_eq!(resolve_time(s, now).unwrap(), now - seconds * 1_000_000_000);
    }
    assert_eq!(
        resolve_time("1970-01-01T01:00:00.000000001+01:00", now).unwrap(),
        1
    );
    assert_eq!(
        resolve_time("1969-12-31T23:59:59.999999999Z", now).unwrap(),
        -1
    );
    for s in [
        "",
        "-1h",
        "1",
        "1.5d",
        "2mo",
        "999999999999999999999999w",
        "1970-01-01",
        "2001-12-20T12:00:00",
        "1970-01-01T00:00:00Z[UTC]",
        "1970-01-01T00:00Z",
        "9999-01-01T00:00:00Z",
    ] {
        assert!(resolve_time(s, now).is_err(), "{s}");
    }
    assert!(resolve_time("1s", i64::MIN).is_err());
}

#[test]
fn invalid_expensive_and_deep_patterns_are_rejected() {
    for re in [
        "(".into(),
        "a".repeat(MAX_PATTERN_BYTES + 1),
        format!("{}x{}", "(".repeat(70), ")".repeat(70)),
        r"\w{10000}".into(),
    ] {
        assert!(
            FindFilters {
                regex: Some(re),
                ..Default::default()
            }
            .compile()
            .is_err()
        );
    }
    for pattern in ["[".into(), "*".repeat(MAX_PATTERN_BYTES + 1)] {
        assert!(
            FindFilters {
                name: Some(pattern),
                ..Default::default()
            }
            .compile()
            .is_err()
        );
    }
}

#[test]
fn wire_round_trip_preserves_resolved_filters_and_rejects_unknown_fields() {
    let filters = FindFilters {
        types: vec![FileType::Directory],
        path: Some("**".into()),
        newer_than_ns: Some(resolve_time("1h", 0).unwrap()),
        ..Default::default()
    };
    let wire = serde_json::to_value(&filters).unwrap();
    assert_eq!(wire["newer_than_ns"], -3_600_000_000_000i64);
    let decoded: FindFilters = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(decoded, filters);
    assert!(decoded.compile().is_ok());
    let mut bad = wire;
    bad["sync_state"] = "error".into();
    assert!(serde_json::from_value::<FindFilters>(bad).is_err());
}

#[test]
fn validate_both_before_sending_and_after_decoding() {
    for invalid in [
        FindFilters {
            version: 2,
            ..Default::default()
        },
        FindFilters {
            min_depth: Some(3),
            max_depth: Some(2),
            ..Default::default()
        },
        FindFilters {
            min_size: Some(2),
            max_size: Some(1),
            ..Default::default()
        },
        FindFilters {
            newer_than_ns: Some(2),
            older_than_ns: Some(1),
            ..Default::default()
        },
        FindFilters {
            regex: Some("[".into()),
            ..Default::default()
        },
    ] {
        assert!(invalid.compile().is_err());
        let decoded: FindFilters =
            serde_json::from_slice(&serde_json::to_vec(&invalid).unwrap()).unwrap();
        assert!(decoded.compile().is_err());
    }
}

#[test]
fn path_normalizes_valid_components_even_below_a_raw_unix_name() {
    let matcher = FindFilters {
        path: Some("*/café".into()),
        ..Default::default()
    }
    .compile()
    .unwrap();
    let mut path = b"\xff/".to_vec();
    path.extend_from_slice("cafe\u{301}".as_bytes());
    assert!(matcher.matches(b"x", &path, 2, &attr()));
}

#[test]
fn glob_atoms_use_normalized_scalars_or_single_invalid_bytes() {
    for (pattern, name, expected) in [
        ("caf?.exr", "cafe\u{301}.exr".as_bytes(), true),
        ("caf[éè]", "café".as_bytes(), true),
        ("caf[à-é]", "cafè".as_bytes(), true),
        ("caf[!x]", "café".as_bytes(), true),
        ("caf[éè]", b"caf\xc3", false),
        ("caf[à-é]", b"caf\xa0", false),
        ("caf??", "café".as_bytes(), false),
        ("caf[!x]?", "café".as_bytes(), false),
        ("??", b"\xff\xfe", true),
        ("?", b"\xf0\x9f", false),
        ("[!x]", b"\xff", true),
        ("[[:digit:]]", b"7", true),
        ("[[:cntrl:]]", b"\n", true),
        ("[[:cntrl:]]", b"\xff", false),
        ("[![:cntrl:]]", b"\xff", true),
        ("[�]", b"\xff", false),
        ("[é]?", b"\xc3\xa9\xff", true),
        ("?", "🎥".as_bytes(), true),
    ] {
        let matcher = FindFilters {
            name: Some(pattern.into()),
            ..Default::default()
        }
        .compile()
        .unwrap();
        assert_eq!(
            matcher.matches(name, name, 1, &attr()),
            expected,
            "{pattern} on {name:?}"
        );
    }
}

#[test]
fn iname_folds_members_after_interpreting_ranges() {
    for (pattern, name, expected) in [
        ("[Z-a]", "Z", true),
        ("[Z-a]", "_", true),
        ("[Z-a]", "b", false),
        ("[A-f]", "Z", true),
        ("[A-f]", "_", true),
        ("[!A-f]", "_", false),
        ("[À-É]", "è", true),
        ("[[:upper:]]", "A", true),
        ("[İ]", "İ", true),
        ("[İ]", "i", false),
        ("[İ]", "\u{307}", false),
        ("[xİ]", "X", true),
        ("[xİ]", "i\u{307}", true),
    ] {
        let matcher = FindFilters {
            iname: Some(pattern.into()),
            ..Default::default()
        }
        .compile()
        .unwrap();
        assert_eq!(
            matcher.matches(name.as_bytes(), b".", 0, &attr()),
            expected,
            "{pattern} on {name}"
        );
    }
}

#[test]
fn recursive_stars_require_whole_slash_delimited_path_components() {
    for (pattern, path, expected) in [
        (r"**\foo", "xfoo", true),
        (r"**\foo", "x/foo", false),
        (r"a\\**", r"a\child", true),
        (r"a\\**", "a/child", false),
        (r"a\\**", r"a\dir/child", false),
        (r"*\*a\?", "x*a?", true),
        ("**/foo", "foo", true),
        ("**/foo", "a/b/foo", true),
        ("a/**/foo", "a/foo", true),
        ("a/**/foo", "a/b/c/foo", true),
        ("a/**", "a/b/c", true),
        ("a**b", "a/b", false),
        ("a/{x,y}.*", "a/x.mov", true),
        ("a/{x,y}.*", "a/z.mov", false),
        (r"a/[\]\-]", "a/]", true),
        (r"a/[\]\-]", "a/-", true),
        ("a[!x]b", "a/b", false),
        ("a[.-0]b", "a/b", false),
        ("a[[:punct:]]b", "a/b", false),
        ("a[[:punct:]]b", "a.b", true),
        ("**/caf[é]", "sub/cafe\u{301}", true),
    ] {
        let m = FindFilters {
            path: Some(pattern.into()),
            ..Default::default()
        }
        .compile()
        .unwrap();
        assert_eq!(
            m.matches(b"foo", path.as_bytes(), 1, &attr()),
            expected,
            "{pattern} on {path}"
        );
    }
}

#[test]
fn recursive_path_syntax_never_skips_a_separator_in_basename_filters() {
    for field in ["name", "iname"] {
        let m = FindFilters {
            name: (field == "name").then(|| "**/foo".into()),
            iname: (field == "iname").then(|| "**/FOO".into()),
            ..Default::default()
        }
        .compile()
        .unwrap();
        assert!(!m.matches(b"foo", b"sub/foo", 2, &attr()), "{field}");
    }
}

#[test]
fn rfc3339_requires_a_valid_numeric_offset() {
    for offset in ["+24:00", "+25:00", "-24:00", "-25:59", "+01:60"] {
        assert!(
            resolve_time(&format!("1970-01-01T00:00:00{offset}"), 0).is_err(),
            "{offset}"
        );
    }
    for (offset, seconds) in [("+23:59", -86340i64), ("-23:59", 86340)] {
        assert_eq!(
            resolve_time(&format!("1970-01-01T00:00:00{offset}"), 0).unwrap(),
            seconds * 1_000_000_000
        );
    }
}

#[test]
fn glob_rejects_ambiguous_and_oversized_classes() {
    for pattern in [r"abc\", "[z-a]", "[!İ]", "[a-🎥]", "\0"] {
        assert!(
            FindFilters {
                iname: Some(pattern.into()),
                ..Default::default()
            }
            .compile()
            .is_err(),
            "{pattern:?}"
        );
    }
}

#[test]
fn sync_state_wire_is_optional_and_accepts_only_the_four_adr_states() {
    let mut wire = serde_json::to_value(FindFilters::default()).unwrap();
    assert!(wire.get("sync_states").is_none());
    for state in ["local", "synced", "error", "unknown"] {
        wire["sync_states"] = serde_json::json!([state, "local"]);
        let filters: FindFilters = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(filters).unwrap(), wire);
    }
    for state in ["pending", "sync_failed", "Synced", "cached", ""] {
        wire["sync_states"] = serde_json::json!([state]);
        assert!(serde_json::from_value::<FindFilters>(wire.clone()).is_err());
    }
}

#[test]
fn sync_state_selection_is_lazy_exact_and_uses_one_observation_per_path() {
    use PathSyncState::*;
    let plain = FindFilters::default().compile().unwrap();
    assert_eq!(
        plain.select_sync(|| panic!("plain find sampled state")),
        SyncMatch::Plain
    );
    let matcher = FindFilters {
        sync_states: vec![Synced, Error, Synced],
        ..Default::default()
    }
    .compile()
    .unwrap();
    let mut calls = 0;
    for state in [Local, Unknown, Synced, Error] {
        let status = PathSyncStatus {
            state,
            detail: None,
        };
        let selection = matcher.select_sync(|| {
            calls += 1;
            status
        });
        assert_eq!(
            selection,
            if matches!(state, Synced | Error) {
                SyncMatch::Selected(status)
            } else {
                SyncMatch::Rejected
            }
        );
    }
    assert_eq!(calls, 4);
}
