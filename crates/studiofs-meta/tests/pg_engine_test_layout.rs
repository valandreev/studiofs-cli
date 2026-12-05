//! Structural checks for the `pg_engine` regression test module layout.

use std::fs;
use std::path::{Path, PathBuf};

fn pg_engine_test_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src")
        .join("pg_engine")
        .join("tests")
}

fn pg_engine_src_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src")
        .join("pg_engine")
}

#[test]
fn pg_engine_regression_tests_are_split_by_runtime_boundary() {
    let test_dir = pg_engine_test_dir();
    let root_tests = fs::read_to_string(test_dir.join("mod.rs")).expect("read pg_engine tests");
    assert!(
        !root_tests.contains("#[test]"),
        "pg_engine/tests/mod.rs should only wire modules and shared support; move tests into focused modules"
    );

    for module in [
        "remote_apply.rs",
        "lifecycle.rs",
        "lock_leases.rs",
        "lock_workers.rs",
        "janitor.rs",
        "metadata_notify.rs",
        "replication_backlog.rs",
        "inode_allocator.rs",
    ] {
        assert!(
            test_dir.join(module).is_file(),
            "missing pg_engine test module {module}"
        );
    }

    let inode_allocator = fs::read_to_string(test_dir.join("inode_allocator.rs"))
        .expect("read inode allocator tests");
    for remote_apply_name in [
        "sparse_ready_foreign_publish_preserves_disjoint_base_ranges_when_not_complete",
        "sparse_ready_self_batch_preserves_imported_disjoint_base_ranges_when_not_complete",
        "ready_complete_publish_preserved_base_ranges_sets_remote_serving_size",
        "unit_remote_projection_converges_nested_rename_overwrite_to_source_inode",
    ] {
        assert!(
            !inode_allocator.contains(remote_apply_name),
            "remote-apply test {remote_apply_name} should not live in inode_allocator.rs"
        );
    }
}

#[test]
fn pg_engine_data_path_modules_document_private_ownership_boundaries() {
    let src_dir = pg_engine_src_dir();
    for (module, ownership) in [
        ("engine_core.rs", "//! Owns trait delegation"),
        ("metadata_io.rs", "//! Owns remote metadata snapshot"),
        (
            "replication_flush.rs",
            "//! PostgreSQL runtime wiring for local replication flushes",
        ),
        (
            "inode_allocator.rs",
            "//! Owns PG-backed inode and client-slot allocation",
        ),
        (
            "metadata_sync.rs",
            "//! PostgreSQL transport and diagnostics wiring for the shared replay coordinator",
        ),
    ] {
        let source = fs::read_to_string(src_dir.join(module)).expect("read pg_engine module");
        assert!(
            source.contains(ownership),
            "{module} should contain an ownership sentence: {ownership}"
        );
    }
}

fn replication_src_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src")
        .join("shared_metadata")
        .join("replication")
}

#[test]
fn replay_delegates_atomic_replay_position_to_local_state() {
    let src_dir = replication_src_dir();
    let read =
        |module: &str| fs::read_to_string(src_dir.join(module)).expect("read replication module");
    assert!(
        read("local_state.rs").contains("fn write_replay_position_in_txn("),
        "replication/local_state.rs should own atomic replay counter writes"
    );
    assert!(
        read("journal.rs").contains("fn publish_replay_position("),
        "replication/journal.rs should own post-commit replay position publication"
    );

    let replay = read("replay.rs");
    assert!(
        replay.contains("write_replay_position_in_txn(&txn, &outcome)"),
        "replay.rs should write replay counters inside the apply transaction"
    );
    assert!(
        replay.contains("self.publish_replay_position(&outcome)"),
        "replay.rs should publish the replay position only after commit"
    );
    for direct_call in [
        "persist_replay_position(",
        "persist_local_version(",
        "persist_namespace_version(",
        "persist_flushed_event_seq(",
    ] {
        assert!(
            !replay.contains(direct_call),
            "replay.rs should not use the non-atomic helper {direct_call}"
        );
    }
    let metadata_sync = fs::read_to_string(pg_engine_src_dir().join("metadata_sync.rs"))
        .expect("read metadata_sync module");
    assert!(
        !metadata_sync.contains("persist_replay_position("),
        "pg_engine/metadata_sync.rs should not persist replay positions itself"
    );
}

/// Removes inline test modules while preserving the source on both sides.
fn production_text(source: &str) -> String {
    let file = syn::parse_file(source).expect("parse Rust source for the boundary scan");
    let mut kept = String::new();
    let mut cursor = 0;
    for item in &file.items {
        let syn::Item::Mod(module) = item else {
            continue;
        };
        if module.ident != "tests" || module.content.is_none() {
            continue;
        }
        if !module.attrs.iter().any(|attr| {
            attr.path().is_ident("cfg")
                && attr
                    .parse_args::<syn::Ident>()
                    .is_ok_and(|arg| arg == "test")
        }) {
            continue;
        }
        use syn::spanned::Spanned;
        let range = item.span().byte_range();
        kept.push_str(&source[cursor..range.start]);
        kept.push('\n');
        cursor = range.end;
    }
    kept.push_str(&source[cursor..]);
    kept.lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .collect::<Vec<_>>()
        .join("\n")
}

/// True when `needle` occurs in `text` delimited by non-identifier characters,
/// so `pg_engine` matches `crate::pg_engine as backend` but not `my_pg_engine_x`.
fn contains_word(text: &str, needle: &str) -> bool {
    let is_ident = |c: char| c.is_ascii_alphanumeric() || c == '_';
    text.match_indices(needle).any(|(start, _)| {
        let before = text[..start].chars().next_back();
        let after = text[start + needle.len()..].chars().next();
        !before.is_some_and(is_ident) && !after.is_some_and(is_ident)
    })
}

#[test]
fn boundary_scan_helpers_match_words_and_skip_only_inline_test_modules() {
    assert!(contains_word(
        "use crate::pg_engine as backend;",
        "pg_engine"
    ));
    assert!(!contains_word("let my_pg_engine_x = 1;", "pg_engine"));
    for (attribute, declaration) in [
        ("#[cfg(test)]", "mod tests {"),
        ("#[cfg(test)]", "pub mod tests {"),
        ("    #[cfg(test)]", "    pub(crate) mod tests{"),
    ] {
        let source = format!(
            "#[cfg(test)]\nmod tests;\npub use crate::pg_engine::X as Y;\n{attribute}\n{declaration}\n    use crate::pg_engine;\n}}\n"
        );
        let text = production_text(&source);
        assert!(text.contains("pub use crate::pg_engine::X as Y;"));
        assert!(!text.contains("    use crate::pg_engine;"), "{declaration}");
    }
}

#[test]
fn boundary_scan_checks_production_after_inline_tests() {
    let source = r##"
        #[cfg(test)]
        mod tests {
            use crate::pg_transport;
            const BRACES: &str = r#"} {"#;
            const CLOSE: char = '}';
            /* } */
            fn nested() { let _ = '{'; }
        }
        use crate::pg_engine as backend;
    "##;
    let text = production_text(source);
    assert!(contains_word(&text, "pg_engine"));
    assert!(!contains_word(&text, "pg_transport"));
}

fn collect_rust_sources(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).expect("read source dir") {
        let path = entry.expect("read source entry").path();
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("");
        if path.is_dir() {
            if name != "tests" {
                collect_rust_sources(&path, out);
            }
        } else if path.extension().and_then(|ext| ext.to_str()) == Some("rs")
            && name != "tests.rs"
            && name != "test_support.rs"
        {
            out.push(path);
        }
    }
}

#[test]
fn shared_and_domain_modules_have_no_postgres_dependencies() {
    // SFS-1039: the PostgreSQL driver, SQL adapter types, and adapter module
    // stay inside `pg_engine` (plus `pg_dsn.rs`/`pg_transport.rs` and the
    // `lib.rs` composition root). Shared ports, policies, and the local engine
    // must not reference those driver or adapter symbols.
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut sources = Vec::new();
    collect_rust_sources(&src.join("shared_metadata"), &mut sources);
    collect_rust_sources(&src.join("redb_engine"), &mut sources);
    for module in [
        "allocator_state.rs",
        "async_engine.rs",
        "client_sessions.rs",
        "coherence.rs",
        "compat.rs",
        "engine.rs",
        "events.rs",
        "janitor.rs",
        "read_only.rs",
        "redb_engine.rs",
        "schema.rs",
        "shared_metadata.rs",
        "snapshot.rs",
        "snapshot_ports.rs",
        "trash.rs",
        "types.rs",
        "version.rs",
        "volume_protocol.rs",
    ] {
        sources.push(src.join(module));
    }
    assert!(
        sources.len() > 40,
        "boundary scan found too few files: {}",
        sources.len()
    );
    let forbidden = [
        "tokio_postgres",
        "postgres_types",
        "pg_engine",
        "pg_transport",
        "pg_dsn",
        "classify_postgres_error",
        "PgMetaEngine",
        "PgSnapshotBackend",
        "PgJanitorSession",
        "connect_studiofs_postgres",
    ];
    let mut hits = Vec::new();
    for path in &sources {
        let text = production_text(&fs::read_to_string(path).expect("read source"));
        for needle in forbidden {
            if contains_word(&text, needle) {
                hits.push(format!("{}: `{needle}`", path.display()));
            }
        }
    }
    assert!(
        hits.is_empty(),
        "shared and domain modules must stay backend-neutral:\n{}",
        hits.join("\n")
    );
}
