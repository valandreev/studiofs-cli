use super::live::deferred;
use super::pipes::check_nul;
use super::*;

#[test]
fn exact_tree_rejects_alias_substitution_extra_paths_and_partial_results() {
    let mut result = json!({"schema_version":1, "entries":[
        {"rel_path":"alias"}, {"rel_path":"frame"}],
        "stats":{"visited":3,"matched":2,"truncated":false}});
    let check = |doc: &Value| check_rows(doc, &["alias", "frame"], 3, false);
    check(&result).unwrap();
    result["stats"]["truncated"] = json!(true);
    assert!(check(&result).is_err());
    result["stats"]["truncated"] = json!(false);
    result["stats"]["visited"] = json!(4);
    assert!(check(&result).is_err());
    result["stats"]["visited"] = json!(3);
    result["entries"][1]["rel_path"] = json!("alias");
    assert!(check(&result).is_err());
    result["entries"][1]["rel_path"] = json!("frame");
    result["entries"]
        .as_array_mut()
        .unwrap()
        .push(json!({"rel_path":"link/frame"}));
    assert!(check(&result).is_err());
}

#[test]
fn empty_draft_must_match_admission_stat_and_differ_from_commit() {
    let mut entry = json!({"type":"f","size":0,"sync_state":"local","detail":"pending_writes","mtime":{"ns":1000}});
    assert!(deferred(&entry, 1000, 2000));
    assert!(!deferred(&entry, 1000, 1000));
    assert!(!deferred(&entry, 500, 1000));
    entry["sync_state"] = json!("synced");
    assert!(!deferred(&entry, 1000, 2000));
}

#[test]
fn raw_records_reject_lossy_replacement_and_missing_terminator() {
    let expected = [b"/frames/a b".as_slice(), b"/frames/\xff"];
    let output = b"/frames/a b\0/frames/\xff\0";
    check_nul(output, &expected).unwrap();
    assert!(check_nul(&output[..output.len() - 1], &expected).is_err());
    assert!(check_nul(String::from_utf8_lossy(output).as_bytes(), &expected).is_err());
}

#[test]
fn phase_names_alone_cannot_certify_an_interrupted_run() {
    let tmp = studiofs_test_support::workspace_target_tempdir("find-evidence-");
    let ctx = ScenarioContext {
        run_id: "contract".into(),
        seed: 1,
        sandbox: tmp.path().into(),
        scenario_dir: tmp.path().join("scenario"),
        client_controller_config: None,
    };
    MountedFind.setup(&ctx).unwrap();
    assert!(MountedFind.run(&ctx).is_err());
    let mut log = fs::File::create(ctx.scenario_dir.join(EVIDENCE)).unwrap();
    for phase in PHASES {
        writeln!(log, "{}", json!({"phase":phase,"evidence":{"exit":0}})).unwrap();
    }
    assert!(MountedFind.validate(&ctx).is_err());
}

#[test]
fn mounted_draft_phase_identifies_the_evidence_actually_required() {
    if cfg!(target_os = "macos") {
        assert!(PHASES.contains(&"open-drafts"));
        assert!(!PHASES.contains(&"deferred"));
    } else {
        assert!(PHASES.contains(&"deferred"));
        assert!(!PHASES.contains(&"open-drafts"));
    }
}

#[test]
fn open_draft_requires_empty_local_file_and_pending_writes() {
    let entry = json!({"type":"f","size":0,"sync_state":"local","detail":"pending_writes"});
    assert!(live::local_draft(&entry));
    for (key, wrong) in [
        ("type", json!("d")),
        ("size", json!(1)),
        ("sync_state", json!("synced")),
        ("detail", json!("local-only")),
    ] {
        let mut changed = entry.clone();
        changed[key] = wrong;
        assert!(!live::local_draft(&changed));
    }
}

#[cfg(windows)]
#[test]
fn windows_link_evidence_must_explain_empty_symlink_results() {
    let tmp = studiofs_test_support::workspace_target_tempdir("find-links-");
    let empty = json!({"schema_version":1,"entries":[],
        "stats":{"matched":0,"visited":9,"truncated":false}});
    let created = json!({"schema_version":1,"entries":[{"rel_path":"seq01/sh010/latest"}],
        "stats":{"matched":1,"visited":10,"truncated":false}});
    let validate = |result| tree::validate_links(tmp.path(), result).is_ok();
    assert!(!validate(&empty));
    let record = |hard: Option<i32>, symlink: Option<i32>| {
        let evidence = json!({"distinct_file_os_error":hard,"missing_symlink_os_error":symlink});
        fs::write(tmp.path().join(tree::LINK_EVIDENCE), evidence.to_string()).unwrap();
    };
    record(None, None);
    assert!(validate(&created));
    assert!(!validate(&empty));
    record(Some(50), Some(31));
    assert!(validate(&empty));
    assert!(!validate(&created));
    record(Some(31), Some(31));
    assert!(!validate(&empty));
    record(Some(50), Some(2));
    assert!(!validate(&empty));
}

#[test]
fn only_complete_live_samples_can_precede_the_required_draft_evidence() {
    let mut next = PHASES.iter().position(|&phase| phase == "writers").unwrap();
    assert!(accept_phase(&mut next, "writers"));
    assert!(!accept_phase(&mut next, "writers"));
    assert!(!accept_phase(&mut next, "no-false-synced"));
    assert!(accept_phase(&mut next, "settled"));
    assert_eq!(
        accept_phase(&mut next, "writers"),
        !cfg!(target_os = "macos")
    );
    if !cfg!(target_os = "macos") {
        assert!(accept_phase(&mut next, "settled"));
    }
    assert!(accept_phase(&mut next, "no-false-synced"));
    assert!(!accept_phase(&mut next, "busy"));
    assert!(accept_phase(
        &mut next,
        if cfg!(target_os = "macos") {
            "open-drafts"
        } else {
            "deferred"
        }
    ));
}
