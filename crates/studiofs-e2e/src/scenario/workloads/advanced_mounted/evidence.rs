//! History qualification is separate from the runner's orchestration verdict.
use super::*;
use std::collections::BTreeMap;

#[derive(Deserialize, Serialize)]
struct Build {
    revision: String,
    rustc: String,
    profile: String,
}

fn identity(path: &Path, builds: &BTreeMap<String, Build>) -> serde_json::Value {
    let Ok(sha256) = crate::mounted_tree::file_sha256(path) else {
        return serde_json::Value::Null;
    };
    let build = builds.get(&sha256).filter(|b| {
        b.revision.len() == 40
            && b.revision.bytes().all(|c| c.is_ascii_hexdigit())
            && !b.rustc.trim().is_empty()
            && !b.profile.trim().is_empty()
    });
    json!({"sha256": sha256, "declared_build": build})
}

pub(super) fn history_evidence(
    context: &ScenarioContext,
    summary: &AdvancedMountedSummary,
    passed: bool,
) -> serde_json::Value {
    let Some(config) = &context.client_controller_config else {
        return json!({"execution": "plan_only", "qualification": "inconclusive"});
    };
    if cfg!(test) {
        return json!({"execution": "simulated", "qualification": "inconclusive"});
    }
    // A checkout or currently installed compiler cannot identify a prebuilt client.
    let builds = std::env::var_os("STUDIOFS_E2E_PERF_BUILDS")
        .and_then(|path| fs::read(path).ok())
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default();
    let runner = std::env::current_exe()
        .ok()
        .map(|path| identity(&path, &builds))
        .unwrap_or_default();
    let product = identity(&config.studiofs_bin, &builds);
    let complete = summary.bootstrap.is_some()
        && summary.final_validation_ms.is_some()
        && summary.clients == summary.final_validator.compared_clients.len()
        && !summary.operations.is_empty()
        && summary.operations.iter().all(|op| op.result == "accepted");
    let identified = !runner["declared_build"].is_null()
        && !product["declared_build"].is_null()
        && config.client_bin_overrides.is_empty();
    json!({
        "execution": if complete { "native" } else { "incomplete" },
        "qualification": if !passed { "failed" } else if complete && identified && summary.long_history.is_some() {
            "full_content_checked"
        } else { "inconclusive" },
        "os": std::env::consts::OS, "arch": std::env::consts::ARCH, "backend": config.meta_backend(),
        "runner": runner, "product": product,
        "workload_ms": summary.long_history.as_ref().and_then(|h| h.workload_ms)
            .or_else(|| summary.large_history.as_ref().map(|h| h.wall_duration_ms)),
        "final_validation_ms": summary.final_validation_ms,
        "extent": if summary.long_history.is_some() { "all_files_through_eof" } else { "marker_and_fixture_namespace_only" },
    })
}

#[test]
fn sfs1344_build_declarations_are_bound_to_bytes() {
    let temp = studiofs_test_support::workspace_target_tempdir("build-");
    let path = temp.path().join("product");
    fs::write(&path, b"fixture").unwrap();
    let builds = BTreeMap::from([(
        bytes_sha256(b"fixture"),
        Build {
            revision: "1".repeat(40),
            rustc: "rustc 1.95.0".into(),
            profile: "dev".into(),
        },
    )]);
    assert_eq!(identity(&path, &builds)["declared_build"]["profile"], "dev");
    fs::write(&path, b"other").unwrap();
    assert!(identity(&path, &builds)["declared_build"].is_null());
}
