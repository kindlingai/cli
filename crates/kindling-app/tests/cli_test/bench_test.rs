#![cfg(unix)]

use kindling_components::components::{
    COMPONENT_REALMARK, read_component_current_version, verify_components,
};
use kindling_core::paths::{InstallMode, Paths};
use kindling_testkit::bench::{
    bench_endpoint, bench_partial, bench_recipe, check_artifacts, check_environment, check_probe,
    check_summary, check_target, check_termination, endpoint_report, install_realmark,
    serve_endpoint, serve_release, write_mock_realmark,
};
use kindling_testkit::temp_state_dir;
use serde_json::Value;
use std::fs;
use std::os::unix::fs::PermissionsExt;

#[tokio::test]
async fn installs_signed_realmark() {
    let root = temp_state_dir("signed-realmark");
    let paths = Paths::with_root(root.join("state"), InstallMode::User);
    paths.ensure_layout().unwrap();
    let (pubkey, base_url, server) = serve_release().await;
    let installed_path = install_realmark(&base_url, &paths, &pubkey).await;
    assert!(installed_path.is_file());
    assert_eq!(installed_path.file_name().unwrap(), "ripal.py");
    assert_eq!(
        fs::metadata(&installed_path).unwrap().permissions().mode() & 0o777,
        0o755
    );
    assert_eq!(
        read_component_current_version(&paths, COMPONENT_REALMARK).as_deref(),
        Some("v19")
    );
    let checks = verify_components(&paths, &pubkey);
    assert_eq!(checks.len(), 1);
    assert!(checks[0].ok, "verify failed: {:?}", checks[0]);
    server.abort();
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn recipe_mode_artifacts() {
    let root = temp_state_dir("recipe-mode");
    let (parsed, recipe_toml) = bench_recipe(&root);
    assert_eq!(parsed["schema"], "kindling-bench-v1");
    assert_eq!(parsed["status"], "ok");
    assert!(parsed["started_at"].as_str().unwrap().ends_with('Z'));
    assert!(parsed["duration_s"].as_f64().unwrap() >= 0.0);
    check_environment(&parsed);
    check_target(&parsed, &recipe_toml);
    check_summary(&parsed);
    check_artifacts(&root, &parsed);
    check_termination(&root);
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn endpoint_mode_works() {
    let root = temp_state_dir("endpoint-mode");
    let state_dir = root.join("state");
    let mock_realmark = write_mock_realmark(&root);
    let (endpoint_url, srv) = serve_endpoint().await;
    let output = bench_endpoint(&state_dir, &mock_realmark, &endpoint_url).await;
    srv.abort();
    let parsed = endpoint_report(output);
    assert_eq!(parsed["schema"], "kindling-bench-v1");
    assert_eq!(parsed["status"], "ok");
    assert_eq!(parsed["target"]["mode"], "endpoint");
    assert!(parsed["target"]["recipe"].is_null());
    assert!(parsed["target"]["recipe_sha256"].is_null());
    assert_eq!(parsed["target"]["model"], "remote-model");
    assert_eq!(parsed["target"]["base_url"], endpoint_url);
    check_probe(&parsed);
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn partial_still_reports() {
    let root = temp_state_dir("partial-fail");
    let (parsed, out_path) = bench_partial(&root);
    assert_eq!(parsed["schema"], "kindling-bench-v1");
    assert_eq!(parsed["status"], "partial");
    assert_eq!(parsed["realmark"]["status"], "partial");
    assert!(
        parsed["error"]
            .as_str()
            .unwrap_or("")
            .contains("server returned 429 overload"),
        "expected error message in envelope, got: {parsed}"
    );
    let file_json: Value =
        serde_json::from_str(&fs::read_to_string(&out_path).unwrap()).expect("valid --out JSON");
    assert_eq!(file_json, parsed);
    check_termination(&root);
    let _ = fs::remove_dir_all(&root);
}
