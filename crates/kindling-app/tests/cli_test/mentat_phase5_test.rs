#![cfg(unix)]

use kindling::PROTOCOL_VERSION;
use kindling_runtime::guard::tesserax_supports_mentat;
use kindling_testkit::find_test_binary;
use kindling_testkit::mentat::{
    attach_managers, check_disable, check_discovery_args, check_fallback, check_legacy,
    check_mesh_off, check_native, check_redaction, check_revoke, check_ring, check_secrets,
    init_mesh, mesh_cluster, pick_two_distinct_ports, reject_binds, start_mentat, start_mesh,
    start_mesh_loader, start_static, stop_mesh, switch_discovery, temp_paths, test_manager,
};
use kindling_testkit::pick_free_port;
use std::fs;

#[tokio::test]
async fn manager_secret_lifecycle() {
    let (root, paths) = temp_paths("mgr-sec");
    let (mgr, base_spec) = test_manager(&paths);
    reject_binds(&mgr, &paths, &base_spec).await;
    let (valid_spec, ctrl_port, http_port) = start_mentat(&mgr).await;
    let secret_path = check_secrets(&paths, &mgr, ctrl_port, http_port).await;
    check_disable(&mgr, &secret_path).await;
    check_revoke(&mgr, &secret_path, valid_spec).await;
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn loader_discovery_argv() {
    check_discovery_args();

    // Live LoaderManager + MentatManager switch test.
    let (root, paths) = temp_paths("loader-switch");
    let (mentat, loader) = attach_managers(&paths).await;
    let loader_spec = start_static(&paths, &loader).await;
    switch_discovery(&paths, &mentat, &loader, loader_spec).await;
    loader.stop().await;
    mentat.stop().await;
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn mesh_subcommands() {
    let (root, paths) = temp_paths("cli-mesh");
    let fake_mentatd = find_test_binary("fake_mentatd");
    let fake_loader = find_test_binary("fake_model_loader");
    let (ctrl_port, http_port) = pick_two_distinct_ports();
    let loader_port = pick_free_port();
    init_mesh(&root, &paths, ctrl_port, http_port);
    check_mesh_off(&root);
    start_mesh(&root, &fake_mentatd);
    start_mesh_loader(&root, &fake_loader, loader_port, http_port);
    stop_mesh(&root);
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn gates_mentat_flags() {
    assert!(!tesserax_supports_mentat("0.6.11"));
    assert!(tesserax_supports_mentat("0.6.12"));
    assert!(tesserax_supports_mentat("v0.6.12"));
    assert!(tesserax_supports_mentat("0.7.0"));
    assert!(!tesserax_supports_mentat("not-a-version"));
    let cluster = mesh_cluster();
    check_native(&cluster);
    check_fallback(&cluster);
    check_ring();
}

#[test]
fn proto_stays_compatible() {
    assert_eq!(PROTOCOL_VERSION, "1");
    check_legacy();
    check_redaction();
}
