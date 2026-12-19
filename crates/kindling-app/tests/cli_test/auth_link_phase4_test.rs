#![cfg(unix)]

use kindling_core::paths::{InstallMode, Paths};
use kindling_testkit::auth::{
    adopt_instance, check_callback, check_credentials, check_identity, check_logout, forward_serve,
    forward_stop, link_legacy, login_device, login_token, replace_instance, require_choice,
    require_login, seed_credentials, seed_instance, start_mock_campfire, start_mock_portal,
    temp_dir, unlink_machine,
};
use std::fs;
use std::sync::atomic::Ordering;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn device_login_logout() {
    let base = temp_dir("login-device");
    let xdg_config = base.join("config");
    let state_dir = base.join("state");
    fs::create_dir_all(&xdg_config).unwrap();
    fs::create_dir_all(&state_dir).unwrap();
    let (portal_url, portal_state, portal_handle) = start_mock_portal().await;
    let (campfire_url, campfire_auths, campfire_handle) = start_mock_campfire().await;
    login_device(&xdg_config, &portal_url, &campfire_url);
    assert!(
        portal_state.cli_device_polls.load(Ordering::SeqCst) >= 2,
        "expected at least 2 polls (authorization_pending -> approved)"
    );
    let creds_path = check_credentials(&xdg_config, &portal_url, &state_dir);

    // Campfire received Bearer kdu_...
    assert_eq!(
        campfire_auths.lock().unwrap().as_slice(),
        &["Bearer kdu_test_user_token_1234".to_string()]
    );
    check_identity(&xdg_config, &state_dir);
    check_logout(&xdg_config, &state_dir, &creds_path, &portal_state);
    portal_handle.abort();
    campfire_handle.abort();
    let _ = fs::remove_dir_all(&base);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn token_and_pkce() {
    let base = temp_dir("login-token-pkce");
    let xdg_config = base.join("config");
    fs::create_dir_all(&xdg_config).unwrap();
    let (portal_url, _portal_state, portal_handle) = start_mock_portal().await;
    login_token(&xdg_config, &portal_url);
    check_callback().await;
    portal_handle.abort();
    let _ = fs::remove_dir_all(&base);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unlink_keeps_weights() {
    let base = temp_dir("link-adopt");
    let xdg_config = base.join("config");
    let state_dir = base.join("state");
    fs::create_dir_all(&xdg_config).unwrap();
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    let (weight_file, cfg) = seed_instance(&paths);
    let (portal_url, portal_state, portal_handle) = start_mock_portal().await;
    seed_credentials(&xdg_config, &portal_url);
    require_choice(&xdg_config, &state_dir);
    adopt_instance(&xdg_config, &state_dir, &paths, &portal_state);
    unlink_machine(&state_dir, &paths, &weight_file);
    replace_instance(&xdg_config, &state_dir, &paths, &cfg);
    link_legacy(&xdg_config, &state_dir, &paths, &portal_url);
    portal_handle.abort();
    let _ = fs::remove_dir_all(&base);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn linked_serve_forwards() {
    let base = temp_dir("portal-forward");
    let xdg_config = base.join("config");
    let state_dir = base.join("state");
    fs::create_dir_all(&xdg_config).unwrap();
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    // Mark machine as Portal-linked.
    fs::write(paths.token_file(), "kdm_linked_secret_9876\n").unwrap();
    fs::write(paths.machine_id_file(), "mach_abc12345\n").unwrap();
    let (portal_url, portal_state, portal_handle) = start_mock_portal().await;
    require_login(&xdg_config, &state_dir);
    seed_credentials(&xdg_config, &portal_url);
    forward_serve(&xdg_config, &state_dir, &portal_state);
    forward_stop(&xdg_config, &state_dir, &portal_state);
    portal_handle.abort();
    let _ = fs::remove_dir_all(&base);
}
