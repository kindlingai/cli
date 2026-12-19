use http::StatusCode;
use kindling::auth_cli::{
    build_cli_http_client, generate_pkce_pair, pkce_s256_challenge, wait_for_pkce_callback,
};
use kindling::local_state::{LocalConfig, save_local_config};
use kindling::paths::Paths;
pub(crate) use kindling_testkit::auth::*;
use kindling_testkit::kindling_bin;
use serde_json::Value;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;
use tokio::net::TcpListener;
pub fn login_device(xdg_config: &Path, portal_url: &str, campfire_url: &str) {
    let login_out = auth_login(xdg_config, portal_url, campfire_url, &["--device"]);
    crate::assert_success(&login_out, "login --device");
}

pub fn check_credentials(xdg_config: &Path, portal_url: &str, state_dir: &Path) -> PathBuf {
    // Verify credentials.json exists at $XDG_CONFIG_HOME/kindling/credentials.json with mode 0600.
    let creds_path = xdg_config.join("kindling").join("credentials.json");
    assert!(creds_path.is_file(), "credentials.json should exist");
    let mode = fs::metadata(&creds_path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600, "credentials.json must have mode 0600");

    let creds_json: Value = serde_json::from_slice(&fs::read(&creds_path).unwrap()).unwrap();
    assert_eq!(creds_json["token"], "kdu_test_user_token_1234");
    assert_eq!(creds_json["email"], "alice@example.com");
    assert_eq!(creds_json["name"], "Alice Developer");
    assert_eq!(creds_json["portal_url"], portal_url);
    assert_eq!(creds_json["campfire_key"], "eq_test_contributor_key_5678");
    assert_eq!(creds_json["campfire_handle"], "alice-gpu");

    // `auth login` must leave the machine token untouched.
    assert!(!state_dir.join("token").exists());
    creds_path
}

pub fn check_identity(xdg_config: &Path, state_dir: &Path) {
    // `whoami --json` checks creds, /api/v1/me and link status.
    let whoami_out = auth_identity(xdg_config, state_dir);
    crate::assert_success(&whoami_out, "whoami");
    let whoami: Value = serde_json::from_slice(&whoami_out.stdout).unwrap();
    assert_eq!(whoami["logged_in"], true);
    assert_eq!(whoami["email"], "alice@example.com");
    assert_eq!(whoami["plan"], "pro");
    assert_eq!(whoami["campfire_handle"], "alice-gpu");
    assert_eq!(whoami["campfire_configured"], true);
    assert_eq!(whoami["token_valid"], true);
    assert_eq!(whoami["machine_linked"], false);
}

pub fn check_logout(
    xdg_config: &Path,
    state_dir: &Path,
    creds_path: &Path,
    portal_state: &MockPortalState,
) {
    // `kindling auth logout` revokes token remotely and deletes credentials.json.
    let logout_out = Command::new(kindling_bin())
        .args(["auth", "logout"])
        .env("XDG_CONFIG_HOME", xdg_config)
        .output()
        .expect("run kindling auth logout");
    crate::assert_success(&logout_out, "logout");
    assert!(!creds_path.exists(), "credentials.json must be deleted");
    assert_eq!(
        portal_state.logout_calls.lock().unwrap().as_slice(),
        &["Bearer kdu_test_user_token_1234".to_string()]
    );

    // `kindling auth whoami --json` after logout reports logged_in: false.
    let whoami_after = auth_identity(xdg_config, state_dir);
    assert!(whoami_after.status.success());
    let whoami_after_json: Value = serde_json::from_slice(&whoami_after.stdout).unwrap();
    assert_eq!(whoami_after_json["logged_in"], false);
}

pub fn login_token(xdg_config: &Path, portal_url: &str) {
    // Unreachable Campfire exchange is non-fatal for --token login.
    let args = ["--token", "kdu_ci_token_7777"];
    let out = auth_login(xdg_config, portal_url, "http://127.0.0.1:1", &args);
    crate::assert_success(&out, "login --token");
    let creds_path = xdg_config.join("kindling").join("credentials.json");
    let creds: Value = serde_json::from_slice(&fs::read(&creds_path).unwrap()).unwrap();
    assert_eq!(creds["token"], "kdu_ci_token_7777");
    assert_eq!(creds["email"], "alice@example.com");
    assert!(creds.get("campfire_key").is_none());
}

pub async fn check_callback() {
    // Direct PKCE loopback callback helper verification.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cb_port = listener.local_addr().unwrap().port();
    let (verifier, challenge) = generate_pkce_pair();
    assert_eq!(pkce_s256_challenge(&verifier), challenge);
    let expected_state = "state_test_abc123";

    let cb_url =
        format!("http://127.0.0.1:{cb_port}/callback?code=authcode_xyz&state={expected_state}");
    let sender = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let client = build_cli_http_client(&cb_url, Duration::from_secs(5)).unwrap();
        let resp = client.get(&cb_url).send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    });

    let code = wait_for_pkce_callback(listener, expected_state, Duration::from_secs(5))
        .await
        .expect("receive PKCE callback code");
    assert_eq!(code, "authcode_xyz");
    sender.await.unwrap();
}

pub fn require_choice(xdg_config: &Path, state_dir: &Path) {
    // Non-TTY `link` needs --adopt or --replace.
    let missing_flag = auth_link(xdg_config, state_dir, &[]);
    assert!(!missing_flag.status.success());
    let missing_err = String::from_utf8_lossy(&missing_flag.stderr);
    assert!(
        missing_err.contains("--adopt") && missing_err.contains("--replace"),
        "expected --adopt / --replace guidance, got: {missing_err}"
    );
}

pub fn adopt_instance(
    xdg_config: &Path,
    state_dir: &Path,
    paths: &Paths,
    portal_state: &MockPortalState,
) {
    // `--adopt` sends adopt_local, writes token, archives local.toml.
    let link_out = auth_link(
        xdg_config,
        state_dir,
        &["--adopt", "--name", "gpu-workstation"],
    );
    crate::assert_success(&link_out, "link --adopt");

    {
        let reqs = portal_state.link_requests.lock().unwrap();
        assert_eq!(reqs.len(), 1);
        assert_eq!(reqs[0].0, "Bearer kdu_test_user_token_1234");
        assert_eq!(reqs[0].1["name"], "gpu-workstation");
        assert!(reqs[0].1["inventory"]["hostname"].is_string());
        let adopted = reqs[0].1["adopt_local"]
            .as_array()
            .expect("adopt_local array");
        assert_eq!(adopted.len(), 1);
        assert_eq!(adopted[0]["instance_id"], "aaaa1111bbbb");
        assert_eq!(adopted[0]["model_name"], "alpha-local");
        assert_eq!(adopted[0]["catalog_id"], "alpha-1x-rtx5090");
        assert_eq!(adopted[0]["knobs"]["max_model_len"], 8192);
    }

    assert_eq!(
        fs::read_to_string(paths.token_file()).unwrap().trim(),
        "kdm_linked_secret_9876"
    );
    let token_mode = fs::metadata(paths.token_file())
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(token_mode, 0o600, "machine token must be mode 0600");
    assert_eq!(
        fs::read_to_string(paths.machine_id_file()).unwrap().trim(),
        "mach_abc12345"
    );
    assert!(
        !paths.local_state_file().exists(),
        "local.toml should be moved on --adopt"
    );
    assert!(
        paths.local_state_adopted_file().is_file(),
        "local.toml.adopted should exist after --adopt"
    );

    // `kindling auth whoami --json` reflects machine_linked: true and machine_id.
    let whoami_out = auth_identity(xdg_config, state_dir);
    let whoami: Value = serde_json::from_slice(&whoami_out.stdout).unwrap();
    assert_eq!(whoami["machine_linked"], true);
    assert_eq!(whoami["machine_id"], "mach_abc12345");
}

pub fn unlink_machine(state_dir: &Path, paths: &Paths, weight_file: &Path) {
    // `unlink` removes token and machine_id, keeps weights.
    let unlink_out = Command::new(kindling_bin())
        .args(["auth", "unlink", "--state-dir"])
        .arg(state_dir)
        .output()
        .unwrap();
    crate::assert_success(&unlink_out, "unlink");
    assert!(!paths.token_file().exists());
    assert!(!paths.machine_id_file().exists());
    assert!(weight_file.is_file(), "unlink must preserve cached weights");
}

pub fn replace_instance(xdg_config: &Path, state_dir: &Path, paths: &Paths, cfg: &LocalConfig) {
    // `kindling auth link --replace` clears local.toml instances after linking.
    save_local_config(paths, cfg).unwrap();
    let replace_out = auth_link(xdg_config, state_dir, &["--replace"]);
    crate::assert_success(&replace_out, "link --replace");
    let after_replace = kindling::local_state::load_local_config(paths)
        .unwrap()
        .unwrap();
    assert!(
        after_replace.instances.is_empty(),
        "local.toml instances should be cleared on --replace"
    );
}

pub fn link_legacy(xdg_config: &Path, state_dir: &Path, paths: &Paths, portal_url: &str) {
    // Legacy device-link flow via `--code` works when unlinked.
    let _ = fs::remove_file(paths.token_file());
    let _ = fs::remove_file(paths.machine_id_file());
    let legacy_out = auth_link(xdg_config, state_dir, &["--code", "--portal", portal_url]);
    crate::assert_success(&legacy_out, "legacy link --code");
    assert_eq!(
        fs::read_to_string(paths.token_file()).unwrap().trim(),
        "kdm_legacy_token_1111"
    );
    assert_eq!(
        fs::read_to_string(paths.machine_id_file()).unwrap().trim(),
        "mach_legacy99"
    );
}

pub fn require_login(xdg_config: &Path, state_dir: &Path) {
    // Without credentials, `serve -d`/`stop` suggest login.
    let serve = ["serve", "qwen3-8b", "-d", "--state-dir"];
    let stop = ["stop", "qwen3-8b", "--state-dir"];
    for args in [&serve[..], &stop[..]] {
        let output = auth_command(xdg_config, state_dir, args).output().unwrap();
        assert!(!output.status.success());
        let err = String::from_utf8_lossy(&output.stderr);
        assert!(
            err.contains("kindling auth login") && err.contains("Portal"),
            "{args:?}: {err}"
        );
    }
}

pub fn forward_serve(xdg_config: &Path, state_dir: &Path, portal_state: &MockPortalState) {
    let fwd_serve = auth_command(
        xdg_config,
        state_dir,
        &[
            "serve",
            "qwen3-8b",
            "-d",
            "--max-model-len",
            "8192",
            "--profile",
            "small",
            "--default-reasoning-effort",
            "high",
            "--state-dir",
        ],
    )
    .output()
    .unwrap();
    crate::assert_success(&fwd_serve, "forwarded serve -d");
    let serve_stdout = String::from_utf8_lossy(&fwd_serve.stdout);
    assert!(
        serve_stdout.contains("inst_portal01"),
        "expected created instance id in output, got: {serve_stdout}"
    );

    {
        let cat_auths = portal_state.catalog_auths.lock().unwrap();
        assert_eq!(cat_auths.as_slice(), &["Bearer kdu_test_user_token_1234"]);

        let created = portal_state.create_instance_calls.lock().unwrap();
        assert_eq!(created.len(), 1);
        assert_eq!(created[0].0, "Bearer kdu_test_user_token_1234");
        assert_eq!(created[0].1["catalog_id"], "qwen3-8b-rtx5090-exlr8");
        assert_eq!(created[0].1["knobs"]["max_model_len"], 8192);
        assert_eq!(created[0].1["knobs"]["default_reasoning_effort"], "high");
        assert_eq!(created[0].1["profile"], "small");
        assert!(created[0].1["knobs"].get("profile").is_none());
    }
}

pub fn forward_stop(xdg_config: &Path, state_dir: &Path, portal_state: &MockPortalState) {
    // `stop` resolves via Portal and PATCHes desired=stopped.
    let fwd_stop = auth_command(xdg_config, state_dir, &["stop", "qwen3-8b", "--state-dir"])
        .output()
        .unwrap();
    crate::assert_success(&fwd_stop, "forwarded stop");
    {
        let patches = portal_state.patch_instance_calls.lock().unwrap();
        assert_eq!(patches.len(), 1);
        assert_eq!(patches[0].0, "Bearer kdu_test_user_token_1234");
        assert_eq!(patches[0].1, "inst_portal01");
        assert_eq!(patches[0].2["desired"], "stopped");
    }
}
