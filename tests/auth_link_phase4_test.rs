#![cfg(unix)]

use bytes::Bytes;
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use kindling::auth_cli::{
    build_cli_http_client, generate_pkce_pair, pkce_s256_challenge, wait_for_pkce_callback,
};
use kindling::local_state::{LocalConfig, LocalInstance, save_local_config};
use kindling::paths::{InstallMode, Paths};
use kindling::proto::InstanceKnobs;
use serde_json::{Value, json};
use std::convert::Infallible;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;

static COUNTER: AtomicUsize = AtomicUsize::new(0);

fn temp_dir(label: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("kd-p4-{label}-{}-{n}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

fn kindling_bin() -> &'static str {
    env!("CARGO_BIN_EXE_kindling")
}

fn sample_recipe(name: &str) -> String {
    format!(
        r#"name = "{name}"

[weights]
hf = "kindlingai/{name}@0123456789abcdef0123456789abcdef01234567"

[serve]
task = "generate"
served_model_name = "{name}"
max_model_len = 8192
slots = 2
"#
    )
}

#[derive(Default)]
struct MockPortalState {
    cli_device_polls: AtomicUsize,
    legacy_device_polls: AtomicUsize,
    logout_calls: Mutex<Vec<String>>,
    link_requests: Mutex<Vec<(String, Value)>>,
    catalog_auths: Mutex<Vec<String>>,
    create_instance_calls: Mutex<Vec<(String, Value)>>,
    patch_instance_calls: Mutex<Vec<(String, String, Value)>>,
    pkce_exchanges: Mutex<Vec<Value>>,
}

async fn start_mock_portal() -> (String, Arc<MockPortalState>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let base_url = format!("http://127.0.0.1:{port}");
    let state = Arc::new(MockPortalState::default());
    let state_clone = Arc::clone(&state);
    let base_for_srv = base_url.clone();

    let handle = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let st = Arc::clone(&state_clone);
            let base = base_for_srv.clone();
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let st = Arc::clone(&st);
                    let base = base.clone();
                    async move {
                        let method = req.method().clone();
                        let path = req.uri().path().to_string();
                        let auth_hdr = req
                            .headers()
                            .get(http::header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        let body_bytes = req
                            .into_body()
                            .collect()
                            .await
                            .map(|b| b.to_bytes())
                            .unwrap_or_default();
                        let body_json: Value =
                            serde_json::from_slice(&body_bytes).unwrap_or(Value::Null);

                        let (status, payload) = match (method, path.as_str()) {
                            (Method::POST, "/api/v1/cli/device/code") => (
                                StatusCode::OK,
                                json!({
                                    "device_code": "dev_cli_code_001",
                                    "user_code": "KNDL-4242",
                                    "verification_uri": format!("{base}/cli/device"),
                                    "verification_uri_complete": format!("{base}/cli/device?code=KNDL-4242"),
                                    "expires_in": 300,
                                    "interval": 0
                                }),
                            ),
                            (Method::POST, "/api/v1/cli/device/token") => {
                                let n = st.cli_device_polls.fetch_add(1, Ordering::SeqCst);
                                if n == 0 {
                                    (
                                        StatusCode::BAD_REQUEST,
                                        json!({ "error": "authorization_pending" }),
                                    )
                                } else {
                                    (
                                        StatusCode::OK,
                                        json!({
                                            "token": "kdu_test_user_token_1234",
                                            "user": {
                                                "email": "alice@example.com",
                                                "name": "Alice Developer"
                                            }
                                        }),
                                    )
                                }
                            }
                            (Method::POST, "/api/v1/cli/pkce/exchange") => {
                                st.pkce_exchanges.lock().unwrap().push(body_json);
                                (
                                    StatusCode::OK,
                                    json!({
                                        "token": "kdu_pkce_user_token_9999",
                                        "user": {
                                            "email": "pkce@example.com",
                                            "name": "PKCE User"
                                        }
                                    }),
                                )
                            }
                            (Method::GET, "/api/v1/me") => {
                                if auth_hdr == "Bearer kdu_test_user_token_1234"
                                    || auth_hdr == "Bearer kdu_ci_token_7777"
                                {
                                    (
                                        StatusCode::OK,
                                        json!({
                                            "user": {
                                                "id": 7,
                                                "email": "alice@example.com",
                                                "name": "Alice Developer"
                                            },
                                            "account": {
                                                "id": 42,
                                                "plan": "pro"
                                            }
                                        }),
                                    )
                                } else {
                                    (StatusCode::UNAUTHORIZED, json!({ "error": "unauthorized" }))
                                }
                            }
                            (Method::POST, "/api/v1/cli/logout") => {
                                st.logout_calls.lock().unwrap().push(auth_hdr);
                                (StatusCode::OK, json!({ "ok": true }))
                            }
                            (Method::POST, "/api/v1/machines/link") => {
                                if auth_hdr != "Bearer kdu_test_user_token_1234" {
                                    (StatusCode::UNAUTHORIZED, json!({ "error": "unauthorized" }))
                                } else {
                                    let adopted = body_json
                                        .get("adopt_local")
                                        .and_then(|v| v.as_array())
                                        .map(|a| a.len())
                                        .unwrap_or(0);
                                    st.link_requests
                                        .lock()
                                        .unwrap()
                                        .push((auth_hdr, body_json.clone()));
                                    (
                                        StatusCode::CREATED,
                                        json!({
                                            "machine_id": "mach_abc12345",
                                            "token": "kdm_linked_secret_9876",
                                            "adopted": adopted
                                        }),
                                    )
                                }
                            }
                            (Method::POST, "/api/v1/device/code") => (
                                StatusCode::OK,
                                json!({
                                    "device_code": "legacy_dev_001",
                                    "user_code": "BCDF-GHJK",
                                    "verification_uri": format!("{base}/link"),
                                    "verification_uri_complete": format!("{base}/link?code=BCDF-GHJK"),
                                    "expires_in": 300,
                                    "interval": 1
                                }),
                            ),
                            (Method::POST, "/api/v1/device/token") => {
                                let n = st.legacy_device_polls.fetch_add(1, Ordering::SeqCst);
                                if n == 0 {
                                    (
                                        StatusCode::BAD_REQUEST,
                                        json!({ "error": "authorization_pending" }),
                                    )
                                } else {
                                    (
                                        StatusCode::OK,
                                        json!({
                                            "machine_id": "mach_legacy99",
                                            "machine_token": "kdm_legacy_token_1111"
                                        }),
                                    )
                                }
                            }
                            (Method::GET, "/api/v1/machines/mach_abc12345/catalog") => {
                                if auth_hdr != "Bearer kdu_test_user_token_1234" {
                                    (StatusCode::UNAUTHORIZED, json!({ "error": "unauthorized" }))
                                } else {
                                    st.catalog_auths.lock().unwrap().push(auth_hdr);
                                    (
                                        StatusCode::OK,
                                        json!({
                                            "models": [
                                                {
                                                    "id": "qwen3-8b",
                                                    "title": "Qwen3 8B",
                                                    "recommended_variant_id": "qwen3-8b-rtx5090-exlr8",
                                                    "variants": [
                                                        {
                                                            "id": "qwen3-8b-rtx5090-exlr8",
                                                            "default_model_name": "qwen3-8b",
                                                            "fits": true
                                                        }
                                                    ]
                                                }
                                            ],
                                            "items": []
                                        }),
                                    )
                                }
                            }
                            (Method::POST, "/api/v1/machines/mach_abc12345/instances") => {
                                if auth_hdr != "Bearer kdu_test_user_token_1234" {
                                    (StatusCode::UNAUTHORIZED, json!({ "error": "unauthorized" }))
                                } else {
                                    st.create_instance_calls
                                        .lock()
                                        .unwrap()
                                        .push((auth_hdr, body_json.clone()));
                                    (
                                        StatusCode::CREATED,
                                        json!({
                                            "instance": {
                                                "id": "inst_portal01",
                                                "catalog_id": body_json["catalog_id"],
                                                "state": "pending",
                                                "knobs": {
                                                    "served_model_name": "qwen3-8b"
                                                }
                                            }
                                        }),
                                    )
                                }
                            }
                            (Method::GET, "/api/v1/machines/mach_abc12345") => {
                                if auth_hdr != "Bearer kdu_test_user_token_1234" {
                                    (StatusCode::UNAUTHORIZED, json!({ "error": "unauthorized" }))
                                } else {
                                    (
                                        StatusCode::OK,
                                        json!({
                                            "machine": {
                                                "id": "mach_abc12345",
                                                "instances": [
                                                    {
                                                        "id": "inst_portal01",
                                                        "catalog_id": "qwen3-8b-rtx5090-exlr8",
                                                        "desired": "running",
                                                        "state": "running",
                                                        "knobs": {
                                                            "served_model_name": "qwen3-8b"
                                                        }
                                                    }
                                                ]
                                            }
                                        }),
                                    )
                                }
                            }
                            (Method::PATCH, p) if p.starts_with("/api/v1/instances/") => {
                                if auth_hdr != "Bearer kdu_test_user_token_1234" {
                                    (StatusCode::UNAUTHORIZED, json!({ "error": "unauthorized" }))
                                } else {
                                    let inst_id =
                                        p.trim_start_matches("/api/v1/instances/").to_string();
                                    st.patch_instance_calls.lock().unwrap().push((
                                        auth_hdr,
                                        inst_id.clone(),
                                        body_json.clone(),
                                    ));
                                    (
                                        StatusCode::OK,
                                        json!({
                                            "instance": {
                                                "id": inst_id,
                                                "desired": body_json["desired"]
                                            }
                                        }),
                                    )
                                }
                            }
                            _ => (StatusCode::NOT_FOUND, json!({ "error": "not_found" })),
                        };

                        let resp = Response::builder()
                            .status(status)
                            .header("Content-Type", "application/json")
                            .body(Full::new(Bytes::from(payload.to_string())))
                            .unwrap();
                        Ok::<_, Infallible>(resp)
                    }
                });
                let _ = auto::Builder::new(TokioExecutor::new())
                    .serve_connection(io, svc)
                    .await;
            });
        }
    });

    (base_url, state, handle)
}

async fn start_mock_campfire() -> (String, Arc<Mutex<Vec<String>>>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let base_url = format!("http://127.0.0.1:{port}");
    let auths = Arc::new(Mutex::new(Vec::new()));
    let auths_clone = Arc::clone(&auths);

    let handle = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let auths = Arc::clone(&auths_clone);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let auths = Arc::clone(&auths);
                    async move {
                        let method = req.method().clone();
                        let path = req.uri().path().to_string();
                        let auth_hdr = req
                            .headers()
                            .get(http::header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        let _ = req.into_body().collect().await;

                        let (status, payload) = if method == Method::POST && path == "/api/cli/key"
                        {
                            auths.lock().unwrap().push(auth_hdr.clone());
                            if auth_hdr.starts_with("Bearer kdu_") {
                                (
                                    StatusCode::OK,
                                    json!({
                                        "key": "eq_test_contributor_key_5678",
                                        "prefix": "eq_test_co",
                                        "handle": "alice-gpu"
                                    }),
                                )
                            } else {
                                (StatusCode::UNAUTHORIZED, json!({ "error": "unauthorized" }))
                            }
                        } else {
                            (StatusCode::NOT_FOUND, json!({ "error": "not_found" }))
                        };

                        let resp = Response::builder()
                            .status(status)
                            .header("Content-Type", "application/json")
                            .body(Full::new(Bytes::from(payload.to_string())))
                            .unwrap();
                        Ok::<_, Infallible>(resp)
                    }
                });
                let _ = auto::Builder::new(TokioExecutor::new())
                    .serve_connection(io, svc)
                    .await;
            });
        }
    });

    (base_url, auths, handle)
}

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

fn login_device(xdg_config: &Path, portal_url: &str, campfire_url: &str) {
    let login_out = Command::new(kindling_bin())
        .args(["auth", "login", "--device", "--portal", portal_url])
        .env("XDG_CONFIG_HOME", xdg_config)
        .env("KINDLING_CAMPFIRE_URL", campfire_url)
        .stdin(Stdio::null())
        .output()
        .expect("run kindling auth login --device");
    assert!(
        login_out.status.success(),
        "login --device failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&login_out.stdout),
        String::from_utf8_lossy(&login_out.stderr)
    );
}

fn check_credentials(xdg_config: &Path, portal_url: &str, state_dir: &Path) -> PathBuf {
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

fn check_identity(xdg_config: &Path, state_dir: &Path) {
    // `whoami --json` checks creds, /api/v1/me and link status.
    let whoami_out = auth_command(
        xdg_config,
        state_dir,
        &["auth", "whoami", "--json", "--state-dir"],
    )
    .output()
    .expect("run kindling auth whoami --json");
    assert!(
        whoami_out.status.success(),
        "whoami failed: {}",
        String::from_utf8_lossy(&whoami_out.stderr)
    );
    let whoami: Value = serde_json::from_slice(&whoami_out.stdout).unwrap();
    assert_eq!(whoami["logged_in"], true);
    assert_eq!(whoami["email"], "alice@example.com");
    assert_eq!(whoami["plan"], "pro");
    assert_eq!(whoami["campfire_handle"], "alice-gpu");
    assert_eq!(whoami["campfire_configured"], true);
    assert_eq!(whoami["token_valid"], true);
    assert_eq!(whoami["machine_linked"], false);
}

fn check_logout(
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
    assert!(
        logout_out.status.success(),
        "logout failed: {}",
        String::from_utf8_lossy(&logout_out.stderr)
    );
    assert!(!creds_path.exists(), "credentials.json must be deleted");
    assert_eq!(
        portal_state.logout_calls.lock().unwrap().as_slice(),
        &["Bearer kdu_test_user_token_1234".to_string()]
    );

    // `kindling auth whoami --json` after logout reports logged_in: false.
    let whoami_after = auth_command(
        xdg_config,
        state_dir,
        &["auth", "whoami", "--json", "--state-dir"],
    )
    .output()
    .unwrap();
    assert!(whoami_after.status.success());
    let whoami_after_json: Value = serde_json::from_slice(&whoami_after.stdout).unwrap();
    assert_eq!(whoami_after_json["logged_in"], false);
}

fn login_token(xdg_config: &Path, portal_url: &str) {
    // Unreachable Campfire exchange is non-fatal for --token login.
    let out = Command::new(kindling_bin())
        .args([
            "auth",
            "login",
            "--token",
            "kdu_ci_token_7777",
            "--portal",
            portal_url,
        ])
        .env("XDG_CONFIG_HOME", xdg_config)
        .env("KINDLING_CAMPFIRE_URL", "http://127.0.0.1:1")
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "login --token failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let creds_path = xdg_config.join("kindling").join("credentials.json");
    let creds: Value = serde_json::from_slice(&fs::read(&creds_path).unwrap()).unwrap();
    assert_eq!(creds["token"], "kdu_ci_token_7777");
    assert_eq!(creds["email"], "alice@example.com");
    assert!(creds.get("campfire_key").is_none());
}

async fn check_callback() {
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

fn seed_instance(paths: &Paths) -> (PathBuf, LocalConfig) {
    // Seed cached weights to verify unlink keeps them.
    let weight_file = paths.weights_dir().join("demo.bin");
    fs::create_dir_all(weight_file.parent().unwrap()).unwrap();
    fs::write(&weight_file, b"cached-weight-bytes").unwrap();

    // Seed local.toml with an active local instance.
    let mut cfg = LocalConfig::default();
    cfg.upsert_instance(LocalInstance {
        id: "aaaa1111bbbb".to_string(),
        model_name: "alpha-local".to_string(),
        recipe_source: Some("alpha-1x-rtx5090".to_string()),
        recipe_toml: sample_recipe("alpha-local"),
        workload: "llm".to_string(),
        profile: None,
        budget_bytes: 0,
        disk_bytes: 0,
        gated: false,
        start_seq: 1,
        knobs: InstanceKnobs {
            max_model_len: Some(8192),
            slots: Some(2),
            served_model_name: Some("alpha-local".to_string()),
            kv_cache_tokens: None,
            default_reasoning_effort: None,
        },
    });
    save_local_config(paths, &cfg).unwrap();

    (weight_file, cfg)
}

fn seed_credentials(xdg_config: &Path, portal_url: &str) {
    // Seed user credentials.json (logged in with kdu_*).
    let creds_dir = xdg_config.join("kindling");
    fs::create_dir_all(&creds_dir).unwrap();
    fs::write(
        creds_dir.join("credentials.json"),
        serde_json::to_vec_pretty(&json!({
            "token": "kdu_test_user_token_1234",
            "email": "alice@example.com",
            "portal_url": portal_url,
        }))
        .unwrap(),
    )
    .unwrap();
}

fn require_choice(xdg_config: &Path, state_dir: &Path) {
    // Non-TTY `link` needs --adopt or --replace.
    let missing_flag = auth_command(xdg_config, state_dir, &["auth", "link", "--state-dir"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(!missing_flag.status.success());
    let missing_err = String::from_utf8_lossy(&missing_flag.stderr);
    assert!(
        missing_err.contains("--adopt") && missing_err.contains("--replace"),
        "expected --adopt / --replace guidance, got: {missing_err}"
    );
}

fn adopt_instance(
    xdg_config: &Path,
    state_dir: &Path,
    paths: &Paths,
    portal_state: &MockPortalState,
) {
    // `--adopt` sends adopt_local, writes token, archives local.toml.
    let link_out = auth_command(
        xdg_config,
        state_dir,
        &[
            "auth",
            "link",
            "--adopt",
            "--name",
            "gpu-workstation",
            "--state-dir",
        ],
    )
    .stdin(Stdio::null())
    .output()
    .unwrap();
    assert!(
        link_out.status.success(),
        "link --adopt failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&link_out.stdout),
        String::from_utf8_lossy(&link_out.stderr)
    );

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
    let whoami_out = auth_command(
        xdg_config,
        state_dir,
        &["auth", "whoami", "--json", "--state-dir"],
    )
    .output()
    .unwrap();
    let whoami: Value = serde_json::from_slice(&whoami_out.stdout).unwrap();
    assert_eq!(whoami["machine_linked"], true);
    assert_eq!(whoami["machine_id"], "mach_abc12345");
}

fn unlink_machine(state_dir: &Path, paths: &Paths, weight_file: &Path) {
    // `unlink` removes token and machine_id, keeps weights.
    let unlink_out = Command::new(kindling_bin())
        .args(["auth", "unlink", "--state-dir"])
        .arg(state_dir)
        .output()
        .unwrap();
    assert!(
        unlink_out.status.success(),
        "unlink failed: {}",
        String::from_utf8_lossy(&unlink_out.stderr)
    );
    assert!(!paths.token_file().exists());
    assert!(!paths.machine_id_file().exists());
    assert!(
        weight_file.is_file(),
        "cached weights must not be deleted by unlink"
    );
}

fn replace_instance(xdg_config: &Path, state_dir: &Path, paths: &Paths, cfg: &LocalConfig) {
    // `kindling auth link --replace` clears local.toml instances after linking.
    save_local_config(paths, cfg).unwrap();
    let replace_out = auth_command(
        xdg_config,
        state_dir,
        &["auth", "link", "--replace", "--state-dir"],
    )
    .stdin(Stdio::null())
    .output()
    .unwrap();
    assert!(
        replace_out.status.success(),
        "link --replace failed: {}",
        String::from_utf8_lossy(&replace_out.stderr)
    );
    let after_replace = kindling::local_state::load_local_config(paths)
        .unwrap()
        .unwrap();
    assert!(
        after_replace.instances.is_empty(),
        "local.toml instances should be cleared on --replace"
    );
}

fn link_legacy(xdg_config: &Path, state_dir: &Path, paths: &Paths, portal_url: &str) {
    // Legacy device-link flow via `--code` works when unlinked.
    let _ = fs::remove_file(paths.token_file());
    let _ = fs::remove_file(paths.machine_id_file());
    let legacy_out = auth_command(
        xdg_config,
        state_dir,
        &[
            "auth",
            "link",
            "--code",
            "--portal",
            portal_url,
            "--state-dir",
        ],
    )
    .stdin(Stdio::null())
    .output()
    .unwrap();
    assert!(
        legacy_out.status.success(),
        "legacy link --code failed: {}",
        String::from_utf8_lossy(&legacy_out.stderr)
    );
    assert_eq!(
        fs::read_to_string(paths.token_file()).unwrap().trim(),
        "kdm_legacy_token_1111"
    );
    assert_eq!(
        fs::read_to_string(paths.machine_id_file()).unwrap().trim(),
        "mach_legacy99"
    );
}

fn require_login(xdg_config: &Path, state_dir: &Path) {
    // Without credentials, `serve -d`/`stop` suggest login.
    let unauth_serve = auth_command(
        xdg_config,
        state_dir,
        &["serve", "qwen3-8b", "-d", "--state-dir"],
    )
    .output()
    .unwrap();
    assert!(!unauth_serve.status.success());
    let serve_err = String::from_utf8_lossy(&unauth_serve.stderr);
    assert!(
        serve_err.contains("kindling auth login") && serve_err.contains("Portal"),
        "expected login + Portal guidance for serve -d, got: {serve_err}"
    );

    let unauth_stop = auth_command(xdg_config, state_dir, &["stop", "qwen3-8b", "--state-dir"])
        .output()
        .unwrap();
    assert!(!unauth_stop.status.success());
    let stop_err = String::from_utf8_lossy(&unauth_stop.stderr);
    assert!(
        stop_err.contains("kindling auth login") && stop_err.contains("Portal"),
        "expected login + Portal guidance for stop, got: {stop_err}"
    );
}

fn forward_serve(xdg_config: &Path, state_dir: &Path, portal_state: &MockPortalState) {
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
    assert!(
        fwd_serve.status.success(),
        "forwarded serve -d failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&fwd_serve.stdout),
        String::from_utf8_lossy(&fwd_serve.stderr)
    );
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

fn forward_stop(xdg_config: &Path, state_dir: &Path, portal_state: &MockPortalState) {
    // `stop` resolves via Portal and PATCHes desired=stopped.
    let fwd_stop = auth_command(xdg_config, state_dir, &["stop", "qwen3-8b", "--state-dir"])
        .output()
        .unwrap();
    assert!(
        fwd_stop.status.success(),
        "forwarded stop failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&fwd_stop.stdout),
        String::from_utf8_lossy(&fwd_stop.stderr)
    );
    {
        let patches = portal_state.patch_instance_calls.lock().unwrap();
        assert_eq!(patches.len(), 1);
        assert_eq!(patches[0].0, "Bearer kdu_test_user_token_1234");
        assert_eq!(patches[0].1, "inst_portal01");
        assert_eq!(patches[0].2["desired"], "stopped");
    }
}

fn auth_command(config: &Path, state: &Path, args: &[&str]) -> Command {
    let mut cmd = Command::new(kindling_bin());
    cmd.args(args).arg(state).env("XDG_CONFIG_HOME", config);
    cmd
}
