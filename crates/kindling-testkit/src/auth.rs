use bytes::Bytes;
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use kindling::local_state::{LocalConfig, LocalInstance, save_local_config};
use kindling::paths::Paths;
use kindling::proto::InstanceKnobs;
use serde_json::{Value, json};
use std::convert::Infallible;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
static COUNTER: AtomicUsize = AtomicUsize::new(0);

pub fn temp_dir(label: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("kd-p4-{label}-{}-{n}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

pub fn sample_recipe(name: &str) -> String {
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
pub struct MockPortalState {
    pub cli_device_polls: AtomicUsize,
    pub legacy_device_polls: AtomicUsize,
    pub logout_calls: Mutex<Vec<String>>,
    pub link_requests: Mutex<Vec<(String, Value)>>,
    pub catalog_auths: Mutex<Vec<String>>,
    pub create_instance_calls: Mutex<Vec<(String, Value)>>,
    pub patch_instance_calls: Mutex<Vec<(String, String, Value)>>,
    pub pkce_exchanges: Mutex<Vec<Value>>,
}

pub async fn start_mock_portal() -> (String, Arc<MockPortalState>, tokio::task::JoinHandle<()>) {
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

pub async fn start_mock_campfire() -> (String, Arc<Mutex<Vec<String>>>, tokio::task::JoinHandle<()>)
{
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

pub fn seed_instance(paths: &Paths) -> (PathBuf, LocalConfig) {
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
        recipe_json: None,
        workload: "llm".to_string(),
        profile: None,
        budget_bytes: 0,
        memory_limit_bytes: None,
        disk_bytes: 0,
        gated: false,
        min_tesserax: None,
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

pub fn seed_credentials(xdg_config: &Path, portal_url: &str) {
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

use crate::kindling_bin;
use std::process::{Command, Output, Stdio};

pub fn auth_command(config: &Path, state: &Path, args: &[&str]) -> Command {
    let mut cmd = Command::new(kindling_bin());
    cmd.args(args).arg(state).env("XDG_CONFIG_HOME", config);
    cmd
}

pub fn auth_link(config: &Path, state: &Path, flags: &[&str]) -> Output {
    let mut cmd = Command::new(kindling_bin());
    cmd.args(["auth", "link"])
        .args(flags)
        .arg("--state-dir")
        .arg(state)
        .env("XDG_CONFIG_HOME", config)
        .stdin(Stdio::null())
        .output()
        .unwrap()
}

pub fn auth_login(config: &Path, portal: &str, campfire: &str, args: &[&str]) -> Output {
    Command::new(kindling_bin())
        .args(["auth", "login"])
        .args(args)
        .args(["--portal", portal])
        .env("XDG_CONFIG_HOME", config)
        .env("KINDLING_CAMPFIRE_URL", campfire)
        .stdin(Stdio::null())
        .output()
        .unwrap()
}

pub fn auth_identity(config: &Path, state: &Path) -> Output {
    auth_command(config, state, &["auth", "whoami", "--json", "--state-dir"])
        .output()
        .unwrap()
}
