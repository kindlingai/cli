use crate::{DaemonProc, PortalSync, fake_tesserax_bin, pick_free_port, temp_state_dir};
use bytes::Bytes;
use http::header::{AUTHORIZATION, CONTENT_TYPE};
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use kindling::machine::{gb_to_bytes, parse_machine_json};
use kindling::metrics::{
    MAX_UNSENT_BUCKETS_PER_INSTANCE, MetricsStore, bucket_start_for, hist_index,
    parse_prometheus_tokens,
};
use kindling::proto::{DesiredInstance, DesiredSettings, DesiredState};
use kindling::recipe::validate_recipe;
use reqwest::Client;
use serde_json::{Value, json};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, watch};

pub async fn send_canary(client: &Client, proxy_port: u16) {
    let resp = client
        .post(format!(
            "http://127.0.0.1:{proxy_port}/v1/chat/completions?debug=CANARY-7f3a"
        ))
        .json(&json!({
            "model": "canary-model",
            "messages": [{"role": "user", "content": "secret payload CANARY-7f3a"}]
        }))
        .send()
        .await
        .expect("send canary request");
    assert_eq!(resp.status().as_u16(), 200);
    let _ = resp.text().await;
}

pub async fn offline_request(client: &Client, proxy_port: u16) {
    let resp = client
        .post(format!("http://127.0.0.1:{proxy_port}/v1/chat/completions"))
        .json(&json!({"model": "offline-model", "messages": []}))
        .send()
        .await
        .expect("offline inference request");
    assert_eq!(resp.status().as_u16(), 200);
}

pub async fn empty_models(client: &Client, proxy_port: u16) {
    // Proxy /v1/models should now be empty.
    let models: Value = client
        .get(format!("http://127.0.0.1:{proxy_port}/v1/models"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(models["data"].as_array().unwrap().len(), 0);
}

pub async fn check_privacy(portal: &FakePortal, sync_before: usize) {
    // Wait for at least one sync after the canary request.
    let _ = tokio::time::timeout(Duration::from_secs(10), async {
        while portal.sync_count().await <= sync_before {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(portal.sync_count().await > sync_before);

    let payloads = portal.sync_payloads().await;
    for p in &payloads {
        assert!(
            !p.contains("CANARY-7f3a"),
            "privacy violation: sync payload contained canary!"
        );
    }
}

pub async fn wait_readiness(portal: &FakePortal) {
    // Readiness must reach portal before next heartbeat, sans WebSocket.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if portal.sync_payloads().await.iter().any(|body| {
                let request: Value = serde_json::from_str(body).unwrap();
                request["instances"][0]["state"] == "running"
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("ready status did not wake sync");
}

pub async fn wait_revocation(state_dir: &std::path::Path) {
    let _ = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if !state_dir.join("token").exists() && !state_dir.join("desired.json").exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;

    assert!(
        !state_dir.join("token").exists(),
        "token file must be deleted on revocation"
    );
    assert!(
        !state_dir.join("desired.json").exists(),
        "desired.json must be deleted on revocation"
    );
}

pub async fn check_terminated(client: &Client, child_port: u16) {
    // Child process must no longer be listening.
    let child_alive = client
        .get(format!("http://127.0.0.1:{child_port}/health"))
        .send()
        .await
        .is_ok();
    assert!(
        !child_alive,
        "child tesserax process must be terminated on revocation"
    );
}

#[derive(Clone)]
pub struct FakePortalState {
    sync: PortalSync,
    pub interval_s: u64,
    revoked: bool,
    sync_payloads: Vec<String>,
}

pub struct FakePortal {
    pub url: String,
    pub state: Arc<Mutex<FakePortalState>>,
    shutdown_tx: watch::Sender<bool>,
}

impl FakePortal {
    pub async fn start(initial_desired: DesiredState) -> Self {
        let state = Arc::new(Mutex::new(FakePortalState {
            sync: PortalSync::new(initial_desired),
            interval_s: 1,
            revoked: false,
            sync_payloads: Vec::new(),
        }));
        let (url, shutdown_tx) =
            crate::serve_portal("bind fake portal", false, &state, handle_portal_req).await;
        Self {
            url,
            state,
            shutdown_tx,
        }
    }

    pub async fn update_desired(&self, desired: DesiredState) {
        self.state.lock().await.sync.update(desired);
    }

    pub async fn set_revoked(&self, revoked: bool) {
        let mut st = self.state.lock().await;
        st.revoked = revoked;
    }

    pub async fn sync_count(&self) -> usize {
        self.state.lock().await.sync_payloads.len()
    }

    async fn sync_payloads(&self) -> Vec<String> {
        self.state.lock().await.sync_payloads.clone()
    }

    pub fn stop(&self) {
        let _ = self.shutdown_tx.send(true);
    }
}

async fn handle_portal_req(
    state: Arc<Mutex<FakePortalState>>,
    req: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();

    if req
        .headers()
        .get("X-Protocol-Version")
        .and_then(|v| v.to_str().ok())
        != Some("1")
    {
        return portal_json(
            StatusCode::UPGRADE_REQUIRED,
            &json!({"error": "unsupported"}),
        );
    }

    let body_bytes = req
        .into_body()
        .collect()
        .await
        .map(|c| c.to_bytes())
        .unwrap_or_default();

    if method == Method::POST && path == "/api/v1/device/code" {
        return portal_json(
            StatusCode::OK,
            &json!({
                "device_code": "dev-code-1234",
                "user_code": "BCDE-FGHJ",
                "verification_uri": "http://127.0.0.1/link",
                "verification_uri_complete": "http://127.0.0.1/link?code=BCDE-FGHJ",
                "expires_in": 900,
                "interval": 1
            }),
        );
    }

    if method == Method::POST && path == "/api/v1/device/token" {
        let st = state.lock().await;
        if st.revoked {
            return portal_json(
                StatusCode::BAD_REQUEST,
                &json!({"error": "authorization_pending"}),
            );
        }
        return portal_json(
            StatusCode::OK,
            &json!({
                "machine_id": "m_test1234",
                "machine_token": "kdm_test_token_value"
            }),
        );
    }

    if method == Method::POST && path == "/api/v1/agent/sync" {
        let raw_str = String::from_utf8_lossy(&body_bytes).into_owned();
        let parsed: Value = serde_json::from_str(&raw_str).unwrap_or(Value::Null);
        let applied_gen = parsed
            .get("applied_generation")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);

        let mut st = state.lock().await;
        st.sync_payloads.push(raw_str);

        if st.revoked {
            return portal_json(
                StatusCode::UNAUTHORIZED,
                &json!({"error": "machine_revoked"}),
            );
        }

        let resp = st.sync.response(applied_gen, st.interval_s);
        return portal_json(StatusCode::OK, &resp);
    }

    portal_json(StatusCode::NOT_FOUND, &json!({"error": "not found"}))
}

fn portal_json<T: serde::Serialize>(status: StatusCode, val: &T) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(serde_json::to_vec(val).unwrap())))
        .unwrap()
}

pub fn launch_daemon(state_dir: &Path, portal_url: &str, tesserax: &Path) -> DaemonProc {
    crate::spawn_daemon(
        crate::kindling_bin(),
        state_dir,
        portal_url,
        tesserax,
        &[],
        #[cfg(not(unix))]
        false,
    )
}

pub fn sample_instance(id: &str, name: &str, start_seq: u64) -> DesiredInstance {
    crate::sample_instance(id, name, start_seq, 8192)
}

pub async fn wait_for_models(client: &Client, proxy_port: u16, expected_models: &[&str]) {
    crate::wait_for_models(
        client,
        proxy_port,
        expected_models,
        Duration::from_secs(20),
        Duration::from_millis(100),
    )
    .await;
}

pub fn valid_vectors(base: &Path) {
    let mut ok_count = 0;
    for entry in fs::read_dir(base.join("ok")).expect("read ok vectors") {
        let path = entry.unwrap().path();
        if path.extension().and_then(|s| s.to_str()) != Some("toml") {
            continue;
        }
        let text = fs::read_to_string(&path).unwrap();
        let res = validate_recipe(&text);
        assert!(
            res.is_ok(),
            "expected OK vector {} to pass, got {:?}",
            path.display(),
            res.err()
        );
        ok_count += 1;
    }
    assert_eq!(
        ok_count, 26,
        "expected 10 single-node public recipes + 5 built-ins + 1 weight-streaming + 1 cluster + 1 bounded-kv + 1 live + 7 Tessera value-rule = 26 ok vectors"
    );
}

pub fn invalid_vectors(base: &Path) {
    let mut bad_count = 0;
    let mut bad_names = std::collections::BTreeSet::new();
    for entry in fs::read_dir(base.join("bad")).expect("read bad vectors") {
        let path = entry.unwrap().path();
        if path.extension().and_then(|s| s.to_str()) != Some("toml") {
            continue;
        }
        bad_names.insert(path.file_name().unwrap().to_string_lossy().into_owned());
        let text = fs::read_to_string(&path).unwrap();
        let res = validate_recipe(&text);
        assert!(
            res.is_err(),
            "expected BAD vector {} to fail, but it passed",
            path.display()
        );
        bad_count += 1;
    }
    assert!(
        bad_count >= 44,
        "expected at least 44 bad recipe vectors, got {bad_count}"
    );

    // Managed-only bad vectors in managed.txt must exist.
    let managed = fs::read_to_string(base.join("managed.txt")).expect("read managed.txt");
    let managed: Vec<&str> = managed
        .lines()
        .map(|l| l.split('#').next().unwrap().trim())
        .filter(|l| !l.is_empty())
        .collect();
    assert!(!managed.is_empty());
    for name in &managed {
        assert!(
            bad_names.contains(*name),
            "managed.txt lists {name}, which is not a bad vector"
        );
    }
}

pub fn profile_repos() {
    // Profile repos join `repos`. Strict edge cases fail.
    let profile_repos = validate_recipe(
        r#"
name = "multi-repo-profile"
default_profile = "alt"

[weights]
hf = "kindlingai/base@0123456789abcdef0123456789abcdef01234567"

[profile.alt]
about = "Alt profile with M2/M3/M4 slash"
unset = ["kv_store"]

[profile.alt.weights]
hf = "kindlingai/alt@fedcba9876543210fedcba9876543210fedcba98"
extra = { draft = "kindlingai/draft@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" }

[profile.alt.serve]
no_host_embed = true
vision_path = "none"
kv_store = "none"
"#,
    )
    .expect("valid multi-repo profile recipe");
    assert_eq!(
        profile_repos.repos,
        vec![
            "kindlingai/alt".to_string(),
            "kindlingai/base".to_string(),
            "kindlingai/draft".to_string(),
        ]
    );
}

pub fn check_serve_types() {
    assert!(
        validate_recipe(
            r#"
name = "bad-no-host-embed-type"
[weights]
hf = "kindlingai/base@0123456789abcdef0123456789abcdef01234567"
[serve]
no_host_embed = "true"
"#
        )
        .is_err()
    );

    validate_recipe(
        r#"
name = "good-weight-streaming"
[weights]
hf = "kindlingai/base@0123456789abcdef0123456789abcdef01234567"
[serve]
allow_weight_streaming = true
[profile.off]
unset = ["allow_weight_streaming"]
[profile.off.serve]
allow_weight_streaming = false
"#,
    )
    .expect("boolean allow_weight_streaming must pass");

    assert!(
        validate_recipe(
            r#"
name = "bad-weight-streaming-string"
[weights]
hf = "kindlingai/base@0123456789abcdef0123456789abcdef01234567"
[serve]
allow_weight_streaming = "yes"
"#
        )
        .is_err()
    );

    assert!(
        validate_recipe(
            r#"
name = "bad-weight-streaming-int"
[weights]
hf = "kindlingai/base@0123456789abcdef0123456789abcdef01234567"
[serve]
allow_weight_streaming = 1
"#
        )
        .is_err()
    );
}

pub fn reject_profiles() {
    assert!(
        validate_recipe(
            r#"
name = "bad-profile-names"
[weights]
hf = "kindlingai/base@0123456789abcdef0123456789abcdef01234567"
[profile.x]
names = "rules.toml"
"#
        )
        .is_err()
    );

    assert!(
        validate_recipe(
            r#"
name = "bad-profile-unset-disallowed"
[weights]
hf = "kindlingai/base@0123456789abcdef0123456789abcdef01234567"
[profile.x]
unset = ["api_key"]
"#
        )
        .is_err()
    );
}

pub fn check_cpu() {
    let cpu_json = r#"{"os":"linux","arch":"x86_64","device":"CPU","backend":"cpu","device_arch":"","driver":"","shares_host_memory":true,"device_memory_gb":32.0,"device_free_gb":16.0,"host_memory_gb":32.0,"host_available_gb":16.0}"#;
    let cpu_probe = parse_machine_json(cpu_json, "cpu-box".to_string()).expect("parse cpu json");
    assert!(!cpu_probe.supported);

    // CPU `host` backend serves, but no GPU Campfire encoding.
    let host_json = r#"{"os":"linux","arch":"x86_64","device":"CPU","backend":"host","device_arch":"cpu","driver":"","shares_host_memory":true,"device_memory_gb":32.0,"device_free_gb":16.0,"host_memory_gb":32.0,"host_available_gb":16.0}"#;
    let host_probe =
        parse_machine_json(host_json, "host-box".to_string()).expect("parse host json");
    assert!(host_probe.supported);
    assert!(host_probe.inventory.shares_host_memory);
    assert_eq!(host_probe.inventory.device_memory_bytes, gb_to_bytes(32.0));
    assert_eq!(host_probe.device_free_bytes, Some(gb_to_bytes(16.0)));
    assert!(kindling::machine::is_supported_backend("host"));
    assert!(!kindling::machine::is_supported_gpu_backend("host"));
}

pub fn legacy_host() {
    // Legacy/partial host JSON (device_memory_gb=0, device_free_gb=null) normalizes to host RAM.
    let host_legacy_json = r#"{"os":"linux","arch":"aarch64","device":"CPU","backend":"host","device_arch":"cpu","driver":"","shares_host_memory":false,"device_memory_gb":0.0,"device_free_gb":null,"host_memory_gb":64.0,"host_available_gb":40.0}"#;
    let host_legacy =
        parse_machine_json(host_legacy_json, "arm-box".to_string()).expect("parse host legacy");
    assert!(host_legacy.supported);
    assert!(host_legacy.inventory.shares_host_memory);
    assert_eq!(host_legacy.inventory.device_memory_bytes, gb_to_bytes(64.0));
    assert_eq!(host_legacy.device_free_bytes, Some(gb_to_bytes(40.0)));
}

pub fn discover_machine() {
    // Exercise OnceLock JSON discovery and `fake_tesserax machine`.
    let bin = fake_tesserax_bin();
    assert!(
        bin.is_file(),
        "fake_tesserax binary must exist at {}",
        bin.display()
    );
    let out = Command::new(&bin)
        .arg("machine")
        .output()
        .expect("run fake_tesserax machine");
    assert!(out.status.success());
    let parsed = parse_machine_json(&String::from_utf8_lossy(&out.stdout), "fake-host".into())
        .expect("parse fake_tesserax machine output");
    assert!(parsed.supported);
}

pub fn check_metrics() {
    assert_eq!(hist_index(0), 0);
    assert_eq!(hist_index(25), 0);
    assert_eq!(hist_index(26), 1);
    assert_eq!(hist_index(300_000), 11);
    assert_eq!(hist_index(300_001), 12);
    assert_eq!(bucket_start_for(1_796_810_555), 1_796_810_400);

    let prom = "# HELP tessera:prompt_tokens_total Prompt tokens\n\
                tessera:prompt_tokens_total 42\n\
                tessera:generation_tokens_total{model=\"x\"} 108\n";
    assert_eq!(parse_prometheus_tokens(prom), (42, 108, None));
}

pub async fn fill_buckets(store: &MetricsStore, base_s: u64) {
    for i in 0..(MAX_UNSENT_BUCKETS_PER_INSTANCE as u64 + 10) {
        let t_ms = (base_s + i * 300 + 10) * 1000;
        store.begin_busy("inst00000001", t_ms).await;
        store.end_busy("inst00000001", t_ms + 120).await;
        store
            .end_request(
                "inst00000001",
                "/v1/chat/completions",
                200,
                120,
                Some(40),
                Some("key_1a2b3c4d"),
                t_ms + 120,
            )
            .await;
    }
    let flush_ms = (base_s + (MAX_UNSENT_BUCKETS_PER_INSTANCE as u64 + 12) * 300) * 1000;
    store.flush_and_scrape(flush_ms).await;
}

pub fn linked_state(label: &str, id: &str, model: &str) -> (PathBuf, u16, PathBuf, DesiredState) {
    let state_dir = temp_state_dir(label);
    let proxy_port = pick_free_port();
    let tesserax = fake_tesserax_bin();
    fs::write(state_dir.join("token"), "kdm_test_token\n").unwrap();
    let initial = DesiredState {
        settings: DesiredSettings {
            bind: "127.0.0.1".to_string(),
            port: proxy_port,
            headroom_bytes: 8 * (1u64 << 30),
            auto_update: true,
            ..Default::default()
        },
        keys: vec![],
        instances: vec![sample_instance(id, model, 1)],
        remove_weights: vec![],
        ..Default::default()
    };
    (state_dir, proxy_port, tesserax, initial)
}

pub async fn start_daemon(
    dir: &Path,
    url: &str,
    bin: &Path,
    port: u16,
    model: &str,
) -> (DaemonProc, Client) {
    let daemon = launch_daemon(dir, url, bin);
    let client = Client::builder().no_proxy().build().unwrap();
    wait_for_models(&client, port, &[model]).await;
    (daemon, client)
}

pub async fn check_sse(client: &Client, proxy_port: u16) {
    // No `model` field, auth stripped, SSE streams incrementally.
    let mut resp = client
        .post(format!("http://127.0.0.1:{proxy_port}/v1/chat/completions"))
        .header(AUTHORIZATION, "Bearer client-secret-must-be-stripped")
        .header("x-api-key", "client-x-api-key-must-be-stripped")
        .json(&json!({"messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .expect("single-instance chat request");

    assert_eq!(resp.status().as_u16(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("alpha")
    );
    assert_eq!(
        resp.headers()
            .get("x-saw-x-api-key")
            .and_then(|v| v.to_str().ok()),
        Some("false")
    );
    assert_eq!(
        resp.headers()
            .get("x-auth-internal")
            .and_then(|v| v.to_str().ok()),
        Some("true")
    );

    let mut chunk_times = Vec::new();
    let mut full_text = String::new();
    while let Some(bytes) = resp.chunk().await.expect("sse chunk") {
        if !bytes.is_empty() {
            chunk_times.push(Instant::now());
            full_text.push_str(&String::from_utf8_lossy(&bytes));
        }
    }
    assert!(full_text.contains("\"chunk\":1"));
    assert!(full_text.contains("\"chunk\":3"));
    assert!(full_text.contains("[DONE]"));
    assert!(
        chunk_times.len() >= 2,
        "expected incremental SSE chunks, got {} frames",
        chunk_times.len()
    );
    let spread = chunk_times
        .last()
        .unwrap()
        .duration_since(*chunk_times.first().unwrap());
    assert!(
        spread >= Duration::from_millis(50),
        "expected SSE chunks to stream incrementally (spread {:?})",
        spread
    );
}

pub async fn check_endpoints(client: &Client, proxy_port: u16) {
    // Check unknown, realtime, health, and status endpoints.
    let not_found = client
        .get(format!("http://127.0.0.1:{proxy_port}/v1/nonexistent"))
        .send()
        .await
        .unwrap();
    assert_eq!(not_found.status().as_u16(), 404);

    let realtime = client
        .get(format!("http://127.0.0.1:{proxy_port}/v1/realtime"))
        .send()
        .await
        .unwrap();
    assert_eq!(realtime.status().as_u16(), 501);

    let health: Value = client
        .get(format!("http://127.0.0.1:{proxy_port}/health"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["status"], "ok");

    let status: Value = client
        .get(format!("http://127.0.0.1:{proxy_port}/kindling/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["linked"], true);
}

pub async fn route_models(client: &Client, proxy_port: u16) {
    let r_alpha = client
        .post(format!("http://127.0.0.1:{proxy_port}/v1/chat/completions"))
        .json(&json!({"model": "alpha", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_alpha.status().as_u16(), 200);
    assert_eq!(
        r_alpha
            .headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("alpha")
    );

    let r_beta = client
        .post(format!("http://127.0.0.1:{proxy_port}/v1/chat/completions"))
        .json(&json!({"model": "beta", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_beta.status().as_u16(), 200);
    assert_eq!(
        r_beta
            .headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("beta")
    );

    let r_missing = client
        .post(format!("http://127.0.0.1:{proxy_port}/v1/chat/completions"))
        .json(&json!({"model": "does-not-exist", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_missing.status().as_u16(), 404);
    let missing_body: Value = r_missing.json().await.unwrap();
    assert_eq!(missing_body["error"], "model not found");
}

pub async fn route_query(client: &Client, proxy_port: u16) {
    // 3b. Query string `?model=beta` and multipart/form-data routing.
    let r_query = client
        .post(format!(
            "http://127.0.0.1:{proxy_port}/v1/chat/completions?model=beta"
        ))
        .json(&json!({"messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_query.status().as_u16(), 200);
    assert_eq!(
        r_query
            .headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("beta")
    );
}

pub async fn route_multipart(client: &Client, proxy_port: u16) {
    let boundary = "----KindlingTestBoundary";
    let mp_body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nalpha\r\n--{boundary}--\r\n"
    );
    let r_mp = client
        .post(format!("http://127.0.0.1:{proxy_port}/v1/chat/completions"))
        .header(
            CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(mp_body)
        .send()
        .await
        .unwrap();
    assert_eq!(r_mp.status().as_u16(), 200);
    assert_eq!(
        r_mp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("alpha")
    );
}

pub async fn check_card(client: &Client, proxy_port: u16) {
    // Verify `/v1/models/{id}` lookup.
    let card_resp = client
        .get(format!("http://127.0.0.1:{proxy_port}/v1/models/beta"))
        .send()
        .await
        .unwrap();
    assert_eq!(card_resp.status().as_u16(), 200);
    let card_json: Value = card_resp.json().await.unwrap();
    assert_eq!(card_json["id"], "beta");
}

pub async fn start_linked(
    label: &str,
    id: &str,
    model: &str,
) -> (PathBuf, u16, FakePortal, DaemonProc, Client) {
    let (dir, port, bin, initial) = linked_state(label, id, model);
    let portal = FakePortal::start(initial).await;
    let (daemon, client) = start_daemon(&dir, &portal.url, &bin, port, model).await;
    (dir, port, portal, daemon, client)
}
