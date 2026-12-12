use bytes::Bytes;
use http::header::{AUTHORIZATION, HeaderMap, HeaderValue};
use http::{Method, Request, StatusCode};
use http_body_util::{BodyExt, Full};
use kindling::guard::{DiskReader, GIB};
use kindling::link::ActiveLink;
use kindling::machine::parse_machine_json;
use kindling::metrics::{MetricsStore, now_epoch_ms};
use kindling::paths::{InstallMode, Paths};
use kindling::proto::{ApiKeyEntry, DesiredInstance, DesiredSettings, DesiredState, InstanceKnobs};
use kindling::proxy::{
    IdleTracker, ProxyBody, ProxyContext, authenticate_key, handle_request, is_loopback_bind,
    run_proxy,
};
use kindling::supervisor::{Supervisor, decode_api_keys};
use reqwest::Client;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::fs;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::{RwLock, watch};

static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);
static FAKE_TESSERAX_BIN: OnceLock<PathBuf> = OnceLock::new();

fn temp_state_dir(prefix: &str) -> PathBuf {
    let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "kindling-keys-lan-test-{prefix}-{}-{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp state dir");
    dir
}

fn pick_free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral port")
        .local_addr()
        .unwrap()
        .port()
}

fn fake_tesserax_bin() -> PathBuf {
    FAKE_TESSERAX_BIN
        .get_or_init(|| {
            let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
            let mut cmd = Command::new(&cargo);
            cmd.args([
                "test",
                "--offline",
                "--no-run",
                "--test",
                "fake_tesserax",
                "--message-format=json",
            ])
            .current_dir(env!("CARGO_MANIFEST_DIR"));
            if cfg!(not(debug_assertions)) {
                cmd.arg("--release");
            }

            let output = cmd.output().expect("invoke cargo to locate fake_tesserax");
            assert!(
                output.status.success(),
                "building fake_tesserax failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );

            let stdout = String::from_utf8_lossy(&output.stdout);
            for line in stdout.lines() {
                let Ok(val) = serde_json::from_str::<Value>(line) else {
                    continue;
                };
                if val.get("reason").and_then(|v| v.as_str()) == Some("compiler-artifact")
                    && val
                        .get("target")
                        .and_then(|t| t.get("name"))
                        .and_then(|v| v.as_str())
                        == Some("fake_tesserax")
                    && let Some(exe) = val.get("executable").and_then(|v| v.as_str())
                {
                    return PathBuf::from(exe);
                }
            }
            panic!("fake_tesserax executable not found in cargo JSON output");
        })
        .clone()
}

fn sha256_hex(s: &str) -> String {
    let digest = Sha256::digest(s.as_bytes());
    let mut out = String::with_capacity(64);
    for b in digest {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

fn make_key(secret: &str) -> ApiKeyEntry {
    let sha256 = sha256_hex(secret);
    let id = format!("key_{}", &sha256[..8]);
    ApiKeyEntry { id, sha256 }
}

struct PlentyDisk;

impl DiskReader for PlentyDisk {
    fn disk_free_bytes(&self, _path: &Path) -> u64 {
        500 * GIB
    }
}

fn make_test_ctx(prefix: &str, tesserax: PathBuf) -> (PathBuf, ProxyContext) {
    let state_dir = temp_state_dir(prefix);
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    let probe = parse_machine_json(
        r#"{"os":"linux","arch":"x86_64","device":"Fake GPU","backend":"cuda","shares_host_memory":true,"device_memory_gb":128.0,"device_free_gb":100.0,"host_memory_gb":128.0,"host_available_gb":100.0}"#,
        "test-host".into(),
    )
    .unwrap();
    let metrics = MetricsStore::new();
    let supervisor = Supervisor::with_disk_reader(
        paths.clone(),
        tesserax,
        "0.6.7".to_string(),
        true,
        128 * GIB,
        Arc::new(PlentyDisk),
        Arc::clone(&metrics),
    );
    let active_link: ActiveLink = Arc::new(RwLock::new(None));
    let idle = IdleTracker::new();
    let ctx = ProxyContext::new(
        paths,
        probe,
        "0.6.7".to_string(),
        supervisor,
        metrics,
        active_link,
        idle,
    );
    (state_dir, ctx)
}

fn empty_req(method: Method, uri: &str, headers: &[(&str, &str)]) -> Request<ProxyBody> {
    let mut builder = Request::builder().method(method).uri(uri);
    for (k, v) in headers {
        builder = builder.header(*k, *v);
    }
    let body = Full::new(Bytes::new())
        .map_err(|never| match never {})
        .boxed();
    builder.body(body).unwrap()
}

fn sample_instance(id: &str, name: &str) -> DesiredInstance {
    DesiredInstance {
        instance_id: id.to_string(),
        start_seq: 1,
        catalog_id: name.to_string(),
        revision: 1,
        workload: "llm".to_string(),
        profile: None,
        gated: false,
        recipe_toml: format!(
            r#"name = "{name}"
about = "Test recipe for {name}"

[weights]
hf = "kindlingai/{name}@0123456789abcdef0123456789abcdef01234567"

[serve]
task = "generate"
served_model_name = "{name}"
max_model_len = 8192
slots = 2
"#
        ),
        budget_bytes: 2 * GIB,
        disk_bytes: 1024 * 1024,
        min_tesserax: Some("0.4.21".to_string()),
        knobs: InstanceKnobs {
            max_model_len: Some(8192),
            slots: Some(2),
            served_model_name: Some(name.to_string()),
            kv_cache_tokens: None,
            default_reasoning_effort: None,
        },
        cluster: None,
    }
}

#[test]
fn keys_authenticate_bearer_x_api_key_and_loopback_check() {
    assert!(is_loopback_bind("127.0.0.1"));
    assert!(is_loopback_bind("::1"));
    assert!(!is_loopback_bind("0.0.0.0"));
    assert!(!is_loopback_bind("::"));
    assert!(!is_loopback_bind("192.168.1.10"));

    let secret1 = "kd_test_secret_alpha_0000000000000001";
    let secret2 = "kd_test_secret_beta_0000000000000002";
    let k1 = make_key(secret1);
    let k2 = make_key(secret2);
    let malformed = ApiKeyEntry {
        id: "key_bad00000".to_string(),
        sha256: "not-hex".to_string(),
    };
    let decoded = decode_api_keys(&[k1.clone(), malformed, k2.clone()]);
    assert_eq!(decoded.len(), 2);

    // Bearer header (mixed case scheme).
    let mut h_bearer = HeaderMap::new();
    h_bearer.insert(
        AUTHORIZATION,
        HeaderValue::from_str(&format!("bEaReR {secret1}")).unwrap(),
    );
    assert_eq!(authenticate_key(&h_bearer, &decoded), Some(k1.id.clone()));

    // x-api-key fallback.
    let mut h_xapi = HeaderMap::new();
    h_xapi.insert("x-api-key", HeaderValue::from_str(secret2).unwrap());
    assert_eq!(authenticate_key(&h_xapi, &decoded), Some(k2.id.clone()));

    // Wrong and missing keys.
    let mut h_wrong = HeaderMap::new();
    h_wrong.insert(
        AUTHORIZATION,
        HeaderValue::from_static("Bearer kd_wrong_key"),
    );
    assert_eq!(authenticate_key(&h_wrong, &decoded), None);
    assert_eq!(authenticate_key(&HeaderMap::new(), &decoded), None);

    // Revoked key removed from list.
    let decoded_after_revoke = decode_api_keys(&[k1]);
    assert_eq!(authenticate_key(&h_xapi, &decoded_after_revoke), None);
}

#[tokio::test]
async fn kindling_status_loopback_200_and_non_loopback_404_in_both_modes() {
    let (state_dir, ctx) = make_test_ctx("status-peer", PathBuf::from("/nonexistent/tesserax"));

    let loopback_v4 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 41000);
    let loopback_v6 = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 41001);
    let lan_v4 = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 50)), 41002);
    let lan_v6 = SocketAddr::new(IpAddr::V6("2001:db8::1".parse().unwrap()), 41003);

    for bind in ["127.0.0.1", "0.0.0.0"] {
        ctx.status
            .as_ref()
            .unwrap()
            .supervisor
            .apply_desired(DesiredState {
                settings: DesiredSettings {
                    bind: bind.to_string(),
                    port: 8080,
                    headroom_bytes: 8 * GIB,
                    auto_update: true,
                    ..Default::default()
                },
                keys: vec![],
                instances: vec![],
                remove_weights: vec![],
                ..Default::default()
            })
            .await;

        for peer in [loopback_v4, loopback_v6] {
            let resp = handle_request(
                ctx.clone(),
                peer,
                empty_req(Method::GET, "/kindling/status", &[]),
            )
            .await;
            assert_eq!(
                resp.status(),
                StatusCode::OK,
                "loopback peer {peer} should get 200 on /kindling/status in bind={bind}"
            );
        }

        for peer in [lan_v4, lan_v6] {
            let resp = handle_request(
                ctx.clone(),
                peer,
                empty_req(Method::GET, "/kindling/status", &[]),
            )
            .await;
            assert_eq!(
                resp.status(),
                StatusCode::NOT_FOUND,
                "non-loopback peer {peer} must get 404 on /kindling/status in bind={bind}"
            );
            let body = resp.into_body().collect().await.unwrap().to_bytes();
            assert!(body.is_empty());
        }
    }

    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn lan_mode_enforces_keys_empty_401_and_allows_health_without_cors() {
    let (state_dir, ctx) = make_test_ctx("lan-auth", PathBuf::from("/nonexistent/tesserax"));
    let lan_peer = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 25)), 50000);

    let secret = "kd_lan_valid_secret_0000000000000001";
    let key_entry = make_key(secret);

    ctx.status
        .as_ref()
        .unwrap()
        .supervisor
        .apply_desired(DesiredState {
            settings: DesiredSettings {
                bind: "0.0.0.0".to_string(),
                port: 8080,
                headroom_bytes: 8 * GIB,
                auto_update: true,
                ..Default::default()
            },
            keys: vec![key_entry],
            instances: vec![],
            remove_weights: vec![],
            ..Default::default()
        })
        .await;

    // Ensure subscribe_settings() sees settings applied before any receiver existed.
    let sub = ctx.status.as_ref().unwrap().supervisor.subscribe_settings();
    assert_eq!(sub.borrow().bind, "0.0.0.0");
    assert_eq!(sub.borrow().port, 8080);

    // 1. GET /health works with no key.
    let health = handle_request(
        ctx.clone(),
        lan_peer,
        empty_req(Method::GET, "/health", &[]),
    )
    .await;
    assert_eq!(health.status(), StatusCode::OK);
    assert!(
        health
            .headers()
            .get("access-control-allow-origin")
            .is_none()
    );

    // 2. Missing key -> 401 with empty body and no CORS headers.
    let missing = handle_request(
        ctx.clone(),
        lan_peer,
        empty_req(Method::GET, "/v1/models", &[]),
    )
    .await;
    assert_eq!(missing.status(), StatusCode::UNAUTHORIZED);
    assert!(
        missing
            .headers()
            .get("access-control-allow-origin")
            .is_none()
    );
    let missing_body = missing.into_body().collect().await.unwrap().to_bytes();
    assert!(missing_body.is_empty(), "401 response must have empty body");

    // 3. Wrong key -> 401 with empty body.
    let wrong = handle_request(
        ctx.clone(),
        lan_peer,
        empty_req(
            Method::POST,
            "/v1/chat/completions",
            &[("authorization", "Bearer kd_wrong_secret")],
        ),
    )
    .await;
    assert_eq!(wrong.status(), StatusCode::UNAUTHORIZED);
    assert!(
        wrong
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .is_empty()
    );

    // 4. Valid Bearer key -> 200.
    let ok_bearer = handle_request(
        ctx.clone(),
        lan_peer,
        empty_req(
            Method::GET,
            "/v1/models",
            &[("authorization", &format!("Bearer {secret}"))],
        ),
    )
    .await;
    assert_eq!(ok_bearer.status(), StatusCode::OK);

    // 5. Valid x-api-key -> 200.
    let ok_xapi = handle_request(
        ctx.clone(),
        lan_peer,
        empty_req(Method::GET, "/v1/models", &[("x-api-key", secret)]),
    )
    .await;
    assert_eq!(ok_xapi.status(), StatusCode::OK);

    // 6. Revoke key -> 401 empty body.
    ctx.status
        .as_ref()
        .unwrap()
        .supervisor
        .apply_desired(DesiredState {
            settings: DesiredSettings {
                bind: "0.0.0.0".to_string(),
                port: 8080,
                headroom_bytes: 8 * GIB,
                auto_update: true,
                ..Default::default()
            },
            keys: vec![],
            instances: vec![],
            remove_weights: vec![],
            ..Default::default()
        })
        .await;
    let revoked = handle_request(
        ctx.clone(),
        lan_peer,
        empty_req(
            Method::GET,
            "/v1/models",
            &[("authorization", &format!("Bearer {secret}"))],
        ),
    )
    .await;
    assert_eq!(revoked.status(), StatusCode::UNAUTHORIZED);
    assert!(
        revoked
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .is_empty()
    );

    // 7. Loopback mode allows unauthenticated and invalid-key requests.
    ctx.status
        .as_ref()
        .unwrap()
        .supervisor
        .apply_desired(DesiredState {
            settings: DesiredSettings {
                bind: "127.0.0.1".to_string(),
                port: 8080,
                headroom_bytes: 8 * GIB,
                auto_update: true,
                ..Default::default()
            },
            keys: vec![],
            instances: vec![],
            remove_weights: vec![],
            ..Default::default()
        })
        .await;
    let lb_peer = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 50001);
    let lb_no_key = handle_request(
        ctx.clone(),
        lb_peer,
        empty_req(Method::GET, "/v1/models", &[]),
    )
    .await;
    assert_eq!(lb_no_key.status(), StatusCode::OK);

    let lb_bad_key = handle_request(
        ctx.clone(),
        lb_peer,
        empty_req(
            Method::GET,
            "/v1/models",
            &[("authorization", "Bearer kd_invalid")],
        ),
    )
    .await;
    assert_eq!(lb_bad_key.status(), StatusCode::OK);

    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn lan_proxy_by_key_attribution_and_live_rebind_keeps_instance_pid() {
    let tesserax = fake_tesserax_bin();
    let (state_dir, ctx) = make_test_ctx("live-rebind", tesserax);
    let port1 = pick_free_port();
    let port2 = pick_free_port();
    let port_blocked = pick_free_port();

    let secret1 = "kd_live_secret_one_0000000000000001";
    let secret2 = "kd_live_secret_two_0000000000000002";
    let k1 = make_key(secret1);
    let k2 = make_key(secret2);
    let inst = sample_instance("aaaa77770001", "rebind-model");

    // Start in LAN mode (`0.0.0.0:<port1>`) with both keys and one LLM instance.
    ctx.status
        .as_ref()
        .unwrap()
        .supervisor
        .apply_desired(DesiredState {
            settings: DesiredSettings {
                bind: "0.0.0.0".to_string(),
                port: port1,
                headroom_bytes: 8 * GIB,
                auto_update: true,
                ..Default::default()
            },
            keys: vec![k1.clone(), k2.clone()],
            instances: vec![inst.clone()],
            remove_weights: vec![],
            ..Default::default()
        })
        .await;

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let proxy_task = tokio::spawn(run_proxy(ctx.clone(), shutdown_rx));
    let client = Client::builder().no_proxy().build().unwrap();

    // Wait until proxy is bound on port1 and instance is running.
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok(resp) = client
            .get(format!("http://127.0.0.1:{port1}/v1/models"))
            .bearer_auth(secret1)
            .send()
            .await
            && resp.status().is_success()
            && let Ok(val) = resp.json::<Value>().await
            && val["data"]
                .as_array()
                .is_some_and(|a| a.iter().any(|m| m["id"] == "rebind-model"))
        {
            break;
        }
        assert!(Instant::now() < deadline, "timed out waiting for LAN proxy");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    assert_eq!(
        fs::read_to_string(ctx.status.as_ref().unwrap().paths.port_file())
            .unwrap()
            .trim()
            .parse::<u16>()
            .unwrap(),
        port1
    );

    // 1. LAN mode: unauthenticated /health succeeds, unauthenticated inference returns empty 401.
    let h = client
        .get(format!("http://127.0.0.1:{port1}/health"))
        .send()
        .await
        .unwrap();
    assert_eq!(h.status().as_u16(), 200);

    let unauth = client
        .post(format!("http://127.0.0.1:{port1}/v1/chat/completions"))
        .json(&json!({"model": "rebind-model", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status().as_u16(), 401);
    assert!(unauth.bytes().await.unwrap().is_empty());

    // 2. Valid Bearer key (k1) & x-api-key (k2) succeed, strip auth upstream, and record PID.
    let r1 = client
        .post(format!("http://127.0.0.1:{port1}/v1/chat/completions"))
        .bearer_auth(secret1)
        .json(&json!({"model": "rebind-model", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status().as_u16(), 200);
    assert_eq!(
        r1.headers()
            .get("x-saw-x-api-key")
            .and_then(|v| v.to_str().ok()),
        Some("false")
    );
    assert_eq!(
        r1.headers()
            .get("x-auth-internal")
            .and_then(|v| v.to_str().ok()),
        Some("true")
    );
    let pid_before = r1
        .headers()
        .get("x-fake-pid")
        .and_then(|v| v.to_str().ok())
        .expect("x-fake-pid header")
        .to_string();
    let _ = r1.bytes().await.unwrap();

    let r2 = client
        .post(format!("http://127.0.0.1:{port1}/v1/chat/completions"))
        .header("x-api-key", secret2)
        .json(&json!({"model": "rebind-model", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status().as_u16(), 200);
    assert_eq!(
        r2.headers()
            .get("x-saw-x-api-key")
            .and_then(|v| v.to_str().ok()),
        Some("false")
    );
    let _ = r2.bytes().await.unwrap();

    // 3. Revoke k2 in desired.keys -> k2 rejected with 401, k1 still works.
    ctx.status
        .as_ref()
        .unwrap()
        .supervisor
        .apply_desired(DesiredState {
            settings: DesiredSettings {
                bind: "0.0.0.0".to_string(),
                port: port1,
                headroom_bytes: 8 * GIB,
                auto_update: true,
                ..Default::default()
            },
            keys: vec![k1.clone()],
            instances: vec![inst.clone()],
            remove_weights: vec![],
            ..Default::default()
        })
        .await;

    let r2_revoked = client
        .post(format!("http://127.0.0.1:{port1}/v1/chat/completions"))
        .header("x-api-key", secret2)
        .json(&json!({"model": "rebind-model", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(r2_revoked.status().as_u16(), 401);
    assert!(r2_revoked.bytes().await.unwrap().is_empty());

    // 4. Live rebind to loopback (`127.0.0.1:<port2>`): instance PID stays identical,
    //    `<state>/port` updates, unauthenticated requests succeed, and valid key still attributes `by_key`.
    ctx.status
        .as_ref()
        .unwrap()
        .supervisor
        .apply_desired(DesiredState {
            settings: DesiredSettings {
                bind: "127.0.0.1".to_string(),
                port: port2,
                headroom_bytes: 8 * GIB,
                auto_update: true,
                ..Default::default()
            },
            keys: vec![k1.clone()],
            instances: vec![inst.clone()],
            remove_weights: vec![],
            ..Default::default()
        })
        .await;

    let rebind_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(raw) = fs::read_to_string(ctx.status.as_ref().unwrap().paths.port_file())
            && raw.trim().parse::<u16>().ok() == Some(port2)
        {
            break;
        }
        assert!(
            Instant::now() < rebind_deadline,
            "timed out waiting for proxy rebind to port {port2}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Unauthenticated request on loopback succeeds with exact same instance PID.
    let r_lb_unauth = client
        .post(format!("http://127.0.0.1:{port2}/v1/chat/completions"))
        .json(&json!({"model": "rebind-model", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_lb_unauth.status().as_u16(), 200);
    let pid_after = r_lb_unauth
        .headers()
        .get("x-fake-pid")
        .and_then(|v| v.to_str().ok())
        .expect("x-fake-pid header after rebind")
        .to_string();
    assert_eq!(
        pid_before, pid_after,
        "live listener rebind must NOT restart running tesserax instances"
    );
    let _ = r_lb_unauth.bytes().await.unwrap();

    // Valid key sent in loopback mode is STILL attributed in `by_key`.
    let r_lb_key = client
        .post(format!("http://127.0.0.1:{port2}/v1/chat/completions"))
        .bearer_auth(secret1)
        .json(&json!({"model": "rebind-model", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_lb_key.status().as_u16(), 200);
    let _ = r_lb_key.bytes().await.unwrap();

    // 5. Rebind failure (`port_in_use`): blocker holds `port_blocked`, proxy sets `proxy_error`
    //    and keeps serving on `port2`.
    let _blocker = TcpListener::bind(format!("127.0.0.1:{port_blocked}"))
        .await
        .unwrap();
    ctx.status
        .as_ref()
        .unwrap()
        .supervisor
        .apply_desired(DesiredState {
            settings: DesiredSettings {
                bind: "127.0.0.1".to_string(),
                port: port_blocked,
                headroom_bytes: 8 * GIB,
                auto_update: true,
                ..Default::default()
            },
            keys: vec![k1.clone()],
            instances: vec![inst],
            remove_weights: vec![],
            ..Default::default()
        })
        .await;

    let err_deadline = Instant::now() + Duration::from_secs(5);
    while ctx
        .status
        .as_ref()
        .unwrap()
        .supervisor
        .proxy_error()
        .await
        .as_deref()
        != Some("port_in_use")
    {
        assert!(Instant::now() < err_deadline, "expected port_in_use error");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let still_alive = client
        .get(format!("http://127.0.0.1:{port2}/health"))
        .send()
        .await
        .unwrap();
    assert_eq!(still_alive.status().as_u16(), 200);

    // 6. Verify `by_key` metrics attribution (k1: 1 LAN + 1 loopback = 2; k2: 1 LAN = 1).
    tokio::time::sleep(Duration::from_millis(100)).await;
    ctx.metrics.flush_and_scrape(now_epoch_ms() + 400_000).await;
    let buckets = ctx.metrics.pending_buckets().await;
    assert_eq!(buckets.len(), 1);
    assert_eq!(buckets[0].by_key.get(&k1.id), Some(&2));
    assert_eq!(buckets[0].by_key.get(&k2.id), Some(&1));

    let _ = shutdown_tx.send(true);
    let _ = proxy_task.await;
    ctx.status.as_ref().unwrap().supervisor.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}
