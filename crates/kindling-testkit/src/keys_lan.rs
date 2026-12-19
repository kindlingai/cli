use crate::temp_state_dir;
use bytes::Bytes;
use http::header::{AUTHORIZATION, HeaderMap, HeaderValue};
use http::{Method, Request, StatusCode};
use http_body_util::{BodyExt, Full};
use kindling_core::machine::parse_machine_json;
use kindling_core::metrics::{MetricsStore, now_epoch_ms};
use kindling_core::paths::{InstallMode, Paths};
use kindling_core::proto::{
    ApiKeyEntry, DesiredInstance, DesiredSettings, DesiredState, InstanceKnobs,
};
use kindling_daemon::link::ActiveLink;
use kindling_daemon::proxy::{
    IdleTracker, ProxyBody, ProxyContext, authenticate_key, handle_request, is_loopback_bind,
    run_proxy,
};
use kindling_runtime::guard::{DiskReader, GIB};
use kindling_runtime::supervisor::{Supervisor, decode_api_keys};
use reqwest::Client;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::fs;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{RwLock, watch};

fn sha256_hex(s: &str) -> String {
    let digest = Sha256::digest(s.as_bytes());
    let mut out = String::with_capacity(64);
    for b in digest {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

pub fn make_key(secret: &str) -> ApiKeyEntry {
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

pub fn make_test_ctx(prefix: &str, tesserax: PathBuf) -> (PathBuf, ProxyContext) {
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
        true,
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

pub async fn configure_proxy(
    ctx: &ProxyContext,
    bind: &str,
    port: u16,
    keys: Vec<ApiKeyEntry>,
    instances: Vec<DesiredInstance>,
) {
    ctx.status
        .as_ref()
        .unwrap()
        .supervisor
        .apply_desired(DesiredState {
            settings: DesiredSettings {
                bind: bind.to_string(),
                port,
                headroom_bytes: 8 * GIB,
                auto_update: true,
                ..Default::default()
            },
            keys,
            instances,
            ..Default::default()
        })
        .await;
}

async fn proxy_get(
    ctx: &ProxyContext,
    peer: SocketAddr,
    uri: &str,
    headers: &[(&str, &str)],
) -> http::Response<ProxyBody> {
    handle_request(ctx.clone(), peer, empty_req(Method::GET, uri, headers)).await
}

pub fn check_binds() {
    assert!(is_loopback_bind("127.0.0.1"));
    assert!(is_loopback_bind("::1"));
    assert!(!is_loopback_bind("0.0.0.0"));
    assert!(!is_loopback_bind("::"));
    assert!(!is_loopback_bind("192.168.1.10"));
}

pub fn decode_entries(
    k1: &ApiKeyEntry,
    k2: &ApiKeyEntry,
) -> Vec<kindling_runtime::supervisor::DecodedApiKey> {
    let malformed = ApiKeyEntry {
        id: "key_bad00000".to_string(),
        sha256: "not-hex".to_string(),
    };
    let decoded = decode_api_keys(&[k1.clone(), malformed, k2.clone()]);
    assert_eq!(decoded.len(), 2);
    decoded
}

pub fn check_invalid(decoded: &[kindling_runtime::supervisor::DecodedApiKey]) {
    // Wrong and missing keys.
    let mut h_wrong = HeaderMap::new();
    h_wrong.insert(
        AUTHORIZATION,
        HeaderValue::from_static("Bearer kd_wrong_key"),
    );
    assert_eq!(authenticate_key(&h_wrong, decoded), None);
    assert_eq!(authenticate_key(&HeaderMap::new(), decoded), None);
}

pub async fn public_health(ctx: &ProxyContext, lan_peer: SocketAddr) {
    // GET /health works with no key.
    let health = proxy_get(ctx, lan_peer, "/health", &[]).await;
    assert_eq!(health.status(), StatusCode::OK);
    assert!(
        health
            .headers()
            .get("access-control-allow-origin")
            .is_none()
    );
}

pub async fn reject_invalid(ctx: &ProxyContext, lan_peer: SocketAddr) {
    // Missing key: empty 401 without CORS headers.
    let missing = proxy_get(ctx, lan_peer, "/v1/models", &[]).await;
    assert_eq!(missing.status(), StatusCode::UNAUTHORIZED);
    assert!(
        missing
            .headers()
            .get("access-control-allow-origin")
            .is_none()
    );
    let missing_body = missing.into_body().collect().await.unwrap().to_bytes();
    assert!(missing_body.is_empty(), "401 response must have empty body");

    // Wrong key -> 401 with empty body.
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
}

pub async fn accept_headers(ctx: &ProxyContext, lan_peer: SocketAddr, secret: &str) {
    // Valid Bearer key -> 200.
    let ok_bearer = proxy_get(
        ctx,
        lan_peer,
        "/v1/models",
        &[("authorization", &format!("Bearer {secret}"))],
    )
    .await;
    assert_eq!(ok_bearer.status(), StatusCode::OK);

    // Valid x-api-key -> 200.
    let ok_xapi = proxy_get(ctx, lan_peer, "/v1/models", &[("x-api-key", secret)]).await;
    assert_eq!(ok_xapi.status(), StatusCode::OK);
}

pub async fn revoke_key(ctx: &ProxyContext, lan_peer: SocketAddr, secret: &str) {
    // Revoke key -> 401 empty body.
    configure_proxy(ctx, "0.0.0.0", 8080, vec![], vec![]).await;
    let revoked = proxy_get(
        ctx,
        lan_peer,
        "/v1/models",
        &[("authorization", &format!("Bearer {secret}"))],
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
}

pub async fn allow_loopback(ctx: &ProxyContext) {
    // Loopback mode allows unauthenticated and invalid-key requests.
    configure_proxy(ctx, "127.0.0.1", 8080, vec![], vec![]).await;
    let lb_peer = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 50001);
    let lb_no_key = proxy_get(ctx, lb_peer, "/v1/models", &[]).await;
    assert_eq!(lb_no_key.status(), StatusCode::OK);

    let lb_bad_key = proxy_get(
        ctx,
        lb_peer,
        "/v1/models",
        &[("authorization", "Bearer kd_invalid")],
    )
    .await;
    assert_eq!(lb_bad_key.status(), StatusCode::OK);
}

async fn wait_proxy(ctx: &ProxyContext, client: &Client, port1: u16, secret1: &str) {
    // Wait until port1 is bound and instance running.
    tokio::time::timeout(Duration::from_secs(15), async {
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
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for LAN proxy"));

    assert_eq!(
        fs::read_to_string(ctx.status.as_ref().unwrap().paths.port_file())
            .unwrap()
            .trim()
            .parse::<u16>()
            .unwrap(),
        port1
    );
}

pub async fn check_keyless(client: &Client, port1: u16) {
    // LAN: keyless /health works, keyless inference gets 401.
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
}

pub async fn check_xapi(client: &Client, port1: u16, secret2: &str) {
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
}

pub async fn check_revoked(
    ctx: &ProxyContext,
    client: &Client,
    port1: u16,
    k1: &ApiKeyEntry,
    inst: &DesiredInstance,
    secret2: &str,
) {
    // Revoked k2 gets 401, k1 still works.
    configure_proxy(ctx, "0.0.0.0", port1, vec![k1.clone()], vec![inst.clone()]).await;

    let r2_revoked = client
        .post(format!("http://127.0.0.1:{port1}/v1/chat/completions"))
        .header("x-api-key", secret2)
        .json(&json!({"model": "rebind-model", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(r2_revoked.status().as_u16(), 401);
    assert!(r2_revoked.bytes().await.unwrap().is_empty());
}

pub async fn rebind_loopback(
    ctx: &ProxyContext,
    port2: u16,
    k1: &ApiKeyEntry,
    inst: &DesiredInstance,
) {
    // Live rebind to loopback keeps PID and `by_key`.
    configure_proxy(
        ctx,
        "127.0.0.1",
        port2,
        vec![k1.clone()],
        vec![inst.clone()],
    )
    .await;

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(raw) = fs::read_to_string(ctx.status.as_ref().unwrap().paths.port_file())
                && raw.trim().parse::<u16>().ok() == Some(port2)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for proxy rebind to port {port2}"));
}

pub async fn check_rebind(client: &Client, port2: u16, pid_before: &str, secret1: &str) {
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

    // Loopback mode STILL attributes valid keys in `by_key`.
    let r_lb_key = client
        .post(format!("http://127.0.0.1:{port2}/v1/chat/completions"))
        .bearer_auth(secret1)
        .json(&json!({"model": "rebind-model", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_lb_key.status().as_u16(), 200);
    let _ = r_lb_key.bytes().await.unwrap();
}

pub async fn check_buckets(ctx: &ProxyContext, k1: &ApiKeyEntry, k2: &ApiKeyEntry) {
    // `by_key`: k1 counted twice, k2 once.
    tokio::time::sleep(Duration::from_millis(100)).await;
    ctx.metrics.flush_and_scrape(now_epoch_ms() + 400_000).await;
    let buckets = ctx.metrics.pending_buckets().await;
    assert_eq!(buckets.len(), 1);
    assert_eq!(buckets[0].by_key.get(&k1.id), Some(&2));
    assert_eq!(buckets[0].by_key.get(&k2.id), Some(&1));
}

pub async fn check_bearer(client: &Client, port1: u16, secret1: &str) -> String {
    // Both key styles work, stripped upstream, PID recorded.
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
    pid_before
}

pub async fn blocked_rebind(
    ctx: &ProxyContext,
    client: &Client,
    port_blocked: u16,
    port2: u16,
    k1: &ApiKeyEntry,
    inst: DesiredInstance,
) -> TcpListener {
    // `port_in_use` sets `proxy_error`, keeps serving on `port2`.
    let _blocker = TcpListener::bind(format!("127.0.0.1:{port_blocked}"))
        .await
        .unwrap();
    configure_proxy(ctx, "127.0.0.1", port_blocked, vec![k1.clone()], vec![inst]).await;

    tokio::time::timeout(Duration::from_secs(5), async {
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
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("expected port_in_use error"));
    let still_alive = client
        .get(format!("http://127.0.0.1:{port2}/health"))
        .send()
        .await
        .unwrap();
    assert_eq!(still_alive.status().as_u16(), 200);
    _blocker
}

pub fn mixed_bearer(
    secret1: &str,
    k1: &ApiKeyEntry,
    decoded: &[kindling_runtime::supervisor::DecodedApiKey],
) {
    // Bearer header (mixed case scheme).
    let mut h_bearer = HeaderMap::new();
    h_bearer.insert(
        AUTHORIZATION,
        HeaderValue::from_str(&format!("bEaReR {secret1}")).unwrap(),
    );
    assert_eq!(authenticate_key(&h_bearer, decoded), Some(k1.id.clone()));
}

pub fn status_peers() -> (SocketAddr, SocketAddr, SocketAddr, SocketAddr) {
    let loopback_v4 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 41000);
    let loopback_v6 = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 41001);
    let lan_v4 = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 50)), 41002);
    let lan_v6 = SocketAddr::new(IpAddr::V6("2001:db8::1".parse().unwrap()), 41003);
    (loopback_v4, loopback_v6, lan_v4, lan_v6)
}

pub async fn check_peers(
    ctx: &ProxyContext,
    bind: &str,
    loopback_v4: SocketAddr,
    loopback_v6: SocketAddr,
    lan_v4: SocketAddr,
    lan_v6: SocketAddr,
) {
    for peer in [loopback_v4, loopback_v6] {
        let resp = proxy_get(ctx, peer, "/kindling/status", &[]).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "loopback peer {peer} should get 200 on /kindling/status in bind={bind}"
        );
    }
    for peer in [lan_v4, lan_v6] {
        let resp = proxy_get(ctx, peer, "/kindling/status", &[]).await;
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "non-loopback peer {peer} must get 404 on /kindling/status in bind={bind}"
        );
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        assert!(body.is_empty());
    }
}

async fn start_lan(
    ctx: &ProxyContext,
    port1: u16,
    k1: &ApiKeyEntry,
    k2: &ApiKeyEntry,
    inst: &DesiredInstance,
) -> (watch::Sender<bool>, tokio::task::JoinHandle<()>, Client) {
    // Start LAN mode with both keys, one LLM.
    configure_proxy(
        ctx,
        "0.0.0.0",
        port1,
        vec![k1.clone(), k2.clone()],
        vec![inst.clone()],
    )
    .await;
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let proxy_task = tokio::spawn(run_proxy(ctx.clone(), shutdown_rx));
    let client = Client::builder().no_proxy().build().unwrap();
    (shutdown_tx, proxy_task, client)
}

pub async fn with_lan(
    test: impl AsyncFnOnce(
        &ProxyContext,
        &Client,
        [u16; 3],
        [&str; 2],
        &ApiKeyEntry,
        &ApiKeyEntry,
        DesiredInstance,
    ),
) {
    use crate::{fake_tesserax_bin, pick_free_port};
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

    let (shutdown_tx, proxy_task, client) = start_lan(&ctx, port1, &k1, &k2, &inst).await;
    wait_proxy(&ctx, &client, port1, secret1).await;
    test(
        &ctx,
        &client,
        [port1, port2, port_blocked],
        [secret1, secret2],
        &k1,
        &k2,
        inst,
    )
    .await;
    let _ = shutdown_tx.send(true);
    let _ = proxy_task.await;
    ctx.status.as_ref().unwrap().supervisor.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}
