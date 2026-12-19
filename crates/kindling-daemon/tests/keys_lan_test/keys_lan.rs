use http::header::{AUTHORIZATION, HeaderMap, HeaderValue};
use http::{Method, StatusCode};
use http_body_util::BodyExt;
use kindling_core::metrics::now_epoch_ms;
use kindling_core::proto::{ApiKeyEntry, DesiredInstance};
use kindling_daemon::proxy::{ProxyContext, authenticate_key, handle_request, is_loopback_bind};
use kindling_runtime::supervisor::decode_api_keys;
pub(crate) use kindling_testkit::keys_lan::*;
use reqwest::Client;
use serde_json::{Value, json};
use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;
use tokio::net::TcpListener;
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
    use kindling_testkit::{fake_tesserax_bin, pick_free_port};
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
