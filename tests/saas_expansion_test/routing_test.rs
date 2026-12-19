use super::*;

#[tokio::test]
async fn realtime_ws_proxy() {
    let (ctx_dir, ctx) = make_test_ctx("realtime-ctx", fake_tesserax_bin());
    fs::write(ctx_dir.join("fake-realtime"), b"").unwrap();
    let proxy_port = pick_free_port();
    let api_secret = "kd_realtime_secret_0000000000001";
    let key_entry = ApiKeyEntry {
        id: "key_rt000001".to_string(),
        sha256: sha256_hex(api_secret),
    };
    set_realtime(&ctx, proxy_port, &key_entry, false).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let proxy_task = tokio::spawn(run_proxy(ctx.clone(), stop_rx));
    let http_client = Client::builder().no_proxy().build().unwrap();
    check_disabled(&http_client, proxy_port, api_secret).await;
    set_realtime(&ctx, proxy_port, &key_entry, true).await;
    let ws_url = format!("ws://127.0.0.1:{proxy_port}/v1/realtime?model=rt-model");
    reject_websockets(&ws_url, api_secret).await;
    echo_realtime(&ws_url, api_secret).await;
    check_usage(&ctx).await;
    let _ = stop_tx.send(true);
    let _ = proxy_task.await;
    ctx.status.as_ref().unwrap().supervisor.stop_all().await;
    let _ = fs::remove_dir_all(&ctx_dir);
}

#[tokio::test]
async fn lan_router_forwards() {
    let tesserax = fake_tesserax_bin();
    let (dir_a, ctx_a) = make_test_ctx("router-a", tesserax.clone());
    let (dir_b, ctx_b) = make_test_ctx("router-b", tesserax);
    let port_a = pick_free_port();
    let port_b = pick_free_port();
    let fleet_key = "kdf_test_fleet_secret_0000000001";
    start_remote(&ctx_b, port_b, fleet_key).await;
    set_routes(&ctx_a, port_a, port_b, fleet_key).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let task_a = tokio::spawn(run_proxy(ctx_a.clone(), stop_rx.clone()));
    let task_b = tokio::spawn(run_proxy(ctx_b.clone(), stop_rx));
    let client = Client::builder().no_proxy().build().unwrap();
    wait_models(&client, port_a, port_b, fleet_key).await;
    check_models(&client, port_a).await;
    stream_remote(&client, port_a).await;
    check_attribution(&ctx_a, &ctx_b).await;
    reject_bearer(&client, port_b).await;
    check_forwarded(&client, port_a).await;
    remove_local(&ctx_a, port_a, port_b, fleet_key).await;
    reject_routes(&client, port_a).await;
    let _ = stop_tx.send(true);
    let _ = task_a.await;
    let _ = task_b.await;
    ctx_a.status.as_ref().unwrap().supervisor.stop_all().await;
    ctx_b.status.as_ref().unwrap().supervisor.stop_all().await;
    let _ = fs::remove_dir_all(&dir_a);
    let _ = fs::remove_dir_all(&dir_b);
}

#[tokio::test]
async fn playground_cors_preflight() {
    let (state_dir, ctx) = make_test_ctx("cors", PathBuf::from("/nonexistent/tesserax"));
    let peer = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 51234);
    let allowed_origin = portal_origin();
    set_playground(&ctx, "0.0.0.0", true).await;
    check_preflight(&ctx, peer, &allowed_origin).await;
    check_unauthorized(&ctx, peer, &allowed_origin).await;
    check_private(&ctx, peer, &allowed_origin).await;
    check_foreign(&ctx, peer).await;
    set_playground(&ctx, "127.0.0.1", false).await;
    check_no_cors(&ctx, peer, &allowed_origin).await;
    let _ = fs::remove_dir_all(&state_dir);
}

async fn set_routes(ctx_a: &ProxyContext, port_a: u16, port_b: u16, fleet_key: &str) {
    // A: loopback, one local LLM, routes to B and off-LAN.
    ctx_a
        .status
        .as_ref()
        .unwrap()
        .supervisor
        .apply_desired(DesiredState {
            settings: DesiredSettings {
                bind: "127.0.0.1".to_string(),
                port: port_a,
                headroom_bytes: 8 * GIB,
                auto_update: true,
                ..Default::default()
            },
            instances: vec![make_instance("aaaa11110001", "local-llm", 1, None)],
            router: Some(RouterSpec {
                key: fleet_key.to_string(),
                routes: vec![
                    RouterRoute {
                        model: "remote-llm".to_string(),
                        workload: "llm".to_string(),
                        realtime: false,
                        addr: format!("127.0.0.1:{port_b}"),
                        machine_id: "mach_b".to_string(),
                    },
                    RouterRoute {
                        model: "off-lan-llm".to_string(),
                        workload: "llm".to_string(),
                        realtime: false,
                        addr: "203.0.113.5:8080".to_string(),
                        machine_id: "mach_evil".to_string(),
                    },
                ],
            }),
            ..Default::default()
        })
        .await;
}

async fn wait_models(client: &Client, port_a: u16, port_b: u16, fleet_key: &str) {
    // Wait for both daemons to start their local models.
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let ok_a = client
                .get(format!("http://127.0.0.1:{port_a}/v1/models"))
                .send()
                .await
                .ok()
                .and_then(|r| r.status().is_success().then_some(r));
            let ok_b = client
                .get(format!("http://127.0.0.1:{port_b}/v1/models"))
                .bearer_auth(fleet_key)
                .send()
                .await
                .ok()
                .and_then(|r| r.status().is_success().then_some(r));
            if let (Some(ra), Some(rb)) = (ok_a, ok_b) {
                let va: Value = ra.json().await.unwrap();
                let vb: Value = rb.json().await.unwrap();
                let has_local = va["data"]
                    .as_array()
                    .is_some_and(|arr| arr.iter().any(|m| m["id"] == "local-llm"));
                let has_remote = vb["data"]
                    .as_array()
                    .is_some_and(|arr| arr.iter().any(|m| m["id"] == "remote-llm"));
                if has_local && has_remote {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for A and B"));
}

async fn check_models(client: &Client, port_a: u16) {
    // A's model list has remote-llm, never off-lan-llm.
    let models_a: Value = client
        .get(format!("http://127.0.0.1:{port_a}/v1/models"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let arr = models_a["data"].as_array().unwrap();
    assert!(
        arr.iter()
            .any(|m| m["id"] == "local-llm" && m["kindling_workload"] == "llm")
    );
    assert!(arr.iter().any(|m| {
        m["id"] == "remote-llm"
            && m["kindling_machine"] == "mach_b"
            && m["kindling_workload"] == "llm"
    }));
    assert!(
        !arr.iter().any(|m| m["id"] == "off-lan-llm"),
        "off-LAN route must be ignored"
    );

    // Forwarded GET /v1/models omits remote routes.
    let models_fwd: Value = client
        .get(format!("http://127.0.0.1:{port_a}/v1/models"))
        .header("X-Kindling-Forwarded", "1")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        !models_fwd["data"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["id"] == "remote-llm")
    );
}

async fn stream_remote(client: &Client, port_a: u16) {
    // Stream `remote-llm` via A, despite A's local LLM.
    let resp = client
        .post(format!("http://127.0.0.1:{port_a}/v1/chat/completions"))
        .json(&json!({"model": "remote-llm", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status().as_u16(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("remote-llm")
    );
    let body = resp.text().await.unwrap();
    assert!(body.contains("\"model\":\"remote-llm\""));
    assert!(body.contains("[DONE]"));
}

async fn check_attribution(ctx_a: &ProxyContext, ctx_b: &ProxyContext) {
    // Metrics land on B (`key_fleet`), not A.
    tokio::time::sleep(Duration::from_millis(150)).await;
    let buckets_a = ctx_a.metrics.prepare_sync_buckets(now_epoch_ms()).await;
    assert!(
        buckets_a.buckets.is_empty(),
        "forwarding proxy must not record local metrics"
    );
    let buckets_b = ctx_b.metrics.prepare_sync_buckets(now_epoch_ms()).await;
    assert_eq!(buckets_b.buckets.len(), 1);
    assert_eq!(buckets_b.buckets[0].by_key.get("key_fleet"), Some(&1));
}

async fn reject_bearer(client: &Client, port_b: u16) {
    // Daemon B rejects wrong bearer with 401.
    let bad_b = client
        .post(format!("http://127.0.0.1:{port_b}/v1/chat/completions"))
        .bearer_auth("kdf_wrong_secret")
        .json(&json!({"model": "remote-llm", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_b.status().as_u16(), 401);
}

async fn check_forwarded(client: &Client, port_a: u16) {
    // A request carrying X-Kindling-Forwarded is NEVER forwarded again.
    let loop_resp = client
        .post(format!("http://127.0.0.1:{port_a}/v1/chat/completions"))
        .header("X-Kindling-Forwarded", "1")
        .json(&json!({"model": "remote-llm", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        loop_resp.status().as_u16(),
        200,
        "when X-Kindling-Forwarded skips remote routes and 1 local candidate exists, it serves locally instead of forwarding to B"
    );
    assert_eq!(
        loop_resp
            .headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("local-llm")
    );
    let _ = loop_resp.text().await;
}

async fn remove_local(ctx_a: &ProxyContext, port_a: u16, port_b: u16, fleet_key: &str) {
    // No local candidates + X-Kindling-Forwarded: 503, never forwarded.
    ctx_a
        .status
        .as_ref()
        .unwrap()
        .supervisor
        .apply_desired(DesiredState {
            settings: DesiredSettings {
                bind: "127.0.0.1".to_string(),
                port: port_a,
                headroom_bytes: 8 * GIB,
                auto_update: true,
                ..Default::default()
            },
            instances: vec![],
            router: Some(RouterSpec {
                key: fleet_key.to_string(),
                routes: vec![RouterRoute {
                    model: "remote-llm".to_string(),
                    workload: "llm".to_string(),
                    realtime: false,
                    addr: format!("127.0.0.1:{port_b}"),
                    machine_id: "mach_b".to_string(),
                }],
            }),
            ..Default::default()
        })
        .await;
}

async fn reject_routes(client: &Client, port_a: u16) {
    let no_loop = client
        .post(format!("http://127.0.0.1:{port_a}/v1/chat/completions"))
        .header("X-Kindling-Forwarded", "1")
        .json(&json!({"model": "remote-llm", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(no_loop.status().as_u16(), 503);

    // Off-LAN route is rejected -> 404 (or not routable).
    let off_lan = client
        .post(format!("http://127.0.0.1:{port_a}/v1/chat/completions"))
        .json(&json!({"model": "off-lan-llm", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(off_lan.status().as_u16(), 404);
}

async fn check_preflight(ctx: &ProxyContext, peer: SocketAddr, allowed_origin: &str) {
    // Portal preflight: 204 with CORS headers, no key.
    let preflight = origin_request(
        ctx,
        peer,
        Method::OPTIONS,
        "/v1/chat/completions",
        allowed_origin,
    )
    .await;
    assert_eq!(preflight.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        preflight
            .headers()
            .get(ACCESS_CONTROL_ALLOW_ORIGIN)
            .and_then(|v| v.to_str().ok()),
        Some(allowed_origin)
    );
    assert_eq!(
        preflight
            .headers()
            .get(ACCESS_CONTROL_ALLOW_METHODS)
            .and_then(|v| v.to_str().ok()),
        Some("GET, POST, OPTIONS")
    );
    assert_eq!(
        preflight
            .headers()
            .get(ACCESS_CONTROL_ALLOW_HEADERS)
            .and_then(|v| v.to_str().ok()),
        Some("authorization, content-type, x-api-key")
    );
    assert_eq!(
        preflight
            .headers()
            .get("access-control-allow-private-network")
            .and_then(|v| v.to_str().ok()),
        Some("true")
    );
    assert_eq!(
        preflight
            .headers()
            .get(ACCESS_CONTROL_MAX_AGE)
            .and_then(|v| v.to_str().ok()),
        Some("600")
    );
    assert_eq!(
        preflight.headers().get(VARY).and_then(|v| v.to_str().ok()),
        Some("Origin")
    );
}

async fn check_unauthorized(ctx: &ProxyContext, peer: SocketAddr, allowed_origin: &str) {
    // Error response (401) from portal origin still receives CORS headers.
    let err_resp = origin_request(ctx, peer, Method::GET, "/v1/models", allowed_origin).await;
    assert_eq!(err_resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        err_resp
            .headers()
            .get(ACCESS_CONTROL_ALLOW_ORIGIN)
            .and_then(|v| v.to_str().ok()),
        Some(allowed_origin)
    );
    assert_eq!(
        err_resp.headers().get(VARY).and_then(|v| v.to_str().ok()),
        Some("Origin")
    );
}

async fn check_private(ctx: &ProxyContext, peer: SocketAddr, allowed_origin: &str) {
    // /kindling/status NEVER gets CORS headers even from portal origin!
    let status_resp =
        origin_request(ctx, peer, Method::GET, "/kindling/status", allowed_origin).await;
    assert_eq!(status_resp.status(), StatusCode::OK);
    assert!(
        status_resp
            .headers()
            .get(ACCESS_CONTROL_ALLOW_ORIGIN)
            .is_none()
    );
}

async fn check_foreign(ctx: &ProxyContext, peer: SocketAddr) {
    // Foreign origins never get CORS headers.
    let foreign_opt = origin_request(
        ctx,
        peer,
        Method::OPTIONS,
        "/v1/models",
        "https://other.example",
    )
    .await;
    assert_ne!(foreign_opt.status(), StatusCode::NO_CONTENT);
    assert!(
        foreign_opt
            .headers()
            .get(ACCESS_CONTROL_ALLOW_ORIGIN)
            .is_none()
    );

    let foreign_get =
        origin_request(ctx, peer, Method::GET, "/health", "https://other.example").await;
    assert!(
        foreign_get
            .headers()
            .get(ACCESS_CONTROL_ALLOW_ORIGIN)
            .is_none()
    );
}

async fn check_no_cors(ctx: &ProxyContext, peer: SocketAddr, allowed_origin: &str) {
    let off_opt = origin_request(ctx, peer, Method::OPTIONS, "/v1/models", allowed_origin).await;
    assert!(off_opt.headers().get(ACCESS_CONTROL_ALLOW_ORIGIN).is_none());

    let off_get = origin_request(ctx, peer, Method::GET, "/v1/models", allowed_origin).await;
    assert_eq!(off_get.status(), StatusCode::OK);
    assert!(off_get.headers().get(ACCESS_CONTROL_ALLOW_ORIGIN).is_none());
}

async fn set_playground(ctx: &ProxyContext, bind: &str, playground: bool) {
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
                realtime: false,
                playground,
                ..Default::default()
            },
            keys: vec![],
            ..Default::default()
        })
        .await;
}

async fn origin_request(
    ctx: &ProxyContext,
    peer: SocketAddr,
    method: Method,
    path: &str,
    origin: &str,
) -> Response<ProxyBody> {
    handle_request(
        ctx.clone(),
        peer,
        empty_req(method, path, &[("origin", origin)]),
    )
    .await
}
