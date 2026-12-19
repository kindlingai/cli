use super::*;

#[test]
fn recipe_vectors() {
    let base = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/recipe_vectors");
    valid_vectors(&base);
    invalid_vectors(&base);
    profile_repos();
    check_serve_types();
    reject_profiles();
    let check = |file: &str| {
        Command::new(env!("CARGO_BIN_EXE_kindling"))
            .args(["recipes", "check"])
            .arg(base.join(file))
            .status()
            .expect("run kindling recipes check")
    };
    assert!(check("ok/builtin-flux2-klein.toml").success());
    assert_eq!(check("bad/serve-vad.toml").code(), Some(1));
}

#[test]
fn nullable_device_free() {
    let json = r#"{"os":"linux","arch":"aarch64","device":"NVIDIA GB10","backend":"cuda","device_arch":"sm_121","driver":"580.95","shares_host_memory":true,"device_memory_gb":128.0,"device_free_gb":null,"host_memory_gb":128.0,"host_available_gb":96.5}"#;
    let probe = parse_machine_json(json, "spark-1".to_string()).expect("parse machine json");
    assert!(probe.supported);
    assert_eq!(probe.device_free_bytes, None);
    assert_eq!(probe.inventory.device_memory_bytes, gb_to_bytes(128.0));
    assert_eq!(probe.host_available_bytes, gb_to_bytes(96.5));
    check_cpu();
    legacy_host();
    discover_machine();
}

#[tokio::test]
async fn metrics_buckets_capped() {
    check_metrics();
    let store = MetricsStore::new();
    let base_s: u64 = 1_700_000_100; // multiple of 300
    fill_buckets(&store, base_s).await;
    let pending = store.pending_buckets().await;
    assert_eq!(pending.len(), MAX_UNSENT_BUCKETS_PER_INSTANCE);
    assert_eq!(pending[0].start, base_s + 10 * 300);
    assert_eq!(pending[0].busy_ms, 120);
    assert_eq!(pending[0].by_key.get("key_1a2b3c4d"), Some(&1));
    let ack_keys: Vec<(String, u64)> = pending
        .iter()
        .map(|b| (b.instance_id.clone(), b.start))
        .collect();
    store.ack_buckets(&ack_keys).await;
    assert!(store.pending_buckets().await.is_empty());
}

#[tokio::test]
async fn proxy_sse_routing() {
    let (state_dir, proxy_port, tesserax, initial) = linked_state("proxy", "aaaa1111bbbb", "alpha");
    let portal = FakePortal::start(initial.clone()).await;
    let (mut daemon, client) =
        start_daemon(&state_dir, &portal.url, &tesserax, proxy_port, "alpha").await;
    check_sse(&client, proxy_port).await;
    check_endpoints(&client, proxy_port).await;

    // Add `beta`: `model` routes, unknown is 404.
    let mut dual = initial;
    dual.instances
        .push(sample_instance("cccc2222dddd", "beta", 1));
    portal.update_desired(dual).await;
    wait_for_models(&client, proxy_port, &["alpha", "beta"]).await;
    route_models(&client, proxy_port).await;
    route_query(&client, proxy_port).await;
    route_multipart(&client, proxy_port).await;
    check_card(&client, proxy_port).await;
    daemon.stop();
    portal.stop();
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn canary_never_leaks() {
    let (state_dir, proxy_port, portal, mut daemon, client) =
        start_linked("privacy", "aaaa3333bbbb", "canary-model").await;
    let sync_before = portal.sync_count().await;
    send_canary(&client, proxy_port).await;
    check_privacy(&portal, sync_before).await;
    let logs = daemon.read_logs();
    assert!(
        !logs.contains("CANARY-7f3a"),
        "privacy violation: daemon log output contained canary!"
    );
    daemon.stop();
    portal.stop();
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn offline_restart_recovers() {
    let (state_dir, proxy_port, tesserax, desired) =
        linked_state("offline", "aaaa4444bbbb", "offline-model");
    let portal = FakePortal::start(desired).await;
    portal.state.lock().await.interval_s = 60;
    let portal_url = portal.url.clone();
    let (mut daemon, client) = start_daemon(
        &state_dir,
        &portal_url,
        &tesserax,
        proxy_port,
        "offline-model",
    )
    .await;
    assert!(state_dir.join("desired.json").exists());
    wait_readiness(&portal).await;

    // Stop daemon and kill the fake portal completely.
    daemon.stop();
    portal.stop();
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Restart daemon while portal is unreachable.
    let mut daemon2 = DaemonProc::spawn(&state_dir, &portal_url, &tesserax);
    wait_for_models(&client, proxy_port, &["offline-model"]).await;
    offline_request(&client, proxy_port).await;
    daemon2.stop();
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn revocation_wipes_state() {
    let (state_dir, proxy_port, portal, mut daemon, client) =
        start_linked("revoke", "aaaa5555bbbb", "revoke-model").await;
    let child_port: u16 = fs::read_to_string(state_dir.join("instances/aaaa5555bbbb/port"))
        .expect("read child port")
        .trim()
        .parse()
        .unwrap();

    // Revoke machine on portal.
    portal.set_revoked(true).await;
    wait_revocation(&state_dir).await;
    check_terminated(&client, child_port).await;
    empty_models(&client, proxy_port).await;
    daemon.stop();
    portal.stop();
    let _ = fs::remove_dir_all(&state_dir);
}

async fn send_canary(client: &Client, proxy_port: u16) {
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

async fn offline_request(client: &Client, proxy_port: u16) {
    let resp = client
        .post(format!("http://127.0.0.1:{proxy_port}/v1/chat/completions"))
        .json(&json!({"model": "offline-model", "messages": []}))
        .send()
        .await
        .expect("offline inference request");
    assert_eq!(resp.status().as_u16(), 200);
}

async fn empty_models(client: &Client, proxy_port: u16) {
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

async fn check_privacy(portal: &FakePortal, sync_before: usize) {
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

async fn wait_readiness(portal: &FakePortal) {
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

async fn wait_revocation(state_dir: &std::path::Path) {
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

async fn check_terminated(client: &Client, child_port: u16) {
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
