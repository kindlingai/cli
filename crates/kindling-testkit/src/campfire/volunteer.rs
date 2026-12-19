use super::*;
pub fn volunteer_bundles(dir: &Path) -> (PathBuf, PathBuf, PathBuf) {
    let fast_bundle = dir.join("fast-bundle");
    let slow_bundle = dir.join("slow-bundle");
    let busy_file = dir.join("owner.busy");

    // ~1.4s script, so a 1s heartbeat fires first.
    write_mock_metal_bundle(
        &fast_bundle,
        r#"#!/bin/sh
echo "starting fast hw test"
sleep 1.4
printf '{"case":"rope_kernel","outcome":"passed"}\n' > "$TESSERA_CASES_REPORT"
exit 0
"#,
    );

    // Slow script sleeps 30s until preempted by owner busy file.
    write_mock_metal_bundle(
        &slow_bundle,
        r#"#!/bin/sh
echo "starting slow hw test"
sleep 30
exit 0
"#,
    );

    (fast_bundle, slow_bundle, busy_file)
}

pub fn volunteer_gate(dir: &Path, busy_file: &Path) -> (HwRunnerArgs, PauseGate, PathBuf, PathBuf) {
    let args = HwRunnerArgs {
        poll_secs: 1,
        heartbeat_secs: 1,
        busy_sustain_secs: 1,
        pause_idle_secs: 0,
        job_timeout_secs: 30,
        ..HwRunnerArgs::default()
    };

    let rules = vec![PauseRule::parse(&format!("file:{}", busy_file.display())).unwrap()];
    let gate = PauseGate::new(
        rules,
        PauseConfig {
            backend: "metal".to_string(),
            idle_dwell: Duration::from_secs(0),
            busy_sustain: Duration::from_secs(1),
            on_error: ErrorPolicy::Pause,
            start_paused: false,
            probe_timeout: Duration::from_secs(2),
        },
    );

    let work_root = dir.join("work");
    let cache_dir = dir.join("cache");
    fs::create_dir_all(&work_root).unwrap();
    fs::create_dir_all(&cache_dir).unwrap();
    (args, gate, work_root, cache_dir)
}

pub async fn run_cycle(
    device_id: &str,
    device: &HardwareDeviceProfile,
    args: &HwRunnerArgs,
    hw_client: &CampfireHwClient,
    gate: &mut PauseGate,
    work_root: &Path,
    cache_dir: &Path,
) -> (CycleOutcome, Duration) {
    let start = std::time::Instant::now();
    let outcome = run_single_volunteer_cycle(
        device_id,
        &["tests".to_string()],
        ExecutorKind::Metal,
        device,
        args,
        hw_client,
        gate,
        work_root,
        cache_dir,
    )
    .await
    .unwrap();
    (outcome, start.elapsed())
}

pub async fn trigger_owner(busy_file: PathBuf) {
    // Cycle 2: busy file mid-job preempts and releases.
    let busy_trigger = busy_file.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(250)).await;
        let _ = fs::write(&busy_trigger, b"owner workload started");
    });
}

pub async fn serve_campfire() -> (String, Client, tokio::task::JoinHandle<()>) {
    let (addr, srv) = spawn_mock_http(|method, path, auth, _body| match (method, path.as_str()) {
        (Method::POST, "/api/cli/key") => {
            if auth.as_deref() == Some("Bearer kdu_test_user_token") {
                (
                    StatusCode::OK,
                    json!({ "key": "eq_minted_key_999", "prefix": "eq_minted_", "handle": "alice" }),
                )
            } else {
                (StatusCode::UNAUTHORIZED, json!({ "error": "unauthorized" }))
            }
        }
        (Method::GET, "/api/me") => {
            if auth.as_deref() == Some("Bearer eq_minted_key_999") {
                (
                    StatusCode::OK,
                    json!({ "id": 7, "login": "alice", "role": "contributor" }),
                )
            } else {
                (StatusCode::UNAUTHORIZED, json!(null))
            }
        }
        (Method::GET, "/api/community") => (
            StatusCode::OK,
            json!({ "contributors": [{ "login": "alice", "pieces": 42 }] }),
        ),
        (Method::GET, "/api/v1/hw/me/runners") => (
            StatusCode::OK,
            json!([{ "id": "dev-1", "class": "metal/applegpu_g16c" }]),
        ),
        _ => (StatusCode::NOT_FOUND, json!({ "error": "not found" })),
    })
    .await;

    let base_url = format!("http://{addr}");
    let client = Client::builder().no_proxy().build().unwrap();
    (base_url, client, srv)
}

pub async fn serve_jobs(
    state: &Arc<Mutex<MockCampfireState>>,
    fast_bundle: PathBuf,
    slow_bundle: PathBuf,
    observe: fn(Option<&str>),
) -> (CampfireHwClient, tokio::task::JoinHandle<()>) {
    let state_srv = Arc::clone(state);
    let fast_path = fast_bundle.clone();
    let slow_path = slow_bundle.clone();

    let (addr, srv) = spawn_mock_http(move |method, path, auth, body| {
        observe(auth.as_deref());
        let mut st = state_srv.lock().unwrap();
        match (method, path.as_str()) {
            (Method::POST, "/api/v1/hw/devices") => {
                st.registered += 1;
                (
                    StatusCode::OK,
                    json!({ "device_id": "dev-42", "class": "metal/applegpu_g16c" }),
                )
            }
            (Method::POST, p) if p.ends_with("/ping") => (StatusCode::OK, json!({ "ok": true })),
            (Method::POST, "/api/v1/hw/claims") => {
                st.claims += 1;
                let (lease_id, bundle) = if st.claims == 1 {
                    ("lease-complete-1", fast_path.clone())
                } else {
                    ("lease-preempt-2", slow_path.clone())
                };
                (
                    StatusCode::OK,
                    json!({
                        "lease": {
                            "lease_id": lease_id,
                            "repo": "kindlingai/tessera",
                            "sha": "0123456789abcdef0123456789abcdef01234567",
                            "suite": "tests",
                            "heartbeat_interval_s": 1,
                            "artifact": {
                                "kind": "local",
                                "local_bundle_dir": bundle
                            }
                        }
                    }),
                )
            }
            (Method::POST, p) if p.ends_with("/heartbeat") => {
                st.heartbeats += 1;
                (StatusCode::OK, json!({ "status": "claimed" }))
            }
            (Method::PUT, p) if p.ends_with("/result") => {
                let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                st.uploaded_results.push(parsed);
                (StatusCode::OK, json!({ "verdict": "pass" }))
            }
            (Method::DELETE, p) if p.starts_with("/api/v1/hw/claims/") => {
                let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                let reason = parsed["reason"].as_str().unwrap_or("").to_string();
                let detail = parsed["detail"].as_str().unwrap_or("").to_string();
                st.releases.push((reason, detail));
                (StatusCode::OK, json!({ "released": true }))
            }
            _ => (StatusCode::NOT_FOUND, json!({ "error": "not found" })),
        }
    })
    .await;

    let base_url = format!("http://{addr}");
    let client = Client::builder().no_proxy().build().unwrap();
    let hw_client = CampfireHwClient::new(base_url, "eq_test_key".to_string(), client);
    (hw_client, srv)
}
