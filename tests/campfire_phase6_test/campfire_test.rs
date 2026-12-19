use super::*;

#[tokio::test]
async fn pause_gate_rules() {
    let dir = temp_dir("pause-rules");
    let busy_file = dir.join("busy.flag");
    let gpu_pct = Arc::new(AtomicU8::new(10));
    let running_procs = Arc::new(Mutex::new(Vec::<String>::new()));
    let now_ms = Arc::new(AtomicU64::new(10_000));
    let minute = Arc::new(AtomicU64::new(23 * 60 + 30)); // 23:30
    let mut gate = pause_gate(&busy_file, &gpu_pct, &running_procs, &now_ms, &minute);
    check_hours(&mut gate, &now_ms, &minute).await;
    check_cooldown(&mut gate, &now_ms, &minute).await;
    check_preemption(&mut gate, &now_ms, &gpu_pct).await;
    check_triggers(&mut gate, &now_ms, &gpu_pct, &busy_file, &running_procs).await;
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn pause_http_rule() {
    let mode = Arc::new(AtomicU8::new(0));
    let (mut gate, srv) = http_gate(&mode).await;
    for (response, busy) in [(0, false), (1, true), (2, false), (3, true)] {
        mode.store(response, Ordering::SeqCst);
        assert_eq!(
            gate.evaluate().await.raw_busy,
            busy,
            "HTTP response mode {response}"
        );
    }
    srv.abort();
}

#[test]
fn claims_stay_direct() {
    let dir = temp_dir("campfire-mirror");
    let encoder = recording_encoder(&dir);
    for (command, watch) in [
        (vec!["campfire"], true),
        (vec!["campfire", "encode"], false),
    ] {
        let stdout = run_claim(&dir, &encoder, command);
        check_claim(&dir, &stdout, watch);
    }
    fs::remove_dir_all(dir).unwrap();
}

#[cfg(debug_assertions)]
#[tokio::test]
async fn rejects_cached_encoder() {
    let root = temp_dir("campfire-channel");
    let (mut cmd, server) = cached_encoder(&root).await;
    let out = cmd.output().await.unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("invalid component"));
    assert!(
        cmd.args(["--encoder-version", "old"])
            .status()
            .await
            .unwrap()
            .success()
    );
    server.abort();
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn hw_probe_offline() {
    let dir = temp_dir("hw-probe");
    let busy_file = dir.join("pause.flag");
    let parsed = offline_probe(&dir);
    check_probe(&parsed);
    check_busy(&dir, &busy_file);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn docker_args_cover() {
    check_cuda(&docker_args(1, "cuda", "0", "tests", "aaa"));
    check_rocm(&docker_args(2, "rocm", "renderD128", "tests", "bbb"));
    check_intel(&docker_args(3, "intel", "renderD129", "golden", "ccc"));
}

#[test]
fn builds_k8s_manifest() {
    assert_eq!(default_k8s_gpu_resource("cuda"), Some("nvidia.com/gpu"));
    assert_eq!(default_k8s_gpu_resource("rocm"), Some("amd.com/gpu"));
    assert_eq!(default_k8s_gpu_resource("intel"), Some("gpu.intel.com/xe"));
    let manifest = gpu_manifest();
    check_pod(&manifest);
    check_markers();
    check_arch();
}

#[tokio::test]
async fn metal_runner_results() {
    let dir = temp_dir("metal-runner");
    let bundle_dir = dir.join("bundle");
    let out_dir = dir.join("out");
    let log_path = dir.join("job.log");
    metal_bundle(&bundle_dir);
    let outcome = run_bundle(&bundle_dir, &out_dir, &log_path).await;
    check_result(outcome, &out_dir, &log_path);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn volunteer_loop_lifecycle() {
    let dir = temp_dir("volunteer-loop");
    let (fast_bundle, slow_bundle, busy_file) = volunteer_bundles(&dir);
    let state = Arc::new(Mutex::new(MockCampfireState::default()));
    let (hw_client, srv) = serve_jobs(&state, fast_bundle, slow_bundle).await;
    let (device, device_id) = register_device(&hw_client).await;
    let (args, mut gate, work_root, cache_dir) = volunteer_gate(&dir, &busy_file);
    let c1 = run_cycle(
        &device_id, &device, &args, &hw_client, &mut gate, &work_root, &cache_dir,
    )
    .await;
    check_completion(&state, c1);
    trigger_owner(busy_file).await;
    let started = Instant::now();
    let c2 = run_cycle(
        &device_id, &device, &args, &hw_client, &mut gate, &work_root, &cache_dir,
    )
    .await;
    let elapsed = started.elapsed();
    check_release(&state, c2, elapsed);
    srv.abort();
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn cli_donate_config() {
    let dir = temp_dir("campfire-cli");
    let paths = Paths::with_root(dir.join("state"), InstallMode::User);
    paths.ensure_layout().unwrap();
    let (base_url, client, srv) = serve_campfire().await;
    exchange_credentials(&dir, &client, &base_url).await;
    let key_file = enable_donate(&dir, &paths, &base_url).await;
    check_desired(&paths);
    check_status(&paths, &base_url, &key_file).await;

    // Donate off
    let view_off = configure_local_donate_off(&paths).await.unwrap();
    assert!(!view_off.enabled);
    let status_after = collect_donate_status(&paths).await.unwrap();
    assert!(!status_after.enabled);
    srv.abort();
    let _ = fs::remove_dir_all(&dir);
}

fn volunteer_bundles(dir: &Path) -> (PathBuf, PathBuf, PathBuf) {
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

async fn serve_jobs(
    state: &Arc<Mutex<MockCampfireState>>,
    fast_bundle: PathBuf,
    slow_bundle: PathBuf,
) -> (CampfireHwClient, tokio::task::JoinHandle<()>) {
    let state_srv = Arc::clone(state);
    let fast_path = fast_bundle.clone();
    let slow_path = slow_bundle.clone();

    let (addr, srv) = spawn_mock_http(move |method, path, auth, body| {
        assert_eq!(auth.as_deref(), Some("Bearer eq_test_key"));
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

async fn register_device(hw_client: &CampfireHwClient) -> (HardwareDeviceProfile, String) {
    let device = HardwareDeviceProfile {
        class: "metal/applegpu_g16c".to_string(),
        backend: "metal".to_string(),
        arch: "applegpu_g16c".to_string(),
        name: "Apple M4 Max".to_string(),
        driver: "15.3".to_string(),
        memory_bytes: 64 * (1u64 << 30),
        os: "macos".to_string(),
        cpu_arch: "aarch64".to_string(),
        gpu_spec: "0".to_string(),
        fingerprint: "fp-loop".to_string(),
    };

    let (device_id, _) = hw_client
        .register_device(
            &device,
            "idle",
            "",
            &HwTelemetry {
                gpu_util_pct: Some(2),
                vram_used_mib: Some(128),
            },
        )
        .await
        .unwrap();
    assert_eq!(device_id, "dev-42");
    (device, device_id)
}

fn volunteer_gate(dir: &Path, busy_file: &Path) -> (HwRunnerArgs, PauseGate, PathBuf, PathBuf) {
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

fn check_completion(state: &Mutex<MockCampfireState>, c1: CycleOutcome) {
    assert!(matches!(
        c1,
        CycleOutcome::Executed(JobOutcome::Finished { exit_code: 0, .. })
    ));

    {
        let st = state.lock().unwrap();
        assert_eq!(st.registered, 1);
        assert_eq!(st.claims, 1);
        assert!(st.heartbeats >= 1, "expected at least 1 heartbeat");
        assert_eq!(st.uploaded_results.len(), 1);
        assert_eq!(st.uploaded_results[0]["outcome"], "pass");
        assert_eq!(st.uploaded_results[0]["protocol"], 1);
        assert!(st.releases.is_empty());
    }
}

async fn run_cycle(
    device_id: &str,
    device: &HardwareDeviceProfile,
    args: &HwRunnerArgs,
    hw_client: &CampfireHwClient,
    gate: &mut PauseGate,
    work_root: &Path,
    cache_dir: &Path,
) -> CycleOutcome {
    run_single_volunteer_cycle(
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
    .unwrap()
}

async fn trigger_owner(busy_file: PathBuf) {
    // Cycle 2: busy file mid-job preempts and releases.
    let busy_trigger = busy_file.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(250)).await;
        let _ = fs::write(&busy_trigger, b"owner workload started");
    });
}

fn check_release(state: &Mutex<MockCampfireState>, c2: CycleOutcome, elapsed: Duration) {
    assert!(
        matches!(c2, CycleOutcome::Executed(JobOutcome::Preempted { .. })),
        "expected Preempted, got {c2:?}"
    );
    assert!(
        elapsed < Duration::from_secs(10),
        "preemption took too long ({elapsed:?}), child was not stopped cleanly"
    );

    {
        let st = state.lock().unwrap();
        assert_eq!(st.claims, 2);
        assert_eq!(
            st.uploaded_results.len(),
            1,
            "preempted job must not upload result"
        );
        assert_eq!(st.releases.len(), 1);
        assert_eq!(st.releases[0].0, "preempted_by_owner");
    }
}

async fn serve_campfire() -> (String, Client, tokio::task::JoinHandle<()>) {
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

async fn exchange_credentials(dir: &Path, client: &Client, base_url: &str) {
    // Direct kdu_* exchange helper
    let exchanged = exchange_cli_token(client, base_url, "kdu_test_user_token")
        .await
        .unwrap();
    assert_eq!(exchanged.key, "eq_minted_key_999");
    assert_eq!(exchanged.handle.as_deref(), Some("alice"));

    // Persist credentials.json round-trip
    let cred_path = dir.join("credentials.json");
    save_credentials_file(
        &cred_path,
        &UserCredentials {
            token: Some("kdu_test_user_token".to_string()),
            campfire_key: Some(exchanged.key.clone()),
            campfire_handle: exchanged.handle.clone(),
            ..UserCredentials::default()
        },
    )
    .unwrap();
    let loaded = load_credentials_file(&cred_path).unwrap().unwrap();
    assert_eq!(loaded.campfire_key.as_deref(), Some("eq_minted_key_999"));
}

async fn enable_donate(dir: &Path, paths: &Paths, base_url: &str) -> PathBuf {
    // Standalone donate on -> local.toml -> status -> off
    let key_file = dir.join("campfire.key");
    fs::write(&key_file, "eq_minted_key_999\n").unwrap();

    let (view_on, warn) = configure_local_donate_on(
        paths,
        75,
        Some("22:00-06:00"),
        30,
        Some(base_url),
        Some(&key_file),
    )
    .await
    .unwrap();
    assert!(warn.is_none());
    assert!(view_on.enabled);
    assert_eq!(view_on.pct, Some(75));
    assert_eq!(view_on.hours.as_deref(), Some("22:00-06:00"));
    assert_eq!(view_on.cache_gb, Some(30));
    assert!(view_on.key_cached);
    key_file
}

fn check_desired(paths: &Paths) {
    // Verify local.toml compiles into DesiredState.donate
    let local_cfg = load_local_config(paths).unwrap().unwrap();
    let desired = local_cfg.to_desired_state(64 * (1u64 << 30), true);
    let desired_donate = desired
        .donate
        .expect("local.toml should populate DesiredDonate");
    assert_eq!(desired_donate.pct, 75);
    assert_eq!(desired_donate.cache_gb, 30);
    assert_eq!(desired_donate.hours.unwrap().start_min, 22 * 60);
}

async fn check_status(paths: &Paths, base_url: &str, key_file: &Path) {
    // Campfire status report against mock API
    let status = collect_campfire_status(paths, Some(base_url), Some(key_file))
        .await
        .unwrap();
    assert!(status.authenticated);
    assert_eq!(status.handle.as_deref(), Some("alice"));
    assert_eq!(status.uploaded_pieces, Some(42));
    assert_eq!(status.registered_hw_runners, 1);
    assert!(status.donate.enabled);
}
