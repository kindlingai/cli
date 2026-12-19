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
    let (hw_client, srv) = serve_jobs(&state, fast_bundle, slow_bundle, |auth| {
        assert_eq!(auth, Some("Bearer eq_test_key"))
    })
    .await;
    let (device, device_id) = register_device(&hw_client).await;
    let (args, mut gate, work_root, cache_dir) = volunteer_gate(&dir, &busy_file);
    let (c1, _) = run_cycle(
        &device_id, &device, &args, &hw_client, &mut gate, &work_root, &cache_dir,
    )
    .await;
    check_completion(&state, c1);
    trigger_owner(busy_file).await;
    let (c2, elapsed) = run_cycle(
        &device_id, &device, &args, &hw_client, &mut gate, &work_root, &cache_dir,
    )
    .await;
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
