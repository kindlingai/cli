use super::*;

#[tokio::test]
async fn pickup_streams_events() {
    let state_dir = temp_state_dir("pickup");
    let proxy_port = pick_free_port();
    let tune_log = state_dir.join("tune-args.log");
    let job: DesiredTuneJob = sample_tune_job("tr_pickup_01", "qwen-tune", false);
    let portal = tune_portal(proxy_port, job).await;
    let daemon = start_pickup(&state_dir, &portal, &tune_log);
    wait_finish(&portal, &daemon, 15).await;
    wait_terminal(&portal).await;

    // Verify recipe.toml was written to <state_dir>/tune/<run_id>/recipe.toml.
    assert!(state_dir.join("tune/tr_pickup_01/recipe.toml").is_file());
    check_tune_args(&tune_log);
    check_frames(&portal).await;
    check_report(&portal).await;
    drop(daemon);
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn json_job_overlay() {
    let state_dir = temp_state_dir("json-job");
    let tune_log = state_dir.join("tune-args.log");
    let flat = serde_json::json!({
        "name": "json-tune",
        "weights": { "hf": "kindlingai/json-tune@0123456789abcdef0123456789abcdef01234567" },
        "serve": { "task": "generate", "served_model_name": "json-tune" },
    });
    let mut job: DesiredTuneJob = sample_tune_job("tr_json_01", "json-tune", false);
    job.recipe_toml = String::new();
    job.recipe_json = Some(kindling_core::recipe::model_json(&flat, "llm", "default").unwrap());
    let portal = tune_portal(pick_free_port(), job.clone()).await;

    // The daemon binary's engine is too old for JSON.
    fs::write(state_dir.join("token"), format!("{TEST_TOKEN}\n")).unwrap();
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    let wrapper =
        fake_tesserax_wrapper(&state_dir, &[("FAKE_TUNE_LOG", tune_log.to_str().unwrap())]);
    let sup = test_supervisor(&paths, wrapper, "0.8.20", 128 * GIB, 500 * GIB);
    let tune = TuneManager::new(sup, reqwest::Client::new(), portal.url.clone());
    tune.apply_desired(Some(job)).await;
    let done = wait_for(Duration::from_secs(15), || async {
        !portal.finish_payloads().await.is_empty()
    })
    .await;
    assert!(done, "expected /finish");

    let fin = &portal.finish_payloads().await[0];
    assert_eq!(fin["status"], "completed");
    assert!(fin.get("overlay_toml").is_none());
    let overlay: Value = serde_json::from_str(fin["overlay_json"].as_str().unwrap()).unwrap();
    assert_eq!(overlay["lower"]["shape"][0][0], "gemm_q4:bm");
    assert!(state_dir.join("tune/tr_json_01/model.json").is_file());
    assert!(!state_dir.join("tune/tr_json_01/recipe.toml").exists());
    let args = fs::read_to_string(&tune_log).unwrap();
    assert!(
        args.contains("overlay.json") && !args.contains("--profile"),
        "{args}"
    );
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn pause_auto_resumes() {
    let state_dir = temp_state_dir("quiesce");
    let proxy_port = pick_free_port();
    let inst = sample_instance("inst00000001", "serve-model", 1);
    let env = [("FAKE_TUNE_DELAY_MS", "350")];
    let (portal, daemon) = start_serving(&state_dir, proxy_port, &inst, &env).await;
    let job: DesiredTuneJob = sample_tune_job("tr_quiesce_01", "serve-model", true);
    dispatch_tune(&portal, proxy_port, inst, job).await;
    wait_paused(&portal, &daemon).await;
    wait_finish(&portal, &daemon, 15).await;
    wait_resumed(&portal, &daemon).await;
    drop(daemon);
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn no_pause_keeps() {
    let state_dir = temp_state_dir("no-quiesce");
    let proxy_port = pick_free_port();
    let inst = sample_instance("inst00000002", "keep-alive-model", 1);
    let env = [("FAKE_TUNE_DELAY_MS", "300")];
    let (portal, daemon) = start_serving(&state_dir, proxy_port, &inst, &env).await;
    let sync_before_tune = portal.sync_payloads().await.len();
    let job: DesiredTuneJob = sample_tune_job("tr_no_pause_01", "keep-alive-model", false);
    dispatch_tune(&portal, proxy_port, inst, job).await;
    wait_finish(&portal, &daemon, 15).await;
    check_uninterrupted(&portal, sync_before_tune).await;
    drop(daemon);
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn remote_cancel_resumes() {
    let state_dir = temp_state_dir("cancel");
    let proxy_port = pick_free_port();
    let inst = sample_instance("inst00000003", "cancel-model", 1);
    let env = [("FAKE_TUNE_MODE", "slow"), ("FAKE_TUNE_DELAY_MS", "50")];
    let (portal, daemon) = start_serving(&state_dir, proxy_port, &inst, &env).await;
    let job: DesiredTuneJob = sample_tune_job("tr_cancel_01", "cancel-model", true);
    dispatch_tune(&portal, proxy_port, inst, job).await;
    wait_trying(&portal, &daemon).await;

    // Send remote cancel over WS!
    assert!(portal.send_ws_cancel().await, "failed to send WS cancel");

    // Verify /finish reports status="cancelled" with no overlay_toml.
    wait_finish(&portal, &daemon, 10).await;
    let fin = &portal.finish_payloads().await[0];
    assert_eq!(fin.get("status").and_then(Value::as_str), Some("cancelled"));
    assert!(fin.get("overlay_toml").is_none());
    check_cancelled(&portal).await;
    wait_restart(&portal).await;
    drop(daemon);
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn reconnects_and_retries() {
    let state_dir = temp_state_dir("rr");
    let proxy_port = pick_free_port();
    let job: DesiredTuneJob = sample_tune_job("tr_retry_01", "retry-model", false);
    let portal = tune_portal(proxy_port, job).await;
    let daemon = start_retry(&state_dir, &portal).await;
    wait_finish(&portal, &daemon, 20).await;
    wait_terminal(&portal).await;
    assert!(
        portal.ws_connections().await >= 2,
        "expected WS to reconnect after first connection dropped"
    );
    let fin = &portal.finish_payloads().await[0];
    assert_eq!(fin.get("status").and_then(Value::as_str), Some("completed"));
    assert_eq!(fin.get("verdict").and_then(Value::as_str), Some("proven"));
    drop(daemon);
    let _ = fs::remove_dir_all(&state_dir);
}
