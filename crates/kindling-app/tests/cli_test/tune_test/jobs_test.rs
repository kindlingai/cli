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
