use super::*;

#[tokio::test]
async fn pickup_streams_events() {
    let state_dir = temp_state_dir("pickup");
    let proxy_port = pick_free_port();
    let tune_log = state_dir.join("tune-args.log");

    let initial = DesiredState {
        settings: DesiredSettings {
            bind: "127.0.0.1".to_string(),
            port: proxy_port,
            ..Default::default()
        },
        tune: Some(sample_tune_job("tr_pickup_01", "qwen-tune", false)),
        ..Default::default()
    };
    let portal = MockTunePortal::start(initial).await;
    let fake_tx = fake_tesserax_bin();

    let daemon = DaemonProc::spawn(
        &state_dir,
        &portal.url,
        &fake_tx,
        &[
            (
                "FAKE_FETCH_STDERR",
                "download kindlingai/qwen-tune 512 B/1024 B 50%",
            ),
            ("FAKE_TUNE_DELAY_MS", "25"),
            ("FAKE_TUNE_LOG", tune_log.to_str().unwrap()),
        ],
    );

    let finished = wait_for(Duration::from_secs(15), || async {
        !portal.finish_payloads().await.is_empty()
    })
    .await;
    assert!(
        finished,
        "expected /finish POST; logs:\n{}",
        daemon.read_logs()
    );

    // Wait briefly for final WS frame flush.
    let saw_ws_finished = wait_for(Duration::from_secs(5), || async {
        portal
            .ws_frames()
            .await
            .iter()
            .any(|f| f.get("type").and_then(Value::as_str) == Some("finished"))
    })
    .await;
    assert!(saw_ws_finished, "expected WS finished frame");

    // Verify recipe.toml was written to <state_dir>/tune/<run_id>/recipe.toml.
    assert!(state_dir.join("tune/tr_pickup_01/recipe.toml").is_file());

    // Verify CLI flags passed to `tesserax tune`.
    let args_logged = fs::read_to_string(&tune_log).expect("read tune args log");
    assert!(
        args_logged.contains("--events-jsonl"),
        "args: {args_logged}"
    );
    assert!(args_logged.contains("--output"), "args: {args_logged}");
    assert!(args_logged.contains("journal="), "args: {args_logged}");
    assert!(args_logged.contains("--regime auto"), "args: {args_logged}");
    assert!(
        args_logged.contains("--stages rules,launch,shape"),
        "args: {args_logged}"
    );
    assert!(
        args_logged.contains("--max-trials 10"),
        "args: {args_logged}"
    );
    assert!(
        args_logged.contains("max_seconds=300"),
        "args: {args_logged}"
    );
    assert!(
        args_logged.contains("allow_lossy=false"),
        "args: {args_logged}"
    );

    // WS frames: status, fetch_progress, monotonic seq events, finished.
    let frames = portal.ws_frames().await;
    assert!(
        frames.iter().any(|f| {
            f.get("type").and_then(Value::as_str) == Some("status")
                && f.get("status").and_then(Value::as_str) == Some("fetching")
        }),
        "missing fetching status frame: {frames:?}"
    );
    assert!(
        frames.iter().any(|f| {
            f.get("type").and_then(Value::as_str) == Some("fetch_progress")
                && f.get("total").and_then(Value::as_u64) == Some(1024)
        }),
        "missing fetch_progress frame: {frames:?}"
    );

    let event_frames: Vec<&Value> = frames
        .iter()
        .filter(|f| f.get("type").and_then(Value::as_str) == Some("event"))
        .collect();
    let kinds: Vec<&str> = event_frames
        .iter()
        .filter_map(|f| f.get("kind").and_then(Value::as_str))
        .collect();
    for expected in [
        "init",
        "phase",
        "baseline",
        "stage_start",
        "trying",
        "trial",
        "stage_done",
        "done",
    ] {
        assert!(
            kinds.contains(&expected),
            "missing event kind {expected}; got {kinds:?}"
        );
    }
    let seqs: Vec<u64> = event_frames
        .iter()
        .filter_map(|f| f.get("seq").and_then(Value::as_u64))
        .collect();
    for (idx, seq) in seqs.iter().enumerate() {
        assert_eq!(*seq, (idx as u64) + 1, "expected monotonic seqs: {seqs:?}");
    }

    let ws_fin = frames
        .iter()
        .find(|f| f.get("type").and_then(Value::as_str) == Some("finished"))
        .unwrap();
    assert_eq!(
        ws_fin.get("status").and_then(Value::as_str),
        Some("completed")
    );
    assert_eq!(
        ws_fin.get("verdict").and_then(Value::as_str),
        Some("proven")
    );
    assert_eq!(
        ws_fin.get("auto_applied").and_then(Value::as_bool),
        Some(true)
    );

    // Verify /finish payload.
    let finish_list = portal.finish_payloads().await;
    assert_eq!(finish_list.len(), 1);
    let fin = &finish_list[0];
    assert_eq!(fin.get("status").and_then(Value::as_str), Some("completed"));
    assert_eq!(fin.get("verdict").and_then(Value::as_str), Some("proven"));
    assert_eq!(
        fin.get("primary_gain_pct").and_then(Value::as_f64),
        Some(12.5)
    );
    assert_eq!(fin.get("evaluated_trials").and_then(Value::as_u64), Some(2));
    assert_eq!(fin.get("skipped_trials").and_then(Value::as_u64), Some(0));
    assert_eq!(
        fin.get("base_hash").and_then(Value::as_str),
        Some("basehash123")
    );
    assert_eq!(
        fin.get("schema_hash").and_then(Value::as_str),
        Some("schemahash456")
    );
    assert_eq!(fin.get("chip").and_then(Value::as_str), Some("sm_121"));
    assert!(
        fin.get("overlay_toml")
            .and_then(Value::as_str)
            .is_some_and(|s| s.contains("gemm_q4:bm"))
    );
    assert!(fin.get("overlay_json").is_some_and(Value::is_object));
    assert!(fin.get("scorecard").is_some_and(Value::is_array));
    assert!(fin.get("wins").is_some_and(Value::is_array));
    assert!(fin.get("guard_stats").is_some_and(Value::is_object));

    drop(daemon);
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn pause_auto_resumes() {
    let state_dir = temp_state_dir("quiesce");
    let proxy_port = pick_free_port();
    let inst = sample_instance("inst00000001", "serve-model", 1);

    let initial = DesiredState {
        settings: DesiredSettings {
            bind: "127.0.0.1".to_string(),
            port: proxy_port,
            ..Default::default()
        },
        instances: vec![inst.clone()],
        ..Default::default()
    };
    let portal = MockTunePortal::start(initial).await;
    let fake_tx = fake_tesserax_bin();
    let daemon = DaemonProc::spawn(
        &state_dir,
        &portal.url,
        &fake_tx,
        &[("FAKE_TUNE_DELAY_MS", "350")],
    );

    // Wait for serving instance to come up Running.
    let became_running = wait_for(Duration::from_secs(15), || async {
        let syncs = portal.sync_payloads().await;
        latest_instance_state(&syncs, "inst00000001").as_deref() == Some("running")
    })
    .await;
    assert!(
        became_running,
        "instance did not reach running; logs:\n{}",
        daemon.read_logs()
    );

    // Dispatch tune with pause_running = true while keeping inst in desired.instances.
    portal
        .update_desired(DesiredState {
            settings: DesiredSettings {
                bind: "127.0.0.1".to_string(),
                port: proxy_port,
                ..Default::default()
            },
            instances: vec![inst.clone()],
            tune: Some(sample_tune_job("tr_quiesce_01", "serve-model", true)),
            ..Default::default()
        })
        .await;

    // Tune stops the serving instance and sync reports `tune`.
    let saw_paused = wait_for(Duration::from_secs(10), || async {
        let syncs = portal.sync_payloads().await;
        syncs.iter().any(|s| {
            let tune_active = s
                .get("tune")
                .and_then(|t| t.get("run_id"))
                .and_then(Value::as_str)
                == Some("tr_quiesce_01");
            let inst_running = s
                .get("instances")
                .and_then(Value::as_array)
                .is_some_and(|arr| {
                    arr.iter().any(|i| {
                        i.get("instance_id").and_then(Value::as_str) == Some("inst00000001")
                            && i.get("state").and_then(Value::as_str) == Some("running")
                    })
                });
            tune_active && !inst_running
        })
    })
    .await;
    assert!(
        saw_paused,
        "expected serving instance to be paused while tune ran; logs:\n{}",
        daemon.read_logs()
    );

    // Wait for tune to finish.
    let finished = wait_for(Duration::from_secs(15), || async {
        !portal.finish_payloads().await.is_empty()
    })
    .await;
    assert!(
        finished,
        "expected tune /finish; logs:\n{}",
        daemon.read_logs()
    );

    // The paused instance must resume to `running` after tune.
    let resumed = wait_for(Duration::from_secs(15), || async {
        let syncs = portal.sync_payloads().await;
        latest_instance_state(&syncs, "inst00000001").as_deref() == Some("running")
            && syncs.last().and_then(|s| s.get("tune")).is_none()
    })
    .await;
    assert!(
        resumed,
        "expected instance to auto-resume after tune finished; logs:\n{}",
        daemon.read_logs()
    );

    drop(daemon);
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn no_pause_keeps() {
    let state_dir = temp_state_dir("no-quiesce");
    let proxy_port = pick_free_port();
    let inst = sample_instance("inst00000002", "keep-alive-model", 1);

    let initial = DesiredState {
        settings: DesiredSettings {
            bind: "127.0.0.1".to_string(),
            port: proxy_port,
            ..Default::default()
        },
        instances: vec![inst.clone()],
        ..Default::default()
    };
    let portal = MockTunePortal::start(initial).await;
    let fake_tx = fake_tesserax_bin();
    let daemon = DaemonProc::spawn(
        &state_dir,
        &portal.url,
        &fake_tx,
        &[("FAKE_TUNE_DELAY_MS", "300")],
    );

    let became_running = wait_for(Duration::from_secs(15), || async {
        let syncs = portal.sync_payloads().await;
        latest_instance_state(&syncs, "inst00000002").as_deref() == Some("running")
    })
    .await;
    assert!(became_running, "instance did not start");

    let sync_before_tune = portal.sync_payloads().await.len();
    portal
        .update_desired(DesiredState {
            settings: DesiredSettings {
                bind: "127.0.0.1".to_string(),
                port: proxy_port,
                ..Default::default()
            },
            instances: vec![inst],
            tune: Some(sample_tune_job("tr_no_pause_01", "keep-alive-model", false)),
            ..Default::default()
        })
        .await;

    let finished = wait_for(Duration::from_secs(15), || async {
        !portal.finish_payloads().await.is_empty()
    })
    .await;
    assert!(
        finished,
        "tune did not finish; logs:\n{}",
        daemon.read_logs()
    );

    // Post-dispatch syncs must still show inst00000002 running.
    let syncs = portal.sync_payloads().await;
    let after_dispatch = &syncs[sync_before_tune..];
    assert!(
        after_dispatch.iter().all(|s| {
            s.get("instances")
                .and_then(Value::as_array)
                .is_some_and(|arr| {
                    arr.iter().any(|i| {
                        i.get("instance_id").and_then(Value::as_str) == Some("inst00000002")
                            && i.get("state").and_then(Value::as_str) == Some("running")
                    })
                })
        }),
        "expected instance to remain running with pause_running=false"
    );

    drop(daemon);
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn remote_cancel_resumes() {
    let state_dir = temp_state_dir("cancel");
    let proxy_port = pick_free_port();
    let inst = sample_instance("inst00000003", "cancel-model", 1);

    let initial = DesiredState {
        settings: DesiredSettings {
            bind: "127.0.0.1".to_string(),
            port: proxy_port,
            ..Default::default()
        },
        instances: vec![inst.clone()],
        ..Default::default()
    };
    let portal = MockTunePortal::start(initial).await;
    let fake_tx = fake_tesserax_bin();
    let daemon = DaemonProc::spawn(
        &state_dir,
        &portal.url,
        &fake_tx,
        &[("FAKE_TUNE_MODE", "slow"), ("FAKE_TUNE_DELAY_MS", "50")],
    );

    let became_running = wait_for(Duration::from_secs(15), || async {
        let syncs = portal.sync_payloads().await;
        latest_instance_state(&syncs, "inst00000003").as_deref() == Some("running")
    })
    .await;
    assert!(became_running, "instance did not start");

    portal
        .update_desired(DesiredState {
            settings: DesiredSettings {
                bind: "127.0.0.1".to_string(),
                port: proxy_port,
                ..Default::default()
            },
            instances: vec![inst],
            tune: Some(sample_tune_job("tr_cancel_01", "cancel-model", true)),
            ..Default::default()
        })
        .await;

    // Wait for the slow tune's `trying` WS event.
    let saw_trying = wait_for(Duration::from_secs(15), || async {
        portal.ws_frames().await.iter().any(|f| {
            f.get("type").and_then(Value::as_str) == Some("event")
                && f.get("kind").and_then(Value::as_str) == Some("trying")
        })
    })
    .await;
    assert!(
        saw_trying,
        "expected trying event over WS; logs:\n{}",
        daemon.read_logs()
    );

    // Send remote cancel over WS!
    assert!(portal.send_ws_cancel().await, "failed to send WS cancel");

    // Verify /finish reports status="cancelled" with no overlay_toml.
    let finished = wait_for(Duration::from_secs(10), || async {
        !portal.finish_payloads().await.is_empty()
    })
    .await;
    assert!(
        finished,
        "expected /finish after cancel; logs:\n{}",
        daemon.read_logs()
    );

    let fin = &portal.finish_payloads().await[0];
    assert_eq!(fin.get("status").and_then(Value::as_str), Some("cancelled"));
    assert!(fin.get("overlay_toml").is_none());

    // /finish posts before the terminal frame, so await frame.
    wait_for(Duration::from_secs(10), || async {
        portal
            .ws_frames()
            .await
            .iter()
            .any(|f| f.get("type").and_then(Value::as_str) == Some("finished"))
    })
    .await;
    let frames = portal.ws_frames().await;
    assert!(
        frames.iter().any(|f| {
            f.get("type").and_then(Value::as_str) == Some("event")
                && f.get("kind").and_then(Value::as_str) == Some("cancelled")
        }),
        "expected cancelled event frame on WS: {frames:?}"
    );
    assert!(
        frames.iter().any(|f| {
            f.get("type").and_then(Value::as_str) == Some("finished")
                && f.get("status").and_then(Value::as_str) == Some("cancelled")
        }),
        "expected finished(cancelled) frame on WS: {frames:?}"
    );

    // Paused instance must resume automatically after cancel!
    let resumed = wait_for(Duration::from_secs(15), || async {
        let syncs = portal.sync_payloads().await;
        latest_instance_state(&syncs, "inst00000003").as_deref() == Some("running")
    })
    .await;
    assert!(resumed, "expected paused instance to resume after cancel");

    drop(daemon);
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn reconnects_and_retries() {
    let state_dir = temp_state_dir("rr");
    let proxy_port = pick_free_port();

    let initial = DesiredState {
        settings: DesiredSettings {
            bind: "127.0.0.1".to_string(),
            port: proxy_port,
            ..Default::default()
        },
        tune: Some(sample_tune_job("tr_retry_01", "retry-model", false)),
        ..Default::default()
    };
    let portal = MockTunePortal::start(initial).await;
    {
        let mut st = portal.state.lock().await;
        st.drop_first_ws_after_init = true;
        st.finish_fail_first_n = 2;
    }

    let fake_tx = fake_tesserax_bin();
    let daemon = DaemonProc::spawn(
        &state_dir,
        &portal.url,
        &fake_tx,
        &[("FAKE_TUNE_DELAY_MS", "350")],
    );

    // Survive WS disconnect and two /finish retries.
    let finished = wait_for(Duration::from_secs(20), || async {
        !portal.finish_payloads().await.is_empty()
    })
    .await;
    assert!(
        finished,
        "expected /finish to succeed after retries; logs:\n{}",
        daemon.read_logs()
    );

    let saw_ws_finished = wait_for(Duration::from_secs(5), || async {
        portal
            .ws_frames()
            .await
            .iter()
            .any(|f| f.get("type").and_then(Value::as_str) == Some("finished"))
    })
    .await;
    assert!(
        saw_ws_finished,
        "expected WS finished frame after reconnect"
    );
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
