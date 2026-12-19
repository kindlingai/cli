use kindling::proto::DesiredInstance;
pub(crate) use kindling_testkit::tune::*;
use kindling_testkit::{DaemonProc, fake_tesserax_bin};
use serde_json::Value;
use std::fs;
use std::path::Path;
use std::time::Duration;
pub async fn start_serving(
    dir: &Path,
    port: u16,
    inst: &DesiredInstance,
    env: &[(&str, &str)],
) -> (MockTunePortal, DaemonProc) {
    let portal = MockTunePortal::start(tune_state(port, vec![inst.clone()], None)).await;
    let daemon = launch_daemon(dir, &portal.url, &fake_tesserax_bin(), env);
    let running = wait_for(Duration::from_secs(15), || async {
        let syncs = portal.sync_payloads().await;
        latest_instance_state(&syncs, &inst.instance_id).as_deref() == Some("running")
    })
    .await;
    assert!(
        running,
        "{} did not reach running\n{}",
        inst.instance_id,
        daemon.read_logs()
    );
    (portal, daemon)
}

pub async fn wait_finish(portal: &MockTunePortal, daemon: &DaemonProc, seconds: u64) {
    let finished = wait_for(Duration::from_secs(seconds), || async {
        !portal.finish_payloads().await.is_empty()
    })
    .await;
    assert!(finished, "expected /finish\n{}", daemon.read_logs());
}

pub async fn wait_terminal(portal: &MockTunePortal) {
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
}

pub fn check_tune_args(tune_log: &Path) {
    // Verify CLI flags passed to `tesserax tune`.
    let args_logged = fs::read_to_string(tune_log).expect("read tune args log");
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
}

pub async fn check_frames(portal: &MockTunePortal) {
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
}

pub async fn check_report(portal: &MockTunePortal) {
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
}

pub async fn wait_paused(portal: &MockTunePortal, daemon: &DaemonProc) {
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
}

pub async fn wait_resumed(portal: &MockTunePortal, daemon: &DaemonProc) {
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
}

pub async fn check_uninterrupted(portal: &MockTunePortal, sync_before_tune: usize) {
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
}

pub async fn wait_trying(portal: &MockTunePortal, daemon: &DaemonProc) {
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
}

pub async fn check_cancelled(portal: &MockTunePortal) {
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
}

pub async fn wait_restart(portal: &MockTunePortal) {
    // Paused instance must resume automatically after cancel!
    let resumed = wait_for(Duration::from_secs(15), || async {
        let syncs = portal.sync_payloads().await;
        latest_instance_state(&syncs, "inst00000003").as_deref() == Some("running")
    })
    .await;
    assert!(resumed, "expected paused instance to resume after cancel");
}
