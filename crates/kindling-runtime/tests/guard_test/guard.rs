use kindling_core::proto::{DesiredInstance, DesiredState, InstanceReason, InstanceState};
use kindling_local::paths::Paths;
use kindling_runtime::guard::GIB;
use kindling_runtime::supervisor::Supervisor;
pub(crate) use kindling_testkit::guard::*;
use serde_json::Value;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
pub async fn check_capacity(sup: &Supervisor, first_id: &str, second_id: &str) {
    let statuses = sup.statuses().await;
    let first = statuses.iter().find(|s| s.instance_id == first_id).unwrap();
    let second = statuses
        .iter()
        .find(|s| s.instance_id == second_id)
        .unwrap();

    assert!(
        matches!(
            first.state,
            InstanceState::Fetching | InstanceState::Loading | InstanceState::Running
        ),
        "first instance should be admitted, got {:?}",
        first.state
    );
    assert_eq!(second.state, InstanceState::Failed);
    assert_eq!(second.reason, Some(InstanceReason::NoFit));
}

pub async fn expect_failure(sup: &Supervisor, reason: InstanceReason) {
    let statuses = sup.statuses().await;
    assert_eq!(statuses.len(), 1);
    assert_eq!(statuses[0].state, InstanceState::Failed);
    assert_eq!(statuses[0].reason, Some(reason));
}

pub fn check_budget_log(paths: &Paths) {
    assert!(
        !paths.instance_port_file("aaaa11110001").exists(),
        "tesserax serve must not spawn when admission fails"
    );
    assert!(paths.halted_file().exists());
    let log_path = paths.instance_log_file("aaaa11110001");
    assert!(
        log_path.exists(),
        "budget_exceeded refusal must create instance log"
    );
    let log_mode = fs::metadata(&log_path).unwrap().permissions().mode() & 0o777;
    assert_eq!(log_mode, 0o644);
    let log_text = fs::read_to_string(&log_path).unwrap();
    assert!(log_text.contains("budget_exceeded"), "log: {log_text}");
    assert!(log_text.contains("need="), "log: {log_text}");
    assert!(log_text.contains("budget="), "log: {log_text}");
}

pub async fn wait_recovery(sup: &Arc<Supervisor>, paths: &Paths) -> bool {
    let mut saw_backoff = false;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let status = &sup.statuses().await[0];
            if status.state == InstanceState::Running {
                assert_eq!(status.reason, None);
                break;
            }
            if status.reason == Some(InstanceReason::Crashed) {
                assert_eq!(status.state, InstanceState::Loading);
                assert!(!paths.halted_file().exists());
                saw_backoff = true;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("retry did not recover"));
    saw_backoff
}

pub async fn trigger_watchdog(mem_reader: &MockMemoryReader, sup: &Arc<Supervisor>) {
    // Drop below 4 GiB until the newest instance is evicted.
    mem_reader.set(2 * GIB);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let statuses = sup.statuses().await;
            let newer_st = statuses
                .iter()
                .find(|s| s.instance_id == "aaaa33330002")
                .unwrap();
            if newer_st.state == InstanceState::Stopped {
                assert_eq!(newer_st.reason, Some(InstanceReason::LowMemory));
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for watchdog to stop newest instance"));

    // Raise memory immediately so the older instance stays alive.
    mem_reader.set(32 * GIB);
    tokio::time::sleep(Duration::from_millis(120)).await;
}

pub async fn check_eviction(sup: &Arc<Supervisor>, paths: &Paths) {
    let statuses = sup.statuses().await;
    let older_st = statuses
        .iter()
        .find(|s| s.instance_id == "aaaa33330001")
        .unwrap();
    let newer_st = statuses
        .iter()
        .find(|s| s.instance_id == "aaaa33330002")
        .unwrap();
    assert!(
        matches!(
            older_st.state,
            InstanceState::Fetching | InstanceState::Loading | InstanceState::Running
        ),
        "older instance must remain active, got {:?}",
        older_st.state
    );
    assert_eq!(newer_st.state, InstanceState::Stopped);
    assert_eq!(newer_st.reason, Some(InstanceReason::LowMemory));

    // Verify halted.json recorded `aaaa33330002` at start_seq 1.
    let halted_raw = fs::read_to_string(paths.halted_file()).expect("read halted.json");
    let halted_val: Value = serde_json::from_str(&halted_raw).unwrap();
    assert_eq!(halted_val["aaaa33330002"]["start_seq"], 1);
    assert_eq!(halted_val["aaaa33330002"]["reason"], "low_memory");
}

pub async fn check_halted(sup: &Arc<Supervisor>, both: DesiredState) {
    // Re-applying SAME start_seq = 1 must NOT restart `aaaa33330002`.
    sup.apply_desired(both).await;
    let statuses_after_same = sup.statuses().await;
    let newer_same = statuses_after_same
        .iter()
        .find(|s| s.instance_id == "aaaa33330002")
        .unwrap();
    assert_eq!(newer_same.state, InstanceState::Stopped);
    assert_eq!(newer_same.reason, Some(InstanceReason::LowMemory));
}

pub async fn retry_newer(
    sup: &Arc<Supervisor>,
    paths: &Paths,
    older: DesiredInstance,
    newer: DesiredInstance,
) {
    // Bumping start_seq to 2 allows the reconciler to restart `aaaa33330002`.
    let _ = fs::remove_file(paths.instance_port_file("aaaa33330002"));
    let mut newer = newer;
    newer.start_seq = 2;
    sup.apply_desired(desired_state(8 * GIB, vec![older, newer]))
        .await;
    wait_for_port_file(paths, "aaaa33330002").await;

    let statuses_restarted = sup.statuses().await;
    let newer_restarted = statuses_restarted
        .iter()
        .find(|s| s.instance_id == "aaaa33330002")
        .unwrap();
    assert!(matches!(
        newer_restarted.state,
        InstanceState::Fetching | InstanceState::Loading | InstanceState::Running
    ));
}

pub async fn check_weights(sup: &Arc<Supervisor>, paths: &Paths, sentinel: &Path, used_dir: &Path) {
    assert!(
        sentinel.exists(),
        "traversal path outside hf/ must not be deleted"
    );
    assert!(used_dir.exists(), "in-use weight repo must not be deleted");
    assert!(
        !paths
            .recipes_hf_dir()
            .join("kindlingai/unused-model")
            .exists(),
        "unused weight repo must be deleted"
    );
    assert!(
        !paths
            .recipes_hf_headers_dir()
            .join("kindlingai/unused-model")
            .exists(),
        "unused header cache must be deleted"
    );

    let updated_weights = sup.cached_weights().await;
    assert_eq!(updated_weights.get("kindlingai/used-model"), Some(&4096));
    assert!(!updated_weights.contains_key("kindlingai/unused-model"));
}

pub async fn retry_cached(paths: &Paths, sup: &Arc<Supervisor>, gated_inst: DesiredInstance) {
    // Cached repo skips disk check once start_seq rises.
    let cached_dir = paths
        .recipes_hf_dir()
        .join("kindlingai/gated-model/0123456789abcdef0123456789abcdef01234567");
    fs::create_dir_all(&cached_dir).unwrap();
    fs::write(cached_dir.join("model.safetensors"), b"weights").unwrap();

    let mut retried = gated_inst;
    retried.start_seq = 2;
    sup.apply_desired(desired_state(8 * GIB, vec![retried]))
        .await;
    wait_for_port_file(paths, "aaaa55550001").await;

    let st = sup.statuses().await;
    assert!(matches!(
        st[0].state,
        InstanceState::Fetching | InstanceState::Loading | InstanceState::Running
    ));
}

async fn until(sup: &Supervisor, what: &str, f: fn(&kindling_core::proto::InstanceStatus) -> bool) {
    let mut st = Vec::new();
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            st = sup.statuses().await;
            if f(&st[0]) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}: {:?}", st[0]));
}

pub async fn check_warming(sup: &Arc<Supervisor>) {
    // Parent's count shows, unknown child ignored, no name leaks.
    until(sup, "warm plans progress", |s| {
        s.progress
            .as_ref()
            .is_some_and(|p| (p.done, p.total) == (3, 20))
    })
    .await;
    let st = sup.statuses().await;
    assert_eq!(st[0].state, InstanceState::Loading);
    let wire = serde_json::to_value(st[0].progress.as_ref().unwrap()).unwrap();
    assert_eq!(wire["phase"], "warming");
    assert!(wire["elapsed_s"].is_u64());
    assert!(!wire.to_string().contains("secret"));
}

pub async fn keep_progress(sup: &Arc<Supervisor>, health: &Path) {
    // Unparseable and older bodies keep loading with last count.
    for body in [
        "not json",
        r#"{"error":{"code":503}}"#,
        r#"{"progress":[]}"#,
    ] {
        fs::write(health, body).unwrap();
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let st = sup.statuses().await;
        assert_eq!(st[0].state, InstanceState::Loading, "{body}");
        assert_eq!(st[0].progress.as_ref().map(|p| p.total), Some(20), "{body}");
    }
}

pub async fn check_compile(sup: &Arc<Supervisor>, health: &Path) {
    // A new step replaces it, timed from load start.
    let compiling = serde_json::json!({"progress": [
        {"id": 7, "parent": null, "name": "compile", "unit": "items", "done": 5, "total": null},
    ]});
    fs::write(health, compiling.to_string()).unwrap();
    until(sup, "compile progress", |s| {
        s.progress.as_ref().is_some_and(|p| {
            serde_json::to_value(p).unwrap()["phase"] == "compiling" && (p.done, p.total) == (5, 0)
        })
    })
    .await;
}

pub async fn check_timings(sup: &Arc<Supervisor>, paths: &Paths, health: &Path) {
    // Ready clears progress and records the phase timings.
    fs::remove_file(health).unwrap();
    until(sup, "running", |s| s.state == InstanceState::Running).await;
    let st = sup.statuses().await;
    assert!(st[0].progress.is_none());
    let timings: Value = serde_json::from_slice(
        &fs::read(paths.instance_dir("aaaa99990001").join("load-timings.json")).unwrap(),
    )
    .unwrap();
    let phases: Vec<_> = timings["phases"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["phase"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(phases, ["warming", "compiling"]);
    assert!(timings["port_s"].is_f64() && timings["ready_s"].is_f64());
}

pub fn check_free_log(paths: &Paths) {
    let log_path = paths.instance_log_file("aaaa11110002");
    assert!(log_path.exists(), "no_fit refusal must create instance log");
    let log_text = fs::read_to_string(&log_path).unwrap();
    assert!(log_text.contains("no_fit"), "log: {log_text}");
    assert!(log_text.contains("effective_free="), "log: {log_text}");
}

pub async fn gated_refusals(sup: &Arc<Supervisor>, paths: &Paths) -> DesiredInstance {
    // Gated instance with absent hf_token -> Failed / HfTokenMissing.
    let gated_inst = make_instance("aaaa55550001", "gated-model", 1, 2 * GIB, GIB, true);
    for (token, reason) in [
        (None, InstanceReason::HfTokenMissing),
        (Some("   \n"), InstanceReason::HfTokenMissing),
        (Some("hf_valid_token_123\n"), InstanceReason::DiskFull),
    ] {
        if let Some(value) = token {
            fs::write(paths.hf_token_file(), value).unwrap();
        }
        sup.apply_desired(desired_state(8 * GIB, vec![gated_inst.clone()]))
            .await;
        let st = sup.statuses().await;
        assert_eq!(st[0].state, InstanceState::Failed, "token={token:?}");
        assert_eq!(st[0].reason, Some(reason), "token={token:?}");
    }
    gated_inst
}

pub(crate) mod live;

pub(crate) mod memory;
