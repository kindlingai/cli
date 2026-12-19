use super::*;
use kindling_core::proto::default_headroom_bytes;
pub(crate) use kindling_testkit::guard::memory::*;
pub async fn check_idle(
    sup: &Arc<Supervisor>,
    paths: &Paths,
    device_mem: u64,
    inst: &DesiredInstance,
) {
    // Default headroom must NOT false-evict at 2.6 GiB.
    sup.apply_desired(desired_state(
        default_headroom_bytes(device_mem, true),
        vec![inst.clone()],
    ))
    .await;
    wait_for_port_file(paths, "aaaa99990010").await;

    // Wait well past 3 watchdog samples at 2.6 GiB.
    tokio::time::sleep(Duration::from_millis(250)).await;
    let statuses = sup.statuses().await;
    assert!(
        matches!(
            statuses[0].state,
            InstanceState::Fetching | InstanceState::Loading | InstanceState::Running
        ),
        "16 GB Metal must not false-evict at 2.6 GiB available with default headroom, got {:?}",
        statuses[0]
    );
}

pub async fn wait_eviction(sup: &Arc<Supervisor>) {
    let mut statuses = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            statuses = sup.statuses().await;
            if statuses[0].state == InstanceState::Stopped {
                assert_eq!(statuses[0].reason, Some(InstanceReason::LowMemory));
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "timed out waiting for Metal watchdog emergency OOM eviction, got {:?}",
            statuses[0]
        )
    });
}

pub async fn check_full(sup: &Arc<Supervisor>, paths: &Paths, elapsed: impl Fn() -> Duration) {
    let mut st = Vec::new();
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            st = sup.statuses().await;
            if st[0].state == InstanceState::Failed {
                assert_eq!(st[0].reason, Some(InstanceReason::DiskFull));
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "timed out waiting for live DiskFull abort, state={:?}",
            st[0]
        )
    });

    assert!(
        elapsed() < Duration::from_secs(4),
        "fetch should have been terminated immediately, not after 5s delay"
    );
    assert!(
        !paths.instance_port_file("aaaa77770001").exists(),
        "tesserax serve must not start after live DiskFull abort"
    );

    let halted_raw = fs::read_to_string(paths.halted_file()).expect("read halted.json");
    let halted_val: Value = serde_json::from_str(&halted_raw).unwrap();
    assert_eq!(halted_val["aaaa77770001"]["reason"], "disk_full");
}

pub async fn wait_total(sup: &Arc<Supervisor>, paths: &Paths) {
    // Observe FetchProgress.total populated from live stderr before fetch completes.
    let mut saw_live_total = false;
    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let st = sup.statuses().await;
            if let Some(ref prog) = st[0].progress
                && prog.total == 2_000_000_000
            {
                saw_live_total = true;
                break;
            }
            if paths.instance_port_file("aaaa88880001").exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        saw_live_total,
        "expected FetchProgress.total to reflect live reported 2.0 GB"
    );
}

pub fn check_logs(paths: &Paths) {
    for (id, expected_reason) in [
        ("bbbb11110001", "invalid_recipe"),
        ("bbbb11110002", "hf_token_missing"),
        ("bbbb11110003", "disk_full"),
    ] {
        let log_path = paths.instance_log_file(id);
        assert!(log_path.exists(), "missing refusal log for {id}");
        let mode = fs::metadata(&log_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o644, "unexpected log mode for {id}");
        let text = fs::read_to_string(&log_path).unwrap();
        assert!(
            text.contains(expected_reason),
            "log for {id} did not contain {expected_reason}: {text}"
        );
    }
}

pub async fn check_budget(sup: &Arc<Supervisor>, need_bytes: u64, capture_path: &std::path::Path) {
    let statuses = sup.statuses().await;
    assert_eq!(statuses.len(), 1);
    assert!(
        matches!(
            statuses[0].state,
            InstanceState::Loading | InstanceState::Running
        ),
        "knob-raised instance should be admitted and running, got {:?}",
        statuses[0]
    );
    assert_eq!(statuses[0].need_bytes, Some(need_bytes));
    assert_eq!(
        sup.active_budget_sum().await,
        need_bytes,
        "effective active budget must reflect admitted need >= budget_bytes"
    );

    let captured = fs::read_to_string(capture_path).expect("serve should record TESSERA_MEMORY");
    assert_eq!(
        captured.trim(),
        need_bytes.to_string(),
        "tesserax serve must receive TESSERA_MEMORY = budget_bytes.max(need)"
    );
}
