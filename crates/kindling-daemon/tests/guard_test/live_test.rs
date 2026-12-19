use super::*;

#[tokio::test]
async fn live_needs_engine() {
    let (sup, paths, state_dir) = apply_live("0.7.6", live_instance("eeee11110001", "talk")).await;
    check_unsupported(&sup, &paths).await;
    cleanup(&sup, &state_dir).await;
}

#[tokio::test]
async fn live_is_admitted() {
    let (sup, paths, state_dir) = apply_live("0.8.0", live_instance("eeee11110002", "talk")).await;
    wait_for_port_file(&paths, "eeee11110002").await;
    check_live_need(&sup).await;
    cleanup(&sup, &state_dir).await;
}

#[tokio::test]
async fn live_refuses_mismatch() {
    let mut wrong_workload = live_instance("eeee11110003", "talk");
    wrong_workload.workload = "llm".to_string();
    let clustered = clustered_live();
    for inst in [wrong_workload, clustered] {
        reject_mismatch(inst).await;
    }
}

#[tokio::test]
async fn load_progress_health() {
    let (state_dir, paths) = test_paths("load-progress");
    let (sup, health) = load_warming(&state_dir, &paths).await;
    check_warming(&sup).await;
    keep_progress(&sup, &health).await;
    check_compile(&sup, &health).await;
    check_timings(&sup, &paths, &health).await;
    cleanup(&sup, &state_dir).await;
}

#[cfg(unix)]
#[tokio::test]
async fn precheck_size_enospc() {
    let (state_dir, paths) = test_paths("size-enospc");
    let (wrapper, size_ran) = full_disk(&state_dir);

    known_disk(&paths, &wrapper, &size_ran).await;

    unknown_disk(&paths, wrapper, &size_ran).await;
    let _ = fs::remove_dir_all(&state_dir);
}

async fn check_unsupported(sup: &Supervisor, paths: &Paths) {
    let statuses = sup.statuses().await;
    assert_eq!(statuses[0].state, InstanceState::Failed);
    assert_eq!(
        statuses[0].reason,
        Some(InstanceReason::UnsupportedTesserax)
    );
    assert!(!paths.instance_port_file("eeee11110001").exists());
    let log = fs::read_to_string(paths.instance_log_file("eeee11110001")).unwrap();
    assert!(
        log.contains("unsupported_tesserax") && log.contains("0.8.0"),
        "log: {log}"
    );
}

async fn check_live_need(sup: &Supervisor) {
    let statuses = sup.statuses().await;
    assert!(
        matches!(
            statuses[0].state,
            InstanceState::Loading | InstanceState::Running
        ),
        "{:?}",
        statuses[0]
    );
    assert_eq!(statuses[0].need_bytes, Some(GIB));
}

fn clustered_live() -> DesiredInstance {
    let mut clustered = live_instance("eeee11110004", "talk2");
    clustered.cluster = Some(kindling_core::proto::ClusterSpec {
        run_id: "run".to_string(),
        rank: 0,
        peers: vec![],
        verbs: vec![],
        launch_at: None,
        mentat: None,
    });
    clustered
}

async fn reject_mismatch(inst: DesiredInstance) {
    let id = inst.instance_id.clone();
    let (sup, paths, state_dir) = apply_live("0.8.0", inst).await;
    let statuses = sup.statuses().await;
    assert_eq!(
        statuses[0].reason,
        Some(InstanceReason::InvalidRecipe),
        "{id}"
    );
    assert!(!paths.instance_port_file(&id).exists());
    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

async fn known_disk(paths: &Paths, wrapper: &Path, size_ran: &std::path::Path) {
    // When `disk_bytes` exceeds free space, reject before `tesserax size`.
    let low_disk_sup = test_supervisor(paths, wrapper.to_owned(), "0.8.0", 128 * GIB, 2 * GIB);
    let inst_known = make_instance("aaaa99990001", "known-disk", 1, 2 * GIB, 10 * GIB, false);
    low_disk_sup
        .apply_desired(desired_state(8 * GIB, vec![inst_known]))
        .await;
    let st = low_disk_sup.statuses().await;
    assert_eq!(st[0].state, InstanceState::Failed);
    assert_eq!(st[0].reason, Some(InstanceReason::DiskFull));
    assert!(
        !size_ran.exists(),
        "tesserax size must not run when static disk check already failed"
    );
}

async fn unknown_disk(paths: &Paths, wrapper: PathBuf, size_ran: &std::path::Path) {
    // Unknown `disk_bytes` (0). `tesserax size` ENOSPC means DiskFull, not NoFit.
    let sup = test_supervisor(paths, wrapper, "0.8.0", 128 * GIB, 50 * GIB);
    let inst_unknown = make_instance("aaaa99990002", "unknown-disk", 1, 2 * GIB, 0, false);
    sup.apply_desired(desired_state(8 * GIB, vec![inst_unknown]))
        .await;
    let st2 = sup.statuses().await;
    assert_eq!(st2[0].state, InstanceState::Failed);
    assert_eq!(st2[0].reason, Some(InstanceReason::DiskFull));
    assert!(size_ran.exists(), "tesserax size should have run");
}
