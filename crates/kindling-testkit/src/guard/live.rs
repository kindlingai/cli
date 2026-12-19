use super::*;

pub async fn check_unsupported(sup: &Supervisor, paths: &Paths) {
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

pub async fn check_live_need(sup: &Supervisor) {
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

pub fn clustered_live() -> DesiredInstance {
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

pub async fn reject_mismatch(inst: DesiredInstance) {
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

pub async fn known_disk(paths: &Paths, wrapper: &Path, size_ran: &std::path::Path) {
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

pub async fn unknown_disk(paths: &Paths, wrapper: PathBuf, size_ran: &std::path::Path) {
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
