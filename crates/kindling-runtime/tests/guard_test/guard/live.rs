use super::*;
pub(crate) use kindling_testkit::guard::live::*;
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
    assert_eq!(statuses[0].need_bytes, Some(4 * GIB));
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
