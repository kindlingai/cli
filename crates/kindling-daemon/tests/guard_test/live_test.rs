use super::*;

#[tokio::test]
async fn live_needs_engine() {
    let (sup, paths, state_dir) = apply_live("0.7.6", live_instance("eeee11110001", "talk")).await;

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

    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn live_is_admitted() {
    let (sup, paths, state_dir) = apply_live("0.8.0", live_instance("eeee11110002", "talk")).await;
    wait_for_port_file(&paths, "eeee11110002").await;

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

    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn live_refuses_mismatch() {
    let mut wrong_workload = live_instance("eeee11110003", "talk");
    wrong_workload.workload = "llm".to_string();
    let mut clustered = live_instance("eeee11110004", "talk2");
    clustered.cluster = Some(kindling_core::proto::ClusterSpec {
        run_id: "run".to_string(),
        rank: 0,
        peers: vec![],
        verbs: vec![],
        launch_at: None,
        mentat: None,
    });
    for inst in [wrong_workload, clustered] {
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
}

#[tokio::test]
async fn load_progress_health() {
    let state_dir = temp_state_dir("load-progress");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    let health = state_dir.join("health503.json");
    let warm = serde_json::json!({"error": {"code": 503}, "progress": [
        {"id": 1, "parent": null, "name": "load secret-model", "unit": "items", "done": 0, "total": null},
        {"id": 2, "parent": 1, "name": "warm plans", "unit": "items", "done": 3, "total": 20},
        {"id": 3, "parent": 2, "name": "warm decode 4", "unit": "items", "done": 0, "total": null},
    ]});
    fs::write(&health, warm.to_string()).unwrap();
    let wrapper = fake_tesserax_wrapper(
        &state_dir,
        &[("FAKE_HEALTH_503_FILE", health.to_str().unwrap())],
    );
    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.7".to_string(),
        true,
        128 * GIB,
        MockDiskReader::new(500 * GIB),
        MetricsStore::new(),
    );
    let id = "aaaa99990001";
    sup.apply_desired(DesiredState {
        settings: default_settings(8 * GIB),
        instances: vec![make_instance(id, "demo", 1, 2 * GIB, 0, false)],
        ..Default::default()
    })
    .await;

    async fn until(
        sup: &Supervisor,
        what: &str,
        mut f: impl FnMut(&kindling_core::proto::InstanceStatus) -> bool,
    ) {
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

    // Parent's count shows, unknown child ignored, no name leaks.
    until(&sup, "warm plans progress", |s| {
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

    // Unparseable and older bodies keep loading with last count.
    for body in [
        "not json",
        r#"{"error":{"code":503}}"#,
        r#"{"progress":[]}"#,
    ] {
        fs::write(&health, body).unwrap();
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let st = sup.statuses().await;
        assert_eq!(st[0].state, InstanceState::Loading, "{body}");
        assert_eq!(st[0].progress.as_ref().map(|p| p.total), Some(20), "{body}");
    }

    // A new step replaces it, timed from load start.
    let compiling = serde_json::json!({"progress": [
        {"id": 7, "parent": null, "name": "compile", "unit": "items", "done": 5, "total": null},
    ]});
    fs::write(&health, compiling.to_string()).unwrap();
    until(&sup, "compile progress", |s| {
        s.progress.as_ref().is_some_and(|p| {
            serde_json::to_value(p).unwrap()["phase"] == "compiling" && (p.done, p.total) == (5, 0)
        })
    })
    .await;

    // Ready clears progress and records the phase timings.
    fs::remove_file(&health).unwrap();
    until(&sup, "running", |s| s.state == InstanceState::Running).await;
    let st = sup.statuses().await;
    assert!(st[0].progress.is_none());
    let timings: Value = serde_json::from_slice(
        &fs::read(paths.instance_dir(id).join("load-timings.json")).unwrap(),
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

    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[cfg(unix)]
#[tokio::test]
async fn size_enospc_reports_disk_full_and_disk_check_runs_before_size() {
    use std::os::unix::fs::PermissionsExt;

    let state_dir = temp_state_dir("size-enospc");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    // Fake tesserax that logs when `size` runs and fails with ENOSPC.
    let size_ran = state_dir.join("size-ran");
    let wrapper = state_dir.join("enospc-tesserax");
    let script = format!(
        "#!/bin/sh\n\
for arg in \"$@\"; do\n\
  if [ \"$arg\" = \"size\" ]; then\n\
    touch \"{}\"\n\
    echo \"error: No space left on device (os error 28)\" >&2\n\
    exit 1\n\
  fi\n\
done\n\
exec '{}' \"$@\"\n",
        size_ran.display(),
        fake_tesserax_bin().display()
    );
    fs::write(&wrapper, script).unwrap();
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o755)).unwrap();

    // 1. When disk_bytes > 0 exceeds free space, disk check fails BEFORE `tesserax size` runs.
    let low_disk_sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper.clone(),
        "0.8.0".to_string(),
        true,
        128 * GIB,
        MockDiskReader::new(2 * GIB),
        MetricsStore::new(),
    );
    let inst_known = make_instance("aaaa99990001", "known-disk", 1, 2 * GIB, 10 * GIB, false);
    low_disk_sup
        .apply_desired(DesiredState {
            settings: default_settings(8 * GIB),
            keys: vec![],
            instances: vec![inst_known],
            remove_weights: vec![],
            ..Default::default()
        })
        .await;
    let st = low_disk_sup.statuses().await;
    assert_eq!(st[0].state, InstanceState::Failed);
    assert_eq!(st[0].reason, Some(InstanceReason::DiskFull));
    assert!(
        !size_ran.exists(),
        "tesserax size must not run when static disk check already failed"
    );

    // 2. When disk_bytes == 0 (unknown) and `tesserax size` fails with ENOSPC -> DiskFull (not NoFit).
    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.8.0".to_string(),
        true,
        128 * GIB,
        MockDiskReader::new(50 * GIB),
        MetricsStore::new(),
    );
    let inst_unknown = make_instance("aaaa99990002", "unknown-disk", 1, 2 * GIB, 0, false);
    sup.apply_desired(DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![inst_unknown],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;
    let st2 = sup.statuses().await;
    assert_eq!(st2[0].state, InstanceState::Failed);
    assert_eq!(st2[0].reason, Some(InstanceReason::DiskFull));
    assert!(size_ran.exists(), "tesserax size should have run");

    let _ = fs::remove_dir_all(&state_dir);
}
