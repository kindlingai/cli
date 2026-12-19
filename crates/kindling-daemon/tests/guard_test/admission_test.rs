use super::*;

#[tokio::test]
async fn refuses_over_budget() {
    let state_dir = temp_state_dir("fake-need");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    // FAKE_NEED = 5 GiB > budget_bytes (2 GiB).
    let need_str = (5 * GIB).to_string();
    let wrapper = fake_tesserax_wrapper(&state_dir, &[("FAKE_NEED", &need_str)]);

    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.7".to_string(),
        true,
        128 * GIB,
        MockDiskReader::new(500 * GIB),
        MetricsStore::new(),
    );

    let mut inst = make_instance("aaaa11110001", "too-big", 1, 2 * GIB, GIB, false);
    inst.knobs = InstanceKnobs::default();
    let desired = DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![inst],
        remove_weights: vec![],
        ..Default::default()
    };

    sup.apply_desired(desired).await;

    let statuses = sup.statuses().await;
    assert_eq!(statuses.len(), 1);
    assert_eq!(statuses[0].state, InstanceState::Failed);
    assert_eq!(statuses[0].reason, Some(InstanceReason::BudgetExceeded));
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

    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn refuses_over_free() {
    let state_dir = temp_state_dir("live-free");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    // need 2 + headroom 8 exceeds 5 GiB free.
    let need_str = (2 * GIB).to_string();
    let wrapper = fake_tesserax_wrapper(
        &state_dir,
        &[
            ("FAKE_NEED", &need_str),
            ("FAKE_DEVICE_FREE_GB", "5.0"),
            ("FAKE_HOST_AVAILABLE_GB", "5.0"),
        ],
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

    let desired = DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![make_instance(
            "aaaa11110002",
            "low-free",
            1,
            4 * GIB,
            GIB,
            false,
        )],
        remove_weights: vec![],
        ..Default::default()
    };

    sup.apply_desired(desired).await;

    let statuses = sup.statuses().await;
    assert_eq!(statuses.len(), 1);
    assert_eq!(statuses[0].state, InstanceState::Failed);
    assert_eq!(statuses[0].reason, Some(InstanceReason::NoFit));
    let log_path = paths.instance_log_file("aaaa11110002");
    assert!(log_path.exists(), "no_fit refusal must create instance log");
    let log_text = fs::read_to_string(&log_path).unwrap();
    assert!(log_text.contains("no_fit"), "log: {log_text}");
    assert!(log_text.contains("effective_free="), "log: {log_text}");

    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn concurrent_admit_once() {
    let dir = temp_state_dir("reconcile");
    let paths = Paths::with_root(dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    let log = dir.join("argv.log");
    let wrapper = fake_tesserax_wrapper(&dir, &[("FAKE_DUMP_ENV", log.to_str().unwrap())]);
    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.7".to_string(),
        true,
        20 * GIB,
        MockDiskReader::new(500 * GIB),
        MetricsStore::new(),
    );
    let id = "aaaa22220003";
    let desired = DesiredState {
        settings: default_settings(8 * GIB),
        instances: vec![make_instance(id, "demo", 1, 8 * GIB, GIB, false)],
        ..Default::default()
    };

    // Socket and watcher can both reach admission before size.
    tokio::join!(
        sup.apply_desired(desired.clone()),
        sup.apply_desired(desired)
    );
    wait_for_port_file(&paths, id).await;
    sup.stop_all().await;
    let args = fs::read_to_string(log).unwrap();
    assert_eq!(args.matches(" size ").count(), 1);
    assert_eq!(args.matches(" serve ").count(), 1);
    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn refuses_second_instance() {
    let state_dir = temp_state_dir("budget-sum");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    // 12 GiB budgetable: first 7 fits, second fails.
    let need_str = GIB.to_string();
    let wrapper = fake_tesserax_wrapper(&state_dir, &[("FAKE_NEED", &need_str)]);

    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.7".to_string(),
        true,
        20 * GIB,
        MockDiskReader::new(500 * GIB),
        MetricsStore::new(),
    );

    let desired = DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![
            make_instance("aaaa22220001", "first-model", 1, 7 * GIB, GIB, false),
            make_instance("aaaa22220002", "second-model", 1, 7 * GIB, GIB, false),
        ],
        remove_weights: vec![],
        ..Default::default()
    };

    sup.apply_desired(desired).await;
    wait_for_port_file(&paths, "aaaa22220001").await;

    let statuses = sup.statuses().await;
    let first = statuses
        .iter()
        .find(|s| s.instance_id == "aaaa22220001")
        .unwrap();
    let second = statuses
        .iter()
        .find(|s| s.instance_id == "aaaa22220002")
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
    assert!(!paths.instance_port_file("aaaa22220002").exists());

    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn crash_visible_backoff() {
    let dir = temp_state_dir("serve-crash");
    let paths = Paths::with_root(dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    let wrapper = dir.join("fail-once.sh");
    let script = format!(
        "#!/bin/sh\nif [ \"$3\" = serve ] && mkdir '{}' 2>/dev/null; then exit 1; fi\nexec '{}' \"$@\"\n",
        dir.join("first-attempt").display(),
        fake_tesserax_bin().display()
    );
    fs::write(&wrapper, script).unwrap();
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o755)).unwrap();
    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.7".to_string(),
        true,
        20 * GIB,
        MockDiskReader::new(500 * GIB),
        MetricsStore::new(),
    );
    let id = "aaaa44440001";
    sup.apply_desired(DesiredState {
        settings: default_settings(8 * GIB),
        instances: vec![make_instance(id, "demo", 1, 8 * GIB, GIB, false)],
        ..Default::default()
    })
    .await;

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
    sup.stop_all().await;
    let _ = fs::remove_dir_all(dir);
    assert!(saw_backoff);
}

#[tokio::test]
async fn watchdog_stops_newest() {
    let state_dir = temp_state_dir("watchdog");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    let need_str = GIB.to_string();
    let wrapper = fake_tesserax_wrapper(&state_dir, &[("FAKE_NEED", &need_str)]);

    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.7".to_string(),
        true,
        128 * GIB,
        MockDiskReader::new(500 * GIB),
        MetricsStore::new(),
    );

    // Watchdog triggers below 4 GiB for 3 consecutive samples.
    let mem_reader = MockMemoryReader::new(32 * GIB);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let wd_handle = tokio::spawn(run_watchdog_with_interval(
        Arc::clone(&sup),
        Arc::clone(&mem_reader) as Arc<dyn MemoryReader>,
        None,
        Duration::from_millis(40),
        shutdown_rx,
    ));

    let older = make_instance("aaaa33330001", "older-model", 1, 4 * GIB, GIB, false);
    let mut newer = make_instance("aaaa33330002", "newer-model", 1, 4 * GIB, GIB, false);

    // Start older first, then newer so started_order(newer) > started_order(older).
    sup.apply_desired(DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![older.clone()],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;
    wait_for_port_file(&paths, "aaaa33330001").await;

    let both = DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![older.clone(), newer.clone()],
        remove_weights: vec![],
        ..Default::default()
    };
    sup.apply_desired(both.clone()).await;
    wait_for_port_file(&paths, "aaaa33330002").await;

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

    // Re-applying SAME start_seq = 1 must NOT restart `aaaa33330002`.
    sup.apply_desired(both).await;
    let statuses_after_same = sup.statuses().await;
    let newer_same = statuses_after_same
        .iter()
        .find(|s| s.instance_id == "aaaa33330002")
        .unwrap();
    assert_eq!(newer_same.state, InstanceState::Stopped);
    assert_eq!(newer_same.reason, Some(InstanceReason::LowMemory));

    // Bumping start_seq to 2 allows the reconciler to restart `aaaa33330002`.
    let _ = fs::remove_file(paths.instance_port_file("aaaa33330002"));
    newer.start_seq = 2;
    sup.apply_desired(DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![older, newer],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;
    wait_for_port_file(&paths, "aaaa33330002").await;

    let statuses_restarted = sup.statuses().await;
    let newer_restarted = statuses_restarted
        .iter()
        .find(|s| s.instance_id == "aaaa33330002")
        .unwrap();
    assert!(matches!(
        newer_restarted.state,
        InstanceState::Fetching | InstanceState::Loading | InstanceState::Running
    ));

    let _ = shutdown_tx.send(true);
    let _ = wd_handle.await;
    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn remove_weights_safely() {
    let state_dir = temp_state_dir("weights");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    let used_dir = paths
        .recipes_hf_dir()
        .join("kindlingai/used-model/0123456789abcdef0123456789abcdef01234567");
    let unused_dir = paths
        .recipes_hf_dir()
        .join("kindlingai/unused-model/0123456789abcdef0123456789abcdef01234567");
    let unused_headers = paths
        .recipes_hf_headers_dir()
        .join("kindlingai/unused-model/0123456789abcdef0123456789abcdef01234567");
    let sentinel = paths.recipes_dir().join("sentinel.txt");

    fs::create_dir_all(&used_dir).unwrap();
    fs::create_dir_all(&unused_dir).unwrap();
    fs::create_dir_all(&unused_headers).unwrap();
    fs::write(used_dir.join("weights.bin"), vec![0u8; 4096]).unwrap();
    fs::write(unused_dir.join("weights.bin"), vec![0u8; 8192]).unwrap();
    fs::write(unused_headers.join("config.json"), b"{}").unwrap();
    fs::write(&sentinel, b"keep-me").unwrap();

    let need_str = GIB.to_string();
    let wrapper = fake_tesserax_wrapper(&state_dir, &[("FAKE_NEED", &need_str)]);

    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.7".to_string(),
        true,
        128 * GIB,
        MockDiskReader::new(500 * GIB),
        MetricsStore::new(),
    );

    let initial_weights = sup.cached_weights().await;
    assert_eq!(initial_weights.get("kindlingai/used-model"), Some(&4096));
    assert_eq!(initial_weights.get("kindlingai/unused-model"), Some(&8192));

    let desired = DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![make_instance(
            "aaaa44440001",
            "used-model",
            1,
            2 * GIB,
            GIB,
            false,
        )],
        remove_weights: vec![
            "../x".to_string(),
            "../sentinel.txt".to_string(),
            "kindlingai/used-model".to_string(),
            "kindlingai/unused-model".to_string(),
        ],
        ..Default::default()
    };

    sup.apply_desired(desired).await;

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

    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn gated_and_full() {
    let state_dir = temp_state_dir("gated-disk");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    let need_str = GIB.to_string();
    let wrapper = fake_tesserax_wrapper(&state_dir, &[("FAKE_NEED", &need_str)]);

    // 4 GiB free < disk_bytes 1 + headroom 5.
    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.7".to_string(),
        true,
        128 * GIB,
        MockDiskReader::new(4 * GIB),
        MetricsStore::new(),
    );

    // 1. Gated instance with absent hf_token -> Failed / HfTokenMissing.
    let gated_inst = make_instance("aaaa55550001", "gated-model", 1, 2 * GIB, GIB, true);
    sup.apply_desired(DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![gated_inst.clone()],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;
    let st = sup.statuses().await;
    assert_eq!(st[0].state, InstanceState::Failed);
    assert_eq!(st[0].reason, Some(InstanceReason::HfTokenMissing));

    // Empty/whitespace hf_token still fails with HfTokenMissing.
    fs::write(paths.hf_token_file(), "   \n").unwrap();
    sup.apply_desired(DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![gated_inst.clone()],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;
    let st = sup.statuses().await;
    assert_eq!(st[0].state, InstanceState::Failed);
    assert_eq!(st[0].reason, Some(InstanceReason::HfTokenMissing));

    // 2. Valid hf_token passes gating, then hits DiskFull (uncached).
    fs::write(paths.hf_token_file(), "hf_valid_token_123\n").unwrap();
    sup.apply_desired(DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![gated_inst.clone()],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;
    let st = sup.statuses().await;
    assert_eq!(st[0].state, InstanceState::Failed);
    assert_eq!(st[0].reason, Some(InstanceReason::DiskFull));

    // 3. Cached repo skips disk check once start_seq rises.
    let cached_dir = paths
        .recipes_hf_dir()
        .join("kindlingai/gated-model/0123456789abcdef0123456789abcdef01234567");
    fs::create_dir_all(&cached_dir).unwrap();
    fs::write(cached_dir.join("model.safetensors"), b"weights").unwrap();

    let mut retried = gated_inst;
    retried.start_seq = 2;
    sup.apply_desired(DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![retried],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;
    wait_for_port_file(&paths, "aaaa55550001").await;

    let st = sup.statuses().await;
    assert!(matches!(
        st[0].state,
        InstanceState::Fetching | InstanceState::Loading | InstanceState::Running
    ));

    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[test]
fn unit_helpers() {
    // 1. Shared-host CUDA/ROCm takes min(device_free, host_avail).
    let cuda_shared = parse_machine_json(
        r#"{"os":"linux","arch":"aarch64","device":"GB10","backend":"cuda","shares_host_memory":true,"device_memory_gb":128.0,"device_free_gb":80.0,"host_memory_gb":128.0,"host_available_gb":60.0}"#,
        "spark".into(),
    )
    .unwrap();
    assert_eq!(effective_free_bytes(&cuda_shared), 60 * GIB);
    assert!(live_free_fits(50 * GIB, 8 * GIB, &cuda_shared));
    assert!(!live_free_fits(55 * GIB, 8 * GIB, &cuda_shared));

    // 2. Metal with null device_free_gb falls back to host_available_bytes.
    let metal_null = parse_machine_json(
        r#"{"os":"macos","arch":"aarch64","device":"M4 Pro","backend":"metal","shares_host_memory":true,"device_memory_gb":48.0,"device_free_gb":null,"host_memory_gb":48.0,"host_available_gb":30.0}"#,
        "mac".into(),
    )
    .unwrap();
    assert_eq!(effective_free_bytes(&metal_null), 30 * GIB);

    // 3. Null device_free_gb falls back to device_memory_bytes (size.rs).
    let discrete_null = parse_machine_json(
        r#"{"os":"linux","arch":"x86_64","device":"RTX 5090","backend":"cuda","shares_host_memory":false,"device_memory_gb":32.0,"device_free_gb":null,"host_memory_gb":64.0,"host_available_gb":40.0}"#,
        "box".into(),
    )
    .unwrap();
    assert_eq!(effective_free_bytes(&discrete_null), 32 * GIB);

    // 4. `/proc/self/cgroup` v2 parsing.
    assert_eq!(
        parse_cgroup_v2_path("0::/system.slice/kindling.service\n"),
        Some("system.slice/kindling.service".to_string())
    );
    assert_eq!(parse_cgroup_v2_path("1:name=systemd:/foo\n"), None);

    // 5. Weight repo allowlist regex + traversal rejection.
    assert!(is_valid_weight_repo("kindlingai/inkling-2-mini_v1.0"));
    assert!(!is_valid_weight_repo("../x"));
    assert!(!is_valid_weight_repo("kindlingai/.."));
    assert!(!is_valid_weight_repo("kindlingai/a..b"));
    assert!(!is_valid_weight_repo(".hidden/repo"));
    assert!(!is_valid_weight_repo("a/b/c"));
    assert!(!is_valid_weight_repo("only-one-segment"));

    // 6. DesiredInstance deserializes cleanly with disk_bytes = 0, omitted, or null.
    let base_inst = serde_json::json!({
        "instance_id": "aaaa66660001",
        "start_seq": 1,
        "catalog_id": "gated-auto",
        "revision": 1,
        "workload": "llm",
        "recipe_toml": make_recipe("gated-auto", "gated-auto"),
        "budget_bytes": 2 * GIB
    });
    let omitted: DesiredInstance = serde_json::from_value(base_inst.clone()).unwrap();
    assert_eq!(omitted.disk_bytes, 0);

    let mut with_null = base_inst.clone();
    with_null["disk_bytes"] = serde_json::Value::Null;
    let nulled: DesiredInstance = serde_json::from_value(with_null).unwrap();
    assert_eq!(nulled.disk_bytes, 0);

    let mut with_zero = base_inst;
    with_zero["disk_bytes"] = serde_json::json!(0);
    let zeroed: DesiredInstance = serde_json::from_value(with_zero).unwrap();
    assert_eq!(zeroed.disk_bytes, 0);

    // 7. Live `tesserax fetch` progress line parser.
    assert_eq!(
        parse_fetch_progress_line(
            "\r\x1b[2K\x1b[?7ldownload kindlingai/Qwen4-35B-A3B 0.0 B/24.2 GB 0%\x1b[?7h"
        ),
        Some(LiveFetchSample {
            repo: Some("kindlingai/Qwen4-35B-A3B".to_string()),
            done: Some(0),
            total: 24_200_000_000,
        })
    );
    assert_eq!(
        parse_fetch_progress_line("download kindlingai/Qwen4-35B-A3B 1.5 GB/24.2 GB 6%"),
        Some(LiveFetchSample {
            repo: Some("kindlingai/Qwen4-35B-A3B".to_string()),
            done: Some(1_500_000_000),
            total: 24_200_000_000,
        })
    );
    assert_eq!(
        parse_fetch_progress_line(
            "download kindlingai/Qwen4-35B-A3B > dense/shard.safetensors 50.0 MB/500.0 MB 10%"
        ),
        None
    );
    assert_eq!(
        parse_fetch_progress_line("download kindlingai/Qwen4-35B-A3B: 24159191040 bytes"),
        Some(LiveFetchSample {
            repo: Some("kindlingai/Qwen4-35B-A3B".to_string()),
            done: None,
            total: 24_159_191_040,
        })
    );
    assert_eq!(
        parse_fetch_progress_line("download kindlingai/foo total_bytes=4294967296 done_bytes=1024"),
        Some(LiveFetchSample {
            repo: Some("kindlingai/foo".to_string()),
            done: Some(1024),
            total: 4_294_967_296,
        })
    );
    assert_eq!(
        parse_fetch_progress_line(r#"{"repo":"kindlingai/foo","done":512,"total":2147483648}"#),
        Some(LiveFetchSample {
            repo: Some("kindlingai/foo".to_string()),
            done: Some(512),
            total: 2_147_483_648,
        })
    );
    assert_eq!(
        parse_fetch_progress_line("download kindlingai/Qwen4-35B-A3B"),
        None
    );

    // 8. Metal effective headroom avoids double-counting macOS's built-in OS reservation.
    let mac_16gb = parse_machine_json(
        r#"{"os":"macos","arch":"aarch64","device":"Apple M4","backend":"metal","shares_host_memory":true,"device_memory_gb":10.7,"device_free_gb":4.0,"host_memory_gb":16.0,"host_available_gb":4.0}"#,
        "mac16".into(),
    )
    .unwrap();
    assert_eq!(effective_headroom_bytes(4 * GIB, &mac_16gb), 0);
    let mac_16gb_size = TesseraxSizeOutput {
        need: 11_132_104_192, // 10.37 GiB
        fits: true,
        headroom: 350_000_000,
        device: TesseraxSizeDevice {
            backend: "metal".to_string(),
            total: 11_489_037_517,
            free: Some(11_489_037_517),
        },
        host: Default::default(),
    };
    let (fits_16, _, eff_hr_16) =
        fits_live_free(mac_16gb_size.need, 4 * GIB, 0, &mac_16gb_size, &mac_16gb);
    assert!(fits_16);
    assert_eq!(eff_hr_16, 0);

    // 9. Unified memory defaults to 2 GiB (cap device/2).
    assert_eq!(default_headroom_bytes(0, true), 2 * GIB);
    assert_eq!(default_headroom_bytes(2 * GIB, true), GIB);
    assert_eq!(default_headroom_bytes(4 * GIB, true), 2 * GIB);
    assert_eq!(default_headroom_bytes(8 * GIB, true), 2 * GIB);
    let m5_device = (11.8 * GIB as f64).round() as u64;
    assert_eq!(default_headroom_bytes(m5_device, true), 2 * GIB);
    assert_eq!(default_headroom_bytes(16 * GIB, true), 2 * GIB);
    assert_eq!(default_headroom_bytes(25 * GIB, true), 2 * GIB);
    assert_eq!(default_headroom_bytes(128 * GIB, true), 2 * GIB);

    // Discrete GPU (shares_host_memory = false): 0 headroom by default (dedicated VRAM).
    for gib in [0, 2, 4, 8, 16, 24, 32, 96] {
        assert_eq!(default_headroom_bytes(gib * GIB, false), 0);
    }

    // 10. watchdog_threshold_bytes respects Metal OS reserve + 512 MiB emergency floor.
    let mac_m5 = parse_machine_json(
        r#"{"os":"macos","arch":"aarch64","device":"Apple M5","backend":"metal","shares_host_memory":true,"device_memory_gb":11.8,"device_free_gb":2.6,"host_memory_gb":16.0,"host_available_gb":2.6}"#,
        "mac-m5".into(),
    )
    .unwrap();
    let cuda_box = parse_machine_json(
        r#"{"os":"linux","arch":"x86_64","device":"RTX 4090","backend":"cuda","shares_host_memory":false,"device_memory_gb":24.0,"device_free_gb":20.0,"host_memory_gb":64.0,"host_available_gb":40.0}"#,
        "cuda".into(),
    )
    .unwrap();
    // CUDA uses headroom / 2, and 0 disables eviction.
    assert_eq!(watchdog_threshold_bytes(8 * GIB, Some(&cuda_box)), 4 * GIB);
    assert_eq!(watchdog_threshold_bytes(0, Some(&cuda_box)), 0);
    assert_eq!(watchdog_threshold_bytes(8 * GIB, None), 4 * GIB);
    // 4.2 GiB reserved. Headroom 4 GiB: 512 MiB floor.
    assert_eq!(
        watchdog_threshold_bytes(4 * GIB, Some(&mac_m5)),
        METAL_WATCHDOG_EMERGENCY_FLOOR_BYTES
    );
    // Default 2 GiB headroom: 512 MiB floor (< 2.6 GiB).
    let m5_default_hr = default_headroom_bytes(mac_m5.inventory.device_memory_bytes, true);
    let m5_default_thresh = watchdog_threshold_bytes(m5_default_hr, Some(&mac_m5));
    assert!(m5_default_thresh >= METAL_WATCHDOG_EMERGENCY_FLOOR_BYTES);
    assert!(m5_default_thresh < (2.6 * GIB as f64) as u64);
    // Legacy 8 GiB headroom: effective 3.8, threshold 1.9 GiB.
    let m5_legacy_thresh = watchdog_threshold_bytes(8 * GIB, Some(&mac_m5));
    assert!(m5_legacy_thresh < (2.6 * GIB as f64) as u64);
    // - headroom 0 disables watchdog even on Metal.
    assert_eq!(watchdog_threshold_bytes(0, Some(&mac_m5)), 0);
}
