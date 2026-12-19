use super::*;

#[tokio::test]
async fn metal_watchdog_oom() {
    let state_dir = temp_state_dir("metal-16gb-watchdog");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    // Real 16 GB M5: working set 11.8, idle 2.6 GiB.
    let metal_machine = r#"{"os":"macos","arch":"aarch64","device":"Apple M5","backend":"metal","device_arch":"applegpu_g17g","driver":"","shares_host_memory":true,"device_memory_gb":11.8,"device_free_gb":2.6,"host_memory_gb":16.0,"host_available_gb":2.6}"#;
    let probe = parse_machine_json(metal_machine, "mac.lan".into()).unwrap();
    let device_mem = probe.inventory.device_memory_bytes;
    let need_str = (5 * GIB).to_string();
    let metal_free_str = device_mem.to_string();
    let wrapper = fake_tesserax_wrapper(
        &state_dir,
        &[
            ("FAKE_MACHINE", metal_machine),
            ("FAKE_NEED", &need_str),
            ("FAKE_SIZE_BACKEND", "metal"),
            ("FAKE_SIZE_DEVICE_FREE", &metal_free_str),
        ],
    );

    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.7".to_string(),
        true,
        device_mem,
        MockDiskReader::new(500 * GIB),
        MetricsStore::new(),
    );

    // Reclaimable file cache leaves idle macOS 2.6 GiB available.
    let idle_avail = (2.6 * GIB as f64) as u64;
    let mem_reader = MockMemoryReader::new(idle_avail);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let wd_handle = tokio::spawn(run_watchdog_with_interval(
        Arc::clone(&sup),
        Arc::clone(&mem_reader) as Arc<dyn MemoryReader>,
        Some(probe),
        Duration::from_millis(30),
        shutdown_rx,
    ));

    let inst = make_instance("aaaa99990010", "gemma-compact", 1, 6 * GIB, GIB, false);
    // Default headroom must NOT false-evict at 2.6 GiB.
    sup.apply_desired(DesiredState {
        settings: default_settings(default_headroom_bytes(device_mem, true)),
        keys: vec![],
        instances: vec![inst.clone()],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;
    wait_for_port_file(&paths, "aaaa99990010").await;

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

    // Headroom 4 GiB: true OOM (< 512 MiB) still evicts.
    sup.apply_desired(DesiredState {
        settings: default_settings(4 * GIB),
        keys: vec![],
        instances: vec![inst],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;
    mem_reader.set(400 * (1u64 << 20)); // 400 MiB < 512 MiB emergency floor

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

    let _ = shutdown_tx.send(true);
    let _ = wd_handle.await;
    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn live_fetch_full() {
    let state_dir = temp_state_dir("live-disk-full");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    // disk_bytes = 0 skips pre-fetch refusal. Live total exceeds free.
    let need_str = GIB.to_string();
    let wrapper = fake_tesserax_wrapper(
        &state_dir,
        &[
            ("FAKE_NEED", &need_str),
            (
                "FAKE_FETCH_STDERR",
                "download kindlingai/huge-live 0.0 B/20.0 GB 0%",
            ),
            ("FAKE_FETCH_DELAY_MS", "5000"),
        ],
    );

    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.7".to_string(),
        true,
        128 * GIB,
        MockDiskReader::new(10 * GIB),
        MetricsStore::new(),
    );

    let started = Instant::now();
    let inst = make_instance("aaaa77770001", "huge-live", 1, 2 * GIB, 0, false);
    sup.apply_desired(DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![inst],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;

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
        started.elapsed() < Duration::from_secs(4),
        "fetch should have been terminated immediately, not after 5s delay"
    );
    assert!(
        !paths.instance_port_file("aaaa77770001").exists(),
        "tesserax serve must not start after live DiskFull abort"
    );

    let halted_raw = fs::read_to_string(paths.halted_file()).expect("read halted.json");
    let halted_val: Value = serde_json::from_str(&halted_raw).unwrap();
    assert_eq!(halted_val["aaaa77770001"]["reason"], "disk_full");

    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn fetch_total_progress() {
    let state_dir = temp_state_dir("live-disk-ok");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    // disk_bytes = 0, 2.0 GB live total fits 50 GiB.
    let need_str = GIB.to_string();
    let wrapper = fake_tesserax_wrapper(
        &state_dir,
        &[
            ("FAKE_NEED", &need_str),
            (
                "FAKE_FETCH_STDERR",
                "download kindlingai/ok-live 0.0 B/2.0 GB 0%",
            ),
            ("FAKE_FETCH_DELAY_MS", "400"),
        ],
    );

    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.7".to_string(),
        true,
        128 * GIB,
        MockDiskReader::new(50 * GIB),
        MetricsStore::new(),
    );

    let inst = make_instance("aaaa88880001", "ok-live", 1, 2 * GIB, 0, false);
    sup.apply_desired(DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![inst],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;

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

    wait_for_port_file(&paths, "aaaa88880001").await;
    let st = sup.statuses().await;
    assert!(matches!(
        st[0].state,
        InstanceState::Loading | InstanceState::Running
    ));

    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn metal_blocks_overcommit() {
    let state_dir = temp_state_dir("metal-cerberus");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    // 32 GB M2 Max: `machine` clamps to 5.9, `size` 25.
    let metal_machine = r#"{"os":"macos","arch":"aarch64","device":"Apple M2 Max","backend":"metal","device_arch":"applegpu_g14s","driver":"","shares_host_memory":true,"device_memory_gb":25.0,"device_free_gb":5.9,"host_memory_gb":32.0,"host_available_gb":5.9}"#;
    let need_str = 11_132_104_192u64.to_string(); // 10.37 GiB
    let metal_free_str = (25 * GIB).to_string();
    let wrapper = fake_tesserax_wrapper(
        &state_dir,
        &[
            ("FAKE_MACHINE", metal_machine),
            ("FAKE_NEED", &need_str),
            ("FAKE_SIZE_BACKEND", "metal"),
            ("FAKE_SIZE_DEVICE_FREE", &metal_free_str),
        ],
    );

    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.7".to_string(),
        true,
        25 * GIB,
        MockDiskReader::new(500 * GIB),
        MetricsStore::new(),
    );

    // Reserve 7: effective 1. 11 fits (a), (c). 14 NoFit.
    let first = make_instance("aaaa99990001", "qwen4-mac", 1, 11 * GIB, GIB, false);
    let second = make_instance("aaaa99990002", "second-mac", 1, 14 * GIB, GIB, false);
    sup.apply_desired(DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![first, second],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;

    wait_for_port_file(&paths, "aaaa99990001").await;
    let statuses = sup.statuses().await;
    let s1 = statuses
        .iter()
        .find(|s| s.instance_id == "aaaa99990001")
        .unwrap();
    let s2 = statuses
        .iter()
        .find(|s| s.instance_id == "aaaa99990002")
        .unwrap();
    assert!(matches!(
        s1.state,
        InstanceState::Fetching | InstanceState::Loading | InstanceState::Running
    ));
    assert_eq!(s2.state, InstanceState::Failed);
    assert_eq!(s2.reason, Some(InstanceReason::NoFit));

    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn initial_headroom_split() {
    let state_dir = temp_state_dir("discrete-headroom-init");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    let discrete_24g = Supervisor::new(
        paths.clone(),
        PathBuf::from("/nonexistent/tesserax"),
        "0.6.9".to_string(),
        true,
        24 * GIB,
        false,
        MetricsStore::new(),
    );
    assert_eq!(discrete_24g.settings().await.headroom_bytes, 0);

    let discrete_16g = Supervisor::new(
        paths.clone(),
        PathBuf::from("/nonexistent/tesserax"),
        "0.6.9".to_string(),
        true,
        16 * GIB,
        false,
        MetricsStore::new(),
    );
    assert_eq!(discrete_16g.settings().await.headroom_bytes, 0);

    let unified_24g = Supervisor::new(
        paths,
        PathBuf::from("/nonexistent/tesserax"),
        "0.6.9".to_string(),
        true,
        24 * GIB,
        true,
        MetricsStore::new(),
    );
    assert_eq!(unified_24g.settings().await.headroom_bytes, 2 * GIB);

    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn refusals_write_logs() {
    let state_dir = temp_state_dir("pre-serve-logs");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    let need_str = GIB.to_string();
    let wrapper = fake_tesserax_wrapper(&state_dir, &[("FAKE_NEED", &need_str)]);

    // 2 GiB free, so 10 GiB disk_bytes trips disk_full.
    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.9".to_string(),
        true,
        128 * GIB,
        MockDiskReader::new(2 * GIB),
        MetricsStore::new(),
    );

    let mut bad_recipe = make_instance("bbbb11110001", "bad-recipe", 1, 2 * GIB, GIB, false);
    bad_recipe.recipe_toml = "[weights]\nhf = \"unpinned/repo\"\n".to_string();
    let gated_missing = make_instance("bbbb11110002", "gated-model", 1, 2 * GIB, GIB, true);
    let disk_full = make_instance("bbbb11110003", "disk-heavy", 1, 2 * GIB, 10 * GIB, false);

    sup.apply_desired(DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![bad_recipe, gated_missing, disk_full],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;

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

    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn sync_reprobes_free() {
    let state_dir = temp_state_dir("live-device-free");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    let free_file = state_dir.join("free_gb.txt");
    fs::write(&free_file, "1.6").unwrap();

    let script_path = state_dir.join("dynamic-tesserax.sh");
    let script = format!(
        "#!/bin/sh\nFREE=$(cat \"{}\")\nprintf '{{\"os\":\"linux\",\"arch\":\"x86_64\",\"device\":\"RTX 3090\",\"backend\":\"cuda\",\"shares_host_memory\":false,\"device_memory_gb\":24.0,\"device_free_gb\":%s,\"host_memory_gb\":64.0,\"host_available_gb\":40.0}}\\n' \"$FREE\"\n",
        free_file.display()
    );
    fs::write(&script_path, script).unwrap();
    fs::set_permissions(&script_path, fs::Permissions::from_mode(0o755)).unwrap();

    let first = probe_live_device_free(&script_path, &paths, None)
        .await
        .expect("first live probe");
    assert_eq!(first, (1.6 * GIB as f64).round() as u64);

    // Next sync probe must reflect 23.4 GiB free VRAM.
    fs::write(&free_file, "23.4").unwrap();
    let second = probe_live_device_free(&script_path, &paths, Some(first))
        .await
        .expect("second live probe");
    assert_eq!(second, (23.4 * GIB as f64).round() as u64);

    // If probing fails, fall back cleanly to the previous reading.
    let fallback =
        probe_live_device_free(Path::new("/nonexistent/tesserax"), &paths, Some(second)).await;
    assert_eq!(fallback, Some(second));

    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn discrete_zero_headroom() {
    let state_dir = temp_state_dir("discrete-zero-headroom");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    // 24 GiB RTX 3090, 23.7 GiB free, headroom 0.
    let cuda_machine = r#"{"os":"linux","arch":"x86_64","device":"RTX 3090","backend":"cuda","device_arch":"sm_86","driver":"550.54","shares_host_memory":false,"device_memory_gb":24.0,"device_free_gb":23.7,"host_memory_gb":64.0,"host_available_gb":40.0}"#;
    let probe = parse_machine_json(cuda_machine, "titan".into()).unwrap();
    let device_mem = probe.inventory.device_memory_bytes;
    let need_str = (23 * GIB).to_string();
    let wrapper = fake_tesserax_wrapper(
        &state_dir,
        &[("FAKE_MACHINE", cuda_machine), ("FAKE_NEED", &need_str)],
    );

    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.9".to_string(),
        true,
        device_mem,
        MockDiskReader::new(500 * GIB),
        MetricsStore::new(),
    );

    // Headroom 0 must NOT evict, even at 0 available.
    let mem_reader = MockMemoryReader::new(0);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let wd_handle = tokio::spawn(run_watchdog_with_interval(
        Arc::clone(&sup),
        Arc::clone(&mem_reader) as Arc<dyn MemoryReader>,
        Some(probe),
        Duration::from_millis(25),
        shutdown_rx,
    ));

    // 23 GiB fits at headroom 0. Second 2 GiB: NoFit.
    let big = make_instance("cccc11110001", "qwen4-23g", 1, 23 * GIB, GIB, false);
    let overflow = make_instance("cccc11110002", "overflow-2g", 1, 2 * GIB, GIB, false);
    sup.apply_desired(DesiredState {
        settings: default_settings(default_headroom_bytes(device_mem, false)),
        keys: vec![],
        instances: vec![big, overflow],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;

    wait_for_port_file(&paths, "cccc11110001").await;
    // Wait well past 3 watchdog samples at 0 available.
    tokio::time::sleep(Duration::from_millis(200)).await;

    let statuses = sup.statuses().await;
    let s1 = statuses
        .iter()
        .find(|s| s.instance_id == "cccc11110001")
        .unwrap();
    let s2 = statuses
        .iter()
        .find(|s| s.instance_id == "cccc11110002")
        .unwrap();
    assert!(
        matches!(
            s1.state,
            InstanceState::Fetching | InstanceState::Loading | InstanceState::Running
        ),
        "23 GiB model on 24 GiB discrete GPU with headroom=0 must stay active, got {:?}",
        s1.state
    );
    assert_eq!(s2.state, InstanceState::Failed);
    assert_eq!(s2.reason, Some(InstanceReason::NoFit));

    let _ = shutdown_tx.send(true);
    let _ = wd_handle.await;
    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn raised_context_budget() {
    let state_dir = temp_state_dir("knob-raised-serve");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    // 24 GiB, budget 14, raised max_model_len: need 18 GiB.
    let need_bytes = 18 * GIB;
    let capture_path = state_dir.join("serve-tessera-memory.txt");
    let bin = fake_tesserax_bin();
    let wrapper = state_dir.join("fake-tesserax-capture.sh");
    let script = format!(
        "#!/bin/sh\n\
export FAKE_BACKEND='cuda'\n\
export FAKE_SHARES_HOST_MEMORY='0'\n\
export FAKE_DEVICE_MEMORY_GB='24.0'\n\
export FAKE_DEVICE_FREE_GB='22.0'\n\
export FAKE_HOST_MEMORY_GB='64.0'\n\
export FAKE_HOST_AVAILABLE_GB='48.0'\n\
export FAKE_NEED='{need_bytes}'\n\
for arg in \"$@\"; do\n\
  if [ \"$arg\" = \"serve\" ]; then\n\
    printf '%s' \"$TESSERA_MEMORY\" > '{}'\n\
  fi\n\
done\n\
exec '{}' \"$@\"\n",
        capture_path.display(),
        bin.display(),
    );
    fs::write(&wrapper, script).unwrap();
    let mut perms = fs::metadata(&wrapper).unwrap().permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&wrapper, perms).unwrap();

    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.11".to_string(),
        true,
        24 * GIB,
        MockDiskReader::new(500 * GIB),
        MetricsStore::new(),
    );

    let mut inst = make_instance("dddd11110001", "qwen-long-ctx", 1, 14 * GIB, GIB, false);
    inst.knobs = InstanceKnobs {
        max_model_len: Some(32768),
        slots: None,
        served_model_name: None,
        kv_cache_tokens: None,
        default_reasoning_effort: None,
    };

    sup.apply_desired(DesiredState {
        settings: default_settings(2 * GIB),
        keys: vec![],
        instances: vec![inst],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;

    wait_for_port_file(&paths, "dddd11110001").await;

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

    let captured = fs::read_to_string(&capture_path).expect("serve should record TESSERA_MEMORY");
    assert_eq!(
        captured.trim(),
        need_bytes.to_string(),
        "tesserax serve must receive TESSERA_MEMORY = budget_bytes.max(need)"
    );

    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}
