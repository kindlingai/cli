use super::*;

#[tokio::test]
async fn metal_watchdog_oom() {
    let (state_dir, paths) = test_paths("metal-16gb-watchdog");
    let (sup, probe, device_mem) = metal_supervisor(&state_dir, &paths);

    // Reclaimable file cache leaves idle macOS 2.6 GiB available.
    let idle_avail = (2.6 * GIB as f64) as u64;
    let mem_reader = MockMemoryReader::new(idle_avail);
    let (shutdown_tx, wd_handle) = start_watchdog(&sup, &mem_reader, Some(probe), 30);
    let inst = make_instance("aaaa99990010", "gemma-compact", 1, 6 * GIB, GIB, false);
    check_idle(&sup, &paths, device_mem, &inst).await;

    // Headroom 4 GiB: true OOM (< 512 MiB) still evicts.
    sup.apply_desired(desired_state(4 * GIB, vec![inst])).await;
    mem_reader.set(400 * (1u64 << 20)); // 400 MiB < 512 MiB emergency floor
    wait_eviction(&sup).await;
    stop_watchdog(shutdown_tx, wd_handle).await;
    cleanup(&sup, &state_dir).await;
}

#[tokio::test]
async fn live_fetch_full() {
    let (state_dir, paths) = test_paths("live-disk-full");
    let sup = large_fetch(&state_dir, &paths);
    let started = Instant::now();
    let inst = make_instance("aaaa77770001", "huge-live", 1, 2 * GIB, 0, false);
    sup.apply_desired(desired_state(8 * GIB, vec![inst])).await;
    check_full(&sup, &paths, started).await;
    cleanup(&sup, &state_dir).await;
}

#[tokio::test]
async fn fetch_total_progress() {
    let (state_dir, paths) = test_paths("live-disk-ok");
    let sup = small_fetch(&state_dir, &paths);
    let inst = make_instance("aaaa88880001", "ok-live", 1, 2 * GIB, 0, false);
    sup.apply_desired(desired_state(8 * GIB, vec![inst])).await;
    wait_total(&sup, &paths).await;
    wait_for_port_file(&paths, "aaaa88880001").await;
    let st = sup.statuses().await;
    assert!(matches!(
        st[0].state,
        InstanceState::Loading | InstanceState::Running
    ));
    cleanup(&sup, &state_dir).await;
}

#[tokio::test]
async fn metal_blocks_overcommit() {
    let (state_dir, paths) = test_paths("metal-cerberus");
    let sup = mac_supervisor(&state_dir, &paths);

    admit_metal(&sup, &paths).await;
    check_capacity(&sup, "aaaa99990001", "aaaa99990002").await;
    cleanup(&sup, &state_dir).await;
}

#[tokio::test]
async fn initial_headroom_split() {
    let (state_dir, paths) = test_paths("discrete-headroom-init");
    for (memory, unified, expected) in [
        (24 * GIB, false, 0),
        (16 * GIB, false, 0),
        (24 * GIB, true, 2 * GIB),
    ] {
        let sup = initial_supervisor(&paths, memory, unified);
        assert_eq!(
            sup.settings().await.headroom_bytes,
            expected,
            "memory={memory}, unified={unified}"
        );
    }
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn refusals_write_logs() {
    let (state_dir, paths) = test_paths("pre-serve-logs");
    let wrapper = need_wrapper(&state_dir, GIB);

    // 2 GiB free, so 10 GiB disk_bytes trips disk_full.
    let sup = test_supervisor(&paths, wrapper, "0.6.9", 128 * GIB, 2 * GIB);
    apply_refusals(&sup).await;
    check_logs(&paths);
    cleanup(&sup, &state_dir).await;
}

#[tokio::test]
async fn sync_reprobes_free() {
    let (state_dir, paths) = test_paths("live-device-free");
    let (free_file, script_path) = changing_memory(&state_dir);
    let second = check_reprobe(&free_file, &script_path, &paths).await;

    // If probing fails, fall back cleanly to the previous reading.
    let fallback =
        probe_live_device_free(Path::new("/nonexistent/tesserax"), &paths, Some(second)).await;
    assert_eq!(fallback, Some(second));
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn discrete_zero_headroom() {
    let (state_dir, paths) = test_paths("discrete-zero-headroom");
    let (sup, probe, device_mem) = cuda_supervisor(&state_dir, &paths);

    // Headroom 0 must NOT evict, even at 0 available.
    let mem_reader = MockMemoryReader::new(0);
    let (shutdown_tx, wd_handle) = start_watchdog(&sup, &mem_reader, Some(probe), 25);

    admit_discrete(&sup, &paths, device_mem).await;
    check_capacity(&sup, "cccc11110001", "cccc11110002").await;
    stop_watchdog(shutdown_tx, wd_handle).await;
    cleanup(&sup, &state_dir).await;
}

#[tokio::test]
async fn raised_context_budget() {
    let (state_dir, paths) = test_paths("knob-raised-serve");
    let (sup, need_bytes, capture_path) = capture_budget(&state_dir, &paths);
    let inst = long_context();
    sup.apply_desired(desired_state(2 * GIB, vec![inst])).await;
    wait_for_port_file(&paths, "dddd11110001").await;
    check_budget(&sup, need_bytes, &capture_path).await;
    cleanup(&sup, &state_dir).await;
}

fn metal_supervisor(
    state_dir: &std::path::Path,
    paths: &Paths,
) -> (Arc<Supervisor>, kindling_core::machine::MachineProbe, u64) {
    // Real 16 GB M5: working set 11.8, idle 2.6 GiB.
    let metal_machine = r#"{"os":"macos","arch":"aarch64","device":"Apple M5","backend":"metal","device_arch":"applegpu_g17g","driver":"","shares_host_memory":true,"device_memory_gb":11.8,"device_free_gb":2.6,"host_memory_gb":16.0,"host_available_gb":2.6}"#;
    let probe = parse_machine_json(metal_machine, "mac.lan".into()).unwrap();
    let device_mem = probe.inventory.device_memory_bytes;
    let need_str = (5 * GIB).to_string();
    let metal_free_str = device_mem.to_string();
    let wrapper = fake_tesserax_wrapper(
        state_dir,
        &[
            ("FAKE_MACHINE", metal_machine),
            ("FAKE_NEED", &need_str),
            ("FAKE_SIZE_BACKEND", "metal"),
            ("FAKE_SIZE_DEVICE_FREE", &metal_free_str),
        ],
    );

    let sup = test_supervisor(paths, wrapper, "0.6.7", device_mem, 500 * GIB);
    (sup, probe, device_mem)
}

async fn check_idle(sup: &Arc<Supervisor>, paths: &Paths, device_mem: u64, inst: &DesiredInstance) {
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

async fn wait_eviction(sup: &Arc<Supervisor>) {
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

fn large_fetch(state_dir: &std::path::Path, paths: &Paths) -> Arc<Supervisor> {
    // disk_bytes = 0 skips pre-fetch refusal. Live total exceeds free.
    let need_str = GIB.to_string();
    let wrapper = fake_tesserax_wrapper(
        state_dir,
        &[
            ("FAKE_NEED", &need_str),
            (
                "FAKE_FETCH_STDERR",
                "download kindlingai/huge-live 0.0 B/20.0 GB 0%",
            ),
            ("FAKE_FETCH_DELAY_MS", "5000"),
        ],
    );

    test_supervisor(paths, wrapper, "0.6.7", 128 * GIB, 10 * GIB)
}

async fn check_full(sup: &Arc<Supervisor>, paths: &Paths, started: Instant) {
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
}

fn small_fetch(state_dir: &std::path::Path, paths: &Paths) -> Arc<Supervisor> {
    // disk_bytes = 0, 2.0 GB live total fits 50 GiB.
    let need_str = GIB.to_string();
    let wrapper = fake_tesserax_wrapper(
        state_dir,
        &[
            ("FAKE_NEED", &need_str),
            (
                "FAKE_FETCH_STDERR",
                "download kindlingai/ok-live 0.0 B/2.0 GB 0%",
            ),
            ("FAKE_FETCH_DELAY_MS", "400"),
        ],
    );

    test_supervisor(paths, wrapper, "0.6.7", 128 * GIB, 50 * GIB)
}

async fn wait_total(sup: &Arc<Supervisor>, paths: &Paths) {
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

fn mac_supervisor(state_dir: &std::path::Path, paths: &Paths) -> Arc<Supervisor> {
    // 32 GB M2 Max: `machine` clamps to 5.9, `size` 25.
    let metal_machine = r#"{"os":"macos","arch":"aarch64","device":"Apple M2 Max","backend":"metal","device_arch":"applegpu_g14s","driver":"","shares_host_memory":true,"device_memory_gb":25.0,"device_free_gb":5.9,"host_memory_gb":32.0,"host_available_gb":5.9}"#;
    let need_str = 11_132_104_192u64.to_string(); // 10.37 GiB
    let metal_free_str = (25 * GIB).to_string();
    let wrapper = fake_tesserax_wrapper(
        state_dir,
        &[
            ("FAKE_MACHINE", metal_machine),
            ("FAKE_NEED", &need_str),
            ("FAKE_SIZE_BACKEND", "metal"),
            ("FAKE_SIZE_DEVICE_FREE", &metal_free_str),
        ],
    );

    test_supervisor(paths, wrapper, "0.6.7", 25 * GIB, 500 * GIB)
}

fn initial_supervisor(paths: &Paths, memory: u64, unified: bool) -> Arc<Supervisor> {
    Supervisor::new(
        paths.clone(),
        PathBuf::from("/nonexistent/tesserax"),
        "0.6.9".to_string(),
        true,
        memory,
        unified,
        MetricsStore::new(),
    )
}

async fn apply_refusals(sup: &Arc<Supervisor>) {
    let mut bad_recipe = make_instance("bbbb11110001", "bad-recipe", 1, 2 * GIB, GIB, false);
    bad_recipe.recipe_toml = "[weights]\nhf = \"unpinned/repo\"\n".to_string();
    let gated_missing = make_instance("bbbb11110002", "gated-model", 1, 2 * GIB, GIB, true);
    let disk_full = make_instance("bbbb11110003", "disk-heavy", 1, 2 * GIB, 10 * GIB, false);

    sup.apply_desired(desired_state(
        8 * GIB,
        vec![bad_recipe, gated_missing, disk_full],
    ))
    .await;
}

fn check_logs(paths: &Paths) {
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

fn changing_memory(state_dir: &std::path::Path) -> (PathBuf, PathBuf) {
    let free_file = state_dir.join("free_gb.txt");
    fs::write(&free_file, "1.6").unwrap();

    let script_path = state_dir.join("dynamic-tesserax.sh");
    let script = format!(
        "#!/bin/sh\nFREE=$(cat \"{}\")\nprintf '{{\"os\":\"linux\",\"arch\":\"x86_64\",\"device\":\"RTX 3090\",\"backend\":\"cuda\",\"shares_host_memory\":false,\"device_memory_gb\":24.0,\"device_free_gb\":%s,\"host_memory_gb\":64.0,\"host_available_gb\":40.0}}\\n' \"$FREE\"\n",
        free_file.display()
    );
    fs::write(&script_path, script).unwrap();
    fs::set_permissions(&script_path, fs::Permissions::from_mode(0o755)).unwrap();
    (free_file, script_path)
}

fn cuda_supervisor(
    state_dir: &std::path::Path,
    paths: &Paths,
) -> (Arc<Supervisor>, kindling_core::machine::MachineProbe, u64) {
    // 24 GiB RTX 3090, 23.7 GiB free, headroom 0.
    let cuda_machine = r#"{"os":"linux","arch":"x86_64","device":"RTX 3090","backend":"cuda","device_arch":"sm_86","driver":"550.54","shares_host_memory":false,"device_memory_gb":24.0,"device_free_gb":23.7,"host_memory_gb":64.0,"host_available_gb":40.0}"#;
    let probe = parse_machine_json(cuda_machine, "titan".into()).unwrap();
    let device_mem = probe.inventory.device_memory_bytes;
    let need_str = (23 * GIB).to_string();
    let wrapper = fake_tesserax_wrapper(
        state_dir,
        &[("FAKE_MACHINE", cuda_machine), ("FAKE_NEED", &need_str)],
    );

    let sup = test_supervisor(paths, wrapper, "0.6.9", device_mem, 500 * GIB);
    (sup, probe, device_mem)
}

fn capture_budget(state_dir: &std::path::Path, paths: &Paths) -> (Arc<Supervisor>, u64, PathBuf) {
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

    let sup = test_supervisor(paths, wrapper, "0.6.11", 24 * GIB, 500 * GIB);
    (sup, need_bytes, capture_path)
}

async fn check_budget(sup: &Arc<Supervisor>, need_bytes: u64, capture_path: &std::path::Path) {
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

async fn admit_metal(sup: &Arc<Supervisor>, paths: &Paths) {
    // Reserve 7: effective 1. 11 fits (a), (c). 14 NoFit.
    let first = make_instance("aaaa99990001", "qwen4-mac", 1, 11 * GIB, GIB, false);
    let second = make_instance("aaaa99990002", "second-mac", 1, 14 * GIB, GIB, false);
    sup.apply_desired(desired_state(8 * GIB, vec![first, second]))
        .await;
    wait_for_port_file(paths, "aaaa99990001").await;
}

async fn admit_discrete(sup: &Arc<Supervisor>, paths: &Paths, device_mem: u64) {
    // 23 GiB fits at headroom 0. Second 2 GiB: NoFit.
    let big = make_instance("cccc11110001", "qwen4-23g", 1, 23 * GIB, GIB, false);
    let overflow = make_instance("cccc11110002", "overflow-2g", 1, 2 * GIB, GIB, false);
    sup.apply_desired(desired_state(
        default_headroom_bytes(device_mem, false),
        vec![big, overflow],
    ))
    .await;
    wait_for_port_file(paths, "cccc11110001").await;
    // Wait well past 3 watchdog samples at 0 available.
    tokio::time::sleep(Duration::from_millis(200)).await;
}

fn long_context() -> DesiredInstance {
    let mut inst = make_instance("dddd11110001", "qwen-long-ctx", 1, 14 * GIB, GIB, false);
    inst.knobs = InstanceKnobs {
        max_model_len: Some(32768),
        slots: None,
        served_model_name: None,
        kv_cache_tokens: None,
        default_reasoning_effort: None,
    };
    inst
}

async fn check_reprobe(
    free_file: &std::path::Path,
    script_path: &std::path::Path,
    paths: &Paths,
) -> u64 {
    let first = probe_live_device_free(script_path, paths, None)
        .await
        .expect("first live probe");
    assert_eq!(first, (1.6 * GIB as f64).round() as u64);

    // Next sync probe must reflect 23.4 GiB free VRAM.
    fs::write(free_file, "23.4").unwrap();
    let second = probe_live_device_free(script_path, paths, Some(first))
        .await
        .expect("second live probe");
    assert_eq!(second, (23.4 * GIB as f64).round() as u64);
    second
}
