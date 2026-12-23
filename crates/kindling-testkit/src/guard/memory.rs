use super::*;

pub fn metal_supervisor(
    state_dir: &std::path::Path,
    paths: &Paths,
) -> (Arc<Supervisor>, kindling_core::machine::MachineProbe, u64) {
    // Real 16 GB M5: working set 11.8, idle 2.6 GiB.
    let metal_machine = r#"{"os":"macos","arch":"aarch64","device":"Apple M5","backend":"metal","device_arch":"applegpu_g17g","driver":"","shares_host_memory":true,"device_memory_gb":11.8,"device_free_gb":2.6,"host_memory_gb":16.0,"host_available_gb":2.6}"#;
    let probe = parse_machine_json(metal_machine, "mac.lan".into()).unwrap();
    let device_mem = probe.inventory.device_memory_bytes;
    let wrapper = fake_tesserax_wrapper(state_dir, &[("FAKE_MACHINE", metal_machine)]);

    let sup = test_supervisor(paths, wrapper, "0.6.7", device_mem, 500 * GIB);
    (sup, probe, device_mem)
}

pub fn large_fetch(
    state_dir: &std::path::Path,
    paths: &Paths,
) -> (Arc<Supervisor>, impl Fn() -> Duration + use<>) {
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

    let sup = test_supervisor(paths, wrapper, "0.6.7", 128 * GIB, 10 * GIB);
    let start = Instant::now();
    (sup, move || start.elapsed())
}

pub fn small_fetch(state_dir: &std::path::Path, paths: &Paths) -> Arc<Supervisor> {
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

pub fn mac_supervisor(state_dir: &std::path::Path, paths: &Paths) -> Arc<Supervisor> {
    // 32 GB M2 Max: `machine` clamps free memory to 5.9.
    let metal_machine = r#"{"os":"macos","arch":"aarch64","device":"Apple M2 Max","backend":"metal","device_arch":"applegpu_g14s","driver":"","shares_host_memory":true,"device_memory_gb":25.0,"device_free_gb":5.9,"host_memory_gb":32.0,"host_available_gb":5.9}"#;
    let wrapper = fake_tesserax_wrapper(state_dir, &[("FAKE_MACHINE", metal_machine)]);

    test_supervisor(paths, wrapper, "0.6.7", 25 * GIB, 500 * GIB)
}

pub fn initial_supervisor(paths: &Paths, memory: u64, unified: bool) -> Arc<Supervisor> {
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

pub async fn apply_refusals(sup: &Arc<Supervisor>) {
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

pub fn changing_memory(state_dir: &std::path::Path) -> (PathBuf, PathBuf) {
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

pub fn cuda_supervisor(
    state_dir: &std::path::Path,
    paths: &Paths,
) -> (Arc<Supervisor>, kindling_core::machine::MachineProbe, u64) {
    // 24 GiB RTX 3090, 23.7 GiB free, headroom 0.
    let cuda_machine = r#"{"os":"linux","arch":"x86_64","device":"RTX 3090","backend":"cuda","device_arch":"sm_86","driver":"550.54","shares_host_memory":false,"device_memory_gb":24.0,"device_free_gb":23.7,"host_memory_gb":64.0,"host_available_gb":40.0}"#;
    let probe = parse_machine_json(cuda_machine, "titan".into()).unwrap();
    let device_mem = probe.inventory.device_memory_bytes;
    let wrapper = fake_tesserax_wrapper(state_dir, &[("FAKE_MACHINE", cuda_machine)]);

    let sup = test_supervisor(paths, wrapper, "0.6.9", device_mem, 500 * GIB);
    (sup, probe, device_mem)
}

/// Writes the `TESSERA_MEMORY` that `serve` gets to `<instance>/serve-memory.txt`.
pub fn capture_memory(state_dir: &std::path::Path, paths: &Paths) -> Arc<Supervisor> {
    let wrapper = state_dir.join("fake-tesserax-capture.sh");
    let script = format!(
        "#!/bin/sh\n\
if [ \"$3\" = serve ]; then printf '%s' \"$TESSERA_MEMORY\" > \"$2/serve-memory.txt\"; fi\n\
exec '{}' \"$@\"\n",
        fake_tesserax_bin().display(),
    );
    fs::write(&wrapper, script).unwrap();
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o755)).unwrap();
    test_supervisor(paths, wrapper, "0.6.11", 128 * GIB, 500 * GIB)
}

pub async fn admit_metal(sup: &Arc<Supervisor>, paths: &Paths) {
    // 25 GiB device: 15 does not fit beside 11.
    let first = make_instance("aaaa99990001", "qwen4-mac", 1, 11 * GIB, GIB, false);
    let second = make_instance("aaaa99990002", "second-mac", 1, 15 * GIB, GIB, false);
    sup.apply_desired(desired_state(8 * GIB, vec![first, second]))
        .await;
    wait_for_port_file(paths, "aaaa99990001").await;
}

pub async fn admit_discrete(sup: &Arc<Supervisor>, paths: &Paths, device_mem: u64) {
    // 2 GiB does not fit beside 23 still loading.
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
