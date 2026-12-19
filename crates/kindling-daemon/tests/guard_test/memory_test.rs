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
