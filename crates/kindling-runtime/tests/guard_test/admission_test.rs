use super::*;

#[tokio::test]
async fn starts_when_alone() {
    let (state_dir, paths) = test_paths("alone");

    // Declares 200 GiB with 5 free, and `size` is broken.
    let (wrapper, size_ran) = broken_size(&state_dir);
    let sup = test_supervisor(&paths, wrapper, "0.6.7", 128 * GIB, 500 * GIB);
    let inst = make_instance("aaaa11110001", "big", 1, 200 * GIB, GIB, false);
    sup.apply_desired(desired_state(8 * GIB, vec![inst])).await;
    wait_for_port_file(&paths, "aaaa11110001").await;
    assert_eq!(sup.statuses().await[0].need_bytes, Some(200 * GIB));
    assert!(
        !size_ran.exists(),
        "the daemon must not run `tesserax size`"
    );
    cleanup(&sup, &state_dir).await;
}

#[tokio::test]
async fn concurrent_admit_once() {
    let (dir, paths) = test_paths("reconcile");
    let log = dir.join("argv.log");
    let wrapper = fake_tesserax_wrapper(&dir, &[("FAKE_DUMP_ENV", log.to_str().unwrap())]);
    let sup = test_supervisor(&paths, wrapper, "0.6.7", 20 * GIB, 500 * GIB);
    let id = "aaaa22220003";
    let desired = demo_state(id);

    // Socket and watcher can both reach admission.
    tokio::join!(
        sup.apply_desired(desired.clone()),
        sup.apply_desired(desired)
    );
    wait_for_port_file(&paths, id).await;
    sup.stop_all().await;
    let args = fs::read_to_string(log).unwrap();
    assert_eq!(args.matches(" serve ").count(), 1);
    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn refuses_second_instance() {
    let (state_dir, paths) = test_paths("budget-sum");

    // 5 GiB free: the first 7 starts, the second cannot.
    let sup = low_memory(&state_dir, &paths);
    admit_pair(&sup, &paths).await;
    check_capacity(&sup, "aaaa22220001", "aaaa22220002").await;
    assert!(!paths.instance_port_file("aaaa22220002").exists());
    let log = fs::read_to_string(paths.instance_log_file("aaaa22220002")).unwrap();
    assert!(
        log.contains("no_fit") && log.contains("needs 7.00 GiB but only 5.00 GiB is free"),
        "log: {log}"
    );
    cleanup(&sup, &state_dir).await;
}

#[tokio::test]
async fn crash_visible_backoff() {
    let (dir, paths) = test_paths("serve-crash");
    let sup = crash_once(&dir, &paths);
    sup.apply_desired(demo_state("aaaa44440001")).await;
    let saw_backoff = wait_recovery(&sup, &paths).await;
    sup.stop_all().await;
    let _ = fs::remove_dir_all(dir);
    assert!(saw_backoff);
}

#[tokio::test]
async fn watchdog_stops_newest() {
    let (state_dir, paths) = test_paths("watchdog");
    let wrapper = need_wrapper(&state_dir, GIB);
    let sup = test_supervisor(&paths, wrapper, "0.6.7", 128 * GIB, 500 * GIB);

    // Watchdog triggers below 4 GiB for 3 consecutive samples.
    let mem_reader = MockMemoryReader::new(32 * GIB);
    let (shutdown_tx, wd_handle) = start_watchdog(&sup, &mem_reader, None, 40);
    let (older, newer, both) = start_pair(&sup, &paths).await;
    trigger_watchdog(&mem_reader, &sup).await;
    check_eviction(&sup, &paths).await;
    check_halted(&sup, both).await;
    retry_newer(&sup, &paths, older, newer).await;
    stop_watchdog(shutdown_tx, wd_handle).await;
    cleanup(&sup, &state_dir).await;
}

#[tokio::test]
async fn remove_weights_safely() {
    let (state_dir, paths) = test_paths("weights");
    let (sentinel, used_dir) = seed_weights(&paths);
    let wrapper = need_wrapper(&state_dir, GIB);
    let sup = test_supervisor(&paths, wrapper, "0.6.7", 128 * GIB, 500 * GIB);
    let initial_weights = sup.cached_weights().await;
    assert_eq!(initial_weights.get("kindlingai/used-model"), Some(&4096));
    assert_eq!(initial_weights.get("kindlingai/unused-model"), Some(&8192));
    delete_weights(&sup).await;
    check_weights(&sup, &paths, &sentinel, &used_dir).await;
    cleanup(&sup, &state_dir).await;
}

#[tokio::test]
async fn gated_and_full() {
    let (state_dir, paths) = test_paths("gated-disk");
    let wrapper = need_wrapper(&state_dir, GIB);

    // 4 GiB free < disk_bytes 1 + headroom 5.
    let sup = test_supervisor(&paths, wrapper, "0.6.7", 128 * GIB, 4 * GIB);

    let gated_inst = gated_refusals(&sup, &paths).await;
    retry_cached(&paths, &sup, gated_inst).await;
    cleanup(&sup, &state_dir).await;
}
