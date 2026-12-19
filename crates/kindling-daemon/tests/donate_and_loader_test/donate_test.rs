use super::*;

#[test]
fn intel_is_supported() {
    assert!(is_supported_backend("cuda"));
    assert!(is_supported_backend("rocm"));
    assert!(is_supported_backend("metal"));
    assert!(is_supported_backend("intel"));
    assert!(!is_supported_backend("cpu"));

    // Verify apply_tesserax_env sets MODEL_LOADER_STORE only when provided.
    let (root, paths) = temp_paths("intel-env");
    check_store(&paths);
    check_no_store(&paths);
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn donate_duty_cycle() {
    let (root, paths) = temp_paths("donate-core");
    write_atomic(&paths.token_file(), b"machine-tok-123\n", true).unwrap();
    let site_state = mock_site(200, "eq_test_donate_key_xyz");
    let (site_url, site_srv) = spawn_mock_site(Arc::clone(&site_state)).await;
    let clock = FakeClock::new(36_000, 600, 10);
    let idle = FakeIdle::new(false);
    let gpu = FakeGpuProbe::new(Some(3));
    let sup_view = FakeSupervisorView::new(64);
    let mgr = duty_manager(&paths, &site_url, &clock, &idle, &gpu, &sup_view);
    let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let spec = check_waiting(&mgr, &paths, &idle, &sup_view, &mut shutdown_rx).await;
    start_encoding(&mgr, &paths, &clock, &mut shutdown_rx).await;
    let (loader_dir, listen) = check_encoder(&mgr, &root, &site_url);
    check_rest(&mgr, &clock, spec, &mut shutdown_rx).await;
    check_gpu(&mgr, &clock, &gpu, &mut shutdown_rx).await;
    disable_donate(&mgr, &loader_dir, &listen, &site_state).await;
    site_srv.abort();
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn donate_unsupported_paused() {
    let (root, paths) = temp_paths("donate-edges");
    write_atomic(&paths.token_file(), b"machine-tok-edge\n", true).unwrap();
    let site_state = mock_site(200, "eq_edge_key");
    let (site_url, site_srv) = spawn_mock_site(Arc::clone(&site_state)).await;
    let client = Client::builder().no_proxy().build().unwrap();
    let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
    missing_probe(&paths, &site_url, &client, &mut shutdown_rx).await;
    missing_asset(&paths, &site_url, &client, &mut shutdown_rx).await;
    memory_pause(&paths, &site_url, &client, &mut shutdown_rx, &site_state).await;
    site_srv.abort();
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn donate_crash_backoff() {
    let (root, paths) = temp_paths("donate-crash-401");
    write_atomic(&paths.token_file(), b"machine-tok-crash\n", true).unwrap();
    let site_state = mock_site(401, "eq_never");
    let (site_url, site_srv) = spawn_mock_site(Arc::clone(&site_state)).await;
    let client = Client::builder().no_proxy().build().unwrap();
    let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
    reject_key(&paths, &site_url, &client, &mut shutdown_rx).await;
    encoder_crashes(
        &paths,
        &site_url,
        &client,
        &mut shutdown_rx,
        &site_state,
        &root,
    )
    .await;
    site_srv.abort();
    let _ = fs::remove_dir_all(&root);
}

async fn missing_probe(
    paths: &Paths,
    site_url: &str,
    client: &Client,
    shutdown_rx: &mut watch::Receiver<bool>,
) {
    let clock = FakeClock::new(10_000, 100, 2);
    let mgr = idle_manager(
        paths,
        site_url,
        client,
        "intel",
        None,
        clock.clone(),
        StaticComponentResolver::ok(find_test_binary("fake_exlr8enc")),
    );
    mgr.apply_desired(Some(donate_spec("b", 50))).await;
    mgr.step(shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::NoGpuProbe);
    assert!(!mgr.is_encoder_running().await);
}

async fn missing_asset(
    paths: &Paths,
    site_url: &str,
    client: &Client,
    shutdown_rx: &mut watch::Receiver<bool>,
) {
    let clock = FakeClock::new(10_000, 100, 2);
    let mgr = idle_manager(
        paths,
        site_url,
        client,
        "intel",
        Some(0),
        clock.clone(),
        StaticComponentResolver::unsupported("no asset for intel"),
    );
    mgr.apply_desired(Some(donate_spec("c", 50))).await;
    mgr.step(shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Unsupported);
}

async fn memory_pause(
    paths: &Paths,
    site_url: &str,
    client: &Client,
    shutdown_rx: &mut watch::Receiver<bool>,
    site_state: &Mutex<MockSiteState>,
) {
    let clock = FakeClock::new(20_000, 100, 5);
    let idle = FakeIdle::new(true);
    let gpu = FakeGpuProbe::new(Some(1));
    let mem = FakeMemoryReader::new(4 * GIB); // below DONATE_BUDGET (8 GiB)
    let sup_view = FakeSupervisorView::new(64);
    let resolver = StaticComponentResolver::ok(find_test_binary("fake_exlr8enc"));
    let mgr = DonateManager::with_deps(
        paths.clone(),
        site_url.to_string(),
        site_url.to_string(),
        client.clone(),
        make_probe("cuda", 64),
        Arc::clone(&sup_view) as Arc<dyn DonateSupervisorView>,
        Arc::clone(&idle) as Arc<dyn DonateIdle>,
        gpu,
        Arc::clone(&mem) as Arc<dyn MemoryReader>,
        Arc::clone(&clock) as Arc<dyn DonateClock>,
        resolver,
        fast_timings(),
    );
    mgr.apply_desired(Some(donate_spec("d", 100))).await;
    expect_waiting(&mgr, shutdown_rx).await;

    // Give enough memory -> starts encoding.
    mem.set(32 * GIB);
    sup_view.set_active_budget(60 * GIB); // 60 + 8 > 64 -> still blocked!
    mgr.step(shutdown_rx).await;
    assert!(!mgr.is_encoder_running().await);

    sup_view.set_active_budget(56 * GIB); // 56 + 8 == 64 -> fits!
    mgr.step(shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Encoding);
    assert!(mgr.is_encoder_running().await);

    // Busy hosts pause and release claims after 900 seconds.
    idle.set(false);
    mgr.step(shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Paused);
    assert!(mgr.is_encoder_running().await);

    clock.advance(901);
    mgr.step(shutdown_rx).await;
    assert!(!mgr.is_encoder_running().await);
    assert_eq!(mgr.current_state().await, DonateState::Waiting);
    assert!(site_state.lock().unwrap().claims_delete_calls >= 1);
}

async fn reject_key(
    paths: &Paths,
    site_url: &str,
    client: &Client,
    shutdown_rx: &mut watch::Receiver<bool>,
) {
    let clock = FakeClock::new(80_000, 100, 22);
    let mgr = idle_manager(
        paths,
        site_url,
        client,
        "cuda",
        Some(0),
        clock.clone(),
        StaticComponentResolver::ok(find_test_binary("fake_exlr8enc")),
    );
    mgr.apply_desired(Some(donate_spec("1", 50))).await;
    mgr.step(shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Unsupported);
}

async fn encoder_crashes(
    paths: &Paths,
    site_url: &str,
    client: &Client,
    shutdown_rx: &mut watch::Receiver<bool>,
    site_state: &Mutex<MockSiteState>,
    root: &std::path::Path,
) {
    site_state.lock().unwrap().key_status = 200;
    site_state.lock().unwrap().issued_key = "eq_crash_key".to_string();

    // Fake encoder that exits 1 immediately.
    let crash_bin = root.join("crash-exlr8enc.sh");
    fs::write(&crash_bin, "#!/bin/sh\nexit 1\n").unwrap();
    fs::set_permissions(&crash_bin, fs::Permissions::from_mode(0o755)).unwrap();

    let clock = FakeClock::new(90_000, 100, 25);
    let mgr = idle_manager(
        paths,
        site_url,
        client,
        "cuda",
        Some(0),
        clock.clone(),
        StaticComponentResolver::ok(crash_bin),
    );
    mgr.apply_desired(Some(donate_spec("2", 100))).await;

    for attempt in 0..5 {
        // Spawn crashing child.
        mgr.step(shutdown_rx).await;
        assert!(mgr.is_encoder_running().await);
        // Wait briefly for `exit 1` to finish.
        tokio::time::sleep(Duration::from_millis(80)).await;
        // Detect exit.
        mgr.step(shutdown_rx).await;
        assert!(!mgr.is_encoder_running().await);

        if attempt < 4 {
            assert_eq!(mgr.current_state().await, DonateState::Waiting);
            // Before 60s backoff elapses, must NOT respawn.
            clock.advance(30);
            mgr.step(shutdown_rx).await;
            assert!(!mgr.is_encoder_running().await);
            // After 60s backoff elapses, ready to respawn.
            clock.advance(35);
        } else {
            assert_eq!(mgr.current_state().await, DonateState::Error);
        }
    }

    // Remains in Error even after advancing clock, until desired.donate changes.
    clock.advance(120);
    mgr.step(shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Error);

    mgr.apply_desired(Some(donate_spec("3", 100))).await;
    assert_eq!(mgr.current_state().await, DonateState::Waiting);
}
