use super::*;

pub async fn missing_probe(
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

pub async fn missing_asset(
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

pub async fn memory_pause(
    paths: &Paths,
    site_url: &str,
    client: &Client,
    shutdown_rx: &mut watch::Receiver<bool>,
    site_state: &Mutex<MockSiteState>,
) {
    let clock = FakeClock::new(20_000, 100, 5);
    let idle = FakeIdle::new(true);
    let gpu = FakeGpuProbe::new(Some(1));
    let mem = MockMemoryReader::new(4 * GIB); // below DONATE_BUDGET (8 GiB)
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

pub async fn reject_key(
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

pub async fn encoder_crashes(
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
