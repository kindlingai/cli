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
    let mut cmd_with = tokio::process::Command::new("/usr/bin/env");
    let store = paths.loader_dir();
    apply_tesserax_env(
        &mut cmd_with,
        &paths,
        Some(4 * GIB),
        Some(&store),
        P2pEnv::default(),
    );
    let std_with = cmd_with.as_std();
    let envs_with: Vec<(&std::ffi::OsStr, Option<&std::ffi::OsStr>)> =
        std_with.get_envs().collect();
    assert!(
        envs_with
            .iter()
            .any(|(k, v)| *k == "MODEL_LOADER_STORE" && *v == Some(store.as_os_str()))
    );

    let mut cmd_without = tokio::process::Command::new("/usr/bin/env");
    apply_tesserax_env(
        &mut cmd_without,
        &paths,
        Some(4 * GIB),
        None,
        P2pEnv::default(),
    );
    let std_without = cmd_without.as_std();
    assert!(
        !std_without
            .get_envs()
            .any(|(k, _)| k == "MODEL_LOADER_STORE")
    );
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn donate_duty_cycle() {
    let (root, paths) = temp_paths("donate-core");
    write_atomic(&paths.token_file(), b"machine-tok-123\n", true).unwrap();

    let site_state = Arc::new(Mutex::new(MockSiteState {
        key_status: 200,
        issued_key: "eq_test_donate_key_xyz".to_string(),
        ..Default::default()
    }));
    let (site_url, site_srv) = spawn_mock_site(Arc::clone(&site_state)).await;

    // Start at unix_s = 36000 (10:00 UTC -> minute 600, hour_key 10).
    let clock = FakeClock::new(36_000, 600, 10);
    let idle = FakeIdle::new(false);
    let gpu = FakeGpuProbe::new(Some(3));
    let mem = FakeMemoryReader::new(64 * GIB);
    let sup_view = FakeSupervisorView::new(64);
    let fake_bin = find_test_binary("fake_exlr8enc");
    let resolver = StaticComponentResolver::ok(fake_bin);

    let client = Client::builder().no_proxy().build().unwrap();
    let mgr = DonateManager::with_deps(
        paths.clone(),
        site_url.clone(),
        site_url.clone(),
        client,
        make_probe("cuda", 64),
        Arc::clone(&sup_view) as Arc<dyn DonateSupervisorView>,
        Arc::clone(&idle) as Arc<dyn DonateIdle>,
        Arc::clone(&gpu) as Arc<dyn GpuProbe>,
        Arc::clone(&mem) as Arc<dyn MemoryReader>,
        Arc::clone(&clock) as Arc<dyn DonateClock>,
        resolver,
        fast_timings(),
    );

    let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);

    // 1. No work before 10 idle minutes.
    let spec = DesiredDonate {
        encoder_version: "a".repeat(40),
        pct: 50,
        hours: None,
        cache_gb: 20,
    };
    mgr.apply_desired(Some(spec.clone())).await;
    mgr.step(&mut shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Waiting);
    assert!(!mgr.is_encoder_running().await);
    assert_eq!(work_line_count(&paths), 0);

    // 2. A blocking instance stops donation even when idle.
    idle.set(true);
    sup_view.set_blocking(true);
    mgr.step(&mut shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Waiting);
    assert!(!mgr.is_encoder_running().await);
    sup_view.set_blocking(false);

    // 3. Outside 22:00..07:00 (wraps midnight) blocks at 10:00.
    let hours_spec = DesiredDonate {
        encoder_version: "a".repeat(40),
        pct: 50,
        hours: Some(DonateHours {
            start_min: 1320,
            end_min: 420,
        }),
        cache_gb: 20,
    };
    mgr.apply_desired(Some(hours_spec.clone())).await;
    mgr.step(&mut shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Waiting);
    assert!(!mgr.is_encoder_running().await);

    // 23:00 is inside the window, so encoding starts.
    clock.set_minute(1380);
    mgr.step(&mut shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Encoding);
    assert!(mgr.is_encoder_running().await);
    assert!(!mgr.busy_file().exists());
    assert!(mgr.key_file().is_file());
    let key_mode = fs::metadata(mgr.key_file()).unwrap().permissions().mode() & 0o777;
    assert_eq!(key_mode, 0o600);

    // Wait for fake_exlr8enc to append a "work" line.
    let _ = tokio::time::timeout(Duration::from_secs(3), async {
        while work_line_count(&paths) == 0 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(
        work_line_count(&paths) > 0,
        "fake_exlr8enc should append work"
    );

    let loader_dir = mgr.donate_dir().join("loader");
    let loader: Value =
        serde_json::from_slice(&fs::read(loader_dir.join("started.json")).unwrap()).unwrap();
    let encoder: Value =
        serde_json::from_slice(&fs::read(mgr.work_dir().join("started.json")).unwrap()).unwrap();
    assert_eq!(loader["models_count"], 1);
    assert_eq!(loader["has_hf_token"], false);
    assert_eq!(encoder["has_hf_token"], false);
    assert_eq!(encoder["url"], site_url);
    let listen = loader["listen"].as_str().unwrap();
    assert!(listen.starts_with("127.0.0.1:"));
    assert_eq!(encoder["hf_endpoint"], format!("http://{listen}/hf"));
    assert_eq!(encoder["cache_gb"], "10");
    assert!(
        encoder["args"]
            .as_array()
            .unwrap()
            .windows(2)
            .any(|pair| pair[0] == "--shared-hess-cache"
                && pair[1] == root.join("campfire/shared-hess").to_str().unwrap())
    );

    // 4. 50% duty cycle: stop at 1800s/hour, resume next hour.
    mgr.apply_desired(Some(spec.clone())).await;
    // 3x500s (under 600s listen) + 300s = 1800s.
    for _ in 0..3 {
        clock.advance(500);
        mgr.step(&mut shutdown_rx).await;
    }
    clock.advance(300);
    mgr.step(&mut shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Resting);
    assert!(mgr.busy_file().exists());
    assert_eq!(mgr.status().await.unwrap().active_s_total, 1800);
    // Persisted total file should have been written.
    let persisted: u64 = fs::read_to_string(mgr.total_file())
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(persisted >= 1000);

    // Advance into the next clock hour.
    clock.advance(1850);
    mgr.step(&mut shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Encoding);
    assert!(!mgr.busy_file().exists());

    // 5. GPU at 40% blocks on next listen (600s).
    gpu.set(Some(40));
    clock.advance(600);
    mgr.step(&mut shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Paused);
    assert!(mgr.busy_file().exists());

    // Still blocked at 2% until IDLE_WINDOW (600s) passes.
    gpu.set(Some(2));
    clock.advance(300);
    mgr.step(&mut shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Paused);

    // After 600s block expires, resumes encoding!
    clock.advance(305);
    mgr.step(&mut shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Encoding);

    // 6. `donate = null` kills, deletes claims, removes key/hf/work.
    mgr.apply_desired(None).await;
    assert_eq!(mgr.current_state().await, DonateState::Off);
    assert!(!mgr.is_encoder_running().await);
    assert!(!mgr.key_file().exists(), "donate key must be removed");
    assert!(!mgr.hf_dir().exists(), "donate hf/ must be removed");
    assert!(!loader_dir.exists(), "donation must remove its root store");
    assert!(std::net::TcpStream::connect(listen).is_err());
    assert!(!mgr.work_dir().exists(), "donate work/ must be removed");
    {
        let st = site_state.lock().unwrap();
        assert_eq!(st.claims_delete_calls, 1);
        assert_eq!(
            st.claims_delete_auth.as_deref(),
            Some("Bearer eq_test_donate_key_xyz")
        );
        assert_eq!(st.claims_delete_proto.as_deref(), Some("1"));
    }

    site_srv.abort();
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn donate_unsupported_paused() {
    let (root, paths) = temp_paths("donate-edges");
    write_atomic(&paths.token_file(), b"machine-tok-edge\n", true).unwrap();

    let site_state = Arc::new(Mutex::new(MockSiteState {
        key_status: 200,
        issued_key: "eq_edge_key".to_string(),
        ..Default::default()
    }));
    let (site_url, site_srv) = spawn_mock_site(Arc::clone(&site_state)).await;
    let client = Client::builder().no_proxy().build().unwrap();
    let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);

    // 1. GPU probe None => no_gpu_probe and never allows.
    {
        let clock = FakeClock::new(10_000, 100, 2);
        let idle = FakeIdle::new(true);
        let gpu = FakeGpuProbe::new(None);
        let mem = FakeMemoryReader::new(64 * GIB);
        let sup_view = FakeSupervisorView::new(64);
        let resolver = StaticComponentResolver::ok(find_test_binary("fake_exlr8enc"));
        let mgr = DonateManager::with_deps(
            paths.clone(),
            site_url.clone(),
            site_url.clone(),
            client.clone(),
            make_probe("intel", 64),
            sup_view,
            idle,
            gpu,
            mem,
            clock,
            resolver,
            fast_timings(),
        );
        mgr.apply_desired(Some(DesiredDonate {
            encoder_version: "b".repeat(40),
            pct: 50,
            hours: None,
            cache_gb: 20,
        }))
        .await;
        mgr.step(&mut shutdown_rx).await;
        assert_eq!(mgr.current_state().await, DonateState::NoGpuProbe);
        assert!(!mgr.is_encoder_running().await);
    }

    // 2. Unsupported component => DonateState::Unsupported.
    {
        let clock = FakeClock::new(10_000, 100, 2);
        let idle = FakeIdle::new(true);
        let gpu = FakeGpuProbe::new(Some(0));
        let mem = FakeMemoryReader::new(64 * GIB);
        let sup_view = FakeSupervisorView::new(64);
        let resolver = StaticComponentResolver::unsupported("no asset for intel");
        let mgr = DonateManager::with_deps(
            paths.clone(),
            site_url.clone(),
            site_url.clone(),
            client.clone(),
            make_probe("intel", 64),
            sup_view,
            idle,
            gpu,
            mem,
            clock,
            resolver,
            fast_timings(),
        );
        mgr.apply_desired(Some(DesiredDonate {
            encoder_version: "c".repeat(40),
            pct: 50,
            hours: None,
            cache_gb: 20,
        }))
        .await;
        mgr.step(&mut shutdown_rx).await;
        assert_eq!(mgr.current_state().await, DonateState::Unsupported);
    }

    // 3. Memory check & PAUSED_KILL_AFTER (900s).
    {
        let clock = FakeClock::new(20_000, 100, 5);
        let idle = FakeIdle::new(true);
        let gpu = FakeGpuProbe::new(Some(1));
        let mem = FakeMemoryReader::new(4 * GIB); // below DONATE_BUDGET (8 GiB)
        let sup_view = FakeSupervisorView::new(64);
        let resolver = StaticComponentResolver::ok(find_test_binary("fake_exlr8enc"));
        let mgr = DonateManager::with_deps(
            paths.clone(),
            site_url.clone(),
            site_url.clone(),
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
        mgr.apply_desired(Some(DesiredDonate {
            encoder_version: "d".repeat(40),
            pct: 100,
            hours: None,
            cache_gb: 20,
        }))
        .await;
        mgr.step(&mut shutdown_rx).await;
        assert_eq!(mgr.current_state().await, DonateState::Waiting);
        assert!(!mgr.is_encoder_running().await);

        // Give enough memory -> starts encoding.
        mem.set(32 * GIB);
        sup_view.set_active_budget(60 * GIB); // 60 + 8 > 64 -> still blocked!
        mgr.step(&mut shutdown_rx).await;
        assert!(!mgr.is_encoder_running().await);

        sup_view.set_active_budget(56 * GIB); // 56 + 8 == 64 -> fits!
        mgr.step(&mut shutdown_rx).await;
        assert_eq!(mgr.current_state().await, DonateState::Encoding);
        assert!(mgr.is_encoder_running().await);

        // Become non-idle -> paused, then after 900s killed + claims released!
        idle.set(false);
        mgr.step(&mut shutdown_rx).await;
        assert_eq!(mgr.current_state().await, DonateState::Paused);
        assert!(mgr.is_encoder_running().await);

        clock.advance(901);
        mgr.step(&mut shutdown_rx).await;
        assert!(!mgr.is_encoder_running().await);
        assert_eq!(mgr.current_state().await, DonateState::Waiting);
        assert!(site_state.lock().unwrap().claims_delete_calls >= 1);
    }

    site_srv.abort();
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn donate_crash_backoff() {
    let (root, paths) = temp_paths("donate-crash-401");
    write_atomic(&paths.token_file(), b"machine-tok-crash\n", true).unwrap();

    let site_state = Arc::new(Mutex::new(MockSiteState {
        key_status: 401,
        issued_key: "eq_never".to_string(),
        ..Default::default()
    }));
    let (site_url, site_srv) = spawn_mock_site(Arc::clone(&site_state)).await;
    let client = Client::builder().no_proxy().build().unwrap();
    let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);

    // 1. HTTP 401 on /api/v1/agent/donate/key => DonateState::Unsupported.
    {
        let clock = FakeClock::new(80_000, 100, 22);
        let idle = FakeIdle::new(true);
        let gpu = FakeGpuProbe::new(Some(0));
        let mem = FakeMemoryReader::new(64 * GIB);
        let sup_view = FakeSupervisorView::new(64);
        let resolver = StaticComponentResolver::ok(find_test_binary("fake_exlr8enc"));
        let mgr = DonateManager::with_deps(
            paths.clone(),
            site_url.clone(),
            site_url.clone(),
            client.clone(),
            make_probe("cuda", 64),
            sup_view,
            idle,
            gpu,
            mem,
            clock,
            resolver,
            fast_timings(),
        );
        mgr.apply_desired(Some(DesiredDonate {
            encoder_version: "1".repeat(40),
            pct: 50,
            hours: None,
            cache_gb: 20,
        }))
        .await;
        mgr.step(&mut shutdown_rx).await;
        assert_eq!(mgr.current_state().await, DonateState::Unsupported);
    }

    // 2. 5 exits/hour means `Error` (60s restart backoff).
    {
        site_state.lock().unwrap().key_status = 200;
        site_state.lock().unwrap().issued_key = "eq_crash_key".to_string();

        // Fake encoder that exits 1 immediately.
        let crash_bin = root.join("crash-exlr8enc.sh");
        fs::write(&crash_bin, "#!/bin/sh\nexit 1\n").unwrap();
        fs::set_permissions(&crash_bin, fs::Permissions::from_mode(0o755)).unwrap();

        let clock = FakeClock::new(90_000, 100, 25);
        let idle = FakeIdle::new(true);
        let gpu = FakeGpuProbe::new(Some(0));
        let mem = FakeMemoryReader::new(64 * GIB);
        let sup_view = FakeSupervisorView::new(64);
        let resolver = StaticComponentResolver::ok(crash_bin);
        let mgr = DonateManager::with_deps(
            paths.clone(),
            site_url.clone(),
            site_url.clone(),
            client.clone(),
            make_probe("cuda", 64),
            sup_view,
            idle,
            gpu,
            mem,
            Arc::clone(&clock) as Arc<dyn DonateClock>,
            resolver,
            fast_timings(),
        );
        mgr.apply_desired(Some(DesiredDonate {
            encoder_version: "2".repeat(40),
            pct: 100,
            hours: None,
            cache_gb: 20,
        }))
        .await;

        for attempt in 0..5 {
            // Spawn crashing child.
            mgr.step(&mut shutdown_rx).await;
            assert!(mgr.is_encoder_running().await);
            // Wait briefly for `exit 1` to finish.
            tokio::time::sleep(Duration::from_millis(80)).await;
            // Detect exit.
            mgr.step(&mut shutdown_rx).await;
            assert!(!mgr.is_encoder_running().await);

            if attempt < 4 {
                assert_eq!(mgr.current_state().await, DonateState::Waiting);
                // Before 60s backoff elapses, must NOT respawn.
                clock.advance(30);
                mgr.step(&mut shutdown_rx).await;
                assert!(!mgr.is_encoder_running().await);
                // After 60s backoff elapses, ready to respawn.
                clock.advance(35);
            } else {
                assert_eq!(mgr.current_state().await, DonateState::Error);
            }
        }

        // Remains in Error even after advancing clock, until desired.donate changes.
        clock.advance(120);
        mgr.step(&mut shutdown_rx).await;
        assert_eq!(mgr.current_state().await, DonateState::Error);

        mgr.apply_desired(Some(DesiredDonate {
            encoder_version: "3".repeat(40),
            pct: 100,
            hours: None,
            cache_gb: 20,
        }))
        .await;
        assert_eq!(mgr.current_state().await, DonateState::Waiting);
    }

    site_srv.abort();
    let _ = fs::remove_dir_all(&root);
}
