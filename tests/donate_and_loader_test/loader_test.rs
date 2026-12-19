use super::*;

#[tokio::test]
async fn proxy_stops_encoder() {
    let (root, paths) = temp_paths("donate-proxy");
    write_atomic(&paths.token_file(), b"machine-tok-proxy\n", true).unwrap();

    let site_state = Arc::new(Mutex::new(MockSiteState {
        key_status: 200,
        issued_key: "eq_proxy_key".to_string(),
        ..Default::default()
    }));
    let (site_url, site_srv) = spawn_mock_site(Arc::clone(&site_state)).await;

    let tesserax_bin = find_test_binary("fake_tesserax");
    let metrics = MetricsStore::new();
    let probe = make_probe("cuda", 64);
    let supervisor = Supervisor::new(
        paths.clone(),
        tesserax_bin,
        "0.6.11".to_string(),
        true,
        64 * GIB,
        false,
        Arc::clone(&metrics),
    );

    // A running fake instance so proxy forwards a real request.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_port = listener.local_addr().unwrap().port();
    drop(listener);

    supervisor
        .apply_desired(DesiredState {
            settings: DesiredSettings {
                bind: "127.0.0.1".to_string(),
                port: proxy_port,
                headroom_bytes: 0,
                auto_update: false,
                realtime: false,
                playground: false,
                ..Default::default()
            },
            instances: vec![DesiredInstance {
                instance_id: "inst00000001".to_string(),
                start_seq: 1,
                catalog_id: "cat1".to_string(),
                revision: 1,
                workload: "llm".to_string(),
                profile: None,
                gated: false,
                recipe_toml: format!(
                    "name = \"mini\"\n[weights]\nhf = \"org/mini@{REV_A}\"\n[serve]\ntask = \"generate\"\n"
                ),
                budget_bytes: 16 * GIB,
                disk_bytes: 0,
                min_tesserax: None,
                knobs: InstanceKnobs::default(),
                cluster: None,
            }],
            ..DesiredState::default()
        })
        .await;

    let _ = tokio::time::timeout(Duration::from_secs(10), async {
        while supervisor.running_endpoints().await.is_empty() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(!supervisor.running_endpoints().await.is_empty());

    let clock = FakeClock::new(50_000, 600, 13);
    let idle_real = IdleTracker::new();
    let idle_fake = FakeIdle::new(true);
    let gpu = FakeGpuProbe::new(Some(0));
    let mem = FakeMemoryReader::new(64 * GIB);
    let resolver = StaticComponentResolver::ok(find_test_binary("fake_exlr8enc"));
    let client = Client::builder().no_proxy().build().unwrap();

    let donate = DonateManager::with_deps(
        paths.clone(),
        site_url.clone(),
        site_url.clone(),
        client.clone(),
        probe.clone(),
        Arc::clone(&supervisor) as Arc<dyn DonateSupervisorView>,
        Arc::clone(&idle_fake) as Arc<dyn DonateIdle>,
        gpu,
        mem,
        clock,
        resolver,
        fast_timings(),
    );
    supervisor.attach_donate(Arc::clone(&donate)).await;

    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    donate
        .apply_desired(Some(DesiredDonate {
            encoder_version: "e".repeat(40),
            pct: 100,
            hours: None,
            cache_gb: 20,
        }))
        .await;
    donate.step(&mut shutdown_rx).await;
    assert_eq!(donate.current_state().await, DonateState::Encoding);
    assert!(!donate.busy_file().exists());

    // Wait for fake_exlr8enc to start producing work lines.
    let _ = tokio::time::timeout(Duration::from_secs(3), async {
        while work_line_count(&paths) < 2 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(work_line_count(&paths) >= 2);

    // Start proxy with donate attached.
    let active_link: ActiveLink = Arc::new(RwLock::new(None));
    let ctx = ProxyContext::new(
        paths.clone(),
        probe,
        "0.6.11".to_string(),
        Arc::clone(&supervisor),
        Arc::clone(&metrics),
        active_link,
        Arc::clone(&idle_real),
    )
    .with_donate(Arc::clone(&donate));
    let proxy_task = tokio::spawn(run_proxy(ctx, shutdown_rx.clone()));
    let _ = tokio::time::timeout(Duration::from_secs(3), async {
        while !paths.port_file().exists() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;

    // A proxied chat must write the busy file within 100ms.
    let t0 = Instant::now();
    let resp = client
        .post(format!("http://127.0.0.1:{proxy_port}/v1/chat/completions"))
        .json(&json!({"model": "mini", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success());
    let elapsed = t0.elapsed();
    assert!(
        donate.busy_file().exists(),
        "busy file must be created immediately on proxied request"
    );
    assert!(
        elapsed < Duration::from_secs(2),
        "proxied request should return promptly"
    );

    // Confirm fake_exlr8enc stopped writing work lines after busy appeared.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let count_after_pause = work_line_count(&paths);
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert_eq!(
        work_line_count(&paths),
        count_after_pause,
        "encoder must not produce work while busy file exists"
    );

    // Watchdog stops the encoder first. Unpause it.
    donate.step(&mut shutdown_rx).await;
    assert!(donate.is_encoder_running().await);
    let low_mem = FakeMemoryReader::new(100);
    // Give headroom > 0 so watchdog threshold > 100.
    supervisor
        .apply_desired(DesiredState {
            settings: DesiredSettings {
                bind: "127.0.0.1".to_string(),
                port: proxy_port,
                headroom_bytes: 8 * GIB,
                auto_update: false,
                realtime: false,
                playground: false,
                ..Default::default()
            },
            instances: vec![DesiredInstance {
                instance_id: "inst00000001".to_string(),
                start_seq: 1,
                catalog_id: "cat1".to_string(),
                revision: 1,
                workload: "llm".to_string(),
                profile: None,
                gated: false,
                recipe_toml: format!(
                    "name = \"mini\"\n[weights]\nhf = \"org/mini@{REV_A}\"\n[serve]\ntask = \"generate\"\n"
                ),
                budget_bytes: 16 * GIB,
                disk_bytes: 0,
                min_tesserax: None,
                knobs: InstanceKnobs::default(),
                cluster: None,
            }],
            donate: Some(DesiredDonate {
                encoder_version: "e".repeat(40),
                pct: 100,
                hours: None,
                cache_gb: 20,
            }),
            ..DesiredState::default()
        })
        .await;

    let (wd_stop_tx, wd_stop_rx) = watch::channel(false);
    let wd_task = tokio::spawn(run_watchdog_with_donate(
        Arc::clone(&supervisor),
        low_mem,
        None,
        Some(Arc::clone(&donate)),
        Duration::from_millis(20),
        wd_stop_rx,
    ));

    let _ = tokio::time::timeout(Duration::from_secs(3), async {
        while donate.is_encoder_running().await {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    let _ = wd_stop_tx.send(true);
    let _ = wd_task.await;

    assert!(
        !donate.is_encoder_running().await,
        "watchdog must stop donation encoder first"
    );
    assert!(
        !supervisor.running_endpoints().await.is_empty(),
        "watchdog must leave inference instance running on first eviction when encoder was stopped"
    );

    let _ = shutdown_tx.send(true);
    let _ = proxy_task.await;
    supervisor.stop_all().await;
    site_srv.abort();
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn loader_v020_env() {
    let (root, paths) = temp_paths("model-loader");
    // Write an HF_TOKEN to verify model-loader NEVER receives it!
    write_atomic(&paths.hf_token_file(), b"hf_super_secret_token\n", true).unwrap();

    let fake_loader_bin = find_test_binary("fake_model_loader");
    let fake_tesserax_bin = find_test_binary("fake_tesserax");

    let ifaces = vec![Interface {
        name: "eth0".to_string(),
        addrs: vec![(Ipv4Addr::new(192, 168, 50, 10), 24)],
        default_route: true,
        rdma: vec![],
    }];
    let loader = LoaderManager::with_deps(
        paths.clone(),
        "http://127.0.0.1:1".to_string(),
        "intel".to_string(),
        StaticComponentResolver::ok(fake_loader_bin),
        true,
        Arc::new(move || ifaces.clone()),
    );

    let metrics = MetricsStore::new();
    let supervisor = Supervisor::new(
        paths.clone(),
        fake_tesserax_bin,
        "0.6.11".to_string(),
        true,
        64 * GIB,
        false,
        Arc::clone(&metrics),
    );
    supervisor.attach_loader(Arc::clone(&loader)).await;

    // 1. Verify off-network listen is refused.
    loader
        .apply_desired(
            Some(DesiredModelLoader {
                version: "0.2.0".to_string(),
                listen: "8.8.8.8:7762".to_string(),
                peers: vec![],
                ..Default::default()
            }),
            &[],
        )
        .await;
    assert_eq!(loader.state().await, LoaderState::Error);

    // 2. One valid and one off-network peer. Gated and non-gated.
    let open_inst = DesiredInstance {
        instance_id: "open00000001".to_string(),
        start_seq: 1,
        catalog_id: "open-cat".to_string(),
        revision: 1,
        workload: "llm".to_string(),
        profile: None,
        gated: false,
        recipe_toml: format!(
            "name = \"open-model\"\n[weights]\nhf = \"Qwen/Qwen3-0.6B@{REV_A}\"\n[serve]\ntask = \"generate\"\n"
        ),
        budget_bytes: 8 * GIB,
        disk_bytes: 0,
        min_tesserax: None,
        knobs: InstanceKnobs::default(),
        cluster: None,
    };
    let gated_inst = DesiredInstance {
        instance_id: "gate00000002".to_string(),
        start_seq: 1,
        catalog_id: "gated-cat".to_string(),
        revision: 1,
        workload: "llm".to_string(),
        profile: None,
        gated: true,
        recipe_toml: format!(
            "name = \"gated-model\"\n[weights]\nhf = \"meta-llama/Llama-3@{REV_B}\"\n[serve]\ntask = \"generate\"\n"
        ),
        budget_bytes: 8 * GIB,
        disk_bytes: 0,
        min_tesserax: None,
        knobs: InstanceKnobs::default(),
        cluster: None,
    };

    let loader_spec = DesiredModelLoader {
        version: "0.2.0".to_string(),
        listen: "127.0.0.1:7762".to_string(),
        peers: vec![
            "192.168.50.20:7762".to_string(),
            "203.0.113.5:7762".to_string(), // off-network -> must be dropped!
        ],
        ..Default::default()
    };

    // Start loader first and wait until it reaches Running.
    loader
        .apply_desired(
            Some(loader_spec.clone()),
            &[open_inst.clone(), gated_inst.clone()],
        )
        .await;
    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        while loader.state().await != LoaderState::Running {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert_eq!(loader.state().await, LoaderState::Running);

    // Check started.json from fake_model_loader: no HF_TOKEN, off-network peer dropped,
    // and empty selection.toml passed so model-loader never mirrors the full catalog eagerly.
    let started: Value =
        serde_json::from_str(&fs::read_to_string(paths.loader_dir().join("started.json")).unwrap())
            .unwrap();
    assert_eq!(started["has_hf_token"], Value::Bool(false));
    assert_eq!(
        started["peers"],
        Value::String("192.168.50.20:7762".to_string())
    );
    let args: Vec<&str> = started["args"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    let sel_idx = args.iter().position(|a| *a == "--selection").unwrap();
    assert_eq!(
        std::path::Path::new(args[sel_idx + 1]),
        loader.selection_file().as_path()
    );
    assert_eq!(
        fs::read_to_string(loader.selection_file()).unwrap().trim(),
        "wanted = []"
    );

    // catalog.toml is valid model-loader v0.2.0, excluding gated repos.
    let cat_raw = fs::read_to_string(loader.catalog_file()).unwrap();
    let cat: LoaderCatalog = toml::from_str(&cat_raw).unwrap();
    assert_eq!(cat.models.len(), 1);
    assert_eq!(cat.models[0].name, "Qwen--Qwen3-0.6B");
    assert_eq!(cat.models[0].revision, REV_A);
    assert_eq!(cat.models[0].source.kind.as_deref(), Some("huggingface"));
    assert_eq!(
        cat.models[0].source.repo.as_deref(),
        Some("Qwen/Qwen3-0.6B")
    );

    // Verify `PUT /requests/{name}` and `GET /catalog` over the socket.
    {
        let mut s = UnixStream::connect(loader.socket_file()).unwrap();
        let body = r#"{"model":"Qwen--Qwen3-0.6B"}"#;
        let req = format!(
            "PUT /requests/Qwen--Qwen3-0.6B HTTP/1.0\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        s.write_all(req.as_bytes()).unwrap();
        let mut out = String::new();
        s.read_to_string(&mut out).unwrap();
        assert!(out.contains("200 OK"), "PUT /requests failed: {out}");
    }

    // Now apply open and gated instances to Supervisor.
    supervisor
        .apply_desired(DesiredState {
            instances: vec![open_inst.clone(), gated_inst.clone()],
            model_loader: Some(loader_spec),
            ..DesiredState::default()
        })
        .await;

    let _ = tokio::time::timeout(Duration::from_secs(10), async {
        while supervisor.running_endpoints().await.len() < 2 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert_eq!(supervisor.running_endpoints().await.len(), 2);

    // Check child environments dumped by fake_tesserax!
    let open_env: Value = serde_json::from_str(
        &fs::read_to_string(paths.instance_dir("open00000001").join("serve_env.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        open_env["model_loader_store"].as_str(),
        Some(paths.loader_dir().to_str().unwrap()),
        "non-gated instance must receive MODEL_LOADER_STORE"
    );

    let gated_env: Value = serde_json::from_str(
        &fs::read_to_string(paths.instance_dir("gate00000002").join("serve_env.json")).unwrap(),
    )
    .unwrap();
    assert!(
        gated_env["model_loader_store"].is_null(),
        "gated instance must NOT receive MODEL_LOADER_STORE"
    );

    // Verify scan_weights_dir scans <state>/loader/models/* and process_remove_weights sends DELETE.
    let model_name = loader_model_name("Qwen/Qwen3-0.6B");
    let model_dir = paths.loader_dir().join("models").join(&model_name);
    fs::create_dir_all(&model_dir).unwrap();
    fs::write(model_dir.join("weights.bin"), vec![0u8; 4096]).unwrap();

    let scanned = scan_weights_dir(&paths);
    assert_eq!(scanned.get("Qwen/Qwen3-0.6B"), Some(&4096));

    // Undesired weights: `DELETE /requests/...` and remove the dir.
    let removed = process_remove_weights(
        &paths,
        &["Qwen/Qwen3-0.6B".to_string()],
        &[],
        &Default::default(),
    );
    assert!(removed);
    assert!(!model_dir.exists());
    let deleted_log = fs::read_to_string(paths.loader_dir().join("deleted_requests.log")).unwrap();
    assert!(
        deleted_log.lines().any(|l| l == "Qwen--Qwen3-0.6B"),
        "expected DELETE /requests/Qwen--Qwen3-0.6B, got: {deleted_log}"
    );

    // Teardown on model_loader: None.
    supervisor
        .apply_desired(DesiredState {
            instances: vec![],
            model_loader: None,
            ..DesiredState::default()
        })
        .await;
    assert_eq!(loader.state().await, LoaderState::Off);

    supervisor.stop_all().await;
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn gate_without_child() {
    let (root, paths) = temp_paths("gate-only");
    let clock = FakeClock::new(36_000, 600, 10);
    let idle = FakeIdle::new(true);
    let gpu = FakeGpuProbe::new(Some(3));
    let gate = DonateGate::new(
        paths.donate_dir(),
        make_probe("cuda", 64),
        FakeSupervisorView::new(64) as Arc<dyn DonateSupervisorView>,
        idle as Arc<dyn DonateIdle>,
        Arc::clone(&gpu) as Arc<dyn GpuProbe>,
        FakeMemoryReader::new(64 * GIB) as Arc<dyn MemoryReader>,
        Arc::clone(&clock) as Arc<dyn DonateClock>,
        fast_timings(),
    );
    let (_tx, mut shutdown) = watch::channel(false);

    assert_eq!(gate.tick(&mut shutdown).await, DonateState::Off);
    gate.set_spec(Some(GateSpec {
        pct: 50,
        hours: None,
    }))
    .await;
    assert_eq!(gate.tick(&mut shutdown).await, DonateState::Encoding);
    assert!(!gate.busy_file().exists());

    // 1800 active seconds, then rest with busy file written.
    for secs in [500, 500, 500, 300] {
        clock.advance(secs);
        gate.tick(&mut shutdown).await;
    }
    assert_eq!(gate.state().await, DonateState::Resting);
    assert!(gate.busy_file().exists());
    assert_eq!(gate.active_s_total().await, 1800);

    // Next hour encodes again until another GPU workload appears.
    clock.advance(1850);
    assert_eq!(gate.tick(&mut shutdown).await, DonateState::Encoding);
    gpu.set(Some(40));
    clock.advance(600);
    assert_eq!(gate.tick(&mut shutdown).await, DonateState::Paused);
    assert!(gate.busy_file().exists());
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn loader_propagates_p2p() {
    let (root, paths) = temp_paths("loader-p2p");
    let fake_loader_bin = find_test_binary("fake_model_loader");
    let ifaces = vec![Interface {
        name: "eth0".to_string(),
        addrs: vec![(Ipv4Addr::new(192, 168, 50, 10), 24)],
        default_route: true,
        rdma: vec![],
    }];
    let loader = LoaderManager::with_deps(
        paths.clone(),
        "http://127.0.0.1:1".to_string(),
        "metal".to_string(),
        StaticComponentResolver::ok(fake_loader_bin),
        true,
        Arc::new(move || ifaces.clone()),
    );

    let v2 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let v1 = "fedcba9876543210fedcba9876543210fedcba98";
    let dual_magnet = format!("magnet:?xt=urn:btmh:1220{v2}&xt=urn:btih:{v1}");
    let p2p_magnet = format!("magnet:?xt=urn:btmh:1220{v2}");

    let dual_inst = DesiredInstance {
        instance_id: "dual00000001".to_string(),
        start_seq: 1,
        catalog_id: "dual-cat".to_string(),
        revision: 1,
        workload: "llm".to_string(),
        profile: None,
        gated: false,
        recipe_toml: format!(
            "name = \"dual\"\n[weights]\nhf = \"kindlingai/dual@{REV_A}\"\nmagnet = \"{dual_magnet}\"\n[serve]\ntask = \"generate\"\n"
        ),
        budget_bytes: 8 * GIB,
        disk_bytes: 0,
        min_tesserax: None,
        knobs: InstanceKnobs::default(),
        cluster: None,
    };
    let p2p_inst = DesiredInstance {
        instance_id: "p2po00000002".to_string(),
        start_seq: 1,
        catalog_id: "p2p-cat".to_string(),
        revision: 1,
        workload: "llm".to_string(),
        profile: None,
        gated: false,
        recipe_toml: format!(
            "name = \"p2p-only\"\n[weights]\nmagnet = \"{p2p_magnet}\"\nrevision = \"abc1234\"\n[serve]\ntask = \"generate\"\n"
        ),
        budget_bytes: 8 * GIB,
        disk_bytes: 0,
        min_tesserax: None,
        knobs: InstanceKnobs::default(),
        cluster: None,
    };
    let gated_inst = DesiredInstance {
        instance_id: "gate00000003".to_string(),
        start_seq: 1,
        catalog_id: "gated-cat".to_string(),
        revision: 1,
        workload: "llm".to_string(),
        profile: None,
        gated: true,
        recipe_toml: format!(
            "name = \"gated\"\n[weights]\nhf = \"meta-llama/Secret@{REV_B}\"\nmagnet = \"magnet:?xt=urn:btih:{v1}\"\n[serve]\ntask = \"generate\"\n"
        ),
        budget_bytes: 8 * GIB,
        disk_bytes: 0,
        min_tesserax: None,
        knobs: InstanceKnobs::default(),
        cluster: None,
    };

    let spec = DesiredModelLoader {
        version: "0.3.4".to_string(),
        listen: "127.0.0.1:17762".to_string(),
        peers: vec![],
        p2p: Some(true),
        p2p_seed: Some(true),
        p2p_rate: Some("50M".to_string()),
        p2p_seed_rate: Some("10M".to_string()),
        p2p_port_map: Some(true),
        p2p_port: Some(6881),
    };

    loader
        .apply_desired(Some(spec), &[dual_inst, p2p_inst, gated_inst])
        .await;
    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        while loader.state().await != LoaderState::Running {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert_eq!(loader.state().await, LoaderState::Running);

    let started: Value =
        serde_json::from_str(&fs::read_to_string(paths.loader_dir().join("started.json")).unwrap())
            .unwrap();
    let args: Vec<String> = started["args"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str().map(str::to_string))
        .collect();
    assert!(!args.contains(&"--no-p2p".to_string()));
    assert!(args.contains(&"--p2p-seed".to_string()));
    assert!(args.contains(&"--p2p-port-map".to_string()));
    assert!(args.windows(2).any(|w| w == ["--p2p-rate", "50M"]));
    assert!(args.windows(2).any(|w| w == ["--p2p-seed-rate", "10M"]));
    assert!(args.windows(2).any(|w| w == ["--p2p-port", "6881"]));
    assert_eq!(started["models_count"], Value::Number(2.into()));

    let cat_raw = fs::read_to_string(loader.catalog_file()).unwrap();
    assert!(!cat_raw.contains("meta-llama"));
    let cat: LoaderCatalog = toml::from_str(&cat_raw).unwrap();
    assert_eq!(cat.models.len(), 2);

    loader.stop().await;
    let _ = fs::remove_dir_all(&root);
}
