use super::*;

#[tokio::test]
async fn proxy_stops_encoder() {
    let (root, paths) = temp_paths("donate-proxy");
    write_atomic(&paths.token_file(), b"machine-tok-proxy\n", true).unwrap();
    let site_state = mock_site(200, "eq_proxy_key");
    let (site_url, site_srv) = spawn_mock_site(Arc::clone(&site_state)).await;
    let (supervisor, metrics, probe, proxy_port) = serve_mini(&paths).await;
    let (donate, idle_real, client) = attach_donate(&paths, &site_url, &probe, &supervisor).await;
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    wait_encoding(&donate, &paths, &mut shutdown_rx).await;
    let proxy_task = start_proxy(
        &paths,
        probe,
        &supervisor,
        &metrics,
        &idle_real,
        &donate,
        &shutdown_rx,
    )
    .await;
    check_pause(&client, proxy_port, &donate, &paths).await;

    // Watchdog stops the encoder first. Unpause it.
    donate.step(&mut shutdown_rx).await;
    assert!(donate.is_encoder_running().await);
    check_watchdog(&supervisor, proxy_port, &donate).await;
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
    let (loader, supervisor) = attach_loader(&paths).await;
    reject_listen(&loader).await;
    let (open_inst, gated_inst, loader_spec) = start_loader(&loader, &paths).await;
    serve_models(&supervisor, open_inst, gated_inst, loader_spec).await;
    check_child_env(&paths);
    remove_model(&paths);
    disable_loader(&supervisor, &loader).await;
    supervisor.stop_all().await;
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn gate_without_child() {
    let (root, paths) = temp_paths("gate-only");
    let (clock, gpu, gate) = test_gate(&paths);
    let (_tx, mut shutdown) = watch::channel(false);
    enable_gate(&gate, &mut shutdown).await;

    gate_rest(&gate, &mut shutdown, &clock).await;

    gate_resume(&gate, &mut shutdown, &clock, &gpu).await;
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn loader_propagates_p2p() {
    let (root, paths) = temp_paths("loader-p2p");
    let loader = test_loader(&paths, "metal");
    start_p2p(&loader).await;
    let started = running_loader(&loader, &paths).await;
    check_p2p(&started);
    check_magnets(&loader);
    loader.stop().await;
    let _ = fs::remove_dir_all(&root);
}

async fn attach_loader(paths: &Paths) -> (Arc<LoaderManager>, Arc<Supervisor>) {
    let fake_tesserax_bin = find_test_binary("fake_tesserax");
    let loader = test_loader(paths, "intel");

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
    (loader, supervisor)
}

async fn reject_listen(loader: &Arc<LoaderManager>) {
    // Verify off-network listen is refused.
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
}

fn loader_models() -> (DesiredInstance, DesiredInstance, DesiredModelLoader) {
    // One valid and one off-network peer. Gated and non-gated.
    let open_inst = loader_instance(
        "open00000001",
        "open-cat",
        false,
        8 * GIB,
        format!(
            "name = \"open-model\"\n[weights]\nhf = \"Qwen/Qwen3-0.6B@{REV_A}\"\n[serve]\ntask = \"generate\"\n"
        ),
    );
    let gated_inst = loader_instance(
        "gate00000002",
        "gated-cat",
        true,
        8 * GIB,
        format!(
            "name = \"gated-model\"\n[weights]\nhf = \"meta-llama/Llama-3@{REV_B}\"\n[serve]\ntask = \"generate\"\n"
        ),
    );

    let loader_spec = DesiredModelLoader {
        version: "0.2.0".to_string(),
        listen: "127.0.0.1:7762".to_string(),
        peers: vec![
            "192.168.50.20:7762".to_string(),
            "203.0.113.5:7762".to_string(), // off-network -> must be dropped!
        ],
        ..Default::default()
    };
    (open_inst, gated_inst, loader_spec)
}

fn check_selection(started: &Value, loader: &Arc<LoaderManager>) {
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
    // Passing empty `selection.toml` prevents eager mirroring of the full catalog.
    let sel_idx = args.iter().position(|a| *a == "--selection").unwrap();
    assert_eq!(
        std::path::Path::new(args[sel_idx + 1]),
        loader.selection_file().as_path()
    );
    assert_eq!(
        fs::read_to_string(loader.selection_file()).unwrap().trim(),
        "wanted = []"
    );
}

fn check_catalog(loader: &Arc<LoaderManager>) {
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
}

async fn serve_models(
    supervisor: &Arc<Supervisor>,
    open_inst: DesiredInstance,
    gated_inst: DesiredInstance,
    loader_spec: DesiredModelLoader,
) {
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
}

fn check_child_env(paths: &Paths) {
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
}

fn remove_model(paths: &Paths) {
    // Verify scan_weights_dir scans <state>/loader/models/* and process_remove_weights sends DELETE.
    let model_name = loader_model_name("Qwen/Qwen3-0.6B");
    let model_dir = paths.loader_dir().join("models").join(&model_name);
    fs::create_dir_all(&model_dir).unwrap();
    fs::write(model_dir.join("weights.bin"), vec![0u8; 4096]).unwrap();

    let scanned = scan_weights_dir(paths);
    assert_eq!(scanned.get("Qwen/Qwen3-0.6B"), Some(&4096));

    // Undesired weights: `DELETE /requests/...` and remove the dir.
    let removed = process_remove_weights(
        paths,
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
}

async fn disable_loader(supervisor: &Arc<Supervisor>, loader: &Arc<LoaderManager>) {
    // Teardown on model_loader: None.
    supervisor
        .apply_desired(DesiredState {
            instances: vec![],
            model_loader: None,
            ..DesiredState::default()
        })
        .await;
    assert_eq!(loader.state().await, LoaderState::Off);
}

fn test_gate(paths: &Paths) -> (Arc<FakeClock>, Arc<FakeGpuProbe>, DonateGate) {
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
    (clock, gpu, gate)
}

async fn start_p2p(loader: &Arc<LoaderManager>) {
    let v2 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let v1 = "fedcba9876543210fedcba9876543210fedcba98";
    let dual_magnet = format!("magnet:?xt=urn:btmh:1220{v2}&xt=urn:btih:{v1}");
    let p2p_magnet = format!("magnet:?xt=urn:btmh:1220{v2}");

    let dual_inst = loader_instance(
        "dual00000001",
        "dual-cat",
        false,
        8 * GIB,
        format!(
            "name = \"dual\"\n[weights]\nhf = \"kindlingai/dual@{REV_A}\"\nmagnet = \"{dual_magnet}\"\n[serve]\ntask = \"generate\"\n"
        ),
    );
    let p2p_inst = loader_instance(
        "p2po00000002",
        "p2p-cat",
        false,
        8 * GIB,
        format!(
            "name = \"p2p-only\"\n[weights]\nmagnet = \"{p2p_magnet}\"\nrevision = \"abc1234\"\n[serve]\ntask = \"generate\"\n"
        ),
    );
    let gated_inst = loader_instance(
        "gate00000003",
        "gated-cat",
        true,
        8 * GIB,
        format!(
            "name = \"gated\"\n[weights]\nhf = \"meta-llama/Secret@{REV_B}\"\nmagnet = \"magnet:?xt=urn:btih:{v1}\"\n[serve]\ntask = \"generate\"\n"
        ),
    );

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
}

fn check_p2p(started: &Value) {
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
}

async fn check_watchdog(
    supervisor: &Arc<Supervisor>,
    proxy_port: u16,
    donate: &Arc<DonateManager>,
) {
    let recipe = format!(
        "name = \"mini\"\n[weights]\nhf = \"org/mini@{REV_A}\"\n[serve]\ntask = \"generate\"\n"
    );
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
            instances: vec![loader_instance(
                "inst00000001",
                "cat1",
                false,
                16 * GIB,
                recipe,
            )],
            donate: Some(donate_spec("e", 100)),
            ..DesiredState::default()
        })
        .await;

    let (wd_stop_tx, wd_stop_rx) = watch::channel(false);
    let wd_task = tokio::spawn(run_watchdog_with_donate(
        Arc::clone(supervisor),
        low_mem,
        None,
        Some(Arc::clone(donate)),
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
}

async fn start_loader(
    loader: &Arc<LoaderManager>,
    paths: &Paths,
) -> (DesiredInstance, DesiredInstance, DesiredModelLoader) {
    let (open_inst, gated_inst, loader_spec) = loader_models();

    // Start loader first and wait until it reaches Running.
    loader
        .apply_desired(
            Some(loader_spec.clone()),
            &[open_inst.clone(), gated_inst.clone()],
        )
        .await;
    let started = running_loader(loader, paths).await;
    check_selection(&started, loader);
    check_catalog(loader);
    (open_inst, gated_inst, loader_spec)
}

fn check_magnets(loader: &LoaderManager) {
    let cat_raw = fs::read_to_string(loader.catalog_file()).unwrap();
    assert!(!cat_raw.contains("meta-llama"));
    let cat: LoaderCatalog = toml::from_str(&cat_raw).unwrap();
    assert_eq!(cat.models.len(), 2);
}
