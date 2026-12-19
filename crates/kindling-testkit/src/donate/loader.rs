use super::*;

pub async fn attach_loader(paths: &Paths) -> (Arc<LoaderManager>, Arc<Supervisor>) {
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

pub fn loader_models() -> (DesiredInstance, DesiredInstance, DesiredModelLoader) {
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

pub fn test_gate(paths: &Paths) -> (Arc<FakeClock>, Arc<FakeGpuProbe>, DonateGate) {
    let clock = FakeClock::new(36_000, 600, 10);
    let idle = FakeIdle::new(true);
    let gpu = FakeGpuProbe::new(Some(3));
    let gate = DonateGate::new(
        paths.donate_dir(),
        make_probe("cuda", 64),
        FakeSupervisorView::new(64) as Arc<dyn DonateSupervisorView>,
        idle as Arc<dyn DonateIdle>,
        Arc::clone(&gpu) as Arc<dyn GpuProbe>,
        MockMemoryReader::new(64 * GIB) as Arc<dyn MemoryReader>,
        Arc::clone(&clock) as Arc<dyn DonateClock>,
        fast_timings(),
    );
    (clock, gpu, gate)
}

pub async fn start_p2p(loader: &Arc<LoaderManager>) {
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
