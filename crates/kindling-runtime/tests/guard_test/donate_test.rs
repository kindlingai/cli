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
    let (site_url, site_srv) =
        spawn_mock_site(|auth| assert!(auth.is_none()), Arc::clone(&site_state)).await;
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
    check_loader(&paths);
    site_srv.abort();
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn donate_unsupported_paused() {
    let (root, paths) = temp_paths("donate-edges");
    write_atomic(&paths.token_file(), b"machine-tok-edge\n", true).unwrap();
    let site_state = mock_site(200, "eq_edge_key");
    let (site_url, site_srv) =
        spawn_mock_site(|auth| assert!(auth.is_none()), Arc::clone(&site_state)).await;
    let client = Client::builder().no_proxy().build().unwrap();
    let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
    missing_probe(&paths, &site_url, &client, &mut shutdown_rx).await;
    missing_asset(&paths, &site_url, &client, &mut shutdown_rx).await;
    memory_pause(&paths, &site_url, &client, &mut shutdown_rx, &site_state).await;
    check_loader(&paths);
    site_srv.abort();
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn donate_crash_backoff() {
    let (root, paths) = temp_paths("donate-crash-401");
    write_atomic(&paths.token_file(), b"machine-tok-crash\n", true).unwrap();
    let site_state = mock_site(401, "eq_never");
    let (site_url, site_srv) =
        spawn_mock_site(|auth| assert!(auth.is_none()), Arc::clone(&site_state)).await;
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
    check_loader(&paths);
    site_srv.abort();
    let _ = fs::remove_dir_all(&root);
}

fn check_loader(paths: &kindling_local::paths::Paths) {
    let requests = kindling_testkit::donate::root_requests(paths);
    assert!(!requests.is_empty());
    for [mode, selection, request] in requests {
        assert_eq!(mode, "root");
        assert_eq!(selection, "wanted = []");
        assert!(request.starts_with("GET /status "));
    }
}
