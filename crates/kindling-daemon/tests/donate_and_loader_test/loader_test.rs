use super::*;

#[tokio::test]
async fn proxy_stops_encoder() {
    let (root, paths) = temp_paths("donate-proxy");
    write_atomic(&paths.token_file(), b"machine-tok-proxy\n", true).unwrap();
    let site_state = mock_site(200, "eq_proxy_key");
    let (site_url, site_srv) = spawn_mock_site(Arc::clone(&site_state)).await;
    let (supervisor, metrics, probe, proxy_port) = serve_mini(&paths).await;
    let (donate, idle_real, client): (_, Arc<IdleTracker>, _) =
        attach_donate(&paths, &site_url, &probe, &supervisor).await;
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
