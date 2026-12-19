use super::*;

#[tokio::test]
async fn no_double_count() {
    let store = MetricsStore::new();
    let base_s: u64 = 1_700_001_000; // multiple of 300? Let's align cleanly.
    let bucket0_s = bucket_start_for(base_s);
    active_snapshot(&store, bucket0_s).await;
    concurrent_request(&store, bucket0_s).await;
    sealed_snapshot(&store, bucket0_s).await;
}

#[tokio::test]
async fn six_routes_recorded() {
    let (state_dir, paths) = test_paths("six-workloads");
    let (sup, metrics, proxy_port, shutdown_tx, proxy_handle) =
        serve_models(&paths, six_models()).await;
    wait_six(proxy_port).await;
    let client = Client::builder().no_proxy().build().unwrap();
    let base = format!("http://127.0.0.1:{proxy_port}");
    check_chat(&client, &base).await;
    check_embedding(&client, &base).await;
    check_transcription(&client, &base).await;
    check_diarization(&client, &base).await;
    check_image(&client, &base).await;
    check_speech(&client, &base).await;
    check_routes(&metrics).await;
    stop_proxy(&sup, &state_dir, shutdown_tx, proxy_handle).await;
}

#[tokio::test]
async fn multipart_model_routing() {
    let (state_dir, paths) = test_paths("dual-transcribe");
    let instances = vec![
        make_instance("asra00000001", "transcribe", "asr-a"),
        make_instance("asrb00000002", "transcribe", "asr-b"),
    ];
    let (sup, _metrics, proxy_port, shutdown_tx, proxy_handle) =
        serve_models(&paths, instances).await;
    wait_for_running_models(proxy_port, &["asr-a", "asr-b"]).await;
    let client = Client::builder().no_proxy().build().unwrap();
    let url = format!("http://127.0.0.1:{proxy_port}/v1/audio/transcriptions");
    file_first(&client, &url).await;
    model_first(&client, &url).await;
    query_model(&client, &url).await;
    unknown_model(&client, &url).await;
    missing_model(&client, &url).await;
    stop_proxy(&sup, &state_dir, shutdown_tx, proxy_handle).await;
}

#[tokio::test]
async fn usage_before_rollover() {
    let (state_dir, paths) = test_paths("live-sync");
    fs::write(paths.token_file(), "test-machine-token\n").unwrap();
    let proxy_port = pick_free_port();
    let (portal_port, received_syncs, portal_stop_tx, portal_handle) =
        serve_usage(proxy_port).await;
    let (update_tx, _update_rx) = watch::channel(None);
    let (sup, shutdown_tx, proxy_handle, sync_handle) =
        start_sync(&paths, portal_port, update_tx, ActiveLink::default());
    wait_for_running_models(proxy_port, &["live-llm"]).await;
    live_request(proxy_port).await;
    wait_usage(&received_syncs).await;
    check_idle(&received_syncs).await;
    let _ = shutdown_tx.send(true);
    let _ = portal_stop_tx.send(true);
    let _ = sync_handle.await;
    let _ = proxy_handle.await;
    let _ = portal_handle.await;
    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}
