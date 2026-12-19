use super::*;

pub async fn with_usage(link: ActiveLink, test: impl AsyncFnOnce(u16, &Mutex<Vec<SyncRequest>>)) {
    let (state_dir, paths) = test_paths("live-sync");
    fs::write(paths.token_file(), "test-machine-token\n").unwrap();
    let proxy_port = pick_free_port();
    let (portal_port, received_syncs, portal_stop_tx, portal_handle) =
        serve_usage(proxy_port).await;
    let (update_tx, _update_rx) = watch::channel(None);
    let (sup, shutdown_tx, proxy_handle, sync_handle) =
        start_sync(&paths, portal_port, update_tx, link);
    wait_for_running_models(proxy_port, &["live-llm"]).await;
    test(proxy_port, &received_syncs).await;
    let _ = shutdown_tx.send(true);
    let _ = portal_stop_tx.send(true);
    let _ = sync_handle.await;
    let _ = proxy_handle.await;
    let _ = portal_handle.await;
    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}
