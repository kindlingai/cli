#![cfg(unix)]
use kindling_core::paths::write_atomic;
use kindling_daemon::proxy::IdleTracker;
use kindling_testkit::donate::{
    attach_donate, check_pause, loader::check_watchdog, mock_site, serve_mini, spawn_mock_site,
    start_proxy, temp_paths, wait_encoding,
};
use std::{fs, sync::Arc};
use tokio::sync::watch;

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
