use super::*;

#[tokio::test]
async fn realtime_ws_proxy() {
    let (ctx_dir, ctx) = make_test_ctx("realtime-ctx", fake_tesserax_bin());
    fs::write(ctx_dir.join("fake-realtime"), b"").unwrap();
    let proxy_port = pick_free_port();
    let api_secret = "kd_realtime_secret_0000000000001";
    let key_entry = ApiKeyEntry {
        id: "key_rt000001".to_string(),
        sha256: sha256_hex(api_secret),
    };
    set_realtime(&ctx, proxy_port, &key_entry, false).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let proxy_task = tokio::spawn(run_proxy(ctx.clone(), stop_rx));
    let http_client = Client::builder().no_proxy().build().unwrap();
    check_disabled(&http_client, proxy_port, api_secret).await;
    set_realtime(&ctx, proxy_port, &key_entry, true).await;
    let ws_url = format!("ws://127.0.0.1:{proxy_port}/v1/realtime?model=rt-model");
    reject_websockets(&ws_url, api_secret).await;
    echo_realtime(&ws_url, api_secret).await;
    check_usage(&ctx).await;
    let _ = stop_tx.send(true);
    let _ = proxy_task.await;
    kindling_daemon::proxy::daemon_status(&ctx)
        .supervisor
        .stop_all()
        .await;
    let _ = fs::remove_dir_all(&ctx_dir);
}

#[tokio::test]
async fn lan_router_forwards() {
    let tesserax = fake_tesserax_bin();
    let (dir_a, ctx_a) = make_test_ctx("router-a", tesserax.clone());
    let (dir_b, ctx_b) = make_test_ctx("router-b", tesserax);
    let port_a = pick_free_port();
    let port_b = pick_free_port();
    let fleet_key = "kdf_test_fleet_secret_0000000001";
    start_remote(&ctx_b, port_b, fleet_key).await;
    set_routes(&ctx_a, port_a, port_b, fleet_key).await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let task_a = tokio::spawn(run_proxy(ctx_a.clone(), stop_rx.clone()));
    let task_b = tokio::spawn(run_proxy(ctx_b.clone(), stop_rx));
    let client = Client::builder().no_proxy().build().unwrap();
    wait_models(&client, port_a, port_b, fleet_key).await;
    check_models(&client, port_a).await;
    stream_remote(&client, port_a).await;
    check_attribution(&ctx_a, &ctx_b).await;
    reject_bearer(&client, port_b).await;
    check_forwarded(&client, port_a).await;
    remove_local(&ctx_a, port_a, port_b, fleet_key).await;
    reject_routes(&client, port_a).await;
    let _ = stop_tx.send(true);
    let _ = task_a.await;
    let _ = task_b.await;
    kindling_daemon::proxy::daemon_status(&ctx_a)
        .supervisor
        .stop_all()
        .await;
    kindling_daemon::proxy::daemon_status(&ctx_b)
        .supervisor
        .stop_all()
        .await;
    let _ = fs::remove_dir_all(&dir_a);
    let _ = fs::remove_dir_all(&dir_b);
}

#[tokio::test]
async fn playground_cors_preflight() {
    let (state_dir, ctx) = make_test_ctx("cors", PathBuf::from("/nonexistent/tesserax"));
    let peer = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 51234);
    let allowed_origin = portal_origin();
    set_playground(&ctx, "0.0.0.0", true).await;
    check_preflight(&ctx, peer, &allowed_origin).await;
    check_unauthorized(&ctx, peer, &allowed_origin).await;
    check_private(&ctx, peer, &allowed_origin).await;
    check_foreign(&ctx, peer).await;
    set_playground(&ctx, "127.0.0.1", false).await;
    check_no_cors(&ctx, peer, &allowed_origin).await;
    let _ = fs::remove_dir_all(&state_dir);
}
