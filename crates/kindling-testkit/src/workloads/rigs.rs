use super::*;
pub enum Scenario {
    Detect,
    Decide,
    Six,
    Asr,
}
pub async fn with_models(
    scenario: Scenario,
    test: impl AsyncFnOnce(&Client, &str, u16, &MetricsStore),
) {
    use Scenario::*;
    let label = match scenario {
        Detect => "detect-routing",
        Decide => "decide-routing",
        Six => "six-workloads",
        Asr => "dual-transcribe",
    };
    let (dir, paths) = test_paths(label);
    let (port, sup, metrics, tx, task) = match scenario {
        Detect => {
            let probe = cpu_probe("cpu-box");
            assert!(probe.supported);
            let devices = vec![
                detector("det000000001", "yolo26m"),
                detector("det000000002", "yolo26s-pose"),
            ];
            start_cpu(
                &paths,
                probe,
                "0.7.4",
                devices,
                &["yolo26m", "yolo26s-pose"],
            )
            .await
        }
        Decide => {
            start_cpu(
                &paths,
                cpu_probe("decide-box"),
                "0.8.0",
                vec![decider()],
                &["clef-2"],
            )
            .await
        }
        Six | Asr => {
            let instances = match scenario {
                Six => six_models(),
                _ => vec![
                    make_instance("asra00000001", "transcribe", "asr-a"),
                    make_instance("asrb00000002", "transcribe", "asr-b"),
                ],
            };
            let (sup, m, p, tx, t) = serve_models(&paths, instances).await;
            if matches!(scenario, Six) {
                wait_six(p).await;
            } else {
                wait_for_running_models(p, &["asr-a", "asr-b"]).await;
            }
            (p, sup, m, tx, t)
        }
    };
    let client = Client::builder().no_proxy().build().unwrap();
    let path = match scenario {
        Detect => "/v1/detect",
        Asr => "/v1/audio/transcriptions",
        _ => "",
    };
    let url = format!("http://127.0.0.1:{port}{path}");
    test(&client, &url, port, &metrics).await;
    stop_proxy(&sup, &dir, tx, task).await;
}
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
