use super::*;

#[tokio::test]
async fn detect_routing() {
    let (state_dir, paths) = test_paths("detect-routing");

    // Exercise CPU ("host") backend support end-to-end.
    let host_probe = cpu_probe("cpu-box");
    assert!(host_probe.supported);
    let detectors = vec![
        detector("det000000001", "yolo26m"),
        detector("det000000002", "yolo26s-pose"),
    ];
    let (proxy_port, sup, metrics, shutdown_tx, proxy_handle) = start_cpu(
        &paths,
        host_probe,
        "0.7.4",
        detectors,
        &["yolo26m", "yolo26s-pose"],
    )
    .await;
    let client = Client::builder().no_proxy().build().unwrap();
    let url = format!("http://127.0.0.1:{proxy_port}/v1/detect");
    multipart_detection(&client, &url).await;
    json_detection(&client, &url).await;
    query_detection(&client, &url).await;
    missing_detector(&client, &url).await;
    check_hits(&metrics, "/v1/detect", 4).await;
    stop_proxy(&sup, &state_dir, shutdown_tx, proxy_handle).await;
}

#[tokio::test]
async fn decide_routing_systemone() {
    let (state_dir, paths) = test_paths("decide-routing");
    let probe = cpu_probe("decide-box");
    let dec = decider();
    let (proxy_port, sup, metrics, shutdown_tx, proxy_handle) =
        start_cpu(&paths, probe, "0.8.0", vec![dec], &["clef-2"]).await;
    let val = request_decision(proxy_port).await;
    assert_eq!(val["model"], "clef-2");
    assert_eq!(val["answers"]["urgent"]["noul"], 0.91);
    check_hits(&metrics, "/v1/systemone", 1).await;
    stop_proxy(&sup, &state_dir, shutdown_tx, proxy_handle).await;
}
