use super::*;

#[tokio::test]
async fn detect_routing() {
    let state_dir = temp_state_dir("detect-routing");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    // Exercise CPU ("host") backend support end-to-end.
    let host_probe = parse_machine_json(
        r#"{"os":"linux","arch":"x86_64","device":"CPU","backend":"host","device_arch":"cpu","driver":"","shares_host_memory":true,"device_memory_gb":32.0,"device_free_gb":16.0,"host_memory_gb":32.0,"host_available_gb":16.0}"#,
        "cpu-box".to_string(),
    )
    .unwrap();
    assert!(host_probe.supported);

    let proxy_port = pick_free_port();
    let metrics = MetricsStore::new();
    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        fake_tesserax_bin(),
        "0.7.4".to_string(),
        host_probe.supported,
        host_probe.inventory.device_memory_bytes,
        Arc::new(MockDiskReader(100 * GIB)),
        Arc::clone(&metrics),
    );

    let mut det_a = make_instance("det000000001", "detect", "yolo26m");
    det_a.recipe_toml = r#"name = "yolo26m"

[weights]
hf = "Ultralytics/YOLO26@070ac3c51435984d992ba92eb3f234daf4e4500d"
file = "yolo26m.pt"

[serve]
task = "detect"
served_model_name = "yolo26m"
image_size = 640
"#
    .to_string();
    let mut det_b = make_instance("det000000002", "detect", "yolo26s-pose");
    det_b.recipe_toml = r#"name = "yolo26s-pose"

[weights]
hf = "Ultralytics/YOLO26@070ac3c51435984d992ba92eb3f234daf4e4500d"
file = "yolo26s-pose.pt"

[serve]
task = "detect"
served_model_name = "yolo26s-pose"
image_size = 640
"#
    .to_string();

    let desired = DesiredState {
        settings: DesiredSettings {
            bind: "127.0.0.1".to_string(),
            port: proxy_port,
            headroom_bytes: 2 * GIB,
            auto_update: true,
            ..Default::default()
        },
        keys: vec![],
        instances: vec![det_a, det_b],
        remove_weights: vec![],
        ..Default::default()
    };

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let proxy_ctx = ProxyContext::new(
        paths.clone(),
        host_probe,
        "0.7.4".to_string(),
        Arc::clone(&sup),
        Arc::clone(&metrics),
        new_active_link(),
        IdleTracker::new(),
    );
    let proxy_handle = tokio::spawn(run_proxy(proxy_ctx, shutdown_rx));
    sup.apply_desired(desired).await;

    wait_for_running_models(proxy_port, &["yolo26m", "yolo26s-pose"]).await;

    let client = Client::builder().no_proxy().build().unwrap();
    let url = format!("http://127.0.0.1:{proxy_port}/v1/detect");

    // 1. Multipart form-data with `model=yolo26m` + `file`
    let b1 = "----KindlingDetectMp";
    let body_mp = build_multipart_body(
        b1,
        &[
            ("model", None, b"yolo26m"),
            ("file", Some("frame.jpg"), b"\xff\xd8\xff\xe0fakejpeg"),
        ],
    );
    let resp = client
        .post(&url)
        .header(CONTENT_TYPE, format!("multipart/form-data; boundary={b1}"))
        .body(body_mp)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("yolo26m")
    );
    let val: Value = resp.json().await.unwrap();
    assert_eq!(val["model"], "yolo26m");
    assert_eq!(val["detections"][0]["label"], "person");

    // 2. JSON body with `model=yolo26s-pose` + base64 `image`
    let resp = client
        .post(&url)
        .json(&json!({"model": "yolo26s-pose", "image": "AAAA", "conf": 0.3}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("yolo26s-pose")
    );
    let val: Value = resp.json().await.unwrap();
    assert_eq!(val["model"], "yolo26s-pose");

    // 3. Query string `?model=yolo26m` with raw `image/jpeg` body
    let resp = client
        .post(format!("{url}?model=yolo26m&conf=0.25"))
        .header(CONTENT_TYPE, "image/jpeg")
        .body(b"\xff\xd8\xff\xe0rawjpeg".to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("yolo26m")
    );

    // 4. Query string `?model=yolo26s-pose` with multipart body lacking `model` field
    let b4 = "----KindlingDetectQuery";
    let body_q = build_multipart_body(b4, &[("file", Some("q.jpg"), b"\xff\xd8\xff\xe0")]);
    let resp = client
        .post(format!("{url}?model=yolo26s-pose"))
        .header(CONTENT_TYPE, format!("multipart/form-data; boundary={b4}"))
        .body(body_q)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("yolo26s-pose")
    );

    // 5. Missing `model` with 2 detectors: 404 listing both.
    let resp = client
        .post(&url)
        .header(CONTENT_TYPE, "image/jpeg")
        .body(b"\xff\xd8\xff\xe0raw".to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);
    let err_json: Value = resp.json().await.unwrap();
    let models = err_json["models"].as_array().unwrap();
    assert!(models.iter().any(|m| m == "yolo26m"));
    assert!(models.iter().any(|m| m == "yolo26s-pose"));

    // 6. Usage metrics record `/v1/detect` requests
    let snap = metrics.prepare_sync_buckets(now_epoch_ms()).await;
    let route_hits: u64 = snap
        .buckets
        .iter()
        .flat_map(|b| b.routes.iter())
        .filter(|r| r.route == "/v1/detect")
        .map(|r| r.r2xx)
        .sum();
    assert_eq!(route_hits, 4);

    let _ = shutdown_tx.send(true);
    let _ = proxy_handle.await;
    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn workloads_decide_routing_systemone() {
    let state_dir = temp_state_dir("decide-routing");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    let probe = parse_machine_json(
        r#"{"os":"linux","arch":"x86_64","device":"CPU","backend":"host","device_arch":"cpu","driver":"","shares_host_memory":true,"device_memory_gb":32.0,"device_free_gb":16.0,"host_memory_gb":32.0,"host_available_gb":16.0}"#,
        "decide-box".to_string(),
    )
    .unwrap();
    let proxy_port = pick_free_port();
    let metrics = MetricsStore::new();
    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        fake_tesserax_bin(),
        "0.8.0".to_string(),
        probe.supported,
        probe.inventory.device_memory_bytes,
        Arc::new(MockDiskReader(100 * GIB)),
        Arc::clone(&metrics),
    );

    let mut dec = make_instance("dec000000001", "decide", "clef-2");
    dec.recipe_toml = r#"name = "clef-2"

[weights]
hf = "Cloudflare/clef-2@0fe0dd34811ce7402715d7f37ea48ae3147394df"

[serve]
task = "decide"
served_model_name = "clef-2"
"#
    .to_string();

    let desired = DesiredState {
        settings: DesiredSettings {
            bind: "127.0.0.1".to_string(),
            port: proxy_port,
            headroom_bytes: 2 * GIB,
            auto_update: true,
            ..Default::default()
        },
        keys: vec![],
        instances: vec![dec],
        remove_weights: vec![],
        ..Default::default()
    };

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let proxy_ctx = ProxyContext::new(
        paths.clone(),
        probe,
        "0.8.0".to_string(),
        Arc::clone(&sup),
        Arc::clone(&metrics),
        new_active_link(),
        IdleTracker::new(),
    );
    let proxy_handle = tokio::spawn(run_proxy(proxy_ctx, shutdown_rx));
    sup.apply_desired(desired).await;

    wait_for_running_models(proxy_port, &["clef-2"]).await;

    let client = Client::builder().no_proxy().build().unwrap();
    let url = format!("http://127.0.0.1:{proxy_port}/v1/systemone");
    let resp = client
        .post(&url)
        .json(&json!({
            "model": "clef-2",
            "state": "User asked to reset their password.",
            "questions": { "urgent": { "type": "noul" } }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("clef-2")
    );
    let val: Value = resp.json().await.unwrap();
    assert_eq!(val["model"], "clef-2");
    assert_eq!(val["answers"]["urgent"]["noul"], 0.91);

    let snap = metrics.prepare_sync_buckets(now_epoch_ms()).await;
    let route_hits: u64 = snap
        .buckets
        .iter()
        .flat_map(|b| b.routes.iter())
        .filter(|r| r.route == "/v1/systemone")
        .map(|r| r.r2xx)
        .sum();
    assert_eq!(route_hits, 1);

    let _ = shutdown_tx.send(true);
    let _ = proxy_handle.await;
    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}
