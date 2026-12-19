use super::*;

#[tokio::test]
async fn no_double_count() {
    let store = MetricsStore::new();
    let base_s: u64 = 1_700_001_000; // multiple of 300? Let's align cleanly.
    let bucket0_s = bucket_start_for(base_s);
    let t1_ms = (bucket0_s + 10) * 1000;

    // 1. Record 1st request in active bucket0.
    store.begin_busy("inst00000001", t1_ms).await;
    store.end_busy("inst00000001", t1_ms + 120).await;
    store
        .end_request(
            "inst00000001",
            "/v1/chat/completions",
            200,
            120,
            Some(40),
            Some("key_11223344"),
            t1_ms + 120,
        )
        .await;

    // Live prepare_sync_buckets before rollover returns the in-progress snapshot.
    let p1 = store.prepare_sync_buckets(t1_ms + 5_000).await;
    assert_eq!(p1.buckets.len(), 1);
    assert!(p1.sealed_acks.is_empty());
    assert_eq!(p1.active_acks.len(), 1);
    assert_eq!(p1.buckets[0].start, bucket0_s);
    assert_eq!(p1.buckets[0].routes[0].r2xx, 1);
    assert_eq!(p1.buckets[0].busy_ms, 120);
    assert_eq!(p1.buckets[0].by_key.get("key_11223344"), Some(&1));

    // Unacked syncs are re-emitted by the next prepare.
    let p1_retry = store.prepare_sync_buckets(t1_ms + 10_000).await;
    assert_eq!(p1_retry.buckets.len(), 1);

    // Acking p1 silences idle syncs inside the same bucket.
    store.ack_sync_buckets(&p1_retry).await;
    let p_idle = store.prepare_sync_buckets(t1_ms + 20_000).await;
    assert!(
        p_idle.buckets.is_empty(),
        "idle active bucket must not resend after ack"
    );

    // 2. A third request arrives while sync is in flight.
    let t2_ms = (bucket0_s + 40) * 1000;
    store.begin_busy("inst00000001", t2_ms).await;
    store.end_busy("inst00000001", t2_ms + 200).await;
    store
        .end_request(
            "inst00000001",
            "/v1/chat/completions",
            200,
            200,
            Some(50),
            Some("key_11223344"),
            t2_ms + 200,
        )
        .await;

    let p2 = store.prepare_sync_buckets(t2_ms + 1_000).await;
    assert_eq!(p2.buckets.len(), 1);
    assert_eq!(p2.buckets[0].routes[0].r2xx, 2);
    assert_eq!(p2.buckets[0].busy_ms, 320);

    // Request #3 (400) precedes the ack. No busy_ms/ttfb_hist.
    let t3_ms = (bucket0_s + 50) * 1000;
    store
        .end_request(
            "inst00000001",
            "/v1/chat/completions",
            400,
            30,
            None,
            None,
            t3_ms + 30,
        )
        .await;
    store.ack_sync_buckets(&p2).await;

    // Request #3 bumped the revision, so it's not lost.
    let p3 = store.prepare_sync_buckets(t3_ms + 1_000).await;
    assert_eq!(p3.buckets.len(), 1);
    assert_eq!(p3.buckets[0].routes[0].r2xx, 2);
    assert_eq!(p3.buckets[0].routes[0].r4xx, 1);
    assert_eq!(p3.buckets[0].busy_ms, 320);
    store.ack_sync_buckets(&p3).await;

    // 3. Past 300s, bucket0 seals with exact cumulative totals.
    let after_rollover_ms = (bucket0_s + BUCKET_SECS + 5) * 1000;
    let p_sealed = store.prepare_sync_buckets(after_rollover_ms).await;
    assert_eq!(p_sealed.buckets.len(), 1);
    assert_eq!(p_sealed.sealed_acks.len(), 1);
    assert!(p_sealed.active_acks.is_empty());
    assert_eq!(p_sealed.buckets[0].start, bucket0_s);
    assert_eq!(p_sealed.buckets[0].routes[0].r2xx, 2);
    assert_eq!(p_sealed.buckets[0].routes[0].r4xx, 1);
    assert_eq!(p_sealed.buckets[0].busy_ms, 320);
    assert_eq!(p_sealed.buckets[0].by_key.get("key_11223344"), Some(&2));

    // Acking the sealed bucket clears it permanently.
    store.ack_sync_buckets(&p_sealed).await;
    let p_final = store.prepare_sync_buckets(after_rollover_ms + 10_000).await;
    assert!(p_final.buckets.is_empty());
    assert!(store.pending_buckets().await.is_empty());
}

#[tokio::test]
async fn six_routes_recorded() {
    let state_dir = temp_state_dir("six-workloads");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    let metrics = MetricsStore::new();
    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        fake_tesserax_bin(),
        "0.6.7".to_string(),
        true,
        128 * GIB,
        Arc::new(MockDiskReader(500 * GIB)),
        Arc::clone(&metrics),
    );

    let proxy_port = pick_free_port();
    let instances = vec![
        make_instance("wkld00000001", "llm", "llm-model"),
        make_instance("wkld00000002", "embed", "embed-model"),
        make_instance("wkld00000003", "transcribe", "asr-model"),
        make_instance("wkld00000004", "diarize", "diarize-model"),
        make_instance("wkld00000005", "image", "image-model"),
        make_instance("wkld00000006", "speech", "tts-model"),
    ];

    sup.apply_desired(DesiredState {
        settings: DesiredSettings {
            bind: "127.0.0.1".to_string(),
            port: proxy_port,
            headroom_bytes: 8 * GIB,
            auto_update: true,
            ..Default::default()
        },
        keys: vec![],
        instances,
        remove_weights: vec![],
        ..Default::default()
    })
    .await;

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let ctx = ProxyContext::new(
        paths.clone(),
        fake_probe(),
        "0.6.7".to_string(),
        Arc::clone(&sup),
        Arc::clone(&metrics),
        new_active_link(),
        IdleTracker::new(),
    );
    let proxy_handle = tokio::spawn(run_proxy(ctx, shutdown_rx));

    wait_for_running_models(
        proxy_port,
        &[
            "llm-model",
            "embed-model",
            "asr-model",
            "diarize-model",
            "image-model",
            "tts-model",
        ],
    )
    .await;

    let client = Client::builder().no_proxy().build().unwrap();
    let base = format!("http://127.0.0.1:{proxy_port}");

    // 1. llm -> /v1/chat/completions
    let resp = client
        .post(format!("{base}/v1/chat/completions"))
        .json(&json!({"model": "llm-model", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("llm-model")
    );
    let _ = resp.text().await.unwrap();

    // 2. embed -> /v1/embeddings
    let resp = client
        .post(format!("{base}/v1/embeddings"))
        .json(&json!({"model": "embed-model", "input": "hello"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("embed-model")
    );
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["model"], "embed-model");

    // 3. transcribe -> /v1/audio/transcriptions (multipart)
    let boundary = "----KindlingTranscribeTest";
    let mp = build_multipart_body(
        boundary,
        &[
            ("file", Some("clip.wav"), b"RIFF0000WAVE"),
            ("model", None, b"asr-model"),
        ],
    );
    let resp = client
        .post(format!("{base}/v1/audio/transcriptions"))
        .header(
            CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(mp)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("asr-model")
    );
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["model"], "asr-model");

    // 4. diarize -> /v1/diarize (multipart)
    let boundary = "----KindlingDiarizeTest";
    let mp = build_multipart_body(
        boundary,
        &[
            ("file", Some("call.wav"), b"RIFF0000WAVE"),
            ("model", None, b"diarize-model"),
        ],
    );
    let resp = client
        .post(format!("{base}/v1/diarize"))
        .header(
            CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(mp)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("diarize-model")
    );
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["model"], "diarize-model");

    // 5. image -> /v1/images/generations
    let resp = client
        .post(format!("{base}/v1/images/generations"))
        .json(&json!({"model": "image-model", "prompt": "a campfire"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("image-model")
    );
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["model"], "image-model");

    // 6. speech -> /v1/audio/speech and GET /v1/audio/voices
    let resp = client
        .post(format!("{base}/v1/audio/speech"))
        .json(&json!({"model": "tts-model", "input": "hello world"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("tts-model")
    );
    let wav = resp.bytes().await.unwrap();
    assert!(wav.starts_with(b"RIFF"));

    let resp = client
        .get(format!("{base}/v1/audio/voices"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("tts-model")
    );
    let _ = resp.text().await.unwrap();

    // Let end_request tasks settle. Verify all 6 workloads.
    tokio::time::sleep(Duration::from_millis(150)).await;
    let live = metrics.prepare_sync_buckets(now_epoch_ms()).await;

    let by_inst: BTreeMap<String, _> = live
        .buckets
        .iter()
        .map(|b| (b.instance_id.clone(), b))
        .collect();
    assert_eq!(
        by_inst.len(),
        6,
        "expected live usage buckets for all 6 workload instances, got {:?}",
        by_inst.keys().collect::<Vec<_>>()
    );

    let llm_b = by_inst["wkld00000001"];
    assert_eq!(llm_b.prompt_tokens, 12);
    assert_eq!(llm_b.generation_tokens, 24);
    assert!(
        llm_b
            .routes
            .iter()
            .any(|r| r.route == "/v1/chat/completions" && r.r2xx == 1)
    );

    let embed_b = by_inst["wkld00000002"];
    assert_eq!(embed_b.prompt_tokens, 4);
    assert!(
        embed_b
            .routes
            .iter()
            .any(|r| r.route == "/v1/embeddings" && r.r2xx == 1)
    );

    assert!(
        by_inst["wkld00000003"]
            .routes
            .iter()
            .any(|r| r.route == "/v1/audio/transcriptions" && r.r2xx == 1)
    );
    assert!(
        by_inst["wkld00000004"]
            .routes
            .iter()
            .any(|r| r.route == "/v1/diarize" && r.r2xx == 1)
    );
    assert!(
        by_inst["wkld00000005"]
            .routes
            .iter()
            .any(|r| r.route == "/v1/images/generations" && r.r2xx == 1)
    );
    assert!(
        by_inst["wkld00000006"]
            .routes
            .iter()
            .any(|r| r.route == "/v1/audio/speech" && r.r2xx == 1)
    );
    assert!(
        by_inst["wkld00000006"]
            .routes
            .iter()
            .any(|r| r.route == "/v1/audio/voices" && r.r2xx == 1)
    );

    let _ = shutdown_tx.send(true);
    let _ = proxy_handle.await;
    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn multipart_model_routing() {
    let state_dir = temp_state_dir("dual-transcribe");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    let metrics = MetricsStore::new();
    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        fake_tesserax_bin(),
        "0.6.7".to_string(),
        true,
        128 * GIB,
        Arc::new(MockDiskReader(500 * GIB)),
        Arc::clone(&metrics),
    );

    let proxy_port = pick_free_port();
    sup.apply_desired(DesiredState {
        settings: DesiredSettings {
            bind: "127.0.0.1".to_string(),
            port: proxy_port,
            headroom_bytes: 8 * GIB,
            auto_update: true,
            ..Default::default()
        },
        keys: vec![],
        instances: vec![
            make_instance("asra00000001", "transcribe", "asr-a"),
            make_instance("asrb00000002", "transcribe", "asr-b"),
        ],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let ctx = ProxyContext::new(
        paths.clone(),
        fake_probe(),
        "0.6.7".to_string(),
        Arc::clone(&sup),
        Arc::clone(&metrics),
        new_active_link(),
        IdleTracker::new(),
    );
    let proxy_handle = tokio::spawn(run_proxy(ctx, shutdown_rx));

    wait_for_running_models(proxy_port, &["asr-a", "asr-b"]).await;

    let client = Client::builder().no_proxy().build().unwrap();
    let url = format!("http://127.0.0.1:{proxy_port}/v1/audio/transcriptions");

    // 1. Multipart with `file` BEFORE `model = asr-a`.
    let b1 = "----KindlingAsrA";
    let body_a = build_multipart_body(
        b1,
        &[
            ("file", Some("sample.wav"), b"RIFF0000WAVEdata"),
            ("model", None, b"asr-a"),
        ],
    );
    let resp = client
        .post(&url)
        .header(CONTENT_TYPE, format!("multipart/form-data; boundary={b1}"))
        .body(body_a)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("asr-a")
    );
    let json_a: Value = resp.json().await.unwrap();
    assert_eq!(json_a["model"], "asr-a");

    // 2. Multipart with `model = asr-b` BEFORE `file`.
    let b2 = "----KindlingAsrB";
    let body_b = build_multipart_body(
        b2,
        &[
            ("model", None, b"asr-b"),
            ("file", Some("sample.wav"), b"RIFF0000WAVEdata"),
        ],
    );
    let resp = client
        .post(&url)
        .header(CONTENT_TYPE, format!("multipart/form-data; boundary={b2}"))
        .body(body_b)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("asr-b")
    );
    let json_b: Value = resp.json().await.unwrap();
    assert_eq!(json_b["model"], "asr-b");

    // 3. Query string `?model=asr-b` routes without needing multipart `model` field.
    let b3 = "----KindlingAsrQuery";
    let body_q = build_multipart_body(b3, &[("file", Some("q.wav"), b"RIFF0000WAVE")]);
    let resp = client
        .post(format!("{url}?model=asr-b"))
        .header(CONTENT_TYPE, format!("multipart/form-data; boundary={b3}"))
        .body(body_q)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("asr-b")
    );

    // 4. Unknown `model` 404s, listing both transcribe models.
    let b4 = "----KindlingAsrUnknown";
    let body_u = build_multipart_body(
        b4,
        &[
            ("model", None, b"no-such-asr"),
            ("file", Some("u.wav"), b"RIFF0000WAVE"),
        ],
    );
    let resp = client
        .post(&url)
        .header(CONTENT_TYPE, format!("multipart/form-data; boundary={b4}"))
        .body(body_u)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);
    let err_json: Value = resp.json().await.unwrap();
    let models = err_json["models"].as_array().unwrap();
    assert!(models.iter().any(|m| m == "asr-a"));
    assert!(models.iter().any(|m| m == "asr-b"));

    // 5. Missing `model` when 2 transcribe instances run returns 404.
    let b5 = "----KindlingAsrMissing";
    let body_m = build_multipart_body(b5, &[("file", Some("m.wav"), b"RIFF0000WAVE")]);
    let resp = client
        .post(&url)
        .header(CONTENT_TYPE, format!("multipart/form-data; boundary={b5}"))
        .body(body_m)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);

    let _ = shutdown_tx.send(true);
    let _ = proxy_handle.await;
    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn usage_before_rollover() {
    let state_dir = temp_state_dir("live-sync");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    fs::write(paths.token_file(), "test-machine-token\n").unwrap();

    let proxy_port = pick_free_port();
    let desired = DesiredState {
        settings: DesiredSettings {
            bind: "127.0.0.1".to_string(),
            port: proxy_port,
            headroom_bytes: 8 * GIB,
            auto_update: true,
            ..Default::default()
        },
        keys: vec![],
        instances: vec![make_instance("live00000001", "llm", "live-llm")],
        remove_weights: vec![],
        ..Default::default()
    };

    let received_syncs: Arc<Mutex<Vec<SyncRequest>>> = Arc::new(Mutex::new(Vec::new()));
    let received_for_srv = Arc::clone(&received_syncs);
    let desired_for_srv = desired.clone();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let portal_port = listener.local_addr().unwrap().port();
    let (portal_stop_tx, mut portal_stop_rx) = watch::channel(false);

    let portal_handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                Ok((stream, _)) = listener.accept() => {
                    let received = Arc::clone(&received_for_srv);
                    let desired_clone = desired_for_srv.clone();
                    tokio::spawn(async move {
                        let io = TokioIo::new(stream);
                        let svc = service_fn(move |req: Request<Incoming>| {
                            let received = Arc::clone(&received);
                            let desired_clone = desired_clone.clone();
                            async move {
                                let body = req.into_body().collect().await.unwrap().to_bytes();
                                if let Ok(parsed) = serde_json::from_slice::<SyncRequest>(&body) {
                                    let send_desired = parsed.applied_generation < 1;
                                    received.lock().await.push(parsed);
                                    let resp = SyncResponse {
                                        generation: 1,
                                        interval_s: 1,
                                        update: None,
                                        desired: send_desired.then_some(desired_clone),
                                        server_time: None,
                                        ws: false,
                                    };
                                    let bytes = serde_json::to_vec(&resp).unwrap();
                                    return Ok::<_, Infallible>(
                                        Response::builder()
                                            .status(StatusCode::OK)
                                            .header(CONTENT_TYPE, "application/json")
                                            .body(Full::new(Bytes::from(bytes)))
                                            .unwrap(),
                                    );
                                }
                                Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::BAD_REQUEST)
                                        .body(Full::new(Bytes::new()))
                                        .unwrap(),
                                )
                            }
                        });
                        let _ = auto::Builder::new(TokioExecutor::new())
                            .serve_connection(io, svc)
                            .await;
                    });
                }
                _ = portal_stop_rx.changed() => {
                    if *portal_stop_rx.borrow() {
                        break;
                    }
                }
            }
        }
    });

    let metrics = MetricsStore::new();
    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        fake_tesserax_bin(),
        "0.6.7".to_string(),
        true,
        128 * GIB,
        Arc::new(MockDiskReader(500 * GIB)),
        Arc::clone(&metrics),
    );
    let active_link = new_active_link();
    let (update_tx, _update_rx) = watch::channel(None);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let ctx = ProxyContext::new(
        paths.clone(),
        fake_probe(),
        "0.6.7".to_string(),
        Arc::clone(&sup),
        Arc::clone(&metrics),
        Arc::clone(&active_link),
        IdleTracker::new(),
    );
    let proxy_handle = tokio::spawn(run_proxy(ctx, shutdown_rx.clone()));
    let sync_handle = tokio::spawn(run_control_loop(
        Client::builder().no_proxy().build().unwrap(),
        format!("http://127.0.0.1:{portal_port}"),
        paths.clone(),
        fake_probe(),
        "0.6.7".to_string(),
        Arc::clone(&sup),
        Arc::clone(&metrics),
        active_link,
        update_tx,
        shutdown_rx,
    ));

    wait_for_running_models(proxy_port, &["live-llm"]).await;

    // The live bucket must arrive in seconds, not 5m.
    let client = Client::builder().no_proxy().build().unwrap();
    let resp = client
        .post(format!("http://127.0.0.1:{proxy_port}/v1/chat/completions"))
        .json(&json!({"model": "live-llm", "messages": [{"role": "user", "content": "ping"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let _ = resp.text().await.unwrap();

    let mut saw_live_bucket = false;
    let _ = tokio::time::timeout(Duration::from_secs(6), async {
        loop {
            let syncs = received_syncs.lock().await;
            if syncs.iter().any(|s| {
                s.buckets.iter().any(|b| {
                    b.instance_id == "live00000001"
                        && b.prompt_tokens == 12
                        && b.generation_tokens == 24
                        && b.routes
                            .iter()
                            .any(|r| r.route == "/v1/chat/completions" && r.r2xx == 1)
                })
            }) {
                saw_live_bucket = true;
                break;
            }
            drop(syncs);
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(
        saw_live_bucket,
        "expected FakePortal to receive live in-progress usage bucket over agent sync"
    );

    // An idle sync must not resend the bucket.
    let count_before = received_syncs.lock().await.len();
    let _ = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if received_syncs.lock().await.len() > count_before {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    {
        let syncs = received_syncs.lock().await;
        assert!(syncs.len() > count_before, "expected follow-up idle sync");
        assert!(
            syncs.last().unwrap().buckets.is_empty(),
            "follow-up idle sync should not resend unchanged active bucket"
        );
    }

    let _ = shutdown_tx.send(true);
    let _ = portal_stop_tx.send(true);
    let _ = sync_handle.await;
    let _ = proxy_handle.await;
    let _ = portal_handle.await;
    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}
