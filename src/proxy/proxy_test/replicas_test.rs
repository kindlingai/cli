use super::*;

#[test]
fn advertised_route_matching() {
    let ep = Upstream {
        instance_id: "inst-rerank".into(),
        model_name: "bge-reranker".into(),
        workload: "rerank".into(),
        authority: "127.0.0.1:9999".parse().unwrap(),
        bearer: "tok".into(),
        in_flight: Arc::new(AtomicUsize::new(0)),
        model_card: Some(json!({
            "routes": ["/v1/rerank", "/health", "/v1/models", "/v1/realtime", "/bad/../path"]
        })),
        meter: true,
        sticky: false,
    };
    assert_eq!(
        advertised_route(&ep, "/v1/rerank").as_deref(),
        Some("/v1/rerank")
    );
    assert_eq!(
        advertised_route(&ep, "/v1/rerank/batch").as_deref(),
        Some("/v1/rerank")
    );
    assert_eq!(advertised_route(&ep, "/v1/reranker"), None);
    assert_eq!(advertised_route(&ep, "/health"), None);
    assert_eq!(advertised_route(&ep, "/v1/models"), None);
    assert_eq!(advertised_route(&ep, "/v1/realtime"), None);
    assert_eq!(advertised_route(&ep, "/bad/../path"), None);
}

#[tokio::test]
async fn routes_advertised_workload() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 2048];
        let _ = stream.read(&mut buf).await;
        let body = r#"{"scores":[0.95]}"#;
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = stream.write_all(resp.as_bytes()).await;
    });

    struct DynamicRouteTable(SocketAddr);
    impl RouteTable for DynamicRouteTable {
        fn settings(&self) -> BoxFuture<'_, DesiredSettings> {
            Box::pin(async { DesiredSettings::default() })
        }
        fn subscribe_settings(&self) -> watch::Receiver<DesiredSettings> {
            watch::channel(DesiredSettings::default()).1
        }
        fn decoded_api_keys(&self) -> BoxFuture<'_, Vec<DecodedApiKey>> {
            Box::pin(async { vec![] })
        }
        fn endpoints(&self) -> BoxFuture<'_, Vec<Upstream>> {
            let authority = self.0;
            Box::pin(async move {
                vec![Upstream {
                    instance_id: "inst-rerank".into(),
                    model_name: "bge-reranker".into(),
                    workload: "rerank".into(),
                    authority: authority.to_string(),
                    bearer: "secret".into(),
                    in_flight: Arc::new(AtomicUsize::new(0)),
                    model_card: Some(json!({"routes": ["/v1/rerank"]})),
                    meter: true,
                    sticky: false,
                }]
            })
        }
        fn router(&self) -> BoxFuture<'_, Option<RouterSpec>> {
            Box::pin(async { None })
        }
        fn health_instances(&self) -> BoxFuture<'_, Vec<HealthInstance>> {
            Box::pin(async { vec![] })
        }
        fn set_proxy_error(&self, _: Option<String>) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    let metrics = MetricsStore::new();
    let mut ctx = test_proxy_context(Arc::clone(&metrics));
    ctx.route = Arc::new(DynamicRouteTable(addr));

    // Unknown unadvertised path still returns 404.
    let req_404 = Request::builder()
        .method(Method::POST)
        .uri("/v1/does-not-exist")
        .body(full_body(Bytes::from_static(b"{}")))
        .unwrap();
    let resp_404 = handle_request(ctx.clone(), "127.0.0.1:12345".parse().unwrap(), req_404).await;
    assert_eq!(resp_404.status(), StatusCode::NOT_FOUND);

    // Advertised `/v1/rerank` routes without a static table entry.
    let req_ok = Request::builder()
        .method(Method::POST)
        .uri("/v1/rerank")
        .header(CONTENT_TYPE, "application/json")
        .body(full_body(Bytes::from_static(
            br#"{"model":"bge-reranker"}"#,
        )))
        .unwrap();
    let resp_ok = handle_request(ctx, "127.0.0.1:12345".parse().unwrap(), req_ok).await;
    let (status, _) = drain_response(resp_ok).await;
    assert_eq!(status, StatusCode::OK);
    let prepared = metrics.prepare_sync_buckets(now_epoch_ms()).await;
    assert_eq!(prepared.buckets[0].routes[0].route, "/v1/rerank");

    server.abort();
}

#[test]
fn cooldown_fails_open() {
    let health = UpstreamHealth::default();
    let policy = RetryPolicy {
        unhealthy_threshold: 2,
        cooldown: Duration::from_secs(30),
        ..Default::default()
    };
    let t0 = Instant::now();
    let replicas = [upstream("r0", 0), upstream("r1", 5)];

    // One failure is below threshold, so r0 is still preferred.
    health.record_failure("r0", &policy, t0);
    assert!(health.is_healthy("r0", t0));
    assert_eq!(
        pick_upstream_with_health(&replicas, "m", &health, &[], None, t0)
            .unwrap()
            .instance_id,
        "r0"
    );

    // A second failure cools r0 down, so r1 wins.
    health.record_failure("r0", &policy, t0);
    assert!(!health.is_healthy("r0", t0));
    assert_eq!(
        pick_upstream_with_health(&replicas, "m", &health, &[], None, t0)
            .unwrap()
            .instance_id,
        "r1"
    );

    // With r1 cooling too, fail-open picks r0 (expires sooner).
    let t1 = t0 + Duration::from_secs(5);
    health.record_failure("r1", &policy, t1);
    health.record_failure("r1", &policy, t1);
    assert_eq!(
        pick_upstream_with_health(&replicas, "m", &health, &[], None, t1)
            .unwrap()
            .instance_id,
        "r0"
    );

    // r0 recovers after cooldown, and success resets its state.
    let t_after = t0 + Duration::from_secs(31);
    assert!(health.is_healthy("r0", t_after));
    health.record_success("r1");
    assert!(health.is_healthy("r1", t1));
}

#[tokio::test]
async fn fails_over_replica() {
    async fn spawn_status_server(
        status_line: &'static str,
        body: &'static str,
    ) -> (SocketAddr, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_c = Arc::clone(&hits);
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                hits_c.fetch_add(1, Ordering::SeqCst);
                let mut buf = [0u8; 4096];
                let _ = stream.read(&mut buf).await;
                let resp = format!(
                    "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });
        (addr, hits, task)
    }

    // Reserve a closed port to simulate a dead replica.
    let dead_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = dead_listener.local_addr().unwrap();
    drop(dead_listener);

    let (bad503_addr, bad503_hits, bad503_task) =
        spawn_status_server("503 Service Unavailable", r#"{"error":"overloaded"}"#).await;
    let (ok_addr, ok_hits, ok_task) =
        spawn_status_server("200 OK", r#"{"choices":[{"message":{"content":"hi"}}]}"#).await;
    let (err400_addr, err400_hits, err400_task) =
        spawn_status_server("400 Bad Request", r#"{"error":"bad prompt"}"#).await;

    struct StaticEndpoints(Vec<Upstream>);
    impl RouteTable for StaticEndpoints {
        fn settings(&self) -> BoxFuture<'_, DesiredSettings> {
            Box::pin(async { DesiredSettings::default() })
        }
        fn subscribe_settings(&self) -> watch::Receiver<DesiredSettings> {
            watch::channel(DesiredSettings::default()).1
        }
        fn decoded_api_keys(&self) -> BoxFuture<'_, Vec<DecodedApiKey>> {
            Box::pin(async { vec![] })
        }
        fn endpoints(&self) -> BoxFuture<'_, Vec<Upstream>> {
            let eps = self.0.clone();
            Box::pin(async move { eps })
        }
        fn router(&self) -> BoxFuture<'_, Option<RouterSpec>> {
            Box::pin(async { None })
        }
        fn health_instances(&self) -> BoxFuture<'_, Vec<HealthInstance>> {
            Box::pin(async { vec![] })
        }
        fn set_proxy_error(&self, _: Option<String>) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    let make_ep = |id: &str, addr: SocketAddr, in_flight: usize| Upstream {
        instance_id: id.into(),
        model_name: "qwen".into(),
        workload: "llm".into(),
        authority: addr.to_string(),
        bearer: "tok".into(),
        model_card: None,
        in_flight: Arc::new(AtomicUsize::new(in_flight)),
        meter: true,
        sticky: false,
    };

    let chat_req = || {
        Request::builder()
            .method(Method::POST)
            .uri("/v1/chat/completions")
            .header(CONTENT_TYPE, "application/json")
            .body(full_body(Bytes::from_static(
                br#"{"model":"qwen","messages":[{"role":"user","content":"hi"}]}"#,
            )))
            .unwrap()
    };
    let peer: SocketAddr = "127.0.0.1:12345".parse().unwrap();

    // 1. Dead and 503 replicas fail over to ok.
    let mut ctx = test_proxy_context(MetricsStore::new()).with_retry_policy(RetryPolicy {
        max_retries: 2,
        retry_5xx: true,
        unhealthy_threshold: 1,
        cooldown: Duration::from_secs(60),
        connect_timeout: Duration::from_secs(2),
    });
    ctx.route = Arc::new(StaticEndpoints(vec![
        make_ep("dead", dead_addr, 0),
        make_ep("bad503", bad503_addr, 1),
        make_ep("ok", ok_addr, 2),
    ]));

    let resp = handle_request(ctx.clone(), peer, chat_req()).await;
    let (status, _) = drain_response(resp).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bad503_hits.load(Ordering::SeqCst), 1);
    assert_eq!(ok_hits.load(Ordering::SeqCst), 1);

    // 2. Bad replicas are cooling, so go straight to ok.
    let resp2 = handle_request(ctx.clone(), peer, chat_req()).await;
    let (status2, _) = drain_response(resp2).await;
    assert_eq!(status2, StatusCode::OK);
    assert_eq!(bad503_hits.load(Ordering::SeqCst), 1);
    assert_eq!(ok_hits.load(Ordering::SeqCst), 2);

    // 3. `max_retries=0` never retries the dead replica.
    let mut no_retry = test_proxy_context(MetricsStore::new()).with_retry_policy(RetryPolicy {
        max_retries: 0,
        ..Default::default()
    });
    no_retry.route = Arc::new(StaticEndpoints(vec![
        make_ep("dead", dead_addr, 0),
        make_ep("ok", ok_addr, 5),
    ]));
    let resp_502 = handle_request(no_retry, peer, chat_req()).await;
    assert_eq!(resp_502.status(), StatusCode::BAD_GATEWAY);

    // 4. Non-retryable 400 is returned immediately without failover.
    let mut ctx400 = test_proxy_context(MetricsStore::new());
    ctx400.route = Arc::new(StaticEndpoints(vec![
        make_ep("err400", err400_addr, 0),
        make_ep("ok", ok_addr, 5),
    ]));
    let resp_400 = handle_request(ctx400, peer, chat_req()).await;
    assert_eq!(resp_400.status(), StatusCode::BAD_REQUEST);
    assert_eq!(err400_hits.load(Ordering::SeqCst), 1);
    assert_eq!(ok_hits.load(Ordering::SeqCst), 2);

    bad503_task.abort();
    ok_task.abort();
    err400_task.abort();
}

#[tokio::test]
async fn enforces_multipart_limit() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let mut buf = [0u8; 4096];
            let _ = stream.read(&mut buf).await;
            let body = r#"{"text":"ok"}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });

    struct TwoAsrRouteTable(SocketAddr);
    impl RouteTable for TwoAsrRouteTable {
        fn settings(&self) -> BoxFuture<'_, DesiredSettings> {
            Box::pin(async { DesiredSettings::default() })
        }
        fn subscribe_settings(&self) -> watch::Receiver<DesiredSettings> {
            watch::channel(DesiredSettings::default()).1
        }
        fn decoded_api_keys(&self) -> BoxFuture<'_, Vec<DecodedApiKey>> {
            Box::pin(async { vec![] })
        }
        fn endpoints(&self) -> BoxFuture<'_, Vec<Upstream>> {
            let authority = self.0.to_string();
            Box::pin(async move {
                vec![
                    Upstream {
                        instance_id: "asr-a".into(),
                        model_name: "whisper-a".into(),
                        workload: "transcribe".into(),
                        authority: authority.clone(),
                        bearer: "secret".into(),
                        in_flight: Arc::new(AtomicUsize::new(0)),
                        model_card: None,
                        meter: true,
                        sticky: false,
                    },
                    Upstream {
                        instance_id: "asr-b".into(),
                        model_name: "whisper-b".into(),
                        workload: "transcribe".into(),
                        authority,
                        bearer: "secret".into(),
                        in_flight: Arc::new(AtomicUsize::new(0)),
                        model_card: None,
                        meter: true,
                        sticky: false,
                    },
                ]
            })
        }
        fn router(&self) -> BoxFuture<'_, Option<RouterSpec>> {
            Box::pin(async { None })
        }
        fn health_instances(&self) -> BoxFuture<'_, Vec<HealthInstance>> {
            Box::pin(async { vec![] })
        }
        fn set_proxy_error(&self, _: Option<String>) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    let boundary = "----KindlingMultipartLimit";
    let payload = "A".repeat(512);
    let mp = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nwhisper-a\r\n\
             --{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.wav\"\r\nContent-Type: audio/wav\r\n\r\n{payload}\r\n\
             --{boundary}--\r\n"
    );
    let make_req = || {
        Request::builder()
            .method(Method::POST)
            .uri("/v1/audio/transcriptions")
            .header(
                CONTENT_TYPE,
                format!("multipart/form-data; boundary={boundary}"),
            )
            .body(full_body(Bytes::from(mp.clone())))
            .unwrap()
    };

    let metrics = MetricsStore::new();
    let mut base = test_proxy_context(metrics);
    base.route = Arc::new(TwoAsrRouteTable(addr));
    assert_eq!(
        base.max_multipart_body_bytes,
        DEFAULT_MAX_MULTIPART_BODY_BYTES
    );
    assert_eq!(
        base.clone()
            .with_multipart_limit(0)
            .max_multipart_body_bytes,
        DEFAULT_MAX_MULTIPART_BODY_BYTES
    );

    let peer: SocketAddr = "127.0.0.1:12345".parse().unwrap();

    // Limit smaller than multipart body returns 413 Payload Too Large.
    let small = base.clone().with_multipart_limit(256);
    let resp_413 = handle_request(small, peer, make_req()).await;
    assert_eq!(resp_413.status(), StatusCode::PAYLOAD_TOO_LARGE);

    // Limit larger than multipart body forwards cleanly.
    let large = base.with_multipart_limit(mp.len() + 64);
    let resp_200 = handle_request(large, peer, make_req()).await;
    let (status, _) = drain_response(resp_200).await;
    assert_eq!(status, StatusCode::OK);

    server.abort();
}

#[test]
fn sticky_rendezvous_pins() {
    let sticky_ep = |id: &str, in_flight: usize| {
        let mut u = upstream(id, in_flight);
        u.sticky = true;
        u
    };

    let health = UpstreamHealth::default();
    let now = Instant::now();
    let replicas = [
        sticky_ep("rep-0", 0),
        sticky_ep("rep-1", 0),
        sticky_ep("rep-2", 0),
    ];

    // The same key picks the same replica despite permutations.
    let primary = pick_upstream_with_health(&replicas, "m", &health, &[], Some("hdr:sess-42"), now)
        .unwrap()
        .instance_id
        .clone();
    let reversed = [
        sticky_ep("rep-2", 0),
        sticky_ep("rep-1", 0),
        sticky_ep("rep-0", 0),
    ];
    for _ in 0..25 {
        assert_eq!(
            pick_upstream_with_health(&replicas, "m", &health, &[], Some("hdr:sess-42"), now)
                .unwrap()
                .instance_id,
            primary
        );
        assert_eq!(
            pick_upstream_with_health(&reversed, "m", &health, &[], Some("hdr:sess-42"), now)
                .unwrap()
                .instance_id,
            primary
        );
    }

    // Distinct keys spread across all replicas.
    let mut seen = std::collections::HashSet::new();
    for i in 0..40 {
        let key = format!("hdr:session-{i}");
        seen.insert(
            pick_upstream_with_health(&replicas, "m", &health, &[], Some(&key), now)
                .unwrap()
                .instance_id
                .clone(),
        );
    }
    assert_eq!(seen.len(), 3);

    // Moderate skew (<= STICKY_OVERLOAD_SKEW) keeps the warm primary replica pinned.
    let warm = replicas.iter().find(|u| u.instance_id == primary).unwrap();
    warm.in_flight.store(STICKY_OVERLOAD_SKEW, Ordering::SeqCst);
    assert_eq!(
        pick_upstream_with_health(&replicas, "m", &health, &[], Some("hdr:sess-42"), now)
            .unwrap()
            .instance_id,
        primary
    );

    // Exceeding STICKY_OVERLOAD_SKEW deterministically spills to the next HRW replica.
    warm.in_flight
        .store(STICKY_OVERLOAD_SKEW + 1, Ordering::SeqCst);
    let spilled = pick_upstream_with_health(&replicas, "m", &health, &[], Some("hdr:sess-42"), now)
        .unwrap()
        .instance_id
        .clone();
    assert_ne!(spilled, primary);
    for _ in 0..10 {
        assert_eq!(
            pick_upstream_with_health(&replicas, "m", &health, &[], Some("hdr:sess-42"), now)
                .unwrap()
                .instance_id,
            spilled
        );
    }

    // A cooling primary fails over to the second HRW replica.
    warm.in_flight.store(0, Ordering::SeqCst);
    let policy = RetryPolicy {
        unhealthy_threshold: 1,
        cooldown: Duration::from_secs(60),
        ..Default::default()
    };
    health.record_failure(&primary, &policy, now);
    assert_eq!(
        pick_upstream_with_health(&replicas, "m", &health, &[], Some("hdr:sess-42"), now)
            .unwrap()
            .instance_id,
        spilled
    );
}

#[tokio::test]
async fn sticky_keeps_replica() {
    let sticky_ep = |id: &str| {
        let mut u = upstream(id, 0);
        u.sticky = true;
        u
    };
    let candidates = [sticky_ep("r0"), sticky_ep("r1"), sticky_ep("r2")];
    let health = UpstreamHealth::default();

    async fn pick(
        candidates: &[Upstream],
        health: &UpstreamHealth,
        route: &str,
        headers: &[(&str, &str)],
        body: Value,
    ) -> String {
        let mut builder = Request::builder()
            .method(Method::POST)
            .uri(route)
            .header(CONTENT_TYPE, "application/json");
        for &(k, v) in headers {
            builder = builder.header(k, v);
        }
        let req = builder
            .body(full_body(Bytes::from(body.to_string())))
            .unwrap();
        let (parts, req_body) = req.into_parts();
        let selected = select_target(
            &parts,
            req_body,
            route,
            candidates,
            &[],
            None,
            health,
            DEFAULT_MAX_MULTIPART_BODY_BYTES,
        )
        .await
        .ok()
        .unwrap();
        selected.target.instance_id.unwrap()
    }

    // 1. Multi-turn chats stay pinned by system and first message.
    let turn1 = pick(
        &candidates,
        &health,
        "/v1/chat/completions",
        &[],
        json!({
            "model": "m",
            "messages": [
                {"role": "system", "content": "You are a concise assistant."},
                {"role": "user", "content": "Summarize RFC 9110."}
            ]
        }),
    )
    .await;
    let turn2 = pick(
        &candidates,
        &health,
        "/v1/chat/completions",
        &[],
        json!({
            "model": "m",
            "messages": [
                {"role": "system", "content": "You are a concise assistant."},
                {"role": "user", "content": "Summarize RFC 9110."},
                {"role": "assistant", "content": "RFC 9110 defines HTTP semantics."},
                {"role": "user", "content": "And the caching headers?"}
            ]
        }),
    )
    .await;
    assert_eq!(turn1, turn2);

    // 2. Multi-turn Anthropic /v1/messages stays pinned via system + messages[0].
    let anth1 = pick(
        &candidates,
        &health,
        "/v1/messages",
        &[],
        json!({
            "model": "m",
            "system": "Be brief.",
            "messages": [{"role": "user", "content": "Explain KV cache."}]
        }),
    )
    .await;
    let anth2 = pick(
        &candidates,
        &health,
        "/v1/messages",
        &[],
        json!({
            "model": "m",
            "system": "Be brief.",
            "messages": [
                {"role": "user", "content": "Explain KV cache."},
                {"role": "assistant", "content": "KV cache stores past keys and values."},
                {"role": "user", "content": "How does prefix caching work?"}
            ]
        }),
    )
    .await;
    assert_eq!(anth1, anth2);

    // 3. `prompt_cache_key` and `x-session-id` override prompt text.
    let pck1 = pick(
        &candidates,
        &health,
        "/v1/responses",
        &[],
        json!({"model": "m", "prompt_cache_key": "agent-thread-9", "input": "turn 1"}),
    )
    .await;
    let pck2 = pick(
        &candidates,
        &health,
        "/v1/responses",
        &[],
        json!({"model": "m", "prompt_cache_key": "agent-thread-9", "input": "completely different turn 2"}),
    )
    .await;
    assert_eq!(pck1, pck2);

    let hdr1 = pick(
        &candidates,
        &health,
        "/v1/chat/completions",
        &[("x-session-id", "sess-abc")],
        json!({"model": "m", "messages": [{"role": "user", "content": "first"}]}),
    )
    .await;
    let hdr2 = pick(
        &candidates,
        &health,
        "/v1/chat/completions",
        &[("x-session-id", "sess-abc")],
        json!({"model": "m", "messages": [{"role": "user", "content": "unrelated"}]}),
    )
    .await;
    assert_eq!(hdr1, hdr2);
}
