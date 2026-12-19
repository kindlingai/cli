use super::*;

#[tokio::test]
async fn prefers_least_busy() {
    let candidates = [upstream("busy", 3), upstream("idle", 1)];
    let health = UpstreamHealth::default();
    for _ in 0..20 {
        let req = Request::builder()
            .method(Method::POST)
            .body(full_body(Bytes::from_static(br#"{"model":"m"}"#)))
            .unwrap();
        let (parts, body) = req.into_parts();
        let selected = select_target(
            &parts,
            body,
            "/v1/chat/completions",
            &candidates,
            &[],
            None,
            &health,
            DEFAULT_MAX_MULTIPART_BODY_BYTES,
        )
        .await
        .ok()
        .unwrap();
        assert_eq!(selected.target.instance_id.as_deref(), Some("idle"));
    }
}

#[tokio::test]
async fn diarize_model_routing() {
    let (rt, dz) = (echo_server("rt").await, echo_server("dz").await);
    let ctx = routed_ctx(
        vec![
            model_ep(
                "i-rt",
                "nemotron-realtime",
                "transcribe",
                realtime_card(),
                rt,
            ),
            // Neither plain ASR nor undiarized realtime serves `/v1/diarize`.
            model_ep(
                "i-nd",
                "rt-nodiarize",
                "transcribe",
                Some(json!({"realtime": true})),
                rt,
            ),
            model_ep("i-asr", "asr", "transcribe", None, rt),
            model_ep("i-dz", "diar", "diarize", None, dz),
        ],
        "127.0.0.1",
    );
    let n = 300_000;
    let (st, body) = call(
        &ctx,
        multipart_request("/v1/diarize", Some("nemotron-realtime"), n),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (tag, len) = body.split_once(':').unwrap();
    assert_eq!(tag, "rt");
    assert!(
        len.parse::<usize>().unwrap() > n,
        "multipart body replayed whole"
    );

    let (st, body) = call(&ctx, multipart_request("/v1/diarize", Some("diar"), 10)).await;
    assert_eq!((st, &body[..2]), (StatusCode::OK, "dz"));

    for model in [Some("asr"), Some("rt-nodiarize"), None] {
        let (st, body) = call(&ctx, multipart_request("/v1/diarize", model, 10)).await;
        assert_eq!(st, StatusCode::NOT_FOUND, "{model:?}");
        let v: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["models"], json!(["nemotron-realtime", "diar"]));
    }
}

#[tokio::test]
async fn prefers_file_models() {
    let (rt, asr) = (echo_server("rt").await, echo_server("asr").await);
    let ctx = routed_ctx(
        vec![
            model_ep(
                "i-rt",
                "nemotron-realtime",
                "transcribe",
                realtime_card(),
                rt,
            ),
            model_ep("i-asr", "asr", "transcribe", None, asr),
        ],
        "127.0.0.1",
    );
    for model in [None, Some("asr")] {
        let (st, body) = call(
            &ctx,
            multipart_request("/v1/audio/transcriptions", model, 10),
        )
        .await;
        assert_eq!((st, &body[..3]), (StatusCode::OK, "asr"), "{model:?}");
    }
    let (st, body) = call(
        &ctx,
        multipart_request("/v1/audio/transcriptions", Some("nemotron-realtime"), 10),
    )
    .await;
    assert_eq!((st, &body[..2]), (StatusCode::OK, "rt"));

    let only_rt = routed_ctx(
        vec![model_ep(
            "i-rt",
            "nemotron-realtime",
            "transcribe",
            realtime_card(),
            rt,
        )],
        "127.0.0.1",
    );
    let (st, body) = call(
        &only_rt,
        multipart_request("/v1/audio/transcriptions", None, 10),
    )
    .await;
    assert_eq!((st, &body[..2]), (StatusCode::OK, "rt"));
}

#[tokio::test]
async fn diarize_requires_key() {
    let rt = echo_server("rt").await;
    let ctx = routed_ctx(
        vec![model_ep(
            "i-rt",
            "nemotron-realtime",
            "transcribe",
            realtime_card(),
            rt,
        )],
        "0.0.0.0",
    );
    let (st, _) = call(&ctx, multipart_request("/v1/diarize", None, 10)).await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn realtime_forwards_query() {
    let rt = echo_server("rt").await;
    let ctx = routed_ctx(
        vec![
            model_ep(
                "i-rt",
                "nemotron-realtime",
                "transcribe",
                realtime_card(),
                rt,
            ),
            // Not realtime-capable: never a candidate, never listed.
            model_ep("i-asr", "asr", "transcribe", None, rt),
        ],
        "127.0.0.1",
    );
    let ws = |uri: &str| {
        Request::builder()
            .method(Method::GET)
            .uri(uri)
            .header(UPGRADE, "websocket")
            .body(full_body(Bytes::new()))
            .unwrap()
    };
    let (st, body) = call(&ctx, ws("/v1/realtime?model=asr")).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["models"], json!(["nemotron-realtime"]));

    let path = "/v1/realtime?model=nemotron-realtime&intent=transcription";
    let (st, body) = call(&ctx, ws(path)).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body, format!("rt GET {path} HTTP/1.1"));
}

/// New engine routes reach their workload without a cli change.
#[tokio::test]
async fn routes_new_workloads() {
    let port = echo_server("nv").await;
    let eps = vec![model_ep("i-nv", "novel-model", "novel", None, port)];
    let get = |uri: &str| {
        Request::builder()
            .method(Method::GET)
            .uri(uri)
            .body(full_body(Bytes::new()))
            .unwrap()
    };

    // The released table does not know `/v1/novel`.
    let released = routed_ctx(eps.clone(), "127.0.0.1");
    let (st, _) = call(&released, get("/v1/novel/run")).await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    let engine = crate::surface::WorkloadRoutes::from_cli_json(
        br#"{"schema":1,"routes":[
                {"method":"POST","path":"/v1/novel","workload":"novel","generation":false},
                {"method":null,"path":"/v1/novel/","workload":"novel","generation":false}
            ]}"#,
    )
    .unwrap();
    let ctx = routed_ctx(eps, "127.0.0.1").with_workload_routes(Arc::new(engine));
    let (st, body) = call(&ctx, get("/v1/novel/run")).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body, "nv GET /v1/novel/run HTTP/1.1");
}

#[tokio::test]
async fn conversation_needs_instance() {
    let (asr, live) = (echo_server("asr").await, echo_server("live").await);
    let asr_ep = model_ep("i-asr", "nemo", "transcribe", realtime_card(), asr);
    let live_card = Some(json!({"realtime": true, "conversation": true, "speech": true}));
    let live_ep = model_ep("i-live", "voice", "live", live_card, live);
    let ctx = routed_ctx(vec![asr_ep.clone(), live_ep.clone()], "127.0.0.1");
    let go = |uri: &'static str| call(&ctx, ws_request(uri));

    let conv = "/v1/realtime?intent=conversation";
    let (st, body) = go(conv).await;
    assert_eq!(
        (st, body),
        (StatusCode::OK, format!("live GET {conv} HTTP/1.1"))
    );

    // A transcript-only model is never a conversation, even when named.
    let (st, body) = go("/v1/realtime?intent=conversation&model=nemo").await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap()["models"],
        json!(["voice"])
    );

    // Transcription keeps its old default but may name live models.
    let (st, body) = go("/v1/realtime?intent=transcription").await;
    assert_eq!((st, &body[..3]), (StatusCode::OK, "asr"));
    let (st, body) = go("/v1/realtime?intent=transcription&model=voice").await;
    assert_eq!((st, &body[..4]), (StatusCode::OK, "live"));

    // No intent and no model is ambiguous, not silently defaulted.
    let (st, body) = go("/v1/realtime").await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap()["models"],
        json!(["nemo", "voice"])
    );

    // Transcript-only fleets cannot start a conversation.
    let only_asr = routed_ctx(vec![asr_ep], "127.0.0.1");
    let (st, _) = call(&only_asr, ws_request(conv)).await;
    assert_eq!(st, StatusCode::SERVICE_UNAVAILABLE);

    // Older engines mark live instances with `realtime` only.
    let mut old = live_ep.clone();
    old.model_card = Some(json!({"realtime": true}));
    let old_ctx = routed_ctx(vec![old.clone()], "127.0.0.1");
    let (st, _) = call(&old_ctx, ws_request(conv)).await;
    assert_eq!(st, StatusCode::OK);
    // An explicit `conversation: false` wins over the live fallback.
    old.model_card = Some(json!({"realtime": true, "conversation": false}));
    let (st, _) = call(&routed_ctx(vec![old], "127.0.0.1"), ws_request(conv)).await;
    assert_eq!(st, StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn live_serves_capability() {
    let (tts, live, chat) = (
        echo_server("tts").await,
        echo_server("live").await,
        echo_server("chat").await,
    );
    let live_card = Some(json!({"realtime": true, "conversation": true, "speech": true}));
    let ctx = routed_ctx(
        vec![
            model_ep("i-tts", "tts", "speech", None, tts),
            model_ep("i-live", "voice", "live", live_card, live),
            // No TTS head: chat only.
            model_ep(
                "i-chat",
                "quiet",
                "live",
                Some(json!({"realtime": true})),
                chat,
            ),
        ],
        "127.0.0.1",
    );
    let get = |uri: &str| {
        Request::builder()
            .uri(uri)
            .body(full_body(Bytes::new()))
            .unwrap()
    };
    let post = |method: Method, uri: &str, json_body: &'static str| {
        Request::builder()
            .method(method)
            .uri(uri)
            .header(CONTENT_TYPE, "application/json")
            .body(full_body(Bytes::from_static(json_body.as_bytes())))
            .unwrap()
    };

    for (model, tag) in [("tts", "tts"), ("voice", "live")] {
        let uri = format!("/v1/audio/voices?model={model}");
        let (st, body) = call(&ctx, get(&uri)).await;
        assert_eq!(
            (st, body),
            (StatusCode::OK, format!("{tag} GET {uri} HTTP/1.1"))
        );
    }
    // Chat-only live instances have no voices, named or not.
    let (st, body) = call(&ctx, get("/v1/audio/voices?model=quiet")).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap()["models"],
        json!(["tts", "voice"])
    );
    let (st, _) = call(&ctx, get("/v1/audio/voices")).await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // Chat reaches live instances by model.
    let (st, body) = call(
        &ctx,
        post(Method::POST, "/v1/chat/completions", r#"{"model":"quiet"}"#),
    )
    .await;
    assert_eq!((st, &body[..4]), (StatusCode::OK, "chat"));

    // Voice changes must name a model, never defaulting to live.
    let (st, _) = call(&ctx, post(Method::POST, "/v1/audio/voices", "{}")).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let (st, body) = call(
        &ctx,
        post(Method::POST, "/v1/audio/voices?model=voice", "{}"),
    )
    .await;
    assert_eq!((st, &body[..4]), (StatusCode::OK, "live"));
    let only_live = routed_ctx(
        vec![model_ep(
            "i-live",
            "voice",
            "live",
            Some(json!({"realtime": true, "speech": true})),
            live,
        )],
        "127.0.0.1",
    );
    for method in [Method::POST, Method::DELETE] {
        let uri = "/v1/audio/voices/ana";
        let (st, _) = call(&only_live, post(method.clone(), uri, "{}")).await;
        assert_eq!(st, StatusCode::NOT_FOUND, "{method}");
        let named = format!("{uri}?model=voice");
        let (st, _) = call(&only_live, post(method, &named, "{}")).await;
        assert_eq!(st, StatusCode::OK);
    }
    let only_tts = routed_ctx(
        vec![model_ep("i-tts", "tts", "speech", None, tts)],
        "127.0.0.1",
    );
    let (st, body) = call(
        &only_tts,
        post(Method::DELETE, "/v1/audio/voices/ana", "{}"),
    )
    .await;
    assert_eq!((st, &body[..3]), (StatusCode::OK, "tts"));
    // Reads default to the sole live speech instance.
    let (st, body) = call(&only_live, get("/v1/audio/voices")).await;
    assert_eq!((st, &body[..4]), (StatusCode::OK, "live"));
}

#[tokio::test]
async fn voices_never_fallback() {
    let (tts, live) = (echo_server("tts").await, echo_server("live").await);
    let req = |method: Method, uri: &str| {
        Request::builder()
            .method(method)
            .uri(uri)
            .body(full_body(Bytes::new()))
            .unwrap()
    };
    let speech_only = routed_ctx(
        vec![model_ep("i-tts", "tts", "speech", None, tts)],
        "127.0.0.1",
    );
    let card = Some(json!({"realtime": true, "conversation": true, "speech": true}));
    let live_only = routed_ctx(
        vec![model_ep("i-live", "voice", "live", card, live)],
        "127.0.0.1",
    );
    for ctx in [&speech_only, &live_only] {
        for method in [Method::GET, Method::POST, Method::DELETE] {
            for uri in [
                "/v1/audio/voices?model=nope",
                "/v1/audio/voices/ana?model=nope",
            ] {
                let (st, _) = call(ctx, req(method.clone(), uri)).await;
                assert_eq!(st, StatusCode::NOT_FOUND, "{method} {uri}");
            }
        }
    }
    // The lone instance takes its name, or no name.
    let (st, body) = call(
        &speech_only,
        req(Method::POST, "/v1/audio/voices?model=tts"),
    )
    .await;
    assert_eq!((st, &body[..3]), (StatusCode::OK, "tts"));
    let (st, body) = call(&speech_only, req(Method::POST, "/v1/audio/voices")).await;
    assert_eq!((st, &body[..3]), (StatusCode::OK, "tts"));
    let (st, body) = call(&live_only, req(Method::GET, "/v1/audio/voices")).await;
    assert_eq!((st, &body[..4]), (StatusCode::OK, "live"));

    // A sole conversation model rejects unknown realtime names too.
    for uri in [
        "/v1/realtime?intent=conversation&model=nope",
        "/v1/realtime?model=nope",
    ] {
        let (st, _) = call(&live_only, ws_request(uri)).await;
        assert_eq!(st, StatusCode::NOT_FOUND, "{uri}");
    }
    let (st, _) = call(&live_only, ws_request("/v1/realtime?intent=conversation")).await;
    assert_eq!(st, StatusCode::OK);
}

#[tokio::test]
async fn voices_require_key() {
    let live = echo_server("live").await;
    let card = Some(json!({"realtime": true, "conversation": true, "speech": true}));
    let ctx = routed_ctx(
        vec![model_ep("i-live", "voice", "live", card, live)],
        "0.0.0.0",
    );
    let (st, _) = call(&ctx, ws_request("/v1/realtime?intent=conversation")).await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);
    let voices = Request::builder()
        .uri("/v1/audio/voices")
        .body(full_body(Bytes::new()))
        .unwrap();
    assert_eq!(call(&ctx, voices).await.0, StatusCode::UNAUTHORIZED);
}

#[test]
fn resolves_replica_names() {
    let ep = |id: &str, model: &str, n: usize| {
        let mut u = upstream(id, n);
        u.model_name = model.to_string();
        u
    };
    let health = UpstreamHealth::default();
    let now = Instant::now();
    let replicas = [ep("busy", "a", 3), ep("idle", "a", 0)];
    assert_eq!(
        resolve_local(&replicas, None, &health, None, now)
            .unwrap()
            .instance_id,
        "idle"
    );
    assert_eq!(
        resolve_local(&replicas, Some("a"), &health, None, now)
            .unwrap()
            .instance_id,
        "idle"
    );
    assert!(resolve_local(&replicas, Some("b"), &health, None, now).is_none());
    let names = [ep("x", "a", 0), ep("y", "b", 0)];
    assert!(resolve_local(&names, None, &health, None, now).is_none());
    assert_eq!(
        resolve_local(&names, Some("b"), &health, None, now)
            .unwrap()
            .instance_id,
        "y"
    );
    assert!(resolve_local(&[], None, &health, None, now).is_none());
}

#[test]
fn sse_content_type_detection() {
    let mut h = HeaderMap::new();
    assert!(!is_sse_content_type(&h));

    h.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    assert!(!is_sse_content_type(&h));

    h.insert(CONTENT_TYPE, HeaderValue::from_static("text/event-stream"));
    assert!(is_sse_content_type(&h));

    h.insert(
        CONTENT_TYPE,
        HeaderValue::from_static("Text/Event-Stream; charset=utf-8"),
    );
    assert!(is_sse_content_type(&h));
}
