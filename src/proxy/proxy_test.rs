use super::*;
use crate::paths::InstallMode;
use crate::proto::MachineInventory;
use std::path::PathBuf;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::RwLock;

fn test_proxy_context(metrics: Arc<MetricsStore>) -> ProxyContext {
    let paths = Paths::with_root(PathBuf::from("/tmp/kindling-proxy-unit"), InstallMode::User);
    let probe = MachineProbe {
        inventory: MachineInventory {
            hostname: "test-host".to_string(),
            os: "linux".to_string(),
            arch: "x86_64".to_string(),
            device: "RTX 3090".to_string(),
            backend: "cuda".to_string(),
            device_arch: "sm_86".to_string(),
            driver: "550.0".to_string(),
            shares_host_memory: false,
            device_memory_bytes: 24 * (1u64 << 30),
            host_memory_bytes: 64 * (1u64 << 30),
        },
        device_free_bytes: Some(22 * (1u64 << 30)),
        host_available_bytes: 50 * (1u64 << 30),
        supported: true,
    };
    let supervisor = Supervisor::new(
        paths.clone(),
        PathBuf::from("/bin/true"),
        "0.6.11".to_string(),
        true,
        probe.inventory.device_memory_bytes,
        false,
        Arc::clone(&metrics),
    );
    ProxyContext::new(
        paths,
        probe,
        "0.6.11".to_string(),
        supervisor,
        metrics,
        Arc::new(RwLock::new(None)),
        IdleTracker::new(),
    )
}

async fn drain_response(resp: Response<ProxyBody>) -> (StatusCode, Bytes) {
    let status = resp.status();
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    (status, body)
}

async fn send_forwarded(
    ctx: &ProxyContext,
    port: u16,
    instance_id: &str,
    path: &str,
    route_pattern: &'static str,
) -> StatusCode {
    let req = Request::builder()
        .method(Method::POST)
        .uri(path)
        .header(CONTENT_TYPE, "application/json")
        .body(full_body(Bytes::from_static(b"{}")))
        .unwrap();
    let (parts, body) = req.into_parts();
    let target = Target {
        authority: format!("127.0.0.1:{port}"),
        bearer: "internal-secret".to_string(),
        instance_id: Some(instance_id.to_string()),
        in_flight: None,
        meter: true,
    };
    let resp = forward_to_upstream(
        ctx.clone(),
        SelectedTarget {
            target,
            local_model: None,
            affinity_key: None,
            body: ForwardBody::Streaming(Some(body)),
        },
        &[],
        route_pattern.to_string(),
        None,
        parts,
    )
    .await;
    let (status, _) = drain_response(resp).await;
    status
}

fn upstream(id: &str, in_flight: usize) -> Upstream {
    Upstream {
        instance_id: id.to_string(),
        model_name: "m".to_string(),
        workload: "llm".to_string(),
        authority: format!("{id}:8080"),
        bearer: String::new(),
        model_card: None,
        in_flight: Arc::new(AtomicUsize::new(in_flight)),
        meter: true,
        sticky: false,
    }
}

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

struct StaticRoutes {
    endpoints: Vec<Upstream>,
    settings: watch::Sender<DesiredSettings>,
}

impl RouteTable for StaticRoutes {
    fn settings(&self) -> BoxFuture<'_, DesiredSettings> {
        Box::pin(async { self.settings.borrow().clone() })
    }
    fn subscribe_settings(&self) -> watch::Receiver<DesiredSettings> {
        self.settings.subscribe()
    }
    fn decoded_api_keys(&self) -> BoxFuture<'_, Vec<DecodedApiKey>> {
        Box::pin(async { vec![] })
    }
    fn endpoints(&self) -> BoxFuture<'_, Vec<Upstream>> {
        Box::pin(async { self.endpoints.clone() })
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

fn routed_ctx(endpoints: Vec<Upstream>, bind: &str) -> ProxyContext {
    let settings = DesiredSettings {
        bind: bind.to_string(),
        realtime: true,
        ..Default::default()
    };
    let routes = StaticRoutes {
        endpoints,
        settings: watch::channel(settings).0,
    };
    ProxyContext::with_route_table(
        Arc::new(routes),
        None,
        MetricsStore::new(),
        IdleTracker::new(),
    )
}

fn model_ep(id: &str, model: &str, workload: &str, card: Option<Value>, port: u16) -> Upstream {
    Upstream {
        instance_id: id.to_string(),
        model_name: model.to_string(),
        workload: workload.to_string(),
        authority: format!("127.0.0.1:{port}"),
        bearer: "internal".to_string(),
        model_card: card,
        in_flight: Arc::new(AtomicUsize::new(0)),
        meter: true,
        sticky: false,
    }
}

/// Echoes the GET line, or `<tag>:<bytes>` for uploads.
async fn echo_server(tag: &'static str) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((mut s, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                let (head_end, want) = loop {
                    let n = s.read(&mut chunk).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
                        continue;
                    };
                    let head = String::from_utf8_lossy(&buf[..pos]).to_ascii_lowercase();
                    let len = head
                        .lines()
                        .find_map(|l| l.strip_prefix("content-length:"))
                        .and_then(|v| v.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    break (pos + 4, len);
                };
                while buf.len() < head_end + want {
                    let n = s.read(&mut chunk).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                }
                let body = if buf.starts_with(b"GET ") {
                    format!(
                        "{tag} {}",
                        String::from_utf8_lossy(&buf[..head_end])
                            .lines()
                            .next()
                            .unwrap()
                    )
                } else {
                    format!("{tag}:{}", buf.len() - head_end)
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = s.write_all(resp.as_bytes()).await;
                let _ = s.shutdown().await;
            });
        }
    });
    port
}

const MP_BOUNDARY: &str = "kdl";

fn multipart_request(path: &str, model: Option<&str>, file_len: usize) -> Request<ProxyBody> {
    let mut body = Vec::new();
    if let Some(m) = model {
        body.extend_from_slice(
            format!(
                "--{MP_BOUNDARY}\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\n{m}\r\n"
            )
            .as_bytes(),
        );
    }
    body.extend_from_slice(
        format!(
            "--{MP_BOUNDARY}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.wav\"\r\n\r\n"
        )
        .as_bytes(),
    );
    body.extend(std::iter::repeat_n(7u8, file_len));
    body.extend_from_slice(format!("\r\n--{MP_BOUNDARY}--\r\n").as_bytes());
    Request::builder()
        .method(Method::POST)
        .uri(path)
        .header(
            CONTENT_TYPE,
            format!("multipart/form-data; boundary={MP_BOUNDARY}"),
        )
        .header(http::header::CONTENT_LENGTH, body.len())
        .body(full_body(Bytes::from(body)))
        .unwrap()
}

async fn call(ctx: &ProxyContext, req: Request<ProxyBody>) -> (StatusCode, String) {
    let settings = ctx.route.settings().await;
    let (status, body) =
        drain_response(handle_non_status_request(ctx.clone(), settings, req).await).await;
    (status, String::from_utf8_lossy(&body).into_owned())
}

fn realtime_card() -> Option<Value> {
    Some(json!({"realtime": true, "diarize": true}))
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

fn ws_request(uri: &str) -> Request<ProxyBody> {
    Request::builder()
        .method(Method::GET)
        .uri(uri)
        .header(UPGRADE, "websocket")
        .body(full_body(Bytes::new()))
        .unwrap()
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

#[tokio::test]
async fn metrics_exclude_errors() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req_head = String::from_utf8_lossy(&buf[..n]);
                let first_line = req_head.lines().next().unwrap_or("");
                if first_line.contains("/v1/chat/completions?mode=json") {
                    tokio::time::sleep(Duration::from_millis(60)).await;
                    let body = r#"{"id":"1","choices":[]}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                } else if first_line.contains("/v1/chat/completions?mode=sse") {
                    // Headers now, first chunk after 150ms, second 70ms later.
                    let headers = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
                    let _ = stream.write_all(headers.as_bytes()).await;
                    let _ = stream.flush().await;
                    tokio::time::sleep(Duration::from_millis(150)).await;
                    let c1 = "data: {\"tok\":1}\n\n";
                    let _ = stream
                        .write_all(format!("{:x}\r\n{}\r\n", c1.len(), c1).as_bytes())
                        .await;
                    let _ = stream.flush().await;
                    tokio::time::sleep(Duration::from_millis(70)).await;
                    let c2 = "data: [DONE]\n\n";
                    let _ = stream
                        .write_all(format!("{:x}\r\n{}\r\n0\r\n\r\n", c2.len(), c2).as_bytes())
                        .await;
                } else if first_line.contains("/v1/chat/completions?mode=err500") {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    let body = r#"{"error":"boom"}"#;
                    let resp = format!(
                        "HTTP/1.1 500 Internal Server Error\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                } else if first_line.contains("/v1/chat/completions?mode=err400") {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    let body = r#"{"error":"bad"}"#;
                    let resp = format!(
                        "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                } else if first_line.contains("/v1/embeddings") {
                    tokio::time::sleep(Duration::from_millis(60)).await;
                    let body = r#"{"data":[]}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                }
                let _ = stream.shutdown().await;
            });
        }
    });

    // 1. Plain JSON: `busy_ms` tracked, `ttfb_hist` left empty.
    let m_json = MetricsStore::new();
    let ctx_json = test_proxy_context(Arc::clone(&m_json));
    assert_eq!(
        send_forwarded(
            &ctx_json,
            port,
            "inst-json",
            "/v1/chat/completions?mode=json",
            "/v1/chat/completions"
        )
        .await,
        StatusCode::OK
    );
    let p_json = m_json.prepare_sync_buckets(now_epoch_ms()).await;
    assert_eq!(p_json.buckets.len(), 1);
    assert!(
        p_json.buckets[0].busy_ms >= 40,
        "non-streaming 2xx generation should track busy_ms, got {}",
        p_json.buckets[0].busy_ms
    );
    assert_eq!(
        p_json.buckets[0].routes[0].ttfb_hist.iter().sum::<u64>(),
        0,
        "non-streaming JSON must NOT populate ttfb_hist"
    );
    assert_eq!(
        p_json.buckets[0].routes[0]
            .duration_hist
            .iter()
            .sum::<u64>(),
        1
    );

    // 2. SSE: `ttfb_hist` filled, prefill excluded from `busy_ms`.
    let m_sse = MetricsStore::new();
    let ctx_sse = test_proxy_context(Arc::clone(&m_sse));
    assert_eq!(
        send_forwarded(
            &ctx_sse,
            port,
            "inst-sse",
            "/v1/chat/completions?mode=sse",
            "/v1/chat/completions"
        )
        .await,
        StatusCode::OK
    );
    let p_sse = m_sse.prepare_sync_buckets(now_epoch_ms()).await;
    assert_eq!(p_sse.buckets.len(), 1);
    let sse_busy = p_sse.buckets[0].busy_ms;
    assert!(
        (40..145).contains(&sse_busy),
        "streaming busy_ms should exclude ~150ms prefill and reflect ~70ms decode, got {sse_busy}ms"
    );
    assert_eq!(
        p_sse.buckets[0].routes[0].ttfb_hist.iter().sum::<u64>(),
        1,
        "streaming 2xx SSE must populate ttfb_hist"
    );
    // ~150ms TTFT lands in bucket 3 (250ms) or higher.
    assert_eq!(
        p_sse.buckets[0].routes[0].ttfb_hist[..3]
            .iter()
            .sum::<u64>(),
        0
    );

    // 3. Errors must not populate `ttfb_hist` or `busy_ms`.
    let m_err = MetricsStore::new();
    let ctx_err = test_proxy_context(Arc::clone(&m_err));
    assert_eq!(
        send_forwarded(
            &ctx_err,
            port,
            "inst-err",
            "/v1/chat/completions?mode=err500",
            "/v1/chat/completions"
        )
        .await,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    assert_eq!(
        send_forwarded(
            &ctx_err,
            port,
            "inst-err",
            "/v1/chat/completions?mode=err400",
            "/v1/chat/completions"
        )
        .await,
        StatusCode::BAD_REQUEST
    );
    let p_err = m_err.prepare_sync_buckets(now_epoch_ms()).await;
    assert_eq!(p_err.buckets.len(), 1);
    assert_eq!(p_err.buckets[0].busy_ms, 0);
    assert_eq!(p_err.buckets[0].routes[0].ttfb_hist.iter().sum::<u64>(), 0);
    assert_eq!(p_err.buckets[0].routes[0].r4xx, 1);
    assert_eq!(p_err.buckets[0].routes[0].r5xx, 1);
    assert_eq!(
        p_err.buckets[0].routes[0].duration_hist.iter().sum::<u64>(),
        2
    );

    // 4. Non-generation route (/v1/embeddings) must NOT populate ttfb_hist or busy_ms.
    let m_embed = MetricsStore::new();
    let ctx_embed = test_proxy_context(Arc::clone(&m_embed));
    assert_eq!(
        send_forwarded(
            &ctx_embed,
            port,
            "inst-embed",
            "/v1/embeddings",
            "/v1/embeddings"
        )
        .await,
        StatusCode::OK
    );
    let p_embed = m_embed.prepare_sync_buckets(now_epoch_ms()).await;
    assert_eq!(p_embed.buckets.len(), 1);
    assert_eq!(p_embed.buckets[0].busy_ms, 0);
    assert_eq!(
        p_embed.buckets[0].routes[0].ttfb_hist.iter().sum::<u64>(),
        0
    );
    assert_eq!(p_embed.buckets[0].routes[0].r2xx, 1);

    server.abort();
}

#[tokio::test]
async fn metrics_skip_preamble() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req_head = String::from_utf8_lossy(&buf[..n]);
                let first_line = req_head.lines().next().unwrap_or("");
                let headers = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
                let _ = stream.write_all(headers.as_bytes()).await;
                let _ = stream.flush().await;

                if first_line.contains("/v1/chat/completions") {
                    // Tessera emits an empty role chunk immediately before prefill completes.
                    let role = "data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"\"},\"finish_reason\":null}]}\n\n";
                    let _ = stream
                        .write_all(format!("{:x}\r\n{}\r\n", role.len(), role).as_bytes())
                        .await;
                    let _ = stream.flush().await;
                    tokio::time::sleep(Duration::from_millis(160)).await;
                    let tok = "data: {\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"hi\"},\"finish_reason\":null}]}\n\n";
                    let _ = stream
                        .write_all(format!("{:x}\r\n{}\r\n", tok.len(), tok).as_bytes())
                        .await;
                    let _ = stream.flush().await;
                    tokio::time::sleep(Duration::from_millis(70)).await;
                    let done = "data: [DONE]\n\n";
                    let _ = stream
                        .write_all(format!("{:x}\r\n{}\r\n0\r\n\r\n", done.len(), done).as_bytes())
                        .await;
                } else if first_line.contains("/v1/messages") {
                    // Tessera emits message_start immediately before prefill completes.
                    let start = "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\"}}\n\n";
                    let _ = stream
                        .write_all(format!("{:x}\r\n{}\r\n", start.len(), start).as_bytes())
                        .await;
                    let _ = stream.flush().await;
                    tokio::time::sleep(Duration::from_millis(160)).await;
                    let delta = "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n";
                    let _ = stream
                        .write_all(format!("{:x}\r\n{}\r\n", delta.len(), delta).as_bytes())
                        .await;
                    let _ = stream.flush().await;
                    tokio::time::sleep(Duration::from_millis(70)).await;
                    let stop = "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n";
                    let _ = stream
                        .write_all(format!("{:x}\r\n{}\r\n0\r\n\r\n", stop.len(), stop).as_bytes())
                        .await;
                }
                let _ = stream.shutdown().await;
            });
        }
    });

    for (inst, path) in [
        ("inst-chat-prefill", "/v1/chat/completions"),
        ("inst-msg-prefill", "/v1/messages"),
    ] {
        let m = MetricsStore::new();
        let ctx = test_proxy_context(Arc::clone(&m));
        assert_eq!(
            send_forwarded(&ctx, port, inst, path, path).await,
            StatusCode::OK
        );
        let p = m.prepare_sync_buckets(now_epoch_ms()).await;
        let busy = p.buckets[0].busy_ms;
        assert!(
            (40..150).contains(&busy),
            "{path}: busy_ms must exclude 160ms prefill after empty header frame, got {busy}ms"
        );
        // TTFT ~160ms must NOT land in <=100ms bins (0..3).
        assert_eq!(
            p.buckets[0].routes[0].ttfb_hist[..3].iter().sum::<u64>(),
            0,
            "{path}: ttfb_hist must measure first token (~160ms), not header frame (~1ms)"
        );
        assert_eq!(p.buckets[0].routes[0].ttfb_hist.iter().sum::<u64>(), 1);
    }

    server.abort();
}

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
