pub mod metrics;

use bytes::Bytes;
use futures_util::future::BoxFuture;
use http::{
    Method, Request, StatusCode,
    header::{CONTENT_TYPE, UPGRADE},
};
use http_body_util::{BodyExt, Full};
use kindling_core::{
    metrics::MetricsStore,
    proto::{DesiredSettings, HealthInstance, RouterSpec},
};
use kindling_daemon::proxy::*;
use kindling_runtime::supervisor::DecodedApiKey;
use serde_json::{Value, json};
use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::watch,
};

fn full_body(bytes: Bytes) -> ProxyBody {
    Full::new(bytes).map_err(|never| match never {}).boxed()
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

pub fn upload(path: &str, model: Option<&str>, file_len: usize) -> Request<ProxyBody> {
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

fn realtime_card() -> Option<Value> {
    Some(json!({"realtime": true, "diarize": true}))
}

pub fn ws(uri: &str) -> Request<ProxyBody> {
    Request::builder()
        .method(Method::GET)
        .uri(uri)
        .header(UPGRADE, "websocket")
        .body(full_body(Bytes::new()))
        .unwrap()
}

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

pub async fn metrics_server() -> (u16, tokio::task::JoinHandle<()>) {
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

    (port, server)
}
pub async fn preamble_server() -> (u16, tokio::task::JoinHandle<()>) {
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
                    // Empty role before prefill.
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

    (port, server)
}

pub async fn call(ctx: &ProxyContext, req: Request<ProxyBody>) -> (StatusCode, String) {
    let resp = handle_request(ctx.clone(), "127.0.0.1:12345".parse().unwrap(), req).await;
    let status = resp.status();
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8_lossy(&body).into_owned())
}

pub fn request(method: Method, uri: &str, body: &'static str) -> Request<ProxyBody> {
    let mut builder = Request::builder().method(method).uri(uri);
    if !body.is_empty() {
        builder = builder.header(CONTENT_TYPE, "application/json");
    }
    builder
        .body(full_body(Bytes::from_static(body.as_bytes())))
        .unwrap()
}
pub fn get(uri: &str) -> Request<ProxyBody> {
    request(Method::GET, uri, "")
}

pub fn audio_upload() -> (usize, Request<ProxyBody>) {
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

    (mp.len(), make_req())
}
pub async fn speech_pair() -> ProxyContext {
    let (addr, _, _) = spawn_status_server("200 OK", r#"{"text":"ok"}"#).await;
    let eps = ["a", "b"].map(|n| {
        let mut ep = model_ep(
            &format!("asr-{n}"),
            &format!("whisper-{n}"),
            "transcribe",
            None,
            addr.port(),
        );
        ep.bearer = "secret".into();
        ep
    });
    default_ctx(eps.into())
}
fn default_ctx(endpoints: Vec<Upstream>) -> ProxyContext {
    let routes = StaticRoutes {
        endpoints,
        settings: watch::channel(DesiredSettings::default()).0,
    };
    ProxyContext::with_route_table(
        Arc::new(routes),
        None,
        MetricsStore::new(),
        IdleTracker::new(),
    )
}
fn reranker(port: u16, routes: Value) -> Upstream {
    let mut ep = model_ep(
        "inst-rerank",
        "bge-reranker",
        "rerank",
        Some(json!({"routes":routes})),
        port,
    );
    ep.bearer = "secret".into();
    ep
}
pub async fn rerank_ctx() -> ProxyContext {
    let (addr, _, _) = spawn_status_server("200 OK", r#"{"scores":[0.95]}"#).await;
    default_ctx(vec![reranker(addr.port(), json!(["/v1/rerank"]))])
}
pub struct Failover {
    pub retry: ProxyContext,
    pub disabled: ProxyContext,
    pub bad_input: ProxyContext,
    bad: Arc<AtomicUsize>,
    ok: Arc<AtomicUsize>,
    invalid: Arc<AtomicUsize>,
}
impl Failover {
    pub fn hits(&self) -> (usize, usize, usize) {
        (
            self.bad.load(Ordering::SeqCst),
            self.ok.load(Ordering::SeqCst),
            self.invalid.load(Ordering::SeqCst),
        )
    }
    pub async fn start() -> Self {
        // Reserve a closed port to simulate a dead replica.
        let dead_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead_addr = dead_listener.local_addr().unwrap();
        drop(dead_listener);

        let (bad503_addr, bad503_hits, _) =
            spawn_status_server("503 Service Unavailable", r#"{"error":"overloaded"}"#).await;
        let (ok_addr, ok_hits, _) =
            spawn_status_server("200 OK", r#"{"choices":[{"message":{"content":"hi"}}]}"#).await;
        let (err400_addr, err400_hits, _) =
            spawn_status_server("400 Bad Request", r#"{"error":"bad prompt"}"#).await;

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

        let retry = default_ctx(vec![
            make_ep("dead", dead_addr, 0),
            make_ep("bad503", bad503_addr, 1),
            make_ep("ok", ok_addr, 2),
        ])
        .with_retry_policy(RetryPolicy {
            max_retries: 2,
            retry_5xx: true,
            unhealthy_threshold: 1,
            cooldown: Duration::from_secs(60),
            connect_timeout: Duration::from_secs(2),
        });

        let disabled = default_ctx(vec![
            make_ep("dead", dead_addr, 0),
            make_ep("ok", ok_addr, 5),
        ])
        .with_retry_policy(RetryPolicy {
            max_retries: 0,
            ..Default::default()
        });
        let bad_input = default_ctx(vec![
            make_ep("err400", err400_addr, 0),
            make_ep("ok", ok_addr, 5),
        ]);
        Self {
            retry,
            disabled,
            bad_input,
            bad: bad503_hits,
            ok: ok_hits,
            invalid: err400_hits,
        }
    }
}
pub fn chat() -> Request<ProxyBody> {
    request(
        Method::POST,
        "/v1/chat/completions",
        r#"{"model":"qwen","messages":[{"role":"user","content":"hi"}]}"#,
    )
}

pub const LOCAL: &str = "127.0.0.1";
pub const LAN: &str = "0.0.0.0";
pub const CONV: &str = "/v1/realtime?intent=conversation";
pub const VOICES: &str = "/v1/audio/voices";
pub const TRANSCRIBE: &str = "/v1/audio/transcriptions";
pub const REALTIME: &str = "nemotron-realtime";
pub const DIARIZE: &str = "/v1/diarize";

pub async fn fleet(tags: &[&str], bind: &str) -> ProxyContext {
    const TRANSCRIPTION: &str = "transcribe";
    let mut endpoints = vec![];
    let mut servers = std::collections::HashMap::new();
    for &tag in tags {
        let (id, model, workload, card, server) = match tag {
            "rt" => ("i-rt", REALTIME, TRANSCRIPTION, realtime_card(), "rt"),
            "nd" => (
                "i-nd",
                "rt-nodiarize",
                TRANSCRIPTION,
                Some(json!({"realtime":true})),
                "rt",
            ),
            "asr" => ("i-asr", "asr", TRANSCRIPTION, None, "asr"),
            "nemo" => ("i-asr", "nemo", TRANSCRIPTION, realtime_card(), "asr"),
            "dz" => ("i-dz", "diar", "diarize", None, "dz"),
            "tts" => ("i-tts", "tts", "speech", None, "tts"),
            "chat" => (
                "i-chat",
                "quiet",
                "live",
                Some(json!({"realtime":true})),
                "chat",
            ),
            "live" | "speech" | "old" | "disabled" => {
                let card = match tag {
                    "live" => json!({"realtime":true,"conversation":true,"speech":true}),
                    "speech" => json!({"realtime":true,"speech":true}),
                    "old" => json!({"realtime":true}),
                    _ => json!({"realtime":true,"conversation":false}),
                };
                ("i-live", "voice", "live", Some(card), "live")
            }
            "nv" => ("i-nv", "novel-model", "novel", None, "nv"),
            _ => panic!("unknown fixture {tag}"),
        };
        let port = match servers.get(server) {
            Some(&p) => p,
            None => {
                let p = echo_server(server).await;
                servers.insert(server, p);
                p
            }
        };
        endpoints.push(model_ep(id, model, workload, card, port));
    }
    routed_ctx(endpoints, bind)
}
pub async fn prefix(ctx: &ProxyContext, req: Request<ProxyBody>, tag: &str) {
    let (st, body) = call(ctx, req).await;
    assert_eq!((st, &body[..tag.len()]), (StatusCode::OK, tag));
}
pub async fn missing(ctx: &ProxyContext, req: Request<ProxyBody>, models: Value) {
    let (st, body) = call(ctx, req).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap()["models"],
        models
    );
}
pub async fn status(ctx: &ProxyContext, req: Request<ProxyBody>, want: u16) {
    let uri = req.uri().clone();
    assert_eq!(call(ctx, req).await.0, want, "{uri}");
}
pub async fn echoed(ctx: &ProxyContext, req: Request<ProxyBody>, tag: &str) {
    let expected = format!("{tag} GET {} HTTP/1.1", req.uri());
    assert_eq!(call(ctx, req).await, (StatusCode::OK, expected));
}
pub fn chat_pairs() -> Vec<(&'static str, [Request<ProxyBody>; 2])> {
    vec![
        (
            "/v1/chat/completions",
            None,
            json!({
                "model": "m",
                "messages": [
                    {"role": "system", "content": "You are a concise assistant."},
                    {"role": "user", "content": "Summarize RFC 9110."}
                ]
            }),
            json!({
                "model": "m",
                "messages": [
                    {"role": "system", "content": "You are a concise assistant."},
                    {"role": "user", "content": "Summarize RFC 9110."},
                    {"role": "assistant", "content": "RFC 9110 defines HTTP semantics."},
                    {"role": "user", "content": "And the caching headers?"}
                ]
            }),
        ),
        (
            "/v1/messages",
            None,
            json!({
                "model": "m",
                "system": "Be brief.",
                "messages": [{"role": "user", "content": "Explain KV cache."}]
            }),
            json!({
                "model": "m",
                "system": "Be brief.",
                "messages": [
                    {"role": "user", "content": "Explain KV cache."},
                    {"role": "assistant", "content": "KV cache stores past keys and values."},
                    {"role": "user", "content": "How does prefix caching work?"}
                ]
            }),
        ),
        (
            "/v1/responses",
            None,
            json!({"model": "m", "prompt_cache_key": "agent-thread-9", "input": "turn 1"}),
            json!({"model": "m", "prompt_cache_key": "agent-thread-9", "input": "completely different turn 2"}),
        ),
        (
            "/v1/chat/completions",
            Some("sess-abc"),
            json!({"model": "m", "messages": [{"role": "user", "content": "first"}]}),
            json!({"model": "m", "messages": [{"role": "user", "content": "unrelated"}]}),
        ),
    ]
.into_iter().map(|(path,session,a,b)|{
 let pair=[a,b].map(|body|{
 let mut req=Request::post(path).header(CONTENT_TYPE,"application/json");
 if let Some(id)=session {req=req.header("x-session-id",id);}
 req.body(full_body(body.to_string().into())).unwrap()
 });
 (path,pair)
 }).collect()
}
pub const CHAT: &str = "/v1/chat/completions";
pub const EMBED: &str = "/v1/embeddings";
pub async fn metered(
    port: u16,
    id: &str,
    path: &str,
    cases: &[(&str, u16)],
) -> kindling_core::proto::UsageBucket {
    let mut ep = model_ep(
        id,
        "m",
        if path == EMBED { "embed" } else { "llm" },
        None,
        port,
    );
    ep.bearer = "internal-secret".into();
    let ctx = default_ctx(vec![ep]);
    for (suffix, want) in cases {
        status(
            &ctx,
            request(Method::POST, &format!("{path}{suffix}"), "{}"),
            *want,
        )
        .await;
    }
    let snapshot = ctx
        .metrics
        .prepare_sync_buckets(kindling_core::metrics::now_epoch_ms())
        .await;
    assert_eq!(snapshot.buckets.len(), 1);
    snapshot.buckets.into_iter().next().unwrap()
}
pub fn check_stream(b: &kindling_core::proto::UsageBucket, upper: u64) {
    assert!((40..upper).contains(&b.busy_ms), "busy_ms={}", b.busy_ms);
    let hist = &b.routes[0].ttfb_hist;
    assert_eq!(hist[..3].iter().sum::<u64>(), 0);
    assert_eq!(hist.iter().sum::<u64>(), 1);
}
