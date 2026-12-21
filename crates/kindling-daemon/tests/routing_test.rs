use http::Method;
use kindling_core::{metrics::now_epoch_ms, surface::WorkloadRoutes};
use kindling_daemon::proxy::DEFAULT_MAX_MULTIPART_BODY_BYTES as LIMIT;
use kindling_testkit_proxy::*;
use serde_json::json;
use std::sync::Arc;

#[tokio::test]
async fn metrics_exclude_errors() {
    let (port, server) = metrics_server().await;
    let b = metered(port, "inst-json", CHAT, &[("?mode=json", 200)]).await;
    assert!(b.busy_ms >= 40);
    assert_eq!(b.routes[0].ttfb_hist.iter().sum::<u64>(), 0);
    assert_eq!(b.routes[0].duration_hist.iter().sum::<u64>(), 1);
    check_stream(
        &metered(port, "inst-sse", CHAT, &[("?mode=sse", 200)]).await,
        145,
    );
    let errors = [("?mode=err500", 500), ("?mode=err400", 400)];
    let b = metered(port, "inst-err", CHAT, &errors).await;
    let r = &b.routes[0];
    assert_eq!(b.busy_ms, 0);
    assert_eq!(r.ttfb_hist.iter().sum::<u64>(), 0);
    assert_eq!(
        (r.r4xx, r.r5xx, r.duration_hist.iter().sum::<u64>()),
        (1, 1, 2)
    );
    let b = metered(port, "inst-embed", EMBED, &[("", 200)]).await;
    assert_eq!(b.busy_ms, 0);
    assert_eq!(b.routes[0].ttfb_hist.iter().sum::<u64>(), 0);
    assert_eq!(b.routes[0].r2xx, 1);
    server.abort();
}

#[tokio::test]
async fn metrics_skip_preamble() {
    let (port, server) = preamble_server().await;
    for (id, path) in [
        ("inst-chat-prefill", CHAT),
        ("inst-msg-prefill", "/v1/messages"),
    ] {
        check_stream(&metered(port, id, path, &[("", 200)]).await, 150);
    }
    server.abort();
}

#[tokio::test]
async fn routes_advertised_workload() {
    let ctx = rerank_ctx().await;
    status(&ctx, request(Method::POST, "/v1/does-not-exist", "{}"), 404).await;
    let req = request(Method::POST, "/v1/rerank", r#"{"model":"bge-reranker"}"#);
    status(&ctx, req, 200).await;
    let prepared = ctx.metrics.prepare_sync_buckets(now_epoch_ms()).await;
    assert_eq!(prepared.buckets[0].routes[0].route, "/v1/rerank");
}

#[tokio::test]
async fn fails_over_replica() {
    let f = Failover::start().await;
    for n in 1..=2 {
        status(&f.retry, chat(), 200).await;
        assert_eq!(f.hits(), (1, n, 0));
    }
    status(&f.disabled, chat(), 502).await;
    status(&f.bad_input, chat(), 400).await;
    assert_eq!(f.hits(), (1, 2, 1));
}

#[tokio::test]
async fn enforces_multipart_limit() {
    let base = speech_pair().await;
    for ctx in [base.clone(), base.clone().with_multipart_limit(0)] {
        assert_eq!(ctx.max_multipart_body_bytes, LIMIT);
    }
    for (limit, code) in [(256, 413), (audio_upload().0 + 64, 200)] {
        status(
            &base.clone().with_multipart_limit(limit),
            audio_upload().1,
            code,
        )
        .await;
    }
}

#[tokio::test]
async fn diarize_model_routing() {
    let ctx = fleet(&["rt", "nd", "asr", "dz"], LOCAL).await;
    let n = 300_000;
    let (st, body) = call(&ctx, upload(DIARIZE, Some(REALTIME), n)).await;
    assert_eq!(st, 200);
    let (tag, len) = body.split_once(':').unwrap();
    assert_eq!(tag, "rt");
    assert!(len.parse::<usize>().unwrap() > n);
    prefix(&ctx, upload(DIARIZE, Some("diar"), 10), "dz").await;
    let models = json!([REALTIME, "diar"]);
    for model in [Some("asr"), Some("rt-nodiarize"), None] {
        missing(&ctx, upload(DIARIZE, model, 10), models.clone()).await;
    }
}

#[tokio::test]
async fn prefers_file_models() {
    let ctx = fleet(&["rt", "asr"], LOCAL).await;
    let file = |model| upload(TRANSCRIBE, model, 10);
    for (model, tag) in [(None, "asr"), (Some("asr"), "asr"), (Some(REALTIME), "rt")] {
        prefix(&ctx, file(model), tag).await;
    }
    prefix(&fleet(&["rt"], LOCAL).await, file(None), "rt").await;
}

#[tokio::test]
async fn diarize_requires_key() {
    status(&fleet(&["rt"], LAN).await, upload(DIARIZE, None, 10), 401).await;
}

#[tokio::test]
async fn realtime_forwards_query() {
    let ctx = fleet(&["rt", "asr"], LOCAL).await;
    missing(&ctx, ws("/v1/realtime?model=asr"), json!([REALTIME])).await;
    let path = "/v1/realtime?model=nemotron-realtime&intent=transcription";
    echoed(&ctx, ws(path), "rt").await;
}

#[tokio::test]
async fn routes_new_workloads() {
    let ctx = fleet(&["nv"], LOCAL).await;
    let path = "/v1/novel/run";
    status(&ctx, get(path), 404).await;
    let engine = WorkloadRoutes::from_cli_json(
        br#"{"schema":1,"routes":[
 {"method":"POST","path":"/v1/novel","workload":"novel","generation":false},
 {"method":null,"path":"/v1/novel/","workload":"novel","generation":false}
 ]}"#,
    )
    .unwrap();
    echoed(&ctx.with_workload_routes(Arc::new(engine)), get(path), "nv").await;
}

#[tokio::test]
async fn conversation_needs_instance() {
    let ctx = fleet(&["nemo", "live"], LOCAL).await;
    echoed(&ctx, ws(CONV), "live").await;
    let wrong = ws(&format!("{CONV}&model=nemo"));
    missing(&ctx, wrong, json!(["voice"])).await;
    let path = "/v1/realtime?intent=transcription";
    prefix(&ctx, ws(path), "asr").await;
    prefix(&ctx, ws(&format!("{path}&model=voice")), "live").await;
    missing(&ctx, ws("/v1/realtime"), json!(["nemo", "voice"])).await;
    for (tag, code) in [("nemo", 503), ("old", 200), ("disabled", 503)] {
        status(&fleet(&[tag], LOCAL).await, ws(CONV), code).await;
    }
}

#[tokio::test]
async fn live_serves_capability() {
    let ctx = fleet(&["tts", "live", "chat"], LOCAL).await;
    let voices = |name| format!("{VOICES}?model={name}");
    for (model, tag) in [("tts", "tts"), ("voice", "live")] {
        echoed(&ctx, get(&voices(model)), tag).await;
    }
    missing(&ctx, get(&voices("quiet")), json!(["tts", "voice"])).await;
    status(&ctx, get(VOICES), 404).await;
    prefix(
        &ctx,
        request(Method::POST, CHAT, r#"{"model":"quiet"}"#),
        "chat",
    )
    .await;
    let mp = "--b\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nvoice\r\n--b--\r\n";
    let mut asr = request(Method::POST, "/v1/audio/transcriptions", mp);
    asr.headers_mut().insert(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static("multipart/form-data; boundary=b"),
    );
    prefix(&ctx, asr, "live").await;
    status(&ctx, request(Method::POST, VOICES, "{}"), 404).await;
    prefix(&ctx, request(Method::POST, &voices("voice"), "{}"), "live").await;
    let live = fleet(&["speech"], LOCAL).await;
    let uri = "/v1/audio/voices/ana";
    for method in [Method::POST, Method::DELETE] {
        status(&live, request(method.clone(), uri, "{}"), 404).await;
        let named = format!("{uri}?model=voice");
        status(&live, request(method, &named, "{}"), 200).await;
    }
    let tts = fleet(&["tts"], LOCAL).await;
    prefix(&tts, request(Method::DELETE, uri, "{}"), "tts").await;
    prefix(&live, get(VOICES), "live").await;
}

#[tokio::test]
async fn voices_never_fallback() {
    let tts = fleet(&["tts"], LOCAL).await;
    let live = fleet(&["live"], LOCAL).await;
    for ctx in [&tts, &live] {
        for method in [Method::GET, Method::POST, Method::DELETE] {
            for path in [VOICES, "/v1/audio/voices/ana"] {
                let uri = format!("{path}?model=nope");
                status(ctx, request(method.clone(), &uri, ""), 404).await;
            }
        }
    }
    for uri in ["/v1/audio/voices?model=tts", VOICES] {
        prefix(&tts, request(Method::POST, uri, ""), "tts").await;
    }
    prefix(&live, get(VOICES), "live").await;
    for uri in [
        format!("{CONV}&model=nope"),
        "/v1/realtime?model=nope".into(),
    ] {
        status(&live, ws(&uri), 404).await;
    }
    status(&live, ws(CONV), 200).await;
}

#[tokio::test]
async fn voices_require_key() {
    let ctx = fleet(&["live"], LAN).await;
    status(&ctx, ws(CONV), 401).await;
    status(&ctx, get(VOICES), 401).await;
}

use http::{Request, StatusCode};
use kindling_daemon::proxy::{ProxyBody, ProxyContext};
use serde_json::Value;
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
