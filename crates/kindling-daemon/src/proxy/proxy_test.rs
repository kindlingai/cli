use super::*;
use kindling_testkit_proxy::full_body;
use serde_json::json;
use std::sync::atomic::Ordering::SeqCst;
fn ep(id: &str, model: &str, load: usize) -> Upstream {
    Upstream {
        instance_id: id.into(),
        model_name: model.into(),
        workload: "llm".into(),
        authority: format!("{id}:8080"),
        bearer: String::new(),
        model_card: None,
        in_flight: Arc::new(AtomicUsize::new(load)),
        meter: true,
        sticky: false,
    }
}
#[test]
fn advertised_route_matching() {
    let invalid = ["/health", "/v1/models", "/v1/realtime", "/bad/../path"];
    let mut u = ep("inst-rerank", "bge-reranker", 0);
    u.workload = "rerank".into();
    u.authority = "127.0.0.1:9999".into();
    u.bearer = "tok".into();
    let mut routes = vec!["/v1/rerank"];
    routes.extend(invalid);
    u.model_card = Some(json!({"routes":routes}));
    for path in ["/v1/rerank", "/v1/rerank/batch"] {
        assert_eq!(advertised_route(&u, path).as_deref(), Some("/v1/rerank"));
    }
    for path in invalid.into_iter().chain(["/v1/reranker"]) {
        assert_eq!(advertised_route(&u, path), None);
    }
}

#[test]
fn cooldown_fails_open() {
    let h = UpstreamHealth::default();
    let policy = RetryPolicy {
        unhealthy_threshold: 2,
        cooldown: Duration::from_secs(30),
        ..Default::default()
    };
    let start = Instant::now();
    let pair = [ep("r0", "m", 0), ep("r1", "m", 5)];
    let pick = |t| {
        pick_upstream_with_health(&pair, "m", &h, &[], None, t)
            .unwrap()
            .instance_id
            .as_str()
    };
    for (healthy, id) in [(true, "r0"), (false, "r1")] {
        h.record_failure("r0", &policy, start);
        assert_eq!(h.is_healthy("r0", start), healthy);
        assert_eq!(pick(start), id);
    }
    let later = start + Duration::from_secs(5);
    for _ in 0..2 {
        h.record_failure("r1", &policy, later);
    }
    assert_eq!(pick(later), "r0");
    assert!(h.is_healthy("r0", start + Duration::from_secs(31)));
    h.record_success("r1");
    assert!(h.is_healthy("r1", later));
}

fn sticky(id: &str) -> Upstream {
    Upstream {
        sticky: true,
        ..ep(id, "m", 0)
    }
}
#[test]
fn sticky_rendezvous_pins() {
    let h = UpstreamHealth::default();
    let now = Instant::now();
    let replicas = ["rep-0", "rep-1", "rep-2"].map(sticky);
    let reversed = ["rep-2", "rep-1", "rep-0"].map(sticky);
    let pick = |eps: &[Upstream], key: &str| {
        pick_upstream_with_health(eps, "m", &h, &[], Some(key), now)
            .unwrap()
            .instance_id
            .clone()
    };
    let key = "hdr:sess-42";
    let pinned = || pick(&replicas, key);
    let primary = pinned();
    for _ in 0..25 {
        assert_eq!(pinned(), primary);
        assert_eq!(pick(&reversed, key), primary);
    }
    let seen: std::collections::HashSet<_> = (0..40)
        .map(|i| pick(&replicas, &format!("hdr:session-{i}")))
        .collect();
    assert_eq!(seen.len(), 3);
    let warm = replicas.iter().find(|u| u.instance_id == primary).unwrap();
    warm.in_flight.store(STICKY_OVERLOAD_SKEW, SeqCst);
    assert_eq!(pinned(), primary);
    warm.in_flight.store(STICKY_OVERLOAD_SKEW + 1, SeqCst);
    let spilled = pinned();
    assert_ne!(spilled, primary);
    for _ in 0..10 {
        assert_eq!(pinned(), spilled);
    }
    warm.in_flight.store(0, SeqCst);
    let policy = RetryPolicy {
        unhealthy_threshold: 1,
        cooldown: Duration::from_secs(60),
        ..Default::default()
    };
    h.record_failure(&primary, &policy, now);
    assert_eq!(pinned(), spilled);
}

async fn selected(
    eps: &[Upstream],
    h: &UpstreamHealth,
    path: &str,
    req: Request<ProxyBody>,
) -> String {
    let (parts, body) = req.into_parts();
    let limit = DEFAULT_MAX_MULTIPART_BODY_BYTES;
    let target = select_target(&parts, body, path, eps, &[], None, h, limit)
        .await
        .ok()
        .unwrap();
    target.target.instance_id.unwrap()
}

#[tokio::test]
async fn sticky_keeps_replica() {
    let eps = ["r0", "r1", "r2"].map(sticky);
    let h = UpstreamHealth::default();
    for (path, [a, b]) in chat_pairs() {
        let pick = |req| selected(&eps, &h, path, req);
        assert_eq!(pick(a).await, pick(b).await);
    }
}

#[tokio::test]
async fn prefers_least_busy() {
    let eps = [ep("busy", "m", 3), ep("idle", "m", 1)];
    let h = UpstreamHealth::default();
    for _ in 0..20 {
        let body = full_body(Bytes::from_static(br#"{"model":"m"}"#));
        let req = Request::builder().method(Method::POST).body(body).unwrap();
        assert_eq!(
            selected(&eps, &h, "/v1/chat/completions", req).await,
            "idle"
        );
    }
}

#[test]
fn resolves_replica_names() {
    let h = UpstreamHealth::default();
    let now = Instant::now();
    let pair = [ep("busy", "a", 3), ep("idle", "a", 0)];
    let names = [ep("x", "a", 0), ep("y", "b", 0)];
    let a = Some("a");
    let b = Some("b");
    for (eps, model, id) in [
        (&pair[..], None, Some("idle")),
        (&pair, a, Some("idle")),
        (&pair, b, None),
        (&names, None, None),
        (&names, b, Some("y")),
        (&[], None, None),
    ] {
        let chosen = resolve_local(eps, model, &h, None, now);
        assert_eq!(chosen.map(|u| u.instance_id.as_str()), id);
    }
}

#[test]
fn sse_content_type_detection() {
    let mut h = HeaderMap::new();
    assert!(!is_sse_content_type(&h));
    for (mime, want) in [
        ("application/json", false),
        ("text/event-stream", true),
        ("Text/Event-Stream; charset=utf-8", true),
    ] {
        h.insert(CONTENT_TYPE, HeaderValue::from_static(mime));
        assert_eq!(is_sse_content_type(&h), want);
    }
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
