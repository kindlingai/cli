use crate::DAEMON_VERSION;
use crate::donate::DonateManager;
use crate::link::ActiveLink;
use crate::machine::MachineProbe;
use crate::metrics::{MetricsStore, now_epoch_ms};
use crate::paths::{Paths, write_atomic};
use crate::proto::{DesiredSettings, HealthResponse, LocalStatus, RouterRoute};
use crate::supervisor::{DecodedApiKey, RunningEndpoint, Supervisor};
use bytes::Bytes;
use futures_util::stream;
use http::header::{
    ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_METHODS, ACCESS_CONTROL_ALLOW_ORIGIN,
    ACCESS_CONTROL_MAX_AGE, AUTHORIZATION, CONNECTION, CONTENT_TYPE, HOST, HeaderMap, HeaderName,
    HeaderValue, ORIGIN, SEC_WEBSOCKET_ACCEPT, SEC_WEBSOCKET_PROTOCOL, UPGRADE, VARY,
};
use http::{Method, Request, Response, StatusCode, Uri};
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::{Body, Frame, Incoming};
use hyper::service::service_fn;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::convert::Infallible;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use subtle::ConstantTimeEq;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

const MAX_JSON_BODY_BYTES: usize = 64 * 1024 * 1024;
const MAX_MULTIPART_BODY_BYTES: usize = 100 * 1024 * 1024;
const REMOTE_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const HEADER_FORWARDED: &str = "x-kindling-forwarded";
const WS_API_KEY_PREFIX: &str = "openai-insecure-api-key.";

pub type ProxyBody = BoxBody<Bytes, hyper::Error>;

/// Returns the allowed portal origin (`https://app.kindlingai.dev` in release builds;
/// the origin of `KINDLING_PORTAL_URL` in debug builds).
pub fn portal_origin() -> String {
    let url = crate::portal_url();
    if let Ok(uri) = url.parse::<Uri>()
        && let (Some(scheme), Some(authority)) = (uri.scheme_str(), uri.authority())
    {
        return format!("{scheme}://{authority}");
    }
    crate::DEFAULT_PORTAL_URL.to_string()
}

/// Returns true when `bind` parses as a loopback IP address (`127.0.0.1`, `::1`, etc.).
pub fn is_loopback_bind(bind: &str) -> bool {
    bind.trim()
        .parse::<IpAddr>()
        .is_ok_and(|ip| ip.is_loopback())
}

/// Extracts a client API key from `Authorization: Bearer <token>` (case-insensitive scheme),
/// `x-api-key`, or a `Sec-WebSocket-Protocol` entry `openai-insecure-api-key.<token>`.
pub fn extract_api_key(headers: &HeaderMap) -> Option<&str> {
    if let Some(auth) = headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok())
        && let Some((scheme, rest)) = auth.trim().split_once(char::is_whitespace)
        && scheme.eq_ignore_ascii_case("bearer")
    {
        let token = rest.trim();
        if !token.is_empty() {
            return Some(token);
        }
    }
    if let Some(raw) = headers.get("x-api-key").and_then(|v| v.to_str().ok()) {
        let token = raw.trim();
        if !token.is_empty() {
            return Some(token);
        }
    }
    for val in headers.get_all(SEC_WEBSOCKET_PROTOCOL) {
        if let Ok(raw) = val.to_str() {
            for entry in raw.split(',') {
                if let Some(token) = entry.trim().strip_prefix(WS_API_KEY_PREFIX)
                    && !token.is_empty()
                {
                    return Some(token);
                }
            }
        }
    }
    None
}

/// Verifies the client API key against all active decoded keys using constant-time comparison
/// without short-circuiting, returning the matching `key_id` on success.
pub fn authenticate_key(headers: &HeaderMap, keys: &[DecodedApiKey]) -> Option<String> {
    let token = extract_api_key(headers)?;
    let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
    let mut matched: Option<&str> = None;
    for key in keys {
        if bool::from(digest.ct_eq(&key.sha256)) {
            matched = Some(key.id.as_str());
        }
    }
    matched.map(str::to_string)
}

/// Tracks active proxy inference requests and the last time any request was in flight.
pub struct IdleTracker {
    in_flight: AtomicUsize,
    last_active_at: Mutex<Instant>,
}

impl IdleTracker {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            in_flight: AtomicUsize::new(0),
            last_active_at: Mutex::new(Instant::now()),
        })
    }

    pub fn begin(self: &Arc<Self>) -> InFlightGuard {
        self.in_flight.fetch_add(1, Ordering::SeqCst);
        if let Ok(mut guard) = self.last_active_at.lock() {
            *guard = Instant::now();
        }
        InFlightGuard {
            tracker: Arc::clone(self),
        }
    }

    pub fn in_flight(&self) -> usize {
        self.in_flight.load(Ordering::SeqCst)
    }

    pub fn idle_duration(&self) -> Duration {
        if self.in_flight.load(Ordering::SeqCst) > 0 {
            return Duration::ZERO;
        }
        let last = self
            .last_active_at
            .lock()
            .map(|g| *g)
            .unwrap_or_else(|e| *e.into_inner());
        if self.in_flight.load(Ordering::SeqCst) > 0 {
            return Duration::ZERO;
        }
        last.elapsed()
    }

    pub fn is_idle_for(&self, window: Duration) -> bool {
        self.idle_duration() >= window
    }
}

pub struct InFlightGuard {
    tracker: Arc<IdleTracker>,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.tracker.last_active_at.lock() {
            *guard = Instant::now();
        }
        self.tracker.in_flight.fetch_sub(1, Ordering::SeqCst);
    }
}

#[derive(Clone)]
pub struct ProxyContext {
    pub paths: Paths,
    pub probe: MachineProbe,
    pub tesserax_version: String,
    pub supervisor: Arc<Supervisor>,
    pub metrics: Arc<MetricsStore>,
    pub active_link: ActiveLink,
    pub idle: Arc<IdleTracker>,
    pub donate: Option<Arc<DonateManager>>,
    pub client: Client<HttpConnector, ProxyBody>,
    pub remote_client: Client<HttpConnector, ProxyBody>,
}

impl ProxyContext {
    pub fn new(
        paths: Paths,
        probe: MachineProbe,
        tesserax_version: String,
        supervisor: Arc<Supervisor>,
        metrics: Arc<MetricsStore>,
        active_link: ActiveLink,
        idle: Arc<IdleTracker>,
    ) -> Self {
        let mut connector = HttpConnector::new();
        connector.enforce_http(true);
        let client = Client::builder(TokioExecutor::new()).build(connector);

        let mut remote_connector = HttpConnector::new();
        remote_connector.enforce_http(true);
        remote_connector.set_connect_timeout(Some(REMOTE_CONNECT_TIMEOUT));
        let remote_client = Client::builder(TokioExecutor::new()).build(remote_connector);

        Self {
            paths,
            probe,
            tesserax_version,
            supervisor,
            metrics,
            active_link,
            idle,
            donate: None,
            client,
            remote_client,
        }
    }

    pub fn with_donate(mut self, donate: Arc<DonateManager>) -> Self {
        self.donate = Some(donate);
        self
    }
}

pub async fn run_proxy(ctx: ProxyContext, mut shutdown: watch::Receiver<bool>) {
    let mut settings_rx = ctx.supervisor.subscribe_settings();
    let mut active: Option<(TcpListener, String, u16)> = None;

    loop {
        if *shutdown.borrow() {
            break;
        }

        let desired = settings_rx.borrow_and_update().clone();
        let needs_bind = match &active {
            None => true,
            Some((_, cur_bind, cur_port)) => *cur_bind != desired.bind || *cur_port != desired.port,
        };

        if needs_bind {
            let bind_addr = format!("{}:{}", desired.bind, desired.port);
            let same_port_diff_bind = active.as_ref().is_some_and(|(_, cur_bind, cur_port)| {
                *cur_port == desired.port && *cur_bind != desired.bind
            });

            if same_port_diff_bind {
                // Binding 0.0.0.0:P while 127.0.0.1:P is still held fails with EADDRINUSE;
                // release the old socket first, then fall back to the old bind if needed.
                let old = active.take();
                match TcpListener::bind(&bind_addr).await {
                    Ok(listener) => {
                        record_bound_listener(&ctx, &listener).await;
                        active = Some((listener, desired.bind.clone(), desired.port));
                    }
                    Err(_) => {
                        ctx.supervisor
                            .set_proxy_error(Some("port_in_use".to_string()))
                            .await;
                        if let Some((_, old_bind, old_port)) = old
                            && let Ok(restored) =
                                TcpListener::bind(format!("{old_bind}:{old_port}")).await
                        {
                            record_bound_listener(&ctx, &restored).await;
                            active = Some((restored, old_bind, old_port));
                        }
                    }
                }
            } else {
                // Different port (or initial bind): bind the new listener first so any active
                // listener stays alive if the requested new port is already in use.
                match TcpListener::bind(&bind_addr).await {
                    Ok(listener) => {
                        record_bound_listener(&ctx, &listener).await;
                        active = Some((listener, desired.bind.clone(), desired.port));
                    }
                    Err(_) => {
                        ctx.supervisor
                            .set_proxy_error(Some("port_in_use".to_string()))
                            .await;
                    }
                }
            }
        }

        let Some((ref listener, ref cur_bind, cur_port)) = active else {
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(10)) => {}
                _ = settings_rx.changed() => {}
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
            }
            continue;
        };

        let pending_rebind = *cur_bind != desired.bind || cur_port != desired.port;
        let retry_sleep = tokio::time::sleep(Duration::from_secs(10));
        tokio::pin!(retry_sleep);

        loop {
            tokio::select! {
                accept_res = listener.accept() => {
                    let Ok((stream, peer_addr)) = accept_res else {
                        continue;
                    };
                    let conn_ctx = ctx.clone();
                    tokio::spawn(async move {
                        let io = TokioIo::new(stream);
                        let svc = service_fn(move |req: Request<Incoming>| {
                            let c = conn_ctx.clone();
                            async move {
                                Ok::<_, Infallible>(
                                    handle_request(c, peer_addr, req.map(BodyExt::boxed)).await,
                                )
                            }
                        });
                        let _ = auto::Builder::new(TokioExecutor::new())
                            .serve_connection_with_upgrades(io, svc)
                            .await;
                    });
                }
                _ = &mut retry_sleep, if pending_rebind => {
                    break;
                }
                _ = settings_rx.changed() => {
                    let next = settings_rx.borrow().clone();
                    if next.bind != *cur_bind || next.port != cur_port {
                        break;
                    }
                }
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        return;
                    }
                }
            }
        }
    }
}

async fn record_bound_listener(ctx: &ProxyContext, listener: &TcpListener) {
    ctx.supervisor.set_proxy_error(None).await;
    if let Ok(local) = listener.local_addr() {
        let _ = write_atomic(
            &ctx.paths.port_file(),
            format!("{}\n", local.port()).as_bytes(),
            false,
        );
    }
}

pub fn match_workload_route(method: &Method, path: &str) -> Option<(&'static str, &'static str)> {
    match path {
        "/v1/chat/completions" => Some(("llm", "/v1/chat/completions")),
        "/v1/completions" => Some(("llm", "/v1/completions")),
        "/v1/messages" => Some(("llm", "/v1/messages")),
        "/v1/responses" => Some(("llm", "/v1/responses")),
        p if p.starts_with("/v1/responses/") => Some(("llm", "/v1/responses")),
        "/tokenize" => Some(("llm", "/tokenize")),
        "/v1/embeddings" => Some(("embed", "/v1/embeddings")),
        "/v1/images/generations" => Some(("image", "/v1/images/generations")),
        "/v1/audio/transcriptions" => Some(("transcribe", "/v1/audio/transcriptions")),
        "/v1/diarize" => Some(("diarize", "/v1/diarize")),
        "/v1/audio/speech" => Some(("speech", "/v1/audio/speech")),
        "/v1/audio/voices" => Some(("speech", "/v1/audio/voices")),
        p if p.starts_with("/v1/audio/voices/") => Some(("speech", "/v1/audio/voices")),
        _ => {
            let _ = method;
            None
        }
    }
}

struct Target {
    authority: String,
    bearer: String,
    instance_id: Option<String>,
}

pub async fn handle_request(
    ctx: ProxyContext,
    peer_addr: SocketAddr,
    req: Request<ProxyBody>,
) -> Response<ProxyBody> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();

    // 1. Local control endpoint (loopback peers only in both loopback and LAN modes;
    //    non-loopback peers receive 404 Not Found). Never gets CORS headers.
    if path == "/kindling/status" {
        if !peer_addr.ip().is_loopback() || method != Method::GET {
            return empty_response(StatusCode::NOT_FOUND);
        }
        let linked = ctx.paths.token_file().exists();
        let machine_id = if linked {
            crate::paths::read_trimmed_secret(&ctx.paths.machine_id_file())
        } else {
            None
        };
        let link = ctx.active_link.read().await.clone();
        let hardware_status = if ctx.probe.supported {
            None
        } else {
            Some("unsupported_hardware".to_string())
        };
        let status = LocalStatus {
            linked,
            machine_id,
            link,
            machine: ctx.probe.inventory.clone(),
            hardware_status,
            instances: ctx.supervisor.statuses().await,
            settings: ctx.supervisor.settings().await,
            daemon_version: DAEMON_VERSION.to_string(),
            tesserax_version: ctx.tesserax_version.clone(),
        };
        return json_response(StatusCode::OK, &status);
    }

    let settings = ctx.supervisor.settings().await;
    let cors_origin = if settings.playground {
        let expected = portal_origin();
        req.headers()
            .get(ORIGIN)
            .and_then(|v| v.to_str().ok())
            .filter(|origin| *origin == expected.as_str())
            .map(str::to_string)
    } else {
        None
    };

    // CORS preflight handled BEFORE API key auth when playground is enabled and Origin matches.
    if method == Method::OPTIONS
        && let Some(ref origin) = cors_origin
    {
        return cors_preflight_response(origin);
    }

    let mut resp = handle_non_status_request(ctx, settings, req).await;
    if let Some(ref origin) = cors_origin {
        attach_cors_headers(&mut resp, origin);
    }
    resp
}

async fn handle_non_status_request(
    ctx: ProxyContext,
    settings: DesiredSettings,
    req: Request<ProxyBody>,
) -> Response<ProxyBody> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();

    // 2. Public health endpoint (always unauthenticated).
    if path == "/health" && method == Method::GET {
        let resp = HealthResponse {
            status: "ok".to_string(),
            instances: ctx.supervisor.health_instances().await,
        };
        return json_response(StatusCode::OK, &resp);
    }

    // 3. API key enforcement (LAN mode) and attribution (both LAN and loopback modes).
    let keys = ctx.supervisor.decoded_api_keys().await;
    let key_id = authenticate_key(req.headers(), &keys);
    if !is_loopback_bind(&settings.bind) && key_id.is_none() {
        return empty_response(StatusCode::UNAUTHORIZED);
    }

    let is_forwarded = req.headers().contains_key(HEADER_FORWARDED);

    // 4. Model discovery built from running instances (plus remote routes for non-forwarded requests).
    if path == "/v1/models" && method == Method::GET {
        let endpoints = ctx.supervisor.running_endpoints().await;
        let mut data: Vec<Value> = endpoints.into_iter().map(endpoint_card).collect();
        if !is_forwarded && let Some(router) = ctx.supervisor.router().await {
            for route in router.routes {
                data.push(json!({
                    "id": route.model,
                    "object": "model",
                    "owned_by": "kindling",
                    "kindling_machine": route.machine_id,
                    "kindling_workload": route.workload,
                }));
            }
        }
        return json_response(StatusCode::OK, &json!({"object": "list", "data": data}));
    }

    if let Some(raw_id) = path.strip_prefix("/v1/models/")
        && method == Method::GET
    {
        let decoded = percent_decode(raw_id);
        let endpoints = ctx.supervisor.running_endpoints().await;
        if let Some(ep) = endpoints.into_iter().find(|e| e.model_name == decoded) {
            return json_response(StatusCode::OK, &endpoint_card(ep));
        }
        return json_response(StatusCode::NOT_FOUND, &json!({"error": "model not found"}));
    }

    // 5. Realtime WebSocket proxy (501 when settings.realtime is false).
    if path == "/v1/realtime" && method == Method::GET {
        if !settings.realtime {
            return json_response(
                StatusCode::NOT_IMPLEMENTED,
                &json!({"error": "realtime is not available yet"}),
            );
        }
        return handle_realtime_request(ctx, key_id, req).await;
    }

    // 6. Workload-mapped inference endpoints (local + LAN router).
    let Some((workload, route_pattern)) = match_workload_route(&method, &path) else {
        return json_response(StatusCode::NOT_FOUND, &json!({"error": "not found"}));
    };

    let local_candidates: Vec<RunningEndpoint> = ctx
        .supervisor
        .running_endpoints()
        .await
        .into_iter()
        .filter(|ep| ep.workload == workload)
        .collect();

    let (router_key, remote_routes): (Option<String>, Vec<RouterRoute>) = if is_forwarded {
        (None, Vec::new())
    } else if let Some(router) = ctx.supervisor.router().await {
        let matched: Vec<RouterRoute> = router
            .routes
            .into_iter()
            .filter(|r| r.workload == workload)
            .collect();
        (Some(router.key), matched)
    } else {
        (None, Vec::new())
    };

    if local_candidates.is_empty() && remote_routes.is_empty() {
        return json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            &json!({"error": "no running instance for workload"}),
        );
    }

    let (parts, incoming_body) = req.into_parts();

    let (target, forward_body): (Target, ProxyBody) =
        if local_candidates.len() == 1 && remote_routes.is_empty() {
            let ep = local_candidates.into_iter().next().unwrap();
            (local_target(&ep), incoming_body)
        } else {
            match select_target(
                &parts,
                incoming_body,
                &local_candidates,
                &remote_routes,
                router_key.as_deref(),
            )
            .await
            {
                Ok((t, body)) => (t, body),
                Err(resp) => return resp,
            }
        };

    forward_to_upstream(ctx, target, route_pattern, key_id, parts, forward_body).await
}

fn local_target(ep: &RunningEndpoint) -> Target {
    Target {
        authority: format!("127.0.0.1:{}", ep.port),
        bearer: ep.api_key.clone(),
        instance_id: Some(ep.instance_id.clone()),
    }
}

async fn handle_realtime_request(
    ctx: ProxyContext,
    key_id: Option<String>,
    mut req: Request<ProxyBody>,
) -> Response<ProxyBody> {
    let is_ws_upgrade = req
        .headers()
        .get(UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
    if !is_ws_upgrade {
        return json_response(
            StatusCode::UPGRADE_REQUIRED,
            &json!({"error": "websocket upgrade required"}),
        );
    }

    // 1. If Origin is present, it must match the portal origin.
    if let Some(origin_val) = req.headers().get(ORIGIN) {
        let allowed = portal_origin();
        if origin_val.to_str().ok() != Some(allowed.as_str()) {
            return json_response(StatusCode::FORBIDDEN, &json!({"error": "forbidden origin"}));
        }
    }

    // 2. Select realtime-capable local endpoint.
    let candidates: Vec<RunningEndpoint> = ctx
        .supervisor
        .running_endpoints()
        .await
        .into_iter()
        .filter(|ep| {
            ep.model_card
                .as_ref()
                .and_then(|c| c.get("realtime"))
                .and_then(|v| v.as_bool())
                == Some(true)
        })
        .collect();

    if candidates.is_empty() {
        return json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            &json!({"error": "no running realtime instance"}),
        );
    }

    let chosen = if candidates.len() == 1 {
        candidates.into_iter().next().unwrap()
    } else {
        let Some(model) = req.uri().query().and_then(extract_query_model) else {
            return model_not_found_response(&candidates, &[]);
        };
        match candidates.iter().find(|ep| ep.model_name == model) {
            Some(ep) => ep.clone(),
            None => return model_not_found_response(&candidates, &[]),
        }
    };

    // 3. Build upstream WebSocket upgrade request.
    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/v1/realtime");
    let upstream_uri_str = format!("http://127.0.0.1:{}{}", chosen.port, path_and_query);
    let Ok(upstream_uri) = upstream_uri_str.parse::<Uri>() else {
        return json_response(
            StatusCode::BAD_GATEWAY,
            &json!({"error": "bad upstream uri"}),
        );
    };

    let rewritten_protocols = rewrite_ws_protocols(req.headers());
    let mut up_builder = Request::builder().method(Method::GET).uri(upstream_uri);
    if let Some(headers) = up_builder.headers_mut() {
        for (name, val) in req.headers() {
            let lower = name.as_str();
            if lower.eq_ignore_ascii_case("authorization")
                || lower.eq_ignore_ascii_case("x-api-key")
                || lower.eq_ignore_ascii_case("host")
                || lower.eq_ignore_ascii_case("sec-websocket-protocol")
            {
                continue;
            }
            headers.append(name.clone(), val.clone());
        }
        if let Some(proto_val) = rewritten_protocols
            && let Ok(hv) = HeaderValue::from_str(&proto_val)
        {
            headers.insert(SEC_WEBSOCKET_PROTOCOL, hv);
        }
        if let Ok(host_val) = HeaderValue::from_str(&format!("127.0.0.1:{}", chosen.port)) {
            headers.insert(HOST, host_val);
        }
        if let Ok(auth_val) = HeaderValue::from_str(&format!("Bearer {}", chosen.api_key)) {
            headers.insert(AUTHORIZATION, auth_val);
        }
    }

    let Ok(upstream_req) = up_builder.body(full_body(Bytes::new())) else {
        return json_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &json!({"error": "failed to build upstream request"}),
        );
    };

    let client_upgrade = hyper::upgrade::on(&mut req);
    let start_instant = Instant::now();
    if let Some(ref donate) = ctx.donate {
        donate.mark_busy();
    }
    let in_flight_guard = ctx.idle.begin();
    ctx.metrics
        .begin_request(&chosen.instance_id, now_epoch_ms())
        .await;

    let stream = match TcpStream::connect(("127.0.0.1", chosen.port)).await {
        Ok(s) => s,
        Err(_) => {
            drop(in_flight_guard);
            let elapsed = start_instant.elapsed().as_millis() as u64;
            ctx.metrics
                .end_request(
                    &chosen.instance_id,
                    "/v1/realtime",
                    502,
                    elapsed,
                    elapsed,
                    key_id.as_deref(),
                    now_epoch_ms(),
                )
                .await;
            return json_response(
                StatusCode::BAD_GATEWAY,
                &json!({"error": "upstream unavailable"}),
            );
        }
    };

    let (mut sender, conn) = match hyper::client::conn::http1::handshake(TokioIo::new(stream)).await
    {
        Ok(pair) => pair,
        Err(_) => {
            drop(in_flight_guard);
            let elapsed = start_instant.elapsed().as_millis() as u64;
            ctx.metrics
                .end_request(
                    &chosen.instance_id,
                    "/v1/realtime",
                    502,
                    elapsed,
                    elapsed,
                    key_id.as_deref(),
                    now_epoch_ms(),
                )
                .await;
            return json_response(
                StatusCode::BAD_GATEWAY,
                &json!({"error": "upstream handshake failed"}),
            );
        }
    };

    tokio::spawn(async move {
        let _ = conn.with_upgrades().await;
    });

    let mut upstream_resp = match sender.send_request(upstream_req).await {
        Ok(resp) => resp,
        Err(_) => {
            drop(in_flight_guard);
            let elapsed = start_instant.elapsed().as_millis() as u64;
            ctx.metrics
                .end_request(
                    &chosen.instance_id,
                    "/v1/realtime",
                    502,
                    elapsed,
                    elapsed,
                    key_id.as_deref(),
                    now_epoch_ms(),
                )
                .await;
            return json_response(
                StatusCode::BAD_GATEWAY,
                &json!({"error": "upstream unavailable"}),
            );
        }
    };

    // 4. Non-101 relayed as normal response.
    let status = upstream_resp.status();
    if status != StatusCode::SWITCHING_PROTOCOLS {
        let (resp_parts, resp_body) = upstream_resp.into_parts();
        let tracked = MetricsTrackingBody {
            inner: resp_body,
            metrics: Arc::clone(&ctx.metrics),
            instance_id: chosen.instance_id,
            route: "/v1/realtime",
            key_id,
            status: status.as_u16(),
            started_at: start_instant,
            first_byte_ms: None,
            finished: false,
            _in_flight: Some(in_flight_guard),
        };
        let mut out = Response::builder().status(status);
        if let Some(headers) = out.headers_mut() {
            for (name, val) in &resp_parts.headers {
                if is_hop_by_hop(name) {
                    continue;
                }
                headers.append(name.clone(), val.clone());
            }
        }
        return out.body(tracked.boxed()).unwrap_or_else(|_| {
            json_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &json!({"error": "response error"}),
            )
        });
    }

    // 5. 101 Switching Protocols: bridge upgrades bidirectionally and record lifetime metric on close.
    let handshake_ms = start_instant.elapsed().as_millis() as u64;
    let mut out = Response::builder().status(StatusCode::SWITCHING_PROTOCOLS);
    if let Some(headers) = out.headers_mut() {
        for hdr_name in [
            UPGRADE,
            CONNECTION,
            SEC_WEBSOCKET_ACCEPT,
            SEC_WEBSOCKET_PROTOCOL,
        ] {
            if let Some(val) = upstream_resp.headers().get(&hdr_name) {
                headers.insert(hdr_name, val.clone());
            }
        }
    }

    let upstream_upgrade = hyper::upgrade::on(&mut upstream_resp);
    let metrics = Arc::clone(&ctx.metrics);
    let instance_id = chosen.instance_id;
    tokio::spawn(async move {
        let _guard = in_flight_guard;
        if let (Ok(client_upgraded), Ok(upstream_upgraded)) =
            tokio::join!(client_upgrade, upstream_upgrade)
        {
            let mut client_io = TokioIo::new(client_upgraded);
            let mut upstream_io = TokioIo::new(upstream_upgraded);
            let _ = tokio::io::copy_bidirectional(&mut client_io, &mut upstream_io).await;
        }
        let duration_ms = start_instant.elapsed().as_millis() as u64;
        metrics
            .end_request(
                &instance_id,
                "/v1/realtime",
                101,
                duration_ms,
                handshake_ms,
                key_id.as_deref(),
                now_epoch_ms(),
            )
            .await;
    });

    out.body(full_body(Bytes::new())).unwrap_or_else(|_| {
        json_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &json!({"error": "upgrade response error"}),
        )
    })
}

fn rewrite_ws_protocols(headers: &HeaderMap) -> Option<String> {
    let mut kept: Vec<&str> = Vec::new();
    for val in headers.get_all(SEC_WEBSOCKET_PROTOCOL) {
        if let Ok(raw) = val.to_str() {
            for entry in raw.split(',') {
                let trimmed = entry.trim();
                if !trimmed.is_empty() && !trimmed.starts_with(WS_API_KEY_PREFIX) {
                    kept.push(trimmed);
                }
            }
        }
    }
    if kept.is_empty() {
        None
    } else {
        Some(kept.join(", "))
    }
}

async fn select_target(
    parts: &http::request::Parts,
    incoming_body: ProxyBody,
    local_candidates: &[RunningEndpoint],
    remote_routes: &[RouterRoute],
    router_key: Option<&str>,
) -> Result<(Target, ProxyBody), Response<ProxyBody>> {
    // 1. Extract requested model from query string, multipart, or JSON body.
    let (maybe_model, replay_body): (Option<String>, ProxyBody) = if let Some(query) =
        parts.uri.query()
        && let Some(model) = extract_query_model(query)
    {
        (Some(model), incoming_body)
    } else {
        let content_type = parts
            .headers
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let is_multipart = content_type
            .to_ascii_lowercase()
            .starts_with("multipart/form-data");

        if is_multipart {
            // shortcut: buffers multipart to route, stream-scan when uploads exceed 100 MiB
            let bytes = read_limited_body(incoming_body, MAX_MULTIPART_BODY_BYTES).await?;
            let model = extract_multipart_model(content_type, bytes.clone()).await;
            (model, full_body(bytes))
        } else if parts.method == Method::GET || parts.method == Method::HEAD {
            (None, incoming_body)
        } else {
            // JSON body up to 64 MiB.
            let bytes = read_limited_body(incoming_body, MAX_JSON_BODY_BYTES).await?;
            let model = serde_json::from_slice::<Value>(&bytes)
                .ok()
                .and_then(|v| v.get("model").and_then(|m| m.as_str()).map(str::to_string));
            (model, full_body(bytes))
        }
    };

    // 2. Resolve against local candidates first, then remote LAN routes.
    if let Some(model) = maybe_model {
        if let Some(ep) = local_candidates.iter().find(|ep| ep.model_name == model) {
            return Ok((local_target(ep), replay_body));
        }
        if let Some(key) = router_key
            && let Some(route) = remote_routes.iter().find(|r| r.model == model)
        {
            return Ok((
                Target {
                    authority: route.addr.clone(),
                    bearer: key.to_string(),
                    instance_id: None,
                },
                replay_body,
            ));
        }
        return Err(model_not_found_response(local_candidates, remote_routes));
    }

    // No model specified in request.
    if local_candidates.len() == 1 {
        return Ok((local_target(&local_candidates[0]), replay_body));
    }
    if local_candidates.is_empty()
        && remote_routes.len() == 1
        && let Some(key) = router_key
    {
        return Ok((
            Target {
                authority: remote_routes[0].addr.clone(),
                bearer: key.to_string(),
                instance_id: None,
            },
            replay_body,
        ));
    }

    Err(model_not_found_response(local_candidates, remote_routes))
}

async fn read_limited_body(
    body: ProxyBody,
    max_bytes: usize,
) -> Result<Bytes, Response<ProxyBody>> {
    match Limited::new(body, max_bytes).collect().await {
        Ok(collected) => Ok(collected.to_bytes()),
        Err(_) => Err(json_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            &json!({"error": "request body too large"}),
        )),
    }
}

async fn extract_multipart_model(content_type: &str, bytes: Bytes) -> Option<String> {
    let boundary = multer::parse_boundary(content_type).ok()?;
    let byte_stream = stream::once(async move { Ok::<Bytes, std::io::Error>(bytes) });
    let mut multipart = multer::Multipart::new(byte_stream, boundary);
    while let Ok(Some(field)) = multipart.next_field().await {
        if field.name() == Some("model") {
            return field.text().await.ok().map(|s| s.trim().to_string());
        }
    }
    None
}

fn model_not_found_response(
    local_candidates: &[RunningEndpoint],
    remote_routes: &[RouterRoute],
) -> Response<ProxyBody> {
    let mut models: Vec<&str> = local_candidates
        .iter()
        .map(|c| c.model_name.as_str())
        .collect();
    for route in remote_routes {
        if !models.contains(&route.model.as_str()) {
            models.push(route.model.as_str());
        }
    }
    json_response(
        StatusCode::NOT_FOUND,
        &json!({
            "error": "model not found",
            "models": models,
        }),
    )
}

async fn forward_to_upstream(
    ctx: ProxyContext,
    target: Target,
    route_pattern: &'static str,
    key_id: Option<String>,
    parts: http::request::Parts,
    body: ProxyBody,
) -> Response<ProxyBody> {
    let path_and_query = parts
        .uri
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/");
    let upstream_uri_str = format!("http://{}{}", target.authority, path_and_query);
    let Ok(upstream_uri) = upstream_uri_str.parse::<Uri>() else {
        return json_response(
            StatusCode::BAD_GATEWAY,
            &json!({"error": "bad upstream uri"}),
        );
    };

    let is_remote = target.instance_id.is_none();
    let mut req_builder = Request::builder().method(parts.method).uri(upstream_uri);
    if let Some(headers) = req_builder.headers_mut() {
        for (name, val) in &parts.headers {
            if should_strip_header(name) {
                continue;
            }
            headers.append(name.clone(), val.clone());
        }
        if let Ok(host_val) = HeaderValue::from_str(&target.authority) {
            headers.insert(HOST, host_val);
        }
        if let Ok(auth_val) = HeaderValue::from_str(&format!("Bearer {}", target.bearer)) {
            headers.insert(AUTHORIZATION, auth_val);
        }
        if is_remote {
            headers.insert(
                HeaderName::from_static(HEADER_FORWARDED),
                HeaderValue::from_static("1"),
            );
        }
    }

    let Ok(upstream_req) = req_builder.body(body) else {
        return json_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &json!({"error": "failed to build upstream request"}),
        );
    };

    // Remote LAN router forwarding: 3 s connect timeout, 502 on error, no local metrics.
    if is_remote {
        let upstream_resp = match ctx.remote_client.request(upstream_req).await {
            Ok(resp) => resp,
            Err(_) => {
                return json_response(
                    StatusCode::BAD_GATEWAY,
                    &json!({"error": "upstream unavailable"}),
                );
            }
        };
        let status = upstream_resp.status();
        let (resp_parts, resp_body) = upstream_resp.into_parts();
        let mut out = Response::builder().status(status);
        if let Some(headers) = out.headers_mut() {
            for (name, val) in &resp_parts.headers {
                if is_hop_by_hop(name) {
                    continue;
                }
                headers.append(name.clone(), val.clone());
            }
        }
        return out.body(resp_body.boxed()).unwrap_or_else(|_| {
            json_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &json!({"error": "response error"}),
            )
        });
    }

    let instance_id = target.instance_id.unwrap();
    let start_instant = Instant::now();
    if let Some(ref donate) = ctx.donate {
        donate.mark_busy();
    }
    let in_flight_guard = ctx.idle.begin();
    ctx.metrics
        .begin_request(&instance_id, now_epoch_ms())
        .await;

    let upstream_resp = match ctx.client.request(upstream_req).await {
        Ok(resp) => resp,
        Err(_) => {
            drop(in_flight_guard);
            let elapsed = start_instant.elapsed().as_millis() as u64;
            ctx.metrics
                .end_request(
                    &instance_id,
                    route_pattern,
                    502,
                    elapsed,
                    elapsed,
                    key_id.as_deref(),
                    now_epoch_ms(),
                )
                .await;
            return json_response(
                StatusCode::BAD_GATEWAY,
                &json!({"error": "upstream unavailable"}),
            );
        }
    };

    let status = upstream_resp.status();
    let (resp_parts, resp_body) = upstream_resp.into_parts();

    let tracked = MetricsTrackingBody {
        inner: resp_body,
        metrics: Arc::clone(&ctx.metrics),
        instance_id,
        route: route_pattern,
        key_id,
        status: status.as_u16(),
        started_at: start_instant,
        first_byte_ms: None,
        finished: false,
        _in_flight: Some(in_flight_guard),
    };

    let mut out = Response::builder().status(status);
    if let Some(headers) = out.headers_mut() {
        for (name, val) in &resp_parts.headers {
            if is_hop_by_hop(name) {
                continue;
            }
            headers.append(name.clone(), val.clone());
        }
    }
    out.body(tracked.boxed()).unwrap_or_else(|_| {
        json_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &json!({"error": "response error"}),
        )
    })
}

struct MetricsTrackingBody {
    inner: Incoming,
    metrics: Arc<MetricsStore>,
    instance_id: String,
    route: &'static str,
    key_id: Option<String>,
    status: u16,
    started_at: Instant,
    first_byte_ms: Option<u64>,
    finished: bool,
    _in_flight: Option<InFlightGuard>,
}

impl MetricsTrackingBody {
    fn finish(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        self._in_flight = None;
        let total_ms = self.started_at.elapsed().as_millis() as u64;
        let ttfb_ms = self.first_byte_ms.unwrap_or(total_ms);
        let metrics = Arc::clone(&self.metrics);
        let instance_id = self.instance_id.clone();
        let route = self.route;
        let key_id = self.key_id.clone();
        let status = self.status;
        let now_ms = now_epoch_ms();
        tokio::spawn(async move {
            metrics
                .end_request(
                    &instance_id,
                    route,
                    status,
                    total_ms,
                    ttfb_ms,
                    key_id.as_deref(),
                    now_ms,
                )
                .await;
        });
    }
}

impl Body for MetricsTrackingBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.as_mut().get_mut();
        match Pin::new(&mut this.inner).poll_frame(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(frame))) => {
                if this.first_byte_ms.is_none() && frame.data_ref().is_some_and(|d| !d.is_empty()) {
                    this.first_byte_ms = Some(this.started_at.elapsed().as_millis() as u64);
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(e))) => {
                this.finish();
                Poll::Ready(Some(Err(e)))
            }
            Poll::Ready(None) => {
                this.finish();
                Poll::Ready(None)
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.inner.size_hint()
    }
}

impl Drop for MetricsTrackingBody {
    fn drop(&mut self) {
        self.finish();
    }
}

fn endpoint_card(ep: RunningEndpoint) -> Value {
    if let Some(mut card) = ep.model_card {
        if let Some(obj) = card.as_object_mut() {
            obj.insert("id".to_string(), Value::String(ep.model_name));
            obj.insert("kindling_workload".to_string(), Value::String(ep.workload));
        }
        return card;
    }
    json!({
        "id": ep.model_name,
        "object": "model",
        "owned_by": "kindling",
        "kindling_workload": ep.workload,
    })
}

fn cors_preflight_response(origin: &str) -> Response<ProxyBody> {
    let mut builder = Response::builder().status(StatusCode::NO_CONTENT);
    if let Some(headers) = builder.headers_mut() {
        if let Ok(origin_val) = HeaderValue::from_str(origin) {
            headers.insert(ACCESS_CONTROL_ALLOW_ORIGIN, origin_val);
        }
        headers.insert(
            ACCESS_CONTROL_ALLOW_METHODS,
            HeaderValue::from_static("GET, POST, OPTIONS"),
        );
        headers.insert(
            ACCESS_CONTROL_ALLOW_HEADERS,
            HeaderValue::from_static("authorization, content-type, x-api-key"),
        );
        headers.insert(
            HeaderName::from_static("access-control-allow-private-network"),
            HeaderValue::from_static("true"),
        );
        headers.insert(ACCESS_CONTROL_MAX_AGE, HeaderValue::from_static("600"));
        headers.insert(VARY, HeaderValue::from_static("Origin"));
    }
    builder.body(full_body(Bytes::new())).unwrap()
}

fn attach_cors_headers(resp: &mut Response<ProxyBody>, origin: &str) {
    let headers = resp.headers_mut();
    if let Ok(origin_val) = HeaderValue::from_str(origin) {
        headers.insert(ACCESS_CONTROL_ALLOW_ORIGIN, origin_val);
    }
    let has_origin_vary = headers
        .get_all(VARY)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .any(|s| {
            s.split(',')
                .any(|p| p.trim().eq_ignore_ascii_case("origin"))
        });
    if !has_origin_vary {
        headers.append(VARY, HeaderValue::from_static("Origin"));
    }
}

fn should_strip_header(name: &HeaderName) -> bool {
    let lower = name.as_str();
    lower.eq_ignore_ascii_case("authorization")
        || lower.eq_ignore_ascii_case("x-api-key")
        || lower.eq_ignore_ascii_case("host")
        || is_hop_by_hop(name)
}

fn is_hop_by_hop(name: &HeaderName) -> bool {
    matches!(
        name.as_str().to_ascii_lowercase().as_str(),
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailers"
            | "transfer-encoding"
            | "upgrade"
    )
}

fn extract_query_model(query: &str) -> Option<String> {
    for pair in query.split('&') {
        if let Some((k, v)) = pair.split_once('=')
            && k == "model"
            && !v.is_empty()
        {
            return Some(percent_decode(v));
        }
    }
    None
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        if bytes[i] == b'+' {
            out.push(b' ');
        } else {
            out.push(bytes[i]);
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn empty_response(status: StatusCode) -> Response<ProxyBody> {
    Response::builder()
        .status(status)
        .body(full_body(Bytes::new()))
        .unwrap()
}

fn full_body(bytes: Bytes) -> ProxyBody {
    Full::new(bytes).map_err(|never| match never {}).boxed()
}

fn json_response<T: serde::Serialize>(status: StatusCode, payload: &T) -> Response<ProxyBody> {
    let bytes = serde_json::to_vec(payload)
        .map(Bytes::from)
        .unwrap_or_else(|_| Bytes::from_static(b"{\"error\":\"serialization failed\"}"));
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/json")
        .body(full_body(bytes))
        .unwrap()
}
