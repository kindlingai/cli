use crate::DAEMON_VERSION;
use crate::donate::DonateManager;
use crate::link::ActiveLink;
use crate::machine::MachineProbe;
use crate::metrics::{MetricsStore, now_epoch_ms};
use crate::paths::{Paths, write_atomic};
use crate::proto::{
    DesiredSettings, HealthInstance, HealthResponse, LocalStatus, RouterRoute, RouterSpec,
};
use crate::supervisor::{DecodedApiKey, Supervisor};
use crate::surface::WorkloadRoutes;
use bytes::Bytes;
use futures_util::future::BoxFuture;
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
use rand::seq::IndexedRandom;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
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
pub const DEFAULT_MAX_MULTIPART_BODY_BYTES: usize = 100 * 1024 * 1024;
const REMOTE_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
/// Maximum in-flight request skew tolerated before a sticky session spills to the next-ranked replica.
const STICKY_OVERLOAD_SKEW: usize = 4;
/// Maximum prefix bytes hashed when deriving an automatic prompt-cache affinity key.
const AFFINITY_PREFIX_MAX_BYTES: usize = 4096;
pub const DEFAULT_MAX_RETRIES: usize = 2;
pub const DEFAULT_UNHEALTHY_THRESHOLD: u32 = 3;
pub const DEFAULT_COOLDOWN_SECS: u64 = 30;
pub const DEFAULT_CONNECT_TIMEOUT_SECS: u64 = 5;
const HEADER_FORWARDED: &str = "x-kindling-forwarded";
const WS_API_KEY_PREFIX: &str = "openai-insecure-api-key.";

/// Upstream retry, failover, and passive replica health policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Maximum failover attempts onto other replicas after an initial failure. `0` disables retries.
    pub max_retries: usize,
    /// Whether to retry upstream `502`/`503`/`504` responses in addition to connection/transport errors.
    pub retry_5xx: bool,
    /// Consecutive retryable failures before placing a replica into cooldown. `0` disables cooldowns.
    pub unhealthy_threshold: u32,
    /// Duration a cooled-down replica is skipped before becoming eligible for traffic again.
    pub cooldown: Duration,
    /// TCP connect timeout for upstream requests (`Duration::ZERO` disables it).
    pub connect_timeout: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: DEFAULT_MAX_RETRIES,
            retry_5xx: true,
            unhealthy_threshold: DEFAULT_UNHEALTHY_THRESHOLD,
            cooldown: Duration::from_secs(DEFAULT_COOLDOWN_SECS),
            connect_timeout: Duration::from_secs(DEFAULT_CONNECT_TIMEOUT_SECS),
        }
    }
}

#[derive(Debug, Default, Clone, Copy)]
struct ReplicaHealthEntry {
    consecutive_failures: u32,
    cooldown_until: Option<Instant>,
}

/// Passive per-replica health and cooldown tracker shared across proxy requests.
#[derive(Debug, Default)]
pub struct UpstreamHealth {
    entries: Mutex<HashMap<String, ReplicaHealthEntry>>,
}

impl UpstreamHealth {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Returns true when the replica is not currently in cooldown.
    pub fn is_healthy(&self, instance_id: &str, now: Instant) -> bool {
        let guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .get(instance_id)
            .and_then(|e| e.cooldown_until)
            .is_none_or(|until| now >= until)
    }

    fn cooldown_until(&self, instance_id: &str) -> Option<Instant> {
        let guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        guard.get(instance_id).and_then(|e| e.cooldown_until)
    }

    /// Clears consecutive failure count and any active cooldown for `instance_id`.
    pub fn record_success(&self, instance_id: &str) {
        let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        guard.remove(instance_id);
    }

    /// Records a retryable failure; enters cooldown once `policy.unhealthy_threshold` is reached.
    pub fn record_failure(&self, instance_id: &str, policy: &RetryPolicy, now: Instant) {
        let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let entry = guard.entry(instance_id.to_string()).or_default();
        entry.consecutive_failures = entry.consecutive_failures.saturating_add(1);
        if policy.unhealthy_threshold > 0
            && !policy.cooldown.is_zero()
            && entry.consecutive_failures >= policy.unhealthy_threshold
        {
            entry.cooldown_until = Some(now + policy.cooldown);
        }
    }

    /// Removes health entries for replicas no longer present in the route table.
    pub fn prune(&self, live: &[Upstream]) {
        let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if guard.is_empty() {
            return;
        }
        guard.retain(|id, _| live.iter().any(|u| u.instance_id == *id));
    }
}

fn is_retryable_status(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE | StatusCode::GATEWAY_TIMEOUT
    )
}

fn build_http_client(connect_timeout: Option<Duration>) -> Client<HttpConnector, ProxyBody> {
    let mut connector = HttpConnector::new();
    connector.enforce_http(true);
    if let Some(t) = connect_timeout.filter(|d| !d.is_zero()) {
        connector.set_connect_timeout(Some(t));
    }
    Client::builder(TokioExecutor::new()).build(connector)
}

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
            upstream: None,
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
    upstream: Option<Arc<AtomicUsize>>,
}

impl InFlightGuard {
    /// Also counts this request against one upstream while the guard lives.
    fn count_upstream(mut self, counter: Option<Arc<AtomicUsize>>) -> Self {
        if let Some(c) = &counter {
            c.fetch_add(1, Ordering::SeqCst);
        }
        self.upstream = counter;
        self
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.tracker.last_active_at.lock() {
            *guard = Instant::now();
        }
        self.tracker.in_flight.fetch_sub(1, Ordering::SeqCst);
        if let Some(c) = &self.upstream {
            c.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

/// One backend replica the proxy may forward to.
#[derive(Clone)]
pub struct Upstream {
    pub instance_id: String,
    pub model_name: String,
    pub workload: String,
    /// `host:port` the proxy connects to.
    pub authority: String,
    pub bearer: String,
    pub model_card: Option<Value>,
    /// Requests currently forwarded to this upstream; shared across clones and across calls.
    pub in_flight: Arc<AtomicUsize>,
    /// Record requests to this upstream in the `MetricsStore`.
    pub meter: bool,
    /// Enable cache-aware sticky routing across replicas of this model (e.g. horizontally scaled LLMs).
    pub sticky: bool,
}

/// Everything the proxy reads about the backends it fronts: the daemon's supervisor
/// ([`SupervisorRouteTable`]) or a cluster gateway's watch of model pods.
pub trait RouteTable: Send + Sync {
    fn settings(&self) -> BoxFuture<'_, DesiredSettings>;
    fn subscribe_settings(&self) -> watch::Receiver<DesiredSettings>;
    fn decoded_api_keys(&self) -> BoxFuture<'_, Vec<DecodedApiKey>>;
    /// Running upstreams only.
    fn endpoints(&self) -> BoxFuture<'_, Vec<Upstream>>;
    fn router(&self) -> BoxFuture<'_, Option<RouterSpec>>;
    fn health_instances(&self) -> BoxFuture<'_, Vec<HealthInstance>>;
    fn set_proxy_error(&self, err: Option<String>) -> BoxFuture<'_, ()>;
}

/// [`RouteTable`] over the daemon's local child processes.
pub struct SupervisorRouteTable {
    supervisor: Arc<Supervisor>,
    in_flight: Mutex<HashMap<String, Arc<AtomicUsize>>>,
}

impl SupervisorRouteTable {
    pub fn new(supervisor: Arc<Supervisor>) -> Self {
        Self {
            supervisor,
            in_flight: Mutex::new(HashMap::new()),
        }
    }
}

impl RouteTable for SupervisorRouteTable {
    fn settings(&self) -> BoxFuture<'_, DesiredSettings> {
        Box::pin(self.supervisor.settings())
    }

    fn subscribe_settings(&self) -> watch::Receiver<DesiredSettings> {
        self.supervisor.subscribe_settings()
    }

    fn decoded_api_keys(&self) -> BoxFuture<'_, Vec<DecodedApiKey>> {
        Box::pin(self.supervisor.decoded_api_keys())
    }

    fn endpoints(&self) -> BoxFuture<'_, Vec<Upstream>> {
        Box::pin(async move {
            let running = self.supervisor.running_endpoints().await;
            let mut counters = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());
            counters.retain(|id, _| running.iter().any(|ep| &ep.instance_id == id));
            running
                .into_iter()
                .map(|ep| Upstream {
                    in_flight: Arc::clone(counters.entry(ep.instance_id.clone()).or_default()),
                    authority: format!("127.0.0.1:{}", ep.port),
                    instance_id: ep.instance_id,
                    model_name: ep.model_name,
                    workload: ep.workload,
                    bearer: ep.api_key,
                    model_card: ep.model_card,
                    meter: true,
                    sticky: false,
                })
                .collect()
        })
    }

    fn router(&self) -> BoxFuture<'_, Option<RouterSpec>> {
        Box::pin(self.supervisor.router())
    }

    fn health_instances(&self) -> BoxFuture<'_, Vec<HealthInstance>> {
        Box::pin(self.supervisor.health_instances())
    }

    fn set_proxy_error(&self, err: Option<String>) -> BoxFuture<'_, ()> {
        Box::pin(self.supervisor.set_proxy_error(err))
    }
}

/// What `/kindling/status` reports; only present when the proxy runs inside the daemon.
#[derive(Clone)]
pub struct StatusProvider {
    pub paths: Paths,
    pub probe: MachineProbe,
    pub tesserax_version: String,
    pub supervisor: Arc<Supervisor>,
    pub active_link: ActiveLink,
}

#[derive(Clone)]
pub struct ProxyContext {
    pub route: Arc<dyn RouteTable>,
    pub status: Option<StatusProvider>,
    pub metrics: Arc<MetricsStore>,
    pub idle: Arc<IdleTracker>,
    pub donate: Option<Arc<DonateManager>>,
    pub client: Client<HttpConnector, ProxyBody>,
    pub remote_client: Client<HttpConnector, ProxyBody>,
    pub retry_policy: RetryPolicy,
    pub health: Arc<UpstreamHealth>,
    pub max_multipart_body_bytes: usize,
    /// A fixed route table, for tests. `None`: the installed engine's routes.
    pub workload_routes: Option<Arc<WorkloadRoutes>>,
}

impl ProxyContext {
    /// Daemon proxy: routes to the supervisor's children and serves `/kindling/status`.
    pub fn new(
        paths: Paths,
        probe: MachineProbe,
        tesserax_version: String,
        supervisor: Arc<Supervisor>,
        metrics: Arc<MetricsStore>,
        active_link: ActiveLink,
        idle: Arc<IdleTracker>,
    ) -> Self {
        let route = Arc::new(SupervisorRouteTable::new(Arc::clone(&supervisor)));
        let status = StatusProvider {
            paths,
            probe,
            tesserax_version,
            supervisor,
            active_link,
        };
        Self::with_route_table(route, Some(status), metrics, idle)
    }

    /// Proxy over any [`RouteTable`]; without a `status` provider `/kindling/status` is 404.
    pub fn with_route_table(
        route: Arc<dyn RouteTable>,
        status: Option<StatusProvider>,
        metrics: Arc<MetricsStore>,
        idle: Arc<IdleTracker>,
    ) -> Self {
        let retry_policy = RetryPolicy::default();
        let client = build_http_client(Some(retry_policy.connect_timeout));
        let remote_client = build_http_client(Some(REMOTE_CONNECT_TIMEOUT));

        Self {
            route,
            status,
            metrics,
            idle,
            donate: None,
            client,
            remote_client,
            retry_policy,
            health: UpstreamHealth::new(),
            max_multipart_body_bytes: DEFAULT_MAX_MULTIPART_BODY_BYTES,
            workload_routes: None,
        }
    }

    pub fn with_workload_routes(mut self, routes: Arc<WorkloadRoutes>) -> Self {
        self.workload_routes = Some(routes);
        self
    }

    /// `(workload, route)` for a request path, by the installed engine's route table.
    fn match_route(&self, path: &str) -> Option<(String, String)> {
        let owned = |(w, r): (&str, &str)| (w.to_string(), r.to_string());
        match &self.workload_routes {
            Some(routes) => routes.matches(path).map(owned),
            None => crate::surface::EngineSurface::current()
                .routes
                .matches(path)
                .map(owned),
        }
    }

    fn is_generation(&self, route: &str) -> bool {
        match &self.workload_routes {
            Some(routes) => routes.is_generation(route),
            None => crate::surface::EngineSurface::current()
                .routes
                .is_generation(route),
        }
    }

    pub fn with_donate(mut self, donate: Arc<DonateManager>) -> Self {
        self.donate = Some(donate);
        self
    }

    /// Configures upstream retries, failover, and passive replica health cooldowns.
    pub fn with_retry_policy(mut self, policy: RetryPolicy) -> Self {
        self.client = build_http_client(Some(policy.connect_timeout));
        self.retry_policy = policy;
        self
    }

    /// Sets the maximum multipart request body buffered for model-name extraction.
    /// Zero leaves the current limit unchanged.
    pub fn with_max_multipart_body_bytes(mut self, max_bytes: usize) -> Self {
        if max_bytes > 0 {
            self.max_multipart_body_bytes = max_bytes;
        }
        self
    }
}

pub async fn run_proxy(ctx: ProxyContext, mut shutdown: watch::Receiver<bool>) {
    let mut settings_rx = ctx.route.subscribe_settings();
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
                        ctx.route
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
                        ctx.route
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
    ctx.route.set_proxy_error(None).await;
    if let Some(status) = &ctx.status
        && let Ok(local) = listener.local_addr()
    {
        let _ = write_atomic(
            &status.paths.port_file(),
            format!("{}\n", local.port()).as_bytes(),
            false,
        );
    }
}

/// Returns true when the HTTP response `Content-Type` is `text/event-stream` (case-insensitive).
pub fn is_sse_content_type(headers: &HeaderMap) -> bool {
    headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| {
            ct.split(';')
                .next()
                .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("text/event-stream"))
        })
}

struct Target {
    authority: String,
    bearer: String,
    /// `None` for a remote LAN router.
    instance_id: Option<String>,
    in_flight: Option<Arc<AtomicUsize>>,
    meter: bool,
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
        let Some(provider) = ctx
            .status
            .as_ref()
            .filter(|_| peer_addr.ip().is_loopback() && method == Method::GET)
        else {
            return empty_response(StatusCode::NOT_FOUND);
        };
        // Readable by the daemon, not merely present: an unreadable token leaves it standalone.
        let linked = crate::local_state::is_linked(&provider.paths);
        let machine_id = if linked {
            crate::paths::read_trimmed_secret(&provider.paths.machine_id_file())
        } else {
            None
        };
        let link = provider.active_link.read().await.clone();
        let hardware_status = if provider.probe.supported {
            None
        } else {
            Some("unsupported_hardware".to_string())
        };
        let status = LocalStatus {
            linked,
            machine_id,
            link,
            machine: provider.probe.inventory.clone(),
            hardware_status,
            instances: crate::control::collect_instance_views(&provider.supervisor).await,
            settings: ctx.route.settings().await,
            daemon_version: DAEMON_VERSION.to_string(),
            tesserax_version: provider.tesserax_version.clone(),
        };
        return json_response(StatusCode::OK, &status);
    }

    let settings = ctx.route.settings().await;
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
            instances: ctx.route.health_instances().await,
        };
        return json_response(StatusCode::OK, &resp);
    }

    // 3. API key enforcement (LAN mode) and attribution (both LAN and loopback modes).
    let keys = ctx.route.decoded_api_keys().await;
    let key_id = authenticate_key(req.headers(), &keys);
    if !is_loopback_bind(&settings.bind) && key_id.is_none() {
        return empty_response(StatusCode::UNAUTHORIZED);
    }

    let is_forwarded = req.headers().contains_key(HEADER_FORWARDED);

    // 4. Model discovery built from running instances (plus remote routes for non-forwarded requests).
    if path == "/v1/models" && method == Method::GET {
        // Replicas of one model are listed once.
        let mut seen = std::collections::HashSet::new();
        let mut data: Vec<Value> = ctx
            .route
            .endpoints()
            .await
            .into_iter()
            .filter(|ep| seen.insert(ep.model_name.clone()))
            .map(endpoint_card)
            .collect();
        if !is_forwarded && let Some(router) = ctx.route.router().await {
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
        let endpoints = ctx.route.endpoints().await;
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

    // 6. Workload-mapped inference endpoints (local + LAN router), plus dynamic routes
    // advertised by running engines on their `/v1/models` card (`"routes": ["/v1/..."]`).
    let all_endpoints = ctx.route.endpoints().await;
    ctx.health.prune(&all_endpoints);
    let (workload, route_pattern, local_candidates): (String, String, Vec<Upstream>) =
        if let Some((w, pat)) = ctx.match_route(&path) {
            let candidates = all_endpoints
                .into_iter()
                .filter(|ep| serves_route(ep, &w, &pat) || advertised_route(ep, &path).is_some())
                .collect();
            (w, pat, candidates)
        } else {
            let mut matched_route: Option<String> = None;
            let mut matched_workload: Option<String> = None;
            let mut candidates = Vec::new();
            for ep in all_endpoints {
                if let Some(pat) = advertised_route(&ep, &path) {
                    if matched_route.is_none() {
                        matched_route = Some(pat);
                        matched_workload = Some(ep.workload.clone());
                    }
                    candidates.push(ep);
                }
            }
            let (Some(w), Some(pat)) = (matched_workload, matched_route) else {
                return json_response(StatusCode::NOT_FOUND, &json!({"error": "not found"}));
            };
            (w, pat, candidates)
        };

    let (router_key, remote_routes): (Option<String>, Vec<RouterRoute>) = if is_forwarded {
        (None, Vec::new())
    } else if let Some(router) = ctx.route.router().await {
        // A remote live model answers chat; whether it has speech is not advertised.
        let matched: Vec<RouterRoute> = router
            .routes
            .into_iter()
            .filter(|r| r.workload == workload || (r.workload == "live" && workload == "llm"))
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

    // A voice change must name its model unless the only default is a plain speech model.
    let voice_write = is_voice_write(&parts.method, parts.uri.path());
    // A named voices model must match; a lone replica never absorbs an unknown name.
    let voices_named = route_pattern == "/v1/audio/voices"
        && parts
            .uri
            .query()
            .and_then(|q| query_param(q, "model"))
            .is_some();
    let sole = local_candidates.len() == 1
        && remote_routes.is_empty()
        && !voices_named
        && !(voice_write && local_candidates[0].workload != "speech");

    let selected: SelectedTarget = if sole {
        let ep = &local_candidates[0];
        let body = if parts.method == Method::GET || parts.method == Method::HEAD {
            ForwardBody::Buffered(Bytes::new())
        } else {
            ForwardBody::Streaming(Some(incoming_body))
        };
        SelectedTarget {
            target: local_target(ep),
            local_model: Some(ep.model_name.clone()),
            affinity_key: None,
            body,
        }
    } else {
        match select_target(
            &parts,
            incoming_body,
            &route_pattern,
            &local_candidates,
            &remote_routes,
            router_key.as_deref(),
            &ctx.health,
            ctx.max_multipart_body_bytes,
        )
        .await
        {
            Ok(sel) => sel,
            Err(resp) => return resp,
        }
    };

    forward_to_upstream(
        ctx,
        selected,
        &local_candidates,
        route_pattern,
        key_id,
        parts,
    )
    .await
}

fn local_target(ep: &Upstream) -> Target {
    Target {
        authority: ep.authority.clone(),
        bearer: ep.bearer.clone(),
        instance_id: Some(ep.instance_id.clone()),
        in_flight: Some(Arc::clone(&ep.in_flight)),
        meter: ep.meter,
    }
}

fn card_flag(ep: &Upstream, key: &str) -> bool {
    ep.model_card
        .as_ref()
        .and_then(|c| c.get(key))
        .and_then(Value::as_bool)
        == Some(true)
}

/// Voice uploads and deletions; reads never match.
fn is_voice_write(method: &Method, path: &str) -> bool {
    (path == "/v1/audio/voices" || path.starts_with("/v1/audio/voices/"))
        && !matches!(*method, Method::GET | Method::HEAD)
}

/// Whether a realtime-capable instance runs full voice sessions. The `conversation` card flag
/// decides; cards from engines that predate it mark only live instances with `realtime`.
fn conversation_capable(ep: &Upstream) -> bool {
    match ep
        .model_card
        .as_ref()
        .and_then(|c| c.get("conversation"))
        .and_then(Value::as_bool)
    {
        Some(flag) => flag,
        None => ep.workload == "live" && card_flag(ep, "realtime"),
    }
}

/// Streaming transcription models with a diarizer also answer `/v1/diarize`.
/// Live instances answer chat routes, and speech routes when their card has `speech`.
fn serves_route(ep: &Upstream, workload: &str, route_pattern: &str) -> bool {
    ep.workload == workload
        || (route_pattern == "/v1/diarize" && serves_diarize(ep))
        || (ep.workload == "live"
            && match workload {
                "llm" => true,
                "speech" => card_flag(ep, "speech"),
                _ => false,
            })
}

fn serves_diarize(ep: &Upstream) -> bool {
    ep.workload == "transcribe" && card_flag(ep, "realtime") && card_flag(ep, "diarize")
}

/// Checks if an endpoint advertises `path` in its `/v1/models` card's `"routes"` array.
/// Matches exact path or a sub-path separated by `'/'`, while never allowing reserved proxy
/// control paths to be overridden.
fn advertised_route(ep: &Upstream, path: &str) -> Option<String> {
    let routes = ep.model_card.as_ref()?.get("routes")?.as_array()?;
    for entry in routes {
        let Some(raw) = entry.as_str() else {
            continue;
        };
        let route = raw.trim_end_matches('/');
        if !is_safe_advertised_route(route) {
            continue;
        }
        if path == route
            || path
                .strip_prefix(route)
                .is_some_and(|rest| rest.starts_with('/'))
        {
            return Some(route.to_string());
        }
    }
    None
}

fn is_safe_advertised_route(route: &str) -> bool {
    if !route.starts_with('/')
        || route.len() < 2
        || route.len() > 128
        || route.contains("..")
        || route.bytes().any(|b| !b.is_ascii_graphic())
    {
        return false;
    }
    !matches!(
        route,
        "/health" | "/metrics" | "/v1/models" | "/v1/realtime"
    ) && !route.starts_with("/v1/models/")
}

/// The replica for an explicit `model`, or, without one, for the only model name present.
/// Prefers healthy replicas, using deterministic rendezvous hashing with bounded-load spillover
/// when sticky routing is enabled and an affinity key is present, or fewest in-flight requests
/// otherwise. Fails open to cooled-down replicas when every candidate is in cooldown.
fn resolve_local<'a>(
    candidates: &'a [Upstream],
    model: Option<&str>,
    health: &UpstreamHealth,
    affinity_key: Option<&str>,
    now: Instant,
) -> Option<&'a Upstream> {
    let first = candidates.first()?;
    match model {
        Some(m) => pick_upstream_with_health(candidates, m, health, &[], affinity_key, now),
        None if candidates.iter().all(|c| c.model_name == first.model_name) => {
            pick_upstream_with_health(
                candidates,
                &first.model_name,
                health,
                &[],
                affinity_key,
                now,
            )
        }
        None => None,
    }
}

/// Deterministic 64-bit rendezvous score for `(affinity_key, instance_id)` so independent gateway
/// pods rank replicas identically without shared state.
fn rendezvous_score(affinity_key: &str, instance_id: &str) -> u64 {
    let mut hasher = Sha256::new();
    hasher.update(affinity_key.as_bytes());
    hasher.update([0u8]);
    hasher.update(instance_id.as_bytes());
    let digest = hasher.finalize();
    u64::from_be_bytes([
        digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7],
    ])
}

/// Among untried upstreams serving `model`, picks a healthy replica using cache-aware rendezvous
/// hashing (with bounded-load spillover) when `sticky` is enabled and an affinity key is available,
/// or fewest in-flight requests (random among ties) otherwise. If all untried replicas are in
/// cooldown, fails open to the one whose cooldown expires soonest.
fn pick_upstream_with_health<'a>(
    candidates: &'a [Upstream],
    model: &str,
    health: &UpstreamHealth,
    excluded: &[String],
    affinity_key: Option<&str>,
    now: Instant,
) -> Option<&'a Upstream> {
    let eligible: Vec<&Upstream> = candidates
        .iter()
        .filter(|u| u.model_name == model && !excluded.iter().any(|e| e == &u.instance_id))
        .collect();
    if eligible.is_empty() {
        return None;
    }

    let mut healthy: Vec<&Upstream> = eligible
        .iter()
        .copied()
        .filter(|u| health.is_healthy(&u.instance_id, now))
        .collect();
    if !healthy.is_empty() {
        if healthy.len() > 1
            && healthy.iter().any(|u| u.sticky)
            && let Some(key) = affinity_key
        {
            let min_in_flight = healthy
                .iter()
                .map(|u| u.in_flight.load(Ordering::SeqCst))
                .min()?;
            let max_allowed = min_in_flight.saturating_add(STICKY_OVERLOAD_SKEW);
            healthy.sort_by(|a, b| {
                rendezvous_score(key, &b.instance_id)
                    .cmp(&rendezvous_score(key, &a.instance_id))
                    .then_with(|| a.instance_id.cmp(&b.instance_id))
            });
            if let Some(chosen) = healthy
                .iter()
                .copied()
                .find(|u| u.in_flight.load(Ordering::SeqCst) <= max_allowed)
            {
                return Some(chosen);
            }
            return healthy.first().copied();
        }
        return pick_least_in_flight(&healthy);
    }

    // All remaining replicas are in cooldown: fail open to the soonest-to-recover replica.
    let earliest = eligible
        .iter()
        .filter_map(|u| health.cooldown_until(&u.instance_id))
        .min();
    let soonest: Vec<&Upstream> = match earliest {
        Some(ts) => eligible
            .iter()
            .copied()
            .filter(|u| health.cooldown_until(&u.instance_id) == Some(ts))
            .collect(),
        None => eligible,
    };
    pick_least_in_flight(&soonest)
}

/// Extracts a deterministic session or prompt-prefix affinity key for cache-aware routing.
///
/// Precedence:
/// 1. Explicit headers (`x-session-id`, `x-litellm-session-id`, `x-prompt-cache-key`, `x-affinity`).
/// 2. Explicit JSON fields (`prompt_cache_key`, `session_id`, `metadata.session_id`).
/// 3. Prompt-prefix conversation fingerprint on generation routes (system/developer + opening turn),
///    staying stable across multi-turn follow-ups while spreading distinct conversations.
/// 4. User identifier fallback (`user`, `metadata.user_id`).
fn extract_affinity_key(
    route_pattern: &str,
    headers: &HeaderMap,
    json_body: Option<&Value>,
) -> Option<String> {
    for hdr in [
        "x-session-id",
        "x-litellm-session-id",
        "x-prompt-cache-key",
        "x-affinity",
    ] {
        if let Some(val) = headers
            .get(hdr)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(format!("hdr:{val}"));
        }
    }

    let body = json_body?;
    for key in ["prompt_cache_key", "session_id"] {
        if let Some(val) = body
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(format!("key:{val}"));
        }
    }
    if let Some(val) = body
        .get("metadata")
        .and_then(|m| m.get("session_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(format!("key:{val}"));
    }

    if let Some(prefix) = extract_prompt_prefix_fingerprint(route_pattern, body) {
        return Some(prefix);
    }

    if let Some(val) = body
        .get("user")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(format!("user:{val}"));
    }
    if let Some(val) = body
        .get("metadata")
        .and_then(|m| m.get("user_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(format!("user:{val}"));
    }

    None
}

fn push_capped(buf: &mut String, piece: &str) {
    if buf.len() >= AFFINITY_PREFIX_MAX_BYTES || piece.is_empty() {
        return;
    }
    let remaining = AFFINITY_PREFIX_MAX_BYTES - buf.len();
    if piece.len() <= remaining {
        buf.push_str(piece);
    } else {
        let mut end = remaining;
        while end > 0 && !piece.is_char_boundary(end) {
            end -= 1;
        }
        buf.push_str(&piece[..end]);
    }
}

fn push_value_capped(buf: &mut String, val: &Value) {
    if buf.len() >= AFFINITY_PREFIX_MAX_BYTES {
        return;
    }
    if let Some(s) = val.as_str() {
        push_capped(buf, s);
    } else if let Ok(s) = serde_json::to_string(val) {
        push_capped(buf, &s);
    }
}

/// Derives a conversation-stable prefix fingerprint from the leading system context plus the
/// opening turn so follow-up turns hash identically while distinct threads spread across replicas.
fn extract_prompt_prefix_fingerprint(route_pattern: &str, body: &Value) -> Option<String> {
    let mut prefix = String::new();
    match route_pattern {
        "/v1/chat/completions" => {
            let msgs = body.get("messages").and_then(Value::as_array)?;
            for msg in msgs {
                let role = msg.get("role").and_then(Value::as_str).unwrap_or("");
                push_capped(&mut prefix, role);
                push_capped(&mut prefix, ":");
                if let Some(content) = msg.get("content") {
                    push_value_capped(&mut prefix, content);
                }
                push_capped(&mut prefix, "\n");
                // Include leading system/developer prompts plus the first non-system turn.
                if !matches!(role, "system" | "developer") {
                    break;
                }
            }
        }
        "/v1/messages" => {
            if let Some(sys) = body.get("system") {
                push_capped(&mut prefix, "system:");
                push_value_capped(&mut prefix, sys);
                push_capped(&mut prefix, "\n");
            }
            if let Some(first) = body
                .get("messages")
                .and_then(Value::as_array)
                .and_then(|m| m.first())
            {
                push_value_capped(&mut prefix, first);
            }
        }
        "/v1/responses" => {
            if let Some(inst) = body.get("instructions") {
                push_capped(&mut prefix, "instructions:");
                push_value_capped(&mut prefix, inst);
                push_capped(&mut prefix, "\n");
            }
            if let Some(input) = body.get("input") {
                match input {
                    Value::Array(items) => {
                        if let Some(first) = items.first() {
                            push_value_capped(&mut prefix, first);
                        }
                    }
                    other => push_value_capped(&mut prefix, other),
                }
            }
        }
        "/v1/completions" => {
            if let Some(prompt) = body.get("prompt") {
                match prompt {
                    Value::Array(items) => {
                        if let Some(first) = items.first() {
                            push_value_capped(&mut prefix, first);
                        }
                    }
                    other => push_value_capped(&mut prefix, other),
                }
            }
        }
        _ => return None,
    }

    if prefix.trim().is_empty() {
        None
    } else {
        Some(format!("prefix:{route_pattern}:{prefix}"))
    }
}

fn pick_least_in_flight<'a>(pool: &[&'a Upstream]) -> Option<&'a Upstream> {
    let least = pool
        .iter()
        .map(|u| u.in_flight.load(Ordering::SeqCst))
        .min()?;
    let tied: Vec<&Upstream> = pool
        .iter()
        .copied()
        .filter(|u| u.in_flight.load(Ordering::SeqCst) == least)
        .collect();
    tied.choose(&mut rand::rng()).copied()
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

    // 2. Select a realtime-capable local endpoint. A conversation never lands on a
    //    transcript-only model; a transcription may use either kind.
    let query = req.uri().query().unwrap_or("");
    let model = query_param(query, "model");
    let intent = query_param(query, "intent");
    let conversation = intent.as_deref() == Some("conversation");
    let candidates: Vec<Upstream> = ctx
        .route
        .endpoints()
        .await
        .into_iter()
        .filter(|ep| card_flag(ep, "realtime") && (!conversation || conversation_capable(ep)))
        .collect();

    if candidates.is_empty() {
        let error = if conversation {
            "no running conversation instance"
        } else {
            "no running realtime instance"
        };
        return json_response(StatusCode::SERVICE_UNAVAILABLE, &json!({ "error": error }));
    }

    // Without a model, transcription keeps defaulting to the transcript-only models that
    // existed before live instances.
    let transcript_only: Vec<Upstream> = candidates
        .iter()
        .filter(|ep| !conversation_capable(ep))
        .cloned()
        .collect();
    let pool = if model.is_none()
        && intent.as_deref() == Some("transcription")
        && !transcript_only.is_empty()
    {
        &transcript_only
    } else {
        &candidates
    };
    let affinity_key = extract_affinity_key("/v1/realtime", req.headers(), None);
    let Some(chosen) = resolve_local(
        pool,
        model.as_deref(),
        &ctx.health,
        affinity_key.as_deref(),
        Instant::now(),
    )
    .cloned() else {
        return model_not_found_response(pool, &[]);
    };

    // 3. Build upstream WebSocket upgrade request.
    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/v1/realtime");
    // The HTTP/1 connection goes directly to the engine, which routes origin-form targets.
    let rewritten_protocols = rewrite_ws_protocols(req.headers());
    let mut up_builder = Request::builder().method(Method::GET).uri(path_and_query);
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
        if let Ok(host_val) = HeaderValue::from_str(&chosen.authority) {
            headers.insert(HOST, host_val);
        }
        if let Ok(auth_val) = HeaderValue::from_str(&format!("Bearer {}", chosen.bearer)) {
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
    let req_start_epoch_ms = now_epoch_ms();
    if let Some(ref donate) = ctx.donate {
        donate.mark_busy();
    }
    let in_flight_guard = ctx
        .idle
        .begin()
        .count_upstream(Some(Arc::clone(&chosen.in_flight)));

    let connect_fut = TcpStream::connect(chosen.authority.as_str());
    let connect_res = if !ctx.retry_policy.connect_timeout.is_zero() {
        match tokio::time::timeout(ctx.retry_policy.connect_timeout, connect_fut).await {
            Ok(res) => res.ok(),
            Err(_) => None,
        }
    } else {
        connect_fut.await.ok()
    };
    let Some(stream) = connect_res else {
        ctx.health
            .record_failure(&chosen.instance_id, &ctx.retry_policy, Instant::now());
        drop(in_flight_guard);
        let elapsed = start_instant.elapsed().as_millis() as u64;
        if chosen.meter {
            ctx.metrics
                .end_request(
                    &chosen.instance_id,
                    "/v1/realtime",
                    502,
                    elapsed,
                    None,
                    key_id.as_deref(),
                    now_epoch_ms(),
                )
                .await;
        }
        return json_response(
            StatusCode::BAD_GATEWAY,
            &json!({"error": "upstream unavailable"}),
        );
    };

    let (mut sender, conn) = match hyper::client::conn::http1::handshake(TokioIo::new(stream)).await
    {
        Ok(pair) => pair,
        Err(_) => {
            ctx.health
                .record_failure(&chosen.instance_id, &ctx.retry_policy, Instant::now());
            drop(in_flight_guard);
            let elapsed = start_instant.elapsed().as_millis() as u64;
            if chosen.meter {
                ctx.metrics
                    .end_request(
                        &chosen.instance_id,
                        "/v1/realtime",
                        502,
                        elapsed,
                        None,
                        key_id.as_deref(),
                        now_epoch_ms(),
                    )
                    .await;
            }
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
            ctx.health
                .record_failure(&chosen.instance_id, &ctx.retry_policy, Instant::now());
            drop(in_flight_guard);
            let elapsed = start_instant.elapsed().as_millis() as u64;
            if chosen.meter {
                ctx.metrics
                    .end_request(
                        &chosen.instance_id,
                        "/v1/realtime",
                        502,
                        elapsed,
                        None,
                        key_id.as_deref(),
                        now_epoch_ms(),
                    )
                    .await;
            }
            return json_response(
                StatusCode::BAD_GATEWAY,
                &json!({"error": "upstream unavailable"}),
            );
        }
    };

    // 4. Non-101 relayed as normal response.
    let status = upstream_resp.status();
    if is_retryable_status(status) {
        ctx.health
            .record_failure(&chosen.instance_id, &ctx.retry_policy, Instant::now());
    } else {
        ctx.health.record_success(&chosen.instance_id);
    }
    if status != StatusCode::SWITCHING_PROTOCOLS {
        let (resp_parts, resp_body) = upstream_resp.into_parts();
        let tracked = MetricsTrackingBody {
            inner: resp_body,
            metrics: Arc::clone(&ctx.metrics),
            meter: chosen.meter,
            instance_id: chosen.instance_id,
            route: "/v1/realtime".to_string(),
            key_id,
            status: status.as_u16(),
            started_at: start_instant,
            req_start_epoch_ms,
            track_streaming_metrics: false,
            first_byte_ms: None,
            sse_pending: Vec::new(),
            busy_started: false,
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
    let meter = chosen.meter;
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
        if meter {
            metrics
                .end_request(
                    &instance_id,
                    "/v1/realtime",
                    101,
                    duration_ms,
                    None,
                    key_id.as_deref(),
                    now_epoch_ms(),
                )
                .await;
        }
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

enum ForwardBody {
    Buffered(Bytes),
    Streaming(Option<ProxyBody>),
}

impl ForwardBody {
    fn is_replayable(&self) -> bool {
        matches!(self, Self::Buffered(_))
    }

    fn take_body(&mut self) -> Option<ProxyBody> {
        match self {
            Self::Buffered(bytes) => Some(full_body(bytes.clone())),
            Self::Streaming(opt) => opt.take(),
        }
    }
}

struct SelectedTarget {
    target: Target,
    /// Resolved local model name when targeting a local/cluster upstream (enables failover).
    local_model: Option<String>,
    /// Extracted session/prompt-prefix affinity key for deterministic sticky failover.
    affinity_key: Option<String>,
    body: ForwardBody,
}

#[allow(clippy::too_many_arguments)]
async fn select_target(
    parts: &http::request::Parts,
    incoming_body: ProxyBody,
    route_pattern: &str,
    local_candidates: &[Upstream],
    remote_routes: &[RouterRoute],
    router_key: Option<&str>,
    health: &UpstreamHealth,
    max_multipart_body_bytes: usize,
) -> Result<SelectedTarget, Response<ProxyBody>> {
    // 1. Extract requested model and optional cache-affinity key from headers, query, multipart, or JSON body.
    let (maybe_model, maybe_affinity, replay_body): (Option<String>, Option<String>, ForwardBody) =
        if let Some(query) = parts.uri.query()
            && let Some(model) = query_param(query, "model")
        {
            let body = if parts.method == Method::GET || parts.method == Method::HEAD {
                ForwardBody::Buffered(Bytes::new())
            } else {
                ForwardBody::Streaming(Some(incoming_body))
            };
            let affinity = extract_affinity_key(route_pattern, &parts.headers, None);
            (Some(model), affinity, body)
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
                // Buffers multipart up to the configured limit to extract the `model` field.
                let bytes = read_limited_body(incoming_body, max_multipart_body_bytes).await?;
                let model = extract_multipart_model(content_type, bytes.clone()).await;
                let affinity = extract_affinity_key(route_pattern, &parts.headers, None);
                (model, affinity, ForwardBody::Buffered(bytes))
            } else if parts.method == Method::GET || parts.method == Method::HEAD {
                let affinity = extract_affinity_key(route_pattern, &parts.headers, None);
                (None, affinity, ForwardBody::Buffered(Bytes::new()))
            } else if content_type.to_ascii_lowercase().starts_with("image/") {
                // Raw image payload cannot carry a JSON `model` field; avoid buffering/parsing it.
                let affinity = extract_affinity_key(route_pattern, &parts.headers, None);
                (None, affinity, ForwardBody::Streaming(Some(incoming_body)))
            } else {
                // JSON body up to 64 MiB.
                let bytes = read_limited_body(incoming_body, MAX_JSON_BODY_BYTES).await?;
                let parsed = serde_json::from_slice::<Value>(&bytes).ok();
                let model = parsed
                    .as_ref()
                    .and_then(|v| v.get("model").and_then(|m| m.as_str()).map(str::to_string));
                let affinity = extract_affinity_key(route_pattern, &parts.headers, parsed.as_ref());
                (model, affinity, ForwardBody::Buffered(bytes))
            }
        };

    let now = Instant::now();

    // 2. Resolve against local candidates first, then remote LAN routes.
    if let Some(model) = maybe_model {
        if let Some(ep) = resolve_local(
            local_candidates,
            Some(&model),
            health,
            maybe_affinity.as_deref(),
            now,
        ) {
            return Ok(SelectedTarget {
                target: local_target(ep),
                local_model: Some(ep.model_name.clone()),
                affinity_key: maybe_affinity,
                body: replay_body,
            });
        }
        if let Some(key) = router_key
            && let Some(route) = remote_routes.iter().find(|r| r.model == model)
        {
            return Ok(SelectedTarget {
                target: Target {
                    authority: route.addr.clone(),
                    bearer: key.to_string(),
                    instance_id: None,
                    in_flight: None,
                    meter: false,
                },
                local_model: None,
                affinity_key: None,
                body: replay_body,
            });
        }
        return Err(model_not_found_response(local_candidates, remote_routes));
    }

    // Adding a streaming model should not change the default for existing file clients.
    if parts.uri.path() == "/v1/audio/transcriptions" {
        let mut files = local_candidates
            .iter()
            .filter(|ep| !card_flag(ep, "realtime"));
        if let Some(first) = files.next()
            && files.all(|ep| ep.model_name == first.model_name)
            && let Some(ep) = pick_upstream_with_health(
                local_candidates,
                &first.model_name,
                health,
                &[],
                maybe_affinity.as_deref(),
                now,
            )
        {
            return Ok(SelectedTarget {
                target: local_target(ep),
                local_model: Some(ep.model_name.clone()),
                affinity_key: maybe_affinity,
                body: replay_body,
            });
        }
    }
    // No model specified in request: unambiguous when every local candidate serves one model.
    let voice_write = is_voice_write(&parts.method, parts.uri.path());
    if let Some(ep) = resolve_local(
        local_candidates,
        None,
        health,
        maybe_affinity.as_deref(),
        now,
    ) && !(voice_write && ep.workload != "speech")
    {
        return Ok(SelectedTarget {
            target: local_target(ep),
            local_model: Some(ep.model_name.clone()),
            affinity_key: maybe_affinity,
            body: replay_body,
        });
    }
    if local_candidates.is_empty()
        && remote_routes.len() == 1
        && !voice_write
        && let Some(key) = router_key
    {
        return Ok(SelectedTarget {
            target: Target {
                authority: remote_routes[0].addr.clone(),
                bearer: key.to_string(),
                instance_id: None,
                in_flight: None,
                meter: false,
            },
            local_model: None,
            affinity_key: None,
            body: replay_body,
        });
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
            return field
                .text()
                .await
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
        }
    }
    None
}

fn model_not_found_response(
    local_candidates: &[Upstream],
    remote_routes: &[RouterRoute],
) -> Response<ProxyBody> {
    let mut models: Vec<&str> = Vec::new();
    for name in local_candidates.iter().map(|c| c.model_name.as_str()) {
        if !models.contains(&name) {
            models.push(name);
        }
    }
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

fn build_upstream_request(
    target: &Target,
    parts: &http::request::Parts,
    body: ProxyBody,
) -> Result<Request<ProxyBody>, Response<ProxyBody>> {
    let path_and_query = parts
        .uri
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/");
    let upstream_uri_str = format!("http://{}{}", target.authority, path_and_query);
    let Ok(upstream_uri) = upstream_uri_str.parse::<Uri>() else {
        return Err(json_response(
            StatusCode::BAD_GATEWAY,
            &json!({"error": "bad upstream uri"}),
        ));
    };

    let is_remote = target.instance_id.is_none();
    let mut req_builder = Request::builder()
        .method(parts.method.clone())
        .uri(upstream_uri);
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

    req_builder.body(body).map_err(|_| {
        json_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &json!({"error": "failed to build upstream request"}),
        )
    })
}

async fn forward_to_upstream(
    ctx: ProxyContext,
    selected: SelectedTarget,
    local_candidates: &[Upstream],
    route_pattern: String,
    key_id: Option<String>,
    parts: http::request::Parts,
) -> Response<ProxyBody> {
    let SelectedTarget {
        mut target,
        local_model,
        affinity_key,
        mut body,
    } = selected;

    // Remote LAN router forwarding: 3 s connect timeout, 502 on error, no local metrics.
    if target.instance_id.is_none() {
        let Some(req_body) = body.take_body() else {
            return json_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &json!({"error": "missing request body"}),
            );
        };
        let upstream_req = match build_upstream_request(&target, &parts, req_body) {
            Ok(req) => req,
            Err(resp) => return resp,
        };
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

    let mut tried: Vec<String> = Vec::new();
    let mut retries_used: usize = 0;

    loop {
        let instance_id = target.instance_id.clone().unwrap();
        tried.push(instance_id.clone());
        let Some(req_body) = body.take_body() else {
            return json_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &json!({"error": "missing request body"}),
            );
        };
        let upstream_req = match build_upstream_request(&target, &parts, req_body) {
            Ok(req) => req,
            Err(resp) => return resp,
        };

        let meter = target.meter;
        let start_instant = Instant::now();
        let req_start_epoch_ms = now_epoch_ms();
        if let Some(ref donate) = ctx.donate {
            donate.mark_busy();
        }
        let in_flight_guard = ctx.idle.begin().count_upstream(target.in_flight.take());

        let upstream_resp = match ctx.client.request(upstream_req).await {
            Ok(resp) => resp,
            Err(_) => {
                drop(in_flight_guard);
                let now = Instant::now();
                ctx.health
                    .record_failure(&instance_id, &ctx.retry_policy, now);
                if retries_used < ctx.retry_policy.max_retries
                    && body.is_replayable()
                    && let Some(model) = local_model.as_deref()
                    && let Some(next_ep) = pick_upstream_with_health(
                        local_candidates,
                        model,
                        &ctx.health,
                        &tried,
                        affinity_key.as_deref(),
                        now,
                    )
                {
                    retries_used += 1;
                    target = local_target(next_ep);
                    continue;
                }
                let elapsed = start_instant.elapsed().as_millis() as u64;
                if meter {
                    ctx.metrics
                        .end_request(
                            &instance_id,
                            &route_pattern,
                            502,
                            elapsed,
                            None,
                            key_id.as_deref(),
                            now_epoch_ms(),
                        )
                        .await;
                }
                return json_response(
                    StatusCode::BAD_GATEWAY,
                    &json!({"error": "upstream unavailable"}),
                );
            }
        };

        let status = upstream_resp.status();
        if is_retryable_status(status) {
            let now = Instant::now();
            ctx.health
                .record_failure(&instance_id, &ctx.retry_policy, now);
            if ctx.retry_policy.retry_5xx
                && retries_used < ctx.retry_policy.max_retries
                && body.is_replayable()
                && let Some(model) = local_model.as_deref()
                && let Some(next_ep) = pick_upstream_with_health(
                    local_candidates,
                    model,
                    &ctx.health,
                    &tried,
                    affinity_key.as_deref(),
                    now,
                )
            {
                drop(upstream_resp);
                drop(in_flight_guard);
                retries_used += 1;
                target = local_target(next_ep);
                continue;
            }
        } else {
            ctx.health.record_success(&instance_id);
        }

        let status_u16 = status.as_u16();
        let (resp_parts, resp_body) = upstream_resp.into_parts();
        let is_streaming = is_sse_content_type(&resp_parts.headers);
        let is_gen_2xx = ctx.is_generation(&route_pattern) && (200..=299).contains(&status_u16);

        if meter && is_gen_2xx && !is_streaming {
            let headers_epoch_ms =
                req_start_epoch_ms.saturating_add(start_instant.elapsed().as_millis() as u64);
            ctx.metrics.record_busy_interval_sync(
                &instance_id,
                req_start_epoch_ms,
                headers_epoch_ms,
            );
        }

        let tracked = MetricsTrackingBody {
            inner: resp_body,
            metrics: Arc::clone(&ctx.metrics),
            meter,
            instance_id,
            route: route_pattern,
            key_id,
            status: status_u16,
            started_at: start_instant,
            req_start_epoch_ms,
            track_streaming_metrics: is_gen_2xx && is_streaming,
            first_byte_ms: None,
            sse_pending: Vec::new(),
            busy_started: false,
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
}

const MAX_SSE_PRE_TOKEN_LINE_BYTES: usize = 64 * 1024;

/// Returns true when an SSE `data:` JSON payload carries an actual generated token or terminal
/// completion signal, skipping pre-prefill metadata frames (`role: assistant` with empty content,
/// Anthropic `message_start`/`content_block_start`/`ping`, Responses `response.created` etc.).
fn sse_data_has_token(route: &str, payload: &str) -> bool {
    let trimmed = payload.trim();
    if trimmed.is_empty() || trimmed == "[DONE]" {
        return false;
    }
    let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
        return true;
    };
    match route {
        "/v1/chat/completions" => {
            let Some(choices) = val.get("choices").and_then(Value::as_array) else {
                return true;
            };
            choices.iter().any(|choice| {
                if choice.get("finish_reason").is_some_and(|f| !f.is_null()) {
                    return true;
                }
                let Some(delta) = choice.get("delta") else {
                    return false;
                };
                let non_empty_str = |k: &str| {
                    delta
                        .get(k)
                        .and_then(Value::as_str)
                        .is_some_and(|s| !s.is_empty())
                };
                non_empty_str("content")
                    || non_empty_str("reasoning_content")
                    || non_empty_str("reasoning")
                    || delta
                        .get("tool_calls")
                        .and_then(Value::as_array)
                        .is_some_and(|arr| !arr.is_empty())
            })
        }
        "/v1/completions" => {
            let Some(choices) = val.get("choices").and_then(Value::as_array) else {
                return true;
            };
            choices.iter().any(|choice| {
                choice
                    .get("text")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty())
                    || choice.get("finish_reason").is_some_and(|f| !f.is_null())
            })
        }
        "/v1/messages" => !matches!(
            val.get("type").and_then(Value::as_str),
            Some("message_start" | "content_block_start" | "ping")
        ),
        "/v1/responses" => !matches!(
            val.get("type").and_then(Value::as_str),
            Some(
                "response.created"
                    | "response.in_progress"
                    | "response.output_item.added"
                    | "response.content_part.added",
            )
        ),
        _ => true,
    }
}

struct MetricsTrackingBody {
    inner: Incoming,
    metrics: Arc<MetricsStore>,
    meter: bool,
    instance_id: String,
    route: String,
    key_id: Option<String>,
    status: u16,
    started_at: Instant,
    req_start_epoch_ms: u64,
    track_streaming_metrics: bool,
    first_byte_ms: Option<u64>,
    sse_pending: Vec<u8>,
    busy_started: bool,
    finished: bool,
    _in_flight: Option<InFlightGuard>,
}

impl MetricsTrackingBody {
    fn observe_sse_chunk(&mut self, data: &[u8]) -> bool {
        for &b in data {
            if b == b'\n' {
                let line = std::str::from_utf8(&self.sse_pending)
                    .unwrap_or("")
                    .trim_end_matches('\r');
                let found = line
                    .strip_prefix("data:")
                    .is_some_and(|payload| sse_data_has_token(&self.route, payload));
                self.sse_pending.clear();
                if found {
                    return true;
                }
            } else {
                self.sse_pending.push(b);
                if self.sse_pending.len() >= MAX_SSE_PRE_TOKEN_LINE_BYTES {
                    self.sse_pending.clear();
                    return true;
                }
            }
        }
        false
    }
}

impl MetricsTrackingBody {
    fn finish(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        self._in_flight = None;
        if !self.meter {
            return;
        }
        let total_ms = self.started_at.elapsed().as_millis() as u64;
        let now_ms = self.req_start_epoch_ms.saturating_add(total_ms);
        if self.busy_started {
            self.metrics.end_busy_sync(&self.instance_id, now_ms);
            self.busy_started = false;
        }
        let ttfb_ms = if self.track_streaming_metrics {
            self.first_byte_ms
        } else {
            None
        };
        self.metrics.end_request_sync(
            &self.instance_id,
            &self.route,
            self.status,
            total_ms,
            ttfb_ms,
            self.key_id.as_deref(),
            now_ms,
        );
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
                if this.first_byte_ms.is_none()
                    && let Some(data) = frame.data_ref()
                    && !data.is_empty()
                {
                    let triggered = if this.track_streaming_metrics {
                        this.observe_sse_chunk(data)
                    } else {
                        true
                    };
                    if triggered {
                        let first_ms = this.started_at.elapsed().as_millis() as u64;
                        this.first_byte_ms = Some(first_ms);
                        this.sse_pending = Vec::new();
                        if this.meter && this.track_streaming_metrics {
                            let frame_epoch_ms = this.req_start_epoch_ms.saturating_add(first_ms);
                            this.metrics
                                .begin_busy_sync(&this.instance_id, frame_epoch_ms);
                            this.busy_started = true;
                        }
                    }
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

fn endpoint_card(ep: Upstream) -> Value {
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

/// The first non-empty value of `key` in a query string, percent-decoded.
fn query_param(query: &str, key: &str) -> Option<String> {
    query.split('&').find_map(|pair| {
        let (k, v) = pair.split_once('=')?;
        (k == key && !v.is_empty()).then(|| percent_decode(v))
    })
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

#[cfg(test)]
mod tests {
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
    async fn select_target_prefers_least_in_flight_replica() {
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

    /// Echoes the GET request line or `<tag>:<body bytes received>` for uploads.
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
    async fn diarize_routes_to_realtime_diarizer_and_standard_workload_by_model() {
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
                // Realtime without diarize and a plain ASR model never serve /v1/diarize.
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
    async fn file_transcription_prefers_file_models_but_allows_explicit_streaming_asr() {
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
    async fn diarize_requires_api_key_off_loopback() {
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
    async fn realtime_matches_model_and_forwards_origin_form_with_query() {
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

    /// A route the installed engine adds reaches its workload with no cli change.
    #[tokio::test]
    async fn engine_route_table_routes_new_workloads() {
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
    async fn realtime_conversation_needs_a_conversation_instance() {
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

        // Transcription keeps its legacy default, and may also name the live model.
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

        // Engines that predate the `conversation` flag mark live instances with `realtime` only.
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
    async fn live_instances_serve_chat_and_speech_by_capability() {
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
        // A chat-only live instance has no voices; no model is ambiguous.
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

        // Voice changes name their model, and never default onto a live instance.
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
    async fn voices_with_a_model_never_fall_back_to_a_lone_instance() {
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
        // The right name, and no name on a plain speech model, still reach the lone instance.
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

        // A sole conversation model does not absorb an unknown realtime name either.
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
    async fn conversation_and_voices_require_api_key_off_loopback() {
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
    fn resolve_local_replicas_vs_names() {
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
    async fn proxy_metrics_ttfb_and_busy_exclude_non_streaming_errors_and_prefill() {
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
                        // Send SSE headers immediately, simulate 150ms prefill before 1st chunk,
                        // then 70ms decode before 2nd chunk and EOF.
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

        // 1. Non-streaming JSON 200 on generation route: busy_ms tracked, ttfb_hist NOT populated.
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

        // 2. Streaming SSE 200 on generation route: ttfb_hist populated, prefill excluded from busy_ms.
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
        // TTFT ~150ms should fall in the 250ms bucket (index 3) or higher, not <=100ms.
        assert_eq!(
            p_sse.buckets[0].routes[0].ttfb_hist[..3]
                .iter()
                .sum::<u64>(),
            0
        );

        // 3. 5xx and 4xx errors must NOT populate ttfb_hist or busy_ms.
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
    async fn proxy_metrics_skips_pre_prefill_sse_role_and_message_start_frames() {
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
                            .write_all(
                                format!("{:x}\r\n{}\r\n0\r\n\r\n", done.len(), done).as_bytes(),
                            )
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
                            .write_all(
                                format!("{:x}\r\n{}\r\n0\r\n\r\n", stop.len(), stop).as_bytes(),
                            )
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
    fn advertised_route_matches_exact_and_subpath_and_blocks_reserved() {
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
    async fn proxy_routes_dynamic_workload_via_advertised_model_card_routes() {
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
        let resp_404 =
            handle_request(ctx.clone(), "127.0.0.1:12345".parse().unwrap(), req_404).await;
        assert_eq!(resp_404.status(), StatusCode::NOT_FOUND);

        // Advertised `/v1/rerank` routes to the upstream without any static match_workload_route entry.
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
    fn health_cooldown_skips_unhealthy_and_fails_open_when_all_cooled_down() {
        let health = UpstreamHealth::default();
        let policy = RetryPolicy {
            unhealthy_threshold: 2,
            cooldown: Duration::from_secs(30),
            ..Default::default()
        };
        let t0 = Instant::now();
        let replicas = [upstream("r0", 0), upstream("r1", 5)];

        // One failure is below threshold: r0 is still healthy and preferred over busier r1.
        health.record_failure("r0", &policy, t0);
        assert!(health.is_healthy("r0", t0));
        assert_eq!(
            pick_upstream_with_health(&replicas, "m", &health, &[], None, t0)
                .unwrap()
                .instance_id,
            "r0"
        );

        // Second consecutive failure puts r0 into cooldown: r1 is selected despite higher load.
        health.record_failure("r0", &policy, t0);
        assert!(!health.is_healthy("r0", t0));
        assert_eq!(
            pick_upstream_with_health(&replicas, "m", &health, &[], None, t0)
                .unwrap()
                .instance_id,
            "r1"
        );

        // If r1 also enters cooldown later, fail-open picks r0 (soonest cooldown expiry).
        let t1 = t0 + Duration::from_secs(5);
        health.record_failure("r1", &policy, t1);
        health.record_failure("r1", &policy, t1);
        assert_eq!(
            pick_upstream_with_health(&replicas, "m", &health, &[], None, t1)
                .unwrap()
                .instance_id,
            "r0"
        );

        // After r0's cooldown elapses, it is healthy again; a success resets failure state.
        let t_after = t0 + Duration::from_secs(31);
        assert!(health.is_healthy("r0", t_after));
        health.record_success("r1");
        assert!(health.is_healthy("r1", t1));
    }

    #[tokio::test]
    async fn proxy_fails_over_on_connect_error_and_503_and_cools_down_bad_replica() {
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

        // 1. Dead replica (preferred by lower in_flight) + 503 replica -> fails over to ok replica.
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

        // 2. Both dead and bad503 hit threshold=1 and are now in cooldown; next request goes straight to ok.
        let resp2 = handle_request(ctx.clone(), peer, chat_req()).await;
        let (status2, _) = drain_response(resp2).await;
        assert_eq!(status2, StatusCode::OK);
        assert_eq!(bad503_hits.load(Ordering::SeqCst), 1);
        assert_eq!(ok_hits.load(Ordering::SeqCst), 2);

        // 3. With max_retries=0, dead replica is NOT retried and returns 502.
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
    async fn proxy_enforces_configured_multipart_body_limit() {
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
                .with_max_multipart_body_bytes(0)
                .max_multipart_body_bytes,
            DEFAULT_MAX_MULTIPART_BODY_BYTES
        );

        let peer: SocketAddr = "127.0.0.1:12345".parse().unwrap();

        // Limit smaller than multipart body returns 413 Payload Too Large.
        let small = base.clone().with_max_multipart_body_bytes(256);
        let resp_413 = handle_request(small, peer, make_req()).await;
        assert_eq!(resp_413.status(), StatusCode::PAYLOAD_TOO_LARGE);

        // Limit larger than multipart body forwards cleanly.
        let large = base.with_max_multipart_body_bytes(mp.len() + 64);
        let resp_200 = handle_request(large, peer, make_req()).await;
        let (status, _) = drain_response(resp_200).await;
        assert_eq!(status, StatusCode::OK);

        server.abort();
    }

    #[test]
    fn sticky_rendezvous_pins_sessions_spills_on_overload_and_skips_unhealthy() {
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

        // Same key always lands on the exact same replica across repeated calls and permutations.
        let primary =
            pick_upstream_with_health(&replicas, "m", &health, &[], Some("hdr:sess-42"), now)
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
        let spilled =
            pick_upstream_with_health(&replicas, "m", &health, &[], Some("hdr:sess-42"), now)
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

        // Placing primary into health cooldown also fails over deterministically to the 2nd HRW replica.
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
    async fn sticky_select_target_keeps_multi_turn_conversations_on_same_replica() {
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

        // 1. Multi-turn OpenAI chat completions stay pinned via system + first user message.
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
                    {"role": "user", "content": "What about caching headers?"}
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

        // 3. Explicit prompt_cache_key and x-session-id override prompt text and pin deterministically.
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
}
