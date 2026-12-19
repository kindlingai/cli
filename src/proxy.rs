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
const DEFAULT_MAX_MULTIPART_BODY_BYTES: usize = 100 * 1024 * 1024;
const REMOTE_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
/// Max in-flight skew before a sticky session spills over.
const STICKY_OVERLOAD_SKEW: usize = 4;
/// Max prefix bytes hashed for an automatic affinity key.
const AFFINITY_PREFIX_MAX_BYTES: usize = 4096;
const DEFAULT_MAX_RETRIES: usize = 2;
const DEFAULT_UNHEALTHY_THRESHOLD: u32 = 3;
const DEFAULT_COOLDOWN_SECS: u64 = 30;
const DEFAULT_CONNECT_TIMEOUT_SECS: u64 = 5;
const HEADER_FORWARDED: &str = "x-kindling-forwarded";
const WS_API_KEY_PREFIX: &str = "openai-insecure-api-key.";

/// Upstream retry, failover, and passive replica health policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Max failovers onto other replicas. `0` disables retries.
    pub max_retries: usize,
    /// Also retry upstream `502`/`503`/`504`, not just transport errors.
    pub retry_5xx: bool,
    /// Consecutive retryable failures before cooldown (`0`: never).
    pub unhealthy_threshold: u32,
    /// How long a cooled-down replica is skipped.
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

    /// Records a retryable failure. Enters cooldown once `policy.unhealthy_threshold` is reached.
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

    /// Drops health entries for replicas gone from the routes.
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

/// Allowed portal origin. Debug builds honor `KINDLING_PORTAL_URL`.
pub fn portal_origin() -> String {
    let url = crate::portal_url();
    if let Ok(uri) = url.parse::<Uri>()
        && let (Some(scheme), Some(authority)) = (uri.scheme_str(), uri.authority())
    {
        return format!("{scheme}://{authority}");
    }
    crate::DEFAULT_PORTAL_URL.to_string()
}

/// True when `bind` parses as a loopback IP address.
pub fn is_loopback_bind(bind: &str) -> bool {
    bind.trim()
        .parse::<IpAddr>()
        .is_ok_and(|ip| ip.is_loopback())
}

/// Client API key from bearer auth, `x-api-key` or WebSocket protocol.
fn extract_api_key(headers: &HeaderMap) -> Option<&str> {
    // `Authorization: Bearer`, scheme case-insensitive.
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
    // `openai-insecure-api-key.<token>` subprotocol entry.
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

/// Constant-time check of all keys, returning the matching `key_id`.
pub fn authenticate_key(headers: &HeaderMap, keys: &[DecodedApiKey]) -> Option<String> {
    let token = extract_api_key(headers)?;
    let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
    let mut matched: Option<&str> = None;
    // No early exit: timing must not leak matches.
    for key in keys {
        if bool::from(digest.ct_eq(&key.sha256)) {
            matched = Some(key.id.as_str());
        }
    }
    matched.map(str::to_string)
}

/// Tracks active inference requests and when one last ran.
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
    /// Also counts this request against one upstream until drop.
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
    /// Requests now forwarded here, shared across clones and calls.
    pub in_flight: Arc<AtomicUsize>,
    /// Record requests to this upstream in the `MetricsStore`.
    pub meter: bool,
    /// Cache-aware sticky routing across replicas of this model.
    pub sticky: bool,
}

/// The backends the proxy fronts: daemon supervisor or gateway pods.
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
struct SupervisorRouteTable {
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

/// `/kindling/status` data, present only when running inside the daemon.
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
    /// Fixed route table for tests. `None`: the engine's routes.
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

    /// Proxy over any [`RouteTable`], 404 on status without `status`.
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

    /// `(workload, route)` for a path, per the engine's route table.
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

    /// Caps buffered multipart bodies. Zero keeps the current limit.
    pub fn with_multipart_limit(mut self, max_bytes: usize) -> Self {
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
                // Release 127.0.0.1:P before binding 0.0.0.0:P, else EADDRINUSE.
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
                // Bind new before dropping old. The port may be taken.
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
fn is_sse_content_type(headers: &HeaderMap) -> bool {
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

    // 1. Control endpoint: non-loopback gets 404. Never CORS.
    if path == "/kindling/status" {
        let Some(provider) = ctx
            .status
            .as_ref()
            .filter(|_| peer_addr.ip().is_loopback() && method == Method::GET)
        else {
            return empty_response(StatusCode::NOT_FOUND);
        };
        // An unreadable token file leaves the daemon standalone.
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

    // Answer CORS preflight before API key auth (playground origins).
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

    // 3. API key enforcement (LAN) and attribution (all modes).
    let keys = ctx.route.decoded_api_keys().await;
    let key_id = authenticate_key(req.headers(), &keys);
    if !is_loopback_bind(&settings.bind) && key_id.is_none() {
        return empty_response(StatusCode::UNAUTHORIZED);
    }

    let is_forwarded = req.headers().contains_key(HEADER_FORWARDED);

    // 4. Model discovery from local instances and remote routes.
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

    // 6. Workload endpoints plus routes engines advertise on `/v1/models`.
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
        // Remote models answer chat. Their speech support is unadvertised.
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

    // Voice changes need a model unless defaulting to plain speech.
    let voice_write = is_voice_write(&parts.method, parts.uri.path());
    // A lone replica never absorbs an unknown voices model.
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

/// Voice uploads and deletions. Reads never match.
fn is_voice_write(method: &Method, path: &str) -> bool {
    (path == "/v1/audio/voices" || path.starts_with("/v1/audio/voices/"))
        && !matches!(*method, Method::GET | Method::HEAD)
}

/// `conversation` flag decides. Older cards: live with `realtime`.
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

/// Live models answer chat, plus speech if their card says.
fn serves_route(ep: &Upstream, workload: &str, route_pattern: &str) -> bool {
    // Streaming diarizing transcribers also answer `/v1/diarize`.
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

/// Whether the card's `routes` cover `path`, never reserved control paths.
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
        // Exact path or a `/` sub-path.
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

/// Healthy replica for `model` or the sole one, sticky-aware.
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
        // No model: only if all share one name.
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

/// Rendezvous hash, so separate gateway pods rank replicas identically.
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

/// Rendezvous or least-loaded healthy replica, else the soonest to recover.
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
        // Sticky: rendezvous with bounded load, else least in-flight.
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

    // All cooling down: fail open to the soonest to recover.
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

/// Affinity key: session headers, JSON fields, prompt prefix, then user.
fn extract_affinity_key(
    route_pattern: &str,
    headers: &HeaderMap,
    json_body: Option<&Value>,
) -> Option<String> {
    // 1. Session headers.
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

    // 2. Explicit JSON fields.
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

    // 3. Prompt prefix, on generation routes.
    if let Some(prefix) = extract_prompt_prefix_fingerprint(route_pattern, body) {
        return Some(prefix);
    }

    // 4. User identifier.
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

/// Hashes system context and first turn, stable across follow-ups.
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

    // 1. If Origin is present, it must match the portal.
    if let Some(origin_val) = req.headers().get(ORIGIN) {
        let allowed = portal_origin();
        if origin_val.to_str().ok() != Some(allowed.as_str()) {
            return json_response(StatusCode::FORBIDDEN, &json!({"error": "forbidden origin"}));
        }
    }

    // 2. Pick a local endpoint. Conversations never get transcript-only models.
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

    // Without a model, prefer transcript-only models, the older default.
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
    // The engine routes origin-form targets on this direct connection.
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

    // 5. Bridge the upgrade both ways, record metrics on close.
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
    /// Resolved model name for local/cluster targets (enables failover).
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
    // 1. Extract the requested model and optional affinity key.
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
                // Buffer multipart, up to the limit, to read `model`.
                let bytes = read_limited_body(incoming_body, max_multipart_body_bytes).await?;
                let model = extract_multipart_model(content_type, bytes.clone()).await;
                let affinity = extract_affinity_key(route_pattern, &parts.headers, None);
                (model, affinity, ForwardBody::Buffered(bytes))
            } else if parts.method == Method::GET || parts.method == Method::HEAD {
                let affinity = extract_affinity_key(route_pattern, &parts.headers, None);
                (None, affinity, ForwardBody::Buffered(Bytes::new()))
            } else if content_type.to_ascii_lowercase().starts_with("image/") {
                // Raw images lack a `model` field, so skip buffering.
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

    // Streaming models must not change existing file clients' default.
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
    // No model given is unambiguous if local replicas share one.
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

    // LAN forwarding: 3s connect, 502 on error, no metrics.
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

/// True when an SSE payload carries a token or completion.
fn sse_data_has_token(route: &str, payload: &str) -> bool {
    let trimmed = payload.trim();
    if trimmed.is_empty() || trimmed == "[DONE]" {
        return false;
    }
    let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
        return true;
    };
    // Pre-prefill metadata frames do not count as tokens.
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

/// First non-empty value of `key` in a query, percent-decoded.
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
mod proxy_test;
