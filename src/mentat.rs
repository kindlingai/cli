use crate::components::{COMPONENT_MENTAT, ComponentError, latest_installed_component_bin};
use crate::donate::{ComponentResolver, DefaultComponentResolver};
use crate::loader::IfaceProvider;
use crate::net::{Interface, interfaces, is_ip_in_local_networks};
use crate::paths::{Paths, read_trimmed_secret, write_atomic};
use crate::proto::{DesiredMentat, MentatStatus};
use crate::supervisor::{open_truncated_log, terminate_child_with_grace};
use anyhow::{Context, Result, bail};
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use rand::RngCore;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::VecDeque;
use std::fs;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::process::Command;
use tokio::sync::{Mutex, RwLock, watch};
use tokio::task::JoinHandle;

pub const DEFAULT_MENTAT_VERSION: &str = "0.28.0";
pub const DEFAULT_MENTAT_PORT: u16 = 6379;
pub const DEFAULT_MENTAT_HTTP_PORT: u16 = 6380;
pub const DEFAULT_MENTAT_ROUTER_PORT: u16 = 6381;
pub const DEFAULT_MENTAT_UNIVERSE: &str = "default";
pub const MENTAT_BIN_ENV: &str = "KINDLING_MENTAT_BIN";

const MENTAT_STOP_GRACE: Duration = Duration::from_secs(10);
const CRASH_WINDOW: Duration = Duration::from_secs(600);
const CRASH_BACKOFF_SECS: [u64; 5] = [2, 4, 8, 16, 32];
const MAX_CRASHES_IN_WINDOW: usize = 6;
const HTTP_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MentatState {
    Off,
    Starting,
    Running,
    Unsupported,
    Error,
}

impl MentatState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Starting => "starting",
            Self::Running => "running",
            Self::Unsupported => "unsupported",
            Self::Error => "error",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MentatEndpoints {
    pub bind: Ipv4Addr,
    pub port: u16,
    pub http_port: u16,
}

impl MentatEndpoints {
    pub fn control_addr(&self) -> String {
        format!("{}:{}", self.bind, self.port)
    }

    pub fn http_url(&self) -> String {
        format!("http://{}:{}", self.bind, self.http_port)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedMentatNetwork {
    pub bind: Ipv4Addr,
    pub port: u16,
    pub http_port: u16,
    pub peers: Vec<String>,
}

/// Returns true for private RFC 1918, RFC 6598 (CGNAT / overlay LAN), or RFC 3927 link-local IPv4s.
pub fn is_lan_ipv4(ip: Ipv4Addr) -> bool {
    ip.is_private()
        || ip.is_link_local()
        || (ip.octets()[0] == 100 && (ip.octets()[1] & 0xc0) == 64)
}

pub fn resolve_http_port(port: u16, http_port: Option<u16>) -> u16 {
    http_port.unwrap_or_else(|| if port == u16::MAX { port - 1 } else { port + 1 })
}

/// Validates that `bind` is a valid non-unspecified IPv4 address belonging to a local LAN
/// interface (or `127.0.0.1` when `allow_loopback` is true). Refuses `0.0.0.0`, public
/// non-local addresses, and addresses not configured on this host.
pub fn validate_mentat_bind_ip(
    bind: &str,
    ifaces: &[Interface],
    allow_loopback: bool,
) -> std::result::Result<Ipv4Addr, String> {
    let ip: Ipv4Addr = bind
        .trim()
        .parse()
        .map_err(|_| format!("invalid mentat bind IP `{bind}`"))?;
    if ip.is_unspecified() {
        return Err("mentat bind address must not be 0.0.0.0".to_string());
    }
    if ip.is_broadcast() || ip.is_multicast() {
        return Err(format!(
            "mentat bind address `{ip}` must be a unicast local address"
        ));
    }
    if ip.is_loopback() {
        if allow_loopback {
            return Ok(ip);
        }
        return Err(format!(
            "mentat bind address `{ip}` is loopback and not allowed in production"
        ));
    }

    let on_local_iface = ifaces.iter().any(|iface| {
        iface
            .addrs
            .iter()
            .any(|&(local_ip, prefix)| local_ip == ip && prefix < 32 && !local_ip.is_loopback())
    });
    if !on_local_iface {
        return Err(format!(
            "mentat bind address `{ip}` is not configured on any local network interface"
        ));
    }
    if !is_lan_ipv4(ip) {
        return Err(format!(
            "mentat bind address `{ip}` is a public address; bind a private LAN interface instead"
        ));
    }
    Ok(ip)
}

/// Filters peer entries to keep only valid IPv4 addresses lying inside a local interface subnet
/// (or loopback when `allow_loopback` is true). Drops malformed and off-network peers cleanly.
pub fn filter_mentat_peers(
    peers: &[String],
    default_port: u16,
    ifaces: &[Interface],
    allow_loopback: bool,
) -> Vec<String> {
    let mut filtered = Vec::new();
    for peer in peers {
        let trimmed = peer.trim();
        if trimmed.is_empty() {
            continue;
        }
        let parsed = if let Ok(addr) = trimmed.parse::<SocketAddrV4>() {
            Some(addr)
        } else if let Ok(ip) = trimmed.parse::<Ipv4Addr>() {
            Some(SocketAddrV4::new(ip, default_port))
        } else {
            None
        };
        let Some(addr) = parsed else {
            eprintln!("kindling: dropping invalid mentat peer `{peer}`");
            continue;
        };
        if addr.port() == 0 {
            eprintln!("kindling: dropping mentat peer with port 0 `{peer}`");
            continue;
        }
        let ip = *addr.ip();
        if ip.is_unspecified() || ip.is_broadcast() || ip.is_multicast() {
            eprintln!("kindling: dropping invalid mentat peer `{peer}`");
            continue;
        }
        if is_ip_in_local_networks(ip, ifaces) || (allow_loopback && ip.is_loopback()) {
            let formatted = addr.to_string();
            if !filtered.contains(&formatted) {
                filtered.push(formatted);
            }
        } else {
            eprintln!("kindling: dropping off-network mentat peer `{peer}`");
        }
    }
    filtered
}

/// Validates a `DesiredMentat` spec against host network interfaces and returns the
/// validated bind IP, ports, and filtered on-network peers.
pub fn validate_mentat_network(
    spec: &DesiredMentat,
    ifaces: &[Interface],
    allow_loopback: bool,
) -> std::result::Result<ValidatedMentatNetwork, String> {
    if spec.secret.trim().is_empty() {
        return Err("mentat secret must not be empty".to_string());
    }
    if spec.port == 0 {
        return Err("mentat port must be in 1..=65535".to_string());
    }
    let http_port = resolve_http_port(spec.port, spec.http_port);
    if http_port == 0 || http_port == spec.port {
        return Err(format!(
            "mentat http_port `{http_port}` must be non-zero and distinct from control port {}",
            spec.port
        ));
    }
    let bind = validate_mentat_bind_ip(&spec.bind, ifaces, allow_loopback)?;
    let peers = filter_mentat_peers(&spec.peers, spec.port, ifaces, allow_loopback);
    Ok(ValidatedMentatNetwork {
        bind,
        port: spec.port,
        http_port,
        peers,
    })
}

/// Picks the preferred local LAN IPv4 address for standalone `kindling mesh init`.
pub fn default_lan_bind_ip(ifaces: &[Interface]) -> Option<Ipv4Addr> {
    let mut fallback = None;
    for iface in ifaces {
        for &(ip, prefix) in &iface.addrs {
            if prefix >= 32 || ip.is_loopback() || !is_lan_ipv4(ip) {
                continue;
            }
            if iface.default_route {
                return Some(ip);
            }
            if fallback.is_none() {
                fallback = Some(ip);
            }
        }
    }
    fallback
}

/// Generates a random 256-bit (32-byte) lowercase hex mesh secret.
pub fn generate_mesh_secret() -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut raw = [0u8; 32];
    rand::rng().fill_bytes(&mut raw);
    let mut out = String::with_capacity(64);
    for b in raw {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// Atomically writes `<state>/mentat/secret` with mode `0600`.
pub fn write_mentat_secret(paths: &Paths, secret: &str) -> Result<PathBuf> {
    let trimmed = secret.trim();
    if trimmed.is_empty() {
        bail!("mentat secret must not be empty");
    }
    let path = paths.mentat_secret_file();
    write_atomic(&path, format!("{trimmed}\n").as_bytes(), true)?;
    Ok(path)
}

/// Removes `<state>/mentat/secret` and `head.json` when tearing down or revoking.
pub fn remove_mentat_secret(paths: &Paths) {
    let _ = fs::remove_file(paths.mentat_secret_file());
    let _ = fs::remove_file(paths.mentat_head_json_file());
}

/// Builds the exact `mentatd daemon` argv matching `kindlingai/mentat` v0.28.0.
/// Never places the mesh secret on argv (passed strictly via `MENTAT_SECRET_FILE`).
pub fn build_mentatd_daemon_args(
    bind: Ipv4Addr,
    port: u16,
    http_port: u16,
    head_json: &Path,
    peers: &[String],
) -> Vec<String> {
    let mut args = vec![
        "daemon".to_string(),
        "--port".to_string(),
        port.to_string(),
        "--http-port".to_string(),
        http_port.to_string(),
        "--node-ip".to_string(),
        bind.to_string(),
        "--head-json".to_string(),
        head_json.display().to_string(),
    ];
    if !peers.is_empty() {
        args.push("--peers".to_string());
        args.push(peers.join(","));
    }
    args
}

fn local_http_client() -> Client {
    Client::builder()
        .no_proxy()
        .timeout(HTTP_PROBE_TIMEOUT)
        .build()
        .unwrap_or_else(|_| Client::new())
}

pub async fn check_mentat_health(http_url: &str) -> bool {
    let url = format!("{}/healthz", http_url.trim_end_matches('/'));
    local_http_client()
        .get(&url)
        .send()
        .await
        .is_ok_and(|r| r.status().is_success())
}

pub async fn fetch_mentat_live_status(http_url: &str) -> Option<Value> {
    let url = format!("{}/status", http_url.trim_end_matches('/'));
    let resp = local_http_client().get(&url).send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    resp.json::<Value>().await.ok()
}

pub fn count_alive_peers(status: &Value) -> u32 {
    let Some(peers) = status.get("peers").and_then(Value::as_object) else {
        return 0;
    };
    peers
        .values()
        .filter(|row| row.get("alive").and_then(Value::as_bool).unwrap_or(true))
        .count() as u32
}

struct ActiveMentat {
    spec: DesiredMentat,
    stop_tx: watch::Sender<bool>,
    task: JoinHandle<()>,
}

pub struct MentatManager {
    paths: Paths,
    portal_url: String,
    backend: String,
    components: Arc<dyn ComponentResolver>,
    allow_loopback: bool,
    iface_provider: IfaceProvider,
    state: Arc<RwLock<MentatState>>,
    ever_configured: RwLock<bool>,
    endpoints: Arc<RwLock<Option<MentatEndpoints>>>,
    active: Mutex<Option<ActiveMentat>>,
}

impl MentatManager {
    pub fn new(paths: Paths, portal_url: String, backend: String) -> Arc<Self> {
        Self::with_deps(
            paths,
            portal_url,
            backend,
            Arc::new(DefaultComponentResolver),
            cfg!(debug_assertions),
            Arc::new(interfaces),
        )
    }

    pub fn with_deps(
        paths: Paths,
        portal_url: String,
        backend: String,
        components: Arc<dyn ComponentResolver>,
        allow_loopback: bool,
        iface_provider: IfaceProvider,
    ) -> Arc<Self> {
        Arc::new(Self {
            paths,
            portal_url: portal_url.trim_end_matches('/').to_string(),
            backend,
            components,
            allow_loopback,
            iface_provider,
            state: Arc::new(RwLock::new(MentatState::Off)),
            ever_configured: RwLock::new(false),
            endpoints: Arc::new(RwLock::new(None)),
            active: Mutex::new(None),
        })
    }

    pub fn mentat_dir(&self) -> PathBuf {
        self.paths.mentat_dir()
    }

    pub fn secret_file(&self) -> PathBuf {
        self.paths.mentat_secret_file()
    }

    pub async fn state(&self) -> MentatState {
        *self.state.read().await
    }

    pub async fn control_addr(&self) -> Option<String> {
        if *self.state.read().await != MentatState::Running {
            return None;
        }
        self.endpoints
            .read()
            .await
            .as_ref()
            .map(MentatEndpoints::control_addr)
    }

    pub async fn http_url(&self) -> Option<String> {
        if *self.state.read().await != MentatState::Running {
            return None;
        }
        self.endpoints
            .read()
            .await
            .as_ref()
            .map(MentatEndpoints::http_url)
    }

    pub async fn status(&self) -> Option<MentatStatus> {
        let state = *self.state.read().await;
        let ever = *self.ever_configured.read().await;
        if !ever && state == MentatState::Off {
            return None;
        }
        let endpoints = self.endpoints.read().await.clone();
        let (control_addr, peers_seen) = if state == MentatState::Running {
            if let Some(ref ep) = endpoints {
                let peers_seen = fetch_mentat_live_status(&ep.http_url())
                    .await
                    .as_ref()
                    .map(count_alive_peers)
                    .unwrap_or(0);
                (Some(ep.control_addr()), peers_seen)
            } else {
                (None, 0)
            }
        } else {
            (None, 0)
        };
        Some(MentatStatus {
            state: state.as_str().to_string(),
            control_addr,
            peers_seen,
        })
    }

    pub async fn apply_desired(self: &Arc<Self>, spec: Option<DesiredMentat>) {
        if spec.is_some() {
            *self.ever_configured.write().await = true;
        }

        let Some(spec) = spec else {
            self.stop().await;
            return;
        };

        // Skip restart if spec is unchanged and supervision task is still active.
        {
            let guard = self.active.lock().await;
            if let Some(ref active) = *guard
                && active.spec == spec
                && !active.task.is_finished()
            {
                return;
            }
        }

        let ifaces = (self.iface_provider)();
        let validated = match validate_mentat_network(&spec, &ifaces, self.allow_loopback) {
            Ok(v) => v,
            Err(err) => {
                eprintln!("kindling: refusing mentat start: {err}");
                self.stop_inner(MentatState::Error, true).await;
                return;
            }
        };

        self.stop_inner(MentatState::Starting, false).await;

        let mentat_dir = self.mentat_dir();
        if let Err(err) = fs::create_dir_all(&mentat_dir) {
            eprintln!(
                "kindling: failed to create mentat dir {}: {err}",
                mentat_dir.display()
            );
            remove_mentat_secret(&self.paths);
            *self.state.write().await = MentatState::Error;
            return;
        }

        let secret_path = match write_mentat_secret(&self.paths, &spec.secret) {
            Ok(p) => p,
            Err(err) => {
                eprintln!("kindling: failed to write mentat secret file: {err}");
                *self.state.write().await = MentatState::Error;
                return;
            }
        };

        let (stop_tx, stop_rx) = watch::channel(false);
        let mgr = Arc::clone(self);
        let spec_clone = spec.clone();
        let task = tokio::spawn(async move {
            mgr.supervise_mentat(spec_clone, validated, secret_path, stop_rx)
                .await;
        });

        let mut guard = self.active.lock().await;
        *guard = Some(ActiveMentat {
            spec,
            stop_tx,
            task,
        });
    }

    pub async fn stop(&self) {
        self.stop_inner(MentatState::Off, true).await;
    }

    pub async fn cleanup_on_revoke(&self) {
        self.stop_inner(MentatState::Off, true).await;
        let _ = fs::remove_file(self.paths.mentat_pid_file());
        let _ = fs::remove_file(self.paths.mentat_router_pid_file());
    }

    async fn stop_inner(&self, next_state: MentatState, clear_secret: bool) {
        let prev = self.active.lock().await.take();
        if let Some(active) = prev {
            let _ = active.stop_tx.send(true);
            let _ = active.task.await;
        }
        *self.endpoints.write().await = None;
        if clear_secret {
            remove_mentat_secret(&self.paths);
        }
        *self.state.write().await = next_state;
    }

    async fn supervise_mentat(
        self: Arc<Self>,
        spec: DesiredMentat,
        validated: ValidatedMentatNetwork,
        secret_path: PathBuf,
        mut stop_rx: watch::Receiver<bool>,
    ) {
        let mut crash_times: VecDeque<Instant> = VecDeque::new();
        let mentat_dir = self.mentat_dir();
        let log_path = mentat_dir.join("log");
        let head_json_path = self.paths.mentat_head_json_file();
        let endpoints = MentatEndpoints {
            bind: validated.bind,
            port: validated.port,
            http_port: validated.http_port,
        };
        let http_url = endpoints.http_url();

        loop {
            if *stop_rx.borrow() {
                return;
            }
            *self.state.write().await = MentatState::Starting;
            *self.endpoints.write().await = None;

            let bin_path = match self
                .components
                .ensure_component(
                    &self.portal_url,
                    &self.paths,
                    COMPONENT_MENTAT,
                    &spec.version,
                    &self.backend,
                )
                .await
            {
                Ok(p) => p,
                Err(ComponentError::Unsupported(msg)) => {
                    eprintln!("kindling: mentat unsupported: {msg}");
                    *self.state.write().await = MentatState::Unsupported;
                    return;
                }
                Err(err) => {
                    eprintln!("kindling: mentat ensure failed: {err}");
                    if !self.handle_crash(&mut crash_times, &mut stop_rx).await {
                        return;
                    }
                    continue;
                }
            };

            if *stop_rx.borrow() {
                return;
            }

            let Ok((stdout_file, stderr_file)) = open_truncated_log(&log_path) else {
                *self.state.write().await = MentatState::Error;
                return;
            };

            let _ = fs::remove_file(&head_json_path);

            let args = build_mentatd_daemon_args(
                validated.bind,
                validated.port,
                validated.http_port,
                &head_json_path,
                &validated.peers,
            );
            let mut cmd = Command::new(&bin_path);
            cmd.args(&args);

            // Cleared environment: PATH, HOME, MENTAT_SECRET_FILE (and optional MENTAT_UNIVERSE).
            // Never pass the mesh secret on argv or in MENTAT_SECRET.
            cmd.env_clear();
            cmd.env("PATH", "/usr/bin:/bin");
            cmd.env("HOME", &mentat_dir);
            cmd.env("MENTAT_SECRET_FILE", &secret_path);
            if let Some(ref universe) = spec.universe {
                let u = universe.trim();
                if !u.is_empty() {
                    cmd.env("MENTAT_UNIVERSE", u);
                }
            }

            cmd.stdin(Stdio::null())
                .stdout(Stdio::from(stdout_file))
                .stderr(Stdio::from(stderr_file));

            let mut child = match cmd.spawn() {
                Ok(c) => c,
                Err(err) => {
                    eprintln!("kindling: failed to spawn mentatd: {err}");
                    if !self.handle_crash(&mut crash_times, &mut stop_rx).await {
                        return;
                    }
                    continue;
                }
            };

            // Wait for mentatd HTTP /healthz readiness.
            let mut ready = false;
            loop {
                if *stop_rx.borrow() {
                    terminate_child_with_grace(&mut child, MENTAT_STOP_GRACE).await;
                    let _ = fs::remove_file(&head_json_path);
                    return;
                }
                if let Ok(Some(_)) = child.try_wait() {
                    break;
                }
                if check_mentat_health(&http_url).await {
                    ready = true;
                    *self.endpoints.write().await = Some(endpoints.clone());
                    *self.state.write().await = MentatState::Running;
                    break;
                }
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(100)) => {}
                    _ = stop_rx.changed() => {
                        if *stop_rx.borrow() {
                            terminate_child_with_grace(&mut child, MENTAT_STOP_GRACE).await;
                            let _ = fs::remove_file(&head_json_path);
                            return;
                        }
                    }
                }
            }

            if ready {
                tokio::select! {
                    _ = child.wait() => {}
                    _ = stop_rx.changed() => {
                        if *stop_rx.borrow() {
                            terminate_child_with_grace(&mut child, MENTAT_STOP_GRACE).await;
                            let _ = fs::remove_file(&head_json_path);
                            return;
                        }
                    }
                }
            }

            *self.endpoints.write().await = None;
            let _ = fs::remove_file(&head_json_path);
            if *stop_rx.borrow() {
                return;
            }

            if !self.handle_crash(&mut crash_times, &mut stop_rx).await {
                return;
            }
        }
    }

    async fn handle_crash(
        &self,
        crash_times: &mut VecDeque<Instant>,
        stop_rx: &mut watch::Receiver<bool>,
    ) -> bool {
        let now = Instant::now();
        crash_times.push_back(now);
        while let Some(&front) = crash_times.front() {
            if now.duration_since(front) > CRASH_WINDOW {
                crash_times.pop_front();
            } else {
                break;
            }
        }

        if crash_times.len() >= MAX_CRASHES_IN_WINDOW {
            *self.state.write().await = MentatState::Error;
            return false;
        }

        *self.state.write().await = MentatState::Starting;
        let idx = crash_times
            .len()
            .saturating_sub(1)
            .min(CRASH_BACKOFF_SECS.len() - 1);
        let delay = Duration::from_secs(CRASH_BACKOFF_SECS[idx]);
        tokio::select! {
            _ = tokio::time::sleep(delay) => !*stop_rx.borrow(),
            _ = stop_rx.changed() => !*stop_rx.borrow(),
        }
    }
}

// ---------------------------------------------------------------------------
// Standalone mesh configuration (`<state>/mentat/mesh.toml`) and CLI helpers
// ---------------------------------------------------------------------------

fn default_mesh_version() -> String {
    DEFAULT_MENTAT_VERSION.to_string()
}

fn default_mesh_port() -> u16 {
    DEFAULT_MENTAT_PORT
}

fn default_mesh_http_port() -> u16 {
    DEFAULT_MENTAT_HTTP_PORT
}

fn default_mesh_router_port() -> u16 {
    DEFAULT_MENTAT_ROUTER_PORT
}

fn default_mesh_universe() -> String {
    DEFAULT_MENTAT_UNIVERSE.to_string()
}

/// Standalone mesh configuration persisted at `<state>/mentat/mesh.toml`.
/// The mesh secret is stored separately at `<state>/mentat/secret` with mode `0600`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MeshConfig {
    #[serde(default = "default_mesh_version")]
    pub version: String,
    pub bind: String,
    #[serde(default = "default_mesh_port")]
    pub port: u16,
    #[serde(default = "default_mesh_http_port")]
    pub http_port: u16,
    #[serde(default = "default_mesh_router_port")]
    pub router_port: u16,
    #[serde(default = "default_mesh_universe")]
    pub universe: String,
    #[serde(default)]
    pub peers: Vec<String>,
}

impl MeshConfig {
    pub fn control_addr(&self) -> String {
        format!("{}:{}", self.bind, self.port)
    }

    pub fn http_url(&self) -> String {
        format!("http://{}:{}", self.bind, self.http_port)
    }
}

pub fn load_mesh_config(paths: &Paths) -> Result<Option<MeshConfig>> {
    let path = paths.mentat_mesh_config_file();
    let raw = match fs::read_to_string(&path) {
        Ok(s) => s,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            return Err(err).with_context(|| format!("failed to read {}", path.display()));
        }
    };
    let parsed: MeshConfig =
        toml::from_str(&raw).with_context(|| format!("failed to parse {}", path.display()))?;
    Ok(Some(parsed))
}

pub fn save_mesh_config(paths: &Paths, cfg: &MeshConfig) -> Result<()> {
    let serialized = toml::to_string_pretty(cfg).context("failed to serialize mesh.toml")?;
    write_atomic(
        &paths.mentat_mesh_config_file(),
        serialized.as_bytes(),
        false,
    )
}

#[derive(Debug, Clone)]
pub struct MeshInitOptions {
    pub bind: Option<String>,
    pub port: u16,
    pub http_port: Option<u16>,
    pub router_port: u16,
    pub universe: String,
    pub peers: Vec<String>,
    pub version: String,
    pub force: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MeshInitResult {
    pub config: MeshConfig,
    pub config_path: PathBuf,
    pub secret_path: PathBuf,
}

pub fn init_mesh(
    paths: &Paths,
    opts: MeshInitOptions,
    ifaces: &[Interface],
    allow_loopback: bool,
) -> Result<MeshInitResult> {
    let config_path = paths.mentat_mesh_config_file();
    if config_path.exists() && !opts.force {
        bail!(
            "mesh config already exists at {} (pass --force to reinitialize)",
            config_path.display()
        );
    }
    if opts.port == 0 {
        bail!("mentat port must be in 1..=65535");
    }
    let http_port = resolve_http_port(opts.port, opts.http_port);
    if http_port == 0 || http_port == opts.port {
        bail!("mentat http_port must be non-zero and distinct from control port");
    }

    let bind_ip = match opts.bind {
        Some(ref raw) => {
            validate_mentat_bind_ip(raw, ifaces, allow_loopback).map_err(|e| anyhow::anyhow!(e))?
        }
        None => default_lan_bind_ip(ifaces).ok_or_else(|| {
            anyhow::anyhow!(
                "no private LAN IPv4 interface detected; pass --bind <lan-ip> explicitly"
            )
        })?,
    };

    let filtered_peers = filter_mentat_peers(&opts.peers, opts.port, ifaces, allow_loopback);
    let universe = if opts.universe.trim().is_empty() {
        DEFAULT_MENTAT_UNIVERSE.to_string()
    } else {
        opts.universe.trim().to_string()
    };
    let version = if opts.version.trim().is_empty() {
        DEFAULT_MENTAT_VERSION.to_string()
    } else {
        opts.version.trim().to_string()
    };

    let secret = generate_mesh_secret();
    let secret_path = write_mentat_secret(paths, &secret)?;

    let config = MeshConfig {
        version,
        bind: bind_ip.to_string(),
        port: opts.port,
        http_port,
        router_port: opts.router_port,
        universe,
        peers: filtered_peers,
    };
    save_mesh_config(paths, &config)?;

    Ok(MeshInitResult {
        config,
        config_path,
        secret_path,
    })
}

pub fn resolve_mentat_bin(paths: &Paths, explicit: Option<&Path>) -> Option<PathBuf> {
    if let Some(p) = explicit
        && !p.as_os_str().is_empty()
    {
        return Some(p.to_path_buf());
    }
    if let Ok(val) = std::env::var(MENTAT_BIN_ENV)
        && !val.trim().is_empty()
    {
        return Some(PathBuf::from(val.trim()));
    }
    let current = paths
        .component_current_link(COMPONENT_MENTAT)
        .join("mentatd");
    if current.is_file() {
        return Some(current);
    }
    if let Some(latest) = latest_installed_component_bin(paths, COMPONENT_MENTAT) {
        return Some(latest);
    }
    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let candidate = dir.join("mentatd");
            if is_executable(&candidate) {
                return Some(candidate);
            }
        }
    }
    None
}

pub fn resolve_mentat_serve_bin(mentatd_bin: &Path) -> Option<PathBuf> {
    if let Some(parent) = mentatd_bin.parent() {
        let sibling = parent.join("mentatd-serve");
        if sibling.is_file() {
            return Some(sibling);
        }
    }
    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let candidate = dir.join("mentatd-serve");
            if is_executable(&candidate) {
                return Some(candidate);
            }
        }
    }
    None
}

fn is_executable(path: &Path) -> bool {
    let Ok(meta) = fs::metadata(path) else {
        return false;
    };
    meta.is_file() && (meta.permissions().mode() & 0o111 != 0)
}

pub fn read_live_pid(pid_file: &Path) -> Option<u32> {
    let raw = fs::read_to_string(pid_file).ok()?;
    let pid: u32 = raw.trim().parse().ok()?;
    if pid == 0 {
        return None;
    }
    if kill(Pid::from_raw(pid as i32), None).is_ok() {
        Some(pid)
    } else {
        None
    }
}

pub async fn stop_pid_file(pid_file: &Path, grace: Duration) -> bool {
    let Some(pid) = read_live_pid(pid_file) else {
        let _ = fs::remove_file(pid_file);
        return false;
    };
    let nix_pid = Pid::from_raw(pid as i32);
    let _ = kill(nix_pid, Signal::SIGTERM);
    let deadline = Instant::now() + grace;
    while Instant::now() < deadline {
        if kill(nix_pid, None).is_err() {
            let _ = fs::remove_file(pid_file);
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let _ = kill(nix_pid, Signal::SIGKILL);
    let _ = fs::remove_file(pid_file);
    true
}

/// Inspects `<state>/mentat/mesh.toml` + `mentatd.pid` + HTTP `/healthz` to detect
/// whether a standalone `kindling mesh up` daemon is actively running on this host.
pub async fn detect_running_standalone_mentat(paths: &Paths) -> Option<MentatEndpoints> {
    let cfg = load_mesh_config(paths).ok()??;
    let bind: Ipv4Addr = cfg.bind.parse().ok()?;
    let ep = MentatEndpoints {
        bind,
        port: cfg.port,
        http_port: cfg.http_port,
    };
    if read_live_pid(&paths.mentat_pid_file()).is_some()
        && check_mentat_health(&ep.http_url()).await
    {
        return Some(ep);
    }
    None
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StandaloneMeshStatus {
    pub initialized: bool,
    pub state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub control_addr: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub universe: Option<String>,
    pub secret_present: bool,
    pub peers_configured: Vec<String>,
    pub peers_seen: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    pub router_running: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub router_port: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub live: Option<Value>,
}

pub async fn query_standalone_mesh_status(paths: &Paths) -> Result<StandaloneMeshStatus> {
    let cfg = load_mesh_config(paths)?;
    let secret_present = read_trimmed_secret(&paths.mentat_secret_file()).is_some();
    let pid = read_live_pid(&paths.mentat_pid_file());
    let router_pid = read_live_pid(&paths.mentat_router_pid_file());

    let Some(cfg) = cfg else {
        return Ok(StandaloneMeshStatus {
            initialized: false,
            state: MentatState::Off.as_str().to_string(),
            pid,
            bind: None,
            control_addr: None,
            http_url: None,
            universe: None,
            secret_present,
            peers_configured: Vec::new(),
            peers_seen: 0,
            node_id: None,
            head: None,
            router_running: router_pid.is_some(),
            router_port: None,
            live: None,
        });
    };

    let http_url = cfg.http_url();
    let live = if pid.is_some() {
        fetch_mentat_live_status(&http_url).await
    } else {
        None
    };

    let (state, peers_seen, node_id, head) = match &live {
        Some(val) => (
            MentatState::Running.as_str().to_string(),
            count_alive_peers(val),
            val.get("node_id")
                .and_then(Value::as_str)
                .map(str::to_string),
            val.get("head").and_then(Value::as_str).map(str::to_string),
        ),
        None if pid.is_some() => (MentatState::Starting.as_str().to_string(), 0, None, None),
        None => (MentatState::Off.as_str().to_string(), 0, None, None),
    };

    Ok(StandaloneMeshStatus {
        initialized: true,
        state,
        pid,
        bind: Some(cfg.bind.clone()),
        control_addr: Some(cfg.control_addr()),
        http_url: Some(http_url),
        universe: Some(cfg.universe.clone()),
        secret_present,
        peers_configured: cfg.peers,
        peers_seen,
        node_id,
        head,
        router_running: router_pid.is_some(),
        router_port: Some(cfg.router_port),
        live,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_ifaces() -> Vec<Interface> {
        vec![Interface {
            name: "eth0".to_string(),
            addrs: vec![(Ipv4Addr::new(192, 168, 1, 10), 24)],
            default_route: true,
            rdma: vec![],
        }]
    }

    #[test]
    fn validate_mentat_network_enforces_lan_bind_and_filters_peers() {
        let ifaces = sample_ifaces();

        // Reject 0.0.0.0 unconditionally.
        let zero = DesiredMentat {
            version: "0.28.0".to_string(),
            bind: "0.0.0.0".to_string(),
            port: 6379,
            http_port: None,
            universe: None,
            peers: vec![],
            secret: "test-secret".to_string(),
        };
        assert!(validate_mentat_network(&zero, &ifaces, true).is_err());

        // Reject public / non-local IP.
        let public = DesiredMentat {
            bind: "8.8.8.8".to_string(),
            ..zero.clone()
        };
        assert!(validate_mentat_network(&public, &ifaces, true).is_err());

        // Reject IP on subnet that is NOT this host's local interface IP.
        let other_host = DesiredMentat {
            bind: "192.168.1.99".to_string(),
            ..zero.clone()
        };
        assert!(validate_mentat_network(&other_host, &ifaces, true).is_err());

        // Reject loopback when allow_loopback is false; allow when true.
        let loopback = DesiredMentat {
            bind: "127.0.0.1".to_string(),
            ..zero.clone()
        };
        assert!(validate_mentat_network(&loopback, &ifaces, false).is_err());
        assert!(validate_mentat_network(&loopback, &ifaces, true).is_ok());

        // Accept valid local interface IP and drop off-network peers.
        let valid = DesiredMentat {
            bind: "192.168.1.10".to_string(),
            peers: vec![
                "192.168.1.20:6379".to_string(),
                "192.168.1.21".to_string(),
                "10.99.0.5:6379".to_string(),
                "8.8.8.8:6379".to_string(),
                "0.0.0.0:6379".to_string(),
                "not-a-peer".to_string(),
            ],
            ..zero
        };
        let res = validate_mentat_network(&valid, &ifaces, false).unwrap();
        assert_eq!(res.bind, Ipv4Addr::new(192, 168, 1, 10));
        assert_eq!(res.port, 6379);
        assert_eq!(res.http_port, 6380);
        assert_eq!(
            res.peers,
            vec![
                "192.168.1.20:6379".to_string(),
                "192.168.1.21:6379".to_string(),
            ]
        );
    }

    #[test]
    fn daemon_args_never_include_secret() {
        let args = build_mentatd_daemon_args(
            Ipv4Addr::new(192, 168, 1, 10),
            6379,
            6380,
            Path::new("/tmp/head.json"),
            &["192.168.1.20:6379".to_string()],
        );
        assert_eq!(
            args,
            vec![
                "daemon",
                "--port",
                "6379",
                "--http-port",
                "6380",
                "--node-ip",
                "192.168.1.10",
                "--head-json",
                "/tmp/head.json",
                "--peers",
                "192.168.1.20:6379",
            ]
        );
    }
}
