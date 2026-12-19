use crate::components::{COMPONENT_MENTAT, ComponentError, latest_installed_component_bin};
use crate::components::{ComponentResolver, DefaultComponentResolver};
use crate::loader::IfaceProvider;
use crate::net::{Interface, interfaces, is_local_ip};
use crate::osproc::{kill_pid, pid_alive, terminate_pid};
use crate::osproc::{open_truncated_log, terminate_child_with_grace};
use crate::paths::{Paths, bin_name, is_executable, read_trimmed_secret, write_atomic};
use crate::proto::{DesiredMentat, MentatStatus};
use anyhow::{Context, Result, bail};
use rand::RngCore;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::VecDeque;
use std::fs;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::process::Command;
use tokio::sync::{Mutex, RwLock, watch};
use tokio::task::JoinHandle;

pub const DEFAULT_MENTAT_VERSION: &str = "0.29.0";
pub const DEFAULT_MENTAT_PORT: u16 = 6379;
const DEFAULT_MENTAT_HTTP_PORT: u16 = 6380;
pub const DEFAULT_MENTAT_ROUTER_PORT: u16 = 6381;
pub const DEFAULT_MENTAT_UNIVERSE: &str = "default";
const MENTAT_BIN_ENV: &str = "KINDLING_MENTAT_BIN";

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

/// Private RFC 1918, CGNAT (RFC 6598) or link-local IPv4.
fn is_lan_ipv4(ip: Ipv4Addr) -> bool {
    ip.is_private()
        || ip.is_link_local()
        || (ip.octets()[0] == 100 && (ip.octets()[1] & 0xc0) == 64)
}

pub fn resolve_http_port(port: u16, http_port: Option<u16>) -> u16 {
    http_port.unwrap_or_else(|| if port == u16::MAX { port - 1 } else { port + 1 })
}

/// `bind` must be a LAN interface IPv4 (loopback if allowed).
fn validate_mentat_bind_ip(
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

/// Keeps valid on-subnet IPv4 peers (loopback if allowed).
fn filter_mentat_peers(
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
        if is_local_ip(ip, ifaces) || (allow_loopback && ip.is_loopback()) {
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

/// Validated bind IP, ports and on-network peers for the spec.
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

/// Preferred LAN IPv4 for standalone `kindling system mesh init`.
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
fn generate_mesh_secret() -> String {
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

/// `mentatd daemon` args. Secret only via `MENTAT_SECRET_FILE`, never argv.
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

pub(crate) async fn fetch_mentat_live_status(http_url: &str) -> Option<Value> {
    let url = format!("{}/status", http_url.trim_end_matches('/'));
    let resp = local_http_client().get(&url).send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    resp.json::<Value>().await.ok()
}

fn count_alive_peers(status: &Value) -> u32 {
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

        // Keep running if spec is unchanged and supervised.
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

            // Only PATH, HOME, `MENTAT_SECRET_FILE`, optional `MENTAT_UNIVERSE`.
            crate::machine::apply_base_env(cmd.as_std_mut(), &mentat_dir);
            // Never pass the secret via argv or `MENTAT_SECRET`.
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

mod mesh;
pub use mesh::*;

#[cfg(test)]
mod mentat_test;
