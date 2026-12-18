use crate::components::{COMPONENT_MODEL_LOADER, ComponentError, latest_installed_component_bin};
use crate::donate::{ComponentResolver, DefaultComponentResolver};
use crate::mentat::{
    MentatManager, detect_running_standalone_mentat, fetch_mentat_live_status, read_live_pid,
};
use crate::net::{Interface, interfaces, is_ip_in_local_networks};
use crate::paths::{Paths, bin_name, is_executable, write_atomic};
use crate::proto::{DesiredInstance, DesiredModelLoader, LoaderState, LoaderStatus};
use crate::recipe::validate_recipe;
use crate::supervisor::{open_truncated_log, terminate_child_with_grace};
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs;
use std::io::{Read, Write};
use std::net::SocketAddrV4;
#[cfg(unix)]
use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
#[cfg(unix)]
use tokio::net::UnixStream;
use tokio::process::Command;
use tokio::sync::{Mutex, RwLock, watch};
use tokio::task::JoinHandle;

pub const DEFAULT_LOADER_VERSION: &str = "0.2.2";
pub const DEFAULT_LOADER_PORT: u16 = 7762;
pub const LOADER_BIN_ENV: &str = "KINDLING_LOADER_BIN";

const LOADER_STOP_GRACE: Duration = Duration::from_secs(10);
const CRASH_WINDOW: Duration = Duration::from_secs(600);
const CRASH_BACKOFF_SECS: [u64; 5] = [2, 4, 8, 16, 32];
const MAX_CRASHES_IN_WINDOW: usize = 6;
const SOCKET_NAME: &str = "model-loader.sock";
const UNIX_SYNC_TIMEOUT: Duration = Duration::from_secs(2);
#[cfg(windows)]
pub mod windows;

/// Windows has no unix sockets: model-loader serves its local API on loopback TCP
/// and every request carries `MODEL_LOADER_LOCAL_TOKEN` as a bearer token.
#[cfg(windows)]
pub const LOADER_LOCAL_ADDR: &str = "127.0.0.1:7763";

#[cfg(unix)]
fn local_listen_arg() -> String {
    format!("unix:{SOCKET_NAME}")
}

#[cfg(windows)]
fn local_listen_arg() -> String {
    LOADER_LOCAL_ADDR.to_string()
}

fn local_request(method: &str, path: &str, token: Option<&str>) -> String {
    let auth = token
        .map(|t| format!("Authorization: Bearer {t}\r\n"))
        .unwrap_or_default();
    format!("{method} {path} HTTP/1.0\r\nHost: localhost\r\n{auth}Connection: close\r\n\r\n")
}

/// Converts a Hugging Face `owner/name` repo ID into a valid `model-loader` v0.2.0
/// catalog model name (must not contain `/`).
pub fn loader_model_name(repo: &str) -> String {
    repo.replace('/', "--")
}

/// `model-loader` v0.2.0 `catalog.toml` root schema (`#[serde(deny_unknown_fields)]`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct LoaderCatalog {
    #[serde(default)]
    pub models: Vec<LoaderCatalogModel>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct LoaderCatalogModel {
    pub name: String,
    pub revision: String,
    pub source: LoaderCatalogSource,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct LoaderCatalogSource {
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub magnet: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

/// Peer-to-peer options passed to `model-loader serve`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LoaderP2pOptions {
    /// Peer-to-peer downloads toggle (`None` -> enabled by default).
    pub p2p: Option<bool>,
    /// Opt in to seeding verified peer-to-peer files (`None` -> disabled by default).
    pub p2p_seed: Option<bool>,
    /// Cap on peer-to-peer download rate in bytes/sec (e.g. `"50M"`).
    pub p2p_rate: Option<String>,
    /// Cap on peer-to-peer upload/seeding rate in bytes/sec (e.g. `"10M"`).
    pub p2p_seed_rate: Option<String>,
    /// Enable NAT-PMP port mapping for peer-to-peer (`None` -> disabled by default).
    pub p2p_port_map: Option<bool>,
    /// Peer-to-peer TCP listen port (`None` or `Some(0)` -> auto).
    pub p2p_port: Option<u16>,
}

impl LoaderP2pOptions {
    /// Effective peer-to-peer downloads setting (enabled by default).
    pub fn p2p_enabled(&self) -> bool {
        self.p2p.unwrap_or(true)
    }

    /// Effective peer-to-peer seeding setting (disabled by default).
    pub fn p2p_seed_enabled(&self) -> bool {
        self.p2p_seed.unwrap_or(false)
    }
}

impl From<&DesiredModelLoader> for LoaderP2pOptions {
    fn from(spec: &DesiredModelLoader) -> Self {
        Self {
            p2p: spec.p2p,
            p2p_seed: spec.p2p_seed,
            p2p_rate: spec.p2p_rate.clone(),
            p2p_seed_rate: spec.p2p_seed_rate.clone(),
            p2p_port_map: spec.p2p_port_map,
            p2p_port: spec.p2p_port,
        }
    }
}

impl From<&StandaloneLoaderConfig> for LoaderP2pOptions {
    fn from(cfg: &StandaloneLoaderConfig) -> Self {
        Self {
            p2p: cfg.p2p,
            p2p_seed: cfg.p2p_seed,
            p2p_rate: cfg.p2p_rate.clone(),
            p2p_seed_rate: cfg.p2p_seed_rate.clone(),
            p2p_port_map: cfg.p2p_port_map,
            p2p_port: cfg.p2p_port,
        }
    }
}

/// Builds a `model-loader` `catalog.toml` structure from every non-gated desired instance's
/// pinned `weights.hf`, `weights.extra`, `weights.magnet`, and `weights.extra_magnets`.
/// Gated models are strictly excluded so private or gated repositories never emit magnets.
pub fn build_catalog(desired_instances: &[DesiredInstance]) -> LoaderCatalog {
    let mut entries: BTreeMap<(String, String), LoaderCatalogSource> = BTreeMap::new();
    for inst in desired_instances {
        if inst.gated {
            continue;
        }
        let Ok(validated) = validate_recipe(&inst.recipe_toml) else {
            continue;
        };
        for (repo, rev) in &validated.pinned_repos {
            let name = loader_model_name(repo);
            let src = entries.entry((name, rev.clone())).or_default();
            src.kind = Some("huggingface".to_string());
            src.repo = Some(repo.clone());
        }
        for pm in &validated.pinned_magnets {
            match &pm.repo {
                Some(repo) => {
                    let name = loader_model_name(repo);
                    let src = entries.entry((name, pm.revision.clone())).or_default();
                    src.kind = Some("huggingface".to_string());
                    src.repo = Some(repo.clone());
                    src.magnet = Some(pm.magnet.clone());
                }
                None => {
                    let raw_name = pm
                        .name
                        .as_deref()
                        .or(validated.served_model_name.as_deref())
                        .or(validated.name.as_deref())
                        .unwrap_or(&inst.catalog_id);
                    let name = loader_model_name(raw_name.trim());
                    let name = if name.is_empty() {
                        "p2p-model".to_string()
                    } else {
                        name
                    };
                    let src = entries.entry((name, pm.revision.clone())).or_default();
                    src.magnet = Some(pm.magnet.clone());
                }
            }
        }
    }

    let models = entries
        .into_iter()
        .map(|((name, revision), source)| LoaderCatalogModel {
            name,
            revision,
            source,
        })
        .collect();

    LoaderCatalog { models }
}

pub(crate) fn catalog_from_pins(pinned: BTreeSet<(String, String)>) -> LoaderCatalog {
    let models = pinned
        .into_iter()
        .map(|(repo, revision)| LoaderCatalogModel {
            name: loader_model_name(&repo),
            revision,
            source: LoaderCatalogSource {
                kind: Some("huggingface".to_string()),
                repo: Some(repo),
                magnet: None,
                url: None,
            },
        })
        .collect();

    LoaderCatalog { models }
}

pub fn render_catalog_toml(catalog: &LoaderCatalog) -> anyhow::Result<String> {
    Ok(toml::to_string_pretty(catalog)?)
}

/// Reads `<loader_dir>/catalog.toml` (if present) and returns a map of `model.name -> source.repo`.
pub fn read_catalog_name_to_repo(loader_dir: &Path) -> BTreeMap<String, String> {
    let path = loader_dir.join("catalog.toml");
    let Ok(raw) = fs::read_to_string(path) else {
        return BTreeMap::new();
    };
    let Ok(cat) = toml::from_str::<LoaderCatalog>(&raw) else {
        return BTreeMap::new();
    };
    cat.models
        .into_iter()
        .filter_map(|m| {
            let repo = m.source.repo.filter(|r| !r.is_empty())?;
            Some((m.name, repo))
        })
        .collect()
}

/// Validates `spec.listen` (refuses off-network or invalid IPv4 addresses) and filters
/// `spec.peers` to keep only valid local-network IPv4 peers (dropping off-network peers).
pub fn validate_loader_network(
    spec: &DesiredModelLoader,
    ifaces: &[Interface],
    allow_loopback: bool,
) -> Result<(SocketAddrV4, Vec<String>), String> {
    let listen: SocketAddrV4 = spec
        .listen
        .parse()
        .map_err(|_| format!("invalid model-loader listen address `{}`", spec.listen))?;
    let listen_ip = *listen.ip();
    if !(is_ip_in_local_networks(listen_ip, ifaces) || (allow_loopback && listen_ip.is_loopback()))
    {
        return Err(format!(
            "model-loader listen address `{listen}` is outside all local networks"
        ));
    }

    let mut filtered_peers = Vec::new();
    for peer in &spec.peers {
        let Ok(addr) = peer.parse::<SocketAddrV4>() else {
            eprintln!("kindling: dropping invalid model-loader peer `{peer}`");
            continue;
        };
        let ip = *addr.ip();
        if is_ip_in_local_networks(ip, ifaces) || (allow_loopback && ip.is_loopback()) {
            filtered_peers.push(addr.to_string());
        } else {
            eprintln!("kindling: dropping off-network model-loader peer `{peer}`");
        }
    }

    Ok((listen, filtered_peers))
}

fn parse_http_response(raw: &[u8]) -> Option<(u16, Vec<u8>)> {
    let header_end = raw.windows(4).position(|w| w == b"\r\n\r\n")?;
    let head = std::str::from_utf8(&raw[..header_end]).ok()?;
    let status_line = head.lines().next()?;
    let code: u16 = status_line.split_whitespace().nth(1)?.parse().ok()?;
    Some((code, raw[header_end + 4..].to_vec()))
}

#[cfg(unix)]
fn unix_http_request_sync(loader_dir: &Path, method: &str, path: &str) -> Option<(u16, Vec<u8>)> {
    let mut stream = StdUnixStream::connect(loader_dir.join(SOCKET_NAME)).ok()?;
    let _ = stream.set_read_timeout(Some(UNIX_SYNC_TIMEOUT));
    let _ = stream.set_write_timeout(Some(UNIX_SYNC_TIMEOUT));
    stream
        .write_all(local_request(method, path, None).as_bytes())
        .ok()?;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).ok()?;
    parse_http_response(&raw)
}

#[cfg(windows)]
fn unix_http_request_sync(loader_dir: &Path, method: &str, path: &str) -> Option<(u16, Vec<u8>)> {
    let (mut stream, session) = windows::connect(loader_dir)?;
    let _ = stream.set_read_timeout(Some(UNIX_SYNC_TIMEOUT));
    let _ = stream.set_write_timeout(Some(UNIX_SYNC_TIMEOUT));
    stream
        .write_all(local_request(method, path, Some(&session.token)).as_bytes())
        .ok()?;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).ok()?;
    parse_http_response(&raw)
}

/// Sends `DELETE /requests/<name>` over the model-loader local API.
/// Returns `true` on HTTP 2xx, `false` on 404 or connection error.
pub fn delete_loader_request_sync(loader_dir: &Path, name: &str) -> bool {
    let path = format!("/requests/{name}");
    matches!(
        unix_http_request_sync(loader_dir, "DELETE", &path),
        Some((200..=299, _))
    )
}

/// Lists active request names targeting `model_name` via `GET /requests`.
pub fn find_loader_requests_for_model_sync(loader_dir: &Path, model_name: &str) -> Vec<String> {
    let Some((200, body)) = unix_http_request_sync(loader_dir, "GET", "/requests") else {
        return Vec::new();
    };
    let Ok(val) = serde_json::from_slice::<serde_json::Value>(&body) else {
        return Vec::new();
    };
    let arr = val
        .as_array()
        .or_else(|| val.get("requests").and_then(|r| r.as_array()));
    let Some(items) = arr else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|item| {
            let model = item.get("model")?.as_str()?;
            if model != model_name {
                return None;
            }
            item.get("name")?.as_str().map(str::to_string)
        })
        .collect()
}

#[cfg(unix)]
async fn check_loader_catalog_ready(loader_dir: &Path) -> bool {
    let sock = loader_dir.join(SOCKET_NAME);
    let Ok(Ok(stream)) =
        tokio::time::timeout(Duration::from_secs(1), UnixStream::connect(sock)).await
    else {
        return false;
    };
    catalog_ready_over(stream, None).await
}

async fn catalog_ready_over<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    token: Option<&str>,
) -> bool {
    let req = local_request("GET", "/catalog", token);
    if tokio::time::timeout(Duration::from_secs(1), stream.write_all(req.as_bytes()))
        .await
        .is_err()
    {
        return false;
    }
    let mut raw = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(1), stream.read_to_end(&mut raw)).await;
    matches!(parse_http_response(&raw), Some((200, _)))
}

/// Builds the `model-loader serve` argument list.
/// Uses `--discovery mentat --mentat-url <url>` when Mentat is running, falling back to
/// `--discovery static [--peers <csv>]` when Mentat is not active.
pub fn build_loader_serve_args(
    store_dir: &Path,
    catalog_path: &Path,
    listen: SocketAddrV4,
    peers: &[String],
    mentat_http_url: Option<&str>,
    p2p: &LoaderP2pOptions,
) -> Vec<String> {
    let mut args = vec![
        "serve".to_string(),
        "--mode".to_string(),
        "both".to_string(),
        "--store".to_string(),
        store_dir.display().to_string(),
        "--catalog".to_string(),
        catalog_path.display().to_string(),
        "--listen".to_string(),
        listen.to_string(),
        "--local-listen".to_string(),
        local_listen_arg(),
    ];

    if let Some(url) = mentat_http_url.map(str::trim).filter(|s| !s.is_empty()) {
        args.push("--discovery".to_string());
        args.push("mentat".to_string());
        args.push("--mentat-url".to_string());
        args.push(url.to_string());
        if listen.port() != DEFAULT_LOADER_PORT {
            args.push("--mentat-port".to_string());
            args.push(listen.port().to_string());
        }
    } else {
        args.push("--discovery".to_string());
        args.push("static".to_string());
        if !peers.is_empty() {
            args.push("--peers".to_string());
            args.push(peers.join(","));
        }
    }

    if !p2p.p2p_enabled() {
        args.push("--no-p2p".to_string());
    }
    if p2p.p2p_seed_enabled() {
        args.push("--p2p-seed".to_string());
    }
    if let Some(rate) = p2p
        .p2p_rate
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        args.push("--p2p-rate".to_string());
        args.push(rate.to_string());
    }
    if let Some(rate) = p2p
        .p2p_seed_rate
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        args.push("--p2p-seed-rate".to_string());
        args.push(rate.to_string());
    }
    if p2p.p2p_port_map == Some(true) {
        args.push("--p2p-port-map".to_string());
    }
    if let Some(port) = p2p.p2p_port.filter(|&p| p > 0) {
        args.push("--p2p-port".to_string());
        args.push(port.to_string());
    }

    args
}

/// Queries `GET /catalog` on the local `model-loader` API.
pub fn query_loader_catalog_sync(loader_dir: &Path) -> Option<Value> {
    let (200, body) = unix_http_request_sync(loader_dir, "GET", "/catalog")? else {
        return None;
    };
    serde_json::from_slice(&body).ok()
}

/// Queries `GET /requests` on the local `model-loader` API.
pub fn query_loader_requests_sync(loader_dir: &Path) -> Option<Value> {
    let (200, body) = unix_http_request_sync(loader_dir, "GET", "/requests")? else {
        return None;
    };
    serde_json::from_slice(&body).ok()
}

pub type IfaceProvider = Arc<dyn Fn() -> Vec<Interface> + Send + Sync>;

struct ActiveLoader {
    spec: DesiredModelLoader,
    catalog_toml: String,
    mentat_url: Option<String>,
    stop_tx: watch::Sender<bool>,
    task: JoinHandle<()>,
}

pub struct LoaderManager {
    paths: Paths,
    portal_url: String,
    backend: String,
    components: Arc<dyn ComponentResolver>,
    allow_loopback: bool,
    iface_provider: IfaceProvider,
    mentat: RwLock<Option<Arc<MentatManager>>>,
    state: Arc<RwLock<LoaderState>>,
    ever_configured: RwLock<bool>,
    active: Mutex<Option<ActiveLoader>>,
}

impl LoaderManager {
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
            mentat: RwLock::new(None),
            state: Arc::new(RwLock::new(LoaderState::Off)),
            ever_configured: RwLock::new(false),
            active: Mutex::new(None),
        })
    }

    pub async fn attach_mentat(&self, mentat: Arc<MentatManager>) {
        *self.mentat.write().await = Some(mentat);
    }

    async fn active_mentat_http_url(&self) -> Option<String> {
        let mgr = self.mentat.read().await.clone()?;
        mgr.http_url().await
    }

    pub fn loader_dir(&self) -> PathBuf {
        self.paths.loader_dir()
    }

    pub fn catalog_file(&self) -> PathBuf {
        self.loader_dir().join("catalog.toml")
    }

    pub fn socket_file(&self) -> PathBuf {
        self.loader_dir().join(SOCKET_NAME)
    }

    /// Drops a stale unix socket file; Windows serves over loopback TCP and has none.
    fn remove_socket_file(&self) {
        #[cfg(unix)]
        let _ = fs::remove_file(self.socket_file());
    }

    pub async fn state(&self) -> LoaderState {
        *self.state.read().await
    }

    pub async fn status(&self) -> Option<LoaderStatus> {
        let state = *self.state.read().await;
        let ever = *self.ever_configured.read().await;
        if !ever && state == LoaderState::Off {
            return None;
        }
        Some(LoaderStatus { state })
    }

    pub async fn apply_desired(
        self: &Arc<Self>,
        spec: Option<DesiredModelLoader>,
        desired_instances: &[DesiredInstance],
    ) {
        if spec.is_some() {
            *self.ever_configured.write().await = true;
        }

        let Some(spec) = spec else {
            self.stop().await;
            return;
        };

        let catalog = build_catalog(desired_instances);
        let catalog_toml = match render_catalog_toml(&catalog) {
            Ok(text) => text,
            Err(err) => {
                eprintln!("kindling: failed to render model-loader catalog.toml: {err}");
                self.stop_inner(LoaderState::Error).await;
                return;
            }
        };

        let mentat_url = self.active_mentat_http_url().await;

        // Skip restart if spec, catalog, and discovery target are unchanged and task is still active.
        {
            let guard = self.active.lock().await;
            if let Some(ref active) = *guard
                && active.spec == spec
                && active.catalog_toml == catalog_toml
                && active.mentat_url == mentat_url
                && !active.task.is_finished()
            {
                return;
            }
        }

        let ifaces = (self.iface_provider)();
        let (listen, filtered_peers) =
            match validate_loader_network(&spec, &ifaces, self.allow_loopback) {
                Ok(v) => v,
                Err(err) => {
                    eprintln!("kindling: refusing model-loader start: {err}");
                    self.stop_inner(LoaderState::Error).await;
                    return;
                }
            };

        // Stop previous instance before rewriting catalog & restarting.
        self.stop_inner(LoaderState::Starting).await;

        let loader_dir = self.loader_dir();
        if let Err(err) = fs::create_dir_all(&loader_dir) {
            eprintln!(
                "kindling: failed to create loader dir {}: {err}",
                loader_dir.display()
            );
            *self.state.write().await = LoaderState::Error;
            return;
        }

        let catalog_path = self.catalog_file();
        if let Err(err) = write_atomic(&catalog_path, catalog_toml.as_bytes(), false) {
            eprintln!(
                "kindling: failed to write {}: {err}",
                catalog_path.display()
            );
            *self.state.write().await = LoaderState::Error;
            return;
        }

        let (stop_tx, stop_rx) = watch::channel(false);
        let mgr = Arc::clone(self);
        let spec_clone = spec.clone();
        let mentat_url_clone = mentat_url.clone();
        let task = tokio::spawn(async move {
            mgr.supervise_loader(
                spec_clone,
                listen,
                filtered_peers,
                mentat_url_clone,
                catalog_path,
                stop_rx,
            )
            .await;
        });

        let mut guard = self.active.lock().await;
        *guard = Some(ActiveLoader {
            spec,
            catalog_toml,
            mentat_url,
            stop_tx,
            task,
        });
    }

    pub async fn stop(&self) {
        self.stop_inner(LoaderState::Off).await;
    }

    pub async fn cleanup_on_revoke(&self) {
        self.stop_inner(LoaderState::Off).await;
        let _ = fs::remove_file(self.catalog_file());
        self.remove_socket_file();
    }

    async fn stop_inner(&self, next_state: LoaderState) {
        let prev = self.active.lock().await.take();
        if let Some(active) = prev {
            let _ = active.stop_tx.send(true);
            let _ = active.task.await;
        }
        *self.state.write().await = next_state;
    }

    async fn supervise_loader(
        self: Arc<Self>,
        spec: DesiredModelLoader,
        listen: SocketAddrV4,
        peers: Vec<String>,
        mentat_url: Option<String>,
        catalog_path: PathBuf,
        mut stop_rx: watch::Receiver<bool>,
    ) {
        let mut crash_times: VecDeque<Instant> = VecDeque::new();
        let store_dir = self.loader_dir();
        let log_path = store_dir.join("log");

        loop {
            if *stop_rx.borrow() {
                return;
            }
            *self.state.write().await = LoaderState::Starting;

            let bin_path = match self
                .components
                .ensure_component(
                    &self.portal_url,
                    &self.paths,
                    COMPONENT_MODEL_LOADER,
                    &spec.version,
                    &self.backend,
                )
                .await
            {
                Ok(p) => p,
                Err(ComponentError::Unsupported(msg)) => {
                    eprintln!("kindling: model-loader unsupported: {msg}");
                    *self.state.write().await = LoaderState::Unsupported;
                    return;
                }
                Err(err) => {
                    eprintln!("kindling: model-loader ensure failed: {err}");
                    if !self.handle_crash(&mut crash_times, &mut stop_rx).await {
                        return;
                    }
                    continue;
                }
            };

            if *stop_rx.borrow() {
                return;
            }

            #[cfg(windows)]
            let launch = match windows::Launch::begin(&self.paths) {
                Ok(launch) => launch,
                Err(err) => {
                    eprintln!("kindling: refusing model-loader start: {err}");
                    *self.state.write().await = LoaderState::Error;
                    return;
                }
            };

            let Ok((stdout_file, stderr_file)) = open_truncated_log(&log_path) else {
                *self.state.write().await = LoaderState::Error;
                return;
            };

            self.remove_socket_file();

            let effective_mentat_url = self
                .active_mentat_http_url()
                .await
                .or_else(|| mentat_url.clone());
            let p2p_opts = LoaderP2pOptions::from(&spec);
            let args = build_loader_serve_args(
                &store_dir,
                &catalog_path,
                listen,
                &peers,
                effective_mentat_url.as_deref(),
                &p2p_opts,
            );
            let mut cmd = Command::new(&bin_path);
            cmd.args(&args);

            // Cleared env: base env only. NEVER pass HF_TOKEN.
            crate::machine::apply_base_env(cmd.as_std_mut(), &store_dir);
            #[cfg(windows)]
            launch.configure(cmd.as_std_mut());

            cmd.stdin(Stdio::null())
                .stdout(Stdio::from(stdout_file))
                .stderr(Stdio::from(stderr_file));

            let mut child = match cmd.spawn() {
                Ok(c) => c,
                Err(err) => {
                    eprintln!("kindling: failed to spawn model-loader: {err}");
                    if !self.handle_crash(&mut crash_times, &mut stop_rx).await {
                        return;
                    }
                    continue;
                }
            };

            // Wait for local API readiness (`GET /catalog` == 200).
            let mut ready = false;
            loop {
                if *stop_rx.borrow() {
                    terminate_child_with_grace(&mut child, LOADER_STOP_GRACE).await;
                    self.remove_socket_file();
                    return;
                }
                if let Ok(Some(_)) = child.try_wait() {
                    break;
                }
                #[cfg(unix)]
                let catalog_ready = check_loader_catalog_ready(&store_dir).await;
                #[cfg(windows)]
                let Some(pid) = child.id() else { break };
                #[cfg(windows)]
                let catalog_ready = match launch.publish_if_ready(pid).await {
                    Ok(ready) => ready,
                    Err(err) => {
                        eprintln!("kindling: failed to publish model-loader session: {err}");
                        terminate_child_with_grace(&mut child, LOADER_STOP_GRACE).await;
                        break;
                    }
                };
                if catalog_ready {
                    ready = true;
                    *self.state.write().await = LoaderState::Running;
                    break;
                }
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(100)) => {}
                    _ = stop_rx.changed() => {
                        if *stop_rx.borrow() {
                            terminate_child_with_grace(&mut child, LOADER_STOP_GRACE).await;
                            self.remove_socket_file();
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
                            terminate_child_with_grace(&mut child, LOADER_STOP_GRACE).await;
                            self.remove_socket_file();
                            return;
                        }
                    }
                }
            }

            #[cfg(windows)]
            drop(launch);
            self.remove_socket_file();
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
            *self.state.write().await = LoaderState::Error;
            return false;
        }

        *self.state.write().await = LoaderState::Starting;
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
// Standalone loader configuration (`<state>/loader/loader.toml`) and CLI helpers
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StandaloneLoaderConfig {
    pub version: String,
    pub listen: String,
    #[serde(default)]
    pub peers: Vec<String>,
    pub discovery: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mentat_url: Option<String>,
    /// Peer-to-peer downloads toggle (`None` -> enabled by default).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p2p: Option<bool>,
    /// Opt in to seeding verified peer-to-peer files (`None` -> disabled by default).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p2p_seed: Option<bool>,
    /// Cap on peer-to-peer download rate in bytes/sec (e.g. `"50M"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p2p_rate: Option<String>,
    /// Cap on peer-to-peer upload/seeding rate in bytes/sec (e.g. `"10M"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p2p_seed_rate: Option<String>,
    /// Enable NAT-PMP port mapping for peer-to-peer (`None` -> disabled by default).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p2p_port_map: Option<bool>,
    /// Peer-to-peer TCP listen port (`None` or `Some(0)` -> auto).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p2p_port: Option<u16>,
}

pub fn load_standalone_loader_config(paths: &Paths) -> Result<Option<StandaloneLoaderConfig>> {
    let path = paths.loader_config_file();
    let raw = match fs::read_to_string(&path) {
        Ok(s) => s,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            return Err(err).with_context(|| format!("failed to read {}", path.display()));
        }
    };
    let parsed: StandaloneLoaderConfig =
        toml::from_str(&raw).with_context(|| format!("failed to parse {}", path.display()))?;
    Ok(Some(parsed))
}

pub fn save_standalone_loader_config(paths: &Paths, cfg: &StandaloneLoaderConfig) -> Result<()> {
    let serialized = toml::to_string_pretty(cfg).context("failed to serialize loader.toml")?;
    write_atomic(&paths.loader_config_file(), serialized.as_bytes(), false)
}

pub fn resolve_loader_bin(paths: &Paths, explicit: Option<&Path>) -> Option<PathBuf> {
    if let Some(p) = explicit
        && !p.as_os_str().is_empty()
    {
        return Some(p.to_path_buf());
    }
    if let Ok(val) = std::env::var(LOADER_BIN_ENV)
        && !val.trim().is_empty()
    {
        return Some(PathBuf::from(val.trim()));
    }
    let current = paths
        .component_current_link(COMPONENT_MODEL_LOADER)
        .join(bin_name("model-loader"));
    if current.is_file() {
        return Some(current);
    }
    if let Some(latest) = latest_installed_component_bin(paths, COMPONENT_MODEL_LOADER) {
        return Some(latest);
    }
    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let candidate = dir.join(bin_name("model-loader"));
            if is_executable(&candidate) {
                return Some(candidate);
            }
        }
    }
    None
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StandaloneLoaderStatus {
    pub state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub listen: Option<String>,
    pub discovery: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mentat_url: Option<String>,
    pub socket_path: PathBuf,
    pub socket_ready: bool,
    pub catalog_models: usize,
    pub active_requests: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalog: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requests: Option<Value>,
}

pub fn query_standalone_loader_status(paths: &Paths) -> Result<StandaloneLoaderStatus> {
    let cfg = load_standalone_loader_config(paths)?;
    let pid = read_live_pid(&paths.loader_pid_file());
    let sock_path = paths.loader_dir().join(SOCKET_NAME);
    let loader_dir = paths.loader_dir();
    let catalog = query_loader_catalog_sync(&loader_dir);
    let requests = query_loader_requests_sync(&loader_dir);
    let socket_ready = catalog.is_some();

    let catalog_models = catalog
        .as_ref()
        .and_then(|v| v.get("models").and_then(Value::as_array))
        .map(Vec::len)
        .unwrap_or(0);
    let active_requests = requests
        .as_ref()
        .and_then(|v| {
            v.as_array()
                .or_else(|| v.get("requests").and_then(Value::as_array))
        })
        .map(Vec::len)
        .unwrap_or(0);

    let state = if socket_ready {
        "running"
    } else if pid.is_some() {
        "starting"
    } else {
        "off"
    };

    Ok(StandaloneLoaderStatus {
        state: state.to_string(),
        pid,
        listen: cfg.as_ref().map(|c| c.listen.clone()),
        discovery: cfg
            .as_ref()
            .map(|c| c.discovery.clone())
            .unwrap_or_else(|| "static".to_string()),
        mentat_url: cfg.and_then(|c| c.mentat_url),
        socket_path: sock_path,
        socket_ready,
        catalog_models,
        active_requests,
        catalog,
        requests,
    })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscoveredLoaderPeer {
    pub addr: String,
    pub source: String,
    pub alive: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub holdings: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LoaderPeersReport {
    pub discovery: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mentat_url: Option<String>,
    pub peers: Vec<DiscoveredLoaderPeer>,
}

/// Discovers LAN model-loader peers from Mentat `/status` (when running) plus configured static peers.
pub async fn query_loader_peers(paths: &Paths) -> Result<LoaderPeersReport> {
    let cfg = load_standalone_loader_config(paths)?;
    let configured_port = cfg
        .as_ref()
        .and_then(|c| c.listen.parse::<SocketAddrV4>().ok())
        .map(|a| a.port())
        .unwrap_or(DEFAULT_LOADER_PORT);

    let mentat_url = match cfg.as_ref().and_then(|c| c.mentat_url.clone()) {
        Some(url) => Some(url),
        None => detect_running_standalone_mentat(paths)
            .await
            .map(|ep| ep.http_url()),
    };

    let mut peers = Vec::new();
    let mut discovery = cfg
        .as_ref()
        .map(|c| c.discovery.clone())
        .unwrap_or_else(|| "static".to_string());

    if let Some(ref url) = mentat_url
        && let Some(status) = fetch_mentat_live_status(url).await
    {
        discovery = "mentat".to_string();
        if let Some(map) = status.get("peers").and_then(Value::as_object) {
            for (node_id, row) in map {
                let alive = row.get("alive").and_then(Value::as_bool).unwrap_or(true);
                let ip = row
                    .get("link_ip")
                    .and_then(Value::as_str)
                    .or_else(|| row.get("node_ip").and_then(Value::as_str))
                    .unwrap_or("");
                if ip.is_empty() {
                    continue;
                }
                let rec = row.get("records").and_then(|r| r.get("model-loader"));
                let port = rec
                    .and_then(|r| r.get("port"))
                    .and_then(Value::as_u64)
                    .and_then(|p| u16::try_from(p).ok())
                    .unwrap_or(configured_port);
                let holdings = rec
                    .and_then(|r| r.get("holdings"))
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .map(str::to_string)
                            .collect()
                    })
                    .unwrap_or_default();
                peers.push(DiscoveredLoaderPeer {
                    addr: format!("{ip}:{port}"),
                    source: "mentat".to_string(),
                    alive,
                    node_id: Some(node_id.clone()),
                    holdings,
                });
            }
        }
    }

    if let Some(cfg) = cfg {
        for static_peer in cfg.peers {
            if !peers.iter().any(|p| p.addr == static_peer) {
                peers.push(DiscoveredLoaderPeer {
                    addr: static_peer,
                    source: "static".to_string(),
                    alive: true,
                    node_id: None,
                    holdings: Vec::new(),
                });
            }
        }
    }

    Ok(LoaderPeersReport {
        discovery,
        mentat_url,
        peers,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::InstanceKnobs;
    use std::net::Ipv4Addr;

    #[test]
    fn serve_args_pick_local_listen_per_os() {
        let args = build_loader_serve_args(
            Path::new("store"),
            Path::new("catalog.toml"),
            SocketAddrV4::new(Ipv4Addr::LOCALHOST, DEFAULT_LOADER_PORT),
            &[],
            None,
            &LoaderP2pOptions::default(),
        );
        let i = args.iter().position(|a| a == "--local-listen").unwrap();
        let want = if cfg!(windows) {
            "127.0.0.1:7763"
        } else {
            "unix:model-loader.sock"
        };
        assert_eq!(args[i + 1], want);
        assert!(!args.iter().any(|a| a == "--no-p2p"));
        assert!(!args.iter().any(|a| a == "--p2p-seed"));
    }

    #[test]
    fn serve_args_propagate_p2p_flags() {
        let listen = SocketAddrV4::new(Ipv4Addr::LOCALHOST, DEFAULT_LOADER_PORT);

        // Default: peer-to-peer on, seeding off -> neither flag emitted.
        let default_args = build_loader_serve_args(
            Path::new("store"),
            Path::new("catalog.toml"),
            listen,
            &[],
            None,
            &LoaderP2pOptions::default(),
        );
        assert!(!default_args.contains(&"--no-p2p".to_string()));
        assert!(!default_args.contains(&"--p2p-seed".to_string()));
        assert!(!default_args.contains(&"--p2p-rate".to_string()));
        assert!(!default_args.contains(&"--p2p-seed-rate".to_string()));
        assert!(!default_args.contains(&"--p2p-port-map".to_string()));
        assert!(!default_args.contains(&"--p2p-port".to_string()));

        // Disabled peer-to-peer -> --no-p2p emitted.
        let no_p2p_args = build_loader_serve_args(
            Path::new("store"),
            Path::new("catalog.toml"),
            listen,
            &[],
            None,
            &LoaderP2pOptions {
                p2p: Some(false),
                ..Default::default()
            },
        );
        assert!(no_p2p_args.contains(&"--no-p2p".to_string()));
        assert!(!no_p2p_args.contains(&"--p2p-seed".to_string()));

        // Seeding + rate limits + port mapping + custom port.
        let full_args = build_loader_serve_args(
            Path::new("store"),
            Path::new("catalog.toml"),
            listen,
            &[],
            None,
            &LoaderP2pOptions {
                p2p: Some(true),
                p2p_seed: Some(true),
                p2p_rate: Some("50M".to_string()),
                p2p_seed_rate: Some("10M".to_string()),
                p2p_port_map: Some(true),
                p2p_port: Some(6881),
            },
        );
        assert!(!full_args.contains(&"--no-p2p".to_string()));
        assert!(full_args.contains(&"--p2p-seed".to_string()));
        assert!(full_args.contains(&"--p2p-port-map".to_string()));
        let rate_idx = full_args.iter().position(|a| a == "--p2p-rate").unwrap();
        assert_eq!(full_args[rate_idx + 1], "50M");
        let seed_rate_idx = full_args
            .iter()
            .position(|a| a == "--p2p-seed-rate")
            .unwrap();
        assert_eq!(full_args[seed_rate_idx + 1], "10M");
        let port_idx = full_args.iter().position(|a| a == "--p2p-port").unwrap();
        assert_eq!(full_args[port_idx + 1], "6881");
    }

    #[test]
    fn local_request_adds_bearer_only_with_token() {
        assert!(!local_request("GET", "/catalog", None).contains("Authorization"));
        assert!(
            local_request("GET", "/catalog", Some("tok"))
                .contains("Authorization: Bearer tok\r\nConnection: close\r\n\r\n")
        );
    }

    fn sample_instance(id: &str, gated: bool, hf: &str, extra: Option<&str>) -> DesiredInstance {
        let extra_block = match extra {
            Some(e) => format!("\n[weights.extra]\ndraft = \"{e}\"\n"),
            None => String::new(),
        };
        DesiredInstance {
            instance_id: id.to_string(),
            start_seq: 1,
            catalog_id: "cat1".to_string(),
            revision: 1,
            workload: "llm".to_string(),
            profile: None,
            gated,
            recipe_toml: format!(
                "name = \"test\"\n[weights]\nhf = \"{hf}\"{extra_block}\n[serve]\ntask = \"generate\"\n"
            ),
            budget_bytes: 1 << 30,
            disk_bytes: 0,
            min_tesserax: None,
            knobs: InstanceKnobs::default(),
            cluster: None,
        }
    }

    #[test]
    fn catalog_excludes_gated_and_matches_v020_schema() {
        let rev1 = "0123456789abcdef0123456789abcdef01234567";
        let rev2 = "fedcba9876543210fedcba9876543210fedcba98";
        let rev3 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

        let instances = vec![
            sample_instance(
                "inst00000001",
                false,
                &format!("Qwen/Qwen3-0.6B@{rev1}"),
                Some(&format!("Qwen/Qwen3-Draft@{rev2}")),
            ),
            sample_instance(
                "inst00000002",
                true,
                &format!("meta-llama/Gated-Model@{rev3}"),
                None,
            ),
        ];

        let catalog = build_catalog(&instances);
        assert_eq!(catalog.models.len(), 2);
        assert_eq!(catalog.models[0].name, "Qwen--Qwen3-0.6B");
        assert_eq!(catalog.models[0].revision, rev1);
        assert_eq!(
            catalog.models[0].source.kind.as_deref(),
            Some("huggingface")
        );
        assert_eq!(
            catalog.models[0].source.repo.as_deref(),
            Some("Qwen/Qwen3-0.6B")
        );
        assert_eq!(catalog.models[0].source.magnet, None);

        assert_eq!(catalog.models[1].name, "Qwen--Qwen3-Draft");
        assert_eq!(catalog.models[1].revision, rev2);

        let rendered = render_catalog_toml(&catalog).unwrap();
        let reparsed: LoaderCatalog = toml::from_str(&rendered).unwrap();
        assert_eq!(reparsed, catalog);
        assert!(!rendered.contains("meta-llama"));
    }

    #[test]
    fn catalog_includes_dual_and_p2p_only_magnets_and_excludes_gated() {
        let rev1 = "0123456789abcdef0123456789abcdef01234567";
        let rev2 = "fedcba9876543210fedcba9876543210fedcba98";
        let v2 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let v1 = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        let dual_magnet = format!("magnet:?xt=urn:btmh:1220{v2}&xt=urn:btih:{v1}");
        let p2p_only_magnet = format!("magnet:?xt=urn:btmh:1220{v2}");
        let gated_magnet = format!("magnet:?xt=urn:btih:{v1}");

        let dual_inst = DesiredInstance {
            instance_id: "inst00000010".to_string(),
            start_seq: 1,
            catalog_id: "dual".to_string(),
            revision: 1,
            workload: "llm".to_string(),
            profile: None,
            gated: false,
            recipe_toml: format!(
                "name = \"dual\"\n[weights]\nhf = \"kindlingai/dual-model@{rev1}\"\nmagnet = \"{dual_magnet}\"\n[serve]\ntask = \"generate\"\n"
            ),
            budget_bytes: 1 << 30,
            disk_bytes: 0,
            min_tesserax: None,
            knobs: InstanceKnobs::default(),
            cluster: None,
        };
        let p2p_only_inst = DesiredInstance {
            instance_id: "inst00000011".to_string(),
            start_seq: 1,
            catalog_id: "p2p-cat".to_string(),
            revision: 1,
            workload: "llm".to_string(),
            profile: None,
            gated: false,
            recipe_toml: format!(
                "name = \"glm-5.3-exlr8\"\n[weights]\nmagnet = \"{p2p_only_magnet}\"\nrevision = \"abc1234\"\n[serve]\ntask = \"generate\"\n"
            ),
            budget_bytes: 1 << 30,
            disk_bytes: 0,
            min_tesserax: None,
            knobs: InstanceKnobs::default(),
            cluster: None,
        };
        let gated_inst = DesiredInstance {
            instance_id: "inst00000012".to_string(),
            start_seq: 1,
            catalog_id: "gated".to_string(),
            revision: 1,
            workload: "llm".to_string(),
            profile: None,
            gated: true,
            recipe_toml: format!(
                "name = \"gated\"\n[weights]\nhf = \"meta-llama/Gated@{rev2}\"\nmagnet = \"{gated_magnet}\"\n[serve]\ntask = \"generate\"\n"
            ),
            budget_bytes: 1 << 30,
            disk_bytes: 0,
            min_tesserax: None,
            knobs: InstanceKnobs::default(),
            cluster: None,
        };

        let catalog = build_catalog(&[dual_inst, p2p_only_inst, gated_inst]);
        assert_eq!(catalog.models.len(), 2);

        let p2p = catalog
            .models
            .iter()
            .find(|m| m.name == "glm-5.3-exlr8")
            .expect("p2p-only model");
        assert_eq!(p2p.revision, "abc1234");
        assert_eq!(p2p.source.kind, None);
        assert_eq!(p2p.source.repo, None);
        assert_eq!(p2p.source.magnet.as_deref(), Some(p2p_only_magnet.as_str()));

        let dual = catalog
            .models
            .iter()
            .find(|m| m.name == "kindlingai--dual-model")
            .expect("dual-source model");
        assert_eq!(dual.revision, rev1);
        assert_eq!(dual.source.kind.as_deref(), Some("huggingface"));
        assert_eq!(dual.source.repo.as_deref(), Some("kindlingai/dual-model"));
        assert_eq!(dual.source.magnet.as_deref(), Some(dual_magnet.as_str()));

        let rendered = render_catalog_toml(&catalog).unwrap();
        assert!(!rendered.contains("meta-llama"));
        assert!(!rendered.contains(&gated_magnet));
        let reparsed: LoaderCatalog = toml::from_str(&rendered).unwrap();
        assert_eq!(reparsed, catalog);
    }

    #[test]
    fn network_validation_drops_off_network_peers_and_refuses_off_network_listen() {
        let ifaces = vec![Interface {
            name: "eth0".to_string(),
            addrs: vec![(Ipv4Addr::new(192, 168, 1, 10), 24)],
            default_route: true,
            rdma: vec![],
        }];

        let spec = DesiredModelLoader {
            version: "0.2.0".to_string(),
            listen: "192.168.1.10:7762".to_string(),
            peers: vec![
                "192.168.1.20:7762".to_string(),
                "10.99.0.5:7762".to_string(),
                "8.8.8.8:7762".to_string(),
                "not-an-addr".to_string(),
            ],
            ..Default::default()
        };
        let (listen, peers) = validate_loader_network(&spec, &ifaces, false).unwrap();
        assert_eq!(listen.to_string(), "192.168.1.10:7762");
        assert_eq!(peers, vec!["192.168.1.20:7762".to_string()]);

        let bad_listen = DesiredModelLoader {
            version: "0.2.0".to_string(),
            listen: "8.8.8.8:7762".to_string(),
            peers: vec![],
            ..Default::default()
        };
        assert!(validate_loader_network(&bad_listen, &ifaces, false).is_err());
    }
}
