use crate::components::{COMPONENT_MODEL_LOADER, ComponentError};
use crate::donate::{ComponentResolver, DefaultComponentResolver};
use crate::net::{Interface, interfaces, is_ip_in_local_networks};
use crate::paths::{Paths, write_atomic};
use crate::proto::{DesiredInstance, DesiredModelLoader, LoaderState, LoaderStatus};
use crate::recipe::validate_recipe;
use crate::supervisor::{open_truncated_log, terminate_child_with_grace};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs;
use std::io::{Read, Write};
use std::net::SocketAddrV4;
use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::process::Command;
use tokio::sync::{Mutex, RwLock, watch};
use tokio::task::JoinHandle;

const LOADER_STOP_GRACE: Duration = Duration::from_secs(10);
const CRASH_WINDOW: Duration = Duration::from_secs(600);
const CRASH_BACKOFF_SECS: [u64; 5] = [2, 4, 8, 16, 32];
const MAX_CRASHES_IN_WINDOW: usize = 6;
const SOCKET_NAME: &str = "model-loader.sock";
const UNIX_SYNC_TIMEOUT: Duration = Duration::from_secs(2);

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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct LoaderCatalogSource {
    #[serde(rename = "type")]
    pub kind: String,
    pub repo: String,
}

/// Builds a `model-loader` v0.2.0 `catalog.toml` structure from every non-gated desired instance's
/// pinned `weights.hf` and `weights.extra` repositories.
pub fn build_catalog(desired_instances: &[DesiredInstance]) -> LoaderCatalog {
    let mut pinned: BTreeSet<(String, String)> = BTreeSet::new();
    for inst in desired_instances {
        if inst.gated {
            continue;
        }
        if let Ok(validated) = validate_recipe(&inst.recipe_toml) {
            for (repo, rev) in validated.pinned_repos {
                pinned.insert((repo, rev));
            }
        }
    }

    let models = pinned
        .into_iter()
        .map(|(repo, revision)| LoaderCatalogModel {
            name: loader_model_name(&repo),
            revision,
            source: LoaderCatalogSource {
                kind: "huggingface".to_string(),
                repo,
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
        .filter(|m| m.source.kind == "huggingface" && !m.source.repo.is_empty())
        .map(|m| (m.name, m.source.repo))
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

fn unix_http_request_sync(sock_path: &Path, method: &str, path: &str) -> Option<(u16, Vec<u8>)> {
    let mut stream = StdUnixStream::connect(sock_path).ok()?;
    let _ = stream.set_read_timeout(Some(UNIX_SYNC_TIMEOUT));
    let _ = stream.set_write_timeout(Some(UNIX_SYNC_TIMEOUT));
    let req = format!("{method} {path} HTTP/1.0\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).ok()?;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).ok()?;
    parse_http_response(&raw)
}

/// Sends `DELETE /requests/<name>` over the model-loader unix socket.
/// Returns `true` on HTTP 2xx, `false` on 404 or connection error.
pub fn delete_loader_request_sync(sock_path: &Path, name: &str) -> bool {
    let path = format!("/requests/{name}");
    matches!(
        unix_http_request_sync(sock_path, "DELETE", &path),
        Some((200..=299, _))
    )
}

/// Lists active request names targeting `model_name` via `GET /requests`.
pub fn find_loader_requests_for_model_sync(sock_path: &Path, model_name: &str) -> Vec<String> {
    let Some((200, body)) = unix_http_request_sync(sock_path, "GET", "/requests") else {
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

async fn check_loader_catalog_ready(sock_path: &Path) -> bool {
    let Ok(Ok(mut stream)) =
        tokio::time::timeout(Duration::from_secs(1), UnixStream::connect(sock_path)).await
    else {
        return false;
    };
    let req = b"GET /catalog HTTP/1.0\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    if tokio::time::timeout(Duration::from_secs(1), stream.write_all(req))
        .await
        .is_err()
    {
        return false;
    }
    let mut raw = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(1), stream.read_to_end(&mut raw)).await;
    matches!(parse_http_response(&raw), Some((200, _)))
}

pub type IfaceProvider = Arc<dyn Fn() -> Vec<Interface> + Send + Sync>;

struct ActiveLoader {
    spec: DesiredModelLoader,
    catalog_toml: String,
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
            state: Arc::new(RwLock::new(LoaderState::Off)),
            ever_configured: RwLock::new(false),
            active: Mutex::new(None),
        })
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

        // Skip restart if spec and catalog are unchanged and task is still active.
        {
            let guard = self.active.lock().await;
            if let Some(ref active) = *guard
                && active.spec == spec
                && active.catalog_toml == catalog_toml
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
        let task = tokio::spawn(async move {
            mgr.supervise_loader(spec_clone, listen, filtered_peers, catalog_path, stop_rx)
                .await;
        });

        let mut guard = self.active.lock().await;
        *guard = Some(ActiveLoader {
            spec,
            catalog_toml,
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
        let _ = fs::remove_file(self.socket_file());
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
        catalog_path: PathBuf,
        mut stop_rx: watch::Receiver<bool>,
    ) {
        let mut crash_times: VecDeque<Instant> = VecDeque::new();
        let store_dir = self.loader_dir();
        let log_path = store_dir.join("log");
        let sock_path = self.socket_file();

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

            let Ok((stdout_file, stderr_file)) = open_truncated_log(&log_path) else {
                *self.state.write().await = LoaderState::Error;
                return;
            };

            let _ = fs::remove_file(&sock_path);

            let mut cmd = Command::new(&bin_path);
            cmd.arg("serve")
                .arg("--mode")
                .arg("both")
                .arg("--store")
                .arg(&store_dir)
                .arg("--catalog")
                .arg(&catalog_path)
                .arg("--listen")
                .arg(listen.to_string())
                .arg("--local-listen")
                .arg(format!("unix:{SOCKET_NAME}"))
                .arg("--discovery")
                .arg("static");

            if !peers.is_empty() {
                cmd.arg("--peers").arg(peers.join(","));
            }

            // Cleared env: PATH and HOME only. NEVER pass HF_TOKEN.
            cmd.env_clear();
            cmd.env("PATH", "/usr/bin:/bin");
            cmd.env("HOME", &store_dir);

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

            // Wait for local unix socket readiness (`GET /catalog` == 200).
            let mut ready = false;
            loop {
                if *stop_rx.borrow() {
                    terminate_child_with_grace(&mut child, LOADER_STOP_GRACE).await;
                    let _ = fs::remove_file(&sock_path);
                    return;
                }
                if let Ok(Some(_)) = child.try_wait() {
                    break;
                }
                if sock_path.exists() && check_loader_catalog_ready(&sock_path).await {
                    ready = true;
                    *self.state.write().await = LoaderState::Running;
                    break;
                }
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(100)) => {}
                    _ = stop_rx.changed() => {
                        if *stop_rx.borrow() {
                            terminate_child_with_grace(&mut child, LOADER_STOP_GRACE).await;
                            let _ = fs::remove_file(&sock_path);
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
                            let _ = fs::remove_file(&sock_path);
                            return;
                        }
                    }
                }
            }

            let _ = fs::remove_file(&sock_path);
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::InstanceKnobs;
    use std::net::Ipv4Addr;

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
        assert_eq!(catalog.models[0].source.kind, "huggingface");
        assert_eq!(catalog.models[0].source.repo, "Qwen/Qwen3-0.6B");

        assert_eq!(catalog.models[1].name, "Qwen--Qwen3-Draft");
        assert_eq!(catalog.models[1].revision, rev2);

        let rendered = render_catalog_toml(&catalog).unwrap();
        let reparsed: LoaderCatalog = toml::from_str(&rendered).unwrap();
        assert_eq!(reparsed, catalog);
        assert!(!rendered.contains("meta-llama"));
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
        };
        let (listen, peers) = validate_loader_network(&spec, &ifaces, false).unwrap();
        assert_eq!(listen.to_string(), "192.168.1.10:7762");
        assert_eq!(peers, vec!["192.168.1.20:7762".to_string()]);

        let bad_listen = DesiredModelLoader {
            version: "0.2.0".to_string(),
            listen: "8.8.8.8:7762".to_string(),
            peers: vec![],
        };
        assert!(validate_loader_network(&bad_listen, &ifaces, false).is_err());
    }
}
