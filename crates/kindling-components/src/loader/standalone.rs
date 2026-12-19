use super::*;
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
    /// Opt in to seeding verified P2P files (default off).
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

fn load_standalone_loader_config(paths: &Paths) -> Result<Option<StandaloneLoaderConfig>> {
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

/// LAN loader peers from Mentat `/status` plus static peers.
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
