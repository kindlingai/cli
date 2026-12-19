use super::*;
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

/// `<state>/mentat/mesh.toml`. Secret in `<state>/mentat/secret` (`0600`).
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
        .join(bin_name("mentatd"));
    if current.is_file() {
        return Some(current);
    }
    if let Some(latest) = latest_installed_component_bin(paths, COMPONENT_MENTAT) {
        return Some(latest);
    }
    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let candidate = dir.join(bin_name("mentatd"));
            if is_executable(&candidate) {
                return Some(candidate);
            }
        }
    }
    None
}

pub fn resolve_mentat_serve_bin(mentatd_bin: &Path) -> Option<PathBuf> {
    if let Some(parent) = mentatd_bin.parent() {
        let sibling = parent.join(bin_name("mentatd-serve"));
        if sibling.is_file() {
            return Some(sibling);
        }
    }
    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let candidate = dir.join(bin_name("mentatd-serve"));
            if is_executable(&candidate) {
                return Some(candidate);
            }
        }
    }
    None
}

pub fn read_live_pid(pid_file: &Path) -> Option<u32> {
    let raw = fs::read_to_string(pid_file).ok()?;
    let pid: u32 = raw.trim().parse().ok()?;
    if pid == 0 {
        return None;
    }
    if pid_alive(pid) { Some(pid) } else { None }
}

pub async fn stop_pid_file(pid_file: &Path, grace: Duration) -> bool {
    let Some(pid) = read_live_pid(pid_file) else {
        let _ = fs::remove_file(pid_file);
        return false;
    };
    terminate_pid(pid);
    let deadline = Instant::now() + grace;
    while Instant::now() < deadline {
        if !pid_alive(pid) {
            let _ = fs::remove_file(pid_file);
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    kill_pid(pid);
    let _ = fs::remove_file(pid_file);
    true
}

/// Detects a running standalone `mesh up` via pid and `/healthz`.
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
