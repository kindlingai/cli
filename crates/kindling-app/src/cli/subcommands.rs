use super::*;

#[derive(Subcommand)]
pub(super) enum MeshCommands {
    /// Generate a 256-bit mesh secret (mode 0600) and write `<state>/mentat/mesh.toml`.
    Init {
        /// Local LAN IPv4 address to bind (auto-detected if omitted).
        #[arg(long)]
        bind: Option<String>,
        /// Mentat control TCP port (default: 6379).
        #[arg(long, default_value_t = DEFAULT_MENTAT_PORT)]
        port: u16,
        /// Mentat HTTP status TCP port (defaults to port + 1).
        #[arg(long)]
        http_port: Option<u16>,
        /// Optional mentatd-serve router port (default: 6381).
        #[arg(long, default_value_t = DEFAULT_MENTAT_ROUTER_PORT)]
        router_port: u16,
        /// Mesh universe name (default: default).
        #[arg(long, default_value = DEFAULT_MENTAT_UNIVERSE)]
        universe: String,
        /// Comma-separated peer control addresses (`ip:port`).
        #[arg(long, value_delimiter = ',')]
        peers: Vec<String>,
        #[arg(
            long,
            help = format!("Mentat component version (signed stable channel, fallback {DEFAULT_MENTAT_VERSION}).")
        )]
        version: Option<String>,
        /// Overwrite existing mesh.toml and regenerate secret.
        #[arg(long)]
        force: bool,
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Start the mentatd mesh daemon on a verified LAN address.
    Up {
        /// Override local LAN IPv4 address.
        #[arg(long)]
        bind: Option<String>,
        /// Override control TCP port.
        #[arg(long)]
        port: Option<u16>,
        /// Override HTTP status TCP port.
        #[arg(long)]
        http_port: Option<u16>,
        /// Override comma-separated peer control addresses (`ip:port`).
        #[arg(long, value_delimiter = ',')]
        peers: Vec<String>,
        /// Copy mesh secret from this file into `<state>/mentat/secret` (mode 0600).
        #[arg(long)]
        secret_file: Option<PathBuf>,
        /// Override mesh universe name.
        #[arg(long)]
        universe: Option<String>,
        /// Override mentat component version.
        #[arg(long)]
        version: Option<String>,
        /// Explicit path to the mentatd binary.
        #[arg(long)]
        mentat_bin: Option<PathBuf>,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Stop the managed mentatd daemon and optional router.
    Down {
        /// Also delete `<state>/mentat/secret`.
        #[arg(long)]
        purge_secret: bool,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Show local mesh configuration, health, and discovered peers.
    Status {
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Manage the optional mentatd-serve LAN OpenAI and MCP router.
    Router {
        #[command(subcommand)]
        action: MeshRouterCommands,
    },
}

#[derive(Subcommand)]
pub(super) enum MeshRouterCommands {
    /// Start the mentatd-serve LAN router.
    Up {
        /// Router listening port (defaults to router_port in mesh.toml or 6381).
        #[arg(long)]
        port: Option<u16>,
        /// Path to mentatd, used to locate sibling mentatd-serve.
        #[arg(long)]
        mentat_bin: Option<PathBuf>,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Stop the mentatd-serve LAN router.
    Down {
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Show mentatd-serve router status.
    Status {
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
#[allow(clippy::large_enum_variant)]
pub(super) enum LoaderCommands {
    /// Start the managed model-loader daemon under `<state>/loader`.
    Up {
        /// LAN HTTP listen address (`ip:port`). Auto-detected on LAN if omitted.
        #[arg(long)]
        listen: Option<String>,
        /// Comma-separated static peer addresses (`ip:port`).
        #[arg(long, value_delimiter = ',')]
        peers: Vec<String>,
        /// Peer discovery backend (`auto`, `mentat`, or `static`).
        #[arg(long, default_value = "auto")]
        discovery: String,
        /// Explicit local mentatd HTTP base URL for `--discovery mentat`.
        #[arg(long)]
        mentat_url: Option<String>,
        #[arg(
            long,
            help = format!("model-loader component version (signed stable channel, fallback {DEFAULT_LOADER_VERSION}).")
        )]
        version: Option<String>,
        /// Explicit path to the model-loader binary.
        #[arg(long)]
        loader_bin: Option<PathBuf>,
        /// Disable peer-to-peer downloads.
        #[arg(long)]
        no_p2p: bool,
        /// Opt in to seeding verified peer-to-peer files.
        #[arg(long)]
        p2p_seed: bool,
        /// Cap on peer-to-peer download rate in bytes/sec (e.g. `50M`).
        #[arg(long, value_name = "RATE")]
        p2p_rate: Option<String>,
        /// Cap on peer-to-peer upload/seeding rate in bytes/sec (e.g. `10M`).
        #[arg(long, value_name = "RATE")]
        p2p_seed_rate: Option<String>,
        /// Enable NAT-PMP port mapping for peer-to-peer on home networks.
        #[arg(long)]
        p2p_port_map: bool,
        /// Peer-to-peer TCP listen port (`0` chooses an available port).
        #[arg(long, value_name = "PORT")]
        p2p_port: Option<u16>,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Stop the managed model-loader daemon.
    Down {
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Query model-loader Unix socket status (`/catalog` and `/requests`).
    Status {
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Show discovered LAN model-loader peers.
    Peers {
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
pub(super) enum DaemonCommands {
    /// Run the Kindling daemon in the foreground (systemd/launchd ExecStart target).
    Run {
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
        /// Explicit path to the tesserax binary.
        #[arg(long)]
        tesserax: Option<PathBuf>,
    },
    /// Show whether the local daemon runs, and its mode.
    Status {
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Stop the running local daemon cleanly.
    Stop {
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Windows Scheduled Task entry: run the daemon, restarting it.
    #[cfg(windows)]
    #[command(hide = true)]
    Supervise {
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
pub(super) enum RecipeCommands {
    /// List available recipes from kindlingai/recipes index.json.
    List {
        /// Filter by hardware ID, name, or alias (substring match).
        #[arg(long)]
        hardware: Option<String>,
        /// Filter by compute backend (cuda, metal, rocm, intel).
        #[arg(long)]
        backend: Option<String>,
        /// Only recipes auto-selection may pick on this GPU arch (`sm_120`).
        #[arg(long)]
        arch: Option<String>,
        /// Filter by model ID or title (substring match).
        #[arg(long)]
        model: Option<String>,
        /// Include retired recipes.
        #[arg(long)]
        all: bool,
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
        /// Override recipes repository (`owner/repo`, local path, or HTTP URL).
        #[arg(long)]
        repo: Option<String>,
        /// Override recipes git ref (branch, tag, or commit).
        #[arg(long = "ref")]
        git_ref: Option<String>,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Show metadata and recipe.toml for a recipe ID or path.
    Show {
        /// Recipe ID, index path, or local file/directory path.
        id: String,
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
        /// Override recipes repository.
        #[arg(long)]
        repo: Option<String>,
        /// Override recipes git ref.
        #[arg(long = "ref")]
        git_ref: Option<String>,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Fetch a recipe folder locally (parity with @kindlingai/recipe).
    Fetch {
        /// Recipe ID or index path.
        id: String,
        /// Optional destination directory (defaults to ./<id>).
        dir: Option<PathBuf>,
        /// Destination directory (overrides positional dir).
        #[arg(long)]
        out: Option<PathBuf>,
        /// Create a git repo with the recipe's own history there.
        #[arg(long)]
        history: bool,
        /// Override recipes repository (`owner/repo`, local path, or HTTP URL).
        #[arg(long)]
        repo: Option<String>,
        /// Override recipes git ref (branch, tag, or commit).
        #[arg(long = "ref")]
        git_ref: Option<String>,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Estimate memory requirements and hardware fit using `tesserax size`.
    Size {
        /// Recipe ID, index path, or local recipe TOML/directory path.
        target: String,
        /// Optional recipe profile name.
        #[arg(long)]
        profile: Option<String>,
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
        /// Override recipes repository.
        #[arg(long)]
        repo: Option<String>,
        /// Override recipes git ref.
        #[arg(long = "ref")]
        git_ref: Option<String>,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
        /// Explicit path to the tesserax binary.
        #[arg(long)]
        tesserax: Option<PathBuf>,
    },
    /// Validate a recipe TOML file or directory against the allowlist.
    Check {
        /// Path to recipe.toml or a recipe directory.
        path: PathBuf,
    },
    /// Benchmark with Realmark (alias for `kindling bench`).
    Bench(Box<BenchCliArgs>),
}

#[derive(Subcommand)]
pub(super) enum ModelCommands {
    /// List cached model weights with disk sizes.
    Ls {
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Pre-fetch model weights using `tesserax fetch`.
    Pull {
        /// Hugging Face repo (`owner/name[@rev]`), recipe ID, or local recipe path.
        target: String,
        /// Override recipes repository (when pulling by recipe ID).
        #[arg(long)]
        repo: Option<String>,
        /// Override recipes git ref.
        #[arg(long = "ref")]
        git_ref: Option<String>,
        /// Disable peer-to-peer downloads.
        #[arg(long)]
        no_p2p: bool,
        /// Opt in to seeding verified peer-to-peer files.
        #[arg(long)]
        p2p_seed: bool,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
        /// Explicit path to the tesserax binary.
        #[arg(long)]
        tesserax: Option<PathBuf>,
    },
    /// Remove cached model weights from disk.
    Rm {
        /// Model repository (`owner/name`) or cached model name.
        repo: String,
        /// Remove even if referenced by local.toml.
        #[arg(long)]
        force: bool,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Manage the Hugging Face access token (`<state>/hf_token`, mode 0600).
    HfToken {
        #[command(subcommand)]
        action: HfTokenCommands,
    },
    /// Reuse an existing Tessera cache directory to avoid re-downloads.
    WeightsDir {
        #[command(subcommand)]
        action: WeightsDirCommands,
    },
}

#[derive(Subcommand)]
pub(super) enum WeightsDirCommands {
    /// Point Kindling at an existing Tessera recipes/weights cache directory.
    Set {
        /// Existing Tessera recipes cache root or its `hf/` subdirectory.
        path: PathBuf,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Show the active weights cache directory.
    Status {
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Reset to the default `<state>/recipes` weights cache directory.
    Clear {
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
pub(super) enum HfTokenCommands {
    /// Store a Hugging Face token (0600): prompt, stdin or `--token`.
    Set {
        /// Token value. Omitted: masked TTY prompt or one stdin line.
        #[arg(long)]
        token: Option<String>,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Check whether a Hugging Face token is configured.
    Status {
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Remove the stored Hugging Face token.
    Clear {
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
pub(super) enum ComponentCommands {
    /// Show installed components, active versions, and disk usage.
    Status {
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Download and verify signed components.
    Install {
        /// Component names (or name@version, or "all").
        targets: Vec<String>,
        /// Target compute backend (auto-detected if omitted).
        #[arg(long)]
        backend: Option<String>,
        /// Channel to resolve when unpinned (stable or canary).
        #[arg(long, default_value = "stable")]
        channel: String,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Update signed components to the latest on a channel.
    Update {
        /// Component names to update (defaults to installed components, or `tesserax`).
        targets: Vec<String>,
        /// Target compute backend (auto-detected if omitted).
        #[arg(long)]
        backend: Option<String>,
        /// Release channel to query (stable or canary).
        #[arg(long, default_value = "stable")]
        channel: String,
        /// Only check if newer component versions are available without installing.
        #[arg(long)]
        check: bool,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Remove unused older component versions.
    Prune {
        /// Number of versions to keep per component (minimum 1).
        #[arg(long, default_value_t = 1)]
        keep: usize,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Re-verify installed components against signed manifests and SHA-256 digests.
    Verify {
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Export verified components into a portable offline bundle (.tar.gz).
    Export {
        /// Output archive path.
        #[arg(long)]
        out: PathBuf,
        /// Target platform for online staging export (e.g. linux-x64, darwin-arm64).
        #[arg(long)]
        platform: Option<String>,
        /// Staging export backend (cuda, rocm, metal, intel, host).
        #[arg(long)]
        backend: Option<String>,
        /// Fetch signed components from release server, not local cache.
        #[arg(long)]
        online: bool,
        /// Channel to resolve when fetching unpinned versions online.
        #[arg(long, default_value = "stable")]
        channel: String,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
        /// Component names or name@version (cache mode default: all installed).
        targets: Vec<String>,
    },
    /// Import and verify an offline component bundle (.tar.gz).
    Import {
        /// Path to the component bundle archive.
        archive: PathBuf,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
}
