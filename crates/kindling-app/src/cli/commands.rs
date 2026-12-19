use super::*;

#[derive(Subcommand)]
pub(super) enum Commands {
    /// Run interactively/one-shot, or start daemon (service mode, no model).
    Run {
        /// Recipe ID, recipe TOML/directory, or pinned HF `owner/name@<sha>`.
        model: Option<String>,
        /// Optional one-shot prompt (omit for interactive chat or foreground serving).
        prompt: Option<String>,
        /// Bind host for local serving.
        #[arg(long, default_value = "127.0.0.1")]
        host: String,
        /// Port for local serving (0 picks an ephemeral port).
        #[arg(long, default_value_t = 0)]
        port: u16,
        /// Optional recipe profile name.
        #[arg(long)]
        profile: Option<String>,
        /// v2 recipe variant (default: the engine picks).
        #[arg(long)]
        variant: Option<String>,
        /// Runtime knobs as `key=value` pairs (e.g. `max_model_len=8192,slots=4`).
        #[arg(long = "knobs", value_delimiter = ',')]
        knobs: Vec<String>,
        /// Override max_model_len knob.
        #[arg(long)]
        max_model_len: Option<u64>,
        /// Override concurrent slots knob.
        #[arg(long)]
        slots: Option<u64>,
        /// Override kv_cache_tokens knob.
        #[arg(long)]
        kv_cache_tokens: Option<u64>,
        /// Override served model name.
        #[arg(long)]
        name: Option<String>,
        /// Default reasoning effort for requests that set none (`low`, `high`).
        #[arg(long)]
        default_reasoning_effort: Option<String>,
        /// Override recipes repository (e.g. `owner/repo`, local path, or HTTP URL).
        #[arg(long)]
        repo: Option<String>,
        /// Override recipes git ref (branch, tag, or commit).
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
    /// Serve an OpenAI-compatible HTTP API, foreground or detached via daemon.
    Serve {
        /// Recipe ID, recipe TOML/directory, or pinned HF `owner/name@<sha>`.
        model: String,
        /// Run detached via the local daemon (`local.toml`/`control.sock`).
        #[arg(short = 'd', long = "detach")]
        detach: bool,
        /// Bind host address.
        #[arg(long, default_value = "127.0.0.1")]
        host: String,
        /// Listening port (default: 8080).
        #[arg(long, default_value_t = 8080)]
        port: u16,
        /// Optional recipe profile name.
        #[arg(long)]
        profile: Option<String>,
        /// Runtime knobs as `key=value` pairs (e.g. `max_model_len=8192,slots=4`).
        #[arg(long = "knobs", value_delimiter = ',')]
        knobs: Vec<String>,
        /// Override max_model_len knob.
        #[arg(long)]
        max_model_len: Option<u64>,
        /// Override concurrent slots knob.
        #[arg(long)]
        slots: Option<u64>,
        /// Override kv_cache_tokens knob.
        #[arg(long)]
        kv_cache_tokens: Option<u64>,
        /// Override served model name.
        #[arg(long)]
        name: Option<String>,
        /// Default reasoning effort for requests that set none (`low`, `high`).
        #[arg(long)]
        default_reasoning_effort: Option<String>,
        /// Memory budget GiB (0 = auto). Portal-linked `-d` rejects it.
        #[arg(long)]
        budget_gb: Option<u64>,
        /// Override recipes repository.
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
    /// Show daemon status and running model instances.
    #[command(visible_alias = "ps")]
    Status {
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Stop one or all local standalone-daemon model instances.
    Stop {
        /// Instance ID, unique ID prefix, model name, or recipe source.
        target: Option<String>,
        /// Stop all local model instances.
        #[arg(long)]
        all: bool,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Show daemon or model instance logs.
    Logs {
        /// Model name, catalog ID or instance ID (omit: daemon.log).
        target: Option<String>,
        /// Number of trailing lines to show.
        #[arg(short = 'n', long = "lines", default_value_t = 100)]
        lines: usize,
        /// Stream newly appended log lines.
        #[arg(short = 'f', long = "follow")]
        follow: bool,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Browse, fetch, size, and validate Kindling recipes.
    Recipes {
        #[command(subcommand)]
        action: RecipeCommands,
    },
    /// Manage cached model weights and Hugging Face credentials.
    Models {
        #[command(subcommand)]
        action: ModelCommands,
    },
    /// Benchmark a recipe (managed tesserax) or OpenAI-compatible endpoint (Realmark).
    Bench(Box<BenchCliArgs>),
    /// Manage your Kindling account credentials and machine Portal link.
    Auth {
        #[command(subcommand)]
        action: AuthCommands,
    },
    /// Watch for Campfire encoding jobs, or manage contributions.
    #[command(args_conflicts_with_subcommands = true)]
    Campfire {
        #[command(subcommand)]
        action: Option<CampfireCommands>,
        #[command(flatten)]
        encode: Box<EncodeArgs>,
    },
    /// Inspect hardware, GPU backend, RDMA, memlock, components, and daemon health.
    #[command(visible_alias = "hw")]
    Doctor {
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
        /// Show the engine's pick for this v2 recipe model.
        #[arg(long)]
        model: Option<String>,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
        /// Explicit path to the tesserax binary.
        #[arg(long)]
        tesserax: Option<PathBuf>,
    },
    /// Manage local Kindling system services and runtime components.
    System {
        #[command(subcommand)]
        action: SystemCommands,
    },
    /// Check for or apply CLI updates (package-manager aware).
    Update {
        /// Only check if a newer version is available without installing.
        #[arg(long)]
        check: bool,
        /// Release channel to query (stable or canary).
        #[arg(long)]
        channel: Option<String>,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Print CLI, tesserax, and install origin information.
    Version {
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Stop and remove service, binary symlink, optionally state directory.
    Uninstall {
        /// Delete the state directory (credentials, logs, cached weights, and versions).
        #[arg(long)]
        purge: bool,
        /// Uninstall the system service.
        #[arg(long, conflicts_with = "user")]
        system: bool,
        /// Uninstall the user service.
        #[arg(long, conflicts_with = "system")]
        user: bool,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Hidden alias for `kindling system daemon` (services, installers).
    #[command(hide = true)]
    Daemon {
        #[command(subcommand)]
        action: DaemonCommands,
    },
    /// Hidden alias for `kindling system components` (used by installers).
    #[command(hide = true)]
    Components {
        #[command(subcommand)]
        action: ComponentCommands,
    },
    /// Hidden alias for `kindling auth link` (installers, Portal UI).
    #[command(hide = true)]
    Link(LinkArgs),
    /// Hidden compatibility alias for `kindling auth unlink`.
    #[command(hide = true)]
    Unlink {
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
pub(super) enum SystemCommands {
    /// Manage local consent for GPU lending.
    Lend {
        #[command(subcommand)]
        action: LendCommands,
    },
    /// Manage signed runtime components (tesserax, model-loader, mentat, exlr8enc, realmark).
    Components {
        #[command(subcommand)]
        action: ComponentCommands,
    },
    /// Manage the local Kindling daemon process.
    Daemon {
        #[command(subcommand)]
        action: DaemonCommands,
    },
    /// Manage the local Mentat LAN mesh daemon and optional router.
    #[command(visible_alias = "mentat")]
    Mesh {
        #[command(subcommand)]
        action: MeshCommands,
    },
    /// Manage the local LAN weight distribution daemon (model-loader).
    Loader {
        #[command(subcommand)]
        action: LoaderCommands,
    },
}

#[derive(Subcommand)]
pub(super) enum LendCommands {
    /// Enable GPU lending (Linux only).
    On {
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Disable GPU lending.
    Off {
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Show whether GPU lending is enabled locally.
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
pub(super) enum AuthCommands {
    /// Sign in. CLI credentials are stored apart from machine link.
    Login {
        /// Use device code flow (RFC 8628), not a browser callback.
        #[arg(long, alias = "no-browser")]
        device: bool,
        /// Authenticate non-interactively with a `kdu_*` CLI token (or set KINDLING_CLI_TOKEN).
        #[arg(long)]
        token: Option<String>,
        /// Override the Portal base URL.
        #[arg(long)]
        portal: Option<String>,
    },
    /// Revoke user CLI credentials and remove credentials.json.
    Logout {
        /// Also unlink this machine from Portal (like `auth unlink`).
        #[arg(long)]
        machine: bool,
        /// Revoke CLI credentials and unlink this machine.
        #[arg(long)]
        all: bool,
        /// Override the Portal base URL.
        #[arg(long)]
        portal: Option<String>,
        /// Override the state directory path (used with --machine or --all).
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Show the signed-in user, Campfire handle and link status.
    Whoami {
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
        /// Override the Portal base URL.
        #[arg(long)]
        portal: Option<String>,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Link to Portal for managed deployment and fleet sync.
    Link(LinkArgs),
    /// Unlink from Portal and go standalone (keeps cached weights).
    Unlink {
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
pub(super) enum CampfireCommands {
    /// Encode available slots and exit, or keep running with --watch.
    Encode(Box<EncodeArgs>),
    /// Configure or inspect idle-time background Campfire quantization donation.
    Donate {
        #[command(subcommand)]
        action: CampfireDonateCommands,
    },
    /// Show linked Campfire contributor handle, uploaded pieces, and active runners.
    Status {
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
        /// Override Campfire base URL.
        #[arg(long)]
        url: Option<String>,
        /// Path to a Campfire API key file.
        #[arg(long)]
        key_file: Option<PathBuf>,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Campfire hardware test runner (Docker, native Metal, Kubernetes).
    Hw(Box<CampfireHwCliArgs>),
}

#[derive(Subcommand)]
pub(super) enum CampfireDonateCommands {
    /// Enable idle-time background quantization donation (standalone mode).
    On {
        /// Duty-cycle percentage (1..=100).
        #[arg(long, default_value_t = 100)]
        pct: u8,
        /// Local-time active window (`HH:MM-HH:MM`, supports midnight wrap).
        #[arg(long)]
        hours: Option<String>,
        /// Maximum Hugging Face cache size in GiB.
        #[arg(long, default_value_t = 20)]
        cache_gb: u64,
        /// Override Campfire base URL (for key exchange).
        #[arg(long)]
        url: Option<String>,
        /// Campfire API key file to cache for background donation.
        #[arg(long)]
        key_file: Option<PathBuf>,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Disable idle-time background quantization donation (standalone mode).
    Off {
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Show current idle donation state (standalone or Portal-synced).
    Status {
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
}
