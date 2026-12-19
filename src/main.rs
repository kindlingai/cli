use anyhow::{Context, Result, bail};
use clap::{Args, Parser, Subcommand};
use kindling::auth_cli::{
    CLI_TOKEN_ENV, build_cli_http_client, build_whoami_report, delete_credentials,
    exchange_campfire_key, load_credentials, login_with_device_code, login_with_pkce,
    login_with_token, portal_serve_instance, portal_stop_instances, resolve_auth_url,
    resolve_cli_portal_url, resolve_linked_machine_id, revoke_cli_token, save_credentials,
};
use kindling::bench_cli::{BenchCliArgs, run_bench};
use kindling::campfire_cli::{
    EncodeArgs, collect_campfire_status, collect_donate_status, configure_local_donate_off,
    configure_local_donate_on, format_campfire_status, format_donate_status, run_campfire_encode,
};
use kindling::components::{
    self, ALLOWED_COMPONENTS, COMPONENT_MENTAT, COMPONENT_MODEL_LOADER, COMPONENT_TESSERAX,
    build_http_client, components_status, ensure_with_config, export_components_from_cache,
    export_components_from_portal, import_components, prune_components,
    read_component_current_version, resolve_channel_version, resolve_channel_version_with_fallback,
    resolve_component_channel_or_fallback, verify_components,
};
use kindling::control::{
    AddInstanceRequest, ControlContext, ControlHfTokenError, ControlStatusResponse,
    PORTAL_MANAGED_MESSAGE, client_add_instance, client_clear_hf_token, client_delete_instance,
    client_get_hf_token_status, client_get_status, client_reload, client_set_hf_token,
    client_shutdown, client_stop_all, is_socket_reachable, run_control_server,
};
use kindling::doctor::{collect_doctor_report, format_doctor_report};
use kindling::donate::DonateManager;
use kindling::guard::{
    MIN_TESSERAX_LIVE_VERSION, SysinfoMemoryReader, append_knob_flags, probe_size, run_watchdog,
    tesserax_supports_live,
};
use kindling::hw_runner::{HwRunnerArgs, run_campfire_hw};
use kindling::install_origin::detect_install_origin;
use kindling::link::{
    ActiveLink, AdoptLocalInstance, archive_local_config_adopted, clear_local_config_instances,
    link_machine_with_user_token, run_device_link_flow, unlink_machine,
};
#[cfg(unix)]
use kindling::loader::query_loader_catalog_sync;
use kindling::loader::{
    DEFAULT_LOADER_PORT, DEFAULT_LOADER_VERSION, LoaderCatalog, LoaderManager, LoaderP2pOptions,
    StandaloneLoaderConfig, build_loader_serve_args, query_loader_peers,
    query_standalone_loader_status, render_catalog_toml, resolve_loader_bin,
    save_standalone_loader_config, validate_loader_network,
};
use kindling::local_state::{
    LocalInstance, generate_instance_id, is_linked, load_local_config,
    load_or_default_local_config, recipe_workload, save_local_config, validate_standalone_bind,
};
use kindling::logs;
use kindling::machine::{
    P2pEnv, apply_base_env, apply_tesserax_env, detect_backend_native, fallback_native_probe,
    probe_machine,
};
use kindling::mentat::{
    DEFAULT_MENTAT_PORT, DEFAULT_MENTAT_ROUTER_PORT, DEFAULT_MENTAT_UNIVERSE,
    DEFAULT_MENTAT_VERSION, MentatManager, MeshConfig, MeshInitOptions, build_mentatd_daemon_args,
    check_mentat_health, default_lan_bind_ip, detect_running_standalone_mentat, init_mesh,
    load_mesh_config, query_standalone_mesh_status, read_live_pid, remove_mentat_secret,
    resolve_http_port, resolve_mentat_bin, resolve_mentat_serve_bin, save_mesh_config,
    stop_pid_file, validate_mentat_network, write_mentat_secret,
};
use kindling::metrics::{MetricsStore, run_metrics_flusher};
use kindling::models_cli::{
    check_hf_token_writable, check_p2p_required, clear_hf_token, clear_weights_dir,
    hf_token_status, list_cached_models, pull_model, read_hf_token_from_stdin, remove_cached_model,
    set_hf_token, set_weights_dir, weights_dir_status,
};
use kindling::net::interfaces;
use kindling::osproc;
use kindling::paths::{Paths, read_trimmed_secret, write_atomic};
use kindling::proto::{
    DesiredMentat, DesiredModelLoader, GIB, InstanceKnobs, InstanceReason, InstanceState,
    LocalStatus, UpdateSpec,
};
use kindling::proxy::{IdleTracker, ProxyContext, run_proxy};
use kindling::recipe::LIVE_WORKLOAD;
use kindling::recipe::{is_valid_model_name, parse_knobs};
use kindling::recipes_cli::{
    ListFilters, check_recipe_path, fetch_entry_recipe_toml, fetch_index, fetch_recipe_folder,
    filter_recipes, find_recipe, resolve_recipe_target, run_recipe_size,
};
use kindling::supervisor::{Supervisor, open_truncated_log, terminate_child};
use kindling::sync::run_control_loop_with_local;
use kindling::uninstall::{self, HostEnv, OsCommandRunner};
use kindling::update::{
    CliUpdateOutcome, current_platform, release_keyring, resolve_channel, run_cli_update,
    run_update_watcher, semver_gt,
};
use kindling::{
    DAEMON_VERSION, portal_url, resolve_installed_tesserax_version,
    resolve_tesserax_bin_with_override, tesserax_version,
};
use reqwest::Client;
use serde_json::{Value, json};
use std::fs;
use std::io::{self, BufRead, IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::process::Command as TokioCommand;
use tokio::sync::{Notify, RwLock, watch};

#[derive(Parser)]
#[command(
    name = "kindling",
    version = DAEMON_VERSION,
    about = "Kindling CLI and local inference host daemon"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Run a model interactively / one-shot, or start the daemon when invoked with no model in service mode.
    Run {
        /// Recipe ID, local recipe TOML/directory, or pinned Hugging Face repo (`owner/name@<sha>`).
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
        /// Default reasoning effort for requests that do not set one (e.g. `low`, `high`).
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
    /// Serve a model over an OpenAI-compatible HTTP API (foreground or detached via local daemon).
    Serve {
        /// Recipe ID, local recipe TOML/directory, or pinned Hugging Face repo (`owner/name@<sha>`).
        model: String,
        /// Run in the background via the local Kindling daemon (`local.toml` / `control.sock`).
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
        /// Default reasoning effort for requests that do not set one (e.g. `low`, `high`).
        #[arg(long)]
        default_reasoning_effort: Option<String>,
        /// Memory budget in GiB for this instance (0 = auto). Not available with `-d` on a
        /// Portal-linked machine, where Portal sizes the instance.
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
    /// Stop one or all local model instances managed by the standalone daemon.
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
        /// Optional model name, catalog ID, or instance ID (omit for daemon.log).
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
    /// Benchmark a recipe (managed tesserax) or an OpenAI-compatible endpoint with Realmark.
    Bench(Box<BenchCliArgs>),
    /// Manage your Kindling account credentials and machine Portal link.
    Auth {
        #[command(subcommand)]
        action: AuthCommands,
    },
    /// Watch for Campfire encoding jobs, or manage contributions with a subcommand.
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
    /// Stop and remove the Kindling service, binary symlink, and optionally state directory.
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
    /// Hidden compatibility alias for `kindling system daemon` (used by existing OS services and installers).
    #[command(hide = true)]
    Daemon {
        #[command(subcommand)]
        action: DaemonCommands,
    },
    /// Hidden compatibility alias for `kindling system components` (used by existing installers).
    #[command(hide = true)]
    Components {
        #[command(subcommand)]
        action: ComponentCommands,
    },
    /// Hidden compatibility alias for `kindling auth link` (used by existing installers and Portal UI).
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

#[derive(Args)]
struct LinkArgs {
    /// Adopt running local.toml instances into Portal desired state on link.
    #[arg(long, conflicts_with = "replace")]
    adopt: bool,
    /// Clear local.toml instances and let Portal desired state take over.
    #[arg(long, conflicts_with = "adopt")]
    replace: bool,
    /// Display name for this machine in Portal.
    #[arg(long)]
    name: Option<String>,
    /// Use the legacy device-code link flow instead of direct CLI-token linking.
    #[arg(long, num_args = 0..=1, default_missing_value = "")]
    code: Option<String>,
    /// Override the Portal base URL.
    #[arg(long)]
    portal: Option<String>,
    /// Override the state directory path.
    #[arg(long)]
    state_dir: Option<PathBuf>,
    /// Explicit path to the tesserax binary for hardware probing.
    #[arg(long)]
    tesserax: Option<PathBuf>,
}

#[derive(Subcommand)]
enum SystemCommands {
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
enum AuthCommands {
    /// Sign in to your Kindling account (stores CLI credentials separately from machine link).
    Login {
        /// Use the RFC 8628 device code flow instead of opening a local browser callback.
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
        /// Also unlink this machine from Kindling Portal (equivalent to `kindling auth unlink`).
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
    /// Show the signed-in Kindling user, Campfire handle, and machine link status.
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
    /// Link this machine to Kindling Portal for managed deployment and fleet sync.
    Link(LinkArgs),
    /// Unlink this machine from Kindling Portal and return to standalone mode (keeps cached weights).
    Unlink {
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
enum CampfireCommands {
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
    /// Native Rust Campfire hardware test runner (Docker, native Metal, and Kubernetes).
    Hw(Box<CampfireHwCliArgs>),
}

#[derive(Args)]
struct CampfireHwCliArgs {
    /// Probe local hardware, executor, and pause-gate state offline (no auth required).
    #[arg(long)]
    probe: bool,
    /// Output machine-readable JSON (for --probe).
    #[arg(long)]
    json: bool,
    /// Continuously poll Campfire and run hardware test jobs when idle.
    #[arg(long)]
    watch: bool,
    /// Run one probe/claim/execute cycle and exit.
    #[arg(long)]
    once: bool,
    /// Test executor: auto, docker, metal (or native), or k8s.
    #[arg(long, default_value = "auto")]
    executor: String,
    /// GPU backend: auto, cuda, rocm, intel, or metal.
    #[arg(long, default_value = "auto")]
    backend: String,
    /// GPU index/UUID (CUDA/Metal), render node (ROCm/Intel), or PCI BDF.
    #[arg(long)]
    gpu: Option<String>,
    /// Comma-separated allowlisted test suites.
    #[arg(long, default_value = "tests")]
    suites: String,
    /// Cooperative pause rule (repeatable: file:<path>, proc:<name>, gpu:<pct>, hours:<HH:MM-HH:MM>, http:<url>, games).
    #[arg(long = "pause-on")]
    pause_on: Vec<String>,
    /// Continuous idle dwell seconds before claiming after busy.
    #[arg(long = "pause-idle", alias = "idle-secs", default_value_t = 60)]
    pause_idle: u64,
    /// Continuous busy seconds during a job before preempting.
    #[arg(long = "busy-sustain", default_value_t = 5)]
    busy_sustain: u64,
    /// Watcher poll interval in seconds.
    #[arg(long = "poll-secs", default_value_t = 5)]
    poll_secs: u64,
    /// Active lease heartbeat interval in seconds.
    #[arg(long = "heartbeat-secs", default_value_t = 60)]
    heartbeat_secs: u64,
    /// Hard per-job timeout in seconds.
    #[arg(long = "job-timeout-secs", default_value_t = 1800)]
    job_timeout_secs: u64,
    /// Probe error policy: pause (fail-closed) or resume (fail-open).
    #[arg(long = "on-error", default_value = "pause")]
    on_error: String,
    /// Disable default GPU/memory guards when no --pause-on rule is given.
    #[arg(long = "no-default-watch")]
    no_default_watch: bool,
    /// Override Campfire base URL.
    #[arg(long)]
    url: Option<String>,
    /// Path to a Campfire API key file.
    #[arg(long)]
    key_file: Option<PathBuf>,
    /// Override cache directory for downloaded bundles and weights.
    #[arg(long)]
    cache_dir: Option<PathBuf>,
    /// Kubernetes namespace for ephemeral test Jobs (--executor k8s).
    #[arg(long = "k8s-namespace")]
    k8s_namespace: Option<String>,
    /// Pin ephemeral Kubernetes test Jobs to this node name.
    #[arg(long = "k8s-node")]
    k8s_node: Option<String>,
    /// Kubernetes GPU resource key (e.g. nvidia.com/gpu, amd.com/gpu, gpu.intel.com/xe).
    #[arg(long = "k8s-gpu-resource")]
    k8s_gpu_resource: Option<String>,
    /// Optional Kubernetes imagePullSecret name.
    #[arg(long = "k8s-image-pull-secret")]
    k8s_image_pull_secret: Option<String>,
    /// Optional Kubernetes node taint toleration key.
    #[arg(long = "k8s-toleration-key")]
    k8s_toleration_key: Option<String>,
    /// Kubernetes container CPU limit.
    #[arg(long = "k8s-cpu-limit", default_value = "8")]
    k8s_cpu_limit: String,
    /// Kubernetes container memory limit.
    #[arg(long = "k8s-mem-limit", default_value = "24Gi")]
    k8s_mem_limit: String,
    /// Override the state directory path.
    #[arg(long)]
    state_dir: Option<PathBuf>,
}

#[derive(Subcommand)]
enum CampfireDonateCommands {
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
        /// Optional path to a Campfire API key file to cache for background donation.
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

#[derive(Subcommand)]
enum MeshCommands {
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
    /// Start the managed mentatd mesh daemon bound to a verified local LAN address.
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
enum MeshRouterCommands {
    /// Start the mentatd-serve LAN router.
    Up {
        /// Router listening port (defaults to router_port in mesh.toml or 6381).
        #[arg(long)]
        port: Option<u16>,
        /// Explicit path to the mentatd binary (used to locate sibling mentatd-serve).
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
enum LoaderCommands {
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
enum DaemonCommands {
    /// Run the Kindling daemon in the foreground (systemd/launchd ExecStart target).
    Run {
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
        /// Explicit path to the tesserax binary.
        #[arg(long)]
        tesserax: Option<PathBuf>,
    },
    /// Show whether the local daemon is running and its current mode.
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
    /// Windows Scheduled Task entry point: run the daemon and restart it when it exits.
    #[cfg(windows)]
    #[command(hide = true)]
    Supervise {
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
enum RecipeCommands {
    /// List available recipes from kindlingai/recipes index.json.
    List {
        /// Filter by hardware ID, name, or alias (substring match).
        #[arg(long)]
        hardware: Option<String>,
        /// Filter by compute backend (cuda, metal, rocm, intel).
        #[arg(long)]
        backend: Option<String>,
        /// Show only recipes automatic selection may pick on this GPU architecture (e.g. `sm_120`):
        /// drops recipes tuned for another architecture and explicit-only variants.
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
    /// Show metadata and recipe.toml for a recipe ID or local path.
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
    /// Fetch a recipe folder into a local directory (parity with @kindlingai/recipe).
    Fetch {
        /// Recipe ID or index path.
        id: String,
        /// Optional destination directory (defaults to ./<id>).
        dir: Option<PathBuf>,
        /// Destination directory (overrides positional dir).
        #[arg(long)]
        out: Option<PathBuf>,
        /// Create a git repo containing the recipe's own history rooted at the folder.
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
    /// Benchmark a recipe or OpenAI-compatible endpoint with Realmark (alias for `kindling bench`).
    Bench(Box<BenchCliArgs>),
}

#[derive(Subcommand)]
enum ModelCommands {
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
    /// Configure an existing Tessera weights/recipes cache directory to avoid duplicate downloads.
    WeightsDir {
        #[command(subcommand)]
        action: WeightsDirCommands,
    },
}

#[derive(Subcommand)]
enum WeightsDirCommands {
    /// Point Kindling at an existing Tessera recipes/weights cache directory.
    Set {
        /// Path to an existing Tessera recipes cache root (or its `hf/` subdirectory).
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
enum HfTokenCommands {
    /// Store a Hugging Face token (prompted interactively with masked input, piped from stdin, or via `--token`) with mode 0600.
    Set {
        /// Token value (if omitted, prompts with masked input on a TTY or reads one line from piped stdin).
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
enum ComponentCommands {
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
        /// Channel to resolve when no version is pinned (stable or canary).
        #[arg(long, default_value = "stable")]
        channel: String,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Update installed signed components to the latest version on a channel.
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
        /// Target compute backend for online staging export (e.g. cuda, rocm, metal, intel, host).
        #[arg(long)]
        backend: Option<String>,
        /// Fetch signed components from the release server instead of exporting local cache.
        #[arg(long)]
        online: bool,
        /// Channel to resolve when fetching unpinned versions online.
        #[arg(long, default_value = "stable")]
        channel: String,
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
        /// Component names (or name@version). Defaults to installed components in cache mode.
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

/// Pure dispatch helper deciding whether zero-arg `kindling run` should execute the
/// background daemon loop for backwards compatibility with existing systemd/launchd units.
fn should_run_as_daemon(
    model: Option<&str>,
    state_dir: Option<&Path>,
    stdin_is_tty: bool,
    invocation_id: Option<&str>,
    xpc_service_name: Option<&str>,
) -> bool {
    if model.is_some() {
        return false;
    }
    !stdin_is_tty
        || state_dir.is_some()
        || invocation_id.is_some_and(|s| !s.trim().is_empty())
        || xpc_service_name.is_some_and(|s| !s.trim().is_empty())
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Run {
            model,
            prompt,
            host,
            port,
            profile,
            knobs,
            max_model_len,
            slots,
            kv_cache_tokens,
            name,
            default_reasoning_effort,
            repo,
            git_ref,
            no_p2p,
            p2p_seed,
            state_dir,
            tesserax,
        } => {
            let stdin_is_tty = io::stdin().is_terminal();
            let invocation_id = std::env::var("INVOCATION_ID").ok();
            let xpc_service = std::env::var("XPC_SERVICE_NAME").ok();
            if should_run_as_daemon(
                model.as_deref(),
                state_dir.as_deref(),
                stdin_is_tty,
                invocation_id.as_deref(),
                xpc_service.as_deref(),
            ) {
                cmd_daemon_run(state_dir, tesserax).await
            } else if let Some(model_arg) = model {
                let parsed_knobs = parse_knobs(
                    &knobs,
                    InstanceKnobs {
                        max_model_len,
                        slots,
                        kv_cache_tokens,
                        served_model_name: name,
                        default_reasoning_effort,
                    },
                )?;
                cmd_run_model(
                    model_arg,
                    prompt,
                    host,
                    port,
                    profile,
                    parsed_knobs,
                    repo,
                    git_ref,
                    no_p2p,
                    p2p_seed,
                    state_dir,
                    tesserax,
                )
                .await
            } else {
                println!(
                    "Usage: kindling run <model|recipe> [prompt]\n\n\
                     Examples:\n  \
                       kindling run ./recipe.toml\n  \
                       kindling run <recipe-id> \"Hello\"\n\n\
                     To run the background host daemon directly, use:\n  \
                       kindling system daemon run"
                );
                Ok(())
            }
        }
        Commands::Serve {
            model,
            detach,
            host,
            port,
            profile,
            knobs,
            max_model_len,
            slots,
            kv_cache_tokens,
            name,
            default_reasoning_effort,
            budget_gb,
            repo,
            git_ref,
            no_p2p,
            p2p_seed,
            state_dir,
            tesserax,
        } => {
            let parsed_knobs = parse_knobs(
                &knobs,
                InstanceKnobs {
                    max_model_len,
                    slots,
                    kv_cache_tokens,
                    served_model_name: name,
                    default_reasoning_effort,
                },
            )?;
            cmd_serve(
                model,
                detach,
                host,
                port,
                profile,
                parsed_knobs,
                budget_gb,
                repo,
                git_ref,
                no_p2p,
                p2p_seed,
                state_dir,
                tesserax,
            )
            .await
        }
        Commands::Status { json, state_dir } => cmd_status(json, state_dir).await,
        Commands::Stop {
            target,
            all,
            state_dir,
        } => cmd_stop(target, all, state_dir).await,
        Commands::Logs {
            target,
            lines,
            follow,
            state_dir,
        } => cmd_logs(target, lines, follow, state_dir).await,
        Commands::Recipes { action } => cmd_recipes(action).await,
        Commands::Models { action } => cmd_models(action).await,
        Commands::Bench(bench_args) => {
            let code = run_bench(*bench_args).await?;
            if code != 0 {
                std::process::exit(code);
            }
            Ok(())
        }
        Commands::Auth { action } => match action {
            AuthCommands::Login {
                device,
                token,
                portal,
            } => cmd_login(device, token, portal).await,
            AuthCommands::Logout {
                machine,
                all,
                portal,
                state_dir,
            } => cmd_logout(machine, all, portal, state_dir).await,
            AuthCommands::Whoami {
                json,
                portal,
                state_dir,
            } => cmd_whoami(json, portal, state_dir).await,
            AuthCommands::Link(args) => cmd_link(args).await,
            AuthCommands::Unlink { state_dir } => cmd_unlink(state_dir).await,
        },
        Commands::Doctor {
            json,
            state_dir,
            tesserax,
        } => cmd_doctor(json, state_dir, tesserax).await,
        Commands::System { action } => match action {
            SystemCommands::Components { action } => cmd_components(action).await,
            SystemCommands::Daemon { action } => cmd_daemon(action).await,
            SystemCommands::Mesh { action } => cmd_mesh(action).await,
            SystemCommands::Loader { action } => cmd_loader(action).await,
        },
        Commands::Daemon { action } => cmd_daemon(action).await,
        Commands::Components { action } => cmd_components(action).await,
        Commands::Link(args) => cmd_link(args).await,
        Commands::Unlink { state_dir } => cmd_unlink(state_dir).await,
        Commands::Uninstall {
            purge,
            system,
            user,
            state_dir,
        } => cmd_uninstall(purge, system, user, state_dir),
        Commands::Update {
            check,
            channel,
            state_dir,
        } => cmd_update(check, channel, state_dir).await,
        Commands::Version { state_dir } => {
            let (tesserax_ver, origin) = match Paths::resolve_cli_state_dir(state_dir) {
                Ok(p) => (
                    resolve_installed_tesserax_version(&p, None),
                    detect_install_origin(&p).as_str(),
                ),
                Err(_) => (tesserax_version().to_string(), "unknown"),
            };
            println!("kindling {DAEMON_VERSION} (tesserax {tesserax_ver}, origin: {origin})");
            Ok(())
        }
        Commands::Campfire { action, mut encode } => {
            encode.watch = true;
            cmd_campfire(action.unwrap_or(CampfireCommands::Encode(encode))).await
        }
    }
}

async fn cmd_campfire(action: CampfireCommands) -> Result<()> {
    #[cfg(windows)]
    if !matches!(action, CampfireCommands::Status { .. }) {
        bail!("`kindling campfire` encode, donate and hw are not supported on Windows yet");
    }
    match action {
        CampfireCommands::Encode(mut args) => {
            let paths = Paths::resolve_cli_state_dir(args.state_dir.take())?;
            run_campfire_encode(&paths, &portal_url(), *args).await
        }
        CampfireCommands::Donate { action } => match action {
            CampfireDonateCommands::On {
                pct,
                hours,
                cache_gb,
                url,
                key_file,
                state_dir,
            } => {
                let paths = Paths::resolve_cli_state_dir(state_dir)?;
                let (view, warning) = configure_local_donate_on(
                    &paths,
                    pct,
                    hours.as_deref(),
                    cache_gb,
                    url.as_deref(),
                    key_file.as_deref(),
                )
                .await?;
                println!("{}", format_donate_status(&view));
                if let Some(msg) = warning {
                    eprintln!("note: {msg}");
                }
                Ok(())
            }
            CampfireDonateCommands::Off { state_dir } => {
                let paths = Paths::resolve_cli_state_dir(state_dir)?;
                let view = configure_local_donate_off(&paths).await?;
                println!("{}", format_donate_status(&view));
                Ok(())
            }
            CampfireDonateCommands::Status { json, state_dir } => {
                let paths = Paths::resolve_cli_state_dir(state_dir)?;
                let view = collect_donate_status(&paths).await?;
                if json {
                    println!("{}", serde_json::to_string_pretty(&view)?);
                } else {
                    println!("{}", format_donate_status(&view));
                }
                Ok(())
            }
        },
        CampfireCommands::Status {
            json,
            url,
            key_file,
            state_dir,
        } => {
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            let report =
                collect_campfire_status(&paths, url.as_deref(), key_file.as_deref()).await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                println!("{}", format_campfire_status(&report));
            }
            Ok(())
        }
        CampfireCommands::Hw(hw_args) => {
            let CampfireHwCliArgs {
                probe,
                json,
                watch,
                once,
                executor,
                backend,
                gpu,
                suites,
                pause_on,
                pause_idle,
                busy_sustain,
                poll_secs,
                heartbeat_secs,
                job_timeout_secs,
                on_error,
                no_default_watch,
                url,
                key_file,
                cache_dir,
                k8s_namespace,
                k8s_node,
                k8s_gpu_resource,
                k8s_image_pull_secret,
                k8s_toleration_key,
                k8s_cpu_limit,
                k8s_mem_limit,
                state_dir,
            } = *hw_args;
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            run_campfire_hw(
                &paths,
                HwRunnerArgs {
                    probe,
                    json,
                    watch,
                    once,
                    executor,
                    backend,
                    gpu,
                    suites,
                    pause_on,
                    pause_idle_secs: pause_idle,
                    busy_sustain_secs: busy_sustain,
                    poll_secs,
                    heartbeat_secs,
                    job_timeout_secs,
                    on_error,
                    no_default_watch,
                    url,
                    key_file,
                    cache_dir,
                    k8s_namespace,
                    k8s_node,
                    k8s_gpu_resource,
                    k8s_image_pull_secret,
                    k8s_toleration_key,
                    k8s_cpu_limit,
                    k8s_mem_limit,
                },
            )
            .await
        }
    }
}

async fn ensure_tesserax_bin(paths: &Paths, explicit: Option<&Path>) -> Result<PathBuf> {
    if let Some(found) = resolve_tesserax_bin_with_override(paths, explicit) {
        return Ok(found);
    }
    if std::env::var("KINDLING_OFFLINE")
        .ok()
        .is_some_and(|v| matches!(v.trim(), "1" | "true" | "yes"))
    {
        bail!(
            "tesserax binary not found and KINDLING_OFFLINE is set. Install it with `kindling system components import <bundle>` or pass `--tesserax <path>`."
        );
    }

    let portal_base = portal_url();
    let client = build_http_client(&portal_base).map_err(|e| anyhow::anyhow!("{e}"))?;
    let platform = current_platform()?;
    let backend = resolve_cli_backend(None);
    let version = resolve_component_channel_or_fallback(
        &client,
        &portal_base,
        COMPONENT_TESSERAX,
        "stable",
        tesserax_version(),
        release_keyring(),
    )
    .await;
    eprintln!("kindling: installing tesserax {version} ({platform})...");
    ensure_with_config(
        &client,
        &portal_base,
        paths,
        COMPONENT_TESSERAX,
        &version,
        &backend,
        platform,
        release_keyring(),
    )
    .await
    .map_err(|e| {
        anyhow::anyhow!(
            "tesserax is not installed and automatic download failed: {e}\nRun `kindling system components install tesserax` or pass `--tesserax <path>`."
        )
    })
}

async fn cmd_daemon(action: DaemonCommands) -> Result<()> {
    match action {
        DaemonCommands::Run {
            state_dir,
            tesserax,
        } => cmd_daemon_run(state_dir, tesserax).await,
        DaemonCommands::Status { json, state_dir } => cmd_daemon_status(json, state_dir).await,
        DaemonCommands::Stop { state_dir } => cmd_daemon_stop(state_dir).await,
        #[cfg(windows)]
        DaemonCommands::Supervise { state_dir } => cmd_daemon_supervise(state_dir),
    }
}

/// Written by `daemon stop`; the supervisor exits instead of restarting when it finds it.
#[cfg(windows)]
const SUPERVISOR_STOP_FILE: &str = "supervisor.stop";

/// Task Scheduler does not restart a task that exits 0, and a self-update exits 0 on purpose,
/// so the task runs this loop instead of the daemon itself.
#[cfg(windows)]
fn cmd_daemon_supervise(state_dir: Option<PathBuf>) -> Result<()> {
    let paths = Paths::resolve(state_dir)?;
    paths.ensure_layout()?;
    // A crashed supervisor must not leave tesserax.exe holding VRAM.
    osproc::kill_children_on_exit();

    let stop_file = paths.root().join(SUPERVISOR_STOP_FILE);
    let _ = fs::remove_file(&stop_file);
    let mut delay = Duration::from_secs(2);
    // shortcut: the supervisor keeps running its original exe until logoff/reboot, so one old versions/<v> dir cannot be pruned; re-exec the supervisor if that matters
    loop {
        let current = paths.current_dir().join(kindling::paths::KINDLING_BIN);
        let exe = if current.is_file() {
            current
        } else {
            std::env::current_exe().context("failed to locate current kindling executable")?
        };
        let (out, err) = open_truncated_log(&paths.daemon_log_file())
            .with_context(|| format!("failed to open {}", paths.daemon_log_file().display()))?;
        let mut cmd = std::process::Command::new(exe);
        cmd.args(["system", "daemon", "run", "--state-dir"])
            .arg(paths.root())
            .stdin(Stdio::null())
            .stdout(Stdio::from(out))
            .stderr(Stdio::from(err));
        osproc::detach(&mut cmd);
        let started = Instant::now();
        match cmd.spawn().and_then(|mut child| child.wait()) {
            Ok(status) => eprintln!("kindling daemon exited ({status}); restarting"),
            Err(err) => eprintln!("kindling daemon could not run ({err}); retrying"),
        }
        if fs::remove_file(&stop_file).is_ok() {
            return Ok(());
        }
        delay = osproc::next_restart_delay(delay, started.elapsed());
        std::thread::sleep(delay);
    }
}

async fn runtime_tesserax_version(paths: &Paths, bin: &Path) -> String {
    if bin.parent().and_then(Path::parent)
        == Some(paths.component_dir(COMPONENT_TESSERAX).as_path())
    {
        return resolve_installed_tesserax_version(paths, Some(bin));
    }

    // External and legacy binaries may predate flags supported by the download pin.
    let mut cmd = TokioCommand::new(bin);
    apply_base_env(cmd.as_std_mut(), paths.root());
    #[cfg(debug_assertions)]
    if let Ok(v) = std::env::var("FAKE_VERSION") {
        cmd.env("FAKE_VERSION", v);
    }
    cmd.arg("--version")
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    if let Ok(Ok(output)) = tokio::time::timeout(Duration::from_secs(5), cmd.output()).await
        && output.status.success()
        && let Ok(text) = std::str::from_utf8(&output.stdout)
        && let Some(rest) = text.strip_prefix("tesserax ")
        && let Some(version) = rest.split_whitespace().next()
        && semver::Version::parse(version).is_ok()
    {
        return version.to_owned();
    }
    "unknown".to_owned()
}

/// Refuses a live recipe before anything downloads or launches when the installed engine
/// predates `--task live`.
async fn require_live_engine(
    paths: &Paths,
    tesserax: Option<&Path>,
    recipe_toml: &str,
    profile: Option<&str>,
) -> Result<()> {
    if recipe_workload(recipe_toml, profile)? != LIVE_WORKLOAD {
        return Ok(());
    }
    let version = match resolve_tesserax_bin_with_override(paths, tesserax) {
        Some(bin) => runtime_tesserax_version(paths, &bin).await,
        None => resolve_installed_tesserax_version(paths, None),
    };
    if !tesserax_supports_live(&version) {
        bail!(
            "live recipes need tesserax {MIN_TESSERAX_LIVE_VERSION} or newer but {version} is installed; \
             install a newer engine with `kindling system components install tesserax`"
        );
    }
    Ok(())
}

async fn cmd_daemon_run(state_dir: Option<PathBuf>, tesserax: Option<PathBuf>) -> Result<()> {
    #[cfg(windows)]
    osproc::kill_children_on_exit();
    let paths = Paths::resolve(state_dir)?;
    paths.ensure_layout()?;

    let pid_path = paths.daemon_pid_file();
    let _ = write_atomic(
        &pid_path,
        format!("{}\n", std::process::id()).as_bytes(),
        false,
    );

    let resolved_tesserax = resolve_tesserax_bin_with_override(&paths, tesserax.as_deref());
    let (tesserax_bin, probe, tesserax_ver) = match resolved_tesserax {
        Some(bin) => {
            let probe = probe_machine(&bin, &paths).await?;
            let version = runtime_tesserax_version(&paths, &bin).await;
            kindling::machine::use_engine(&bin, &paths).await;
            (bin, probe, version)
        }
        None => {
            eprintln!(
                "kindling: tesserax binary not found; starting in standalone mode without inference runtime (run `kindling system components install tesserax`)"
            );
            (
                paths.tesserax_bin(),
                fallback_native_probe(),
                resolve_installed_tesserax_version(&paths, None),
            )
        }
    };

    if !probe.supported {
        eprintln!(
            "kindling: unsupported_hardware (backend={}); daemon will stay up, no models will run",
            probe.inventory.backend
        );
    }

    let metrics = MetricsStore::new();
    let supervisor = Supervisor::new(
        paths.clone(),
        tesserax_bin,
        tesserax_ver.clone(),
        probe.supported,
        probe.inventory.device_memory_bytes,
        probe.inventory.shares_host_memory,
        Arc::clone(&metrics),
    );
    let active_link: ActiveLink = Arc::new(RwLock::new(None));

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (update_tx, update_rx) = watch::channel::<Option<UpdateSpec>>(None);
    let local_reload = Arc::new(Notify::new());
    let idle = IdleTracker::new();

    let portal_base = portal_url();
    let mut portal_client_builder = Client::builder().timeout(Duration::from_secs(30));
    if portal_base.starts_with("http://127.0.0.1") || portal_base.starts_with("http://localhost") {
        portal_client_builder = portal_client_builder.no_proxy();
    }
    let portal_client = portal_client_builder
        .build()
        .context("failed to build HTTP client")?;

    let donate = DonateManager::new(
        paths.clone(),
        portal_base.clone(),
        portal_client.clone(),
        probe.clone(),
        Arc::clone(&supervisor),
        Arc::clone(&idle),
    );
    supervisor.attach_donate(Arc::clone(&donate)).await;

    let mentat = MentatManager::new(
        paths.clone(),
        portal_base.clone(),
        probe.inventory.backend.clone(),
    );
    supervisor.attach_mentat(Arc::clone(&mentat)).await;

    let loader = LoaderManager::new(
        paths.clone(),
        portal_base.clone(),
        probe.inventory.backend.clone(),
    );
    loader.attach_mentat(Arc::clone(&mentat)).await;
    supervisor.attach_loader(Arc::clone(&loader)).await;

    let proxy_ctx = ProxyContext::new(
        paths.clone(),
        probe.clone(),
        tesserax_ver.clone(),
        Arc::clone(&supervisor),
        Arc::clone(&metrics),
        Arc::clone(&active_link),
        Arc::clone(&idle),
    )
    .with_donate(Arc::clone(&donate));
    let proxy_task = tokio::spawn(run_proxy(proxy_ctx, shutdown_rx.clone()));

    let control_ctx = ControlContext::new(
        paths.clone(),
        probe.clone(),
        tesserax_ver.clone(),
        Arc::clone(&supervisor),
        Arc::clone(&active_link),
        Arc::clone(&local_reload),
        shutdown_tx.clone(),
    );
    let control_sock_task = tokio::spawn(run_control_server(control_ctx, shutdown_rx.clone()));

    let metrics_task = tokio::spawn(run_metrics_flusher(
        Arc::clone(&metrics),
        shutdown_rx.clone(),
    ));
    let donate_task = tokio::spawn(Arc::clone(&donate).run_loop(shutdown_rx.clone()));
    let downloads_task =
        tokio::spawn(Arc::clone(supervisor.downloads()).run_loop(shutdown_rx.clone()));
    let watchdog_task = tokio::spawn(run_watchdog(
        Arc::clone(&supervisor),
        Arc::new(SysinfoMemoryReader),
        Some(probe.clone()),
        Some(Arc::clone(&donate)),
        shutdown_rx.clone(),
    ));

    let update_task = tokio::spawn(run_update_watcher(
        portal_client.clone(),
        portal_base.clone(),
        paths.clone(),
        probe.inventory.backend.clone(),
        tesserax_ver.clone(),
        Arc::clone(&supervisor),
        idle,
        update_rx,
        shutdown_tx.clone(),
        shutdown_rx.clone(),
    ));
    let control_task = tokio::spawn(run_control_loop_with_local(
        portal_client,
        portal_base,
        paths.clone(),
        probe,
        tesserax_ver,
        Arc::clone(&supervisor),
        metrics,
        active_link,
        update_tx,
        local_reload,
        shutdown_rx.clone(),
    ));

    tokio::select! {
        _ = wait_for_shutdown_signal() => {
            eprintln!("kindling: shutting down");
            let _ = shutdown_tx.send(true);
        }
        _ = async {
            let mut rx = shutdown_rx.clone();
            while !*rx.borrow() {
                if rx.changed().await.is_err() {
                    break;
                }
            }
        } => {
            eprintln!("kindling: exiting cleanly");
        }
    }

    let _ = control_task.await;
    let _ = control_sock_task.await;
    let _ = watchdog_task.await;
    let _ = donate_task.await;
    let _ = downloads_task.await;
    let _ = update_task.await;
    let _ = metrics_task.await;
    let _ = proxy_task.await;
    supervisor.stop_all().await;
    let _ = fs::remove_file(&pid_path);

    Ok(())
}

async fn cmd_daemon_status(json_out: bool, state_dir: Option<PathBuf>) -> Result<()> {
    let paths = Paths::resolve_cli_state_dir(state_dir)?;
    let sock = paths.control_sock_file();

    if is_socket_reachable(&sock).await
        && let Ok(st) = client_get_status(&sock).await
    {
        if json_out {
            println!(
                "{}",
                serde_json::to_string_pretty(&json!({
                    "running": true,
                    "status": st,
                }))?
            );
        } else {
            println!(
                "Daemon: running (pid {}, mode: {}, version: {})",
                st.pid, st.mode, st.daemon_version
            );
            println!("Proxy: {}:{}", st.settings.bind, st.settings.port);
            println!("Control socket: {}", sock.display());
            println!("Instances: {}", st.instances.len());
        }
        return Ok(());
    }

    if let Ok(st) = fetch_tcp_local_status(&paths).await {
        let mode = if st.linked { "portal" } else { "standalone" };
        if json_out {
            println!(
                "{}",
                serde_json::to_string_pretty(&json!({
                    "running": true,
                    "mode": mode,
                    "status": st,
                }))?
            );
        } else {
            println!(
                "Daemon: running (mode: {}, version: {})",
                mode, st.daemon_version
            );
            println!("Proxy: {}:{}", st.settings.bind, st.settings.port);
            println!("Instances: {}", st.instances.len());
        }
        return Ok(());
    }

    let mode = if is_linked(&paths) {
        "portal"
    } else {
        "standalone"
    };
    if json_out {
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({
                "running": false,
                "mode": mode,
                "state_dir": paths.root(),
            }))?
        );
    } else {
        println!("Daemon: stopped (mode: {mode})");
    }
    Ok(())
}

async fn cmd_daemon_stop(state_dir: Option<PathBuf>) -> Result<()> {
    let paths = Paths::resolve_cli_state_dir(state_dir)?;
    let sock = paths.control_sock_file();

    let reachable = is_socket_reachable(&sock).await;
    // A service-writable PID file is not authority to terminate a process as administrator.
    if cfg!(windows) && paths.install_mode() == kindling::paths::InstallMode::System && !reachable {
        bail!("cannot stop the system daemon without its control pipe");
    }

    // Tell a Windows supervisor this exit is a stop, not a self-update to restart after.
    #[cfg(windows)]
    let stop_marker = paths.root().join(SUPERVISOR_STOP_FILE);
    #[cfg(windows)]
    let _ = fs::write(&stop_marker, b"");

    if reachable {
        let shutdown = client_shutdown(&sock).await;
        #[cfg(windows)]
        if shutdown.is_err() {
            let _ = fs::remove_file(&stop_marker);
        }
        shutdown?;
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline && is_socket_reachable(&sock).await {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        println!("Stopped Kindling daemon.");
        return Ok(());
    }

    let pid_path = paths.daemon_pid_file();
    if let Ok(raw) = fs::read_to_string(&pid_path)
        && let Ok(pid) = raw.trim().parse::<u32>()
        // Reject pids that wrap negative in `as i32`: `kill(-n)` would signal a process group.
        && i32::try_from(pid).is_ok_and(|p| p > 0)
        && osproc::terminate_pid(pid)
    {
        if cfg!(windows) {
            println!("Sent stop to Kindling daemon (pid {pid}).");
        } else {
            println!("Sent SIGTERM to Kindling daemon (pid {pid}).");
        }
        return Ok(());
    }

    // Nothing was stopped, so a leftover marker would end the supervisor at its next restart.
    #[cfg(windows)]
    let _ = fs::remove_file(&stop_marker);
    println!("Kindling daemon is not running.");
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn cmd_run_model(
    model: String,
    prompt: Option<String>,
    host: String,
    port: u16,
    profile: Option<String>,
    knobs: InstanceKnobs,
    repo: Option<String>,
    git_ref: Option<String>,
    no_p2p: bool,
    p2p_seed: bool,
    state_dir: Option<PathBuf>,
    tesserax: Option<PathBuf>,
) -> Result<()> {
    let paths = Paths::resolve_cli_state_dir(state_dir)?.for_local_run()?;
    paths.ensure_layout()?;
    let p2p = P2pEnv::from_paths(&paths, no_p2p, p2p_seed);
    let tesserax_bin = ensure_tesserax_bin(&paths, tesserax.as_deref()).await?;
    kindling::machine::use_engine(&tesserax_bin, &paths).await;
    let resolved = resolve_recipe_target(
        &paths,
        &model,
        knobs.served_model_name.as_deref(),
        repo.as_deref(),
        git_ref.as_deref(),
    )
    .await?;
    check_p2p_required(&resolved.recipe_toml, p2p.p2p, &model)?;
    require_live_engine(
        &paths,
        tesserax.as_deref(),
        &resolved.recipe_toml,
        profile.as_deref(),
    )
    .await?;

    let bind_port = if port == 0 {
        pick_ephemeral_port(&host)?
    } else {
        port
    };
    let tmp_dir = make_temp_recipe_dir(&resolved.recipe_toml)?;

    let mut cmd = TokioCommand::new(&tesserax_bin);
    cmd.arg("--recipe").arg(&tmp_dir);
    if let Some(ref p) = profile {
        cmd.arg("--profile").arg(p);
    }
    cmd.arg("serve")
        .arg("--host")
        .arg(&host)
        .arg("--port")
        .arg(bind_port.to_string());
    append_knob_flags(&mut cmd, &knobs);
    apply_tesserax_env(&mut cmd, &paths, None, None, p2p);
    cmd.stdin(Stdio::null());
    if prompt.is_some() {
        cmd.stdout(Stdio::null());
        cmd.stderr(Stdio::inherit());
    } else {
        cmd.stdout(Stdio::inherit());
        cmd.stderr(Stdio::inherit());
    }

    let mut child = cmd
        .spawn()
        .with_context(|| format!("failed to spawn {}", tesserax_bin.display()))?;

    let base_url = format!("http://{host}:{bind_port}");
    let http = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(300))
        .build()?;

    let ready_res = wait_for_tesserax_ready(&mut child, &http, &base_url).await;
    if let Err(err) = ready_res {
        terminate_child(&mut child).await;
        let _ = fs::remove_dir_all(&tmp_dir);
        return Err(err);
    }

    let run_res = if let Some(user_prompt) = prompt {
        send_chat_completion(
            &http,
            &base_url,
            &resolved.model_name,
            &[json!({
                "role": "user",
                "content": user_prompt
            })],
        )
        .await
        .map(|reply| println!("{reply}"))
    } else if io::stdin().is_terminal() {
        eprintln!(
            "Model `{}` ready at {base_url}. Type a message (or `/exit` to quit).",
            resolved.model_name
        );
        run_interactive_chat(&http, &base_url, &resolved.model_name).await
    } else {
        eprintln!("Serving `{}` at {base_url}/v1", resolved.model_name);
        tokio::select! {
            _ = wait_for_shutdown_signal() => Ok(()),
            status = child.wait() => {
                let s = status?;
                if !s.success() {
                    bail!("tesserax exited with status {s}");
                }
                Ok(())
            }
        }
    };

    terminate_child(&mut child).await;
    let _ = fs::remove_dir_all(&tmp_dir);
    run_res
}

async fn run_interactive_chat(http: &Client, base_url: &str, model: &str) -> Result<()> {
    let mut history: Vec<Value> = Vec::new();
    let stdin = io::stdin();
    let mut stdout = io::stdout();

    loop {
        print!("> ");
        stdout.flush()?;
        let mut line = String::new();
        let n = stdin.lock().read_line(&mut line)?;
        if n == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if matches!(trimmed, "/exit" | "/quit" | "exit" | "quit") {
            break;
        }
        history.push(json!({"role": "user", "content": trimmed}));
        match send_chat_completion(http, base_url, model, &history).await {
            Ok(reply) => {
                println!("{reply}\n");
                history.push(json!({"role": "assistant", "content": reply}));
            }
            Err(err) => {
                eprintln!("error: {err}");
                history.pop();
            }
        }
    }
    Ok(())
}

async fn send_chat_completion(
    http: &Client,
    base_url: &str,
    model: &str,
    messages: &[Value],
) -> Result<String> {
    let resp = http
        .post(format!("{base_url}/v1/chat/completions"))
        .json(&json!({
            "model": model,
            "messages": messages,
            "stream": false,
        }))
        .send()
        .await
        .context("chat completion request failed")?;
    if !resp.status().is_success() {
        let code = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        bail!("chat completion returned HTTP {code}: {}", body.trim());
    }
    let content_type = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();
    let body_text = resp
        .text()
        .await
        .context("failed to read chat completion response")?;

    if content_type.contains("text/event-stream") || body_text.trim_start().starts_with("data:") {
        let mut out = String::new();
        for line in body_text.lines() {
            let Some(data) = line.trim().strip_prefix("data:") else {
                continue;
            };
            let payload = data.trim();
            if payload.is_empty() || payload == "[DONE]" {
                continue;
            }
            if let Ok(val) = serde_json::from_str::<Value>(payload) {
                if let Some(delta) = val
                    .get("choices")
                    .and_then(|c| c.get(0))
                    .and_then(|c| c.get("delta"))
                    .and_then(|d| d.get("content"))
                    .and_then(|s| s.as_str())
                {
                    out.push_str(delta);
                } else if let Some(msg) = val
                    .get("choices")
                    .and_then(|c| c.get(0))
                    .and_then(|c| c.get("message"))
                    .and_then(|m| m.get("content"))
                    .and_then(|s| s.as_str())
                {
                    out.push_str(msg);
                }
            }
        }
        return Ok(out);
    }

    let val: Value =
        serde_json::from_str(&body_text).context("failed to decode chat completion JSON")?;
    let content = val
        .get("choices")
        .and_then(|c| c.get(0))
        .and_then(|c| c.get("message"))
        .and_then(|m| m.get("content"))
        .and_then(|s| s.as_str())
        .unwrap_or("");
    Ok(content.to_string())
}

async fn wait_for_tesserax_ready(
    child: &mut tokio::process::Child,
    http: &Client,
    base_url: &str,
) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(300);
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait()? {
            bail!("tesserax exited before becoming ready (status {status})");
        }
        if let Ok(resp) = http.get(format!("{base_url}/health")).send().await
            && resp.status().is_success()
        {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    bail!("timed out waiting for tesserax to become ready at {base_url}");
}

fn pick_ephemeral_port(host: &str) -> Result<u16> {
    let listener = std::net::TcpListener::bind((host, 0))
        .with_context(|| format!("failed to bind ephemeral port on {host}"))?;
    Ok(listener.local_addr()?.port())
}

fn make_temp_recipe_dir(recipe_toml: &str) -> Result<PathBuf> {
    let dir = std::env::temp_dir().join(format!(
        "kindling-run-{}-{:016x}",
        std::process::id(),
        rand::random::<u64>()
    ));
    fs::create_dir_all(&dir)?;
    fs::write(dir.join("recipe.toml"), recipe_toml.as_bytes())?;
    Ok(dir)
}

#[allow(clippy::too_many_arguments)]
async fn cmd_serve(
    model: String,
    detach: bool,
    host: String,
    port: u16,
    profile: Option<String>,
    knobs: InstanceKnobs,
    budget_gb: Option<u64>,
    repo: Option<String>,
    git_ref: Option<String>,
    no_p2p: bool,
    p2p_seed: bool,
    state_dir: Option<PathBuf>,
    tesserax: Option<PathBuf>,
) -> Result<()> {
    let paths = Paths::resolve_cli_state_dir(state_dir)?;
    // Detached serving talks to the daemon; foreground serving runs tesserax as this user.
    let paths = if detach {
        paths
    } else {
        paths.for_local_run()?
    };
    paths.ensure_layout()?;

    let profile = profile.filter(|p| !p.trim().is_empty());
    if let Some(p) = &profile
        && !is_valid_model_name(p)
    {
        bail!("invalid --profile `{p}`: expected letters, digits, `.`, `_` or `-`");
    }

    if detach && is_linked(&paths) {
        // Portal sizes the instance and picks the recipe revision, so these cannot be honored.
        for (set, flag) in [
            (budget_gb.is_some(), "--budget-gb"),
            (repo.is_some(), "--repo"),
            (git_ref.is_some(), "--ref"),
            (no_p2p, "--no-p2p"),
            (p2p_seed, "--p2p-seed"),
        ] {
            if set {
                bail!(
                    "`{flag}` is not supported with `kindling serve -d` on a Portal-linked machine: \
                     Portal manages machine settings, recipe revisions, and memory budgets. Drop `{flag}`, \
                     or run `kindling serve` without `-d` for an unmanaged local session."
                );
            }
        }
        let Some(creds) = load_credentials()? else {
            bail!("{PORTAL_MANAGED_MESSAGE}");
        };
        let portal_base = resolve_cli_portal_url(None, Some(&creds));
        let client = build_cli_http_client(&portal_base, Duration::from_secs(30))?;
        let status_machine_id = fetch_unified_status(&paths)
            .await
            .ok()
            .and_then(|s| s.machine_id);
        let machine_id = resolve_linked_machine_id(
            &paths,
            &client,
            &portal_base,
            &creds.token,
            status_machine_id.as_deref(),
        )
        .await?;
        let created = portal_serve_instance(
            &client,
            &portal_base,
            &creds.token,
            &machine_id,
            &model,
            profile.as_deref(),
            &knobs,
        )
        .await?;
        let display_name = created.model_name.as_deref().unwrap_or(&created.catalog_id);
        println!(
            "Scheduled `{display_name}` on Portal (machine {machine_id}, instance {}).",
            created.id
        );
        return Ok(());
    }

    if detach {
        validate_standalone_bind(&host)?;
    }

    let p2p = P2pEnv::from_paths(&paths, no_p2p, p2p_seed);

    // The engine says which recipe keys are allowed, so it has to be there before validation.
    let tesserax_bin = ensure_tesserax_bin(&paths, tesserax.as_deref()).await?;
    kindling::machine::use_engine(&tesserax_bin, &paths).await;
    let resolved = resolve_recipe_target(
        &paths,
        &model,
        knobs.served_model_name.as_deref(),
        repo.as_deref(),
        git_ref.as_deref(),
    )
    .await?;
    check_p2p_required(&resolved.recipe_toml, p2p.p2p, &model)?;
    require_live_engine(
        &paths,
        tesserax.as_deref(),
        &resolved.recipe_toml,
        profile.as_deref(),
    )
    .await?;

    if detach {
        let budget_bytes = budget_gb.map(|g| g.saturating_mul(GIB));
        let workload = recipe_workload(&resolved.recipe_toml, profile.as_deref())?;
        let sock = paths.control_sock_file();
        if is_socket_reachable(&sock).await {
            let created = client_add_instance(
                &sock,
                &AddInstanceRequest {
                    id: None,
                    model_name: resolved.model_name.clone(),
                    recipe_source: resolved.recipe_source.clone(),
                    recipe_toml: resolved.recipe_toml.clone(),
                    workload: Some(workload),
                    profile,
                    budget_bytes,
                    disk_bytes: None,
                    gated: false,
                    knobs,
                    bind: Some(host.clone()),
                    port: Some(port),
                    p2p: no_p2p.then_some(false),
                    p2p_seed: p2p_seed.then_some(true),
                },
            )
            .await?;
            let status = client_get_status(&sock).await.ok();
            let endpoint = status
                .map(|s| format!("http://{}:{}/v1", s.settings.bind, s.settings.port))
                .unwrap_or_else(|| format!("http://{host}:{port}/v1"));
            println!(
                "Serving `{}` (instance {}) via local daemon at {endpoint}",
                created.model_name, created.id
            );
            return Ok(());
        }

        // Daemon not running: write local.toml and spawn detached `kindling system daemon run`.
        let mut cfg = load_or_default_local_config(&paths)?;
        cfg.settings.bind = host.clone();
        cfg.settings.port = port;
        if no_p2p {
            cfg.settings.p2p = Some(false);
        }
        if p2p_seed {
            cfg.settings.p2p_seed = Some(true);
        }
        let created = cfg.upsert_instance(LocalInstance {
            id: generate_instance_id(),
            model_name: resolved.model_name.clone(),
            recipe_source: resolved.recipe_source.clone(),
            recipe_toml: resolved.recipe_toml.clone(),
            workload,
            profile,
            budget_bytes: budget_bytes.unwrap_or(0),
            disk_bytes: 0,
            gated: false,
            start_seq: 1,
            knobs,
        });
        save_local_config(&paths, &cfg)?;

        spawn_detached_daemon(&paths, tesserax.as_deref())?;
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline && !is_socket_reachable(&sock).await {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        println!(
            "Started standalone daemon serving `{}` (instance {}) at http://{host}:{port}/v1",
            created.model_name, created.id
        );
        return Ok(());
    }

    // Foreground serve (no auth required, works whether or not machine is linked).
    let tmp_dir = make_temp_recipe_dir(&resolved.recipe_toml)?;
    // 0 means auto, same as the detached daemon.
    let budget_bytes = budget_gb.map(|g| g.saturating_mul(GIB)).filter(|b| *b > 0);

    // Tesserax starts fetching weights as soon as `serve` runs, so check the fit first.
    if let Err(err) = preflight_fit(
        &tesserax_bin,
        &paths,
        &tmp_dir,
        profile.as_deref(),
        &knobs,
        budget_bytes,
        &model,
    )
    .await
    {
        let _ = fs::remove_dir_all(&tmp_dir);
        return Err(err);
    }

    let mut cmd = TokioCommand::new(&tesserax_bin);
    cmd.arg("--recipe").arg(&tmp_dir);
    if let Some(ref p) = profile {
        cmd.arg("--profile").arg(p);
    }
    cmd.arg("serve")
        .arg("--host")
        .arg(&host)
        .arg("--port")
        .arg(port.to_string());
    append_knob_flags(&mut cmd, &knobs);
    apply_tesserax_env(&mut cmd, &paths, budget_bytes, None, p2p);
    cmd.stdin(Stdio::null());
    cmd.stdout(Stdio::inherit());
    cmd.stderr(Stdio::inherit());

    eprintln!(
        "Serving `{}` in foreground at http://{host}:{port}/v1 (Ctrl-C to stop)",
        resolved.model_name
    );

    let mut child = cmd
        .spawn()
        .with_context(|| format!("failed to spawn {}", tesserax_bin.display()))?;

    let exit_res = tokio::select! {
        _ = wait_for_shutdown_signal() => {
            terminate_child(&mut child).await;
            Ok(())
        }
        status = child.wait() => {
            let s = status?;
            if !s.success() {
                bail!("tesserax serve exited with status {s}");
            }
            Ok(())
        }
    };

    let _ = fs::remove_dir_all(&tmp_dir);
    exit_res
}

/// Refuse to fetch weights until the selected recipe and overrides fit.
async fn preflight_fit(
    tesserax_bin: &Path,
    paths: &Paths,
    recipe_dir: &Path,
    profile: Option<&str>,
    knobs: &InstanceKnobs,
    budget_bytes: Option<u64>,
    target: &str,
) -> Result<()> {
    let out = probe_size(
        tesserax_bin,
        paths,
        recipe_dir,
        profile,
        knobs,
        None,
        None,
        "",
        budget_bytes,
    )
    .await
    .with_context(|| format!("cannot verify memory fit for `{target}` before serving"))?;
    let over_budget = budget_bytes.is_some_and(|b| out.need > b);
    if out.fits && !over_budget {
        return Ok(());
    }
    let limit = match budget_bytes {
        Some(b) if over_budget => format!("the {} budget", format_bytes(b)),
        _ => format!(
            "{} of {} {} memory",
            format_bytes(out.device.free.unwrap_or(out.device.total)),
            format_bytes(out.device.total),
            out.device.backend
        ),
    };
    bail!(
        "`{target}` needs {} but only {limit} is available; no weights were downloaded. \
         Run `kindling recipes size {target}` for details, or pick another --profile, smaller knobs, \
         or a recipe for this hardware.",
        format_bytes(out.need)
    );
}

fn spawn_detached_daemon(paths: &Paths, tesserax: Option<&Path>) -> Result<()> {
    let exe = std::env::current_exe().context("failed to locate current kindling executable")?;
    let log_file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(paths.daemon_log_file())
        .with_context(|| format!("failed to open {}", paths.daemon_log_file().display()))?;
    let err_file = log_file.try_clone()?;

    let mut cmd = std::process::Command::new(exe);
    cmd.arg("system")
        .arg("daemon")
        .arg("run")
        .arg("--state-dir")
        .arg(paths.root());
    if let Some(t) = tesserax {
        cmd.arg("--tesserax").arg(t);
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::from(log_file))
        .stderr(Stdio::from(err_file));
    osproc::detach(&mut cmd);
    cmd.spawn()
        .context("failed to spawn detached kindling daemon")?;
    Ok(())
}

async fn fetch_unified_status(paths: &Paths) -> Result<ControlStatusResponse> {
    let sock = paths.control_sock_file();
    if is_socket_reachable(&sock).await {
        return client_get_status(&sock).await;
    }
    let legacy = fetch_tcp_local_status(paths).await?;
    let mode = if legacy.linked {
        "portal".to_string()
    } else {
        "standalone".to_string()
    };
    let mut instances = legacy.instances;
    for instance in &mut instances {
        if instance.model_name.is_empty() {
            instance.model_name.clone_from(&instance.instance_id);
        }
    }
    Ok(ControlStatusResponse {
        mode,
        linked: legacy.linked,
        machine_id: legacy.machine_id,
        pid: 0,
        daemon_version: legacy.daemon_version,
        tesserax_version: legacy.tesserax_version,
        install_origin: detect_install_origin(paths).as_str().to_string(),
        machine: legacy.machine,
        hardware_status: legacy.hardware_status,
        settings: legacy.settings,
        instances,
        link: legacy.link,
    })
}

fn format_instance_reason(
    state: InstanceState,
    reason: Option<InstanceReason>,
    id: &str,
) -> String {
    match (state, reason) {
        (InstanceState::Fetching | InstanceState::Loading, Some(InstanceReason::Crashed)) => {
            format!("Crashed (retrying; see `kindling logs {id}`)")
        }
        (_, Some(r)) => format!("{r:?}"),
        (_, None) => "-".to_string(),
    }
}

async fn cmd_stop(target: Option<String>, all: bool, state_dir: Option<PathBuf>) -> Result<()> {
    if !all && target.is_none() {
        bail!("specify an instance ID / model name or pass --all");
    }
    let paths = Paths::resolve_cli_state_dir(state_dir)?;
    if is_linked(&paths) {
        let Some(creds) = load_credentials()? else {
            bail!("{PORTAL_MANAGED_MESSAGE}");
        };
        let portal_base = resolve_cli_portal_url(None, Some(&creds));
        let client = build_cli_http_client(&portal_base, Duration::from_secs(30))?;
        let unified = fetch_unified_status(&paths).await.ok();
        let status_machine_id = unified.as_ref().and_then(|s| s.machine_id.clone());
        let fallback_instances: Vec<(String, String, String)> = unified
            .map(|s| {
                s.instances
                    .into_iter()
                    .map(|i| (i.instance_id, i.model_name, i.catalog_id))
                    .collect()
            })
            .unwrap_or_default();
        let machine_id = resolve_linked_machine_id(
            &paths,
            &client,
            &portal_base,
            &creds.token,
            status_machine_id.as_deref(),
        )
        .await?;
        let stopped = portal_stop_instances(
            &client,
            &portal_base,
            &creds.token,
            &machine_id,
            target.as_deref(),
            all,
            &fallback_instances,
        )
        .await?;
        if stopped.is_empty() {
            println!("No active Portal instances to stop on machine {machine_id}.");
        } else {
            for inst in stopped {
                println!("Stopped `{}` ({}) on Portal.", inst.label, inst.id);
            }
        }
        return Ok(());
    }

    let sock = paths.control_sock_file();
    if is_socket_reachable(&sock).await {
        if all {
            let stopped = client_stop_all(&sock).await?;
            println!("Stopped {stopped} instance(s).");
        } else if let Some(t) = target {
            let removed = client_delete_instance(&sock, &t).await?;
            for inst in removed {
                println!("Stopped `{}` ({}).", inst.model_name, inst.id);
            }
        }
        return Ok(());
    }

    // Daemon not running: update local.toml directly.
    let mut cfg = load_or_default_local_config(&paths)?;
    if all {
        let count = cfg.clear_instances();
        save_local_config(&paths, &cfg)?;
        println!("Removed {count} instance(s) from local.toml.");
    } else if let Some(t) = target {
        let removed = cfg.remove_matching(&t)?;
        if removed.is_empty() {
            bail!("no local instance matches `{t}`");
        }
        save_local_config(&paths, &cfg)?;
        for inst in removed {
            println!(
                "Removed `{}` ({}) from local.toml.",
                inst.model_name, inst.id
            );
        }
    }
    Ok(())
}

async fn cmd_doctor(
    json_out: bool,
    state_dir: Option<PathBuf>,
    tesserax: Option<PathBuf>,
) -> Result<()> {
    let paths = Paths::resolve_cli_state_dir(state_dir)?;
    let report = collect_doctor_report(&paths, tesserax.as_deref()).await;
    if json_out {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        println!("{}", format_doctor_report(&report));
    }
    Ok(())
}

async fn cmd_recipes(action: RecipeCommands) -> Result<()> {
    match action {
        RecipeCommands::List {
            hardware,
            backend,
            arch,
            model,
            all,
            json: json_out,
            repo,
            git_ref,
            state_dir,
        } => {
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            let index = fetch_index(&paths, repo.as_deref(), git_ref.as_deref()).await?;
            let entries = filter_recipes(
                &index,
                &ListFilters {
                    hardware,
                    backend,
                    model,
                    arch,
                    include_retired: all,
                },
            );
            if json_out {
                println!("{}", serde_json::to_string_pretty(&entries)?);
                return Ok(());
            }
            if entries.is_empty() {
                println!("No matching recipes.");
                return Ok(());
            }
            let rows: Vec<[String; 5]> = entries
                .iter()
                .map(|r| {
                    [
                        r.id.clone(),
                        r.hardware_display(),
                        r.backend().unwrap_or("-").to_string(),
                        r.status.clone(),
                        r.path.clone(),
                    ]
                })
                .collect();
            let w0 = rows.iter().map(|r| r[0].len()).max().unwrap_or(2).max(2);
            let w1 = rows.iter().map(|r| r[1].len()).max().unwrap_or(8).max(8);
            let w2 = rows.iter().map(|r| r[2].len()).max().unwrap_or(7).max(7);
            let w3 = rows.iter().map(|r| r[3].len()).max().unwrap_or(6).max(6);
            println!(
                "{:<w0$}  {:<w1$}  {:<w2$}  {:<w3$}  PATH",
                "ID", "HARDWARE", "BACKEND", "STATUS"
            );
            for row in rows {
                println!(
                    "{:<w0$}  {:<w1$}  {:<w2$}  {:<w3$}  {}",
                    row[0], row[1], row[2], row[3], row[4]
                );
            }
            Ok(())
        }
        RecipeCommands::Show {
            id,
            json: json_out,
            repo,
            git_ref,
            state_dir,
        } => {
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            let as_path = Path::new(&id);
            if as_path.is_file() || (as_path.is_dir() && as_path.join("recipe.toml").is_file()) {
                let target = if as_path.is_dir() {
                    as_path.join("recipe.toml")
                } else {
                    as_path.to_path_buf()
                };
                let toml_text = fs::read_to_string(&target)
                    .with_context(|| format!("failed to read {}", target.display()))?;
                if json_out {
                    let parsed: Option<toml::Value> = toml::from_str(&toml_text).ok();
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&json!({
                            "path": target,
                            "recipe_toml": toml_text,
                            "parsed": parsed,
                        }))?
                    );
                } else {
                    print!("{toml_text}");
                }
                return Ok(());
            }

            let index = fetch_index(&paths, repo.as_deref(), git_ref.as_deref()).await?;
            let entry = find_recipe(&index, &id)?.clone();
            let toml_text =
                fetch_entry_recipe_toml(&paths, &entry, repo.as_deref(), git_ref.as_deref())
                    .await?;
            if json_out {
                let parsed: Option<toml::Value> = toml::from_str(&toml_text).ok();
                println!(
                    "{}",
                    serde_json::to_string_pretty(&json!({
                        "entry": entry,
                        "recipe_toml": toml_text,
                        "parsed": parsed,
                    }))?
                );
            } else {
                println!(
                    "# {} ({}, backend: {}, status: {})",
                    entry.id,
                    entry.hardware_display(),
                    entry.backend().unwrap_or("-"),
                    entry.status
                );
                if let Some(title) = entry.title() {
                    println!("# {title}");
                }
                if !entry.url.is_empty() {
                    println!("# {}", entry.url);
                }
                println!();
                print!("{toml_text}");
            }
            Ok(())
        }
        RecipeCommands::Fetch {
            id,
            dir,
            out,
            history,
            repo,
            git_ref,
            state_dir,
        } => {
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            let out_dir = out.or(dir);
            let res = fetch_recipe_folder(
                &paths,
                &id,
                out_dir,
                history,
                repo.as_deref(),
                git_ref.as_deref(),
            )
            .await?;

            let title = res.entry.title().unwrap_or(&res.entry.id);
            let variant = res
                .entry
                .kindling_variant()
                .map(|v| format!(", {v}"))
                .unwrap_or_default();
            println!("{}: {title}{variant}", res.entry.id);
            println!("on {} ({})", res.entry.hardware_display(), res.entry.status);
            println!("Fetched to: {}", res.dest_dir.display());
            if res.copied_env {
                println!("Copied .env.example to .env.");
            }
            if !res.entry.url.is_empty() {
                println!("Browse: {}", res.entry.url);
            }
            Ok(())
        }
        RecipeCommands::Size {
            target,
            profile,
            json: json_out,
            repo,
            git_ref,
            state_dir,
            tesserax,
        } => {
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            let tesserax_bin = ensure_tesserax_bin(&paths, tesserax.as_deref()).await?;
            kindling::machine::use_engine(&tesserax_bin, &paths).await;
            let summary = run_recipe_size(
                &paths,
                &tesserax_bin,
                &target,
                profile.as_deref(),
                repo.as_deref(),
                git_ref.as_deref(),
            )
            .await?;
            if json_out {
                println!("{}", serde_json::to_string_pretty(&summary)?);
            } else {
                println!("Target: {}", summary.target);
                println!("Backend: {}", summary.device_backend);
                println!("Needed memory: {}", format_bytes(summary.need_bytes));
                println!(
                    "Device memory: {} total{}",
                    format_bytes(summary.device_total_bytes),
                    summary
                        .device_free_bytes
                        .map(|f| format!(", {} free", format_bytes(f)))
                        .unwrap_or_default()
                );
                println!("Fits: {}", if summary.fits { "yes" } else { "no" });
                let headroom_str = if summary.headroom_bytes >= 0 {
                    format_bytes(summary.headroom_bytes as u64)
                } else {
                    format!("-{}", format_bytes(summary.headroom_bytes.unsigned_abs()))
                };
                println!("Headroom: {headroom_str}");
            }
            Ok(())
        }
        RecipeCommands::Check { path } => {
            if let Ok(paths) = Paths::resolve_cli_state_dir(None)
                && let Some(bin) = kindling::resolve_tesserax_bin(&paths)
            {
                kindling::machine::use_engine(&bin, &paths).await;
            }
            cmd_check_recipe(path)
        }
        RecipeCommands::Bench(bench_args) => {
            let code = run_bench(*bench_args).await?;
            if code != 0 {
                std::process::exit(code);
            }
            Ok(())
        }
    }
}

async fn cmd_models(action: ModelCommands) -> Result<()> {
    match action {
        ModelCommands::Ls {
            json: json_out,
            state_dir,
        } => {
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            let models = list_cached_models(&paths);
            if json_out {
                println!("{}", serde_json::to_string_pretty(&models)?);
                return Ok(());
            }
            if models.is_empty() {
                println!("No cached models.");
                return Ok(());
            }
            let total: u64 = models.iter().map(|m| m.bytes).sum();
            println!("{:<44} {:<12} {:<12} PATH", "MODEL", "SOURCE", "SIZE");
            for m in &models {
                println!(
                    "{:<44} {:<12} {:<12} {}",
                    m.repo,
                    m.source,
                    format_bytes(m.bytes),
                    m.path.display()
                );
            }
            println!("Total: {}", format_bytes(total));
            Ok(())
        }
        ModelCommands::Pull {
            target,
            repo,
            git_ref,
            no_p2p,
            p2p_seed,
            state_dir,
            tesserax,
        } => {
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            paths.ensure_layout()?;
            let p2p = P2pEnv::from_paths(&paths, no_p2p, p2p_seed);
            let tesserax_bin = ensure_tesserax_bin(&paths, tesserax.as_deref()).await?;
            kindling::machine::use_engine(&tesserax_bin, &paths).await;
            pull_model(
                &paths,
                &tesserax_bin,
                &target,
                repo.as_deref(),
                git_ref.as_deref(),
                p2p,
            )
            .await?;
            println!("Pulled weights for `{target}`.");
            Ok(())
        }
        ModelCommands::Rm {
            repo,
            force,
            state_dir,
        } => {
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            let report = remove_cached_model(&paths, &repo, force)?;
            println!(
                "Removed `{}` ({} freed).",
                report.repo,
                format_bytes(report.freed_bytes)
            );
            Ok(())
        }
        ModelCommands::HfToken { action } => match action {
            HfTokenCommands::Set { token, state_dir } => {
                let paths = Paths::resolve_cli_state_dir(state_dir)?;
                let sock = paths.control_sock_file();
                let (use_daemon, replacing, socket_perm_denied) =
                    match client_get_hf_token_status(&sock).await {
                        Ok(st) => (true, st.configured, false),
                        Err(ControlHfTokenError::Forbidden(msg)) => bail!("{msg}"),
                        Err(ControlHfTokenError::Unreachable {
                            permission_denied, ..
                        }) => (false, hf_token_status(&paths).configured, permission_denied),
                        Err(ControlHfTokenError::Unsupported | ControlHfTokenError::Failed(_)) => {
                            (false, hf_token_status(&paths).configured, false)
                        }
                    };
                if !use_daemon && token.is_none() && io::stdin().is_terminal() {
                    check_hf_token_writable(&paths, socket_perm_denied)?;
                }
                let raw_token = match token {
                    Some(t) => t,
                    None => read_hf_token_from_stdin(replacing)?,
                };
                let status = if use_daemon {
                    match client_set_hf_token(&sock, &raw_token).await {
                        Ok(st) => st,
                        Err(ControlHfTokenError::Forbidden(msg)) => bail!("{msg}"),
                        Err(ControlHfTokenError::Failed(err)) => return Err(err),
                        Err(
                            ControlHfTokenError::Unsupported
                            | ControlHfTokenError::Unreachable { .. },
                        ) => {
                            let path = set_hf_token(&paths, &raw_token)?;
                            if is_socket_reachable(&sock).await {
                                let _ = client_reload(&sock).await;
                            }
                            let mut st = hf_token_status(&paths);
                            st.path = path;
                            st
                        }
                    }
                } else {
                    let path = match set_hf_token(&paths, &raw_token) {
                        Ok(p) => p,
                        Err(err) if socket_perm_denied && !raw_token.trim().is_empty() => {
                            check_hf_token_writable(&paths, true)?;
                            return Err(err);
                        }
                        Err(err) => return Err(err),
                    };
                    if is_socket_reachable(&sock).await {
                        let _ = client_reload(&sock).await;
                    }
                    let mut st = hf_token_status(&paths);
                    st.path = path;
                    st
                };
                println!(
                    "Stored Hugging Face token at {} (mode 0600).",
                    status.path.display()
                );
                Ok(())
            }
            HfTokenCommands::Status {
                json: json_out,
                state_dir,
            } => {
                let paths = Paths::resolve_cli_state_dir(state_dir)?;
                let sock = paths.control_sock_file();
                let st = match client_get_hf_token_status(&sock).await {
                    Ok(st) => st,
                    Err(ControlHfTokenError::Forbidden(msg)) => bail!("{msg}"),
                    Err(_) => hf_token_status(&paths),
                };
                if json_out {
                    println!("{}", serde_json::to_string_pretty(&st)?);
                } else if st.configured {
                    println!(
                        "Hugging Face token: configured ({}, mode {}, {})",
                        st.path.display(),
                        st.mode_octal.as_deref().unwrap_or("unknown"),
                        st.preview.as_deref().unwrap_or("set")
                    );
                } else {
                    println!("Hugging Face token: not set ({})", st.path.display());
                }
                Ok(())
            }
            HfTokenCommands::Clear { state_dir } => {
                let paths = Paths::resolve_cli_state_dir(state_dir)?;
                let sock = paths.control_sock_file();
                let removed = match client_clear_hf_token(&sock).await {
                    Ok(resp) => resp.removed,
                    Err(ControlHfTokenError::Forbidden(msg)) => bail!("{msg}"),
                    Err(ControlHfTokenError::Failed(err)) => return Err(err),
                    Err(
                        ControlHfTokenError::Unsupported | ControlHfTokenError::Unreachable { .. },
                    ) => {
                        let r = clear_hf_token(&paths)?;
                        if is_socket_reachable(&sock).await {
                            let _ = client_reload(&sock).await;
                        }
                        r
                    }
                };
                if removed {
                    println!("Removed Hugging Face token.");
                } else {
                    println!("No Hugging Face token was stored.");
                }
                Ok(())
            }
        },
        ModelCommands::WeightsDir { action } => match action {
            WeightsDirCommands::Set { path, state_dir } => {
                let paths = Paths::resolve_cli_state_dir(state_dir)?;
                let (resolved, normalized) = set_weights_dir(&paths, &path)?;
                if normalized {
                    println!(
                        "Normalized to parent Tessera recipes cache {} (contains hf/).",
                        resolved.display()
                    );
                }
                println!("Weights cache set to {}.", resolved.display());
                Ok(())
            }
            WeightsDirCommands::Status {
                json: json_out,
                state_dir,
            } => {
                let paths = Paths::resolve_cli_state_dir(state_dir)?;
                let st = weights_dir_status(&paths);
                if json_out {
                    println!("{}", serde_json::to_string_pretty(&st)?);
                } else {
                    println!(
                        "Weights cache: {} ({}, hf dir: {})",
                        st.path.display(),
                        st.source,
                        st.hf_dir.display()
                    );
                }
                Ok(())
            }
            WeightsDirCommands::Clear { state_dir } => {
                let paths = Paths::resolve_cli_state_dir(state_dir)?;
                if clear_weights_dir(&paths)? {
                    println!(
                        "Reset weights cache to default ({}).",
                        paths.recipes_dir().display()
                    );
                } else {
                    println!(
                        "Weights cache is already using default ({}).",
                        paths.recipes_dir().display()
                    );
                }
                Ok(())
            }
        },
    }
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        let mut sigint = signal(SignalKind::interrupt()).ok();
        tokio::select! {
            _ = async {
                if let Some(ref mut s) = sigterm {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
            _ = async {
                if let Some(ref mut s) = sigint {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

async fn fetch_tcp_local_status(paths: &Paths) -> Result<LocalStatus> {
    let port_path = paths.port_file();
    let raw = fs::read_to_string(&port_path).with_context(|| {
        format!(
            "cannot read daemon port file {}; is the kindling service running?",
            port_path.display()
        )
    })?;
    let port: u16 = raw
        .trim()
        .parse()
        .context("invalid port number in daemon port file")?;
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()?;
    let url = format!("http://127.0.0.1:{port}/kindling/status");
    let status = client
        .get(&url)
        .send()
        .await
        .with_context(|| format!("failed to contact kindling daemon on port {port}"))?
        .error_for_status()?
        .json::<LocalStatus>()
        .await?;
    Ok(status)
}

async fn cmd_status(json_out: bool, state_dir: Option<PathBuf>) -> Result<()> {
    let paths = Paths::resolve_cli_state_dir(state_dir)?;
    match fetch_unified_status(&paths).await {
        Ok(status) => {
            if json_out {
                let mut value = serde_json::to_value(&status)?;
                if let Some(obj) = value.as_object_mut() {
                    obj.insert("running".to_string(), Value::Bool(true));
                }
                println!("{}", serde_json::to_string_pretty(&value)?);
                return Ok(());
            }

            println!(
                "kindling {} (tesserax {}, origin: {})",
                status.daemon_version, status.tesserax_version, status.install_origin
            );
            println!(
                "daemon: running (mode: {}, linked: {})",
                status.mode,
                if status.linked { "yes" } else { "no" }
            );
            if let Some(ref hw_status) = status.hardware_status {
                println!("hardware: {hw_status}");
            }
            println!(
                "machine: {} ({} / {})",
                status.machine.device, status.machine.backend, status.machine.arch
            );
            println!("proxy: {}:{}", status.settings.bind, status.settings.port);
            if let Some(ref link) = status.link {
                println!(
                    "link: {} (code: {})",
                    link.verification_uri_complete, link.user_code
                );
            }
            if status.instances.is_empty() {
                println!("instances: none");
            } else {
                println!();
                println!(
                    "{:<14} {:<24} {:<10} {:<12} REASON",
                    "ID", "MODEL", "STATE", "RESIDENT"
                );
                for inst in &status.instances {
                    let reason = format_instance_reason(inst.state, inst.reason, &inst.instance_id);
                    println!(
                        "{:<14} {:<24} {:<10} {:<12} {}",
                        inst.instance_id,
                        inst.model_name,
                        format!("{:?}", inst.state).to_ascii_lowercase(),
                        format_bytes(inst.resident_bytes),
                        reason
                    );
                }
            }
            Ok(())
        }
        Err(_) => {
            let linked = is_linked(&paths);
            let mode = if linked { "portal" } else { "standalone" };
            let machine_id = read_trimmed_secret(&paths.machine_id_file());
            let tesserax_ver = resolve_installed_tesserax_version(&paths, None);
            let install_origin = detect_install_origin(&paths).as_str();

            if json_out {
                let mut payload = json!({
                    "running": false,
                    "mode": mode,
                    "linked": linked,
                    "daemon_version": DAEMON_VERSION,
                    "tesserax_version": tesserax_ver,
                    "install_origin": install_origin,
                    "instances": [],
                });
                if let Some(id) = machine_id {
                    payload["machine_id"] = Value::String(id);
                }
                println!("{}", serde_json::to_string_pretty(&payload)?);
            } else {
                println!(
                    "kindling {} (tesserax {}, origin: {})",
                    DAEMON_VERSION, tesserax_ver, install_origin
                );
                println!(
                    "daemon: stopped (mode: {}, linked: {})",
                    mode,
                    if linked { "yes" } else { "no" }
                );
                if let Some(id) = machine_id {
                    println!("machine_id: {id}");
                }
                println!("instances: none");
            }
            Ok(())
        }
    }
}

async fn cmd_login(device: bool, token: Option<String>, portal: Option<String>) -> Result<()> {
    let portal_base = resolve_cli_portal_url(portal.as_deref(), None);
    let client = build_cli_http_client(&portal_base, Duration::from_secs(30))?;

    let env_token = if token.is_none() && !device {
        std::env::var(CLI_TOKEN_ENV)
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    } else {
        None
    };

    let mut creds = if let Some(tok) = token.or(env_token) {
        login_with_token(&client, &portal_base, &tok).await?
    } else if device || !io::stdin().is_terminal() {
        login_with_device_code(&client, &portal_base).await?
    } else {
        let auth_base = resolve_auth_url(&portal_base);
        login_with_pkce(&client, &portal_base, &auth_base).await?
    };

    match exchange_campfire_key(&creds.token).await {
        Ok(cf) => {
            creds.campfire_key = Some(cf.key);
            creds.campfire_handle = cf.handle;
        }
        Err(err) => {
            eprintln!("kindling: Campfire contributor key exchange skipped ({err})");
        }
    }

    let cred_path = save_credentials(&creds)?;
    match (&creds.name, &creds.email) {
        (Some(name), Some(email)) => println!("Signed in as {name} <{email}>."),
        (None, Some(email)) => println!("Signed in as {email}."),
        (Some(name), None) => println!("Signed in as {name}."),
        (None, None) => println!("Signed in to Kindling ({portal_base})."),
    }
    if let Some(ref handle) = creds.campfire_handle {
        println!("Campfire contributor handle: @{handle}");
    }
    println!("Saved credentials to {} (mode 0600).", cred_path.display());
    Ok(())
}

async fn cmd_logout(
    machine: bool,
    all: bool,
    portal: Option<String>,
    state_dir: Option<PathBuf>,
) -> Result<()> {
    let existing = load_credentials()?;
    if let Some(creds) = existing {
        let portal_base = resolve_cli_portal_url(portal.as_deref(), Some(&creds));
        if let Err(err) = revoke_cli_token(&portal_base, &creds.token).await {
            eprintln!("kindling: remote token revocation skipped ({err})");
        }
        delete_credentials()?;
        println!("Signed out and removed CLI credentials.");
    } else {
        let _ = delete_credentials()?;
        println!("No CLI credentials were stored.");
    }

    if machine || all {
        cmd_unlink(state_dir).await?;
    }
    Ok(())
}

async fn cmd_whoami(
    json_out: bool,
    portal: Option<String>,
    state_dir: Option<PathBuf>,
) -> Result<()> {
    let paths = Paths::resolve_cli_state_dir(state_dir)?;
    let report = build_whoami_report(&paths, portal.as_deref()).await?;

    if json_out {
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(());
    }

    if report.logged_in {
        match (&report.name, &report.email) {
            (Some(name), Some(email)) => println!("User: {name} <{email}>"),
            (None, Some(email)) => println!("User: {email}"),
            (Some(name), None) => println!("User: {name}"),
            (None, None) => println!("User: signed in"),
        }
        if let Some(ref plan) = report.plan {
            if let Some(ref acc) = report.account_id {
                println!("Account: {acc} (plan: {plan})");
            } else {
                println!("Plan: {plan}");
            }
        }
        if let Some(ref handle) = report.campfire_handle {
            println!("Campfire: @{handle}");
        } else if report.campfire_configured {
            println!("Campfire: configured");
        } else {
            println!("Campfire: not configured");
        }
        if let Some(ref url) = report.portal_url {
            println!("Portal: {url}");
        }
        if let Some(ref err) = report.portal_error {
            println!("Portal check: {err}");
        }
    } else {
        println!("User: not logged in (run `kindling auth login`)");
    }

    if report.machine_linked {
        if let Some(ref id) = report.machine_id {
            println!("Machine: linked to Portal (id: {id})");
        } else {
            println!("Machine: linked to Portal");
        }
    } else {
        println!("Machine: standalone (not linked)");
    }

    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LocalHandoffMode {
    None,
    Adopt,
    Replace,
}

async fn cmd_link(args: LinkArgs) -> Result<()> {
    let LinkArgs {
        adopt,
        replace,
        name,
        code,
        portal,
        state_dir,
        tesserax,
    } = args;
    let paths = Paths::resolve_cli_state_dir(state_dir)?;
    paths.ensure_layout()?;

    if is_linked(&paths) {
        if let Some(id) = read_trimmed_secret(&paths.machine_id_file()) {
            println!("Machine is already linked to Kindling Portal (id: {id}).");
        } else {
            println!("Machine is already linked to Kindling Portal.");
        }
        return Ok(());
    }

    let local_instances = load_local_config(&paths)?
        .map(|cfg| cfg.instances)
        .unwrap_or_default();

    let handoff = if local_instances.is_empty() {
        if adopt {
            LocalHandoffMode::Adopt
        } else if replace {
            LocalHandoffMode::Replace
        } else {
            LocalHandoffMode::None
        }
    } else if adopt {
        LocalHandoffMode::Adopt
    } else if replace {
        LocalHandoffMode::Replace
    } else {
        let names: Vec<&str> = local_instances
            .iter()
            .map(|i| i.model_name.as_str())
            .collect();
        if io::stdin().is_terminal() {
            println!(
                "Found {} active local instance(s) in {}: {}",
                local_instances.len(),
                paths.local_state_file().display(),
                names.join(", ")
            );
            print!("Adopt into Portal [a], replace with Portal state [r], or cancel [c]? ");
            io::stdout().flush()?;
            let mut answer = String::new();
            io::stdin().read_line(&mut answer)?;
            match answer.trim().to_ascii_lowercase().as_str() {
                "a" | "adopt" => LocalHandoffMode::Adopt,
                "r" | "replace" => LocalHandoffMode::Replace,
                _ => bail!("machine link cancelled"),
            }
        } else {
            bail!(
                "found {} local instance(s) in {} ({}). Re-run `kindling auth link` with `--adopt` to hand them off to Portal or `--replace` to clear local.toml.",
                local_instances.len(),
                paths.local_state_file().display(),
                names.join(", ")
            );
        }
    };

    // An administrator linking the system daemon must not execute its writable runtime cache.
    let inventory = if cfg!(windows) && paths.install_mode() == kindling::paths::InstallMode::System
    {
        client_get_status(&paths.control_sock_file())
            .await
            .context("start the Kindling system task before linking")?
            .machine
    } else {
        match resolve_tesserax_bin_with_override(&paths, tesserax.as_deref()) {
            Some(bin) => match probe_machine(&bin, &paths).await {
                Ok(probe) => probe.inventory,
                Err(_) => fallback_native_probe().inventory,
            },
            None => fallback_native_probe().inventory,
        }
    };

    let creds = load_credentials()?;
    let portal_base = resolve_cli_portal_url(portal.as_deref(), creds.as_ref());
    let client = build_cli_http_client(&portal_base, Duration::from_secs(30))?;

    let linked_machine_id = if code.is_none()
        && let Some(ref creds) = creds
    {
        let adopt_payload = if handoff == LocalHandoffMode::Adopt && !local_instances.is_empty() {
            Some(
                local_instances
                    .iter()
                    .map(AdoptLocalInstance::from)
                    .collect::<Vec<_>>(),
            )
        } else {
            None
        };
        let linked = link_machine_with_user_token(
            &client,
            &portal_base,
            &paths,
            &creds.token,
            &inventory,
            name,
            adopt_payload,
        )
        .await?;
        Some(linked.machine_id)
    } else {
        let active_link: ActiveLink = Arc::new(RwLock::new(None));
        let (_tx, rx) = watch::channel(false);
        let tok = run_device_link_flow(&client, &portal_base, &paths, &inventory, &active_link, rx)
            .await?;
        if tok.is_none() {
            return Ok(());
        }
        read_trimmed_secret(&paths.machine_id_file())
    };

    match handoff {
        LocalHandoffMode::Adopt => {
            if archive_local_config_adopted(&paths)? {
                println!(
                    "Archived {} to {}.",
                    paths.local_state_file().display(),
                    paths.local_state_adopted_file().display()
                );
            }
        }
        LocalHandoffMode::Replace => {
            let cleared = clear_local_config_instances(&paths)?;
            if cleared > 0 {
                println!("Cleared {cleared} local instance(s) from local.toml.");
            }
        }
        LocalHandoffMode::None => {}
    }

    let sock = paths.control_sock_file();
    if is_socket_reachable(&sock).await {
        let _ = client_reload(&sock).await;
    }

    if let Some(id) = linked_machine_id {
        println!("Machine linked to Kindling Portal (id: {id}).");
    } else {
        println!("Machine linked to Kindling Portal.");
    }
    Ok(())
}

async fn cmd_unlink(state_dir: Option<PathBuf>) -> Result<()> {
    let paths = Paths::resolve_cli_state_dir(state_dir)?;
    let removed = unlink_machine(&paths)?;
    let sock = paths.control_sock_file();
    if is_socket_reachable(&sock).await {
        let _ = client_reload(&sock).await;
    }
    if removed {
        println!("Unlinked this machine from Kindling Portal (cached weights were kept).");
    } else {
        println!("This machine was not linked to Kindling Portal.");
    }
    Ok(())
}

async fn cmd_logs(
    target: Option<String>,
    lines: usize,
    follow: bool,
    state_dir: Option<PathBuf>,
) -> Result<()> {
    let paths = Paths::resolve_cli_state_dir(state_dir)?;

    match target {
        None => {
            let daemon_log = paths.daemon_log_file();
            if daemon_log.is_file() {
                return logs::stream_log_file(&daemon_log, lines, follow).await;
            }
            #[cfg(target_os = "linux")]
            {
                logs::run_journalctl_fallback(paths.install_mode(), lines, follow)
            }
            #[cfg(not(target_os = "linux"))]
            {
                bail!(
                    "daemon log not found at {}; is the kindling service running?",
                    daemon_log.display()
                );
            }
        }
        Some(target_name) => {
            let live_status = fetch_tcp_local_status(&paths).await.ok();
            let resolved = logs::resolve_target(&paths, &target_name, live_status.as_ref())?;
            if !resolved.log_path.is_file() {
                bail!(
                    "log file not yet created for {} at {}",
                    resolved.display_name,
                    resolved.log_path.display()
                );
            }
            logs::stream_log_file(&resolved.log_path, lines, follow).await
        }
    }
}

fn cmd_check_recipe(file: PathBuf) -> Result<()> {
    match check_recipe_path(&file) {
        Ok(validated) => {
            println!(
                "ok ({} repo{})",
                validated.repos.len(),
                if validated.repos.len() == 1 { "" } else { "s" }
            );
            Ok(())
        }
        Err(err) => {
            eprintln!("invalid recipe: {err}");
            std::process::exit(1);
        }
    }
}

fn cmd_uninstall(purge: bool, system: bool, user: bool, state_dir: Option<PathBuf>) -> Result<()> {
    let env = HostEnv::current();
    let mode = uninstall::resolve_mode(&env, system, user);
    let plan = uninstall::build_plan(&env, mode, state_dir, purge)?;
    let report = uninstall::execute_plan(&plan, &OsCommandRunner)?;

    if !plan.service_file.as_os_str().is_empty() {
        if report.service_file_removed {
            println!("Removed service file {}.", plan.service_file.display());
        } else {
            println!(
                "Service file {} was not present.",
                plan.service_file.display()
            );
        }
    }

    if report.bin_link_removed {
        println!("Removed symlink {}.", plan.bin_link.display());
    }

    if purge {
        if report.state_dir_purged {
            println!("Removed state directory {}.", report.state_dir.display());
        } else {
            println!(
                "State directory {} was not present.",
                report.state_dir.display()
            );
        }
    } else {
        println!(
            "Kept state directory {}. Pass --purge to delete credentials, logs, and cached weights.",
            report.state_dir.display()
        );
    }

    Ok(())
}

fn resolve_cli_backend(explicit: Option<&str>) -> String {
    if let Some(b) = explicit
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "auto")
    {
        return b.to_ascii_lowercase();
    }
    if let Ok(env_b) = std::env::var("KINDLING_BACKEND") {
        let trimmed = env_b.trim();
        if !trimmed.is_empty() && trimmed != "auto" {
            return trimmed.to_ascii_lowercase();
        }
    }
    detect_backend_native().to_string()
}

fn parse_component_spec(spec: &str) -> Result<(String, Option<String>)> {
    let trimmed = spec.trim();
    if trimmed.is_empty() {
        bail!("empty component specification");
    }
    if let Some((name, ver)) = trimmed.split_once('@') {
        if !components::is_allowed_component_name(name) {
            bail!(
                "unknown component `{name}` (supported: {})",
                ALLOWED_COMPONENTS.join(", ")
            );
        }
        if ver.is_empty() {
            bail!("missing version after `@` in `{spec}`");
        }
        Ok((name.to_string(), Some(ver.to_string())))
    } else {
        if !components::is_allowed_component_name(trimmed) {
            bail!(
                "unknown component `{trimmed}` (supported: {})",
                ALLOWED_COMPONENTS.join(", ")
            );
        }
        Ok((trimmed.to_string(), None))
    }
}

fn format_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB_F: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= GIB_F {
        format!("{:.2} GiB", b / GIB_F)
    } else if b >= MIB {
        format!("{:.1} MiB", b / MIB)
    } else if b >= KIB {
        format!("{:.1} KiB", b / KIB)
    } else {
        format!("{bytes} B")
    }
}

async fn resolve_component_version(
    client: &Client,
    portal_base: &str,
    name: &str,
    requested_version: Option<&str>,
    default_channel: &str,
) -> Result<String> {
    match requested_version {
        Some("latest") => resolve_channel_version(
            client,
            portal_base,
            name,
            default_channel,
            release_keyring(),
        )
        .await
        .map_err(|e| anyhow::anyhow!("{e}")),
        Some("stable") | Some("canary") => resolve_channel_version(
            client,
            portal_base,
            name,
            requested_version.unwrap(),
            release_keyring(),
        )
        .await
        .map_err(|e| anyhow::anyhow!("{e}")),
        Some(ver) => Ok(ver.to_string()),
        None if name == COMPONENT_TESSERAX => Ok(resolve_component_channel_or_fallback(
            client,
            portal_base,
            COMPONENT_TESSERAX,
            default_channel,
            tesserax_version(),
            release_keyring(),
        )
        .await),
        None => resolve_channel_version(
            client,
            portal_base,
            name,
            default_channel,
            release_keyring(),
        )
        .await
        .map_err(|e| anyhow::anyhow!("{e}")),
    }
}

async fn cmd_components(action: ComponentCommands) -> Result<()> {
    match action {
        ComponentCommands::Status { json, state_dir } => {
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            let statuses = components_status(&paths);
            if json {
                println!("{}", serde_json::to_string_pretty(&statuses)?);
                return Ok(());
            }
            println!(
                "{:<14} {:<16} {:<10} {:<10} PATH",
                "COMPONENT", "ACTIVE", "VERSIONS", "SIZE"
            );
            for st in statuses {
                let active = st.active_version.as_deref().unwrap_or("-");
                let bin_display = st
                    .active_bin
                    .as_ref()
                    .map(|p| p.display().to_string())
                    .unwrap_or_else(|| "-".to_string());
                println!(
                    "{:<14} {:<16} {:<10} {:<10} {}",
                    st.name,
                    active,
                    st.installed_versions.len(),
                    format_bytes(st.disk_bytes),
                    bin_display
                );
            }
            Ok(())
        }
        ComponentCommands::Install {
            targets,
            backend,
            channel,
            state_dir,
        } => {
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            let portal_base = portal_url();
            let client = build_http_client(&portal_base).map_err(|e| anyhow::anyhow!("{e}"))?;
            let platform = current_platform()?;
            let resolved_backend = resolve_cli_backend(backend.as_deref());

            let install_all = targets.is_empty() || targets.iter().any(|t| t == "all");
            let parsed_targets: Vec<(String, Option<String>)> = if install_all {
                ALLOWED_COMPONENTS
                    .iter()
                    .map(|&name| (name.to_string(), None))
                    .collect()
            } else {
                targets
                    .iter()
                    .map(|t| parse_component_spec(t))
                    .collect::<Result<Vec<_>>>()?
            };

            for (name, requested_ver) in parsed_targets {
                let version = match resolve_component_version(
                    &client,
                    &portal_base,
                    &name,
                    requested_ver.as_deref(),
                    &channel,
                )
                .await
                {
                    Ok(v) => v,
                    Err(err) if install_all => {
                        eprintln!("Skipping {name}: {err}");
                        continue;
                    }
                    Err(err) => return Err(err),
                };

                match ensure_with_config(
                    &client,
                    &portal_base,
                    &paths,
                    &name,
                    &version,
                    &resolved_backend,
                    platform,
                    release_keyring(),
                )
                .await
                {
                    Ok(bin_path) => {
                        println!("Installed {name} {version} -> {}", bin_path.display());
                    }
                    Err(err) if install_all && err.is_unsupported() => {
                        eprintln!("Skipping {name} {version}: {err}");
                    }
                    Err(err) => bail!("failed to install {name} {version}: {err}"),
                }
            }
            Ok(())
        }
        ComponentCommands::Update {
            targets,
            backend,
            channel,
            check,
            state_dir,
        } => {
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            let portal_base = portal_url();
            let client = build_http_client(&portal_base).map_err(|e| anyhow::anyhow!("{e}"))?;
            let platform = current_platform()?;
            let resolved_backend = resolve_cli_backend(backend.as_deref());
            let resolved_channel = resolve_channel(Some(&channel))?;

            let names: Vec<String> = if targets.is_empty() {
                let installed: Vec<String> = components_status(&paths)
                    .into_iter()
                    .filter(|s| s.active_version.is_some())
                    .map(|s| s.name)
                    .collect();
                if installed.is_empty() {
                    vec![COMPONENT_TESSERAX.to_string()]
                } else {
                    installed
                }
            } else {
                targets
                    .iter()
                    .map(|t| {
                        let (name, _) = parse_component_spec(t)?;
                        Ok(name)
                    })
                    .collect::<Result<Vec<_>>>()?
            };

            for name in names {
                let target_ver = match resolve_channel_version_with_fallback(
                    &client,
                    &portal_base,
                    &name,
                    resolved_channel,
                    release_keyring(),
                )
                .await
                {
                    Ok(v) => v,
                    Err(err) => {
                        if name == COMPONENT_TESSERAX {
                            tesserax_version().to_string()
                        } else if targets.is_empty() {
                            eprintln!("Skipping {name}: {err}");
                            continue;
                        } else {
                            bail!("failed to resolve {name} ({resolved_channel}): {err}");
                        }
                    }
                };

                let current_ver = read_component_current_version(&paths, &name);
                let needs_update = match current_ver.as_deref() {
                    Some(cur) if cur == target_ver => false,
                    Some(cur) => semver_gt(&target_ver, cur).unwrap_or(true),
                    None => true,
                };

                if !needs_update {
                    let cur = current_ver.as_deref().unwrap_or(&target_ver);
                    println!("{name} {cur} is already up to date (latest: {target_ver}).");
                    continue;
                }

                if check {
                    match current_ver.as_deref() {
                        Some(cur) => println!("Update available: {name} {cur} -> {target_ver}."),
                        None => println!("Update available: {name} {target_ver} (not installed)."),
                    }
                    continue;
                }

                let bin_path = ensure_with_config(
                    &client,
                    &portal_base,
                    &paths,
                    &name,
                    &target_ver,
                    &resolved_backend,
                    platform,
                    release_keyring(),
                )
                .await
                .map_err(|err| anyhow::anyhow!("failed to update {name} to {target_ver}: {err}"))?;
                match current_ver.as_deref() {
                    Some(cur) => {
                        println!(
                            "Updated {name} {cur} -> {target_ver} ({}).",
                            bin_path.display()
                        );
                    }
                    None => {
                        println!("Installed {name} {target_ver} -> {}", bin_path.display());
                    }
                }
            }
            Ok(())
        }
        ComponentCommands::Prune { keep, state_dir } => {
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            let report = prune_components(&paths, keep).map_err(|e| anyhow::anyhow!("{e}"))?;
            if report.removed.is_empty() {
                println!("Nothing to prune.");
            } else {
                for item in &report.removed {
                    println!(
                        "Removed {} {} ({})",
                        item.name,
                        item.version,
                        format_bytes(item.freed_bytes)
                    );
                }
                println!(
                    "Pruned {} version(s), freed {}.",
                    report.removed.len(),
                    format_bytes(report.total_freed_bytes)
                );
            }
            Ok(())
        }
        ComponentCommands::Verify { json, state_dir } => {
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            let results = verify_components(&paths, release_keyring());
            let any_failed = results.iter().any(|r| !r.ok);
            if json {
                println!("{}", serde_json::to_string_pretty(&results)?);
            } else if results.is_empty() {
                println!("No components installed.");
            } else {
                for res in &results {
                    let status = if res.ok { "ok" } else { "FAILED" };
                    println!("{} {}: {} ({})", res.name, res.version, status, res.message);
                }
            }
            if any_failed {
                std::process::exit(1);
            }
            Ok(())
        }
        ComponentCommands::Export {
            out,
            platform,
            backend,
            online,
            channel,
            state_dir,
            targets,
        } => {
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            let has_explicit_versions = targets.iter().any(|t| t.contains('@'));
            let use_online = online || platform.is_some() || has_explicit_versions;

            if use_online {
                let portal_base = portal_url();
                let client = build_http_client(&portal_base).map_err(|e| anyhow::anyhow!("{e}"))?;
                let resolved_platform = match platform {
                    Some(p) => p,
                    None => current_platform()?.to_string(),
                };
                let resolved_backend = resolve_cli_backend(backend.as_deref());
                let parsed: Vec<(String, Option<String>)> = if targets.is_empty() {
                    vec![(COMPONENT_TESSERAX.to_string(), None)]
                } else {
                    targets
                        .iter()
                        .map(|t| parse_component_spec(t))
                        .collect::<Result<Vec<_>>>()?
                };
                let mut specs = Vec::new();
                for (name, requested_ver) in parsed {
                    let ver = resolve_component_version(
                        &client,
                        &portal_base,
                        &name,
                        requested_ver.as_deref(),
                        &channel,
                    )
                    .await?;
                    specs.push((name, ver));
                }
                let count = export_components_from_portal(
                    &client,
                    &portal_base,
                    &specs,
                    &resolved_platform,
                    &resolved_backend,
                    &out,
                    release_keyring(),
                )
                .await
                .map_err(|e| anyhow::anyhow!("{e}"))?;
                println!("Exported {count} component(s) to {}.", out.display());
            } else {
                let count = export_components_from_cache(&paths, &targets, &out, release_keyring())
                    .map_err(|e| anyhow::anyhow!("{e}"))?;
                println!("Exported {count} component(s) to {}.", out.display());
            }
            Ok(())
        }
        ComponentCommands::Import { archive, state_dir } => {
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            let imported = import_components(&archive, &paths, release_keyring())
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            for item in &imported {
                println!(
                    "Imported {} {} ({}) -> {}",
                    item.name,
                    item.version,
                    item.asset_key,
                    item.bin_path.display()
                );
            }
            Ok(())
        }
    }
}

async fn cmd_update(
    check: bool,
    channel: Option<String>,
    state_dir: Option<PathBuf>,
) -> Result<()> {
    let paths = Paths::resolve_cli_state_dir(state_dir)?;
    let origin = detect_install_origin(&paths);
    let portal_base = portal_url();
    let client = build_http_client(&portal_base).map_err(|e| anyhow::anyhow!("{e}"))?;
    let platform = current_platform()?;

    let outcome = run_cli_update(
        &client,
        &portal_base,
        &paths,
        origin,
        channel.as_deref(),
        check,
        release_keyring(),
        DAEMON_VERSION,
        platform,
    )
    .await?;

    match outcome {
        CliUpdateOutcome::PackageManager {
            origin,
            upgrade_command,
            current_version,
            latest_version,
        } => {
            if let Some(latest) = latest_version {
                println!("kindling {current_version} is managed by {origin} (latest: {latest}).");
            } else {
                println!("kindling {current_version} is managed by {origin}.");
            }
            println!("Upgrade with:\n  {upgrade_command}");
        }
        CliUpdateOutcome::ExternallyManaged {
            current_version,
            latest_version,
        } => {
            if let Some(latest) = latest_version {
                println!(
                    "kindling {current_version} is externally managed (latest: {latest}). Update using your system package manager or installer."
                );
            } else {
                println!(
                    "kindling {current_version} is externally managed. Update using your system package manager or installer."
                );
            }
        }
        CliUpdateOutcome::UpToDate {
            current_version,
            latest_version,
        } => {
            println!(
                "kindling {current_version} is already up to date (latest: {latest_version})."
            );
        }
        CliUpdateOutcome::UpdateAvailable {
            current_version,
            latest_version,
        } => {
            println!("Update available: kindling {current_version} -> {latest_version}.");
        }
        CliUpdateOutcome::Updated {
            previous_version,
            new_version,
        } => {
            println!("Updated kindling {previous_version} -> {new_version}.");
        }
    }

    let resolved_channel = resolve_channel(channel.as_deref())?;
    if let Ok(target_tesserax) = resolve_channel_version_with_fallback(
        &client,
        &portal_base,
        COMPONENT_TESSERAX,
        resolved_channel,
        release_keyring(),
    )
    .await
    {
        let current_tesserax = resolve_installed_tesserax_version(&paths, None);
        let has_managed = read_component_current_version(&paths, COMPONENT_TESSERAX).is_some();
        if semver_gt(&target_tesserax, &current_tesserax).unwrap_or(false) {
            if check {
                println!("Update available: tesserax {current_tesserax} -> {target_tesserax}.");
            } else {
                let resolved_backend = resolve_cli_backend(None);
                match ensure_with_config(
                    &client,
                    &portal_base,
                    &paths,
                    COMPONENT_TESSERAX,
                    &target_tesserax,
                    &resolved_backend,
                    platform,
                    release_keyring(),
                )
                .await
                {
                    Ok(bin_path) => {
                        println!(
                            "Updated tesserax {current_tesserax} -> {target_tesserax} ({}).",
                            bin_path.display()
                        );
                    }
                    Err(err) => {
                        eprintln!("Warning: failed to update tesserax to {target_tesserax}: {err}");
                    }
                }
            }
        } else if has_managed {
            println!(
                "tesserax {current_tesserax} is already up to date (latest: {target_tesserax})."
            );
        }
    }

    Ok(())
}

async fn resolve_default_component_version(component: &str, fallback: &str) -> String {
    let base = portal_url();
    if let Ok(client) = build_http_client(&base)
        && let Ok(ver) =
            resolve_channel_version(&client, &base, component, "stable", release_keyring()).await
    {
        return ver;
    }
    fallback.to_string()
}

async fn cmd_mesh(action: MeshCommands) -> Result<()> {
    match action {
        MeshCommands::Init {
            bind,
            port,
            http_port,
            router_port,
            universe,
            peers,
            version,
            force,
            json,
            state_dir,
        } => {
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            let ifaces = interfaces();
            let resolved_version = match version {
                Some(v) => v,
                None => {
                    resolve_default_component_version(COMPONENT_MENTAT, DEFAULT_MENTAT_VERSION)
                        .await
                }
            };
            let res = init_mesh(
                &paths,
                MeshInitOptions {
                    bind,
                    port,
                    http_port,
                    router_port,
                    universe,
                    peers,
                    version: resolved_version,
                    force,
                },
                &ifaces,
                cfg!(debug_assertions),
            )?;
            if json {
                println!("{}", serde_json::to_string_pretty(&res)?);
                return Ok(());
            }
            println!(
                "Initialized Mentat mesh config: {}",
                res.config_path.display()
            );
            println!(
                "Secret file (mode 0600):        {}",
                res.secret_path.display()
            );
            println!("Bind IP:                        {}", res.config.bind);
            println!(
                "Control address:                {}",
                res.config.control_addr()
            );
            println!("HTTP status URL:                {}", res.config.http_url());
            println!("Universe:                       {}", res.config.universe);
            println!();
            println!("Next steps:");
            println!("  1. Start this node:  kindling system mesh up");
            println!(
                "  2. Copy {} (mode 0600) to peer nodes and run:",
                res.secret_path.display()
            );
            println!(
                "     kindling system mesh up --peers {} --secret-file <secret-path>",
                res.config.control_addr()
            );
            Ok(())
        }
        MeshCommands::Up {
            bind,
            port,
            http_port,
            peers,
            secret_file,
            universe,
            version,
            mentat_bin,
            state_dir,
        } => {
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            let ifaces = interfaces();
            let existing = load_mesh_config(&paths)?;

            if let Some(ref src_secret) = secret_file {
                let raw = fs::read_to_string(src_secret).with_context(|| {
                    format!("failed to read secret file {}", src_secret.display())
                })?;
                write_mentat_secret(&paths, &raw)?;
            }

            let secret = read_trimmed_secret(&paths.mentat_secret_file()).ok_or_else(|| {
                anyhow::anyhow!(
                    "mesh secret missing at {}; run `kindling system mesh init` or pass `--secret-file`",
                    paths.mentat_secret_file().display()
                )
            })?;

            let bind_str = match bind {
                Some(b) => b,
                None => match existing.as_ref() {
                    Some(cfg) => cfg.bind.clone(),
                    None => default_lan_bind_ip(&ifaces)
                        .map(|ip| ip.to_string())
                        .ok_or_else(|| {
                            anyhow::anyhow!(
                                "no private LAN IPv4 interface detected; pass `--bind <lan-ip>`"
                            )
                        })?,
                },
            };
            let resolved_port = port
                .or_else(|| existing.as_ref().map(|c| c.port))
                .unwrap_or(DEFAULT_MENTAT_PORT);
            let resolved_http_port = http_port
                .or_else(|| existing.as_ref().map(|c| c.http_port))
                .unwrap_or_else(|| resolve_http_port(resolved_port, None));
            let resolved_router_port = existing
                .as_ref()
                .map(|c| c.router_port)
                .unwrap_or(DEFAULT_MENTAT_ROUTER_PORT);
            let resolved_universe = universe
                .or_else(|| existing.as_ref().map(|c| c.universe.clone()))
                .unwrap_or_else(|| DEFAULT_MENTAT_UNIVERSE.to_string());
            let resolved_version = match version
                .or_else(|| existing.as_ref().map(|c| c.version.clone()))
            {
                Some(v) => v,
                None => {
                    if mentat_bin.is_some() {
                        DEFAULT_MENTAT_VERSION.to_string()
                    } else {
                        resolve_default_component_version(COMPONENT_MENTAT, DEFAULT_MENTAT_VERSION)
                            .await
                    }
                }
            };
            let resolved_peers = if !peers.is_empty() {
                peers
            } else {
                existing.map(|c| c.peers).unwrap_or_default()
            };

            let desired = DesiredMentat {
                version: resolved_version.clone(),
                bind: bind_str,
                port: resolved_port,
                http_port: Some(resolved_http_port),
                universe: Some(resolved_universe.clone()),
                peers: resolved_peers,
                secret,
            };
            let validated = validate_mentat_network(&desired, &ifaces, cfg!(debug_assertions))
                .map_err(|e| anyhow::anyhow!("refusing mentat start: {e}"))?;

            let cfg = MeshConfig {
                version: resolved_version,
                bind: validated.bind.to_string(),
                port: validated.port,
                http_port: validated.http_port,
                router_port: resolved_router_port,
                universe: resolved_universe,
                peers: validated.peers.clone(),
            };
            save_mesh_config(&paths, &cfg)?;

            let bin_path = match resolve_mentat_bin(&paths, mentat_bin.as_deref()) {
                Some(p) => p,
                None => {
                    let backend = detect_backend_native();
                    components::ensure(
                        &portal_url(),
                        &paths,
                        COMPONENT_MENTAT,
                        &cfg.version,
                        backend,
                    )
                    .await
                    .map_err(|e| anyhow::anyhow!("failed to fetch mentat component: {e}"))?
                }
            };

            // Stop any previously running standalone mentatd first.
            let pid_file = paths.mentat_pid_file();
            if read_live_pid(&pid_file).is_some() {
                stop_pid_file(&pid_file, Duration::from_secs(10)).await;
            }

            let mentat_dir = paths.mentat_dir();
            fs::create_dir_all(&mentat_dir)?;
            let log_path = mentat_dir.join("log");
            let head_json = paths.mentat_head_json_file();
            let _ = fs::remove_file(&head_json);
            let (stdout_file, stderr_file) = open_truncated_log(&log_path)
                .map_err(|e| anyhow::anyhow!("failed to open {}: {e}", log_path.display()))?;

            let args = build_mentatd_daemon_args(
                validated.bind,
                validated.port,
                validated.http_port,
                &head_json,
                &validated.peers,
            );
            let mut cmd = std::process::Command::new(&bin_path);
            osproc::detach(&mut cmd);
            cmd.args(&args);
            apply_base_env(&mut cmd, &mentat_dir);
            cmd.env("MENTAT_SECRET_FILE", paths.mentat_secret_file());
            if !cfg.universe.trim().is_empty() {
                cmd.env("MENTAT_UNIVERSE", cfg.universe.trim());
            }
            cmd.stdin(Stdio::null())
                .stdout(Stdio::from(stdout_file))
                .stderr(Stdio::from(stderr_file));

            let child = cmd
                .spawn()
                .with_context(|| format!("failed to spawn {}", bin_path.display()))?;
            let pid = child.id();
            write_atomic(&pid_file, format!("{pid}\n").as_bytes(), false)?;

            let http_url = cfg.http_url();
            let deadline = Instant::now() + Duration::from_secs(5);
            let mut healthy = false;
            while Instant::now() < deadline {
                if check_mentat_health(&http_url).await {
                    healthy = true;
                    break;
                }
                if read_live_pid(&pid_file).is_none() {
                    bail!(
                        "mentatd exited before becoming ready (see {})",
                        log_path.display()
                    );
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }

            if healthy {
                println!(
                    "Mentat mesh running (pid {pid}, control {}, http {})",
                    cfg.control_addr(),
                    http_url
                );
            } else {
                println!(
                    "Mentat mesh started (pid {pid}, control {}, health check still pending; see {})",
                    cfg.control_addr(),
                    log_path.display()
                );
            }
            Ok(())
        }
        MeshCommands::Down {
            purge_secret,
            state_dir,
        } => {
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            let router_stopped =
                stop_pid_file(&paths.mentat_router_pid_file(), Duration::from_secs(5)).await;
            let daemon_stopped =
                stop_pid_file(&paths.mentat_pid_file(), Duration::from_secs(10)).await;
            let _ = fs::remove_file(paths.mentat_head_json_file());
            if purge_secret {
                remove_mentat_secret(&paths);
            }
            if daemon_stopped || router_stopped {
                println!("Stopped Mentat mesh.");
            } else {
                println!("Mentat mesh is not running.");
            }
            Ok(())
        }
        MeshCommands::Status { json, state_dir } => {
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            let status = query_standalone_mesh_status(&paths).await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&status)?);
                return Ok(());
            }
            if !status.initialized {
                println!("Mentat mesh: not initialized (run `kindling system mesh init`)");
                return Ok(());
            }
            println!("State:        {}", status.state);
            if let Some(pid) = status.pid {
                println!("PID:          {pid}");
            }
            if let Some(ref addr) = status.control_addr {
                println!("Control addr: {addr}");
            }
            if let Some(ref url) = status.http_url {
                println!("HTTP URL:     {url}");
            }
            if let Some(ref u) = status.universe {
                println!("Universe:     {u}");
            }
            println!(
                "Secret file:  {}",
                if status.secret_present {
                    "present (0600)"
                } else {
                    "missing"
                }
            );
            println!("Peers seen:   {}", status.peers_seen);
            if let Some(ref nid) = status.node_id {
                println!("Node ID:      {nid}");
            }
            if let Some(ref head) = status.head {
                println!("Head:         {head}");
            }
            println!(
                "Router:       {}",
                if status.router_running {
                    format!(
                        "running (port {})",
                        status.router_port.unwrap_or(DEFAULT_MENTAT_ROUTER_PORT)
                    )
                } else {
                    "off".to_string()
                }
            );
            Ok(())
        }
        MeshCommands::Router { action } => match action {
            MeshRouterCommands::Up {
                port,
                mentat_bin,
                state_dir,
            } => {
                let paths = Paths::resolve_cli_state_dir(state_dir)?;
                let ep = detect_running_standalone_mentat(&paths)
                    .await
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "Mentat mesh is not running; run `kindling system mesh up` first"
                        )
                    })?;
                let cfg = load_mesh_config(&paths)?;
                let router_port = port
                    .or_else(|| cfg.as_ref().map(|c| c.router_port))
                    .unwrap_or(DEFAULT_MENTAT_ROUTER_PORT);
                if router_port == 0 {
                    bail!("router port must be in 1..=65535");
                }
                let mentatd_bin =
                    resolve_mentat_bin(&paths, mentat_bin.as_deref()).ok_or_else(|| {
                        anyhow::anyhow!(
                            "mentatd binary not found; install component `mentat` first"
                        )
                    })?;
                let serve_bin = resolve_mentat_serve_bin(&mentatd_bin).ok_or_else(|| {
                    anyhow::anyhow!(
                        "mentatd-serve binary not found beside {} or on PATH",
                        mentatd_bin.display()
                    )
                })?;

                let router_pid_file = paths.mentat_router_pid_file();
                if read_live_pid(&router_pid_file).is_some() {
                    stop_pid_file(&router_pid_file, Duration::from_secs(5)).await;
                }

                let mentat_dir = paths.mentat_dir();
                let log_path = mentat_dir.join("router.log");
                let (stdout_file, stderr_file) = open_truncated_log(&log_path)
                    .map_err(|e| anyhow::anyhow!("failed to open {}: {e}", log_path.display()))?;

                let mut cmd = std::process::Command::new(&serve_bin);
                osproc::detach(&mut cmd);
                apply_base_env(&mut cmd, &mentat_dir);
                cmd.env("MENTAT_SECRET_FILE", paths.mentat_secret_file());
                cmd.env("MENTAT_DAEMONS", format!("{}:{}", ep.bind, ep.http_port));
                cmd.env("SERVE_PORT", router_port.to_string());
                cmd.env("ALLOWED_SOURCES", "local");
                cmd.stdin(Stdio::null())
                    .stdout(Stdio::from(stdout_file))
                    .stderr(Stdio::from(stderr_file));

                let child = cmd
                    .spawn()
                    .with_context(|| format!("failed to spawn {}", serve_bin.display()))?;
                let pid = child.id();
                write_atomic(&router_pid_file, format!("{pid}\n").as_bytes(), false)?;
                println!("Mentat router running (pid {pid}, port {router_port})");
                Ok(())
            }
            MeshRouterCommands::Down { state_dir } => {
                let paths = Paths::resolve_cli_state_dir(state_dir)?;
                if stop_pid_file(&paths.mentat_router_pid_file(), Duration::from_secs(5)).await {
                    println!("Stopped Mentat router.");
                } else {
                    println!("Mentat router is not running.");
                }
                Ok(())
            }
            MeshRouterCommands::Status { json, state_dir } => {
                let paths = Paths::resolve_cli_state_dir(state_dir)?;
                let pid = read_live_pid(&paths.mentat_router_pid_file());
                let cfg = load_mesh_config(&paths)?;
                let port = cfg
                    .map(|c| c.router_port)
                    .unwrap_or(DEFAULT_MENTAT_ROUTER_PORT);
                if json {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&json!({
                            "running": pid.is_some(),
                            "pid": pid,
                            "port": port,
                        }))?
                    );
                    return Ok(());
                }
                if let Some(pid) = pid {
                    println!("Mentat router: running (pid {pid}, port {port})");
                } else {
                    println!("Mentat router: off");
                }
                Ok(())
            }
        },
    }
}

async fn cmd_loader(action: LoaderCommands) -> Result<()> {
    match action {
        LoaderCommands::Up {
            listen,
            peers,
            discovery,
            mentat_url,
            version,
            loader_bin,
            no_p2p,
            p2p_seed,
            p2p_rate,
            p2p_seed_rate,
            p2p_port_map,
            p2p_port,
            state_dir,
        } => {
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            let ifaces = interfaces();
            let listen_str = match listen {
                Some(l) => l,
                None => match default_lan_bind_ip(&ifaces) {
                    Some(ip) => format!("{ip}:{DEFAULT_LOADER_PORT}"),
                    None if cfg!(debug_assertions) => format!("127.0.0.1:{DEFAULT_LOADER_PORT}"),
                    None => bail!(
                        "no private LAN IPv4 interface detected; pass `--listen <lan-ip:port>`"
                    ),
                },
            };

            let resolved_bin = resolve_loader_bin(&paths, loader_bin.as_deref());
            let version = match version {
                Some(v) => v,
                None => {
                    if resolved_bin.is_some() {
                        DEFAULT_LOADER_VERSION.to_string()
                    } else {
                        resolve_default_component_version(
                            COMPONENT_MODEL_LOADER,
                            DEFAULT_LOADER_VERSION,
                        )
                        .await
                    }
                }
            };
            let local_settings = load_local_config(&paths).ok().flatten().map(|c| c.settings);
            let effective_p2p = if no_p2p {
                Some(false)
            } else {
                local_settings.as_ref().and_then(|s| s.p2p)
            };
            let effective_p2p_seed = if p2p_seed {
                Some(true)
            } else if no_p2p {
                Some(false)
            } else {
                local_settings.as_ref().and_then(|s| s.p2p_seed)
            };
            let clean_p2p_rate = p2p_rate
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            let clean_p2p_seed_rate = p2p_seed_rate
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            let clean_p2p_port_map = p2p_port_map.then_some(true);
            let clean_p2p_port = p2p_port.filter(|&p| p > 0);

            let spec = DesiredModelLoader {
                version: version.clone(),
                listen: listen_str.clone(),
                peers,
                p2p: effective_p2p,
                p2p_seed: effective_p2p_seed,
                p2p_rate: clean_p2p_rate.clone(),
                p2p_seed_rate: clean_p2p_seed_rate.clone(),
                p2p_port_map: clean_p2p_port_map,
                p2p_port: clean_p2p_port,
            };
            let (listen_addr, filtered_peers) =
                validate_loader_network(&spec, &ifaces, cfg!(debug_assertions))
                    .map_err(|e| anyhow::anyhow!("refusing model-loader start: {e}"))?;

            let effective_mentat_url = match discovery.trim() {
                "auto" => match mentat_url {
                    Some(url) if !url.trim().is_empty() => Some(url),
                    _ => detect_running_standalone_mentat(&paths)
                        .await
                        .map(|ep| ep.http_url()),
                },
                "mentat" => match mentat_url {
                    Some(url) if !url.trim().is_empty() => Some(url),
                    _ => Some(
                        detect_running_standalone_mentat(&paths)
                            .await
                            .map(|ep| ep.http_url())
                            .ok_or_else(|| {
                                anyhow::anyhow!(
                                    "--discovery mentat requested, but Mentat mesh is not running (run `kindling system mesh up` or pass `--mentat-url`)"
                                )
                            })?,
                    ),
                },
                "static" => None,
                other => bail!("unsupported --discovery `{other}` (expected auto, mentat, or static)"),
            };

            let loader_dir = paths.loader_dir();
            fs::create_dir_all(&loader_dir)?;
            #[cfg(windows)]
            let launch = kindling::loader::windows::Launch::begin(&paths)?;
            let catalog_path = loader_dir.join("catalog.toml");
            if !catalog_path.exists() {
                let empty = render_catalog_toml(&LoaderCatalog::default())?;
                write_atomic(&catalog_path, empty.as_bytes(), false)?;
            }

            let bin_path = match resolved_bin {
                Some(p) => p,
                None => {
                    let backend = detect_backend_native();
                    components::ensure(
                        &portal_url(),
                        &paths,
                        COMPONENT_MODEL_LOADER,
                        &version,
                        backend,
                    )
                    .await
                    .map_err(|e| anyhow::anyhow!("failed to fetch model-loader component: {e}"))?
                }
            };

            let pid_file = paths.loader_pid_file();
            #[cfg(unix)]
            if read_live_pid(&pid_file).is_some() {
                stop_pid_file(&pid_file, Duration::from_secs(10)).await;
            }
            #[cfg(unix)]
            let _ = fs::remove_file(loader_dir.join("model-loader.sock"));

            let cfg = StandaloneLoaderConfig {
                version,
                listen: listen_addr.to_string(),
                peers: filtered_peers.clone(),
                discovery: if effective_mentat_url.is_some() {
                    "mentat".to_string()
                } else {
                    "static".to_string()
                },
                mentat_url: effective_mentat_url.clone(),
                p2p: effective_p2p,
                p2p_seed: effective_p2p_seed,
                p2p_rate: clean_p2p_rate,
                p2p_seed_rate: clean_p2p_seed_rate,
                p2p_port_map: clean_p2p_port_map,
                p2p_port: clean_p2p_port,
            };
            save_standalone_loader_config(&paths, &cfg)?;

            let log_path = loader_dir.join("log");
            let (stdout_file, stderr_file) = open_truncated_log(&log_path)
                .map_err(|e| anyhow::anyhow!("failed to open {}: {e}", log_path.display()))?;

            let p2p_opts = LoaderP2pOptions::from(&cfg);
            let args = build_loader_serve_args(
                &loader_dir,
                &catalog_path,
                listen_addr,
                &filtered_peers,
                effective_mentat_url.as_deref(),
                &p2p_opts,
            );
            let mut cmd = std::process::Command::new(&bin_path);
            osproc::detach(&mut cmd);
            cmd.args(&args);
            apply_base_env(&mut cmd, &loader_dir);
            #[cfg(windows)]
            launch.configure(&mut cmd);
            cmd.stdin(Stdio::null())
                .stdout(Stdio::from(stdout_file))
                .stderr(Stdio::from(stderr_file));

            let child = cmd
                .spawn()
                .with_context(|| format!("failed to spawn {}", bin_path.display()))?;
            let pid = child.id();
            #[cfg(windows)]
            let ready = {
                launch.detach(child, &pid_file).await?;
                true
            };
            #[cfg(unix)]
            write_atomic(&pid_file, format!("{pid}\n").as_bytes(), false)?;
            #[cfg(unix)]
            let deadline = Instant::now() + Duration::from_secs(5);
            #[cfg(unix)]
            let mut ready = false;
            #[cfg(unix)]
            while Instant::now() < deadline {
                if query_loader_catalog_sync(&loader_dir).is_some() {
                    ready = true;
                    break;
                }
                if read_live_pid(&pid_file).is_none() {
                    bail!(
                        "model-loader exited before becoming ready (see {})",
                        log_path.display()
                    );
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }

            if ready {
                println!(
                    "model-loader running (pid {pid}, listen {listen_addr}, discovery {})",
                    cfg.discovery
                );
            } else {
                println!(
                    "model-loader started (pid {pid}, listen {listen_addr}, discovery {}; socket pending, see {})",
                    cfg.discovery,
                    log_path.display()
                );
            }
            Ok(())
        }
        LoaderCommands::Down { state_dir } => {
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            #[cfg(windows)]
            let stopped = kindling::loader::windows::stop(&paths).await?;
            #[cfg(unix)]
            let stopped = stop_pid_file(&paths.loader_pid_file(), Duration::from_secs(10)).await;
            #[cfg(unix)]
            let _ = fs::remove_file(paths.loader_dir().join("model-loader.sock"));
            if stopped {
                println!("Stopped model-loader.");
            } else {
                println!("model-loader is not running.");
            }
            Ok(())
        }
        LoaderCommands::Status { json, state_dir } => {
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            let status = query_standalone_loader_status(&paths)?;
            if json {
                println!("{}", serde_json::to_string_pretty(&status)?);
                return Ok(());
            }
            println!("State:           {}", status.state);
            if let Some(pid) = status.pid {
                println!("PID:             {pid}");
            }
            if let Some(ref listen) = status.listen {
                println!("Listen:          {listen}");
            }
            println!("Discovery:       {}", status.discovery);
            if let Some(ref url) = status.mentat_url {
                println!("Mentat URL:      {url}");
            }
            println!("Catalog models:  {}", status.catalog_models);
            println!("Active requests: {}", status.active_requests);
            Ok(())
        }
        LoaderCommands::Peers { json, state_dir } => {
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            let report = query_loader_peers(&paths).await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&report)?);
                return Ok(());
            }
            println!("Discovery: {}", report.discovery);
            if let Some(ref url) = report.mentat_url {
                println!("Mentat:    {url}");
            }
            if report.peers.is_empty() {
                println!("No LAN peers discovered.");
                return Ok(());
            }
            println!("{:<22} {:<8} {:<6} HOLDINGS", "PEER", "SOURCE", "ALIVE");
            for p in &report.peers {
                let holdings = if p.holdings.is_empty() {
                    "-".to_string()
                } else {
                    p.holdings.join(",")
                };
                println!(
                    "{:<22} {:<8} {:<6} {}",
                    p.addr,
                    p.source,
                    if p.alive { "yes" } else { "no" },
                    holdings
                );
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[tokio::test]
    async fn external_tesserax_gates_cluster_flags_on_the_selected_binary() {
        let root = std::env::temp_dir().join(format!("kindling-version-{}", std::process::id()));
        fs::create_dir_all(&root).unwrap();
        let paths = Paths::with_root(root.clone(), kindling::paths::InstallMode::User);
        let bin = root.join("tesserax");
        for (version, status, mentat) in [
            ("0.6.11", 0, false),
            ("0.7.2", 0, true),
            ("0.7.2", 1, false),
        ] {
            fs::write(
                &bin,
                format!(
                    "#!/bin/sh\n[ \"$1\" = --version ] || exit 2\necho 'tesserax {version} commit=abc'\nexit {status}\n"
                ),
            )
            .unwrap();
            kindling::paths::set_mode(&bin, 0o700).unwrap();
            let detected = runtime_tesserax_version(&paths, &bin).await;
            assert_eq!(kindling::guard::tesserax_supports_mentat(&detected), mentat);
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn run_dispatch_preserves_daemon_compat_vs_model_arg() {
        // Non-TTY zero-arg `kindling run` => daemon mode (systemd/launchd/tests).
        assert!(should_run_as_daemon(None, None, false, None, None));

        // Systemd INVOCATION_ID or launchd XPC_SERVICE_NAME => daemon mode even on TTY.
        assert!(should_run_as_daemon(None, None, true, Some("abc123"), None));
        assert!(should_run_as_daemon(
            None,
            None,
            true,
            None,
            Some("dev.kindlingai.kindling")
        ));

        // Explicit --state-dir with no model => daemon mode.
        assert!(should_run_as_daemon(
            None,
            Some(Path::new("/tmp/state")),
            true,
            None,
            None
        ));

        // Interactive TTY with zero args and no service env => print usage (not daemon).
        assert!(!should_run_as_daemon(None, None, true, None, None));

        // Positional <model> always runs the model, even non-TTY or with --state-dir.
        assert!(!should_run_as_daemon(
            Some("demo-model"),
            Some(Path::new("/tmp/state")),
            false,
            Some("abc123"),
            None
        ));
    }

    #[test]
    fn cli_parses_run_serve_ps_stop_doctor_hw_recipes_models_and_daemon() {
        let cli = Cli::try_parse_from(["kindling", "run"]).unwrap();
        assert!(matches!(cli.command, Commands::Run { model: None, .. }));

        let cli = Cli::try_parse_from([
            "kindling",
            "run",
            "demo-recipe",
            "hello",
            "--max-model-len",
            "4096",
        ])
        .unwrap();
        match cli.command {
            Commands::Run {
                model,
                prompt,
                max_model_len,
                ..
            } => {
                assert_eq!(model.as_deref(), Some("demo-recipe"));
                assert_eq!(prompt.as_deref(), Some("hello"));
                assert_eq!(max_model_len, Some(4096));
            }
            _ => panic!("expected Run"),
        }

        let cli = Cli::try_parse_from([
            "kindling",
            "serve",
            "./recipe.toml",
            "-d",
            "--port",
            "9000",
            "--knobs",
            "max_model_len=8192,slots=4",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Commands::Serve {
                detach: true,
                port: 9000,
                ..
            }
        ));

        let cli = Cli::try_parse_from(["kindling", "hw", "--json"]).unwrap();
        assert!(matches!(cli.command, Commands::Doctor { json: true, .. }));

        let cli = Cli::try_parse_from([
            "kindling",
            "recipes",
            "fetch",
            "demo-id",
            "--out",
            "/tmp/out",
            "--history",
            "--ref",
            "main",
            "--repo",
            "kindlingai/recipes",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Commands::Recipes {
                action: RecipeCommands::Fetch { history: true, .. }
            }
        ));

        let cli = Cli::try_parse_from(["kindling", "models", "hf-token", "status"]).unwrap();
        assert!(matches!(
            cli.command,
            Commands::Models {
                action: ModelCommands::HfToken {
                    action: HfTokenCommands::Status { .. }
                }
            }
        ));

        let cli = Cli::try_parse_from(["kindling", "status", "--json"]).unwrap();
        assert!(matches!(cli.command, Commands::Status { json: true, .. }));

        let cli = Cli::try_parse_from(["kindling", "ps", "--json"]).unwrap();
        assert!(matches!(cli.command, Commands::Status { json: true, .. }));

        let cli = Cli::try_parse_from([
            "kindling",
            "system",
            "daemon",
            "run",
            "--state-dir",
            "/tmp/s",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Commands::System {
                action: SystemCommands::Daemon {
                    action: DaemonCommands::Run { .. }
                }
            }
        ));

        // Hidden top-level compatibility alias for existing systemd/launchd/Windows services.
        let cli =
            Cli::try_parse_from(["kindling", "daemon", "run", "--state-dir", "/tmp/s"]).unwrap();
        assert!(matches!(
            cli.command,
            Commands::Daemon {
                action: DaemonCommands::Run { .. }
            }
        ));

        for command in [
            "login", "logout", "whoami", "auth", "system", "mesh", "mentat", "loader",
        ] {
            assert!(
                Cli::try_parse_from(["kindling", command]).is_err(),
                "expected top-level `{command}` to be rejected"
            );
        }

        // Hidden compatibility commands must not appear in top-level --help.
        let help = <Cli as clap::CommandFactory>::command()
            .render_help()
            .to_string();
        for hidden in [
            "\n  daemon",
            "\n  components",
            "\n  link",
            "\n  unlink",
            "\n  mesh",
            "\n  loader",
            "\n  ps ",
        ] {
            assert!(
                !help.contains(hidden),
                "unexpected hidden/removed command `{hidden}` in top-level help:\n{help}"
            );
        }
        assert!(
            help.contains("\n  system"),
            "expected `system` in help:\n{help}"
        );
        assert!(
            help.contains("[alias: ps]"),
            "expected `ps` alias on `status` in help:\n{help}"
        );

        let cli = Cli::try_parse_from([
            "kindling",
            "auth",
            "login",
            "--device",
            "--portal",
            "https://app.kindlingai.dev",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Commands::Auth {
                action: AuthCommands::Login {
                    device: true,
                    token: None,
                    ..
                }
            }
        ));

        let cli = Cli::try_parse_from(["kindling", "auth", "whoami", "--json"]).unwrap();
        assert!(matches!(
            cli.command,
            Commands::Auth {
                action: AuthCommands::Whoami { json: true, .. }
            }
        ));

        let cli = Cli::try_parse_from(["kindling", "auth", "logout", "--all"]).unwrap();
        assert!(matches!(
            cli.command,
            Commands::Auth {
                action: AuthCommands::Logout { all: true, .. }
            }
        ));

        let cli = Cli::try_parse_from([
            "kindling",
            "auth",
            "link",
            "--adopt",
            "--name",
            "my-box",
            "--state-dir",
            "/tmp/s",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Commands::Auth {
                action: AuthCommands::Link(LinkArgs {
                    adopt: true,
                    replace: false,
                    ..
                })
            }
        ));

        // --adopt and --replace must conflict.
        assert!(Cli::try_parse_from(["kindling", "auth", "link", "--adopt", "--replace"]).is_err());

        let cli =
            Cli::try_parse_from(["kindling", "auth", "unlink", "--state-dir", "/tmp/s"]).unwrap();
        assert!(matches!(
            cli.command,
            Commands::Auth {
                action: AuthCommands::Unlink { .. }
            }
        ));

        // Hidden top-level compatibility aliases for installers/Portal UI.
        let cli = Cli::try_parse_from(["kindling", "link", "--adopt"]).unwrap();
        assert!(matches!(
            cli.command,
            Commands::Link(LinkArgs { adopt: true, .. })
        ));
        let cli = Cli::try_parse_from(["kindling", "unlink"]).unwrap();
        assert!(matches!(cli.command, Commands::Unlink { .. }));
        let cli = Cli::try_parse_from(["kindling", "components", "status"]).unwrap();
        assert!(matches!(
            cli.command,
            Commands::Components {
                action: ComponentCommands::Status { .. }
            }
        ));

        let cli =
            Cli::try_parse_from(["kindling", "system", "mesh", "init", "--bind", "127.0.0.1"])
                .unwrap();
        assert!(matches!(
            cli.command,
            Commands::System {
                action: SystemCommands::Mesh {
                    action: MeshCommands::Init { .. }
                }
            }
        ));

        let cli =
            Cli::try_parse_from(["kindling", "system", "mentat", "status", "--json"]).unwrap();
        assert!(matches!(
            cli.command,
            Commands::System {
                action: SystemCommands::Mesh {
                    action: MeshCommands::Status { json: true, .. }
                }
            }
        ));

        let cli = Cli::try_parse_from(["kindling", "system", "mesh", "router", "up"]).unwrap();
        assert!(matches!(
            cli.command,
            Commands::System {
                action: SystemCommands::Mesh {
                    action: MeshCommands::Router {
                        action: MeshRouterCommands::Up { .. }
                    }
                }
            }
        ));

        let cli = Cli::try_parse_from(["kindling", "system", "loader", "peers", "--json"]).unwrap();
        assert!(matches!(
            cli.command,
            Commands::System {
                action: SystemCommands::Loader {
                    action: LoaderCommands::Peers { json: true, .. }
                }
            }
        ));

        let cli =
            Cli::try_parse_from(["kindling", "system", "components", "status", "--json"]).unwrap();
        assert!(matches!(
            cli.command,
            Commands::System {
                action: SystemCommands::Components {
                    action: ComponentCommands::Status { json: true, .. }
                }
            }
        ));

        let cli = Cli::try_parse_from([
            "kindling",
            "bench",
            "./recipe.toml",
            "--lanes",
            "1,2",
            "--json",
            "--out",
            "/tmp/out.json",
        ])
        .unwrap();
        assert!(matches!(cli.command, Commands::Bench(_)));

        let cli = Cli::try_parse_from([
            "kindling",
            "recipes",
            "bench",
            "--url",
            "http://127.0.0.1:8080/v1",
            "--model",
            "demo",
            "--probe-only",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Commands::Recipes {
                action: RecipeCommands::Bench(_)
            }
        ));

        let cli = Cli::try_parse_from([
            "kindling",
            "system",
            "loader",
            "up",
            "--no-p2p",
            "--p2p-seed",
            "--p2p-rate",
            "50M",
            "--p2p-seed-rate",
            "10M",
            "--p2p-port-map",
            "--p2p-port",
            "6881",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Commands::System {
                action: SystemCommands::Loader {
                    action: LoaderCommands::Up {
                        no_p2p: true,
                        p2p_seed: true,
                        p2p_port_map: true,
                        p2p_port: Some(6881),
                        ..
                    }
                }
            }
        ));

        let cli = Cli::try_parse_from([
            "kindling",
            "models",
            "pull",
            "demo",
            "--no-p2p",
            "--p2p-seed",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Commands::Models {
                action: ModelCommands::Pull {
                    no_p2p: true,
                    p2p_seed: true,
                    ..
                }
            }
        ));

        let cli = Cli::try_parse_from(["kindling", "run", "demo", "--no-p2p"]).unwrap();
        assert!(matches!(
            cli.command,
            Commands::Run {
                no_p2p: true,
                p2p_seed: false,
                ..
            }
        ));

        let cli = Cli::try_parse_from(["kindling", "serve", "demo", "--p2p-seed"]).unwrap();
        assert!(matches!(
            cli.command,
            Commands::Serve {
                no_p2p: false,
                p2p_seed: true,
                ..
            }
        ));
    }
}
