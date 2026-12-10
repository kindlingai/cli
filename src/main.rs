use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use kindling::components::{
    self, ALLOWED_COMPONENTS, COMPONENT_TESSERAX, build_http_client, components_status,
    ensure_with_config, export_components_from_cache, export_components_from_portal,
    import_components, prune_components, resolve_channel_version, verify_components,
};
use kindling::donate::DonateManager;
use kindling::guard::{SysinfoMemoryReader, run_watchdog};
use kindling::install_origin::detect_install_origin;
use kindling::link::ActiveLink;
use kindling::loader::LoaderManager;
use kindling::logs;
use kindling::machine::{detect_backend_native, probe_machine};
use kindling::metrics::{MetricsStore, run_metrics_flusher};
use kindling::paths::{Paths, system_user_name, write_atomic};
use kindling::proto::{LocalStatus, UpdateSpec};
use kindling::proxy::{IdleTracker, ProxyContext, run_proxy};
use kindling::recipe::validate_recipe;
use kindling::supervisor::Supervisor;
use kindling::sync::run_control_loop;
use kindling::uninstall::{self, HostEnv, OsCommandRunner};
use kindling::update::{
    CliUpdateOutcome, RELEASE_PUBKEY, current_platform, run_cli_update, run_update_watcher,
};
use kindling::{DAEMON_VERSION, portal_url, resolve_tesserax_bin_with_override, tesserax_version};
use reqwest::Client;
use std::fs;
use std::io::{self, BufRead};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{RwLock, watch};

#[derive(Parser)]
#[command(name = "kindling", version = DAEMON_VERSION, about = "Kindling host daemon")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Run the Kindling daemon service.
    Run {
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
        /// Explicit path to the tesserax binary.
        #[arg(long)]
        tesserax: Option<PathBuf>,
    },
    /// Wait for this machine to be linked via the portal device code flow.
    Login {
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Show the running daemon's local status.
    Status {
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
    /// Remove local machine credentials and desired state.
    Logout {
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Store a Hugging Face token on this machine (read from stdin).
    HfToken {
        /// Override the state directory path.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Validate a recipe TOML file against the daemon allowlist.
    CheckRecipe {
        /// Path to the recipe TOML file.
        file: PathBuf,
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
    /// Manage signed runtime components (tesserax, model-loader, mentat, exlr8enc).
    Components {
        #[command(subcommand)]
        action: ComponentCommands,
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

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Run {
            state_dir,
            tesserax,
        } => cmd_run(state_dir, tesserax).await,
        Commands::Login { state_dir } => cmd_login(state_dir).await,
        Commands::Status { state_dir } => cmd_status(state_dir).await,
        Commands::Logs {
            target,
            lines,
            follow,
            state_dir,
        } => cmd_logs(target, lines, follow, state_dir).await,
        Commands::Logout { state_dir } => cmd_logout(state_dir),
        Commands::HfToken { state_dir } => cmd_hf_token(state_dir),
        Commands::CheckRecipe { file } => cmd_check_recipe(file),
        Commands::Uninstall {
            purge,
            system,
            user,
            state_dir,
        } => cmd_uninstall(purge, system, user, state_dir),
        Commands::Components { action } => cmd_components(action).await,
        Commands::Update {
            check,
            channel,
            state_dir,
        } => cmd_update(check, channel, state_dir).await,
        Commands::Version { state_dir } => {
            let origin = Paths::resolve_cli_state_dir(state_dir)
                .map(|p| detect_install_origin(&p).as_str())
                .unwrap_or("unknown");
            println!(
                "kindling {DAEMON_VERSION} (tesserax {}, origin: {origin})",
                tesserax_version()
            );
            Ok(())
        }
    }
}

async fn cmd_run(state_dir: Option<PathBuf>, tesserax: Option<PathBuf>) -> Result<()> {
    let paths = Paths::resolve(state_dir)?;
    paths.ensure_layout()?;

    let tesserax_bin = resolve_tesserax_bin_with_override(&paths, tesserax.as_deref())
        .unwrap_or_else(|| paths.tesserax_bin());
    let tesserax_ver = tesserax_version().to_string();
    let probe = probe_machine(&tesserax_bin, &paths).await?;

    if !probe.supported {
        eprintln!(
            "kindling: unsupported_hardware (backend={}); inventory will still sync, no models will run",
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

    let loader = LoaderManager::new(
        paths.clone(),
        portal_base.clone(),
        probe.inventory.backend.clone(),
    );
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
    let metrics_task = tokio::spawn(run_metrics_flusher(
        Arc::clone(&metrics),
        shutdown_rx.clone(),
    ));
    let donate_task = tokio::spawn(Arc::clone(&donate).run_loop(shutdown_rx.clone()));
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
        Arc::clone(&supervisor),
        idle,
        update_rx,
        shutdown_tx.clone(),
        shutdown_rx.clone(),
    ));
    let control_task = tokio::spawn(run_control_loop(
        portal_client,
        portal_base,
        paths,
        probe,
        tesserax_ver,
        Arc::clone(&supervisor),
        metrics,
        active_link,
        update_tx,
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
            eprintln!("kindling: exiting cleanly for restart");
        }
    }

    let _ = control_task.await;
    let _ = watchdog_task.await;
    let _ = donate_task.await;
    let _ = update_task.await;
    let _ = metrics_task.await;
    let _ = proxy_task.await;
    supervisor.stop_all().await;

    Ok(())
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

async fn fetch_local_status(paths: &Paths) -> Result<LocalStatus> {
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

async fn cmd_status(state_dir: Option<PathBuf>) -> Result<()> {
    let paths = Paths::resolve_cli_state_dir(state_dir)?;
    let status = fetch_local_status(&paths).await?;

    println!(
        "kindling {} (tesserax {})",
        status.daemon_version, status.tesserax_version
    );
    println!("linked: {}", if status.linked { "yes" } else { "no" });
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
        println!("instances:");
        for inst in &status.instances {
            println!("  {} {:?}", inst.instance_id, inst.state);
        }
    }
    Ok(())
}

async fn cmd_login(state_dir: Option<PathBuf>) -> Result<()> {
    let paths = Paths::resolve_cli_state_dir(state_dir)?;
    let mut printed_code: Option<String> = None;

    loop {
        let status = fetch_local_status(&paths).await?;
        if status.linked {
            println!("Machine is linked.");
            return Ok(());
        }
        if let Some(link) = status.link
            && printed_code.as_deref() != Some(link.user_code.as_str())
        {
            println!(
                "Open {} to link this machine.",
                link.verification_uri_complete
            );
            println!("Code: {}", link.user_code);
            printed_code = Some(link.user_code);
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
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
            let live_status = fetch_local_status(&paths).await.ok();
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

fn cmd_logout(state_dir: Option<PathBuf>) -> Result<()> {
    let paths = Paths::resolve(state_dir)?;
    for path in [
        paths.token_file(),
        paths.desired_file(),
        paths.halted_file(),
    ] {
        if let Err(err) = fs::remove_file(&path)
            && err.kind() != io::ErrorKind::NotFound
        {
            if err.kind() == io::ErrorKind::PermissionDenied {
                bail!(
                    "permission denied removing {}. For a system install, run: sudo -u {} kindling logout",
                    path.display(),
                    system_user_name()
                );
            }
            return Err(err).with_context(|| format!("failed to remove {}", path.display()));
        }
    }
    println!(
        "Removed local credentials and desired state. Restart the kindling service to complete logout."
    );
    Ok(())
}

fn cmd_hf_token(state_dir: Option<PathBuf>) -> Result<()> {
    let paths = Paths::resolve(state_dir)?;
    let stdin = io::stdin();
    let mut line = String::new();
    stdin
        .lock()
        .read_line(&mut line)
        .context("failed to read Hugging Face token from stdin")?;
    let trimmed = line.trim();
    if trimmed.is_empty() {
        bail!("empty token provided on stdin");
    }

    let token_path = paths.hf_token_file();
    if let Err(err) = write_atomic(&token_path, format!("{trimmed}\n").as_bytes(), true) {
        if is_permission_denied(&err) {
            bail!(
                "permission denied writing {}. For a system install, run: sudo -u {} kindling hf-token",
                token_path.display(),
                system_user_name()
            );
        }
        return Err(err);
    }

    println!(
        "Stored Hugging Face token at {} (mode 0600).",
        token_path.display()
    );
    Ok(())
}

fn cmd_check_recipe(file: PathBuf) -> Result<()> {
    let text = fs::read_to_string(&file)
        .with_context(|| format!("failed to read recipe file {}", file.display()))?;
    match validate_recipe(&text) {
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

    if report.service_file_removed {
        println!("Removed service file {}.", plan.service_file.display());
    } else {
        println!(
            "Service file {} was not present.",
            plan.service_file.display()
        );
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

fn is_permission_denied(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        cause
            .downcast_ref::<io::Error>()
            .is_some_and(|io_err| io_err.kind() == io::ErrorKind::PermissionDenied)
    })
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
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= GIB {
        format!("{:.2} GiB", b / GIB)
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
        Some("latest") => {
            resolve_channel_version(client, portal_base, name, default_channel, RELEASE_PUBKEY)
                .await
                .map_err(|e| anyhow::anyhow!("{e}"))
        }
        Some("stable") | Some("canary") => resolve_channel_version(
            client,
            portal_base,
            name,
            requested_version.unwrap(),
            RELEASE_PUBKEY,
        )
        .await
        .map_err(|e| anyhow::anyhow!("{e}")),
        Some(ver) => Ok(ver.to_string()),
        None if name == COMPONENT_TESSERAX => Ok(tesserax_version().to_string()),
        None => resolve_channel_version(client, portal_base, name, default_channel, RELEASE_PUBKEY)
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
                    RELEASE_PUBKEY,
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
            let results = verify_components(&paths, RELEASE_PUBKEY);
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
                    RELEASE_PUBKEY,
                )
                .await
                .map_err(|e| anyhow::anyhow!("{e}"))?;
                println!("Exported {count} component(s) to {}.", out.display());
            } else {
                let count = export_components_from_cache(&paths, &targets, &out, RELEASE_PUBKEY)
                    .map_err(|e| anyhow::anyhow!("{e}"))?;
                println!("Exported {count} component(s) to {}.", out.display());
            }
            Ok(())
        }
        ComponentCommands::Import { archive, state_dir } => {
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            let imported = import_components(&archive, &paths, RELEASE_PUBKEY)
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
        RELEASE_PUBKEY,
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

    Ok(())
}
