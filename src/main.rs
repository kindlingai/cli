use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use kindling::donate::DonateManager;
use kindling::guard::{SysinfoMemoryReader, run_watchdog};
use kindling::link::ActiveLink;
use kindling::loader::LoaderManager;
use kindling::logs;
use kindling::machine::probe_machine;
use kindling::metrics::{MetricsStore, run_metrics_flusher};
use kindling::paths::{Paths, system_user_name, write_atomic};
use kindling::proto::{LocalStatus, UpdateSpec};
use kindling::proxy::{IdleTracker, ProxyContext, run_proxy};
use kindling::recipe::validate_recipe;
use kindling::supervisor::Supervisor;
use kindling::sync::run_control_loop;
use kindling::uninstall::{self, HostEnv, OsCommandRunner};
use kindling::update::run_update_watcher;
use kindling::{DAEMON_VERSION, portal_url, tesserax_binary, tesserax_version};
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
    /// Print daemon and bundled tesserax versions.
    Version,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Run { state_dir } => cmd_run(state_dir).await,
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
        Commands::Version => {
            println!(
                "kindling {DAEMON_VERSION} (tesserax {})",
                tesserax_version()
            );
            Ok(())
        }
    }
}

async fn cmd_run(state_dir: Option<PathBuf>) -> Result<()> {
    let paths = Paths::resolve(state_dir)?;
    paths.ensure_layout()?;

    let tesserax_bin = tesserax_binary(&paths);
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
