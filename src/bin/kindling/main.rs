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
    build_http_client, channel_version_fallback, component_channel_fallback, components_status,
    ensure_with_config, export_components_from_cache, export_components_from_portal,
    import_components, prune_components, read_component_current_version, resolve_channel_version,
    verify_components,
};
use kindling::control::{
    AddInstanceRequest, ControlContext, ControlHfTokenError, ControlStatusResponse,
    PORTAL_MANAGED_MESSAGE, client_add_instance, client_clear_hf_token, client_delete_instance,
    client_get_status, client_reload, client_set_hf_token, client_shutdown, client_stop_all,
    get_token_status, is_socket_reachable, run_control_server,
};
use kindling::doctor::{DoctorTip, collect_doctor_report, format_doctor_report};
use kindling::donate::DonateManager;
use kindling::guard::{
    MIN_TESSERAX_LIVE_VERSION, SysinfoMemoryReader, admission_room, append_knob_flags, probe_size,
    run_watchdog, tesserax_supports_live,
};
use kindling::hw_runner::{HwRunnerArgs, run_campfire_hw};
use kindling::install_origin::detect_install_origin;
use kindling::link::{
    ActiveLink, AdoptLocalInstance, archive_adopted_config, clear_local_config_instances,
    link_with_token, run_device_link_flow, unlink_machine,
};
#[cfg(unix)]
use kindling::loader::query_loader_catalog_sync;
use kindling::loader::{
    DEFAULT_LOADER_MIN_FREE, DEFAULT_LOADER_PORT, DEFAULT_LOADER_VERSION, LoaderCatalog,
    LoaderManager, LoaderP2pOptions, StandaloneLoaderConfig, build_loader_serve_args,
    ensure_empty_selection, loader_supports_min_free, query_loader_peers,
    query_standalone_loader_status, render_catalog_toml, resolve_loader_bin,
    save_standalone_loader_config, validate_loader_network,
};
use kindling::local_state::{
    LocalInstance, generate_instance_id, is_linked, load_local_config, local_config_or_default,
    recipe_workload, save_local_config, validate_standalone_bind,
};
use kindling::logs;
use kindling::machine::{
    MachineProbe, P2pEnv, V2Chosen, V2Pick, apply_base_env, apply_tesserax_env,
    detect_backend_native, fallback_native_probe, probe_machine, resolve_v2, v2_recipe_toml,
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
    hf_token_status, list_cached_models, pull_model, read_stdin_token, remove_cached_model,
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
    ListFilters, ResolvedRecipe, V2Target, check_recipe_path, fetch_entry_recipe_toml, fetch_index,
    fetch_index_v2, fetch_recipe_folder, filter_recipes, find_recipe, is_bare_id, list_v2,
    resolve_recipe_target, run_recipe_size, v2_target,
};
use kindling::supervisor::{Supervisor, open_truncated_log, terminate_child};
use kindling::sync::run_control_with;
use kindling::uninstall::{self, HostEnv, OsCommandRunner};
use kindling::update::{
    CliUpdateOutcome, release_keyring, resolve_channel, run_cli_update, run_update_watcher,
    semver_gt,
};
use kindling::{
    DAEMON_VERSION, portal_url, resolve_bin_with, resolve_installed_tesserax_version,
    tesserax_version,
};
use kindling_components::update::current_platform;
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
mod commands;
use commands::*;
mod subcommands;
use subcommands::*;
mod daemon_commands;
use daemon_commands::*;
mod serve_commands;
use serve_commands::*;
mod catalog_commands;
use catalog_commands::*;
mod host_commands;
use host_commands::*;
mod component_commands;
use component_commands::*;
mod network_commands;
use network_commands::*;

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
    /// Use the legacy device-code link instead of CLI-token linking.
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

#[derive(Args)]
struct CampfireHwCliArgs {
    /// Probe hardware, executor and pause gate offline (no auth).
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

/// Whether zero-arg `kindling run` runs the daemon (old service units).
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
            variant,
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
                    (profile, variant),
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
            model,
            state_dir,
            tesserax,
        } => cmd_doctor(json, model, state_dir, tesserax).await,
        Commands::System { action } => match action {
            SystemCommands::Lend { action } => match action {
                LendCommands::On { state_dir } => {
                    let paths = Paths::resolve_cli_state_dir(state_dir)?;
                    kindling::lend::set_lend_enabled(&paths, true)?;
                    eprintln!(
                        "People you invite will run their own code in a GPU container on this machine. A container is not a security boundary."
                    );
                    Ok(())
                }
                LendCommands::Off { state_dir } => {
                    let paths = Paths::resolve_cli_state_dir(state_dir)?;
                    kindling::lend::set_lend_enabled(&paths, false)
                }
                LendCommands::Status { json, state_dir } => {
                    let paths = Paths::resolve_cli_state_dir(state_dir)?;
                    let enabled = kindling::lend::lend_enabled(&paths);
                    if json {
                        println!("{}", serde_json::json!({"enabled": enabled}));
                    } else {
                        println!("{}", if enabled { "enabled" } else { "disabled" });
                    }
                    Ok(())
                }
            },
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

    let resolved_tesserax = resolve_bin_with(&paths, tesserax.as_deref());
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
            "kindling: unsupported_hardware (backend={}); daemon will stay up but will not run models",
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
    let control_task = tokio::spawn(run_control_with(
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
    let mut cfg = local_config_or_default(&paths)?;
    if all {
        let count = cfg.clear_instances();
        save_local_config(&paths, &cfg)?;
        println!("Removed {count} instance(s) from local.toml.");
    } else if let Some(t) = target {
        let removed = cfg.remove_matching(&t)?;
        if removed.is_empty() {
            bail!("`{t}` does not match any local instance");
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

#[cfg(test)]
mod main_test;
