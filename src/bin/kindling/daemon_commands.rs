use super::*;

pub(super) async fn cmd_campfire(action: CampfireCommands) -> Result<()> {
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

pub(super) async fn ensure_tesserax_bin(paths: &Paths, explicit: Option<&Path>) -> Result<PathBuf> {
    if let Some(found) = resolve_bin_with(paths, explicit) {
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
    let version = component_channel_fallback(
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

pub(super) async fn cmd_daemon(action: DaemonCommands) -> Result<()> {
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

/// Written by `daemon stop`, telling the supervisor to exit.
#[cfg(windows)]
const SUPERVISOR_STOP_FILE: &str = "supervisor.stop";

/// Daemon restart loop, as Task Scheduler ignores clean exits.
#[cfg(windows)]
fn cmd_daemon_supervise(state_dir: Option<PathBuf>) -> Result<()> {
    let paths = Paths::resolve(state_dir)?;
    paths.ensure_layout()?;
    // A crashed supervisor must not leave tesserax.exe holding VRAM.
    osproc::kill_children_on_exit();

    let stop_file = paths.root().join(SUPERVISOR_STOP_FILE);
    let _ = fs::remove_file(&stop_file);
    let mut delay = Duration::from_secs(2);
    // shortcut: old supervisor exe pins one `versions/<v>`. Re-exec if needed
    loop {
        // Looping here because self-update exits 0 on purpose.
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

pub(super) async fn runtime_tesserax_version(paths: &Paths, bin: &Path) -> String {
    if bin.parent().and_then(Path::parent)
        == Some(paths.component_dir(COMPONENT_TESSERAX).as_path())
    {
        return resolve_installed_tesserax_version(paths, Some(bin));
    }

    // External and legacy binaries may predate download pin flags.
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
        && let version = version.strip_prefix('v').unwrap_or(version)
        && semver::Version::parse(version).is_ok()
    {
        return version.to_owned();
    }
    "unknown".to_owned()
}

/// Rejects live recipes before download if the engine lacks them.
pub(super) async fn require_live_engine(
    paths: &Paths,
    tesserax: Option<&Path>,
    recipe_toml: &str,
    profile: Option<&str>,
) -> Result<()> {
    if recipe_workload(recipe_toml, profile)? != LIVE_WORKLOAD {
        return Ok(());
    }
    let version = match resolve_bin_with(paths, tesserax) {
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
    // Admin must not trust a service-writable PID file to kill.
    if cfg!(windows) && paths.install_mode() == kindling::paths::InstallMode::System && !reachable {
        bail!("cannot stop the system daemon without its control pipe");
    }

    // Mark this exit as stop, not a self-update restart.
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
        // Negative `as i32` pids would make `kill` signal process groups.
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

    // A leftover marker would end the supervisor at next restart.
    #[cfg(windows)]
    let _ = fs::remove_file(&stop_marker);
    println!("Kindling daemon is not running.");
    Ok(())
}
