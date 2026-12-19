use super::*;

pub(super) async fn wait_for_shutdown_signal() {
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

pub(super) async fn fetch_tcp_local_status(paths: &Paths) -> Result<LocalStatus> {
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

pub(super) async fn cmd_status(json_out: bool, state_dir: Option<PathBuf>) -> Result<()> {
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

pub(super) async fn cmd_logout(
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

pub(super) async fn cmd_whoami(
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

pub(super) async fn cmd_link(args: LinkArgs) -> Result<()> {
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

    // An admin must not execute the daemon's writable runtime cache.
    let inventory = if cfg!(windows) && paths.install_mode() == kindling::paths::InstallMode::System
    {
        client_get_status(&paths.control_sock_file())
            .await
            .context("start the Kindling system task before linking")?
            .machine
    } else {
        match resolve_bin_with(&paths, tesserax.as_deref()) {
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
        let linked = link_with_token(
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
            if archive_adopted_config(&paths)? {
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

pub(super) async fn cmd_unlink(state_dir: Option<PathBuf>) -> Result<()> {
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

pub(super) async fn cmd_logs(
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

pub(super) fn cmd_check_recipe(file: PathBuf) -> Result<()> {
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
