use super::*;

pub(super) async fn cmd_mesh(action: MeshCommands) -> Result<()> {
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

pub(super) async fn cmd_loader(action: LoaderCommands) -> Result<()> {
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
                local_settings.as_ref().and_then(|s| s.p2p.p2p)
            };
            let effective_p2p_seed = if p2p_seed {
                Some(true)
            } else if no_p2p {
                Some(false)
            } else {
                local_settings.as_ref().and_then(|s| s.p2p.p2p_seed)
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
            let launch = crate::loader::windows::Launch::begin(&paths)?;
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
            let selection_path = ensure_empty_selection(&loader_dir)?;
            let min_free =
                loader_supports_min_free(&cfg.version).then_some(DEFAULT_LOADER_MIN_FREE);
            let args = build_loader_serve_args(
                &loader_dir,
                &catalog_path,
                &selection_path,
                listen_addr,
                &filtered_peers,
                effective_mentat_url.as_deref(),
                min_free,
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
            let stopped = crate::loader::windows::stop(&paths).await?;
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
                println!("Discovered 0 LAN peers.");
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
