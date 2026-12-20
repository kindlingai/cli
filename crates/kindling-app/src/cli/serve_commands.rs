use super::*;

#[allow(clippy::too_many_arguments)]
pub(super) async fn cmd_run_model(
    model: String,
    prompt: Option<String>,
    host: String,
    port: u16,
    (profile, variant): (Option<String>, Option<String>),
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
    let p2p = crate::machine::p2p_env_from_paths(&paths, no_p2p, p2p_seed);
    let tesserax_bin = ensure_tesserax_bin(&paths, tesserax.as_deref()).await?;
    crate::machine::use_engine(&tesserax_bin, &paths).await;
    let variant = variant.filter(|v| !v.trim().is_empty());

    let bind_port = if port == 0 {
        pick_ephemeral_port(&host)?
    } else {
        port
    };
    let mut cmd = TokioCommand::new(&tesserax_bin);
    let (model_name, tmp_dir) = if is_v2_target(&model) {
        if profile.is_some() {
            bail!("`{model}` is a v2 recipe: choose weights with --variant, not --profile");
        }
        let version = runtime_tesserax_version(&paths, &tesserax_bin).await;
        let target = v2_target(
            &paths,
            &model,
            repo.as_deref(),
            git_ref.as_deref(),
            &version,
        )
        .await?;
        let pick = resolve_v2(
            &tesserax_bin,
            &paths,
            &target.recipe,
            variant.as_deref(),
            knobs.slots,
            None,
        )
        .await?;
        let chosen = pick.choice(&model)?;
        announce_v2(&model, &pick, chosen);
        // The engine re-resolves the recipe, so pass only the pick.
        cmd.arg("--recipe")
            .arg(&target.recipe)
            .arg("--variant")
            .arg(&chosen.variant);
        let name = knobs.served_model_name.clone();
        (name.unwrap_or(target.served_name), None)
    } else {
        if variant.is_some() {
            bail!("--variant applies to v2 recipes only, and `{model}` is not one");
        }
        let resolved = resolve_recipe_target(&model, knobs.served_model_name.as_deref())?;
        check_p2p_required(&resolved.recipe_toml, p2p.p2p, &model)?;
        require_live_engine(
            &paths,
            tesserax.as_deref(),
            &resolved.recipe_toml,
            profile.as_deref(),
        )
        .await?;
        let tmp_dir = temp_recipe_dir(&resolved.recipe_toml)?;
        cmd.arg("--recipe").arg(&tmp_dir);
        if let Some(ref p) = profile {
            cmd.arg("--profile").arg(p);
        }
        (resolved.model_name, Some(tmp_dir))
    };
    let remove_tmp = || {
        if let Some(dir) = &tmp_dir {
            let _ = fs::remove_dir_all(dir);
        }
    };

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
        remove_tmp();
        return Err(err);
    }

    let run_res = if let Some(user_prompt) = prompt {
        send_chat_completion(
            &http,
            &base_url,
            &model_name,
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
            model_name
        );
        run_interactive_chat(&http, &base_url, &model_name).await
    } else {
        eprintln!("Serving `{}` at {base_url}/v1", model_name);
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
    remove_tmp();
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

fn temp_recipe_dir(recipe_toml: &str) -> Result<PathBuf> {
    let dir = std::env::temp_dir().join(format!(
        "kindling-run-{}-{:016x}",
        std::process::id(),
        rand::random::<u64>()
    ));
    fs::create_dir_all(&dir)?;
    fs::write(dir.join("recipe.toml"), recipe_toml.as_bytes())?;
    Ok(dir)
}

fn announce_v2(model: &str, pick: &V2Pick, chosen: &crate::machine::V2Chosen) {
    let kv = chosen.kv_dtype.as_deref().unwrap_or("-");
    eprintln!(
        "{model}: class {}, variant {}, KV {kv}",
        pick.class, chosen.variant
    );
}

fn validate_budget_gb(probe: &MachineProbe, budget_gb: Option<u64>) -> Result<()> {
    if let Some(g) = budget_gb {
        let cap = g.saturating_mul(GIB);
        let total = probe.inventory.device_memory_bytes;
        if total > 0 && cap > total {
            bail!(
                "--budget-gb {g} ({}) exceeds device memory ({})",
                format_bytes(cap),
                format_bytes(total)
            );
        }
    }
    Ok(())
}

/// Resolve v2 recipe `model` once for daemon or foreground serve.
async fn resolve_v2_serve(
    tesserax_bin: &Path,
    paths: &Paths,
    model: &str,
    target: V2Target,
    detach: bool,
    (variant, budget_gb): (Option<&str>, Option<u64>),
    knobs: &mut InstanceKnobs,
) -> Result<(ResolvedRecipe, Option<u64>, Option<bool>)> {
    let model_name = knobs
        .served_model_name
        .clone()
        .unwrap_or_else(|| target.served_name.clone());
    let (room, daemon_cap) = if detach || budget_gb.is_some() {
        let probe = probe_machine(tesserax_bin, paths).await?;
        validate_budget_gb(&probe, budget_gb)?;
        if detach {
            // Choose within daemon admission limits alongside other instances.
            let mut others = local_config_or_default(paths)?;
            others
                .instances
                .retain(|i| !i.model_name.eq_ignore_ascii_case(&model_name));
            let (limit, cap) = v2_daemon_room(&probe, &others, budget_gb);
            (limit, Some(cap))
        } else {
            (v2_foreground_room(&probe, budget_gb), None)
        }
    } else {
        (None, None)
    };
    let pick = resolve_v2(
        tesserax_bin,
        paths,
        &target.recipe,
        variant,
        knobs.slots,
        room,
    )
    .await?;
    let (resolved, chosen, need, user_numeric) =
        finalize_v2_pick(model, target.served_name, &pick, knobs)?;
    announce_v2(model, &pick, &chosen);
    let (stored_budget, numeric_override) = match budget_gb {
        Some(g) => {
            // Explicit --budget-gb stays a strict ceiling in admission.
            let cap = g.saturating_mul(GIB);
            (
                Some(daemon_cap.map_or(cap, |room_cap| cap.min(room_cap))),
                Some(false),
            )
        }
        None => ((need > 0).then_some(need), Some(user_numeric)),
    };
    Ok((resolved, stored_budget, numeric_override))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn cmd_serve(
    model: String,
    detach: bool,
    host: String,
    port: u16,
    (profile, variant): (Option<String>, Option<String>),
    mut knobs: InstanceKnobs,
    budget_gb: Option<u64>,
    repo: Option<String>,
    git_ref: Option<String>,
    no_p2p: bool,
    p2p_seed: bool,
    state_dir: Option<PathBuf>,
    tesserax: Option<PathBuf>,
) -> Result<()> {
    let paths = Paths::resolve_cli_state_dir(state_dir)?;
    // Detached serve uses the daemon, foreground runs tesserax itself.
    let paths = if detach {
        paths
    } else {
        paths.for_local_run()?
    };
    paths.ensure_layout()?;

    let profile = profile.filter(|p| !p.trim().is_empty());
    let variant = variant.filter(|v| !v.trim().is_empty());
    if let Some(p) = &profile
        && !is_valid_model_name(p)
    {
        bail!("invalid --profile `{p}`: expected letters, digits, `.`, `_` or `-`");
    }

    if detach && is_linked(&paths) {
        // Portal sizes instances and picks recipe revisions, so reject these.
        for (set, flag) in [
            (variant.is_some(), "--variant"),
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

    // 0 means auto across daemon and foreground serve.
    let budget_gb = budget_gb.filter(|&g| g > 0);
    let p2p = crate::machine::p2p_env_from_paths(&paths, no_p2p, p2p_seed);

    // Validation needs the engine first: it names the allowed keys.
    let tesserax_bin = ensure_tesserax_bin(&paths, tesserax.as_deref()).await?;
    crate::machine::use_engine(&tesserax_bin, &paths).await;
    let (resolved, resolved_budget, numeric_override) = if is_v2_target(&model) {
        if profile.is_some() {
            bail!("`{model}` is a v2 recipe: choose weights with --variant, not --profile");
        }
        let version = runtime_tesserax_version(&paths, &tesserax_bin).await;
        let target = v2_target(
            &paths,
            &model,
            repo.as_deref(),
            git_ref.as_deref(),
            &version,
        )
        .await?;
        let ask = (variant.as_deref(), budget_gb);
        resolve_v2_serve(
            &tesserax_bin,
            &paths,
            &model,
            target,
            detach,
            ask,
            &mut knobs,
        )
        .await?
    } else {
        if variant.is_some() {
            bail!("--variant applies to v2 recipes only, and `{model}` is not one");
        }
        if let Some(g) = budget_gb
            && let Ok(probe) = probe_machine(&tesserax_bin, &paths).await
        {
            validate_budget_gb(&probe, Some(g))?;
        }
        let resolved = resolve_recipe_target(&model, knobs.served_model_name.as_deref())?;
        (
            resolved,
            budget_gb.map(|g| g.saturating_mul(GIB)),
            budget_gb.map(|_| false),
        )
    };
    check_p2p_required(&resolved.recipe_toml, p2p.p2p, &model)?;
    require_live_engine(
        &paths,
        tesserax.as_deref(),
        &resolved.recipe_toml,
        profile.as_deref(),
    )
    .await?;

    if detach {
        let budget_bytes = resolved_budget;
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
                    numeric_override,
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

        // No daemon: write local.toml and spawn one detached.
        let mut cfg = local_config_or_default(&paths)?;
        cfg.settings.bind = host.clone();
        cfg.settings.port = port;
        if no_p2p {
            cfg.settings.p2p.p2p = Some(false);
        }
        if p2p_seed {
            cfg.settings.p2p.p2p_seed = Some(true);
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
            numeric_override,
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

    // Foreground serve works linked or unlinked, without auth.
    let tmp_dir = temp_recipe_dir(&resolved.recipe_toml)?;
    let budget_bytes = budget_gb.map(|g| g.saturating_mul(GIB));

    // `serve` fetches weights immediately, so check the fit first.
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

/// Refuse to fetch weights until recipe and overrides fit.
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
    let host_need = out.host_required_bytes();
    let host_short = (!out.device.integrated && host_need > 0)
        .then_some(out.host.available)
        .flatten()
        .filter(|&avail| host_need > avail);
    if out.fits && !over_budget && host_short.is_none() {
        return Ok(());
    }
    if let Some(avail) = host_short {
        bail!(
            "`{target}` needs {} of host RAM (PLE) but only {} of {} is available; \
             no weights were downloaded.",
            format_bytes(host_need),
            format_bytes(avail),
            format_bytes(out.host.total),
        );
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
         Run `kindling recipes size {target}` for details, or pick another --variant, --profile, \
         smaller knobs, or a recipe for this hardware.",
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

pub(super) async fn fetch_unified_status(paths: &Paths) -> Result<ControlStatusResponse> {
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

pub(super) fn format_instance_reason(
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
