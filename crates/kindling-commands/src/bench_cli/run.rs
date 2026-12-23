use super::*;
use crate::recipe::recipe_file_name;
/// Runs `kindling [recipes] bench`, returning the exit code.
pub async fn run_bench(args: BenchCliArgs) -> Result<i32> {
    let validated = validate_args(&args)?;
    let paths = Paths::resolve_cli_state_dir(args.state_dir.clone())?;
    paths.ensure_layout()?;

    let started_at = Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true);
    let start_instant = Instant::now();
    let scratch = TempDirGuard::create("bench")?;

    let mut tesserax_child: Option<Child> = None;
    let mut tesserax_ver_str: Option<String> = None;
    let machine_probe: MachineProbe;
    let mut target_info: BenchTargetInfo;
    let is_endpoint_mode: bool;

    match validated {
        ValidatedTarget::Endpoint { base_url, model } => {
            is_endpoint_mode = true;
            machine_probe = fallback_native_probe();
            target_info = BenchTargetInfo {
                mode: "endpoint".to_string(),
                recipe: None,
                recipe_sha256: None,
                profile: None,
                variant: None,
                knobs: None,
                model,
                base_url,
            };
        }
        ValidatedTarget::Recipe { target, mut knobs } => {
            is_endpoint_mode = false;
            let tesserax_bin = ensure_tesserax_bin(&paths, args.tesserax.as_deref()).await?;
            crate::machine::use_engine(&tesserax_bin, &paths).await;
            let p2p = crate::machine::p2p_env_from_paths(&paths, false, false);
            let variant = args.variant.as_deref().filter(|v| !v.trim().is_empty());
            let (resolved, chosen_variant) = if is_v2_target(&target) {
                if args.profile.is_some() {
                    bail!(
                        "`{target}` is a v2 recipe: choose weights with --variant, not --profile"
                    );
                }
                let (res, chosen) = resolve_v2_recipe(
                    &paths,
                    &tesserax_bin,
                    &target,
                    (variant, args.repo.as_deref(), args.git_ref.as_deref()),
                    &mut knobs,
                    p2p,
                )
                .await?;
                (res, Some(chosen.variant))
            } else {
                if variant.is_some() {
                    bail!("--variant applies to v2 recipes only, and `{target}` is not one");
                }
                (
                    resolve_recipe_target(&target, knobs.served_model_name.as_deref())?,
                    None,
                )
            };
            check_p2p_required(&resolved.recipe_toml, p2p.p2p, &target)?;
            let runtime_ver = runtime_tesserax_version(&paths, &tesserax_bin).await;
            if recipe_workload(&resolved.recipe_toml, args.profile.as_deref())? == LIVE_WORKLOAD
                && !tesserax_supports_live(&runtime_ver)
            {
                bail!(
                    "live recipes need tesserax {MIN_TESSERAX_LIVE_VERSION} or newer but {runtime_ver} is installed; \
                     install a newer engine with `kindling system components install tesserax`"
                );
            }
            let (recipe, run_profile) = resolved.pick(args.profile.as_deref(), &runtime_ver);
            let run_profile = run_profile.map(str::to_owned);
            let recipe_sha = sha256_hex(recipe.as_bytes());
            tesserax_ver_str = Some(resolve_installed_tesserax_version(
                &paths,
                Some(&tesserax_bin),
            ));

            let probed =
                tokio::time::timeout(Duration::from_secs(5), probe_machine(&tesserax_bin, &paths))
                    .await
                    .ok()
                    .and_then(|r| r.ok())
                    .unwrap_or_else(fallback_native_probe);
            machine_probe = probed;

            let recipe_dir = scratch.path().join("recipe");
            fs::create_dir_all(&recipe_dir)?;
            fs::write(recipe_dir.join(recipe_file_name(recipe)), recipe.as_bytes())?;
            warn_fit(
                &tesserax_bin,
                &paths,
                &recipe_dir,
                run_profile.as_deref(),
                &knobs,
                None,
                &target,
                p2p,
            )
            .await;

            let bind_port = pick_ephemeral_port("127.0.0.1")?;
            let server_root_url = format!("http://127.0.0.1:{bind_port}");
            let api_base_url = format!("{server_root_url}/v1");

            target_info = BenchTargetInfo {
                mode: "recipe".to_string(),
                recipe: resolved.recipe_source.clone().or(Some(target.clone())),
                recipe_sha256: Some(recipe_sha),
                profile: args.profile.clone(),
                variant: chosen_variant,
                knobs: Some(knobs.clone()),
                model: resolved.model_name.clone(),
                base_url: api_base_url,
            };

            let mut cmd = TokioCommand::new(&tesserax_bin);
            cmd.arg("--recipe").arg(&recipe_dir);
            if let Some(ref p) = run_profile {
                cmd.arg("--profile").arg(p);
            }
            cmd.arg("serve")
                .arg("--host")
                .arg("127.0.0.1")
                .arg("--port")
                .arg(bind_port.to_string());
            append_knob_flags(&mut cmd, &knobs);
            apply_tesserax_env(&mut cmd, &paths, None, None, p2p);
            cmd.stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .kill_on_drop(true);

            let mut child = match cmd.spawn() {
                Ok(c) => c,
                Err(err) => {
                    let report = BenchReport {
                        schema: BENCH_SCHEMA_V1.to_string(),
                        status: "failed".to_string(),
                        started_at,
                        duration_s: round_duration_s(start_instant.elapsed()),
                        environment: BenchEnvironment {
                            kindling_version: DAEMON_VERSION.to_string(),
                            tesserax_version: tesserax_ver_str,
                            realmark_version: None,
                            machine: BenchMachine::from(machine_probe),
                        },
                        target: target_info,
                        realmark: None,
                        artifacts: BenchArtifacts {
                            telemetry_path: None,
                            card_path: None,
                        },
                        error: Some(format!("failed to spawn {}: {err}", tesserax_bin.display())),
                    };
                    emit_report(&args, &report)?;
                    return Ok(1);
                }
            };

            let http = Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(5))
                .build()?;

            let startup_outcome = tokio::select! {
                res = wait_for_tesserax_ready(&mut child, &http, &server_root_url) => {
                    res.map(|()| None)
                }
                sig = wait_for_shutdown_signal() => {
                    Ok(Some(sig))
                }
            };

            match startup_outcome {
                Ok(None) => {
                    tesserax_child = Some(child);
                }
                Ok(Some(sig)) => {
                    terminate_child(&mut child).await;
                    let report = BenchReport {
                        schema: BENCH_SCHEMA_V1.to_string(),
                        status: "failed".to_string(),
                        started_at,
                        duration_s: round_duration_s(start_instant.elapsed()),
                        environment: BenchEnvironment {
                            kindling_version: DAEMON_VERSION.to_string(),
                            tesserax_version: tesserax_ver_str,
                            realmark_version: None,
                            machine: BenchMachine::from(machine_probe),
                        },
                        target: target_info,
                        realmark: None,
                        artifacts: BenchArtifacts {
                            telemetry_path: None,
                            card_path: None,
                        },
                        error: Some(format!(
                            "{} while waiting for tesserax startup",
                            sig.description()
                        )),
                    };
                    emit_report(&args, &report)?;
                    return Ok(sig.exit_code());
                }
                Err(startup_err) => {
                    terminate_child(&mut child).await;
                    let report = BenchReport {
                        schema: BENCH_SCHEMA_V1.to_string(),
                        status: "failed".to_string(),
                        started_at,
                        duration_s: round_duration_s(start_instant.elapsed()),
                        environment: BenchEnvironment {
                            kindling_version: DAEMON_VERSION.to_string(),
                            tesserax_version: tesserax_ver_str,
                            realmark_version: None,
                            machine: BenchMachine::from(machine_probe),
                        },
                        target: target_info,
                        realmark: None,
                        artifacts: BenchArtifacts {
                            telemetry_path: None,
                            card_path: None,
                        },
                        error: Some(startup_err),
                    };
                    emit_report(&args, &report)?;
                    return Ok(1);
                }
            }
        }
    }

    let (realmark_script, mut realmark_ver_str) =
        match resolve_realmark_script(&paths, args.realmark.as_deref(), &args.realmark_version)
            .await
        {
            Ok(pair) => pair,
            Err(err) => {
                if let Some(ref mut child) = tesserax_child {
                    terminate_child(child).await;
                }
                let report = BenchReport {
                    schema: BENCH_SCHEMA_V1.to_string(),
                    status: "failed".to_string(),
                    started_at,
                    duration_s: round_duration_s(start_instant.elapsed()),
                    environment: BenchEnvironment {
                        kindling_version: DAEMON_VERSION.to_string(),
                        tesserax_version: tesserax_ver_str,
                        realmark_version: None,
                        machine: BenchMachine::from(machine_probe),
                    },
                    target: target_info,
                    realmark: None,
                    artifacts: BenchArtifacts {
                        telemetry_path: None,
                        card_path: None,
                    },
                    error: Some(err.to_string()),
                };
                emit_report(&args, &report)?;
                return Ok(1);
            }
        };

    let telemetry_path = if let Some(ref out_tel) = args.telemetry_out {
        if let Some(parent) = out_tel.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)
                .with_context(|| format!("failed to create {}", parent.display()))?;
        }
        out_tel.clone()
    } else {
        scratch.path().join("telemetry.json")
    };
    let summary_path = scratch.path().join("summary.json");

    let realmark_cli_args = build_realmark_args(
        &args,
        &target_info.base_url,
        &target_info.model,
        &telemetry_path,
        &summary_path,
        is_endpoint_mode,
    );

    let mut rm_cmd = TokioCommand::new(&args.python);
    rm_cmd.arg(&realmark_script).args(&realmark_cli_args);
    rm_cmd.stdin(Stdio::null());
    if args.json {
        // Keep stray stdout on stderr so ours stays JSON.
        rm_cmd.stdout(Stdio::piped()).stderr(Stdio::inherit());
    } else {
        rm_cmd.stdout(Stdio::inherit()).stderr(Stdio::inherit());
    }
    rm_cmd.kill_on_drop(true);

    let spawn_res = rm_cmd.spawn();
    let mut rm_child = match spawn_res {
        Ok(c) => c,
        Err(err) => {
            if let Some(ref mut child) = tesserax_child {
                terminate_child(child).await;
            }
            let msg = if err.kind() == std::io::ErrorKind::NotFound {
                format!(
                    "Python interpreter `{}` not found (install Python 3 or pass --python <path>)",
                    args.python.display()
                )
            } else {
                format!(
                    "failed to spawn `{}` {}: {err}",
                    args.python.display(),
                    realmark_script.display()
                )
            };
            let report = BenchReport {
                schema: BENCH_SCHEMA_V1.to_string(),
                status: "failed".to_string(),
                started_at,
                duration_s: round_duration_s(start_instant.elapsed()),
                environment: BenchEnvironment {
                    kindling_version: DAEMON_VERSION.to_string(),
                    tesserax_version: tesserax_ver_str,
                    realmark_version: realmark_ver_str,
                    machine: BenchMachine::from(machine_probe),
                },
                target: target_info,
                realmark: None,
                artifacts: BenchArtifacts {
                    telemetry_path: None,
                    card_path: None,
                },
                error: Some(msg),
            };
            emit_report(&args, &report)?;
            return Ok(1);
        }
    };

    let stdout_forwarder = rm_child.stdout.take().map(|mut child_stdout| {
        tokio::spawn(async move {
            use std::io::Write as _;
            use tokio::io::AsyncReadExt as _;
            let mut buf = [0u8; 4096];
            while let Ok(n) = child_stdout.read(&mut buf).await {
                if n == 0 {
                    break;
                }
                let mut err = std::io::stderr().lock();
                let _ = err.write_all(&buf[..n]);
                let _ = err.flush();
            }
        })
    });

    let mut signal_hit: Option<ShutdownSignal> = None;
    let realmark_exit_code: Option<i32> = tokio::select! {
        status_res = rm_child.wait() => {
            match status_res {
                Ok(status) => status.code().or(Some(1)),
                Err(_) => Some(1),
            }
        }
        sig = wait_for_shutdown_signal() => {
            signal_hit = Some(sig);
            forward_signal(&rm_child, sig);
            match tokio::time::timeout(Duration::from_secs(5), rm_child.wait()).await {
                Ok(Ok(status)) => status.code(),
                _ => {
                    let _ = rm_child.kill().await;
                    let _ = rm_child.wait().await;
                    None
                }
            }
        }
    };

    if let Some(handle) = stdout_forwarder {
        let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
    }

    // Check if tesserax crashed early before terminating it.
    let mut tesserax_early_exit: Option<String> = None;
    if let Some(ref mut child) = tesserax_child {
        if let Ok(Some(status)) = child.try_wait() {
            tesserax_early_exit = Some(format!("tesserax exited unexpectedly ({status})"));
        }
        terminate_child(child).await;
    }

    // Parse summary JSON written by Realmark (if present).
    let mut summary_parse_err: Option<String> = None;
    let summary_json: Option<Value> = if summary_path.is_file() {
        match fs::read_to_string(&summary_path) {
            Ok(raw) => match serde_json::from_str::<Value>(&raw) {
                Ok(val) => Some(val),
                Err(err) => {
                    summary_parse_err =
                        Some(format!("failed to parse realmark summary JSON: {err}"));
                    None
                }
            },
            Err(err) => {
                summary_parse_err = Some(format!("failed to read realmark summary JSON: {err}"));
                None
            }
        }
    } else {
        None
    };

    if realmark_ver_str.is_none() {
        realmark_ver_str = summary_json
            .as_ref()
            .and_then(|v| v.get("benchmark_version"))
            .and_then(|s| s.as_str())
            .map(str::to_string)
            .or_else(|| Some("custom".to_string()));
    }

    let persisted_telemetry = args.telemetry_out.as_ref().filter(|p| p.is_file()).cloned();

    let mut persisted_card: Option<PathBuf> = None;
    if let Some(ref card_dest) = args.card_out
        && let Some(card_src) = find_rendered_card_source(summary_json.as_ref(), &telemetry_path)
    {
        if card_src != *card_dest {
            let card_bytes = fs::read(&card_src)
                .with_context(|| format!("failed to read rendered card {}", card_src.display()))?;
            write_atomic(card_dest, &card_bytes, false)
                .with_context(|| format!("failed to write card output {}", card_dest.display()))?;
        }
        persisted_card = Some(card_dest.clone());
    }

    // Never empty in practice, just keeps struct clean.
    if target_info.model.is_empty()
        && let Some(m) = summary_json
            .as_ref()
            .and_then(|v| v.get("model"))
            .and_then(|s| s.as_str())
    {
        target_info.model = m.to_string();
    }

    let (status, error, exit_code) = evaluate_bench_outcome(
        realmark_exit_code,
        signal_hit,
        summary_json.as_ref(),
        summary_parse_err.as_deref(),
        tesserax_early_exit.as_deref(),
    );

    let report = BenchReport {
        schema: BENCH_SCHEMA_V1.to_string(),
        status,
        started_at,
        duration_s: round_duration_s(start_instant.elapsed()),
        environment: BenchEnvironment {
            kindling_version: DAEMON_VERSION.to_string(),
            tesserax_version: tesserax_ver_str,
            realmark_version: realmark_ver_str,
            machine: BenchMachine::from(machine_probe),
        },
        target: target_info,
        realmark: summary_json,
        artifacts: BenchArtifacts {
            telemetry_path: persisted_telemetry,
            card_path: persisted_card,
        },
        error,
    };

    emit_report(&args, &report)?;
    Ok(exit_code)
}

#[cfg(unix)]
fn forward_signal(child: &Child, sig: ShutdownSignal) {
    if let Some(pid) = child.id() {
        let nix_sig = match sig {
            ShutdownSignal::Interrupt => nix::sys::signal::Signal::SIGINT,
            ShutdownSignal::Terminate => nix::sys::signal::Signal::SIGTERM,
        };
        let _ = nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid as i32), nix_sig);
    }
}

// Console-less Windows children can't be signalled, so just stop.
#[cfg(not(unix))]
fn forward_signal(child: &Child, _sig: ShutdownSignal) {
    if let Some(pid) = child.id() {
        let _ = crate::osproc::terminate_pid(pid);
    }
}
