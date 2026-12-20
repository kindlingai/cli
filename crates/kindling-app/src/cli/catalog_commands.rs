use super::*;

pub(super) async fn cmd_doctor(
    json_out: bool,
    model: Option<String>,
    state_dir: Option<PathBuf>,
    tesserax: Option<PathBuf>,
) -> Result<()> {
    let paths = Paths::resolve_cli_state_dir(state_dir)?;
    let mut report = collect_doctor_report(&paths, tesserax.as_deref()).await;
    if let Some(id) = model {
        match doctor_model(&paths, report.tesserax_bin.as_deref(), &id).await {
            Ok(pick) => report.model = Some(pick),
            Err(err) => report.tips.push(DoctorTip {
                severity: "warn".to_string(),
                check: "model".to_string(),
                message: format!("{err:#}"),
                remediation: None,
            }),
        }
    }
    if json_out {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        println!("{}", format_doctor_report(&report));
    }
    Ok(())
}

/// The engine's pick for `id`, bounded like the machine probe.
async fn doctor_model(paths: &Paths, bin: Option<&Path>, id: &str) -> Result<V2Pick> {
    let bin = bin.context("tesserax is not installed")?;
    let version = runtime_tesserax_version(paths, bin).await;
    let target = v2_target(paths, id, None, None, &version)
        .await
        .with_context(|| format!("`{id}` is not a v2 recipe tesserax {version} can resolve"))?;
    let resolve = resolve_v2(bin, paths, &target.recipe, None, None, None);
    tokio::time::timeout(Duration::from_secs(5), resolve)
        .await
        .with_context(|| format!("tesserax timed out resolving `{id}`"))?
}

pub(super) async fn cmd_recipes(action: RecipeCommands) -> Result<()> {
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
            let (repo, git_ref) = (repo.as_deref(), git_ref.as_deref());
            let index = fetch_index(&paths, repo, git_ref).await?;
            let version = match resolve_bin_with(&paths, None) {
                Some(bin) => runtime_tesserax_version(&paths, &bin).await,
                None => "unknown".to_string(),
            };
            let filters = ListFilters {
                hardware,
                backend,
                model,
                arch,
                include_retired: all,
            };
            let index_v2 = fetch_index_v2(&paths, repo, git_ref).await;
            let v2_rows = list_v2(&index_v2, &filters, &version, (repo, git_ref));
            // A listed v2 model replaces its per-hardware rows.
            let entries: Vec<_> = filter_recipes(&index, &filters)
                .into_iter()
                .filter(|r| !v2_rows.iter().any(|v| v.model == r.model))
                .collect();
            if json_out {
                let mut out: Vec<Value> = v2_rows.iter().map(|r| json!(r)).collect();
                for row in &mut out {
                    row["schema"] = json!(2);
                }
                out.extend(entries.iter().map(|r| json!(r)));
                println!("{}", serde_json::to_string_pretty(&out)?);
                return Ok(());
            }
            if entries.is_empty() && v2_rows.is_empty() {
                println!("No matching recipes.");
                return Ok(());
            }
            let v2_table = v2_rows.iter().map(|r| {
                let (id, status) = (r.id.clone(), r.status.clone());
                [
                    id.clone(),
                    "any (v2)".into(),
                    "auto".into(),
                    status,
                    format!("{id}/"),
                ]
            });
            let rows: Vec<[String; 5]> = v2_table
                .chain(entries.iter().map(|r| {
                    [
                        r.id.clone(),
                        r.hardware_display(),
                        r.backend().unwrap_or("-").to_string(),
                        r.status.clone(),
                        r.path.clone(),
                    ]
                }))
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
            crate::machine::use_engine(&tesserax_bin, &paths).await;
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
                && let Some(bin) = crate::resolve_tesserax_bin(&paths)
            {
                crate::machine::use_engine(&bin, &paths).await;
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

pub(super) async fn cmd_models(action: ModelCommands) -> Result<()> {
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
            let p2p = crate::machine::p2p_env_from_paths(&paths, no_p2p, p2p_seed);
            let tesserax_bin = ensure_tesserax_bin(&paths, tesserax.as_deref()).await?;
            crate::machine::use_engine(&tesserax_bin, &paths).await;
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
                    match get_token_status(&sock).await {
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
                    None => read_stdin_token(replacing)?,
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
                let st = match get_token_status(&sock).await {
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
