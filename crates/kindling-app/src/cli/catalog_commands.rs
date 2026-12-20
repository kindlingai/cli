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
    let target = v2_target(paths, id, None, None, &version).await?;
    let resolve = resolve_v2(bin, paths, &target.recipe, None, None, None);
    tokio::time::timeout(Duration::from_secs(5), resolve)
        .await
        .with_context(|| format!("tesserax timed out resolving `{id}`"))?
}

pub(super) async fn cmd_recipes(action: RecipeCommands) -> Result<()> {
    match action {
        RecipeCommands::List {
            model,
            all,
            json: json_out,
            repo,
            git_ref,
            state_dir,
        } => {
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            let (repo, git_ref) = (repo.as_deref(), git_ref.as_deref());
            let index = fetch_index_v2(&paths, repo, git_ref).await?;
            let filters = ListFilters {
                model,
                include_retired: all,
            };
            let rows = list_v2(&index, &filters);
            if json_out {
                println!("{}", serde_json::to_string_pretty(&rows)?);
                return Ok(());
            }
            if rows.is_empty() {
                println!("No matching recipes.");
                return Ok(());
            }
            let table: Vec<[String; 4]> = rows
                .iter()
                .map(|r| {
                    let variants = if r.variants.is_empty() {
                        "-".to_string()
                    } else {
                        r.variants.join(",")
                    };
                    [
                        r.id.clone(),
                        r.status.clone(),
                        variants,
                        r.title.clone().unwrap_or_else(|| "-".to_string()),
                    ]
                })
                .collect();
            let w0 = table.iter().map(|r| r[0].len()).max().unwrap_or(2).max(2);
            let w1 = table.iter().map(|r| r[1].len()).max().unwrap_or(6).max(6);
            let w2 = table.iter().map(|r| r[2].len()).max().unwrap_or(8).max(8);
            println!(
                "{:<w0$}  {:<w1$}  {:<w2$}  TITLE",
                "ID", "STATUS", "VARIANTS"
            );
            for row in table {
                println!(
                    "{:<w0$}  {:<w1$}  {:<w2$}  {}",
                    row[0], row[1], row[2], row[3]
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
            if as_path.is_dir() && as_path.join("model.json").is_file() {
                let target = as_path.join("model.json");
                let text = fs::read_to_string(&target)
                    .with_context(|| format!("failed to read {}", target.display()))?;
                if json_out {
                    let doc: Value = serde_json::from_str(&text)
                        .with_context(|| format!("invalid JSON in {}", target.display()))?;
                    println!("{}", serde_json::to_string_pretty(&doc)?);
                } else {
                    print!("{text}");
                }
                return Ok(());
            }

            let index = fetch_index_v2(&paths, repo.as_deref(), git_ref.as_deref()).await?;
            let (model_id, doc) = find_v2_model(&index, &id)?;
            if json_out {
                println!("{}", serde_json::to_string_pretty(doc)?);
            } else {
                println!("# {model_id} (status: {})", v2_status(doc));
                if let Some(title) = doc["model"]["title"].as_str() {
                    println!("# {title}");
                }
                if let Some(min) = doc["base"]["min_tesserax"].as_str() {
                    println!("# min_tesserax: {min}");
                }
                println!();
                println!("{}", serde_json::to_string_pretty(doc)?);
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

            let title = res.title.as_deref().unwrap_or(&res.id);
            println!("{}: {title} ({})", res.id, res.status);
            println!("Fetched to: {}", res.dest_dir.display());
            if res.copied_env {
                println!("Copied .env.example to .env.");
            }
            Ok(())
        }
        RecipeCommands::Size {
            target,
            profile,
            variant,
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
                (profile.as_deref(), variant.as_deref()),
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
