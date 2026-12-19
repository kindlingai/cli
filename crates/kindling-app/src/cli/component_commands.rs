use super::*;

pub(super) fn resolve_cli_backend(explicit: Option<&str>) -> String {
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

pub(super) fn format_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB_F: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= GIB_F {
        format!("{:.2} GiB", b / GIB_F)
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
        Some("latest") => resolve_channel_version(
            client,
            portal_base,
            name,
            default_channel,
            release_keyring(),
        )
        .await
        .map_err(|e| anyhow::anyhow!("{e}")),
        Some("stable") | Some("canary") => resolve_channel_version(
            client,
            portal_base,
            name,
            requested_version.unwrap(),
            release_keyring(),
        )
        .await
        .map_err(|e| anyhow::anyhow!("{e}")),
        Some(ver) => Ok(ver.to_string()),
        None if name == COMPONENT_TESSERAX => Ok(component_channel_fallback(
            client,
            portal_base,
            COMPONENT_TESSERAX,
            default_channel,
            tesserax_version(),
            release_keyring(),
        )
        .await),
        None => resolve_channel_version(
            client,
            portal_base,
            name,
            default_channel,
            release_keyring(),
        )
        .await
        .map_err(|e| anyhow::anyhow!("{e}")),
    }
}

pub(super) async fn cmd_components(action: ComponentCommands) -> Result<()> {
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
                    release_keyring(),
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
        ComponentCommands::Update {
            targets,
            backend,
            channel,
            check,
            state_dir,
        } => {
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            let portal_base = portal_url();
            let client = build_http_client(&portal_base).map_err(|e| anyhow::anyhow!("{e}"))?;
            let platform = current_platform()?;
            let resolved_backend = resolve_cli_backend(backend.as_deref());
            let resolved_channel = resolve_channel(Some(&channel))?;

            let names: Vec<String> = if targets.is_empty() {
                let installed: Vec<String> = components_status(&paths)
                    .into_iter()
                    .filter(|s| s.active_version.is_some())
                    .map(|s| s.name)
                    .collect();
                if installed.is_empty() {
                    vec![COMPONENT_TESSERAX.to_string()]
                } else {
                    installed
                }
            } else {
                targets
                    .iter()
                    .map(|t| {
                        let (name, _) = parse_component_spec(t)?;
                        Ok(name)
                    })
                    .collect::<Result<Vec<_>>>()?
            };

            for name in names {
                let target_ver = match channel_version_fallback(
                    &client,
                    &portal_base,
                    &name,
                    resolved_channel,
                    release_keyring(),
                )
                .await
                {
                    Ok(v) => v,
                    Err(err) => {
                        if name == COMPONENT_TESSERAX {
                            tesserax_version().to_string()
                        } else if targets.is_empty() {
                            eprintln!("Skipping {name}: {err}");
                            continue;
                        } else {
                            bail!("failed to resolve {name} ({resolved_channel}): {err}");
                        }
                    }
                };

                let current_ver = read_component_current_version(&paths, &name);
                let needs_update = match current_ver.as_deref() {
                    Some(cur) if cur == target_ver => false,
                    Some(cur) => semver_gt(&target_ver, cur).unwrap_or(true),
                    None => true,
                };

                if !needs_update {
                    let cur = current_ver.as_deref().unwrap_or(&target_ver);
                    println!("{name} {cur} is already up to date (latest: {target_ver}).");
                    continue;
                }

                if check {
                    match current_ver.as_deref() {
                        Some(cur) => println!("Update available: {name} {cur} -> {target_ver}."),
                        None => println!("Update available: {name} {target_ver} (not installed)."),
                    }
                    continue;
                }

                let bin_path = ensure_with_config(
                    &client,
                    &portal_base,
                    &paths,
                    &name,
                    &target_ver,
                    &resolved_backend,
                    platform,
                    release_keyring(),
                )
                .await
                .map_err(|err| anyhow::anyhow!("failed to update {name} to {target_ver}: {err}"))?;
                match current_ver.as_deref() {
                    Some(cur) => {
                        println!(
                            "Updated {name} {cur} -> {target_ver} ({}).",
                            bin_path.display()
                        );
                    }
                    None => {
                        println!("Installed {name} {target_ver} -> {}", bin_path.display());
                    }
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
            let results = verify_components(&paths, release_keyring());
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
                    release_keyring(),
                )
                .await
                .map_err(|e| anyhow::anyhow!("{e}"))?;
                println!("Exported {count} component(s) to {}.", out.display());
            } else {
                let count = export_components_from_cache(&paths, &targets, &out, release_keyring())
                    .map_err(|e| anyhow::anyhow!("{e}"))?;
                println!("Exported {count} component(s) to {}.", out.display());
            }
            Ok(())
        }
        ComponentCommands::Import { archive, state_dir } => {
            let paths = Paths::resolve_cli_state_dir(state_dir)?;
            let imported = import_components(&archive, &paths, release_keyring())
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

pub(super) async fn cmd_update(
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
        release_keyring(),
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

    let resolved_channel = resolve_channel(channel.as_deref())?;
    if let Ok(target_tesserax) = channel_version_fallback(
        &client,
        &portal_base,
        COMPONENT_TESSERAX,
        resolved_channel,
        release_keyring(),
    )
    .await
    {
        let current_tesserax = resolve_installed_tesserax_version(&paths, None);
        let has_managed = read_component_current_version(&paths, COMPONENT_TESSERAX).is_some();
        if semver_gt(&target_tesserax, &current_tesserax).unwrap_or(false) {
            if check {
                println!("Update available: tesserax {current_tesserax} -> {target_tesserax}.");
            } else {
                let resolved_backend = resolve_cli_backend(None);
                match ensure_with_config(
                    &client,
                    &portal_base,
                    &paths,
                    COMPONENT_TESSERAX,
                    &target_tesserax,
                    &resolved_backend,
                    platform,
                    release_keyring(),
                )
                .await
                {
                    Ok(bin_path) => {
                        println!(
                            "Updated tesserax {current_tesserax} -> {target_tesserax} ({}).",
                            bin_path.display()
                        );
                    }
                    Err(err) => {
                        eprintln!("Warning: failed to update tesserax to {target_tesserax}: {err}");
                    }
                }
            }
        } else if has_managed {
            println!(
                "tesserax {current_tesserax} is already up to date (latest: {target_tesserax})."
            );
        }
    }

    Ok(())
}

pub(super) async fn resolve_default_component_version(component: &str, fallback: &str) -> String {
    let base = portal_url();
    if let Ok(client) = build_http_client(&base)
        && let Ok(ver) =
            resolve_channel_version(&client, &base, component, "stable", release_keyring()).await
    {
        return ver;
    }
    fallback.to_string()
}
