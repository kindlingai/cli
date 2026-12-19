use super::*;
/// Idle (unless `now`): apply, stop instances, exit 0.
#[allow(clippy::too_many_arguments)]
pub async fn run_update_watcher(
    client: Client,
    portal_url: String,
    paths: Paths,
    backend: String,
    current_tesserax_version: String,
    supervisor: Arc<Supervisor>,
    idle: Arc<IdleTracker>,
    update_rx: watch::Receiver<Option<UpdateSpec>>,
    shutdown_tx: watch::Sender<bool>,
    shutdown_rx: watch::Receiver<bool>,
) {
    // Package/external installs skip binary swap. Components still update.
    let origin = detect_install_origin(&paths);
    run_update_watcher_full(
        client,
        portal_url,
        paths,
        origin,
        backend,
        current_tesserax_version,
        None,
        supervisor,
        idle,
        release_keyring().clone(),
        DAEMON_VERSION.to_string(),
        IDLE_WINDOW,
        IDLE_POLL_INTERVAL,
        update_rx,
        shutdown_tx,
        shutdown_rx,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
pub async fn watch_with_origin(
    client: Client,
    portal_url: String,
    paths: Paths,
    origin: InstallOrigin,
    supervisor: Arc<Supervisor>,
    idle: Arc<IdleTracker>,
    keyring: ReleaseKeyring,
    current_version: String,
    idle_window: Duration,
    idle_poll_interval: Duration,
    update_rx: watch::Receiver<Option<UpdateSpec>>,
    shutdown_tx: watch::Sender<bool>,
    shutdown_rx: watch::Receiver<bool>,
) {
    let current_tesserax_version = resolve_installed_tesserax_version(&paths, None);
    let backend = detect_backend_native().to_string();
    run_update_watcher_full(
        client,
        portal_url,
        paths,
        origin,
        backend,
        current_tesserax_version,
        None,
        supervisor,
        idle,
        keyring,
        current_version,
        idle_window,
        idle_poll_interval,
        update_rx,
        shutdown_tx,
        shutdown_rx,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
pub async fn run_update_watcher_full(
    client: Client,
    portal_url: String,
    paths: Paths,
    origin: InstallOrigin,
    backend: String,
    current_tesserax_version: String,
    platform_override: Option<String>,
    supervisor: Arc<Supervisor>,
    idle: Arc<IdleTracker>,
    keyring: ReleaseKeyring,
    current_version: String,
    idle_window: Duration,
    idle_poll_interval: Duration,
    mut update_rx: watch::Receiver<Option<UpdateSpec>>,
    shutdown_tx: watch::Sender<bool>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    loop {
        if *shutdown_rx.borrow() {
            return;
        }

        let current_spec = update_rx.borrow_and_update().clone();
        let Some(spec) = current_spec else {
            tokio::select! {
                res = update_rx.changed() => {
                    if res.is_err() {
                        return;
                    }
                }
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        return;
                    }
                }
            }
            continue;
        };

        let daemon_update_needed = semver_gt(&spec.version, &current_version).unwrap_or(false);
        let tesserax_target = spec
            .tesserax_version
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .filter(|target| semver_gt(target, &current_tesserax_version).unwrap_or(false))
            .map(str::to_string);

        if daemon_update_needed && origin.is_self_managed() {
            if !spec.now
                && !wait_until_idle(
                    &idle,
                    idle_window,
                    idle_poll_interval,
                    &mut update_rx,
                    &mut shutdown_rx,
                )
                .await
            {
                continue;
            }

            let platform = match platform_override.as_deref() {
                Some(p) => p,
                None => match current_platform() {
                    Ok(p) => p,
                    Err(err) => {
                        eprintln!("kindling: self-update skipped: {err}");
                        tokio::select! {
                            _ = update_rx.changed() => {}
                            _ = shutdown_rx.changed() => return,
                        }
                        continue;
                    }
                },
            };

            eprintln!("kindling: applying self-update to version {}", spec.version);
            match download_and_install_update(
                &client,
                &portal_url,
                &paths,
                &spec,
                &keyring,
                &current_version,
                platform,
            )
            .await
            {
                Ok(manifest) => {
                    eprintln!(
                        "kindling: updated current -> versions/{}; stopping instances to restart",
                        manifest.version
                    );
                    supervisor.stop_all().await;
                    let _ = shutdown_tx.send(true);
                    return;
                }
                Err(err) => {
                    eprintln!("kindling: self-update to {} failed: {err}", spec.version);
                    tokio::select! {
                        _ = tokio::time::sleep(RETRY_DELAY_ON_ERROR) => {}
                        _ = update_rx.changed() => {}
                        _ = shutdown_rx.changed() => {
                            if *shutdown_rx.borrow() {
                                return;
                            }
                        }
                    }
                    continue;
                }
            }
        }

        if daemon_update_needed && !origin.is_self_managed() {
            if let Some(cmd) = origin.upgrade_command() {
                eprintln!(
                    "kindling: skipping binary auto-update to {} (installed via {}; upgrade with: {cmd}); signed component updates remain enabled",
                    spec.version, origin
                );
            } else {
                eprintln!(
                    "kindling: skipping binary auto-update to {} (externally managed); signed component updates remain enabled",
                    spec.version
                );
            }
        }

        if let Some(target_tesserax) = tesserax_target {
            let resolved_platform = match platform_override.as_deref() {
                Some(p) => p,
                None => match current_platform() {
                    Ok(p) => p,
                    Err(err) => {
                        eprintln!("kindling: tesserax auto-update skipped: {err}");
                        tokio::select! {
                            _ = update_rx.changed() => {}
                            _ = shutdown_rx.changed() => return,
                        }
                        continue;
                    }
                },
            };
            let resolved_backend = if is_supported_component_backend(&backend) {
                backend.as_str()
            } else {
                detect_backend_native()
            };
            let component_client =
                components::build_http_client(&portal_url).unwrap_or_else(|_| client.clone());
            eprintln!(
                "kindling: applying tesserax component update {current_tesserax_version} -> {target_tesserax} ({resolved_platform}-{resolved_backend})"
            );
            match components::ensure_with_config(
                &component_client,
                &portal_url,
                &paths,
                COMPONENT_TESSERAX,
                &target_tesserax,
                resolved_backend,
                resolved_platform,
                &keyring,
            )
            .await
            {
                Ok(_) => {
                    if !spec.now
                        && !wait_until_idle(
                            &idle,
                            idle_window,
                            idle_poll_interval,
                            &mut update_rx,
                            &mut shutdown_rx,
                        )
                        .await
                    {
                        continue;
                    }
                    eprintln!(
                        "kindling: updated tesserax -> {target_tesserax}; stopping instances and exiting cleanly for restart"
                    );
                    supervisor.stop_all().await;
                    let _ = shutdown_tx.send(true);
                    return;
                }
                Err(err) => {
                    eprintln!(
                        "kindling: tesserax component update to {target_tesserax} failed: {err}"
                    );
                    tokio::select! {
                        _ = tokio::time::sleep(RETRY_DELAY_ON_ERROR) => {}
                        _ = update_rx.changed() => {}
                        _ = shutdown_rx.changed() => {
                            if *shutdown_rx.borrow() {
                                return;
                            }
                        }
                    }
                    continue;
                }
            }
        }

        tokio::select! {
            res = update_rx.changed() => {
                if res.is_err() {
                    return;
                }
            }
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    return;
                }
            }
        }
    }
}
