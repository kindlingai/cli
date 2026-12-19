use super::*;

impl Supervisor {
    pub(super) async fn supervise_instance(
        self: Arc<Self>,
        inst: DesiredInstance,
        validated: ValidatedRecipe,
        model_name: String,
        need_bytes: Option<u64>,
        mut stop_rx: watch::Receiver<Option<Duration>>,
        launch_rx: watch::Receiver<Option<u64>>,
    ) {
        let id = inst.instance_id.clone();
        let instance_dir = self.paths.instance_dir(&id);
        let log_path = self.paths.instance_log_file(&id);
        let port_path = self.paths.instance_port_file(&id);
        let effective_budget =
            need_bytes.map_or(inst.budget_bytes, |need| inst.budget_bytes.max(need));

        // Step 1: Fetch weights via `tesserax --recipe <dir> fetch`.
        let mut crash_times: VecDeque<Instant> = VecDeque::new();
        loop {
            if stop_rx.borrow().is_some() {
                return;
            }
            self.update_instance(&id, |m| {
                m.state = InstanceState::Fetching;
                m.reason = None;
                m.progress = Some(FetchProgress {
                    done: self.repo_bytes(&validated.repos),
                    total: inst.disk_bytes,
                    ..Default::default()
                });
            })
            .await;

            let loader_store = self.loader_store_for_instance(&inst).await;
            let fetch_outcome = self
                .run_fetch(
                    &id,
                    &instance_dir,
                    inst.profile.as_deref(),
                    &log_path,
                    &validated,
                    inst.disk_bytes,
                    effective_budget,
                    loader_store.as_deref(),
                    &mut stop_rx,
                )
                .await;

            if stop_rx.borrow().is_some() {
                return;
            }
            match fetch_outcome {
                FetchOutcome::Ok => {
                    self.refresh_weights().await;
                    break;
                }
                FetchOutcome::Stopped => return,
                FetchOutcome::DiskFull => {
                    self.record_halted(
                        &id,
                        inst.start_seq,
                        InstanceState::Failed,
                        InstanceReason::DiskFull,
                        need_bytes,
                    )
                    .await;
                    self.update_instance(&id, |m| {
                        m.state = InstanceState::Failed;
                        m.reason = Some(InstanceReason::DiskFull);
                        m.progress = None;
                        m.stop_tx = None;
                    })
                    .await;
                    return;
                }
                FetchOutcome::Failed => {}
            }

            if !self
                .handle_crash(
                    &id,
                    inst.start_seq,
                    need_bytes,
                    &mut crash_times,
                    &mut stop_rx,
                )
                .await
            {
                return;
            }
        }

        // Clusters wait for `launch_at`, spawn once, never restart locally.
        if let Some(cluster) = inst.cluster.clone() {
            self.supervise_cluster_rank(inst, cluster, model_name, need_bytes, stop_rx, launch_rx)
                .await;
            return;
        }

        // Step 2: Serve loop with crash backoff (single-node instance).
        loop {
            if stop_rx.borrow().is_some() {
                return;
            }

            let internal_key = generate_internal_key();
            let _ = fs::remove_file(&port_path);

            let load_start = Instant::now();
            self.update_instance(&id, |m| {
                m.state = InstanceState::Loading;
                m.reason = None;
                m.progress = Some(FetchProgress::loading());
                m.load_started = Some(load_start);
                m.port = None;
                m.api_key = None;
                m.model_card = None;
            })
            .await;

            let Ok((stdout_file, stderr_file)) = open_truncated_log(&log_path) else {
                self.record_halted(
                    &id,
                    inst.start_seq,
                    InstanceState::Failed,
                    InstanceReason::Crashed,
                    need_bytes,
                )
                .await;
                self.update_instance(&id, |m| {
                    m.state = InstanceState::Failed;
                    m.reason = Some(InstanceReason::Crashed);
                })
                .await;
                return;
            };

            let loader_store = self.loader_store_for_instance(&inst).await;
            let p2p_env = self.p2p_env().await;
            let Some(mut cmd) = prepare_until_stop(
                &mut stop_rx,
                instance_command(
                    &self.tesserax_bin,
                    &self.paths,
                    effective_budget,
                    loader_store.as_deref(),
                    p2p_env,
                ),
            )
            .await
            else {
                return;
            };
            append_recipe_args(&mut cmd, &instance_dir, inst.profile.as_deref());
            cmd.arg("serve")
                .arg("--host")
                .arg("127.0.0.1")
                .arg("--port")
                .arg("0")
                .arg("--port-file")
                .arg(&port_path)
                .arg("--api-key")
                .arg(&internal_key);
            append_knob_flags(&mut cmd, &inst.knobs);

            cmd.stdin(Stdio::null())
                .stdout(Stdio::from(stdout_file))
                .stderr(Stdio::from(stderr_file));

            let mut child = match cmd.spawn() {
                Ok(c) => c,
                Err(err) => {
                    eprintln!("kindling: failed to spawn tesserax for {id}: {err}");
                    if !self
                        .handle_crash(
                            &id,
                            inst.start_seq,
                            need_bytes,
                            &mut crash_times,
                            &mut stop_rx,
                        )
                        .await
                    {
                        return;
                    }
                    continue;
                }
            };

            let cgroup_dir = child.id().and_then(|pid| {
                apply_linux_isolation(
                    &id,
                    pid,
                    effective_budget,
                    INSTANCE_OOM_SCORE_ADJ,
                    self.paths.install_mode(),
                )
            });

            // Await port file and `/health` 200, then exit or stop.
            let mut ready = false;
            let mut bound_port: Option<u16> = None;
            let mut trace = LoadTrace::new(load_start);

            loop {
                if let Some(grace) = stop_grace(&stop_rx) {
                    terminate_child_with_grace(&mut child, grace).await;
                    cleanup_linux_cgroup(cgroup_dir.as_deref());
                    return;
                }

                if let Ok(Some(_status)) = child.try_wait() {
                    break;
                }

                if bound_port.is_none()
                    && let Ok(text) = fs::read_to_string(&port_path)
                    && let Ok(p) = text.trim().parse::<u16>()
                    && p > 0
                {
                    bound_port = Some(p);
                    trace.port();
                }

                if let Some(port) = bound_port
                    && !ready
                {
                    let health = self.poll_health(port, &internal_key).await;
                    if let Health::Loading(Some(p)) = &health {
                        self.record_loading(&id, &mut trace, p.clone()).await;
                    }

                    if health == Health::Ready {
                        let (load_seconds, resident_bytes, card) = self
                            .fetch_model_card(port, &internal_key, &model_name)
                            .await;
                        ready = true;
                        trace.finish(&instance_dir);
                        self.update_instance(&id, |m| {
                            if m.stop_tx.is_none() {
                                return;
                            }
                            m.state = InstanceState::Running;
                            m.reason = None;
                            m.progress = None;
                            m.port = Some(port);
                            m.api_key = Some(internal_key.clone());
                            m.load_seconds = load_seconds;
                            m.resident_bytes = resident_bytes;
                            m.model_card = card;
                        })
                        .await;
                        self.metrics
                            .register_scrape_target(
                                id.clone(),
                                format!("http://127.0.0.1:{port}"),
                                internal_key.clone(),
                            )
                            .await;
                        break;
                    }
                }

                let sleep_ms = if bound_port.is_none() { 100 } else { 1000 };
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(sleep_ms)) => {}
                    _ = stop_rx.changed() => {
                        if let Some(grace) = stop_grace(&stop_rx) {
                            terminate_child_with_grace(&mut child, grace).await;
                            cleanup_linux_cgroup(cgroup_dir.as_deref());
                            return;
                        }
                    }
                }
            }

            if ready {
                tokio::select! {
                    _ = child.wait() => {}
                    _ = stop_rx.changed() => {
                        if let Some(grace) = stop_grace(&stop_rx) {
                            self.metrics.scrape_and_unregister(&id, now_epoch_ms()).await;
                            terminate_child_with_grace(&mut child, grace).await;
                            cleanup_linux_cgroup(cgroup_dir.as_deref());
                            return;
                        }
                    }
                }
                self.metrics
                    .scrape_and_unregister(&id, now_epoch_ms())
                    .await;
            }

            cleanup_linux_cgroup(cgroup_dir.as_deref());

            if stop_rx.borrow().is_some() {
                return;
            }

            // Child exited unexpectedly.
            self.update_instance(&id, |m| {
                m.port = None;
                m.api_key = None;
                m.model_card = None;
            })
            .await;

            if !self
                .handle_crash(
                    &id,
                    inst.start_seq,
                    need_bytes,
                    &mut crash_times,
                    &mut stop_rx,
                )
                .await
            {
                return;
            }
        }
    }

    async fn supervise_cluster_rank(
        self: Arc<Self>,
        inst: DesiredInstance,
        cluster: ClusterSpec,
        model_name: String,
        need_bytes: Option<u64>,
        mut stop_rx: watch::Receiver<Option<Duration>>,
        mut launch_rx: watch::Receiver<Option<u64>>,
    ) {
        let id = inst.instance_id.clone();
        let instance_dir = self.paths.instance_dir(&id);
        let log_path = self.paths.instance_log_file(&id);
        let port_path = self.paths.instance_port_file(&id);

        let mentat_addr = self.mentat_control_addr().await;
        let use_mentat =
            should_use_mentat_cluster(&cluster, mentat_addr.as_deref(), &self.tesserax_version)
                .is_some();

        let scheduled_launch = if !use_mentat {
            // Armed: weights are cached, waiting for portal to coordinate launch_at.
            self.update_instance(&id, |m| {
                m.state = InstanceState::Armed;
                m.reason = None;
                m.progress = None;
            })
            .await;

            let launch_at = loop {
                if stop_rx.borrow().is_some() {
                    return;
                }
                if let Some(ts) = *launch_rx.borrow() {
                    break ts;
                }
                tokio::select! {
                    res = launch_rx.changed() => {
                        if res.is_err() {
                            return;
                        }
                    }
                    _ = stop_rx.changed() => {
                        if stop_rx.borrow().is_some() {
                            return;
                        }
                    }
                }
            };

            let now_ms = self.server_now_ms();
            let launch_ms = launch_at.saturating_mul(1000);
            if launch_ms > now_ms {
                let wait_dur = Duration::from_millis(launch_ms - now_ms);
                tokio::select! {
                    _ = tokio::time::sleep(wait_dur) => {}
                    _ = stop_rx.changed() => {
                        if stop_rx.borrow().is_some() {
                            return;
                        }
                    }
                }
            }
            Some(launch_at)
        } else {
            None
        };

        if stop_rx.borrow().is_some() {
            return;
        }

        let load_start = Instant::now();
        self.update_instance(&id, |m| {
            m.state = InstanceState::Loading;
            m.reason = None;
            m.progress = Some(FetchProgress::loading());
            m.load_started = Some(load_start);
            m.port = None;
            m.api_key = None;
            m.model_card = None;
        })
        .await;

        let Ok((stdout_file, stderr_file)) = open_truncated_log(&log_path) else {
            self.record_halted(
                &id,
                inst.start_seq,
                InstanceState::Failed,
                InstanceReason::RankExit,
                need_bytes,
            )
            .await;
            self.update_instance(&id, |m| {
                m.state = InstanceState::Failed;
                m.reason = Some(InstanceReason::RankExit);
                m.stop_tx = None;
            })
            .await;
            return;
        };

        let is_rank0 = cluster.rank == 0;
        let internal_key = if is_rank0 {
            let _ = fs::remove_file(&port_path);
            Some(generate_internal_key())
        } else {
            None
        };

        let loader_store = self.loader_store_for_instance(&inst).await;
        let p2p_env = self.p2p_env().await;
        let effective_budget =
            need_bytes.map_or(inst.budget_bytes, |need| inst.budget_bytes.max(need));
        let Some(mut cmd) = prepare_until_stop(
            &mut stop_rx,
            instance_command(
                &self.tesserax_bin,
                &self.paths,
                effective_budget,
                loader_store.as_deref(),
                p2p_env,
            ),
        )
        .await
        else {
            return;
        };
        // The capability probe can outlast the cluster launch window.
        if let Some(launch_at) = scheduled_launch {
            let now_ms = self.server_now_ms();
            if now_ms > launch_at.saturating_mul(1000).saturating_add(5_000) {
                append_instance_refusal_log(
                    &self.paths,
                    &id,
                    InstanceReason::MissedLaunch,
                    &format!("missed cluster launch_at={launch_at} (server_now_ms={now_ms})"),
                );
                self.record_halted(
                    &id,
                    inst.start_seq,
                    InstanceState::Failed,
                    InstanceReason::MissedLaunch,
                    need_bytes,
                )
                .await;
                self.update_instance(&id, |m| {
                    m.state = InstanceState::Failed;
                    m.reason = Some(InstanceReason::MissedLaunch);
                    m.progress = None;
                    m.stop_tx = None;
                })
                .await;
                return;
            }
        }
        append_recipe_args(&mut cmd, &instance_dir, inst.profile.as_deref());
        cmd.arg("serve");
        if let Some(ref key) = internal_key {
            cmd.arg("--host")
                .arg("127.0.0.1")
                .arg("--port")
                .arg("0")
                .arg("--port-file")
                .arg(&port_path)
                .arg("--api-key")
                .arg(key);
        }
        append_knob_flags(&mut cmd, &inst.knobs);
        append_cluster_flags(
            &mut cmd,
            &cluster,
            mentat_addr.as_deref(),
            &self.tesserax_version,
        );
        cmd.stdin(Stdio::null())
            .stdout(Stdio::from(stdout_file))
            .stderr(Stdio::from(stderr_file));

        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(err) => {
                eprintln!("kindling: failed to spawn cluster rank for {id}: {err}");
                self.record_halted(
                    &id,
                    inst.start_seq,
                    InstanceState::Failed,
                    InstanceReason::RankExit,
                    need_bytes,
                )
                .await;
                self.update_instance(&id, |m| {
                    m.state = InstanceState::Failed;
                    m.reason = Some(InstanceReason::RankExit);
                    m.stop_tx = None;
                })
                .await;
                return;
            }
        };

        let cgroup_dir = child.id().and_then(|pid| {
            apply_linux_isolation(
                &id,
                pid,
                effective_budget,
                INSTANCE_OOM_SCORE_ADJ,
                self.paths.install_mode(),
            )
        });

        let mut registered_metrics = false;

        if let Some(ref key) = internal_key {
            // Rank 0: await port file and `/health`, run until exit/stop.
            let mut ready = false;
            let mut bound_port: Option<u16> = None;
            let mut trace = LoadTrace::new(load_start);

            loop {
                if let Some(grace) = stop_grace(&stop_rx) {
                    terminate_child_with_grace(&mut child, grace).await;
                    cleanup_linux_cgroup(cgroup_dir.as_deref());
                    return;
                }

                if let Ok(Some(_)) = child.try_wait() {
                    break;
                }

                if bound_port.is_none()
                    && let Ok(text) = fs::read_to_string(&port_path)
                    && let Ok(p) = text.trim().parse::<u16>()
                    && p > 0
                {
                    bound_port = Some(p);
                    trace.port();
                }

                if let Some(port) = bound_port
                    && !ready
                {
                    let health = self.poll_health(port, key).await;
                    if let Health::Loading(Some(p)) = &health {
                        self.record_loading(&id, &mut trace, p.clone()).await;
                    }
                    if health == Health::Ready {
                        let (load_seconds, resident_bytes, card) =
                            self.fetch_model_card(port, key, &model_name).await;
                        ready = true;
                        trace.finish(&instance_dir);
                        self.update_instance(&id, |m| {
                            if m.stop_tx.is_none() {
                                return;
                            }
                            m.state = InstanceState::Running;
                            m.reason = None;
                            m.progress = None;
                            m.port = Some(port);
                            m.api_key = Some(key.clone());
                            m.load_seconds = load_seconds;
                            m.resident_bytes = resident_bytes;
                            m.model_card = card;
                        })
                        .await;
                        self.metrics
                            .register_scrape_target(
                                id.clone(),
                                format!("http://127.0.0.1:{port}"),
                                key.clone(),
                            )
                            .await;
                        registered_metrics = true;
                        break;
                    }
                }

                let sleep_ms = if bound_port.is_none() { 100 } else { 1000 };
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(sleep_ms)) => {}
                    _ = stop_rx.changed() => {
                        if let Some(grace) = stop_grace(&stop_rx) {
                            terminate_child_with_grace(&mut child, grace).await;
                            cleanup_linux_cgroup(cgroup_dir.as_deref());
                            return;
                        }
                    }
                }
            }

            if ready {
                tokio::select! {
                    _ = child.wait() => {}
                    _ = stop_rx.changed() => {
                        if let Some(grace) = stop_grace(&stop_rx) {
                            self.metrics.scrape_and_unregister(&id, now_epoch_ms()).await;
                            terminate_child_with_grace(&mut child, grace).await;
                            cleanup_linux_cgroup(cgroup_dir.as_deref());
                            return;
                        }
                    }
                }
            }
        } else {
            // Follower rank (> 0) stays Loading, without an endpoint.
            tokio::select! {
                _ = child.wait() => {}
                _ = stop_rx.changed() => {
                    if let Some(grace) = stop_grace(&stop_rx) {
                        terminate_child_with_grace(&mut child, grace).await;
                        cleanup_linux_cgroup(cgroup_dir.as_deref());
                        return;
                    }
                }
            }
        }

        if registered_metrics {
            self.metrics
                .scrape_and_unregister(&id, now_epoch_ms())
                .await;
        }
        cleanup_linux_cgroup(cgroup_dir.as_deref());

        if stop_rx.borrow().is_some() {
            return;
        }

        // Cluster exits never restart locally: record `rank_exit` as halted.
        self.record_halted(
            &id,
            inst.start_seq,
            InstanceState::Failed,
            InstanceReason::RankExit,
            need_bytes,
        )
        .await;
        self.update_instance(&id, |m| {
            m.state = InstanceState::Failed;
            m.reason = Some(InstanceReason::RankExit);
            m.progress = None;
            m.port = None;
            m.api_key = None;
            m.model_card = None;
            m.stop_tx = None;
        })
        .await;
    }
}
