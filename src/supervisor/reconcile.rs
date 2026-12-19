use super::*;

impl Supervisor {
    pub async fn apply_desired(self: &Arc<Self>, desired: DesiredState) {
        let desired_tune = desired.tune.clone();
        self.apply_desired_core(desired).await;

        // Tune runs outside `reconcile_lock` to avoid deadlock with `apply_desired`.
        if let Some(tune) = self.tune.read().await.clone() {
            tune.apply_desired(desired_tune).await;
        }
    }

    pub(super) async fn apply_desired_core(self: &Arc<Self>, desired: DesiredState) {
        crate::machine::use_engine(&self.tesserax_bin, &self.paths).await;
        {
            // Serialize control socket and watcher applies, without blocking status.
            let _guard = self.reconcile_lock.lock().await;
            *self.last_desired.write().await = Some(desired.clone());

            // `send_replace` updates even before `run_proxy` subscribes.
            {
                let mut cur = self.settings.write().await;
                let changed = *cur != desired.settings;
                *cur = desired.settings.clone();
                if changed {
                    let _ = self.settings_tx.send_replace(desired.settings.clone());
                }
            }
            let decoded = decode_api_keys(&desired.keys);
            *self.keys.write().await = desired.keys;
            *self.decoded_keys.write().await = decoded;

            // Manage UDP link probe responder and prober.
            self.net_probe
                .lock()
                .await
                .apply(desired.local_network)
                .await;

            // Keep only LAN routes on local interfaces (debug: loopback too).
            let local_ifaces = interfaces();
            let filtered_router = desired
                .router
                .map(|spec| filter_router_spec(spec, &local_ifaces, cfg!(debug_assertions)));
            *self.router.write().await = filtered_router;

            // Desired and running revisions are protected until apply finishes.
            let desired_in_use = in_use_revisions(&desired.instances);
            let mut in_use = desired_in_use.clone();
            in_use.extend(in_use_revisions(
                self.instances.read().await.values().map(|m| &m.desired),
            ));
            let p2p_env = P2pEnv::from_desired_settings(&desired.settings);
            self.downloads.set_p2p(p2p_env);
            self.downloads.apply(desired.downloads.as_deref(), in_use);

            // Remove requested unused, unpinned weights, then refresh the cache.
            if !desired.remove_weights.is_empty()
                && process_remove_weights(
                    &self.paths,
                    &desired.remove_weights,
                    &desired.instances,
                    &self.downloads.protected_repos(),
                )
            {
                self.refresh_weights().await;
            }

            // Mesh first, so loader and tesserax ranks use its endpoint.
            if let Some(mentat) = self.mentat.read().await.clone() {
                mentat.apply_desired(desired.mentat.clone()).await;
            }

            // Loader before launches, so non-gated instances see its state.
            if let Some(loader) = self.loader.read().await.clone() {
                let loader_spec = desired.model_loader.clone().map(|mut spec| {
                    if spec.p2p.is_none() {
                        spec.p2p = desired.settings.p2p;
                    }
                    if spec.p2p_seed.is_none() {
                        spec.p2p_seed = desired.settings.p2p_seed;
                    }
                    spec
                });
                loader.apply_desired(loader_spec, &desired.instances).await;
            }

            if let Some(lend) = self.lend.get() {
                lend.set_desired(desired.lend.clone());
            }

            // Update optional idle-time donation (Phase 8.4).
            if let Some(donate) = self.donate.read().await.clone() {
                donate.apply_desired(desired.donate.clone()).await;
            }

            let desired_ids: BTreeSet<String> = desired
                .instances
                .iter()
                .map(|i| i.instance_id.clone())
                .collect();

            // Stop instances removed from desired.
            let removed_handles = {
                let mut map = self.instances.write().await;
                let to_remove: Vec<String> = map
                    .keys()
                    .filter(|id| !desired_ids.contains(*id))
                    .cloned()
                    .collect();
                let mut handles = Vec::new();
                for id in to_remove {
                    if let Some(mut inst) = map.remove(&id) {
                        if let Some(tx) = inst.stop_tx.take() {
                            let grace = if inst.desired.cluster.is_some() {
                                CLUSTER_STOP_GRACE_PERIOD
                            } else {
                                STOP_GRACE_PERIOD
                            };
                            let _ = tx.send(Some(grace));
                        }
                        if let Some(h) = inst.task.take() {
                            handles.push(h);
                        }
                    }
                }
                handles
            };
            for h in removed_handles {
                let _ = h.await;
            }

            // Under tune lock, record `last_desired` but start nothing.
            if self.tune_quiesced.load(Ordering::SeqCst) {
                self.downloads.set_in_use(desired_in_use);
            } else {
                let headroom_bytes = self.settings.read().await.headroom_bytes;

                // Track served model name uniqueness among desired instances.
                let mut seen_names: BTreeSet<String> = BTreeSet::new();

                for inst in desired.instances {
                    if !is_valid_instance_id(&inst.instance_id) {
                        eprintln!("kindling: ignoring instance with invalid id");
                        continue;
                    }

                    // Same spec (ignoring `launch_at`)? Recheck `hf_token_missing` if token added.
                    let handled_existing = {
                        let mut map = self.instances.write().await;
                        if let Some(existing) = map.get_mut(&inst.instance_id) {
                            let hf_recheck = existing.state == InstanceState::Failed
                                && existing.reason == Some(InstanceReason::HfTokenMissing)
                                && read_trimmed_secret(&self.paths.hf_token_file()).is_some();
                            if existing.desired == inst && !hf_recheck {
                                Some(existing.model_name.clone())
                            } else if differs_in_launch(&existing.desired, &inst) {
                                let new_launch_at = inst.cluster.as_ref().and_then(|c| c.launch_at);
                                existing.desired = inst.clone();
                                if let Some(ref tx) = existing.launch_tx {
                                    let _ = tx.send(new_launch_at);
                                }
                                Some(existing.model_name.clone())
                            } else {
                                None
                            }
                        } else {
                            None
                        }
                    };
                    if let Some(name) = handled_existing {
                        seen_names.insert(name);
                        continue;
                    }

                    // Stop the previous runner if config or start_seq changed.
                    let prev_handle = {
                        let mut map = self.instances.write().await;
                        if let Some(mut old) = map.remove(&inst.instance_id) {
                            if let Some(tx) = old.stop_tx.take() {
                                let grace = if old.desired.cluster.is_some() {
                                    CLUSTER_STOP_GRACE_PERIOD
                                } else {
                                    STOP_GRACE_PERIOD
                                };
                                let _ = tx.send(Some(grace));
                            }
                            old.task.take()
                        } else {
                            None
                        }
                    };
                    if let Some(h) = prev_handle {
                        let _ = h.await;
                    }

                    // A daemon halt at this start_seq or higher sticks.
                    let halted_rec = self.halted.read().await.get(&inst.instance_id).cloned();
                    if let Some(rec) = halted_rec {
                        if inst.start_seq <= rec.start_seq {
                            let model_name = inst
                                .knobs
                                .served_model_name
                                .clone()
                                .unwrap_or_else(|| inst.catalog_id.clone());
                            seen_names.insert(model_name.clone());
                            self.insert_terminal(
                                inst,
                                model_name,
                                rec.state,
                                rec.reason,
                                rec.need_bytes,
                            )
                            .await;
                            continue;
                        }
                        // `start_seq` rose above the halted sequence: clear old halted marker.
                        self.clear_halted(&inst.instance_id).await;
                    }

                    if !self.hardware_supported {
                        let model_name = inst
                            .knobs
                            .served_model_name
                            .clone()
                            .unwrap_or_else(|| inst.catalog_id.clone());
                        append_instance_refusal_log(
                            &self.paths,
                            &inst.instance_id,
                            InstanceReason::NoFit,
                            "unsupported hardware backend",
                        );
                        self.insert_terminal(
                            inst,
                            model_name,
                            InstanceState::Failed,
                            InstanceReason::NoFit,
                            None,
                        )
                        .await;
                        continue;
                    }

                    // Validate everything before touching disk or spawning.
                    let validated = match validate_recipe(&inst.recipe_toml) {
                        Ok(v) => v,
                        Err(err) => {
                            eprintln!(
                                "kindling: rejected recipe for instance {}: {}",
                                inst.instance_id, err
                            );
                            append_instance_refusal_log(
                                &self.paths,
                                &inst.instance_id,
                                InstanceReason::InvalidRecipe,
                                &format!("rejected recipe: {err}"),
                            );
                            let model_name = inst
                                .knobs
                                .served_model_name
                                .clone()
                                .unwrap_or_else(|| inst.catalog_id.clone());
                            self.record_halted(
                                &inst.instance_id,
                                inst.start_seq,
                                InstanceState::Failed,
                                InstanceReason::InvalidRecipe,
                                None,
                            )
                            .await;
                            self.insert_terminal(
                                inst,
                                model_name,
                                InstanceState::Failed,
                                InstanceReason::InvalidRecipe,
                                None,
                            )
                            .await;
                            continue;
                        }
                    };

                    let mut live = false;
                    if let Err(err) = validate_knobs(&inst.knobs)
                        .and_then(|()| validate_profile_choice(inst.profile.as_deref(), &validated))
                        .and_then(|()| {
                            live = validated.check_workload(
                                &inst.workload,
                                inst.profile.as_deref(),
                                inst.cluster.is_some(),
                            )?;
                            Ok(())
                        })
                    {
                        eprintln!(
                            "kindling: rejected knobs, profile or workload for instance {}: {}",
                            inst.instance_id, err
                        );
                        append_instance_refusal_log(
                            &self.paths,
                            &inst.instance_id,
                            InstanceReason::InvalidRecipe,
                            &format!("rejected knobs, profile or workload: {err}"),
                        );
                        let model_name = effective_model_name(&inst, &validated);
                        self.record_halted(
                            &inst.instance_id,
                            inst.start_seq,
                            InstanceState::Failed,
                            InstanceReason::InvalidRecipe,
                            None,
                        )
                        .await;
                        self.insert_terminal(
                            inst,
                            model_name,
                            InstanceState::Failed,
                            InstanceReason::InvalidRecipe,
                            None,
                        )
                        .await;
                        continue;
                    }

                    if let Some(ref cluster) = inst.cluster
                        && let Err(err) = validate_cluster_spec(cluster, &local_ifaces)
                    {
                        eprintln!(
                            "kindling: rejected cluster spec for instance {}: {}",
                            inst.instance_id, err
                        );
                        append_instance_refusal_log(
                            &self.paths,
                            &inst.instance_id,
                            InstanceReason::InvalidRecipe,
                            &format!("rejected cluster spec: {err}"),
                        );
                        let model_name = effective_model_name(&inst, &validated);
                        self.record_halted(
                            &inst.instance_id,
                            inst.start_seq,
                            InstanceState::Failed,
                            InstanceReason::InvalidRecipe,
                            None,
                        )
                        .await;
                        self.insert_terminal(
                            inst,
                            model_name,
                            InstanceState::Failed,
                            InstanceReason::InvalidRecipe,
                            None,
                        )
                        .await;
                        continue;
                    }

                    let model_name = effective_model_name(&inst, &validated);
                    if !seen_names.insert(model_name.clone()) {
                        append_instance_refusal_log(
                            &self.paths,
                            &inst.instance_id,
                            InstanceReason::NameConflict,
                            &format!("duplicate served model name `{model_name}`"),
                        );
                        self.insert_terminal(
                            inst,
                            model_name,
                            InstanceState::Failed,
                            InstanceReason::NameConflict,
                            None,
                        )
                        .await;
                        continue;
                    }

                    // Older engines refuse `--task live` at launch, whatever desired says.
                    let engine_refusal = match &inst.min_tesserax {
                        Some(min_ver) if !version_satisfies(&self.tesserax_version, min_ver) => {
                            Some(format!(
                                "tesserax {} does not satisfy required {}",
                                self.tesserax_version, min_ver
                            ))
                        }
                        _ if live && !tesserax_supports_live(&self.tesserax_version) => {
                            Some(format!(
                                "live needs tesserax {MIN_TESSERAX_LIVE_VERSION} or newer, installed {}",
                                self.tesserax_version
                            ))
                        }
                        _ => None,
                    };
                    if let Some(detail) = engine_refusal {
                        append_instance_refusal_log(
                            &self.paths,
                            &inst.instance_id,
                            InstanceReason::UnsupportedTesserax,
                            &detail,
                        );
                        self.record_halted(
                            &inst.instance_id,
                            inst.start_seq,
                            InstanceState::Failed,
                            InstanceReason::UnsupportedTesserax,
                            None,
                        )
                        .await;
                        self.insert_terminal(
                            inst,
                            model_name,
                            InstanceState::Failed,
                            InstanceReason::UnsupportedTesserax,
                            None,
                        )
                        .await;
                        continue;
                    }

                    // Gated check (before `fetch`): require non-empty hf_token.
                    if inst.gated && read_trimmed_secret(&self.paths.hf_token_file()).is_none() {
                        append_instance_refusal_log(
                            &self.paths,
                            &inst.instance_id,
                            InstanceReason::HfTokenMissing,
                            "gated recipe requires Hugging Face token",
                        );
                        self.insert_terminal(
                            inst,
                            model_name,
                            InstanceState::Failed,
                            InstanceReason::HfTokenMissing,
                            None,
                        )
                        .await;
                        continue;
                    }

                    // Uncached `fetch` needs disk_bytes + 5 GiB free. Checked before `tesserax size`,
                    // which downloads headers into the same filesystem.
                    if let Err(detail) = check_disk_space(
                        &self.paths,
                        &validated.repos,
                        inst.disk_bytes,
                        self.disk_reader.as_ref(),
                    ) {
                        eprintln!(
                            "kindling: disk check failed for {}: {}",
                            inst.instance_id, detail
                        );
                        append_instance_refusal_log(
                            &self.paths,
                            &inst.instance_id,
                            InstanceReason::DiskFull,
                            &detail,
                        );
                        self.record_halted(
                            &inst.instance_id,
                            inst.start_seq,
                            InstanceState::Failed,
                            InstanceReason::DiskFull,
                            None,
                        )
                        .await;
                        self.insert_terminal(
                            inst,
                            model_name,
                            InstanceState::Failed,
                            InstanceReason::DiskFull,
                            None,
                        )
                        .await;
                        continue;
                    }

                    // Write validated recipe.toml atomically (needed by `tesserax size`, `fetch`, `serve`).
                    let recipe_path = self.paths.instance_recipe_file(&inst.instance_id);
                    if let Err(err) = write_atomic(&recipe_path, inst.recipe_toml.as_bytes(), false)
                    {
                        let reason = if is_no_space_error(&err) {
                            InstanceReason::DiskFull
                        } else {
                            InstanceReason::InvalidRecipe
                        };
                        eprintln!(
                            "kindling: failed to write recipe for {}: {}",
                            inst.instance_id, err
                        );
                        append_instance_refusal_log(
                            &self.paths,
                            &inst.instance_id,
                            reason,
                            &format!("failed to write recipe.toml: {err}"),
                        );
                        self.insert_terminal(inst, model_name, InstanceState::Failed, reason, None)
                            .await;
                        continue;
                    }

                    // Admission checks (a), (b), (c) before `fetch`.
                    let active_budget_sum: u64 = {
                        let map = self.instances.read().await;
                        map.values()
                            .filter(|m| m.is_active())
                            .map(ManagedInstance::effective_budget_bytes)
                            .fold(0u64, u64::saturating_add)
                    };
                    let instance_dir = self.paths.instance_dir(&inst.instance_id);
                    let mentat_addr = self.mentat_control_addr().await;
                    let need_bytes = match check_admission(
                        &self.tesserax_bin,
                        &self.paths,
                        &instance_dir,
                        inst.profile.as_deref(),
                        &inst.knobs,
                        inst.cluster.as_ref(),
                        mentat_addr.as_deref(),
                        &self.tesserax_version,
                        inst.budget_bytes,
                        active_budget_sum,
                        headroom_bytes,
                        self.total_memory_bytes,
                    )
                    .await
                    {
                        Ok(need) => need,
                        Err(fail) => {
                            eprintln!(
                                "kindling: admission refused for {}: {}",
                                inst.instance_id, fail
                            );
                            append_instance_refusal_log(
                                &self.paths,
                                &inst.instance_id,
                                fail.reason,
                                &fail.detail,
                            );
                            self.record_halted(
                                &inst.instance_id,
                                inst.start_seq,
                                InstanceState::Failed,
                                fail.reason,
                                fail.need_bytes,
                            )
                            .await;
                            self.insert_terminal(
                                inst,
                                model_name,
                                InstanceState::Failed,
                                fail.reason,
                                fail.need_bytes,
                            )
                            .await;
                            continue;
                        }
                    };

                    let started_order = self.next_start_order.fetch_add(1, Ordering::Relaxed) + 1;
                    let (stop_tx, stop_rx) = watch::channel(None);
                    let initial_launch_at = inst.cluster.as_ref().and_then(|c| c.launch_at);
                    let (launch_tx, launch_rx) = watch::channel(initial_launch_at);
                    let sup = Arc::clone(self);
                    let inst_clone = inst.clone();
                    let model_clone = model_name.clone();
                    let initial_progress = FetchProgress {
                        done: self.repo_bytes(&validated.repos),
                        total: inst.disk_bytes,
                        ..Default::default()
                    };

                    // Insert `Fetching` before spawning, so budgets count it immediately.
                    {
                        let mut map = self.instances.write().await;
                        map.insert(
                            inst.instance_id.clone(),
                            ManagedInstance {
                                desired: inst.clone(),
                                model_name,
                                state: InstanceState::Fetching,
                                reason: None,
                                progress: Some(initial_progress),
                                load_started: None,
                                resident_bytes: 0,
                                load_seconds: None,
                                need_bytes,
                                port: None,
                                api_key: None,
                                model_card: None,
                                started_order,
                                stop_tx: Some(stop_tx),
                                launch_tx: Some(launch_tx),
                                task: None,
                            },
                        );
                    }

                    let inst_id = inst.instance_id.clone();
                    let handle = tokio::spawn(async move {
                        sup.supervise_instance(
                            inst_clone,
                            validated,
                            model_clone,
                            need_bytes,
                            stop_rx,
                            launch_rx,
                        )
                        .await;
                    });

                    if let Some(entry) = self.instances.write().await.get_mut(&inst_id) {
                        entry.task = Some(handle);
                    }
                }
                self.downloads.set_in_use(desired_in_use);
            }
        }
    }

    /// Stops the newest active instance as `low_memory`, recording the halt.
    pub async fn stop_newest(&self, grace: Duration) -> Option<String> {
        let target = {
            let mut map = self.instances.write().await;
            let newest_id = map
                .values()
                .filter(|m| m.is_active())
                .max_by_key(|m| m.started_order)
                .map(|m| m.desired.instance_id.clone())?;

            let inst = map.get_mut(&newest_id)?;
            let start_seq = inst.desired.start_seq;
            let need_bytes = inst.need_bytes;
            let tx = inst.stop_tx.take();
            let task = inst.task.take();
            inst.state = InstanceState::Stopped;
            inst.reason = Some(InstanceReason::LowMemory);
            inst.progress = None;
            inst.port = None;
            inst.api_key = None;
            inst.model_card = None;
            (newest_id, start_seq, need_bytes, tx, task)
        };

        let (id, start_seq, need_bytes, tx, task) = target;
        eprintln!(
            "kindling: low host memory; stopping newest instance {id} (start_seq={start_seq})"
        );
        if let Some(tx) = tx {
            let _ = tx.send(Some(grace));
        }
        if let Some(h) = task {
            let _ = h.await;
        }
        self.record_halted(
            &id,
            start_seq,
            InstanceState::Stopped,
            InstanceReason::LowMemory,
            need_bytes,
        )
        .await;
        Some(id)
    }

    pub async fn stop_all(&self) {
        // Clear first, so dropping tune's guard can't restart instances.
        *self.last_desired.write().await = None;
        if let Some(tune) = self.tune.read().await.clone() {
            tune.stop().await;
        }
        let handles = {
            let mut map = self.instances.write().await;
            let mut handles = Vec::new();
            for (_, mut inst) in std::mem::take(&mut *map) {
                if let Some(tx) = inst.stop_tx.take() {
                    let grace = if inst.desired.cluster.is_some() {
                        CLUSTER_STOP_GRACE_PERIOD
                    } else {
                        STOP_GRACE_PERIOD
                    };
                    let _ = tx.send(Some(grace));
                }
                if let Some(h) = inst.task.take() {
                    handles.push(h);
                }
            }
            handles
        };
        for h in handles {
            let _ = h.await;
        }
        self.halted.write().await.clear();
        self.net_probe.lock().await.stop().await;
        *self.router.write().await = None;
        if let Some(donate) = self.donate.read().await.clone() {
            donate.stop_for_shutdown().await;
        }
        if let Some(loader) = self.loader.read().await.clone() {
            loader.stop().await;
        }
        if let Some(mentat) = self.mentat.read().await.clone() {
            mentat.stop().await;
        }
    }

    pub async fn handle_machine_revoked(&self) {
        if let Some(lend) = self.lend.get() {
            lend.set_desired(None);
        }
        self.stop_all().await;
        // Stop pinned downloads. Cached files stay on disk.
        self.downloads.apply(Some(&[]), BTreeSet::new());
        if let Some(donate) = self.donate.read().await.clone() {
            donate.cleanup_on_revoke().await;
        }
        if let Some(loader) = self.loader.read().await.clone() {
            loader.cleanup_on_revoke().await;
        }
        if let Some(mentat) = self.mentat.read().await.clone() {
            mentat.cleanup_on_revoke().await;
        }
    }

    async fn insert_terminal(
        &self,
        desired: DesiredInstance,
        model_name: String,
        state: InstanceState,
        reason: InstanceReason,
        need_bytes: Option<u64>,
    ) {
        let mut map = self.instances.write().await;
        map.insert(
            desired.instance_id.clone(),
            ManagedInstance {
                desired,
                model_name,
                state,
                reason: Some(reason),
                progress: None,
                load_started: None,
                resident_bytes: 0,
                load_seconds: None,
                need_bytes,
                port: None,
                api_key: None,
                model_card: None,
                started_order: 0,
                stop_tx: None,
                launch_tx: None,
                task: None,
            },
        );
    }

    pub(super) async fn record_halted(
        &self,
        instance_id: &str,
        start_seq: u64,
        state: InstanceState,
        reason: InstanceReason,
        need_bytes: Option<u64>,
    ) {
        let snapshot = {
            let mut guard = self.halted.write().await;
            guard.insert(
                instance_id.to_string(),
                HaltedRecord {
                    start_seq,
                    state,
                    reason,
                    need_bytes,
                },
            );
            guard.clone()
        };
        if let Ok(bytes) = serde_json::to_vec_pretty(&snapshot) {
            let _ = write_atomic(&self.paths.halted_file(), &bytes, false);
        }
    }

    async fn clear_halted(&self, instance_id: &str) {
        let snapshot = {
            let mut guard = self.halted.write().await;
            if guard.remove(instance_id).is_none() {
                return;
            }
            guard.clone()
        };
        if let Ok(bytes) = serde_json::to_vec_pretty(&snapshot) {
            let _ = write_atomic(&self.paths.halted_file(), &bytes, false);
        }
    }

    pub(super) async fn update_instance<F>(&self, instance_id: &str, f: F)
    where
        F: FnOnce(&mut ManagedInstance),
    {
        let mut map = self.instances.write().await;
        if let Some(inst) = map.get_mut(instance_id)
            && inst.stop_tx.is_some()
        {
            let previous = inst.state;
            f(inst);
            // Report readiness now, not at the next heartbeat.
            if previous != inst.state && inst.state == InstanceState::Running {
                self.sync_wake.notify_one();
            }
        }
    }
}
