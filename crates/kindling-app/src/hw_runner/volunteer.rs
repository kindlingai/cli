use super::*;

/// Verify, gate, run (Docker/Metal/K8s), handle preemption, upload.
#[allow(clippy::too_many_arguments)]
async fn execute_claimed_lease(
    lease: &HwLease,
    executor: ExecutorKind,
    device: &HardwareDeviceProfile,
    args: &HwRunnerArgs,
    hw_client: &CampfireHwClient,
    gate: &mut PauseGate,
    work_root: &Path,
    cache_dir: &Path,
) -> Result<JobOutcome> {
    if !ALLOWED_SUITES.contains(&lease.suite.as_str()) {
        hw_client
            .release_lease(
                &lease.lease_id,
                "error",
                &format!("unsupported suite: {}", lease.suite),
            )
            .await?;
        bail!("refusing non-allowlisted suite `{}`", lease.suite);
    }
    if let Err(err) = validate_commit_sha(&lease.sha) {
        hw_client
            .release_lease(&lease.lease_id, "error", "invalid sha")
            .await?;
        return Err(err);
    }

    let safe_id = sanitize_name_token(&lease.lease_id, 40);
    let job_dir = work_root.join(format!("job_{safe_id}"));
    let out_dir = job_dir.join("out");
    let log_path = job_dir.join("job.log");
    fs::create_dir_all(&out_dir)?;

    let poll_interval = Duration::from_secs(args.poll_secs.max(1));
    let hb_secs = lease
        .heartbeat_interval_s
        .filter(|&s| s > 0 && s < args.heartbeat_secs)
        .unwrap_or(args.heartbeat_secs)
        .max(1);
    let heartbeat_interval = Duration::from_secs(hb_secs);
    let job_timeout = Duration::from_secs(args.job_timeout_secs.max(1));

    let artifact = lease.artifact.as_ref();
    let image_id = lease
        .image
        .clone()
        .or_else(|| artifact.and_then(|a| a.digest.clone()))
        .unwrap_or_else(|| format!("{}:{}", executor.as_str(), lease.sha));

    // Re-check pause-gate right before launching GPU work.
    let pre_eval = gate.evaluate().await;
    if pre_eval.holding_pause {
        hw_client
            .release_lease(&lease.lease_id, "preempted_by_owner", &pre_eval.reason)
            .await?;
        let _ = fs::remove_dir_all(&job_dir);
        return Ok(JobOutcome::Preempted {
            reason: pre_eval.reason,
        });
    }

    let outcome = match executor {
        ExecutorKind::Docker => {
            let Some(art) = artifact else {
                hw_client
                    .release_lease(&lease.lease_id, "error", "missing OCI artifact")
                    .await?;
                bail!("docker executor requires lease artifact");
            };
            let (Some(img), Some(dig)) = (art.image.as_deref(), art.digest.as_deref()) else {
                hw_client
                    .release_lease(&lease.lease_id, "error", "missing OCI image or digest")
                    .await?;
                bail!("docker executor requires artifact.image and artifact.digest");
            };
            let image_ref = match prepare_docker_image(img, dig).await {
                Ok(r) => r,
                Err(err) => {
                    hw_client
                        .release_lease(&lease.lease_id, "error", &err.to_string())
                        .await?;
                    let _ = fs::remove_dir_all(&job_dir);
                    return Err(err);
                }
            };
            let weights_dir = cache_dir.join("weights");
            if suite_needs_network(&lease.suite) {
                fs::create_dir_all(&weights_dir)?;
            }
            let container_name = format!("campfire-hw-{safe_id}");
            let docker_cfg = DockerJobConfig {
                container_name: container_name.clone(),
                backend: device.backend.clone(),
                gpu_spec: device.gpu_spec.clone(),
                suite: lease.suite.clone(),
                image_ref,
                out_dir: out_dir.clone(),
                weights_cache_dir: weights_dir,
            };
            let docker_args = build_docker_run_args(&docker_cfg);
            let log_file = fs::File::create(&log_path)?;
            let log_err = log_file.try_clone()?;
            let mut child = Command::new("docker")
                .args(&docker_args)
                .env_remove("CAMPFIRE_KEY")
                .env_remove("EXLR8ENC_KEY")
                .env_remove("CAMPFIRE_KEY_FILE")
                .stdin(Stdio::null())
                .stdout(Stdio::from(log_file))
                .stderr(Stdio::from(log_err))
                .spawn()
                .context("failed to spawn `docker run`")?;

            supervise_child_process(
                &mut child,
                Some(&container_name),
                &lease.lease_id,
                Some(hw_client),
                gate,
                poll_interval,
                heartbeat_interval,
                job_timeout,
            )
            .await?
        }
        ExecutorKind::Metal => {
            let bundle_dir = if let Some(local) = artifact.and_then(|a| a.local_bundle_dir.as_ref())
            {
                local.clone()
            } else if let Some(art) = artifact
                && art.kind.as_deref() == Some("oci_bundle")
                && let (Some(img), Some(dig)) = (art.image.as_deref(), art.digest.as_deref())
            {
                prepare_oci_bundle(&hw_client.client, img, dig, cache_dir).await?
            } else if let Some(art) = artifact
                && let (Some(url), Some(sha)) =
                    (art.archive_url.as_deref(), art.archive_sha256.as_deref())
            {
                let extracted = job_dir.join("bundle");
                download_and_extract(&hw_client.client, url, sha, &extracted).await?;
                extracted
            } else {
                hw_client
                    .release_lease(&lease.lease_id, "error", "missing native bundle artifact")
                    .await?;
                let _ = fs::remove_dir_all(&job_dir);
                bail!(
                    "native Metal executor requires an oci_bundle, archive_url, or local_bundle_dir"
                );
            };

            run_native_metal_bundle(
                &bundle_dir,
                &lease.suite,
                &image_id,
                &out_dir,
                &log_path,
                &lease.lease_id,
                Some(hw_client),
                gate,
                poll_interval,
                heartbeat_interval,
                job_timeout,
            )
            .await?
        }
        ExecutorKind::K8s => {
            let Some(art) = artifact else {
                hw_client
                    .release_lease(&lease.lease_id, "error", "missing OCI artifact")
                    .await?;
                bail!("k8s executor requires lease artifact");
            };
            let (Some(img), Some(dig)) = (art.image.as_deref(), art.digest.as_deref()) else {
                hw_client
                    .release_lease(&lease.lease_id, "error", "missing OCI image or digest")
                    .await?;
                bail!("k8s executor requires artifact.image and artifact.digest");
            };
            validate_oci_digest(dig)?;
            let gpu_res = args
                .k8s_gpu_resource
                .clone()
                .or_else(|| default_k8s_gpu_resource(&device.backend).map(str::to_string));
            let tol_key = args.k8s_toleration_key.clone().or_else(|| gpu_res.clone());
            let node = args
                .k8s_node
                .clone()
                .or_else(|| std::env::var("K8S_NODE").ok())
                .or_else(|| std::env::var("NODE_NAME").ok())
                .filter(|s| !s.trim().is_empty());

            let k8s_cfg = K8sJobConfig {
                job_name: format!("campfire-hw-{safe_id}"),
                namespace: resolve_k8s_namespace(args.k8s_namespace.as_deref()),
                backend: device.backend.clone(),
                suite: lease.suite.clone(),
                image_ref: format!("{img}@{dig}"),
                image_id: image_id.clone(),
                node,
                gpu_resource: gpu_res,
                toleration_key: tol_key,
                image_pull_secret: args.k8s_image_pull_secret.clone(),
                cpu_limit: args.k8s_cpu_limit.clone(),
                mem_limit: args.k8s_mem_limit.clone(),
                active_deadline_secs: args.job_timeout_secs,
            };

            execute_k8s_job(
                &k8s_cfg,
                &job_dir,
                &out_dir,
                &log_path,
                &lease.lease_id,
                hw_client,
                gate,
                poll_interval,
                heartbeat_interval,
                job_timeout,
            )
            .await?
        }
    };

    match &outcome {
        JobOutcome::Preempted { reason } => {
            hw_client
                .release_lease(&lease.lease_id, "preempted_by_owner", reason)
                .await?;
        }
        JobOutcome::Cancelled { .. } => {}
        JobOutcome::ImagePullFailed { detail } => {
            hw_client
                .release_lease(&lease.lease_id, "image_pull_failed", detail)
                .await?;
        }
        JobOutcome::Timeout { detail } => {
            let result_val = assemble_result_json(
                &out_dir.join("result.json"),
                &out_dir.join("cases.jsonl"),
                &log_path,
                lease,
                &image_id,
                device,
                124,
                args.job_timeout_secs * 1000,
            );
            let _ = hw_client.upload_result(&lease.lease_id, &result_val).await;
            eprintln!(
                "kindling campfire hw: lease {} timed out ({detail})",
                lease.lease_id
            );
        }
        JobOutcome::Finished {
            exit_code,
            duration_ms,
        } => {
            let result_val = assemble_result_json(
                &out_dir.join("result.json"),
                &out_dir.join("cases.jsonl"),
                &log_path,
                lease,
                &image_id,
                device,
                *exit_code,
                *duration_ms,
            );
            hw_client
                .upload_result(&lease.lease_id, &result_val)
                .await?;
        }
    }

    let _ = fs::remove_dir_all(&job_dir);
    Ok(outcome)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CycleOutcome {
    Busy(String),
    NoWork,
    Executed(JobOutcome),
}

/// Runs a single register -> evaluate pause-gate -> claim -> execute -> upload/release cycle.
#[allow(clippy::too_many_arguments)]
pub async fn run_single_volunteer_cycle(
    device_id: &str,
    suites: &[String],
    executor: ExecutorKind,
    device: &HardwareDeviceProfile,
    args: &HwRunnerArgs,
    hw_client: &CampfireHwClient,
    gate: &mut PauseGate,
    work_root: &Path,
    cache_dir: &Path,
) -> Result<CycleOutcome> {
    let eval: PauseEvaluation = gate.evaluate().await;
    let telemetry = HwTelemetry {
        gpu_util_pct: eval.gpu_util_pct,
        vram_used_mib: eval.vram_used_mib,
    };
    if eval.holding_pause {
        let _ = hw_client
            .send_ping(device_id, "busy_local", &eval.reason, &telemetry)
            .await;
        return Ok(CycleOutcome::Busy(eval.reason));
    }

    let req_id = format!(
        "req-{}-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0),
        std::process::id()
    );
    let (maybe_lease, _retry_after) = hw_client
        .claim_unit(device_id, suites, executor, &req_id)
        .await?;
    let Some(lease) = maybe_lease else {
        return Ok(CycleOutcome::NoWork);
    };

    let _ = hw_client
        .send_ping(
            device_id,
            "running",
            &format!("lease:{}:{}", lease.lease_id, lease.suite),
            &telemetry,
        )
        .await;

    let outcome = execute_claimed_lease(
        &lease, executor, device, args, hw_client, gate, work_root, cache_dir,
    )
    .await?;
    Ok(CycleOutcome::Executed(outcome))
}

/// SIGTERM listener. Never fires on Windows (Ctrl-C stops).
struct SigTerm(#[cfg(unix)] tokio::signal::unix::Signal);

impl SigTerm {
    fn install() -> Result<Self> {
        #[cfg(unix)]
        {
            let sig = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .context("failed to install SIGTERM handler")?;
            Ok(Self(sig))
        }
        #[cfg(not(unix))]
        Ok(Self())
    }

    async fn recv(&mut self) {
        #[cfg(unix)]
        self.0.recv().await;
        #[cfg(not(unix))]
        std::future::pending::<()>().await;
    }
}

pub(crate) async fn run_campfire_hw(paths: &Paths, args: HwRunnerArgs) -> Result<()> {
    // Offline probe mode: requires ZERO auth and ZERO network.
    if args.probe {
        let report = probe_hardware_offline(&args).await?;
        if args.json {
            println!("{}", serde_json::to_string_pretty(&report)?);
        } else {
            println!("{}", format_probe_report(&report));
        }
        return Ok(());
    }

    let suites = validate_suites_csv(&args.suites)?;
    let on_error = ErrorPolicy::parse(&args.on_error)?;
    let device = detect_hardware_profile(&args.backend, args.gpu.as_deref())?;
    let available = detect_available_executors(&device.os, &device.backend);
    let executor = resolve_executor(&args.executor, &device.os, &device.backend, &available)?;

    if executor == ExecutorKind::Docker && !command_in_path("docker") {
        bail!("--executor docker requires `docker` in PATH");
    }
    if executor == ExecutorKind::K8s && !command_in_path("kubectl") {
        bail!("--executor k8s requires `kubectl` in PATH");
    }

    let url = args
        .url
        .as_deref()
        .map(|u| u.trim_end_matches('/').to_string())
        .unwrap_or_else(default_campfire_url);
    let client = Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .context("failed to build HTTP client")?;
    let resolved_key = resolve_campfire_key(args.key_file.as_deref(), &url, paths, &client).await?;
    let hw_client = CampfireHwClient::new(url, resolved_key.key, client);

    let rules = build_pause_rules(&args, &device.backend)?;
    let mut gate = PauseGate::new(
        rules,
        PauseConfig {
            backend: device.backend.clone(),
            idle_dwell: Duration::from_secs(args.pause_idle_secs),
            busy_sustain: Duration::from_secs(args.busy_sustain_secs),
            on_error,
            start_paused: false,
            probe_timeout: Duration::from_secs(3),
        },
    );

    let initial = gate.evaluate().await;
    let init_telemetry = HwTelemetry {
        gpu_util_pct: initial.gpu_util_pct,
        vram_used_mib: initial.vram_used_mib,
    };
    let (device_id, srv_class) = hw_client
        .register_device(
            &device,
            if initial.holding_pause {
                "busy_local"
            } else {
                "idle"
            },
            &initial.reason,
            &init_telemetry,
        )
        .await?;
    eprintln!(
        "kindling campfire hw: registered device {device_id} ({srv_class}, executor={})",
        executor.as_str()
    );

    let campfire_dir = paths.root().join("campfire");
    let work_root = campfire_dir.join("hw-work");
    let cache_dir = args
        .cache_dir
        .clone()
        .unwrap_or_else(|| campfire_dir.join("hw-cache"));
    let pid_file = campfire_dir.join("hw.pid");
    fs::create_dir_all(&work_root)?;
    fs::create_dir_all(&cache_dir)?;
    let _ = write_atomic(
        &pid_file,
        format!("{}\n", std::process::id()).as_bytes(),
        false,
    );

    let watch_mode = args.watch && !args.once;
    let poll_sleep = Duration::from_secs(args.poll_secs.max(1));

    let mut sigterm = SigTerm::install()?;

    loop {
        let cycle = tokio::select! {
            res = run_single_volunteer_cycle(
                &device_id,
                &suites,
                executor,
                &device,
                &args,
                &hw_client,
                &mut gate,
                &work_root,
                &cache_dir,
            ) => res,
            _ = tokio::signal::ctrl_c() => {
                eprintln!("kindling campfire hw: shutting down");
                break;
            }
            _ = sigterm.recv() => {
                eprintln!("kindling campfire hw: shutting down");
                break;
            }
        };

        match cycle {
            Ok(CycleOutcome::Busy(reason)) => {
                eprintln!("kindling campfire hw: paused ({reason})");
                if !watch_mode {
                    break;
                }
            }
            Ok(CycleOutcome::NoWork) => {
                if !watch_mode {
                    eprintln!("kindling campfire hw: no open test units for {srv_class}");
                    break;
                }
            }
            Ok(CycleOutcome::Executed(outcome)) => {
                eprintln!("kindling campfire hw: job finished ({outcome:?})");
                if !watch_mode {
                    break;
                }
            }
            Err(err) => {
                eprintln!("kindling campfire hw: cycle error: {err}");
                if !watch_mode {
                    let _ = fs::remove_file(&pid_file);
                    return Err(err);
                }
            }
        }

        tokio::select! {
            _ = tokio::time::sleep(poll_sleep) => {}
            _ = tokio::signal::ctrl_c() => break,
            _ = sigterm.recv() => break,
        }
    }

    let _ = fs::remove_file(&pid_file);
    Ok(())
}
