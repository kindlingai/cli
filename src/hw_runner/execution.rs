use super::*;

/// Runs a Metal test in a temp dir, watching heartbeat/timeout/preemption.
#[allow(clippy::too_many_arguments)]
pub async fn run_native_metal_bundle(
    bundle_dir: &Path,
    suite: &str,
    image_id: &str,
    out_dir: &Path,
    log_path: &Path,
    lease_id: &str,
    hw_client: Option<&CampfireHwClient>,
    gate: &mut PauseGate,
    poll_interval: Duration,
    heartbeat_interval: Duration,
    job_timeout: Duration,
) -> Result<JobOutcome> {
    let entrypoint = {
        let primary = bundle_dir.join("tools/scripts/hwtest-run.sh");
        let alt = bundle_dir.join("run.sh");
        if primary.is_file() {
            primary
        } else if alt.is_file() {
            alt
        } else {
            bail!(
                "native bundle {} missing tools/scripts/hwtest-run.sh or run.sh",
                bundle_dir.display()
            );
        }
    };

    fs::create_dir_all(out_dir)?;
    let log_file = fs::File::create(log_path)?;
    let log_err = log_file.try_clone()?;

    let mut cmd = Command::new("/bin/sh");
    cmd.arg(&entrypoint)
        .arg(suite)
        .current_dir(bundle_dir)
        .env_remove("CI")
        .env_remove("CAMPFIRE_KEY")
        .env_remove("EXLR8ENC_KEY")
        .env_remove("CAMPFIRE_KEY_FILE")
        .env("TERN_TSP", "0")
        .env("HWTEST_ROOT", bundle_dir)
        .env("HWTEST_OUT", out_dir)
        .env("HWTEST_IMAGE", image_id)
        .env("TESSERA_REQUIRE_GPU", "metal")
        .env("TESSERA_CASES_REPORT", out_dir.join("cases.jsonl"))
        .stdin(Stdio::null())
        .stdout(Stdio::from(log_file))
        .stderr(Stdio::from(log_err));

    let mut child = cmd
        .spawn()
        .with_context(|| format!("failed to spawn {}", entrypoint.display()))?;

    supervise_child_process(
        &mut child,
        None,
        lease_id,
        hw_client,
        gate,
        poll_interval,
        heartbeat_interval,
        job_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn supervise_child_process(
    child: &mut tokio::process::Child,
    docker_container: Option<&str>,
    lease_id: &str,
    hw_client: Option<&CampfireHwClient>,
    gate: &mut PauseGate,
    poll_interval: Duration,
    heartbeat_interval: Duration,
    job_timeout: Duration,
) -> Result<JobOutcome> {
    let start = Instant::now();
    let mut last_hb = Instant::now();
    gate.reset_preempt_timer();

    let mut ticker = tokio::time::interval(poll_interval.max(Duration::from_millis(50)));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            status = child.wait() => {
                let st = status.context("failed waiting for hw test process")?;
                return Ok(JobOutcome::Finished {
                    exit_code: st.code().unwrap_or(1),
                    duration_ms: start.elapsed().as_millis() as u64,
                });
            }
            _ = ticker.tick() => {
                if start.elapsed() >= job_timeout {
                    stop_docker_if_set(docker_container).await;
                    terminate_child_with_grace(child, Duration::from_secs(5)).await;
                    return Ok(JobOutcome::Timeout {
                        detail: format!("job exceeded {}s", job_timeout.as_secs()),
                    });
                }

                let eval = gate.evaluate().await;
                let telemetry = HwTelemetry {
                    gpu_util_pct: eval.gpu_util_pct,
                    vram_used_mib: eval.vram_used_mib,
                };

                if let Some(client) = hw_client
                    && last_hb.elapsed() >= heartbeat_interval
                {
                    let hb_status = client.send_heartbeat(lease_id, &telemetry).await;
                    last_hb = Instant::now();
                    if hb_status == "cancelled" || hb_status == "expired" {
                        stop_docker_if_set(docker_container).await;
                        terminate_child_with_grace(child, Duration::from_secs(5)).await;
                        return Ok(JobOutcome::Cancelled {
                            detail: format!("heartbeat:{hb_status}"),
                        });
                    }
                }

                if gate.should_preempt() {
                    stop_docker_if_set(docker_container).await;
                    terminate_child_with_grace(child, Duration::from_secs(5)).await;
                    return Ok(JobOutcome::Preempted {
                        reason: eval.reason,
                    });
                }
            }
        }
    }
}

async fn stop_docker_if_set(container: Option<&str>) {
    if let Some(name) = container {
        let _ = Command::new("docker")
            .args(["rm", "-f", name])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;
    }
}

pub(super) async fn prepare_docker_image(image: &str, digest: &str) -> Result<String> {
    validate_oci_digest(digest)?;
    let image_ref = format!("{image}@{digest}");
    let pull = Command::new("docker")
        .args(["pull", "-q", &image_ref])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .await
        .context("failed to execute `docker pull`")?;
    if !pull.status.success() {
        bail!(
            "docker pull failed for {image_ref}: {}",
            String::from_utf8_lossy(&pull.stderr).trim()
        );
    }
    let inspect = Command::new("docker")
        .args([
            "image",
            "inspect",
            "--format",
            "{{join .RepoDigests \" \"}}",
            &image_ref,
        ])
        .stdin(Stdio::null())
        .output()
        .await
        .context("failed to execute `docker image inspect`")?;
    let digests = String::from_utf8_lossy(&inspect.stdout);
    if !digests.contains(digest) {
        bail!("OCI digest verification failed for {image_ref}");
    }
    Ok(image_ref)
}

pub(super) async fn download_and_extract(
    client: &Client,
    url: &str,
    expected_sha256: &str,
    dest_dir: &Path,
) -> Result<()> {
    let resp = client
        .get(url)
        .send()
        .await
        .with_context(|| format!("GET {url} failed"))?;
    if !resp.status().is_success() {
        bail!("download {url} returned HTTP {}", resp.status().as_u16());
    }
    let bytes = resp.bytes().await?;
    let got_sha = sha256_hex(&bytes);
    let clean_expected = expected_sha256
        .strip_prefix("sha256:")
        .unwrap_or(expected_sha256);
    if !got_sha.eq_ignore_ascii_case(clean_expected) {
        bail!("SHA-256 mismatch for {url} (want={clean_expected}, got={got_sha})");
    }

    fs::create_dir_all(dest_dir)?;
    let decoder = GzDecoder::new(&bytes[..]);
    let mut archive = Archive::new(decoder);
    for entry in archive.entries()? {
        let mut entry = entry?;
        let rel = entry.path()?.into_owned();
        if rel.is_absolute()
            || rel
                .components()
                .any(|c| matches!(c, Component::ParentDir | Component::RootDir))
        {
            bail!("unsafe archive entry path: {}", rel.display());
        }
        let target = dest_dir.join(&rel);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        entry.unpack(&target)?;
    }
    Ok(())
}

pub(super) async fn prepare_oci_bundle(
    client: &Client,
    image: &str,
    digest: &str,
    cache_dir: &Path,
) -> Result<PathBuf> {
    let hex = validate_oci_digest(digest)?;
    let bundle_dir = cache_dir.join("bundles").join(hex);
    if bundle_dir.join(".verified").is_file() {
        return Ok(bundle_dir);
    }

    let Some((reg, repo_path)) = image.split_once('/') else {
        bail!("invalid OCI bundle image ref `{image}`");
    };
    let reg_base = std::env::var("OCI_REGISTRY_BASE")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("https://{reg}"));

    let token_url = format!("{reg_base}/token?scope=repository:{repo_path}:pull");
    let bearer = match client.get(&token_url).send().await {
        Ok(r) if r.status().is_success() => r.json::<Value>().await.ok().and_then(|v| {
            v.get("token")
                .or_else(|| v.get("access_token"))
                .and_then(Value::as_str)
                .map(str::to_string)
        }),
        _ => None,
    };

    let man_url = format!("{reg_base}/v2/{repo_path}/manifests/{digest}");
    let mut man_req = client.get(&man_url).header(
        "Accept",
        "application/vnd.oci.image.manifest.v1+json, application/vnd.oci.artifact.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json",
    );
    if let Some(ref tok) = bearer {
        man_req = man_req.bearer_auth(tok);
    }
    let man_resp = man_req.send().await?;
    if !man_resp.status().is_success() {
        bail!(
            "OCI bundle manifest fetch failed (HTTP {})",
            man_resp.status().as_u16()
        );
    }
    let man_bytes = man_resp.bytes().await?;
    let got_man = format!("sha256:{}", sha256_hex(&man_bytes));
    if got_man != digest {
        bail!("OCI bundle manifest SHA-256 mismatch (want={digest}, got={got_man})");
    }
    let man_json: Value = serde_json::from_slice(&man_bytes)?;
    let layers = man_json
        .get("layers")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("OCI bundle manifest missing layers"))?;
    let layer_digest = layers
        .iter()
        .find(|l| {
            l.get("mediaType").and_then(Value::as_str)
                == Some("application/vnd.kindling.hwtest.bundle.v1+tar+gzip")
        })
        .or_else(|| layers.first())
        .and_then(|l| l.get("digest"))
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("OCI bundle manifest missing layer digest"))?;
    validate_oci_digest(layer_digest)?;

    let blob_url = format!("{reg_base}/v2/{repo_path}/blobs/{layer_digest}");
    let mut blob_req = client.get(&blob_url);
    if let Some(ref tok) = bearer {
        blob_req = blob_req.bearer_auth(tok);
    }
    let blob_resp = blob_req.send().await?;
    if !blob_resp.status().is_success() {
        bail!(
            "OCI bundle blob fetch failed (HTTP {})",
            blob_resp.status().as_u16()
        );
    }
    let blob_bytes = blob_resp.bytes().await?;
    let got_blob = format!("sha256:{}", sha256_hex(&blob_bytes));
    if got_blob != layer_digest {
        bail!("OCI bundle blob SHA-256 mismatch (want={layer_digest}, got={got_blob})");
    }

    let tmp_dir = cache_dir
        .join("bundles")
        .join(format!(".tmp-{hex}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp_dir);
    fs::create_dir_all(&tmp_dir)?;
    let decoder = GzDecoder::new(&blob_bytes[..]);
    let mut archive = Archive::new(decoder);
    for entry in archive.entries()? {
        let mut entry = entry?;
        let rel = entry.path()?.into_owned();
        if rel.is_absolute()
            || rel
                .components()
                .any(|c| matches!(c, Component::ParentDir | Component::RootDir))
        {
            let _ = fs::remove_dir_all(&tmp_dir);
            bail!("unsafe path in OCI bundle: {}", rel.display());
        }
        let target = tmp_dir.join(&rel);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        entry.unpack(&target)?;
    }
    fs::write(tmp_dir.join(".verified"), b"ok\n")?;
    let _ = fs::remove_dir_all(&bundle_dir);
    fs::rename(&tmp_dir, &bundle_dir)?;
    Ok(bundle_dir)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn execute_k8s_job(
    k8s_cfg: &K8sJobConfig,
    job_dir: &Path,
    out_dir: &Path,
    log_path: &Path,
    lease_id: &str,
    hw_client: &CampfireHwClient,
    gate: &mut PauseGate,
    poll_interval: Duration,
    heartbeat_interval: Duration,
    job_timeout: Duration,
) -> Result<JobOutcome> {
    let manifest = build_k8s_job_manifest(k8s_cfg);
    let manifest_path = job_dir.join("job.json");
    fs::write(&manifest_path, serde_json::to_vec_pretty(&manifest)?)?;

    // Clean any stale job with the same name, then apply.
    delete_k8s_job(&k8s_cfg.namespace, &k8s_cfg.job_name).await;
    let apply = Command::new("kubectl")
        .args([
            "-n",
            &k8s_cfg.namespace,
            "apply",
            "-f",
            &manifest_path.display().to_string(),
        ])
        .stdin(Stdio::null())
        .output()
        .await
        .context("failed to execute `kubectl apply`")?;
    if !apply.status.success() {
        bail!(
            "kubectl apply failed: {}",
            String::from_utf8_lossy(&apply.stderr).trim()
        );
    }

    let start = Instant::now();
    let mut last_hb = Instant::now();
    gate.reset_preempt_timer();
    let step_sleep = poll_interval.max(Duration::from_secs(1));

    let outcome = loop {
        if start.elapsed() >= job_timeout {
            delete_k8s_job(&k8s_cfg.namespace, &k8s_cfg.job_name).await;
            break JobOutcome::Timeout {
                detail: format!("k8s job exceeded {}s", job_timeout.as_secs()),
            };
        }

        let eval = gate.evaluate().await;
        let telemetry = HwTelemetry {
            gpu_util_pct: eval.gpu_util_pct,
            vram_used_mib: eval.vram_used_mib,
        };
        if last_hb.elapsed() >= heartbeat_interval {
            let hb_st = hw_client.send_heartbeat(lease_id, &telemetry).await;
            last_hb = Instant::now();
            if hb_st == "cancelled" || hb_st == "expired" {
                delete_k8s_job(&k8s_cfg.namespace, &k8s_cfg.job_name).await;
                break JobOutcome::Cancelled {
                    detail: format!("heartbeat:{hb_st}"),
                };
            }
        }
        if gate.should_preempt() {
            delete_k8s_job(&k8s_cfg.namespace, &k8s_cfg.job_name).await;
            break JobOutcome::Preempted {
                reason: eval.reason,
            };
        }

        let get_out = Command::new("kubectl")
            .args([
                "-n",
                &k8s_cfg.namespace,
                "get",
                "job",
                &k8s_cfg.job_name,
                "-o",
                "json",
            ])
            .stdin(Stdio::null())
            .output()
            .await;

        if let Ok(out) = get_out
            && out.status.success()
            && let Ok(val) = serde_json::from_slice::<Value>(&out.stdout)
        {
            let succeeded = val
                .pointer("/status/succeeded")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let failed = val
                .pointer("/status/failed")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            if succeeded > 0 || failed > 0 {
                // Collect logs & extract result markers before deleting Job.
                let logs_out = Command::new("kubectl")
                    .args([
                        "-n",
                        &k8s_cfg.namespace,
                        "logs",
                        &format!("job/{}", k8s_cfg.job_name),
                        "-c",
                        "hwtest",
                    ])
                    .stdin(Stdio::null())
                    .output()
                    .await;
                if let Ok(lout) = logs_out {
                    let raw = String::from_utf8_lossy(&lout.stdout);
                    let (res_json, clean_log) = extract_k8s_result_markers(&raw);
                    let _ = fs::write(log_path, clean_log.as_bytes());
                    if let Some(rj) = res_json {
                        let _ = fs::write(out_dir.join("result.json"), rj.as_bytes());
                    }
                }
                delete_k8s_job(&k8s_cfg.namespace, &k8s_cfg.job_name).await;
                break JobOutcome::Finished {
                    exit_code: if succeeded > 0 { 0 } else { 1 },
                    duration_ms: start.elapsed().as_millis() as u64,
                };
            }
        }

        // Check pod waiting reason for immediate InvalidImageName failure.
        if let Ok(pod_out) = Command::new("kubectl")
            .args([
                "-n",
                &k8s_cfg.namespace,
                "get",
                "pods",
                "-l",
                &format!("job-name={}", k8s_cfg.job_name),
                "-o",
                "jsonpath={.items[0].status.containerStatuses[0].state.waiting.reason}",
            ])
            .stdin(Stdio::null())
            .output()
            .await
            && pod_out.status.success()
        {
            let reason = String::from_utf8_lossy(&pod_out.stdout).trim().to_string();
            if reason == "InvalidImageName" {
                delete_k8s_job(&k8s_cfg.namespace, &k8s_cfg.job_name).await;
                break JobOutcome::ImagePullFailed { detail: reason };
            }
        }

        tokio::time::sleep(step_sleep).await;
    };

    Ok(outcome)
}

async fn delete_k8s_job(namespace: &str, job_name: &str) {
    let _ = Command::new("kubectl")
        .args([
            "-n",
            namespace,
            "delete",
            "job",
            job_name,
            "--ignore-not-found=true",
            "--propagation-policy=Background",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await;
}

pub(super) fn resolve_k8s_namespace(explicit: Option<&str>) -> String {
    if let Some(ns) = explicit.map(str::trim).filter(|s| !s.is_empty()) {
        return ns.to_string();
    }
    if let Ok(env_ns) = std::env::var("K8S_NAMESPACE")
        && !env_ns.trim().is_empty()
    {
        return env_ns.trim().to_string();
    }
    if let Ok(sa_ns) = fs::read_to_string("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
        && !sa_ns.trim().is_empty()
    {
        return sa_ns.trim().to_string();
    }
    "campfire-hw".to_string()
}
