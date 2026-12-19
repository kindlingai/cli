use crate::link::ActiveLink;
use crate::local_state::{LocalConfig, local_config_or_default};
use crate::machine::{MachineProbe, disk_free_bytes, host_available_bytes, probe_machine};
use crate::metrics::{MetricsStore, now_epoch_ms};
use crate::net::to_net_inventory;
use crate::paths::{Paths, read_trimmed_secret, write_atomic};
use crate::proto::{
    ErrorBody, LiveTelemetry, PersistedDesired, SyncRequest, SyncResponse, UpdateSpec,
};
use crate::supervisor::Supervisor;
use crate::ws::{WsConfig, run_ws_client};
use crate::{DAEMON_VERSION, PROTOCOL_VERSION};
use reqwest::Client;
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};
use sysinfo::System;
use tokio::sync::{Notify, watch};

const BACKOFF_SECS: [u64; 4] = [10, 20, 40, 60];
const LIVE_PROBE_TIMEOUT: Duration = Duration::from_secs(5);
const SLOW_APPLY: Duration = Duration::from_secs(30);

/// Desired generations queued and finished.
#[derive(Default)]
struct Gens {
    wanted: u64,
    applied: u64,
}

struct Applier {
    supervisor: Arc<Supervisor>,
    gens: Arc<Mutex<Gens>>,
    /// Held for the length of one apply.
    busy: Arc<tokio::sync::Mutex<()>>,
}

impl Applier {
    /// Applies off the sync loop, so heartbeats keep flowing.
    async fn run(
        self,
        client: Client,
        portal_url: String,
        mut jobs: watch::Receiver<Option<PersistedDesired>>,
        shutdown: watch::Receiver<bool>,
    ) {
        let mut replayed = false;
        while !*shutdown.borrow() {
            {
                let _busy = self.busy.lock().await;
                let job = jobs.borrow_and_update().clone();
                if let Some(job) = job {
                    self.apply(job).await;
                }
            }
            if !replayed {
                replayed = true;
                if cfg!(target_os = "linux") {
                    tokio::spawn(Arc::clone(&self.supervisor).run_lend(shutdown.clone()));
                }
                // Attach after replay: stale tunes must await Portal confirmation.
                if self.supervisor.tune_manager().await.is_none() {
                    let tune = crate::tune::TuneManager::new(
                        Arc::clone(&self.supervisor),
                        client.clone(),
                        portal_url.clone(),
                    );
                    self.supervisor.attach_tune(tune).await;
                }
            }
            if jobs.changed().await.is_err() {
                break;
            }
        }
    }

    async fn apply(&self, job: PersistedDesired) {
        let started = Instant::now();
        self.supervisor.apply_desired(job.desired).await;
        let took = started.elapsed();
        if took >= SLOW_APPLY {
            eprintln!(
                "kindling: applying generation {} took {}s",
                job.generation,
                took.as_secs()
            );
        }
        {
            let mut gens = self.gens.lock().unwrap_or_else(PoisonError::into_inner);
            // A newer or cleared job leaves this one unreported.
            if gens.wanted == job.generation {
                gens.applied = job.generation;
            }
        }
        self.supervisor.sync_wake.notify_one();
    }
}

/// Re-probes free VRAM, keeping last reading on failure/timeout.
pub async fn probe_live_device_free(
    tesserax_bin: &Path,
    paths: &Paths,
    fallback: Option<u64>,
) -> Option<u64> {
    match tokio::time::timeout(LIVE_PROBE_TIMEOUT, probe_machine(tesserax_bin, paths)).await {
        Ok(Ok(fresh)) => fresh.device_free_bytes,
        _ => fallback,
    }
}

pub(crate) fn load_persisted_desired(paths: &Paths) -> Option<PersistedDesired> {
    let raw = fs::read_to_string(paths.desired_file()).ok()?;
    serde_json::from_str(&raw).ok()
}

fn save_persisted_desired(paths: &Paths, persisted: &PersistedDesired) -> anyhow::Result<()> {
    let bytes = serde_json::to_vec_pretty(persisted)?;
    // Desired state can hold lending tunnel tokens.
    write_atomic(&paths.desired_file(), &bytes, true)
}

#[allow(clippy::too_many_arguments)]
pub async fn run_control_loop(
    client: Client,
    portal_url: String,
    paths: Paths,
    probe: MachineProbe,
    tesserax_version: String,
    supervisor: Arc<Supervisor>,
    metrics: Arc<MetricsStore>,
    active_link: ActiveLink,
    update_tx: watch::Sender<Option<UpdateSpec>>,
    shutdown: watch::Receiver<bool>,
) {
    run_control_with(
        client,
        portal_url,
        paths,
        probe,
        tesserax_version,
        supervisor,
        metrics,
        active_link,
        update_tx,
        Arc::new(Notify::new()),
        shutdown,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
pub async fn run_control_with(
    client: Client,
    portal_url: String,
    paths: Paths,
    probe: MachineProbe,
    tesserax_version: String,
    supervisor: Arc<Supervisor>,
    metrics: Arc<MetricsStore>,
    active_link: ActiveLink,
    update_tx: watch::Sender<Option<UpdateSpec>>,
    local_reload: Arc<Notify>,
    mut shutdown: watch::Receiver<bool>,
) {
    if cfg!(target_os = "linux") {
        supervisor.attach_lend(probe.inventory.backend.clone());
    }

    // Linked: replay desired.json first (offline resilience).
    let replay =
        read_trimmed_secret(&paths.token_file()).and_then(|_| load_persisted_desired(&paths));
    let gens = Arc::new(Mutex::new(Gens {
        wanted: replay.as_ref().map_or(0, |p| p.generation),
        applied: 0,
    }));
    let busy = Arc::new(tokio::sync::Mutex::new(()));
    let (jobs_tx, jobs_rx) = watch::channel(replay);
    let applier = Applier {
        supervisor: Arc::clone(&supervisor),
        gens: Arc::clone(&gens),
        busy: Arc::clone(&busy),
    };
    let applier_task = tokio::spawn(applier.run(
        client.clone(),
        portal_url.clone(),
        jobs_rx,
        shutdown.clone(),
    ));
    // Drops queued work and waits out a running apply.
    let quiesce = async || {
        jobs_tx.send_replace(None);
        *gens.lock().unwrap_or_else(PoisonError::into_inner) = Gens::default();
        drop(busy.lock().await);
    };

    let sync_url = format!("{portal_url}/api/v1/agent/sync");
    let wake_notify = &supervisor.sync_wake;
    let (ws_cfg_tx, ws_cfg_rx) = watch::channel::<Option<WsConfig>>(None);
    let ws_task = tokio::spawn(run_ws_client(
        ws_cfg_rx,
        Arc::clone(wake_notify),
        shutdown.clone(),
    ));

    loop {
        if *shutdown.borrow() {
            break;
        }

        let token = match read_trimmed_secret(&paths.token_file()) {
            Some(tok) => {
                *active_link.write().await = None;
                tok
            }
            None => {
                // Standalone mode: reconcile <state>/local.toml without contacting Portal.
                let _ = ws_cfg_tx.send(None);
                quiesce().await;
                if let Some(tune) = supervisor.tune_manager().await {
                    tune.stop().await;
                }
                *active_link.write().await = None;
                let mut last_applied: Option<LocalConfig> = None;

                loop {
                    if *shutdown.borrow() {
                        break;
                    }
                    if read_trimmed_secret(&paths.token_file()).is_some() {
                        break;
                    }
                    match local_config_or_default(&paths) {
                        Ok(cfg) => {
                            if last_applied.as_ref() != Some(&cfg) {
                                let desired = cfg.to_desired_state(
                                    probe.inventory.device_memory_bytes,
                                    probe.inventory.shares_host_memory,
                                );
                                supervisor.apply_desired(desired).await;
                                last_applied = Some(cfg);
                            }
                        }
                        Err(err) => {
                            eprintln!("kindling: failed to read local.toml: {err}");
                        }
                    }

                    if sleep_or_shutdown(Duration::from_secs(1), &mut shutdown, &local_reload).await
                    {
                        break;
                    }
                }
                continue;
            }
        };

        let mut interval_s: u64 = 10;
        let mut fail_streak: usize = 0;
        let mut last_device_free = probe.device_free_bytes;
        let mut cpu_sys: Option<System> = None;

        loop {
            if *shutdown.borrow() {
                break;
            }
            if read_trimmed_secret(&paths.token_file()).is_none() {
                let _ = ws_cfg_tx.send(None);
                if let Some(tune) = supervisor.tune_manager().await {
                    tune.stop().await;
                }
                break;
            }
            let applied_generation = gens.lock().unwrap_or_else(PoisonError::into_inner).applied;

            let pending_sync = metrics.prepare_sync_buckets(now_epoch_ms()).await;
            let (device_free, gpu_util_pct) = tokio::join!(
                probe_live_device_free(supervisor.tesserax_bin(), &paths, last_device_free),
                tokio::time::timeout(
                    LIVE_PROBE_TIMEOUT,
                    crate::gpu::telemetry_utilization(&probe.inventory.backend),
                ),
            );
            last_device_free = device_free;
            // CPU usage is a diff, so first sample is empty.
            let had_cpu_sample = cpu_sys.is_some();
            let sys = cpu_sys.get_or_insert_with(System::new);
            sys.refresh_cpu_usage();
            let cpu_util_pct =
                had_cpu_sample.then(|| sys.global_cpu_usage().round().clamp(0.0, 100.0) as u8);

            let live = LiveTelemetry {
                host_available_bytes: host_available_bytes(),
                device_free_bytes: last_device_free,
                disk_free_bytes: disk_free_bytes(paths.root()),
                weights: supervisor.cached_weights().await,
                proxy_error: supervisor.proxy_error().await,
                gpu_util_pct: gpu_util_pct.ok().flatten(),
                cpu_util_pct,
            };

            let req_body = SyncRequest {
                daemon_version: DAEMON_VERSION.to_string(),
                tesserax_version: tesserax_version.clone(),
                install_mode: paths.install_mode().as_str().to_string(),
                install_origin: Some(
                    crate::install_origin::detect_install_origin(&paths)
                        .as_str()
                        .to_string(),
                ),
                applied_generation,
                hf_token_set: read_trimmed_secret(&paths.hf_token_file()).is_some(),
                machine: probe.inventory.clone(),
                live,
                instances: supervisor.statuses().await,
                buckets: pending_sync.buckets.clone(),
                net: Some(to_net_inventory()),
                links: supervisor.link_reports().await,
                donate: supervisor.donate_status().await,
                lend: supervisor.lend_status(),
                loader: supervisor.loader_status().await,
                mentat: supervisor.mentat_status().await,
                download_inventory: Some(supervisor.download_inventory().await),
                tune: supervisor.tune_report().await,
            };

            let resp_res = client
                .post(&sync_url)
                .header("X-Protocol-Version", PROTOCOL_VERSION)
                .bearer_auth(&token)
                .json(&req_body)
                .send()
                .await;

            match resp_res {
                Ok(resp) if resp.status().is_success() => {
                    fail_streak = 0;
                    if !pending_sync.buckets.is_empty() {
                        metrics.ack_sync_buckets(&pending_sync).await;
                    }
                    match resp.json::<SyncResponse>().await {
                        Ok(sync_resp) => {
                            interval_s = sync_resp.interval_s.max(1);
                            if let Some(server_time) = sync_resp.server_time {
                                supervisor.update_server_time(server_time);
                            }
                            let next_ws = if sync_resp.ws {
                                Some(WsConfig {
                                    portal_url: portal_url.clone(),
                                    token: token.clone(),
                                })
                            } else {
                                None
                            };
                            if *ws_cfg_tx.borrow() != next_ws {
                                let _ = ws_cfg_tx.send(next_ws);
                            }
                            if *update_tx.borrow() != sync_resp.update {
                                let _ = update_tx.send(sync_resp.update);
                            }
                            let queued = gens.lock().unwrap_or_else(PoisonError::into_inner).wanted;
                            // The portal resends until the apply is reported.
                            if let Some(desired) = sync_resp.desired
                                && queued != sync_resp.generation
                            {
                                let persisted = PersistedDesired {
                                    generation: sync_resp.generation,
                                    desired,
                                };
                                match save_persisted_desired(&paths, &persisted) {
                                    Ok(()) => {
                                        gens.lock()
                                            .unwrap_or_else(PoisonError::into_inner)
                                            .wanted = persisted.generation;
                                        jobs_tx.send_replace(Some(persisted));
                                    }
                                    Err(err) => {
                                        // Apply desired even if desired.json cannot be written
                                        // (e.g. ENOSPC), so remote stops, loader teardown, and
                                        // `remove_weights` can free space and recover the node.
                                        eprintln!(
                                            "kindling: failed to persist desired.json: {err}; applying in memory"
                                        );
                                        supervisor.apply_desired(desired).await;
                                        if save_persisted_desired(&paths, &persisted).is_ok() {
                                            applied_generation = sync_resp.generation;
                                        }
                                    }
                                }
                            }
                        }
                        Err(err) => {
                            eprintln!("kindling: failed to decode sync response: {err}");
                        }
                    }

                    if sleep_or_shutdown_multi(
                        Duration::from_secs(interval_s),
                        &mut shutdown,
                        wake_notify,
                        &local_reload,
                    )
                    .await
                    {
                        break;
                    }
                }
                Ok(resp) if resp.status().as_u16() == 401 => {
                    let is_revoked = resp
                        .json::<ErrorBody>()
                        .await
                        .is_ok_and(|e| e.error == "machine_revoked");
                    if is_revoked {
                        eprintln!(
                            "kindling: machine was revoked by portal; stopping instances and clearing credentials"
                        );
                        let _ = ws_cfg_tx.send(None);
                        quiesce().await;
                        supervisor.handle_machine_revoked().await;
                        let _ = fs::remove_file(paths.token_file());
                        let _ = fs::remove_file(paths.machine_id_file());
                        let _ = fs::remove_file(paths.desired_file());
                        let _ = fs::remove_file(paths.halted_file());
                        break;
                    }
                    if fail_streak == 0 {
                        eprintln!("kindling: sync returned HTTP 401; retrying");
                    }
                    let delay = BACKOFF_SECS[fail_streak.min(BACKOFF_SECS.len() - 1)];
                    fail_streak = fail_streak.saturating_add(1);
                    if sleep_or_shutdown_multi(
                        Duration::from_secs(delay),
                        &mut shutdown,
                        wake_notify,
                        &local_reload,
                    )
                    .await
                    {
                        break;
                    }
                }
                Ok(resp) => {
                    let status = resp.status().as_u16();
                    let body = resp.text().await.unwrap_or_default();
                    let snippet = body.trim();
                    if snippet.is_empty() {
                        eprintln!("kindling: sync returned HTTP {status}");
                    } else {
                        let truncated: String = snippet.chars().take(200).collect();
                        eprintln!("kindling: sync returned HTTP {status}: {truncated}");
                    }
                    let delay = BACKOFF_SECS[fail_streak.min(BACKOFF_SECS.len() - 1)];
                    fail_streak = fail_streak.saturating_add(1);
                    if sleep_or_shutdown_multi(
                        Duration::from_secs(delay),
                        &mut shutdown,
                        wake_notify,
                        &local_reload,
                    )
                    .await
                    {
                        break;
                    }
                }
                Err(err) => {
                    eprintln!("kindling: sync request failed: {err}");
                    let delay = BACKOFF_SECS[fail_streak.min(BACKOFF_SECS.len() - 1)];
                    fail_streak = fail_streak.saturating_add(1);
                    if sleep_or_shutdown_multi(
                        Duration::from_secs(delay),
                        &mut shutdown,
                        wake_notify,
                        &local_reload,
                    )
                    .await
                    {
                        break;
                    }
                }
            }
        }
    }

    let _ = ws_cfg_tx.send(None);
    let _ = ws_task.await;
    drop(jobs_tx);
    let _ = applier_task.await;
}

async fn sleep_or_shutdown(
    dur: Duration,
    shutdown: &mut watch::Receiver<bool>,
    wake: &Notify,
) -> bool {
    tokio::select! {
        _ = tokio::time::sleep(dur) => false,
        _ = wake.notified() => false,
        _ = shutdown.changed() => *shutdown.borrow(),
    }
}

async fn sleep_or_shutdown_multi(
    dur: Duration,
    shutdown: &mut watch::Receiver<bool>,
    wake_a: &Notify,
    wake_b: &Notify,
) -> bool {
    tokio::select! {
        _ = tokio::time::sleep(dur) => false,
        _ = wake_a.notified() => false,
        _ = wake_b.notified() => false,
        _ = shutdown.changed() => *shutdown.borrow(),
    }
}
