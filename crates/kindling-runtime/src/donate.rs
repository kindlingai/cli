use crate::PROTOCOL_VERSION;
use crate::campfire_loader::CampfireLoader;
pub use crate::components::ComponentResolver;
use crate::components::{
    COMPONENT_EXLR8ENC, COMPONENT_MODEL_LOADER, ComponentError, DefaultComponentResolver,
};
use crate::gpu::{GpuProbe, SystemGpuProbe};
use crate::guard::{
    DONATE_OOM_SCORE_ADJ, MemoryReader, SysinfoMemoryReader, apply_linux_isolation,
    cleanup_linux_cgroup, effective_headroom_bytes,
};
use crate::machine::{MachineProbe, apply_gpu_env_passthrough};
use crate::paths::{Paths, read_trimmed_secret, write_atomic};
use crate::proto::{DesiredDonate, DonateHours, DonateState, DonateStatus};
use crate::supervisor::{Supervisor, open_truncated_log, terminate_child_with_grace};
use chrono::{Datelike, Local, Timelike};
use reqwest::Client;
use serde::Deserialize;
use std::collections::VecDeque;
use std::fs::{self, OpenOptions};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::process::{Child, Command};
use tokio::sync::{Mutex, Notify, watch};

pub(crate) const DEFAULT_CAMPFIRE_URL: &str = "https://campfire.kindlingai.dev";
pub(crate) const IDLE_WINDOW: Duration = Duration::from_secs(600);
const GPU_IDLE_PCT: u8 = 10;
const LISTEN_EVERY: Duration = Duration::from_secs(600);
const LISTEN_SETTLE: Duration = Duration::from_secs(10);
const LISTEN_SAMPLE_GAP: Duration = Duration::from_secs(2);
const LISTEN_SAMPLES: usize = 3;
pub(crate) const DONATE_BUDGET: u64 = 8 * (1u64 << 30);
pub(crate) const EXLR8ENC_VRAM_MB: u64 = 4096;
pub(crate) const PAUSED_KILL_AFTER: Duration = Duration::from_secs(900);
const LOOP_INTERVAL: Duration = Duration::from_secs(5);
const RESTART_BACKOFF: Duration = Duration::from_secs(60);
const MAX_EXITS_PER_HOUR: usize = 5;
const TOTAL_PERSIST_INTERVAL: Duration = Duration::from_secs(60);
const STOP_GRACE: Duration = Duration::from_secs(10);

pub fn campfire_url() -> String {
    #[cfg(debug_assertions)]
    if let Ok(val) = std::env::var("KINDLING_CAMPFIRE_URL")
        && !val.trim().is_empty()
    {
        return val.trim_end_matches('/').to_string();
    }
    DEFAULT_CAMPFIRE_URL.to_string()
}

pub trait DonateClock: Send + Sync {
    fn now_unix_s(&self) -> i64;
    fn local_minute_of_day(&self) -> u16;
    fn local_hour_key(&self) -> i64;
}

// The operator node agent uses this clock.
pub struct SystemDonateClock;

impl DonateClock for SystemDonateClock {
    fn now_unix_s(&self) -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0)
    }

    fn local_minute_of_day(&self) -> u16 {
        let now = Local::now();
        (now.hour() * 60 + now.minute()) as u16
    }

    fn local_hour_key(&self) -> i64 {
        let now = Local::now();
        (now.num_days_from_ce() as i64) * 24 + (now.hour() as i64)
    }
}

/// Tracks active inference requests and when one last ran.
pub struct IdleTracker {
    in_flight: AtomicUsize,
    last_active_at: std::sync::Mutex<Instant>,
}

impl IdleTracker {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            in_flight: AtomicUsize::new(0),
            last_active_at: std::sync::Mutex::new(Instant::now()),
        })
    }

    pub fn begin(self: &Arc<Self>) -> InFlightGuard {
        self.in_flight.fetch_add(1, Ordering::SeqCst);
        if let Ok(mut guard) = self.last_active_at.lock() {
            *guard = Instant::now();
        }
        InFlightGuard {
            tracker: Arc::clone(self),
            upstream: None,
        }
    }

    pub fn in_flight(&self) -> usize {
        self.in_flight.load(Ordering::SeqCst)
    }

    pub fn idle_duration(&self) -> Duration {
        if self.in_flight.load(Ordering::SeqCst) > 0 {
            return Duration::ZERO;
        }
        let last = self
            .last_active_at
            .lock()
            .map(|g| *g)
            .unwrap_or_else(|e| *e.into_inner());
        if self.in_flight.load(Ordering::SeqCst) > 0 {
            return Duration::ZERO;
        }
        last.elapsed()
    }

    pub fn is_idle_for(&self, window: Duration) -> bool {
        self.idle_duration() >= window
    }
}

pub struct InFlightGuard {
    tracker: Arc<IdleTracker>,
    upstream: Option<Arc<AtomicUsize>>,
}

impl InFlightGuard {
    /// Also counts this request against one upstream until drop.
    pub fn count_upstream(mut self, counter: Option<Arc<AtomicUsize>>) -> Self {
        if let Some(c) = &counter {
            c.fetch_add(1, Ordering::SeqCst);
        }
        self.upstream = counter;
        self
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.tracker.last_active_at.lock() {
            *guard = Instant::now();
        }
        self.tracker.in_flight.fetch_sub(1, Ordering::SeqCst);
        if let Some(c) = &self.upstream {
            c.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

pub trait DonateIdle: Send + Sync {
    fn is_idle_for(&self, window: Duration) -> bool;
}

impl DonateIdle for IdleTracker {
    fn is_idle_for(&self, window: Duration) -> bool {
        IdleTracker::is_idle_for(self, window)
    }
}

pub trait DonateSupervisorView: Send + Sync {
    fn snapshot<'a>(
        &'a self,
    ) -> Pin<Box<dyn Future<Output = DonateSupervisorSnapshot> + Send + 'a>>;
}

#[derive(Debug, Clone)]
pub struct DonateSupervisorSnapshot {
    pub active_budget_sum: u64,
    pub has_blocking_instance: bool,
    pub headroom_bytes: u64,
    pub total_memory_bytes: u64,
}

impl DonateSupervisorView for Supervisor {
    fn snapshot<'a>(
        &'a self,
    ) -> Pin<Box<dyn Future<Output = DonateSupervisorSnapshot> + Send + 'a>> {
        Box::pin(async move {
            DonateSupervisorSnapshot {
                active_budget_sum: self.active_budget_sum().await,
                has_blocking_instance: self.blocks_donate().await,
                headroom_bytes: self.settings().await.headroom_bytes,
                total_memory_bytes: self.total_memory_bytes(),
            }
        })
    }
}

#[derive(Debug, Clone)]
pub struct DonateTimings {
    pub loop_interval: Duration,
    pub idle_window: Duration,
    pub listen_every: Duration,
    pub listen_settle: Duration,
    pub listen_sample_gap: Duration,
    pub paused_kill_after: Duration,
    pub restart_backoff: Duration,
    pub total_persist_interval: Duration,
    pub stop_grace: Duration,
}

impl Default for DonateTimings {
    fn default() -> Self {
        Self {
            loop_interval: LOOP_INTERVAL,
            idle_window: IDLE_WINDOW,
            listen_every: LISTEN_EVERY,
            listen_settle: LISTEN_SETTLE,
            listen_sample_gap: LISTEN_SAMPLE_GAP,
            paused_kill_after: PAUSED_KILL_AFTER,
            restart_backoff: RESTART_BACKOFF,
            total_persist_interval: TOTAL_PERSIST_INTERVAL,
            stop_grace: STOP_GRACE,
        }
    }
}

pub(crate) fn is_within_hours(hours: &DonateHours, minute_of_day: u16) -> bool {
    crate::pause::is_within_hours(hours, minute_of_day)
}

#[derive(Deserialize)]
struct DonateKeyResponse {
    key: String,
}

mod gate;
pub use gate::*;

struct RunningEncoder {
    child: Child,
    loader: CampfireLoader,
    cgroup_dir: Option<PathBuf>,
    version: String,
    cache_gb: u64,
}

struct DonateInner {
    desired: Option<DesiredDonate>,
    ever_configured: bool,
    exit_times_s: VecDeque<i64>,
    running: Option<RunningEncoder>,
}

pub struct DonateManager {
    paths: Paths,
    portal_url: String,
    campfire_url: String,
    client: Client,
    probe: MachineProbe,
    clock: Arc<dyn DonateClock>,
    components: Arc<dyn ComponentResolver>,
    timings: DonateTimings,
    gate: DonateGate,
    inner: Mutex<DonateInner>,
}

impl DonateManager {
    pub fn new(
        paths: Paths,
        portal_url: String,
        client: Client,
        probe: MachineProbe,
        supervisor: Arc<Supervisor>,
        idle: Arc<IdleTracker>,
    ) -> Arc<Self> {
        Self::with_deps(
            paths,
            portal_url,
            campfire_url(),
            client,
            probe,
            supervisor,
            idle,
            Arc::new(SystemGpuProbe),
            Arc::new(SysinfoMemoryReader),
            Arc::new(SystemDonateClock),
            Arc::new(DefaultComponentResolver),
            DonateTimings::default(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn with_deps(
        paths: Paths,
        portal_url: String,
        campfire_url: String,
        client: Client,
        probe: MachineProbe,
        supervisor: Arc<dyn DonateSupervisorView>,
        idle: Arc<dyn DonateIdle>,
        gpu_probe: Arc<dyn GpuProbe>,
        memory_reader: Arc<dyn MemoryReader>,
        clock: Arc<dyn DonateClock>,
        components: Arc<dyn ComponentResolver>,
        timings: DonateTimings,
    ) -> Arc<Self> {
        let gate = DonateGate::new(
            paths.donate_dir(),
            probe.clone(),
            supervisor,
            idle,
            gpu_probe,
            memory_reader,
            Arc::clone(&clock),
            timings.clone(),
        );
        Arc::new(Self {
            paths,
            portal_url: portal_url.trim_end_matches('/').to_string(),
            campfire_url: campfire_url.trim_end_matches('/').to_string(),
            client,
            probe,
            clock,
            components,
            timings,
            gate,
            inner: Mutex::new(DonateInner {
                desired: None,
                ever_configured: false,
                exit_times_s: VecDeque::new(),
                running: None,
            }),
        })
    }

    pub fn donate_dir(&self) -> PathBuf {
        self.paths.donate_dir()
    }

    pub fn key_file(&self) -> PathBuf {
        self.donate_dir().join("key")
    }

    pub fn busy_file(&self) -> PathBuf {
        self.gate.busy_file()
    }

    pub fn log_file(&self) -> PathBuf {
        self.donate_dir().join("log")
    }

    pub fn hf_dir(&self) -> PathBuf {
        self.donate_dir().join("hf")
    }

    pub fn work_dir(&self) -> PathBuf {
        self.donate_dir().join("work")
    }

    pub fn total_file(&self) -> PathBuf {
        self.donate_dir().join("total")
    }

    /// Creates `donate/busy` if donating. Call BEFORE `idle.begin()`.
    pub fn mark_busy(&self) {
        self.gate.mark_busy();
    }

    pub async fn status(&self) -> Option<DonateStatus> {
        let guard = self.inner.lock().await;
        let state = self.gate.state().await;
        let active_s_total = self.gate.active_s_total().await;
        if !guard.ever_configured && state == DonateState::Off && active_s_total == 0 {
            return None;
        }
        Some(DonateStatus {
            state,
            active_s_total,
        })
    }

    pub async fn current_state(&self) -> DonateState {
        self.gate.state().await
    }

    pub async fn is_encoder_running(&self) -> bool {
        self.inner.lock().await.running.is_some()
    }

    pub async fn apply_desired(&self, desired: Option<DesiredDonate>) {
        let mut guard = self.inner.lock().await;
        let changed = guard.desired != desired;
        if desired.is_some() {
            guard.ever_configured = true;
        }
        if !changed {
            return;
        }

        let was_some = guard.desired.is_some();
        guard.desired = desired.clone();
        self.gate.set_active(desired.is_some());
        guard.exit_times_s.clear();

        match &desired {
            None => {
                if was_some || guard.running.is_some() {
                    self.stop_encoder_locked(&mut guard).await;
                    self.cleanup_donation_files();
                    self.gate.persist_total().await;
                }
            }
            Some(spec) => {
                let needs_restart = guard.running.as_ref().is_some_and(|r| {
                    r.version != spec.encoder_version || r.cache_gb != spec.cache_gb
                });
                if needs_restart {
                    self.stop_encoder_locked(&mut guard).await;
                    self.gate.rearm().await;
                }
            }
        }

        self.gate.apply(desired.as_ref().map(GateSpec::from)).await;
    }

    /// Watchdog's first action: stop the encoder. True if stopped.
    pub async fn stop_for_low_memory(&self) -> bool {
        let mut guard = self.inner.lock().await;
        if guard.running.is_none() {
            return false;
        }
        self.gate.ensure_busy_file();
        self.stop_encoder_locked(&mut guard).await;
        self.gate.rearm().await;
        self.gate.fail(true).await;
        self.gate.persist_total().await;
        true
    }

    pub async fn stop_for_shutdown(&self) {
        let mut guard = self.inner.lock().await;
        self.gate.set_active(false);
        self.gate.ensure_busy_file();
        self.stop_encoder_locked(&mut guard).await;
        self.gate.persist_total().await;
    }

    pub async fn cleanup_on_revoke(&self) {
        let mut guard = self.inner.lock().await;
        guard.desired = None;
        self.gate.disable().await;
        self.stop_encoder_locked(&mut guard).await;
        self.cleanup_donation_files();
    }

    pub async fn run_loop(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) {
        loop {
            if *shutdown.borrow() {
                break;
            }
            self.step(&mut shutdown).await;
            if *shutdown.borrow() {
                break;
            }
            tokio::select! {
                _ = tokio::time::sleep(self.timings.loop_interval) => {}
                _ = self.gate.wake().notified() => {}
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
            }
        }
        self.stop_for_shutdown().await;
    }

    /// One donation tick, exposed for deterministic tests.
    pub async fn step(&self, shutdown: &mut watch::Receiver<bool>) {
        let desired = {
            let guard = self.inner.lock().await;
            guard.desired.clone()
        };
        let Some(spec) = desired else {
            return;
        };

        // Phase 1: reap an exited encoder.
        let running = {
            let mut guard = self.inner.lock().await;
            if guard.desired.as_ref() != Some(&spec) {
                return;
            }

            if guard
                .running
                .as_mut()
                .is_some_and(|r| !matches!(r.child.try_wait(), Ok(None)) || r.loader.exited())
            {
                let now_s = self.clock.now_unix_s();
                self.gate.ensure_busy_file();
                self.stop_encoder_locked(&mut guard).await;
                self.gate.rearm().await;

                guard.exit_times_s.push_back(now_s);
                while let Some(&front) = guard.exit_times_s.front() {
                    if now_s - front > 3600 {
                        guard.exit_times_s.pop_front();
                    } else {
                        break;
                    }
                }
                if guard.exit_times_s.len() >= MAX_EXITS_PER_HOUR {
                    self.gate.halt().await;
                } else {
                    self.gate.fail(true).await;
                }
                self.gate.persist_total().await;
                return;
            }
            guard.running.is_some()
        };

        // Phase 2: the gate decides whether the encoder may run.
        match self.gate.evaluate(running, shutdown).await {
            GateVerdict::Hold => return,
            GateVerdict::Stop => {
                let mut guard = self.inner.lock().await;
                self.stop_encoder_locked(&mut guard).await;
                self.gate.persist_total().await;
                return;
            }
            GateVerdict::Allow => {}
        }

        // Phase 3: ensure key and binary, then start/unpause.
        let already_running = self.inner.lock().await.running.is_some();
        if !already_running {
            let key = match self.ensure_key().await {
                Ok(k) => k,
                Err(KeyError::Unsupported) => {
                    self.gate.ensure_busy_file();
                    self.gate.mark_unsupported().await;
                    return;
                }
                Err(KeyError::Transient(msg)) => {
                    eprintln!("kindling: donate key fetch failed: {msg}");
                    self.gate.ensure_busy_file();
                    self.gate.fail(true).await;
                    return;
                }
            };

            let prepare = async {
                let backend = &self.probe.inventory.backend;
                let encoder = self
                    .components
                    .ensure_component(
                        &self.portal_url,
                        &self.paths,
                        COMPONENT_EXLR8ENC,
                        &spec.encoder_version,
                        backend,
                    )
                    .await?;
                let bin = self
                    .components
                    .ensure_component(
                        &self.portal_url,
                        &self.paths,
                        COMPONENT_MODEL_LOADER,
                        "stable",
                        backend,
                    )
                    .await?;
                let loader = CampfireLoader::start(
                    &self.client,
                    &self.campfire_url,
                    None,
                    &bin,
                    &self.donate_dir(),
                    spec.cache_gb,
                    None,
                )
                .await
                .map_err(ComponentError::Other)?;
                Ok((encoder, loader))
            };
            let (bin_path, loader) = match prepare.await {
                Ok(pair) => pair,
                Err(ComponentError::Unsupported(msg)) => {
                    eprintln!("kindling: donate encoder unsupported: {msg}");
                    self.gate.ensure_busy_file();
                    self.gate.mark_unsupported().await;
                    return;
                }
                Err(err) => {
                    eprintln!("kindling: donate encoder ensure failed: {err}");
                    self.gate.ensure_busy_file();
                    self.gate.fail(true).await;
                    return;
                }
            };

            let mut guard = self.inner.lock().await;
            if guard.desired.as_ref() != Some(&spec)
                || self.gate.is_busy_signalled()
                || *shutdown.borrow()
            {
                let mut loader = loader;
                loader.stop().await;
                if guard.desired.is_none() {
                    self.cleanup_donation_files();
                } else {
                    self.gate.ensure_busy_file();
                }
                return;
            }
            if let Err(err) = self.spawn_encoder_locked(&mut guard, &bin_path, &key, &spec, loader)
            {
                eprintln!("kindling: failed to spawn donate encoder: {err}");
                self.gate.ensure_busy_file();
                self.gate.fail(true).await;
                return;
            }
        } else {
            let guard = self.inner.lock().await;
            if guard.desired.as_ref() != Some(&spec) || self.gate.is_busy_signalled() {
                self.gate.ensure_busy_file();
                return;
            }
            self.gate.remove_busy_file();
        }
        self.gate.commit_allow().await;
    }

    async fn ensure_key(&self) -> Result<String, KeyError> {
        if let Some(existing) = read_trimmed_secret(&self.key_file()) {
            return Ok(existing);
        }
        let Some(machine_token) = read_trimmed_secret(&self.paths.token_file()) else {
            return Err(KeyError::Transient("machine token missing".to_string()));
        };
        let url = format!("{}/api/v1/agent/donate/key", self.portal_url);
        let resp = self
            .client
            .post(&url)
            .header("X-Protocol-Version", PROTOCOL_VERSION)
            .bearer_auth(machine_token)
            .send()
            .await
            .map_err(|e| KeyError::Transient(e.to_string()))?;

        let status = resp.status().as_u16();
        if status == 401 {
            return Err(KeyError::Unsupported);
        }
        if !resp.status().is_success() {
            return Err(KeyError::Transient(format!("HTTP {status}")));
        }

        let parsed: DonateKeyResponse = resp
            .json()
            .await
            .map_err(|e| KeyError::Transient(format!("invalid JSON: {e}")))?;
        let trimmed = parsed.key.trim();
        if trimmed.is_empty() {
            return Err(KeyError::Transient("empty donate key".to_string()));
        }
        write_atomic(&self.key_file(), format!("{trimmed}\n").as_bytes(), true)
            .map_err(|e| KeyError::Transient(e.to_string()))?;
        Ok(trimmed.to_string())
    }

    fn spawn_encoder_locked(
        &self,
        guard: &mut DonateInner,
        bin_path: &Path,
        key: &str,
        spec: &DesiredDonate,
        loader: CampfireLoader,
    ) -> anyhow::Result<()> {
        let donate_dir = self.donate_dir();

        let (stdout_file, stderr_file) = open_truncated_log(&self.log_file())?;
        self.gate.remove_busy_file();

        let mut cmd = Command::new(bin_path);
        cmd.env_clear().kill_on_drop(true);
        cmd.args(["site", "--url", &self.campfire_url, "--watch"]);
        loader.configure(
            &mut cmd,
            &donate_dir,
            &self.paths.root().join("campfire/shared-hess"),
            &self.busy_file(),
            5,
        )?;
        cmd.env("PATH", "/usr/bin:/bin");
        cmd.env("HOME", &donate_dir);
        cmd.env("EXLR8ENC_KEY", key);
        cmd.env("EXLR8ENC_VRAM_MB", EXLR8ENC_VRAM_MB.to_string());
        apply_gpu_env_passthrough(&mut cmd);

        #[cfg(debug_assertions)]
        for var in ["FAKE_EXLR8ENC_WORK_FILE", "FAKE_EXLR8ENC_EXIT_CODE"] {
            if let Ok(val) = std::env::var(var) {
                cmd.env(var, val);
            }
        }

        cmd.stdin(Stdio::null())
            .stdout(Stdio::from(stdout_file))
            .stderr(Stdio::from(stderr_file));

        let child = cmd.spawn()?;
        let cgroup_dir = child.id().and_then(|pid| {
            apply_linux_isolation(
                "donate-exlr8enc",
                pid,
                DONATE_BUDGET,
                DONATE_OOM_SCORE_ADJ,
                self.paths.install_mode(),
            )
        });

        guard.running = Some(RunningEncoder {
            child,
            loader,
            cgroup_dir,
            version: spec.encoder_version.clone(),
            cache_gb: spec.cache_gb,
        });
        Ok(())
    }

    async fn stop_encoder_locked(&self, guard: &mut DonateInner) {
        if let Some(mut running) = guard.running.take() {
            terminate_child_with_grace(&mut running.child, self.timings.stop_grace).await;
            running.loader.stop().await;
            cleanup_linux_cgroup(running.cgroup_dir.as_deref());
            self.release_claims().await;
        }
    }

    async fn release_claims(&self) {
        let Some(key) = read_trimmed_secret(&self.key_file()) else {
            return;
        };
        let url = format!("{}/api/claims", self.campfire_url);
        let res = tokio::time::timeout(
            Duration::from_secs(10),
            self.client
                .delete(&url)
                .header("X-Protocol-Version", PROTOCOL_VERSION)
                .bearer_auth(key)
                .send(),
        )
        .await;
        if let Err(err) = res {
            eprintln!("kindling: donate claims release timed out: {err}");
        } else if let Ok(Err(err)) = res {
            eprintln!("kindling: donate claims release failed: {err}");
        }
    }

    fn cleanup_donation_files(&self) {
        let _ = fs::remove_file(self.key_file());
        let _ = fs::remove_file(self.busy_file());
        let _ = fs::remove_dir_all(self.hf_dir());
        let _ = fs::remove_dir_all(self.donate_dir().join("loader"));
        let _ = fs::remove_dir_all(self.work_dir());
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BlockReason {
    Hours,
    Idle,
    DutyCycle,
    Memory,
    GpuBusy,
    Backoff,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ListenOutcome {
    Ok,
    Busy,
    NoProbe,
    Aborted,
}

enum KeyError {
    Unsupported,
    Transient(String),
}

fn read_persisted_total(dir: &Path) -> u64 {
    fs::read_to_string(dir.join("total"))
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(0)
}

fn persist_total(dir: &Path, total: u64) -> anyhow::Result<()> {
    write_atomic(&dir.join("total"), format!("{total}\n").as_bytes(), false)
}
