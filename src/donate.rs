use crate::PROTOCOL_VERSION;
use crate::campfire_loader::CampfireLoader;
use crate::components::{
    COMPONENT_EXLR8ENC, COMPONENT_MODEL_LOADER, ComponentError, ensure as ensure_component,
};
use crate::gpu::{GpuProbe, SystemGpuProbe};
use crate::guard::{
    DONATE_OOM_SCORE_ADJ, MemoryReader, SysinfoMemoryReader, apply_linux_isolation,
    cleanup_linux_cgroup, effective_headroom_bytes,
};
use crate::machine::{MachineProbe, apply_gpu_env_passthrough};
use crate::paths::{Paths, read_trimmed_secret, write_atomic};
use crate::proto::{DesiredDonate, DonateHours, DonateState, DonateStatus};
use crate::proxy::IdleTracker;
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
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::process::{Child, Command};
use tokio::sync::{Mutex, Notify, watch};

pub const DEFAULT_CAMPFIRE_URL: &str = "https://campfire.kindlingai.dev";
pub const IDLE_WINDOW: Duration = Duration::from_secs(600);
pub const GPU_IDLE_PCT: u8 = 10;
pub const LISTEN_EVERY: Duration = Duration::from_secs(600);
pub const LISTEN_SETTLE: Duration = Duration::from_secs(10);
pub const LISTEN_SAMPLE_GAP: Duration = Duration::from_secs(2);
pub const LISTEN_SAMPLES: usize = 3;
pub const DONATE_BUDGET: u64 = 8 * (1u64 << 30);
pub const EXLR8ENC_VRAM_MB: u64 = 4096;
pub const PAUSED_KILL_AFTER: Duration = Duration::from_secs(900);
pub const LOOP_INTERVAL: Duration = Duration::from_secs(5);
pub const RESTART_BACKOFF: Duration = Duration::from_secs(60);
pub const MAX_EXITS_PER_HOUR: usize = 5;
pub const TOTAL_PERSIST_INTERVAL: Duration = Duration::from_secs(60);
pub const STOP_GRACE: Duration = Duration::from_secs(10);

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
                has_blocking_instance: self.has_blocking_instance_for_donate().await,
                headroom_bytes: self.settings().await.headroom_bytes,
                total_memory_bytes: self.total_memory_bytes(),
            }
        })
    }
}

pub trait ComponentResolver: Send + Sync {
    fn ensure_component<'a>(
        &'a self,
        portal_url: &'a str,
        paths: &'a Paths,
        name: &'a str,
        version: &'a str,
        backend: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<PathBuf, ComponentError>> + Send + 'a>>;
}

pub struct DefaultComponentResolver;

impl ComponentResolver for DefaultComponentResolver {
    fn ensure_component<'a>(
        &'a self,
        portal_url: &'a str,
        paths: &'a Paths,
        name: &'a str,
        version: &'a str,
        backend: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<PathBuf, ComponentError>> + Send + 'a>> {
        Box::pin(ensure_component(portal_url, paths, name, version, backend))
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

pub fn is_within_hours(hours: &DonateHours, minute_of_day: u16) -> bool {
    crate::pause::is_within_hours(hours, minute_of_day)
}

#[derive(Deserialize)]
struct DonateKeyResponse {
    key: String,
}

struct RunningEncoder {
    child: Child,
    loader: CampfireLoader,
    cgroup_dir: Option<PathBuf>,
    version: String,
    cache_gb: u64,
    paused_since_s: Option<i64>,
}

struct DonateInner {
    desired: Option<DesiredDonate>,
    ever_configured: bool,
    state: DonateState,
    active_s_total: u64,
    last_persisted_total_s: i64,
    hour_key: i64,
    active_s_in_hour: u64,
    last_active_tick_s: Option<i64>,
    encoding_since_listen_s: u64,
    listen_passed: bool,
    gpu_blocked_until_s: Option<i64>,
    no_gpu_probe: bool,
    unsupported: bool,
    error_halted: bool,
    restart_not_before_s: Option<i64>,
    exit_times_s: VecDeque<i64>,
    running: Option<RunningEncoder>,
}

pub struct DonateManager {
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
    active_flag: AtomicBool,
    proxy_busy_signal: AtomicBool,
    wake: Notify,
    interrupt_tx: watch::Sender<u64>,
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
        let initial_total = read_persisted_total(&paths);
        let now_s = clock.now_unix_s();
        let hour_key = clock.local_hour_key();
        let (interrupt_tx, _) = watch::channel(0u64);
        Arc::new(Self {
            paths,
            portal_url: portal_url.trim_end_matches('/').to_string(),
            campfire_url: campfire_url.trim_end_matches('/').to_string(),
            client,
            probe,
            supervisor,
            idle,
            gpu_probe,
            memory_reader,
            clock,
            components,
            timings,
            active_flag: AtomicBool::new(false),
            proxy_busy_signal: AtomicBool::new(false),
            wake: Notify::new(),
            interrupt_tx,
            inner: Mutex::new(DonateInner {
                desired: None,
                ever_configured: false,
                state: DonateState::Off,
                active_s_total: initial_total,
                last_persisted_total_s: now_s,
                hour_key,
                active_s_in_hour: 0,
                last_active_tick_s: None,
                encoding_since_listen_s: 0,
                listen_passed: false,
                gpu_blocked_until_s: None,
                no_gpu_probe: false,
                unsupported: false,
                error_halted: false,
                restart_not_before_s: None,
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
        self.donate_dir().join("busy")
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

    fn signal_interrupt(&self) {
        self.interrupt_tx.send_modify(|v| *v = v.wrapping_add(1));
        self.wake.notify_one();
    }

    /// Synchronously creates `<state>/donate/busy` if donation is currently active.
    /// Called on the hot proxy path BEFORE `idle.begin()`.
    pub fn mark_busy(&self) {
        if !self.active_flag.load(Ordering::SeqCst) {
            return;
        }
        self.proxy_busy_signal.store(true, Ordering::SeqCst);
        let busy = self.busy_file();
        if let Some(parent) = busy.parent() {
            let _ = fs::create_dir_all(parent);
        }
        let _ = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&busy);
        self.signal_interrupt();
    }

    pub async fn status(&self) -> Option<DonateStatus> {
        let guard = self.inner.lock().await;
        if !guard.ever_configured && guard.state == DonateState::Off && guard.active_s_total == 0 {
            return None;
        }
        Some(DonateStatus {
            state: guard.state,
            active_s_total: guard.active_s_total,
        })
    }

    pub async fn current_state(&self) -> DonateState {
        self.inner.lock().await.state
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
        let next_is_some = desired.is_some();
        guard.desired = desired.clone();
        self.active_flag.store(next_is_some, Ordering::SeqCst);

        // Reset sticky error/unsupported states when desired configuration changes.
        guard.error_halted = false;
        guard.exit_times_s.clear();
        guard.unsupported = false;
        guard.restart_not_before_s = None;

        match desired {
            None => {
                if was_some || guard.running.is_some() {
                    self.stop_encoder_locked(&mut guard).await;
                    self.cleanup_donation_files();
                    let _ = persist_total(&self.paths, guard.active_s_total);
                }
                guard.no_gpu_probe = false;
                guard.gpu_blocked_until_s = None;
                guard.listen_passed = false;
                guard.encoding_since_listen_s = 0;
                guard.last_active_tick_s = None;
                guard.state = DonateState::Off;
            }
            Some(ref spec) => {
                let needs_restart = guard.running.as_ref().is_some_and(|r| {
                    r.version != spec.encoder_version || r.cache_gb != spec.cache_gb
                });
                if needs_restart {
                    self.stop_encoder_locked(&mut guard).await;
                    guard.listen_passed = false;
                    guard.encoding_since_listen_s = 0;
                    guard.last_active_tick_s = None;
                }
                if matches!(
                    guard.state,
                    DonateState::Off | DonateState::Error | DonateState::Unsupported
                ) {
                    guard.state = DonateState::Waiting;
                }
            }
        }

        drop(guard);
        self.signal_interrupt();
    }

    /// Stops the donation encoder immediately for low host memory (called first by watchdog).
    /// Returns `true` if the encoder was running and stopped.
    pub async fn stop_for_low_memory(&self) -> bool {
        let mut guard = self.inner.lock().await;
        if guard.running.is_none() {
            return false;
        }
        self.ensure_busy_file();
        self.stop_encoder_locked(&mut guard).await;
        let now_s = self.clock.now_unix_s();
        guard.restart_not_before_s = Some(now_s + self.timings.restart_backoff.as_secs() as i64);
        guard.listen_passed = false;
        guard.encoding_since_listen_s = 0;
        guard.last_active_tick_s = None;
        if guard.desired.is_some() {
            guard.state = DonateState::Waiting;
        } else {
            guard.state = DonateState::Off;
        }
        let _ = persist_total(&self.paths, guard.active_s_total);
        true
    }

    pub async fn stop_for_shutdown(&self) {
        let mut guard = self.inner.lock().await;
        self.active_flag.store(false, Ordering::SeqCst);
        self.ensure_busy_file();
        self.stop_encoder_locked(&mut guard).await;
        let _ = persist_total(&self.paths, guard.active_s_total);
    }

    pub async fn cleanup_on_revoke(&self) {
        let mut guard = self.inner.lock().await;
        self.active_flag.store(false, Ordering::SeqCst);
        guard.desired = None;
        self.stop_encoder_locked(&mut guard).await;
        self.cleanup_donation_files();
        guard.state = DonateState::Off;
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
                _ = self.wake.notified() => {}
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
            }
        }
        self.stop_for_shutdown().await;
    }

    /// Runs a single evaluation tick of the donation state machine. Exposed for deterministic tests.
    pub async fn step(&self, shutdown: &mut watch::Receiver<bool>) {
        let desired = {
            let guard = self.inner.lock().await;
            guard.desired.clone()
        };
        let Some(spec) = desired else {
            return;
        };

        let now_s = self.clock.now_unix_s();
        let cur_hour_key = self.clock.local_hour_key();
        let cur_minute = self.clock.local_minute_of_day();

        // Phase 1: check child exit, accrue active seconds, handle paused-kill timeout.
        let (need_listen, blocked_reason) = {
            let mut guard = self.inner.lock().await;
            if guard.desired.as_ref() != Some(&spec) {
                return;
            }

            // Reset hourly budget on clock hour rollover.
            if guard.hour_key != cur_hour_key {
                guard.hour_key = cur_hour_key;
                guard.active_s_in_hour = 0;
            }

            if guard
                .running
                .as_mut()
                .is_some_and(|r| !matches!(r.child.try_wait(), Ok(None)) || r.loader.exited())
            {
                self.ensure_busy_file();
                self.stop_encoder_locked(&mut guard).await;
                guard.last_active_tick_s = None;
                guard.listen_passed = false;
                guard.encoding_since_listen_s = 0;

                guard.exit_times_s.push_back(now_s);
                while let Some(&front) = guard.exit_times_s.front() {
                    if now_s - front > 3600 {
                        guard.exit_times_s.pop_front();
                    } else {
                        break;
                    }
                }
                if guard.exit_times_s.len() >= MAX_EXITS_PER_HOUR {
                    guard.error_halted = true;
                    guard.state = DonateState::Error;
                    let _ = persist_total(&self.paths, guard.active_s_total);
                    return;
                }
                guard.restart_not_before_s =
                    Some(now_s + self.timings.restart_backoff.as_secs() as i64);
                guard.state = DonateState::Waiting;
                let _ = persist_total(&self.paths, guard.active_s_total);
                return;
            }

            // Check if proxy marked busy since last tick.
            let proxy_hit = self.proxy_busy_signal.swap(false, Ordering::SeqCst);
            let busy_exists = self.busy_file().exists();

            // Accrue active time if running and unpaused.
            if guard.running.is_some()
                && guard.state == DonateState::Encoding
                && !proxy_hit
                && !busy_exists
            {
                if let Some(prev) = guard.last_active_tick_s {
                    let delta = (now_s - prev).max(0) as u64;
                    guard.active_s_total = guard.active_s_total.saturating_add(delta);
                    guard.active_s_in_hour = guard.active_s_in_hour.saturating_add(delta);
                    guard.encoding_since_listen_s =
                        guard.encoding_since_listen_s.saturating_add(delta);
                }
                guard.last_active_tick_s = Some(now_s);
                if now_s - guard.last_persisted_total_s
                    >= self.timings.total_persist_interval.as_secs() as i64
                {
                    let _ = persist_total(&self.paths, guard.active_s_total);
                    guard.last_persisted_total_s = now_s;
                }
            } else if proxy_hit && guard.state == DonateState::Encoding {
                guard.last_active_tick_s = None;
                guard.listen_passed = false;
                if let Some(ref mut r) = guard.running
                    && r.paused_since_s.is_none()
                {
                    r.paused_since_s = Some(now_s);
                }
                guard.state = DonateState::Paused;
            }

            // Sticky states that never allow until desired changes.
            if guard.unsupported {
                self.ensure_busy_file();
                guard.state = DonateState::Unsupported;
                return;
            }
            if guard.no_gpu_probe {
                self.ensure_busy_file();
                guard.state = DonateState::NoGpuProbe;
                return;
            }
            if guard.error_halted {
                self.ensure_busy_file();
                guard.state = DonateState::Error;
                return;
            }

            // Check preconditions 1..4.
            let pre = self
                .evaluate_preconditions(&spec, cur_minute, guard.active_s_in_hour)
                .await;

            if let Err(reason) = pre {
                (false, Some(reason))
            } else if let Some(until) = guard.gpu_blocked_until_s
                && now_s < until
            {
                (false, Some(BlockReason::GpuBusy))
            } else if let Some(until) = guard.restart_not_before_s
                && now_s < until
            {
                (false, Some(BlockReason::Backoff))
            } else {
                guard.gpu_blocked_until_s = None;
                let need_listen = !guard.listen_passed
                    || guard.state != DonateState::Encoding
                    || guard.encoding_since_listen_s >= self.timings.listen_every.as_secs();
                (need_listen, None)
            }
        };

        if let Some(reason) = blocked_reason {
            let mut guard = self.inner.lock().await;
            self.ensure_busy_file();
            guard.last_active_tick_s = None;
            guard.listen_passed = false;

            if let Some(ref mut r) = guard.running {
                let paused_since = *r.paused_since_s.get_or_insert(now_s);
                if now_s - paused_since >= self.timings.paused_kill_after.as_secs() as i64 {
                    self.stop_encoder_locked(&mut guard).await;
                    let _ = persist_total(&self.paths, guard.active_s_total);
                }
            }

            guard.state = match reason {
                BlockReason::DutyCycle => DonateState::Resting,
                BlockReason::GpuBusy => DonateState::Paused,
                BlockReason::Hours
                | BlockReason::Idle
                | BlockReason::Memory
                | BlockReason::Backoff => {
                    if guard.running.is_some() {
                        DonateState::Paused
                    } else {
                        DonateState::Waiting
                    }
                }
            };
            return;
        }

        // Phase 2: GPU listen (outside inner lock so proxy/watchdog never stall).
        if need_listen {
            {
                let mut guard = self.inner.lock().await;
                self.ensure_busy_file();
                guard.last_active_tick_s = None;
                if guard.running.is_some() {
                    if let Some(ref mut r) = guard.running
                        && r.paused_since_s.is_none()
                    {
                        r.paused_since_s = Some(now_s);
                    }
                    guard.state = DonateState::Paused;
                }
            }

            match self.run_gpu_listen(&spec, shutdown).await {
                ListenOutcome::Ok => {
                    let mut guard = self.inner.lock().await;
                    if guard.desired.as_ref() != Some(&spec) {
                        return;
                    }
                    guard.listen_passed = true;
                    guard.encoding_since_listen_s = 0;
                    guard.gpu_blocked_until_s = None;
                }
                ListenOutcome::Busy => {
                    let mut guard = self.inner.lock().await;
                    self.ensure_busy_file();
                    let block_until =
                        self.clock.now_unix_s() + self.timings.idle_window.as_secs() as i64;
                    guard.gpu_blocked_until_s = Some(block_until);
                    guard.listen_passed = false;
                    guard.state = DonateState::Paused;
                    return;
                }
                ListenOutcome::NoProbe => {
                    let mut guard = self.inner.lock().await;
                    self.ensure_busy_file();
                    guard.no_gpu_probe = true;
                    guard.listen_passed = false;
                    guard.state = DonateState::NoGpuProbe;
                    return;
                }
                ListenOutcome::Aborted => {
                    self.ensure_busy_file();
                    return;
                }
            }
        }

        // Phase 3: Re-check preconditions right before unpausing/spawning.
        let (now_after_listen, minute_after_listen, active_in_hour_after) = {
            let guard = self.inner.lock().await;
            if guard.desired.as_ref() != Some(&spec) {
                return;
            }
            (
                self.clock.now_unix_s(),
                self.clock.local_minute_of_day(),
                guard.active_s_in_hour,
            )
        };
        if self.proxy_busy_signal.load(Ordering::SeqCst)
            || self
                .evaluate_preconditions(&spec, minute_after_listen, active_in_hour_after)
                .await
                .is_err()
        {
            self.ensure_busy_file();
            return;
        }

        // Phase 4: Ensure key & encoder binary if not already running, then start / unpause.
        let already_running = self.inner.lock().await.running.is_some();
        if !already_running {
            let key = match self.ensure_key().await {
                Ok(k) => k,
                Err(KeyError::Unsupported) => {
                    let mut guard = self.inner.lock().await;
                    self.ensure_busy_file();
                    guard.unsupported = true;
                    guard.state = DonateState::Unsupported;
                    return;
                }
                Err(KeyError::Transient(msg)) => {
                    eprintln!("kindling: donate key fetch failed: {msg}");
                    let mut guard = self.inner.lock().await;
                    self.ensure_busy_file();
                    guard.restart_not_before_s = Some(
                        self.clock.now_unix_s() + self.timings.restart_backoff.as_secs() as i64,
                    );
                    guard.state = DonateState::Waiting;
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
                    let mut guard = self.inner.lock().await;
                    self.ensure_busy_file();
                    guard.unsupported = true;
                    guard.state = DonateState::Unsupported;
                    return;
                }
                Err(err) => {
                    eprintln!("kindling: donate encoder ensure failed: {err}");
                    let mut guard = self.inner.lock().await;
                    self.ensure_busy_file();
                    guard.restart_not_before_s = Some(
                        self.clock.now_unix_s() + self.timings.restart_backoff.as_secs() as i64,
                    );
                    guard.state = DonateState::Waiting;
                    return;
                }
            };

            let mut guard = self.inner.lock().await;
            if guard.desired.as_ref() != Some(&spec)
                || self.proxy_busy_signal.load(Ordering::SeqCst)
                || *shutdown.borrow()
            {
                let mut loader = loader;
                loader.stop().await;
                if guard.desired.is_none() {
                    self.cleanup_donation_files();
                } else {
                    self.ensure_busy_file();
                }
                return;
            }
            if let Err(err) = self.spawn_encoder_locked(&mut guard, &bin_path, &key, &spec, loader)
            {
                eprintln!("kindling: failed to spawn donate encoder: {err}");
                self.ensure_busy_file();
                guard.restart_not_before_s =
                    Some(self.clock.now_unix_s() + self.timings.restart_backoff.as_secs() as i64);
                guard.state = DonateState::Waiting;
                return;
            }
            guard.state = DonateState::Encoding;
            guard.last_active_tick_s = Some(now_after_listen);
        } else {
            let mut guard = self.inner.lock().await;
            if guard.desired.as_ref() != Some(&spec)
                || self.proxy_busy_signal.load(Ordering::SeqCst)
            {
                self.ensure_busy_file();
                return;
            }
            self.remove_busy_file();
            if let Some(ref mut r) = guard.running {
                r.paused_since_s = None;
            }
            guard.state = DonateState::Encoding;
            guard.last_active_tick_s = Some(now_after_listen);
        }
    }

    async fn evaluate_preconditions(
        &self,
        spec: &DesiredDonate,
        minute_of_day: u16,
        active_s_in_hour: u64,
    ) -> Result<(), BlockReason> {
        // 1. Local-time hours window
        if let Some(ref hours) = spec.hours
            && !is_within_hours(hours, minute_of_day)
        {
            return Err(BlockReason::Hours);
        }

        // 2. Idle window + no Fetching/Loading/Armed or active cluster instance
        if !self.idle.is_idle_for(self.timings.idle_window) {
            return Err(BlockReason::Idle);
        }
        let snap = self.supervisor.snapshot().await;
        if snap.has_blocking_instance {
            return Err(BlockReason::Idle);
        }

        // 3. Duty cycle
        let limit_s = u64::from(spec.pct.min(100)) * 36;
        if active_s_in_hour >= limit_s {
            return Err(BlockReason::DutyCycle);
        }

        // 4. Memory: active budgets + DONATE_BUDGET + effective headroom <= total device memory
        //    and host available >= DONATE_BUDGET.
        let eff_headroom = effective_headroom_bytes(snap.headroom_bytes, &self.probe);
        let needed_total = snap
            .active_budget_sum
            .saturating_add(DONATE_BUDGET)
            .saturating_add(eff_headroom);
        if needed_total > snap.total_memory_bytes {
            return Err(BlockReason::Memory);
        }
        if self.memory_reader.host_available_bytes() < DONATE_BUDGET {
            return Err(BlockReason::Memory);
        }

        Ok(())
    }

    async fn run_gpu_listen(
        &self,
        spec: &DesiredDonate,
        shutdown: &mut watch::Receiver<bool>,
    ) -> ListenOutcome {
        if !self
            .sleep_interruptible(self.timings.listen_settle, shutdown)
            .await
        {
            return ListenOutcome::Aborted;
        }
        if self.listen_should_abort(spec).await {
            return ListenOutcome::Aborted;
        }

        for i in 0..LISTEN_SAMPLES {
            let sample = self
                .gpu_probe
                .utilization(&self.probe.inventory.backend)
                .await;
            match sample {
                None => return ListenOutcome::NoProbe,
                Some(pct) if pct >= GPU_IDLE_PCT => return ListenOutcome::Busy,
                Some(_) => {}
            }
            if i + 1 < LISTEN_SAMPLES {
                if !self
                    .sleep_interruptible(self.timings.listen_sample_gap, shutdown)
                    .await
                {
                    return ListenOutcome::Aborted;
                }
                if self.listen_should_abort(spec).await {
                    return ListenOutcome::Aborted;
                }
            }
        }
        ListenOutcome::Ok
    }

    async fn listen_should_abort(&self, spec: &DesiredDonate) -> bool {
        if self.proxy_busy_signal.load(Ordering::SeqCst) {
            return true;
        }
        let guard = self.inner.lock().await;
        guard.desired.as_ref() != Some(spec)
    }

    async fn sleep_interruptible(
        &self,
        dur: Duration,
        shutdown: &mut watch::Receiver<bool>,
    ) -> bool {
        if dur.is_zero() {
            return !*shutdown.borrow();
        }
        let mut interrupt_rx = self.interrupt_tx.subscribe();
        tokio::select! {
            _ = tokio::time::sleep(dur) => !*shutdown.borrow(),
            _ = interrupt_rx.changed() => false,
            _ = shutdown.changed() => false,
        }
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
        self.remove_busy_file();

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
            paused_since_s: None,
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

    fn ensure_busy_file(&self) {
        let busy = self.busy_file();
        if let Some(parent) = busy.parent() {
            let _ = fs::create_dir_all(parent);
        }
        let _ = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&busy);
    }

    fn remove_busy_file(&self) {
        let _ = fs::remove_file(self.busy_file());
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

fn read_persisted_total(paths: &Paths) -> u64 {
    fs::read_to_string(paths.donate_dir().join("total"))
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(0)
}

fn persist_total(paths: &Paths, total: u64) -> anyhow::Result<()> {
    write_atomic(
        &paths.donate_dir().join("total"),
        format!("{total}\n").as_bytes(),
        false,
    )
}
