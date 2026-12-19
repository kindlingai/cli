use crate::donate::DonateManager;
use crate::downloads::{DownloadInventory, DownloadManager, in_use_revisions, revisions_cached};
use crate::guard::{
    DiskReader, INSTANCE_OOM_SCORE_ADJ, MIN_TESSERAX_LIVE_VERSION, StatvfsDiskReader,
    WEIGHTS_SCAN_INTERVAL, append_cluster_flags, append_knob_flags, append_recipe_args,
    apply_linux_isolation, check_admission, check_disk_space, check_live_disk_space,
    cleanup_linux_cgroup, dir_size_bytes, is_no_space_error, parse_fetch_progress_line,
    process_remove_weights, scan_weights_dir, should_use_mentat_cluster, tesserax_supports_live,
};
use crate::loader::LoaderManager;
#[cfg(windows)]
use crate::machine::require_loader_owner;
use crate::machine::{P2pEnv, apply_tesserax_env};
use crate::mentat::MentatManager;
use crate::metrics::{MetricsStore, now_epoch_ms};
use crate::net::{Interface, LinkProbeManager, filter_router_spec, interfaces, ipv4_in_cidr};
use crate::osproc::{kill_pid, terminate_pid};
use crate::paths::{Paths, create_mode, read_trimmed_secret, set_mode, write_atomic};
use crate::proto::{
    ApiKeyEntry, ClusterSpec, DesiredInstance, DesiredSettings, DesiredState, DonateStatus,
    FetchProgress, HealthInstance, InstanceReason, InstanceState, InstanceStatus, LinkReport,
    LoadPhase, LoaderState, LoaderStatus, MentatClusterSpec, MentatStatus, RouterSpec, TuneReport,
};
use crate::recipe::{
    ValidatedRecipe, effective_model_name, is_valid_instance_id, validate_knobs,
    validate_profile_choice, validate_recipe,
};
use crate::tune::TuneManager;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use rand::RngCore;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::SocketAddrV4;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::{Child, Command};
use tokio::sync::{Mutex, Notify, OwnedMutexGuard, RwLock, mpsc, watch};
use tokio::task::JoinHandle;
mod fetch;
mod instances;
mod reconcile;
pub use fetch::*;

const MAX_LOG_BYTES: u64 = 10 * 1024 * 1024;
const STOP_GRACE_PERIOD: Duration = Duration::from_secs(30);
const CLUSTER_STOP_GRACE_PERIOD: Duration = Duration::from_secs(10);
const TUNE_QUIESCE_STOP_GRACE: Duration = Duration::from_secs(10);
const TUNE_QUIESCE_SETTLE: Duration = Duration::from_millis(250);
const CRASH_WINDOW: Duration = Duration::from_secs(600);
const CRASH_BACKOFF_SECS: [u64; 5] = [2, 4, 8, 16, 32];
const MAX_CRASHES_IN_WINDOW: usize = 6;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct HaltedRecord {
    pub start_seq: u64,
    pub state: InstanceState,
    pub reason: InstanceReason,
    #[serde(default)]
    pub need_bytes: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum HaltedRecordWire {
    Rich(HaltedRecord),
    LegacySeq(u64),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedApiKey {
    pub id: String,
    pub sha256: [u8; 32],
}

pub fn decode_api_keys(entries: &[ApiKeyEntry]) -> Vec<DecodedApiKey> {
    entries
        .iter()
        .filter_map(|e| {
            let bytes = decode_hex_32(e.sha256.trim())?;
            Some(DecodedApiKey {
                id: e.id.clone(),
                sha256: bytes,
            })
        })
        .collect()
}

fn decode_hex_32(hex: &str) -> Option<[u8; 32]> {
    if hex.len() != 64 {
        return None;
    }
    let raw = hex.as_bytes();
    let mut out = [0u8; 32];
    for i in 0..32 {
        let hi = hex_nibble(raw[i * 2])?;
        let lo = hex_nibble(raw[i * 2 + 1])?;
        out[i] = (hi << 4) | lo;
    }
    Some(out)
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[derive(Debug, Clone)]
pub struct DetailedInstanceStatus {
    pub status: InstanceStatus,
    pub model_name: String,
    pub catalog_id: String,
    pub workload: String,
    pub port: Option<u16>,
}

#[derive(Debug, Clone)]
pub struct RunningEndpoint {
    pub instance_id: String,
    pub model_name: String,
    pub workload: String,
    pub port: u16,
    pub api_key: String,
    pub model_card: Option<Value>,
}

struct ManagedInstance {
    desired: DesiredInstance,
    model_name: String,
    state: InstanceState,
    reason: Option<InstanceReason>,
    progress: Option<FetchProgress>,
    /// Start of this load attempt, including spawn and pre-port.
    load_started: Option<Instant>,
    resident_bytes: u64,
    load_seconds: Option<f64>,
    need_bytes: Option<u64>,
    port: Option<u16>,
    api_key: Option<String>,
    model_card: Option<Value>,
    started_order: u64,
    stop_tx: Option<watch::Sender<Option<Duration>>>,
    launch_tx: Option<watch::Sender<Option<u64>>>,
    task: Option<JoinHandle<()>>,
}

impl ManagedInstance {
    fn status(&self) -> InstanceStatus {
        InstanceStatus {
            instance_id: self.desired.instance_id.clone(),
            start_seq: self.desired.start_seq,
            state: self.state,
            reason: self.reason,
            progress: self.progress_status(),
            resident_bytes: self.resident_bytes,
            load_seconds: self.load_seconds,
            need_bytes: self.need_bytes,
        }
    }

    /// Fetch progress, or timed load progress while `Loading`.
    fn progress_status(&self) -> Option<FetchProgress> {
        let p = self.progress.as_ref()?;
        if p.phase.is_none() {
            return Some(p.clone());
        }
        (self.state == InstanceState::Loading).then(|| FetchProgress {
            elapsed_s: self.load_started.map(|t| t.elapsed().as_secs()),
            ..p.clone()
        })
    }

    fn is_active(&self) -> bool {
        matches!(
            self.state,
            InstanceState::Fetching
                | InstanceState::Armed
                | InstanceState::Loading
                | InstanceState::Running
        )
    }

    fn effective_budget_bytes(&self) -> u64 {
        self.need_bytes.map_or(self.desired.budget_bytes, |need| {
            self.desired.budget_bytes.max(need)
        })
    }
}

#[derive(Default)]
struct WeightsCache {
    weights: BTreeMap<String, u64>,
    last_scanned: Option<Instant>,
}

pub struct Supervisor {
    paths: Paths,
    tesserax_bin: PathBuf,
    tesserax_version: String,
    hardware_supported: bool,
    total_memory_bytes: u64,
    disk_reader: Arc<dyn DiskReader>,
    local_http: Client,
    metrics: Arc<MetricsStore>,
    reconcile_lock: Mutex<()>,
    instances: RwLock<BTreeMap<String, ManagedInstance>>,
    halted: RwLock<BTreeMap<String, HaltedRecord>>,
    settings: RwLock<DesiredSettings>,
    settings_tx: watch::Sender<DesiredSettings>,
    keys: RwLock<Vec<ApiKeyEntry>>,
    decoded_keys: RwLock<Vec<DecodedApiKey>>,
    proxy_error: RwLock<Option<String>>,
    weights_cache: RwLock<WeightsCache>,
    downloads: Arc<DownloadManager>,
    next_start_order: AtomicU64,
    pub(crate) sync_wake: Arc<Notify>,
    server_offset_ms: AtomicI64,
    net_probe: Mutex<LinkProbeManager>,
    router: RwLock<Option<RouterSpec>>,
    lend: OnceLock<crate::lend::LendManager>,
    donate: RwLock<Option<Arc<DonateManager>>>,
    loader: RwLock<Option<Arc<LoaderManager>>>,
    mentat: RwLock<Option<Arc<MentatManager>>>,
    tune: RwLock<Option<Arc<TuneManager>>>,
    tune_quiesced: AtomicBool,
    tune_quiesce_lock: Arc<Mutex<()>>,
    last_desired: RwLock<Option<DesiredState>>,
}

/// Tune GPU lock: stops instances, restores desired state on drop.
pub struct TuneQuiesceGuard {
    supervisor: Arc<Supervisor>,
    _lock: Option<OwnedMutexGuard<()>>,
    released: AtomicBool,
}

impl TuneQuiesceGuard {
    pub async fn release(mut self) {
        if !self.released.swap(true, Ordering::SeqCst) {
            self.supervisor.tune_quiesced.store(false, Ordering::SeqCst);
            self._lock.take();
            self.supervisor.reconcile_last_desired().await;
        }
    }
}

impl Drop for TuneQuiesceGuard {
    fn drop(&mut self) {
        if !self.released.swap(true, Ordering::SeqCst) {
            self.supervisor.tune_quiesced.store(false, Ordering::SeqCst);
            self._lock.take();
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let sup = Arc::clone(&self.supervisor);
                handle.spawn(async move {
                    sup.reconcile_last_desired().await;
                    sup.sync_wake.notify_one();
                });
            }
        }
    }
}

impl Supervisor {
    pub fn new(
        paths: Paths,
        tesserax_bin: PathBuf,
        tesserax_version: String,
        hardware_supported: bool,
        total_memory_bytes: u64,
        shares_host_memory: bool,
        metrics: Arc<MetricsStore>,
    ) -> Arc<Self> {
        Self::new_inner(
            paths,
            tesserax_bin,
            tesserax_version,
            hardware_supported,
            total_memory_bytes,
            shares_host_memory,
            Arc::new(StatvfsDiskReader),
            metrics,
        )
    }

    pub fn with_disk_reader(
        paths: Paths,
        tesserax_bin: PathBuf,
        tesserax_version: String,
        hardware_supported: bool,
        total_memory_bytes: u64,
        disk_reader: Arc<dyn DiskReader>,
        metrics: Arc<MetricsStore>,
    ) -> Arc<Self> {
        Self::new_inner(
            paths,
            tesserax_bin,
            tesserax_version,
            hardware_supported,
            total_memory_bytes,
            true,
            disk_reader,
            metrics,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn new_inner(
        paths: Paths,
        tesserax_bin: PathBuf,
        tesserax_version: String,
        hardware_supported: bool,
        total_memory_bytes: u64,
        shares_host_memory: bool,
        disk_reader: Arc<dyn DiskReader>,
        metrics: Arc<MetricsStore>,
    ) -> Arc<Self> {
        let initial_settings = DesiredSettings {
            headroom_bytes: crate::proto::default_headroom_bytes(
                total_memory_bytes,
                shares_host_memory,
            ),
            ..DesiredSettings::default()
        };
        let (settings_tx, _) = watch::channel(initial_settings.clone());
        let halted = load_halted(&paths);
        let initial_weights = scan_weights_dir(&paths);
        let downloads = DownloadManager::new(
            paths.clone(),
            tesserax_bin.clone(),
            Arc::clone(&disk_reader),
        );
        let local_http = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap_or_else(|_| Client::new());

        Arc::new(Self {
            paths,
            tesserax_bin,
            tesserax_version,
            hardware_supported,
            total_memory_bytes,
            disk_reader,
            local_http,
            metrics,
            reconcile_lock: Mutex::new(()),
            instances: RwLock::new(BTreeMap::new()),
            halted: RwLock::new(halted),
            settings: RwLock::new(initial_settings),
            settings_tx,
            keys: RwLock::new(Vec::new()),
            decoded_keys: RwLock::new(Vec::new()),
            proxy_error: RwLock::new(None),
            weights_cache: RwLock::new(WeightsCache {
                weights: initial_weights,
                last_scanned: Some(Instant::now()),
            }),
            downloads,
            next_start_order: AtomicU64::new(0),
            sync_wake: Arc::new(Notify::new()),
            server_offset_ms: AtomicI64::new(0),
            net_probe: Mutex::new(LinkProbeManager::default()),
            router: RwLock::new(None),
            lend: OnceLock::new(),
            donate: RwLock::new(None),
            loader: RwLock::new(None),
            mentat: RwLock::new(None),
            tune: RwLock::new(None),
            tune_quiesced: AtomicBool::new(false),
            tune_quiesce_lock: Arc::new(Mutex::new(())),
            last_desired: RwLock::new(None),
        })
    }

    pub(crate) fn attach_lend(&self, backend: String) {
        self.lend.get_or_init(|| {
            crate::lend::LendManager::new(self.paths.clone(), backend, crate::lend::Docker)
        });
    }

    pub(crate) fn lend_status(&self) -> Option<crate::proto::LendStatus> {
        self.lend.get().map(|manager| crate::proto::LendStatus {
            enabled: crate::lend::lend_enabled(&self.paths),
            sessions: manager.status(),
        })
    }

    pub(crate) async fn run_lend(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) {
        let Some(manager) = self.lend.get() else {
            return;
        };
        let mut interval = tokio::time::interval(Duration::from_secs(5));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        while !*shutdown.borrow() {
            tokio::select! {
                _ = shutdown.changed() => break,
                _ = interval.tick() => {
                    if let Err(err) = manager.tick(self.server_now_ms() / 1000, crate::machine::host_available_bytes()).await {
                        eprintln!("kindling: lending: {err}");
                    }
                }
            }
        }
    }

    pub async fn attach_donate(&self, donate: Arc<DonateManager>) {
        *self.donate.write().await = Some(donate);
    }

    pub async fn attach_loader(&self, loader: Arc<LoaderManager>) {
        *self.loader.write().await = Some(loader);
    }

    pub async fn attach_mentat(&self, mentat: Arc<MentatManager>) {
        *self.mentat.write().await = Some(mentat);
    }

    pub async fn attach_tune(&self, tune: Arc<TuneManager>) {
        *self.tune.write().await = Some(tune);
    }

    pub async fn tune_manager(&self) -> Option<Arc<TuneManager>> {
        self.tune.read().await.clone()
    }

    pub async fn tune_report(&self) -> Option<TuneReport> {
        let mgr = self.tune.read().await.clone()?;
        mgr.report().await
    }

    pub fn is_tune_quiesced(&self) -> bool {
        self.tune_quiesced.load(Ordering::SeqCst)
    }

    /// Stops and blocks instances. Keeps `last_desired`/`halted`.
    pub async fn acquire_tune_quiesce(self: &Arc<Self>) -> TuneQuiesceGuard {
        let lock_guard = Arc::clone(&self.tune_quiesce_lock).lock_owned().await;
        let stopped_any = {
            let _reconcile = self.reconcile_lock.lock().await;
            self.tune_quiesced.store(true, Ordering::SeqCst);

            let handles = {
                let mut map = self.instances.write().await;
                let active_ids: Vec<String> = map
                    .iter()
                    .filter(|(_, m)| m.is_active())
                    .map(|(id, _)| id.clone())
                    .collect();
                let mut handles = Vec::with_capacity(active_ids.len());
                for id in active_ids {
                    if let Some(mut inst) = map.remove(&id) {
                        if let Some(tx) = inst.stop_tx.take() {
                            let _ = tx.send(Some(TUNE_QUIESCE_STOP_GRACE));
                        }
                        if let Some(h) = inst.task.take() {
                            handles.push(h);
                        }
                    }
                }
                handles
            };

            let had_active = !handles.is_empty();
            for h in handles {
                let _ = h.await;
            }
            had_active
        };

        // Let VRAM teardown settle.
        if stopped_any {
            tokio::time::sleep(TUNE_QUIESCE_SETTLE).await;
        }

        TuneQuiesceGuard {
            supervisor: Arc::clone(self),
            _lock: Some(lock_guard),
            released: AtomicBool::new(false),
        }
    }

    pub async fn reconcile_last_desired(self: &Arc<Self>) {
        if self.tune_quiesced.load(Ordering::SeqCst) {
            return;
        }
        let snapshot = self.last_desired.read().await.clone();
        if let Some(desired) = snapshot {
            self.apply_desired_core(desired).await;
        }
    }

    pub async fn donate_status(&self) -> Option<DonateStatus> {
        let mgr = self.donate.read().await.clone()?;
        mgr.status().await
    }

    pub async fn loader_status(&self) -> Option<LoaderStatus> {
        let mgr = self.loader.read().await.clone()?;
        mgr.status().await
    }

    pub async fn mentat_status(&self) -> Option<MentatStatus> {
        let mgr = self.mentat.read().await.clone()?;
        mgr.status().await
    }

    pub async fn mentat_control_addr(&self) -> Option<String> {
        let mgr = self.mentat.read().await.clone()?;
        mgr.control_addr().await
    }

    pub fn total_memory_bytes(&self) -> u64 {
        self.total_memory_bytes
    }

    pub async fn active_budget_sum(&self) -> u64 {
        let map = self.instances.read().await;
        map.values()
            .filter(|m| m.is_active())
            .map(ManagedInstance::effective_budget_bytes)
            .fold(0u64, u64::saturating_add)
    }

    pub async fn blocks_donate(&self) -> bool {
        if self.tune_quiesced.load(Ordering::SeqCst) {
            return true;
        }
        if let Some(tune) = self.tune.read().await.clone()
            && tune.is_active().await
        {
            return true;
        }
        let map = self.instances.read().await;
        map.values().any(|m| {
            matches!(
                m.state,
                InstanceState::Fetching | InstanceState::Loading | InstanceState::Armed
            ) || (m.desired.cluster.is_some() && m.is_active())
        })
    }

    async fn loader_store_for_instance(&self, inst: &DesiredInstance) -> Option<PathBuf> {
        if inst.gated {
            return None;
        }
        // Managed cache pins serve directly, loader store would refetch.
        if let Ok(validated) = validate_recipe(&inst.recipe_toml)
            && !validated.pinned_repos.is_empty()
            && !validated.has_p2p_only_weights()
            && revisions_cached(&self.paths, &validated.pinned_repos)
        {
            return None;
        }
        let mgr = self.loader.read().await.clone()?;
        if mgr.state().await == LoaderState::Running {
            Some(self.paths.loader_dir())
        } else {
            None
        }
    }

    pub fn update_server_time(&self, server_time_ms: u64) {
        let local_ms = now_epoch_ms();
        let offset = (server_time_ms as i128 - local_ms as i128)
            .clamp(i64::MIN as i128, i64::MAX as i128) as i64;
        self.server_offset_ms.store(offset, Ordering::Relaxed);
    }

    pub fn server_now_ms(&self) -> u64 {
        let local_ms = now_epoch_ms() as i128;
        let offset = self.server_offset_ms.load(Ordering::Relaxed) as i128;
        (local_ms + offset).max(0) as u64
    }

    pub async fn link_reports(&self) -> Option<Vec<LinkReport>> {
        self.net_probe.lock().await.reports().await
    }

    pub async fn router(&self) -> Option<RouterSpec> {
        self.router.read().await.clone()
    }

    pub fn paths(&self) -> &Paths {
        &self.paths
    }

    pub fn subscribe_settings(&self) -> watch::Receiver<DesiredSettings> {
        self.settings_tx.subscribe()
    }

    pub async fn settings(&self) -> DesiredSettings {
        self.settings.read().await.clone()
    }

    async fn p2p_env(&self) -> P2pEnv {
        let settings = self.settings.read().await;
        P2pEnv::from_desired_settings(&settings)
    }

    pub fn tesserax_bin(&self) -> &Path {
        &self.tesserax_bin
    }

    pub async fn set_proxy_error(&self, err: Option<String>) {
        *self.proxy_error.write().await = err;
    }

    pub async fn proxy_error(&self) -> Option<String> {
        self.proxy_error.read().await.clone()
    }

    pub async fn api_keys(&self) -> Vec<ApiKeyEntry> {
        self.keys.read().await.clone()
    }

    pub async fn decoded_api_keys(&self) -> Vec<DecodedApiKey> {
        self.decoded_keys.read().await.clone()
    }

    pub async fn statuses(&self) -> Vec<InstanceStatus> {
        let map = self.instances.read().await;
        map.values().map(ManagedInstance::status).collect()
    }

    pub async fn detailed_statuses(&self) -> Vec<DetailedInstanceStatus> {
        let map = self.instances.read().await;
        map.values()
            .map(|inst| DetailedInstanceStatus {
                status: inst.status(),
                model_name: inst.model_name.clone(),
                catalog_id: inst.desired.catalog_id.clone(),
                workload: inst.desired.workload.clone(),
                port: inst.port,
            })
            .collect()
    }

    pub async fn health_instances(&self) -> Vec<HealthInstance> {
        let map = self.instances.read().await;
        map.values()
            .map(|inst| HealthInstance {
                model: inst.model_name.clone(),
                state: inst.state,
            })
            .collect()
    }

    pub async fn running_endpoints(&self) -> Vec<RunningEndpoint> {
        let map = self.instances.read().await;
        map.values()
            .filter_map(|inst| {
                if inst.state != InstanceState::Running {
                    return None;
                }
                Some(RunningEndpoint {
                    instance_id: inst.desired.instance_id.clone(),
                    model_name: inst.model_name.clone(),
                    workload: inst.desired.workload.clone(),
                    port: inst.port?,
                    api_key: inst.api_key.clone()?,
                    model_card: inst.model_card.clone(),
                })
            })
            .collect()
    }

    pub fn downloads(&self) -> &Arc<DownloadManager> {
        &self.downloads
    }

    pub async fn download_inventory(&self) -> DownloadInventory {
        self.downloads.inventory().await
    }

    pub fn scan_weights(&self) -> BTreeMap<String, u64> {
        scan_weights_dir(&self.paths)
    }

    /// Cached weight sizes, refreshed at most every 5 minutes.
    pub async fn cached_weights(&self) -> BTreeMap<String, u64> {
        {
            let cache = self.weights_cache.read().await;
            if let Some(last) = cache.last_scanned
                && last.elapsed() < WEIGHTS_SCAN_INTERVAL
            {
                return cache.weights.clone();
            }
        }
        self.refresh_weights().await
    }

    pub async fn refresh_weights(&self) -> BTreeMap<String, u64> {
        let weights = scan_weights_dir(&self.paths);
        let mut cache = self.weights_cache.write().await;
        cache.weights = weights.clone();
        cache.last_scanned = Some(Instant::now());
        weights
    }
}

pub(crate) async fn instance_command(
    bin: &Path,
    paths: &Paths,
    budget_bytes: u64,
    loader_store: Option<&Path>,
    p2p: P2pEnv,
) -> Command {
    #[cfg(windows)]
    if let Some(store) = loader_store
        && let Some((_stream, session)) = crate::loader::windows::connect(store)
    {
        match require_loader_owner(bin, paths.root()).await {
            Ok(verified_bin) => {
                let mut cmd = Command::new(verified_bin);
                apply_tesserax_env(&mut cmd, paths, Some(budget_bytes), Some(store), p2p);
                cmd.env("MODEL_LOADER", crate::loader::LOADER_LOCAL_ADDR);
                cmd.env("MODEL_LOADER_LOCAL_OWNER", session.owner_id());
                cmd.env("MODEL_LOADER_LOCAL_TOKEN", session.token);
                return cmd;
            }
            Err(err) => eprintln!(
                "kindling: model-loader disabled for {}: {err:#}; upgrade tesserax to a build supporting MODEL_LOADER_LOCAL_OWNER",
                bin.display()
            ),
        }
    }
    #[cfg(windows)]
    let loader_store = None;
    let mut cmd = Command::new(bin);
    apply_tesserax_env(&mut cmd, paths, Some(budget_bytes), loader_store, p2p);
    cmd
}

#[cfg(test)]
mod supervisor_test;
