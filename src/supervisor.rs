use crate::donate::DonateManager;
use crate::downloads::{DownloadInventory, DownloadManager, in_use_revisions, revisions_cached};
use crate::guard::{
    DiskReader, INSTANCE_OOM_SCORE_ADJ, MIN_TESSERAX_LIVE_VERSION, StatvfsDiskReader,
    WEIGHTS_SCAN_INTERVAL, append_cluster_flags, append_knob_flags, append_recipe_args,
    apply_linux_isolation, check_admission, check_disk_space, check_live_disk_space,
    cleanup_linux_cgroup, dir_size_bytes, parse_fetch_progress_line, process_remove_weights,
    scan_weights_dir, should_use_mentat_cluster, tesserax_supports_live,
};
use crate::loader::LoaderManager;
use crate::machine::{P2pEnv, instance_command};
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
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::Child;
use tokio::sync::{Mutex, Notify, OwnedMutexGuard, RwLock, mpsc, watch};
use tokio::task::JoinHandle;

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
    /// When the current load attempt began, spawn and pre-port time included.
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

    /// Fetch progress as stored; load progress only while `Loading`, with the time since load start.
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
    donate: RwLock<Option<Arc<DonateManager>>>,
    loader: RwLock<Option<Arc<LoaderManager>>>,
    mentat: RwLock<Option<Arc<MentatManager>>>,
    tune: RwLock<Option<Arc<TuneManager>>>,
    tune_quiesced: AtomicBool,
    tune_quiesce_lock: Arc<Mutex<()>>,
    last_desired: RwLock<Option<DesiredState>>,
}

/// RAII GPU quiesce lock held while a `pause_running = true` tune job executes.
/// Stops active serving instances on acquisition, prevents new instances from starting
/// while held, and automatically reconciles the last desired state on release or drop.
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
            donate: RwLock::new(None),
            loader: RwLock::new(None),
            mentat: RwLock::new(None),
            tune: RwLock::new(None),
            tune_quiesced: AtomicBool::new(false),
            tune_quiesce_lock: Arc::new(Mutex::new(())),
            last_desired: RwLock::new(None),
        })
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

    /// Acquires the exclusive GPU quiesce lock for a tune run: gracefully stops all
    /// currently active serving instances (preserving `last_desired` and `halted`),
    /// waits briefly for VRAM teardown, and blocks starting new instances until the
    /// returned `TuneQuiesceGuard` is released or dropped.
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

    pub async fn has_blocking_instance_for_donate(&self) -> bool {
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
        // A fully downloaded pin in the managed cache serves the launch directly. The loader
        // store is a separate cache, so using it here would fetch the same files again.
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

    /// Returns cached weight directory sizes, refreshing at most every 5 minutes.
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

    pub async fn apply_desired(self: &Arc<Self>, desired: DesiredState) {
        let desired_tune = desired.tune.clone();
        self.apply_desired_core(desired).await;

        // Reconcile optional Portal-dispatched tune job outside `reconcile_lock` so
        // acquiring/releasing the GPU quiesce lock never deadlocks with `apply_desired`.
        if let Some(tune) = self.tune.read().await.clone() {
            tune.apply_desired(desired_tune).await;
        }
    }

    async fn apply_desired_core(self: &Arc<Self>, desired: DesiredState) {
        crate::machine::use_engine(&self.tesserax_bin, &self.paths).await;
        {
            // The control socket and local.toml watcher can apply the same change concurrently.
            // Serialize through admission and task registration without blocking status readers.
            let _guard = self.reconcile_lock.lock().await;
            *self.last_desired.write().await = Some(desired.clone());

            // Update settings and notify proxy listener if bind or port changed.
            // Use `send_replace` so the channel updates even before `run_proxy` subscribes.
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

            // Filter and store LAN router routes (local interface networks only; loopback allowed in debug builds).
            let local_ifaces = interfaces();
            let filtered_router = desired
                .router
                .map(|spec| filter_router_spec(spec, &local_ifaces, cfg!(debug_assertions)));
            *self.router.write().await = filtered_router;

            // Pinned downloads. Revisions used by a desired or still-running instance are
            // protected from removal until this apply finishes.
            let desired_in_use = in_use_revisions(&desired.instances);
            let mut in_use = desired_in_use.clone();
            in_use.extend(in_use_revisions(
                self.instances.read().await.values().map(|m| &m.desired),
            ));
            let p2p_env = P2pEnv::from_desired_settings(&desired.settings);
            self.downloads.set_p2p(p2p_env);
            self.downloads.apply(desired.downloads.as_deref(), in_use);

            // Process requested weight removals (only valid, unused, unpinned repos) and refresh
            // cache immediately.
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

            // Update optional managed mentat mesh before loader and cluster instances so
            // model-loader and tesserax ranks can immediately use its endpoint.
            if let Some(mentat) = self.mentat.read().await.clone() {
                mentat.apply_desired(desired.mentat.clone()).await;
            }

            // Update optional model-loader (Phase 10) before launching instances so non-gated instances
            // can immediately see the updated catalog/state.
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

            // While an exclusive GPU tune lock is held, keep `last_desired` updated but
            // defer starting or restarting any serving instances until the lock releases.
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

                    // Check if already running/tracked with identical spec, or differing only in cluster.launch_at.
                    // Re-evaluate `hf_token_missing` if the user has since added an HF token.
                    let handled_existing = {
                        let mut map = self.instances.write().await;
                        if let Some(existing) = map.get_mut(&inst.instance_id) {
                            let hf_recheck = existing.state == InstanceState::Failed
                                && existing.reason == Some(InstanceReason::HfTokenMissing)
                                && read_trimmed_secret(&self.paths.hf_token_file()).is_some();
                            if existing.desired == inst && !hf_recheck {
                                Some(existing.model_name.clone())
                            } else if differs_only_in_launch_at(&existing.desired, &inst) {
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

                    // Stop previous runner for this instance_id if config or start_seq changed.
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

                    // If previously halted by the daemon at this start_seq (or higher), do not restart.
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

                    // Validate recipe, knobs, and cluster spec before touching disk or spawning anything.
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

                    // A live recipe needs the installed engine to be new enough whatever the
                    // desired state says, since an older engine refuses `--task live` at launch.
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

                    // Write validated recipe.toml atomically (needed by `tesserax size`, `fetch`, `serve`).
                    let recipe_path = self.paths.instance_recipe_file(&inst.instance_id);
                    if let Err(err) = write_atomic(&recipe_path, inst.recipe_toml.as_bytes(), false)
                    {
                        eprintln!(
                            "kindling: failed to write recipe for {}: {}",
                            inst.instance_id, err
                        );
                        append_instance_refusal_log(
                            &self.paths,
                            &inst.instance_id,
                            InstanceReason::InvalidRecipe,
                            &format!("failed to write recipe.toml: {err}"),
                        );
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

                    // Disk space check before `fetch`: require disk_bytes + 5 GiB if uncached.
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
                            need_bytes,
                        )
                        .await;
                        self.insert_terminal(
                            inst,
                            model_name,
                            InstanceState::Failed,
                            InstanceReason::DiskFull,
                            need_bytes,
                        )
                        .await;
                        continue;
                    }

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

                    // Insert `Fetching` entry BEFORE spawning so `supervise_instance` always finds
                    // its entry and subsequent instances in this batch count its budget.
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

    /// Stops the most recently started active (`fetching|loading|running`) instance due to
    /// memory pressure, marks it `stopped`/`low_memory`, and records it in `halted.json`.
    pub async fn stop_newest_for_low_memory(&self, grace: Duration) -> Option<String> {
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
        // Clear `last_desired` before stopping any active tune job so releasing its
        // quiesce guard during shutdown never restarts serving instances.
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

    async fn record_halted(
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

    async fn update_instance<F>(&self, instance_id: &str, f: F)
    where
        F: FnOnce(&mut ManagedInstance),
    {
        let mut map = self.instances.write().await;
        if let Some(inst) = map.get_mut(instance_id)
            && inst.stop_tx.is_some()
        {
            let previous = inst.state;
            f(inst);
            // Report readiness immediately instead of waiting for the next portal heartbeat.
            if previous != inst.state && inst.state == InstanceState::Running {
                self.sync_wake.notify_one();
            }
        }
    }

    async fn supervise_instance(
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

        // Cluster instances wait for synchronized `launch_at`, spawn once, and never locally restart.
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

            // Wait for port file and /health == 200, then wait for exit or stop.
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
            // Rank 0: wait for port file and /health == 200, then run until exit or stop.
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
            // Follower rank (> 0): stays Loading while alive, registers no RunningEndpoint.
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

        // Any exit of a launched cluster process: no local restart, record rank_exit in halted.json.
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

    #[allow(clippy::too_many_arguments)]
    async fn run_fetch(
        &self,
        id: &str,
        instance_dir: &Path,
        profile: Option<&str>,
        log_path: &Path,
        validated: &ValidatedRecipe,
        disk_bytes: u64,
        budget_bytes: u64,
        loader_store: Option<&Path>,
        stop_rx: &mut watch::Receiver<Option<Duration>>,
    ) -> FetchOutcome {
        let Ok((stdout_log, stderr_log)) = open_truncated_log(log_path) else {
            return FetchOutcome::Failed;
        };

        let initial_repo_bytes = self.repo_bytes(&validated.repos);

        let p2p_env = self.p2p_env().await;
        let Some(mut cmd) = prepare_until_stop(
            stop_rx,
            instance_command(
                &self.tesserax_bin,
                &self.paths,
                budget_bytes,
                loader_store,
                p2p_env,
            ),
        )
        .await
        else {
            return FetchOutcome::Stopped;
        };
        append_recipe_args(&mut cmd, instance_dir, profile);
        cmd.arg("fetch");
        cmd.stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(err) => {
                eprintln!("kindling: failed to spawn tesserax fetch for {id}: {err}");
                return FetchOutcome::Failed;
            }
        };

        let (line_tx, mut line_rx) = mpsc::channel::<String>(64);
        let mut stdout_task = child
            .stdout
            .take()
            .map(|out| spawn_fetch_stream_reader(out, stdout_log, line_tx.clone()));
        let mut stderr_task = child
            .stderr
            .take()
            .map(|err| spawn_fetch_stream_reader(err, stderr_log, line_tx.clone()));
        drop(line_tx);

        let mut live_totals: BTreeMap<String, u64> = BTreeMap::new();
        let mut live_dones: BTreeMap<String, u64> = BTreeMap::new();
        let mut lines_closed = false;

        let handle_line = |line: &str,
                           live_totals: &mut BTreeMap<String, u64>,
                           live_dones: &mut BTreeMap<String, u64>|
         -> Option<(u64, u64)> {
            let sample = parse_fetch_progress_line(line)?;
            let key = sample.repo.unwrap_or_else(|| "__default__".to_string());
            live_totals.insert(key.clone(), sample.total);
            if let Some(d) = sample.done {
                live_dones.insert(key, d);
            }
            let total = live_totals
                .values()
                .copied()
                .fold(0u64, u64::saturating_add);
            let done = live_dones.values().copied().fold(0u64, u64::saturating_add);
            Some((done, total))
        };

        let mut ticker = tokio::time::interval(Duration::from_secs(1));
        loop {
            tokio::select! {
                status = child.wait() => {
                    if let Some(t) = stdout_task.take() {
                        let _ = t.await;
                    }
                    if let Some(t) = stderr_task.take() {
                        let _ = t.await;
                    }
                    while let Ok(line) = line_rx.try_recv() {
                        if let Some((reported_done, reported_total)) =
                            handle_line(&line, &mut live_totals, &mut live_dones)
                        {
                            let disk_done = self.repo_bytes(&validated.repos);
                            let done = disk_done.max(reported_done);
                            let total = if disk_bytes > 0 { disk_bytes } else { reported_total };
                            self.update_instance(id, |m| {
                                m.progress = Some(FetchProgress { done, total, ..Default::default() });
                            })
                            .await;
                            if disk_bytes == 0 {
                                let written = disk_done
                                    .saturating_sub(initial_repo_bytes)
                                    .max(reported_done);
                                let remaining = reported_total.saturating_sub(written);
                                if let Err(detail) = check_live_disk_space(
                                    &self.paths,
                                    remaining,
                                    self.disk_reader.as_ref(),
                                ) {
                                    eprintln!("kindling: live disk check failed for {id}: {detail}");
                                    return FetchOutcome::DiskFull;
                                }
                            }
                        }
                    }
                    return if status.is_ok_and(|s| s.success()) {
                        FetchOutcome::Ok
                    } else {
                        FetchOutcome::Failed
                    };
                }
                maybe_line = line_rx.recv(), if !lines_closed => {
                    match maybe_line {
                        Some(line) => {
                            if let Some((reported_done, reported_total)) =
                                handle_line(&line, &mut live_totals, &mut live_dones)
                            {
                                let disk_done = self.repo_bytes(&validated.repos);
                                let done = disk_done.max(reported_done);
                                let total = if disk_bytes > 0 { disk_bytes } else { reported_total };
                                self.update_instance(id, |m| {
                                    m.progress = Some(FetchProgress { done, total, ..Default::default() });
                                })
                                .await;
                                if disk_bytes == 0 {
                                    let written = disk_done
                                        .saturating_sub(initial_repo_bytes)
                                        .max(reported_done);
                                    let remaining = reported_total.saturating_sub(written);
                                    if let Err(detail) = check_live_disk_space(
                                        &self.paths,
                                        remaining,
                                        self.disk_reader.as_ref(),
                                    ) {
                                        eprintln!("kindling: live disk check failed for {id}: {detail}");
                                        terminate_child_with_grace(&mut child, Duration::from_secs(5)).await;
                                        if let Some(t) = stdout_task.take() {
                                            t.abort();
                                        }
                                        if let Some(t) = stderr_task.take() {
                                            t.abort();
                                        }
                                        return FetchOutcome::DiskFull;
                                    }
                                }
                            }
                        }
                        None => {
                            lines_closed = true;
                        }
                    }
                }
                _ = ticker.tick() => {
                    let disk_done = self.repo_bytes(&validated.repos);
                    let reported_done = live_dones.values().copied().fold(0u64, u64::saturating_add);
                    let reported_total = live_totals.values().copied().fold(0u64, u64::saturating_add);
                    let done = disk_done.max(reported_done);
                    let total = if disk_bytes > 0 { disk_bytes } else { reported_total };
                    self.update_instance(id, |m| {
                        m.progress = Some(FetchProgress { done, total, ..Default::default() });
                    })
                    .await;
                    if disk_bytes == 0 {
                        let written = disk_done
                            .saturating_sub(initial_repo_bytes)
                            .max(reported_done);
                        let remaining = reported_total.saturating_sub(written);
                        if let Err(detail) = check_live_disk_space(
                            &self.paths,
                            remaining,
                            self.disk_reader.as_ref(),
                        ) {
                            eprintln!("kindling: live disk check failed for {id}: {detail}");
                            terminate_child_with_grace(&mut child, Duration::from_secs(5)).await;
                            if let Some(t) = stdout_task.take() {
                                t.abort();
                            }
                            if let Some(t) = stderr_task.take() {
                                t.abort();
                            }
                            return FetchOutcome::DiskFull;
                        }
                    }
                }
                _ = stop_rx.changed() => {
                    if let Some(grace) = stop_grace(stop_rx) {
                        terminate_child_with_grace(&mut child, grace).await;
                        if let Some(t) = stdout_task.take() {
                            t.abort();
                        }
                        if let Some(t) = stderr_task.take() {
                            t.abort();
                        }
                        return FetchOutcome::Stopped;
                    }
                }
            }
        }
    }

    async fn handle_crash(
        &self,
        id: &str,
        start_seq: u64,
        need_bytes: Option<u64>,
        crash_times: &mut VecDeque<Instant>,
        stop_rx: &mut watch::Receiver<Option<Duration>>,
    ) -> bool {
        let now = Instant::now();
        crash_times.push_back(now);
        while let Some(&front) = crash_times.front() {
            if now.duration_since(front) > CRASH_WINDOW {
                crash_times.pop_front();
            } else {
                break;
            }
        }

        if crash_times.len() >= MAX_CRASHES_IN_WINDOW {
            self.record_halted(
                id,
                start_seq,
                InstanceState::Failed,
                InstanceReason::Crashed,
                need_bytes,
            )
            .await;
            self.update_instance(id, |m| {
                m.state = InstanceState::Failed;
                m.reason = Some(InstanceReason::Crashed);
                m.progress = None;
            })
            .await;
            return false;
        }

        // Keep the budget reserved during backoff. The next fetch or serve attempt
        // clears the reason; only exhausting the retry limit is terminal.
        self.update_instance(id, |m| {
            if m.state == InstanceState::Running {
                m.state = InstanceState::Loading;
                m.resident_bytes = 0;
                m.load_seconds = None;
            }
            m.reason = Some(InstanceReason::Crashed);
            m.progress = None;
        })
        .await;

        let delay_idx = crash_times
            .len()
            .saturating_sub(1)
            .min(CRASH_BACKOFF_SECS.len() - 1);
        let delay = Duration::from_secs(CRASH_BACKOFF_SECS[delay_idx]);
        tokio::select! {
            _ = tokio::time::sleep(delay) => true,
            _ = stop_rx.changed() => stop_rx.borrow().is_none(),
        }
    }

    async fn poll_health(&self, port: u16, api_key: &str) -> Health {
        let url = format!("http://127.0.0.1:{port}/health");
        let Ok(resp) = self.local_http.get(&url).bearer_auth(api_key).send().await else {
            return Health::Down;
        };
        match resp.status().as_u16() {
            200 => Health::Ready,
            503 => Health::Loading(
                resp.json::<Value>()
                    .await
                    .ok()
                    .and_then(|body| load_progress(&body)),
            ),
            _ => Health::Down,
        }
    }

    async fn record_loading(&self, id: &str, trace: &mut LoadTrace, p: FetchProgress) {
        if let Some(phase) = p.phase {
            trace.phase(phase);
        }
        self.update_instance(id, |m| {
            if m.state == InstanceState::Loading {
                m.progress = Some(p);
            }
        })
        .await;
    }

    async fn fetch_model_card(
        &self,
        port: u16,
        api_key: &str,
        model_name: &str,
    ) -> (Option<f64>, u64, Option<Value>) {
        let url = format!("http://127.0.0.1:{port}/v1/models");
        let Ok(resp) = self.local_http.get(&url).bearer_auth(api_key).send().await else {
            return (None, 0, None);
        };
        let Ok(body) = resp.json::<Value>().await else {
            return (None, 0, None);
        };
        let card = body
            .get("data")
            .and_then(|d| d.as_array())
            .and_then(|arr| arr.first())
            .cloned();
        let Some(mut card_obj) = card else {
            return (None, 0, None);
        };
        let load_seconds = card_obj.get("load_seconds").and_then(|v| v.as_f64());
        let resident_bytes = card_obj.get("bytes").and_then(|v| v.as_u64()).unwrap_or(0);
        if let Some(map) = card_obj.as_object_mut() {
            map.insert("id".to_string(), Value::String(model_name.to_string()));
        }
        (load_seconds, resident_bytes, Some(card_obj))
    }

    fn repo_bytes(&self, repos: &[String]) -> u64 {
        let hf_root = self.paths.recipes_hf_dir();
        repos
            .iter()
            .filter_map(|repo| {
                let (owner, name) = repo.split_once('/')?;
                Some(dir_size_bytes(&hf_root.join(owner).join(name)))
            })
            .sum()
    }
}

pub async fn terminate_child(child: &mut Child) {
    terminate_child_with_grace(child, STOP_GRACE_PERIOD).await;
}

pub async fn terminate_child_with_grace(child: &mut Child, grace: Duration) {
    if let Some(pid) = child.id() {
        terminate_pid(pid);
    }
    match tokio::time::timeout(grace, child.wait()).await {
        Ok(_) => {}
        Err(_) => {
            if let Some(pid) = child.id() {
                kill_pid(pid);
            }
            let _ = child.wait().await;
        }
    }
}

pub fn version_satisfies(bundled: &str, min_required: &str) -> bool {
    let min_clean = min_required.trim().trim_start_matches(">=").trim();
    let Ok(cur) = semver::Version::parse(bundled.trim()) else {
        return false;
    };
    let Ok(req) = semver::Version::parse(min_clean) else {
        return false;
    };
    cur >= req
}

/// Answer of a child's `/health`. `Loading` carries the open step when the body names one.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Health {
    Ready,
    Loading(Option<FetchProgress>),
    Down,
}

/// Phase timings of one load, written next to the instance log for performance investigations.
#[derive(Serialize)]
struct LoadTrace {
    #[serde(skip)]
    start: Instant,
    port_s: Option<f64>,
    ready_s: Option<f64>,
    phases: Vec<PhaseAt>,
}

#[derive(Serialize)]
struct PhaseAt {
    phase: LoadPhase,
    at_s: f64,
}

impl LoadTrace {
    fn new(start: Instant) -> Self {
        Self {
            start,
            port_s: None,
            ready_s: None,
            phases: Vec::new(),
        }
    }

    fn now(&self) -> f64 {
        (self.start.elapsed().as_secs_f64() * 1000.0).round() / 1000.0
    }

    fn port(&mut self) {
        self.port_s = Some(self.now());
    }

    fn phase(&mut self, phase: LoadPhase) {
        if self.phases.last().is_none_or(|p| p.phase != phase) {
            let at_s = self.now();
            self.phases.push(PhaseAt { phase, at_s });
        }
    }

    fn finish(&mut self, instance_dir: &Path) {
        self.ready_s = Some(self.now());
        if let Ok(bytes) = serde_json::to_vec_pretty(self) {
            let _ = write_atomic(&instance_dir.join("load-timings.json"), &bytes, false);
        }
    }
}

impl FetchProgress {
    fn loading() -> Self {
        Self {
            phase: Some(LoadPhase::Loading),
            ..Self::default()
        }
    }
}

/// Phase of a load step, from its name's first word. A prefix match keeps model names out of it.
fn phase_of(name: &str) -> Option<LoadPhase> {
    let starts = |p: &str| {
        name.get(..p.len())
            .is_some_and(|h| h.eq_ignore_ascii_case(p))
    };
    if starts("warm") {
        Some(LoadPhase::Warming)
    } else if starts("compil") {
        Some(LoadPhase::Compiling)
    } else if starts("read") || starts("weights") {
        Some(LoadPhase::Reading)
    } else {
        None
    }
}

/// The step to show from a `/health` 503 body: the deepest open step with a known total, else the
/// deepest open step with `total` 0. `None` when the body lists no usable step.
fn load_progress(body: &Value) -> Option<FetchProgress> {
    struct Step<'a> {
        id: u64,
        parent: Option<u64>,
        name: &'a str,
        done: u64,
        total: u64,
    }
    const MAX_STEPS: usize = 256;
    const SAFE: u64 = (1 << 53) - 1;
    let steps: Vec<Step> = body
        .get("progress")?
        .as_array()?
        .iter()
        .take(MAX_STEPS)
        .filter_map(|s| {
            Some(Step {
                id: s.get("id")?.as_u64()?,
                parent: s.get("parent").and_then(Value::as_u64),
                name: s.get("name").and_then(Value::as_str).unwrap_or(""),
                done: s.get("done")?.as_u64()?.min(SAFE),
                total: s
                    .get("total")
                    .and_then(Value::as_u64)
                    .unwrap_or(0)
                    .min(SAFE),
            })
        })
        .collect();
    let up = |i: usize| {
        let parent = steps[i].parent?;
        steps.iter().position(|s| s.id == parent)
    };
    // `take` bounds a malformed parent cycle.
    let chain = |i: usize| std::iter::successors(Some(i), |&i| up(i)).take(steps.len());
    let pick = |known: bool| {
        (0..steps.len())
            .filter(|&i| !known || steps[i].total > 0)
            .min_by_key(|&i| (std::cmp::Reverse(chain(i).count()), steps[i].id))
    };
    let at = pick(true).or_else(|| pick(false))?;
    let step = &steps[at];
    let phase = chain(at)
        .find_map(|i| phase_of(steps[i].name))
        .unwrap_or(LoadPhase::Loading);
    Some(FetchProgress {
        done: if step.total > 0 {
            step.done.min(step.total)
        } else {
            step.done
        },
        total: step.total,
        phase: Some(phase),
        elapsed_s: None,
    })
}

async fn prepare_until_stop<T>(
    stop_rx: &mut watch::Receiver<Option<Duration>>,
    prepare: impl Future<Output = T>,
) -> Option<T> {
    let prepared = tokio::select! {
        biased;
        _ = stop_rx.wait_for(Option::is_some) => return None,
        prepared = prepare => prepared,
    };
    stop_rx.borrow().is_none().then_some(prepared)
}

#[tokio::test]
async fn stop_cancels_pending_preparation_and_prevents_another_launch() {
    let (tx, mut rx) = watch::channel(None);
    let pending = prepare_until_stop(&mut rx, async {
        tx.send(Some(Duration::ZERO)).unwrap();
        std::future::pending::<()>().await
    });
    assert!(
        tokio::time::timeout(Duration::from_secs(1), pending)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        prepare_until_stop(&mut rx, async { panic!("started after stop") })
            .await
            .is_none()
    );
}

fn stop_grace(rx: &watch::Receiver<Option<Duration>>) -> Option<Duration> {
    *rx.borrow()
}

pub fn generate_internal_key() -> String {
    let mut buf = [0u8; 32];
    rand::rng().fill_bytes(&mut buf);
    URL_SAFE_NO_PAD.encode(buf)
}

fn load_halted(paths: &Paths) -> BTreeMap<String, HaltedRecord> {
    let Ok(raw) = fs::read_to_string(paths.halted_file()) else {
        return BTreeMap::new();
    };
    let Ok(map) = serde_json::from_str::<BTreeMap<String, HaltedRecordWire>>(&raw) else {
        return BTreeMap::new();
    };
    map.into_iter()
        .map(|(k, v)| {
            let rec = match v {
                HaltedRecordWire::Rich(r) => r,
                HaltedRecordWire::LegacySeq(start_seq) => HaltedRecord {
                    start_seq,
                    state: InstanceState::Failed,
                    reason: InstanceReason::Crashed,
                    need_bytes: None,
                },
            };
            (k, rec)
        })
        .collect()
}

fn format_utc_timestamp() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    let hour = rem / 3600;
    let minute = (rem % 3600) / 60;
    let second = rem % 60;
    // Civil date from days since 1970-01-01 (Howard Hinnant algorithm).
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + if month <= 2 { 1 } else { 0 };
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}

fn append_instance_refusal_log(
    paths: &Paths,
    instance_id: &str,
    reason: InstanceReason,
    detail: &str,
) {
    let log_path = paths.instance_log_file(instance_id);
    if let Some(parent) = log_path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    let reason_str = serde_json::to_value(reason)
        .ok()
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_else(|| format!("{reason:?}"));
    let ts = format_utc_timestamp();
    let mut opts = OpenOptions::new();
    opts.create(true).append(true);
    create_mode(&mut opts, 0o644);
    if let Ok(mut f) = opts.open(&log_path) {
        let _ = writeln!(f, "[{ts}] kindling: refused ({reason_str}): {detail}");
    }
    let _ = set_mode(&log_path, 0o644);
}

pub fn open_truncated_log(path: &Path) -> std::io::Result<(fs::File, fs::File)> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    if let Ok(meta) = fs::metadata(path)
        && meta.len() > MAX_LOG_BYTES
    {
        let mut f = fs::File::open(path)?;
        let start = meta.len() - MAX_LOG_BYTES;
        f.seek(SeekFrom::Start(start))?;
        let mut tail = Vec::with_capacity(MAX_LOG_BYTES as usize);
        f.read_to_end(&mut tail)?;
        drop(f);
        let mut out = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(path)?;
        out.write_all(&tail)?;
    }

    let stdout_file = {
        let mut opts = OpenOptions::new();
        opts.create(true).append(true);
        create_mode(&mut opts, 0o644);
        opts.open(path)?
    };
    let _ = set_mode(path, 0o644);
    let stderr_file = stdout_file.try_clone()?;
    Ok((stdout_file, stderr_file))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FetchOutcome {
    Ok,
    Failed,
    DiskFull,
    Stopped,
}

const MAX_FETCH_LINE_BYTES: usize = 8192;

fn spawn_fetch_stream_reader<R>(
    mut reader: R,
    mut log_file: fs::File,
    tx: mpsc::Sender<String>,
) -> JoinHandle<()>
where
    R: AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut chunk = [0u8; 4096];
        let mut pending: Vec<u8> = Vec::new();
        loop {
            match reader.read(&mut chunk).await {
                Ok(0) => break,
                Ok(n) => {
                    let slice = &chunk[..n];
                    let _ = log_file.write_all(slice);
                    for &b in slice {
                        if b == b'\n' || b == b'\r' {
                            if !pending.is_empty() {
                                let line = String::from_utf8_lossy(&pending).into_owned();
                                pending.clear();
                                if tx.send(line).await.is_err() {
                                    return;
                                }
                            }
                        } else if pending.len() < MAX_FETCH_LINE_BYTES {
                            pending.push(b);
                        }
                    }
                }
                Err(_) => break,
            }
        }
        if !pending.is_empty() {
            let line = String::from_utf8_lossy(&pending).into_owned();
            let _ = tx.send(line).await;
        }
    })
}

fn differs_only_in_launch_at(old: &DesiredInstance, new: &DesiredInstance) -> bool {
    if old.start_seq != new.start_seq {
        return false;
    }
    let (Some(old_c), Some(new_c)) = (&old.cluster, &new.cluster) else {
        return false;
    };
    if old_c.launch_at == new_c.launch_at {
        return false;
    }
    let mut cloned = old.clone();
    if let Some(ref mut c) = cloned.cluster {
        c.launch_at = new_c.launch_at;
    }
    cloned == *new
}

fn is_valid_verb_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 32
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn validate_mentat_cluster_spec(mentat: &MentatClusterSpec) -> Result<(), String> {
    let group = mentat.group.trim();
    if group.is_empty()
        || group.len() > 64
        || !group
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(format!("invalid cluster mentat group `{}`", mentat.group));
    }
    if mentat.ranks == 0 || mentat.ranks > 16 {
        return Err(format!(
            "cluster mentat ranks {} must be between 1 and 16",
            mentat.ranks
        ));
    }
    if let Some(ref shape) = mentat.shape {
        let s = shape.trim();
        if !matches!(s, "mesh" | "ring") {
            return Err(format!(
                "invalid cluster mentat shape `{shape}` (expected mesh or ring)"
            ));
        }
        if s == "ring" && !(2..=4).contains(&mentat.ranks) {
            return Err(format!(
                "cluster mentat ring shape requires 2..=4 ranks, got {}",
                mentat.ranks
            ));
        }
    }
    if let Some(port) = mentat.peer_port
        && port == 0
    {
        return Err("cluster mentat peer_port must be positive".to_string());
    }
    Ok(())
}

/// Validates a `ClusterSpec` against local interfaces and `/sys/class/infiniband`.
pub fn validate_cluster_spec(cluster: &ClusterSpec, ifaces: &[Interface]) -> Result<(), String> {
    if let Some(ref mentat) = cluster.mentat {
        validate_mentat_cluster_spec(mentat)?;
        if cluster.peers.is_empty() {
            return Ok(());
        }
    }

    if cluster.peers.len() < 2 || cluster.peers.len() > 16 {
        return Err(format!(
            "cluster peers count {} must be between 2 and 16",
            cluster.peers.len()
        ));
    }
    let rank = cluster.rank as usize;
    if rank >= cluster.peers.len() {
        return Err(format!(
            "cluster rank {} out of range for {} peers",
            cluster.rank,
            cluster.peers.len()
        ));
    }

    let mut parsed: Vec<SocketAddrV4> = Vec::with_capacity(cluster.peers.len());
    for peer in &cluster.peers {
        let addr = peer
            .parse::<SocketAddrV4>()
            .map_err(|_| format!("invalid cluster peer address `{peer}`"))?;
        if !(29500..=29599).contains(&addr.port()) {
            return Err(format!(
                "cluster peer `{peer}` port must be in 29500..=29599"
            ));
        }
        parsed.push(addr);
    }

    let self_ip = *parsed[rank].ip();
    if self_ip.is_loopback() {
        for peer in &parsed {
            if !peer.ip().is_loopback() {
                return Err(format!(
                    "cluster peer `{peer}` must be loopback when peers[rank] is loopback"
                ));
            }
        }
    } else {
        let matched_net = ifaces
            .iter()
            .flat_map(|iface| iface.addrs.iter().copied())
            .find(|&(local_ip, prefix)| local_ip == self_ip && prefix < 32);
        let Some((local_ip, prefix)) = matched_net else {
            return Err(format!(
                "cluster peers[rank] IP `{self_ip}` is not an address on any local interface"
            ));
        };
        for peer in &parsed {
            if !ipv4_in_cidr(*peer.ip(), local_ip, prefix) {
                return Err(format!(
                    "cluster peer `{peer}` lies outside local interface network {local_ip}/{prefix}"
                ));
            }
        }
    }

    for verb in &cluster.verbs {
        if !is_valid_verb_name(verb) {
            return Err(format!("invalid cluster verbs device `{verb}`"));
        }
        if !Path::new("/sys/class/infiniband").join(verb).exists() {
            return Err(format!(
                "cluster verbs device `/sys/class/infiniband/{verb}` does not exist"
            ));
        }
    }

    Ok(())
}

#[cfg(test)]
mod load_progress_tests {
    use super::*;
    use serde_json::json;

    fn shown(body: Value) -> Option<(u64, u64, LoadPhase)> {
        load_progress(&body).map(|p| (p.done, p.total, p.phase.unwrap()))
    }

    #[test]
    fn deepest_known_total_wins_and_unknown_child_defers_to_parent() {
        let body = json!({"progress": [
            {"id": 1, "parent": null, "name": "load m", "done": 0, "total": null},
            {"id": 2, "parent": 1, "name": "weights", "done": 40, "total": 100},
            {"id": 3, "parent": 2, "name": "read", "done": 9_000_000, "total": null},
        ]});
        assert_eq!(shown(body), Some((40, 100, LoadPhase::Reading)));

        let body = json!({"progress": [
            {"id": 1, "parent": null, "name": "load m", "done": 0, "total": null},
            {"id": 2, "parent": 1, "name": "warm plans", "done": 3, "total": 20},
            {"id": 3, "parent": 2, "name": "warm decode 1", "done": 0, "total": null},
            {"id": 4, "parent": 3, "name": "compiling kernels", "done": 5, "total": 8},
        ]});
        assert_eq!(shown(body), Some((5, 8, LoadPhase::Compiling)));
    }

    #[test]
    fn unknown_total_reports_zero_and_phase_comes_from_the_step_or_its_parents() {
        let body = json!({"progress": [
            {"id": 1, "parent": null, "name": "load m", "done": 0, "total": null},
            {"id": 2, "parent": 1, "name": "compile", "done": 7, "total": 0},
        ]});
        assert_eq!(shown(body), Some((7, 0, LoadPhase::Compiling)));
        let body = json!({"progress": [{"id": 9, "parent": null, "name": "load thread-7b", "done": 1, "total": null}]});
        assert_eq!(shown(body), Some((1, 0, LoadPhase::Loading)));
    }

    #[test]
    fn bad_entries_are_skipped_and_bad_bodies_give_none() {
        let body = json!({"progress": [
            {"id": "x", "name": "warm plans", "done": 1, "total": 2},
            {"id": 1, "parent": 77, "name": "warm plans", "done": 50, "total": 10},
            {"id": 2, "parent": 3, "name": "read", "done": 1},
            {"id": 3, "parent": 2, "name": "read", "done": 1},
        ]});
        assert_eq!(shown(body), Some((10, 10, LoadPhase::Warming)));
        let cycle = json!({"progress": [
            {"id": 2, "parent": 3, "name": "read", "done": 1},
            {"id": 3, "parent": 2, "name": "read", "done": 2},
        ]});
        assert_eq!(shown(cycle), Some((1, 0, LoadPhase::Reading)));
        for body in [
            json!({}),
            json!({"progress": {}}),
            json!({"progress": []}),
            json!([]),
        ] {
            assert_eq!(load_progress(&body), None);
        }
    }

    #[test]
    fn counts_stay_within_json_safe_integers() {
        let body =
            json!({"progress": [{"id": 1, "name": "x", "done": u64::MAX, "total": u64::MAX}]});
        assert_eq!(
            shown(body),
            Some(((1 << 53) - 1, (1 << 53) - 1, LoadPhase::Loading))
        );
    }
}
