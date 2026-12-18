use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeviceCodeRequest {
    pub hostname: String,
    pub os: String,
    pub arch: String,
    pub daemon_version: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeviceCodeResponse {
    pub device_code: String,
    pub user_code: String,
    pub verification_uri: String,
    pub verification_uri_complete: String,
    pub expires_in: u64,
    pub interval: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeviceTokenRequest {
    pub device_code: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeviceTokenResponse {
    pub machine_id: String,
    pub machine_token: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorBody {
    pub error: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncRequest {
    pub daemon_version: String,
    pub tesserax_version: String,
    pub install_mode: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub install_origin: Option<String>,
    pub applied_generation: u64,
    pub hf_token_set: bool,
    pub machine: MachineInventory,
    pub live: LiveTelemetry,
    pub instances: Vec<InstanceStatus>,
    pub buckets: Vec<UsageBucket>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub net: Option<NetInventory>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub links: Option<Vec<LinkReport>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub donate: Option<DonateStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loader: Option<LoaderStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mentat: Option<MentatStatus>,
    /// Present on every machine that supports downloads, even when empty.
    /// Absent means the daemon predates downloads.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub download_inventory: Option<crate::downloads::DownloadInventory>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tune: Option<TuneReport>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TuneReport {
    pub run_id: String,
    pub status: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DonateState {
    Off,
    Waiting,
    Encoding,
    Resting,
    Paused,
    Unsupported,
    NoGpuProbe,
    Error,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DonateStatus {
    pub state: DonateState,
    pub active_s_total: u64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LoaderState {
    Off,
    Starting,
    Running,
    Unsupported,
    Error,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LoaderStatus {
    pub state: LoaderState,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MentatStatus {
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control_addr: Option<String>,
    pub peers_seen: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct NetInventory {
    pub interfaces: Vec<NetInterface>,
    pub memlock_unlimited: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct NetInterface {
    pub name: String,
    pub addrs: Vec<String>,
    pub default_route: bool,
    pub rdma: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LinkReport {
    pub machine_id: String,
    pub local_addr: String,
    pub peer_addr: String,
    pub ok: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MachineInventory {
    pub hostname: String,
    pub os: String,
    pub arch: String,
    pub device: String,
    pub backend: String,
    pub device_arch: String,
    pub driver: String,
    pub shares_host_memory: bool,
    pub device_memory_bytes: u64,
    pub host_memory_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct LiveTelemetry {
    pub host_available_bytes: u64,
    pub device_free_bytes: Option<u64>,
    pub disk_free_bytes: u64,
    pub weights: BTreeMap<String, u64>,
    pub proxy_error: Option<String>,
    /// Whole-device GPU utilization 0..=100, own processes included.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_util_pct: Option<u8>,
    /// Whole-host CPU utilization 0..=100 since the previous sync.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_util_pct: Option<u8>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum InstanceState {
    Pending,
    Fetching,
    Armed,
    Loading,
    Running,
    Stopped,
    Failed,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum InstanceReason {
    User,
    LowMemory,
    NoFit,
    BudgetExceeded,
    DiskFull,
    InvalidRecipe,
    UnsupportedTesserax,
    HfTokenMissing,
    Crashed,
    PlanLimit,
    NameConflict,
    MissedLaunch,
    RankExit,
}

/// What a loading instance is doing. A closed set, so a status never carries step names.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LoadPhase {
    Loading,
    Compiling,
    Warming,
    Reading,
}

/// Fetch bytes, or while `Loading` the open load step's count (`total` 0 when unknown).
/// `phase` and `elapsed_s` appear while loading only.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct FetchProgress {
    pub done: u64,
    pub total: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<LoadPhase>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elapsed_s: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstanceStatus {
    pub instance_id: String,
    pub start_seq: u64,
    pub state: InstanceState,
    pub reason: Option<InstanceReason>,
    pub progress: Option<FetchProgress>,
    pub resident_bytes: u64,
    pub load_seconds: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub need_bytes: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsageBucket {
    pub instance_id: String,
    pub start: u64,
    pub prompt_tokens: u64,
    pub generation_tokens: u64,
    /// Subset of `prompt_tokens` served from the prefix cache; 0 on engines without the counter.
    #[serde(default)]
    pub cached_prompt_tokens: u64,
    pub busy_ms: u64,
    pub routes: Vec<RouteBucket>,
    pub by_key: BTreeMap<String, u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub voice: Option<VoiceBucket>,
}

/// Managed Live Voice aggregates for one bucket. Counts only; every value is at most 2^53 - 1.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VoiceBucket {
    /// Voice-to-voice latency counts per interval. Upper bounds in ms:
    /// 200, 300, 400, 500, 600, 800, 1000, 1500, 2000, 3000, +Inf.
    pub voice_to_voice_hist: [u64; 11],
    pub asr_chunks: u64,
    pub asr_misses: u64,
    pub barge_ins: u64,
    /// Completed realtime WebSocket sessions (101 upgrades, recorded on close).
    pub sessions: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouteBucket {
    pub route: String,
    pub r2xx: u64,
    pub r4xx: u64,
    pub r5xx: u64,
    pub duration_hist: [u64; 13],
    pub ttfb_hist: [u64; 13],
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncResponse {
    pub generation: u64,
    pub interval_s: u64,
    pub update: Option<UpdateSpec>,
    pub desired: Option<DesiredState>,
    #[serde(default)]
    pub server_time: Option<u64>,
    #[serde(default)]
    pub ws: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct UpdateSpec {
    pub version: String,
    pub now: bool,
    #[serde(default)]
    pub channel: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tesserax_version: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DesiredState {
    pub settings: DesiredSettings,
    #[serde(default)]
    pub keys: Vec<ApiKeyEntry>,
    #[serde(default)]
    pub instances: Vec<DesiredInstance>,
    #[serde(default)]
    pub remove_weights: Vec<String>,
    /// Pinned downloads. Absent leaves existing pins alone; an empty list clears them.
    #[serde(default)]
    pub downloads: Option<Vec<crate::downloads::DownloadPin>>,
    #[serde(default)]
    pub local_network: Option<LocalNetworkSpec>,
    #[serde(default)]
    pub router: Option<RouterSpec>,
    #[serde(default)]
    pub donate: Option<DesiredDonate>,
    #[serde(default)]
    pub model_loader: Option<DesiredModelLoader>,
    #[serde(default)]
    pub mentat: Option<DesiredMentat>,
    #[serde(default)]
    pub tune: Option<DesiredTuneJob>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DesiredTuneJob {
    pub run_id: String,
    pub catalog_id: String,
    pub revision: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    pub recipe_toml: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub knobs: Option<InstanceKnobs>,
    pub preset: String,
    #[serde(default)]
    pub regimes: Vec<String>,
    #[serde(default)]
    pub stages: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_trials: Option<usize>,
    #[serde(default)]
    pub allow_lossy: bool,
    #[serde(default)]
    pub pause_running: bool,
    pub ws_path: String,
    pub finish_path: String,
}

fn default_mentat_port() -> u16 {
    6379
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DesiredMentat {
    pub version: String,
    pub bind: String,
    #[serde(default = "default_mentat_port")]
    pub port: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http_port: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub universe: Option<String>,
    #[serde(default)]
    pub peers: Vec<String>,
    pub secret: String,
}

impl std::fmt::Debug for DesiredMentat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DesiredMentat")
            .field("version", &self.version)
            .field("bind", &self.bind)
            .field("port", &self.port)
            .field("http_port", &self.http_port)
            .field("universe", &self.universe)
            .field("peers", &self.peers)
            .field("secret", &"[REDACTED]")
            .finish()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DonateHours {
    pub start_min: u16,
    pub end_min: u16,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DesiredDonate {
    pub encoder_version: String,
    pub pct: u8,
    #[serde(default)]
    pub hours: Option<DonateHours>,
    pub cache_gb: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct DesiredModelLoader {
    pub version: String,
    pub listen: String,
    #[serde(default)]
    pub peers: Vec<String>,
    /// Peer-to-peer downloads toggle (`None` -> enabled by default).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p2p: Option<bool>,
    /// Opt in to seeding verified peer-to-peer files (`None` -> disabled by default).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p2p_seed: Option<bool>,
    /// Cap on peer-to-peer download rate in bytes/sec (e.g. `"50M"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p2p_rate: Option<String>,
    /// Cap on peer-to-peer upload/seeding rate in bytes/sec (e.g. `"10M"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p2p_seed_rate: Option<String>,
    /// Enable NAT-PMP port mapping for peer-to-peer (`None` -> disabled by default).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p2p_port_map: Option<bool>,
    /// Peer-to-peer TCP listen port (`None` or `Some(0)` chooses an available port).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p2p_port: Option<u16>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LocalNetworkSpec {
    pub self_id: String,
    pub link_key: String,
    pub probe_port: u16,
    #[serde(default)]
    pub peers: Vec<LocalNetworkPeer>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LocalNetworkPeer {
    pub machine_id: String,
    #[serde(default)]
    pub addrs: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MentatClusterSpec {
    pub group: String,
    pub ranks: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shape: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_port: Option<u16>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ClusterSpec {
    pub run_id: String,
    pub rank: u32,
    #[serde(default)]
    pub peers: Vec<String>,
    #[serde(default)]
    pub verbs: Vec<String>,
    #[serde(default)]
    pub launch_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mentat: Option<MentatClusterSpec>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RouterSpec {
    pub key: String,
    #[serde(default)]
    pub routes: Vec<RouterRoute>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RouterRoute {
    pub model: String,
    pub workload: String,
    #[serde(default)]
    pub realtime: bool,
    pub addr: String,
    pub machine_id: String,
}

pub const GIB: u64 = 1u64 << 30;
pub const MIN_HEADROOM_BYTES: u64 = 2 * GIB;
pub const DEFAULT_HEADROOM_BYTES: u64 = 2 * GIB;

/// Default headroom for a machine with `device_memory_bytes` of GPU/unified working set:
/// - Discrete GPU (`!shares_host_memory`): `0` (dedicated VRAM does not share host OS memory).
/// - Unified memory (`shares_host_memory`): `2 GiB`, capped at `device / 2` for tiny (< 4 GiB)
///   devices (falls back to `2 GiB` when unknown).
pub fn default_headroom_bytes(device_memory_bytes: u64, shares_host_memory: bool) -> u64 {
    if !shares_host_memory {
        return 0;
    }
    if device_memory_bytes == 0 {
        return DEFAULT_HEADROOM_BYTES;
    }
    DEFAULT_HEADROOM_BYTES.min(device_memory_bytes / 2)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DesiredSettings {
    pub bind: String,
    pub port: u16,
    pub headroom_bytes: u64,
    pub auto_update: bool,
    #[serde(default)]
    pub realtime: bool,
    #[serde(default)]
    pub playground: bool,
    /// Peer-to-peer downloads toggle (`None` -> enabled by default).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p2p: Option<bool>,
    /// Opt in to seeding verified peer-to-peer files (`None` -> disabled by default).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p2p_seed: Option<bool>,
}

impl DesiredSettings {
    /// Effective peer-to-peer downloads setting (enabled by default).
    pub fn p2p_enabled(&self) -> bool {
        self.p2p.unwrap_or(true)
    }

    /// Effective peer-to-peer seeding setting (disabled by default).
    pub fn p2p_seed_enabled(&self) -> bool {
        self.p2p_seed.unwrap_or(false)
    }
}

impl Default for DesiredSettings {
    fn default() -> Self {
        Self {
            bind: "127.0.0.1".to_string(),
            port: 8080,
            headroom_bytes: DEFAULT_HEADROOM_BYTES,
            auto_update: true,
            realtime: false,
            playground: false,
            p2p: None,
            p2p_seed: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ApiKeyEntry {
    pub id: String,
    pub sha256: String,
}

fn deserialize_nullable_u64<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Option::<u64>::deserialize(deserializer)?.unwrap_or(0))
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DesiredInstance {
    pub instance_id: String,
    pub start_seq: u64,
    pub catalog_id: String,
    pub revision: u64,
    pub workload: String,
    /// Recipe `[profile.<name>]` passed to every `tesserax --profile`; `None` lets tesserax pick.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    #[serde(default)]
    pub gated: bool,
    pub recipe_toml: String,
    pub budget_bytes: u64,
    #[serde(default, deserialize_with = "deserialize_nullable_u64")]
    pub disk_bytes: u64,
    #[serde(default)]
    pub min_tesserax: Option<String>,
    #[serde(default)]
    pub knobs: InstanceKnobs,
    #[serde(default)]
    pub cluster: Option<ClusterSpec>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct InstanceKnobs {
    pub max_model_len: Option<u64>,
    pub slots: Option<u64>,
    pub served_model_name: Option<String>,
    pub kv_cache_tokens: Option<u64>,
    /// Default `reasoning_effort` for requests that do not set one (`tesserax --default-reasoning-effort`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_reasoning_effort: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistedDesired {
    pub generation: u64,
    pub desired: DesiredState,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LinkPrompt {
    pub user_code: String,
    pub verification_uri_complete: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalStatus {
    pub linked: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine_id: Option<String>,
    pub link: Option<LinkPrompt>,
    pub machine: MachineInventory,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hardware_status: Option<String>,
    pub instances: Vec<crate::control::ControlInstanceView>,
    pub settings: DesiredSettings,
    pub daemon_version: String,
    pub tesserax_version: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthResponse {
    pub status: String,
    pub instances: Vec<HealthInstance>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthInstance {
    pub model: String,
    pub state: InstanceState,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_headroom_discrete_is_zero_and_unified_keeps_os_reserve() {
        for gib in [0, 2, 4, 8, 16, 24, 32, 96] {
            assert_eq!(default_headroom_bytes(gib * GIB, false), 0);
        }
        assert_eq!(default_headroom_bytes(0, true), 2 * GIB);
        assert_eq!(default_headroom_bytes(2 * GIB, true), GIB);
        assert_eq!(default_headroom_bytes(4 * GIB, true), 2 * GIB);
        assert_eq!(default_headroom_bytes(8 * GIB, true), 2 * GIB);
        assert_eq!(default_headroom_bytes(16 * GIB, true), 2 * GIB);
        assert_eq!(default_headroom_bytes(128 * GIB, true), 2 * GIB);
    }

    #[test]
    fn desired_p2p_fields_are_backwards_compatible() {
        let legacy_settings: DesiredSettings = serde_json::from_str(
            r#"{"bind":"127.0.0.1","port":8080,"headroom_bytes":0,"auto_update":true}"#,
        )
        .unwrap();
        assert_eq!(legacy_settings.p2p, None);
        assert_eq!(legacy_settings.p2p_seed, None);
        assert!(legacy_settings.p2p_enabled());
        assert!(!legacy_settings.p2p_seed_enabled());

        let legacy_loader: DesiredModelLoader =
            serde_json::from_str(r#"{"version":"0.2.2","listen":"192.168.1.10:7762","peers":[]}"#)
                .unwrap();
        assert_eq!(legacy_loader.p2p, None);
        assert_eq!(legacy_loader.p2p_seed, None);
        assert_eq!(legacy_loader.p2p_rate, None);
        assert_eq!(legacy_loader.p2p_seed_rate, None);
        assert_eq!(legacy_loader.p2p_port_map, None);
        assert_eq!(legacy_loader.p2p_port, None);
    }
}
