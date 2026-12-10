use crate::gpu::{GpuProbe, SystemGpuProbe};
use crate::proto::DonateHours;
use anyhow::{Context, Result, anyhow, bail};
use chrono::{Local, Timelike};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use sysinfo::{ProcessRefreshKind, ProcessesToUpdate, System, UpdateKind};

pub const GAMES_PRESET: &[&str] = &[
    "steam",
    "gamescope",
    "wine64-preloader",
    "proton",
    "lutris",
    "blender",
    "obs",
    "ffmpeg",
    "mlx",
    "llama-server",
    "vllm",
    "exlr8enc",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorPolicy {
    Pause,
    Resume,
}

impl ErrorPolicy {
    pub fn parse(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "pause" | "busy" | "fail-closed" | "fail_closed" => Ok(Self::Pause),
            "resume" | "idle" | "fail-open" | "fail_open" => Ok(Self::Resume),
            other => bail!("invalid error policy `{other}` (expected `pause` or `resume`)"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileMode {
    Exists,
    Truthy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CmpOp {
    Gt,
    Gte,
    Lt,
    Lte,
    Eq,
    Ne,
}

impl CmpOp {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Gt => ">",
            Self::Gte => ">=",
            Self::Lt => "<",
            Self::Lte => "<=",
            Self::Eq => "==",
            Self::Ne => "!=",
        }
    }

    pub fn eval(self, lhs: f64, rhs: f64) -> bool {
        match self {
            Self::Gt => lhs > rhs,
            Self::Gte => lhs >= rhs,
            Self::Lt => lhs < rhs,
            Self::Lte => lhs <= rhs,
            Self::Eq => (lhs - rhs).abs() < 1e-9,
            Self::Ne => (lhs - rhs).abs() >= 1e-9,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PauseRule {
    File {
        path: PathBuf,
        mode: FileMode,
    },
    Proc {
        name: String,
        names: Vec<String>,
    },
    Gpu {
        threshold_pct: u8,
    },
    VramUsed {
        busy_mib: u64,
    },
    GpuMemFree {
        min_free_gib: f64,
    },
    Hours {
        window: DonateHours,
        /// When true, busy OUTSIDE the window (default for `hours:HH:MM-HH:MM`).
        /// When false, busy INSIDE the window.
        active_inside: bool,
    },
    Http {
        url: String,
        busy_on_non_2xx: bool,
    },
    Prometheus {
        name: String,
        url: String,
        metrics: Vec<String>,
        cmp: CmpOp,
        threshold: f64,
    },
    Json {
        name: String,
        url: String,
        paths: Vec<String>,
        cmp: CmpOp,
        threshold: f64,
        equals: Option<String>,
    },
}

impl PauseRule {
    pub fn display_name(&self) -> String {
        match self {
            Self::File { .. } => "file".to_string(),
            Self::Proc { name, .. } => name.clone(),
            Self::Gpu { .. } => "gpu".to_string(),
            Self::VramUsed { .. } => "vram_used".to_string(),
            Self::GpuMemFree { .. } => "gpu_mem_free".to_string(),
            Self::Hours { .. } => "hours".to_string(),
            Self::Http {
                busy_on_non_2xx: false,
                ..
            } => "http".to_string(),
            Self::Http {
                busy_on_non_2xx: true,
                ..
            } => "http-down".to_string(),
            Self::Prometheus { name, .. } => name.clone(),
            Self::Json { name, .. } => name.clone(),
        }
    }

    pub fn parse(spec: &str) -> Result<Self> {
        let trimmed = spec.trim();
        if trimmed.is_empty() {
            bail!("--pause-on spec must not be empty");
        }
        if trimmed.eq_ignore_ascii_case("games") {
            return Ok(Self::Proc {
                name: "games".to_string(),
                names: GAMES_PRESET.iter().map(|s| (*s).to_string()).collect(),
            });
        }
        let Some((kind_raw, rest_raw)) = trimmed.split_once(':') else {
            bail!("--pause-on `{trimmed}`: expected KIND:TARGET (or `games`)");
        };
        let kind = kind_raw.trim().to_ascii_lowercase();
        let rest = rest_raw.trim();

        match kind.as_str() {
            "file" | "file-truthy" | "file_truthy" => {
                if rest.is_empty() {
                    bail!("--pause-on `{trimmed}`: missing file path");
                }
                let mode = if kind == "file" {
                    FileMode::Exists
                } else {
                    FileMode::Truthy
                };
                Ok(Self::File {
                    path: PathBuf::from(rest),
                    mode,
                })
            }
            "proc" => {
                let names: Vec<String> = rest
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();
                if names.is_empty() {
                    bail!("--pause-on `{trimmed}`: expected at least one process name");
                }
                Ok(Self::Proc {
                    name: "proc".to_string(),
                    names,
                })
            }
            "gpu" | "gpu-util" | "gpu_util" => {
                let val: f64 = rest
                    .parse()
                    .with_context(|| format!("--pause-on `{trimmed}`: expected 0..=100 percent"))?;
                if !val.is_finite() || !(0.0..=100.0).contains(&val) {
                    bail!("--pause-on `{trimmed}`: GPU threshold must be between 0 and 100");
                }
                Ok(Self::Gpu {
                    threshold_pct: val.round() as u8,
                })
            }
            "vram-used" | "vram_used" => {
                let val: f64 = rest
                    .parse()
                    .with_context(|| format!("--pause-on `{trimmed}`: expected numeric MiB"))?;
                if !val.is_finite() || val < 0.0 {
                    bail!("--pause-on `{trimmed}`: VRAM threshold must be non-negative");
                }
                Ok(Self::VramUsed {
                    busy_mib: val.round() as u64,
                })
            }
            "gpu-mem-free" | "gpu_mem_free" | "gpu-mem" | "gpu_mem" => {
                let val: f64 = rest
                    .parse()
                    .with_context(|| format!("--pause-on `{trimmed}`: expected numeric GiB"))?;
                if !val.is_finite() || val < 0.0 {
                    bail!("--pause-on `{trimmed}`: free memory threshold must be non-negative");
                }
                Ok(Self::GpuMemFree { min_free_gib: val })
            }
            "hours" => {
                let window = parse_hours_window(rest)?;
                Ok(Self::Hours {
                    window,
                    active_inside: true,
                })
            }
            "hours-busy" | "hours_busy" => {
                let window = parse_hours_window(rest)?;
                Ok(Self::Hours {
                    window,
                    active_inside: false,
                })
            }
            "http" | "http-down" | "http_down" => {
                validate_http_url(rest)?;
                Ok(Self::Http {
                    url: rest.to_string(),
                    busy_on_non_2xx: kind != "http",
                })
            }
            "vllm" | "gr8" => {
                validate_http_url(rest)?;
                Ok(Self::Prometheus {
                    name: kind,
                    url: rest.to_string(),
                    metrics: vec![
                        "vllm:num_requests_running".to_string(),
                        "vllm:num_requests_waiting".to_string(),
                    ],
                    cmp: CmpOp::Gt,
                    threshold: 0.0,
                })
            }
            "sglang" => {
                validate_http_url(rest)?;
                Ok(Self::Prometheus {
                    name: "sglang".to_string(),
                    url: rest.to_string(),
                    metrics: vec![
                        "sglang:num_running_reqs".to_string(),
                        "sglang:num_queue_reqs".to_string(),
                    ],
                    cmp: CmpOp::Gt,
                    threshold: 0.0,
                })
            }
            "llamacpp" => {
                validate_http_url(rest)?;
                Ok(Self::Prometheus {
                    name: "llamacpp".to_string(),
                    url: rest.to_string(),
                    metrics: vec![
                        "llamacpp:requests_processing".to_string(),
                        "llamacpp:requests_deferred".to_string(),
                    ],
                    cmp: CmpOp::Gt,
                    threshold: 0.0,
                })
            }
            "comfyui" => {
                let url = default_url_path(rest, "/queue")?;
                Ok(Self::Json {
                    name: "comfyui".to_string(),
                    url,
                    paths: vec!["queue_running".to_string(), "queue_pending".to_string()],
                    cmp: CmpOp::Gt,
                    threshold: 0.0,
                    equals: None,
                })
            }
            "ollama" => {
                let url = default_url_path(rest, "/api/ps")?;
                Ok(Self::Json {
                    name: "ollama".to_string(),
                    url,
                    paths: vec!["models".to_string()],
                    cmp: CmpOp::Gt,
                    threshold: 0.0,
                    equals: None,
                })
            }
            "prom" | "prometheus" => {
                let Some((url, frag)) = rest.split_once('#') else {
                    bail!("--pause-on `{trimmed}`: prom requires #metric1[,metric2][>N]");
                };
                validate_http_url(url)?;
                let (metrics, cmp, threshold, _) = parse_fragment_expr(frag, false)?;
                Ok(Self::Prometheus {
                    name: "prometheus".to_string(),
                    url: url.to_string(),
                    metrics,
                    cmp,
                    threshold,
                })
            }
            "json" => {
                let Some((url, frag)) = rest.split_once('#') else {
                    bail!("--pause-on `{trimmed}`: json requires #path1[,path2][>N|=STR]");
                };
                validate_http_url(url)?;
                let (paths, cmp, threshold, equals) = parse_fragment_expr(frag, true)?;
                Ok(Self::Json {
                    name: "json".to_string(),
                    url: url.to_string(),
                    paths,
                    cmp,
                    threshold,
                    equals,
                })
            }
            other => bail!("--pause-on `{trimmed}`: unknown rule kind `{other}`"),
        }
    }
}

/// Parses an `HH:MM-HH:MM` local-time window (e.g. `22:00-06:00` or `00:00-08:30`).
pub fn parse_hours_window(raw: &str) -> Result<DonateHours> {
    let trimmed = raw.trim();
    let Some((start_s, end_s)) = trimmed.split_once('-') else {
        bail!("invalid hours window `{raw}` (expected HH:MM-HH:MM)");
    };
    let start_min = parse_hhmm(start_s.trim())
        .with_context(|| format!("invalid start time in hours window `{raw}`"))?;
    let end_min = parse_hhmm(end_s.trim())
        .with_context(|| format!("invalid end time in hours window `{raw}`"))?;
    Ok(DonateHours { start_min, end_min })
}

pub fn format_hours_window(hours: &DonateHours) -> String {
    format!(
        "{:02}:{:02}-{:02}:{:02}",
        hours.start_min / 60,
        hours.start_min % 60,
        hours.end_min / 60,
        hours.end_min % 60
    )
}

/// Returns true when `minute_of_day` (0..1440) is inside the `[start_min, end_min)` window.
/// Supports midnight wrap (e.g. `22:00-06:00`) and treats `start_min == end_min` as all-day.
pub fn is_within_hours(hours: &DonateHours, minute_of_day: u16) -> bool {
    if hours.start_min == hours.end_min {
        return true;
    }
    if hours.start_min < hours.end_min {
        minute_of_day >= hours.start_min && minute_of_day < hours.end_min
    } else {
        minute_of_day >= hours.start_min || minute_of_day < hours.end_min
    }
}

fn parse_hhmm(raw: &str) -> Result<u16> {
    let Some((h_str, m_str)) = raw.split_once(':') else {
        bail!("expected HH:MM, got `{raw}`");
    };
    if h_str.is_empty() || m_str.len() != 2 {
        bail!("expected HH:MM, got `{raw}`");
    }
    let h: u16 = h_str
        .parse()
        .with_context(|| format!("invalid hour `{h_str}`"))?;
    let m: u16 = m_str
        .parse()
        .with_context(|| format!("invalid minute `{m_str}`"))?;
    if h > 23 || m > 59 {
        bail!("time `{raw}` out of range (expected 00:00..23:59)");
    }
    Ok(h * 60 + m)
}

fn validate_http_url(url: &str) -> Result<()> {
    if url.starts_with("http://") || url.starts_with("https://") {
        Ok(())
    } else {
        bail!("URL must start with http:// or https://, got `{url}`")
    }
}

fn default_url_path(url: &str, default_path: &str) -> Result<String> {
    validate_http_url(url)?;
    let rest = url.split_once("://").map(|(_, r)| r).unwrap_or_default();
    if let Some((_, after)) = rest.split_once('/') {
        if after.is_empty() {
            Ok(format!("{}{}", url.trim_end_matches('/'), default_path))
        } else {
            Ok(url.to_string())
        }
    } else {
        Ok(format!("{url}{default_path}"))
    }
}

fn parse_fragment_expr(
    frag: &str,
    allow_string_eq: bool,
) -> Result<(Vec<String>, CmpOp, f64, Option<String>)> {
    let ops = [
        (">=", CmpOp::Gte),
        ("<=", CmpOp::Lte),
        ("==", CmpOp::Eq),
        ("!=", CmpOp::Ne),
        (">", CmpOp::Gt),
        ("<", CmpOp::Lt),
        ("=", CmpOp::Eq),
    ];

    let mut best: Option<(usize, &str, CmpOp)> = None;
    for (sym, op) in ops {
        if let Some(pos) = frag.find(sym)
            && best
                .is_none_or(|(bpos, bsym, _)| pos < bpos || (pos == bpos && sym.len() > bsym.len()))
        {
            best = Some((pos, sym, op));
        }
    }

    let (lhs, cmp, threshold, equals) = if let Some((pos, sym, op)) = best {
        let lhs = frag[..pos].trim();
        let rhs = frag[pos + sym.len()..].trim();
        if rhs.is_empty() {
            bail!("missing comparison value in fragment `{frag}`");
        }
        if let Ok(num) = rhs.parse::<f64>()
            && num.is_finite()
        {
            (lhs, op, num, None)
        } else if allow_string_eq && matches!(op, CmpOp::Eq) {
            (lhs, CmpOp::Eq, 0.0, Some(rhs.to_string()))
        } else {
            bail!("expected numeric threshold in fragment `{frag}`, got `{rhs}`");
        }
    } else {
        (frag.trim(), CmpOp::Gt, 0.0, None)
    };

    let items: Vec<String> = lhs
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if items.is_empty() {
        bail!("empty metric/path list in fragment `{frag}`");
    }
    Ok((items, cmp, threshold, equals))
}

pub trait PauseClock: Send + Sync {
    fn now_unix_ms(&self) -> u64;
    fn local_minute_of_day(&self) -> u16;
}

pub struct SystemPauseClock;

impl PauseClock for SystemPauseClock {
    fn now_unix_ms(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
    }

    fn local_minute_of_day(&self) -> u16 {
        let now = Local::now();
        (now.hour() * 60 + now.minute()) as u16
    }
}

pub trait ProcessChecker: Send + Sync {
    fn find_running(&self, names: &[String]) -> Option<String>;
}

pub struct SysinfoProcessChecker;

impl ProcessChecker for SysinfoProcessChecker {
    fn find_running(&self, names: &[String]) -> Option<String> {
        let mut sys = System::new();
        sys.refresh_processes_specifics(
            ProcessesToUpdate::All,
            true,
            ProcessRefreshKind::nothing().with_exe(UpdateKind::OnlyIfNotSet),
        );
        let self_pid = std::process::id();
        for (pid, proc_) in sys.processes() {
            if pid.as_u32() == self_pid {
                continue;
            }
            let pname = proc_.name().to_string_lossy();
            let exe_name = proc_
                .exe()
                .and_then(|p| p.file_name())
                .map(|s| s.to_string_lossy());
            for want in names {
                if pname.eq_ignore_ascii_case(want)
                    || exe_name
                        .as_deref()
                        .is_some_and(|e| e.eq_ignore_ascii_case(want))
                {
                    return Some(want.clone());
                }
            }
        }
        None
    }
}

pub trait MemoryTelemetry: Send + Sync {
    fn vram_used_mib(&self, backend: &str) -> Option<u64>;
    fn gpu_free_bytes(&self, backend: &str) -> Option<u64>;
}

pub struct SystemMemoryTelemetry;

impl MemoryTelemetry for SystemMemoryTelemetry {
    fn vram_used_mib(&self, backend: &str) -> Option<u64> {
        sample_vram_used_mib_sync(backend)
    }

    fn gpu_free_bytes(&self, backend: &str) -> Option<u64> {
        sample_gpu_free_bytes_sync(backend)
    }
}

#[derive(Debug, Clone)]
pub struct PauseConfig {
    pub backend: String,
    pub idle_dwell: Duration,
    pub busy_sustain: Duration,
    pub on_error: ErrorPolicy,
    pub start_paused: bool,
    pub probe_timeout: Duration,
}

impl Default for PauseConfig {
    fn default() -> Self {
        Self {
            backend: crate::machine::detect_backend_native().to_string(),
            idle_dwell: Duration::from_secs(60),
            busy_sustain: Duration::from_secs(5),
            on_error: ErrorPolicy::Pause,
            start_paused: false,
            probe_timeout: Duration::from_secs(3),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RuleEvaluation {
    pub name: String,
    pub status: String,
    pub value: String,
    pub detail: String,
    pub raw_busy: bool,
    pub holding_pause: bool,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PauseEvaluation {
    pub raw_busy: bool,
    pub holding_pause: bool,
    pub reason: String,
    pub cooldown_remaining_secs: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpu_util_pct: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vram_used_mib: Option<u64>,
    pub targets: Vec<RuleEvaluation>,
}

struct RuleState {
    holding: bool,
    idle_since_ms: Option<u64>,
}

pub struct PauseGate {
    rules: Vec<PauseRule>,
    states: Vec<RuleState>,
    config: PauseConfig,
    gpu_probe: Arc<dyn GpuProbe>,
    process_checker: Arc<dyn ProcessChecker>,
    memory_telemetry: Arc<dyn MemoryTelemetry>,
    clock: Arc<dyn PauseClock>,
    client: Client,
    initialized: bool,
    busy_since_ms: Option<u64>,
}

impl PauseGate {
    pub fn new(rules: Vec<PauseRule>, config: PauseConfig) -> Self {
        let client = Client::builder()
            .no_proxy()
            .timeout(config.probe_timeout)
            .build()
            .unwrap_or_else(|_| Client::new());
        Self::with_deps(
            rules,
            config,
            Arc::new(SystemGpuProbe),
            Arc::new(SysinfoProcessChecker),
            Arc::new(SystemMemoryTelemetry),
            Arc::new(SystemPauseClock),
            client,
        )
    }

    pub fn with_deps(
        rules: Vec<PauseRule>,
        config: PauseConfig,
        gpu_probe: Arc<dyn GpuProbe>,
        process_checker: Arc<dyn ProcessChecker>,
        memory_telemetry: Arc<dyn MemoryTelemetry>,
        clock: Arc<dyn PauseClock>,
        client: Client,
    ) -> Self {
        let states = rules
            .iter()
            .map(|_| RuleState {
                holding: config.start_paused,
                idle_since_ms: None,
            })
            .collect();
        Self {
            rules,
            states,
            config,
            gpu_probe,
            process_checker,
            memory_telemetry,
            clock,
            client,
            initialized: false,
            busy_since_ms: None,
        }
    }

    pub fn rules(&self) -> &[PauseRule] {
        &self.rules
    }

    pub fn config(&self) -> &PauseConfig {
        &self.config
    }

    pub fn parse_specs(specs: &[String]) -> Result<Vec<PauseRule>> {
        specs.iter().map(|s| PauseRule::parse(s)).collect()
    }

    pub fn reset_preempt_timer(&mut self) {
        self.busy_since_ms = None;
    }

    /// Evaluates all configured rules using the configured clock and returns the combined
    /// pause-gate state including idle dwell hysteresis.
    pub async fn evaluate(&mut self) -> PauseEvaluation {
        let now_ms = self.clock.now_unix_ms();
        let minute = self.clock.local_minute_of_day();
        self.evaluate_at(now_ms, minute).await
    }

    /// Evaluates all rules at an explicit timestamp (unix ms) and local minute of day.
    pub async fn evaluate_at(&mut self, now_ms: u64, minute_of_day: u16) -> PauseEvaluation {
        let is_initial = !self.initialized;
        self.initialized = true;

        let dwell_ms = self.config.idle_dwell.as_millis() as u64;
        let mut any_raw_busy = false;
        let mut any_holding = false;
        let mut reasons = Vec::new();
        let mut max_cooldown_s = 0u64;
        let mut cached_gpu_util: Option<Option<u8>> = None;
        let mut cached_vram_mib: Option<Option<u64>> = None;
        let mut targets = Vec::with_capacity(self.rules.len());

        for idx in 0..self.rules.len() {
            let rule = &self.rules[idx];
            let tname = rule.display_name();
            let outcome = eval_single_rule(
                rule,
                &self.config.backend,
                minute_of_day,
                self.gpu_probe.as_ref(),
                self.process_checker.as_ref(),
                self.memory_telemetry.as_ref(),
                &self.client,
                &mut cached_gpu_util,
                &mut cached_vram_mib,
            )
            .await;

            let state = &mut self.states[idx];
            let (status, val, detail, raw_busy, mut reason) = match outcome {
                RuleProbeOutcome::Idle { value } => (
                    "IDLE".to_string(),
                    value,
                    String::new(),
                    false,
                    String::new(),
                ),
                RuleProbeOutcome::Busy { value, detail } => (
                    "BUSY".to_string(),
                    value,
                    detail.clone(),
                    true,
                    format!("{tname}:{detail}"),
                ),
                RuleProbeOutcome::Error { message } => match self.config.on_error {
                    ErrorPolicy::Resume => (
                        "ERROR".to_string(),
                        message.clone(),
                        message,
                        false,
                        String::new(),
                    ),
                    ErrorPolicy::Pause => (
                        "ERROR".to_string(),
                        message.clone(),
                        message.clone(),
                        true,
                        format!("{tname}:error({message})"),
                    ),
                },
            };

            if raw_busy {
                state.holding = true;
                state.idle_since_ms = None;
            } else if is_initial && !self.config.start_paused {
                state.holding = false;
                state.idle_since_ms = Some(now_ms);
            } else {
                let idle_since = *state.idle_since_ms.get_or_insert(now_ms);
                let elapsed_ms = now_ms.saturating_sub(idle_since);
                if elapsed_ms >= dwell_ms {
                    state.holding = false;
                } else if state.holding {
                    let rem_ms = dwell_ms.saturating_sub(elapsed_ms);
                    let rem_s = rem_ms.div_ceil(1000);
                    max_cooldown_s = max_cooldown_s.max(rem_s);
                    reason = format!("{tname}:cooldown({rem_s}s)");
                }
            }

            if raw_busy {
                any_raw_busy = true;
            }
            if state.holding {
                any_holding = true;
                if !reason.is_empty() {
                    reasons.push(reason.clone());
                }
            }

            targets.push(RuleEvaluation {
                name: tname,
                status,
                value: val,
                detail,
                raw_busy,
                holding_pause: state.holding,
                reason,
            });
        }

        // Update busy sustain tracker for mid-job preemption.
        if any_raw_busy {
            self.busy_since_ms.get_or_insert(now_ms);
        } else {
            self.busy_since_ms = None;
        }

        PauseEvaluation {
            raw_busy: any_raw_busy,
            holding_pause: any_holding,
            reason: reasons.join("; "),
            cooldown_remaining_secs: max_cooldown_s,
            gpu_util_pct: cached_gpu_util.flatten(),
            vram_used_mib: cached_vram_mib.flatten(),
            targets,
        }
    }

    /// Returns true once `raw_busy` has been sustained continuously for at least `busy_sustain`.
    pub fn should_preempt_at(&self, now_ms: u64) -> bool {
        let Some(since) = self.busy_since_ms else {
            return false;
        };
        now_ms.saturating_sub(since) >= self.config.busy_sustain.as_millis() as u64
    }

    pub fn should_preempt(&self) -> bool {
        self.should_preempt_at(self.clock.now_unix_ms())
    }
}

enum RuleProbeOutcome {
    Idle { value: String },
    Busy { value: String, detail: String },
    Error { message: String },
}

#[allow(clippy::too_many_arguments)]
async fn eval_single_rule(
    rule: &PauseRule,
    backend: &str,
    minute_of_day: u16,
    gpu_probe: &dyn GpuProbe,
    process_checker: &dyn ProcessChecker,
    memory_telemetry: &dyn MemoryTelemetry,
    client: &Client,
    cached_gpu_util: &mut Option<Option<u8>>,
    cached_vram_mib: &mut Option<Option<u64>>,
) -> RuleProbeOutcome {
    match rule {
        PauseRule::File { path, mode } => {
            if !path.exists() {
                return RuleProbeOutcome::Idle {
                    value: "0".to_string(),
                };
            }
            match mode {
                FileMode::Exists => RuleProbeOutcome::Busy {
                    value: "1".to_string(),
                    detail: format!("file {} exists", path.display()),
                },
                FileMode::Truthy => match fs::read_to_string(path) {
                    Ok(raw) => {
                        let norm = raw.trim().to_ascii_lowercase();
                        if matches!(norm.as_str(), "" | "0" | "false" | "no" | "off") {
                            RuleProbeOutcome::Idle {
                                value: "0".to_string(),
                            }
                        } else {
                            RuleProbeOutcome::Busy {
                                value: "1".to_string(),
                                detail: format!("file {} is truthy", path.display()),
                            }
                        }
                    }
                    Err(err) => RuleProbeOutcome::Error {
                        message: format!("cannot read {}: {err}", path.display()),
                    },
                },
            }
        }
        PauseRule::Proc { names, .. } => match process_checker.find_running(names) {
            Some(found) => RuleProbeOutcome::Busy {
                value: "1".to_string(),
                detail: format!("proc:{found}"),
            },
            None => RuleProbeOutcome::Idle {
                value: "0".to_string(),
            },
        },
        PauseRule::Gpu { threshold_pct } => {
            let sample = match *cached_gpu_util {
                Some(v) => v,
                None => {
                    let v = gpu_probe.utilization(backend).await;
                    *cached_gpu_util = Some(v);
                    v
                }
            };
            match sample {
                Some(pct) if pct >= *threshold_pct => RuleProbeOutcome::Busy {
                    value: pct.to_string(),
                    detail: format!("{pct}%>={threshold_pct}%"),
                },
                Some(pct) => RuleProbeOutcome::Idle {
                    value: pct.to_string(),
                },
                None => RuleProbeOutcome::Error {
                    message: "gpu utilization unavailable".to_string(),
                },
            }
        }
        PauseRule::VramUsed { busy_mib } => {
            let sample = match *cached_vram_mib {
                Some(v) => v,
                None => {
                    let v = memory_telemetry.vram_used_mib(backend);
                    *cached_vram_mib = Some(v);
                    v
                }
            };
            match sample {
                Some(mib) if mib >= *busy_mib => RuleProbeOutcome::Busy {
                    value: mib.to_string(),
                    detail: format!("{mib}MiB>={busy_mib}MiB"),
                },
                Some(mib) => RuleProbeOutcome::Idle {
                    value: mib.to_string(),
                },
                None => RuleProbeOutcome::Error {
                    message: "vram usage unavailable".to_string(),
                },
            }
        }
        PauseRule::GpuMemFree { min_free_gib } => match memory_telemetry.gpu_free_bytes(backend) {
            Some(bytes) => {
                let free_gib = bytes as f64 / (1024.0 * 1024.0 * 1024.0);
                if free_gib < *min_free_gib {
                    RuleProbeOutcome::Busy {
                        value: format!("{free_gib:.2}"),
                        detail: format!("free={free_gib:.2}GiB<{min_free_gib}GiB"),
                    }
                } else {
                    RuleProbeOutcome::Idle {
                        value: format!("{free_gib:.2}"),
                    }
                }
            }
            None => RuleProbeOutcome::Error {
                message: "free memory unavailable".to_string(),
            },
        },
        PauseRule::Hours {
            window,
            active_inside,
        } => {
            let inside = is_within_hours(window, minute_of_day);
            let is_busy = if *active_inside { !inside } else { inside };
            let cur_str = format!("{:02}:{:02}", minute_of_day / 60, minute_of_day % 60);
            let win_str = format_hours_window(window);
            if is_busy {
                let detail = if *active_inside {
                    format!("{cur_str} outside {win_str}")
                } else {
                    format!("{cur_str} inside {win_str}")
                };
                RuleProbeOutcome::Busy {
                    value: cur_str,
                    detail,
                }
            } else {
                RuleProbeOutcome::Idle { value: cur_str }
            }
        }
        PauseRule::Http {
            url,
            busy_on_non_2xx,
        } => match client.get(url).send().await {
            Ok(resp) => {
                let code = resp.status().as_u16();
                let is_2xx = (200..300).contains(&code);
                if *busy_on_non_2xx {
                    if !is_2xx {
                        RuleProbeOutcome::Busy {
                            value: code.to_string(),
                            detail: format!("HTTP {code}"),
                        }
                    } else {
                        RuleProbeOutcome::Idle {
                            value: code.to_string(),
                        }
                    }
                } else if !is_2xx {
                    RuleProbeOutcome::Idle {
                        value: code.to_string(),
                    }
                } else {
                    let body = resp.text().await.unwrap_or_default();
                    match inspect_http_load_hint(&body) {
                        Some(false) => RuleProbeOutcome::Idle {
                            value: code.to_string(),
                        },
                        Some(true) => RuleProbeOutcome::Busy {
                            value: code.to_string(),
                            detail: format!("HTTP {code} active load"),
                        },
                        None => RuleProbeOutcome::Busy {
                            value: code.to_string(),
                            detail: format!("HTTP {code}"),
                        },
                    }
                }
            }
            Err(err) => RuleProbeOutcome::Error {
                message: format!("unreachable {url}: {err}"),
            },
        },
        PauseRule::Prometheus {
            url,
            metrics,
            cmp,
            threshold,
            ..
        } => match client.get(url).send().await {
            Ok(resp) if resp.status().is_success() => match resp.text().await {
                Ok(body) => eval_prometheus_text(&body, metrics, *cmp, *threshold),
                Err(err) => RuleProbeOutcome::Error {
                    message: format!("read body failed: {err}"),
                },
            },
            Ok(resp) => RuleProbeOutcome::Error {
                message: format!("HTTP {}", resp.status().as_u16()),
            },
            Err(err) => RuleProbeOutcome::Error {
                message: format!("unreachable {url}: {err}"),
            },
        },
        PauseRule::Json {
            url,
            paths,
            cmp,
            threshold,
            equals,
            ..
        } => match client.get(url).send().await {
            Ok(resp) if resp.status().is_success() => match resp.json::<Value>().await {
                Ok(root) => eval_json_value(&root, paths, *cmp, *threshold, equals.as_deref()),
                Err(err) => RuleProbeOutcome::Error {
                    message: format!("invalid JSON: {err}"),
                },
            },
            Ok(resp) => RuleProbeOutcome::Error {
                message: format!("HTTP {}", resp.status().as_u16()),
            },
            Err(err) => RuleProbeOutcome::Error {
                message: format!("unreachable {url}: {err}"),
            },
        },
    }
}

/// Inspects an HTTP 2xx body for explicit load/busy hints.
/// - Returns `Some(true)` if an explicit busy/active load is detected.
/// - Returns `Some(false)` if an explicit idle state is detected (e.g. `{"busy": false}` or zero active requests).
/// - Returns `None` for generic 200 responses (caller treats 2xx as busy).
fn inspect_http_load_hint(body: &str) -> Option<bool> {
    let trimmed = body.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(trimmed) {
        if let Some(b) = map.get("busy").and_then(Value::as_bool) {
            return Some(b);
        }
        const LOAD_KEYS: &[&str] = &[
            "active",
            "running",
            "in_flight",
            "queue_running",
            "queue_pending",
            "num_requests_running",
            "num_requests_waiting",
            "requests_processing",
        ];
        let mut saw_key = false;
        let mut total = 0.0f64;
        for key in LOAD_KEYS {
            if let Some(val) = map.get(*key) {
                saw_key = true;
                if let Some(n) = val.as_f64() {
                    total += n;
                } else if let Some(arr) = val.as_array() {
                    total += arr.len() as f64;
                } else if val.as_bool() == Some(true) {
                    total += 1.0;
                }
            }
        }
        if saw_key {
            return Some(total > 0.0);
        }
    }

    // Check known Prometheus request-count gauges if body looks like Prometheus text.
    const KNOWN_GAUGES: &[&str] = &[
        "vllm:num_requests_running",
        "vllm:num_requests_waiting",
        "sglang:num_running_reqs",
        "sglang:num_queue_reqs",
        "llamacpp:requests_processing",
        "llamacpp:requests_deferred",
    ];
    let mut saw_gauge = false;
    let mut gauge_sum = 0.0f64;
    for line in trimmed.lines() {
        let l = line.trim();
        if l.is_empty() || l.starts_with('#') {
            continue;
        }
        if let Some((metric, val)) = parse_prometheus_sample(l)
            && KNOWN_GAUGES.contains(&metric)
            && val.is_finite()
        {
            saw_gauge = true;
            gauge_sum += val;
        }
    }
    if saw_gauge {
        return Some(gauge_sum > 0.0);
    }

    None
}

fn parse_prometheus_sample(line: &str) -> Option<(&str, f64)> {
    let metric_end = line.find(['{', ' ', '\t'])?;
    if metric_end == 0 {
        return None;
    }
    let metric = &line[..metric_end];
    let mut rest = &line[metric_end..];
    if rest.starts_with('{') {
        let close = rest.find('}')?;
        rest = &rest[close + 1..];
    }
    let val_tok = rest.split_whitespace().next()?;
    let val = if val_tok.eq_ignore_ascii_case("nan") {
        f64::NAN
    } else if val_tok == "+Inf" || val_tok == "Inf" {
        f64::INFINITY
    } else if val_tok == "-Inf" {
        f64::NEG_INFINITY
    } else {
        val_tok.parse::<f64>().ok()?
    };
    Some((metric, val))
}

fn eval_prometheus_text(
    body: &str,
    metrics: &[String],
    cmp: CmpOp,
    threshold: f64,
) -> RuleProbeOutcome {
    let mut found = vec![false; metrics.len()];
    let mut sum = 0.0f64;
    let mut count = 0usize;

    for raw in body.lines() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((name, val)) = parse_prometheus_sample(line) else {
            continue;
        };
        if let Some(pos) = metrics.iter().position(|m| m == name) {
            if val.is_nan() {
                return RuleProbeOutcome::Error {
                    message: format!("metric {name} reported NaN"),
                };
            }
            found[pos] = true;
            sum += val;
            count += 1;
        }
    }

    let missing: Vec<&str> = metrics
        .iter()
        .zip(found.iter())
        .filter(|(_, seen)| !**seen)
        .map(|(m, _)| m.as_str())
        .collect();
    if !missing.is_empty() {
        return RuleProbeOutcome::Error {
            message: format!("missing metric(s): {}", missing.join(", ")),
        };
    }
    if count == 0 {
        return RuleProbeOutcome::Error {
            message: "no matching metrics found".to_string(),
        };
    }
    if cmp.eval(sum, threshold) {
        RuleProbeOutcome::Busy {
            value: format!("{sum:.3}"),
            detail: format!("value={sum:.3}{}{threshold:.3}", cmp.as_str()),
        }
    } else {
        RuleProbeOutcome::Idle {
            value: format!("{sum:.3}"),
        }
    }
}

fn walk_json_path<'a>(root: &'a Value, path: &str) -> Option<&'a Value> {
    let mut cur = root;
    for seg in path.split('.') {
        match cur {
            Value::Object(map) => cur = map.get(seg)?,
            Value::Array(arr) => {
                let idx: usize = seg.parse().ok()?;
                cur = arr.get(idx)?;
            }
            _ => return None,
        }
    }
    Some(cur)
}

fn eval_json_value(
    root: &Value,
    paths: &[String],
    cmp: CmpOp,
    threshold: f64,
    equals: Option<&str>,
) -> RuleProbeOutcome {
    if let Some(expected) = equals {
        let mut matched_any = false;
        for path in paths {
            let Some(val) = walk_json_path(root, path) else {
                return RuleProbeOutcome::Error {
                    message: format!("missing JSON path {path}"),
                };
            };
            let s = match val {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            };
            if s == expected {
                matched_any = true;
            }
        }
        return if matched_any {
            RuleProbeOutcome::Busy {
                value: "1".to_string(),
                detail: format!("matched=={expected}"),
            }
        } else {
            RuleProbeOutcome::Idle {
                value: "0".to_string(),
            }
        };
    }

    let mut sum = 0.0f64;
    for path in paths {
        let Some(val) = walk_json_path(root, path) else {
            return RuleProbeOutcome::Error {
                message: format!("missing JSON path {path}"),
            };
        };
        let n = match val {
            Value::Number(num) => num.as_f64().ok_or_else(|| anyhow!("invalid number")),
            Value::Array(arr) => Ok(arr.len() as f64),
            Value::Bool(b) => Ok(if *b { 1.0 } else { 0.0 }),
            _ => Err(anyhow!("non-numeric JSON path {path}")),
        };
        match n {
            Ok(v) => sum += v,
            Err(err) => {
                return RuleProbeOutcome::Error {
                    message: err.to_string(),
                };
            }
        }
    }

    if cmp.eval(sum, threshold) {
        RuleProbeOutcome::Busy {
            value: format!("{sum}"),
            detail: format!("value={sum}{}{threshold}", cmp.as_str()),
        }
    } else {
        RuleProbeOutcome::Idle {
            value: format!("{sum}"),
        }
    }
}

pub fn sample_vram_used_mib_sync(backend: &str) -> Option<u64> {
    match backend {
        "cuda" => {
            let out = std::process::Command::new("nvidia-smi")
                .args(["--query-gpu=memory.used", "--format=csv,noheader,nounits"])
                .output()
                .ok()?;
            if !out.status.success() {
                return None;
            }
            String::from_utf8(out.stdout)
                .ok()?
                .lines()
                .filter_map(|l| l.trim().parse::<u64>().ok())
                .max()
        }
        "rocm" => {
            let entries = fs::read_dir("/sys/class/drm").ok()?;
            let mut max_bytes = None::<u64>;
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().to_string();
                if !name.starts_with("card") || name.contains('-') {
                    continue;
                }
                let p = entry.path().join("device/mem_info_vram_used");
                if let Ok(raw) = fs::read_to_string(p)
                    && let Ok(bytes) = raw.trim().parse::<u64>()
                {
                    max_bytes = Some(max_bytes.map_or(bytes, |c| c.max(bytes)));
                }
            }
            max_bytes.map(|b| b / (1024 * 1024))
        }
        "metal" => {
            let out = std::process::Command::new("/usr/sbin/ioreg")
                .args(["-r", "-d", "1", "-w", "0", "-c", "IOAccelerator"])
                .output()
                .ok()?;
            if !out.status.success() {
                return None;
            }
            let stdout = String::from_utf8(out.stdout).ok()?;
            parse_ioreg_in_use_bytes(&stdout).map(|b| b / (1024 * 1024))
        }
        _ => None,
    }
}

pub fn parse_ioreg_in_use_bytes(stdout: &str) -> Option<u64> {
    const KEY: &str = "\"In use system memory\"";
    let mut rest = stdout;
    let mut max_b: Option<u64> = None;
    while let Some(pos) = rest.find(KEY) {
        let after_key = &rest[pos + KEY.len()..];
        rest = after_key;
        let Some(after_eq) = after_key.trim_start().strip_prefix('=') else {
            continue;
        };
        let num_start = after_eq.trim_start();
        let num_len = num_start.bytes().take_while(|b| b.is_ascii_digit()).count();
        if num_len == 0 {
            continue;
        }
        if let Ok(val) = num_start[..num_len].parse::<u64>() {
            max_b = Some(max_b.map_or(val, |c| c.max(val)));
        }
    }
    max_b
}

pub fn sample_gpu_free_bytes_sync(backend: &str) -> Option<u64> {
    match backend {
        "cuda" => {
            let out = std::process::Command::new("nvidia-smi")
                .args(["--query-gpu=memory.free", "--format=csv,noheader,nounits"])
                .output()
                .ok()?;
            if out.status.success()
                && let Ok(stdout) = String::from_utf8(out.stdout)
                && let Some(mib) = stdout
                    .lines()
                    .filter_map(|l| l.trim().parse::<u64>().ok())
                    .next()
            {
                return Some(mib * 1024 * 1024);
            }
            Some(crate::machine::host_available_bytes())
        }
        "rocm" => {
            let entries = fs::read_dir("/sys/class/drm").ok()?;
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().to_string();
                if !name.starts_with("renderD") {
                    continue;
                }
                let dev = entry.path().join("device");
                if let (Ok(tot_s), Ok(used_s)) = (
                    fs::read_to_string(dev.join("mem_info_vram_total")),
                    fs::read_to_string(dev.join("mem_info_vram_used")),
                ) && let (Ok(tot), Ok(used)) =
                    (tot_s.trim().parse::<u64>(), used_s.trim().parse::<u64>())
                    && tot >= 4 * (1u64 << 30)
                {
                    return Some(tot.saturating_sub(used));
                }
            }
            Some(crate::machine::host_available_bytes())
        }
        _ => Some(crate::machine::host_available_bytes()),
    }
}
