use serde_json::Value;
use std::fs;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use tokio::process::Command;

const PROBE_TIMEOUT: Duration = Duration::from_secs(3);

pub trait GpuProbe: Send + Sync {
    fn utilization<'a>(
        &'a self,
        backend: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<u8>> + Send + 'a>>;
}

pub struct SystemGpuProbe;

impl GpuProbe for SystemGpuProbe {
    fn utilization<'a>(
        &'a self,
        backend: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<u8>> + Send + 'a>> {
        Box::pin(utilization(backend))
    }
}

/// `SystemGpuProbe` for a caller whose own GPU processes are not descendants of this process
/// (the Kubernetes node agent, which sees the host PID namespace).
pub struct OwnPidGpuProbe {
    is_own: Arc<dyn Fn(u32) -> bool + Send + Sync>,
}

impl OwnPidGpuProbe {
    pub fn new(is_own: impl Fn(u32) -> bool + Send + Sync + 'static) -> Self {
        Self {
            is_own: Arc::new(is_own),
        }
    }
}

impl GpuProbe for OwnPidGpuProbe {
    fn utilization<'a>(
        &'a self,
        backend: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<u8>> + Send + 'a>> {
        Box::pin(utilization_with(backend, &*self.is_own))
    }
}

/// Probes current GPU utilization percentage (0..=100) for the given backend.
/// Returns `None` if the backend has no supported probe, the probe fails, times out,
/// or produces unparseable / N/A output.
pub async fn utilization(backend: &str) -> Option<u8> {
    utilization_with(backend, &is_self_or_descendant_pid).await
}

/// Like [`utilization`]; `is_own(pid)` tells the CUDA compute-apps fallback (used when the
/// driver reports utilization as N/A) which GPU processes belong to the caller and so
/// do not count as other work.
pub async fn utilization_with(backend: &str, is_own: &(dyn Fn(u32) -> bool + Sync)) -> Option<u8> {
    match backend {
        "cuda" => probe_cuda(find_nvidia_smi(), Some(is_own)).await,
        "rocm" => probe_rocm(),
        "metal" => probe_metal().await,
        "intel" => probe_intel().await,
        _ => None,
    }
}

/// Device utilization for live telemetry. Unlike [`utilization`], a CUDA driver that reports N/A
/// gives `None`: the compute-apps fallback only sees a loaded model, so it would read 100% at idle.
pub async fn telemetry_utilization(backend: &str) -> Option<u8> {
    match backend {
        "cuda" => probe_cuda(find_nvidia_smi(), None).await,
        _ => utilization(backend).await,
    }
}

async fn run_probe_command(program: &str, args: &[&str]) -> Option<String> {
    let mut cmd = Command::new(program);
    cmd.args(args).env_clear();
    #[cfg(windows)]
    for var in crate::machine::WINDOWS_ENV_PASS_THROUGH {
        if let Some(val) = std::env::var_os(var) {
            cmd.env(var, val);
        }
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);

    let child = cmd.spawn().ok()?;
    let output = tokio::time::timeout(PROBE_TIMEOUT, child.wait_with_output())
        .await
        .ok()?
        .ok()?;
    if !output.status.success() {
        return None;
    }
    String::from_utf8(output.stdout).ok()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NvidiaUtilParse {
    Percent(u8),
    NotAvailable,
    Invalid,
}

pub fn parse_nvidia_smi_utilization(stdout: &str) -> NvidiaUtilParse {
    let mut max_pct: Option<u8> = None;
    let mut saw_na = false;

    for raw in stdout.lines() {
        let line = raw.trim();
        if line.is_empty() {
            continue;
        }
        if line.eq_ignore_ascii_case("[N/A]")
            || line.eq_ignore_ascii_case("N/A")
            || line.eq_ignore_ascii_case("[Not Supported]")
        {
            saw_na = true;
            continue;
        }
        let Ok(val) = line.parse::<f64>() else {
            return NvidiaUtilParse::Invalid;
        };
        if !val.is_finite() || !(0.0..=100.0).contains(&val) {
            return NvidiaUtilParse::Invalid;
        }
        let pct = (val.round() as u8).min(100);
        max_pct = Some(max_pct.map_or(pct, |cur| cur.max(pct)));
    }

    if let Some(pct) = max_pct {
        NvidiaUtilParse::Percent(pct)
    } else if saw_na {
        NvidiaUtilParse::NotAvailable
    } else {
        NvidiaUtilParse::Invalid
    }
}

pub fn parse_nvidia_compute_app_pids(stdout: &str) -> Option<Vec<u32>> {
    let mut pids = Vec::new();
    for raw in stdout.lines() {
        let line = raw.trim();
        if line.is_empty() {
            continue;
        }
        let pid = line.parse::<u32>().ok()?;
        pids.push(pid);
    }
    Some(pids)
}

#[cfg(target_os = "linux")]
fn parent_pid_of(pid: u32) -> Option<u32> {
    let status = fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("PPid:") {
            return rest.trim().parse::<u32>().ok();
        }
    }
    None
}

#[cfg(not(target_os = "linux"))]
fn parent_pid_of(_pid: u32) -> Option<u32> {
    None
}

pub fn is_self_or_descendant_with_lookup<F>(pid: u32, self_pid: u32, mut parent_of: F) -> bool
where
    F: FnMut(u32) -> Option<u32>,
{
    if pid == self_pid {
        return true;
    }
    let mut cur = pid;
    for _ in 0..64 {
        let Some(ppid) = parent_of(cur) else {
            return false;
        };
        if ppid == self_pid {
            return true;
        }
        if ppid <= 1 || ppid == cur {
            return false;
        }
        cur = ppid;
    }
    false
}

fn is_self_or_descendant_pid(pid: u32) -> bool {
    is_self_or_descendant_with_lookup(pid, std::process::id(), parent_pid_of)
}

const NVIDIA_SMI_CANDIDATES: &[&str] = &[
    "/usr/bin/nvidia-smi",
    "/usr/local/bin/nvidia-smi",
    "/run/current-system/sw/bin/nvidia-smi",
];

fn find_nvidia_smi_in<'a>(candidates: &[&'a str]) -> Option<&'a str> {
    candidates.iter().copied().find(|p| Path::new(p).is_file())
}

fn find_nvidia_smi() -> &'static str {
    find_nvidia_smi_in(NVIDIA_SMI_CANDIDATES).unwrap_or("nvidia-smi")
}

/// `is_own: None` skips the compute-apps fallback, so N/A gives `None`.
async fn probe_cuda(smi: &str, is_own: Option<&(dyn Fn(u32) -> bool + Sync)>) -> Option<u8> {
    let stdout = run_probe_command(
        smi,
        &[
            "--query-gpu=utilization.gpu",
            "--format=csv,noheader,nounits",
        ],
    )
    .await?;

    match parse_nvidia_smi_utilization(&stdout) {
        NvidiaUtilParse::Percent(pct) => Some(pct),
        NvidiaUtilParse::NotAvailable => {
            let is_own = is_own?;
            // GB10 contingency: fall back to active compute apps. Any PID that is not the
            // caller's own means another GPU workload is active (100% busy).
            let apps_out =
                run_probe_command(smi, &["--query-compute-apps=pid", "--format=csv,noheader"])
                    .await?;
            let pids = parse_nvidia_compute_app_pids(&apps_out)?;
            if pids.into_iter().any(|pid| !is_own(pid)) {
                Some(100)
            } else {
                Some(0)
            }
        }
        NvidiaUtilParse::Invalid => None,
    }
}

pub fn read_rocm_busy_percent_in(drm_root: &Path) -> Option<u8> {
    let entries = fs::read_dir(drm_root).ok()?;
    let mut max_pct: Option<u8> = None;

    for entry in entries.flatten() {
        let Some(name) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        let Some(suffix) = name.strip_prefix("card") else {
            continue;
        };
        if suffix.is_empty() || !suffix.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }

        let busy_path = entry.path().join("device").join("gpu_busy_percent");
        let Ok(raw) = fs::read_to_string(&busy_path) else {
            continue;
        };
        let Ok(val) = raw.trim().parse::<u8>() else {
            continue;
        };
        if val <= 100 {
            max_pct = Some(max_pct.map_or(val, |cur| cur.max(val)));
        }
    }

    max_pct
}

fn probe_rocm() -> Option<u8> {
    read_rocm_busy_percent_in(Path::new("/sys/class/drm"))
}

pub fn parse_ioreg_utilization(stdout: &str) -> Option<u8> {
    const KEY: &str = "\"Device Utilization %\"";
    let mut rest = stdout;
    let mut max_pct: Option<u8> = None;

    while let Some(pos) = rest.find(KEY) {
        let after_key = &rest[pos + KEY.len()..];
        rest = after_key;
        let trimmed = after_key.trim_start();
        let Some(after_eq) = trimmed.strip_prefix('=') else {
            continue;
        };
        let num_start = after_eq.trim_start();
        let num_len = num_start
            .bytes()
            .take_while(|b| b.is_ascii_digit() || *b == b'.')
            .count();
        if num_len == 0 {
            continue;
        }
        let Ok(val) = num_start[..num_len].parse::<f64>() else {
            continue;
        };
        if val.is_finite() && (0.0..=100.0).contains(&val) {
            let pct = (val.round() as u8).min(100);
            max_pct = Some(max_pct.map_or(pct, |cur| cur.max(pct)));
        }
    }

    max_pct
}

async fn probe_metal() -> Option<u8> {
    let stdout = run_probe_command(
        "/usr/sbin/ioreg",
        &["-r", "-d", "1", "-w", "0", "-c", "IOAccelerator"],
    )
    .await?;
    parse_ioreg_utilization(&stdout)
}

fn is_xpu_smi_noise(line: &str) -> bool {
    [
        "/dev/mei",
        "IGSC",
        "HECI",
        "Permission denied",
        "igsc_",
        "metee",
        "mei_me",
    ]
    .iter()
    .any(|pat| line.contains(pat))
}

pub fn parse_xpu_smi_dump(stdout: &str) -> Option<u8> {
    let mut max_pct: Option<u8> = None;

    for raw in stdout.lines() {
        let line = raw.trim();
        if line.is_empty() || is_xpu_smi_noise(line) {
            continue;
        }
        let cols: Vec<&str> = line.split(',').map(str::trim).collect();
        if cols.len() < 3 {
            continue;
        }
        // Skip CSV header rows such as `Timestamp, DeviceId, GPU Utilization (%)`.
        if cols[0].eq_ignore_ascii_case("timestamp") || cols[1].eq_ignore_ascii_case("deviceid") {
            continue;
        }
        let val_str = cols[2];
        if val_str.eq_ignore_ascii_case("N/A") || val_str.is_empty() {
            continue;
        }
        let Ok(val) = val_str.parse::<f64>() else {
            continue;
        };
        if val.is_finite() && (0.0..=100.0).contains(&val) {
            let pct = (val.round() as u8).min(100);
            max_pct = Some(max_pct.map_or(pct, |cur| cur.max(pct)));
        }
    }

    max_pct
}

pub fn parse_xpu_smi_stats_json(stdout: &str) -> Option<u8> {
    let json_start = stdout
        .lines()
        .position(|line| line.trim_start().starts_with('{'))?;
    let json_str: String = stdout
        .lines()
        .skip(json_start)
        .collect::<Vec<_>>()
        .join("\n");
    let root: Value = serde_json::from_str(&json_str).ok()?;
    let metrics = root.get("device_level")?.as_array()?;

    const METRIC_TYPES: &[&str] = &[
        "XPUM_STATS_GPU_UTILIZATION",
        "XPUM_STATS_ENGINE_GROUP_COMPUTE_ALL_UTILIZATION",
        "XPUM_STATS_ENGINE_GROUP_RENDER_ALL_UTILIZATION",
    ];

    for want in METRIC_TYPES {
        for item in metrics {
            if item.get("metrics_type").and_then(Value::as_str) != Some(*want) {
                continue;
            }
            let Some(raw_val) = item.get("value") else {
                continue;
            };
            let parsed = if let Some(n) = raw_val.as_f64() {
                Some(n)
            } else if let Some(s) = raw_val.as_str() {
                s.trim().parse::<f64>().ok()
            } else {
                None
            };
            if let Some(val) = parsed
                && val.is_finite()
                && (0.0..=100.0).contains(&val)
            {
                return Some((val.floor() as u8).min(100));
            }
        }
    }

    None
}

async fn probe_intel() -> Option<u8> {
    if let Some(stdout) = run_probe_command(
        "/usr/bin/xpu-smi",
        &["dump", "-d", "0", "-m", "0", "-n", "1"],
    )
    .await
        && let Some(pct) = parse_xpu_smi_dump(&stdout)
    {
        return Some(pct);
    }
    if let Some(stdout) = run_probe_command("/usr/bin/xpu-smi", &["stats", "-d", "0", "-j"]).await
        && let Some(pct) = parse_xpu_smi_stats_json(&stdout)
    {
        return Some(pct);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static COUNTER: AtomicUsize = AtomicUsize::new(0);

    #[test]
    fn nvidia_smi_finds_first_existing_candidate() {
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("kindling-smi-test-{}-{n}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let missing = dir.join("missing-smi");
        let local_bin = dir.join("nvidia-smi");
        fs::write(&local_bin, b"#!/bin/sh\n").unwrap();
        let missing_s = missing.to_string_lossy().into_owned();
        let local_s = local_bin.to_string_lossy().into_owned();
        assert_eq!(
            find_nvidia_smi_in(&[missing_s.as_str(), local_s.as_str()]),
            Some(local_s.as_str())
        );
        assert_eq!(find_nvidia_smi_in(&[missing_s.as_str()]), None);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn nvidia_smi_parses_max_and_na_fallback() {
        assert_eq!(
            parse_nvidia_smi_utilization("3\n42\n15\n"),
            NvidiaUtilParse::Percent(42)
        );
        assert_eq!(
            parse_nvidia_smi_utilization("[N/A]\n"),
            NvidiaUtilParse::NotAvailable
        );
        assert_eq!(
            parse_nvidia_smi_utilization("not-a-number\n"),
            NvidiaUtilParse::Invalid
        );
        assert_eq!(parse_nvidia_smi_utilization(""), NvidiaUtilParse::Invalid);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cuda_na_falls_back_only_when_asked() {
        use std::os::unix::fs::PermissionsExt;
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("kindling-smi-na-test-{}-{n}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let smi = dir.join("nvidia-smi");
        // GB10-style driver: utilization is N/A, one foreign compute app is running.
        fs::write(
            &smi,
            "#!/bin/sh\ncase \"$1\" in --query-gpu=*) echo '[N/A]';; *) echo 4242;; esac\n",
        )
        .unwrap();
        fs::set_permissions(&smi, fs::Permissions::from_mode(0o755)).unwrap();
        let smi = smi.to_string_lossy().into_owned();

        assert_eq!(probe_cuda(&smi, None).await, None);
        assert_eq!(probe_cuda(&smi, Some(&|_| false)).await, Some(100));
        assert_eq!(probe_cuda(&smi, Some(&|_| true)).await, Some(0));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn nvidia_compute_apps_descendant_filtering() {
        assert_eq!(
            parse_nvidia_compute_app_pids("").unwrap(),
            Vec::<u32>::new()
        );
        assert_eq!(
            parse_nvidia_compute_app_pids("100\n200\n").unwrap(),
            vec![100, 200]
        );
        assert!(parse_nvidia_compute_app_pids("error: driver").is_none());

        let parents: HashMap<u32, u32> = HashMap::from([(200, 100), (300, 200), (400, 1)]);
        assert!(is_self_or_descendant_with_lookup(100, 100, |p| parents
            .get(&p)
            .copied()));
        assert!(is_self_or_descendant_with_lookup(300, 100, |p| parents
            .get(&p)
            .copied()));
        assert!(!is_self_or_descendant_with_lookup(400, 100, |p| parents
            .get(&p)
            .copied()));
    }

    #[test]
    fn rocm_sysfs_reads_max_across_cards() {
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("kindling-rocm-test-{}-{n}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("card0/device")).unwrap();
        fs::create_dir_all(dir.join("card1/device")).unwrap();
        fs::create_dir_all(dir.join("card0-DP-1/device")).unwrap();
        fs::write(dir.join("card0/device/gpu_busy_percent"), "8\n").unwrap();
        fs::write(dir.join("card1/device/gpu_busy_percent"), "37\n").unwrap();
        fs::write(dir.join("card0-DP-1/device/gpu_busy_percent"), "99\n").unwrap();

        assert_eq!(read_rocm_busy_percent_in(&dir), Some(37));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn ioreg_parses_device_utilization() {
        let sample = r#"
          "PerformanceStatistics" = {"Device Utilization %"=7,"Renderer Utilization %"=2}
          "PerformanceStatistics" = {"Device Utilization %" = 23, "Tiler Utilization %"=1}
        "#;
        assert_eq!(parse_ioreg_utilization(sample), Some(23));
        assert_eq!(parse_ioreg_utilization("no utilization here"), None);
    }

    #[test]
    fn xpu_smi_parses_dump_and_stats_json() {
        let dump = "\
IGSC warning on /dev/mei0
Timestamp, DeviceId, GPU Utilization (%)
14:23:01.123, 0, 14.60
";
        assert_eq!(parse_xpu_smi_dump(dump), Some(15));
        assert_eq!(
            parse_xpu_smi_dump("Timestamp, DeviceId, GPU Utilization (%)\n14:23:01, 0, N/A\n"),
            None
        );

        let stats = r#"
Permission denied on /dev/mei0
{
  "device_id": 0,
  "device_level": [
    {"metrics_type": "XPUM_STATS_GPU_UTILIZATION", "value": "N/A"},
    {"metrics_type": "XPUM_STATS_ENGINE_GROUP_COMPUTE_ALL_UTILIZATION", "value": 9.4}
  ]
}
"#;
        assert_eq!(parse_xpu_smi_stats_json(stats), Some(9));
        assert_eq!(
            parse_xpu_smi_stats_json(
                r#"{"device_level":[{"metrics_type":"XPUM_STATS_GPU_UTILIZATION","value":"N/A"}]}"#
            ),
            None
        );
    }
}
