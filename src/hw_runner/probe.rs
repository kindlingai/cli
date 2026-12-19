use super::*;

pub(super) fn sha256_hex(data: &[u8]) -> String {
    let digest = Sha256::digest(data);
    let mut out = String::with_capacity(64);
    for b in digest {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

pub(super) fn command_in_path(name: &str) -> bool {
    let Some(path_var) = std::env::var_os("PATH") else {
        return false;
    };
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(name);
        if candidate.is_file() {
            return true;
        }
    }
    false
}

pub(super) fn detect_available_executors(os: &str, backend: &str) -> Vec<ExecutorKind> {
    let mut out = Vec::new();
    if os == "macos" || backend == "metal" {
        out.push(ExecutorKind::Metal);
    }
    if command_in_path("docker") {
        out.push(ExecutorKind::Docker);
    }
    if command_in_path("kubectl") {
        out.push(ExecutorKind::K8s);
    }
    out
}

pub(super) fn resolve_executor(
    requested: &str,
    os: &str,
    backend: &str,
    available: &[ExecutorKind],
) -> Result<ExecutorKind> {
    if let Some(explicit) = ExecutorKind::parse(requested)? {
        return Ok(explicit);
    }
    if os == "macos" || backend == "metal" {
        return Ok(ExecutorKind::Metal);
    }
    if available.contains(&ExecutorKind::Docker) {
        return Ok(ExecutorKind::Docker);
    }
    if available.contains(&ExecutorKind::K8s) {
        return Ok(ExecutorKind::K8s);
    }
    Ok(ExecutorKind::Docker)
}

fn intel_pci_product_name(pci_id: &str) -> Option<&'static str> {
    match pci_id.trim().to_ascii_lowercase().as_str() {
        "0xe223" => Some("Intel(R) Arc(TM) Pro B70 Graphics"),
        "0xe222" => Some("Intel(R) Arc(TM) Pro B60 Graphics"),
        "0xe221" => Some("Intel(R) Arc(TM) Pro B50 Graphics"),
        "0xe20b" => Some("Intel(R) Arc(TM) B580 Graphics"),
        "0xe20c" => Some("Intel(R) Arc(TM) B570 Graphics"),
        "0x56a0" => Some("Intel(R) Arc(TM) A770 Graphics"),
        "0x56a1" => Some("Intel(R) Arc(TM) A750 Graphics"),
        "0x56a5" => Some("Intel(R) Arc(TM) A580 Graphics"),
        "0x56a6" => Some("Intel(R) Arc(TM) A380 Graphics"),
        _ => None,
    }
}

pub fn parse_apple_metal_arch(ioreg_out: &str, model_name: &str) -> String {
    // 1. Concrete variant from MetalPluginName (e.g. AGXMetalG16G_B0 -> applegpu_g16g)
    if let Some(plugin) = extract_ioreg_string(ioreg_out, "MetalPluginName")
        && let Some(arch) = extract_agx_concrete_token(&plugin)
    {
        return arch;
    }

    // 2. GPUConfigurationVariable gpu_gen + gpu_var
    if let Some(line) = ioreg_out
        .lines()
        .find(|l| l.contains("\"GPUConfigurationVariable\""))
        && let (Some(gpu_gen), Some(var)) = (
            extract_cfg_num(line, "\"gpu_gen\"="),
            extract_cfg_char(line, "\"gpu_var\"=\""),
        )
        && matches!(var, 'g' | 's' | 'c' | 'd' | 'p')
    {
        return format!("applegpu_g{gpu_gen}{var}");
    }

    // 3. Fallback from Apple M1..M6 model string
    if let Some(arch) = apple_model_arch(model_name) {
        return arch;
    }

    // 4. Fallback: any G<num><letter> token in MetalPluginName
    if let Some(plugin) = extract_ioreg_string(ioreg_out, "MetalPluginName")
        && let Some(arch) = extract_agx_any_token(&plugin)
    {
        return arch;
    }

    "apple_unknown".to_string()
}

fn extract_ioreg_string(text: &str, key: &str) -> Option<String> {
    let needle = format!("\"{key}\" = \"");
    let pos = text.find(&needle)?;
    let rest = &text[pos + needle.len()..];
    let end = rest.find('"')?;
    Some(rest[..end].to_string())
}

fn extract_agx_concrete_token(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    for i in 0..bytes.len() {
        if bytes[i] == b'G' {
            let mut j = i + 1;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                j += 1;
            }
            if j > i + 1 && j < bytes.len() {
                let v = (bytes[j] as char).to_ascii_lowercase();
                if matches!(v, 'g' | 's' | 'c' | 'd' | 'p') {
                    return Some(format!("applegpu_{}", s[i..=j].to_ascii_lowercase()));
                }
            }
        }
    }
    None
}

fn extract_agx_any_token(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    for i in 0..bytes.len() {
        if bytes[i] == b'G' {
            let mut j = i + 1;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                j += 1;
            }
            if j > i + 1 && j < bytes.len() && bytes[j].is_ascii_alphabetic() {
                return Some(format!("applegpu_{}", s[i..=j].to_ascii_lowercase()));
            }
        }
    }
    None
}

fn extract_cfg_num(line: &str, prefix: &str) -> Option<String> {
    let pos = line.find(prefix)?;
    let rest = &line[pos + prefix.len()..];
    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    if digits.is_empty() {
        None
    } else {
        Some(digits)
    }
}

fn extract_cfg_char(line: &str, prefix: &str) -> Option<char> {
    let pos = line.find(prefix)?;
    let rest = &line[pos + prefix.len()..];
    rest.chars().next().map(|c| c.to_ascii_lowercase())
}

fn apple_model_arch(model: &str) -> Option<String> {
    let gpu_gen = if model.contains("M1") {
        "13"
    } else if model.contains("M2") {
        "14"
    } else if model.contains("M3") {
        "15"
    } else if model.contains("M4") {
        "16"
    } else if model.contains("M5") {
        "17"
    } else if model.contains("M6") {
        "18"
    } else {
        return None;
    };
    let var = if model.contains("Ultra") {
        'd'
    } else if model.contains("Max") {
        'c'
    } else if model.contains("Pro") {
        's'
    } else {
        'g'
    };
    Some(format!("applegpu_g{gpu_gen}{var}"))
}

pub fn decode_rocm_kfd_gfx(gfx_num: u64) -> String {
    let maj = gfx_num / 10000;
    let min = (gfx_num / 100) % 100;
    let stp = gfx_num % 100;
    format!("gfx{maj}{min:x}{stp:x}")
}

fn run_sync_stdout(prog: &str, args: &[&str]) -> Option<String> {
    let out = std::process::Command::new(prog)
        .args(args)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    String::from_utf8(out.stdout).ok()
}

pub(super) fn detect_hardware_profile(
    backend_override: &str,
    gpu_override: Option<&str>,
) -> Result<HardwareDeviceProfile> {
    let os = match std::env::consts::OS {
        "macos" => "macos",
        "linux" => "linux",
        other => other,
    }
    .to_string();
    let cpu_arch = match std::env::consts::ARCH {
        "aarch64" => "aarch64",
        "x86_64" => "x86_64",
        other => other,
    }
    .to_string();

    let backend = match backend_override.trim().to_ascii_lowercase().as_str() {
        "auto" => {
            let native = detect_backend_native();
            if native == "host" {
                "host".to_string()
            } else {
                native.to_string()
            }
        }
        b @ ("cuda" | "rocm" | "intel" | "metal" | "host") => b.to_string(),
        other => {
            bail!("unsupported --backend `{other}` (expected auto, cuda, rocm, intel, or metal)")
        }
    };

    let gpu_spec = gpu_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| match backend.as_str() {
            "rocm" => "renderD128".to_string(),
            _ => "0".to_string(),
        });

    let (arch, name, driver, memory_bytes, raw_id) = match backend.as_str() {
        "metal" => detect_metal_hw(),
        "cuda" => detect_cuda_hw(&gpu_spec),
        "rocm" => detect_rocm_hw(&gpu_spec),
        "intel" => detect_intel_hw(&gpu_spec),
        _ => (
            cpu_arch.clone(),
            format!("CPU ({cpu_arch})"),
            os.clone(),
            host_available_bytes(),
            get_hostname(),
        ),
    };

    let class = format!("{backend}/{arch}");
    let fingerprint = sha256_hex(format!("{raw_id}:{backend}:{gpu_spec}").as_bytes());

    Ok(HardwareDeviceProfile {
        class,
        backend,
        arch,
        name,
        driver,
        memory_bytes,
        os,
        cpu_arch,
        gpu_spec,
        fingerprint,
    })
}

fn detect_metal_hw() -> (String, String, String, u64, String) {
    let io_out = run_sync_stdout(
        "/usr/sbin/ioreg",
        &["-r", "-d", "1", "-w", "0", "-c", "IOAccelerator"],
    )
    .unwrap_or_default();
    let name =
        extract_ioreg_string(&io_out, "model").unwrap_or_else(|| "Apple Silicon GPU".to_string());
    let arch = parse_apple_metal_arch(&io_out, &name);
    let driver = run_sync_stdout("sw_vers", &["-productVersion"])
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown".to_string());
    let memory_bytes = run_sync_stdout("sysctl", &["-n", "hw.memsize"])
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or_else(host_available_bytes);
    let raw_id = run_sync_stdout("/usr/sbin/ioreg", &["-rd1", "-c", "IOPlatformExpertDevice"])
        .and_then(|s| extract_ioreg_string(&s, "IOPlatformUUID"))
        .unwrap_or_else(get_hostname);
    (arch, name, driver, memory_bytes, raw_id)
}

fn detect_cuda_hw(gpu_spec: &str) -> (String, String, String, u64, String) {
    let out = run_sync_stdout(
        "nvidia-smi",
        &[
            "-i",
            gpu_spec,
            "--query-gpu=uuid,name,driver_version,memory.total,compute_cap",
            "--format=csv,noheader,nounits",
        ],
    );
    if let Some(line) = out.as_deref().and_then(|s| s.lines().next()) {
        let cols: Vec<&str> = line.split(',').map(str::trim).collect();
        if cols.len() >= 5 {
            let uuid = cols[0].to_string();
            let name = cols[1].to_string();
            let driver = cols[2].to_string();
            let mem_bytes = cols[3]
                .parse::<u64>()
                .map(|mib| mib * 1024 * 1024)
                .unwrap_or(0);
            let cc_clean: String = cols[4].chars().filter(|c| c.is_ascii_digit()).collect();
            let arch = if cc_clean.is_empty() {
                "sm_unknown".to_string()
            } else {
                format!("sm_{cc_clean}")
            };
            return (arch, name, driver, mem_bytes, uuid);
        }
    }
    (
        "sm_unknown".to_string(),
        "NVIDIA CUDA GPU".to_string(),
        "unknown".to_string(),
        0,
        format!("{}-{gpu_spec}", get_hostname()),
    )
}

fn detect_rocm_hw(gpu_spec: &str) -> (String, String, String, u64, String) {
    let dev_dir = PathBuf::from("/sys/class/drm")
        .join(gpu_spec)
        .join("device");
    let mut arch = fs::read_to_string(dev_dir.join("gfx_version"))
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_default();

    if arch.is_empty()
        && let Ok(entries) = fs::read_dir("/sys/class/kfd/kfd/topology/nodes")
    {
        let want_minor = gpu_spec.strip_prefix("renderD");
        for entry in entries.flatten() {
            let Ok(props) = fs::read_to_string(entry.path().join("properties")) else {
                continue;
            };
            let mut gfx_num: Option<u64> = None;
            let mut drm_min: Option<String> = None;
            for line in props.lines() {
                let mut parts = line.split_whitespace();
                match (parts.next(), parts.next()) {
                    (Some("gfx_target_version"), Some(v)) => gfx_num = v.parse::<u64>().ok(),
                    (Some("drm_render_minor"), Some(v)) => drm_min = Some(v.to_string()),
                    _ => {}
                }
            }
            if let Some(num) = gfx_num
                && num > 0
            {
                let decoded = decode_rocm_kfd_gfx(num);
                if want_minor.is_some() && drm_min.as_deref() == want_minor {
                    arch = decoded;
                    break;
                }
                if arch.is_empty() {
                    arch = decoded;
                }
            }
        }
    }

    if arch.is_empty() {
        arch = "gfx_unknown".to_string();
    }

    let name = fs::read_to_string(dev_dir.join("product_name"))
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| format!("AMD ROCm ({arch})"));
    let driver = fs::read_to_string("/sys/module/amdgpu/version")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or_else(|| run_sync_stdout("uname", &["-r"]).map(|s| s.trim().to_string()))
        .unwrap_or_else(|| "unknown".to_string());
    let mut mem_bytes = fs::read_to_string(dev_dir.join("mem_info_vram_total"))
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(0);
    let sys_mem = host_available_bytes();
    if mem_bytes < 4 * (1u64 << 30) && sys_mem > mem_bytes {
        mem_bytes = sys_mem;
    }
    let raw_id = fs::read_to_string(dev_dir.join("unique_id"))
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| format!("{}-{gpu_spec}", get_hostname()));

    (arch, name, driver, mem_bytes, raw_id)
}

fn detect_intel_hw(gpu_spec: &str) -> (String, String, String, u64, String) {
    let render_node = if gpu_spec.starts_with("renderD") {
        gpu_spec.to_string()
    } else {
        let idx = gpu_spec.parse::<usize>().unwrap_or(0);
        let mut nodes = Vec::new();
        if let Ok(entries) = fs::read_dir("/sys/class/drm") {
            for entry in entries.flatten() {
                let n = entry.file_name().to_string_lossy().to_string();
                if n.starts_with("renderD") {
                    let vpath = entry.path().join("device/vendor");
                    if fs::read_to_string(vpath)
                        .ok()
                        .is_some_and(|v| v.trim().eq_ignore_ascii_case("0x8086"))
                    {
                        nodes.push(n);
                    }
                }
            }
        }
        nodes.sort();
        nodes
            .get(idx)
            .cloned()
            .unwrap_or_else(|| "renderD128".to_string())
    };

    let dev_dir = PathBuf::from("/sys/class/drm")
        .join(&render_node)
        .join("device");
    let pci_id = fs::read_to_string(dev_dir.join("device"))
        .ok()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "intel_unknown".to_string());
    let name = intel_pci_product_name(&pci_id)
        .map(str::to_string)
        .unwrap_or_else(|| format!("Intel GPU ({pci_id})"));
    let driver = run_sync_stdout("uname", &["-r"])
        .map(|s| s.trim().to_string())
        .unwrap_or_else(|| "unknown".to_string());
    let mem_bytes = fs::read_to_string(dev_dir.join("mem_info_vram_total"))
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .filter(|&b| b > 0)
        .unwrap_or_else(host_available_bytes);
    let raw_id = format!("{}-{render_node}", get_hostname());

    (pci_id, name, driver, mem_bytes, raw_id)
}

pub(super) fn build_pause_rules(args: &HwRunnerArgs, backend: &str) -> Result<Vec<PauseRule>> {
    if !args.pause_on.is_empty() {
        return PauseGate::parse_specs(&args.pause_on);
    }
    if args.no_default_watch {
        return Ok(Vec::new());
    }
    let defaults = if backend == "metal" {
        vec!["gpu:25".to_string(), "gpu-mem-free:4".to_string()]
    } else if matches!(backend, "cuda" | "rocm" | "intel") {
        vec!["gpu:25".to_string(), "vram-used:1024".to_string()]
    } else {
        Vec::new()
    };
    PauseGate::parse_specs(&defaults)
}

pub(super) async fn probe_hardware_offline(args: &HwRunnerArgs) -> Result<HwProbeReport> {
    let device = detect_hardware_profile(&args.backend, args.gpu.as_deref())?;
    let available = detect_available_executors(&device.os, &device.backend);
    let executor = resolve_executor(&args.executor, &device.os, &device.backend, &available)?;
    let on_error = ErrorPolicy::parse(&args.on_error)?;
    let rules = build_pause_rules(args, &device.backend)?;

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

    let eval = gate.evaluate().await;
    let gpu_util_pct = match eval.gpu_util_pct {
        Some(v) => Some(v),
        None => sample_gpu_utilization(&device.backend).await,
    };
    let vram_used_mib = eval
        .vram_used_mib
        .or_else(|| sample_vram_mib(&device.backend));

    Ok(HwProbeReport {
        agent_version: DAEMON_VERSION.to_string(),
        executor: executor.as_str().to_string(),
        available_executors: available.iter().map(|e| e.as_str().to_string()).collect(),
        device,
        telemetry: HwTelemetry {
            gpu_util_pct,
            vram_used_mib,
        },
        watch: HwWatchSummary {
            busy: eval.holding_pause,
            reason: eval.reason,
            targets: eval.targets,
        },
    })
}

pub(super) fn format_probe_report(report: &HwProbeReport) -> String {
    let mut lines = Vec::new();
    lines.push(format!(
        "Hardware class: {} ({})",
        report.device.class, report.device.name
    ));
    lines.push(format!(
        "Platform: {} / {} (driver: {})",
        report.device.os, report.device.cpu_arch, report.device.driver
    ));
    lines.push(format!(
        "Memory: {:.2} GiB",
        report.device.memory_bytes as f64 / (1024.0 * 1024.0 * 1024.0)
    ));
    lines.push(format!(
        "Executor: {} (available: {})",
        report.executor,
        if report.available_executors.is_empty() {
            "none".to_string()
        } else {
            report.available_executors.join(", ")
        }
    ));
    if let Some(u) = report.telemetry.gpu_util_pct {
        lines.push(format!("GPU utilization: {u}%"));
    }
    if let Some(m) = report.telemetry.vram_used_mib {
        lines.push(format!("VRAM used: {m} MiB"));
    }
    lines.push(format!(
        "Pause gate: {}{}",
        if report.watch.busy { "BUSY" } else { "IDLE" },
        if report.watch.reason.is_empty() {
            String::new()
        } else {
            format!(" ({})", report.watch.reason)
        }
    ));
    lines.join("\n")
}
