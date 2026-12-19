use super::*;
pub(super) enum RuleProbeOutcome {
    Idle { value: String },
    Busy { value: String, detail: String },
    Error { message: String },
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn eval_single_rule(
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

/// Busy/idle hint. `None` (generic 2xx) is treated as busy.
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

    // Known Prometheus request-count gauges.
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

pub(crate) fn sample_vram_mib(backend: &str) -> Option<u64> {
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
            parse_ioreg_used(&stdout).map(|b| b / (1024 * 1024))
        }
        _ => None,
    }
}

fn parse_ioreg_used(stdout: &str) -> Option<u64> {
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

pub(super) fn sample_gpu_free(backend: &str) -> Option<u64> {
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
