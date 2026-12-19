use super::*;
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DonateStatusView {
    pub mode: String,
    pub linked: bool,
    pub enabled: bool,
    pub pct: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hours: Option<String>,
    pub cache_gb: Option<u64>,
    pub encoder_version: Option<String>,
    pub active_s_total: u64,
    pub key_cached: bool,
    pub daemon_running: bool,
}

pub async fn collect_donate_status(paths: &Paths) -> Result<DonateStatusView> {
    let linked = is_linked(paths);
    let active_s_total = fs::read_to_string(paths.donate_dir().join("total"))
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(0);
    let key_cached = read_trimmed_secret(&paths.donate_dir().join("key")).is_some();
    let daemon_running = is_socket_reachable(&paths.control_sock_file()).await;

    if linked {
        let persisted = fs::read_to_string(paths.desired_file())
            .ok()
            .and_then(|raw| serde_json::from_str::<PersistedDesired>(&raw).ok());
        let spec = persisted.and_then(|p| p.desired.donate);
        Ok(DonateStatusView {
            mode: "portal".to_string(),
            linked: true,
            enabled: spec.is_some(),
            pct: spec.as_ref().map(|d| d.pct),
            hours: spec
                .as_ref()
                .and_then(|d| d.hours.as_ref())
                .map(format_hours_window),
            cache_gb: spec.as_ref().map(|d| d.cache_gb),
            encoder_version: spec.map(|d| d.encoder_version),
            active_s_total,
            key_cached,
            daemon_running,
        })
    } else {
        let cfg = load_local_config(paths)?.unwrap_or_default();
        let donate = cfg.donate.unwrap_or_default();
        Ok(DonateStatusView {
            mode: "standalone".to_string(),
            linked: false,
            enabled: donate.enabled,
            pct: if donate.enabled {
                Some(donate.pct)
            } else {
                None
            },
            hours: if donate.enabled {
                donate.hours.as_ref().map(format_hours_window)
            } else {
                None
            },
            cache_gb: if donate.enabled {
                Some(donate.cache_gb)
            } else {
                None
            },
            encoder_version: if donate.enabled {
                Some(donate.encoder_version)
            } else {
                None
            },
            active_s_total,
            key_cached,
            daemon_running,
        })
    }
}

pub(crate) fn format_donate_status(view: &DonateStatusView) -> String {
    let mut lines = Vec::new();
    lines.push(format!(
        "Campfire donation: {} (mode: {})",
        if view.enabled { "enabled" } else { "off" },
        view.mode
    ));
    if view.enabled {
        if let Some(pct) = view.pct {
            lines.push(format!("Duty cycle: {pct}%"));
        }
        lines.push(format!(
            "Hours: {}",
            view.hours.as_deref().unwrap_or("anytime")
        ));
        if let Some(gb) = view.cache_gb {
            lines.push(format!("Cache budget: {gb} GiB"));
        }
    }
    lines.push(format!("Total donated time: {}s", view.active_s_total));
    lines.push(format!(
        "Campfire key cached: {}",
        if view.key_cached { "yes" } else { "no" }
    ));
    lines.push(format!(
        "Local daemon: {}",
        if view.daemon_running {
            "running"
        } else {
            "not running"
        }
    ));
    lines.join("\n")
}

pub async fn configure_local_donate_on(
    paths: &Paths,
    pct: u8,
    hours_raw: Option<&str>,
    cache_gb: u64,
    campfire_url: Option<&str>,
    key_file: Option<&Path>,
) -> Result<(DonateStatusView, Option<String>)> {
    if is_linked(paths) {
        bail!(
            "This machine is linked to Kindling Portal. Configure idle donation in Portal, or run `kindling campfire encode` in the foreground."
        );
    }
    if pct == 0 || pct > 100 {
        bail!("--pct must be between 1 and 100 (got {pct})");
    }
    if cache_gb == 0 {
        bail!("--cache-gb must be at least 1");
    }
    let hours: Option<DonateHours> = match hours_raw {
        Some(raw) => Some(parse_hours_window(raw)?),
        None => None,
    };

    paths.ensure_layout()?;
    let mut cfg = local_config_or_default(paths)?;
    let existing_version = cfg
        .donate
        .as_ref()
        .map(|d| d.encoder_version.clone())
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| "latest".to_string());
    cfg.donate = Some(LocalDonate {
        enabled: true,
        pct,
        hours,
        cache_gb,
        encoder_version: existing_version,
    });
    save_local_config(paths, &cfg)?;

    let url = campfire_url
        .map(|u| u.trim_end_matches('/').to_string())
        .unwrap_or_else(default_campfire_url);
    let client = Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap_or_else(|_| Client::new());

    let mut warning = None;
    match resolve_campfire_key(key_file, &url, paths, &client).await {
        Ok(resolved) => {
            write_atomic(
                &paths.donate_dir().join("key"),
                format!("{}\n", resolved.key).as_bytes(),
                true,
            )?;
        }
        Err(_) => {
            warning = Some(
                "Saved local donation config, but no Campfire key is configured yet. Run `kindling auth login` or pass `--key-file <path>` so the daemon can authenticate with Campfire."
                    .to_string(),
            );
        }
    }

    if is_socket_reachable(&paths.control_sock_file()).await {
        let _ = client_reload(&paths.control_sock_file()).await;
    }

    let view = collect_donate_status(paths).await?;
    Ok((view, warning))
}

pub async fn configure_local_donate_off(paths: &Paths) -> Result<DonateStatusView> {
    if is_linked(paths) {
        bail!(
            "This machine is linked to Kindling Portal. Disable idle donation in Portal settings."
        );
    }
    let mut cfg = local_config_or_default(paths)?;
    if let Some(ref mut d) = cfg.donate {
        d.enabled = false;
    } else {
        cfg.donate = Some(LocalDonate {
            enabled: false,
            ..LocalDonate::default()
        });
    }
    save_local_config(paths, &cfg)?;
    let _ = fs::remove_file(paths.donate_dir().join("busy"));

    if is_socket_reachable(&paths.control_sock_file()).await {
        let _ = client_reload(&paths.control_sock_file()).await;
    }

    collect_donate_status(paths).await
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CampfireStatusReport {
    pub campfire_url: String,
    pub authenticated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key_source: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub handle: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uploaded_pieces: Option<u64>,
    pub registered_hw_runners: usize,
    pub active_encode_pid: Option<u32>,
    pub active_hw_pid: Option<u32>,
    pub donate: DonateStatusView,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api_error: Option<String>,
}

fn read_live_pid(path: &Path) -> Option<u32> {
    let raw = fs::read_to_string(path).ok()?;
    let pid = raw.trim().parse::<u32>().ok()?;
    if pid == 0 {
        return None;
    }
    crate::osproc::pid_alive(pid).then_some(pid)
}

pub async fn collect_campfire_status(
    paths: &Paths,
    campfire_url: Option<&str>,
    key_file: Option<&Path>,
) -> Result<CampfireStatusReport> {
    let url = campfire_url
        .map(|u| u.trim_end_matches('/').to_string())
        .unwrap_or_else(default_campfire_url);
    let donate = collect_donate_status(paths).await?;
    let active_encode_pid = read_live_pid(&paths.root().join("campfire").join("encode.pid"));
    let active_hw_pid = read_live_pid(&paths.root().join("campfire").join("hw.pid"));

    let client = Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap_or_else(|_| Client::new());

    let resolved = match resolve_campfire_key(key_file, &url, paths, &client).await {
        Ok(k) => k,
        Err(_) => {
            return Ok(CampfireStatusReport {
                campfire_url: url,
                authenticated: false,
                key_source: None,
                handle: None,
                role: None,
                uploaded_pieces: None,
                registered_hw_runners: 0,
                active_encode_pid,
                active_hw_pid,
                donate,
                api_error: None,
            });
        }
    };

    let mut handle = resolved.handle.clone();
    let mut role = None;
    let mut uploaded_pieces = None;
    let mut registered_hw_runners = 0usize;
    let mut api_error = None;

    // 1. Fetch contributor profile from GET /api/me
    match client
        .get(format!("{url}/api/me"))
        .header("X-Protocol-Version", PROTOCOL_VERSION)
        .bearer_auth(&resolved.key)
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => {
            if let Ok(val) = resp.json::<Value>().await {
                if let Some(login) = val
                    .get("login")
                    .or_else(|| val.get("handle"))
                    .and_then(Value::as_str)
                {
                    handle = Some(login.to_string());
                }
                if let Some(r) = val.get("role").and_then(Value::as_str) {
                    role = Some(r.to_string());
                }
                if let Some(pieces) = val
                    .get("uploaded_pieces")
                    .or_else(|| val.get("pieces"))
                    .and_then(Value::as_u64)
                {
                    uploaded_pieces = Some(pieces);
                }
            }
        }
        Ok(resp) => {
            api_error = Some(format!(
                "GET /api/me returned HTTP {}",
                resp.status().as_u16()
            ));
        }
        Err(err) => {
            api_error = Some(format!("Campfire API unreachable: {err}"));
        }
    }

    // 2. Without uploaded_pieces in /api/me, check /api/community.
    if uploaded_pieces.is_none()
        && let Some(ref login) = handle
        && let Ok(resp) = client
            .get(format!("{url}/api/community"))
            .header("X-Protocol-Version", PROTOCOL_VERSION)
            .bearer_auth(&resolved.key)
            .send()
            .await
        && resp.status().is_success()
        && let Ok(val) = resp.json::<Value>().await
        && let Some(arr) = val
            .get("contributors")
            .or_else(|| val.get("leaders"))
            .and_then(Value::as_array)
    {
        for item in arr {
            if item
                .get("login")
                .or_else(|| item.get("handle"))
                .and_then(Value::as_str)
                .is_some_and(|l| l.eq_ignore_ascii_case(login))
                && let Some(n) = item
                    .get("pieces")
                    .or_else(|| item.get("uploaded_pieces"))
                    .or_else(|| item.get("count"))
                    .and_then(Value::as_u64)
            {
                uploaded_pieces = Some(n);
                break;
            }
        }
    }

    // 3. Query registered HW runners via GET /api/v1/hw/me/runners (best-effort).
    if let Ok(resp) = client
        .get(format!("{url}/api/v1/hw/me/runners"))
        .header("X-Protocol-Version", PROTOCOL_VERSION)
        .bearer_auth(&resolved.key)
        .send()
        .await
        && resp.status().is_success()
        && let Ok(val) = resp.json::<Value>().await
    {
        if let Some(arr) = val.as_array() {
            registered_hw_runners = arr.len();
        } else if let Some(arr) = val
            .get("runners")
            .or_else(|| val.get("devices"))
            .and_then(Value::as_array)
        {
            registered_hw_runners = arr.len();
        }
    }

    Ok(CampfireStatusReport {
        campfire_url: url,
        authenticated: true,
        key_source: Some(resolved.source),
        handle,
        role,
        uploaded_pieces,
        registered_hw_runners,
        active_encode_pid,
        active_hw_pid,
        donate,
        api_error,
    })
}

pub(crate) fn format_campfire_status(report: &CampfireStatusReport) -> String {
    let mut lines = Vec::new();
    lines.push(format!("Campfire: {}", report.campfire_url));
    if report.authenticated {
        let who = report.handle.as_deref().unwrap_or("(linked contributor)");
        let role = report
            .role
            .as_deref()
            .map(|r| format!(" ({r})"))
            .unwrap_or_default();
        lines.push(format!("Contributor: {who}{role}"));
        if let Some(pieces) = report.uploaded_pieces {
            lines.push(format!("Uploaded pieces: {pieces}"));
        }
        lines.push(format!(
            "Registered HW runners: {}",
            report.registered_hw_runners
        ));
    } else {
        lines.push(
            "Contributor: not authenticated (run `kindling auth login` or set `CAMPFIRE_KEY`)"
                .to_string(),
        );
    }
    if let Some(ref err) = report.api_error {
        lines.push(format!("API status: {err}"));
    }
    lines.push(format!(
        "Foreground encode: {}",
        report
            .active_encode_pid
            .map(|p| format!("running (pid {p})"))
            .unwrap_or_else(|| "stopped".to_string())
    ));
    lines.push(format!(
        "HW runner: {}",
        report
            .active_hw_pid
            .map(|p| format!("running (pid {p})"))
            .unwrap_or_else(|| "stopped".to_string())
    ));
    lines.push(format_donate_status(&report.donate));
    lines.join("\n")
}
