use crate::PROTOCOL_VERSION;
use crate::campfire_loader::CampfireLoader;
use crate::components::{COMPONENT_EXLR8ENC, COMPONENT_MODEL_LOADER, ensure as ensure_component};
use crate::control::{client_reload, is_socket_reachable};
use crate::donate::campfire_url as default_campfire_url;
use crate::local_state::{
    LocalDonate, is_linked, load_local_config, load_or_default_local_config, save_local_config,
};
use crate::machine::{apply_gpu_env_passthrough, detect_backend_native, is_supported_backend};
use crate::paths::{Paths, read_trimmed_secret, write_atomic};
use crate::pause::{ErrorPolicy, PauseConfig, PauseGate, format_hours_window, parse_hours_window};
use crate::proto::{DonateHours, PersistedDesired};
use crate::supervisor::terminate_child_with_grace;
use anyhow::{Context, Result, bail};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use tokio::process::Command;

pub const CREDENTIALS_ENV: &str = "KINDLING_CREDENTIALS_FILE";
pub const EXLR8ENC_BIN_ENV: &str = "KINDLING_EXLR8ENC_BIN";

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UserCredentials {
    #[serde(
        default,
        alias = "cli_token",
        alias = "user_token",
        alias = "access_token",
        skip_serializing_if = "Option::is_none"
    )]
    pub token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub campfire_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub campfire_handle: Option<String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResolvedCampfireKey {
    pub key: String,
    pub source: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub handle: Option<String>,
}

#[derive(Debug, Deserialize)]
struct CliKeyExchangeResponse {
    key: String,
    #[serde(default)]
    handle: Option<String>,
}

pub fn default_credentials_paths() -> Vec<PathBuf> {
    if let Ok(explicit) = std::env::var(CREDENTIALS_ENV)
        && !explicit.trim().is_empty()
    {
        return vec![PathBuf::from(explicit.trim())];
    }

    let mut out = Vec::new();
    if let Ok(primary) = crate::auth_cli::credentials_path() {
        out.push(primary);
    }
    if let Some(home) = std::env::var_os("HOME")
        && !home.is_empty()
    {
        let home_path = PathBuf::from(&home);
        let dot_config = home_path
            .join(".config")
            .join("kindling")
            .join("credentials.json");
        if !out.contains(&dot_config) {
            out.push(dot_config);
        }
        #[cfg(target_os = "macos")]
        {
            let mac_app_support = home_path
                .join("Library")
                .join("Application Support")
                .join("Kindling")
                .join("credentials.json");
            if !out.contains(&mac_app_support) {
                out.push(mac_app_support);
            }
        }
    }
    out
}

pub fn load_credentials_file(path: &Path) -> Result<Option<UserCredentials>> {
    let raw = match fs::read_to_string(path) {
        Ok(s) => s,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            return Err(err).with_context(|| format!("failed to read {}", path.display()));
        }
    };
    let parsed: UserCredentials = serde_json::from_str(&raw)
        .with_context(|| format!("failed to parse {}", path.display()))?;
    Ok(Some(parsed))
}

pub fn save_credentials_file(path: &Path, creds: &UserCredentials) -> Result<()> {
    let body = serde_json::to_vec_pretty(creds).context("failed to serialize credentials.json")?;
    write_atomic(path, &body, true)
}

/// Resolves a Campfire contributor API key in order:
/// 1. Explicit `--key-file <path>`
/// 2. `EXLR8ENC_KEY` or `CAMPFIRE_KEY` environment variables
/// 3. `~/.config/kindling/credentials.json` (`campfire_key`, or exchanges `kdu_*` via `POST {campfire_url}/api/cli/key`)
/// 4. `<state>/donate/key` (if present from prior donate setup)
pub async fn resolve_campfire_key(
    key_file: Option<&Path>,
    campfire_url: &str,
    paths: &Paths,
    client: &Client,
) -> Result<ResolvedCampfireKey> {
    if let Some(path) = key_file {
        let key = read_trimmed_secret(path).ok_or_else(|| {
            anyhow::anyhow!("Campfire key file {} is missing or empty", path.display())
        })?;
        return Ok(ResolvedCampfireKey {
            key,
            source: format!("file:{}", path.display()),
            handle: None,
        });
    }

    for env_var in ["EXLR8ENC_KEY", "CAMPFIRE_KEY"] {
        if let Ok(val) = std::env::var(env_var) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Ok(ResolvedCampfireKey {
                    key: trimmed.to_string(),
                    source: format!("env:{env_var}"),
                    handle: None,
                });
            }
        }
    }

    for cred_path in default_credentials_paths() {
        let Some(mut creds) = load_credentials_file(&cred_path)? else {
            continue;
        };
        if let Some(key) = creds
            .campfire_key
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Ok(ResolvedCampfireKey {
                key: key.to_string(),
                source: format!("credentials:{}", cred_path.display()),
                handle: creds.campfire_handle.clone(),
            });
        }
        if let Some(cli_token) = creds
            .token
            .as_deref()
            .map(str::trim)
            .filter(|s| s.starts_with("kdu_"))
        {
            let exchanged = exchange_cli_token_for_campfire_key(client, campfire_url, cli_token)
                .await
                .with_context(|| {
                    format!(
                        "failed to exchange Kindling CLI token from {} with {campfire_url}/api/cli/key",
                        cred_path.display()
                    )
                })?;
            creds.campfire_key = Some(exchanged.key.clone());
            if exchanged.handle.is_some() {
                creds.campfire_handle = exchanged.handle.clone();
            }
            let _ = save_credentials_file(&cred_path, &creds);
            return Ok(ResolvedCampfireKey {
                key: exchanged.key,
                source: format!("credentials-exchange:{}", cred_path.display()),
                handle: exchanged.handle,
            });
        }
    }

    let donate_key_path = paths.donate_dir().join("key");
    if let Some(key) = read_trimmed_secret(&donate_key_path) {
        return Ok(ResolvedCampfireKey {
            key,
            source: format!("donate-key:{}", donate_key_path.display()),
            handle: None,
        });
    }

    bail!(
        "Campfire authentication required. Sign in with `kindling login`, pass `--key-file <path>`, or set `CAMPFIRE_KEY` / `EXLR8ENC_KEY`."
    )
}

pub async fn exchange_cli_token_for_campfire_key(
    client: &Client,
    campfire_url: &str,
    cli_token: &str,
) -> Result<ResolvedCampfireKey> {
    let url = format!("{}/api/cli/key", campfire_url.trim_end_matches('/'));
    let resp = client
        .post(&url)
        .header("X-Protocol-Version", PROTOCOL_VERSION)
        .bearer_auth(cli_token)
        .json(&json!({ "label": "kindling-cli" }))
        .send()
        .await
        .with_context(|| format!("POST {url} failed"))?;

    let status = resp.status();
    if status.as_u16() == 401 {
        bail!("Kindling CLI token was rejected (HTTP 401). Run `kindling login` to sign in again.");
    }
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        bail!(
            "Campfire key exchange failed (HTTP {}): {}",
            status.as_u16(),
            body.trim()
        );
    }

    let parsed: CliKeyExchangeResponse = resp
        .json()
        .await
        .context("Campfire /api/cli/key returned invalid JSON")?;
    let key = parsed.key.trim().to_string();
    if key.is_empty() {
        bail!("Campfire /api/cli/key returned an empty key");
    }
    Ok(ResolvedCampfireKey {
        key,
        source: "cli-exchange".to_string(),
        handle: parsed.handle,
    })
}

pub async fn release_encode_claims(client: &Client, campfire_url: &str, key: &str) -> Result<()> {
    let url = format!("{}/api/claims", campfire_url.trim_end_matches('/'));
    let resp = tokio::time::timeout(
        Duration::from_secs(10),
        client
            .delete(&url)
            .header("X-Protocol-Version", PROTOCOL_VERSION)
            .bearer_auth(key)
            .send(),
    )
    .await
    .context("DELETE /api/claims timed out")?
    .with_context(|| format!("DELETE {url} failed"))?;
    if !resp.status().is_success() && resp.status().as_u16() != 404 {
        let code = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        bail!("DELETE /api/claims failed (HTTP {code}): {}", body.trim());
    }
    Ok(())
}

#[derive(Debug, Clone, clap::Args)]
pub struct EncodeArgs {
    /// Continue watching for jobs after the current slots finish.
    #[arg(long)]
    pub watch: bool,
    /// Target one Campfire job ID.
    #[arg(long)]
    pub job: Option<String>,
    /// Disk budget for cached weights in GiB.
    #[arg(long, default_value_t = 20, value_parser = clap::value_parser!(u64).range(1..))]
    pub cache_gb: u64,
    /// Directory for shared layer Hessians (defaults to <state>/campfire/shared-hess).
    #[arg(long)]
    pub shared_hess_cache: Option<PathBuf>,
    /// Cooperative pause rule (repeatable: file:<path>, proc:<name>, gpu:<pct>, hours:<HH:MM-HH:MM>, http:<url>, games).
    #[arg(long)]
    pub pause_on: Vec<String>,
    /// Continuous idle dwell seconds before resuming after busy.
    #[arg(long = "pause-idle", default_value_t = 60)]
    pub pause_idle_secs: u64,
    /// Limit encoder VRAM budget in MiB.
    #[arg(long)]
    pub vram_mb: Option<u64>,
    /// Override Campfire base URL.
    #[arg(long)]
    pub url: Option<String>,
    /// Path to a Campfire API key file.
    #[arg(long)]
    pub key_file: Option<PathBuf>,
    /// Override GPU backend (auto, cuda, rocm, intel, metal).
    #[arg(long)]
    pub backend: Option<String>,
    /// Pin the encoder instead of checking the signed stable channel.
    #[arg(long)]
    pub encoder_version: Option<String>,
    /// Explicit path to an exlr8enc binary.
    #[arg(long = "exlr8enc", conflicts_with = "encoder_version")]
    pub exlr8enc_bin: Option<PathBuf>,
    /// Override the state directory path.
    #[arg(long)]
    pub state_dir: Option<PathBuf>,
}

pub async fn resolve_or_ensure_exlr8enc(
    paths: &Paths,
    portal_url: &str,
    backend: &str,
    explicit_bin: Option<&Path>,
    explicit_version: Option<&str>,
) -> Result<PathBuf> {
    if let Some(p) = explicit_bin {
        if !p.is_file() {
            bail!("exlr8enc binary not found at {}", p.display());
        }
        return Ok(p.to_path_buf());
    }
    if explicit_version.is_none()
        && let Ok(env_bin) = std::env::var(EXLR8ENC_BIN_ENV)
        && !env_bin.trim().is_empty()
    {
        let p = PathBuf::from(env_bin.trim());
        if !p.is_file() {
            bail!(
                "{EXLR8ENC_BIN_ENV} points to missing binary {}",
                p.display()
            );
        }
        return Ok(p);
    }

    ensure_component(
        portal_url,
        paths,
        COMPONENT_EXLR8ENC,
        explicit_version.unwrap_or("stable"),
        backend,
    )
    .await
    .context("failed to ensure exlr8enc component")
}

fn touch_busy_file(path: &Path) {
    if let Some(parent) = path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    let _ = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(path);
}

fn clear_busy_file(path: &Path) {
    let _ = fs::remove_file(path);
}

pub async fn run_campfire_encode(paths: &Paths, portal_url: &str, args: EncodeArgs) -> Result<()> {
    let url = args
        .url
        .as_deref()
        .map(|u| u.trim_end_matches('/').to_string())
        .unwrap_or_else(default_campfire_url);

    let client = Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .context("failed to initialize HTTP client")?;

    let resolved_key = resolve_campfire_key(args.key_file.as_deref(), &url, paths, &client).await?;

    let backend = match args.backend.as_deref() {
        Some("auto") | None => detect_backend_native().to_string(),
        Some(other) => other.trim().to_ascii_lowercase(),
    };
    if !is_supported_backend(&backend) {
        bail!(
            "unsupported GPU backend `{backend}` for Campfire encoding (expected cuda, rocm, intel, or metal)"
        );
    }

    let rules = PauseGate::parse_specs(&args.pause_on)?;
    let mut gate = PauseGate::new(
        rules,
        PauseConfig {
            backend: backend.clone(),
            idle_dwell: Duration::from_secs(args.pause_idle_secs),
            busy_sustain: Duration::from_secs(5),
            on_error: ErrorPolicy::Pause,
            start_paused: false,
            probe_timeout: Duration::from_secs(3),
        },
    );

    let bin_path = resolve_or_ensure_exlr8enc(
        paths,
        portal_url,
        &backend,
        args.exlr8enc_bin.as_deref(),
        args.encoder_version.as_deref(),
    )
    .await?;

    let campfire_dir = paths.root().join("campfire");
    let busy_file = campfire_dir.join("encode.busy");
    let pid_file = campfire_dir.join("encode.pid");
    fs::create_dir_all(&campfire_dir)?;
    let lock = fs::File::create(campfire_dir.join("encode.lock"))?;
    lock.try_lock()
        .context("cannot lock Campfire state; another encoder may be running")?;

    #[cfg(unix)]
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .context("failed to install SIGTERM handler")?;
    let shutdown = async {
        #[cfg(unix)]
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {},
            _ = sigterm.recv() => {},
        }
        #[cfg(not(unix))]
        let _ = tokio::signal::ctrl_c().await;
    };
    tokio::pin!(shutdown);
    let job = args.job.as_deref().map(str::trim).filter(|s| !s.is_empty());
    let mut loader = match std::env::var("HF_ENDPOINT") {
        Ok(endpoint) if !endpoint.trim().is_empty() => {
            CampfireLoader::external(endpoint.trim(), args.cache_gb)
        }
        _ => {
            let bin = ensure_component(
                portal_url,
                paths,
                COMPONENT_MODEL_LOADER,
                "stable",
                &backend,
            )
            .await
            .context("failed to ensure Campfire model-loader")?;
            tokio::select! {
                _ = &mut shutdown => return Ok(()),
                result = CampfireLoader::start(
                    &client, &url, job, &bin, &campfire_dir, args.cache_gb, Some(paths),
                ) => result?,
            }
        }
    };
    let hess_dir = args
        .shared_hess_cache
        .unwrap_or_else(|| campfire_dir.join("shared-hess"));
    let mut cmd = Command::new(&bin_path);
    cmd.arg("site").arg("--url").arg(&url);
    if args.watch {
        cmd.arg("--watch");
    }
    if let Some(job) = job {
        cmd.arg("--job").arg(job);
    }
    loader.configure(
        &mut cmd,
        &campfire_dir,
        &hess_dir,
        &busy_file,
        args.pause_idle_secs,
    )?;

    let initial_eval = gate.evaluate().await;
    if initial_eval.holding_pause {
        touch_busy_file(&busy_file);
        eprintln!(
            "kindling campfire encode: starting paused ({})",
            initial_eval.reason
        );
    } else {
        clear_busy_file(&busy_file);
    }

    #[cfg(unix)]
    cmd.process_group(0);
    cmd.kill_on_drop(true)
        .env("EXLR8ENC_KEY", &resolved_key.key)
        .stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit());
    if let Some(vram_mb) = args.vram_mb {
        cmd.env("EXLR8ENC_VRAM_MB", vram_mb.to_string());
    }
    apply_gpu_env_passthrough(&mut cmd);

    let mut child = cmd
        .spawn()
        .with_context(|| format!("failed to spawn {}", bin_path.display()))?;
    if let Some(pid) = child.id() {
        let _ = write_atomic(&pid_file, format!("{pid}\n").as_bytes(), false);
    }

    let mut poll = tokio::time::interval(Duration::from_secs(2));
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let mut interrupted = false;
    let mut failure = None;
    let mut last_paused = initial_eval.holding_pause;

    loop {
        tokio::select! {
            status = child.wait() => {
                let st = status.context("failed waiting for exlr8enc")?;
                if !st.success() {
                    failure = Some(format!("exlr8enc exited with {st}"));
                }
                break;
            }
            status = loader.wait() => {
                failure = Some(format!("Campfire model-loader stopped: {}", status?));
                interrupted = true;
                break;
            }
            _ = poll.tick() => {
                if !gate.rules().is_empty() {
                    let ev = gate.evaluate().await;
                    if ev.holding_pause && !last_paused {
                        touch_busy_file(&busy_file);
                        eprintln!("kindling campfire encode: paused ({})", ev.reason);
                        last_paused = true;
                    } else if !ev.holding_pause && last_paused {
                        clear_busy_file(&busy_file);
                        eprintln!("kindling campfire encode: resumed");
                        last_paused = false;
                    }
                }
            }
            _ = &mut shutdown => {
                interrupted = true;
                break;
            }
        }
    }

    if interrupted {
        eprintln!("kindling campfire encode: stopping and releasing Campfire claims...");
        touch_busy_file(&busy_file);
        terminate_child_with_grace(&mut child, Duration::from_secs(10)).await;
        if let Err(err) = release_encode_claims(&client, &url, &resolved_key.key).await {
            eprintln!("kindling campfire encode: warning: {err}");
        }
    }

    loader.stop().await;
    clear_busy_file(&busy_file);
    let _ = fs::remove_file(&pid_file);

    if let Some(message) = failure {
        bail!("{message}");
    }
    Ok(())
}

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

pub fn format_donate_status(view: &DonateStatusView) -> String {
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
    let mut cfg = load_or_default_local_config(paths)?;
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
                "Saved local donation config, but no Campfire key is configured yet. Run `kindling login` or pass `--key-file <path>` so the daemon can authenticate with Campfire."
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
    let mut cfg = load_or_default_local_config(paths)?;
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
    let alive = nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid as i32), None).is_ok();
    if alive { Some(pid) } else { None }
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

    // 2. If uploaded_pieces wasn't included in /api/me and we have a handle, check /api/community.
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

pub fn format_campfire_status(report: &CampfireStatusReport) -> String {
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
            "Contributor: not authenticated (run `kindling login` or set `CAMPFIRE_KEY`)"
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
