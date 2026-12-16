use crate::install_origin::detect_install_origin;
use crate::local_state::{LocalInstance, load_local_config, save_local_config};
use crate::paths::{Paths, system_user_name, write_atomic};
use crate::proto::{
    DeviceCodeRequest, DeviceCodeResponse, DeviceTokenRequest, DeviceTokenResponse, ErrorBody,
    InstanceKnobs, LinkPrompt, MachineInventory,
};
use crate::{DAEMON_VERSION, PROTOCOL_VERSION, resolve_installed_tesserax_version};
use anyhow::{Context, Result, bail};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::fs;
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{RwLock, watch};

pub type ActiveLink = Arc<RwLock<Option<LinkPrompt>>>;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AdoptLocalInstance {
    pub instance_id: String,
    pub model_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catalog_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recipe_source: Option<String>,
    pub recipe_toml: String,
    pub workload: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    pub budget_bytes: u64,
    pub disk_bytes: u64,
    pub gated: bool,
    pub knobs: InstanceKnobs,
}

impl From<&LocalInstance> for AdoptLocalInstance {
    fn from(inst: &LocalInstance) -> Self {
        Self {
            instance_id: inst.id.clone(),
            model_name: inst.model_name.clone(),
            catalog_id: inst.recipe_source.clone(),
            recipe_source: inst.recipe_source.clone(),
            recipe_toml: inst.recipe_toml.clone(),
            workload: inst.workload.clone(),
            profile: inst.profile.clone(),
            budget_bytes: inst.budget_bytes,
            disk_bytes: inst.disk_bytes,
            gated: inst.gated,
            knobs: inst.knobs.clone(),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct DirectMachineLinkRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub daemon_version: String,
    pub tesserax_version: String,
    pub install_mode: String,
    pub install_origin: String,
    pub inventory: MachineInventory,
    pub machine: MachineInventory,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub adopt_local: Option<Vec<AdoptLocalInstance>>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct DirectMachineLinkResponse {
    #[serde(alias = "id")]
    pub machine_id: String,
    #[serde(alias = "token")]
    pub machine_token: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub adopted_count: Option<usize>,
    #[serde(default)]
    pub adopted: Option<serde_json::Value>,
}

/// Warns when `link` runs as root against a state dir owned by the service user. The files it
/// writes are handed to that user, but linking as the service user avoids root-owned leftovers.
pub fn warn_if_root_link(paths: &Paths) {
    #[cfg(unix)]
    {
        use crate::paths::root_in_foreign_dir;
        use std::os::unix::fs::MetadataExt;
        let Ok(meta) = fs::metadata(paths.root()) else {
            return;
        };
        if root_in_foreign_dir(nix::unistd::geteuid().as_raw(), meta.uid()) {
            let user = system_user_name();
            eprintln!(
                "kindling: linking as root. Files in {} are handed to {user} so the daemon can read them; prefer: sudo -u {user} kindling auth link",
                paths.root().display()
            );
        }
    }
    #[cfg(not(unix))]
    let _ = paths;
}

/// Links this machine directly using an authenticated `kdu_*` user CLI token via
/// `POST {portal_url}/api/v1/machines/link`.
pub async fn link_machine_with_user_token(
    client: &Client,
    portal_url: &str,
    paths: &Paths,
    user_token: &str,
    machine: &MachineInventory,
    name: Option<String>,
    adopt_local: Option<Vec<AdoptLocalInstance>>,
) -> Result<DirectMachineLinkResponse> {
    warn_if_root_link(paths);
    let url = format!("{}/api/v1/machines/link", portal_url.trim_end_matches('/'));
    let req_body = DirectMachineLinkRequest {
        name: name.and_then(|s| {
            let t = s.trim().to_string();
            if t.is_empty() { None } else { Some(t) }
        }),
        daemon_version: DAEMON_VERSION.to_string(),
        tesserax_version: resolve_installed_tesserax_version(paths, None),
        install_mode: paths.install_mode().as_str().to_string(),
        install_origin: detect_install_origin(paths).as_str().to_string(),
        inventory: machine.clone(),
        machine: machine.clone(),
        adopt_local: adopt_local.filter(|v| !v.is_empty()),
    };

    let resp = client
        .post(&url)
        .header("X-Protocol-Version", PROTOCOL_VERSION)
        .header("X-Kindling", "1")
        .bearer_auth(user_token)
        .json(&req_body)
        .send()
        .await
        .with_context(|| format!("failed to contact Portal at {url}"))?;

    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        if status.as_u16() == 401 {
            bail!(
                "Portal rejected CLI credentials (HTTP 401). Run `kindling auth login` and retry."
            );
        }
        let detail = serde_json::from_str::<serde_json::Value>(&body)
            .ok()
            .and_then(|v| {
                v.get("message")
                    .or_else(|| v.get("error"))
                    .and_then(|s| s.as_str())
                    .map(str::to_string)
            })
            .unwrap_or_else(|| body.trim().to_string());
        if detail.is_empty() {
            bail!("Portal machine link failed (HTTP {})", status.as_u16());
        }
        bail!(
            "Portal machine link failed (HTTP {}): {detail}",
            status.as_u16()
        );
    }

    let linked: DirectMachineLinkResponse = resp
        .json()
        .await
        .context("failed to decode Portal /api/v1/machines/link response")?;
    if linked.machine_token.trim().is_empty() {
        bail!("Portal returned an empty machine token");
    }

    write_atomic(
        &paths.token_file(),
        format!("{}\n", linked.machine_token.trim()).as_bytes(),
        true,
    )?;
    if !linked.machine_id.trim().is_empty() {
        write_atomic(
            &paths.machine_id_file(),
            format!("{}\n", linked.machine_id.trim()).as_bytes(),
            false,
        )?;
    }

    Ok(linked)
}

/// Archives `<state>/local.toml` to `<state>/local.toml.adopted` after Portal adopts
/// running local instances.
pub fn archive_local_config_adopted(paths: &Paths) -> Result<bool> {
    let src = paths.local_state_file();
    if !src.exists() {
        return Ok(false);
    }
    let dst = paths.local_state_adopted_file();
    fs::rename(&src, &dst)
        .with_context(|| format!("failed to archive {} to {}", src.display(), dst.display()))?;
    Ok(true)
}

/// Clears active instances from `<state>/local.toml` when `--replace` is chosen on link.
pub fn clear_local_config_instances(paths: &Paths) -> Result<usize> {
    let Some(mut cfg) = load_local_config(paths)? else {
        return Ok(0);
    };
    let cleared = cfg.clear_instances();
    save_local_config(paths, &cfg)?;
    Ok(cleared)
}

/// Removes machine-level Portal credentials and Portal desired state so the host returns
/// to standalone mode without deleting cached weights or runtime components.
pub fn unlink_machine(paths: &Paths) -> Result<bool> {
    let mut removed_any = false;
    for path in [
        paths.token_file(),
        paths.machine_id_file(),
        paths.desired_file(),
        paths.halted_file(),
    ] {
        match fs::remove_file(&path) {
            Ok(()) => removed_any = true,
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) if err.kind() == io::ErrorKind::PermissionDenied => {
                bail!(
                    "permission denied removing {}. For a system install, run: sudo -u {} kindling auth unlink",
                    path.display(),
                    system_user_name()
                );
            }
            Err(err) => {
                return Err(err).with_context(|| format!("failed to remove {}", path.display()));
            }
        }
    }
    Ok(removed_any)
}

pub async fn run_device_link_flow(
    client: &Client,
    portal_url: &str,
    paths: &Paths,
    machine: &MachineInventory,
    active_link: &ActiveLink,
    mut shutdown: watch::Receiver<bool>,
) -> Result<Option<String>> {
    warn_if_root_link(paths);
    let code_url = format!("{portal_url}/api/v1/device/code");
    let token_url = format!("{portal_url}/api/v1/device/token");
    let mut retry_delay = Duration::from_secs(2);

    loop {
        if *shutdown.borrow() {
            return Ok(None);
        }

        let req_body = DeviceCodeRequest {
            hostname: machine.hostname.clone(),
            os: machine.os.clone(),
            arch: machine.arch.clone(),
            daemon_version: DAEMON_VERSION.to_string(),
        };

        let code_resp = match client
            .post(&code_url)
            .header("X-Protocol-Version", PROTOCOL_VERSION)
            .json(&req_body)
            .send()
            .await
        {
            Ok(resp) if resp.status().is_success() => match resp.json::<DeviceCodeResponse>().await
            {
                Ok(parsed) => {
                    retry_delay = Duration::from_secs(2);
                    parsed
                }
                Err(err) => {
                    eprintln!("kindling: failed to decode device code response: {err}");
                    if sleep_or_shutdown(retry_delay, &mut shutdown).await {
                        return Ok(None);
                    }
                    retry_delay = (retry_delay * 2).min(Duration::from_secs(60));
                    continue;
                }
            },
            Ok(resp) => {
                eprintln!(
                    "kindling: device code request returned HTTP {}",
                    resp.status().as_u16()
                );
                if sleep_or_shutdown(retry_delay, &mut shutdown).await {
                    return Ok(None);
                }
                retry_delay = (retry_delay * 2).min(Duration::from_secs(60));
                continue;
            }
            Err(err) => {
                eprintln!("kindling: failed to reach portal for device code: {err}");
                if sleep_or_shutdown(retry_delay, &mut shutdown).await {
                    return Ok(None);
                }
                retry_delay = (retry_delay * 2).min(Duration::from_secs(60));
                continue;
            }
        };

        {
            let mut guard = active_link.write().await;
            *guard = Some(LinkPrompt {
                user_code: code_resp.user_code.clone(),
                verification_uri_complete: code_resp.verification_uri_complete.clone(),
            });
        }
        eprintln!(
            "kindling: link this machine at {} (code: {})",
            code_resp.verification_uri_complete, code_resp.user_code
        );

        let deadline = Instant::now() + Duration::from_secs(code_resp.expires_in.max(1));
        let mut interval_s = code_resp.interval.max(1);

        while Instant::now() < deadline {
            if sleep_or_shutdown(Duration::from_secs(interval_s), &mut shutdown).await {
                return Ok(None);
            }

            let poll_res = client
                .post(&token_url)
                .header("X-Protocol-Version", PROTOCOL_VERSION)
                .json(&DeviceTokenRequest {
                    device_code: code_resp.device_code.clone(),
                })
                .send()
                .await;

            match poll_res {
                Ok(resp) if resp.status().is_success() => {
                    let token_resp: DeviceTokenResponse = match resp.json().await {
                        Ok(t) => t,
                        Err(err) => {
                            eprintln!("kindling: failed to decode device token response: {err}");
                            continue;
                        }
                    };
                    write_atomic(
                        &paths.token_file(),
                        format!("{}\n", token_resp.machine_token).as_bytes(),
                        true,
                    )?;
                    if !token_resp.machine_id.trim().is_empty() {
                        let _ = write_atomic(
                            &paths.machine_id_file(),
                            format!("{}\n", token_resp.machine_id.trim()).as_bytes(),
                            false,
                        );
                    }
                    {
                        let mut guard = active_link.write().await;
                        *guard = None;
                    }
                    eprintln!("kindling: machine linked (id={})", token_resp.machine_id);
                    return Ok(Some(token_resp.machine_token));
                }
                Ok(resp) if resp.status().as_u16() == 400 => {
                    let err_code = resp
                        .json::<ErrorBody>()
                        .await
                        .map(|e| e.error)
                        .unwrap_or_default();
                    match err_code.as_str() {
                        "authorization_pending" => continue,
                        "slow_down" => {
                            interval_s = (interval_s + 5).min(60);
                        }
                        "expired_token" | "access_denied" => {
                            break;
                        }
                        _ => continue,
                    }
                }
                Ok(resp) => {
                    eprintln!(
                        "kindling: device token poll returned HTTP {}",
                        resp.status().as_u16()
                    );
                }
                Err(err) => {
                    eprintln!("kindling: device token poll error: {err}");
                }
            }
        }
    }
}

async fn sleep_or_shutdown(dur: Duration, shutdown: &mut watch::Receiver<bool>) -> bool {
    tokio::select! {
        _ = tokio::time::sleep(dur) => false,
        _ = shutdown.changed() => *shutdown.borrow(),
    }
}
