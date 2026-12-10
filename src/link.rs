use crate::paths::{Paths, write_atomic};
use crate::proto::{
    DeviceCodeRequest, DeviceCodeResponse, DeviceTokenRequest, DeviceTokenResponse, ErrorBody,
    LinkPrompt, MachineInventory,
};
use crate::{DAEMON_VERSION, PROTOCOL_VERSION};
use anyhow::Result;
use reqwest::Client;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{RwLock, watch};

pub type ActiveLink = Arc<RwLock<Option<LinkPrompt>>>;

pub async fn run_device_link_flow(
    client: &Client,
    portal_url: &str,
    paths: &Paths,
    machine: &MachineInventory,
    active_link: &ActiveLink,
    mut shutdown: watch::Receiver<bool>,
) -> Result<Option<String>> {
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
