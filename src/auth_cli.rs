use crate::donate::campfire_url;
use crate::machine::get_hostname;
use crate::paths::{Paths, read_trimmed_secret, write_atomic};
use crate::proto::InstanceKnobs;
use crate::{DEFAULT_PORTAL_URL, PROTOCOL_VERSION, portal_url};
use anyhow::{Context, Result, bail};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use bytes::Bytes;
use http::{Method, Request, Response, StatusCode};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::server::conn::http1 as server_http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use rand::RngCore;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;
use tokio::sync::oneshot;

pub const DEFAULT_AUTH_URL: &str = "https://auth.kindlingai.dev";
pub const CLI_TOKEN_ENV: &str = "KINDLING_CLI_TOKEN";
pub const PKCE_TIMEOUT: Duration = Duration::from_secs(300);

/// Interactive user CLI credentials stored at `$XDG_CONFIG_HOME/kindling/credentials.json`
/// (fallback `~/.config/kindling/credentials.json`, mode `0600`).
/// Strictly separate from the daemon machine credential at `<state>/token`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CliCredentials {
    pub token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub email: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub portal_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub campfire_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub campfire_handle: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WhoamiReport {
    pub logged_in: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub email: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub account_id: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub plan: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub portal_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub campfire_handle: Option<String>,
    pub campfire_configured: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token_valid: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub portal_error: Option<String>,
    pub machine_linked: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub machine_id: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CliUserInfo {
    #[serde(default)]
    pub email: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CliAccountInfo {
    #[serde(default)]
    pub id: Option<Value>,
    #[serde(default)]
    pub plan: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PortalMeResponse {
    #[serde(default)]
    pub user: Option<CliUserInfo>,
    #[serde(default)]
    pub account: Option<CliAccountInfo>,
    #[serde(default)]
    pub email: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
}

impl PortalMeResponse {
    pub fn resolved_email(&self) -> Option<String> {
        self.user
            .as_ref()
            .and_then(|u| u.email.clone())
            .or_else(|| self.email.clone())
    }

    pub fn resolved_name(&self) -> Option<String> {
        self.user
            .as_ref()
            .and_then(|u| u.name.clone())
            .or_else(|| self.name.clone())
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct CliTokenExchangeResponse {
    pub token: String,
    #[serde(default)]
    pub user: Option<CliUserInfo>,
    #[serde(default)]
    pub email: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
}

impl CliTokenExchangeResponse {
    pub fn resolved_email(&self) -> Option<String> {
        self.user
            .as_ref()
            .and_then(|u| u.email.clone())
            .or_else(|| self.email.clone())
    }

    pub fn resolved_name(&self) -> Option<String> {
        self.user
            .as_ref()
            .and_then(|u| u.name.clone())
            .or_else(|| self.name.clone())
    }
}

fn default_device_expires_in() -> u64 {
    900
}

fn default_device_interval() -> u64 {
    5
}

#[derive(Debug, Clone, Deserialize)]
pub struct CliDeviceCodeResponse {
    pub device_code: String,
    pub user_code: String,
    #[serde(default)]
    pub verification_uri: String,
    #[serde(default)]
    pub verification_uri_complete: String,
    #[serde(default = "default_device_expires_in")]
    pub expires_in: u64,
    #[serde(default = "default_device_interval")]
    pub interval: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CampfireKeyResponse {
    pub key: String,
    #[serde(default)]
    pub prefix: Option<String>,
    #[serde(default)]
    pub handle: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct PortalErrorBody {
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    message: Option<String>,
}

/// Resolves the user CLI credentials path:
/// `$XDG_CONFIG_HOME/kindling/credentials.json`, falling back to
/// `$HOME/.config/kindling/credentials.json` (Windows also accepts `USERPROFILE`).
pub fn credentials_path() -> Result<PathBuf> {
    if let Some(xdg) = std::env::var_os("XDG_CONFIG_HOME")
        && !xdg.is_empty()
    {
        return Ok(PathBuf::from(xdg).join("kindling").join("credentials.json"));
    }
    let home = std::env::var_os("HOME").filter(|v| !v.is_empty());
    #[cfg(windows)]
    let home = home.or_else(|| std::env::var_os("USERPROFILE").filter(|v| !v.is_empty()));
    let home = home.context("No home directory; set XDG_CONFIG_HOME to locate credentials.json")?;
    Ok(PathBuf::from(home)
        .join(".config")
        .join("kindling")
        .join("credentials.json"))
}

pub fn load_credentials() -> Result<Option<CliCredentials>> {
    let path = credentials_path()?;
    load_credentials_from(&path)
}

pub fn load_credentials_from(path: &Path) -> Result<Option<CliCredentials>> {
    let raw = match fs::read_to_string(path) {
        Ok(s) => s,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            return Err(err).with_context(|| format!("failed to read {}", path.display()));
        }
    };
    let parsed: CliCredentials = serde_json::from_str(&raw)
        .with_context(|| format!("failed to parse {}", path.display()))?;
    if parsed.token.trim().is_empty() {
        return Ok(None);
    }
    Ok(Some(parsed))
}

pub fn save_credentials(creds: &CliCredentials) -> Result<PathBuf> {
    let path = credentials_path()?;
    save_credentials_to(&path, creds)?;
    Ok(path)
}

pub fn save_credentials_to(path: &Path, creds: &CliCredentials) -> Result<()> {
    let mut bytes = serde_json::to_vec_pretty(creds).context("failed to serialize credentials")?;
    bytes.push(b'\n');
    write_atomic(path, &bytes, true)
}

pub fn delete_credentials() -> Result<bool> {
    let path = credentials_path()?;
    delete_credentials_at(&path)
}

pub fn delete_credentials_at(path: &Path) -> Result<bool> {
    match fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err).with_context(|| format!("failed to remove {}", path.display())),
    }
}

/// Resolves the Portal base URL for interactive CLI commands.
/// Precedence: explicit `--portal` flag > debug `KINDLING_PORTAL_URL` > stored `creds.portal_url` > default.
pub fn resolve_cli_portal_url(explicit: Option<&str>, creds: Option<&CliCredentials>) -> String {
    if let Some(url) = explicit.map(str::trim).filter(|s| !s.is_empty()) {
        return url.trim_end_matches('/').to_string();
    }
    #[cfg(debug_assertions)]
    if let Ok(val) = std::env::var("KINDLING_PORTAL_URL")
        && !val.trim().is_empty()
    {
        return val.trim_end_matches('/').to_string();
    }
    if let Some(stored) = creds.map(|c| c.portal_url.trim()).filter(|s| !s.is_empty()) {
        return stored.trim_end_matches('/').to_string();
    }
    portal_url()
}

/// Resolves the Auth base URL for browser PKCE login.
/// Uses `https://auth.kindlingai.dev` when targeting production Portal,
/// or the same origin when targeting a custom/local Portal server.
pub fn resolve_auth_url(portal_base: &str) -> String {
    #[cfg(debug_assertions)]
    if let Ok(val) = std::env::var("KINDLING_AUTH_URL")
        && !val.trim().is_empty()
    {
        return val.trim_end_matches('/').to_string();
    }
    let trimmed = portal_base.trim_end_matches('/');
    if trimmed == DEFAULT_PORTAL_URL {
        DEFAULT_AUTH_URL.to_string()
    } else {
        trimmed.to_string()
    }
}

pub fn build_cli_http_client(base_url: &str, timeout: Duration) -> Result<Client> {
    let mut builder = Client::builder().timeout(timeout);
    if is_local_http_url(base_url) {
        builder = builder.no_proxy();
    }
    builder.build().context("failed to build HTTP client")
}

fn is_local_http_url(url: &str) -> bool {
    url.starts_with("http://127.0.0.1")
        || url.starts_with("http://localhost")
        || url.starts_with("http://[::1]")
}

fn format_portal_http_error(status: StatusCode, body: &str) -> String {
    if let Ok(parsed) = serde_json::from_str::<PortalErrorBody>(body) {
        if let Some(msg) = parsed.message.filter(|s| !s.trim().is_empty()) {
            return format!("HTTP {}: {}", status.as_u16(), msg.trim());
        }
        if let Some(err) = parsed.error.filter(|s| !s.trim().is_empty()) {
            return format!("HTTP {}: {}", status.as_u16(), err.trim());
        }
    }
    let trimmed = body.trim();
    if trimmed.is_empty() {
        format!("HTTP {}", status.as_u16())
    } else {
        format!("HTTP {}: {trimmed}", status.as_u16())
    }
}

/// Generates a `(code_verifier, code_challenge)` pair for RFC 7636 PKCE (S256).
pub fn generate_pkce_pair() -> (String, String) {
    let mut verifier_bytes = [0u8; 32];
    rand::rng().fill_bytes(&mut verifier_bytes);
    let verifier = URL_SAFE_NO_PAD.encode(verifier_bytes);
    let challenge = pkce_s256_challenge(&verifier);
    (verifier, challenge)
}

pub fn pkce_s256_challenge(verifier: &str) -> String {
    let digest = Sha256::digest(verifier.as_bytes());
    URL_SAFE_NO_PAD.encode(digest)
}

fn generate_oauth_state() -> String {
    let mut raw = [0u8; 24];
    rand::rng().fill_bytes(&mut raw);
    URL_SAFE_NO_PAD.encode(raw)
}

fn percent_encode_query(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for b in input.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn percent_decode_query(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn parse_query_params(query: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = match pair.split_once('=') {
            Some((k, v)) => (k, v),
            None => (pair, ""),
        };
        map.insert(percent_decode_query(k), percent_decode_query(v));
    }
    map
}

fn try_open_browser(url: &str) -> bool {
    if std::env::var("KINDLING_NO_BROWSER")
        .ok()
        .is_some_and(|v| matches!(v.trim(), "1" | "true" | "yes"))
    {
        return false;
    }
    // rundll32 takes the URL as one argument; `cmd /c start` would parse the `&` in it.
    #[cfg(windows)]
    let (cmd, args) = ("rundll32", ["url.dll,FileProtocolHandler", url]);
    #[cfg(target_os = "macos")]
    let (cmd, args) = ("open", [url]);
    #[cfg(not(any(windows, target_os = "macos")))]
    let (cmd, args) = ("xdg-open", [url]);

    std::process::Command::new(cmd)
        .args(args)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .is_ok()
}

/// Verifies a `kdu_*` user CLI token via `GET {portal_url}/api/v1/me`.
pub async fn fetch_portal_me(
    client: &Client,
    portal_base: &str,
    token: &str,
) -> Result<PortalMeResponse> {
    let url = format!("{}/api/v1/me", portal_base.trim_end_matches('/'));
    let resp = client
        .get(&url)
        .header("X-Protocol-Version", PROTOCOL_VERSION)
        .bearer_auth(token)
        .send()
        .await
        .with_context(|| format!("failed to contact Portal at {url}"))?;

    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        bail!(
            "Portal rejected CLI token ({})",
            format_portal_http_error(status, &body)
        );
    }
    resp.json::<PortalMeResponse>()
        .await
        .context("failed to decode Portal /api/v1/me response")
}

/// Logs in using a pre-issued CLI token (`--token` or `KINDLING_CLI_TOKEN`).
pub async fn login_with_token(
    client: &Client,
    portal_base: &str,
    raw_token: &str,
) -> Result<CliCredentials> {
    let token = raw_token.trim();
    if token.is_empty() {
        bail!("CLI token must not be empty");
    }
    let me = fetch_portal_me(client, portal_base, token).await?;
    Ok(CliCredentials {
        token: token.to_string(),
        email: me.resolved_email(),
        name: me.resolved_name(),
        portal_url: portal_base.trim_end_matches('/').to_string(),
        campfire_key: None,
        campfire_handle: None,
    })
}

/// Logs in via RFC 8628 device code flow:
/// `POST {portal_url}/api/v1/cli/device/code` -> poll `POST {portal_url}/api/v1/cli/device/token`.
pub async fn login_with_device_code(client: &Client, portal_base: &str) -> Result<CliCredentials> {
    let base = portal_base.trim_end_matches('/');
    let code_url = format!("{base}/api/v1/cli/device/code");
    let token_url = format!("{base}/api/v1/cli/device/token");
    let label = get_hostname();

    let resp = client
        .post(&code_url)
        .header("X-Protocol-Version", PROTOCOL_VERSION)
        .header("X-Kindling", "1")
        .json(&json!({ "label": label }))
        .send()
        .await
        .with_context(|| format!("failed to request CLI device code from {code_url}"))?;

    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        bail!(
            "CLI device login failed ({})",
            format_portal_http_error(status, &body)
        );
    }

    let code_resp: CliDeviceCodeResponse = resp
        .json()
        .await
        .context("failed to decode CLI device code response")?;

    let verify_url = if !code_resp.verification_uri_complete.is_empty() {
        &code_resp.verification_uri_complete
    } else {
        &code_resp.verification_uri
    };
    println!("Open {verify_url} to sign in.");
    println!("Code: {}", code_resp.user_code);
    let _ = io::stdout().flush();

    let deadline = Instant::now() + Duration::from_secs(code_resp.expires_in.max(1));
    let mut wait_dur = if code_resp.interval == 0 {
        Duration::from_millis(50)
    } else {
        Duration::from_secs(code_resp.interval)
    };

    while Instant::now() < deadline {
        tokio::time::sleep(wait_dur).await;

        let poll_resp = client
            .post(&token_url)
            .header("X-Protocol-Version", PROTOCOL_VERSION)
            .header("X-Kindling", "1")
            .json(&json!({ "device_code": code_resp.device_code }))
            .send()
            .await
            .with_context(|| format!("failed to poll CLI device token at {token_url}"))?;

        let status = poll_resp.status();
        if status.is_success() {
            let exchanged: CliTokenExchangeResponse = poll_resp
                .json()
                .await
                .context("failed to decode CLI device token response")?;
            return Ok(CliCredentials {
                token: exchanged.token.clone(),
                email: exchanged.resolved_email(),
                name: exchanged.resolved_name(),
                portal_url: base.to_string(),
                campfire_key: None,
                campfire_handle: None,
            });
        }

        if status.as_u16() == 400 || status.as_u16() == 428 {
            let body = poll_resp.text().await.unwrap_or_default();
            let err_code = serde_json::from_str::<PortalErrorBody>(&body)
                .ok()
                .and_then(|e| e.error)
                .unwrap_or_default();
            match err_code.as_str() {
                "authorization_pending" => continue,
                "slow_down" => {
                    wait_dur = (wait_dur + Duration::from_secs(5)).min(Duration::from_secs(60));
                    continue;
                }
                "expired_token" => {
                    bail!("device authorization code expired; run `kindling auth login` again");
                }
                "access_denied" => {
                    bail!("login was denied in the browser");
                }
                _ => {
                    bail!(
                        "device authorization failed ({})",
                        format_portal_http_error(status, &body)
                    );
                }
            }
        }

        let body = poll_resp.text().await.unwrap_or_default();
        bail!(
            "CLI device token poll failed ({})",
            format_portal_http_error(status, &body)
        );
    }

    bail!("timed out waiting for browser authorization; run `kindling auth login` again")
}

/// Logs in via localhost PKCE OAuth callback flow:
/// 1. Bind `127.0.0.1:0` and open `{auth_url}/cli/authorize?...`
/// 2. Receive `?code=...&state=...` on the loopback listener
/// 3. Exchange at `POST {portal_url}/api/v1/cli/pkce/exchange`
pub async fn login_with_pkce(
    client: &Client,
    portal_base: &str,
    auth_base: &str,
) -> Result<CliCredentials> {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .context("failed to bind localhost callback listener for login")?;
    let port = listener.local_addr()?.port();
    let redirect_uri = format!("http://127.0.0.1:{port}/callback");
    let (code_verifier, code_challenge) = generate_pkce_pair();
    let expected_state = generate_oauth_state();

    let authorize_url = format!(
        "{}/cli/authorize?redirect_uri={}&code_challenge={}&code_challenge_method=S256&state={}",
        auth_base.trim_end_matches('/'),
        percent_encode_query(&redirect_uri),
        percent_encode_query(&code_challenge),
        percent_encode_query(&expected_state),
    );

    if try_open_browser(&authorize_url) {
        println!("Opened browser to sign in. If it did not open, visit:\n  {authorize_url}");
    } else {
        println!("Open this URL in your browser to sign in:\n  {authorize_url}");
    }
    let _ = io::stdout().flush();

    let code = wait_for_pkce_callback(listener, &expected_state, PKCE_TIMEOUT).await?;

    let base = portal_base.trim_end_matches('/');
    let exchange_url = format!("{base}/api/v1/cli/pkce/exchange");
    let resp = client
        .post(&exchange_url)
        .header("X-Protocol-Version", PROTOCOL_VERSION)
        .header("X-Kindling", "1")
        .json(&json!({
            "code": code,
            "code_verifier": code_verifier,
            "redirect_uri": redirect_uri,
            "label": get_hostname(),
        }))
        .send()
        .await
        .with_context(|| format!("failed to exchange PKCE code at {exchange_url}"))?;

    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        bail!(
            "PKCE login exchange failed ({})",
            format_portal_http_error(status, &body)
        );
    }

    let exchanged: CliTokenExchangeResponse = resp
        .json()
        .await
        .context("failed to decode PKCE exchange response")?;
    Ok(CliCredentials {
        token: exchanged.token.clone(),
        email: exchanged.resolved_email(),
        name: exchanged.resolved_name(),
        portal_url: base.to_string(),
        campfire_key: None,
        campfire_handle: None,
    })
}

pub async fn wait_for_pkce_callback(
    listener: TcpListener,
    expected_state: &str,
    timeout: Duration,
) -> Result<String> {
    let (result_tx, result_rx) = oneshot::channel::<Result<String>>();
    let result_tx = Arc::new(std::sync::Mutex::new(Some(result_tx)));
    let expected = expected_state.to_string();

    let server_task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let tx_shared = Arc::clone(&result_tx);
            let exp = expected.clone();
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let tx_inner = Arc::clone(&tx_shared);
                    let expected_inner = exp.clone();
                    async move {
                        if req.method() != Method::GET || req.uri().path() != "/callback" {
                            return Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .header("Content-Type", "text/plain; charset=utf-8")
                                    .body(Full::new(Bytes::from_static(b"not found")))
                                    .unwrap(),
                            );
                        }
                        let params = parse_query_params(req.uri().query().unwrap_or(""));
                        if let Some(err) = params.get("error") {
                            let desc = params
                                .get("error_description")
                                .cloned()
                                .unwrap_or_else(|| err.clone());
                            if let Ok(mut guard) = tx_inner.lock()
                                && let Some(tx) = guard.take()
                            {
                                let _ = tx.send(Err(anyhow::anyhow!("login failed: {desc}")));
                            }
                            return Ok(Response::builder()
                                .status(StatusCode::BAD_REQUEST)
                                .header("Content-Type", "text/html; charset=utf-8")
                                .body(Full::new(Bytes::from_static(
                                    b"<!doctype html><html><body><h1>Kindling sign-in failed</h1><p>You can close this tab and retry in the terminal.</p></body></html>",
                                )))
                                .unwrap());
                        }

                        let state = params.get("state").map(String::as_str).unwrap_or("");
                        let state_ok = state.len() == expected_inner.len()
                            && bool::from(state.as_bytes().ct_eq(expected_inner.as_bytes()));
                        let code = params
                            .get("code")
                            .map(|s| s.trim())
                            .filter(|s| !s.is_empty());

                        if !state_ok || code.is_none() {
                            if let Ok(mut guard) = tx_inner.lock()
                                && let Some(tx) = guard.take()
                            {
                                let _ = tx.send(Err(anyhow::anyhow!(
                                    "invalid OAuth callback (state mismatch or missing code)"
                                )));
                            }
                            return Ok(Response::builder()
                                .status(StatusCode::BAD_REQUEST)
                                .header("Content-Type", "text/html; charset=utf-8")
                                .body(Full::new(Bytes::from_static(
                                    b"<!doctype html><html><body><h1>Invalid callback</h1><p>State mismatch or missing code. Close this tab and re-run <code>kindling auth login</code>.</p></body></html>",
                                )))
                                .unwrap());
                        }

                        if let Ok(mut guard) = tx_inner.lock()
                            && let Some(tx) = guard.take()
                        {
                            let _ = tx.send(Ok(code.unwrap().to_string()));
                        }

                        Ok(Response::builder()
                            .status(StatusCode::OK)
                            .header("Content-Type", "text/html; charset=utf-8")
                            .body(Full::new(Bytes::from_static(
                                b"<!doctype html><html><body><h1>Signed in to Kindling</h1><p>You can close this tab and return to your terminal.</p></body></html>",
                            )))
                            .unwrap())
                    }
                });
                let _ = server_http1::Builder::new().serve_connection(io, svc).await;
            });
        }
    });

    let waited = tokio::time::timeout(timeout, result_rx).await;
    server_task.abort();

    match waited {
        Ok(Ok(inner)) => inner,
        Ok(Err(_)) => bail!("local login callback server closed unexpectedly"),
        Err(_) => bail!("timed out waiting for browser sign-in callback"),
    }
}

/// Best-effort exchange of a `kdu_*` user CLI token for a Campfire `eq_*` contributor key
/// via `POST {campfire_url}/api/cli/key`.
pub async fn exchange_campfire_key(token: &str) -> Result<CampfireKeyResponse> {
    let base = campfire_url();
    exchange_campfire_key_at(&base, token).await
}

pub async fn exchange_campfire_key_at(
    campfire_base: &str,
    token: &str,
) -> Result<CampfireKeyResponse> {
    let client = build_cli_http_client(campfire_base, Duration::from_secs(15))?;
    let url = format!("{}/api/cli/key", campfire_base.trim_end_matches('/'));
    let label = format!("kindling-cli ({})", get_hostname());
    let resp = client
        .post(&url)
        .bearer_auth(token)
        .json(&json!({ "label": label }))
        .send()
        .await
        .with_context(|| format!("failed to contact Campfire at {url}"))?;

    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        bail!(
            "Campfire key exchange failed ({})",
            format_portal_http_error(status, &body)
        );
    }

    let parsed: CampfireKeyResponse = resp
        .json()
        .await
        .context("failed to decode Campfire /api/cli/key response")?;
    if parsed.key.trim().is_empty() {
        bail!("Campfire returned an empty API key");
    }
    Ok(parsed)
}

/// Best-effort revocation of the CLI token via `POST {portal_url}/api/v1/cli/logout`.
pub async fn revoke_cli_token(portal_base: &str, token: &str) -> Result<()> {
    let client = build_cli_http_client(portal_base, Duration::from_secs(10))?;
    let url = format!("{}/api/v1/cli/logout", portal_base.trim_end_matches('/'));
    let resp = client
        .post(&url)
        .header("X-Protocol-Version", PROTOCOL_VERSION)
        .header("X-Kindling", "1")
        .bearer_auth(token)
        .send()
        .await
        .with_context(|| format!("failed to contact Portal logout at {url}"))?;

    if !resp.status().is_success() && resp.status().as_u16() != 401 {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        bail!(
            "Portal logout returned {}",
            format_portal_http_error(status, &body)
        );
    }
    Ok(())
}

/// Builds a `WhoamiReport` combining cached `credentials.json`, a live `GET /api/v1/me` check,
/// and the local machine link status (`<state>/token` and `<state>/machine_id`).
pub async fn build_whoami_report(
    paths: &Paths,
    portal_override: Option<&str>,
) -> Result<WhoamiReport> {
    let creds = load_credentials()?;
    let machine_linked = read_trimmed_secret(&paths.token_file()).is_some();
    let machine_id = read_trimmed_secret(&paths.machine_id_file());

    let Some(creds) = creds else {
        return Ok(WhoamiReport {
            logged_in: false,
            email: None,
            name: None,
            account_id: None,
            plan: None,
            portal_url: None,
            campfire_handle: None,
            campfire_configured: false,
            token_valid: None,
            portal_error: None,
            machine_linked,
            machine_id,
        });
    };

    let portal_base = resolve_cli_portal_url(portal_override, Some(&creds));
    let mut email = creds.email.clone();
    let mut name = creds.name.clone();
    let mut account_id = None;
    let mut plan = None;
    let mut token_valid = None;
    let mut portal_error = None;

    if let Ok(client) = build_cli_http_client(&portal_base, Duration::from_secs(10)) {
        match client
            .get(format!("{portal_base}/api/v1/me"))
            .header("X-Protocol-Version", PROTOCOL_VERSION)
            .bearer_auth(&creds.token)
            .send()
            .await
        {
            Ok(resp) if resp.status().is_success() => {
                token_valid = Some(true);
                if let Ok(me) = resp.json::<PortalMeResponse>().await {
                    if let Some(e) = me.resolved_email() {
                        email = Some(e);
                    }
                    if let Some(n) = me.resolved_name() {
                        name = Some(n);
                    }
                    if let Some(acc) = me.account {
                        account_id = acc.id;
                        plan = acc.plan;
                    }
                }
            }
            Ok(resp) if resp.status().as_u16() == 401 => {
                token_valid = Some(false);
                portal_error =
                    Some("CLI token expired or revoked; run `kindling auth login`.".to_string());
            }
            Ok(resp) => {
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                portal_error = Some(format_portal_http_error(status, &body));
            }
            Err(err) => {
                portal_error = Some(format!("Portal unreachable: {err}"));
            }
        }
    }

    Ok(WhoamiReport {
        logged_in: true,
        email,
        name,
        account_id,
        plan,
        portal_url: Some(portal_base),
        campfire_handle: creds.campfire_handle.clone(),
        campfire_configured: creds.campfire_key.is_some(),
        token_valid,
        portal_error,
        machine_linked,
        machine_id,
    })
}

/// Resolves the Portal machine ID for a linked host:
/// 1. `<state>/machine_id`
/// 2. Live daemon status (`control.sock` `/status` or TCP `/kindling/status`)
/// 3. `<state>/desired.json` `local_network.self_id`
/// 4. Portal `GET /api/v1/machines` matched by local hostname
pub async fn resolve_linked_machine_id(
    paths: &Paths,
    client: &Client,
    portal_base: &str,
    user_token: &str,
    status_machine_id: Option<&str>,
) -> Result<String> {
    if let Some(id) = read_trimmed_secret(&paths.machine_id_file()) {
        return Ok(id);
    }
    if let Some(id) = status_machine_id.map(str::trim).filter(|s| !s.is_empty()) {
        let _ = write_atomic(
            &paths.machine_id_file(),
            format!("{id}\n").as_bytes(),
            false,
        );
        return Ok(id.to_string());
    }
    if let Some(persisted) = crate::sync::load_persisted_desired(paths)
        && let Some(ln) = persisted.desired.local_network
        && !ln.self_id.trim().is_empty()
    {
        let _ = write_atomic(
            &paths.machine_id_file(),
            format!("{}\n", ln.self_id.trim()).as_bytes(),
            false,
        );
        return Ok(ln.self_id);
    }

    // Fallback: query Portal's machine list and match by local hostname.
    let url = format!("{}/api/v1/machines", portal_base.trim_end_matches('/'));
    if let Ok(resp) = client
        .get(&url)
        .header("X-Protocol-Version", PROTOCOL_VERSION)
        .bearer_auth(user_token)
        .send()
        .await
        && resp.status().is_success()
        && let Ok(val) = resp.json::<Value>().await
        && let Some(arr) = val.get("machines").and_then(|m| m.as_array())
    {
        let local_host = get_hostname().to_ascii_lowercase();
        let matches: Vec<&str> = arr
            .iter()
            .filter(|m| {
                m.get("hostname")
                    .and_then(|h| h.as_str())
                    .is_some_and(|h| h.to_ascii_lowercase() == local_host)
            })
            .filter_map(|m| m.get("id").and_then(|id| id.as_str()))
            .collect();
        if matches.len() == 1 {
            let id = matches[0].to_string();
            let _ = write_atomic(
                &paths.machine_id_file(),
                format!("{id}\n").as_bytes(),
                false,
            );
            return Ok(id);
        }
    }

    bail!(
        "could not determine the Portal machine ID for this host (missing {}). Run `kindling auth link` or check `kindling status`.",
        paths.machine_id_file().display()
    )
}

#[derive(Debug, Clone)]
pub struct PortalCreatedInstance {
    pub id: String,
    pub catalog_id: String,
    pub model_name: Option<String>,
    pub state: Option<String>,
}

/// Forwards `kindling serve -d <model>` on a Portal-linked machine through Portal:
/// `GET /api/v1/machines/:id/catalog` -> `POST /api/v1/machines/:id/instances`.
pub async fn portal_serve_instance(
    client: &Client,
    portal_base: &str,
    user_token: &str,
    machine_id: &str,
    model_query: &str,
    profile: Option<&str>,
    knobs: &InstanceKnobs,
) -> Result<PortalCreatedInstance> {
    let base = portal_base.trim_end_matches('/');
    let catalog_url = format!("{base}/api/v1/machines/{machine_id}/catalog");
    let cat_resp = client
        .get(&catalog_url)
        .header("X-Protocol-Version", PROTOCOL_VERSION)
        .bearer_auth(user_token)
        .send()
        .await
        .with_context(|| format!("failed to fetch Portal machine catalog from {catalog_url}"))?;

    if !cat_resp.status().is_success() {
        let status = cat_resp.status();
        let body = cat_resp.text().await.unwrap_or_default();
        bail!(
            "failed to load machine catalog from Portal ({})",
            format_portal_http_error(status, &body)
        );
    }

    let catalog_json: Value = cat_resp
        .json()
        .await
        .context("failed to decode Portal machine catalog JSON")?;
    let catalog_id = resolve_catalog_id_from_response(&catalog_json, model_query)?;

    let mut body = serde_json::Map::new();
    body.insert("catalog_id".to_string(), Value::String(catalog_id.clone()));
    if let Some(p) = profile {
        body.insert("profile".to_string(), Value::String(p.to_string()));
    }
    let mut knobs_map = serde_json::Map::new();
    if let Some(v) = knobs.max_model_len {
        knobs_map.insert("max_model_len".to_string(), Value::from(v));
    }
    if let Some(v) = knobs.slots {
        knobs_map.insert("slots".to_string(), Value::from(v));
    }
    if let Some(v) = knobs.kv_cache_tokens {
        knobs_map.insert("kv_cache_tokens".to_string(), Value::from(v));
    }
    if let Some(ref v) = knobs.served_model_name {
        knobs_map.insert("served_model_name".to_string(), Value::String(v.clone()));
    }
    if let Some(ref v) = knobs.default_reasoning_effort {
        knobs_map.insert(
            "default_reasoning_effort".to_string(),
            Value::String(v.clone()),
        );
    }
    if !knobs_map.is_empty() {
        body.insert("knobs".to_string(), Value::Object(knobs_map));
    }

    let create_url = format!("{base}/api/v1/machines/{machine_id}/instances");
    let create_resp = client
        .post(&create_url)
        .header("X-Protocol-Version", PROTOCOL_VERSION)
        .header("X-Kindling", "1")
        .bearer_auth(user_token)
        .json(&Value::Object(body))
        .send()
        .await
        .with_context(|| format!("failed to create Portal instance at {create_url}"))?;

    let status = create_resp.status();
    if !status.is_success() {
        let err_body = create_resp.text().await.unwrap_or_default();
        bail!(
            "Portal rejected instance deployment ({})",
            format_portal_http_error(status, &err_body)
        );
    }

    let resp_json: Value = create_resp
        .json()
        .await
        .context("failed to decode Portal create-instance response")?;
    let inst = resp_json.get("instance").unwrap_or(&resp_json);
    let id = inst
        .get("id")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown")
        .to_string();
    let returned_catalog = inst
        .get("catalog_id")
        .and_then(|v| v.as_str())
        .unwrap_or(&catalog_id)
        .to_string();
    let model_name = inst
        .get("knobs")
        .and_then(|k| k.get("served_model_name"))
        .and_then(|v| v.as_str())
        .or_else(|| inst.get("model_name").and_then(|v| v.as_str()))
        .map(str::to_string);
    let state = inst
        .get("state")
        .and_then(|v| v.as_str())
        .map(str::to_string);

    Ok(PortalCreatedInstance {
        id,
        catalog_id: returned_catalog,
        model_name,
        state,
    })
}

/// Resolves a user model or catalog identifier against a Portal `GET /api/v1/machines/:id/catalog` payload.
pub fn resolve_catalog_id_from_response(catalog: &Value, query: &str) -> Result<String> {
    let needle = query.trim();
    if needle.is_empty() {
        bail!("model or catalog ID must not be empty");
    }
    let needle_lower = needle.to_ascii_lowercase();

    #[derive(Clone)]
    struct Candidate {
        catalog_id: String,
        model_id: Option<String>,
        title: Option<String>,
        default_model_name: Option<String>,
        fits: bool,
    }

    let mut candidates: Vec<Candidate> = Vec::new();
    let mut model_recommended: Vec<(String, Option<String>, String)> = Vec::new();

    if let Some(models) = catalog.get("models").and_then(|m| m.as_array()) {
        for m in models {
            let model_id = m.get("id").and_then(|v| v.as_str()).map(str::to_string);
            let title = m.get("title").and_then(|v| v.as_str()).map(str::to_string);
            let rec_id = m
                .get("recommended_variant_id")
                .and_then(|v| v.as_str())
                .map(str::to_string);

            let mut first_fitting: Option<String> = None;
            let mut first_any: Option<String> = None;

            if let Some(variants) = m.get("variants").and_then(|v| v.as_array()) {
                for var in variants {
                    let Some(var_id) = var.get("id").and_then(|v| v.as_str()) else {
                        continue;
                    };
                    let fits = var.get("fits").and_then(|v| v.as_bool()).unwrap_or(true);
                    if first_any.is_none() {
                        first_any = Some(var_id.to_string());
                    }
                    if fits && first_fitting.is_none() {
                        first_fitting = Some(var_id.to_string());
                    }
                    candidates.push(Candidate {
                        catalog_id: var_id.to_string(),
                        model_id: model_id.clone(),
                        title: title.clone(),
                        default_model_name: var
                            .get("default_model_name")
                            .and_then(|v| v.as_str())
                            .map(str::to_string),
                        fits,
                    });
                }
            }

            if let Some(mid) = model_id
                && let Some(chosen) = rec_id.or(first_fitting).or(first_any)
            {
                model_recommended.push((mid, title, chosen));
            }
        }
    }

    if let Some(items) = catalog.get("items").and_then(|v| v.as_array()) {
        for item in items {
            let Some(cid) = item.get("id").and_then(|v| v.as_str()) else {
                continue;
            };
            if candidates.iter().any(|c| c.catalog_id == cid) {
                continue;
            }
            candidates.push(Candidate {
                catalog_id: cid.to_string(),
                model_id: item
                    .get("model_id")
                    .and_then(|v| v.as_str())
                    .map(str::to_string),
                title: item
                    .get("title")
                    .and_then(|v| v.as_str())
                    .map(str::to_string),
                default_model_name: item
                    .get("default_model_name")
                    .and_then(|v| v.as_str())
                    .map(str::to_string),
                fits: item.get("fits").and_then(|v| v.as_bool()).unwrap_or(true),
            });
        }
    }

    // 1. Exact catalog_id match (case-sensitive, then case-insensitive).
    if let Some(c) = candidates.iter().find(|c| c.catalog_id == needle) {
        return Ok(c.catalog_id.clone());
    }
    if let Some(c) = candidates
        .iter()
        .find(|c| c.catalog_id.eq_ignore_ascii_case(needle))
    {
        return Ok(c.catalog_id.clone());
    }

    // 2. Exact model_id match -> recommended/fitting variant.
    if let Some((_, _, chosen)) = model_recommended
        .iter()
        .find(|(mid, _, _)| mid.eq_ignore_ascii_case(needle))
    {
        return Ok(chosen.clone());
    }

    // 3. Exact default_model_name or title match (prefer fitting variant).
    if let Some(c) = candidates
        .iter()
        .filter(|c| c.fits)
        .find(|c| {
            c.default_model_name
                .as_deref()
                .is_some_and(|n| n.eq_ignore_ascii_case(needle))
                || c.title
                    .as_deref()
                    .is_some_and(|t| t.eq_ignore_ascii_case(needle))
                || c.model_id
                    .as_deref()
                    .is_some_and(|m| m.eq_ignore_ascii_case(needle))
        })
        .or_else(|| {
            candidates.iter().find(|c| {
                c.default_model_name
                    .as_deref()
                    .is_some_and(|n| n.eq_ignore_ascii_case(needle))
                    || c.title
                        .as_deref()
                        .is_some_and(|t| t.eq_ignore_ascii_case(needle))
                    || c.model_id
                        .as_deref()
                        .is_some_and(|m| m.eq_ignore_ascii_case(needle))
            })
        })
    {
        return Ok(c.catalog_id.clone());
    }

    // 4. Unique substring match on catalog_id / model_id / default_model_name.
    let mut sub_matches: Vec<&Candidate> = candidates
        .iter()
        .filter(|c| {
            c.catalog_id.to_ascii_lowercase().contains(&needle_lower)
                || c.model_id
                    .as_deref()
                    .is_some_and(|m| m.to_ascii_lowercase().contains(&needle_lower))
                || c.default_model_name
                    .as_deref()
                    .is_some_and(|n| n.to_ascii_lowercase().contains(&needle_lower))
        })
        .collect();
    if sub_matches.len() > 1 {
        let fitting: Vec<&Candidate> = sub_matches.iter().copied().filter(|c| c.fits).collect();
        if fitting.len() == 1 {
            sub_matches = fitting;
        }
    }
    if sub_matches.len() == 1 {
        return Ok(sub_matches[0].catalog_id.clone());
    }

    let available: Vec<String> = candidates
        .iter()
        .take(8)
        .map(|c| c.catalog_id.clone())
        .collect();
    if available.is_empty() {
        bail!("model `{needle}` was not found in the Portal catalog for this machine");
    }
    bail!(
        "model `{needle}` was not found in the Portal catalog for this machine (available: {})",
        available.join(", ")
    )
}

#[derive(Debug, Clone)]
pub struct PortalStoppedInstance {
    pub id: String,
    pub label: String,
}

#[derive(Debug, Clone)]
struct PortalInstanceSummary {
    id: String,
    catalog_id: String,
    model_name: Option<String>,
    desired: String,
}

/// Forwards `kindling stop <target|--all>` on a Portal-linked machine through Portal:
/// resolves instance ID(s) on the machine and sends `PATCH /api/v1/instances/:id {"desired":"stopped"}`.
pub async fn portal_stop_instances(
    client: &Client,
    portal_base: &str,
    user_token: &str,
    machine_id: &str,
    target: Option<&str>,
    all: bool,
    fallback_local_instances: &[(String, String, String)],
) -> Result<Vec<PortalStoppedInstance>> {
    let base = portal_base.trim_end_matches('/');
    let mut instances = fetch_portal_machine_instances(client, base, user_token, machine_id)
        .await
        .unwrap_or_default();

    if instances.is_empty() && !fallback_local_instances.is_empty() {
        instances = fallback_local_instances
            .iter()
            .map(|(id, model_name, catalog_id)| PortalInstanceSummary {
                id: id.clone(),
                catalog_id: catalog_id.clone(),
                model_name: Some(model_name.clone()),
                desired: "running".to_string(),
            })
            .collect();
    }

    let to_stop: Vec<(String, String)> = if all {
        instances
            .iter()
            .filter(|i| i.desired != "stopped")
            .map(|i| {
                let label = i
                    .model_name
                    .clone()
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| i.catalog_id.clone());
                (i.id.clone(), label)
            })
            .collect()
    } else {
        let needle = target.unwrap_or("").trim();
        if needle.is_empty() {
            bail!("specify an instance ID / model name or pass --all");
        }
        let matched = match_portal_instances(&instances, needle)?;
        if matched.is_empty() {
            // If the machine endpoint returned no matching instance list (or caller gave an explicit ID),
            // allow direct PATCH by ID when it looks like a valid instance ID.
            if crate::recipe::is_valid_instance_id(needle) {
                vec![(needle.to_string(), needle.to_string())]
            } else {
                bail!("no Portal instance on machine `{machine_id}` matches `{needle}`");
            }
        } else {
            matched
        }
    };

    let mut stopped = Vec::with_capacity(to_stop.len());
    for (id, label) in to_stop {
        let patch_url = format!("{base}/api/v1/instances/{id}");
        let resp = client
            .patch(&patch_url)
            .header("X-Protocol-Version", PROTOCOL_VERSION)
            .header("X-Kindling", "1")
            .bearer_auth(user_token)
            .json(&json!({ "desired": "stopped" }))
            .send()
            .await
            .with_context(|| format!("failed to stop Portal instance `{id}` at {patch_url}"))?;

        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            bail!(
                "Portal rejected stop for instance `{id}` ({})",
                format_portal_http_error(status, &body)
            );
        }
        stopped.push(PortalStoppedInstance { id, label });
    }

    Ok(stopped)
}

async fn fetch_portal_machine_instances(
    client: &Client,
    portal_base: &str,
    user_token: &str,
    machine_id: &str,
) -> Result<Vec<PortalInstanceSummary>> {
    let url = format!("{portal_base}/api/v1/machines/{machine_id}");
    let resp = client
        .get(&url)
        .header("X-Protocol-Version", PROTOCOL_VERSION)
        .bearer_auth(user_token)
        .send()
        .await?;
    if !resp.status().is_success() {
        bail!("HTTP {}", resp.status().as_u16());
    }
    let val: Value = resp.json().await?;
    let machine_obj = val.get("machine").unwrap_or(&val);
    let Some(arr) = machine_obj.get("instances").and_then(|v| v.as_array()) else {
        return Ok(Vec::new());
    };
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(id) = item.get("id").and_then(|v| v.as_str()) else {
            continue;
        };
        let catalog_id = item
            .get("catalog_id")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let model_name = item
            .get("knobs")
            .and_then(|k| k.get("served_model_name"))
            .and_then(|v| v.as_str())
            .or_else(|| item.get("model_name").and_then(|v| v.as_str()))
            .or_else(|| item.get("default_model_name").and_then(|v| v.as_str()))
            .map(str::to_string);
        let desired = item
            .get("desired")
            .and_then(|v| v.as_str())
            .unwrap_or("running")
            .to_string();
        out.push(PortalInstanceSummary {
            id: id.to_string(),
            catalog_id,
            model_name,
            desired,
        });
    }
    Ok(out)
}

fn match_portal_instances(
    instances: &[PortalInstanceSummary],
    needle: &str,
) -> Result<Vec<(String, String)>> {
    let needle_lower = needle.to_ascii_lowercase();
    let label_for = |i: &PortalInstanceSummary| {
        i.model_name
            .clone()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| i.catalog_id.clone())
    };

    // 1. Exact ID match
    if let Some(inst) = instances.iter().find(|i| i.id == needle) {
        return Ok(vec![(inst.id.clone(), label_for(inst))]);
    }

    // 2. Exact model_name or catalog_id match (prefer non-stopped)
    let mut exact: Vec<&PortalInstanceSummary> = instances
        .iter()
        .filter(|i| i.desired != "stopped")
        .filter(|i| {
            i.model_name
                .as_deref()
                .is_some_and(|n| n.to_ascii_lowercase() == needle_lower)
                || i.catalog_id.to_ascii_lowercase() == needle_lower
        })
        .collect();
    if exact.is_empty() {
        exact = instances
            .iter()
            .filter(|i| {
                i.model_name
                    .as_deref()
                    .is_some_and(|n| n.to_ascii_lowercase() == needle_lower)
                    || i.catalog_id.to_ascii_lowercase() == needle_lower
            })
            .collect();
    }
    if !exact.is_empty() {
        return Ok(exact
            .into_iter()
            .map(|i| (i.id.clone(), label_for(i)))
            .collect());
    }

    // 3. Unique ID prefix match
    let prefix: Vec<&PortalInstanceSummary> = instances
        .iter()
        .filter(|i| i.id.starts_with(needle))
        .collect();
    match prefix.len() {
        0 => Ok(Vec::new()),
        1 => Ok(vec![(prefix[0].id.clone(), label_for(prefix[0]))]),
        _ => {
            let ids: Vec<&str> = prefix.iter().map(|i| i.id.as_str()).collect();
            bail!(
                "ambiguous target `{needle}`; matches multiple Portal instances: {}",
                ids.join(", ")
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static COUNTER: AtomicUsize = AtomicUsize::new(0);

    fn temp_file(label: &str) -> PathBuf {
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "kindling-auth-cli-test-{label}-{}-{n}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir.join("credentials.json")
    }

    #[test]
    fn credentials_save_load_delete_and_mode_0600() {
        let path = temp_file("creds");
        assert!(load_credentials_from(&path).unwrap().is_none());

        let creds = CliCredentials {
            token: "kdu_test_secret_token".to_string(),
            email: Some("dev@example.com".to_string()),
            name: Some("Dev User".to_string()),
            portal_url: "https://app.kindlingai.dev".to_string(),
            campfire_key: Some("eq_test_key".to_string()),
            campfire_handle: Some("devhandle".to_string()),
        };
        save_credentials_to(&path, &creds).unwrap();

        #[cfg(unix)]
        {
            let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "credentials.json must be mode 0600");
        }

        let loaded = load_credentials_from(&path).unwrap().unwrap();
        assert_eq!(loaded, creds);

        assert!(delete_credentials_at(&path).unwrap());
        assert!(!delete_credentials_at(&path).unwrap());
        assert!(load_credentials_from(&path).unwrap().is_none());

        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn pkce_challenge_matches_rfc7636_s256() {
        // RFC 7636 Appendix B test vector.
        let verifier = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
        let expected = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM";
        assert_eq!(pkce_s256_challenge(verifier), expected);

        let (v, c) = generate_pkce_pair();
        assert!(v.len() >= 43);
        assert_eq!(pkce_s256_challenge(&v), c);
    }

    #[test]
    fn resolve_catalog_id_matches_catalog_model_and_default_name() {
        let catalog = json!({
            "models": [
                {
                    "id": "qwen3-8b",
                    "title": "Qwen3 8B",
                    "recommended_variant_id": "qwen3-8b-rtx5090-exlr8",
                    "variants": [
                        {
                            "id": "qwen3-8b-rtx5090-base",
                            "default_model_name": "qwen3-8b-base",
                            "fits": true
                        },
                        {
                            "id": "qwen3-8b-rtx5090-exlr8",
                            "default_model_name": "qwen3-8b",
                            "fits": true
                        }
                    ]
                }
            ],
            "items": [
                {
                    "id": "standalone-custom-1",
                    "model_id": "custom-model",
                    "title": "Custom Model",
                    "default_model_name": "my-custom",
                    "fits": true
                }
            ]
        });

        assert_eq!(
            resolve_catalog_id_from_response(&catalog, "qwen3-8b-rtx5090-base").unwrap(),
            "qwen3-8b-rtx5090-base"
        );
        assert_eq!(
            resolve_catalog_id_from_response(&catalog, "qwen3-8b").unwrap(),
            "qwen3-8b-rtx5090-exlr8"
        );
        assert_eq!(
            resolve_catalog_id_from_response(&catalog, "my-custom").unwrap(),
            "standalone-custom-1"
        );
        assert!(resolve_catalog_id_from_response(&catalog, "does-not-exist").is_err());
    }
}
