use super::*;
use crate::components::{
    ComponentError, ImportedComponent, PruneReport, build_http_client, ensure_with_config,
    import_components_from_bytes, is_valid_component_version, prune_components,
    read_component_current_version,
};
use crate::paths::{is_permission_denied, system_user_name};
use kindling_release::{ReleaseKeyring, current_platform};
use reqwest::Client;

const MAX_COMPONENT_JSON_BYTES: usize = 64 * 1024;
const MAX_COMPONENT_IMPORT_BYTES: usize = 512 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct InstallComponentRequest {
    pub name: String,
    pub version: String,
    pub backend: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct InstallComponentResponse {
    pub name: String,
    pub version: String,
    pub bin_path: PathBuf,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct PruneComponentsRequest {
    pub keep: usize,
}

#[derive(Debug)]
pub(super) enum ControlComponentError {
    /// Daemon rejected peer credentials (HTTP 403).
    Forbidden(String),
    /// Connected daemon lacks `/components/*` routes (HTTP 404).
    UnsupportedRoute,
    /// `control.sock` unreachable: daemon stopped or access denied.
    Unreachable { permission_denied: bool },
    /// Daemon returned a component installation error.
    Component(ComponentError),
}

fn component_error_response(err: ComponentError) -> Response<Full<Bytes>> {
    match err {
        ComponentError::Invalid(message) => json_response(
            StatusCode::BAD_REQUEST,
            &json!({"error": "invalid", "message": message}),
        ),
        ComponentError::Unsupported(message) => json_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            &json!({"error": "unsupported", "message": message}),
        ),
        ComponentError::Other(err) => json_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &json!({"error": "component_failed", "message": format!("{err:#}")}),
        ),
    }
}

fn resolved_version(paths: &Paths, name: &str, requested: &str, bin_path: &Path) -> String {
    if let Some(dir_name) = bin_path
        .parent()
        .and_then(|p| p.file_name())
        .and_then(|s| s.to_str())
        && dir_name != "current"
        && is_valid_component_version(dir_name)
    {
        return dir_name.to_string();
    }
    read_component_current_version(paths, name).unwrap_or_else(|| requested.to_string())
}

pub(super) async fn handle_install(
    ctx: &ControlContext,
    req: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let body = match Limited::new(req.into_body(), MAX_COMPONENT_JSON_BYTES)
        .collect()
        .await
    {
        Ok(collected) => collected.to_bytes(),
        Err(_) => {
            return json_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                &json!({"error": "payload_too_large", "message": "request body exceeds 64 KiB limit"}),
            );
        }
    };
    let install_req: InstallComponentRequest = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(err) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                &json!({"error": "invalid_json", "message": err.to_string()}),
            );
        }
    };

    let platform = match current_platform() {
        Ok(p) => p,
        Err(err) => return component_error_response(ComponentError::Unsupported(err.to_string())),
    };
    let client = match build_http_client(&ctx.portal_url) {
        Ok(c) => c,
        Err(err) => return component_error_response(err),
    };

    match ensure_with_config(
        &client,
        &ctx.portal_url,
        &ctx.paths,
        &install_req.name,
        &install_req.version,
        &install_req.backend,
        platform,
        &ctx.keyring,
    )
    .await
    {
        Ok(bin_path) => {
            let version = resolved_version(
                &ctx.paths,
                &install_req.name,
                &install_req.version,
                &bin_path,
            );
            json_response(
                StatusCode::OK,
                &InstallComponentResponse {
                    name: install_req.name,
                    version,
                    bin_path,
                },
            )
        }
        Err(err) => component_error_response(err),
    }
}

pub(super) async fn handle_prune(
    ctx: &ControlContext,
    req: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let body = match Limited::new(req.into_body(), MAX_COMPONENT_JSON_BYTES)
        .collect()
        .await
    {
        Ok(collected) => collected.to_bytes(),
        Err(_) => {
            return json_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                &json!({"error": "payload_too_large", "message": "request body exceeds 64 KiB limit"}),
            );
        }
    };
    let prune_req: PruneComponentsRequest = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(err) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                &json!({"error": "invalid_json", "message": err.to_string()}),
            );
        }
    };
    let paths = ctx.paths.clone();
    let keep = prune_req.keep;
    match tokio::task::spawn_blocking(move || prune_components(&paths, keep)).await {
        Ok(Ok(report)) => json_response(StatusCode::OK, &report),
        Ok(Err(err)) => component_error_response(err),
        Err(err) => component_error_response(ComponentError::Other(anyhow::anyhow!(
            "component prune task failed: {err}"
        ))),
    }
}

pub(super) async fn handle_import(
    ctx: &ControlContext,
    req: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let body = match Limited::new(req.into_body(), MAX_COMPONENT_IMPORT_BYTES)
        .collect()
        .await
    {
        Ok(collected) => collected.to_bytes(),
        Err(_) => {
            return json_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                &json!({"error": "payload_too_large", "message": "component bundle exceeds 512 MiB limit"}),
            );
        }
    };
    let paths = ctx.paths.clone();
    let keyring = ctx.keyring.clone();
    match tokio::task::spawn_blocking(move || import_components_from_bytes(&body, &paths, &keyring))
        .await
    {
        Ok(Ok(imported)) => json_response(StatusCode::OK, &imported),
        Ok(Err(err)) => component_error_response(err),
        Err(err) => component_error_response(ComponentError::Other(anyhow::anyhow!(
            "component import task failed: {err}"
        ))),
    }
}

fn parse_component_error(status: StatusCode, body: &[u8]) -> ControlComponentError {
    if status == StatusCode::FORBIDDEN {
        return ControlComponentError::Forbidden(format_control_error(status, body).to_string());
    }
    if status == StatusCode::NOT_FOUND {
        return ControlComponentError::UnsupportedRoute;
    }
    if let Ok(err) = serde_json::from_slice::<ControlErrorBody>(body) {
        let msg = err
            .message
            .unwrap_or_else(|| format!("control API error ({}): {}", status.as_u16(), err.error));
        return match err.error.as_str() {
            "unsupported" => ControlComponentError::Component(ComponentError::Unsupported(msg)),
            "invalid" | "invalid_json" => {
                ControlComponentError::Component(ComponentError::Invalid(msg))
            }
            _ => ControlComponentError::Component(ComponentError::Other(anyhow::anyhow!("{msg}"))),
        };
    }
    ControlComponentError::Component(ComponentError::Other(format_control_error(status, body)))
}

async fn send_component_request(
    sock_path: &Path,
    uri: &str,
    content_type: &str,
    body: Bytes,
) -> std::result::Result<Bytes, ControlComponentError> {
    let (status, resp_bytes) = match client::send_control_raw(
        sock_path,
        Method::POST,
        uri,
        Some(content_type),
        Some(body),
    )
    .await
    {
        Ok(pair) => pair,
        Err(client::ControlTransportError::Unreachable {
            permission_denied, ..
        }) => {
            return Err(ControlComponentError::Unreachable { permission_denied });
        }
        Err(client::ControlTransportError::Failed(err)) => {
            return Err(ControlComponentError::Component(ComponentError::Other(err)));
        }
    };

    if !status.is_success() {
        return Err(parse_component_error(status, &resp_bytes));
    }
    Ok(resp_bytes)
}

pub(super) async fn client_install_component(
    sock_path: &Path,
    name: &str,
    version: &str,
    backend: &str,
) -> std::result::Result<InstallComponentResponse, ControlComponentError> {
    let payload = serde_json::to_vec(&InstallComponentRequest {
        name: name.to_string(),
        version: version.to_string(),
        backend: backend.to_string(),
    })
    .context("failed to encode POST /components/install request")
    .map_err(|e| ControlComponentError::Component(ComponentError::Other(e)))?;
    let body = send_component_request(
        sock_path,
        "/components/install",
        "application/json",
        Bytes::from(payload),
    )
    .await?;
    serde_json::from_slice(&body)
        .context("failed to decode control socket POST /components/install JSON")
        .map_err(|e| ControlComponentError::Component(ComponentError::Other(e)))
}

pub(super) async fn client_prune_components(
    sock_path: &Path,
    keep: usize,
) -> std::result::Result<PruneReport, ControlComponentError> {
    let payload = serde_json::to_vec(&PruneComponentsRequest { keep })
        .context("failed to encode POST /components/prune request")
        .map_err(|e| ControlComponentError::Component(ComponentError::Other(e)))?;
    let body = send_component_request(
        sock_path,
        "/components/prune",
        "application/json",
        Bytes::from(payload),
    )
    .await?;
    serde_json::from_slice(&body)
        .context("failed to decode control socket POST /components/prune JSON")
        .map_err(|e| ControlComponentError::Component(ComponentError::Other(e)))
}

pub(super) async fn client_import_components(
    sock_path: &Path,
    archive_bytes: Bytes,
) -> std::result::Result<Vec<ImportedComponent>, ControlComponentError> {
    let body = send_component_request(
        sock_path,
        "/components/import",
        "application/octet-stream",
        archive_bytes,
    )
    .await?;
    serde_json::from_slice(&body)
        .context("failed to decode control socket POST /components/import JSON")
        .map_err(|e| ControlComponentError::Component(ComponentError::Other(e)))
}

enum FallbackReason {
    UnsupportedRoute,
    SocketDenied,
    DaemonStopped,
}

fn permission_hint(target_dir: &Path, action: &str, reason: FallbackReason) -> anyhow::Error {
    let user = system_user_name();
    let dir = target_dir.display();
    match reason {
        FallbackReason::UnsupportedRoute => anyhow::anyhow!(
            "permission denied writing {dir} (the running daemon does not support component management over control.sock yet). Restart the Kindling daemon after updating, or run: sudo -u {user} kindling system components {action}"
        ),
        FallbackReason::SocketDenied => anyhow::anyhow!(
            "permission denied writing {dir} (and the running daemon's control socket denied access). Restart the Kindling daemon after updating, or run: sudo -u {user} kindling system components {action}"
        ),
        FallbackReason::DaemonStopped => anyhow::anyhow!(
            "permission denied writing {dir}. Start the Kindling daemon, or for a system install run: sudo -u {user} kindling system components {action}"
        ),
    }
}

fn prefer_control_socket(paths: &Paths) -> bool {
    if paths.install_mode() == InstallMode::System {
        return true;
    }
    #[cfg(unix)]
    if nix::unistd::geteuid().is_root() {
        return true;
    }
    !paths.components_writable()
}

/// Ensures a component via `control.sock`, falling back to local disk.
#[allow(clippy::too_many_arguments)]
pub async fn ensure_component_cli(
    client: &Client,
    portal_url: &str,
    paths: &Paths,
    name: &str,
    version: &str,
    backend: &str,
    platform: &str,
    keyring: &ReleaseKeyring,
) -> std::result::Result<PathBuf, ComponentError> {
    let fallback = if prefer_control_socket(paths) {
        let sock = paths.control_sock_file();
        match client_install_component(&sock, name, version, backend).await {
            Ok(resp) => return Ok(resp.bin_path),
            Err(ControlComponentError::Forbidden(msg)) => {
                return Err(ComponentError::Other(anyhow::anyhow!("{msg}")));
            }
            Err(ControlComponentError::Component(err)) => return Err(err),
            Err(ControlComponentError::UnsupportedRoute) => FallbackReason::UnsupportedRoute,
            Err(ControlComponentError::Unreachable { permission_denied }) => {
                if permission_denied {
                    FallbackReason::SocketDenied
                } else {
                    FallbackReason::DaemonStopped
                }
            }
        }
    } else {
        FallbackReason::DaemonStopped
    };

    match ensure_with_config(
        client, portal_url, paths, name, version, backend, platform, keyring,
    )
    .await
    {
        Ok(bin) => Ok(bin),
        Err(ComponentError::Other(err)) if is_permission_denied(&err) => {
            Err(ComponentError::Other(permission_hint(
                &paths.component_dir(name),
                &format!("install {name}"),
                fallback,
            )))
        }
        Err(err) => Err(err),
    }
}

/// Prunes components via `control.sock`, falling back to local disk.
pub async fn prune_components_cli(paths: &Paths, keep: usize) -> Result<PruneReport> {
    let fallback = if prefer_control_socket(paths) {
        let sock = paths.control_sock_file();
        match client_prune_components(&sock, keep).await {
            Ok(report) => return Ok(report),
            Err(ControlComponentError::Forbidden(msg)) => anyhow::bail!("{msg}"),
            Err(ControlComponentError::Component(err)) => return Err(anyhow::anyhow!("{err}")),
            Err(ControlComponentError::UnsupportedRoute) => FallbackReason::UnsupportedRoute,
            Err(ControlComponentError::Unreachable { permission_denied }) => {
                if permission_denied {
                    FallbackReason::SocketDenied
                } else {
                    FallbackReason::DaemonStopped
                }
            }
        }
    } else {
        FallbackReason::DaemonStopped
    };

    match prune_components(paths, keep) {
        Ok(report) => Ok(report),
        Err(ComponentError::Other(err)) if is_permission_denied(&err) => {
            Err(permission_hint(&paths.components_dir(), "prune", fallback))
        }
        Err(err) => Err(anyhow::anyhow!("{err}")),
    }
}

/// Imports a bundle via `control.sock`, falling back to local disk.
pub async fn import_components_cli(
    bundle_path: &Path,
    paths: &Paths,
    keyring: &ReleaseKeyring,
) -> Result<Vec<ImportedComponent>> {
    let bundle_bytes = fs::read(bundle_path)
        .with_context(|| format!("failed to read component bundle {}", bundle_path.display()))?;
    let fallback = if prefer_control_socket(paths) {
        let sock = paths.control_sock_file();
        match client_import_components(&sock, Bytes::from(bundle_bytes.clone())).await {
            Ok(imported) => return Ok(imported),
            Err(ControlComponentError::Forbidden(msg)) => anyhow::bail!("{msg}"),
            Err(ControlComponentError::Component(err)) => return Err(anyhow::anyhow!("{err}")),
            Err(ControlComponentError::UnsupportedRoute) => FallbackReason::UnsupportedRoute,
            Err(ControlComponentError::Unreachable { permission_denied }) => {
                if permission_denied {
                    FallbackReason::SocketDenied
                } else {
                    FallbackReason::DaemonStopped
                }
            }
        }
    } else {
        FallbackReason::DaemonStopped
    };

    match import_components_from_bytes(&bundle_bytes, paths, keyring) {
        Ok(imported) => Ok(imported),
        Err(ComponentError::Other(err)) if is_permission_denied(&err) => Err(permission_hint(
            &paths.components_dir(),
            &format!("import {}", bundle_path.display()),
            fallback,
        )),
        Err(err) => Err(anyhow::anyhow!("{err}")),
    }
}
