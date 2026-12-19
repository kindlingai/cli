use crate::DAEMON_VERSION;
use crate::guard::{MIN_TESSERAX_LIVE_VERSION, tesserax_supports_live};
use crate::install_origin::detect_install_origin;
use crate::ipc;
use crate::link::ActiveLink;
use crate::local_state::{
    LocalInstance, generate_instance_id, is_linked, load_or_default_local_config, recipe_workload,
    save_local_config, validate_standalone_bind,
};
use crate::machine::MachineProbe;
use crate::models_cli::HfTokenStatus;
use crate::paths::{InstallMode, Paths};
use crate::proto::{
    DesiredSettings, FetchProgress, InstanceKnobs, InstanceReason, InstanceState, LinkPrompt,
    MachineInventory,
};
use crate::recipe::{effective_model_name, is_valid_model_name, validate_knobs, validate_recipe};
use crate::supervisor::Supervisor;
use anyhow::{Context, Result, bail};
use bytes::Bytes;
use http::header::CONTENT_TYPE;
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Incoming;
use hyper::server::conn::http1 as server_http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::convert::Infallible;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::{Mutex, Notify, watch};

const MAX_CONTROL_BODY_BYTES: usize = 2 * 1024 * 1024;

pub const PORTAL_MANAGED_MESSAGE: &str = "This machine is linked to Kindling Portal. Run `kindling auth login` to manage Portal instances from the CLI, manage them in the Portal web UI, or run `kindling serve <model>` in the foreground without `-d` for an unmanaged local session.";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ControlInstanceView {
    pub instance_id: String,
    #[serde(default)]
    pub model_name: String,
    #[serde(default)]
    pub catalog_id: String,
    #[serde(default)]
    pub workload: String,
    pub start_seq: u64,
    pub state: InstanceState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<InstanceReason>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress: Option<FetchProgress>,
    pub resident_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub load_seconds: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub need_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ControlStatusResponse {
    pub mode: String,
    pub linked: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine_id: Option<String>,
    pub pid: u32,
    pub daemon_version: String,
    pub tesserax_version: String,
    pub install_origin: String,
    pub machine: MachineInventory,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hardware_status: Option<String>,
    pub settings: DesiredSettings,
    pub instances: Vec<ControlInstanceView>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub link: Option<LinkPrompt>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AddInstanceRequest {
    #[serde(default)]
    pub id: Option<String>,
    pub model_name: String,
    #[serde(default)]
    pub recipe_source: Option<String>,
    pub recipe_toml: String,
    /// Derived from the recipe's `[serve].task` when absent.
    #[serde(default)]
    pub workload: Option<String>,
    #[serde(default)]
    pub profile: Option<String>,
    #[serde(default)]
    pub budget_bytes: Option<u64>,
    #[serde(default)]
    pub disk_bytes: Option<u64>,
    #[serde(default)]
    pub gated: bool,
    #[serde(default)]
    pub knobs: InstanceKnobs,
    #[serde(default)]
    pub bind: Option<String>,
    #[serde(default)]
    pub port: Option<u16>,
    #[serde(default)]
    pub p2p: Option<bool>,
    #[serde(default)]
    pub p2p_seed: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoveInstancesResponse {
    pub removed: Vec<LocalInstance>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StopAllResponse {
    pub stopped: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SetHfTokenRequest {
    pub token: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClearHfTokenResponse {
    pub removed: bool,
    pub path: PathBuf,
}

#[derive(Debug)]
pub enum ControlHfTokenError {
    /// Daemon is running and explicitly rejected our peer credentials (HTTP 403).
    Forbidden(String),
    /// Connected daemon does not implement `/hf-token` yet (HTTP 404).
    Unsupported,
    /// Could not connect to `control.sock` (daemon stopped or OS denied socket access).
    Unreachable {
        permission_denied: bool,
        message: String,
    },
    /// Daemon accepted the connection but returned another error.
    Failed(anyhow::Error),
}

#[derive(Debug, Clone, Deserialize)]
struct ControlErrorBody {
    pub error: String,
    #[serde(default)]
    pub message: Option<String>,
}

#[derive(Clone)]
pub struct ControlContext {
    pub paths: Paths,
    pub probe: MachineProbe,
    pub tesserax_version: String,
    pub supervisor: Arc<Supervisor>,
    pub active_link: ActiveLink,
    pub local_reload: Arc<Notify>,
    pub shutdown_tx: watch::Sender<bool>,
    pub state_lock: Arc<Mutex<()>>,
}

impl ControlContext {
    pub fn new(
        paths: Paths,
        probe: MachineProbe,
        tesserax_version: String,
        supervisor: Arc<Supervisor>,
        active_link: ActiveLink,
        local_reload: Arc<Notify>,
        shutdown_tx: watch::Sender<bool>,
    ) -> Self {
        Self {
            paths,
            probe,
            tesserax_version,
            supervisor,
            active_link,
            local_reload,
            shutdown_tx,
            state_lock: Arc::new(Mutex::new(())),
        }
    }
}

/// Runs the HTTP/JSON control server on the local control channel for `<state>/control.sock`
/// (a Unix socket, or a named pipe derived from that path on Windows).
pub async fn run_control_server(ctx: ControlContext, mut shutdown: watch::Receiver<bool>) {
    let sock_path = ctx.paths.control_sock_file();
    if let Some(parent) = sock_path.parent()
        && let Err(err) = fs::create_dir_all(parent)
    {
        eprintln!(
            "kindling: failed to create parent dir for {}: {err}",
            sock_path.display()
        );
        return;
    }

    let mode = match ctx.paths.install_mode() {
        // System installs enforce kernel-verified peer credentials on accept so local
        // administrators and service-group members can talk to the daemon without sudo,
        // while unauthorized local users receive HTTP 403.
        InstallMode::System => 0o666,
        InstallMode::User => 0o600,
    };
    let mut listener = match ipc::Listener::bind(&sock_path, mode) {
        Ok(l) => l,
        Err(err) => {
            eprintln!(
                "kindling: failed to bind control socket {}: {err}",
                sock_path.display()
            );
            return;
        }
    };

    loop {
        if *shutdown.borrow() {
            break;
        }
        tokio::select! {
            accept_res = listener.accept() => {
                let Ok(stream) = accept_res else {
                    continue;
                };
                let peer_authorized = is_stream_peer_authorized(&stream, ctx.paths.install_mode());
                let ctx_conn = ctx.clone();
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let svc = service_fn(move |req| {
                        let c = ctx_conn.clone();
                        async move {
                            Ok::<_, Infallible>(
                                handle_control_request(c, req, peer_authorized).await,
                            )
                        }
                    });
                    let _ = server_http1::Builder::new()
                        .serve_connection(io, svc)
                        .await;
                });
            }
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
        }
    }

    #[cfg(unix)]
    let _ = fs::remove_file(&sock_path);
}

#[cfg(unix)]
fn allowed_system_group_names() -> Vec<&'static str> {
    let svc = crate::paths::system_user_name();
    #[cfg(target_os = "macos")]
    {
        vec![svc, "admin"]
    }
    #[cfg(target_os = "linux")]
    {
        vec![svc, "sudo", "wheel"]
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        vec![svc, "wheel"]
    }
}

#[cfg(unix)]
fn is_peer_authorized_system(
    peer_uid: u32,
    peer_gid: u32,
    daemon_uid: u32,
    peer_name: Option<&str>,
    peer_gids: &[u32],
    allowed_gids: &[u32],
    allowed_members: &[String],
) -> bool {
    if peer_uid == 0 || peer_uid == daemon_uid {
        return true;
    }
    if allowed_gids.contains(&peer_gid) {
        return true;
    }
    if peer_gids.iter().any(|g| allowed_gids.contains(g)) {
        return true;
    }
    if let Some(name) = peer_name
        && allowed_members.iter().any(|m| m == name)
    {
        return true;
    }
    false
}

#[cfg(unix)]
fn user_group_ids(user: &nix::unistd::User) -> Vec<u32> {
    use std::ffi::CString;

    #[cfg(target_os = "macos")]
    type GidElem = libc::c_int;
    #[cfg(not(target_os = "macos"))]
    type GidElem = libc::gid_t;

    #[cfg(target_os = "macos")]
    fn gid_elem_from_u32(gid: u32) -> GidElem {
        gid as libc::c_int
    }
    #[cfg(not(target_os = "macos"))]
    fn gid_elem_from_u32(gid: u32) -> GidElem {
        gid
    }

    #[cfg(target_os = "macos")]
    fn gid_elem_to_u32(gid: GidElem) -> u32 {
        gid as u32
    }
    #[cfg(not(target_os = "macos"))]
    fn gid_elem_to_u32(gid: GidElem) -> u32 {
        gid
    }

    let Ok(cname) = CString::new(user.name.as_str()) else {
        return Vec::new();
    };
    let base_gid = gid_elem_from_u32(user.gid.as_raw());
    let mut ngroups: libc::c_int = 64;
    for _ in 0..4 {
        let cap = ngroups as usize;
        let mut buf: Vec<GidElem> = vec![0; cap];
        // SAFETY: `cname` is NUL-terminated, `buf` holds `ngroups` elements, and
        // `getgrouplist` writes at most `ngroups` elements and updates `ngroups`.
        let rc =
            unsafe { libc::getgrouplist(cname.as_ptr(), base_gid, buf.as_mut_ptr(), &mut ngroups) };
        if rc >= 0 {
            let count = (ngroups.max(0) as usize).min(buf.len());
            return buf[..count].iter().copied().map(gid_elem_to_u32).collect();
        }
        let next = ngroups.max((cap as libc::c_int).saturating_mul(2));
        if next <= 0 || next > 65_536 {
            break;
        }
        ngroups = next;
    }
    Vec::new()
}

#[cfg(unix)]
fn is_stream_peer_authorized(stream: &ipc::ServerStream, mode: InstallMode) -> bool {
    use nix::unistd::{Group, Uid, User, geteuid};

    let Ok(cred) = stream.peer_cred() else {
        return false;
    };
    let peer_uid = cred.uid();
    let peer_gid = cred.gid();
    let daemon_uid = geteuid().as_raw();

    if mode == InstallMode::User {
        return peer_uid == daemon_uid || peer_uid == 0;
    }
    if peer_uid == 0 || peer_uid == daemon_uid {
        return true;
    }

    let mut allowed_gids = Vec::new();
    let mut allowed_members = Vec::new();
    for group_name in allowed_system_group_names() {
        if let Ok(Some(group)) = Group::from_name(group_name) {
            allowed_gids.push(group.gid.as_raw());
            allowed_members.extend(group.mem);
        }
    }

    let user = User::from_uid(Uid::from_raw(peer_uid)).ok().flatten();
    let peer_name = user.as_ref().map(|u| u.name.as_str());
    let peer_gids = user.as_ref().map(user_group_ids).unwrap_or_default();

    is_peer_authorized_system(
        peer_uid,
        peer_gid,
        daemon_uid,
        peer_name,
        &peer_gids,
        &allowed_gids,
        &allowed_members,
    )
}

#[cfg(not(unix))]
fn is_stream_peer_authorized(_stream: &ipc::ServerStream, _mode: InstallMode) -> bool {
    true
}

async fn handle_control_request(
    ctx: ControlContext,
    req: Request<Incoming>,
    peer_authorized: bool,
) -> Response<Full<Bytes>> {
    if !peer_authorized {
        return json_response(
            StatusCode::FORBIDDEN,
            &json!({
                "error": "forbidden",
                "message": format!(
                    "permission denied connecting to kindling control socket; add your user to the {} group or run as a local administrator",
                    crate::paths::system_user_name()
                ),
            }),
        );
    }

    let method = req.method().clone();
    let path = req.uri().path().to_string();

    if method == Method::GET && path == "/status" {
        let status = build_control_status(&ctx).await;
        return json_response(StatusCode::OK, &status);
    }

    if method == Method::GET && path == "/instances" {
        let instances = collect_instance_views(&ctx.supervisor).await;
        return json_response(StatusCode::OK, &instances);
    }

    if method == Method::POST && path == "/instances" {
        if is_linked(&ctx.paths) {
            return json_response(
                StatusCode::CONFLICT,
                &json!({
                    "error": "portal_managed",
                    "message": PORTAL_MANAGED_MESSAGE,
                }),
            );
        }

        let body = match Limited::new(req.into_body(), MAX_CONTROL_BODY_BYTES)
            .collect()
            .await
        {
            Ok(collected) => collected.to_bytes(),
            Err(_) => {
                return json_response(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    &json!({"error": "payload_too_large", "message": "request body exceeds 2 MiB limit"}),
                );
            }
        };

        let add_req: AddInstanceRequest = match serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(err) => {
                return json_response(
                    StatusCode::BAD_REQUEST,
                    &json!({"error": "invalid_json", "message": err.to_string()}),
                );
            }
        };

        crate::machine::use_engine(ctx.supervisor.tesserax_bin(), &ctx.paths).await;
        let validated = match validate_recipe(&add_req.recipe_toml) {
            Ok(v) => v,
            Err(err) => {
                return json_response(
                    StatusCode::BAD_REQUEST,
                    &json!({"error": "invalid_recipe", "message": err.to_string()}),
                );
            }
        };
        if let Err(err) = validate_knobs(&add_req.knobs) {
            return json_response(
                StatusCode::BAD_REQUEST,
                &json!({"error": "invalid_knobs", "message": err.to_string()}),
            );
        }
        let profile = add_req.profile.filter(|p| !p.trim().is_empty());
        if let Some(p) = &profile
            && !is_valid_model_name(p)
        {
            return json_response(
                StatusCode::BAD_REQUEST,
                &json!({"error": "invalid_profile", "message": "profile must match `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`"}),
            );
        }
        let workload = match add_req.workload {
            Some(w) => w,
            None => match recipe_workload(&add_req.recipe_toml, profile.as_deref()) {
                Ok(w) => w,
                Err(err) => {
                    return json_response(
                        StatusCode::BAD_REQUEST,
                        &json!({"error": "invalid_recipe", "message": err.to_string()}),
                    );
                }
            },
        };
        match validated.check_workload(&workload, profile.as_deref(), false) {
            Ok(true) if !tesserax_supports_live(&ctx.tesserax_version) => {
                return json_response(
                    StatusCode::BAD_REQUEST,
                    &json!({"error": "unsupported_tesserax", "message": format!(
                        "live recipes need tesserax {MIN_TESSERAX_LIVE_VERSION} or newer but {} is installed",
                        ctx.tesserax_version
                    )}),
                );
            }
            Ok(_) => {}
            Err(err) => {
                return json_response(
                    StatusCode::BAD_REQUEST,
                    &json!({"error": "invalid_recipe", "message": err.to_string()}),
                );
            }
        }

        let _guard = ctx.state_lock.lock().await;
        let mut cfg = match load_or_default_local_config(&ctx.paths) {
            Ok(c) => c,
            Err(err) => {
                return json_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &json!({"error": "local_state_read_failed", "message": err.to_string()}),
                );
            }
        };

        if let Some(bind) = add_req.bind.filter(|b| !b.trim().is_empty()) {
            cfg.settings.bind = bind;
        }
        if let Err(err) = validate_standalone_bind(&cfg.settings.bind) {
            return json_response(
                StatusCode::BAD_REQUEST,
                &json!({"error": "invalid_bind", "message": err.to_string()}),
            );
        }
        if let Some(port) = add_req.port
            && port > 0
        {
            cfg.settings.port = port;
        }
        if let Some(p2p) = add_req.p2p {
            cfg.settings.p2p = Some(p2p);
        }
        if let Some(p2p_seed) = add_req.p2p_seed {
            cfg.settings.p2p_seed = Some(p2p_seed);
        }
        if !cfg.settings.p2p_enabled() && validated.has_p2p_only_weights() {
            return json_response(
                StatusCode::BAD_REQUEST,
                &json!({
                    "error": "p2p_disabled",
                    "message": format!(
                        "`{}` is only available via peer-to-peer downloads, but peer-to-peer is disabled",
                        add_req.model_name
                    ),
                }),
            );
        }

        let id = add_req
            .id
            .filter(|s| crate::recipe::is_valid_instance_id(s))
            .unwrap_or_else(generate_instance_id);
        let fallback_desired = crate::proto::DesiredInstance {
            instance_id: id.clone(),
            start_seq: 1,
            catalog_id: add_req
                .recipe_source
                .clone()
                .unwrap_or_else(|| add_req.model_name.clone()),
            revision: 1,
            workload: workload.clone(),
            profile: profile.clone(),
            gated: add_req.gated,
            recipe_toml: add_req.recipe_toml.clone(),
            budget_bytes: add_req.budget_bytes.unwrap_or(0),
            disk_bytes: add_req.disk_bytes.unwrap_or(0),
            min_tesserax: None,
            knobs: add_req.knobs.clone(),
            cluster: None,
        };
        let model_name = if add_req.model_name.trim().is_empty() {
            effective_model_name(&fallback_desired, &validated)
        } else {
            add_req.model_name.clone()
        };

        let created = cfg.upsert_instance(LocalInstance {
            id,
            model_name,
            recipe_source: add_req.recipe_source,
            recipe_toml: add_req.recipe_toml,
            workload,
            profile,
            budget_bytes: add_req.budget_bytes.unwrap_or(0),
            disk_bytes: add_req.disk_bytes.unwrap_or(0),
            gated: add_req.gated,
            start_seq: 1,
            knobs: add_req.knobs,
        });

        if let Err(err) = save_local_config(&ctx.paths, &cfg) {
            return json_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &json!({"error": "local_state_write_failed", "message": err.to_string()}),
            );
        }

        let desired = cfg.to_desired_state(
            ctx.probe.inventory.device_memory_bytes,
            ctx.probe.inventory.shares_host_memory,
        );
        ctx.supervisor.apply_desired(desired).await;
        ctx.local_reload.notify_one();

        return json_response(StatusCode::CREATED, &created);
    }

    if method == Method::DELETE
        && let Some(raw_target) = path.strip_prefix("/instances/")
        && !raw_target.is_empty()
    {
        if is_linked(&ctx.paths) {
            return json_response(
                StatusCode::CONFLICT,
                &json!({
                    "error": "portal_managed",
                    "message": PORTAL_MANAGED_MESSAGE,
                }),
            );
        }

        let target = percent_decode(raw_target);
        let _guard = ctx.state_lock.lock().await;
        let mut cfg = match load_or_default_local_config(&ctx.paths) {
            Ok(c) => c,
            Err(err) => {
                return json_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &json!({"error": "local_state_read_failed", "message": err.to_string()}),
                );
            }
        };

        let removed = match cfg.remove_matching(&target) {
            Ok(r) => r,
            Err(err) => {
                return json_response(
                    StatusCode::BAD_REQUEST,
                    &json!({"error": "ambiguous_target", "message": err.to_string()}),
                );
            }
        };
        if removed.is_empty() {
            return json_response(
                StatusCode::NOT_FOUND,
                &json!({"error": "not_found", "message": format!("no local instance matches `{target}`")}),
            );
        }

        if let Err(err) = save_local_config(&ctx.paths, &cfg) {
            return json_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &json!({"error": "local_state_write_failed", "message": err.to_string()}),
            );
        }

        let desired = cfg.to_desired_state(
            ctx.probe.inventory.device_memory_bytes,
            ctx.probe.inventory.shares_host_memory,
        );
        ctx.supervisor.apply_desired(desired).await;
        ctx.local_reload.notify_one();

        return json_response(StatusCode::OK, &RemoveInstancesResponse { removed });
    }

    if method == Method::POST && path == "/stop-all" {
        if is_linked(&ctx.paths) {
            return json_response(
                StatusCode::CONFLICT,
                &json!({
                    "error": "portal_managed",
                    "message": PORTAL_MANAGED_MESSAGE,
                }),
            );
        }

        let _guard = ctx.state_lock.lock().await;
        let mut cfg = match load_or_default_local_config(&ctx.paths) {
            Ok(c) => c,
            Err(err) => {
                return json_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &json!({"error": "local_state_read_failed", "message": err.to_string()}),
                );
            }
        };
        let stopped = cfg.clear_instances();
        if let Err(err) = save_local_config(&ctx.paths, &cfg) {
            return json_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &json!({"error": "local_state_write_failed", "message": err.to_string()}),
            );
        }
        let desired = cfg.to_desired_state(
            ctx.probe.inventory.device_memory_bytes,
            ctx.probe.inventory.shares_host_memory,
        );
        ctx.supervisor.apply_desired(desired).await;
        ctx.local_reload.notify_one();

        return json_response(StatusCode::OK, &StopAllResponse { stopped });
    }

    if method == Method::GET && path == "/hf-token" {
        let status = crate::models_cli::hf_token_status(&ctx.paths);
        return json_response(StatusCode::OK, &status);
    }

    if method == Method::PUT && path == "/hf-token" {
        let body = match Limited::new(req.into_body(), 64 * 1024).collect().await {
            Ok(collected) => collected.to_bytes(),
            Err(_) => {
                return json_response(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    &json!({"error": "payload_too_large", "message": "request body exceeds 64 KiB limit"}),
                );
            }
        };
        let set_req: SetHfTokenRequest = match serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(err) => {
                return json_response(
                    StatusCode::BAD_REQUEST,
                    &json!({"error": "invalid_json", "message": err.to_string()}),
                );
            }
        };
        if set_req.token.trim().is_empty() {
            return json_response(
                StatusCode::BAD_REQUEST,
                &json!({"error": "invalid_token", "message": "Hugging Face token must not be empty"}),
            );
        }
        let _guard = ctx.state_lock.lock().await;
        if let Err(err) = crate::models_cli::set_hf_token(&ctx.paths, &set_req.token) {
            return json_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &json!({"error": "hf_token_write_failed", "message": err.to_string()}),
            );
        }
        let status = crate::models_cli::hf_token_status(&ctx.paths);
        drop(_guard);
        if is_linked(&ctx.paths) {
            if let Some(persisted) = crate::sync::load_persisted_desired(&ctx.paths) {
                ctx.supervisor.apply_desired(persisted.desired).await;
            }
        } else if let Ok(cfg) = load_or_default_local_config(&ctx.paths) {
            let desired = cfg.to_desired_state(
                ctx.probe.inventory.device_memory_bytes,
                ctx.probe.inventory.shares_host_memory,
            );
            ctx.supervisor.apply_desired(desired).await;
        }
        ctx.local_reload.notify_one();
        return json_response(StatusCode::OK, &status);
    }

    if method == Method::DELETE && path == "/hf-token" {
        let _guard = ctx.state_lock.lock().await;
        let removed = match crate::models_cli::clear_hf_token(&ctx.paths) {
            Ok(r) => r,
            Err(err) => {
                return json_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &json!({"error": "hf_token_clear_failed", "message": err.to_string()}),
                );
            }
        };
        drop(_guard);
        ctx.local_reload.notify_one();
        return json_response(
            StatusCode::OK,
            &ClearHfTokenResponse {
                removed,
                path: ctx.paths.hf_token_file(),
            },
        );
    }

    if method == Method::POST && path == "/reload" {
        ctx.local_reload.notify_one();
        return json_response(StatusCode::OK, &json!({"ok": true}));
    }

    if method == Method::POST && path == "/shutdown" {
        let _ = ctx.shutdown_tx.send(true);
        return json_response(StatusCode::OK, &json!({"ok": true}));
    }

    json_response(
        StatusCode::NOT_FOUND,
        &json!({"error": "not_found", "message": format!("unknown route {method} {path}")}),
    )
}

pub(crate) async fn collect_instance_views(supervisor: &Supervisor) -> Vec<ControlInstanceView> {
    supervisor
        .detailed_statuses()
        .await
        .into_iter()
        .map(|d| ControlInstanceView {
            instance_id: d.status.instance_id,
            model_name: d.model_name,
            catalog_id: d.catalog_id,
            workload: d.workload,
            start_seq: d.status.start_seq,
            state: d.status.state,
            reason: d.status.reason,
            progress: d.status.progress,
            resident_bytes: d.status.resident_bytes,
            load_seconds: d.status.load_seconds,
            need_bytes: d.status.need_bytes,
            port: d.port,
        })
        .collect()
}

async fn build_control_status(ctx: &ControlContext) -> ControlStatusResponse {
    let linked = is_linked(&ctx.paths);
    let machine_id = if linked {
        crate::paths::read_trimmed_secret(&ctx.paths.machine_id_file())
    } else {
        None
    };
    let link = if linked {
        None
    } else {
        ctx.active_link.read().await.clone()
    };
    ControlStatusResponse {
        mode: if linked {
            "portal".to_string()
        } else {
            "standalone".to_string()
        },
        linked,
        machine_id,
        pid: std::process::id(),
        daemon_version: DAEMON_VERSION.to_string(),
        tesserax_version: ctx.tesserax_version.clone(),
        install_origin: detect_install_origin(&ctx.paths).as_str().to_string(),
        machine: ctx.probe.inventory.clone(),
        hardware_status: if ctx.probe.supported {
            None
        } else {
            Some("unsupported_hardware".to_string())
        },
        settings: ctx.supervisor.settings().await,
        instances: collect_instance_views(&ctx.supervisor).await,
        link,
    }
}

fn json_response<T: Serialize>(status: StatusCode, val: &T) -> Response<Full<Bytes>> {
    let body = serde_json::to_vec(val).unwrap_or_else(|_| b"{}".to_vec());
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(body)))
        .unwrap_or_else(|_| Response::new(Full::new(Bytes::from_static(b"{}"))))
}

fn percent_encode_segment(input: &str) -> String {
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

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (from_hex(bytes[i + 1]), from_hex(bytes[i + 2]))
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

fn from_hex(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

async fn send_unix_json(
    sock_path: &Path,
    method: Method,
    path: &str,
    body: Option<Bytes>,
) -> Result<(StatusCode, Bytes)> {
    let stream = ipc::connect(sock_path).await.with_context(|| {
        format!(
            "cannot connect to kindling control socket {}; is the daemon running?",
            sock_path.display()
        )
    })?;
    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io)
        .await
        .context("control socket HTTP handshake failed")?;
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header(http::header::HOST, "localhost");
    if body.is_some() {
        builder = builder.header(CONTENT_TYPE, "application/json");
    }
    let req = builder
        .body(Full::new(body.unwrap_or_default()))
        .context("failed to build control socket HTTP request")?;

    let resp = sender
        .send_request(req)
        .await
        .context("control socket HTTP request failed")?;
    let status = resp.status();
    let resp_bytes = resp
        .into_body()
        .collect()
        .await
        .context("failed to read control socket response body")?
        .to_bytes();
    Ok((status, resp_bytes))
}

fn format_control_error(status: StatusCode, body: &[u8]) -> anyhow::Error {
    if let Ok(err) = serde_json::from_slice::<ControlErrorBody>(body) {
        if let Some(msg) = err.message {
            return anyhow::anyhow!("{msg}");
        }
        return anyhow::anyhow!("control API error ({}): {}", status.as_u16(), err.error);
    }
    anyhow::anyhow!(
        "control API returned HTTP {}: {}",
        status.as_u16(),
        String::from_utf8_lossy(body).trim()
    )
}

/// Returns true if the control socket accepts a connection right now.
pub async fn is_socket_reachable(sock_path: &Path) -> bool {
    ipc::connect(sock_path).await.is_ok()
}

pub async fn client_get_status(sock_path: &Path) -> Result<ControlStatusResponse> {
    let (status, body) = send_unix_json(sock_path, Method::GET, "/status", None).await?;
    if !status.is_success() {
        return Err(format_control_error(status, &body));
    }
    serde_json::from_slice(&body).context("failed to decode control socket /status JSON")
}

pub async fn client_get_instances(sock_path: &Path) -> Result<Vec<ControlInstanceView>> {
    let (status, body) = send_unix_json(sock_path, Method::GET, "/instances", None).await?;
    if !status.is_success() {
        return Err(format_control_error(status, &body));
    }
    serde_json::from_slice(&body).context("failed to decode control socket /instances JSON")
}

pub async fn client_add_instance(
    sock_path: &Path,
    req: &AddInstanceRequest,
) -> Result<LocalInstance> {
    let payload = Bytes::from(serde_json::to_vec(req)?);
    let (status, body) =
        send_unix_json(sock_path, Method::POST, "/instances", Some(payload)).await?;
    if !status.is_success() {
        return Err(format_control_error(status, &body));
    }
    serde_json::from_slice(&body).context("failed to decode control socket POST /instances JSON")
}

pub async fn client_delete_instance(sock_path: &Path, target: &str) -> Result<Vec<LocalInstance>> {
    let encoded = percent_encode_segment(target);
    let path = format!("/instances/{encoded}");
    let (status, body) = send_unix_json(sock_path, Method::DELETE, &path, None).await?;
    if !status.is_success() {
        return Err(format_control_error(status, &body));
    }
    let resp: RemoveInstancesResponse = serde_json::from_slice(&body)
        .context("failed to decode control socket DELETE /instances JSON")?;
    Ok(resp.removed)
}

pub async fn client_stop_all(sock_path: &Path) -> Result<usize> {
    let (status, body) = send_unix_json(sock_path, Method::POST, "/stop-all", None).await?;
    if !status.is_success() {
        return Err(format_control_error(status, &body));
    }
    let resp: StopAllResponse = serde_json::from_slice(&body)
        .context("failed to decode control socket POST /stop-all JSON")?;
    Ok(resp.stopped)
}

pub async fn client_shutdown(sock_path: &Path) -> Result<()> {
    let (status, body) = send_unix_json(sock_path, Method::POST, "/shutdown", None).await?;
    if !status.is_success() {
        return Err(format_control_error(status, &body));
    }
    Ok(())
}

pub async fn client_reload(sock_path: &Path) -> Result<()> {
    let (status, body) = send_unix_json(sock_path, Method::POST, "/reload", None).await?;
    if !status.is_success() {
        return Err(format_control_error(status, &body));
    }
    Ok(())
}

async fn send_hf_token_request(
    sock_path: &Path,
    method: Method,
    body: Option<Bytes>,
) -> std::result::Result<(StatusCode, Bytes), ControlHfTokenError> {
    let stream = match ipc::connect(sock_path).await {
        Ok(s) => s,
        Err(err) => {
            return Err(ControlHfTokenError::Unreachable {
                permission_denied: err.kind() == std::io::ErrorKind::PermissionDenied,
                message: format!(
                    "cannot connect to kindling control socket {}: {err}",
                    sock_path.display()
                ),
            });
        }
    };
    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io)
        .await
        .context("control socket HTTP handshake failed")
        .map_err(ControlHfTokenError::Failed)?;
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let mut builder = Request::builder()
        .method(method)
        .uri("/hf-token")
        .header(http::header::HOST, "localhost");
    if body.is_some() {
        builder = builder.header(CONTENT_TYPE, "application/json");
    }
    let req = builder
        .body(Full::new(body.unwrap_or_default()))
        .context("failed to build control socket HTTP request")
        .map_err(ControlHfTokenError::Failed)?;

    let resp = sender
        .send_request(req)
        .await
        .context("control socket HTTP request failed")
        .map_err(ControlHfTokenError::Failed)?;
    let status = resp.status();
    let resp_bytes = resp
        .into_body()
        .collect()
        .await
        .context("failed to read control socket response body")
        .map_err(ControlHfTokenError::Failed)?
        .to_bytes();

    if status == StatusCode::FORBIDDEN {
        return Err(ControlHfTokenError::Forbidden(
            format_control_error(status, &resp_bytes).to_string(),
        ));
    }
    if status == StatusCode::NOT_FOUND {
        return Err(ControlHfTokenError::Unsupported);
    }
    if !status.is_success() {
        return Err(ControlHfTokenError::Failed(format_control_error(
            status,
            &resp_bytes,
        )));
    }
    Ok((status, resp_bytes))
}

pub async fn client_get_hf_token_status(
    sock_path: &Path,
) -> std::result::Result<HfTokenStatus, ControlHfTokenError> {
    let (_, body) = send_hf_token_request(sock_path, Method::GET, None).await?;
    serde_json::from_slice(&body)
        .context("failed to decode control socket GET /hf-token JSON")
        .map_err(ControlHfTokenError::Failed)
}

pub async fn client_set_hf_token(
    sock_path: &Path,
    token: &str,
) -> std::result::Result<HfTokenStatus, ControlHfTokenError> {
    let payload = serde_json::to_vec(&SetHfTokenRequest {
        token: token.to_string(),
    })
    .context("failed to encode PUT /hf-token request")
    .map_err(ControlHfTokenError::Failed)?;
    let (_, body) =
        send_hf_token_request(sock_path, Method::PUT, Some(Bytes::from(payload))).await?;
    serde_json::from_slice(&body)
        .context("failed to decode control socket PUT /hf-token JSON")
        .map_err(ControlHfTokenError::Failed)
}

pub async fn client_clear_hf_token(
    sock_path: &Path,
) -> std::result::Result<ClearHfTokenResponse, ControlHfTokenError> {
    let (_, body) = send_hf_token_request(sock_path, Method::DELETE, None).await?;
    serde_json::from_slice(&body)
        .context("failed to decode control socket DELETE /hf-token JSON")
        .map_err(ControlHfTokenError::Failed)
}

/// Ensures `target` is rejected cleanly if empty.
pub fn validate_non_empty_target(target: &str) -> Result<&str> {
    let trimmed = target.trim();
    if trimmed.is_empty() {
        bail!("target must not be empty");
    }
    Ok(trimmed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::local_state::load_local_config;
    use crate::metrics::MetricsStore;
    use crate::proto::{GIB, MachineInventory};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::sync::RwLock;

    static COUNTER: AtomicUsize = AtomicUsize::new(0);

    fn temp_paths(label: &str, mode: InstallMode) -> (PathBuf, Paths) {
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        // Keep path short for macOS/Linux sun_path 104-byte limit.
        let dir = std::env::temp_dir().join(format!("kd-ctl-{label}-{}-{n}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let paths = Paths::with_root(dir.clone(), mode);
        paths.ensure_layout().unwrap();
        (dir, paths)
    }

    fn dummy_probe() -> MachineProbe {
        MachineProbe {
            inventory: MachineInventory {
                hostname: "test-host".to_string(),
                os: "linux".to_string(),
                arch: "x86_64".to_string(),
                device: "Test GPU".to_string(),
                backend: "cuda".to_string(),
                device_arch: "sm_90".to_string(),
                driver: "580.0".to_string(),
                shares_host_memory: false,
                device_memory_bytes: 32 * GIB,
                host_memory_bytes: 64 * GIB,
            },
            device_free_bytes: Some(30 * GIB),
            host_available_bytes: 60 * GIB,
            supported: false, // keep supervisor from trying to execute nonexistent tesserax binary
        }
    }

    fn sample_recipe(name: &str) -> String {
        format!(
            "name = \"{name}\"\n\n[weights]\nhf = \"kindlingai/{name}@0123456789abcdef0123456789abcdef01234567\"\n\n[serve]\ntask = \"generate\"\nserved_model_name = \"{name}\"\n"
        )
    }

    #[tokio::test]
    async fn control_socket_status_post_delete_stop_all_and_permissions() {
        let (dir, paths) = temp_paths("crud", InstallMode::User);
        let probe = dummy_probe();
        let metrics = MetricsStore::new();
        let supervisor = Supervisor::new(
            paths.clone(),
            dir.join("nonexistent-tesserax"),
            "0.6.11".to_string(),
            false,
            probe.inventory.device_memory_bytes,
            probe.inventory.shares_host_memory,
            metrics,
        );
        let active_link: ActiveLink = Arc::new(RwLock::new(None));
        let local_reload = Arc::new(Notify::new());
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let ctx = ControlContext::new(
            paths.clone(),
            probe,
            "0.6.11".to_string(),
            Arc::clone(&supervisor),
            active_link,
            local_reload,
            shutdown_tx.clone(),
        );
        let server = tokio::spawn(run_control_server(ctx, shutdown_rx));

        let sock = paths.control_sock_file();
        for _ in 0..50 {
            if is_socket_reachable(&sock).await {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(is_socket_reachable(&sock).await);

        // User mode socket must be 0600.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&sock).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        // GET /status
        let status = client_get_status(&sock).await.unwrap();
        assert_eq!(status.mode, "standalone");
        assert!(!status.linked);
        assert!(status.instances.is_empty());

        // POST /instances
        let mut request = AddInstanceRequest {
            id: Some("aaaa1111bbbb".to_string()),
            model_name: "demo-llm".to_string(),
            recipe_source: Some("demo-recipe".to_string()),
            recipe_toml: sample_recipe("demo-llm"),
            workload: Some("llm".to_string()),
            profile: None,
            budget_bytes: None,
            disk_bytes: None,
            gated: false,
            knobs: InstanceKnobs::default(),
            bind: Some("0.0.0.0".to_string()),
            port: Some(8091),
            p2p: None,
            p2p_seed: None,
        };
        let err = client_add_instance(&sock, &request).await.unwrap_err();
        assert!(err.to_string().contains("--host 127.0.0.1"));
        assert!(load_local_config(&paths).unwrap().is_none());

        request.bind = None;
        let added = client_add_instance(&sock, &request).await.unwrap();
        assert_eq!(added.id, "aaaa1111bbbb");
        assert_eq!(added.model_name, "demo-llm");

        // local.toml must persist the new instance and port setting.
        let cfg = load_local_config(&paths).unwrap().unwrap();
        assert_eq!(cfg.settings.port, 8091);
        assert_eq!(cfg.instances.len(), 1);

        // GET /instances shows it.
        let instances = client_get_instances(&sock).await.unwrap();
        assert_eq!(instances.len(), 1);
        assert_eq!(instances[0].instance_id, "aaaa1111bbbb");
        assert_eq!(instances[0].model_name, "demo-llm");

        // DELETE /instances/:id removes it.
        let removed = client_delete_instance(&sock, "demo-llm").await.unwrap();
        assert_eq!(removed.len(), 1);
        assert_eq!(removed[0].id, "aaaa1111bbbb");
        assert!(
            load_local_config(&paths)
                .unwrap()
                .unwrap()
                .instances
                .is_empty()
        );

        // A profile is persisted, validated against the recipe, and sets the derived workload.
        let profiled_recipe = format!(
            "{}\n[profile.fast.serve]\ntask = \"embed\"\n",
            sample_recipe("prof-model")
        );
        let profiled = |profile: &str| AddInstanceRequest {
            id: Some("dddd1111eeee".to_string()),
            model_name: "prof-model".to_string(),
            recipe_source: None,
            recipe_toml: profiled_recipe.clone(),
            workload: None,
            profile: Some(profile.to_string()),
            budget_bytes: Some(4 * GIB),
            disk_bytes: None,
            gated: false,
            knobs: InstanceKnobs::default(),
            bind: None,
            port: None,
            p2p: None,
            p2p_seed: None,
        };
        let err = client_add_instance(&sock, &profiled("missing"))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("no profile `missing`"), "{err}");
        assert!(client_get_instances(&sock).await.unwrap().is_empty());
        client_add_instance(&sock, &profiled("fast")).await.unwrap();
        let cfg = load_local_config(&paths).unwrap().unwrap();
        assert_eq!(cfg.instances[0].profile.as_deref(), Some("fast"));
        assert_eq!(cfg.instances[0].workload, "embed");
        assert_eq!(cfg.instances[0].budget_bytes, 4 * GIB);
        client_delete_instance(&sock, "prof-model").await.unwrap();

        // Add two instances and test POST /stop-all.
        client_add_instance(
            &sock,
            &AddInstanceRequest {
                id: Some("bbbb1111cccc".to_string()),
                model_name: "model-a".to_string(),
                recipe_source: None,
                recipe_toml: sample_recipe("model-a"),
                workload: None,
                profile: None,
                budget_bytes: None,
                disk_bytes: None,
                gated: false,
                knobs: InstanceKnobs::default(),
                bind: None,
                port: None,
                p2p: None,
                p2p_seed: None,
            },
        )
        .await
        .unwrap();
        client_add_instance(
            &sock,
            &AddInstanceRequest {
                id: Some("cccc1111dddd".to_string()),
                model_name: "model-b".to_string(),
                recipe_source: None,
                recipe_toml: sample_recipe("model-b"),
                workload: None,
                profile: None,
                budget_bytes: None,
                disk_bytes: None,
                gated: false,
                knobs: InstanceKnobs::default(),
                bind: None,
                port: None,
                p2p: None,
                p2p_seed: None,
            },
        )
        .await
        .unwrap();
        let stopped = client_stop_all(&sock).await.unwrap();
        assert_eq!(stopped, 2);
        assert!(client_get_instances(&sock).await.unwrap().is_empty());

        // Once <state>/token exists (linked mode), POST /instances must fail with portal_managed.
        fs::write(paths.token_file(), "kdm_linked_token\n").unwrap();
        let err = client_add_instance(
            &sock,
            &AddInstanceRequest {
                id: None,
                model_name: "blocked".to_string(),
                recipe_source: None,
                recipe_toml: sample_recipe("blocked"),
                workload: None,
                profile: None,
                budget_bytes: None,
                disk_bytes: None,
                gated: false,
                knobs: InstanceKnobs::default(),
                bind: None,
                port: None,
                p2p: None,
                p2p_seed: None,
            },
        )
        .await
        .unwrap_err();
        assert!(
            err.to_string().contains("Portal"),
            "expected Portal error, got: {err}"
        );

        // GET/PUT/DELETE /hf-token round-trip through the daemon (works even when linked).
        let hf0 = client_get_hf_token_status(&sock).await.unwrap();
        assert!(!hf0.configured);
        let hf_set = client_set_hf_token(&sock, "hf_control_secret_9876543210")
            .await
            .unwrap();
        assert!(hf_set.configured);
        assert_eq!(hf_set.path, paths.hf_token_file());
        assert!(
            !hf_set
                .preview
                .as_deref()
                .unwrap_or("")
                .contains("9876543210")
        );
        let hf1 = client_get_hf_token_status(&sock).await.unwrap();
        assert!(hf1.configured);
        let hf_cleared = client_clear_hf_token(&sock).await.unwrap();
        assert!(hf_cleared.removed);
        let hf_cleared_again = client_clear_hf_token(&sock).await.unwrap();
        assert!(!hf_cleared_again.removed);
        assert!(!client_get_hf_token_status(&sock).await.unwrap().configured);

        let _ = shutdown_tx.send(true);
        let _ = server.await;
        assert!(
            !sock.exists(),
            "control.sock must be cleaned up on shutdown"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn system_mode_socket_uses_peer_cred_auth_and_0666_mode() {
        let (dir, paths) = temp_paths("sysperm", InstallMode::System);
        let probe = dummy_probe();
        let supervisor = Supervisor::new(
            paths.clone(),
            dir.join("nonexistent-tesserax"),
            "0.6.11".to_string(),
            false,
            probe.inventory.device_memory_bytes,
            probe.inventory.shares_host_memory,
            MetricsStore::new(),
        );
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let ctx = ControlContext::new(
            paths.clone(),
            probe,
            "0.6.11".to_string(),
            supervisor,
            Arc::new(RwLock::new(None)),
            Arc::new(Notify::new()),
            shutdown_tx.clone(),
        );
        let server = tokio::spawn(run_control_server(ctx, shutdown_rx));
        let sock = paths.control_sock_file();
        for _ in 0..50 {
            if is_socket_reachable(&sock).await {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&sock).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o666);
        }

        // Current process matches daemon UID, so peer-cred authorization allows requests.
        let hf = client_get_hf_token_status(&sock).await.unwrap();
        assert!(!hf.configured);

        let _ = shutdown_tx.send(true);
        let _ = server.await;
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn peer_cred_system_authorization_rules() {
        let allowed_gids = [350, 80]; // e.g., _kindling and admin
        let allowed_members = vec!["alice".to_string()];

        // Root and daemon user are always authorized.
        assert!(is_peer_authorized_system(
            0,
            0,
            350,
            Some("root"),
            &[0],
            &allowed_gids,
            &allowed_members
        ));
        assert!(is_peer_authorized_system(
            350,
            350,
            350,
            Some("_kindling"),
            &[350],
            &allowed_gids,
            &allowed_members
        ));
        // Primary GID match.
        assert!(is_peer_authorized_system(
            501,
            350,
            350,
            Some("bob"),
            &[350],
            &allowed_gids,
            &allowed_members
        ));
        // Supplementary GID match (e.g. admin / sudo / wheel / kindling).
        assert!(is_peer_authorized_system(
            501,
            20,
            350,
            Some("bob"),
            &[20, 80],
            &allowed_gids,
            &allowed_members
        ));
        // Group member name match.
        assert!(is_peer_authorized_system(
            502,
            20,
            350,
            Some("alice"),
            &[20],
            &allowed_gids,
            &allowed_members
        ));
        // Unprivileged user not in any allowed group is rejected.
        assert!(!is_peer_authorized_system(
            503,
            20,
            350,
            Some("guest"),
            &[20, 12],
            &allowed_gids,
            &allowed_members
        ));
    }
}
