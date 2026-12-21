use super::*;
pub(super) async fn send_unix_json(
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

pub(super) fn format_control_error(status: StatusCode, body: &[u8]) -> anyhow::Error {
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

/// True if the control socket accepts a connection now.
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

pub(super) enum ControlTransportError {
    Unreachable {
        permission_denied: bool,
        message: String,
    },
    Failed(anyhow::Error),
}

pub(super) async fn send_control_raw(
    sock_path: &Path,
    method: Method,
    uri: &str,
    content_type: Option<&str>,
    body: Option<Bytes>,
) -> std::result::Result<(StatusCode, Bytes), ControlTransportError> {
    let stream = match ipc::connect(sock_path).await {
        Ok(s) => s,
        Err(err) => {
            return Err(ControlTransportError::Unreachable {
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
        .map_err(ControlTransportError::Failed)?;
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header(http::header::HOST, "localhost");
    if let Some(ct) = content_type {
        builder = builder.header(CONTENT_TYPE, ct);
    }
    let req = builder
        .body(Full::new(body.unwrap_or_default()))
        .context("failed to build control socket HTTP request")
        .map_err(ControlTransportError::Failed)?;

    let resp = sender
        .send_request(req)
        .await
        .context("control socket HTTP request failed")
        .map_err(ControlTransportError::Failed)?;
    let status = resp.status();
    let resp_bytes = resp
        .into_body()
        .collect()
        .await
        .context("failed to read control socket response body")
        .map_err(ControlTransportError::Failed)?
        .to_bytes();
    Ok((status, resp_bytes))
}

async fn send_hf_token_request(
    sock_path: &Path,
    method: Method,
    body: Option<Bytes>,
) -> std::result::Result<(StatusCode, Bytes), ControlHfTokenError> {
    let ct = body.as_ref().map(|_| "application/json");
    let (status, resp_bytes) = match send_control_raw(sock_path, method, "/hf-token", ct, body)
        .await
    {
        Ok(pair) => pair,
        Err(ControlTransportError::Unreachable {
            permission_denied,
            message,
        }) => {
            return Err(ControlHfTokenError::Unreachable {
                permission_denied,
                message,
            });
        }
        Err(ControlTransportError::Failed(err)) => return Err(ControlHfTokenError::Failed(err)),
    };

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

pub async fn get_token_status(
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
