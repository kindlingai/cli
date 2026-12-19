use super::*;

pub(super) fn local_target(ep: &Upstream) -> Target {
    Target {
        authority: ep.authority.clone(),
        bearer: ep.bearer.clone(),
        instance_id: Some(ep.instance_id.clone()),
        in_flight: Some(Arc::clone(&ep.in_flight)),
        meter: ep.meter,
    }
}

pub(super) fn card_flag(ep: &Upstream, key: &str) -> bool {
    ep.model_card
        .as_ref()
        .and_then(|c| c.get(key))
        .and_then(Value::as_bool)
        == Some(true)
}

/// Voice uploads and deletions. Reads never match.
pub(super) fn is_voice_write(method: &Method, path: &str) -> bool {
    (path == "/v1/audio/voices" || path.starts_with("/v1/audio/voices/"))
        && !matches!(*method, Method::GET | Method::HEAD)
}

/// `conversation` flag decides. Older cards: live with `realtime`.
fn conversation_capable(ep: &Upstream) -> bool {
    match ep
        .model_card
        .as_ref()
        .and_then(|c| c.get("conversation"))
        .and_then(Value::as_bool)
    {
        Some(flag) => flag,
        None => ep.workload == "live" && card_flag(ep, "realtime"),
    }
}

/// Live models answer chat, plus speech if their card says.
pub(super) fn serves_route(ep: &Upstream, workload: &str, route_pattern: &str) -> bool {
    // Streaming diarizing transcribers also answer `/v1/diarize`.
    ep.workload == workload
        || (route_pattern == "/v1/diarize" && serves_diarize(ep))
        || (ep.workload == "live"
            && match workload {
                "llm" => true,
                "speech" => card_flag(ep, "speech"),
                _ => false,
            })
}

fn serves_diarize(ep: &Upstream) -> bool {
    ep.workload == "transcribe" && card_flag(ep, "realtime") && card_flag(ep, "diarize")
}

/// Whether the card's `routes` cover `path`, never reserved control paths.
pub(super) fn advertised_route(ep: &Upstream, path: &str) -> Option<String> {
    let routes = ep.model_card.as_ref()?.get("routes")?.as_array()?;
    for entry in routes {
        let Some(raw) = entry.as_str() else {
            continue;
        };
        let route = raw.trim_end_matches('/');
        if !is_safe_advertised_route(route) {
            continue;
        }
        // Exact path or a `/` sub-path.
        if path == route
            || path
                .strip_prefix(route)
                .is_some_and(|rest| rest.starts_with('/'))
        {
            return Some(route.to_string());
        }
    }
    None
}

fn is_safe_advertised_route(route: &str) -> bool {
    if !route.starts_with('/')
        || route.len() < 2
        || route.len() > 128
        || route.contains("..")
        || route.bytes().any(|b| !b.is_ascii_graphic())
    {
        return false;
    }
    !matches!(
        route,
        "/health" | "/metrics" | "/v1/models" | "/v1/realtime"
    ) && !route.starts_with("/v1/models/")
}

/// Healthy replica for `model` or the sole one, sticky-aware.
pub(super) fn resolve_local<'a>(
    candidates: &'a [Upstream],
    model: Option<&str>,
    health: &UpstreamHealth,
    affinity_key: Option<&str>,
    now: Instant,
) -> Option<&'a Upstream> {
    let first = candidates.first()?;
    match model {
        Some(m) => pick_upstream_with_health(candidates, m, health, &[], affinity_key, now),
        // No model: only if all share one name.
        None if candidates.iter().all(|c| c.model_name == first.model_name) => {
            pick_upstream_with_health(
                candidates,
                &first.model_name,
                health,
                &[],
                affinity_key,
                now,
            )
        }
        None => None,
    }
}

/// Rendezvous hash, so separate gateway pods rank replicas identically.
fn rendezvous_score(affinity_key: &str, instance_id: &str) -> u64 {
    let mut hasher = Sha256::new();
    hasher.update(affinity_key.as_bytes());
    hasher.update([0u8]);
    hasher.update(instance_id.as_bytes());
    let digest = hasher.finalize();
    u64::from_be_bytes([
        digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7],
    ])
}

/// Rendezvous or least-loaded healthy replica, else the soonest to recover.
pub(super) fn pick_upstream_with_health<'a>(
    candidates: &'a [Upstream],
    model: &str,
    health: &UpstreamHealth,
    excluded: &[String],
    affinity_key: Option<&str>,
    now: Instant,
) -> Option<&'a Upstream> {
    let eligible: Vec<&Upstream> = candidates
        .iter()
        .filter(|u| u.model_name == model && !excluded.iter().any(|e| e == &u.instance_id))
        .collect();
    if eligible.is_empty() {
        return None;
    }

    let mut healthy: Vec<&Upstream> = eligible
        .iter()
        .copied()
        .filter(|u| health.is_healthy(&u.instance_id, now))
        .collect();
    if !healthy.is_empty() {
        // Sticky: rendezvous with bounded load, else least in-flight.
        if healthy.len() > 1
            && healthy.iter().any(|u| u.sticky)
            && let Some(key) = affinity_key
        {
            let min_in_flight = healthy
                .iter()
                .map(|u| u.in_flight.load(Ordering::SeqCst))
                .min()?;
            let max_allowed = min_in_flight.saturating_add(STICKY_OVERLOAD_SKEW);
            healthy.sort_by(|a, b| {
                rendezvous_score(key, &b.instance_id)
                    .cmp(&rendezvous_score(key, &a.instance_id))
                    .then_with(|| a.instance_id.cmp(&b.instance_id))
            });
            if let Some(chosen) = healthy
                .iter()
                .copied()
                .find(|u| u.in_flight.load(Ordering::SeqCst) <= max_allowed)
            {
                return Some(chosen);
            }
            return healthy.first().copied();
        }
        return pick_least_in_flight(&healthy);
    }

    // All cooling down: fail open to the soonest to recover.
    let earliest = eligible
        .iter()
        .filter_map(|u| health.cooldown_until(&u.instance_id))
        .min();
    let soonest: Vec<&Upstream> = match earliest {
        Some(ts) => eligible
            .iter()
            .copied()
            .filter(|u| health.cooldown_until(&u.instance_id) == Some(ts))
            .collect(),
        None => eligible,
    };
    pick_least_in_flight(&soonest)
}

/// Affinity key: session headers, JSON fields, prompt prefix, then user.
pub(super) fn extract_affinity_key(
    route_pattern: &str,
    headers: &HeaderMap,
    json_body: Option<&Value>,
) -> Option<String> {
    // 1. Session headers.
    for hdr in [
        "x-session-id",
        "x-litellm-session-id",
        "x-prompt-cache-key",
        "x-affinity",
    ] {
        if let Some(val) = headers
            .get(hdr)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(format!("hdr:{val}"));
        }
    }

    // 2. Explicit JSON fields.
    let body = json_body?;
    for key in ["prompt_cache_key", "session_id"] {
        if let Some(val) = body
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(format!("key:{val}"));
        }
    }
    if let Some(val) = body
        .get("metadata")
        .and_then(|m| m.get("session_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(format!("key:{val}"));
    }

    // 3. Prompt prefix, on generation routes.
    if let Some(prefix) = extract_prompt_prefix_fingerprint(route_pattern, body) {
        return Some(prefix);
    }

    // 4. User identifier.
    if let Some(val) = body
        .get("user")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(format!("user:{val}"));
    }
    if let Some(val) = body
        .get("metadata")
        .and_then(|m| m.get("user_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(format!("user:{val}"));
    }

    None
}

fn push_capped(buf: &mut String, piece: &str) {
    if buf.len() >= AFFINITY_PREFIX_MAX_BYTES || piece.is_empty() {
        return;
    }
    let remaining = AFFINITY_PREFIX_MAX_BYTES - buf.len();
    if piece.len() <= remaining {
        buf.push_str(piece);
    } else {
        let mut end = remaining;
        while end > 0 && !piece.is_char_boundary(end) {
            end -= 1;
        }
        buf.push_str(&piece[..end]);
    }
}

fn push_value_capped(buf: &mut String, val: &Value) {
    if buf.len() >= AFFINITY_PREFIX_MAX_BYTES {
        return;
    }
    if let Some(s) = val.as_str() {
        push_capped(buf, s);
    } else if let Ok(s) = serde_json::to_string(val) {
        push_capped(buf, &s);
    }
}

/// Hashes system context and first turn, stable across follow-ups.
fn extract_prompt_prefix_fingerprint(route_pattern: &str, body: &Value) -> Option<String> {
    let mut prefix = String::new();
    match route_pattern {
        "/v1/chat/completions" => {
            let msgs = body.get("messages").and_then(Value::as_array)?;
            for msg in msgs {
                let role = msg.get("role").and_then(Value::as_str).unwrap_or("");
                push_capped(&mut prefix, role);
                push_capped(&mut prefix, ":");
                if let Some(content) = msg.get("content") {
                    push_value_capped(&mut prefix, content);
                }
                push_capped(&mut prefix, "\n");
                // Include leading system/developer prompts plus the first non-system turn.
                if !matches!(role, "system" | "developer") {
                    break;
                }
            }
        }
        "/v1/messages" => {
            if let Some(sys) = body.get("system") {
                push_capped(&mut prefix, "system:");
                push_value_capped(&mut prefix, sys);
                push_capped(&mut prefix, "\n");
            }
            if let Some(first) = body
                .get("messages")
                .and_then(Value::as_array)
                .and_then(|m| m.first())
            {
                push_value_capped(&mut prefix, first);
            }
        }
        "/v1/responses" => {
            if let Some(inst) = body.get("instructions") {
                push_capped(&mut prefix, "instructions:");
                push_value_capped(&mut prefix, inst);
                push_capped(&mut prefix, "\n");
            }
            if let Some(input) = body.get("input") {
                match input {
                    Value::Array(items) => {
                        if let Some(first) = items.first() {
                            push_value_capped(&mut prefix, first);
                        }
                    }
                    other => push_value_capped(&mut prefix, other),
                }
            }
        }
        "/v1/completions" => {
            if let Some(prompt) = body.get("prompt") {
                match prompt {
                    Value::Array(items) => {
                        if let Some(first) = items.first() {
                            push_value_capped(&mut prefix, first);
                        }
                    }
                    other => push_value_capped(&mut prefix, other),
                }
            }
        }
        _ => return None,
    }

    if prefix.trim().is_empty() {
        None
    } else {
        Some(format!("prefix:{route_pattern}:{prefix}"))
    }
}

fn pick_least_in_flight<'a>(pool: &[&'a Upstream]) -> Option<&'a Upstream> {
    let least = pool
        .iter()
        .map(|u| u.in_flight.load(Ordering::SeqCst))
        .min()?;
    let tied: Vec<&Upstream> = pool
        .iter()
        .copied()
        .filter(|u| u.in_flight.load(Ordering::SeqCst) == least)
        .collect();
    tied.choose(&mut rand::rng()).copied()
}

pub(super) async fn handle_realtime_request(
    ctx: ProxyContext,
    key_id: Option<String>,
    mut req: Request<ProxyBody>,
) -> Response<ProxyBody> {
    let is_ws_upgrade = req
        .headers()
        .get(UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
    if !is_ws_upgrade {
        return json_response(
            StatusCode::UPGRADE_REQUIRED,
            &json!({"error": "websocket upgrade required"}),
        );
    }

    // 1. If Origin is present, it must match the portal.
    if let Some(origin_val) = req.headers().get(ORIGIN) {
        let allowed = portal_origin();
        if origin_val.to_str().ok() != Some(allowed.as_str()) {
            return json_response(StatusCode::FORBIDDEN, &json!({"error": "forbidden origin"}));
        }
    }

    // 2. Pick a local endpoint. Conversations never get transcript-only models.
    let query = req.uri().query().unwrap_or("");
    let model = query_param(query, "model");
    let intent = query_param(query, "intent");
    let conversation = intent.as_deref() == Some("conversation");
    let candidates: Vec<Upstream> = ctx
        .route
        .endpoints()
        .await
        .into_iter()
        .filter(|ep| card_flag(ep, "realtime") && (!conversation || conversation_capable(ep)))
        .collect();

    if candidates.is_empty() {
        let error = if conversation {
            "no running conversation instance"
        } else {
            "no running realtime instance"
        };
        return json_response(StatusCode::SERVICE_UNAVAILABLE, &json!({ "error": error }));
    }

    // Without a model, prefer transcript-only models, the older default.
    let transcript_only: Vec<Upstream> = candidates
        .iter()
        .filter(|ep| !conversation_capable(ep))
        .cloned()
        .collect();
    let pool = if model.is_none()
        && intent.as_deref() == Some("transcription")
        && !transcript_only.is_empty()
    {
        &transcript_only
    } else {
        &candidates
    };
    let affinity_key = extract_affinity_key("/v1/realtime", req.headers(), None);
    let Some(chosen) = resolve_local(
        pool,
        model.as_deref(),
        &ctx.health,
        affinity_key.as_deref(),
        Instant::now(),
    )
    .cloned() else {
        return model_not_found_response(pool, &[]);
    };

    // 3. Build upstream WebSocket upgrade request.
    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/v1/realtime");
    // The engine routes origin-form targets on this direct connection.
    let rewritten_protocols = rewrite_ws_protocols(req.headers());
    let mut up_builder = Request::builder().method(Method::GET).uri(path_and_query);
    if let Some(headers) = up_builder.headers_mut() {
        for (name, val) in req.headers() {
            let lower = name.as_str();
            if lower.eq_ignore_ascii_case("authorization")
                || lower.eq_ignore_ascii_case("x-api-key")
                || lower.eq_ignore_ascii_case("host")
                || lower.eq_ignore_ascii_case("sec-websocket-protocol")
            {
                continue;
            }
            headers.append(name.clone(), val.clone());
        }
        if let Some(proto_val) = rewritten_protocols
            && let Ok(hv) = HeaderValue::from_str(&proto_val)
        {
            headers.insert(SEC_WEBSOCKET_PROTOCOL, hv);
        }
        if let Ok(host_val) = HeaderValue::from_str(&chosen.authority) {
            headers.insert(HOST, host_val);
        }
        if let Ok(auth_val) = HeaderValue::from_str(&format!("Bearer {}", chosen.bearer)) {
            headers.insert(AUTHORIZATION, auth_val);
        }
    }

    let Ok(upstream_req) = up_builder.body(full_body(Bytes::new())) else {
        return json_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &json!({"error": "failed to build upstream request"}),
        );
    };

    let client_upgrade = hyper::upgrade::on(&mut req);
    let start_instant = Instant::now();
    let req_start_epoch_ms = now_epoch_ms();
    if let Some(ref donate) = ctx.donate {
        donate.mark_busy();
    }
    let in_flight_guard = ctx
        .idle
        .begin()
        .count_upstream(Some(Arc::clone(&chosen.in_flight)));

    let connect_fut = TcpStream::connect(chosen.authority.as_str());
    let connect_res = if !ctx.retry_policy.connect_timeout.is_zero() {
        match tokio::time::timeout(ctx.retry_policy.connect_timeout, connect_fut).await {
            Ok(res) => res.ok(),
            Err(_) => None,
        }
    } else {
        connect_fut.await.ok()
    };
    let Some(stream) = connect_res else {
        ctx.health
            .record_failure(&chosen.instance_id, &ctx.retry_policy, Instant::now());
        drop(in_flight_guard);
        let elapsed = start_instant.elapsed().as_millis() as u64;
        if chosen.meter {
            ctx.metrics
                .end_request(
                    &chosen.instance_id,
                    "/v1/realtime",
                    502,
                    elapsed,
                    None,
                    key_id.as_deref(),
                    now_epoch_ms(),
                )
                .await;
        }
        return json_response(
            StatusCode::BAD_GATEWAY,
            &json!({"error": "upstream unavailable"}),
        );
    };

    let (mut sender, conn) = match hyper::client::conn::http1::handshake(TokioIo::new(stream)).await
    {
        Ok(pair) => pair,
        Err(_) => {
            ctx.health
                .record_failure(&chosen.instance_id, &ctx.retry_policy, Instant::now());
            drop(in_flight_guard);
            let elapsed = start_instant.elapsed().as_millis() as u64;
            if chosen.meter {
                ctx.metrics
                    .end_request(
                        &chosen.instance_id,
                        "/v1/realtime",
                        502,
                        elapsed,
                        None,
                        key_id.as_deref(),
                        now_epoch_ms(),
                    )
                    .await;
            }
            return json_response(
                StatusCode::BAD_GATEWAY,
                &json!({"error": "upstream handshake failed"}),
            );
        }
    };

    tokio::spawn(async move {
        let _ = conn.with_upgrades().await;
    });

    let mut upstream_resp = match sender.send_request(upstream_req).await {
        Ok(resp) => resp,
        Err(_) => {
            ctx.health
                .record_failure(&chosen.instance_id, &ctx.retry_policy, Instant::now());
            drop(in_flight_guard);
            let elapsed = start_instant.elapsed().as_millis() as u64;
            if chosen.meter {
                ctx.metrics
                    .end_request(
                        &chosen.instance_id,
                        "/v1/realtime",
                        502,
                        elapsed,
                        None,
                        key_id.as_deref(),
                        now_epoch_ms(),
                    )
                    .await;
            }
            return json_response(
                StatusCode::BAD_GATEWAY,
                &json!({"error": "upstream unavailable"}),
            );
        }
    };

    // 4. Non-101 relayed as normal response.
    let status = upstream_resp.status();
    if is_retryable_status(status) {
        ctx.health
            .record_failure(&chosen.instance_id, &ctx.retry_policy, Instant::now());
    } else {
        ctx.health.record_success(&chosen.instance_id);
    }
    if status != StatusCode::SWITCHING_PROTOCOLS {
        let (resp_parts, resp_body) = upstream_resp.into_parts();
        let tracked = MetricsTrackingBody {
            inner: resp_body,
            metrics: Arc::clone(&ctx.metrics),
            meter: chosen.meter,
            instance_id: chosen.instance_id,
            route: "/v1/realtime".to_string(),
            key_id,
            status: status.as_u16(),
            started_at: start_instant,
            req_start_epoch_ms,
            track_streaming_metrics: false,
            first_byte_ms: None,
            sse_pending: Vec::new(),
            busy_started: false,
            finished: false,
            _in_flight: Some(in_flight_guard),
        };
        let mut out = Response::builder().status(status);
        if let Some(headers) = out.headers_mut() {
            for (name, val) in &resp_parts.headers {
                if is_hop_by_hop(name) {
                    continue;
                }
                headers.append(name.clone(), val.clone());
            }
        }
        return out.body(tracked.boxed()).unwrap_or_else(|_| {
            json_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &json!({"error": "response error"}),
            )
        });
    }

    // 5. Bridge the upgrade both ways, record metrics on close.
    let mut out = Response::builder().status(StatusCode::SWITCHING_PROTOCOLS);
    if let Some(headers) = out.headers_mut() {
        for hdr_name in [
            UPGRADE,
            CONNECTION,
            SEC_WEBSOCKET_ACCEPT,
            SEC_WEBSOCKET_PROTOCOL,
        ] {
            if let Some(val) = upstream_resp.headers().get(&hdr_name) {
                headers.insert(hdr_name, val.clone());
            }
        }
    }

    let upstream_upgrade = hyper::upgrade::on(&mut upstream_resp);
    let metrics = Arc::clone(&ctx.metrics);
    let instance_id = chosen.instance_id;
    let meter = chosen.meter;
    tokio::spawn(async move {
        let _guard = in_flight_guard;
        if let (Ok(client_upgraded), Ok(upstream_upgraded)) =
            tokio::join!(client_upgrade, upstream_upgrade)
        {
            let mut client_io = TokioIo::new(client_upgraded);
            let mut upstream_io = TokioIo::new(upstream_upgraded);
            let _ = tokio::io::copy_bidirectional(&mut client_io, &mut upstream_io).await;
        }
        let duration_ms = start_instant.elapsed().as_millis() as u64;
        if meter {
            metrics
                .end_request(
                    &instance_id,
                    "/v1/realtime",
                    101,
                    duration_ms,
                    None,
                    key_id.as_deref(),
                    now_epoch_ms(),
                )
                .await;
        }
    });

    out.body(full_body(Bytes::new())).unwrap_or_else(|_| {
        json_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &json!({"error": "upgrade response error"}),
        )
    })
}

fn rewrite_ws_protocols(headers: &HeaderMap) -> Option<String> {
    let mut kept: Vec<&str> = Vec::new();
    for val in headers.get_all(SEC_WEBSOCKET_PROTOCOL) {
        if let Ok(raw) = val.to_str() {
            for entry in raw.split(',') {
                let trimmed = entry.trim();
                if !trimmed.is_empty() && !trimmed.starts_with(WS_API_KEY_PREFIX) {
                    kept.push(trimmed);
                }
            }
        }
    }
    if kept.is_empty() {
        None
    } else {
        Some(kept.join(", "))
    }
}
