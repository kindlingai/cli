use super::*;

#[allow(clippy::too_many_arguments)]
pub(super) async fn select_target(
    parts: &http::request::Parts,
    incoming_body: ProxyBody,
    route_pattern: &str,
    local_candidates: &[Upstream],
    remote_routes: &[RouterRoute],
    router_key: Option<&str>,
    health: &UpstreamHealth,
    max_multipart_body_bytes: usize,
) -> Result<SelectedTarget, Response<ProxyBody>> {
    // 1. Extract the requested model and optional affinity key.
    let (maybe_model, maybe_affinity, replay_body): (Option<String>, Option<String>, ForwardBody) =
        if let Some(query) = parts.uri.query()
            && let Some(model) = query_param(query, "model")
        {
            let body = if parts.method == Method::GET || parts.method == Method::HEAD {
                ForwardBody::Buffered(Bytes::new())
            } else {
                ForwardBody::Streaming(Some(incoming_body))
            };
            let affinity = extract_affinity_key(route_pattern, &parts.headers, None);
            (Some(model), affinity, body)
        } else {
            let content_type = parts
                .headers
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            let is_multipart = content_type
                .to_ascii_lowercase()
                .starts_with("multipart/form-data");

            if is_multipart {
                // Buffer multipart, up to the limit, to read `model`.
                let bytes = read_limited_body(incoming_body, max_multipart_body_bytes).await?;
                let model = extract_multipart_model(content_type, bytes.clone()).await;
                let affinity = extract_affinity_key(route_pattern, &parts.headers, None);
                (model, affinity, ForwardBody::Buffered(bytes))
            } else if parts.method == Method::GET || parts.method == Method::HEAD {
                let affinity = extract_affinity_key(route_pattern, &parts.headers, None);
                (None, affinity, ForwardBody::Buffered(Bytes::new()))
            } else if content_type.to_ascii_lowercase().starts_with("image/") {
                // Raw images lack a `model` field, so skip buffering.
                let affinity = extract_affinity_key(route_pattern, &parts.headers, None);
                (None, affinity, ForwardBody::Streaming(Some(incoming_body)))
            } else {
                // JSON body up to 64 MiB.
                let bytes = read_limited_body(incoming_body, MAX_JSON_BODY_BYTES).await?;
                let parsed = serde_json::from_slice::<Value>(&bytes).ok();
                let model = parsed
                    .as_ref()
                    .and_then(|v| v.get("model").and_then(|m| m.as_str()).map(str::to_string));
                let affinity = extract_affinity_key(route_pattern, &parts.headers, parsed.as_ref());
                (model, affinity, ForwardBody::Buffered(bytes))
            }
        };

    let now = Instant::now();

    // 2. Resolve against local candidates first, then remote LAN routes.
    if let Some(model) = maybe_model {
        if let Some(ep) = resolve_local(
            local_candidates,
            Some(&model),
            health,
            maybe_affinity.as_deref(),
            now,
        ) {
            return Ok(SelectedTarget {
                target: local_target(ep),
                local_model: Some(ep.model_name.clone()),
                affinity_key: maybe_affinity,
                body: replay_body,
            });
        }
        if let Some(key) = router_key
            && let Some(route) = remote_routes.iter().find(|r| r.model == model)
        {
            return Ok(SelectedTarget {
                target: Target {
                    authority: route.addr.clone(),
                    bearer: key.to_string(),
                    instance_id: None,
                    in_flight: None,
                    meter: false,
                },
                local_model: None,
                affinity_key: None,
                body: replay_body,
            });
        }
        return Err(model_not_found_response(local_candidates, remote_routes));
    }

    // Streaming models must not change existing file clients' default.
    if parts.uri.path() == "/v1/audio/transcriptions" {
        let mut files = local_candidates
            .iter()
            .filter(|ep| !card_flag(ep, "realtime"));
        if let Some(first) = files.next()
            && files.all(|ep| ep.model_name == first.model_name)
            && let Some(ep) = pick_upstream_with_health(
                local_candidates,
                &first.model_name,
                health,
                &[],
                maybe_affinity.as_deref(),
                now,
            )
        {
            return Ok(SelectedTarget {
                target: local_target(ep),
                local_model: Some(ep.model_name.clone()),
                affinity_key: maybe_affinity,
                body: replay_body,
            });
        }
    }
    // No model given is unambiguous if local replicas share one.
    let voice_write = is_voice_write(&parts.method, parts.uri.path());
    if let Some(ep) = resolve_local(
        local_candidates,
        None,
        health,
        maybe_affinity.as_deref(),
        now,
    ) && !(voice_write && ep.workload != "speech")
    {
        return Ok(SelectedTarget {
            target: local_target(ep),
            local_model: Some(ep.model_name.clone()),
            affinity_key: maybe_affinity,
            body: replay_body,
        });
    }
    if local_candidates.is_empty()
        && remote_routes.len() == 1
        && !voice_write
        && let Some(key) = router_key
    {
        return Ok(SelectedTarget {
            target: Target {
                authority: remote_routes[0].addr.clone(),
                bearer: key.to_string(),
                instance_id: None,
                in_flight: None,
                meter: false,
            },
            local_model: None,
            affinity_key: None,
            body: replay_body,
        });
    }

    Err(model_not_found_response(local_candidates, remote_routes))
}

async fn read_limited_body(
    body: ProxyBody,
    max_bytes: usize,
) -> Result<Bytes, Response<ProxyBody>> {
    match Limited::new(body, max_bytes).collect().await {
        Ok(collected) => Ok(collected.to_bytes()),
        Err(_) => Err(json_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            &json!({"error": "request body too large"}),
        )),
    }
}

async fn extract_multipart_model(content_type: &str, bytes: Bytes) -> Option<String> {
    let boundary = multer::parse_boundary(content_type).ok()?;
    let byte_stream = stream::once(async move { Ok::<Bytes, std::io::Error>(bytes) });
    let mut multipart = multer::Multipart::new(byte_stream, boundary);
    while let Ok(Some(field)) = multipart.next_field().await {
        if field.name() == Some("model") {
            return field
                .text()
                .await
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
        }
    }
    None
}

pub(super) fn model_not_found_response(
    local_candidates: &[Upstream],
    remote_routes: &[RouterRoute],
) -> Response<ProxyBody> {
    let mut models: Vec<&str> = Vec::new();
    for name in local_candidates.iter().map(|c| c.model_name.as_str()) {
        if !models.contains(&name) {
            models.push(name);
        }
    }
    for route in remote_routes {
        if !models.contains(&route.model.as_str()) {
            models.push(route.model.as_str());
        }
    }
    json_response(
        StatusCode::NOT_FOUND,
        &json!({
            "error": "model not found",
            "models": models,
        }),
    )
}

fn build_upstream_request(
    target: &Target,
    parts: &http::request::Parts,
    body: ProxyBody,
) -> Result<Request<ProxyBody>, Response<ProxyBody>> {
    let path_and_query = parts
        .uri
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/");
    let upstream_uri_str = format!("http://{}{}", target.authority, path_and_query);
    let Ok(upstream_uri) = upstream_uri_str.parse::<Uri>() else {
        return Err(json_response(
            StatusCode::BAD_GATEWAY,
            &json!({"error": "bad upstream uri"}),
        ));
    };

    let is_remote = target.instance_id.is_none();
    let mut req_builder = Request::builder()
        .method(parts.method.clone())
        .uri(upstream_uri);
    if let Some(headers) = req_builder.headers_mut() {
        for (name, val) in &parts.headers {
            if should_strip_header(name) {
                continue;
            }
            headers.append(name.clone(), val.clone());
        }
        if let Ok(host_val) = HeaderValue::from_str(&target.authority) {
            headers.insert(HOST, host_val);
        }
        if let Ok(auth_val) = HeaderValue::from_str(&format!("Bearer {}", target.bearer)) {
            headers.insert(AUTHORIZATION, auth_val);
        }
        if is_remote {
            headers.insert(
                HeaderName::from_static(HEADER_FORWARDED),
                HeaderValue::from_static("1"),
            );
        }
    }

    req_builder.body(body).map_err(|_| {
        json_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &json!({"error": "failed to build upstream request"}),
        )
    })
}

pub(super) async fn forward_to_upstream(
    ctx: ProxyContext,
    selected: SelectedTarget,
    local_candidates: &[Upstream],
    route_pattern: String,
    key_id: Option<String>,
    parts: http::request::Parts,
) -> Response<ProxyBody> {
    let SelectedTarget {
        mut target,
        local_model,
        affinity_key,
        mut body,
    } = selected;

    // LAN forwarding: 3s connect, 502 on error, no metrics.
    if target.instance_id.is_none() {
        let Some(req_body) = body.take_body() else {
            return json_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &json!({"error": "missing request body"}),
            );
        };
        let upstream_req = match build_upstream_request(&target, &parts, req_body) {
            Ok(req) => req,
            Err(resp) => return resp,
        };
        let upstream_resp = match ctx.remote_client.request(upstream_req).await {
            Ok(resp) => resp,
            Err(_) => {
                return json_response(
                    StatusCode::BAD_GATEWAY,
                    &json!({"error": "upstream unavailable"}),
                );
            }
        };
        let status = upstream_resp.status();
        let (resp_parts, resp_body) = upstream_resp.into_parts();
        let mut out = Response::builder().status(status);
        if let Some(headers) = out.headers_mut() {
            for (name, val) in &resp_parts.headers {
                if is_hop_by_hop(name) {
                    continue;
                }
                headers.append(name.clone(), val.clone());
            }
        }
        return out.body(resp_body.boxed()).unwrap_or_else(|_| {
            json_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &json!({"error": "response error"}),
            )
        });
    }

    let mut tried: Vec<String> = Vec::new();
    let mut retries_used: usize = 0;

    loop {
        let instance_id = target.instance_id.clone().unwrap();
        tried.push(instance_id.clone());
        let Some(req_body) = body.take_body() else {
            return json_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &json!({"error": "missing request body"}),
            );
        };
        let upstream_req = match build_upstream_request(&target, &parts, req_body) {
            Ok(req) => req,
            Err(resp) => return resp,
        };

        let meter = target.meter;
        let start_instant = Instant::now();
        let req_start_epoch_ms = now_epoch_ms();
        if let Some(ref donate) = ctx.donate {
            donate.mark_busy();
        }
        let in_flight_guard = ctx.idle.begin().count_upstream(target.in_flight.take());

        let upstream_resp = match ctx.client.request(upstream_req).await {
            Ok(resp) => resp,
            Err(_) => {
                drop(in_flight_guard);
                let now = Instant::now();
                ctx.health
                    .record_failure(&instance_id, &ctx.retry_policy, now);
                if retries_used < ctx.retry_policy.max_retries
                    && body.is_replayable()
                    && let Some(model) = local_model.as_deref()
                    && let Some(next_ep) = pick_upstream_with_health(
                        local_candidates,
                        model,
                        &ctx.health,
                        &tried,
                        affinity_key.as_deref(),
                        now,
                    )
                {
                    retries_used += 1;
                    target = local_target(next_ep);
                    continue;
                }
                let elapsed = start_instant.elapsed().as_millis() as u64;
                if meter {
                    ctx.metrics
                        .end_request(
                            &instance_id,
                            &route_pattern,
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

        let status = upstream_resp.status();
        if is_retryable_status(status) {
            let now = Instant::now();
            ctx.health
                .record_failure(&instance_id, &ctx.retry_policy, now);
            if ctx.retry_policy.retry_5xx
                && retries_used < ctx.retry_policy.max_retries
                && body.is_replayable()
                && let Some(model) = local_model.as_deref()
                && let Some(next_ep) = pick_upstream_with_health(
                    local_candidates,
                    model,
                    &ctx.health,
                    &tried,
                    affinity_key.as_deref(),
                    now,
                )
            {
                drop(upstream_resp);
                drop(in_flight_guard);
                retries_used += 1;
                target = local_target(next_ep);
                continue;
            }
        } else {
            ctx.health.record_success(&instance_id);
        }

        let status_u16 = status.as_u16();
        let (resp_parts, resp_body) = upstream_resp.into_parts();
        let is_streaming = is_sse_content_type(&resp_parts.headers);
        let is_gen_2xx = ctx.is_generation(&route_pattern) && (200..=299).contains(&status_u16);

        if meter && is_gen_2xx && !is_streaming {
            let headers_epoch_ms =
                req_start_epoch_ms.saturating_add(start_instant.elapsed().as_millis() as u64);
            ctx.metrics.record_busy_interval_sync(
                &instance_id,
                req_start_epoch_ms,
                headers_epoch_ms,
            );
        }

        let tracked = MetricsTrackingBody {
            inner: resp_body,
            metrics: Arc::clone(&ctx.metrics),
            meter,
            instance_id,
            route: route_pattern,
            key_id,
            status: status_u16,
            started_at: start_instant,
            req_start_epoch_ms,
            track_streaming_metrics: is_gen_2xx && is_streaming,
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
}

const MAX_SSE_PRE_TOKEN_LINE_BYTES: usize = 64 * 1024;

/// True when an SSE payload carries a token or completion.
fn sse_data_has_token(route: &str, payload: &str) -> bool {
    let trimmed = payload.trim();
    if trimmed.is_empty() || trimmed == "[DONE]" {
        return false;
    }
    let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
        return true;
    };
    // Pre-prefill metadata frames do not count as tokens.
    match route {
        "/v1/chat/completions" => {
            let Some(choices) = val.get("choices").and_then(Value::as_array) else {
                return true;
            };
            choices.iter().any(|choice| {
                if choice.get("finish_reason").is_some_and(|f| !f.is_null()) {
                    return true;
                }
                let Some(delta) = choice.get("delta") else {
                    return false;
                };
                let non_empty_str = |k: &str| {
                    delta
                        .get(k)
                        .and_then(Value::as_str)
                        .is_some_and(|s| !s.is_empty())
                };
                non_empty_str("content")
                    || non_empty_str("reasoning_content")
                    || non_empty_str("reasoning")
                    || delta
                        .get("tool_calls")
                        .and_then(Value::as_array)
                        .is_some_and(|arr| !arr.is_empty())
            })
        }
        "/v1/completions" => {
            let Some(choices) = val.get("choices").and_then(Value::as_array) else {
                return true;
            };
            choices.iter().any(|choice| {
                choice
                    .get("text")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty())
                    || choice.get("finish_reason").is_some_and(|f| !f.is_null())
            })
        }
        "/v1/messages" => !matches!(
            val.get("type").and_then(Value::as_str),
            Some("message_start" | "content_block_start" | "ping")
        ),
        "/v1/responses" => !matches!(
            val.get("type").and_then(Value::as_str),
            Some(
                "response.created"
                    | "response.in_progress"
                    | "response.output_item.added"
                    | "response.content_part.added",
            )
        ),
        _ => true,
    }
}

impl MetricsTrackingBody {
    fn observe_sse_chunk(&mut self, data: &[u8]) -> bool {
        for &b in data {
            if b == b'\n' {
                let line = std::str::from_utf8(&self.sse_pending)
                    .unwrap_or("")
                    .trim_end_matches('\r');
                let found = line
                    .strip_prefix("data:")
                    .is_some_and(|payload| sse_data_has_token(&self.route, payload));
                self.sse_pending.clear();
                if found {
                    return true;
                }
            } else {
                self.sse_pending.push(b);
                if self.sse_pending.len() >= MAX_SSE_PRE_TOKEN_LINE_BYTES {
                    self.sse_pending.clear();
                    return true;
                }
            }
        }
        false
    }
}

impl MetricsTrackingBody {
    fn finish(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        self._in_flight = None;
        if !self.meter {
            return;
        }
        let total_ms = self.started_at.elapsed().as_millis() as u64;
        let now_ms = self.req_start_epoch_ms.saturating_add(total_ms);
        if self.busy_started {
            self.metrics.end_busy_sync(&self.instance_id, now_ms);
            self.busy_started = false;
        }
        let ttfb_ms = if self.track_streaming_metrics {
            self.first_byte_ms
        } else {
            None
        };
        self.metrics.end_request_sync(
            &self.instance_id,
            &self.route,
            self.status,
            total_ms,
            ttfb_ms,
            self.key_id.as_deref(),
            now_ms,
        );
    }
}

impl Body for MetricsTrackingBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.as_mut().get_mut();
        match Pin::new(&mut this.inner).poll_frame(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(frame))) => {
                if this.first_byte_ms.is_none()
                    && let Some(data) = frame.data_ref()
                    && !data.is_empty()
                {
                    let triggered = if this.track_streaming_metrics {
                        this.observe_sse_chunk(data)
                    } else {
                        true
                    };
                    if triggered {
                        let first_ms = this.started_at.elapsed().as_millis() as u64;
                        this.first_byte_ms = Some(first_ms);
                        this.sse_pending = Vec::new();
                        if this.meter && this.track_streaming_metrics {
                            let frame_epoch_ms = this.req_start_epoch_ms.saturating_add(first_ms);
                            this.metrics
                                .begin_busy_sync(&this.instance_id, frame_epoch_ms);
                            this.busy_started = true;
                        }
                    }
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(e))) => {
                this.finish();
                Poll::Ready(Some(Err(e)))
            }
            Poll::Ready(None) => {
                this.finish();
                Poll::Ready(None)
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.inner.size_hint()
    }
}

impl Drop for MetricsTrackingBody {
    fn drop(&mut self) {
        self.finish();
    }
}

pub(super) fn endpoint_card(ep: Upstream) -> Value {
    if let Some(mut card) = ep.model_card {
        if let Some(obj) = card.as_object_mut() {
            obj.insert("id".to_string(), Value::String(ep.model_name));
            obj.insert("kindling_workload".to_string(), Value::String(ep.workload));
        }
        return card;
    }
    json!({
        "id": ep.model_name,
        "object": "model",
        "owned_by": "kindling",
        "kindling_workload": ep.workload,
    })
}

pub(super) fn cors_preflight_response(origin: &str) -> Response<ProxyBody> {
    let mut builder = Response::builder().status(StatusCode::NO_CONTENT);
    if let Some(headers) = builder.headers_mut() {
        if let Ok(origin_val) = HeaderValue::from_str(origin) {
            headers.insert(ACCESS_CONTROL_ALLOW_ORIGIN, origin_val);
        }
        headers.insert(
            ACCESS_CONTROL_ALLOW_METHODS,
            HeaderValue::from_static("GET, POST, OPTIONS"),
        );
        headers.insert(
            ACCESS_CONTROL_ALLOW_HEADERS,
            HeaderValue::from_static("authorization, content-type, x-api-key"),
        );
        headers.insert(
            HeaderName::from_static("access-control-allow-private-network"),
            HeaderValue::from_static("true"),
        );
        headers.insert(ACCESS_CONTROL_MAX_AGE, HeaderValue::from_static("600"));
        headers.insert(VARY, HeaderValue::from_static("Origin"));
    }
    builder.body(full_body(Bytes::new())).unwrap()
}

pub(super) fn attach_cors_headers(resp: &mut Response<ProxyBody>, origin: &str) {
    let headers = resp.headers_mut();
    if let Ok(origin_val) = HeaderValue::from_str(origin) {
        headers.insert(ACCESS_CONTROL_ALLOW_ORIGIN, origin_val);
    }
    let has_origin_vary = headers
        .get_all(VARY)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .any(|s| {
            s.split(',')
                .any(|p| p.trim().eq_ignore_ascii_case("origin"))
        });
    if !has_origin_vary {
        headers.append(VARY, HeaderValue::from_static("Origin"));
    }
}

fn should_strip_header(name: &HeaderName) -> bool {
    let lower = name.as_str();
    lower.eq_ignore_ascii_case("authorization")
        || lower.eq_ignore_ascii_case("x-api-key")
        || lower.eq_ignore_ascii_case("host")
        || is_hop_by_hop(name)
}

pub(super) fn is_hop_by_hop(name: &HeaderName) -> bool {
    matches!(
        name.as_str().to_ascii_lowercase().as_str(),
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailers"
            | "transfer-encoding"
            | "upgrade"
    )
}

/// First non-empty value of `key` in a query, percent-decoded.
pub(super) fn query_param(query: &str, key: &str) -> Option<String> {
    query.split('&').find_map(|pair| {
        let (k, v) = pair.split_once('=')?;
        (k == key && !v.is_empty()).then(|| percent_decode(v))
    })
}

pub(super) fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        if bytes[i] == b'+' {
            out.push(b' ');
        } else {
            out.push(bytes[i]);
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

pub(super) fn empty_response(status: StatusCode) -> Response<ProxyBody> {
    Response::builder()
        .status(status)
        .body(full_body(Bytes::new()))
        .unwrap()
}

pub(super) fn full_body(bytes: Bytes) -> ProxyBody {
    Full::new(bytes).map_err(|never| match never {}).boxed()
}
