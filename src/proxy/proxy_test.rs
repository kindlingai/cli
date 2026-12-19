use super::*;
use crate::paths::InstallMode;
use crate::proto::MachineInventory;
use std::path::PathBuf;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::RwLock;

fn test_proxy_context(metrics: Arc<MetricsStore>) -> ProxyContext {
    let paths = Paths::with_root(PathBuf::from("/tmp/kindling-proxy-unit"), InstallMode::User);
    let probe = MachineProbe {
        inventory: MachineInventory {
            hostname: "test-host".to_string(),
            os: "linux".to_string(),
            arch: "x86_64".to_string(),
            device: "RTX 3090".to_string(),
            backend: "cuda".to_string(),
            device_arch: "sm_86".to_string(),
            driver: "550.0".to_string(),
            shares_host_memory: false,
            device_memory_bytes: 24 * (1u64 << 30),
            host_memory_bytes: 64 * (1u64 << 30),
        },
        device_free_bytes: Some(22 * (1u64 << 30)),
        host_available_bytes: 50 * (1u64 << 30),
        supported: true,
        class: String::new(),
        ram_step: 0,
    };
    let supervisor = Supervisor::new(
        paths.clone(),
        PathBuf::from("/bin/true"),
        "0.6.11".to_string(),
        true,
        probe.inventory.device_memory_bytes,
        false,
        Arc::clone(&metrics),
    );
    ProxyContext::new(
        paths,
        probe,
        "0.6.11".to_string(),
        supervisor,
        metrics,
        Arc::new(RwLock::new(None)),
        IdleTracker::new(),
    )
}

async fn drain_response(resp: Response<ProxyBody>) -> (StatusCode, Bytes) {
    let status = resp.status();
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    (status, body)
}

async fn send_forwarded(
    ctx: &ProxyContext,
    port: u16,
    instance_id: &str,
    path: &str,
    route_pattern: &'static str,
) -> StatusCode {
    let req = Request::builder()
        .method(Method::POST)
        .uri(path)
        .header(CONTENT_TYPE, "application/json")
        .body(full_body(Bytes::from_static(b"{}")))
        .unwrap();
    let (parts, body) = req.into_parts();
    let target = Target {
        authority: format!("127.0.0.1:{port}"),
        bearer: "internal-secret".to_string(),
        instance_id: Some(instance_id.to_string()),
        in_flight: None,
        meter: true,
    };
    let resp = forward_to_upstream(
        ctx.clone(),
        SelectedTarget {
            target,
            local_model: None,
            affinity_key: None,
            body: ForwardBody::Streaming(Some(body)),
        },
        &[],
        route_pattern.to_string(),
        None,
        parts,
    )
    .await;
    let (status, _) = drain_response(resp).await;
    status
}

fn upstream(id: &str, in_flight: usize) -> Upstream {
    Upstream {
        instance_id: id.to_string(),
        model_name: "m".to_string(),
        workload: "llm".to_string(),
        authority: format!("{id}:8080"),
        bearer: String::new(),
        model_card: None,
        in_flight: Arc::new(AtomicUsize::new(in_flight)),
        meter: true,
        sticky: false,
    }
}

struct StaticRoutes {
    endpoints: Vec<Upstream>,
    settings: watch::Sender<DesiredSettings>,
}

impl RouteTable for StaticRoutes {
    fn settings(&self) -> BoxFuture<'_, DesiredSettings> {
        Box::pin(async { self.settings.borrow().clone() })
    }
    fn subscribe_settings(&self) -> watch::Receiver<DesiredSettings> {
        self.settings.subscribe()
    }
    fn decoded_api_keys(&self) -> BoxFuture<'_, Vec<DecodedApiKey>> {
        Box::pin(async { vec![] })
    }
    fn endpoints(&self) -> BoxFuture<'_, Vec<Upstream>> {
        Box::pin(async { self.endpoints.clone() })
    }
    fn router(&self) -> BoxFuture<'_, Option<RouterSpec>> {
        Box::pin(async { None })
    }
    fn health_instances(&self) -> BoxFuture<'_, Vec<HealthInstance>> {
        Box::pin(async { vec![] })
    }
    fn set_proxy_error(&self, _: Option<String>) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

fn routed_ctx(endpoints: Vec<Upstream>, bind: &str) -> ProxyContext {
    let settings = DesiredSettings {
        bind: bind.to_string(),
        realtime: true,
        ..Default::default()
    };
    let routes = StaticRoutes {
        endpoints,
        settings: watch::channel(settings).0,
    };
    ProxyContext::with_route_table(
        Arc::new(routes),
        None,
        MetricsStore::new(),
        IdleTracker::new(),
    )
}

fn model_ep(id: &str, model: &str, workload: &str, card: Option<Value>, port: u16) -> Upstream {
    Upstream {
        instance_id: id.to_string(),
        model_name: model.to_string(),
        workload: workload.to_string(),
        authority: format!("127.0.0.1:{port}"),
        bearer: "internal".to_string(),
        model_card: card,
        in_flight: Arc::new(AtomicUsize::new(0)),
        meter: true,
        sticky: false,
    }
}

/// Echoes the GET line, or `<tag>:<bytes>` for uploads.
async fn echo_server(tag: &'static str) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((mut s, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                let (head_end, want) = loop {
                    let n = s.read(&mut chunk).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
                        continue;
                    };
                    let head = String::from_utf8_lossy(&buf[..pos]).to_ascii_lowercase();
                    let len = head
                        .lines()
                        .find_map(|l| l.strip_prefix("content-length:"))
                        .and_then(|v| v.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    break (pos + 4, len);
                };
                while buf.len() < head_end + want {
                    let n = s.read(&mut chunk).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                }
                let body = if buf.starts_with(b"GET ") {
                    format!(
                        "{tag} {}",
                        String::from_utf8_lossy(&buf[..head_end])
                            .lines()
                            .next()
                            .unwrap()
                    )
                } else {
                    format!("{tag}:{}", buf.len() - head_end)
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = s.write_all(resp.as_bytes()).await;
                let _ = s.shutdown().await;
            });
        }
    });
    port
}

const MP_BOUNDARY: &str = "kdl";

fn multipart_request(path: &str, model: Option<&str>, file_len: usize) -> Request<ProxyBody> {
    let mut body = Vec::new();
    if let Some(m) = model {
        body.extend_from_slice(
            format!(
                "--{MP_BOUNDARY}\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\n{m}\r\n"
            )
            .as_bytes(),
        );
    }
    body.extend_from_slice(
        format!(
            "--{MP_BOUNDARY}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.wav\"\r\n\r\n"
        )
        .as_bytes(),
    );
    body.extend(std::iter::repeat_n(7u8, file_len));
    body.extend_from_slice(format!("\r\n--{MP_BOUNDARY}--\r\n").as_bytes());
    Request::builder()
        .method(Method::POST)
        .uri(path)
        .header(
            CONTENT_TYPE,
            format!("multipart/form-data; boundary={MP_BOUNDARY}"),
        )
        .header(http::header::CONTENT_LENGTH, body.len())
        .body(full_body(Bytes::from(body)))
        .unwrap()
}

async fn call(ctx: &ProxyContext, req: Request<ProxyBody>) -> (StatusCode, String) {
    let settings = ctx.route.settings().await;
    let (status, body) =
        drain_response(handle_non_status_request(ctx.clone(), settings, req).await).await;
    (status, String::from_utf8_lossy(&body).into_owned())
}

fn realtime_card() -> Option<Value> {
    Some(json!({"realtime": true, "diarize": true}))
}

fn ws_request(uri: &str) -> Request<ProxyBody> {
    Request::builder()
        .method(Method::GET)
        .uri(uri)
        .header(UPGRADE, "websocket")
        .body(full_body(Bytes::new()))
        .unwrap()
}

mod metrics_test;
mod replicas_test;
mod routing_test;
