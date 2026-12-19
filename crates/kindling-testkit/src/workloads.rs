use crate::{fake_tesserax_bin, pick_free_port, temp_state_dir};

use bytes::Bytes;

use http::header::CONTENT_TYPE;

use http::{Request, Response, StatusCode};

use http_body_util::{BodyExt, Full};

use hyper::body::Incoming;

use hyper::service::service_fn;

use hyper_util::rt::{TokioExecutor, TokioIo};

use hyper_util::server::conn::auto;

use kindling_core::machine::parse_machine_json;

use kindling_core::metrics::MetricsStore;

use kindling_core::paths::{InstallMode, Paths};

use kindling_core::proto::{
    DesiredInstance, DesiredSettings, DesiredState, SyncRequest, SyncResponse,
};

use kindling_daemon::link::ActiveLink;

use kindling_daemon::proxy::{IdleTracker, ProxyContext, run_proxy};

use kindling_daemon::sync::run_control_loop;

use kindling_runtime::guard::{DiskReader, GIB};

use kindling_runtime::supervisor::Supervisor;

use reqwest::Client;

use serde_json::Value;

use std::convert::Infallible;

use std::fs;

use std::path::Path;

use std::sync::Arc;

use std::time::Duration;

use tokio::net::TcpListener;

use tokio::sync::{Mutex, RwLock, watch};

fn new_active_link() -> ActiveLink {
    Arc::new(RwLock::new(None))
}

struct MockDiskReader(u64);

impl DiskReader for MockDiskReader {
    fn disk_free_bytes(&self, _path: &Path) -> u64 {
        self.0
    }
}

pub fn make_instance(id: &str, workload: &str, model_name: &str) -> DesiredInstance {
    DesiredInstance {
        workload: workload.to_string(),
        disk_bytes: GIB,
        min_tesserax: Some("0.6.0".to_string()),
        ..crate::sample_instance(id, model_name, 1, 4096)
    }
}

fn fake_probe() -> kindling_core::machine::MachineProbe {
    parse_machine_json(
        r#"{"os":"linux","arch":"x86_64","device":"Fake GPU 128GB","backend":"cuda","device_arch":"sm_121","driver":"580.95","shares_host_memory":true,"device_memory_gb":128.0,"device_free_gb":100.0,"host_memory_gb":128.0,"host_available_gb":100.0}"#,
        "test-box".to_string(),
    )
    .unwrap()
}

pub async fn wait_for_running_models(proxy_port: u16, expected_models: &[&str]) {
    let client = Client::builder().no_proxy().build().unwrap();
    crate::wait_for_models(
        &client,
        proxy_port,
        expected_models,
        Duration::from_secs(15),
        Duration::from_millis(75),
    )
    .await;
}

pub fn build_multipart_body(boundary: &str, parts: &[(&str, Option<&str>, &[u8])]) -> Vec<u8> {
    let mut out = Vec::new();
    for (name, filename, data) in parts {
        out.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
        if let Some(fname) = filename {
            out.extend_from_slice(
                format!(
                    "Content-Disposition: form-data; name=\"{name}\"; filename=\"{fname}\"\r\n\
                     Content-Type: application/octet-stream\r\n\r\n"
                )
                .as_bytes(),
            );
        } else {
            out.extend_from_slice(
                format!("Content-Disposition: form-data; name=\"{name}\"\r\n\r\n").as_bytes(),
            );
        }
        out.extend_from_slice(data);
        out.extend_from_slice(b"\r\n");
    }
    out.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
    out
}

pub fn test_paths(label: &str) -> (std::path::PathBuf, Paths) {
    let dir = temp_state_dir(label);
    let paths = Paths::with_root(dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    (dir, paths)
}

pub fn cpu_probe(name: &str) -> kindling_core::machine::MachineProbe {
    parse_machine_json(
        r#"{"os":"linux","arch":"x86_64","device":"CPU","backend":"host","device_arch":"cpu","driver":"","shares_host_memory":true,"device_memory_gb":32.0,"device_free_gb":16.0,"host_memory_gb":32.0,"host_available_gb":16.0}"#,
        name.to_string(),
    )
    .unwrap()
}

fn workload_supervisor(
    paths: &Paths,
    version: &str,
    supported: bool,
    memory: u64,
    disk: u64,
    metrics: &Arc<MetricsStore>,
) -> Arc<Supervisor> {
    Supervisor::with_disk_reader(
        paths.clone(),
        fake_tesserax_bin(),
        version.to_string(),
        supported,
        memory,
        true,
        Arc::new(MockDiskReader(disk)),
        Arc::clone(metrics),
    )
}

fn workload_state(port: u16, headroom_bytes: u64, instances: Vec<DesiredInstance>) -> DesiredState {
    DesiredState {
        settings: DesiredSettings {
            bind: "127.0.0.1".to_string(),
            port,
            headroom_bytes,
            auto_update: true,
            ..Default::default()
        },
        instances,
        ..Default::default()
    }
}

fn spawn_proxy(
    paths: &Paths,
    probe: kindling_core::machine::MachineProbe,
    version: &str,
    sup: &Arc<Supervisor>,
    metrics: &Arc<MetricsStore>,
    link: ActiveLink,
    shutdown: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    let ctx = ProxyContext::new(
        paths.clone(),
        probe,
        version.to_string(),
        Arc::clone(sup),
        Arc::clone(metrics),
        link,
        IdleTracker::new(),
    );
    tokio::spawn(run_proxy(ctx, shutdown))
}

pub async fn post_multipart(
    client: &Client,
    url: &str,
    boundary: &str,
    body: Vec<u8>,
) -> reqwest::Response {
    client
        .post(url)
        .header(
            CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(body)
        .send()
        .await
        .unwrap()
}

pub async fn post_json(client: &Client, url: &str, body: Value) -> reqwest::Response {
    client.post(url).json(&body).send().await.unwrap()
}

pub async fn start_cpu(
    paths: &Paths,
    probe: kindling_core::machine::MachineProbe,
    version: &str,
    instances: Vec<DesiredInstance>,
    models: &[&str],
) -> (
    u16,
    Arc<Supervisor>,
    Arc<MetricsStore>,
    watch::Sender<bool>,
    tokio::task::JoinHandle<()>,
) {
    let port = pick_free_port();
    let metrics = MetricsStore::new();
    let sup = workload_supervisor(
        paths,
        version,
        probe.supported,
        probe.inventory.device_memory_bytes,
        100 * GIB,
        &metrics,
    );
    let desired = workload_state(port, 2 * GIB, instances);
    let (tx, rx) = watch::channel(false);
    let handle = spawn_proxy(paths, probe, version, &sup, &metrics, new_active_link(), rx);
    sup.apply_desired(desired).await;
    wait_for_running_models(port, models).await;
    (port, sup, metrics, tx, handle)
}

pub fn detector(id: &str, name: &str) -> DesiredInstance {
    let mut inst = make_instance(id, "detect", name);
    inst.recipe_toml = format!(
        r#"name = "{name}"

[weights]
hf = "Ultralytics/YOLO26@070ac3c51435984d992ba92eb3f234daf4e4500d"
file = "{name}.pt"

[serve]
task = "detect"
served_model_name = "{name}"
image_size = 640
"#
    );
    inst
}

pub fn decider() -> DesiredInstance {
    let mut dec = make_instance("dec000000001", "decide", "clef-2");
    dec.recipe_toml = r#"name = "clef-2"

[weights]
hf = "Cloudflare/clef-2@0fe0dd34811ce7402715d7f37ea48ae3147394df"

[serve]
task = "decide"
served_model_name = "clef-2"
"#
    .to_string();
    dec
}

async fn serve_usage(
    proxy_port: u16,
) -> (
    u16,
    Arc<Mutex<Vec<SyncRequest>>>,
    watch::Sender<bool>,
    tokio::task::JoinHandle<()>,
) {
    let desired = workload_state(
        proxy_port,
        8 * GIB,
        vec![make_instance("live00000001", "llm", "live-llm")],
    );

    let received_syncs: Arc<Mutex<Vec<SyncRequest>>> = Arc::new(Mutex::new(Vec::new()));
    let received_for_srv = Arc::clone(&received_syncs);
    let desired_for_srv = desired.clone();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let portal_port = listener.local_addr().unwrap().port();
    let (portal_stop_tx, mut portal_stop_rx) = watch::channel(false);

    let portal_handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                Ok((stream, _)) = listener.accept() => {
                    let received = Arc::clone(&received_for_srv);
                    let desired_clone = desired_for_srv.clone();
                    tokio::spawn(async move {
                        let io = TokioIo::new(stream);
                        let svc = service_fn(move |req: Request<Incoming>| {
                            let received = Arc::clone(&received);
                            let desired_clone = desired_clone.clone();
                            async move {
                                let body = req.into_body().collect().await.unwrap().to_bytes();
                                if let Ok(parsed) = serde_json::from_slice::<SyncRequest>(&body) {
                                    let send_desired = parsed.applied_generation < 1;
                                    received.lock().await.push(parsed);
                                    let resp = SyncResponse {
                                        generation: 1,
                                        interval_s: 1,
                                        update: None,
                                        desired: send_desired.then_some(desired_clone),
                                        server_time: None,
                                        ws: false,
                                    };
                                    let bytes = serde_json::to_vec(&resp).unwrap();
                                    return Ok::<_, Infallible>(
                                        Response::builder()
                                            .status(StatusCode::OK)
                                            .header(CONTENT_TYPE, "application/json")
                                            .body(Full::new(Bytes::from(bytes)))
                                            .unwrap(),
                                    );
                                }
                                Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::BAD_REQUEST)
                                        .body(Full::new(Bytes::new()))
                                        .unwrap(),
                                )
                            }
                        });
                        let _ = auto::Builder::new(TokioExecutor::new())
                            .serve_connection(io, svc)
                            .await;
                    });
                }
                _ = portal_stop_rx.changed() => {
                    if *portal_stop_rx.borrow() {
                        break;
                    }
                }
            }
        }
    });
    (portal_port, received_syncs, portal_stop_tx, portal_handle)
}

pub async fn serve_models(
    paths: &Paths,
    instances: Vec<DesiredInstance>,
) -> (
    Arc<Supervisor>,
    Arc<MetricsStore>,
    u16,
    watch::Sender<bool>,
    tokio::task::JoinHandle<()>,
) {
    let metrics = MetricsStore::new();
    let sup = workload_supervisor(paths, "0.6.7", true, 128 * GIB, 500 * GIB, &metrics);
    let proxy_port = pick_free_port();
    sup.apply_desired(workload_state(proxy_port, 8 * GIB, instances))
        .await;
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let proxy_handle = spawn_proxy(
        paths,
        fake_probe(),
        "0.6.7",
        &sup,
        &metrics,
        new_active_link(),
        shutdown_rx,
    );
    (sup, metrics, proxy_port, shutdown_tx, proxy_handle)
}

pub async fn stop_proxy(
    sup: &Supervisor,
    dir: &Path,
    tx: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
) {
    let _ = tx.send(true);
    let _ = task.await;
    sup.stop_all().await;
    let _ = fs::remove_dir_all(dir);
}

pub fn start_sync(
    paths: &Paths,
    portal_port: u16,
    update_tx: watch::Sender<Option<kindling_core::proto::UpdateSpec>>,
    active_link: ActiveLink,
) -> (
    Arc<Supervisor>,
    watch::Sender<bool>,
    tokio::task::JoinHandle<()>,
    tokio::task::JoinHandle<()>,
) {
    let metrics = MetricsStore::new();
    let sup = workload_supervisor(paths, "0.6.7", true, 128 * GIB, 500 * GIB, &metrics);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let proxy_handle = spawn_proxy(
        paths,
        fake_probe(),
        "0.6.7",
        &sup,
        &metrics,
        Arc::clone(&active_link),
        shutdown_rx.clone(),
    );
    let sync_handle = tokio::spawn(run_control_loop(
        Client::builder().no_proxy().build().unwrap(),
        format!("http://127.0.0.1:{portal_port}"),
        paths.clone(),
        fake_probe(),
        "0.6.7".to_string(),
        Arc::clone(&sup),
        Arc::clone(&metrics),
        active_link,
        update_tx,
        shutdown_rx,
    ));
    (sup, shutdown_tx, proxy_handle, sync_handle)
}

mod rigs;

pub use rigs::with_usage;
