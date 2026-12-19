use bytes::Bytes;
use http::header::CONTENT_TYPE;
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use kindling_core::machine::parse_machine_json;
use kindling_core::metrics::{BUCKET_SECS, MetricsStore, bucket_start_for, now_epoch_ms};
use kindling_core::paths::{InstallMode, Paths};
use kindling_core::proto::{
    DesiredInstance, DesiredSettings, DesiredState, InstanceKnobs, SyncRequest, SyncResponse,
};
use kindling_daemon::link::ActiveLink;
use kindling_daemon::proxy::{IdleTracker, ProxyContext, run_proxy};
use kindling_daemon::sync::run_control_loop;
use kindling_runtime::guard::{DiskReader, GIB};
use kindling_runtime::supervisor::Supervisor;
use reqwest::Client;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, RwLock, watch};

fn new_active_link() -> ActiveLink {
    Arc::new(RwLock::new(None))
}

static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);
static FAKE_TESSERAX_BIN: OnceLock<PathBuf> = OnceLock::new();

fn temp_state_dir(prefix: &str) -> PathBuf {
    let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "kindling-workloads-test-{prefix}-{}-{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp state dir");
    dir
}

fn pick_free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral port")
        .local_addr()
        .unwrap()
        .port()
}

fn fake_tesserax_bin() -> PathBuf {
    FAKE_TESSERAX_BIN
        .get_or_init(|| {
            let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
            let mut cmd = Command::new(&cargo);
            cmd.args([
                "test",
                "--offline",
                "-p",
                "kindling-components",
                "--no-run",
                "--test",
                "fake_tesserax",
                "--message-format=json",
            ])
            .current_dir(env!("CARGO_MANIFEST_DIR"));
            if cfg!(not(debug_assertions)) {
                cmd.arg("--release");
            }

            let output = cmd.output().expect("invoke cargo to locate fake_tesserax");
            assert!(
                output.status.success(),
                "building fake_tesserax failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );

            let stdout = String::from_utf8_lossy(&output.stdout);
            for line in stdout.lines() {
                let Ok(val) = serde_json::from_str::<Value>(line) else {
                    continue;
                };
                if val.get("reason").and_then(|v| v.as_str()) == Some("compiler-artifact")
                    && val
                        .get("target")
                        .and_then(|t| t.get("name"))
                        .and_then(|v| v.as_str())
                        == Some("fake_tesserax")
                    && let Some(exe) = val.get("executable").and_then(|v| v.as_str())
                {
                    return PathBuf::from(exe);
                }
            }
            panic!("fake_tesserax executable not found in cargo JSON output");
        })
        .clone()
}

struct MockDiskReader(u64);

impl DiskReader for MockDiskReader {
    fn disk_free_bytes(&self, _path: &Path) -> u64 {
        self.0
    }
}

fn make_recipe(model_name: &str) -> String {
    format!(
        r#"name = "{model_name}"
about = "Test recipe for {model_name}"

[weights]
hf = "kindlingai/{model_name}@0123456789abcdef0123456789abcdef01234567"

[serve]
task = "generate"
served_model_name = "{model_name}"
max_model_len = 4096
slots = 2
"#
    )
}

fn make_instance(id: &str, workload: &str, model_name: &str) -> DesiredInstance {
    DesiredInstance {
        instance_id: id.to_string(),
        start_seq: 1,
        catalog_id: model_name.to_string(),
        revision: 1,
        workload: workload.to_string(),
        profile: None,
        gated: false,
        recipe_toml: make_recipe(model_name),
        budget_bytes: 2 * GIB,
        disk_bytes: GIB,
        min_tesserax: Some("0.6.0".to_string()),
        knobs: InstanceKnobs {
            max_model_len: Some(4096),
            slots: Some(2),
            served_model_name: Some(model_name.to_string()),
            kv_cache_tokens: None,
            default_reasoning_effort: None,
        },
        cluster: None,
    }
}

fn fake_probe() -> kindling_core::machine::MachineProbe {
    parse_machine_json(
        r#"{"os":"linux","arch":"x86_64","device":"Fake GPU 128GB","backend":"cuda","device_arch":"sm_121","driver":"580.95","shares_host_memory":true,"device_memory_gb":128.0,"device_free_gb":100.0,"host_memory_gb":128.0,"host_available_gb":100.0}"#,
        "test-box".to_string(),
    )
    .unwrap()
}

async fn wait_for_running_models(proxy_port: u16, expected_models: &[&str]) {
    let client = Client::builder().no_proxy().build().unwrap();
    let url = format!("http://127.0.0.1:{proxy_port}/v1/models");
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Ok(resp) = client.get(&url).send().await
                && resp.status().is_success()
                && let Ok(val) = resp.json::<Value>().await
                && let Some(arr) = val.get("data").and_then(|d| d.as_array())
            {
                let ids: Vec<&str> = arr
                    .iter()
                    .filter_map(|m| m.get("id").and_then(|i| i.as_str()))
                    .collect();
                if expected_models.iter().all(|m| ids.contains(m)) {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(75)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("timed out waiting for models {expected_models:?} on port {proxy_port}")
    });
}

fn build_multipart_body(boundary: &str, parts: &[(&str, Option<&str>, &[u8])]) -> Vec<u8> {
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

mod routing_test;
mod usage_test;
