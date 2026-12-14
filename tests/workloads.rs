use bytes::Bytes;
use http::header::CONTENT_TYPE;
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use kindling::guard::{DiskReader, GIB};
use kindling::link::ActiveLink;
use kindling::machine::parse_machine_json;
use kindling::metrics::{BUCKET_SECS, MetricsStore, bucket_start_for, now_epoch_ms};
use kindling::paths::{InstallMode, Paths};
use kindling::proto::{
    DesiredInstance, DesiredSettings, DesiredState, InstanceKnobs, SyncRequest, SyncResponse,
};
use kindling::proxy::{IdleTracker, ProxyContext, run_proxy};
use kindling::supervisor::Supervisor;
use kindling::sync::run_control_loop;
use reqwest::Client;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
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

fn fake_probe() -> kindling::machine::MachineProbe {
    parse_machine_json(
        r#"{"os":"linux","arch":"x86_64","device":"Fake GPU 128GB","backend":"cuda","device_arch":"sm_121","driver":"580.95","shares_host_memory":true,"device_memory_gb":128.0,"device_free_gb":100.0,"host_memory_gb":128.0,"host_available_gb":100.0}"#,
        "test-box".to_string(),
    )
    .unwrap()
}

async fn wait_for_running_models(proxy_port: u16, expected_models: &[&str]) {
    let client = Client::builder().no_proxy().build().unwrap();
    let url = format!("http://127.0.0.1:{proxy_port}/v1/models");
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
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
    panic!("timed out waiting for models {expected_models:?} on port {proxy_port}");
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

#[tokio::test]
async fn metrics_live_active_bucket_snapshots_and_zero_double_count() {
    let store = MetricsStore::new();
    let base_s: u64 = 1_700_001_000; // multiple of 300? Let's align cleanly.
    let bucket0_s = bucket_start_for(base_s);
    let t1_ms = (bucket0_s + 10) * 1000;

    // 1. Record 1st request in active bucket0.
    store.begin_busy("inst00000001", t1_ms).await;
    store.end_busy("inst00000001", t1_ms + 120).await;
    store
        .end_request(
            "inst00000001",
            "/v1/chat/completions",
            200,
            120,
            Some(40),
            Some("key_11223344"),
            t1_ms + 120,
        )
        .await;

    // Live prepare_sync_buckets before rollover returns the in-progress snapshot.
    let p1 = store.prepare_sync_buckets(t1_ms + 5_000).await;
    assert_eq!(p1.buckets.len(), 1);
    assert!(p1.sealed_acks.is_empty());
    assert_eq!(p1.active_acks.len(), 1);
    assert_eq!(p1.buckets[0].start, bucket0_s);
    assert_eq!(p1.buckets[0].routes[0].r2xx, 1);
    assert_eq!(p1.buckets[0].busy_ms, 120);
    assert_eq!(p1.buckets[0].by_key.get("key_11223344"), Some(&1));

    // If sync fails (no ack), the next prepare_sync_buckets still re-emits it.
    let p1_retry = store.prepare_sync_buckets(t1_ms + 10_000).await;
    assert_eq!(p1_retry.buckets.len(), 1);

    // Acking p1 silences idle syncs inside the same bucket.
    store.ack_sync_buckets(&p1_retry).await;
    let p_idle = store.prepare_sync_buckets(t1_ms + 20_000).await;
    assert!(
        p_idle.buckets.is_empty(),
        "idle active bucket must not resend after ack"
    );

    // 2. Record 2nd request and simulate a 3rd request arriving while sync is in flight.
    let t2_ms = (bucket0_s + 40) * 1000;
    store.begin_busy("inst00000001", t2_ms).await;
    store.end_busy("inst00000001", t2_ms + 200).await;
    store
        .end_request(
            "inst00000001",
            "/v1/chat/completions",
            200,
            200,
            Some(50),
            Some("key_11223344"),
            t2_ms + 200,
        )
        .await;

    let p2 = store.prepare_sync_buckets(t2_ms + 1_000).await;
    assert_eq!(p2.buckets.len(), 1);
    assert_eq!(p2.buckets[0].routes[0].r2xx, 2);
    assert_eq!(p2.buckets[0].busy_ms, 320);

    // Request #3 (400 error) lands before p2 is acked; errors do not add busy_ms or ttfb_hist.
    let t3_ms = (bucket0_s + 50) * 1000;
    store
        .end_request(
            "inst00000001",
            "/v1/chat/completions",
            400,
            30,
            None,
            None,
            t3_ms + 30,
        )
        .await;
    store.ack_sync_buckets(&p2).await;

    // Because request #3 bumped revision past p2's acked revision, it is NOT lost.
    let p3 = store.prepare_sync_buckets(t3_ms + 1_000).await;
    assert_eq!(p3.buckets.len(), 1);
    assert_eq!(p3.buckets[0].routes[0].r2xx, 2);
    assert_eq!(p3.buckets[0].routes[0].r4xx, 1);
    assert_eq!(p3.buckets[0].busy_ms, 320);
    store.ack_sync_buckets(&p3).await;

    // 3. Roll past the 300 s boundary: bucket0 seals into unsent with exact cumulative totals.
    let after_rollover_ms = (bucket0_s + BUCKET_SECS + 5) * 1000;
    let p_sealed = store.prepare_sync_buckets(after_rollover_ms).await;
    assert_eq!(p_sealed.buckets.len(), 1);
    assert_eq!(p_sealed.sealed_acks.len(), 1);
    assert!(p_sealed.active_acks.is_empty());
    assert_eq!(p_sealed.buckets[0].start, bucket0_s);
    assert_eq!(p_sealed.buckets[0].routes[0].r2xx, 2);
    assert_eq!(p_sealed.buckets[0].routes[0].r4xx, 1);
    assert_eq!(p_sealed.buckets[0].busy_ms, 320);
    assert_eq!(p_sealed.buckets[0].by_key.get("key_11223344"), Some(&2));

    // Acking the sealed bucket clears it permanently.
    store.ack_sync_buckets(&p_sealed).await;
    let p_final = store.prepare_sync_buckets(after_rollover_ms + 10_000).await;
    assert!(p_final.buckets.is_empty());
    assert!(store.pending_buckets().await.is_empty());
}

#[tokio::test]
async fn workloads_all_six_routes_dispatched_and_recorded_in_live_usage() {
    let state_dir = temp_state_dir("six-workloads");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    let metrics = MetricsStore::new();
    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        fake_tesserax_bin(),
        "0.6.7".to_string(),
        true,
        128 * GIB,
        Arc::new(MockDiskReader(500 * GIB)),
        Arc::clone(&metrics),
    );

    let proxy_port = pick_free_port();
    let instances = vec![
        make_instance("wkld00000001", "llm", "llm-model"),
        make_instance("wkld00000002", "embed", "embed-model"),
        make_instance("wkld00000003", "transcribe", "asr-model"),
        make_instance("wkld00000004", "diarize", "diarize-model"),
        make_instance("wkld00000005", "image", "image-model"),
        make_instance("wkld00000006", "speech", "tts-model"),
    ];

    sup.apply_desired(DesiredState {
        settings: DesiredSettings {
            bind: "127.0.0.1".to_string(),
            port: proxy_port,
            headroom_bytes: 8 * GIB,
            auto_update: true,
            ..Default::default()
        },
        keys: vec![],
        instances,
        remove_weights: vec![],
        ..Default::default()
    })
    .await;

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let ctx = ProxyContext::new(
        paths.clone(),
        fake_probe(),
        "0.6.7".to_string(),
        Arc::clone(&sup),
        Arc::clone(&metrics),
        new_active_link(),
        IdleTracker::new(),
    );
    let proxy_handle = tokio::spawn(run_proxy(ctx, shutdown_rx));

    wait_for_running_models(
        proxy_port,
        &[
            "llm-model",
            "embed-model",
            "asr-model",
            "diarize-model",
            "image-model",
            "tts-model",
        ],
    )
    .await;

    let client = Client::builder().no_proxy().build().unwrap();
    let base = format!("http://127.0.0.1:{proxy_port}");

    // 1. llm -> /v1/chat/completions
    let resp = client
        .post(format!("{base}/v1/chat/completions"))
        .json(&json!({"model": "llm-model", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("llm-model")
    );
    let _ = resp.text().await.unwrap();

    // 2. embed -> /v1/embeddings
    let resp = client
        .post(format!("{base}/v1/embeddings"))
        .json(&json!({"model": "embed-model", "input": "hello"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("embed-model")
    );
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["model"], "embed-model");

    // 3. transcribe -> /v1/audio/transcriptions (multipart)
    let boundary = "----KindlingTranscribeTest";
    let mp = build_multipart_body(
        boundary,
        &[
            ("file", Some("clip.wav"), b"RIFF0000WAVE"),
            ("model", None, b"asr-model"),
        ],
    );
    let resp = client
        .post(format!("{base}/v1/audio/transcriptions"))
        .header(
            CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(mp)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("asr-model")
    );
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["model"], "asr-model");

    // 4. diarize -> /v1/diarize (multipart)
    let boundary = "----KindlingDiarizeTest";
    let mp = build_multipart_body(
        boundary,
        &[
            ("file", Some("call.wav"), b"RIFF0000WAVE"),
            ("model", None, b"diarize-model"),
        ],
    );
    let resp = client
        .post(format!("{base}/v1/diarize"))
        .header(
            CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(mp)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("diarize-model")
    );
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["model"], "diarize-model");

    // 5. image -> /v1/images/generations
    let resp = client
        .post(format!("{base}/v1/images/generations"))
        .json(&json!({"model": "image-model", "prompt": "a campfire"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("image-model")
    );
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["model"], "image-model");

    // 6. speech -> /v1/audio/speech and GET /v1/audio/voices
    let resp = client
        .post(format!("{base}/v1/audio/speech"))
        .json(&json!({"model": "tts-model", "input": "hello world"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("tts-model")
    );
    let wav = resp.bytes().await.unwrap();
    assert!(wav.starts_with(b"RIFF"));

    let resp = client
        .get(format!("{base}/v1/audio/voices"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("tts-model")
    );
    let _ = resp.text().await.unwrap();

    // Allow spawned end_request tasks to settle, then verify live usage captures all 6 workloads.
    tokio::time::sleep(Duration::from_millis(150)).await;
    let live = metrics.prepare_sync_buckets(now_epoch_ms()).await;

    let by_inst: BTreeMap<String, _> = live
        .buckets
        .iter()
        .map(|b| (b.instance_id.clone(), b))
        .collect();
    assert_eq!(
        by_inst.len(),
        6,
        "expected live usage buckets for all 6 workload instances, got {:?}",
        by_inst.keys().collect::<Vec<_>>()
    );

    let llm_b = by_inst["wkld00000001"];
    assert_eq!(llm_b.prompt_tokens, 12);
    assert_eq!(llm_b.generation_tokens, 24);
    assert!(
        llm_b
            .routes
            .iter()
            .any(|r| r.route == "/v1/chat/completions" && r.r2xx == 1)
    );

    let embed_b = by_inst["wkld00000002"];
    assert_eq!(embed_b.prompt_tokens, 4);
    assert!(
        embed_b
            .routes
            .iter()
            .any(|r| r.route == "/v1/embeddings" && r.r2xx == 1)
    );

    assert!(
        by_inst["wkld00000003"]
            .routes
            .iter()
            .any(|r| r.route == "/v1/audio/transcriptions" && r.r2xx == 1)
    );
    assert!(
        by_inst["wkld00000004"]
            .routes
            .iter()
            .any(|r| r.route == "/v1/diarize" && r.r2xx == 1)
    );
    assert!(
        by_inst["wkld00000005"]
            .routes
            .iter()
            .any(|r| r.route == "/v1/images/generations" && r.r2xx == 1)
    );
    assert!(
        by_inst["wkld00000006"]
            .routes
            .iter()
            .any(|r| r.route == "/v1/audio/speech" && r.r2xx == 1)
    );
    assert!(
        by_inst["wkld00000006"]
            .routes
            .iter()
            .any(|r| r.route == "/v1/audio/voices" && r.r2xx == 1)
    );

    let _ = shutdown_tx.send(true);
    let _ = proxy_handle.await;
    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn workloads_dual_transcribe_multipart_model_routing() {
    let state_dir = temp_state_dir("dual-transcribe");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    let metrics = MetricsStore::new();
    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        fake_tesserax_bin(),
        "0.6.7".to_string(),
        true,
        128 * GIB,
        Arc::new(MockDiskReader(500 * GIB)),
        Arc::clone(&metrics),
    );

    let proxy_port = pick_free_port();
    sup.apply_desired(DesiredState {
        settings: DesiredSettings {
            bind: "127.0.0.1".to_string(),
            port: proxy_port,
            headroom_bytes: 8 * GIB,
            auto_update: true,
            ..Default::default()
        },
        keys: vec![],
        instances: vec![
            make_instance("asra00000001", "transcribe", "asr-a"),
            make_instance("asrb00000002", "transcribe", "asr-b"),
        ],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let ctx = ProxyContext::new(
        paths.clone(),
        fake_probe(),
        "0.6.7".to_string(),
        Arc::clone(&sup),
        Arc::clone(&metrics),
        new_active_link(),
        IdleTracker::new(),
    );
    let proxy_handle = tokio::spawn(run_proxy(ctx, shutdown_rx));

    wait_for_running_models(proxy_port, &["asr-a", "asr-b"]).await;

    let client = Client::builder().no_proxy().build().unwrap();
    let url = format!("http://127.0.0.1:{proxy_port}/v1/audio/transcriptions");

    // 1. Multipart with `file` BEFORE `model = asr-a`.
    let b1 = "----KindlingAsrA";
    let body_a = build_multipart_body(
        b1,
        &[
            ("file", Some("sample.wav"), b"RIFF0000WAVEdata"),
            ("model", None, b"asr-a"),
        ],
    );
    let resp = client
        .post(&url)
        .header(CONTENT_TYPE, format!("multipart/form-data; boundary={b1}"))
        .body(body_a)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("asr-a")
    );
    let json_a: Value = resp.json().await.unwrap();
    assert_eq!(json_a["model"], "asr-a");

    // 2. Multipart with `model = asr-b` BEFORE `file`.
    let b2 = "----KindlingAsrB";
    let body_b = build_multipart_body(
        b2,
        &[
            ("model", None, b"asr-b"),
            ("file", Some("sample.wav"), b"RIFF0000WAVEdata"),
        ],
    );
    let resp = client
        .post(&url)
        .header(CONTENT_TYPE, format!("multipart/form-data; boundary={b2}"))
        .body(body_b)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("asr-b")
    );
    let json_b: Value = resp.json().await.unwrap();
    assert_eq!(json_b["model"], "asr-b");

    // 3. Query string `?model=asr-b` routes without needing multipart `model` field.
    let b3 = "----KindlingAsrQuery";
    let body_q = build_multipart_body(b3, &[("file", Some("q.wav"), b"RIFF0000WAVE")]);
    let resp = client
        .post(format!("{url}?model=asr-b"))
        .header(CONTENT_TYPE, format!("multipart/form-data; boundary={b3}"))
        .body(body_q)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("asr-b")
    );

    // 4. Unknown multipart `model` returns 404 listing both running transcribe models.
    let b4 = "----KindlingAsrUnknown";
    let body_u = build_multipart_body(
        b4,
        &[
            ("model", None, b"no-such-asr"),
            ("file", Some("u.wav"), b"RIFF0000WAVE"),
        ],
    );
    let resp = client
        .post(&url)
        .header(CONTENT_TYPE, format!("multipart/form-data; boundary={b4}"))
        .body(body_u)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);
    let err_json: Value = resp.json().await.unwrap();
    let models = err_json["models"].as_array().unwrap();
    assert!(models.iter().any(|m| m == "asr-a"));
    assert!(models.iter().any(|m| m == "asr-b"));

    // 5. Missing `model` when 2 transcribe instances run returns 404.
    let b5 = "----KindlingAsrMissing";
    let body_m = build_multipart_body(b5, &[("file", Some("m.wav"), b"RIFF0000WAVE")]);
    let resp = client
        .post(&url)
        .header(CONTENT_TYPE, format!("multipart/form-data; boundary={b5}"))
        .body(body_m)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);

    let _ = shutdown_tx.send(true);
    let _ = proxy_handle.await;
    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn workloads_live_usage_delivered_over_agent_sync_before_bucket_rollover() {
    let state_dir = temp_state_dir("live-sync");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    fs::write(paths.token_file(), "test-machine-token\n").unwrap();

    let proxy_port = pick_free_port();
    let desired = DesiredState {
        settings: DesiredSettings {
            bind: "127.0.0.1".to_string(),
            port: proxy_port,
            headroom_bytes: 8 * GIB,
            auto_update: true,
            ..Default::default()
        },
        keys: vec![],
        instances: vec![make_instance("live00000001", "llm", "live-llm")],
        remove_weights: vec![],
        ..Default::default()
    };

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

    let metrics = MetricsStore::new();
    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        fake_tesserax_bin(),
        "0.6.7".to_string(),
        true,
        128 * GIB,
        Arc::new(MockDiskReader(500 * GIB)),
        Arc::clone(&metrics),
    );
    let active_link = new_active_link();
    let (update_tx, _update_rx) = watch::channel(None);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let ctx = ProxyContext::new(
        paths.clone(),
        fake_probe(),
        "0.6.7".to_string(),
        Arc::clone(&sup),
        Arc::clone(&metrics),
        Arc::clone(&active_link),
        IdleTracker::new(),
    );
    let proxy_handle = tokio::spawn(run_proxy(ctx, shutdown_rx.clone()));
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

    wait_for_running_models(proxy_port, &["live-llm"]).await;

    // Send one request and verify FakePortal receives the live bucket within seconds (no 5m wait).
    let client = Client::builder().no_proxy().build().unwrap();
    let resp = client
        .post(format!("http://127.0.0.1:{proxy_port}/v1/chat/completions"))
        .json(&json!({"model": "live-llm", "messages": [{"role": "user", "content": "ping"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let _ = resp.text().await.unwrap();

    let deadline = Instant::now() + Duration::from_secs(6);
    let mut saw_live_bucket = false;
    while Instant::now() < deadline {
        let syncs = received_syncs.lock().await;
        if syncs.iter().any(|s| {
            s.buckets.iter().any(|b| {
                b.instance_id == "live00000001"
                    && b.prompt_tokens == 12
                    && b.generation_tokens == 24
                    && b.routes
                        .iter()
                        .any(|r| r.route == "/v1/chat/completions" && r.r2xx == 1)
            })
        }) {
            saw_live_bucket = true;
            break;
        }
        drop(syncs);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        saw_live_bucket,
        "expected FakePortal to receive live in-progress usage bucket over agent sync"
    );

    // Wait for one more idle sync and confirm no duplicate bucket is sent while idle.
    let count_before = received_syncs.lock().await.len();
    let idle_deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < idle_deadline {
        if received_syncs.lock().await.len() > count_before {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    {
        let syncs = received_syncs.lock().await;
        assert!(syncs.len() > count_before, "expected follow-up idle sync");
        assert!(
            syncs.last().unwrap().buckets.is_empty(),
            "follow-up idle sync should not resend unchanged active bucket"
        );
    }

    let _ = shutdown_tx.send(true);
    let _ = portal_stop_tx.send(true);
    let _ = sync_handle.await;
    let _ = proxy_handle.await;
    let _ = portal_handle.await;
    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn workloads_detect_routing_multipart_json_query_raw_and_host_backend() {
    let state_dir = temp_state_dir("detect-routing");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    // Exercise CPU ("host") backend support end-to-end.
    let host_probe = parse_machine_json(
        r#"{"os":"linux","arch":"x86_64","device":"CPU","backend":"host","device_arch":"cpu","driver":"","shares_host_memory":true,"device_memory_gb":32.0,"device_free_gb":16.0,"host_memory_gb":32.0,"host_available_gb":16.0}"#,
        "cpu-box".to_string(),
    )
    .unwrap();
    assert!(host_probe.supported);

    let proxy_port = pick_free_port();
    let metrics = MetricsStore::new();
    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        fake_tesserax_bin(),
        "0.7.4".to_string(),
        host_probe.supported,
        host_probe.inventory.device_memory_bytes,
        Arc::new(MockDiskReader(100 * GIB)),
        Arc::clone(&metrics),
    );

    let mut det_a = make_instance("det000000001", "detect", "yolo26m");
    det_a.recipe_toml = r#"name = "yolo26m"

[weights]
hf = "Ultralytics/YOLO26@070ac3c51435984d992ba92eb3f234daf4e4500d"
file = "yolo26m.pt"

[serve]
task = "detect"
served_model_name = "yolo26m"
image_size = 640
"#
    .to_string();
    let mut det_b = make_instance("det000000002", "detect", "yolo26s-pose");
    det_b.recipe_toml = r#"name = "yolo26s-pose"

[weights]
hf = "Ultralytics/YOLO26@070ac3c51435984d992ba92eb3f234daf4e4500d"
file = "yolo26s-pose.pt"

[serve]
task = "detect"
served_model_name = "yolo26s-pose"
image_size = 640
"#
    .to_string();

    let desired = DesiredState {
        settings: DesiredSettings {
            bind: "127.0.0.1".to_string(),
            port: proxy_port,
            headroom_bytes: 2 * GIB,
            auto_update: true,
            ..Default::default()
        },
        keys: vec![],
        instances: vec![det_a, det_b],
        remove_weights: vec![],
        ..Default::default()
    };

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let proxy_ctx = ProxyContext::new(
        paths.clone(),
        host_probe,
        "0.7.4".to_string(),
        Arc::clone(&sup),
        Arc::clone(&metrics),
        new_active_link(),
        IdleTracker::new(),
    );
    let proxy_handle = tokio::spawn(run_proxy(proxy_ctx, shutdown_rx));
    sup.apply_desired(desired).await;

    wait_for_running_models(proxy_port, &["yolo26m", "yolo26s-pose"]).await;

    let client = Client::builder().no_proxy().build().unwrap();
    let url = format!("http://127.0.0.1:{proxy_port}/v1/detect");

    // 1. Multipart form-data with `model=yolo26m` + `file`
    let b1 = "----KindlingDetectMp";
    let body_mp = build_multipart_body(
        b1,
        &[
            ("model", None, b"yolo26m"),
            ("file", Some("frame.jpg"), b"\xff\xd8\xff\xe0fakejpeg"),
        ],
    );
    let resp = client
        .post(&url)
        .header(CONTENT_TYPE, format!("multipart/form-data; boundary={b1}"))
        .body(body_mp)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("yolo26m")
    );
    let val: Value = resp.json().await.unwrap();
    assert_eq!(val["model"], "yolo26m");
    assert_eq!(val["detections"][0]["label"], "person");

    // 2. JSON body with `model=yolo26s-pose` + base64 `image`
    let resp = client
        .post(&url)
        .json(&json!({"model": "yolo26s-pose", "image": "AAAA", "conf": 0.3}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("yolo26s-pose")
    );
    let val: Value = resp.json().await.unwrap();
    assert_eq!(val["model"], "yolo26s-pose");

    // 3. Query string `?model=yolo26m` with raw `image/jpeg` body
    let resp = client
        .post(format!("{url}?model=yolo26m&conf=0.25"))
        .header(CONTENT_TYPE, "image/jpeg")
        .body(b"\xff\xd8\xff\xe0rawjpeg".to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("yolo26m")
    );

    // 4. Query string `?model=yolo26s-pose` with multipart body lacking `model` field
    let b4 = "----KindlingDetectQuery";
    let body_q = build_multipart_body(b4, &[("file", Some("q.jpg"), b"\xff\xd8\xff\xe0")]);
    let resp = client
        .post(format!("{url}?model=yolo26s-pose"))
        .header(CONTENT_TYPE, format!("multipart/form-data; boundary={b4}"))
        .body(body_q)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("yolo26s-pose")
    );

    // 5. Missing `model` when 2 detect models run returns 404 listing both models
    let resp = client
        .post(&url)
        .header(CONTENT_TYPE, "image/jpeg")
        .body(b"\xff\xd8\xff\xe0raw".to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);
    let err_json: Value = resp.json().await.unwrap();
    let models = err_json["models"].as_array().unwrap();
    assert!(models.iter().any(|m| m == "yolo26m"));
    assert!(models.iter().any(|m| m == "yolo26s-pose"));

    // 6. Usage metrics record `/v1/detect` requests
    let snap = metrics.prepare_sync_buckets(now_epoch_ms()).await;
    let route_hits: u64 = snap
        .buckets
        .iter()
        .flat_map(|b| b.routes.iter())
        .filter(|r| r.route == "/v1/detect")
        .map(|r| r.r2xx)
        .sum();
    assert_eq!(route_hits, 4);

    let _ = shutdown_tx.send(true);
    let _ = proxy_handle.await;
    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn workloads_decide_routing_systemone() {
    let state_dir = temp_state_dir("decide-routing");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    let probe = parse_machine_json(
        r#"{"os":"linux","arch":"x86_64","device":"CPU","backend":"host","device_arch":"cpu","driver":"","shares_host_memory":true,"device_memory_gb":32.0,"device_free_gb":16.0,"host_memory_gb":32.0,"host_available_gb":16.0}"#,
        "decide-box".to_string(),
    )
    .unwrap();
    let proxy_port = pick_free_port();
    let metrics = MetricsStore::new();
    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        fake_tesserax_bin(),
        "0.8.0".to_string(),
        probe.supported,
        probe.inventory.device_memory_bytes,
        Arc::new(MockDiskReader(100 * GIB)),
        Arc::clone(&metrics),
    );

    let mut dec = make_instance("dec000000001", "decide", "clef-2");
    dec.recipe_toml = r#"name = "clef-2"

[weights]
hf = "Cloudflare/clef-2@0fe0dd34811ce7402715d7f37ea48ae3147394df"

[serve]
task = "decide"
served_model_name = "clef-2"
"#
    .to_string();

    let desired = DesiredState {
        settings: DesiredSettings {
            bind: "127.0.0.1".to_string(),
            port: proxy_port,
            headroom_bytes: 2 * GIB,
            auto_update: true,
            ..Default::default()
        },
        keys: vec![],
        instances: vec![dec],
        remove_weights: vec![],
        ..Default::default()
    };

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let proxy_ctx = ProxyContext::new(
        paths.clone(),
        probe,
        "0.8.0".to_string(),
        Arc::clone(&sup),
        Arc::clone(&metrics),
        new_active_link(),
        IdleTracker::new(),
    );
    let proxy_handle = tokio::spawn(run_proxy(proxy_ctx, shutdown_rx));
    sup.apply_desired(desired).await;

    wait_for_running_models(proxy_port, &["clef-2"]).await;

    let client = Client::builder().no_proxy().build().unwrap();
    let url = format!("http://127.0.0.1:{proxy_port}/v1/systemone");
    let resp = client
        .post(&url)
        .json(&json!({
            "model": "clef-2",
            "state": "User asked to reset their password.",
            "questions": { "urgent": { "type": "noul" } }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("clef-2")
    );
    let val: Value = resp.json().await.unwrap();
    assert_eq!(val["model"], "clef-2");
    assert_eq!(val["answers"]["urgent"]["noul"], 0.91);

    let snap = metrics.prepare_sync_buckets(now_epoch_ms()).await;
    let route_hits: u64 = snap
        .buckets
        .iter()
        .flat_map(|b| b.routes.iter())
        .filter(|r| r.route == "/v1/systemone")
        .map(|r| r.r2xx)
        .sum();
    assert_eq!(route_hits, 1);

    let _ = shutdown_tx.send(true);
    let _ = proxy_handle.await;
    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}
