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
use kindling_testkit::{fake_tesserax_bin, pick_free_port, temp_state_dir};
use reqwest::Client;
use serde_json::{Value, json};
use std::collections::BTreeMap;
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

fn test_paths(label: &str) -> (std::path::PathBuf, Paths) {
    let dir = temp_state_dir(label);
    let paths = Paths::with_root(dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    (dir, paths)
}

fn cpu_probe(name: &str) -> kindling_core::machine::MachineProbe {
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

fn assert_model(resp: &reqwest::Response, model: &str) {
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some(model)
    );
}

async fn post_multipart(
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

async fn post_json(client: &Client, url: &str, body: Value) -> reqwest::Response {
    client.post(url).json(&body).send().await.unwrap()
}

async fn start_cpu(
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

fn detector(id: &str, name: &str) -> DesiredInstance {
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

async fn check_hits(metrics: &MetricsStore, route: &str, expected: u64) {
    let snap = metrics.prepare_sync_buckets(now_epoch_ms()).await;
    let route_hits: u64 = snap
        .buckets
        .iter()
        .flat_map(|b| b.routes.iter())
        .filter(|r| r.route == route)
        .map(|r| r.r2xx)
        .sum();
    assert_eq!(route_hits, expected, "{route}");
}

fn decider() -> DesiredInstance {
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

async fn multipart_detection(client: &Client, url: &str) {
    // Multipart form-data with `model=yolo26m` + `file`
    let b1 = "----KindlingDetectMp";
    let body_mp = build_multipart_body(
        b1,
        &[
            ("model", None, b"yolo26m"),
            ("file", Some("frame.jpg"), b"\xff\xd8\xff\xe0fakejpeg"),
        ],
    );
    let resp = post_multipart(client, url, b1, body_mp).await;
    assert_model(&resp, "yolo26m");
    let val: Value = resp.json().await.unwrap();
    assert_eq!(val["model"], "yolo26m");
    assert_eq!(val["detections"][0]["label"], "person");
}

async fn json_detection(client: &Client, url: &str) {
    // JSON body with `model=yolo26s-pose` + base64 `image`
    let resp = post_json(
        client,
        url,
        json!({"model": "yolo26s-pose", "image": "AAAA", "conf": 0.3}),
    )
    .await;
    assert_model(&resp, "yolo26s-pose");
    let val: Value = resp.json().await.unwrap();
    assert_eq!(val["model"], "yolo26s-pose");
}

async fn query_detection(client: &Client, url: &str) {
    // Query string `?model=yolo26m` with raw `image/jpeg` body
    let resp = client
        .post(format!("{url}?model=yolo26m&conf=0.25"))
        .header(CONTENT_TYPE, "image/jpeg")
        .body(b"\xff\xd8\xff\xe0rawjpeg".to_vec())
        .send()
        .await
        .unwrap();
    assert_model(&resp, "yolo26m");

    // Query string `?model=yolo26s-pose` with multipart body lacking `model` field
    let b4 = "----KindlingDetectQuery";
    let body_q = build_multipart_body(b4, &[("file", Some("q.jpg"), b"\xff\xd8\xff\xe0")]);
    let resp = post_multipart(client, &format!("{url}?model=yolo26s-pose"), b4, body_q).await;
    assert_model(&resp, "yolo26s-pose");
}

async fn missing_detector(client: &Client, url: &str) {
    // Missing `model` with 2 detectors: 404 listing both.
    let resp = client
        .post(url)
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
}

async fn active_snapshot(store: &MetricsStore, bucket0_s: u64) {
    let t1_ms = (bucket0_s + 10) * 1000;

    // Record 1st request in active bucket0.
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

    // Unacked syncs are re-emitted by the next prepare.
    let p1_retry = store.prepare_sync_buckets(t1_ms + 10_000).await;
    assert_eq!(p1_retry.buckets.len(), 1);

    // Acking p1 silences idle syncs inside the same bucket.
    store.ack_sync_buckets(&p1_retry).await;
    let p_idle = store.prepare_sync_buckets(t1_ms + 20_000).await;
    assert!(
        p_idle.buckets.is_empty(),
        "idle active bucket must not resend after ack"
    );
}

async fn concurrent_request(store: &MetricsStore, bucket0_s: u64) {
    // A third request arrives while sync is in flight.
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

    // Request #3 (400) precedes the ack. No busy_ms/ttfb_hist.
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

    // Request #3 bumped the revision, so it's not lost.
    let p3 = store.prepare_sync_buckets(t3_ms + 1_000).await;
    assert_eq!(p3.buckets.len(), 1);
    assert_eq!(p3.buckets[0].routes[0].r2xx, 2);
    assert_eq!(p3.buckets[0].routes[0].r4xx, 1);
    assert_eq!(p3.buckets[0].busy_ms, 320);
    store.ack_sync_buckets(&p3).await;
}

async fn sealed_snapshot(store: &MetricsStore, bucket0_s: u64) {
    // Past 300s, bucket0 seals with exact cumulative totals.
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

fn six_models() -> Vec<DesiredInstance> {
    let instances = vec![
        make_instance("wkld00000001", "llm", "llm-model"),
        make_instance("wkld00000002", "embed", "embed-model"),
        make_instance("wkld00000003", "transcribe", "asr-model"),
        make_instance("wkld00000004", "diarize", "diarize-model"),
        make_instance("wkld00000005", "image", "image-model"),
        make_instance("wkld00000006", "speech", "tts-model"),
    ];
    instances
}

async fn wait_six(proxy_port: u16) {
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
}

async fn check_chat(client: &Client, base: &str) {
    // llm -> /v1/chat/completions
    let resp = post_json(
        client,
        &format!("{base}/v1/chat/completions"),
        json!({"model": "llm-model", "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_model(&resp, "llm-model");
    let _ = resp.text().await.unwrap();
}

async fn check_embedding(client: &Client, base: &str) {
    // embed -> /v1/embeddings
    let resp = post_json(
        client,
        &format!("{base}/v1/embeddings"),
        json!({"model": "embed-model", "input": "hello"}),
    )
    .await;
    assert_model(&resp, "embed-model");
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["model"], "embed-model");
}

async fn check_transcription(client: &Client, base: &str) {
    // transcribe -> /v1/audio/transcriptions (multipart)
    let boundary = "----KindlingTranscribeTest";
    let mp = build_multipart_body(
        boundary,
        &[
            ("file", Some("clip.wav"), b"RIFF0000WAVE"),
            ("model", None, b"asr-model"),
        ],
    );
    let resp = post_multipart(
        client,
        &format!("{base}/v1/audio/transcriptions"),
        boundary,
        mp,
    )
    .await;
    assert_model(&resp, "asr-model");
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["model"], "asr-model");
}

async fn check_diarization(client: &Client, base: &str) {
    // diarize -> /v1/diarize (multipart)
    let boundary = "----KindlingDiarizeTest";
    let mp = build_multipart_body(
        boundary,
        &[
            ("file", Some("call.wav"), b"RIFF0000WAVE"),
            ("model", None, b"diarize-model"),
        ],
    );
    let resp = post_multipart(client, &format!("{base}/v1/diarize"), boundary, mp).await;
    assert_model(&resp, "diarize-model");
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["model"], "diarize-model");
}

async fn check_image(client: &Client, base: &str) {
    // image -> /v1/images/generations
    let resp = post_json(
        client,
        &format!("{base}/v1/images/generations"),
        json!({"model": "image-model", "prompt": "a campfire"}),
    )
    .await;
    assert_model(&resp, "image-model");
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["model"], "image-model");
}

async fn check_speech(client: &Client, base: &str) {
    // speech -> /v1/audio/speech and GET /v1/audio/voices
    let resp = post_json(
        client,
        &format!("{base}/v1/audio/speech"),
        json!({"model": "tts-model", "input": "hello world"}),
    )
    .await;
    assert_model(&resp, "tts-model");
    let wav = resp.bytes().await.unwrap();
    assert!(wav.starts_with(b"RIFF"));

    let resp = client
        .get(format!("{base}/v1/audio/voices"))
        .send()
        .await
        .unwrap();
    assert_model(&resp, "tts-model");
    let _ = resp.text().await.unwrap();
}

async fn check_routes(metrics: &MetricsStore) {
    // Let end_request tasks settle. Verify all 6 workloads.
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

    assert_eq!(by_inst["wkld00000002"].prompt_tokens, 4);
    for (id, route) in [
        ("wkld00000001", "/v1/chat/completions"),
        ("wkld00000002", "/v1/embeddings"),
        ("wkld00000003", "/v1/audio/transcriptions"),
        ("wkld00000004", "/v1/diarize"),
        ("wkld00000005", "/v1/images/generations"),
        ("wkld00000006", "/v1/audio/speech"),
        ("wkld00000006", "/v1/audio/voices"),
    ] {
        assert!(
            by_inst[id]
                .routes
                .iter()
                .any(|r| r.route == route && r.r2xx == 1),
            "{id} {route}"
        );
    }
}

async fn file_first(client: &Client, url: &str) {
    // Multipart with `file` BEFORE `model = asr-a`.
    let b1 = "----KindlingAsrA";
    let body_a = build_multipart_body(
        b1,
        &[
            ("file", Some("sample.wav"), b"RIFF0000WAVEdata"),
            ("model", None, b"asr-a"),
        ],
    );
    let resp = post_multipart(client, url, b1, body_a).await;
    assert_model(&resp, "asr-a");
    let json_a: Value = resp.json().await.unwrap();
    assert_eq!(json_a["model"], "asr-a");
}

async fn model_first(client: &Client, url: &str) {
    // Multipart with `model = asr-b` BEFORE `file`.
    let b2 = "----KindlingAsrB";
    let body_b = build_multipart_body(
        b2,
        &[
            ("model", None, b"asr-b"),
            ("file", Some("sample.wav"), b"RIFF0000WAVEdata"),
        ],
    );
    let resp = post_multipart(client, url, b2, body_b).await;
    assert_model(&resp, "asr-b");
    let json_b: Value = resp.json().await.unwrap();
    assert_eq!(json_b["model"], "asr-b");
}

async fn query_model(client: &Client, url: &str) {
    // Query string `?model=asr-b` routes without needing multipart `model` field.
    let b3 = "----KindlingAsrQuery";
    let body_q = build_multipart_body(b3, &[("file", Some("q.wav"), b"RIFF0000WAVE")]);
    let resp = post_multipart(client, &format!("{url}?model=asr-b"), b3, body_q).await;
    assert_model(&resp, "asr-b");
}

async fn unknown_model(client: &Client, url: &str) {
    // Unknown `model` 404s, listing both transcribe models.
    let b4 = "----KindlingAsrUnknown";
    let body_u = build_multipart_body(
        b4,
        &[
            ("model", None, b"no-such-asr"),
            ("file", Some("u.wav"), b"RIFF0000WAVE"),
        ],
    );
    let resp = post_multipart(client, url, b4, body_u).await;
    assert_eq!(resp.status(), 404);
    let err_json: Value = resp.json().await.unwrap();
    let models = err_json["models"].as_array().unwrap();
    assert!(models.iter().any(|m| m == "asr-a"));
    assert!(models.iter().any(|m| m == "asr-b"));
}

async fn missing_model(client: &Client, url: &str) {
    // Missing `model` when 2 transcribe instances run returns 404.
    let b5 = "----KindlingAsrMissing";
    let body_m = build_multipart_body(b5, &[("file", Some("m.wav"), b"RIFF0000WAVE")]);
    let resp = post_multipart(client, url, b5, body_m).await;
    assert_eq!(resp.status(), 404);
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

async fn live_request(proxy_port: u16) {
    // The live bucket must arrive in seconds, not 5m.
    let client = Client::builder().no_proxy().build().unwrap();
    let resp = post_json(
        &client,
        &format!("http://127.0.0.1:{proxy_port}/v1/chat/completions"),
        json!({"model": "live-llm", "messages": [{"role": "user", "content": "ping"}]}),
    )
    .await;
    assert_eq!(resp.status(), 200);
    let _ = resp.text().await.unwrap();
}

async fn wait_usage(received_syncs: &Mutex<Vec<SyncRequest>>) {
    let mut saw_live_bucket = false;
    let _ = tokio::time::timeout(Duration::from_secs(6), async {
        loop {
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
    })
    .await;
    assert!(
        saw_live_bucket,
        "expected FakePortal to receive live in-progress usage bucket over agent sync"
    );
}

async fn check_idle(received_syncs: &Mutex<Vec<SyncRequest>>) {
    // An idle sync must not resend the bucket.
    let count_before = received_syncs.lock().await.len();
    let _ = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if received_syncs.lock().await.len() > count_before {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    {
        let syncs = received_syncs.lock().await;
        assert!(syncs.len() > count_before, "expected follow-up idle sync");
        assert!(
            syncs.last().unwrap().buckets.is_empty(),
            "follow-up idle sync should not resend unchanged active bucket"
        );
    }
}

async fn serve_models(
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

async fn stop_proxy(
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

fn start_sync(
    paths: &Paths,
    portal_port: u16,
    update_tx: watch::Sender<Option<kindling_core::proto::UpdateSpec>>,
) -> (
    Arc<Supervisor>,
    watch::Sender<bool>,
    tokio::task::JoinHandle<()>,
    tokio::task::JoinHandle<()>,
) {
    let metrics = MetricsStore::new();
    let sup = workload_supervisor(paths, "0.6.7", true, 128 * GIB, 500 * GIB, &metrics);
    let active_link = new_active_link();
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

async fn request_decision(proxy_port: u16) -> Value {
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
    assert_model(&resp, "clef-2");
    let val: Value = resp.json().await.unwrap();
    val
}

mod routing_test;
mod usage_test;
