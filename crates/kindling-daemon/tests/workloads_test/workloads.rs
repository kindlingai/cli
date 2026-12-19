use http::header::CONTENT_TYPE;
use kindling_core::metrics::{MetricsStore, now_epoch_ms};
use kindling_core::proto::{DesiredInstance, SyncRequest};
pub(crate) use kindling_testkit::workloads::*;
use reqwest::Client;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::sync::Mutex;
fn assert_model(resp: &reqwest::Response, model: &str) {
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some(model)
    );
}

pub async fn check_hits(metrics: &MetricsStore, route: &str, expected: u64) {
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

pub async fn multipart_detection(client: &Client, url: &str) {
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

pub async fn json_detection(client: &Client, url: &str) {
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

pub async fn query_detection(client: &Client, url: &str) {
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

pub async fn missing_detector(client: &Client, url: &str) {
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

fn six_models() -> Vec<DesiredInstance> {
    let routes = kindling_core::surface::WorkloadRoutes::without_engine();
    [
        ("wkld00000001", "/v1/chat/completions", "llm-model"),
        ("wkld00000002", "/v1/embeddings", "embed-model"),
        ("wkld00000003", "/v1/audio/transcriptions", "asr-model"),
        ("wkld00000004", "/v1/diarize", "diarize-model"),
        ("wkld00000005", "/v1/images/generations", "image-model"),
        ("wkld00000006", "/v1/audio/speech", "tts-model"),
    ]
    .into_iter()
    .map(|(id, path, model)| {
        let (workload, _) = routes
            .matches(path)
            .unwrap_or_else(|| panic!("missing route {path}"));
        make_instance(id, workload, model)
    })
    .collect()
}

pub async fn check_chat(client: &Client, base: &str) {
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

pub async fn check_embedding(client: &Client, base: &str) {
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

pub async fn check_transcription(client: &Client, base: &str) {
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

pub async fn check_diarization(client: &Client, base: &str) {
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

pub async fn check_image(client: &Client, base: &str) {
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

pub async fn check_speech(client: &Client, base: &str) {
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

pub async fn check_routes(metrics: &MetricsStore) {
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

pub async fn file_first(client: &Client, url: &str) {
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

pub async fn model_first(client: &Client, url: &str) {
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

pub async fn query_model(client: &Client, url: &str) {
    // Query string `?model=asr-b` routes without needing multipart `model` field.
    let b3 = "----KindlingAsrQuery";
    let body_q = build_multipart_body(b3, &[("file", Some("q.wav"), b"RIFF0000WAVE")]);
    let resp = post_multipart(client, &format!("{url}?model=asr-b"), b3, body_q).await;
    assert_model(&resp, "asr-b");
}

pub async fn unknown_model(client: &Client, url: &str) {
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

pub async fn missing_model(client: &Client, url: &str) {
    // Missing `model` when 2 transcribe instances run returns 404.
    let b5 = "----KindlingAsrMissing";
    let body_m = build_multipart_body(b5, &[("file", Some("m.wav"), b"RIFF0000WAVE")]);
    let resp = post_multipart(client, url, b5, body_m).await;
    assert_eq!(resp.status(), 404);
}

pub async fn live_request(proxy_port: u16) {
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

pub async fn wait_usage(received_syncs: &Mutex<Vec<SyncRequest>>) {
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

pub async fn check_idle(received_syncs: &Mutex<Vec<SyncRequest>>) {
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

pub async fn request_decision(proxy_port: u16) -> Value {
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

pub async fn with_models(
    scenario: Scenario,
    test: impl AsyncFnOnce(&Client, &str, u16, &MetricsStore),
) {
    use Scenario::*;
    let label = match scenario {
        Detect => "detect-routing",
        Decide => "decide-routing",
        Six => "six-workloads",
        Asr => "dual-transcribe",
    };
    let (dir, paths) = test_paths(label);
    let (port, sup, metrics, tx, task) = match scenario {
        Detect => {
            let probe = cpu_probe("cpu-box");
            assert!(probe.supported);
            let devices = vec![
                detector("det000000001", "yolo26m"),
                detector("det000000002", "yolo26s-pose"),
            ];
            start_cpu(
                &paths,
                probe,
                "0.7.4",
                devices,
                &["yolo26m", "yolo26s-pose"],
            )
            .await
        }
        Decide => {
            start_cpu(
                &paths,
                cpu_probe("decide-box"),
                "0.8.0",
                vec![decider()],
                &["clef-2"],
            )
            .await
        }
        Six | Asr => {
            let instances = match scenario {
                Six => six_models(),
                _ => vec![
                    make_instance("asra00000001", "transcribe", "asr-a"),
                    make_instance("asrb00000002", "transcribe", "asr-b"),
                ],
            };
            let (sup, m, p, tx, t) = serve_models(&paths, instances).await;
            if matches!(scenario, Six) {
                wait_six(p).await;
            } else {
                wait_for_running_models(p, &["asr-a", "asr-b"]).await;
            }
            (p, sup, m, tx, t)
        }
    };
    let client = Client::builder().no_proxy().build().unwrap();
    let path = match scenario {
        Detect => "/v1/detect",
        Asr => "/v1/audio/transcriptions",
        _ => "",
    };
    let url = format!("http://127.0.0.1:{port}{path}");
    test(&client, &url, port, &metrics).await;
    stop_proxy(&sup, &dir, tx, task).await;
}

pub async fn wait_six(proxy_port: u16) {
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

pub enum Scenario {
    Detect,
    Decide,
    Six,
    Asr,
}
