use http::header::{AUTHORIZATION, CONTENT_TYPE};

use kindling::recipe::validate_recipe;

pub(crate) use kindling_testkit::portal::*;
use reqwest::Client;
use serde_json::{Value, json};
use std::fs;
use std::path::Path;

use std::time::Duration;
pub async fn send_canary(client: &Client, proxy_port: u16) {
    let resp = client
        .post(format!(
            "http://127.0.0.1:{proxy_port}/v1/chat/completions?debug=CANARY-7f3a"
        ))
        .json(&json!({
            "model": "canary-model",
            "messages": [{"role": "user", "content": "secret payload CANARY-7f3a"}]
        }))
        .send()
        .await
        .expect("send canary request");
    assert_eq!(resp.status().as_u16(), 200);
    let _ = resp.text().await;
}

pub async fn offline_request(client: &Client, proxy_port: u16) {
    let resp = client
        .post(format!("http://127.0.0.1:{proxy_port}/v1/chat/completions"))
        .json(&json!({"model": "offline-model", "messages": []}))
        .send()
        .await
        .expect("offline inference request");
    assert_eq!(resp.status().as_u16(), 200);
}

pub async fn empty_models(client: &Client, proxy_port: u16) {
    // Proxy /v1/models should now be empty.
    let models: Value = client
        .get(format!("http://127.0.0.1:{proxy_port}/v1/models"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(models["data"].as_array().unwrap().len(), 0);
}

pub async fn check_privacy(portal: &FakePortal, sync_before: usize) {
    // Wait for at least one sync after the canary request.
    let _ = tokio::time::timeout(Duration::from_secs(10), async {
        while portal.sync_count().await <= sync_before {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(portal.sync_count().await > sync_before);

    let payloads = portal.sync_payloads().await;
    for p in &payloads {
        assert!(
            !p.contains("CANARY-7f3a"),
            "privacy violation: sync payload contained canary!"
        );
    }
}

pub async fn wait_revocation(state_dir: &std::path::Path) {
    let _ = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if !state_dir.join("token").exists() && !state_dir.join("desired.json").exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;

    assert!(
        !state_dir.join("token").exists(),
        "token file must be deleted on revocation"
    );
    assert!(
        !state_dir.join("desired.json").exists(),
        "desired.json must be deleted on revocation"
    );
}

pub async fn check_terminated(client: &Client, child_port: u16) {
    // Child process must no longer be listening.
    let child_alive = client
        .get(format!("http://127.0.0.1:{child_port}/health"))
        .send()
        .await
        .is_ok();
    assert!(
        !child_alive,
        "child tesserax process must be terminated on revocation"
    );
}

pub fn valid_vectors(base: &Path) {
    let mut ok_count = 0;
    for entry in fs::read_dir(base.join("ok")).expect("read ok vectors") {
        let path = entry.unwrap().path();
        if path.extension().and_then(|s| s.to_str()) != Some("toml") {
            continue;
        }
        let text = fs::read_to_string(&path).unwrap();
        let res = validate_recipe(&text);
        assert!(
            res.is_ok(),
            "expected OK vector {} to pass, got {:?}",
            path.display(),
            res.err()
        );
        ok_count += 1;
    }
    assert_eq!(
        ok_count, 26,
        "expected 10 single-node public recipes + 5 built-ins + 1 weight-streaming + 1 cluster + 1 bounded-kv + 1 live + 7 Tessera value-rule = 26 ok vectors"
    );
}

pub fn invalid_vectors(base: &Path) {
    let mut bad_count = 0;
    let mut bad_names = std::collections::BTreeSet::new();
    for entry in fs::read_dir(base.join("bad")).expect("read bad vectors") {
        let path = entry.unwrap().path();
        if path.extension().and_then(|s| s.to_str()) != Some("toml") {
            continue;
        }
        bad_names.insert(path.file_name().unwrap().to_string_lossy().into_owned());
        let text = fs::read_to_string(&path).unwrap();
        let res = validate_recipe(&text);
        assert!(
            res.is_err(),
            "expected BAD vector {} to fail, but it passed",
            path.display()
        );
        bad_count += 1;
    }
    assert!(
        bad_count >= 44,
        "expected at least 44 bad recipe vectors, got {bad_count}"
    );

    // Managed-only bad vectors in managed.txt must exist.
    let managed = fs::read_to_string(base.join("managed.txt")).expect("read managed.txt");
    let managed: Vec<&str> = managed
        .lines()
        .map(|l| l.split('#').next().unwrap().trim())
        .filter(|l| !l.is_empty())
        .collect();
    assert!(!managed.is_empty());
    for name in &managed {
        assert!(
            bad_names.contains(*name),
            "managed.txt lists {name}, which is not a bad vector"
        );
    }
}

pub async fn check_sse(client: &Client, proxy_port: u16) {
    // No `model` field, auth stripped, SSE streams incrementally.
    let resp = client
        .post(format!("http://127.0.0.1:{proxy_port}/v1/chat/completions"))
        .header(AUTHORIZATION, "Bearer client-secret-must-be-stripped")
        .header("x-api-key", "client-x-api-key-must-be-stripped")
        .json(&json!({"messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .expect("single-instance chat request");

    assert_eq!(resp.status().as_u16(), 200);
    assert_eq!(
        resp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("alpha")
    );
    assert_eq!(
        resp.headers()
            .get("x-saw-x-api-key")
            .and_then(|v| v.to_str().ok()),
        Some("false")
    );
    assert_eq!(
        resp.headers()
            .get("x-auth-internal")
            .and_then(|v| v.to_str().ok()),
        Some("true")
    );

    let (full_text, chunk_times) = kindling_testkit::read_stream(resp).await;
    assert!(full_text.contains("\"chunk\":1"));
    assert!(full_text.contains("\"chunk\":3"));
    assert!(full_text.contains("[DONE]"));
    assert!(
        chunk_times.len() >= 2,
        "expected incremental SSE chunks, got {} frames",
        chunk_times.len()
    );
    let spread = *chunk_times.last().unwrap() - *chunk_times.first().unwrap();
    assert!(
        spread >= Duration::from_millis(50),
        "expected SSE chunks to stream incrementally (spread {:?})",
        spread
    );
}

pub async fn check_endpoints(client: &Client, proxy_port: u16) {
    // Check unknown, realtime, health, and status endpoints.
    let not_found = client
        .get(format!("http://127.0.0.1:{proxy_port}/v1/nonexistent"))
        .send()
        .await
        .unwrap();
    assert_eq!(not_found.status().as_u16(), 404);

    let realtime = client
        .get(format!("http://127.0.0.1:{proxy_port}/v1/realtime"))
        .send()
        .await
        .unwrap();
    assert_eq!(realtime.status().as_u16(), 501);

    let health: Value = client
        .get(format!("http://127.0.0.1:{proxy_port}/health"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["status"], "ok");

    let status: Value = client
        .get(format!("http://127.0.0.1:{proxy_port}/kindling/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["linked"], true);
}

pub async fn route_models(client: &Client, proxy_port: u16) {
    let r_alpha = client
        .post(format!("http://127.0.0.1:{proxy_port}/v1/chat/completions"))
        .json(&json!({"model": "alpha", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_alpha.status().as_u16(), 200);
    assert_eq!(
        r_alpha
            .headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("alpha")
    );

    let r_beta = client
        .post(format!("http://127.0.0.1:{proxy_port}/v1/chat/completions"))
        .json(&json!({"model": "beta", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_beta.status().as_u16(), 200);
    assert_eq!(
        r_beta
            .headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("beta")
    );

    let r_missing = client
        .post(format!("http://127.0.0.1:{proxy_port}/v1/chat/completions"))
        .json(&json!({"model": "does-not-exist", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_missing.status().as_u16(), 404);
    let missing_body: Value = r_missing.json().await.unwrap();
    assert_eq!(missing_body["error"], "model not found");
}

pub async fn route_query(client: &Client, proxy_port: u16) {
    // 3b. Query string `?model=beta` and multipart/form-data routing.
    let r_query = client
        .post(format!(
            "http://127.0.0.1:{proxy_port}/v1/chat/completions?model=beta"
        ))
        .json(&json!({"messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_query.status().as_u16(), 200);
    assert_eq!(
        r_query
            .headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("beta")
    );
}

pub async fn route_multipart(client: &Client, proxy_port: u16) {
    let boundary = "----KindlingTestBoundary";
    let mp_body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nalpha\r\n--{boundary}--\r\n"
    );
    let r_mp = client
        .post(format!("http://127.0.0.1:{proxy_port}/v1/chat/completions"))
        .header(
            CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(mp_body)
        .send()
        .await
        .unwrap();
    assert_eq!(r_mp.status().as_u16(), 200);
    assert_eq!(
        r_mp.headers()
            .get("x-fake-model")
            .and_then(|v| v.to_str().ok()),
        Some("alpha")
    );
}

pub async fn check_card(client: &Client, proxy_port: u16) {
    // Verify `/v1/models/{id}` lookup.
    let card_resp = client
        .get(format!("http://127.0.0.1:{proxy_port}/v1/models/beta"))
        .send()
        .await
        .unwrap();
    assert_eq!(card_resp.status().as_u16(), 200);
    let card_json: Value = card_resp.json().await.unwrap();
    assert_eq!(card_json["id"], "beta");
}

pub async fn wait_readiness(portal: &FakePortal) {
    // Readiness must reach portal before next heartbeat, sans WebSocket.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if portal.sync_payloads().await.iter().any(|body| {
                let request: Value = serde_json::from_str(body).unwrap();
                request["instances"][0]["state"] == "running"
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("ready status did not wake sync");
}

pub async fn wait_for_models(client: &Client, port: u16, names: &[&str]) {
    let ready = |ids: &[&str]| names.iter().all(|name| ids.contains(name));
    let timeout = Duration::from_secs(20);
    let poll = Duration::from_millis(100);
    assert!(
        kindling_testkit::poll_models(client, port, ready, timeout, poll).await,
        "models {names:?} missing on port {port}"
    );
}
