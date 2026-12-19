use super::*;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

async fn spawn_metrics_server(
    prompt: Arc<AtomicU64>,
    generation: Arc<AtomicU64>,
) -> (u16, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let p = prompt.load(Ordering::SeqCst);
            let g = generation.load(Ordering::SeqCst);
            tokio::spawn(async move {
                let mut buf = [0u8; 1024];
                let _ = stream.read(&mut buf).await;
                let body = format!(
                    "tessera:prompt_tokens_total {p}\ntessera:generation_tokens_total {g}\n"
                );
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.shutdown().await;
            });
        }
    });
    (port, handle)
}

/// `cum`: cumulative cells for le 0.2 ... 3, 5, +Inf.
fn voice_text(cum: [u64; 12], chunks: u64, misses: u64, barge: u64) -> String {
    let les = [
        "0.2", "0.3", "0.4", "0.5", "0.6", "0.8", "1", "1.5", "2", "3", "5", "+Inf",
    ];
    let mut s = String::from("# TYPE tessera:realtime_voice_to_voice_seconds histogram\n");
    for (le, c) in les.iter().zip(cum) {
        s += &format!("tessera:realtime_voice_to_voice_seconds_bucket{{le=\"{le}\"}} {c}\n");
    }
    s += &format!(
        "tessera:asr_stream_chunks_total {chunks}\n\
             tessera:asr_stream_chunk_deadline_misses_total {misses}\n\
             tessera:realtime_barge_in_total {barge}\n"
    );
    s
}

#[test]
fn voice_parse_merges() {
    let cum = [1, 3, 3, 6, 6, 7, 7, 8, 8, 10, 12, 15];
    let v = parse_prometheus_voice(&voice_text(cum, 40, 2, 5));
    // Cells 3s..5s and 5s..+Inf merge: 15 - 10.
    assert_eq!(v.hist, Some([1, 2, 0, 3, 0, 1, 0, 1, 0, 2, 5]));
    assert_eq!(
        (v.asr_chunks, v.asr_misses, v.barge_ins),
        (Some(40), Some(2), Some(5))
    );

    let full = voice_text(cum, 1, 0, 0);
    let missing: String = full
        .lines()
        .filter(|l| !l.contains("le=\"0.8\""))
        .collect::<Vec<_>>()
        .join("\n");
    assert_eq!(parse_prometheus_voice(&missing).hist, None);
    let shrinking = voice_text([1, 3, 2, 6, 6, 7, 7, 8, 8, 10, 12, 15], 1, 0, 0);
    assert_eq!(parse_prometheus_voice(&shrinking).hist, None);
    assert_eq!(
        parse_prometheus_voice("tessera:prompt_tokens_total 3\n"),
        VoiceReading::default()
    );
}

/// Serves whatever `body` holds at request time.
async fn spawn_body_server(body: Arc<Mutex<String>>) -> (u16, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let body = body.lock().unwrap().clone();
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf).await;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes()).await;
            let _ = stream.shutdown().await;
        }
    });
    (port, server)
}

#[tokio::test]
async fn cached_tokens_diff() {
    let body = Arc::new(Mutex::new(String::new()));
    let (port, server) = spawn_body_server(Arc::clone(&body)).await;
    let store = MetricsStore::new();
    store
        .register_scrape_target(
            "inst1".into(),
            format!("http://127.0.0.1:{port}"),
            "k".into(),
        )
        .await;
    let t_ms = (bucket_start_for(1_700_001_000) + 10) * 1000;
    let mut step = 0;
    let mut scrape = |p: u64, g: u64, c: Option<u64>| {
        let mut text =
            format!("tessera:prompt_tokens_total {p}\ntessera:generation_tokens_total {g}\n");
        if let Some(c) = c {
            text += &format!("tessera:prompt_tokens_cached_total {c}\n");
        }
        *body.lock().unwrap() = text;
        step += 1;
        let store = Arc::clone(&store);
        async move {
            let p = store.prepare_sync_buckets(t_ms + step * 1_000).await;
            store.ack_sync_buckets(&p).await;
            let b = &p.buckets[0];
            (b.prompt_tokens, b.generation_tokens, b.cached_prompt_tokens)
        }
    };

    assert_eq!(scrape(100, 10, Some(40)).await, (100, 10, 40));
    // Partial scrape: no cached delta, others still diff.
    assert_eq!(scrape(150, 20, None).await, (150, 20, 40));
    // Counter returns: add only the increase since last reading.
    assert_eq!(scrape(200, 30, Some(70)).await, (200, 30, 70));
    // Engine restart: smaller values are wholly new.
    assert_eq!(scrape(20, 5, Some(10)).await, (220, 35, 80));
    // Cached jump is clamped to the bucket's prompt tokens.
    assert_eq!(scrape(25, 5, Some(500)).await, (225, 35, 225));

    // Always serialized. A payload without it still parses (as 0).
    let mut v = serde_json::to_value(UsageBucket {
        instance_id: "i".into(),
        start: 0,
        prompt_tokens: 0,
        generation_tokens: 0,
        cached_prompt_tokens: 0,
        busy_ms: 0,
        routes: vec![],
        by_key: BTreeMap::new(),
        voice: None,
    })
    .unwrap();
    assert_eq!(v["cached_prompt_tokens"], 0);
    v.as_object_mut().unwrap().remove("cached_prompt_tokens");
    let old: UsageBucket = serde_json::from_value(v).unwrap();
    assert_eq!(old.cached_prompt_tokens, 0);

    server.abort();
}

#[tokio::test]
async fn voice_survives_resets() {
    let body = Arc::new(Mutex::new(String::new()));
    let (port, server) = spawn_body_server(Arc::clone(&body)).await;
    let store = MetricsStore::new();
    store
        .register_scrape_target(
            "inst1".into(),
            format!("http://127.0.0.1:{port}"),
            "k".into(),
        )
        .await;
    let t_ms = (bucket_start_for(1_700_001_000) + 10) * 1000;
    let voice = |pending: &PendingSyncBuckets| pending.buckets[0].voice;

    *body.lock().unwrap() = voice_text([1, 1, 1, 1, 1, 1, 1, 1, 1, 2, 2, 2], 10, 1, 3);
    let p = store.prepare_sync_buckets(t_ms).await;
    let v = voice(&p).unwrap();
    assert_eq!(v.voice_to_voice_hist, [1, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0]);
    assert_eq!((v.asr_chunks, v.asr_misses, v.barge_ins), (10, 1, 3));
    store.ack_sync_buckets(&p).await;

    // Partial scrape (no voice series): nothing changes, nothing is lost.
    *body.lock().unwrap() = "tessera:prompt_tokens_total 0\n".into();
    assert!(
        store
            .prepare_sync_buckets(t_ms + 1_000)
            .await
            .buckets
            .is_empty()
    );

    // Series return larger: only the increase counts, once.
    *body.lock().unwrap() = voice_text([1, 2, 2, 2, 2, 2, 2, 2, 2, 4, 4, 4], 25, 1, 4);
    let p = store.prepare_sync_buckets(t_ms + 2_000).await;
    let v = voice(&p).unwrap();
    assert_eq!(v.voice_to_voice_hist, [1, 1, 0, 0, 0, 0, 0, 0, 0, 2, 0]);
    assert_eq!((v.asr_chunks, v.asr_misses, v.barge_ins), (25, 1, 4));
    store.ack_sync_buckets(&p).await;

    // Engine restart: smaller counters are new activity, not negative.
    *body.lock().unwrap() = voice_text([1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1], 4, 0, 1);
    let p = store.prepare_sync_buckets(t_ms + 3_000).await;
    let v = voice(&p).unwrap();
    assert_eq!(v.voice_to_voice_hist, [2, 1, 0, 0, 0, 0, 0, 0, 0, 2, 0]);
    assert_eq!((v.asr_chunks, v.asr_misses, v.barge_ins), (29, 1, 5));

    server.abort();
}

#[tokio::test]
async fn counts_completed_sessions() {
    let store = MetricsStore::new();
    let t_ms = (bucket_start_for(1_700_001_000) + 10) * 1000;
    for (route, status) in [
        ("/v1/realtime", 101),
        ("/v1/realtime", 101),
        ("/v1/realtime", 503),
        ("/v1/chat/completions", 200),
    ] {
        store
            .end_request("i", route, status, 10, None, None, t_ms)
            .await;
    }
    let p = store.prepare_sync_buckets(t_ms + 1_000).await;
    assert_eq!(p.buckets[0].voice.unwrap().sessions, 2);

    let other = MetricsStore::new();
    other
        .end_request("i", "/v1/chat/completions", 200, 10, None, None, t_ms)
        .await;
    let p = other.prepare_sync_buckets(t_ms + 1_000).await;
    assert!(p.buckets[0].voice.is_none());
    assert!(
        !serde_json::to_string(&p.buckets[0])
            .unwrap()
            .contains("voice")
    );
}

#[tokio::test]
async fn ttfb_only_2xx() {
    let store = MetricsStore::new();
    let bucket_s = bucket_start_for(1_700_001_000);
    let t_ms = (bucket_s + 10) * 1000;

    // 200 with Some(45) -> recorded in ttfb_hist and duration_hist.
    store
        .end_request(
            "inst1",
            "/v1/chat/completions",
            200,
            500,
            Some(45),
            None,
            t_ms,
        )
        .await;
    // 200 with None: in duration_hist only, not ttfb_hist.
    store
        .end_request(
            "inst1",
            "/v1/chat/completions",
            200,
            1_200,
            None,
            None,
            t_ms + 100,
        )
        .await;
    // 500 with Some(30): in duration_hist only, not ttfb_hist.
    store
        .end_request(
            "inst1",
            "/v1/chat/completions",
            500,
            30,
            Some(30),
            None,
            t_ms + 200,
        )
        .await;
    // 400 with Some(20) -> NOT recorded in ttfb_hist, recorded in duration_hist.
    store
        .end_request(
            "inst1",
            "/v1/chat/completions",
            400,
            20,
            Some(20),
            None,
            t_ms + 300,
        )
        .await;

    let pending = store.prepare_sync_buckets(t_ms + 1_000).await;
    assert_eq!(pending.buckets.len(), 1);
    let route = &pending.buckets[0].routes[0];
    assert_eq!(route.r2xx, 2);
    assert_eq!(route.r4xx, 1);
    assert_eq!(route.r5xx, 1);
    assert_eq!(route.duration_hist.iter().sum::<u64>(), 4);
    assert_eq!(route.ttfb_hist.iter().sum::<u64>(), 1);
    assert_eq!(route.ttfb_hist[hist_index(45)], 1);
}

#[tokio::test]
async fn busy_intervals_merge() {
    let store = MetricsStore::new();
    let bucket_s = bucket_start_for(1_700_001_000);
    let base_ms = (bucket_s + 10) * 1000;

    // Stream A starts +100ms, outliving non-streaming B [150, 350).
    store.begin_busy("inst1", base_ms + 100).await;
    store
        .record_busy_interval("inst1", base_ms + 150, base_ms + 350)
        .await;
    // Stream B starts decoding at +200ms.
    store.begin_busy("inst1", base_ms + 200).await;
    // Stream A ends at +500ms, Stream B ends at +700ms.
    store.end_busy("inst1", base_ms + 500).await;
    store.end_busy("inst1", base_ms + 700).await;
    // Disjoint non-streaming C [900, 1000).
    store
        .record_busy_interval("inst1", base_ms + 900, base_ms + 1_000)
        .await;

    let pending = store.prepare_sync_buckets(base_ms + 2_000).await;
    assert_eq!(pending.buckets.len(), 1);
    // Union [100,700) + [900,1000) = 700ms, no double count.
    assert_eq!(pending.buckets[0].busy_ms, 700);
}

#[tokio::test]
async fn prefers_current_bucket() {
    let prompt = Arc::new(AtomicU64::new(100));
    let generation = Arc::new(AtomicU64::new(200));
    let (port, server) = spawn_metrics_server(Arc::clone(&prompt), Arc::clone(&generation)).await;

    let store = MetricsStore::new();
    store
        .register_scrape_target(
            "inst1".to_string(),
            format!("http://127.0.0.1:{port}"),
            "secret".to_string(),
        )
        .await;

    let b0 = bucket_start_for(1_700_001_000);
    let b1 = b0 + BUCKET_SECS;

    // Activity in older unsealed b0 and current b1.
    store
        .end_request(
            "inst1",
            "/v1/chat/completions",
            200,
            100,
            None,
            None,
            (b0 + 10) * 1000,
        )
        .await;
    store
        .end_request(
            "inst1",
            "/v1/chat/completions",
            200,
            100,
            None,
            None,
            (b1 + 5) * 1000,
        )
        .await;

    let pending = store.prepare_sync_buckets((b1 + 10) * 1000).await;
    assert_eq!(pending.buckets.len(), 2);
    let bucket0 = pending.buckets.iter().find(|b| b.start == b0).unwrap();
    let bucket1 = pending.buckets.iter().find(|b| b.start == b1).unwrap();
    assert_eq!(bucket0.prompt_tokens, 0);
    assert_eq!(bucket0.generation_tokens, 0);
    assert_eq!(bucket1.prompt_tokens, 100);
    assert_eq!(bucket1.generation_tokens, 200);

    // Next rollover: idle b2, so delta goes to b1.
    prompt.store(150, Ordering::SeqCst);
    generation.store(280, Ordering::SeqCst);
    let b2 = b1 + BUCKET_SECS;
    store.ack_sync_buckets(&pending).await;
    let pending2 = store.prepare_sync_buckets((b2 + 1) * 1000).await;
    let sealed_b1 = pending2.buckets.iter().find(|b| b.start == b1).unwrap();
    assert_eq!(sealed_b1.prompt_tokens, 150);
    assert_eq!(sealed_b1.generation_tokens, 280);

    server.abort();
}

#[tokio::test]
async fn captures_final_tokens() {
    let prompt = Arc::new(AtomicU64::new(50));
    let generation = Arc::new(AtomicU64::new(120));
    let (port, server) = spawn_metrics_server(Arc::clone(&prompt), Arc::clone(&generation)).await;

    let store = MetricsStore::new();
    store
        .register_scrape_target(
            "inst1".to_string(),
            format!("http://127.0.0.1:{port}"),
            "secret".to_string(),
        )
        .await;

    let b0 = bucket_start_for(1_700_001_000);
    let t_ms = (b0 + 20) * 1000;
    store
        .record_busy_interval("inst1", t_ms, t_ms + 1_000)
        .await;
    store
        .end_request(
            "inst1",
            "/v1/chat/completions",
            200,
            1_000,
            None,
            None,
            t_ms + 1_000,
        )
        .await;

    // First periodic sync sees (50, 120).
    let p1 = store.prepare_sync_buckets(t_ms + 2_000).await;
    assert_eq!(p1.buckets[0].prompt_tokens, 50);
    assert_eq!(p1.buckets[0].generation_tokens, 120);
    store.ack_sync_buckets(&p1).await;

    // More tokens generated right before instance stops.
    prompt.store(90, Ordering::SeqCst);
    generation.store(300, Ordering::SeqCst);
    store.scrape_and_unregister("inst1", t_ms + 5_000).await;

    // Final tokens survive the server stopping. Target removed.
    server.abort();
    let p2 = store.prepare_sync_buckets(t_ms + 6_000).await;
    assert_eq!(p2.buckets.len(), 1);
    assert_eq!(p2.buckets[0].prompt_tokens, 90);
    assert_eq!(p2.buckets[0].generation_tokens, 300);
}
