use kindling_core::{metrics::*, proto::UsageBucket};
use std::sync::atomic::{AtomicU64, Ordering};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// `cum`: cumulative cells for le 0.2 ... 3, 5, +Inf.
pub fn voice_text(cum: [u64; 12], chunks: u64, misses: u64, barge: u64) -> String {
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

async fn serve_metrics(
    headers: &'static str,
    render: impl Fn() -> String + Send + 'static,
) -> (u16, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let body = render();
            tokio::spawn(async move {
                let mut buf = [0u8; 1024];
                let _ = stream.read(&mut buf).await;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.shutdown().await;
            });
        }
    });
    (port, server)
}

async fn scrape_store(port: u16, key: &str) -> Arc<MetricsStore> {
    let store = MetricsStore::new();
    let url = format!("http://127.0.0.1:{port}");
    store
        .register_scrape_target("inst1".into(), url, key.into())
        .await;
    store
}

pub async fn body_store() -> (
    Arc<MetricsStore>,
    Arc<Mutex<String>>,
    tokio::task::JoinHandle<()>,
) {
    let body = Arc::new(Mutex::new(String::new()));
    let current = Arc::clone(&body);
    let (port, server) = serve_metrics("", move || current.lock().unwrap().clone()).await;
    (scrape_store(port, "k").await, body, server)
}

pub async fn chat_request(
    store: &MetricsStore,
    status: u16,
    duration: u64,
    ttfb: Option<u64>,
    now: u64,
) {
    store
        .end_request(
            "inst1",
            "/v1/chat/completions",
            status,
            duration,
            ttfb,
            None,
            now,
        )
        .await;
}

pub fn assert_tokens(bucket: &UsageBucket, prompt: u64, generation: u64) {
    assert_eq!(bucket.prompt_tokens, prompt, "bucket {}", bucket.start);
    assert_eq!(
        bucket.generation_tokens, generation,
        "bucket {}",
        bucket.start
    );
}

pub fn empty_bucket() -> UsageBucket {
    UsageBucket {
        instance_id: "i".into(),
        start: 0,
        prompt_tokens: 0,
        generation_tokens: 0,
        cached_prompt_tokens: 0,
        busy_ms: 0,
        routes: vec![],
        by_key: BTreeMap::new(),
        voice: None,
    }
}

pub async fn token_store(
    p: u64,
    g: u64,
) -> (
    Arc<MetricsStore>,
    Arc<AtomicU64>,
    Arc<AtomicU64>,
    tokio::task::JoinHandle<()>,
) {
    let prompt = Arc::new(AtomicU64::new(p));
    let generation = Arc::new(AtomicU64::new(g));
    let counters = (Arc::clone(&prompt), Arc::clone(&generation));
    let (port, server) = serve_metrics("Content-Type: text/plain\r\n", move || {
        let p = counters.0.load(Ordering::SeqCst);
        let g = counters.1.load(Ordering::SeqCst);
        format!("tessera:prompt_tokens_total {p}\ntessera:generation_tokens_total {g}\n")
    })
    .await;

    let store = scrape_store(port, "secret").await;

    (store, prompt, generation, server)
}

pub struct Scraper {
    store: Arc<MetricsStore>,
    body: Arc<Mutex<String>>,
    step: u64,
}

impl Scraper {
    pub fn new(store: Arc<MetricsStore>, body: Arc<Mutex<String>>) -> Self {
        Self {
            store,
            body,
            step: 0,
        }
    }

    pub async fn scrape(&mut self, p: u64, g: u64, c: Option<u64>) -> (u64, u64, u64) {
        let t_ms = (bucket_start_for(1_700_001_000) + 10) * 1000;
        let mut text =
            format!("tessera:prompt_tokens_total {p}\ntessera:generation_tokens_total {g}\n");
        if let Some(c) = c {
            text += &format!("tessera:prompt_tokens_cached_total {c}\n");
        }
        *self.body.lock().unwrap() = text;

        self.step += 1;
        let store = &self.store;
        let p = store.prepare_sync_buckets(t_ms + self.step * 1_000).await;
        store.ack_sync_buckets(&p).await;
        let b = &p.buckets[0];
        (b.prompt_tokens, b.generation_tokens, b.cached_prompt_tokens)
    }
}

pub async fn completed(requests: &[(&str, u16)]) -> UsageBucket {
    let store = MetricsStore::new();
    let t_ms = (bucket_start_for(1_700_001_000) + 10) * 1000;
    for &(route, status) in requests {
        store
            .end_request("i", route, status, 10, None, None, t_ms)
            .await;
    }

    store
        .prepare_sync_buckets(t_ms + 1_000)
        .await
        .buckets
        .remove(0)
}

pub const REALTIME: &str = "/v1/realtime";
pub const CHAT: &str = "/v1/chat/completions";
pub const REQUESTS: &[(u64, u16, u64, Option<u64>)] = &[
    (0, 200, 500, Some(45)),
    (100, 200, 1_200, None),
    (200, 500, 30, Some(30)),
    (300, 400, 20, Some(20)),
];
pub fn voice_samples() -> [String; 4] {
    [
        voice_text([1, 1, 1, 1, 1, 1, 1, 1, 1, 2, 2, 2], 10, 1, 3),
        "tessera:prompt_tokens_total 0\n".into(),
        voice_text([1, 2, 2, 2, 2, 2, 2, 2, 2, 4, 4, 4], 25, 1, 4),
        voice_text([1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1], 4, 0, 1),
    ]
}

pub fn invalid_histograms(cum: [u64; 12]) -> [String; 2] {
    let full = voice_text(cum, 1, 0, 0);
    let missing: String = full
        .lines()
        .filter(|l| !l.contains("le=\"0.8\""))
        .collect::<Vec<_>>()
        .join("\n");
    let shrinking = voice_text([1, 3, 2, 6, 6, 7, 7, 8, 8, 10, 12, 15], 1, 0, 0);
    [missing, shrinking]
}
