use kindling_core::{metrics::*, proto::UsageBucket};
use kindling_testkit_proxy::metrics::*;
use std::sync::atomic::Ordering;

#[tokio::test]
async fn no_double_count() {
    let store = MetricsStore::new();
    let bucket0_s = bucket_start_for(1_700_001_000);
    active_snapshot(&store, bucket0_s).await;
    concurrent_request(&store, bucket0_s).await;
    sealed_snapshot(&store, bucket0_s).await;
}

#[tokio::test]
async fn cached_tokens_diff() {
    let (store, body, server) = body_store().await;
    let mut client = Scraper::new(store, body);

    for (prompt, generated, cached, totals) in [
        (100, 10, Some(40), (100, 10, 40)),
        (150, 20, None, (150, 20, 40)),
        (200, 30, Some(70), (200, 30, 70)),
        (20, 5, Some(10), (220, 35, 80)),
        (25, 5, Some(500), (225, 35, 225)),
    ] {
        assert_eq!(client.scrape(prompt, generated, cached).await, totals);
    }

    // Always serialized. A payload without it still parses (as 0).
    let mut v = serde_json::to_value(empty_bucket()).unwrap();
    assert_eq!(v["cached_prompt_tokens"], 0);
    v.as_object_mut().unwrap().remove("cached_prompt_tokens");
    let old: UsageBucket = serde_json::from_value(v).unwrap();
    assert_eq!(old.cached_prompt_tokens, 0);

    server.abort();
}

#[tokio::test]
async fn voice_survives_resets() {
    let (store, body, server) = body_store().await;
    let t_ms = (bucket_start_for(1_700_001_000) + 10) * 1000;

    let [first, missing, larger, restarted] = voice_samples();
    let scrape = |step: u64, text: String| {
        *body.lock().unwrap() = text;
        store.prepare_sync_buckets(t_ms + step * 1000)
    };
    let p = scrape(0, first).await;
    let v = p.buckets[0].voice.unwrap();
    assert_eq!(v.voice_to_voice_hist, [1, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0]);
    assert_eq!((v.asr_chunks, v.asr_misses, v.barge_ins), (10, 1, 3));
    store.ack_sync_buckets(&p).await;

    assert!(scrape(1, missing).await.buckets.is_empty());
    let p = scrape(2, larger).await;
    let v = p.buckets[0].voice.unwrap();
    assert_eq!(v.voice_to_voice_hist, [1, 1, 0, 0, 0, 0, 0, 0, 0, 2, 0]);
    assert_eq!((v.asr_chunks, v.asr_misses, v.barge_ins), (25, 1, 4));
    store.ack_sync_buckets(&p).await;

    let p = scrape(3, restarted).await;
    let v = p.buckets[0].voice.unwrap();
    assert_eq!(v.voice_to_voice_hist, [2, 1, 0, 0, 0, 0, 0, 0, 0, 2, 0]);
    assert_eq!((v.asr_chunks, v.asr_misses, v.barge_ins), (29, 1, 5));

    server.abort();
}

#[tokio::test]
async fn counts_completed_sessions() {
    let upgraded = (REALTIME, 101);
    let chat = (CHAT, 200);
    let mixed = completed(&[upgraded, upgraded, (REALTIME, 503), chat]).await;
    assert_eq!(mixed.voice.unwrap().sessions, 2);
    let other = completed(&[chat]).await;
    assert!(other.voice.is_none());
    assert!(!serde_json::to_string(&other).unwrap().contains("voice"));
}

#[tokio::test]
async fn ttfb_only_2xx() {
    let store = MetricsStore::new();
    let t_ms = (bucket_start_for(1_700_001_000) + 10) * 1000;

    // Only successful requests with TTFB contribute latency.
    for &(offset, status, duration, ttfb) in REQUESTS {
        chat_request(&store, status, duration, ttfb, t_ms + offset).await;
    }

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
    let base_ms = (bucket_start_for(1_700_001_000) + 10) * 1000;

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
    let (store, prompt, generation, server) = token_store(100, 200).await;

    let b0 = bucket_start_for(1_700_001_000);
    let b1 = b0 + BUCKET_SECS;

    // Activity in older unsealed b0 and current b1.
    for time in [b0 + 10, b1 + 5] {
        chat_request(&store, 200, 100, None, time * 1000).await;
    }

    let pending = store.prepare_sync_buckets((b1 + 10) * 1000).await;
    assert_eq!(pending.buckets.len(), 2);
    for (start, prompt, generation) in [(b0, 0, 0), (b1, 100, 200)] {
        let bucket = pending.buckets.iter().find(|b| b.start == start).unwrap();
        assert_tokens(bucket, prompt, generation);
    }

    // Next rollover: idle b2, so delta goes to b1.
    prompt.store(150, Ordering::SeqCst);
    generation.store(280, Ordering::SeqCst);
    let b2 = b1 + BUCKET_SECS;
    store.ack_sync_buckets(&pending).await;
    let pending2 = store.prepare_sync_buckets((b2 + 1) * 1000).await;
    let sealed_b1 = pending2.buckets.iter().find(|b| b.start == b1).unwrap();
    assert_tokens(sealed_b1, 150, 280);

    server.abort();
}

#[tokio::test]
async fn captures_final_tokens() {
    let (store, prompt, generation, server) = token_store(50, 120).await;

    let b0 = bucket_start_for(1_700_001_000);
    let t_ms = (b0 + 20) * 1000;
    store
        .record_busy_interval("inst1", t_ms, t_ms + 1_000)
        .await;
    chat_request(&store, 200, 1_000, None, t_ms + 1_000).await;

    // First periodic sync sees (50, 120).
    let p1 = store.prepare_sync_buckets(t_ms + 2_000).await;
    assert_tokens(&p1.buckets[0], 50, 120);
    store.ack_sync_buckets(&p1).await;

    // More tokens generated right before instance stops.
    prompt.store(90, Ordering::SeqCst);
    generation.store(300, Ordering::SeqCst);
    store.scrape_and_unregister("inst1", t_ms + 5_000).await;

    // Final tokens survive the server stopping. Target removed.
    server.abort();
    let p2 = store.prepare_sync_buckets(t_ms + 6_000).await;
    assert_eq!(p2.buckets.len(), 1);
    assert_tokens(&p2.buckets[0], 90, 300);
}

pub async fn active_snapshot(store: &MetricsStore, bucket0_s: u64) {
    let t1_ms = (bucket0_s + 10) * 1000;

    keyed_chat(store, t1_ms, 120, 40).await;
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

pub async fn concurrent_request(store: &MetricsStore, bucket0_s: u64) {
    // A third request arrives while sync is in flight.
    let t2_ms = (bucket0_s + 40) * 1000;
    keyed_chat(store, t2_ms, 200, 50).await;
    let p2 = store.prepare_sync_buckets(t2_ms + 1_000).await;
    assert_eq!(p2.buckets.len(), 1);
    assert_eq!(p2.buckets[0].routes[0].r2xx, 2);
    assert_eq!(p2.buckets[0].busy_ms, 320);

    // Request #3 (400) precedes the ack. No busy_ms/ttfb_hist.
    let t3_ms = (bucket0_s + 50) * 1000;
    store
        .end_request("inst00000001", CHAT, 400, 30, None, None, t3_ms + 30)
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

pub async fn sealed_snapshot(store: &MetricsStore, bucket0_s: u64) {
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

pub fn assert_tokens(bucket: &UsageBucket, prompt: u64, generation: u64) {
    assert_eq!(bucket.prompt_tokens, prompt, "bucket {}", bucket.start);
    assert_eq!(
        bucket.generation_tokens, generation,
        "bucket {}",
        bucket.start
    );
}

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

use kindling_testkit::portal::fill_buckets;
#[tokio::test]
async fn metrics_buckets_capped() {
    check_metrics();
    let store = MetricsStore::new();
    let base_s: u64 = 1_700_000_100; // multiple of 300
    fill_buckets(&store, base_s).await;
    let pending = store.pending_buckets().await;
    assert_eq!(pending.len(), MAX_UNSENT_BUCKETS_PER_INSTANCE);
    assert_eq!(pending[0].start, base_s + 10 * 300);
    assert_eq!(pending[0].busy_ms, 120);
    assert_eq!(pending[0].by_key.get("key_1a2b3c4d"), Some(&1));
    let ack_keys: Vec<(String, u64)> = pending
        .iter()
        .map(|b| (b.instance_id.clone(), b.start))
        .collect();
    store.ack_buckets(&ack_keys).await;
    assert!(store.pending_buckets().await.is_empty());
}

fn check_metrics() {
    assert_eq!(hist_index(0), 0);
    assert_eq!(hist_index(25), 0);
    assert_eq!(hist_index(26), 1);
    assert_eq!(hist_index(300_000), 11);
    assert_eq!(hist_index(300_001), 12);
    assert_eq!(bucket_start_for(1_796_810_555), 1_796_810_400);

    let prom = "# HELP tessera:prompt_tokens_total Prompt tokens\n\
                tessera:prompt_tokens_total 42\n\
                tessera:generation_tokens_total{model=\"x\"} 108\n";
    assert_eq!(parse_prometheus_tokens(prom), (42, 108, None));
}
