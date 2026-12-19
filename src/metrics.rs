use crate::proto::{RouteBucket, UsageBucket, VoiceBucket};
use crate::surface::WorkloadRoutes;
use reqwest::Client;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::watch;

pub const BUCKET_SECS: u64 = 300;
pub const MAX_UNSENT_BUCKETS_PER_INSTANCE: usize = 288;

/// Whether `route` generates text in the pinned Tessera route table, so its decode time and TTFT
/// are tracked. The proxy asks [`crate::proxy::ProxyContext::workload_routes`] instead.
pub fn is_generation_route(route: &str) -> bool {
    WorkloadRoutes::pinned().is_generation(route)
}

/// 12 finite upper bounds in ms; index 12 is +inf.
pub const HIST_BOUNDS_MS: [u64; 12] = [
    25, 50, 100, 250, 500, 1_000, 2_500, 5_000, 10_000, 30_000, 60_000, 300_000,
];

pub fn hist_index(ms: u64) -> usize {
    for (idx, &bound) in HIST_BOUNDS_MS.iter().enumerate() {
        if ms <= bound {
            return idx;
        }
    }
    12
}

/// Largest integer a JSON consumer reads exactly.
const MAX_SAFE: u64 = (1 << 53) - 1;

/// Finite upper bounds in ms of the voice-to-voice histogram; the 11th cell is +Inf.
const VOICE_BOUNDS_MS: [u64; 10] = [200, 300, 400, 500, 600, 800, 1_000, 1_500, 2_000, 3_000];

const REALTIME_ROUTE: &str = "/v1/realtime";

fn add_safe(a: u64, b: u64) -> u64 {
    a.saturating_add(b).min(MAX_SAFE)
}

fn merge_voice(dst: &mut VoiceBucket, src: &VoiceBucket) {
    for (d, s) in dst
        .voice_to_voice_hist
        .iter_mut()
        .zip(src.voice_to_voice_hist)
    {
        *d = add_safe(*d, s);
    }
    dst.asr_chunks = add_safe(dst.asr_chunks, src.asr_chunks);
    dst.asr_misses = add_safe(dst.asr_misses, src.asr_misses);
    dst.barge_ins = add_safe(dst.barge_ins, src.barge_ins);
    dst.sessions = add_safe(dst.sessions, src.sessions);
}

/// Voice series of one scrape. `None` means absent or malformed, which leaves the previous
/// reading in place instead of looking like a counter reset.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct VoiceReading {
    hist: Option<[u64; 11]>,
    asr_chunks: Option<u64>,
    asr_misses: Option<u64>,
    barge_ins: Option<u64>,
}

/// Increase since `last`. A smaller value means the engine restarted, so the whole value is new.
fn counter_delta(last: &mut Option<u64>, cur: Option<u64>) -> u64 {
    let Some(cur) = cur else { return 0 };
    match last.replace(cur) {
        Some(prev) if cur >= prev => cur - prev,
        _ => cur,
    }
}

/// Like `counter_delta`; any cell that shrank marks a restart for the whole histogram.
fn hist_delta(last: &mut Option<[u64; 11]>, cur: Option<[u64; 11]>) -> [u64; 11] {
    let Some(cur) = cur else { return [0; 11] };
    match last.replace(cur) {
        Some(prev) if cur.iter().zip(&prev).all(|(c, p)| c >= p) => {
            std::array::from_fn(|i| cur[i] - prev[i])
        }
        _ => cur,
    }
}

pub fn bucket_start_for(epoch_secs: u64) -> u64 {
    (epoch_secs / BUCKET_SECS) * BUCKET_SECS
}

pub fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[derive(Debug, Clone)]
struct ScrapeTarget {
    base_url: String,
    api_key: String,
    last_prompt_tokens: Option<u64>,
    last_generation_tokens: Option<u64>,
    last_cached_prompt_tokens: Option<u64>,
    last_voice: VoiceReading,
}

/// One parsed `/metrics` scrape.
#[derive(Debug, Default, Clone, Copy)]
struct Scrape {
    prompt: u64,
    generation: u64,
    /// `None` when the engine predates `tessera:prompt_tokens_cached_total`.
    cached: Option<u64>,
    voice: VoiceReading,
}

#[derive(Debug, Default)]
struct RouteAgg {
    r2xx: u64,
    r4xx: u64,
    r5xx: u64,
    duration_hist: [u64; 13],
    ttfb_hist: [u64; 13],
}

#[derive(Debug)]
struct ActiveBucket {
    start: u64,
    prompt_tokens: u64,
    generation_tokens: u64,
    cached_prompt_tokens: u64,
    busy_ms: u64,
    busy_intervals: Vec<(u64, u64)>,
    routes: BTreeMap<String, RouteAgg>,
    by_key: BTreeMap<String, u64>,
    voice: VoiceBucket,
    requests: u64,
    revision: u64,
    last_acked_revision: u64,
}

impl ActiveBucket {
    fn new(start: u64) -> Self {
        Self {
            start,
            prompt_tokens: 0,
            generation_tokens: 0,
            cached_prompt_tokens: 0,
            busy_ms: 0,
            busy_intervals: Vec::new(),
            routes: BTreeMap::new(),
            by_key: BTreeMap::new(),
            voice: VoiceBucket::default(),
            requests: 0,
            revision: 0,
            last_acked_revision: 0,
        }
    }

    fn has_activity(&self) -> bool {
        self.requests > 0
            || self.prompt_tokens > 0
            || self.generation_tokens > 0
            || self.cached_prompt_tokens > 0
            || self.busy_ms > 0
            || self.voice != VoiceBucket::default()
    }

    fn add_busy_interval(&mut self, from_ms: u64, to_ms: u64) {
        if to_ms <= from_ms {
            return;
        }
        let old_busy = self.busy_ms;
        self.busy_intervals.push((from_ms, to_ms));
        self.busy_intervals.sort_unstable_by_key(|&(s, _)| s);

        let mut merged: Vec<(u64, u64)> = Vec::with_capacity(self.busy_intervals.len());
        for (s, e) in self.busy_intervals.drain(..) {
            if let Some(last) = merged.last_mut()
                && s <= last.1
            {
                last.1 = last.1.max(e);
            } else {
                merged.push((s, e));
            }
        }
        self.busy_intervals = merged;

        let new_busy = self
            .busy_intervals
            .iter()
            .fold(0u64, |acc, &(s, e)| acc.saturating_add(e.saturating_sub(s)));
        self.busy_ms = new_busy;
        if new_busy > old_busy {
            self.revision = self.revision.saturating_add(1);
        }
    }

    fn to_usage_bucket(&self, instance_id: String) -> UsageBucket {
        let routes = self
            .routes
            .iter()
            .map(|(route, agg)| RouteBucket {
                route: route.clone(),
                r2xx: agg.r2xx,
                r4xx: agg.r4xx,
                r5xx: agg.r5xx,
                duration_hist: agg.duration_hist,
                ttfb_hist: agg.ttfb_hist,
            })
            .collect();

        UsageBucket {
            instance_id,
            start: self.start,
            prompt_tokens: self.prompt_tokens,
            generation_tokens: self.generation_tokens,
            cached_prompt_tokens: self.cached_prompt_tokens,
            busy_ms: self.busy_ms,
            routes,
            by_key: self.by_key.clone(),
            voice: (self.voice != VoiceBucket::default()).then_some(self.voice),
        }
    }

    fn into_usage_bucket(self, instance_id: String) -> UsageBucket {
        let routes = self
            .routes
            .into_iter()
            .map(|(route, agg)| RouteBucket {
                route,
                r2xx: agg.r2xx,
                r4xx: agg.r4xx,
                r5xx: agg.r5xx,
                duration_hist: agg.duration_hist,
                ttfb_hist: agg.ttfb_hist,
            })
            .collect();

        UsageBucket {
            instance_id,
            start: self.start,
            prompt_tokens: self.prompt_tokens,
            generation_tokens: self.generation_tokens,
            cached_prompt_tokens: self.cached_prompt_tokens,
            busy_ms: self.busy_ms,
            routes,
            by_key: self.by_key,
            voice: (self.voice != VoiceBucket::default()).then_some(self.voice),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct PendingSyncBuckets {
    pub buckets: Vec<UsageBucket>,
    pub sealed_acks: Vec<(String, u64)>,
    pub active_acks: Vec<(String, u64, u64)>,
}

#[derive(Debug, Default)]
struct InstanceMetrics {
    busy_in_flight: usize,
    busy_since_ms: Option<u64>,
    sealed_before_start: u64,
    active: BTreeMap<u64, ActiveBucket>,
    unsent: VecDeque<UsageBucket>,
}

impl InstanceMetrics {
    fn add_busy_interval(&mut self, mut from_ms: u64, to_ms: u64) {
        if to_ms <= from_ms {
            return;
        }
        let min_ms = self.sealed_before_start.saturating_mul(1000);
        if from_ms < min_ms {
            from_ms = min_ms;
            if to_ms <= from_ms {
                return;
            }
        }
        let bucket_ms = BUCKET_SECS * 1000;
        while from_ms < to_ms {
            let b_start_ms = (from_ms / bucket_ms) * bucket_ms;
            let b_end_ms = b_start_ms + bucket_ms;
            let seg_end = to_ms.min(b_end_ms);
            let b_start_s = b_start_ms / 1000;
            let bucket = self
                .active
                .entry(b_start_s)
                .or_insert_with(|| ActiveBucket::new(b_start_s));
            bucket.add_busy_interval(from_ms, seg_end);
            from_ms = seg_end;
        }
    }

    fn flush_busy_to(&mut self, now_ms: u64) {
        if self.busy_in_flight > 0
            && let Some(since) = self.busy_since_ms
            && now_ms > since
        {
            self.add_busy_interval(since, now_ms);
            self.busy_since_ms = Some(now_ms);
        }
    }

    fn seal_before(&mut self, instance_id: &str, current_bucket_start: u64) {
        self.sealed_before_start = self.sealed_before_start.max(current_bucket_start);
        let older_starts: Vec<u64> = self
            .active
            .keys()
            .copied()
            .filter(|&s| s < current_bucket_start)
            .collect();

        for start in older_starts {
            if let Some(bucket) = self.active.remove(&start)
                && bucket.has_activity()
            {
                if self.unsent.len() >= MAX_UNSENT_BUCKETS_PER_INSTANCE {
                    self.unsent.pop_front();
                }
                self.unsent
                    .push_back(bucket.into_usage_bucket(instance_id.to_string()));
            }
        }
    }
}

#[derive(Default)]
struct MetricsInner {
    instances: HashMap<String, InstanceMetrics>,
    targets: HashMap<String, ScrapeTarget>,
}

fn apply_scraped(inner: &mut MetricsInner, id: &str, scrape: &Scrape, current_start: u64) {
    let (prompt, generation) = (scrape.prompt, scrape.generation);
    let (dp, dg, dc, dv) = if let Some(target) = inner.targets.get_mut(id) {
        let dp = match target.last_prompt_tokens {
            Some(prev) if prompt >= prev => prompt - prev,
            Some(_) => prompt,
            None => prompt,
        };
        let dg = match target.last_generation_tokens {
            Some(prev) if generation >= prev => generation - prev,
            Some(_) => generation,
            None => generation,
        };
        target.last_prompt_tokens = Some(prompt);
        target.last_generation_tokens = Some(generation);
        let dc = counter_delta(&mut target.last_cached_prompt_tokens, scrape.cached);
        let dv = VoiceBucket {
            voice_to_voice_hist: hist_delta(&mut target.last_voice.hist, scrape.voice.hist),
            asr_chunks: counter_delta(&mut target.last_voice.asr_chunks, scrape.voice.asr_chunks),
            asr_misses: counter_delta(&mut target.last_voice.asr_misses, scrape.voice.asr_misses),
            barge_ins: counter_delta(&mut target.last_voice.barge_ins, scrape.voice.barge_ins),
            sessions: 0,
        };
        (dp, dg, dc, dv)
    } else {
        (0, 0, 0, VoiceBucket::default())
    };

    if dp > 0 || dg > 0 || dc > 0 || dv != VoiceBucket::default() {
        let inst = inner.instances.entry(id.to_string()).or_default();
        // Attribute scraped token deltas to `current_start` when it already has activity
        // (or when no older unsealed bucket has activity); only attribute to the latest
        // older unsealed bucket when `current_start` has no activity yet.
        let current_has_activity = inst
            .active
            .get(&current_start)
            .is_some_and(ActiveBucket::has_activity);
        let target_start = if current_has_activity {
            current_start
        } else {
            inst.active
                .iter()
                .rfind(|&(&s, b)| s < current_start && b.has_activity())
                .map(|(&s, _)| s)
                .unwrap_or(current_start)
        };
        let bucket = inst
            .active
            .entry(target_start)
            .or_insert_with(|| ActiveBucket::new(target_start));
        bucket.prompt_tokens = bucket.prompt_tokens.saturating_add(dp);
        bucket.generation_tokens = bucket.generation_tokens.saturating_add(dg);
        // Cached is a subset of prompt; clamp so a skewed scrape never reports more.
        bucket.cached_prompt_tokens = bucket
            .cached_prompt_tokens
            .saturating_add(dc)
            .min(bucket.prompt_tokens);
        merge_voice(&mut bucket.voice, &dv);
        bucket.revision = bucket.revision.saturating_add(1);
    }
}

pub struct MetricsStore {
    inner: Mutex<MetricsInner>,
    http: Client,
}

impl MetricsStore {
    pub fn new() -> Arc<Self> {
        let http = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(3))
            .build()
            .unwrap_or_else(|_| Client::new());
        Arc::new(Self {
            inner: Mutex::new(MetricsInner::default()),
            http,
        })
    }

    fn lock_inner(&self) -> std::sync::MutexGuard<'_, MetricsInner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    async fn scrape_target(&self, base_url: &str, api_key: &str) -> Option<Scrape> {
        let url = format!("{base_url}/metrics");
        let resp = self.http.get(&url).bearer_auth(api_key).send().await.ok()?;
        if !resp.status().is_success() {
            return None;
        }
        let text = resp.text().await.ok()?;
        let (prompt, generation, cached) = parse_prometheus_tokens(&text);
        Some(Scrape {
            prompt,
            generation,
            cached,
            voice: parse_prometheus_voice(&text),
        })
    }

    pub async fn register_scrape_target(
        &self,
        instance_id: String,
        base_url: String,
        api_key: String,
    ) {
        let mut inner = self.lock_inner();
        inner.targets.insert(
            instance_id,
            ScrapeTarget {
                base_url,
                api_key,
                last_prompt_tokens: None,
                last_generation_tokens: None,
                last_cached_prompt_tokens: None,
                last_voice: VoiceReading::default(),
            },
        );
    }

    pub async fn unregister_scrape_target(&self, instance_id: &str) {
        let mut inner = self.lock_inner();
        inner.targets.remove(instance_id);
    }

    /// Scrapes final token counters from the target before removing it so tokens generated
    /// since the last periodic sync are captured before the instance exits or reloads.
    pub async fn scrape_and_unregister(&self, instance_id: &str, now_ms: u64) {
        let target = {
            let inner = self.lock_inner();
            inner
                .targets
                .get(instance_id)
                .map(|t| (t.base_url.clone(), t.api_key.clone()))
        };
        let scraped = if let Some((base_url, api_key)) = target {
            self.scrape_target(&base_url, &api_key).await
        } else {
            None
        };

        let current_start = bucket_start_for(now_ms / 1000);
        let mut inner = self.lock_inner();
        if let Some(inst) = inner.instances.get_mut(instance_id) {
            inst.flush_busy_to(now_ms);
        }
        if let Some(scrape) = scraped {
            apply_scraped(&mut inner, instance_id, &scrape, current_start);
        }
        inner.targets.remove(instance_id);
    }

    pub fn begin_busy_sync(&self, instance_id: &str, now_ms: u64) {
        let mut inner = self.lock_inner();
        let inst = inner.instances.entry(instance_id.to_string()).or_default();
        if inst.busy_in_flight == 0 {
            inst.busy_since_ms = Some(now_ms);
        } else {
            inst.flush_busy_to(now_ms);
        }
        inst.busy_in_flight += 1;
    }

    pub async fn begin_busy(&self, instance_id: &str, now_ms: u64) {
        self.begin_busy_sync(instance_id, now_ms);
    }

    pub fn end_busy_sync(&self, instance_id: &str, now_ms: u64) {
        let mut inner = self.lock_inner();
        let inst = inner.instances.entry(instance_id.to_string()).or_default();
        inst.flush_busy_to(now_ms);
        inst.busy_in_flight = inst.busy_in_flight.saturating_sub(1);
        if inst.busy_in_flight == 0 {
            inst.busy_since_ms = None;
        }
    }

    pub async fn end_busy(&self, instance_id: &str, now_ms: u64) {
        self.end_busy_sync(instance_id, now_ms);
    }

    pub fn record_busy_interval_sync(&self, instance_id: &str, from_ms: u64, to_ms: u64) {
        let mut inner = self.lock_inner();
        let inst = inner.instances.entry(instance_id.to_string()).or_default();
        inst.add_busy_interval(from_ms, to_ms);
    }

    pub async fn record_busy_interval(&self, instance_id: &str, from_ms: u64, to_ms: u64) {
        self.record_busy_interval_sync(instance_id, from_ms, to_ms);
    }

    #[allow(clippy::too_many_arguments)]
    pub fn end_request_sync(
        &self,
        instance_id: &str,
        route: &str,
        status: u16,
        duration_ms: u64,
        ttfb_ms: Option<u64>,
        key_id: Option<&str>,
        now_ms: u64,
    ) {
        let mut inner = self.lock_inner();
        let inst = inner.instances.entry(instance_id.to_string()).or_default();

        let b_start = bucket_start_for(now_ms / 1000);
        let bucket = inst
            .active
            .entry(b_start)
            .or_insert_with(|| ActiveBucket::new(b_start));
        bucket.requests += 1;

        let route_agg = bucket.routes.entry(route.to_string()).or_default();
        match status {
            101 | 200..=299 => route_agg.r2xx += 1,
            400..=499 => route_agg.r4xx += 1,
            500..=599 => route_agg.r5xx += 1,
            _ => {}
        }
        route_agg.duration_hist[hist_index(duration_ms)] += 1;
        if (200..=299).contains(&status)
            && let Some(ms) = ttfb_ms
        {
            route_agg.ttfb_hist[hist_index(ms)] += 1;
        }

        if status == 101 && route == REALTIME_ROUTE {
            bucket.voice.sessions = add_safe(bucket.voice.sessions, 1);
        }

        if let Some(kid) = key_id {
            *bucket.by_key.entry(kid.to_string()).or_insert(0) += 1;
        }
        bucket.revision = bucket.revision.saturating_add(1);
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn end_request(
        &self,
        instance_id: &str,
        route: &str,
        status: u16,
        duration_ms: u64,
        ttfb_ms: Option<u64>,
        key_id: Option<&str>,
        now_ms: u64,
    ) {
        self.end_request_sync(
            instance_id,
            route,
            status,
            duration_ms,
            ttfb_ms,
            key_id,
            now_ms,
        );
    }

    pub async fn flush_and_scrape(&self, now_ms: u64) {
        let current_start = bucket_start_for(now_ms / 1000);
        let targets: Vec<(String, String, String)> = {
            let inner = self.lock_inner();
            inner
                .targets
                .iter()
                .map(|(id, t)| (id.clone(), t.base_url.clone(), t.api_key.clone()))
                .collect()
        };

        let mut scraped: Vec<(String, Scrape)> = Vec::new();
        for (id, base_url, api_key) in targets {
            if let Some(scrape) = self.scrape_target(&base_url, &api_key).await {
                scraped.push((id, scrape));
            }
        }

        let mut inner = self.lock_inner();
        for inst in inner.instances.values_mut() {
            inst.flush_busy_to(now_ms);
        }
        for (id, scrape) in scraped {
            apply_scraped(&mut inner, &id, &scrape, current_start);
        }
        for (id, inst) in inner.instances.iter_mut() {
            inst.seal_before(id, current_start);
        }
    }

    /// Scrapes live `/metrics` deltas, seals any completed buckets (`start < current_start`),
    /// and returns both sealed `unsent` buckets and changed in-progress snapshots of active
    /// buckets (keeping active buckets in place until their 300 s window ends).
    pub async fn prepare_sync_buckets(&self, now_ms: u64) -> PendingSyncBuckets {
        self.flush_and_scrape(now_ms).await;

        let inner = self.lock_inner();
        let mut out = PendingSyncBuckets::default();
        for (id, inst) in &inner.instances {
            for b in &inst.unsent {
                out.sealed_acks.push((id.clone(), b.start));
                out.buckets.push(b.clone());
            }
            for b in inst.active.values() {
                if b.has_activity() && b.revision > b.last_acked_revision {
                    out.active_acks.push((id.clone(), b.start, b.revision));
                    out.buckets.push(b.to_usage_bucket(id.clone()));
                }
            }
        }
        out
    }

    /// Marks sealed buckets delivered and advances `last_acked_revision` on active buckets
    /// without clearing any concurrent updates that arrived while sync was in flight.
    pub async fn ack_sync_buckets(&self, pending: &PendingSyncBuckets) {
        let mut inner = self.lock_inner();
        for (id, start) in &pending.sealed_acks {
            if let Some(inst) = inner.instances.get_mut(id) {
                inst.unsent.retain(|b| b.start != *start);
            }
        }
        for (id, start, rev) in &pending.active_acks {
            if let Some(inst) = inner.instances.get_mut(id)
                && let Some(bucket) = inst.active.get_mut(start)
            {
                bucket.last_acked_revision = bucket.last_acked_revision.max(*rev);
            }
        }
    }

    pub async fn pending_buckets(&self) -> Vec<UsageBucket> {
        let inner = self.lock_inner();
        let mut out = Vec::new();
        for inst in inner.instances.values() {
            for b in &inst.unsent {
                out.push(b.clone());
            }
        }
        out
    }

    pub async fn ack_buckets(&self, acked: &[(String, u64)]) {
        let mut inner = self.lock_inner();
        for (id, start) in acked {
            if let Some(inst) = inner.instances.get_mut(id) {
                inst.unsent.retain(|b| b.start != *start);
            }
        }
    }
}

/// Prompt, generation and cached prompt token counters; cached is `None` when absent.
pub fn parse_prometheus_tokens(text: &str) -> (u64, u64, Option<u64>) {
    let mut prompt: u64 = 0;
    let mut generation: u64 = 0;
    let mut cached: Option<u64> = None;

    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if let Some(val) = parse_metric_value(trimmed, "tessera:prompt_tokens_total") {
            prompt = prompt.saturating_add(val);
        } else if let Some(val) = parse_metric_value(trimmed, "tessera:generation_tokens_total") {
            generation = generation.saturating_add(val);
        } else if let Some(val) = parse_metric_value(trimmed, "tessera:prompt_tokens_cached_total")
        {
            cached = Some(cached.unwrap_or(0).saturating_add(val));
        }
    }

    (prompt, generation, cached)
}

/// Index (0..=10) of the `le` bound of a voice-to-voice bucket line; other bounds give `None`.
fn voice_bucket_index(line: &str, name: &str) -> Option<usize> {
    let labels = line
        .strip_prefix(name)?
        .strip_prefix('{')?
        .split('}')
        .next()?;
    let le = labels
        .split(',')
        .find_map(|kv| kv.trim().strip_prefix("le=\""))?
        .strip_suffix('"')?;
    if le == "+Inf" {
        return Some(VOICE_BOUNDS_MS.len());
    }
    let ms = (le.parse::<f64>().ok()? * 1000.0).round() as u64;
    VOICE_BOUNDS_MS.iter().position(|&b| b == ms)
}

/// Voice counters and the voice-to-voice histogram. The engine's 3 s to 5 s cell and its overflow
/// cell merge into the last `+Inf` cell. A histogram with a missing or shrinking cumulative cell is
/// dropped whole.
fn parse_prometheus_voice(text: &str) -> VoiceReading {
    const HIST: &str = "tessera:realtime_voice_to_voice_seconds_bucket";
    let mut out = VoiceReading::default();
    let mut cum: [Option<u64>; 11] = [None; 11];

    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        for (slot, name) in [
            (&mut out.asr_chunks, "tessera:asr_stream_chunks_total"),
            (
                &mut out.asr_misses,
                "tessera:asr_stream_chunk_deadline_misses_total",
            ),
            (&mut out.barge_ins, "tessera:realtime_barge_in_total"),
        ] {
            if let Some(v) = parse_metric_value(line, name) {
                *slot = Some(slot.unwrap_or(0).saturating_add(v));
            }
        }
        if let Some(i) = voice_bucket_index(line, HIST)
            && let Some(v) = parse_metric_value(line, HIST)
        {
            cum[i] = Some(v);
        }
    }

    if let Some(cum) = cum.into_iter().collect::<Option<Vec<u64>>>()
        && cum.windows(2).all(|w| w[0] <= w[1])
    {
        out.hist = Some(std::array::from_fn(|i| {
            cum[i] - i.checked_sub(1).map_or(0, |p| cum[p])
        }));
    }
    out
}

fn parse_metric_value(line: &str, name: &str) -> Option<u64> {
    let rest = line.strip_prefix(name)?;
    let after_labels = if let Some(brace_rest) = rest.strip_prefix('{') {
        let end = brace_rest.find('}')?;
        &brace_rest[end + 1..]
    } else if rest.starts_with(char::is_whitespace) {
        rest
    } else {
        return None;
    };
    let val_str = after_labels.split_whitespace().next()?;
    if let Ok(u) = val_str.parse::<u64>() {
        return Some(u);
    }
    val_str
        .parse::<f64>()
        .ok()
        .map(|f| f.max(0.0).round() as u64)
}

pub async fn run_metrics_flusher(metrics: Arc<MetricsStore>, mut shutdown: watch::Receiver<bool>) {
    let mut last_bucket = bucket_start_for(now_epoch_ms() / 1000);
    let mut ticker = tokio::time::interval(Duration::from_secs(5));
    loop {
        tokio::select! {
            _ = ticker.tick() => {
                let now_ms = now_epoch_ms();
                let cur_bucket = bucket_start_for(now_ms / 1000);
                if cur_bucket > last_bucket {
                    metrics.flush_and_scrape(now_ms).await;
                    last_bucket = cur_bucket;
                }
            }
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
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

    /// Engine-style text; `cum` holds the cumulative cells for le 0.2 ... 3, 5, +Inf.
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
    fn voice_parse_merges_tail_and_drops_broken_histograms() {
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
    async fn cached_prompt_tokens_diff_like_prompt_and_stay_within_prompt() {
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
        // Older engine / partial scrape: no cached delta, prompt and generation still diff.
        assert_eq!(scrape(150, 20, None).await, (150, 20, 40));
        // Counter returns: only the increase since its last reading is added.
        assert_eq!(scrape(200, 30, Some(70)).await, (200, 30, 70));
        // Engine restart: smaller values are wholly new.
        assert_eq!(scrape(20, 5, Some(10)).await, (220, 35, 80));
        // A cached jump past prompt is clamped to the bucket's prompt tokens.
        assert_eq!(scrape(25, 5, Some(500)).await, (225, 35, 225));

        // Always serialized; a payload without it still parses (as 0).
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
    async fn voice_deltas_survive_partial_scrapes_and_resets() {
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

        // Series return with larger values: only the increase is added, once.
        *body.lock().unwrap() = voice_text([1, 2, 2, 2, 2, 2, 2, 2, 2, 4, 4, 4], 25, 1, 4);
        let p = store.prepare_sync_buckets(t_ms + 2_000).await;
        let v = voice(&p).unwrap();
        assert_eq!(v.voice_to_voice_hist, [1, 1, 0, 0, 0, 0, 0, 0, 0, 2, 0]);
        assert_eq!((v.asr_chunks, v.asr_misses, v.barge_ins), (25, 1, 4));
        store.ack_sync_buckets(&p).await;

        // Engine restart: smaller counters count as new activity, not a negative delta.
        *body.lock().unwrap() = voice_text([1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1], 4, 0, 1);
        let p = store.prepare_sync_buckets(t_ms + 3_000).await;
        let v = voice(&p).unwrap();
        assert_eq!(v.voice_to_voice_hist, [2, 1, 0, 0, 0, 0, 0, 0, 0, 2, 0]);
        assert_eq!((v.asr_chunks, v.asr_misses, v.barge_ins), (29, 1, 5));

        server.abort();
    }

    #[tokio::test]
    async fn sessions_count_only_completed_realtime_upgrades() {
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

    #[test]
    fn generation_route_classification() {
        assert!(is_generation_route("/v1/chat/completions"));
        assert!(is_generation_route("/v1/completions"));
        assert!(is_generation_route("/v1/messages"));
        assert!(is_generation_route("/v1/responses"));

        assert!(!is_generation_route("/v1/realtime"));
        assert!(!is_generation_route("/tokenize"));
        assert!(!is_generation_route("/v1/embeddings"));
        assert!(!is_generation_route("/v1/audio/transcriptions"));
        assert!(!is_generation_route("/v1/audio/speech"));
        assert!(!is_generation_route("/v1/diarize"));
        assert!(!is_generation_route("/v1/images/generations"));
    }

    #[tokio::test]
    async fn ttfb_hist_records_only_some_2xx() {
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
        // 200 with None (non-streaming JSON) -> NOT recorded in ttfb_hist, recorded in duration_hist.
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
        // 500 even if Some(30) -> NOT recorded in ttfb_hist, recorded in duration_hist.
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
    async fn busy_intervals_merge_concurrent_streaming_and_non_streaming() {
        let store = MetricsStore::new();
        let bucket_s = bucket_start_for(1_700_001_000);
        let base_ms = (bucket_s + 10) * 1000;

        // Stream A starts decoding at +100ms, still running when non-streaming B [150, 350) completes.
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
        // Union of [100, 700) (600ms) and [900, 1000) (100ms) = 700ms (zero double-counting).
        assert_eq!(pending.buckets[0].busy_ms, 700);
    }

    #[tokio::test]
    async fn token_attribution_prefers_active_current_bucket_over_older_bucket() {
        let prompt = Arc::new(AtomicU64::new(100));
        let generation = Arc::new(AtomicU64::new(200));
        let (port, server) =
            spawn_metrics_server(Arc::clone(&prompt), Arc::clone(&generation)).await;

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

        // Activity in older unsealed bucket b0, AND new activity in current bucket b1.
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

        // Next rollover: b2 has NO activity yet, b1 has activity -> delta attributes to b1.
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
    async fn scrape_and_unregister_captures_final_tokens_before_removal() {
        let prompt = Arc::new(AtomicU64::new(50));
        let generation = Arc::new(AtomicU64::new(120));
        let (port, server) =
            spawn_metrics_server(Arc::clone(&prompt), Arc::clone(&generation)).await;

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

        // Even after target server stops, final tokens were captured and target was removed.
        server.abort();
        let p2 = store.prepare_sync_buckets(t_ms + 6_000).await;
        assert_eq!(p2.buckets.len(), 1);
        assert_eq!(p2.buckets[0].prompt_tokens, 90);
        assert_eq!(p2.buckets[0].generation_tokens, 300);
    }
}
