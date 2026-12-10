use crate::proto::{RouteBucket, UsageBucket};
use reqwest::Client;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, watch};

pub const BUCKET_SECS: u64 = 300;
pub const MAX_UNSENT_BUCKETS_PER_INSTANCE: usize = 288;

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
    port: u16,
    api_key: String,
    last_prompt_tokens: Option<u64>,
    last_generation_tokens: Option<u64>,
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
    busy_ms: u64,
    routes: BTreeMap<String, RouteAgg>,
    by_key: BTreeMap<String, u64>,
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
            busy_ms: 0,
            routes: BTreeMap::new(),
            by_key: BTreeMap::new(),
            requests: 0,
            revision: 0,
            last_acked_revision: 0,
        }
    }

    fn has_activity(&self) -> bool {
        self.requests > 0 || self.prompt_tokens > 0 || self.generation_tokens > 0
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
            busy_ms: self.busy_ms,
            routes,
            by_key: self.by_key.clone(),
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
            busy_ms: self.busy_ms,
            routes,
            by_key: self.by_key,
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
    in_flight: usize,
    busy_since_ms: Option<u64>,
    active: BTreeMap<u64, ActiveBucket>,
    unsent: VecDeque<UsageBucket>,
}

impl InstanceMetrics {
    fn add_busy_interval(&mut self, mut from_ms: u64, to_ms: u64) {
        if to_ms <= from_ms {
            return;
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
            let delta = seg_end - from_ms;
            if delta > 0 {
                bucket.busy_ms = bucket.busy_ms.saturating_add(delta);
                bucket.revision = bucket.revision.saturating_add(1);
            }
            from_ms = seg_end;
        }
    }

    fn flush_busy_to(&mut self, now_ms: u64) {
        if self.in_flight > 0
            && let Some(since) = self.busy_since_ms
            && now_ms > since
        {
            self.add_busy_interval(since, now_ms);
            self.busy_since_ms = Some(now_ms);
        }
    }

    fn seal_before(&mut self, instance_id: &str, current_bucket_start: u64) {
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

    pub async fn register_scrape_target(&self, instance_id: String, port: u16, api_key: String) {
        let mut inner = self.inner.lock().await;
        inner.targets.insert(
            instance_id,
            ScrapeTarget {
                port,
                api_key,
                last_prompt_tokens: None,
                last_generation_tokens: None,
            },
        );
    }

    pub async fn unregister_scrape_target(&self, instance_id: &str) {
        let mut inner = self.inner.lock().await;
        inner.targets.remove(instance_id);
    }

    pub async fn begin_request(&self, instance_id: &str, now_ms: u64) {
        let mut inner = self.inner.lock().await;
        let inst = inner.instances.entry(instance_id.to_string()).or_default();
        if inst.in_flight == 0 {
            inst.busy_since_ms = Some(now_ms);
        } else {
            inst.flush_busy_to(now_ms);
        }
        inst.in_flight += 1;
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn end_request(
        &self,
        instance_id: &str,
        route: &str,
        status: u16,
        duration_ms: u64,
        ttfb_ms: u64,
        key_id: Option<&str>,
        now_ms: u64,
    ) {
        let mut inner = self.inner.lock().await;
        let inst = inner.instances.entry(instance_id.to_string()).or_default();
        inst.flush_busy_to(now_ms);
        inst.in_flight = inst.in_flight.saturating_sub(1);
        if inst.in_flight == 0 {
            inst.busy_since_ms = None;
        }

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
        route_agg.ttfb_hist[hist_index(ttfb_ms)] += 1;

        if let Some(kid) = key_id {
            *bucket.by_key.entry(kid.to_string()).or_insert(0) += 1;
        }
        bucket.revision = bucket.revision.saturating_add(1);
    }

    pub async fn flush_and_scrape(&self, now_ms: u64) {
        let current_start = bucket_start_for(now_ms / 1000);
        let targets: Vec<(String, u16, String)> = {
            let inner = self.inner.lock().await;
            inner
                .targets
                .iter()
                .map(|(id, t)| (id.clone(), t.port, t.api_key.clone()))
                .collect()
        };

        let mut scraped: Vec<(String, u64, u64)> = Vec::new();
        for (id, port, api_key) in targets {
            let url = format!("http://127.0.0.1:{port}/metrics");
            if let Ok(resp) = self.http.get(&url).bearer_auth(&api_key).send().await
                && resp.status().is_success()
                && let Ok(text) = resp.text().await
            {
                let (prompt, generation) = parse_prometheus_tokens(&text);
                scraped.push((id, prompt, generation));
            }
        }

        let mut inner = self.inner.lock().await;
        for (id, prompt, generation) in scraped {
            let (dp, dg) = if let Some(target) = inner.targets.get_mut(&id) {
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
                (dp, dg)
            } else {
                (0, 0)
            };

            if dp > 0 || dg > 0 {
                let inst = inner.instances.entry(id.clone()).or_default();
                // Attribute scraped token deltas to the latest active bucket before current_start if any,
                // otherwise the current bucket.
                let target_start = inst
                    .active
                    .keys()
                    .copied()
                    .rfind(|&s| s < current_start)
                    .unwrap_or(current_start);
                let bucket = inst
                    .active
                    .entry(target_start)
                    .or_insert_with(|| ActiveBucket::new(target_start));
                bucket.prompt_tokens = bucket.prompt_tokens.saturating_add(dp);
                bucket.generation_tokens = bucket.generation_tokens.saturating_add(dg);
                bucket.revision = bucket.revision.saturating_add(1);
            }
        }

        for (id, inst) in inner.instances.iter_mut() {
            inst.flush_busy_to(now_ms);
            inst.seal_before(id, current_start);
        }
    }

    /// Scrapes live `/metrics` deltas, seals any completed buckets (`start < current_start`),
    /// and returns both sealed `unsent` buckets and changed in-progress snapshots of active
    /// buckets (keeping active buckets in place until their 300 s window ends).
    pub async fn prepare_sync_buckets(&self, now_ms: u64) -> PendingSyncBuckets {
        self.flush_and_scrape(now_ms).await;

        let inner = self.inner.lock().await;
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
        let mut inner = self.inner.lock().await;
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
        let inner = self.inner.lock().await;
        let mut out = Vec::new();
        for inst in inner.instances.values() {
            for b in &inst.unsent {
                out.push(b.clone());
            }
        }
        out
    }

    pub async fn ack_buckets(&self, acked: &[(String, u64)]) {
        let mut inner = self.inner.lock().await;
        for (id, start) in acked {
            if let Some(inst) = inner.instances.get_mut(id) {
                inst.unsent.retain(|b| b.start != *start);
            }
        }
    }
}

pub fn parse_prometheus_tokens(text: &str) -> (u64, u64) {
    let mut prompt: u64 = 0;
    let mut generation: u64 = 0;

    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if let Some(val) = parse_metric_value(trimmed, "tessera:prompt_tokens_total") {
            prompt = prompt.saturating_add(val);
        } else if let Some(val) = parse_metric_value(trimmed, "tessera:generation_tokens_total") {
            generation = generation.saturating_add(val);
        }
    }

    (prompt, generation)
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
