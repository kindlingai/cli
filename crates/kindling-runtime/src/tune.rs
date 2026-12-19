use crate::PROTOCOL_VERSION;
use crate::downloads::revisions_cached;
use crate::guard::{all_repos_cached, append_recipe_args, parse_fetch_progress_line};
use crate::machine::{P2pEnv, apply_tesserax_env};
use crate::metrics::now_epoch_ms;
use crate::osproc::{kill_pid, terminate_pid};
use crate::paths::{read_trimmed_secret, write_atomic};
use crate::proto::{DesiredTuneJob, TuneReport};
use crate::recipe::{validate_knobs, validate_profile_choice, validate_recipe};
use crate::supervisor::{Supervisor, TuneQuiesceGuard, open_truncated_log};
use crate::ws::ensure_rustls_provider;
use futures_util::{SinkExt, StreamExt};
use http::HeaderValue;
use http::header::AUTHORIZATION;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::io::Write;
use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::{Mutex, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant as TokioInstant;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

const MAX_COMPLETED_HISTORY: usize = 64;
const WS_RECONNECT_BACKOFF_SECS: [u64; 5] = [1, 2, 4, 5, 5];
const WS_PING_INTERVAL: Duration = Duration::from_secs(30);
const WS_PONG_TIMEOUT: Duration = Duration::from_secs(10);
const WS_MAX_PENDING_FRAMES: usize = 256;
const WS_FLUSH_TIMEOUT: Duration = Duration::from_secs(3);
const TUNE_CANCEL_GRACE: Duration = Duration::from_secs(10);
const FINISH_MAX_ATTEMPTS: usize = 5;
const FINISH_RETRY_DELAYS_MS: [u64; 4] = [1000, 2000, 4000, 8000];
const MAX_STDERR_TAIL_BYTES: usize = 4096;
const MAX_FETCH_LINE_BYTES: usize = 8192;

#[derive(Debug, Clone, Serialize)]
struct FinishPayload {
    status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    verdict: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    primary_gain_pct: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    scorecard: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    wins: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pending_gates: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    guard_stats: Option<Value>,
    evaluated_trials: u64,
    skipped_trials: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    base_hash: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    schema_hash: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    chip: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    overlay_toml: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    overlay_json: Option<Value>,
    duration_s: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    error_message: Option<String>,
}

#[derive(Debug, Deserialize)]
struct FinishResponse {
    #[serde(default)]
    auto_applied: bool,
}

enum WsOutCmd {
    Frame(String),
    Finish(String),
}

enum PreflightOutcome {
    Ok,
    Cancelled,
    Failed(String),
}

struct ActiveTune {
    run_id: String,
    cancel_tx: watch::Sender<bool>,
    task: JoinHandle<()>,
}

#[derive(Default)]
struct TuneManagerState {
    active: Option<ActiveTune>,
    completed: VecDeque<String>,
    report: Option<TuneReport>,
}

impl TuneManagerState {
    fn mark_completed(&mut self, run_id: &str) {
        if !self.completed.iter().any(|id| id == run_id) {
            if self.completed.len() >= MAX_COMPLETED_HISTORY {
                self.completed.pop_front();
            }
            self.completed.push_back(run_id.to_string());
        }
        if self.report.as_ref().is_some_and(|r| r.run_id == run_id) {
            self.report = None;
        }
    }

    fn is_completed(&self, run_id: &str) -> bool {
        self.completed.iter().any(|id| id == run_id)
    }

    fn reap_finished(&mut self) {
        if self.active.as_ref().is_some_and(|a| a.task.is_finished())
            && let Some(done) = self.active.take()
        {
            self.mark_completed(&done.run_id);
        }
    }
}

pub struct TuneManager {
    supervisor: Arc<Supervisor>,
    client: Client,
    portal_url: String,
    state: Mutex<TuneManagerState>,
}

mod manager;

fn build_tune_command(
    tesserax_bin: &Path,
    paths: &crate::paths::Paths,
    tune_dir: &Path,
    overlay_path: &Path,
    journal_path: &Path,
    job: &DesiredTuneJob,
) -> Command {
    let mut cmd = Command::new(tesserax_bin);
    apply_tesserax_env(
        &mut cmd,
        paths,
        None,
        None,
        P2pEnv::from_paths(paths, false, false),
    );
    append_recipe_args(&mut cmd, tune_dir, job.profile.as_deref());
    cmd.arg("tune")
        .arg("--events-jsonl")
        .arg("--output")
        .arg(overlay_path)
        .arg("--arg")
        .arg(format!("journal={}", journal_path.display()));
    for regime in &job.regimes {
        let r = regime.trim();
        if !r.is_empty() {
            cmd.arg("--regime").arg(r);
        }
    }
    if !job.stages.is_empty() {
        let csv: Vec<&str> = job
            .stages
            .iter()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .collect();
        if !csv.is_empty() {
            cmd.arg("--stages").arg(csv.join(","));
        }
    }
    if let Some(max_trials) = job.max_trials {
        cmd.arg("--max-trials").arg(max_trials.to_string());
    }
    if let Some(max_seconds) = job.max_seconds {
        cmd.arg("--arg").arg(format!("max_seconds={max_seconds}"));
    }
    cmd.arg("--arg")
        .arg(format!("allow_lossy={}", job.allow_lossy));
    if let Some(ref knobs) = job.knobs {
        if let Some(max_len) = knobs.max_model_len {
            cmd.arg("--max-model-len").arg(max_len.to_string());
        }
        if let Some(slots) = knobs.slots {
            cmd.arg("--slots").arg(slots.to_string());
        }
        if let Some(kv) = knobs.kv_cache_tokens {
            cmd.arg("--kv-cache-tokens").arg(kv.to_string());
        }
    }
    cmd
}

fn is_valid_run_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

fn is_api_path(path: &str) -> bool {
    path.starts_with('/')
        && !path.starts_with("//")
        && !path.contains("..")
        && !path.contains('\\')
        && !path.bytes().any(|b| b.is_ascii_whitespace() || b == 0)
}

fn validate_tune_job(job: &DesiredTuneJob) -> Result<(), String> {
    if !is_valid_run_id(&job.run_id) {
        return Err(format!("invalid run_id `{}`", job.run_id));
    }
    if !is_api_path(&job.ws_path) {
        return Err(format!("invalid ws_path `{}`", job.ws_path));
    }
    if !is_api_path(&job.finish_path) {
        return Err(format!("invalid finish_path `{}`", job.finish_path));
    }
    Ok(())
}

fn tune_ws_url(portal_url: &str, ws_path: &str) -> Option<String> {
    if !is_api_path(ws_path) {
        return None;
    }
    let trimmed = portal_url.trim().trim_end_matches('/');
    if let Some(rest) = trimmed.strip_prefix("https://") {
        Some(format!("wss://{rest}{ws_path}"))
    } else {
        trimmed
            .strip_prefix("http://")
            .map(|rest| format!("ws://{rest}{ws_path}"))
    }
}

fn tune_http_url(portal_url: &str, path: &str) -> Option<String> {
    if !is_api_path(path) {
        return None;
    }
    let trimmed = portal_url.trim().trim_end_matches('/');
    if trimmed.starts_with("https://") || trimmed.starts_with("http://") {
        Some(format!("{trimmed}{path}"))
    } else {
        None
    }
}

fn parse_tune_event_line(line: &str) -> Option<(String, u64, Value)> {
    let val: Value = serde_json::from_str(line).ok()?;
    let obj = val.as_object()?;
    let kind = obj.get("kind")?.as_str()?.to_string();
    let ts_ms = obj
        .get("ts_ms")
        .and_then(Value::as_u64)
        .unwrap_or_else(now_epoch_ms);
    let data = obj.get("data").cloned().unwrap_or_else(|| json!({}));
    Some((kind, ts_ms, data))
}

#[derive(Default)]
struct TuneCollector {
    verdict: Option<String>,
    primary_gain_pct_explicit: Option<f64>,
    scorecard: Option<Value>,
    done_wins: Option<Value>,
    done_pending: Option<Value>,
    done_guards: Option<Value>,
    collected_wins: Vec<Value>,
    collected_pending: Vec<Value>,
    parity_enabled: Option<bool>,
    spill_blocks: u64,
    parity_blocks: u64,
    regression_blocks: u64,
    evaluated_trials: u64,
    skipped_trials: u64,
    base_hash: Option<String>,
    schema_hash: Option<String>,
    chip: Option<String>,
    overlay_json: Option<Value>,
    saved_text: Option<String>,
    saw_cancelled: bool,
}

impl TuneCollector {
    fn observe(&mut self, kind: &str, data: &Value) {
        match kind {
            "init" => {
                if let Some(c) = non_empty_str(data.get("chip")) {
                    self.chip = Some(c);
                }
                if let Some(h) = non_empty_str(data.get("base_hash")) {
                    self.base_hash = Some(h);
                }
                if let Some(h) = non_empty_str(data.get("schema_hash")) {
                    self.schema_hash = Some(h);
                }
            }
            "parity" => {
                if let Some(enabled) = data.get("enabled").and_then(Value::as_bool) {
                    self.parity_enabled = Some(enabled);
                }
            }
            "trying" => {
                if let Some(n) = data.get("evaluated").and_then(Value::as_u64) {
                    self.evaluated_trials = n;
                }
                if let Some(n) = data.get("skipped").and_then(Value::as_u64) {
                    self.skipped_trials = n;
                }
            }
            "trial" => {
                if let Some(n) = data.get("evaluated").and_then(Value::as_u64) {
                    self.evaluated_trials = n;
                }
                if let Some(n) = data.get("skipped").and_then(Value::as_u64) {
                    self.skipped_trials = n;
                }
                let status = data
                    .get("status")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                match status {
                    "spill" => self.spill_blocks += 1,
                    "parity" => self.parity_blocks += 1,
                    "quality" => {
                        self.parity_blocks += 1;
                        self.collected_pending.push(json!({
                            "knob": data.get("knob").cloned().unwrap_or(Value::Null),
                            "value": data.get("value").cloned().unwrap_or(Value::Null),
                            "gain_pct": data.get("gain_pct").and_then(Value::as_f64).unwrap_or(0.0),
                        }));
                    }
                    "regression" => self.regression_blocks += 1,
                    "accepted" => {
                        self.collected_wins.push(json!({
                            "stage": data.get("stage").cloned().unwrap_or(Value::Null),
                            "regime_index": data.get("regime_index").cloned().unwrap_or(Value::Null),
                            "knob": data.get("knob").cloned().unwrap_or(Value::Null),
                            "value": data.get("value").cloned().unwrap_or(Value::Null),
                            "gain_pct": data.get("gain_pct").and_then(Value::as_f64).unwrap_or(0.0),
                        }));
                    }
                    _ => {}
                }
            }
            "cancelled" => {
                self.saw_cancelled = true;
                if let Some(n) = data
                    .get("evaluated")
                    .or_else(|| data.get("evaluated_trials"))
                    .and_then(Value::as_u64)
                {
                    self.evaluated_trials = n;
                }
                if let Some(n) = data
                    .get("skipped")
                    .or_else(|| data.get("skipped_trials"))
                    .and_then(Value::as_u64)
                {
                    self.skipped_trials = n;
                }
            }
            "done" => {
                self.verdict = normalize_verdict(data);
                if let Some(g) = data
                    .get("primary_gain_pct")
                    .and_then(Value::as_f64)
                    .filter(|v| v.is_finite())
                {
                    self.primary_gain_pct_explicit = Some(g);
                }
                if let Some(sc) = data.get("scorecard")
                    && !sc.is_null()
                {
                    self.scorecard = Some(sc.clone());
                }
                if let Some(w) = data.get("wins")
                    && !w.is_null()
                {
                    self.done_wins = Some(w.clone());
                }
                if let Some(p) = data.get("pending").or_else(|| data.get("pending_gates"))
                    && !p.is_null()
                {
                    self.done_pending = Some(p.clone());
                }
                if let Some(g) = data.get("guards").or_else(|| data.get("guard_stats"))
                    && !g.is_null()
                {
                    self.done_guards = Some(g.clone());
                }
                if let Some(n) = data
                    .get("evaluated")
                    .or_else(|| data.get("evaluated_trials"))
                    .and_then(Value::as_u64)
                {
                    self.evaluated_trials = n;
                }
                if let Some(n) = data
                    .get("skipped")
                    .or_else(|| data.get("skipped_trials"))
                    .and_then(Value::as_u64)
                {
                    self.skipped_trials = n;
                }
                if let Some(h) = non_empty_str(data.get("base_hash")) {
                    self.base_hash = Some(h);
                }
                if let Some(h) = non_empty_str(data.get("schema_hash")) {
                    self.schema_hash = Some(h);
                }
                if let Some(c) = non_empty_str(data.get("chip")) {
                    self.chip = Some(c);
                }
                if let Some(ov) = data.get("overlay").or_else(|| data.get("overlay_json"))
                    && !ov.is_null()
                {
                    self.overlay_json = Some(ov.clone());
                }
                if let Some(txt) = non_empty_str(data.get("saved_text")) {
                    self.saved_text = Some(txt);
                }
            }
            _ => {}
        }
    }

    fn primary_gain_pct(&self) -> Option<f64> {
        if let Some(g) = self.primary_gain_pct_explicit {
            return Some(g);
        }
        let arr = self.scorecard.as_ref()?.as_array()?;
        let first = arr.first()?;
        if let Some(g) = first
            .get("gain_pct")
            .and_then(Value::as_f64)
            .filter(|v| v.is_finite())
        {
            return Some(g);
        }
        let before = first.get("before").and_then(Value::as_f64)?;
        let after = first.get("after").and_then(Value::as_f64)?;
        if before > 0.0 && before.is_finite() && after.is_finite() {
            Some(((after - before) / before) * 100.0)
        } else {
            None
        }
    }

    fn wins_value(&self) -> Option<Value> {
        if let Some(ref w) = self.done_wins {
            return Some(w.clone());
        }
        Some(Value::Array(self.collected_wins.clone()))
    }

    fn pending_gates_value(&self) -> Option<Value> {
        if let Some(ref p) = self.done_pending {
            return Some(p.clone());
        }
        Some(Value::Array(self.collected_pending.clone()))
    }

    fn guard_stats_value(&self) -> Option<Value> {
        if let Some(ref g) = self.done_guards {
            return Some(g.clone());
        }
        Some(json!({
            "parity_enabled": self.parity_enabled,
            "spill_blocks": self.spill_blocks,
            "parity_blocks": self.parity_blocks,
            "regression_blocks": self.regression_blocks,
        }))
    }
}

fn non_empty_str(v: Option<&Value>) -> Option<String> {
    v.and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn is_canonical_verdict(s: &str) -> bool {
    matches!(
        s,
        "proven" | "inconclusive" | "regressed" | "unchanged" | "profile_only" | "cancelled"
    )
}

fn normalize_verdict(data: &Value) -> Option<String> {
    if let Some(v) = non_empty_str(data.get("verdict"))
        && is_canonical_verdict(&v)
    {
        return Some(v);
    }
    if let Some(fv) = non_empty_str(data.get("final_verdict")) {
        return Some(fv);
    }
    non_empty_str(data.get("verdict"))
}

fn cancelled_payload(started_at: Instant, collector: &TuneCollector) -> FinishPayload {
    FinishPayload {
        status: "cancelled".to_string(),
        verdict: None,
        primary_gain_pct: None,
        scorecard: collector.scorecard.clone(),
        wins: collector.wins_value(),
        pending_gates: collector.pending_gates_value(),
        guard_stats: collector.guard_stats_value(),
        evaluated_trials: collector.evaluated_trials,
        skipped_trials: collector.skipped_trials,
        base_hash: collector.base_hash.clone(),
        schema_hash: collector.schema_hash.clone(),
        chip: collector.chip.clone(),
        overlay_toml: None,
        overlay_json: None,
        duration_s: started_at.elapsed().as_secs(),
        error_message: None,
    }
}

fn read_non_empty_file(path: &Path) -> Option<String> {
    let raw = fs::read_to_string(path).ok()?;
    if raw.trim().is_empty() {
        None
    } else {
        Some(raw)
    }
}

async fn post_finish_retrying(
    client: &Client,
    url: &str,
    token: &str,
    payload: &FinishPayload,
) -> bool {
    for attempt in 0..FINISH_MAX_ATTEMPTS {
        let res = client
            .post(url)
            .header("X-Protocol-Version", PROTOCOL_VERSION)
            .bearer_auth(token)
            .json(payload)
            .send()
            .await;

        match res {
            Ok(resp) if resp.status().is_success() => {
                return resp
                    .json::<FinishResponse>()
                    .await
                    .map(|r| r.auto_applied)
                    .unwrap_or(false);
            }
            Ok(resp) => {
                let code = resp.status().as_u16();
                eprintln!(
                    "kindling: tune finish POST {url} returned HTTP {code} (attempt {}/{})",
                    attempt + 1,
                    FINISH_MAX_ATTEMPTS
                );
                // Retry on 5xx, 408, 429. Stop early on permanent 4xx.
                if (400..500).contains(&code) && code != 408 && code != 429 {
                    return false;
                }
            }
            Err(err) => {
                eprintln!(
                    "kindling: tune finish POST {url} failed (attempt {}/{}): {err}",
                    attempt + 1,
                    FINISH_MAX_ATTEMPTS
                );
            }
        }

        if let Some(&delay_ms) = FINISH_RETRY_DELAYS_MS.get(attempt) {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
    }
    false
}

fn is_status_frame(frame: &str) -> bool {
    serde_json::from_str::<Value>(frame)
        .ok()
        .and_then(|v| v.get("type")?.as_str().map(|t| t == "status"))
        .unwrap_or(false)
}

fn is_cancel_message(text: &str) -> bool {
    serde_json::from_str::<Value>(text)
        .ok()
        .and_then(|v| v.get("type")?.as_str().map(|t| t == "cancel"))
        .unwrap_or(false)
}

fn push_pending(pending: &mut VecDeque<String>, frame: String) {
    if pending.len() >= WS_MAX_PENDING_FRAMES {
        pending.pop_front();
    }
    pending.push_back(frame);
}

async fn run_tune_ws_publisher(
    ws_url: String,
    token: String,
    mut out_rx: mpsc::UnboundedReceiver<WsOutCmd>,
    cancel_tx: watch::Sender<bool>,
) {
    ensure_rustls_provider();

    let mut pending: VecDeque<String> = VecDeque::new();
    let mut last_status: Option<String> = None;
    let mut finishing = false;
    let mut backoff_idx: usize = 0;

    loop {
        // Drain any immediately queued commands before connecting.
        while let Ok(cmd) = out_rx.try_recv() {
            match cmd {
                WsOutCmd::Frame(txt) => {
                    if is_status_frame(&txt) {
                        last_status = Some(txt.clone());
                    }
                    push_pending(&mut pending, txt);
                }
                WsOutCmd::Finish(txt) => {
                    finishing = true;
                    push_pending(&mut pending, txt);
                }
            }
        }

        let Ok(mut req) = ws_url.as_str().into_client_request() else {
            return;
        };
        if let Ok(auth) = HeaderValue::from_str(&format!("Bearer {token}")) {
            req.headers_mut().insert(AUTHORIZATION, auth);
        }
        req.headers_mut().insert(
            "X-Protocol-Version",
            HeaderValue::from_static(PROTOCOL_VERSION),
        );

        let connect_timeout = if finishing {
            Duration::from_secs(2)
        } else {
            Duration::from_secs(10)
        };

        let connect_res = tokio::time::timeout(connect_timeout, connect_async(req)).await;
        match connect_res {
            Ok(Ok((mut ws_stream, _))) => {
                backoff_idx = 0;

                // On reconnect, resend latest status unless already queued.
                if let Some(ref status_txt) = last_status
                    && !pending.iter().any(|f| is_status_frame(f))
                    && !finishing
                    && ws_stream
                        .send(Message::Text(status_txt.clone()))
                        .await
                        .is_err()
                {
                    continue;
                }

                // Flush queued frames.
                let mut flush_failed = false;
                while let Some(frame) = pending.pop_front() {
                    if ws_stream.send(Message::Text(frame.clone())).await.is_err() {
                        pending.push_front(frame);
                        flush_failed = true;
                        break;
                    }
                }
                if flush_failed {
                    if finishing {
                        return;
                    }
                } else if finishing {
                    let _ = ws_stream.close(None).await;
                    return;
                } else {
                    let mut ping_interval = tokio::time::interval_at(
                        TokioInstant::now() + WS_PING_INTERVAL,
                        WS_PING_INTERVAL,
                    );
                    let mut pong_deadline: Option<TokioInstant> = None;

                    loop {
                        tokio::select! {
                            cmd_opt = out_rx.recv() => {
                                match cmd_opt {
                                    Some(WsOutCmd::Frame(txt)) => {
                                        if is_status_frame(&txt) {
                                            last_status = Some(txt.clone());
                                        }
                                        if ws_stream.send(Message::Text(txt.clone())).await.is_err() {
                                            push_pending(&mut pending, txt);
                                            break;
                                        }
                                    }
                                    Some(WsOutCmd::Finish(txt)) => {
                                        finishing = true;
                                        if ws_stream.send(Message::Text(txt.clone())).await.is_err() {
                                            push_pending(&mut pending, txt);
                                            break;
                                        }
                                        let _ = ws_stream.close(None).await;
                                        return;
                                    }
                                    None => {
                                        let _ = ws_stream.close(None).await;
                                        return;
                                    }
                                }
                            }
                            msg_opt = ws_stream.next() => {
                                match msg_opt {
                                    Some(Ok(Message::Text(text))) => {
                                        let trimmed = text.trim();
                                        if trimmed == "pong" {
                                            pong_deadline = None;
                                        } else if trimmed == "ping" {
                                            if ws_stream.send(Message::Text("pong".into())).await.is_err() {
                                                break;
                                            }
                                        } else if is_cancel_message(trimmed) {
                                            let _ = cancel_tx.send(true);
                                        }
                                    }
                                    Some(Ok(Message::Ping(payload))) => {
                                        if ws_stream.send(Message::Pong(payload)).await.is_err() {
                                            break;
                                        }
                                    }
                                    Some(Ok(Message::Pong(_))) => {
                                        pong_deadline = None;
                                    }
                                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => {
                                        break;
                                    }
                                    Some(Ok(_)) => {}
                                }
                            }
                            _ = ping_interval.tick() => {
                                if pong_deadline.is_some() {
                                    let _ = ws_stream.close(None).await;
                                    break;
                                }
                                if ws_stream.send(Message::Text("ping".into())).await.is_err() {
                                    break;
                                }
                                pong_deadline = Some(TokioInstant::now() + WS_PONG_TIMEOUT);
                            }
                            _ = async {
                                match pong_deadline {
                                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                                    None => std::future::pending::<()>().await,
                                }
                            } => {
                                let _ = ws_stream.close(None).await;
                                break;
                            }
                        }
                    }
                }
            }
            Ok(Err(err)) => {
                eprintln!("kindling: tune ws connect failed: {err}");
                if finishing {
                    return;
                }
            }
            Err(_) => {
                eprintln!("kindling: tune ws connect timed out");
                if finishing {
                    return;
                }
            }
        }

        // Back off while still buffering frames, so nothing blocks.
        let delay_s =
            WS_RECONNECT_BACKOFF_SECS[backoff_idx.min(WS_RECONNECT_BACKOFF_SECS.len() - 1)];
        backoff_idx = backoff_idx.saturating_add(1);
        let sleep = tokio::time::sleep(Duration::from_secs(delay_s));
        tokio::pin!(sleep);

        loop {
            tokio::select! {
                _ = &mut sleep => break,
                cmd_opt = out_rx.recv() => {
                    match cmd_opt {
                        Some(WsOutCmd::Frame(txt)) => {
                            if is_status_frame(&txt) {
                                last_status = Some(txt.clone());
                            }
                            push_pending(&mut pending, txt);
                        }
                        Some(WsOutCmd::Finish(txt)) => {
                            finishing = true;
                            push_pending(&mut pending, txt);
                            break;
                        }
                        None => return,
                    }
                }
            }
        }
    }
}

fn spawn_stderr_collector<R>(mut reader: R, mut log_file: Option<fs::File>) -> JoinHandle<String>
where
    R: AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        let mut tail: VecDeque<u8> = VecDeque::new();
        loop {
            match reader.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    let slice = &buf[..n];
                    if let Some(ref mut f) = log_file {
                        let _ = f.write_all(slice);
                    }
                    for &b in slice {
                        if tail.len() >= MAX_STDERR_TAIL_BYTES {
                            tail.pop_front();
                        }
                        tail.push_back(b);
                    }
                }
            }
        }
        let bytes: Vec<u8> = tail.into_iter().collect();
        String::from_utf8_lossy(&bytes).into_owned()
    })
}

fn spawn_fetch_line_reader<R>(
    mut reader: R,
    mut log_file: Option<fs::File>,
    tx: mpsc::Sender<String>,
) -> JoinHandle<()>
where
    R: AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut chunk = [0u8; 4096];
        let mut pending: Vec<u8> = Vec::new();
        loop {
            match reader.read(&mut chunk).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    let slice = &chunk[..n];
                    if let Some(ref mut f) = log_file {
                        let _ = f.write_all(slice);
                    }
                    for &b in slice {
                        if b == b'\n' || b == b'\r' {
                            if !pending.is_empty() {
                                let line = String::from_utf8_lossy(&pending).into_owned();
                                pending.clear();
                                if tx.send(line).await.is_err() {
                                    return;
                                }
                            }
                        } else if pending.len() < MAX_FETCH_LINE_BYTES {
                            pending.push(b);
                        }
                    }
                }
            }
        }
        if !pending.is_empty() {
            let line = String::from_utf8_lossy(&pending).into_owned();
            let _ = tx.send(line).await;
        }
    })
}

#[cfg(test)]
mod tune_test;
