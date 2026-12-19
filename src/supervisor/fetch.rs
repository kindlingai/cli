use super::*;

impl Supervisor {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn run_fetch(
        &self,
        id: &str,
        instance_dir: &Path,
        profile: Option<&str>,
        log_path: &Path,
        validated: &ValidatedRecipe,
        disk_bytes: u64,
        budget_bytes: u64,
        loader_store: Option<&Path>,
        stop_rx: &mut watch::Receiver<Option<Duration>>,
    ) -> FetchOutcome {
        let Ok((stdout_log, stderr_log)) = open_truncated_log(log_path) else {
            return FetchOutcome::Failed;
        };

        let initial_repo_bytes = self.repo_bytes(&validated.repos);

        let p2p_env = self.p2p_env().await;
        let Some(mut cmd) = prepare_until_stop(
            stop_rx,
            instance_command(
                &self.tesserax_bin,
                &self.paths,
                budget_bytes,
                loader_store,
                p2p_env,
            ),
        )
        .await
        else {
            return FetchOutcome::Stopped;
        };
        append_recipe_args(&mut cmd, instance_dir, profile);
        cmd.arg("fetch");
        cmd.stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(err) => {
                eprintln!("kindling: failed to spawn tesserax fetch for {id}: {err}");
                return FetchOutcome::Failed;
            }
        };

        let (line_tx, mut line_rx) = mpsc::channel::<String>(64);
        let mut stdout_task = child
            .stdout
            .take()
            .map(|out| spawn_fetch_stream_reader(out, stdout_log, line_tx.clone()));
        let mut stderr_task = child
            .stderr
            .take()
            .map(|err| spawn_fetch_stream_reader(err, stderr_log, line_tx.clone()));
        drop(line_tx);

        let mut live_totals: BTreeMap<String, u64> = BTreeMap::new();
        let mut live_dones: BTreeMap<String, u64> = BTreeMap::new();
        let mut lines_closed = false;

        let handle_line = |line: &str,
                           live_totals: &mut BTreeMap<String, u64>,
                           live_dones: &mut BTreeMap<String, u64>|
         -> Option<(u64, u64)> {
            let sample = parse_fetch_progress_line(line)?;
            let key = sample.repo.unwrap_or_else(|| "__default__".to_string());
            live_totals.insert(key.clone(), sample.total);
            if let Some(d) = sample.done {
                live_dones.insert(key, d);
            }
            let total = live_totals
                .values()
                .copied()
                .fold(0u64, u64::saturating_add);
            let done = live_dones.values().copied().fold(0u64, u64::saturating_add);
            Some((done, total))
        };

        let mut ticker = tokio::time::interval(Duration::from_secs(1));
        loop {
            tokio::select! {
                status = child.wait() => {
                    if let Some(t) = stdout_task.take() {
                        let _ = t.await;
                    }
                    if let Some(t) = stderr_task.take() {
                        let _ = t.await;
                    }
                    while let Ok(line) = line_rx.try_recv() {
                        if let Some((reported_done, reported_total)) =
                            handle_line(&line, &mut live_totals, &mut live_dones)
                        {
                            let disk_done = self.repo_bytes(&validated.repos);
                            let done = disk_done.max(reported_done);
                            let total = if disk_bytes > 0 { disk_bytes } else { reported_total };
                            self.update_instance(id, |m| {
                                m.progress = Some(FetchProgress { done, total, ..Default::default() });
                            })
                            .await;
                            if disk_bytes == 0 {
                                let written = disk_done
                                    .saturating_sub(initial_repo_bytes)
                                    .max(reported_done);
                                let remaining = reported_total.saturating_sub(written);
                                if let Err(detail) = check_live_disk_space(
                                    &self.paths,
                                    remaining,
                                    self.disk_reader.as_ref(),
                                ) {
                                    eprintln!("kindling: live disk check failed for {id}: {detail}");
                                    return FetchOutcome::DiskFull;
                                }
                            }
                        }
                    }
                    return if status.is_ok_and(|s| s.success()) {
                        FetchOutcome::Ok
                    } else {
                        FetchOutcome::Failed
                    };
                }
                maybe_line = line_rx.recv(), if !lines_closed => {
                    match maybe_line {
                        Some(line) => {
                            if let Some((reported_done, reported_total)) =
                                handle_line(&line, &mut live_totals, &mut live_dones)
                            {
                                let disk_done = self.repo_bytes(&validated.repos);
                                let done = disk_done.max(reported_done);
                                let total = if disk_bytes > 0 { disk_bytes } else { reported_total };
                                self.update_instance(id, |m| {
                                    m.progress = Some(FetchProgress { done, total, ..Default::default() });
                                })
                                .await;
                                if disk_bytes == 0 {
                                    let written = disk_done
                                        .saturating_sub(initial_repo_bytes)
                                        .max(reported_done);
                                    let remaining = reported_total.saturating_sub(written);
                                    if let Err(detail) = check_live_disk_space(
                                        &self.paths,
                                        remaining,
                                        self.disk_reader.as_ref(),
                                    ) {
                                        eprintln!("kindling: live disk check failed for {id}: {detail}");
                                        terminate_child_with_grace(&mut child, Duration::from_secs(5)).await;
                                        if let Some(t) = stdout_task.take() {
                                            t.abort();
                                        }
                                        if let Some(t) = stderr_task.take() {
                                            t.abort();
                                        }
                                        return FetchOutcome::DiskFull;
                                    }
                                }
                            }
                        }
                        None => {
                            lines_closed = true;
                        }
                    }
                }
                _ = ticker.tick() => {
                    let disk_done = self.repo_bytes(&validated.repos);
                    let reported_done = live_dones.values().copied().fold(0u64, u64::saturating_add);
                    let reported_total = live_totals.values().copied().fold(0u64, u64::saturating_add);
                    let done = disk_done.max(reported_done);
                    let total = if disk_bytes > 0 { disk_bytes } else { reported_total };
                    self.update_instance(id, |m| {
                        m.progress = Some(FetchProgress { done, total, ..Default::default() });
                    })
                    .await;
                    if disk_bytes == 0 {
                        let written = disk_done
                            .saturating_sub(initial_repo_bytes)
                            .max(reported_done);
                        let remaining = reported_total.saturating_sub(written);
                        if let Err(detail) = check_live_disk_space(
                            &self.paths,
                            remaining,
                            self.disk_reader.as_ref(),
                        ) {
                            eprintln!("kindling: live disk check failed for {id}: {detail}");
                            terminate_child_with_grace(&mut child, Duration::from_secs(5)).await;
                            if let Some(t) = stdout_task.take() {
                                t.abort();
                            }
                            if let Some(t) = stderr_task.take() {
                                t.abort();
                            }
                            return FetchOutcome::DiskFull;
                        }
                    }
                }
                _ = stop_rx.changed() => {
                    if let Some(grace) = stop_grace(stop_rx) {
                        terminate_child_with_grace(&mut child, grace).await;
                        if let Some(t) = stdout_task.take() {
                            t.abort();
                        }
                        if let Some(t) = stderr_task.take() {
                            t.abort();
                        }
                        return FetchOutcome::Stopped;
                    }
                }
            }
        }
    }

    pub(super) async fn handle_crash(
        &self,
        id: &str,
        start_seq: u64,
        need_bytes: Option<u64>,
        crash_times: &mut VecDeque<Instant>,
        stop_rx: &mut watch::Receiver<Option<Duration>>,
    ) -> bool {
        let now = Instant::now();
        crash_times.push_back(now);
        while let Some(&front) = crash_times.front() {
            if now.duration_since(front) > CRASH_WINDOW {
                crash_times.pop_front();
            } else {
                break;
            }
        }

        if crash_times.len() >= MAX_CRASHES_IN_WINDOW {
            self.record_halted(
                id,
                start_seq,
                InstanceState::Failed,
                InstanceReason::Crashed,
                need_bytes,
            )
            .await;
            self.update_instance(id, |m| {
                m.state = InstanceState::Failed;
                m.reason = Some(InstanceReason::Crashed);
                m.progress = None;
            })
            .await;
            return false;
        }

        // Keep budget. Next attempt clears reason. Retry limit: terminal.
        self.update_instance(id, |m| {
            if m.state == InstanceState::Running {
                m.state = InstanceState::Loading;
                m.resident_bytes = 0;
                m.load_seconds = None;
            }
            m.reason = Some(InstanceReason::Crashed);
            m.progress = None;
        })
        .await;

        let delay_idx = crash_times
            .len()
            .saturating_sub(1)
            .min(CRASH_BACKOFF_SECS.len() - 1);
        let delay = Duration::from_secs(CRASH_BACKOFF_SECS[delay_idx]);
        tokio::select! {
            _ = tokio::time::sleep(delay) => true,
            _ = stop_rx.changed() => stop_rx.borrow().is_none(),
        }
    }

    pub(super) async fn poll_health(&self, port: u16, api_key: &str) -> Health {
        let url = format!("http://127.0.0.1:{port}/health");
        let Ok(resp) = self.local_http.get(&url).bearer_auth(api_key).send().await else {
            return Health::Down;
        };
        match resp.status().as_u16() {
            200 => Health::Ready,
            503 => Health::Loading(
                resp.json::<Value>()
                    .await
                    .ok()
                    .and_then(|body| load_progress(&body)),
            ),
            _ => Health::Down,
        }
    }

    pub(super) async fn record_loading(&self, id: &str, trace: &mut LoadTrace, p: FetchProgress) {
        if let Some(phase) = p.phase {
            trace.phase(phase);
        }
        self.update_instance(id, |m| {
            if m.state == InstanceState::Loading {
                m.progress = Some(p);
            }
        })
        .await;
    }

    pub(super) async fn fetch_model_card(
        &self,
        port: u16,
        api_key: &str,
        model_name: &str,
    ) -> (Option<f64>, u64, Option<Value>) {
        let url = format!("http://127.0.0.1:{port}/v1/models");
        let Ok(resp) = self.local_http.get(&url).bearer_auth(api_key).send().await else {
            return (None, 0, None);
        };
        let Ok(body) = resp.json::<Value>().await else {
            return (None, 0, None);
        };
        let card = body
            .get("data")
            .and_then(|d| d.as_array())
            .and_then(|arr| arr.first())
            .cloned();
        let Some(mut card_obj) = card else {
            return (None, 0, None);
        };
        let load_seconds = card_obj.get("load_seconds").and_then(|v| v.as_f64());
        let resident_bytes = card_obj.get("bytes").and_then(|v| v.as_u64()).unwrap_or(0);
        if let Some(map) = card_obj.as_object_mut() {
            map.insert("id".to_string(), Value::String(model_name.to_string()));
        }
        (load_seconds, resident_bytes, Some(card_obj))
    }

    pub(super) fn repo_bytes(&self, repos: &[String]) -> u64 {
        let hf_root = self.paths.recipes_hf_dir();
        repos
            .iter()
            .filter_map(|repo| {
                let (owner, name) = repo.split_once('/')?;
                Some(dir_size_bytes(&hf_root.join(owner).join(name)))
            })
            .sum()
    }
}

pub async fn terminate_child(child: &mut Child) {
    terminate_child_with_grace(child, STOP_GRACE_PERIOD).await;
}

pub(crate) async fn terminate_child_with_grace(child: &mut Child, grace: Duration) {
    if let Some(pid) = child.id() {
        terminate_pid(pid);
    }
    match tokio::time::timeout(grace, child.wait()).await {
        Ok(_) => {}
        Err(_) => {
            if let Some(pid) = child.id() {
                kill_pid(pid);
            }
            let _ = child.wait().await;
        }
    }
}

pub(super) fn version_satisfies(bundled: &str, min_required: &str) -> bool {
    let min_clean = min_required.trim().trim_start_matches(">=").trim();
    let Ok(cur) = semver::Version::parse(bundled.trim()) else {
        return false;
    };
    let Ok(req) = semver::Version::parse(min_clean) else {
        return false;
    };
    cur >= req
}

/// A child's `/health` answer. `Loading` carries any open step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Health {
    Ready,
    Loading(Option<FetchProgress>),
    Down,
}

/// One load's phase timings, logged for performance investigations.
#[derive(Serialize)]
pub(super) struct LoadTrace {
    #[serde(skip)]
    start: Instant,
    port_s: Option<f64>,
    ready_s: Option<f64>,
    phases: Vec<PhaseAt>,
}

#[derive(Serialize)]
struct PhaseAt {
    phase: LoadPhase,
    at_s: f64,
}

impl LoadTrace {
    pub(super) fn new(start: Instant) -> Self {
        Self {
            start,
            port_s: None,
            ready_s: None,
            phases: Vec::new(),
        }
    }

    fn now(&self) -> f64 {
        (self.start.elapsed().as_secs_f64() * 1000.0).round() / 1000.0
    }

    pub(super) fn port(&mut self) {
        self.port_s = Some(self.now());
    }

    fn phase(&mut self, phase: LoadPhase) {
        if self.phases.last().is_none_or(|p| p.phase != phase) {
            let at_s = self.now();
            self.phases.push(PhaseAt { phase, at_s });
        }
    }

    pub(super) fn finish(&mut self, instance_dir: &Path) {
        self.ready_s = Some(self.now());
        if let Ok(bytes) = serde_json::to_vec_pretty(self) {
            let _ = write_atomic(&instance_dir.join("load-timings.json"), &bytes, false);
        }
    }
}

impl FetchProgress {
    pub(super) fn loading() -> Self {
        Self {
            phase: Some(LoadPhase::Loading),
            ..Self::default()
        }
    }
}

/// Phase from the first word, so model names can't match.
fn phase_of(name: &str) -> Option<LoadPhase> {
    let starts = |p: &str| {
        name.get(..p.len())
            .is_some_and(|h| h.eq_ignore_ascii_case(p))
    };
    if starts("warm") {
        Some(LoadPhase::Warming)
    } else if starts("compil") {
        Some(LoadPhase::Compiling)
    } else if starts("read") || starts("weights") {
        Some(LoadPhase::Reading)
    } else {
        None
    }
}

/// Deepest open step from a 503 body, preferring known totals.
pub(super) fn load_progress(body: &Value) -> Option<FetchProgress> {
    struct Step<'a> {
        id: u64,
        parent: Option<u64>,
        name: &'a str,
        done: u64,
        total: u64,
    }
    const MAX_STEPS: usize = 256;
    const SAFE: u64 = (1 << 53) - 1;
    let steps: Vec<Step> = body
        .get("progress")?
        .as_array()?
        .iter()
        .take(MAX_STEPS)
        .filter_map(|s| {
            Some(Step {
                id: s.get("id")?.as_u64()?,
                parent: s.get("parent").and_then(Value::as_u64),
                name: s.get("name").and_then(Value::as_str).unwrap_or(""),
                done: s.get("done")?.as_u64()?.min(SAFE),
                total: s
                    .get("total")
                    .and_then(Value::as_u64)
                    .unwrap_or(0)
                    .min(SAFE),
            })
        })
        .collect();
    let up = |i: usize| {
        let parent = steps[i].parent?;
        steps.iter().position(|s| s.id == parent)
    };
    // `take` bounds a malformed parent cycle.
    let chain = |i: usize| std::iter::successors(Some(i), |&i| up(i)).take(steps.len());
    let pick = |known: bool| {
        (0..steps.len())
            .filter(|&i| !known || steps[i].total > 0)
            .min_by_key(|&i| (std::cmp::Reverse(chain(i).count()), steps[i].id))
    };
    let at = pick(true).or_else(|| pick(false))?;
    let step = &steps[at];
    let phase = chain(at)
        .find_map(|i| phase_of(steps[i].name))
        .unwrap_or(LoadPhase::Loading);
    Some(FetchProgress {
        done: if step.total > 0 {
            step.done.min(step.total)
        } else {
            step.done
        },
        total: step.total,
        phase: Some(phase),
        elapsed_s: None,
    })
}

pub(super) async fn prepare_until_stop<T>(
    stop_rx: &mut watch::Receiver<Option<Duration>>,
    prepare: impl Future<Output = T>,
) -> Option<T> {
    let prepared = tokio::select! {
        biased;
        _ = stop_rx.wait_for(Option::is_some) => return None,
        prepared = prepare => prepared,
    };
    stop_rx.borrow().is_none().then_some(prepared)
}

pub(super) fn stop_grace(rx: &watch::Receiver<Option<Duration>>) -> Option<Duration> {
    *rx.borrow()
}

pub(crate) fn generate_internal_key() -> String {
    let mut buf = [0u8; 32];
    rand::rng().fill_bytes(&mut buf);
    URL_SAFE_NO_PAD.encode(buf)
}

pub(super) fn load_halted(paths: &Paths) -> BTreeMap<String, HaltedRecord> {
    let Ok(raw) = fs::read_to_string(paths.halted_file()) else {
        return BTreeMap::new();
    };
    let Ok(map) = serde_json::from_str::<BTreeMap<String, HaltedRecordWire>>(&raw) else {
        return BTreeMap::new();
    };
    map.into_iter()
        .map(|(k, v)| {
            let rec = match v {
                HaltedRecordWire::Rich(r) => r,
                HaltedRecordWire::LegacySeq(start_seq) => HaltedRecord {
                    start_seq,
                    state: InstanceState::Failed,
                    reason: InstanceReason::Crashed,
                    need_bytes: None,
                },
            };
            (k, rec)
        })
        .collect()
}

fn format_utc_timestamp() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    let hour = rem / 3600;
    let minute = (rem % 3600) / 60;
    let second = rem % 60;
    // Civil date from days since 1970-01-01 (Howard Hinnant algorithm).
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + if month <= 2 { 1 } else { 0 };
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}

pub(super) fn append_instance_refusal_log(
    paths: &Paths,
    instance_id: &str,
    reason: InstanceReason,
    detail: &str,
) {
    let log_path = paths.instance_log_file(instance_id);
    if let Some(parent) = log_path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    let reason_str = serde_json::to_value(reason)
        .ok()
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_else(|| format!("{reason:?}"));
    let ts = format_utc_timestamp();
    let mut opts = OpenOptions::new();
    opts.create(true).append(true);
    create_mode(&mut opts, 0o644);
    if let Ok(mut f) = opts.open(&log_path) {
        let _ = writeln!(f, "[{ts}] kindling: refused ({reason_str}): {detail}");
    }
    let _ = set_mode(&log_path, 0o644);
}

pub fn open_truncated_log(path: &Path) -> std::io::Result<(fs::File, fs::File)> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    if let Ok(meta) = fs::metadata(path)
        && meta.len() > MAX_LOG_BYTES
    {
        let mut f = fs::File::open(path)?;
        let start = meta.len() - MAX_LOG_BYTES;
        f.seek(SeekFrom::Start(start))?;
        let mut tail = Vec::with_capacity(MAX_LOG_BYTES as usize);
        f.read_to_end(&mut tail)?;
        drop(f);
        let mut out = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(path)?;
        out.write_all(&tail)?;
    }

    let stdout_file = {
        let mut opts = OpenOptions::new();
        opts.create(true).append(true);
        create_mode(&mut opts, 0o644);
        opts.open(path)?
    };
    let _ = set_mode(path, 0o644);
    let stderr_file = stdout_file.try_clone()?;
    Ok((stdout_file, stderr_file))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FetchOutcome {
    Ok,
    Failed,
    DiskFull,
    Stopped,
}

const MAX_FETCH_LINE_BYTES: usize = 8192;

fn spawn_fetch_stream_reader<R>(
    mut reader: R,
    mut log_file: fs::File,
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
                Ok(0) => break,
                Ok(n) => {
                    let slice = &chunk[..n];
                    let _ = log_file.write_all(slice);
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
                Err(_) => break,
            }
        }
        if !pending.is_empty() {
            let line = String::from_utf8_lossy(&pending).into_owned();
            let _ = tx.send(line).await;
        }
    })
}

pub(super) fn differs_in_launch(old: &DesiredInstance, new: &DesiredInstance) -> bool {
    if old.start_seq != new.start_seq {
        return false;
    }
    let (Some(old_c), Some(new_c)) = (&old.cluster, &new.cluster) else {
        return false;
    };
    if old_c.launch_at == new_c.launch_at {
        return false;
    }
    let mut cloned = old.clone();
    if let Some(ref mut c) = cloned.cluster {
        c.launch_at = new_c.launch_at;
    }
    cloned == *new
}

fn is_valid_verb_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 32
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn validate_mentat_cluster_spec(mentat: &MentatClusterSpec) -> Result<(), String> {
    let group = mentat.group.trim();
    if group.is_empty()
        || group.len() > 64
        || !group
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(format!("invalid cluster mentat group `{}`", mentat.group));
    }
    if mentat.ranks == 0 || mentat.ranks > 16 {
        return Err(format!(
            "cluster mentat ranks {} must be between 1 and 16",
            mentat.ranks
        ));
    }
    if let Some(ref shape) = mentat.shape {
        let s = shape.trim();
        if !matches!(s, "mesh" | "ring") {
            return Err(format!(
                "invalid cluster mentat shape `{shape}` (expected mesh or ring)"
            ));
        }
        if s == "ring" && !(2..=4).contains(&mentat.ranks) {
            return Err(format!(
                "cluster mentat ring shape requires 2..=4 ranks, got {}",
                mentat.ranks
            ));
        }
    }
    if let Some(port) = mentat.peer_port
        && port == 0
    {
        return Err("cluster mentat peer_port must be positive".to_string());
    }
    Ok(())
}

/// Validates a `ClusterSpec` against local interfaces and `/sys/class/infiniband`.
pub fn validate_cluster_spec(cluster: &ClusterSpec, ifaces: &[Interface]) -> Result<(), String> {
    if let Some(ref mentat) = cluster.mentat {
        validate_mentat_cluster_spec(mentat)?;
        if cluster.peers.is_empty() {
            return Ok(());
        }
    }

    if cluster.peers.len() < 2 || cluster.peers.len() > 16 {
        return Err(format!(
            "cluster peers count {} must be between 2 and 16",
            cluster.peers.len()
        ));
    }
    let rank = cluster.rank as usize;
    if rank >= cluster.peers.len() {
        return Err(format!(
            "cluster rank {} out of range for {} peers",
            cluster.rank,
            cluster.peers.len()
        ));
    }

    let mut parsed: Vec<SocketAddrV4> = Vec::with_capacity(cluster.peers.len());
    for peer in &cluster.peers {
        let addr = peer
            .parse::<SocketAddrV4>()
            .map_err(|_| format!("invalid cluster peer address `{peer}`"))?;
        if !(29500..=29599).contains(&addr.port()) {
            return Err(format!(
                "cluster peer `{peer}` port must be in 29500..=29599"
            ));
        }
        parsed.push(addr);
    }

    let self_ip = *parsed[rank].ip();
    if self_ip.is_loopback() {
        for peer in &parsed {
            if !peer.ip().is_loopback() {
                return Err(format!(
                    "cluster peer `{peer}` must be loopback when peers[rank] is loopback"
                ));
            }
        }
    } else {
        let matched_net = ifaces
            .iter()
            .flat_map(|iface| iface.addrs.iter().copied())
            .find(|&(local_ip, prefix)| local_ip == self_ip && prefix < 32);
        let Some((local_ip, prefix)) = matched_net else {
            return Err(format!(
                "cluster peers[rank] IP `{self_ip}` is not an address on any local interface"
            ));
        };
        for peer in &parsed {
            if !ipv4_in_cidr(*peer.ip(), local_ip, prefix) {
                return Err(format!(
                    "cluster peer `{peer}` lies outside local interface network {local_ip}/{prefix}"
                ));
            }
        }
    }

    for verb in &cluster.verbs {
        if !is_valid_verb_name(verb) {
            return Err(format!("invalid cluster verbs device `{verb}`"));
        }
        if !Path::new("/sys/class/infiniband").join(verb).exists() {
            return Err(format!(
                "cluster verbs device `/sys/class/infiniband/{verb}` does not exist"
            ));
        }
    }

    Ok(())
}
