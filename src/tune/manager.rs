use super::*;
impl TuneManager {
    pub fn new(supervisor: Arc<Supervisor>, client: Client, portal_url: String) -> Arc<Self> {
        Arc::new(Self {
            supervisor,
            client,
            portal_url,
            state: Mutex::new(TuneManagerState::default()),
        })
    }

    pub async fn report(&self) -> Option<TuneReport> {
        let mut st = self.state.lock().await;
        st.reap_finished();
        st.report.clone()
    }

    pub async fn is_active(&self) -> bool {
        let mut st = self.state.lock().await;
        st.reap_finished();
        st.active.is_some()
    }

    pub async fn apply_desired(self: &Arc<Self>, desired_tune: Option<DesiredTuneJob>) {
        // New run_id: cancel and await old outside the lock.
        let prev_to_await: Option<JoinHandle<()>> = {
            let mut st = self.state.lock().await;
            st.reap_finished();
            match (&desired_tune, st.active.as_ref()) {
                (None, Some(act)) => {
                    let _ = act.cancel_tx.send(true);
                    None
                }
                (Some(job), Some(act)) if act.run_id == job.run_id => {
                    // Already running this run_id.
                    return;
                }
                (Some(_), Some(_)) => {
                    if let Some(old) = st.active.take() {
                        let _ = old.cancel_tx.send(true);
                        st.mark_completed(&old.run_id);
                        Some(old.task)
                    } else {
                        None
                    }
                }
                (Some(_), None) | (None, None) => None,
            }
        };

        if let Some(handle) = prev_to_await {
            let _ = handle.await;
        }

        let Some(job) = desired_tune else {
            return;
        };

        let mut st = self.state.lock().await;
        st.reap_finished();
        if st.is_completed(&job.run_id) {
            return;
        }
        if st.active.as_ref().is_some_and(|a| a.run_id == job.run_id) {
            return;
        }

        let run_id = job.run_id.clone();
        let (cancel_tx, cancel_rx) = watch::channel(false);
        st.report = Some(TuneReport {
            run_id: run_id.clone(),
            status: "queued".to_string(),
        });

        let mgr = Arc::clone(self);
        let cancel_tx_for_ws = cancel_tx.clone();
        let task = tokio::spawn(async move {
            mgr.run_job(job, cancel_tx_for_ws, cancel_rx).await;
        });

        st.active = Some(ActiveTune {
            run_id,
            cancel_tx,
            task,
        });
    }

    pub async fn stop(&self) {
        let handle = {
            let mut st = self.state.lock().await;
            if let Some(act) = st.active.take() {
                let _ = act.cancel_tx.send(true);
                st.mark_completed(&act.run_id);
                Some(act.task)
            } else {
                st.report = None;
                None
            }
        };
        if let Some(h) = handle {
            let _ = tokio::time::timeout(TUNE_CANCEL_GRACE + Duration::from_secs(5), h).await;
        }
    }

    async fn set_status(&self, run_id: &str, status: &str) {
        let mut st = self.state.lock().await;
        if let Some(ref mut rep) = st.report
            && rep.run_id == run_id
        {
            rep.status = status.to_string();
        }
    }

    async fn finish_run_tracking(&self, run_id: &str) {
        let mut st = self.state.lock().await;
        st.mark_completed(run_id);
    }

    async fn run_job(
        self: Arc<Self>,
        job: DesiredTuneJob,
        cancel_tx: watch::Sender<bool>,
        mut cancel_rx: watch::Receiver<bool>,
    ) {
        let started_at = Instant::now();
        let run_id = job.run_id.clone();
        let paths = self.supervisor.paths().clone();

        let Some(token) = read_trimmed_secret(&paths.token_file()) else {
            eprintln!("kindling: tune {run_id}: machine token missing; aborting");
            self.finish_run_tracking(&run_id).await;
            return;
        };

        let finish_url = tune_http_url(&self.portal_url, &job.finish_path);
        let ws_url = tune_ws_url(&self.portal_url, &job.ws_path);

        // Validate the whole job before touching disk or GPU.
        if let Err(err) = validate_tune_job(&job) {
            eprintln!("kindling: tune {run_id} rejected: {err}");
            let payload = FinishPayload {
                status: "failed".to_string(),
                verdict: None,
                primary_gain_pct: None,
                scorecard: None,
                wins: None,
                pending_gates: None,
                guard_stats: None,
                evaluated_trials: 0,
                skipped_trials: 0,
                base_hash: None,
                schema_hash: None,
                chip: None,
                overlay_toml: None,
                overlay_json: None,
                duration_s: started_at.elapsed().as_secs(),
                error_message: Some(err.clone()),
            };
            if let Some(ref url) = finish_url {
                let _ = post_finish_retrying(&self.client, url, &token, &payload).await;
            }
            self.finish_run_tracking(&run_id).await;
            self.supervisor.sync_wake.notify_one();
            return;
        }

        let validated = match validate_recipe(&job.recipe_toml) {
            Ok(v) => v,
            Err(err) => {
                let msg = format!("invalid recipe_toml: {err}");
                eprintln!("kindling: tune {run_id}: {msg}");
                self.report_early_failure(&run_id, finish_url.as_deref(), &token, started_at, msg)
                    .await;
                return;
            }
        };

        if let Err(err) = validate_profile_choice(job.profile.as_deref(), &validated) {
            let msg = format!("invalid profile: {err}");
            eprintln!("kindling: tune {run_id}: {msg}");
            self.report_early_failure(&run_id, finish_url.as_deref(), &token, started_at, msg)
                .await;
            return;
        }
        if let Some(ref knobs) = job.knobs
            && let Err(err) = validate_knobs(knobs)
        {
            let msg = format!("invalid knobs: {err}");
            eprintln!("kindling: tune {run_id}: {msg}");
            self.report_early_failure(&run_id, finish_url.as_deref(), &token, started_at, msg)
                .await;
            return;
        }

        let tune_dir = paths.tune_run_dir(&run_id);
        let recipe_path = paths.tune_recipe_file(&run_id);
        let overlay_path = paths.tune_overlay_file(&run_id);
        let journal_path = paths.tune_journal_file(&run_id);
        let log_path = paths.tune_log_file(&run_id);

        if let Err(err) = write_atomic(&recipe_path, job.recipe_toml.as_bytes(), false) {
            let msg = format!("failed to write tune recipe.toml: {err}");
            eprintln!("kindling: tune {run_id}: {msg}");
            self.report_early_failure(&run_id, finish_url.as_deref(), &token, started_at, msg)
                .await;
            return;
        }
        let _ = fs::remove_file(&overlay_path);

        // Start outbound WS publisher to Portal's TuneHub.
        let (ws_tx, ws_rx) = mpsc::unbounded_channel::<WsOutCmd>();
        let ws_task = ws_url.map(|url| {
            tokio::spawn(run_tune_ws_publisher(
                url,
                token.clone(),
                ws_rx,
                cancel_tx.clone(),
            ))
        });

        // Optional GPU quiesce. Dropping the guard restores desired state.
        let mut quiesce_guard: Option<TuneQuiesceGuard> = if job.pause_running {
            let _ = ws_tx.send(WsOutCmd::Frame(
                json!({
                    "type": "status",
                    "status": "queued",
                    "detail": "Pausing running models to free GPU memory"
                })
                .to_string(),
            ));
            Some(self.supervisor.acquire_tune_quiesce().await)
        } else {
            None
        };

        // Check cancellation before preflight fetch.
        if *cancel_rx.borrow() {
            self.complete_job(
                &run_id,
                finish_url.as_deref(),
                &token,
                ws_tx,
                ws_task,
                &mut quiesce_guard,
                cancelled_payload(started_at, &TuneCollector::default()),
            )
            .await;
            return;
        }

        // Preflight weight fetch if weights aren't cached yet.
        let needs_fetch = if !validated.pinned_repos.is_empty() {
            !revisions_cached(&paths, &validated.pinned_repos)
        } else {
            !all_repos_cached(&paths, &validated.repos)
        };

        if needs_fetch {
            self.set_status(&run_id, "fetching").await;
            let _ = ws_tx.send(WsOutCmd::Frame(
                json!({
                    "type": "status",
                    "status": "fetching",
                    "detail": "Fetching model weights"
                })
                .to_string(),
            ));

            match self
                .run_preflight_fetch(
                    &tune_dir,
                    job.profile.as_deref(),
                    &log_path,
                    &ws_tx,
                    &mut cancel_rx,
                )
                .await
            {
                PreflightOutcome::Ok => {
                    self.supervisor.refresh_weights().await;
                }
                PreflightOutcome::Cancelled => {
                    self.complete_job(
                        &run_id,
                        finish_url.as_deref(),
                        &token,
                        ws_tx,
                        ws_task,
                        &mut quiesce_guard,
                        cancelled_payload(started_at, &TuneCollector::default()),
                    )
                    .await;
                    return;
                }
                PreflightOutcome::Failed(err_msg) => {
                    eprintln!("kindling: tune {run_id}: weight fetch failed: {err_msg}");
                    let payload = FinishPayload {
                        status: "failed".to_string(),
                        verdict: None,
                        primary_gain_pct: None,
                        scorecard: None,
                        wins: None,
                        pending_gates: None,
                        guard_stats: None,
                        evaluated_trials: 0,
                        skipped_trials: 0,
                        base_hash: None,
                        schema_hash: None,
                        chip: None,
                        overlay_toml: None,
                        overlay_json: None,
                        duration_s: started_at.elapsed().as_secs(),
                        error_message: Some(err_msg),
                    };
                    self.complete_job(
                        &run_id,
                        finish_url.as_deref(),
                        &token,
                        ws_tx,
                        ws_task,
                        &mut quiesce_guard,
                        payload,
                    )
                    .await;
                    return;
                }
            }
        }

        if *cancel_rx.borrow() {
            self.complete_job(
                &run_id,
                finish_url.as_deref(),
                &token,
                ws_tx,
                ws_task,
                &mut quiesce_guard,
                cancelled_payload(started_at, &TuneCollector::default()),
            )
            .await;
            return;
        }

        // Spawn `tesserax tune`.
        self.set_status(&run_id, "running").await;
        let _ = ws_tx.send(WsOutCmd::Frame(
            json!({
                "type": "status",
                "status": "running",
                "detail": "Running autotune"
            })
            .to_string(),
        ));

        let mut cmd = build_tune_command(
            self.supervisor.tesserax_bin(),
            &paths,
            &tune_dir,
            &overlay_path,
            &journal_path,
            &job,
        );
        cmd.stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(err) => {
                let msg = format!("failed to spawn tesserax tune: {err}");
                eprintln!("kindling: tune {run_id}: {msg}");
                let payload = FinishPayload {
                    status: "failed".to_string(),
                    verdict: None,
                    primary_gain_pct: None,
                    scorecard: None,
                    wins: None,
                    pending_gates: None,
                    guard_stats: None,
                    evaluated_trials: 0,
                    skipped_trials: 0,
                    base_hash: None,
                    schema_hash: None,
                    chip: None,
                    overlay_toml: None,
                    overlay_json: None,
                    duration_s: started_at.elapsed().as_secs(),
                    error_message: Some(msg),
                };
                self.complete_job(
                    &run_id,
                    finish_url.as_deref(),
                    &token,
                    ws_tx,
                    ws_task,
                    &mut quiesce_guard,
                    payload,
                )
                .await;
                return;
            }
        };

        let stdout = child.stdout.take();
        let stderr = child.stderr.take();

        let stderr_log = open_truncated_log(&log_path).ok().map(|(_, e)| e);
        let stderr_task = stderr.map(|err_pipe| spawn_stderr_collector(err_pipe, stderr_log));

        let mut collector = TuneCollector::default();
        let mut seq: u64 = 0;
        let mut cancelled = false;
        let mut kill_deadline: Option<TokioInstant> = None;

        if let Some(out_pipe) = stdout {
            let mut lines = BufReader::new(out_pipe).lines();
            loop {
                tokio::select! {
                    line_res = lines.next_line() => {
                        match line_res {
                            Ok(Some(line)) => {
                                let trimmed = line.trim();
                                if trimmed.is_empty() {
                                    continue;
                                }
                                if let Some((kind, ts_ms, data)) = parse_tune_event_line(trimmed) {
                                    seq += 1;
                                    collector.observe(&kind, &data);
                                    if kind == "phase"
                                        && data.get("name").and_then(Value::as_str) == Some("final")
                                    {
                                        self.set_status(&run_id, "verifying").await;
                                    }
                                    let frame = json!({
                                        "type": "event",
                                        "seq": seq,
                                        "ts_ms": ts_ms,
                                        "kind": kind,
                                        "data": data,
                                    })
                                    .to_string();
                                    let _ = ws_tx.send(WsOutCmd::Frame(frame));
                                }
                            }
                            Ok(None) | Err(_) => break,
                        }
                    }
                    changed = cancel_rx.changed(), if !cancelled => {
                        if changed.is_ok() && *cancel_rx.borrow() {
                            cancelled = true;
                            if let Some(pid) = child.id() {
                                terminate_pid(pid);
                            }
                            kill_deadline = Some(TokioInstant::now() + TUNE_CANCEL_GRACE);
                        }
                    }
                    _ = async {
                        match kill_deadline {
                            Some(deadline) => tokio::time::sleep_until(deadline).await,
                            None => std::future::pending::<()>().await,
                        }
                    } => {
                        if let Some(pid) = child.id() {
                            kill_pid(pid);
                        }
                        kill_deadline = None;
                    }
                }
            }
        }

        // Wait for process exit (honoring remaining cancel grace if cancelled).
        let exit_status = if let Some(deadline) = kill_deadline {
            let remaining = deadline.saturating_duration_since(TokioInstant::now());
            match tokio::time::timeout(remaining, child.wait()).await {
                Ok(res) => res.ok(),
                Err(_) => {
                    if let Some(pid) = child.id() {
                        kill_pid(pid);
                    }
                    child.wait().await.ok()
                }
            }
        } else {
            tokio::select! {
                res = child.wait() => res.ok(),
                changed = cancel_rx.changed(), if !cancelled => {
                    if changed.is_ok() && *cancel_rx.borrow() {
                        cancelled = true;
                        if let Some(pid) = child.id() {
                            terminate_pid(pid);
                        }
                        match tokio::time::timeout(TUNE_CANCEL_GRACE, child.wait()).await {
                            Ok(res) => res.ok(),
                            Err(_) => {
                                if let Some(pid) = child.id() {
                                    kill_pid(pid);
                                }
                                child.wait().await.ok()
                            }
                        }
                    } else {
                        child.wait().await.ok()
                    }
                }
            }
        };

        let stderr_tail = match stderr_task {
            Some(t) => t.await.unwrap_or_default(),
            None => String::new(),
        };

        let duration_s = started_at.elapsed().as_secs();
        let is_cancelled = cancelled || *cancel_rx.borrow() || collector.saw_cancelled;
        if is_cancelled && !collector.saw_cancelled {
            seq += 1;
            let frame = json!({
                "type": "event",
                "seq": seq,
                "ts_ms": now_epoch_ms(),
                "kind": "cancelled",
                "data": {
                    "evaluated": collector.evaluated_trials,
                    "skipped": collector.skipped_trials,
                    "verdict": "cancelled",
                    "final_verdict": "cancelled",
                },
            })
            .to_string();
            let _ = ws_tx.send(WsOutCmd::Frame(frame));
        }
        let payload = if is_cancelled {
            cancelled_payload(started_at, &collector)
        } else if exit_status.is_some_and(|s| s.success()) {
            let overlay_toml =
                read_non_empty_file(&overlay_path).or_else(|| collector.saved_text.clone());
            FinishPayload {
                status: "completed".to_string(),
                verdict: collector.verdict.clone(),
                primary_gain_pct: collector.primary_gain_pct(),
                scorecard: collector.scorecard.clone(),
                wins: collector.wins_value(),
                pending_gates: collector.pending_gates_value(),
                guard_stats: collector.guard_stats_value(),
                evaluated_trials: collector.evaluated_trials,
                skipped_trials: collector.skipped_trials,
                base_hash: collector.base_hash.clone(),
                schema_hash: collector.schema_hash.clone(),
                chip: collector.chip.clone(),
                overlay_toml,
                overlay_json: collector.overlay_json.clone(),
                duration_s,
                error_message: None,
            }
        } else {
            let code_desc = match exit_status {
                Some(s) => format!("tesserax tune exited with {s}"),
                None => "tesserax tune failed to exit cleanly".to_string(),
            };
            let snippet = stderr_tail.trim();
            let err_msg = if snippet.is_empty() {
                code_desc
            } else {
                let tail: String = snippet.chars().take(500).collect();
                format!("{code_desc}: {tail}")
            };
            FinishPayload {
                status: "failed".to_string(),
                verdict: collector.verdict.clone(),
                primary_gain_pct: collector.primary_gain_pct(),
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
                duration_s,
                error_message: Some(err_msg),
            }
        };

        self.complete_job(
            &run_id,
            finish_url.as_deref(),
            &token,
            ws_tx,
            ws_task,
            &mut quiesce_guard,
            payload,
        )
        .await;
    }

    async fn report_early_failure(
        &self,
        run_id: &str,
        finish_url: Option<&str>,
        token: &str,
        started_at: Instant,
        error_message: String,
    ) {
        let payload = FinishPayload {
            status: "failed".to_string(),
            verdict: None,
            primary_gain_pct: None,
            scorecard: None,
            wins: None,
            pending_gates: None,
            guard_stats: None,
            evaluated_trials: 0,
            skipped_trials: 0,
            base_hash: None,
            schema_hash: None,
            chip: None,
            overlay_toml: None,
            overlay_json: None,
            duration_s: started_at.elapsed().as_secs(),
            error_message: Some(error_message),
        };
        if let Some(url) = finish_url {
            let _ = post_finish_retrying(&self.client, url, token, &payload).await;
        }
        self.finish_run_tracking(run_id).await;
        self.supervisor.sync_wake.notify_one();
    }

    #[allow(clippy::too_many_arguments)]
    async fn complete_job(
        &self,
        run_id: &str,
        finish_url: Option<&str>,
        token: &str,
        ws_tx: mpsc::UnboundedSender<WsOutCmd>,
        ws_task: Option<JoinHandle<()>>,
        quiesce_guard: &mut Option<TuneQuiesceGuard>,
        payload: FinishPayload,
    ) {
        let auto_applied = match finish_url {
            Some(url) => post_finish_retrying(&self.client, url, token, &payload).await,
            None => false,
        };

        let finished_frame = json!({
            "type": "finished",
            "status": payload.status,
            "verdict": payload.verdict,
            "auto_applied": auto_applied,
            "error": payload.error_message,
        })
        .to_string();
        let _ = ws_tx.send(WsOutCmd::Finish(finished_frame));
        drop(ws_tx);
        if let Some(task) = ws_task {
            let _ = tokio::time::timeout(WS_FLUSH_TIMEOUT, task).await;
        }

        self.finish_run_tracking(run_id).await;

        if let Some(guard) = quiesce_guard.take() {
            guard.release().await;
        }

        // Sync now to pull the auto-applied recipe_toml.
        self.supervisor.sync_wake.notify_one();
    }

    async fn run_preflight_fetch(
        &self,
        tune_dir: &Path,
        profile: Option<&str>,
        log_path: &Path,
        ws_tx: &mpsc::UnboundedSender<WsOutCmd>,
        cancel_rx: &mut watch::Receiver<bool>,
    ) -> PreflightOutcome {
        let paths = self.supervisor.paths();
        let p2p = P2pEnv::from_desired_settings(&self.supervisor.settings().await);
        let mut cmd = Command::new(self.supervisor.tesserax_bin());
        apply_tesserax_env(&mut cmd, paths, None, None, p2p);
        append_recipe_args(&mut cmd, tune_dir, profile);
        cmd.arg("fetch");
        cmd.stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(err) => return PreflightOutcome::Failed(format!("failed to spawn fetch: {err}")),
        };

        let log_files = open_truncated_log(log_path).ok();
        let (stdout_log, stderr_log) = match log_files {
            Some((o, e)) => (Some(o), Some(e)),
            None => (None, None),
        };

        let (line_tx, mut line_rx) = mpsc::channel::<String>(64);
        let mut stdout_task = child
            .stdout
            .take()
            .map(|out| spawn_fetch_line_reader(out, stdout_log, line_tx.clone()));
        let mut stderr_task = child
            .stderr
            .take()
            .map(|err| spawn_fetch_line_reader(err, stderr_log, line_tx.clone()));
        drop(line_tx);

        let mut live_totals: BTreeMap<String, u64> = BTreeMap::new();
        let mut live_dones: BTreeMap<String, u64> = BTreeMap::new();
        let mut lines_closed = false;

        let handle_line = |line: &str,
                           live_totals: &mut BTreeMap<String, u64>,
                           live_dones: &mut BTreeMap<String, u64>| {
            if let Some(sample) = parse_fetch_progress_line(line) {
                let key = sample.repo.unwrap_or_else(|| "__default__".to_string());
                live_totals.insert(key.clone(), sample.total);
                if let Some(d) = sample.done {
                    live_dones.insert(key, d);
                }
                let total: u64 = live_totals
                    .values()
                    .copied()
                    .fold(0u64, u64::saturating_add);
                let done: u64 = live_dones.values().copied().fold(0u64, u64::saturating_add);
                let frame = json!({
                    "type": "fetch_progress",
                    "done": done,
                    "total": total,
                })
                .to_string();
                let _ = ws_tx.send(WsOutCmd::Frame(frame));
            }
        };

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
                        handle_line(&line, &mut live_totals, &mut live_dones);
                    }
                    return match status {
                        Ok(s) if s.success() => PreflightOutcome::Ok,
                        Ok(s) => PreflightOutcome::Failed(format!("tesserax fetch exited with {s}")),
                        Err(err) => PreflightOutcome::Failed(format!("tesserax fetch wait failed: {err}")),
                    };
                }
                maybe_line = line_rx.recv(), if !lines_closed => {
                    match maybe_line {
                        Some(line) => handle_line(&line, &mut live_totals, &mut live_dones),
                        None => lines_closed = true,
                    }
                }
                changed = cancel_rx.changed() => {
                    if changed.is_ok() && *cancel_rx.borrow() {
                        if let Some(pid) = child.id() {
                            terminate_pid(pid);
                        }
                        if tokio::time::timeout(TUNE_CANCEL_GRACE, child.wait()).await.is_err() {
                            if let Some(pid) = child.id() {
                                kill_pid(pid);
                            }
                            let _ = child.wait().await;
                        }
                        if let Some(t) = stdout_task.take() {
                            t.abort();
                        }
                        if let Some(t) = stderr_task.take() {
                            t.abort();
                        }
                        return PreflightOutcome::Cancelled;
                    }
                }
            }
        }
    }
}
