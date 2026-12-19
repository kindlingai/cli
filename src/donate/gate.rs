use super::*;
/// Process-independent donation limits from [`DesiredDonate`].
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct GateSpec {
    pub pct: u8,
    #[serde(default)]
    pub hours: Option<DonateHours>,
}

impl From<&DesiredDonate> for GateSpec {
    fn from(d: &DesiredDonate) -> Self {
        Self {
            pct: d.pct,
            hours: d.hours.clone(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GateVerdict {
    /// Every condition holds: the encoder may run. Finish with [`DonateGate::commit_allow`].
    Allow,
    /// Not allowed. Gate state and busy file already set.
    Hold,
    /// Paused past `paused_kill_after`: stop it (state assumes stopped).
    Stop,
}

struct GateState {
    spec: Option<GateSpec>,
    /// Bumped by `apply`/`disable` so in-flight evaluations notice.
    epoch: u64,
    state: DonateState,
    active_s_total: u64,
    last_persisted_total_s: i64,
    hour_key: i64,
    active_s_in_hour: u64,
    last_active_tick_s: Option<i64>,
    encoding_since_listen_s: u64,
    listen_passed: bool,
    gpu_blocked_until_s: Option<i64>,
    paused_since_s: Option<i64>,
    allowed_at_s: i64,
    no_gpu_probe: bool,
    unsupported: bool,
    error_halted: bool,
    restart_not_before_s: Option<i64>,
}

/// Decides when donation may run. docs/internals.md#donate-gate
pub struct DonateGate {
    dir: PathBuf,
    probe: MachineProbe,
    supervisor: Arc<dyn DonateSupervisorView>,
    idle: Arc<dyn DonateIdle>,
    gpu_probe: Arc<dyn GpuProbe>,
    memory_reader: Arc<dyn MemoryReader>,
    clock: Arc<dyn DonateClock>,
    timings: DonateTimings,
    active_flag: AtomicBool,
    proxy_busy_signal: AtomicBool,
    wake: Notify,
    interrupt_tx: watch::Sender<u64>,
    inner: Mutex<GateState>,
}

impl DonateGate {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        dir: PathBuf,
        probe: MachineProbe,
        supervisor: Arc<dyn DonateSupervisorView>,
        idle: Arc<dyn DonateIdle>,
        gpu_probe: Arc<dyn GpuProbe>,
        memory_reader: Arc<dyn MemoryReader>,
        clock: Arc<dyn DonateClock>,
        timings: DonateTimings,
    ) -> Self {
        let state = GateState {
            spec: None,
            epoch: 0,
            state: DonateState::Off,
            active_s_total: read_persisted_total(&dir),
            last_persisted_total_s: clock.now_unix_s(),
            hour_key: clock.local_hour_key(),
            active_s_in_hour: 0,
            last_active_tick_s: None,
            encoding_since_listen_s: 0,
            listen_passed: false,
            gpu_blocked_until_s: None,
            paused_since_s: None,
            allowed_at_s: 0,
            no_gpu_probe: false,
            unsupported: false,
            error_halted: false,
            restart_not_before_s: None,
        };
        let (interrupt_tx, _) = watch::channel(0u64);
        Self {
            dir,
            probe,
            supervisor,
            idle,
            gpu_probe,
            memory_reader,
            clock,
            timings,
            active_flag: AtomicBool::new(false),
            proxy_busy_signal: AtomicBool::new(false),
            wake: Notify::new(),
            interrupt_tx,
            inner: Mutex::new(state),
        }
    }

    pub fn busy_file(&self) -> PathBuf {
        self.dir.join("busy")
    }

    /// Notified whenever the spec changes or request traffic arrives.
    pub fn wake(&self) -> &Notify {
        &self.wake
    }

    pub async fn state(&self) -> DonateState {
        self.inner.lock().await.state
    }

    pub async fn active_s_total(&self) -> u64 {
        self.inner.lock().await.active_s_total
    }

    pub async fn spec(&self) -> Option<GateSpec> {
        self.inner.lock().await.spec.clone()
    }

    fn signal_interrupt(&self) {
        self.interrupt_tx.send_modify(|v| *v = v.wrapping_add(1));
        self.wake.notify_one();
    }

    /// Whether request traffic arrived since the last evaluation.
    pub fn is_busy_signalled(&self) -> bool {
        self.proxy_busy_signal.load(Ordering::SeqCst)
    }

    /// Creates `busy` if donating. Call BEFORE `idle.begin()`.
    pub fn mark_busy(&self) {
        if !self.active_flag.load(Ordering::SeqCst) {
            return;
        }
        self.proxy_busy_signal.store(true, Ordering::SeqCst);
        self.ensure_busy_file();
        self.signal_interrupt();
    }

    pub fn set_active(&self, active: bool) {
        self.active_flag.store(active, Ordering::SeqCst);
    }

    pub fn ensure_busy_file(&self) {
        let busy = self.busy_file();
        if let Some(parent) = busy.parent() {
            let _ = fs::create_dir_all(parent);
        }
        let _ = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&busy);
    }

    pub fn remove_busy_file(&self) {
        let _ = fs::remove_file(self.busy_file());
    }

    /// New spec (`None`: off). Clears sticky failures and backoff.
    pub async fn apply(&self, spec: Option<GateSpec>) {
        let mut st = self.inner.lock().await;
        self.set_active(spec.is_some());
        st.epoch += 1;
        st.error_halted = false;
        st.unsupported = false;
        st.restart_not_before_s = None;
        if spec.is_none() {
            st.no_gpu_probe = false;
            st.gpu_blocked_until_s = None;
            st.listen_passed = false;
            st.encoding_since_listen_s = 0;
            st.last_active_tick_s = None;
            st.paused_since_s = None;
            st.state = DonateState::Off;
        } else if matches!(
            st.state,
            DonateState::Off | DonateState::Error | DonateState::Unsupported
        ) {
            st.state = DonateState::Waiting;
        }
        st.spec = spec;
        drop(st);
        self.signal_interrupt();
    }

    /// [`Self::apply`] unless the spec is unchanged.
    pub async fn set_spec(&self, spec: Option<GateSpec>) {
        if self.inner.lock().await.spec != spec {
            self.apply(spec).await;
        }
    }

    /// Turns the gate off without resetting the GPU-listen state.
    pub async fn disable(&self) {
        let mut st = self.inner.lock().await;
        self.set_active(false);
        st.epoch += 1;
        st.spec = None;
        st.state = DonateState::Off;
    }

    /// Forces a fresh GPU listen before the next `Allow`.
    pub async fn rearm(&self) {
        let mut st = self.inner.lock().await;
        st.listen_passed = false;
        st.encoding_since_listen_s = 0;
        st.last_active_tick_s = None;
    }

    /// The encoder could not run: wait (optionally for `restart_backoff` first).
    pub async fn fail(&self, backoff: bool) {
        let mut st = self.inner.lock().await;
        if backoff {
            st.restart_not_before_s =
                Some(self.clock.now_unix_s() + self.timings.restart_backoff.as_secs() as i64);
        }
        st.state = if st.spec.is_some() {
            DonateState::Waiting
        } else {
            DonateState::Off
        };
    }

    /// Sticky `Error` until the spec changes.
    pub async fn halt(&self) {
        let mut st = self.inner.lock().await;
        st.error_halted = true;
        st.state = DonateState::Error;
    }

    /// Sticky `Unsupported` until the spec changes.
    pub async fn mark_unsupported(&self) {
        let mut st = self.inner.lock().await;
        st.unsupported = true;
        st.state = DonateState::Unsupported;
    }

    pub async fn persist_total(&self) {
        let st = self.inner.lock().await;
        let _ = persist_total(&self.dir, st.active_s_total);
    }

    /// Records an unpaused encoder. Caller removes busy first.
    pub async fn commit_allow(&self) {
        let mut st = self.inner.lock().await;
        st.paused_since_s = None;
        st.state = DonateState::Encoding;
        st.last_active_tick_s = Some(st.allowed_at_s);
    }

    /// One evaluation for external encoders: docs/internals.md#donate-gate
    pub async fn tick(&self, shutdown: &mut watch::Receiver<bool>) -> DonateState {
        let running = matches!(
            self.state().await,
            DonateState::Encoding | DonateState::Paused
        );
        if self.evaluate(running, shutdown).await == GateVerdict::Allow {
            if self.is_busy_signalled() {
                self.ensure_busy_file();
            } else {
                self.remove_busy_file();
                self.commit_allow().await;
            }
        }
        self.state().await
    }

    /// One full gate check. `running` drives accrual and `Paused`/`Waiting`.
    pub async fn evaluate(
        &self,
        running: bool,
        shutdown: &mut watch::Receiver<bool>,
    ) -> GateVerdict {
        let now_s = self.clock.now_unix_s();
        let cur_hour_key = self.clock.local_hour_key();
        let cur_minute = self.clock.local_minute_of_day();

        let (epoch, spec, need_listen) = {
            let mut st = self.inner.lock().await;
            let Some(spec) = st.spec.clone() else {
                return GateVerdict::Hold;
            };
            let epoch = st.epoch;

            // Reset hourly budget on clock hour rollover.
            if st.hour_key != cur_hour_key {
                st.hour_key = cur_hour_key;
                st.active_s_in_hour = 0;
            }

            // Check if proxy marked busy since last tick.
            let proxy_hit = self.proxy_busy_signal.swap(false, Ordering::SeqCst);
            let busy_exists = self.busy_file().exists();

            // Accrue active time if running and unpaused.
            if running && st.state == DonateState::Encoding && !proxy_hit && !busy_exists {
                if let Some(prev) = st.last_active_tick_s {
                    let delta = (now_s - prev).max(0) as u64;
                    st.active_s_total = st.active_s_total.saturating_add(delta);
                    st.active_s_in_hour = st.active_s_in_hour.saturating_add(delta);
                    st.encoding_since_listen_s = st.encoding_since_listen_s.saturating_add(delta);
                }
                st.last_active_tick_s = Some(now_s);
                if now_s - st.last_persisted_total_s
                    >= self.timings.total_persist_interval.as_secs() as i64
                {
                    let _ = persist_total(&self.dir, st.active_s_total);
                    st.last_persisted_total_s = now_s;
                }
            } else if proxy_hit && st.state == DonateState::Encoding {
                st.last_active_tick_s = None;
                st.listen_passed = false;
                st.paused_since_s.get_or_insert(now_s);
                st.state = DonateState::Paused;
            }

            // Sticky states that never allow until the spec changes.
            if st.unsupported {
                self.ensure_busy_file();
                st.state = DonateState::Unsupported;
                return GateVerdict::Hold;
            }
            if st.no_gpu_probe {
                self.ensure_busy_file();
                st.state = DonateState::NoGpuProbe;
                return GateVerdict::Hold;
            }
            if st.error_halted {
                self.ensure_busy_file();
                st.state = DonateState::Error;
                return GateVerdict::Hold;
            }

            // Check preconditions 1..4.
            let blocked = if let Err(reason) = self
                .evaluate_preconditions(&spec, cur_minute, st.active_s_in_hour)
                .await
            {
                Some(reason)
            } else if let Some(until) = st.gpu_blocked_until_s
                && now_s < until
            {
                Some(BlockReason::GpuBusy)
            } else if let Some(until) = st.restart_not_before_s
                && now_s < until
            {
                Some(BlockReason::Backoff)
            } else {
                None
            };

            if let Some(reason) = blocked {
                self.ensure_busy_file();
                st.last_active_tick_s = None;
                st.listen_passed = false;

                let mut stop = false;
                if running {
                    let since = *st.paused_since_s.get_or_insert(now_s);
                    stop = now_s - since >= self.timings.paused_kill_after.as_secs() as i64;
                }
                let running = running && !stop;

                st.state = match reason {
                    BlockReason::DutyCycle => DonateState::Resting,
                    BlockReason::GpuBusy => DonateState::Paused,
                    BlockReason::Hours
                    | BlockReason::Idle
                    | BlockReason::Memory
                    | BlockReason::Backoff => {
                        if running {
                            DonateState::Paused
                        } else {
                            DonateState::Waiting
                        }
                    }
                };
                return if stop {
                    GateVerdict::Stop
                } else {
                    GateVerdict::Hold
                };
            }

            st.gpu_blocked_until_s = None;
            let need_listen = !st.listen_passed
                || st.state != DonateState::Encoding
                || st.encoding_since_listen_s >= self.timings.listen_every.as_secs();
            (epoch, spec, need_listen)
        };

        // Listen unlocked, so GPU probing never stalls requests.
        if need_listen {
            {
                let mut st = self.inner.lock().await;
                self.ensure_busy_file();
                st.last_active_tick_s = None;
                if running {
                    st.paused_since_s.get_or_insert(now_s);
                    st.state = DonateState::Paused;
                }
            }

            match self.run_gpu_listen(epoch, shutdown).await {
                ListenOutcome::Ok => {
                    let mut st = self.inner.lock().await;
                    if st.epoch != epoch {
                        return GateVerdict::Hold;
                    }
                    st.listen_passed = true;
                    st.encoding_since_listen_s = 0;
                    st.gpu_blocked_until_s = None;
                }
                ListenOutcome::Busy => {
                    let mut st = self.inner.lock().await;
                    self.ensure_busy_file();
                    st.gpu_blocked_until_s =
                        Some(self.clock.now_unix_s() + self.timings.idle_window.as_secs() as i64);
                    st.listen_passed = false;
                    st.state = DonateState::Paused;
                    return GateVerdict::Hold;
                }
                ListenOutcome::NoProbe => {
                    let mut st = self.inner.lock().await;
                    self.ensure_busy_file();
                    st.no_gpu_probe = true;
                    st.listen_passed = false;
                    st.state = DonateState::NoGpuProbe;
                    return GateVerdict::Hold;
                }
                ListenOutcome::Aborted => {
                    self.ensure_busy_file();
                    return GateVerdict::Hold;
                }
            }
        }

        // Re-check preconditions right before allowing.
        let (now_after_listen, minute_after_listen, active_in_hour_after) = {
            let st = self.inner.lock().await;
            if st.epoch != epoch {
                return GateVerdict::Hold;
            }
            (
                self.clock.now_unix_s(),
                self.clock.local_minute_of_day(),
                st.active_s_in_hour,
            )
        };
        if self.is_busy_signalled()
            || self
                .evaluate_preconditions(&spec, minute_after_listen, active_in_hour_after)
                .await
                .is_err()
        {
            self.ensure_busy_file();
            return GateVerdict::Hold;
        }
        self.inner.lock().await.allowed_at_s = now_after_listen;
        GateVerdict::Allow
    }

    async fn evaluate_preconditions(
        &self,
        spec: &GateSpec,
        minute_of_day: u16,
        active_s_in_hour: u64,
    ) -> Result<(), BlockReason> {
        // 1. Local-time hours window
        if let Some(hours) = &spec.hours
            && !is_within_hours(hours, minute_of_day)
        {
            return Err(BlockReason::Hours);
        }

        // 2. Idle window + no Fetching/Loading/Armed or active cluster instance
        if !self.idle.is_idle_for(self.timings.idle_window) {
            return Err(BlockReason::Idle);
        }
        let snap = self.supervisor.snapshot().await;
        if snap.has_blocking_instance {
            return Err(BlockReason::Idle);
        }

        // 3. Duty cycle
        let limit_s = u64::from(spec.pct.min(100)) * 36;
        if active_s_in_hour >= limit_s {
            return Err(BlockReason::DutyCycle);
        }

        // 4. Active + DONATE_BUDGET + headroom <= device memory.
        let eff_headroom = effective_headroom_bytes(snap.headroom_bytes, &self.probe);
        let needed_total = snap
            .active_budget_sum
            .saturating_add(DONATE_BUDGET)
            .saturating_add(eff_headroom);
        if needed_total > snap.total_memory_bytes {
            return Err(BlockReason::Memory);
        }
        // Host available memory must cover DONATE_BUDGET too.
        if self.memory_reader.host_available_bytes() < DONATE_BUDGET {
            return Err(BlockReason::Memory);
        }

        Ok(())
    }

    async fn run_gpu_listen(
        &self,
        epoch: u64,
        shutdown: &mut watch::Receiver<bool>,
    ) -> ListenOutcome {
        if !self
            .sleep_interruptible(self.timings.listen_settle, shutdown)
            .await
        {
            return ListenOutcome::Aborted;
        }
        if self.listen_should_abort(epoch).await {
            return ListenOutcome::Aborted;
        }

        for i in 0..LISTEN_SAMPLES {
            let sample = self
                .gpu_probe
                .utilization(&self.probe.inventory.backend)
                .await;
            match sample {
                None => return ListenOutcome::NoProbe,
                Some(pct) if pct >= GPU_IDLE_PCT => return ListenOutcome::Busy,
                Some(_) => {}
            }
            if i + 1 < LISTEN_SAMPLES {
                if !self
                    .sleep_interruptible(self.timings.listen_sample_gap, shutdown)
                    .await
                {
                    return ListenOutcome::Aborted;
                }
                if self.listen_should_abort(epoch).await {
                    return ListenOutcome::Aborted;
                }
            }
        }
        ListenOutcome::Ok
    }

    async fn listen_should_abort(&self, epoch: u64) -> bool {
        self.is_busy_signalled() || self.inner.lock().await.epoch != epoch
    }

    async fn sleep_interruptible(
        &self,
        dur: Duration,
        shutdown: &mut watch::Receiver<bool>,
    ) -> bool {
        if dur.is_zero() {
            return !*shutdown.borrow();
        }
        let mut interrupt_rx = self.interrupt_tx.subscribe();
        tokio::select! {
            _ = tokio::time::sleep(dur) => !*shutdown.borrow(),
            _ = interrupt_rx.changed() => false,
            _ = shutdown.changed() => false,
        }
    }
}
