use super::*;
/// Low-memory threshold: docs/internals.md#guard-low-memory-watchdog
pub fn watchdog_threshold_bytes(headroom_bytes: u64, probe: Option<&MachineProbe>) -> u64 {
    let raw_half = headroom_bytes / 2;
    match probe {
        Some(p) if p.inventory.backend == "metal" => {
            // macOS keeps file cache and reserves non-Metal RAM already.
            let eff_half = effective_headroom_bytes(headroom_bytes, p) / 2;
            eff_half
                // 512 MiB floor. `raw_half` cap keeps headroom 0 off.
                .max(METAL_WATCHDOG_EMERGENCY_FLOOR_BYTES)
                .min(raw_half)
        }
        _ => raw_half,
    }
}

/// On sustained low memory, stop donation encoder first, then evict.
pub async fn run_watchdog(
    supervisor: Arc<Supervisor>,
    memory_reader: Arc<dyn MemoryReader>,
    probe: Option<MachineProbe>,
    donate: Option<Arc<DonateManager>>,
    shutdown: watch::Receiver<bool>,
) {
    run_watchdog_with_donate(
        supervisor,
        memory_reader,
        probe,
        donate,
        WATCHDOG_INTERVAL,
        shutdown,
    )
    .await;
}

pub async fn run_watchdog_with_interval(
    supervisor: Arc<Supervisor>,
    memory_reader: Arc<dyn MemoryReader>,
    probe: Option<MachineProbe>,
    interval: Duration,
    shutdown: watch::Receiver<bool>,
) {
    run_watchdog_with_donate(supervisor, memory_reader, probe, None, interval, shutdown).await;
}

pub async fn run_watchdog_with_donate(
    supervisor: Arc<Supervisor>,
    memory_reader: Arc<dyn MemoryReader>,
    probe: Option<MachineProbe>,
    donate: Option<Arc<DonateManager>>,
    interval: Duration,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut low_streak: u32 = 0;

    loop {
        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
        }
        if *shutdown.borrow() {
            break;
        }

        // Sampled every 2 s. 3 low samples act.
        let headroom = supervisor.settings().await.headroom_bytes;
        let threshold = watchdog_threshold_bytes(headroom, probe.as_ref());
        let avail = memory_reader.host_available_bytes();

        if avail < threshold {
            low_streak = low_streak.saturating_add(1);
            if low_streak >= WATCHDOG_SAMPLES {
                if let Some(ref donate_mgr) = donate
                    && donate_mgr.stop_for_low_memory().await
                {
                    eprintln!(
                        "kindling: watchdog stopped donation encoder for low_memory (avail={avail}, threshold={threshold}, headroom={headroom})"
                    );
                    low_streak = 0;
                    continue;
                }
                let evicted = supervisor.stop_newest(WATCHDOG_STOP_GRACE).await;
                if let Some(id) = evicted {
                    eprintln!(
                        "kindling: watchdog evicted {id} for low_memory (avail={avail}, threshold={threshold}, headroom={headroom})"
                    );
                    low_streak = 0;
                }
            }
        } else {
            low_streak = 0;
        }
    }
}

/// Parses the unified cgroup v2 path (`0::<path>`) from `/proc/self/cgroup` content.
pub fn parse_cgroup_v2_path(proc_self_cgroup: &str) -> Option<String> {
    for line in proc_self_cgroup.lines() {
        if let Some(rest) = line.strip_prefix("0::") {
            let trimmed = rest.trim().trim_start_matches('/');
            return Some(trimmed.to_string());
        }
    }
    None
}

/// OOM score, plus a cgroup for a limit. Returns cgroup.
#[cfg(target_os = "linux")]
pub(crate) fn apply_linux_isolation(
    instance_id: &str,
    pid: u32,
    memory_limit_bytes: Option<u64>,
    oom_score_adj: i32,
    install_mode: InstallMode,
) -> Option<PathBuf> {
    use std::sync::atomic::{AtomicBool, Ordering};

    static CGROUP_WARNED: AtomicBool = AtomicBool::new(false);

    // 1. Kernel OOM should kill this before system services.
    let oom_path = format!("/proc/{pid}/oom_score_adj");
    if let Err(err) = fs::write(&oom_path, oom_score_adj.to_string()) {
        eprintln!("kindling: warning: failed to write {oom_path}: {err}");
    }

    // 2. System mode: cgroup `memory.max` = limit + 2 GiB.
    let limit_bytes = memory_limit_bytes?;
    if install_mode != InstallMode::System {
        return None;
    }

    let proc_cgroup = match fs::read_to_string("/proc/self/cgroup") {
        Ok(s) => s,
        Err(err) => {
            if !CGROUP_WARNED.swap(true, Ordering::Relaxed) {
                eprintln!(
                    "kindling: cgroup v2 isolation unavailable (/proc/self/cgroup: {err}); continuing with admission and watchdog"
                );
            }
            return None;
        }
    };

    let Some(rel_path) = parse_cgroup_v2_path(&proc_cgroup) else {
        if !CGROUP_WARNED.swap(true, Ordering::Relaxed) {
            eprintln!(
                "kindling: cgroup v2 hierarchy not detected; continuing with admission and watchdog"
            );
        }
        return None;
    };

    let own_dir = if rel_path.is_empty() {
        PathBuf::from("/sys/fs/cgroup")
    } else {
        PathBuf::from("/sys/fs/cgroup").join(rel_path)
    };
    let subtree_control = own_dir.join("cgroup.subtree_control");

    let current_controllers = fs::read_to_string(&subtree_control).unwrap_or_default();
    if !current_controllers
        .split_whitespace()
        .any(|c| c == "memory")
        && let Err(err) = fs::write(&subtree_control, "+memory")
    {
        if !CGROUP_WARNED.swap(true, Ordering::Relaxed) {
            eprintln!(
                "kindling: {} not writable ({err}); continuing with admission and watchdog",
                subtree_control.display()
            );
        }
        return None;
    }

    let child_dir = own_dir.join(format!("instances-{instance_id}"));
    if let Err(err) = fs::create_dir_all(&child_dir) {
        if !CGROUP_WARNED.swap(true, Ordering::Relaxed) {
            eprintln!(
                "kindling: failed to create cgroup {} ({err}); continuing with admission and watchdog",
                child_dir.display()
            );
        }
        return None;
    }

    let limit = limit_bytes.saturating_add(kindling_core::guard::CGROUP_EXTRA_BYTES);
    if let Err(err) = fs::write(child_dir.join("memory.max"), limit.to_string()) {
        eprintln!(
            "kindling: failed to set memory.max on {}: {err}",
            child_dir.display()
        );
    }

    if let Err(err) = fs::write(child_dir.join("cgroup.procs"), pid.to_string()) {
        eprintln!(
            "kindling: failed to move pid {pid} into {}: {err}",
            child_dir.display()
        );
        let _ = fs::remove_dir(&child_dir);
        return None;
    }

    Some(child_dir)
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn apply_linux_isolation(
    _instance_id: &str,
    _pid: u32,
    _memory_limit_bytes: Option<u64>,
    _oom_score_adj: i32,
    _install_mode: InstallMode,
) -> Option<PathBuf> {
    None
}

pub(crate) fn cleanup_linux_cgroup(cgroup_dir: Option<&Path>) {
    if let Some(dir) = cgroup_dir {
        let _ = fs::remove_dir(dir);
    }
}
