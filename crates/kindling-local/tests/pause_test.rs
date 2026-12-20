#![cfg(unix)]
use kindling_local::pause::PauseGate;
use kindling_testkit::campfire::{http_gate, pause_gate, temp_dir};
use std::{
    fs,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, AtomicU64, Ordering},
    },
};
#[tokio::test]
async fn pause_gate_rules() {
    let dir = temp_dir("pause-rules");
    let busy_file = dir.join("busy.flag");
    let gpu_pct = Arc::new(AtomicU8::new(10));
    let running_procs = Arc::new(Mutex::new(Vec::<String>::new()));
    let now_ms = Arc::new(AtomicU64::new(10_000));
    let minute = Arc::new(AtomicU64::new(23 * 60 + 30)); // 23:30
    let mut gate = pause_gate(&busy_file, &gpu_pct, &running_procs, &now_ms, &minute);
    check_hours(&mut gate, &now_ms, &minute).await;
    check_cooldown(&mut gate, &now_ms, &minute).await;
    check_preemption(&mut gate, &now_ms, &gpu_pct).await;
    check_triggers(&mut gate, &now_ms, &gpu_pct, &busy_file, &running_procs).await;
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn pause_http_rule() {
    let mode = Arc::new(AtomicU8::new(0));
    let (mut gate, srv) = http_gate(&mode).await;
    for (response, busy) in [(0, false), (1, true), (2, false), (3, true)] {
        mode.store(response, Ordering::SeqCst);
        assert_eq!(
            gate.evaluate().await.raw_busy,
            busy,
            "HTTP response mode {response}"
        );
    }
    srv.abort();
}

async fn check_hours(gate: &mut PauseGate, now_ms: &AtomicU64, minute: &AtomicU64) {
    // Cold start 23:30, GPU idle, no files => IDLE.
    let ev = gate.evaluate().await;
    assert!(!ev.raw_busy);
    assert!(!ev.holding_pause);

    // 02:15 falls within the overnight idle window.
    minute.store(2 * 60 + 15, Ordering::SeqCst);
    now_ms.store(15_000, Ordering::SeqCst);
    let ev = gate.evaluate().await;
    assert!(!ev.raw_busy);
    assert!(!ev.holding_pause);

    // Daytime 12:00 is OUTSIDE 22:00-06:00 => BUSY
    minute.store(12 * 60, Ordering::SeqCst);
    now_ms.store(20_000, Ordering::SeqCst);
    let ev = gate.evaluate().await;
    assert!(ev.raw_busy);
    assert!(ev.holding_pause);
    assert!(ev.reason.contains("hours:"));
}

async fn check_cooldown(gate: &mut PauseGate, now_ms: &AtomicU64, minute: &AtomicU64) {
    // Back inside window: idle_dwell holds pause until 50_000ms.
    minute.store(22 * 60, Ordering::SeqCst);
    now_ms.store(25_000, Ordering::SeqCst);
    let ev = gate.evaluate().await;
    assert!(!ev.raw_busy);
    assert!(ev.holding_pause);
    assert!(ev.reason.contains("cooldown"));

    // Still at 45_000ms (20s elapsed < 30s) => still holding
    now_ms.store(45_000, Ordering::SeqCst);
    let ev = gate.evaluate().await;
    assert!(ev.holding_pause);
    assert_eq!(ev.cooldown_remaining_secs, 10);

    // At 55_000ms (30s elapsed >= 30s) => resumed!
    now_ms.store(55_000, Ordering::SeqCst);
    let ev = gate.evaluate().await;
    assert!(!ev.raw_busy);
    assert!(!ev.holding_pause);
}

async fn check_preemption(gate: &mut PauseGate, now_ms: &AtomicU64, gpu_pct: &AtomicU8) {
    // GPU 25% => BUSY. Also check 5s busy_sustain.
    gpu_pct.store(25, Ordering::SeqCst);
    now_ms.store(60_000, Ordering::SeqCst);
    let ev = gate.evaluate().await;
    assert!(ev.raw_busy);
    assert!(ev.reason.contains("gpu:25%>=25%"));
    assert!(!gate.should_preempt());

    now_ms.store(65_000, Ordering::SeqCst);
    let _ = gate.evaluate().await;
    assert!(gate.should_preempt());
}

async fn check_triggers(
    gate: &mut PauseGate,
    now_ms: &AtomicU64,
    gpu_pct: &AtomicU8,
    busy_file: &Path,
    running_procs: &Mutex<Vec<String>>,
) {
    // File sentinel trigger
    gpu_pct.store(5, Ordering::SeqCst);
    fs::write(busy_file, b"busy").unwrap();
    now_ms.store(100_000, Ordering::SeqCst);
    let ev = gate.evaluate().await;
    assert!(ev.raw_busy);
    assert!(ev.reason.contains("file:"));
    fs::remove_file(busy_file).unwrap();

    // Proc trigger
    running_procs.lock().unwrap().push("blender".to_string());
    now_ms.store(140_000, Ordering::SeqCst);
    let ev = gate.evaluate().await;
    assert!(ev.raw_busy);
    assert!(ev.reason.contains("proc:blender"));
}
