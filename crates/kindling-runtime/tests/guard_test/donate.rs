use kindling_components::loader::{LoaderCatalog, LoaderManager, loader_model_name};
use kindling_core::proto::{
    DesiredDonate, DesiredInstance, DesiredModelLoader, DesiredState, DonateHours, DonateState,
    LoaderState,
};
use kindling_local::machine::{P2pEnv, apply_tesserax_env};
use kindling_local::paths::Paths;
use kindling_runtime::donate::{
    DonateClock, DonateGate, DonateIdle, DonateManager, DonateSupervisorView, GateSpec,
};
use kindling_runtime::guard::{MemoryReader, process_remove_weights, scan_weights_dir};
use kindling_runtime::supervisor::Supervisor;
pub(crate) use kindling_testkit::donate::*;
use kindling_testkit::find_test_binary;
use kindling_testkit::guard::MockMemoryReader;
use reqwest::Client;
use serde_json::Value;
use std::fs;
use std::io::{Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;
async fn expect_waiting(mgr: &DonateManager, shutdown: &mut watch::Receiver<bool>) {
    mgr.step(shutdown).await;
    assert_eq!(mgr.current_state().await, DonateState::Waiting);
    assert!(!mgr.is_encoder_running().await);
}

pub async fn running_loader(loader: &LoaderManager, paths: &Paths) -> Value {
    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        while loader.state().await != LoaderState::Running {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert_eq!(loader.state().await, LoaderState::Running);

    let started: Value =
        serde_json::from_str(&fs::read_to_string(paths.loader_dir().join("started.json")).unwrap())
            .unwrap();
    started
}

pub fn check_store(paths: &Paths) {
    let mut cmd_with = tokio::process::Command::new("/usr/bin/env");
    let store = paths.loader_dir();
    apply_tesserax_env(
        &mut cmd_with,
        paths,
        Some(4 * GIB),
        Some(&store),
        P2pEnv::default(),
    );
    let std_with = cmd_with.as_std();
    let envs_with: Vec<(&std::ffi::OsStr, Option<&std::ffi::OsStr>)> =
        std_with.get_envs().collect();
    assert!(
        envs_with
            .iter()
            .any(|(k, v)| *k == "MODEL_LOADER_STORE" && *v == Some(store.as_os_str()))
    );
}

pub fn check_no_store(paths: &Paths) {
    let mut cmd_without = tokio::process::Command::new("/usr/bin/env");
    apply_tesserax_env(
        &mut cmd_without,
        paths,
        Some(4 * GIB),
        None,
        P2pEnv::default(),
    );
    let std_without = cmd_without.as_std();
    assert!(
        !std_without
            .get_envs()
            .any(|(k, _)| k == "MODEL_LOADER_STORE")
    );
}

pub async fn check_waiting(
    mgr: &Arc<DonateManager>,
    paths: &Paths,
    idle: &FakeIdle,
    sup_view: &FakeSupervisorView,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> DesiredDonate {
    // No work before 10 idle minutes.
    let spec = donate_spec("a", 50);
    mgr.apply_desired(Some(spec.clone())).await;
    expect_waiting(mgr, shutdown_rx).await;
    assert_eq!(work_line_count(paths), 0);

    // A blocking instance stops donation even when idle.
    idle.set(true);
    sup_view.set_blocking(true);
    expect_waiting(mgr, shutdown_rx).await;
    sup_view.set_blocking(false);

    // Outside 22:00..07:00 (wraps midnight) blocks at 10:00.
    let hours_spec = DesiredDonate {
        encoder_version: "a".repeat(40),
        pct: 50,
        hours: Some(DonateHours {
            start_min: 1320,
            end_min: 420,
        }),
        cache_gb: 20,
    };
    mgr.apply_desired(Some(hours_spec.clone())).await;
    expect_waiting(mgr, shutdown_rx).await;
    spec
}

pub async fn start_encoding(
    mgr: &Arc<DonateManager>,
    paths: &Paths,
    clock: &FakeClock,
    shutdown_rx: &mut watch::Receiver<bool>,
) {
    // 23:00 is inside the window, so encoding starts.
    clock.set_minute(1380);
    mgr.step(shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Encoding);
    assert!(mgr.is_encoder_running().await);
    assert!(!mgr.busy_file().exists());
    assert!(mgr.key_file().is_file());
    let key_mode = fs::metadata(mgr.key_file()).unwrap().permissions().mode() & 0o777;
    assert_eq!(key_mode, 0o600);

    // Wait for fake_exlr8enc to append a "work" line.
    let _ = tokio::time::timeout(Duration::from_secs(3), async {
        while work_line_count(paths) == 0 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(
        work_line_count(paths) > 0,
        "fake_exlr8enc should append work"
    );
}

pub fn check_encoder(mgr: &Arc<DonateManager>, root: &Path, site_url: &str) -> (PathBuf, String) {
    let loader_dir = mgr.donate_dir().join("loader");
    let loader: Value =
        serde_json::from_slice(&fs::read(loader_dir.join("started.json")).unwrap()).unwrap();
    let encoder: Value =
        serde_json::from_slice(&fs::read(mgr.work_dir().join("started.json")).unwrap()).unwrap();
    assert_eq!(loader["models_count"], 1);
    assert_eq!(loader["has_hf_token"], false);
    assert_eq!(encoder["has_hf_token"], false);
    assert_eq!(encoder["url"], site_url);
    let listen = loader["listen"].as_str().unwrap();
    assert!(listen.starts_with("127.0.0.1:"));
    assert_eq!(encoder["hf_endpoint"], format!("http://{listen}/hf"));
    assert_eq!(encoder["cache_gb"], "10");
    assert!(
        encoder["args"]
            .as_array()
            .unwrap()
            .windows(2)
            .any(|pair| pair[0] == "--shared-hess-cache"
                && pair[1] == root.join("campfire/shared-hess").to_str().unwrap())
    );
    let listen = listen.to_string();
    (loader_dir, listen)
}

pub async fn check_rest(
    mgr: &Arc<DonateManager>,
    clock: &FakeClock,
    spec: DesiredDonate,
    shutdown_rx: &mut watch::Receiver<bool>,
) {
    // 50% duty cycle: stop at 1800s/hour, resume next hour.
    mgr.apply_desired(Some(spec.clone())).await;
    // 3x500s (under 600s listen) + 300s = 1800s.
    for _ in 0..3 {
        clock.advance(500);
        mgr.step(shutdown_rx).await;
    }
    clock.advance(300);
    mgr.step(shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Resting);
    assert!(mgr.busy_file().exists());
    assert_eq!(mgr.status().await.unwrap().active_s_total, 1800);
    // Persisted total file should have been written.
    let persisted: u64 = fs::read_to_string(mgr.total_file())
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(persisted >= 1000);

    // Advance into the next clock hour.
    clock.advance(1850);
    mgr.step(shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Encoding);
    assert!(!mgr.busy_file().exists());
}

pub async fn check_gpu(
    mgr: &Arc<DonateManager>,
    clock: &FakeClock,
    gpu: &FakeGpuProbe,
    shutdown_rx: &mut watch::Receiver<bool>,
) {
    // GPU at 40% blocks on next listen (600s).
    gpu.set(Some(40));
    clock.advance(600);
    mgr.step(shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Paused);
    assert!(mgr.busy_file().exists());

    // Still blocked at 2% until IDLE_WINDOW (600s) passes.
    gpu.set(Some(2));
    clock.advance(300);
    mgr.step(shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Paused);

    // After 600s block expires, resumes encoding!
    clock.advance(305);
    mgr.step(shutdown_rx).await;
    assert_eq!(mgr.current_state().await, DonateState::Encoding);
}

pub async fn disable_donate(
    mgr: &Arc<DonateManager>,
    loader_dir: &Path,
    listen: &str,
    site_state: &Mutex<MockSiteState>,
) {
    // `donate = null` kills, deletes claims, removes key/hf/work.
    mgr.apply_desired(None).await;
    assert_eq!(mgr.current_state().await, DonateState::Off);
    assert!(!mgr.is_encoder_running().await);
    assert!(!mgr.key_file().exists(), "donate key must be removed");
    assert!(!mgr.hf_dir().exists(), "donate hf/ must be removed");
    assert!(!loader_dir.exists(), "donation must remove its root store");
    assert!(std::net::TcpStream::connect(listen).is_err());
    assert!(!mgr.work_dir().exists(), "donate work/ must be removed");
    {
        let st = site_state.lock().unwrap();
        assert_eq!(st.claims_delete_calls, 1);
        assert_eq!(
            st.claims_delete_auth.as_deref(),
            Some("Bearer eq_test_donate_key_xyz")
        );
        assert_eq!(st.claims_delete_proto.as_deref(), Some("1"));
    }
}

pub async fn enable_gate(gate: &DonateGate, shutdown: &mut watch::Receiver<bool>) {
    assert_eq!(gate.tick(shutdown).await, DonateState::Off);
    gate.set_spec(Some(GateSpec {
        pct: 50,
        hours: None,
    }))
    .await;
    assert_eq!(gate.tick(shutdown).await, DonateState::Encoding);
    assert!(!gate.busy_file().exists());
}

pub async fn gate_rest(gate: &DonateGate, shutdown: &mut watch::Receiver<bool>, clock: &FakeClock) {
    // 1800 active seconds, then rest with busy file written.
    for secs in [500, 500, 500, 300] {
        clock.advance(secs);
        gate.tick(shutdown).await;
    }
    assert_eq!(gate.state().await, DonateState::Resting);
    assert!(gate.busy_file().exists());
    assert_eq!(gate.active_s_total().await, 1800);
}

pub async fn gate_resume(
    gate: &DonateGate,
    shutdown: &mut watch::Receiver<bool>,
    clock: &FakeClock,
    gpu: &FakeGpuProbe,
) {
    // Next hour encodes again until another GPU workload appears.
    clock.advance(1850);
    assert_eq!(gate.tick(shutdown).await, DonateState::Encoding);
    gpu.set(Some(40));
    clock.advance(600);
    assert_eq!(gate.tick(shutdown).await, DonateState::Paused);
    assert!(gate.busy_file().exists());
}

pub(crate) mod encoding;

pub(crate) mod loader;
