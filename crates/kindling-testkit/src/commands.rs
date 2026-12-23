pub mod recipes;

#[cfg(unix)]
pub mod update;

use crate::temp_state_dir;
use kindling_commands::control::{ControlContext, is_socket_reachable, run_control_server};
use kindling_core::{
    machine::MachineProbe,
    metrics::MetricsStore,
    proto::{
        DesiredInstance, DesiredState, GIB, InstanceKnobs, MachineInventory, PersistedDesired,
    },
};
use kindling_local::paths::{InstallMode, Paths, write_atomic};
use kindling_runtime::supervisor::Supervisor;
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::sync::{Notify, RwLock, watch};

pub fn temp_paths(label: &str) -> (PathBuf, Paths) {
    let dir = temp_state_dir(label);
    let paths = Paths::with_root(dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    (dir, paths)
}

fn dummy_probe() -> MachineProbe {
    MachineProbe {
        inventory: MachineInventory {
            hostname: "test-host".to_string(),
            os: "linux".to_string(),
            arch: "x86_64".to_string(),
            device: "Test GPU".to_string(),
            backend: "cuda".to_string(),
            device_arch: "sm_90".to_string(),
            driver: "580.0".to_string(),
            shares_host_memory: false,
            device_memory_bytes: 32 * GIB,
            host_memory_bytes: 64 * GIB,
            class: None,
            ram_step: None,
        },
        device_free_bytes: Some(30 * GIB),
        host_available_bytes: 60 * GIB,
        class: String::new(),
        ram_step: 0,
        supported: false, // keep supervisor from trying to execute nonexistent tesserax binary
    }
}

pub fn sample_recipe(name: &str) -> String {
    format!(
        "name = \"{name}\"\n\n[weights]\nhf = \"kindlingai/{name}@0123456789abcdef0123456789abcdef01234567\"\n\n[serve]\ntask = \"generate\"\nserved_model_name = \"{name}\"\n"
    )
}

pub async fn start_control(
    dir: &Path,
    paths: &Paths,
) -> (PathBuf, watch::Sender<bool>, tokio::task::JoinHandle<()>) {
    start_control_ctx(dir, paths, None).await
}

pub async fn start_control_with(
    dir: &Path,
    paths: &Paths,
    portal_url: String,
    keyring: kindling_release::ReleaseKeyring,
) -> (PathBuf, watch::Sender<bool>, tokio::task::JoinHandle<()>) {
    start_control_ctx(dir, paths, Some((portal_url, keyring))).await
}

async fn start_control_ctx(
    dir: &Path,
    paths: &Paths,
    portal: Option<(String, kindling_release::ReleaseKeyring)>,
) -> (PathBuf, watch::Sender<bool>, tokio::task::JoinHandle<()>) {
    let probe = dummy_probe();
    let supervisor = Supervisor::new(
        paths.clone(),
        dir.join("nonexistent-tesserax"),
        "0.6.11".to_string(),
        false,
        probe.inventory.device_memory_bytes,
        probe.inventory.shares_host_memory,
        MetricsStore::new(),
    );
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut ctx = ControlContext::new(
        paths.clone(),
        probe,
        "0.6.11".to_string(),
        supervisor,
        Arc::new(RwLock::new(None)),
        Arc::new(Notify::new()),
        shutdown_tx.clone(),
    );
    if let Some((url, ring)) = portal {
        ctx = ctx.with_portal(url, ring);
    }
    let server = tokio::spawn(run_control_server(ctx, shutdown_rx));
    let sock = paths.control_sock_file();
    for _ in 0..50 {
        if is_socket_reachable(&sock).await {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    (sock, shutdown_tx, server)
}

fn sample_instance(id: &str, catalog_id: &str, served_name: Option<&str>) -> DesiredInstance {
    DesiredInstance {
        instance_id: id.to_string(),
        start_seq: 1,
        catalog_id: catalog_id.to_string(),
        revision: 1,
        workload: "llm".to_string(),
        profile: None,
        gated: false,
        recipe_toml: format!(
            "name = \"{catalog_id}\"\n[weights]\nhf = \"kindlingai/test@0123456789abcdef0123456789abcdef01234567\"\n"
        ),
        recipe_json: None,
        budget_bytes: 1 << 30,
        disk_bytes: 1 << 30,
        min_tesserax: None,
        knobs: InstanceKnobs {
            max_model_len: None,
            slots: None,
            served_model_name: served_name.map(str::to_string),
            kv_cache_tokens: None,
            default_reasoning_effort: None,
        },
        cluster: None,
    }
}

pub fn log_paths() -> (PathBuf, Paths) {
    let (dir, paths) = temp_paths("resolve");
    let persisted = PersistedDesired {
        generation: 1,
        desired: DesiredState {
            instances: vec![
                sample_instance(
                    "inst11110001",
                    "qwen4-35b-a3b-exlr8-tessera-1x-mac-16gb",
                    Some("qwen4-35b-a3b"),
                ),
                sample_instance(
                    "inst22220002",
                    "qwen3-asr-1.7b-metal",
                    Some("qwen3-asr-1.7b"),
                ),
            ],
            ..Default::default()
        },
    };
    write_atomic(
        &paths.desired_file(),
        &serde_json::to_vec(&persisted).unwrap(),
        false,
    )
    .unwrap();

    (dir, paths)
}

pub fn rotating_log(log_path: &Path) -> (watch::Receiver<bool>, tokio::task::JoinHandle<()>) {
    let (tx, rx) = watch::channel(false);
    let writer_path = log_path.to_owned();
    let appender = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        {
            let mut f = fs::OpenOptions::new()
                .append(true)
                .open(&writer_path)
                .unwrap();
            writeln!(f, "appended one").unwrap();
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
        // Simulate truncation/rotation.
        fs::write(&writer_path, "rotated\n").unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        let _ = tx.send(true);
    });

    (rx, appender)
}

pub fn long_log() -> String {
    let mut content = String::new();
    for i in 0..800 {
        content.push_str(&format!(
            "line-{i:04}: 23\u{2192}60 tokens \u{2014} café-🚀-padding-0123456789\n"
        ));
    }
    content
}

pub fn models(paths: &Paths) -> (PathBuf, PathBuf) {
    // 1. <state>/weights/kindlingai/alpha
    let w_dir = paths.weights_dir().join("kindlingai").join("alpha");
    fs::create_dir_all(&w_dir).unwrap();
    fs::write(w_dir.join("model.bin"), vec![1u8; 4096]).unwrap();

    // 2. <state>/recipes/hf/kindlingai/beta
    let hf_dir = paths.recipes_hf_dir().join("kindlingai").join("beta");
    fs::create_dir_all(&hf_dir).unwrap();
    fs::write(hf_dir.join("weights.safetensors"), vec![2u8; 8192]).unwrap();

    // 3. <state>/loader/models/kindlingai--gamma
    let loader_dir = paths.loader_dir().join("models").join("kindlingai--gamma");
    fs::create_dir_all(&loader_dir).unwrap();
    fs::write(loader_dir.join("shard.bin"), vec![3u8; 2048]).unwrap();
    (w_dir, loader_dir)
}

pub fn magnets() -> (String, String) {
    let v2 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let rev = "1111111111111111111111111111111111111111";
    let p2p_only = format!(
        "name = \"p2p-only\"\n[weights]\nmagnet = \"magnet:?xt=urn:btmh:1220{v2}\"\nrevision = \"abc1234\"\n"
    );
    let dual = format!(
        "name = \"dual\"\n[weights]\nhf = \"kindlingai/dual@{rev}\"\nmagnet = \"magnet:?xt=urn:btmh:1220{v2}\"\n"
    );
    (p2p_only, dual)
}

#[cfg(unix)]
pub fn disabled_engine(dir: &Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let fake_bin = dir.join("fake-tesserax");
    fs::write(
        &fake_bin,
        "#!/bin/sh\necho 'error: peer-to-peer is disabled via TESSERA_NO_P2P' >&2\nexit 1\n",
    )
    .unwrap();
    fs::set_permissions(&fake_bin, fs::Permissions::from_mode(0o755)).unwrap();
    fake_bin
}

#[cfg(unix)]
pub fn service_files() -> (PathBuf, [(PathBuf, String); 2]) {
    let dir = temp_state_dir("user's unit");
    let unit = dir.join("kindling.service");
    let dropin = dir.join("custom.conf");
    let files = [
        (
            unit.clone(),
            "[Service]\nRestartSteps=10\nRestartSec=2\n".to_string(),
        ),
        (
            dropin.clone(),
            "[Service]\n  RestartMaxDelaySec = 60\n# mine\n".to_string(),
        ),
    ];
    for (path, text) in &files {
        fs::write(path, text).unwrap();
    }
    (dir, files)
}

#[cfg(unix)]
pub fn backup(dir: &Path, path: &Path) -> String {
    let prefix = format!("{}.bak-", path.display());
    let backup = fs::read_dir(dir)
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .find(|p| p.to_string_lossy().starts_with(&prefix))
        .unwrap();
    fs::read_to_string(backup).unwrap()
}

pub fn external_weights(dir: &Path) -> PathBuf {
    let external = dir.join("existing-tessera");
    let hf_repo = external.join("hf").join("kindlingai").join("qwen4-test");
    fs::create_dir_all(&hf_repo).unwrap();
    fs::write(hf_repo.join("model.safetensors"), vec![7u8; 1024]).unwrap();
    external
}
