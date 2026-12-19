#![cfg(unix)]

use kindling_core::machine::parse_machine_json;
use kindling_core::metrics::MetricsStore;
use kindling_core::paths::{InstallMode, Paths};
use kindling_core::proto::{
    DesiredInstance, DesiredSettings, DesiredState, InstanceKnobs, InstanceReason, InstanceState,
    default_headroom_bytes,
};
use kindling_daemon::sync::probe_live_device_free;
use kindling_runtime::guard::{
    DiskReader, GIB, LiveFetchSample, METAL_WATCHDOG_EMERGENCY_FLOOR_BYTES, MemoryReader,
    TesseraxSizeDevice, TesseraxSizeOutput, effective_free_bytes, effective_headroom_bytes,
    fits_live_free, is_valid_weight_repo, live_free_fits, parse_cgroup_v2_path,
    parse_fetch_progress_line, run_watchdog_with_interval, watchdog_threshold_bytes,
};
use kindling_runtime::supervisor::Supervisor;
use kindling_testkit::{fake_tesserax_bin, temp_state_dir};
use serde_json::Value;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::watch;

/// Per-test `fake_tesserax` wrapper, so parallel tests never mutate env.
fn fake_tesserax_wrapper(dir: &Path, envs: &[(&str, &str)]) -> PathBuf {
    let bin = fake_tesserax_bin();
    let wrapper = dir.join("fake-tesserax-wrapper.sh");
    let mut script = String::from("#!/bin/sh\n");
    for (k, v) in envs {
        script.push_str(&format!("export {k}='{v}'\n"));
    }
    script.push_str(&format!("exec '{}' \"$@\"\n", bin.display()));
    fs::write(&wrapper, script).expect("write wrapper script");
    let mut perms = fs::metadata(&wrapper).unwrap().permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&wrapper, perms).expect("chmod wrapper");
    wrapper
}

struct MockMemoryReader {
    avail: AtomicU64,
}

impl MockMemoryReader {
    fn new(initial: u64) -> Arc<Self> {
        Arc::new(Self {
            avail: AtomicU64::new(initial),
        })
    }

    fn set(&self, val: u64) {
        self.avail.store(val, Ordering::SeqCst);
    }
}

impl MemoryReader for MockMemoryReader {
    fn host_available_bytes(&self) -> u64 {
        self.avail.load(Ordering::SeqCst)
    }
}

struct MockDiskReader {
    free: AtomicU64,
}

impl MockDiskReader {
    fn new(free: u64) -> Arc<Self> {
        Arc::new(Self {
            free: AtomicU64::new(free),
        })
    }
}

impl DiskReader for MockDiskReader {
    fn disk_free_bytes(&self, _path: &Path) -> u64 {
        self.free.load(Ordering::SeqCst)
    }
}

fn make_recipe(repo_name: &str, model_name: &str) -> String {
    format!(
        r#"name = "{model_name}"
about = "Test recipe for {model_name}"

[weights]
hf = "kindlingai/{repo_name}@0123456789abcdef0123456789abcdef01234567"

[serve]
task = "generate"
served_model_name = "{model_name}"
max_model_len = 8192
slots = 2
"#
    )
}

fn make_instance(
    id: &str,
    name: &str,
    start_seq: u64,
    budget_bytes: u64,
    disk_bytes: u64,
    gated: bool,
) -> DesiredInstance {
    DesiredInstance {
        instance_id: id.to_string(),
        start_seq,
        catalog_id: name.to_string(),
        revision: 1,
        workload: "llm".to_string(),
        profile: None,
        gated,
        recipe_toml: make_recipe(name, name),
        budget_bytes,
        disk_bytes,
        min_tesserax: Some("0.4.21".to_string()),
        knobs: InstanceKnobs {
            max_model_len: Some(8192),
            slots: Some(2),
            served_model_name: Some(name.to_string()),
            kv_cache_tokens: None,
            default_reasoning_effort: None,
        },
        cluster: None,
    }
}

fn default_settings(headroom_bytes: u64) -> DesiredSettings {
    DesiredSettings {
        bind: "127.0.0.1".to_string(),
        port: 0,
        headroom_bytes,
        auto_update: true,
        ..Default::default()
    }
}

async fn wait_for_port_file(paths: &Paths, instance_id: &str) {
    let port_path = paths.instance_port_file(instance_id);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(raw) = fs::read_to_string(&port_path)
                && raw.trim().parse::<u16>().is_ok_and(|p| p > 0)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "timed out waiting for fake_tesserax port file {}",
            port_path.display()
        )
    });
}

fn live_instance(id: &str, name: &str) -> DesiredInstance {
    let mut inst = make_instance(id, name, 1, 4 * GIB, GIB, false);
    inst.workload = "live".to_string();
    inst.min_tesserax = None;
    inst.recipe_toml = format!(
        r#"name = "{name}"

[weights]
hf = "kindlingai/{name}@0123456789abcdef0123456789abcdef01234567"

[weights.extra]
asr = "kindlingai/{name}-asr@0123456789abcdef0123456789abcdef01234567"
tts = "kindlingai/{name}-tts@0123456789abcdef0123456789abcdef01234567"

[serve]
task = "live"
served_model_name = "{name}"
asr_batch = 2
tts_slots = 2
live_tts_ahead_ms = 100
"#
    );
    inst
}

async fn apply_live(engine: &str, inst: DesiredInstance) -> (Arc<Supervisor>, Paths, PathBuf) {
    let state_dir = temp_state_dir("live");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    let need_str = GIB.to_string();
    let wrapper = fake_tesserax_wrapper(&state_dir, &[("FAKE_NEED", &need_str)]);
    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        engine.to_string(),
        true,
        128 * GIB,
        MockDiskReader::new(500 * GIB),
        MetricsStore::new(),
    );
    sup.apply_desired(DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![inst],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;
    (sup, paths, state_dir)
}

mod admission_test;
mod live_test;
mod memory_test;
