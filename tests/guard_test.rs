#![cfg(unix)]

use kindling::guard::{
    DiskReader, GIB, LiveFetchSample, METAL_WATCHDOG_EMERGENCY_FLOOR_BYTES, MemoryReader,
    TesseraxSizeDevice, TesseraxSizeOutput, effective_free_bytes, effective_headroom_bytes,
    fits_live_free, is_valid_weight_repo, live_free_fits, parse_cgroup_v2_path,
    parse_fetch_progress_line, run_watchdog_with_interval, watchdog_threshold_bytes,
};
use kindling::machine::parse_machine_json;
use kindling::metrics::MetricsStore;
use kindling::paths::{InstallMode, Paths};
use kindling::proto::{
    DesiredInstance, DesiredSettings, DesiredState, InstanceKnobs, InstanceReason, InstanceState,
    default_headroom_bytes,
};
use kindling::supervisor::Supervisor;
use kindling::sync::probe_live_device_free;
use serde_json::Value;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::watch;

static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);
static FAKE_TESSERAX_BIN: OnceLock<PathBuf> = OnceLock::new();

fn temp_state_dir(prefix: &str) -> PathBuf {
    let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "kindling-guard-test-{prefix}-{}-{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp state dir");
    dir
}

fn fake_tesserax_bin() -> PathBuf {
    FAKE_TESSERAX_BIN
        .get_or_init(|| {
            let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
            let mut cmd = Command::new(&cargo);
            cmd.args([
                "test",
                "--offline",
                "--no-run",
                "--test",
                "fake_tesserax",
                "--message-format=json",
            ])
            .current_dir(env!("CARGO_MANIFEST_DIR"));
            if cfg!(not(debug_assertions)) {
                cmd.arg("--release");
            }

            let output = cmd.output().expect("invoke cargo to locate fake_tesserax");
            assert!(
                output.status.success(),
                "building fake_tesserax failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );

            let stdout = String::from_utf8_lossy(&output.stdout);
            for line in stdout.lines() {
                let Ok(val) = serde_json::from_str::<Value>(line) else {
                    continue;
                };
                if val.get("reason").and_then(|v| v.as_str()) == Some("compiler-artifact")
                    && val
                        .get("target")
                        .and_then(|t| t.get("name"))
                        .and_then(|v| v.as_str())
                        == Some("fake_tesserax")
                    && let Some(exe) = val.get("executable").and_then(|v| v.as_str())
                {
                    return PathBuf::from(exe);
                }
            }
            panic!("fake_tesserax executable not found in cargo JSON output");
        })
        .clone()
}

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

#[tokio::test]
async fn refuses_over_budget() {
    let state_dir = temp_state_dir("fake-need");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    // FAKE_NEED = 5 GiB > budget_bytes (2 GiB).
    let need_str = (5 * GIB).to_string();
    let wrapper = fake_tesserax_wrapper(&state_dir, &[("FAKE_NEED", &need_str)]);

    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.7".to_string(),
        true,
        128 * GIB,
        MockDiskReader::new(500 * GIB),
        MetricsStore::new(),
    );

    let mut inst = make_instance("aaaa11110001", "too-big", 1, 2 * GIB, GIB, false);
    inst.knobs = InstanceKnobs::default();
    let desired = DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![inst],
        remove_weights: vec![],
        ..Default::default()
    };

    sup.apply_desired(desired).await;

    let statuses = sup.statuses().await;
    assert_eq!(statuses.len(), 1);
    assert_eq!(statuses[0].state, InstanceState::Failed);
    assert_eq!(statuses[0].reason, Some(InstanceReason::BudgetExceeded));
    assert!(
        !paths.instance_port_file("aaaa11110001").exists(),
        "tesserax serve must not spawn when admission fails"
    );
    assert!(paths.halted_file().exists());
    let log_path = paths.instance_log_file("aaaa11110001");
    assert!(
        log_path.exists(),
        "budget_exceeded refusal must create instance log"
    );
    let log_mode = fs::metadata(&log_path).unwrap().permissions().mode() & 0o777;
    assert_eq!(log_mode, 0o644);
    let log_text = fs::read_to_string(&log_path).unwrap();
    assert!(log_text.contains("budget_exceeded"), "log: {log_text}");
    assert!(log_text.contains("need="), "log: {log_text}");
    assert!(log_text.contains("budget="), "log: {log_text}");

    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn refuses_over_free() {
    let state_dir = temp_state_dir("live-free");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    // need 2 + headroom 8 exceeds 5 GiB free.
    let need_str = (2 * GIB).to_string();
    let wrapper = fake_tesserax_wrapper(
        &state_dir,
        &[
            ("FAKE_NEED", &need_str),
            ("FAKE_DEVICE_FREE_GB", "5.0"),
            ("FAKE_HOST_AVAILABLE_GB", "5.0"),
        ],
    );

    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.7".to_string(),
        true,
        128 * GIB,
        MockDiskReader::new(500 * GIB),
        MetricsStore::new(),
    );

    let desired = DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![make_instance(
            "aaaa11110002",
            "low-free",
            1,
            4 * GIB,
            GIB,
            false,
        )],
        remove_weights: vec![],
        ..Default::default()
    };

    sup.apply_desired(desired).await;

    let statuses = sup.statuses().await;
    assert_eq!(statuses.len(), 1);
    assert_eq!(statuses[0].state, InstanceState::Failed);
    assert_eq!(statuses[0].reason, Some(InstanceReason::NoFit));
    let log_path = paths.instance_log_file("aaaa11110002");
    assert!(log_path.exists(), "no_fit refusal must create instance log");
    let log_text = fs::read_to_string(&log_path).unwrap();
    assert!(log_text.contains("no_fit"), "log: {log_text}");
    assert!(log_text.contains("effective_free="), "log: {log_text}");

    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn concurrent_admit_once() {
    let dir = temp_state_dir("reconcile");
    let paths = Paths::with_root(dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    let log = dir.join("argv.log");
    let wrapper = fake_tesserax_wrapper(&dir, &[("FAKE_DUMP_ENV", log.to_str().unwrap())]);
    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.7".to_string(),
        true,
        20 * GIB,
        MockDiskReader::new(500 * GIB),
        MetricsStore::new(),
    );
    let id = "aaaa22220003";
    let desired = DesiredState {
        settings: default_settings(8 * GIB),
        instances: vec![make_instance(id, "demo", 1, 8 * GIB, GIB, false)],
        ..Default::default()
    };

    // Socket and watcher can both reach admission before size.
    tokio::join!(
        sup.apply_desired(desired.clone()),
        sup.apply_desired(desired)
    );
    wait_for_port_file(&paths, id).await;
    sup.stop_all().await;
    let args = fs::read_to_string(log).unwrap();
    assert_eq!(args.matches(" size ").count(), 1);
    assert_eq!(args.matches(" serve ").count(), 1);
    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn refuses_second_instance() {
    let state_dir = temp_state_dir("budget-sum");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    // 12 GiB budgetable: first 7 fits, second fails.
    let need_str = GIB.to_string();
    let wrapper = fake_tesserax_wrapper(&state_dir, &[("FAKE_NEED", &need_str)]);

    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.7".to_string(),
        true,
        20 * GIB,
        MockDiskReader::new(500 * GIB),
        MetricsStore::new(),
    );

    let desired = DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![
            make_instance("aaaa22220001", "first-model", 1, 7 * GIB, GIB, false),
            make_instance("aaaa22220002", "second-model", 1, 7 * GIB, GIB, false),
        ],
        remove_weights: vec![],
        ..Default::default()
    };

    sup.apply_desired(desired).await;
    wait_for_port_file(&paths, "aaaa22220001").await;

    let statuses = sup.statuses().await;
    let first = statuses
        .iter()
        .find(|s| s.instance_id == "aaaa22220001")
        .unwrap();
    let second = statuses
        .iter()
        .find(|s| s.instance_id == "aaaa22220002")
        .unwrap();

    assert!(
        matches!(
            first.state,
            InstanceState::Fetching | InstanceState::Loading | InstanceState::Running
        ),
        "first instance should be admitted, got {:?}",
        first.state
    );
    assert_eq!(second.state, InstanceState::Failed);
    assert_eq!(second.reason, Some(InstanceReason::NoFit));
    assert!(!paths.instance_port_file("aaaa22220002").exists());

    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn crash_visible_backoff() {
    let dir = temp_state_dir("serve-crash");
    let paths = Paths::with_root(dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    let wrapper = dir.join("fail-once.sh");
    let script = format!(
        "#!/bin/sh\nif [ \"$3\" = serve ] && mkdir '{}' 2>/dev/null; then exit 1; fi\nexec '{}' \"$@\"\n",
        dir.join("first-attempt").display(),
        fake_tesserax_bin().display()
    );
    fs::write(&wrapper, script).unwrap();
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o755)).unwrap();
    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.7".to_string(),
        true,
        20 * GIB,
        MockDiskReader::new(500 * GIB),
        MetricsStore::new(),
    );
    let id = "aaaa44440001";
    sup.apply_desired(DesiredState {
        settings: default_settings(8 * GIB),
        instances: vec![make_instance(id, "demo", 1, 8 * GIB, GIB, false)],
        ..Default::default()
    })
    .await;

    let mut saw_backoff = false;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let status = &sup.statuses().await[0];
            if status.state == InstanceState::Running {
                assert_eq!(status.reason, None);
                break;
            }
            if status.reason == Some(InstanceReason::Crashed) {
                assert_eq!(status.state, InstanceState::Loading);
                assert!(!paths.halted_file().exists());
                saw_backoff = true;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("retry did not recover"));
    sup.stop_all().await;
    let _ = fs::remove_dir_all(dir);
    assert!(saw_backoff);
}

#[tokio::test]
async fn watchdog_stops_newest() {
    let state_dir = temp_state_dir("watchdog");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    let need_str = GIB.to_string();
    let wrapper = fake_tesserax_wrapper(&state_dir, &[("FAKE_NEED", &need_str)]);

    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.7".to_string(),
        true,
        128 * GIB,
        MockDiskReader::new(500 * GIB),
        MetricsStore::new(),
    );

    // Watchdog triggers below 4 GiB for 3 consecutive samples.
    let mem_reader = MockMemoryReader::new(32 * GIB);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let wd_handle = tokio::spawn(run_watchdog_with_interval(
        Arc::clone(&sup),
        Arc::clone(&mem_reader) as Arc<dyn MemoryReader>,
        None,
        Duration::from_millis(40),
        shutdown_rx,
    ));

    let older = make_instance("aaaa33330001", "older-model", 1, 4 * GIB, GIB, false);
    let mut newer = make_instance("aaaa33330002", "newer-model", 1, 4 * GIB, GIB, false);

    // Start older first, then newer so started_order(newer) > started_order(older).
    sup.apply_desired(DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![older.clone()],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;
    wait_for_port_file(&paths, "aaaa33330001").await;

    let both = DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![older.clone(), newer.clone()],
        remove_weights: vec![],
        ..Default::default()
    };
    sup.apply_desired(both.clone()).await;
    wait_for_port_file(&paths, "aaaa33330002").await;

    // Drop below 4 GiB until the newest instance is evicted.
    mem_reader.set(2 * GIB);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let statuses = sup.statuses().await;
            let newer_st = statuses
                .iter()
                .find(|s| s.instance_id == "aaaa33330002")
                .unwrap();
            if newer_st.state == InstanceState::Stopped {
                assert_eq!(newer_st.reason, Some(InstanceReason::LowMemory));
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for watchdog to stop newest instance"));

    // Raise memory immediately so the older instance stays alive.
    mem_reader.set(32 * GIB);
    tokio::time::sleep(Duration::from_millis(120)).await;

    let statuses = sup.statuses().await;
    let older_st = statuses
        .iter()
        .find(|s| s.instance_id == "aaaa33330001")
        .unwrap();
    let newer_st = statuses
        .iter()
        .find(|s| s.instance_id == "aaaa33330002")
        .unwrap();
    assert!(
        matches!(
            older_st.state,
            InstanceState::Fetching | InstanceState::Loading | InstanceState::Running
        ),
        "older instance must remain active, got {:?}",
        older_st.state
    );
    assert_eq!(newer_st.state, InstanceState::Stopped);
    assert_eq!(newer_st.reason, Some(InstanceReason::LowMemory));

    // Verify halted.json recorded `aaaa33330002` at start_seq 1.
    let halted_raw = fs::read_to_string(paths.halted_file()).expect("read halted.json");
    let halted_val: Value = serde_json::from_str(&halted_raw).unwrap();
    assert_eq!(halted_val["aaaa33330002"]["start_seq"], 1);
    assert_eq!(halted_val["aaaa33330002"]["reason"], "low_memory");

    // Re-applying SAME start_seq = 1 must NOT restart `aaaa33330002`.
    sup.apply_desired(both).await;
    let statuses_after_same = sup.statuses().await;
    let newer_same = statuses_after_same
        .iter()
        .find(|s| s.instance_id == "aaaa33330002")
        .unwrap();
    assert_eq!(newer_same.state, InstanceState::Stopped);
    assert_eq!(newer_same.reason, Some(InstanceReason::LowMemory));

    // Bumping start_seq to 2 allows the reconciler to restart `aaaa33330002`.
    let _ = fs::remove_file(paths.instance_port_file("aaaa33330002"));
    newer.start_seq = 2;
    sup.apply_desired(DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![older, newer],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;
    wait_for_port_file(&paths, "aaaa33330002").await;

    let statuses_restarted = sup.statuses().await;
    let newer_restarted = statuses_restarted
        .iter()
        .find(|s| s.instance_id == "aaaa33330002")
        .unwrap();
    assert!(matches!(
        newer_restarted.state,
        InstanceState::Fetching | InstanceState::Loading | InstanceState::Running
    ));

    let _ = shutdown_tx.send(true);
    let _ = wd_handle.await;
    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn remove_weights_safely() {
    let state_dir = temp_state_dir("weights");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    let used_dir = paths
        .recipes_hf_dir()
        .join("kindlingai/used-model/0123456789abcdef0123456789abcdef01234567");
    let unused_dir = paths
        .recipes_hf_dir()
        .join("kindlingai/unused-model/0123456789abcdef0123456789abcdef01234567");
    let unused_headers = paths
        .recipes_hf_headers_dir()
        .join("kindlingai/unused-model/0123456789abcdef0123456789abcdef01234567");
    let sentinel = paths.recipes_dir().join("sentinel.txt");

    fs::create_dir_all(&used_dir).unwrap();
    fs::create_dir_all(&unused_dir).unwrap();
    fs::create_dir_all(&unused_headers).unwrap();
    fs::write(used_dir.join("weights.bin"), vec![0u8; 4096]).unwrap();
    fs::write(unused_dir.join("weights.bin"), vec![0u8; 8192]).unwrap();
    fs::write(unused_headers.join("config.json"), b"{}").unwrap();
    fs::write(&sentinel, b"keep-me").unwrap();

    let need_str = GIB.to_string();
    let wrapper = fake_tesserax_wrapper(&state_dir, &[("FAKE_NEED", &need_str)]);

    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.7".to_string(),
        true,
        128 * GIB,
        MockDiskReader::new(500 * GIB),
        MetricsStore::new(),
    );

    let initial_weights = sup.cached_weights().await;
    assert_eq!(initial_weights.get("kindlingai/used-model"), Some(&4096));
    assert_eq!(initial_weights.get("kindlingai/unused-model"), Some(&8192));

    let desired = DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![make_instance(
            "aaaa44440001",
            "used-model",
            1,
            2 * GIB,
            GIB,
            false,
        )],
        remove_weights: vec![
            "../x".to_string(),
            "../sentinel.txt".to_string(),
            "kindlingai/used-model".to_string(),
            "kindlingai/unused-model".to_string(),
        ],
        ..Default::default()
    };

    sup.apply_desired(desired).await;

    assert!(
        sentinel.exists(),
        "traversal path outside hf/ must not be deleted"
    );
    assert!(used_dir.exists(), "in-use weight repo must not be deleted");
    assert!(
        !paths
            .recipes_hf_dir()
            .join("kindlingai/unused-model")
            .exists(),
        "unused weight repo must be deleted"
    );
    assert!(
        !paths
            .recipes_hf_headers_dir()
            .join("kindlingai/unused-model")
            .exists(),
        "unused header cache must be deleted"
    );

    let updated_weights = sup.cached_weights().await;
    assert_eq!(updated_weights.get("kindlingai/used-model"), Some(&4096));
    assert!(!updated_weights.contains_key("kindlingai/unused-model"));

    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn gated_and_full() {
    let state_dir = temp_state_dir("gated-disk");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    let need_str = GIB.to_string();
    let wrapper = fake_tesserax_wrapper(&state_dir, &[("FAKE_NEED", &need_str)]);

    // 4 GiB free < disk_bytes 1 + headroom 5.
    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.7".to_string(),
        true,
        128 * GIB,
        MockDiskReader::new(4 * GIB),
        MetricsStore::new(),
    );

    // 1. Gated instance with absent hf_token -> Failed / HfTokenMissing.
    let gated_inst = make_instance("aaaa55550001", "gated-model", 1, 2 * GIB, GIB, true);
    sup.apply_desired(DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![gated_inst.clone()],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;
    let st = sup.statuses().await;
    assert_eq!(st[0].state, InstanceState::Failed);
    assert_eq!(st[0].reason, Some(InstanceReason::HfTokenMissing));

    // Empty/whitespace hf_token still fails with HfTokenMissing.
    fs::write(paths.hf_token_file(), "   \n").unwrap();
    sup.apply_desired(DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![gated_inst.clone()],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;
    let st = sup.statuses().await;
    assert_eq!(st[0].state, InstanceState::Failed);
    assert_eq!(st[0].reason, Some(InstanceReason::HfTokenMissing));

    // 2. Valid hf_token passes gating, then hits DiskFull (uncached).
    fs::write(paths.hf_token_file(), "hf_valid_token_123\n").unwrap();
    sup.apply_desired(DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![gated_inst.clone()],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;
    let st = sup.statuses().await;
    assert_eq!(st[0].state, InstanceState::Failed);
    assert_eq!(st[0].reason, Some(InstanceReason::DiskFull));

    // 3. Cached repo skips disk check once start_seq rises.
    let cached_dir = paths
        .recipes_hf_dir()
        .join("kindlingai/gated-model/0123456789abcdef0123456789abcdef01234567");
    fs::create_dir_all(&cached_dir).unwrap();
    fs::write(cached_dir.join("model.safetensors"), b"weights").unwrap();

    let mut retried = gated_inst;
    retried.start_seq = 2;
    sup.apply_desired(DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![retried],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;
    wait_for_port_file(&paths, "aaaa55550001").await;

    let st = sup.statuses().await;
    assert!(matches!(
        st[0].state,
        InstanceState::Fetching | InstanceState::Loading | InstanceState::Running
    ));

    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[test]
fn unit_helpers() {
    // 1. Shared-host CUDA/ROCm takes min(device_free, host_avail).
    let cuda_shared = parse_machine_json(
        r#"{"os":"linux","arch":"aarch64","device":"GB10","backend":"cuda","shares_host_memory":true,"device_memory_gb":128.0,"device_free_gb":80.0,"host_memory_gb":128.0,"host_available_gb":60.0}"#,
        "spark".into(),
    )
    .unwrap();
    assert_eq!(effective_free_bytes(&cuda_shared), 60 * GIB);
    assert!(live_free_fits(50 * GIB, 8 * GIB, &cuda_shared));
    assert!(!live_free_fits(55 * GIB, 8 * GIB, &cuda_shared));

    // 2. Metal with null device_free_gb falls back to host_available_bytes.
    let metal_null = parse_machine_json(
        r#"{"os":"macos","arch":"aarch64","device":"M4 Pro","backend":"metal","shares_host_memory":true,"device_memory_gb":48.0,"device_free_gb":null,"host_memory_gb":48.0,"host_available_gb":30.0}"#,
        "mac".into(),
    )
    .unwrap();
    assert_eq!(effective_free_bytes(&metal_null), 30 * GIB);

    // 3. Null device_free_gb falls back to device_memory_bytes (size.rs).
    let discrete_null = parse_machine_json(
        r#"{"os":"linux","arch":"x86_64","device":"RTX 5090","backend":"cuda","shares_host_memory":false,"device_memory_gb":32.0,"device_free_gb":null,"host_memory_gb":64.0,"host_available_gb":40.0}"#,
        "box".into(),
    )
    .unwrap();
    assert_eq!(effective_free_bytes(&discrete_null), 32 * GIB);

    // 4. `/proc/self/cgroup` v2 parsing.
    assert_eq!(
        parse_cgroup_v2_path("0::/system.slice/kindling.service\n"),
        Some("system.slice/kindling.service".to_string())
    );
    assert_eq!(parse_cgroup_v2_path("1:name=systemd:/foo\n"), None);

    // 5. Weight repo allowlist regex + traversal rejection.
    assert!(is_valid_weight_repo("kindlingai/inkling-2-mini_v1.0"));
    assert!(!is_valid_weight_repo("../x"));
    assert!(!is_valid_weight_repo("kindlingai/.."));
    assert!(!is_valid_weight_repo("kindlingai/a..b"));
    assert!(!is_valid_weight_repo(".hidden/repo"));
    assert!(!is_valid_weight_repo("a/b/c"));
    assert!(!is_valid_weight_repo("only-one-segment"));

    // 6. DesiredInstance deserializes cleanly with disk_bytes = 0, omitted, or null.
    let base_inst = serde_json::json!({
        "instance_id": "aaaa66660001",
        "start_seq": 1,
        "catalog_id": "gated-auto",
        "revision": 1,
        "workload": "llm",
        "recipe_toml": make_recipe("gated-auto", "gated-auto"),
        "budget_bytes": 2 * GIB
    });
    let omitted: DesiredInstance = serde_json::from_value(base_inst.clone()).unwrap();
    assert_eq!(omitted.disk_bytes, 0);

    let mut with_null = base_inst.clone();
    with_null["disk_bytes"] = serde_json::Value::Null;
    let nulled: DesiredInstance = serde_json::from_value(with_null).unwrap();
    assert_eq!(nulled.disk_bytes, 0);

    let mut with_zero = base_inst;
    with_zero["disk_bytes"] = serde_json::json!(0);
    let zeroed: DesiredInstance = serde_json::from_value(with_zero).unwrap();
    assert_eq!(zeroed.disk_bytes, 0);

    // 7. Live `tesserax fetch` progress line parser.
    assert_eq!(
        parse_fetch_progress_line(
            "\r\x1b[2K\x1b[?7ldownload kindlingai/Qwen4-35B-A3B 0.0 B/24.2 GB 0%\x1b[?7h"
        ),
        Some(LiveFetchSample {
            repo: Some("kindlingai/Qwen4-35B-A3B".to_string()),
            done: Some(0),
            total: 24_200_000_000,
        })
    );
    assert_eq!(
        parse_fetch_progress_line("download kindlingai/Qwen4-35B-A3B 1.5 GB/24.2 GB 6%"),
        Some(LiveFetchSample {
            repo: Some("kindlingai/Qwen4-35B-A3B".to_string()),
            done: Some(1_500_000_000),
            total: 24_200_000_000,
        })
    );
    assert_eq!(
        parse_fetch_progress_line(
            "download kindlingai/Qwen4-35B-A3B > dense/shard.safetensors 50.0 MB/500.0 MB 10%"
        ),
        None
    );
    assert_eq!(
        parse_fetch_progress_line("download kindlingai/Qwen4-35B-A3B: 24159191040 bytes"),
        Some(LiveFetchSample {
            repo: Some("kindlingai/Qwen4-35B-A3B".to_string()),
            done: None,
            total: 24_159_191_040,
        })
    );
    assert_eq!(
        parse_fetch_progress_line("download kindlingai/foo total_bytes=4294967296 done_bytes=1024"),
        Some(LiveFetchSample {
            repo: Some("kindlingai/foo".to_string()),
            done: Some(1024),
            total: 4_294_967_296,
        })
    );
    assert_eq!(
        parse_fetch_progress_line(r#"{"repo":"kindlingai/foo","done":512,"total":2147483648}"#),
        Some(LiveFetchSample {
            repo: Some("kindlingai/foo".to_string()),
            done: Some(512),
            total: 2_147_483_648,
        })
    );
    assert_eq!(
        parse_fetch_progress_line("download kindlingai/Qwen4-35B-A3B"),
        None
    );

    // 8. Metal effective headroom avoids double-counting macOS's built-in OS reservation.
    let mac_16gb = parse_machine_json(
        r#"{"os":"macos","arch":"aarch64","device":"Apple M4","backend":"metal","shares_host_memory":true,"device_memory_gb":10.7,"device_free_gb":4.0,"host_memory_gb":16.0,"host_available_gb":4.0}"#,
        "mac16".into(),
    )
    .unwrap();
    assert_eq!(effective_headroom_bytes(4 * GIB, &mac_16gb), 0);
    let mac_16gb_size = TesseraxSizeOutput {
        need: 11_132_104_192, // 10.37 GiB
        fits: true,
        headroom: 350_000_000,
        device: TesseraxSizeDevice {
            backend: "metal".to_string(),
            total: 11_489_037_517,
            free: Some(11_489_037_517),
        },
        host: Default::default(),
    };
    let (fits_16, _, eff_hr_16) =
        fits_live_free(mac_16gb_size.need, 4 * GIB, 0, &mac_16gb_size, &mac_16gb);
    assert!(fits_16);
    assert_eq!(eff_hr_16, 0);

    // 9. Unified memory defaults to 2 GiB (cap device/2).
    assert_eq!(default_headroom_bytes(0, true), 2 * GIB);
    assert_eq!(default_headroom_bytes(2 * GIB, true), GIB);
    assert_eq!(default_headroom_bytes(4 * GIB, true), 2 * GIB);
    assert_eq!(default_headroom_bytes(8 * GIB, true), 2 * GIB);
    let m5_device = (11.8 * GIB as f64).round() as u64;
    assert_eq!(default_headroom_bytes(m5_device, true), 2 * GIB);
    assert_eq!(default_headroom_bytes(16 * GIB, true), 2 * GIB);
    assert_eq!(default_headroom_bytes(25 * GIB, true), 2 * GIB);
    assert_eq!(default_headroom_bytes(128 * GIB, true), 2 * GIB);

    // Discrete GPU (shares_host_memory = false): 0 headroom by default (dedicated VRAM).
    for gib in [0, 2, 4, 8, 16, 24, 32, 96] {
        assert_eq!(default_headroom_bytes(gib * GIB, false), 0);
    }

    // 10. watchdog_threshold_bytes respects Metal OS reserve + 512 MiB emergency floor.
    let mac_m5 = parse_machine_json(
        r#"{"os":"macos","arch":"aarch64","device":"Apple M5","backend":"metal","shares_host_memory":true,"device_memory_gb":11.8,"device_free_gb":2.6,"host_memory_gb":16.0,"host_available_gb":2.6}"#,
        "mac-m5".into(),
    )
    .unwrap();
    let cuda_box = parse_machine_json(
        r#"{"os":"linux","arch":"x86_64","device":"RTX 4090","backend":"cuda","shares_host_memory":false,"device_memory_gb":24.0,"device_free_gb":20.0,"host_memory_gb":64.0,"host_available_gb":40.0}"#,
        "cuda".into(),
    )
    .unwrap();
    // CUDA uses headroom / 2, and 0 disables eviction.
    assert_eq!(watchdog_threshold_bytes(8 * GIB, Some(&cuda_box)), 4 * GIB);
    assert_eq!(watchdog_threshold_bytes(0, Some(&cuda_box)), 0);
    assert_eq!(watchdog_threshold_bytes(8 * GIB, None), 4 * GIB);
    // 4.2 GiB reserved. Headroom 4 GiB: 512 MiB floor.
    assert_eq!(
        watchdog_threshold_bytes(4 * GIB, Some(&mac_m5)),
        METAL_WATCHDOG_EMERGENCY_FLOOR_BYTES
    );
    // Default 2 GiB headroom: 512 MiB floor (< 2.6 GiB).
    let m5_default_hr = default_headroom_bytes(mac_m5.inventory.device_memory_bytes, true);
    let m5_default_thresh = watchdog_threshold_bytes(m5_default_hr, Some(&mac_m5));
    assert!(m5_default_thresh >= METAL_WATCHDOG_EMERGENCY_FLOOR_BYTES);
    assert!(m5_default_thresh < (2.6 * GIB as f64) as u64);
    // Legacy 8 GiB headroom: effective 3.8, threshold 1.9 GiB.
    let m5_legacy_thresh = watchdog_threshold_bytes(8 * GIB, Some(&mac_m5));
    assert!(m5_legacy_thresh < (2.6 * GIB as f64) as u64);
    // - headroom 0 disables watchdog even on Metal.
    assert_eq!(watchdog_threshold_bytes(0, Some(&mac_m5)), 0);
}

#[tokio::test]
async fn metal_watchdog_oom() {
    let state_dir = temp_state_dir("metal-16gb-watchdog");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    // Real 16 GB M5: working set 11.8, idle 2.6 GiB.
    let metal_machine = r#"{"os":"macos","arch":"aarch64","device":"Apple M5","backend":"metal","device_arch":"applegpu_g17g","driver":"","shares_host_memory":true,"device_memory_gb":11.8,"device_free_gb":2.6,"host_memory_gb":16.0,"host_available_gb":2.6}"#;
    let probe = parse_machine_json(metal_machine, "mac.lan".into()).unwrap();
    let device_mem = probe.inventory.device_memory_bytes;
    let need_str = (5 * GIB).to_string();
    let metal_free_str = device_mem.to_string();
    let wrapper = fake_tesserax_wrapper(
        &state_dir,
        &[
            ("FAKE_MACHINE", metal_machine),
            ("FAKE_NEED", &need_str),
            ("FAKE_SIZE_BACKEND", "metal"),
            ("FAKE_SIZE_DEVICE_FREE", &metal_free_str),
        ],
    );

    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.7".to_string(),
        true,
        device_mem,
        MockDiskReader::new(500 * GIB),
        MetricsStore::new(),
    );

    // Reclaimable file cache leaves idle macOS 2.6 GiB available.
    let idle_avail = (2.6 * GIB as f64) as u64;
    let mem_reader = MockMemoryReader::new(idle_avail);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let wd_handle = tokio::spawn(run_watchdog_with_interval(
        Arc::clone(&sup),
        Arc::clone(&mem_reader) as Arc<dyn MemoryReader>,
        Some(probe),
        Duration::from_millis(30),
        shutdown_rx,
    ));

    let inst = make_instance("aaaa99990010", "gemma-compact", 1, 6 * GIB, GIB, false);
    // Default headroom must NOT false-evict at 2.6 GiB.
    sup.apply_desired(DesiredState {
        settings: default_settings(default_headroom_bytes(device_mem, true)),
        keys: vec![],
        instances: vec![inst.clone()],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;
    wait_for_port_file(&paths, "aaaa99990010").await;

    // Wait well past 3 watchdog samples at 2.6 GiB.
    tokio::time::sleep(Duration::from_millis(250)).await;
    let statuses = sup.statuses().await;
    assert!(
        matches!(
            statuses[0].state,
            InstanceState::Fetching | InstanceState::Loading | InstanceState::Running
        ),
        "16 GB Metal must not false-evict at 2.6 GiB available with default headroom, got {:?}",
        statuses[0]
    );

    // Headroom 4 GiB: true OOM (< 512 MiB) still evicts.
    sup.apply_desired(DesiredState {
        settings: default_settings(4 * GIB),
        keys: vec![],
        instances: vec![inst],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;
    mem_reader.set(400 * (1u64 << 20)); // 400 MiB < 512 MiB emergency floor

    let mut statuses = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            statuses = sup.statuses().await;
            if statuses[0].state == InstanceState::Stopped {
                assert_eq!(statuses[0].reason, Some(InstanceReason::LowMemory));
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "timed out waiting for Metal watchdog emergency OOM eviction, got {:?}",
            statuses[0]
        )
    });

    let _ = shutdown_tx.send(true);
    let _ = wd_handle.await;
    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn live_fetch_full() {
    let state_dir = temp_state_dir("live-disk-full");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    // disk_bytes = 0 skips pre-fetch refusal. Live total exceeds free.
    let need_str = GIB.to_string();
    let wrapper = fake_tesserax_wrapper(
        &state_dir,
        &[
            ("FAKE_NEED", &need_str),
            (
                "FAKE_FETCH_STDERR",
                "download kindlingai/huge-live 0.0 B/20.0 GB 0%",
            ),
            ("FAKE_FETCH_DELAY_MS", "5000"),
        ],
    );

    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.7".to_string(),
        true,
        128 * GIB,
        MockDiskReader::new(10 * GIB),
        MetricsStore::new(),
    );

    let started = Instant::now();
    let inst = make_instance("aaaa77770001", "huge-live", 1, 2 * GIB, 0, false);
    sup.apply_desired(DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![inst],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;

    let mut st = Vec::new();
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            st = sup.statuses().await;
            if st[0].state == InstanceState::Failed {
                assert_eq!(st[0].reason, Some(InstanceReason::DiskFull));
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "timed out waiting for live DiskFull abort, state={:?}",
            st[0]
        )
    });

    assert!(
        started.elapsed() < Duration::from_secs(4),
        "fetch should have been terminated immediately, not after 5s delay"
    );
    assert!(
        !paths.instance_port_file("aaaa77770001").exists(),
        "tesserax serve must not start after live DiskFull abort"
    );

    let halted_raw = fs::read_to_string(paths.halted_file()).expect("read halted.json");
    let halted_val: Value = serde_json::from_str(&halted_raw).unwrap();
    assert_eq!(halted_val["aaaa77770001"]["reason"], "disk_full");

    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn fetch_total_progress() {
    let state_dir = temp_state_dir("live-disk-ok");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    // disk_bytes = 0, 2.0 GB live total fits 50 GiB.
    let need_str = GIB.to_string();
    let wrapper = fake_tesserax_wrapper(
        &state_dir,
        &[
            ("FAKE_NEED", &need_str),
            (
                "FAKE_FETCH_STDERR",
                "download kindlingai/ok-live 0.0 B/2.0 GB 0%",
            ),
            ("FAKE_FETCH_DELAY_MS", "400"),
        ],
    );

    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.7".to_string(),
        true,
        128 * GIB,
        MockDiskReader::new(50 * GIB),
        MetricsStore::new(),
    );

    let inst = make_instance("aaaa88880001", "ok-live", 1, 2 * GIB, 0, false);
    sup.apply_desired(DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![inst],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;

    // Observe FetchProgress.total populated from live stderr before fetch completes.
    let mut saw_live_total = false;
    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let st = sup.statuses().await;
            if let Some(ref prog) = st[0].progress
                && prog.total == 2_000_000_000
            {
                saw_live_total = true;
                break;
            }
            if paths.instance_port_file("aaaa88880001").exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        saw_live_total,
        "expected FetchProgress.total to reflect live reported 2.0 GB"
    );

    wait_for_port_file(&paths, "aaaa88880001").await;
    let st = sup.statuses().await;
    assert!(matches!(
        st[0].state,
        InstanceState::Loading | InstanceState::Running
    ));

    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn metal_blocks_overcommit() {
    let state_dir = temp_state_dir("metal-cerberus");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    // 32 GB M2 Max: `machine` clamps to 5.9, `size` 25.
    let metal_machine = r#"{"os":"macos","arch":"aarch64","device":"Apple M2 Max","backend":"metal","device_arch":"applegpu_g14s","driver":"","shares_host_memory":true,"device_memory_gb":25.0,"device_free_gb":5.9,"host_memory_gb":32.0,"host_available_gb":5.9}"#;
    let need_str = 11_132_104_192u64.to_string(); // 10.37 GiB
    let metal_free_str = (25 * GIB).to_string();
    let wrapper = fake_tesserax_wrapper(
        &state_dir,
        &[
            ("FAKE_MACHINE", metal_machine),
            ("FAKE_NEED", &need_str),
            ("FAKE_SIZE_BACKEND", "metal"),
            ("FAKE_SIZE_DEVICE_FREE", &metal_free_str),
        ],
    );

    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.7".to_string(),
        true,
        25 * GIB,
        MockDiskReader::new(500 * GIB),
        MetricsStore::new(),
    );

    // Reserve 7: effective 1. 11 fits (a), (c). 14 NoFit.
    let first = make_instance("aaaa99990001", "qwen4-mac", 1, 11 * GIB, GIB, false);
    let second = make_instance("aaaa99990002", "second-mac", 1, 14 * GIB, GIB, false);
    sup.apply_desired(DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![first, second],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;

    wait_for_port_file(&paths, "aaaa99990001").await;
    let statuses = sup.statuses().await;
    let s1 = statuses
        .iter()
        .find(|s| s.instance_id == "aaaa99990001")
        .unwrap();
    let s2 = statuses
        .iter()
        .find(|s| s.instance_id == "aaaa99990002")
        .unwrap();
    assert!(matches!(
        s1.state,
        InstanceState::Fetching | InstanceState::Loading | InstanceState::Running
    ));
    assert_eq!(s2.state, InstanceState::Failed);
    assert_eq!(s2.reason, Some(InstanceReason::NoFit));

    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn initial_headroom_split() {
    let state_dir = temp_state_dir("discrete-headroom-init");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    let discrete_24g = Supervisor::new(
        paths.clone(),
        PathBuf::from("/nonexistent/tesserax"),
        "0.6.9".to_string(),
        true,
        24 * GIB,
        false,
        MetricsStore::new(),
    );
    assert_eq!(discrete_24g.settings().await.headroom_bytes, 0);

    let discrete_16g = Supervisor::new(
        paths.clone(),
        PathBuf::from("/nonexistent/tesserax"),
        "0.6.9".to_string(),
        true,
        16 * GIB,
        false,
        MetricsStore::new(),
    );
    assert_eq!(discrete_16g.settings().await.headroom_bytes, 0);

    let unified_24g = Supervisor::new(
        paths,
        PathBuf::from("/nonexistent/tesserax"),
        "0.6.9".to_string(),
        true,
        24 * GIB,
        true,
        MetricsStore::new(),
    );
    assert_eq!(unified_24g.settings().await.headroom_bytes, 2 * GIB);

    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn refusals_write_logs() {
    let state_dir = temp_state_dir("pre-serve-logs");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    let need_str = GIB.to_string();
    let wrapper = fake_tesserax_wrapper(&state_dir, &[("FAKE_NEED", &need_str)]);

    // 2 GiB free, so 10 GiB disk_bytes trips disk_full.
    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.9".to_string(),
        true,
        128 * GIB,
        MockDiskReader::new(2 * GIB),
        MetricsStore::new(),
    );

    let mut bad_recipe = make_instance("bbbb11110001", "bad-recipe", 1, 2 * GIB, GIB, false);
    bad_recipe.recipe_toml = "[weights]\nhf = \"unpinned/repo\"\n".to_string();
    let gated_missing = make_instance("bbbb11110002", "gated-model", 1, 2 * GIB, GIB, true);
    let disk_full = make_instance("bbbb11110003", "disk-heavy", 1, 2 * GIB, 10 * GIB, false);

    sup.apply_desired(DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![bad_recipe, gated_missing, disk_full],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;

    for (id, expected_reason) in [
        ("bbbb11110001", "invalid_recipe"),
        ("bbbb11110002", "hf_token_missing"),
        ("bbbb11110003", "disk_full"),
    ] {
        let log_path = paths.instance_log_file(id);
        assert!(log_path.exists(), "missing refusal log for {id}");
        let mode = fs::metadata(&log_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o644, "unexpected log mode for {id}");
        let text = fs::read_to_string(&log_path).unwrap();
        assert!(
            text.contains(expected_reason),
            "log for {id} did not contain {expected_reason}: {text}"
        );
    }

    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn sync_reprobes_free() {
    let state_dir = temp_state_dir("live-device-free");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    let free_file = state_dir.join("free_gb.txt");
    fs::write(&free_file, "1.6").unwrap();

    let script_path = state_dir.join("dynamic-tesserax.sh");
    let script = format!(
        "#!/bin/sh\nFREE=$(cat \"{}\")\nprintf '{{\"os\":\"linux\",\"arch\":\"x86_64\",\"device\":\"RTX 3090\",\"backend\":\"cuda\",\"shares_host_memory\":false,\"device_memory_gb\":24.0,\"device_free_gb\":%s,\"host_memory_gb\":64.0,\"host_available_gb\":40.0}}\\n' \"$FREE\"\n",
        free_file.display()
    );
    fs::write(&script_path, script).unwrap();
    fs::set_permissions(&script_path, fs::Permissions::from_mode(0o755)).unwrap();

    let first = probe_live_device_free(&script_path, &paths, None)
        .await
        .expect("first live probe");
    assert_eq!(first, (1.6 * GIB as f64).round() as u64);

    // Next sync probe must reflect 23.4 GiB free VRAM.
    fs::write(&free_file, "23.4").unwrap();
    let second = probe_live_device_free(&script_path, &paths, Some(first))
        .await
        .expect("second live probe");
    assert_eq!(second, (23.4 * GIB as f64).round() as u64);

    // If probing fails, fall back cleanly to the previous reading.
    let fallback =
        probe_live_device_free(Path::new("/nonexistent/tesserax"), &paths, Some(second)).await;
    assert_eq!(fallback, Some(second));

    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn discrete_zero_headroom() {
    let state_dir = temp_state_dir("discrete-zero-headroom");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    // 24 GiB RTX 3090, 23.7 GiB free, headroom 0.
    let cuda_machine = r#"{"os":"linux","arch":"x86_64","device":"RTX 3090","backend":"cuda","device_arch":"sm_86","driver":"550.54","shares_host_memory":false,"device_memory_gb":24.0,"device_free_gb":23.7,"host_memory_gb":64.0,"host_available_gb":40.0}"#;
    let probe = parse_machine_json(cuda_machine, "titan".into()).unwrap();
    let device_mem = probe.inventory.device_memory_bytes;
    let need_str = (23 * GIB).to_string();
    let wrapper = fake_tesserax_wrapper(
        &state_dir,
        &[("FAKE_MACHINE", cuda_machine), ("FAKE_NEED", &need_str)],
    );

    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.9".to_string(),
        true,
        device_mem,
        MockDiskReader::new(500 * GIB),
        MetricsStore::new(),
    );

    // Headroom 0 must NOT evict, even at 0 available.
    let mem_reader = MockMemoryReader::new(0);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let wd_handle = tokio::spawn(run_watchdog_with_interval(
        Arc::clone(&sup),
        Arc::clone(&mem_reader) as Arc<dyn MemoryReader>,
        Some(probe),
        Duration::from_millis(25),
        shutdown_rx,
    ));

    // 23 GiB fits at headroom 0. Second 2 GiB: NoFit.
    let big = make_instance("cccc11110001", "qwen4-23g", 1, 23 * GIB, GIB, false);
    let overflow = make_instance("cccc11110002", "overflow-2g", 1, 2 * GIB, GIB, false);
    sup.apply_desired(DesiredState {
        settings: default_settings(default_headroom_bytes(device_mem, false)),
        keys: vec![],
        instances: vec![big, overflow],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;

    wait_for_port_file(&paths, "cccc11110001").await;
    // Wait well past 3 watchdog samples at 0 available.
    tokio::time::sleep(Duration::from_millis(200)).await;

    let statuses = sup.statuses().await;
    let s1 = statuses
        .iter()
        .find(|s| s.instance_id == "cccc11110001")
        .unwrap();
    let s2 = statuses
        .iter()
        .find(|s| s.instance_id == "cccc11110002")
        .unwrap();
    assert!(
        matches!(
            s1.state,
            InstanceState::Fetching | InstanceState::Loading | InstanceState::Running
        ),
        "23 GiB model on 24 GiB discrete GPU with headroom=0 must stay active, got {:?}",
        s1.state
    );
    assert_eq!(s2.state, InstanceState::Failed);
    assert_eq!(s2.reason, Some(InstanceReason::NoFit));

    let _ = shutdown_tx.send(true);
    let _ = wd_handle.await;
    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn raised_context_budget() {
    let state_dir = temp_state_dir("knob-raised-serve");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    // 24 GiB, budget 14, raised max_model_len: need 18 GiB.
    let need_bytes = 18 * GIB;
    let capture_path = state_dir.join("serve-tessera-memory.txt");
    let bin = fake_tesserax_bin();
    let wrapper = state_dir.join("fake-tesserax-capture.sh");
    let script = format!(
        "#!/bin/sh\n\
export FAKE_BACKEND='cuda'\n\
export FAKE_SHARES_HOST_MEMORY='0'\n\
export FAKE_DEVICE_MEMORY_GB='24.0'\n\
export FAKE_DEVICE_FREE_GB='22.0'\n\
export FAKE_HOST_MEMORY_GB='64.0'\n\
export FAKE_HOST_AVAILABLE_GB='48.0'\n\
export FAKE_NEED='{need_bytes}'\n\
for arg in \"$@\"; do\n\
  if [ \"$arg\" = \"serve\" ]; then\n\
    printf '%s' \"$TESSERA_MEMORY\" > '{}'\n\
  fi\n\
done\n\
exec '{}' \"$@\"\n",
        capture_path.display(),
        bin.display(),
    );
    fs::write(&wrapper, script).unwrap();
    let mut perms = fs::metadata(&wrapper).unwrap().permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&wrapper, perms).unwrap();

    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.11".to_string(),
        true,
        24 * GIB,
        MockDiskReader::new(500 * GIB),
        MetricsStore::new(),
    );

    let mut inst = make_instance("dddd11110001", "qwen-long-ctx", 1, 14 * GIB, GIB, false);
    inst.knobs = InstanceKnobs {
        max_model_len: Some(32768),
        slots: None,
        served_model_name: None,
        kv_cache_tokens: None,
        default_reasoning_effort: None,
    };

    sup.apply_desired(DesiredState {
        settings: default_settings(2 * GIB),
        keys: vec![],
        instances: vec![inst],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;

    wait_for_port_file(&paths, "dddd11110001").await;

    let statuses = sup.statuses().await;
    assert_eq!(statuses.len(), 1);
    assert!(
        matches!(
            statuses[0].state,
            InstanceState::Loading | InstanceState::Running
        ),
        "knob-raised instance should be admitted and running, got {:?}",
        statuses[0]
    );
    assert_eq!(statuses[0].need_bytes, Some(need_bytes));
    assert_eq!(
        sup.active_budget_sum().await,
        need_bytes,
        "effective active budget must reflect admitted need >= budget_bytes"
    );

    let captured = fs::read_to_string(&capture_path).expect("serve should record TESSERA_MEMORY");
    assert_eq!(
        captured.trim(),
        need_bytes.to_string(),
        "tesserax serve must receive TESSERA_MEMORY = budget_bytes.max(need)"
    );

    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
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

#[tokio::test]
async fn live_needs_engine() {
    let (sup, paths, state_dir) = apply_live("0.7.6", live_instance("eeee11110001", "talk")).await;

    let statuses = sup.statuses().await;
    assert_eq!(statuses[0].state, InstanceState::Failed);
    assert_eq!(
        statuses[0].reason,
        Some(InstanceReason::UnsupportedTesserax)
    );
    assert!(!paths.instance_port_file("eeee11110001").exists());
    let log = fs::read_to_string(paths.instance_log_file("eeee11110001")).unwrap();
    assert!(
        log.contains("unsupported_tesserax") && log.contains("0.8.0"),
        "log: {log}"
    );

    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn live_is_admitted() {
    let (sup, paths, state_dir) = apply_live("0.8.0", live_instance("eeee11110002", "talk")).await;
    wait_for_port_file(&paths, "eeee11110002").await;

    let statuses = sup.statuses().await;
    assert!(
        matches!(
            statuses[0].state,
            InstanceState::Loading | InstanceState::Running
        ),
        "{:?}",
        statuses[0]
    );
    assert_eq!(statuses[0].need_bytes, Some(GIB));

    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn live_refuses_mismatch() {
    let mut wrong_workload = live_instance("eeee11110003", "talk");
    wrong_workload.workload = "llm".to_string();
    let mut clustered = live_instance("eeee11110004", "talk2");
    clustered.cluster = Some(kindling::proto::ClusterSpec {
        run_id: "run".to_string(),
        rank: 0,
        peers: vec![],
        verbs: vec![],
        launch_at: None,
        mentat: None,
    });
    for inst in [wrong_workload, clustered] {
        let id = inst.instance_id.clone();
        let (sup, paths, state_dir) = apply_live("0.8.0", inst).await;
        let statuses = sup.statuses().await;
        assert_eq!(
            statuses[0].reason,
            Some(InstanceReason::InvalidRecipe),
            "{id}"
        );
        assert!(!paths.instance_port_file(&id).exists());
        sup.stop_all().await;
        let _ = fs::remove_dir_all(&state_dir);
    }
}

#[tokio::test]
async fn load_progress_health() {
    let state_dir = temp_state_dir("load-progress");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    let health = state_dir.join("health503.json");
    let warm = serde_json::json!({"error": {"code": 503}, "progress": [
        {"id": 1, "parent": null, "name": "load secret-model", "unit": "items", "done": 0, "total": null},
        {"id": 2, "parent": 1, "name": "warm plans", "unit": "items", "done": 3, "total": 20},
        {"id": 3, "parent": 2, "name": "warm decode 4", "unit": "items", "done": 0, "total": null},
    ]});
    fs::write(&health, warm.to_string()).unwrap();
    let wrapper = fake_tesserax_wrapper(
        &state_dir,
        &[("FAKE_HEALTH_503_FILE", health.to_str().unwrap())],
    );
    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.6.7".to_string(),
        true,
        128 * GIB,
        MockDiskReader::new(500 * GIB),
        MetricsStore::new(),
    );
    let id = "aaaa99990001";
    sup.apply_desired(DesiredState {
        settings: default_settings(8 * GIB),
        instances: vec![make_instance(id, "demo", 1, 2 * GIB, 0, false)],
        ..Default::default()
    })
    .await;

    async fn until(
        sup: &Supervisor,
        what: &str,
        mut f: impl FnMut(&kindling::proto::InstanceStatus) -> bool,
    ) {
        let mut st = Vec::new();
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                st = sup.statuses().await;
                if f(&st[0]) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {what}: {:?}", st[0]));
    }

    // Parent's count shows, unknown child ignored, no name leaks.
    until(&sup, "warm plans progress", |s| {
        s.progress
            .as_ref()
            .is_some_and(|p| (p.done, p.total) == (3, 20))
    })
    .await;
    let st = sup.statuses().await;
    assert_eq!(st[0].state, InstanceState::Loading);
    let wire = serde_json::to_value(st[0].progress.as_ref().unwrap()).unwrap();
    assert_eq!(wire["phase"], "warming");
    assert!(wire["elapsed_s"].is_u64());
    assert!(!wire.to_string().contains("secret"));

    // Unparseable and older bodies keep loading with last count.
    for body in [
        "not json",
        r#"{"error":{"code":503}}"#,
        r#"{"progress":[]}"#,
    ] {
        fs::write(&health, body).unwrap();
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let st = sup.statuses().await;
        assert_eq!(st[0].state, InstanceState::Loading, "{body}");
        assert_eq!(st[0].progress.as_ref().map(|p| p.total), Some(20), "{body}");
    }

    // A new step replaces it, timed from load start.
    let compiling = serde_json::json!({"progress": [
        {"id": 7, "parent": null, "name": "compile", "unit": "items", "done": 5, "total": null},
    ]});
    fs::write(&health, compiling.to_string()).unwrap();
    until(&sup, "compile progress", |s| {
        s.progress.as_ref().is_some_and(|p| {
            serde_json::to_value(p).unwrap()["phase"] == "compiling" && (p.done, p.total) == (5, 0)
        })
    })
    .await;

    // Ready clears progress and records the phase timings.
    fs::remove_file(&health).unwrap();
    until(&sup, "running", |s| s.state == InstanceState::Running).await;
    let st = sup.statuses().await;
    assert!(st[0].progress.is_none());
    let timings: Value = serde_json::from_slice(
        &fs::read(paths.instance_dir(id).join("load-timings.json")).unwrap(),
    )
    .unwrap();
    let phases: Vec<_> = timings["phases"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["phase"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(phases, ["warming", "compiling"]);
    assert!(timings["port_s"].is_f64() && timings["ready_s"].is_f64());

    sup.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[cfg(unix)]
#[tokio::test]
async fn size_enospc_reports_disk_full_and_disk_check_runs_before_size() {
    use std::os::unix::fs::PermissionsExt;

    let state_dir = temp_state_dir("size-enospc");
    let paths = Paths::with_root(state_dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();

    // Fake tesserax that logs when `size` runs and fails with ENOSPC.
    let size_ran = state_dir.join("size-ran");
    let wrapper = state_dir.join("enospc-tesserax");
    let script = format!(
        "#!/bin/sh\n\
for arg in \"$@\"; do\n\
  if [ \"$arg\" = \"size\" ]; then\n\
    touch \"{}\"\n\
    echo \"error: No space left on device (os error 28)\" >&2\n\
    exit 1\n\
  fi\n\
done\n\
exec '{}' \"$@\"\n",
        size_ran.display(),
        fake_tesserax_bin().display()
    );
    fs::write(&wrapper, script).unwrap();
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o755)).unwrap();

    // 1. When disk_bytes > 0 exceeds free space, disk check fails BEFORE `tesserax size` runs.
    let low_disk_sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper.clone(),
        "0.8.0".to_string(),
        true,
        128 * GIB,
        MockDiskReader::new(2 * GIB),
        MetricsStore::new(),
    );
    let inst_known = make_instance("aaaa99990001", "known-disk", 1, 2 * GIB, 10 * GIB, false);
    low_disk_sup
        .apply_desired(DesiredState {
            settings: default_settings(8 * GIB),
            keys: vec![],
            instances: vec![inst_known],
            remove_weights: vec![],
            ..Default::default()
        })
        .await;
    let st = low_disk_sup.statuses().await;
    assert_eq!(st[0].state, InstanceState::Failed);
    assert_eq!(st[0].reason, Some(InstanceReason::DiskFull));
    assert!(
        !size_ran.exists(),
        "tesserax size must not run when static disk check already failed"
    );

    // 2. When disk_bytes == 0 (unknown) and `tesserax size` fails with ENOSPC -> DiskFull (not NoFit).
    let sup = Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        "0.8.0".to_string(),
        true,
        128 * GIB,
        MockDiskReader::new(50 * GIB),
        MetricsStore::new(),
    );
    let inst_unknown = make_instance("aaaa99990002", "unknown-disk", 1, 2 * GIB, 0, false);
    sup.apply_desired(DesiredState {
        settings: default_settings(8 * GIB),
        keys: vec![],
        instances: vec![inst_unknown],
        remove_weights: vec![],
        ..Default::default()
    })
    .await;
    let st2 = sup.statuses().await;
    assert_eq!(st2[0].state, InstanceState::Failed);
    assert_eq!(st2[0].reason, Some(InstanceReason::DiskFull));
    assert!(size_ran.exists(), "tesserax size should have run");

    let _ = fs::remove_dir_all(&state_dir);
}
