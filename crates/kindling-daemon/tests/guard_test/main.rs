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

fn test_paths(label: &str) -> (std::path::PathBuf, Paths) {
    let dir = temp_state_dir(label);
    let paths = Paths::with_root(dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    (dir, paths)
}

fn test_supervisor(
    paths: &Paths,
    wrapper: PathBuf,
    version: &str,
    memory: u64,
    disk: u64,
) -> Arc<Supervisor> {
    Supervisor::with_disk_reader(
        paths.clone(),
        wrapper,
        version.to_string(),
        true,
        memory,
        MockDiskReader::new(disk),
        MetricsStore::new(),
    )
}

fn desired_state(headroom: u64, instances: Vec<DesiredInstance>) -> DesiredState {
    DesiredState {
        settings: default_settings(headroom),
        instances,
        ..Default::default()
    }
}

fn need_wrapper(dir: &Path, need: u64) -> PathBuf {
    fake_tesserax_wrapper(dir, &[("FAKE_NEED", &need.to_string())])
}

async fn check_capacity(sup: &Supervisor, first_id: &str, second_id: &str) {
    let statuses = sup.statuses().await;
    let first = statuses.iter().find(|s| s.instance_id == first_id).unwrap();
    let second = statuses
        .iter()
        .find(|s| s.instance_id == second_id)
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
}

fn start_watchdog(
    sup: &Arc<Supervisor>,
    mem_reader: &Arc<MockMemoryReader>,
    probe: Option<kindling_core::machine::MachineProbe>,
    ms: u64,
) -> (watch::Sender<bool>, tokio::task::JoinHandle<()>) {
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(run_watchdog_with_interval(
        sup.clone(),
        mem_reader.clone(),
        probe,
        Duration::from_millis(ms),
        rx,
    ));
    (tx, handle)
}

async fn expect_failure(sup: &Supervisor, reason: InstanceReason) {
    let statuses = sup.statuses().await;
    assert_eq!(statuses.len(), 1);
    assert_eq!(statuses[0].state, InstanceState::Failed);
    assert_eq!(statuses[0].reason, Some(reason));
}

fn check_budget_log(paths: &Paths) {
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
}

fn low_memory(state_dir: &Path, paths: &Paths) -> Arc<Supervisor> {
    // need 2 + headroom 8 exceeds 5 GiB free.
    let need_str = (2 * GIB).to_string();
    let wrapper = fake_tesserax_wrapper(
        state_dir,
        &[
            ("FAKE_NEED", &need_str),
            ("FAKE_DEVICE_FREE_GB", "5.0"),
            ("FAKE_HOST_AVAILABLE_GB", "5.0"),
        ],
    );

    test_supervisor(paths, wrapper, "0.6.7", 128 * GIB, 500 * GIB)
}

async fn admit_pair(sup: &Arc<Supervisor>, paths: &Paths) {
    sup.apply_desired(desired_state(
        8 * GIB,
        vec![
            make_instance("aaaa22220001", "first-model", 1, 7 * GIB, GIB, false),
            make_instance("aaaa22220002", "second-model", 1, 7 * GIB, GIB, false),
        ],
    ))
    .await;
    wait_for_port_file(paths, "aaaa22220001").await;
}

fn crash_once(dir: &Path, paths: &Paths) -> Arc<Supervisor> {
    let wrapper = dir.join("fail-once.sh");
    let script = format!(
        "#!/bin/sh\nif [ \"$3\" = serve ] && mkdir '{}' 2>/dev/null; then exit 1; fi\nexec '{}' \"$@\"\n",
        dir.join("first-attempt").display(),
        fake_tesserax_bin().display()
    );
    fs::write(&wrapper, script).unwrap();
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o755)).unwrap();

    test_supervisor(paths, wrapper, "0.6.7", 20 * GIB, 500 * GIB)
}

async fn wait_recovery(sup: &Arc<Supervisor>, paths: &Paths) -> bool {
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
    saw_backoff
}

async fn start_pair(
    sup: &Arc<Supervisor>,
    paths: &Paths,
) -> (DesiredInstance, DesiredInstance, DesiredState) {
    let older = make_instance("aaaa33330001", "older-model", 1, 4 * GIB, GIB, false);
    let newer = make_instance("aaaa33330002", "newer-model", 1, 4 * GIB, GIB, false);

    // Start older first, then newer so started_order(newer) > started_order(older).
    sup.apply_desired(desired_state(8 * GIB, vec![older.clone()]))
        .await;
    wait_for_port_file(paths, "aaaa33330001").await;

    let both = desired_state(8 * GIB, vec![older.clone(), newer.clone()]);
    sup.apply_desired(both.clone()).await;
    wait_for_port_file(paths, "aaaa33330002").await;
    (older, newer, both)
}

async fn trigger_watchdog(mem_reader: &MockMemoryReader, sup: &Arc<Supervisor>) {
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
}

async fn check_eviction(sup: &Arc<Supervisor>, paths: &Paths) {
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
}

async fn check_halted(sup: &Arc<Supervisor>, both: DesiredState) {
    // Re-applying SAME start_seq = 1 must NOT restart `aaaa33330002`.
    sup.apply_desired(both).await;
    let statuses_after_same = sup.statuses().await;
    let newer_same = statuses_after_same
        .iter()
        .find(|s| s.instance_id == "aaaa33330002")
        .unwrap();
    assert_eq!(newer_same.state, InstanceState::Stopped);
    assert_eq!(newer_same.reason, Some(InstanceReason::LowMemory));
}

async fn retry_newer(
    sup: &Arc<Supervisor>,
    paths: &Paths,
    older: DesiredInstance,
    newer: DesiredInstance,
) {
    // Bumping start_seq to 2 allows the reconciler to restart `aaaa33330002`.
    let _ = fs::remove_file(paths.instance_port_file("aaaa33330002"));
    let mut newer = newer;
    newer.start_seq = 2;
    sup.apply_desired(desired_state(8 * GIB, vec![older, newer]))
        .await;
    wait_for_port_file(paths, "aaaa33330002").await;

    let statuses_restarted = sup.statuses().await;
    let newer_restarted = statuses_restarted
        .iter()
        .find(|s| s.instance_id == "aaaa33330002")
        .unwrap();
    assert!(matches!(
        newer_restarted.state,
        InstanceState::Fetching | InstanceState::Loading | InstanceState::Running
    ));
}

fn seed_weights(paths: &Paths) -> (PathBuf, PathBuf) {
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
    (sentinel, used_dir)
}

async fn delete_weights(sup: &Arc<Supervisor>) {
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
}

async fn check_weights(sup: &Arc<Supervisor>, paths: &Paths, sentinel: &Path, used_dir: &Path) {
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
}

async fn retry_cached(paths: &Paths, sup: &Arc<Supervisor>, gated_inst: DesiredInstance) {
    // Cached repo skips disk check once start_seq rises.
    let cached_dir = paths
        .recipes_hf_dir()
        .join("kindlingai/gated-model/0123456789abcdef0123456789abcdef01234567");
    fs::create_dir_all(&cached_dir).unwrap();
    fs::write(cached_dir.join("model.safetensors"), b"weights").unwrap();

    let mut retried = gated_inst;
    retried.start_seq = 2;
    sup.apply_desired(desired_state(8 * GIB, vec![retried]))
        .await;
    wait_for_port_file(paths, "aaaa55550001").await;

    let st = sup.statuses().await;
    assert!(matches!(
        st[0].state,
        InstanceState::Fetching | InstanceState::Loading | InstanceState::Running
    ));
}

fn free_memory() {
    // Shared-host CUDA/ROCm takes min(device_free, host_avail).
    let cuda_shared = parse_machine_json(
        r#"{"os":"linux","arch":"aarch64","device":"GB10","backend":"cuda","shares_host_memory":true,"device_memory_gb":128.0,"device_free_gb":80.0,"host_memory_gb":128.0,"host_available_gb":60.0}"#,
        "spark".into(),
    )
    .unwrap();
    assert_eq!(effective_free_bytes(&cuda_shared), 60 * GIB);
    assert!(live_free_fits(50 * GIB, 8 * GIB, &cuda_shared));
    assert!(!live_free_fits(55 * GIB, 8 * GIB, &cuda_shared));

    // Metal with null device_free_gb falls back to host_available_bytes.
    let metal_null = parse_machine_json(
        r#"{"os":"macos","arch":"aarch64","device":"M4 Pro","backend":"metal","shares_host_memory":true,"device_memory_gb":48.0,"device_free_gb":null,"host_memory_gb":48.0,"host_available_gb":30.0}"#,
        "mac".into(),
    )
    .unwrap();
    assert_eq!(effective_free_bytes(&metal_null), 30 * GIB);

    // Null device_free_gb falls back to device_memory_bytes (size.rs).
    let discrete_null = parse_machine_json(
        r#"{"os":"linux","arch":"x86_64","device":"RTX 5090","backend":"cuda","shares_host_memory":false,"device_memory_gb":32.0,"device_free_gb":null,"host_memory_gb":64.0,"host_available_gb":40.0}"#,
        "box".into(),
    )
    .unwrap();
    assert_eq!(effective_free_bytes(&discrete_null), 32 * GIB);
}

fn cgroup_paths() {
    // `/proc/self/cgroup` v2 parsing.
    assert_eq!(
        parse_cgroup_v2_path("0::/system.slice/kindling.service\n"),
        Some("system.slice/kindling.service".to_string())
    );
    assert_eq!(parse_cgroup_v2_path("1:name=systemd:/foo\n"), None);
}

fn valid_repos() {
    // Weight repo allowlist regex + traversal rejection.
    assert!(is_valid_weight_repo("kindlingai/inkling-2-mini_v1.0"));
    assert!(!is_valid_weight_repo("../x"));
    assert!(!is_valid_weight_repo("kindlingai/.."));
    assert!(!is_valid_weight_repo("kindlingai/a..b"));
    assert!(!is_valid_weight_repo(".hidden/repo"));
    assert!(!is_valid_weight_repo("a/b/c"));
    assert!(!is_valid_weight_repo("only-one-segment"));
}

fn disk_defaults() {
    // Accept zero, omitted, or null disk_bytes.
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
}

fn fetch_samples() {
    // Live `tesserax fetch` progress line parser.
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
}

fn metal_reserve() {
    // Metal effective headroom avoids double-counting macOS's built-in OS reservation.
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
}

fn headroom_defaults() {
    // Unified memory defaults to 2 GiB (cap device/2).
    assert_eq!(default_headroom_bytes(0, true), 2 * GIB);
    assert_eq!(default_headroom_bytes(2 * GIB, true), GIB);
    assert_eq!(default_headroom_bytes(4 * GIB, true), 2 * GIB);
    assert_eq!(default_headroom_bytes(8 * GIB, true), 2 * GIB);
    let m5_device = (11.8 * GIB as f64).round() as u64;
    assert_eq!(default_headroom_bytes(m5_device, true), 2 * GIB);
    assert_eq!(default_headroom_bytes(16 * GIB, true), 2 * GIB);
    assert_eq!(default_headroom_bytes(25 * GIB, true), 2 * GIB);
    assert_eq!(default_headroom_bytes(128 * GIB, true), 2 * GIB);

    // Dedicated VRAM defaults to zero headroom.
    for gib in [0, 2, 4, 8, 16, 24, 32, 96] {
        assert_eq!(default_headroom_bytes(gib * GIB, false), 0);
    }
}

fn watchdog_thresholds() {
    // Respect Metal reserve and the 512 MiB emergency floor.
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

async fn load_warming(state_dir: &Path, paths: &Paths) -> (Arc<Supervisor>, PathBuf) {
    let health = state_dir.join("health503.json");
    let warm = serde_json::json!({"error": {"code": 503}, "progress": [
        {"id": 1, "parent": null, "name": "load secret-model", "unit": "items", "done": 0, "total": null},
        {"id": 2, "parent": 1, "name": "warm plans", "unit": "items", "done": 3, "total": 20},
        {"id": 3, "parent": 2, "name": "warm decode 4", "unit": "items", "done": 0, "total": null},
    ]});
    fs::write(&health, warm.to_string()).unwrap();
    let wrapper = fake_tesserax_wrapper(
        state_dir,
        &[("FAKE_HEALTH_503_FILE", health.to_str().unwrap())],
    );
    let sup = test_supervisor(paths, wrapper, "0.6.7", 128 * GIB, 500 * GIB);
    let id = "aaaa99990001";
    sup.apply_desired(desired_state(
        8 * GIB,
        vec![make_instance(id, "demo", 1, 2 * GIB, 0, false)],
    ))
    .await;
    (sup, health)
}

async fn until(sup: &Supervisor, what: &str, f: fn(&kindling_core::proto::InstanceStatus) -> bool) {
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

async fn check_warming(sup: &Arc<Supervisor>) {
    // Parent's count shows, unknown child ignored, no name leaks.
    until(sup, "warm plans progress", |s| {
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
}

async fn keep_progress(sup: &Arc<Supervisor>, health: &Path) {
    // Unparseable and older bodies keep loading with last count.
    for body in [
        "not json",
        r#"{"error":{"code":503}}"#,
        r#"{"progress":[]}"#,
    ] {
        fs::write(health, body).unwrap();
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let st = sup.statuses().await;
        assert_eq!(st[0].state, InstanceState::Loading, "{body}");
        assert_eq!(st[0].progress.as_ref().map(|p| p.total), Some(20), "{body}");
    }
}

async fn check_compile(sup: &Arc<Supervisor>, health: &Path) {
    // A new step replaces it, timed from load start.
    let compiling = serde_json::json!({"progress": [
        {"id": 7, "parent": null, "name": "compile", "unit": "items", "done": 5, "total": null},
    ]});
    fs::write(health, compiling.to_string()).unwrap();
    until(sup, "compile progress", |s| {
        s.progress.as_ref().is_some_and(|p| {
            serde_json::to_value(p).unwrap()["phase"] == "compiling" && (p.done, p.total) == (5, 0)
        })
    })
    .await;
}

async fn check_timings(sup: &Arc<Supervisor>, paths: &Paths, health: &Path) {
    // Ready clears progress and records the phase timings.
    fs::remove_file(health).unwrap();
    until(sup, "running", |s| s.state == InstanceState::Running).await;
    let st = sup.statuses().await;
    assert!(st[0].progress.is_none());
    let timings: Value = serde_json::from_slice(
        &fs::read(paths.instance_dir("aaaa99990001").join("load-timings.json")).unwrap(),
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
}

fn full_disk(state_dir: &Path) -> (PathBuf, PathBuf) {
    // Fake tesserax logs `size` calls and fails with ENOSPC.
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
    (wrapper, size_ran)
}

async fn cleanup(sup: &Supervisor, dir: &Path) {
    sup.stop_all().await;
    let _ = fs::remove_dir_all(dir);
}

fn demo_state(id: &str) -> DesiredState {
    desired_state(
        8 * GIB,
        vec![make_instance(id, "demo", 1, 8 * GIB, GIB, false)],
    )
}

async fn stop_watchdog(tx: watch::Sender<bool>, handle: tokio::task::JoinHandle<()>) {
    let _ = tx.send(true);
    let _ = handle.await;
}

fn check_free_log(paths: &Paths) {
    let log_path = paths.instance_log_file("aaaa11110002");
    assert!(log_path.exists(), "no_fit refusal must create instance log");
    let log_text = fs::read_to_string(&log_path).unwrap();
    assert!(log_text.contains("no_fit"), "log: {log_text}");
    assert!(log_text.contains("effective_free="), "log: {log_text}");
}

async fn gated_refusals(sup: &Arc<Supervisor>, paths: &Paths) -> DesiredInstance {
    // Gated instance with absent hf_token -> Failed / HfTokenMissing.
    let gated_inst = make_instance("aaaa55550001", "gated-model", 1, 2 * GIB, GIB, true);
    for (token, reason) in [
        (None, InstanceReason::HfTokenMissing),
        (Some("   \n"), InstanceReason::HfTokenMissing),
        (Some("hf_valid_token_123\n"), InstanceReason::DiskFull),
    ] {
        if let Some(value) = token {
            fs::write(paths.hf_token_file(), value).unwrap();
        }
        sup.apply_desired(desired_state(8 * GIB, vec![gated_inst.clone()]))
            .await;
        let st = sup.statuses().await;
        assert_eq!(st[0].state, InstanceState::Failed, "token={token:?}");
        assert_eq!(st[0].reason, Some(reason), "token={token:?}");
    }
    gated_inst
}

mod admission_test;
mod live_test;
mod memory_test;
