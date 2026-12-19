use crate::{fake_tesserax_bin, temp_state_dir};
use kindling_core::machine::parse_machine_json;
use kindling_core::metrics::MetricsStore;
use kindling_core::paths::{InstallMode, Paths};
use kindling_core::proto::{
    DesiredInstance, DesiredSettings, DesiredState, InstanceKnobs, default_headroom_bytes,
};
use kindling_runtime::guard::{DiskReader, GIB, MemoryReader, run_watchdog_with_interval};
use kindling_runtime::supervisor::Supervisor;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::watch;
pub mod live;

pub mod memory;

/// Per-test `fake_tesserax` wrapper, so parallel tests never mutate env.
pub fn fake_tesserax_wrapper(dir: &Path, envs: &[(&str, &str)]) -> PathBuf {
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

pub struct MockMemoryReader {
    pub avail: AtomicU64,
}

impl MockMemoryReader {
    pub fn new(initial: u64) -> Arc<Self> {
        Arc::new(Self {
            avail: AtomicU64::new(initial),
        })
    }

    pub fn set(&self, val: u64) {
        self.avail.store(val, Ordering::SeqCst);
    }
}

impl MemoryReader for MockMemoryReader {
    fn host_available_bytes(&self) -> u64 {
        self.avail.load(Ordering::SeqCst)
    }
}

struct MockDiskReader {
    pub free: AtomicU64,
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

pub fn make_recipe(repo_name: &str, model_name: &str) -> String {
    crate::make_recipe(repo_name, model_name, 8192)
}

pub fn make_instance(
    id: &str,
    name: &str,
    start_seq: u64,
    budget_bytes: u64,
    disk_bytes: u64,
    gated: bool,
) -> DesiredInstance {
    DesiredInstance {
        gated,
        budget_bytes,
        disk_bytes,
        ..crate::sample_instance(id, name, start_seq, 8192)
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

pub async fn wait_for_port_file(paths: &Paths, instance_id: &str) {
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

pub fn live_instance(id: &str, name: &str) -> DesiredInstance {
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

pub async fn apply_live(engine: &str, inst: DesiredInstance) -> (Arc<Supervisor>, Paths, PathBuf) {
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
        true,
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

pub fn test_paths(label: &str) -> (std::path::PathBuf, Paths) {
    let dir = temp_state_dir(label);
    let paths = Paths::with_root(dir.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    (dir, paths)
}

pub fn test_supervisor(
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
        true,
        MockDiskReader::new(disk),
        MetricsStore::new(),
    )
}

pub fn desired_state(headroom: u64, instances: Vec<DesiredInstance>) -> DesiredState {
    DesiredState {
        settings: default_settings(headroom),
        instances,
        ..Default::default()
    }
}

pub fn need_wrapper(dir: &Path, need: u64) -> PathBuf {
    fake_tesserax_wrapper(dir, &[("FAKE_NEED", &need.to_string())])
}

pub fn start_watchdog(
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

pub fn low_memory(state_dir: &Path, paths: &Paths) -> Arc<Supervisor> {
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

pub async fn admit_pair(sup: &Arc<Supervisor>, paths: &Paths) {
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

pub fn crash_once(dir: &Path, paths: &Paths) -> Arc<Supervisor> {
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

pub async fn start_pair(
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

pub fn seed_weights(paths: &Paths) -> (PathBuf, PathBuf) {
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

pub async fn delete_weights(sup: &Arc<Supervisor>) {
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

pub async fn load_warming(state_dir: &Path, paths: &Paths) -> (Arc<Supervisor>, PathBuf) {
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

pub fn full_disk(state_dir: &Path) -> (PathBuf, PathBuf) {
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

pub async fn cleanup(sup: &Supervisor, dir: &Path) {
    sup.stop_all().await;
    let _ = fs::remove_dir_all(dir);
}

pub fn demo_state(id: &str) -> DesiredState {
    desired_state(
        8 * GIB,
        vec![make_instance(id, "demo", 1, 8 * GIB, GIB, false)],
    )
}

pub async fn stop_watchdog(tx: watch::Sender<bool>, handle: tokio::task::JoinHandle<()>) {
    let _ = tx.send(true);
    let _ = handle.await;
}
