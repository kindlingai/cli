// The fake `tesserax` is driven through a shell wrapper, so these run on Unix hosts only.
#![cfg(unix)]

use kindling::downloads::{DownloadManager, DownloadPin, LocationState};
use kindling::guard::{DiskReader, scan_weights_dir};
use kindling::paths::{InstallMode, Paths};
use serde_json::Value;
use std::collections::BTreeSet;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};
use tokio::sync::watch;

const REPO: &str = "owner/name";
const REV: &str = "0123456789abcdef0123456789abcdef01234567";
const OTHER: &str = "fedcba9876543210fedcba9876543210fedcba98";

static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);
static FAKE_TESSERAX_BIN: LazyLock<PathBuf> = LazyLock::new(build_fake_tesserax);

struct PlentyOfDisk;
impl DiskReader for PlentyOfDisk {
    fn disk_free_bytes(&self, _path: &Path) -> u64 {
        u64::MAX / 2
    }
}

fn temp_state_dir(prefix: &str) -> PathBuf {
    let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "kindling-dl-test-{prefix}-{}-{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp state dir");
    dir
}

fn fake_tesserax_bin() -> PathBuf {
    FAKE_TESSERAX_BIN.clone()
}

fn build_fake_tesserax() -> PathBuf {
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
    assert!(output.status.success(), "building fake_tesserax failed");
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        let Ok(val) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        if val.get("reason").and_then(|v| v.as_str()) == Some("compiler-artifact")
            && val["target"]["name"].as_str() == Some("fake_tesserax")
            && let Some(exe) = val.get("executable").and_then(|v| v.as_str())
        {
            return PathBuf::from(exe);
        }
    }
    panic!("fake_tesserax executable not found");
}

fn wrapper(dir: &Path, envs: &[(&str, &str)]) -> PathBuf {
    let path = dir.join("fake-tesserax-wrapper.sh");
    let mut script = String::from("#!/bin/sh\n");
    for (k, v) in envs {
        script.push_str(&format!("export {k}='{v}'\n"));
    }
    script.push_str(&format!(
        "exec '{}' \"$@\"\n",
        fake_tesserax_bin().display()
    ));
    fs::write(&path, script).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    path
}

struct Rig {
    dir: PathBuf,
    paths: Paths,
    mgr: Arc<DownloadManager>,
    stop: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl Rig {
    fn start(tag: &str, envs: &[(&str, &str)]) -> Self {
        let dir = temp_state_dir(tag);
        let paths = Paths::with_root(dir.clone(), InstallMode::User);
        paths.ensure_layout().unwrap();
        let bin = wrapper(&dir, envs);
        let mgr = DownloadManager::new(paths.clone(), bin, Arc::new(PlentyOfDisk));
        let (stop, rx) = watch::channel(false);
        let task = tokio::spawn(Arc::clone(&mgr).run_loop(rx));
        Self {
            dir,
            paths,
            mgr,
            stop,
            task,
        }
    }

    fn rev_dir(&self, rev: &str) -> PathBuf {
        self.paths.recipes_hf_dir().join(REPO).join(rev)
    }

    /// State and removal id of the single `@local` location of `repo@rev`, if listed.
    async fn location(&self, rev: &str) -> Option<(LocationState, Option<String>, Option<String>)> {
        let inv = self.mgr.inventory().await;
        let e = inv
            .entries
            .iter()
            .find(|e| e.repo == REPO && e.revision == rev)?;
        assert_eq!(e.locations[0].node, "@local");
        let l = &e.locations[0];
        Some((l.state, l.removal_id.clone(), l.error.clone()))
    }

    async fn wait_state(&self, rev: &str, want: LocationState) {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let got = self.location(rev).await;
            if got.as_ref().map(|g| g.0) == Some(want) {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {want:?}, last {got:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn finish(self) {
        let _ = self.stop.send(true);
        let _ = self.task.await;
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn pin(id: &str, rev: &str, remove: bool) -> DownloadPin {
    DownloadPin {
        id: id.into(),
        repo: REPO.into(),
        revision: rev.into(),
        remove,
        ..Default::default()
    }
}

#[tokio::test]
async fn pin_downloads_into_managed_cache_and_unpin_keeps_files() {
    let rig = Rig::start("ready", &[("FAKE_FETCH_WRITE", "8192")]);
    // An empty inventory is still an inventory, never "unsupported".
    let inv = rig.mgr.inventory().await;
    assert!(!inv.seed && inv.entries.is_empty());

    rig.mgr
        .apply(Some(&[pin("abc123def456", REV, false)]), BTreeSet::new());
    rig.wait_state(REV, LocationState::Ready).await;

    let inv = rig.mgr.inventory().await;
    assert_eq!(inv.applied_ids, vec!["abc123def456"]);
    let loc = &inv.entries[0].locations[0];
    assert_eq!((loc.bytes_done, loc.bytes_total), (8192, 8192));
    assert!(!inv.entries[0].external && !inv.entries[0].in_use);
    assert!(rig.rev_dir(REV).join(".complete").is_file());
    assert!(!rig.rev_dir(REV).join("model.safetensors.part").exists());
    // Launches look in the same cache and the existing weights listing sees it.
    assert_eq!(scan_weights_dir(&rig.paths).get(REPO), Some(&8192));

    rig.mgr.apply(Some(&[]), BTreeSet::new());
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        rig.rev_dir(REV).join(".complete").is_file(),
        "unpin keeps files"
    );
    rig.wait_state(REV, LocationState::Ready).await;
    assert!(rig.mgr.inventory().await.applied_ids.is_empty());
    rig.finish().await;
}

#[tokio::test]
async fn removal_waits_for_in_use_then_purges_only_that_revision() {
    let rig = Rig::start("remove", &[]);
    for rev in [REV, OTHER] {
        fs::create_dir_all(rig.rev_dir(rev)).unwrap();
        fs::write(rig.rev_dir(rev).join("model.safetensors"), b"x").unwrap();
        fs::write(rig.rev_dir(rev).join(".complete"), b"").unwrap();
    }
    let in_use: BTreeSet<_> = [(REPO.to_string(), REV.to_string())].into();
    rig.mgr
        .apply(Some(&[pin("rmrmrmrm0001", REV, true)]), in_use);
    rig.wait_state(REV, LocationState::Blocked).await;
    let (_, removal_id, _) = rig.location(REV).await.unwrap();
    assert_eq!(removal_id.as_deref(), Some("rmrmrmrm0001"));
    assert!(rig.rev_dir(REV).exists());

    rig.mgr.set_in_use(BTreeSet::new());
    rig.wait_state(REV, LocationState::Removed).await;
    assert!(!rig.rev_dir(REV).exists());
    assert!(rig.rev_dir(OTHER).join(".complete").exists());

    // A copy that was never there still acknowledges the removal.
    rig.mgr.apply(
        Some(&[
            pin("rmrmrmrm0001", REV, true),
            pin("rmrmrmrm0002", "1".repeat(40).as_str(), true),
        ]),
        BTreeSet::new(),
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let inv = rig.mgr.inventory().await;
        let acks: Vec<_> = inv
            .entries
            .iter()
            .flat_map(|e| &e.locations)
            .filter(|l| l.state == LocationState::Removed)
            .filter_map(|l| l.removal_id.clone())
            .collect();
        if acks.len() == 2 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "missing acknowledgements: {acks:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // A removal for a revision that another pin still selects stays blocked.
    rig.mgr.apply(
        Some(&[
            pin("abc123def456", OTHER, false),
            pin("rmrmrmrm0003", OTHER, true),
        ]),
        BTreeSet::new(),
    );
    rig.wait_state(OTHER, LocationState::Blocked).await;
    assert!(rig.rev_dir(OTHER).exists());
    rig.finish().await;
}

#[tokio::test]
async fn failed_download_reports_safe_error_and_never_ready() {
    let rig = Rig::start(
        "fail",
        &[(
            "FAKE_FETCH_FAIL",
            "HTTP 401 Unauthorized /private/place hf_canary_token",
        )],
    );
    fs::write(rig.paths.hf_token_file(), "hf_canary_token").unwrap();
    rig.mgr
        .apply(Some(&[pin("abc123def456", REV, false)]), BTreeSet::new());
    rig.wait_state(REV, LocationState::Error).await;

    let inv = rig.mgr.inventory().await;
    let json = serde_json::to_string(&inv).unwrap();
    assert!(json.contains("Hugging Face token required on this machine"));
    for secret in [
        "hf_canary_token",
        "/private/place",
        rig.dir.to_str().unwrap(),
    ] {
        assert!(!json.contains(secret), "inventory leaked {secret}");
    }
    assert!(!rig.rev_dir(REV).join(".complete").exists());
    rig.finish().await;
}

#[tokio::test]
async fn unpinning_cancels_a_running_download() {
    let rig = Rig::start(
        "cancel",
        &[
            ("FAKE_FETCH_WRITE", "4096"),
            ("FAKE_FETCH_DELAY_MS", "60000"),
        ],
    );
    rig.mgr
        .apply(Some(&[pin("abc123def456", REV, false)]), BTreeSet::new());
    rig.wait_state(REV, LocationState::Downloading).await;
    rig.mgr.apply(Some(&[]), BTreeSet::new());
    let deadline = Instant::now() + Duration::from_secs(20);
    while rig.location(REV).await.is_some() {
        assert!(
            Instant::now() < deadline,
            "download kept running after unpin"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(!rig.rev_dir(REV).join(".complete").exists());
    rig.finish().await;
}
