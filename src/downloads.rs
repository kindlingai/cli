//! Pinned Hugging Face downloads for a single PC.
//!
//! Pins arrive in `desired.downloads`. Each one is fetched with `tesserax fetch` into the same
//! managed cache (`<state>/recipes/hf/<owner>/<name>/<revision>`) that instance launches use, so a
//! launch of a downloaded revision reuses the files. Nothing here needs the model-loader, a peer
//! or a second cache. The Hugging Face token is read from the local `hf_token` file by
//! `tesserax` and never leaves this machine.

use crate::guard::{
    DiskReader, check_live_disk_space, dir_size_bytes, parse_fetch_progress_line,
    split_valid_weight_repo,
};
use crate::machine::{P2pEnv, apply_tesserax_env};
use crate::paths::{Paths, write_atomic};
use crate::proto::DesiredInstance;
use crate::recipe::validate_recipe;
use crate::supervisor::terminate_child_with_grace;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::Command;
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::JoinHandle;

pub const LOCAL_NODE: &str = "@local";
pub const MAX_ROWS: usize = 512;
const MAX_PINS: usize = 512;
const ACTIVE_TICK: Duration = Duration::from_secs(2);
const IDLE_TICK: Duration = Duration::from_secs(15);
const CANCEL_GRACE: Duration = Duration::from_secs(5);
const MAX_LINE_BYTES: usize = 8192;
const BACKOFF_SECS: [u64; 5] = [30, 60, 120, 300, 600];

/// A pin from the portal. Unknown or missing fields fail validation, never the whole sync.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct DownloadPin {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub repo: String,
    #[serde(default)]
    pub revision: String,
    #[serde(default)]
    pub nodes: Vec<String>,
    #[serde(default)]
    pub include: Vec<String>,
    #[serde(default)]
    pub remove: bool,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LocationState {
    Pending,
    Downloading,
    Partial,
    Ready,
    Error,
    Removed,
    Blocked,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DownloadLocation {
    pub node: String,
    pub state: LocationState,
    pub bytes_done: u64,
    /// Zero when the total size is not known yet.
    pub bytes_total: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub removal_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DownloadEntry {
    pub repo: String,
    pub revision: String,
    pub nodes: Vec<String>,
    pub include: Vec<String>,
    pub external: bool,
    pub in_use: bool,
    pub locations: Vec<DownloadLocation>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct DownloadInventory {
    pub seed: bool,
    pub entries: Vec<DownloadEntry>,
    pub applied_ids: Vec<String>,
}

type Key = (String, String);

pub fn is_pin_id(id: &str) -> bool {
    id.len() == 12
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
}

pub fn is_revision(rev: &str) -> bool {
    rev.len() == 40 && rev.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// A PC pin is a full repo at an exact commit with no node or file filters.
fn valid_pin(pin: &DownloadPin) -> bool {
    is_pin_id(&pin.id)
        && split_valid_weight_repo(&pin.repo).is_some()
        && is_revision(&pin.revision)
        && pin.nodes.is_empty()
        && pin.include.is_empty()
}

/// Revisions referenced by the recipes of `instances`.
pub fn in_use_revisions<'a>(
    instances: impl IntoIterator<Item = &'a DesiredInstance>,
) -> BTreeSet<Key> {
    let mut set = BTreeSet::new();
    for inst in instances {
        if let Ok(v) = validate_recipe(&inst.recipe_toml) {
            set.extend(v.pinned_repos);
        }
    }
    set
}

/// Deletes `<root>/<segments...>` only when every component below `root` is a real directory.
/// Returns whether something was removed. `root` itself may be a symlink (a relocated cache).
fn remove_cache_path(root: &Path, segments: &[&str]) -> Result<bool, &'static str> {
    let mut cur = root.to_path_buf();
    for seg in segments {
        cur.push(seg);
        match fs::symlink_metadata(&cur) {
            Ok(m) if m.is_dir() => {}
            Ok(_) => return Err("unsafe cache entry"),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(_) => return Err("could not read cache"),
        }
    }
    fs::remove_dir_all(&cur).map_err(|_| "could not remove files")?;
    if cur.exists() {
        return Err("could not remove files");
    }
    // Drop now-empty parents; a non-empty one fails harmlessly.
    for depth in (1..segments.len()).rev() {
        let mut parent = root.to_path_buf();
        parent.extend(&segments[..depth]);
        let _ = fs::remove_dir(&parent);
    }
    Ok(true)
}

/// Removes exactly `repo@revision` from the weight and header caches.
pub fn purge_revision(paths: &Paths, repo: &str, revision: &str) -> Result<bool, &'static str> {
    let (owner, name) = split_valid_weight_repo(repo).ok_or("invalid repository")?;
    if !is_revision(revision) {
        return Err("invalid revision");
    }
    let mut existed = false;
    for root in [paths.recipes_hf_dir(), paths.recipes_hf_headers_dir()] {
        existed |= remove_cache_path(&root, &[owner, name, revision])?;
    }
    Ok(existed)
}

/// Removes every revision of `repo` (legacy `remove_weights`). Refuses symlinked entries.
pub fn purge_repo(paths: &Paths, repo: &str) -> Result<bool, &'static str> {
    let (owner, name) = split_valid_weight_repo(repo).ok_or("invalid repository")?;
    let mut existed = false;
    for root in [paths.recipes_hf_dir(), paths.recipes_hf_headers_dir()] {
        existed |= remove_cache_path(&root, &[owner, name])?;
    }
    Ok(existed)
}

struct DiskRev {
    key: Key,
    bytes: u64,
    ready: bool,
}

/// Single-file, width and manifest markers cover only a subset of the pinned snapshot.
fn has_marker(rev_dir: &Path) -> bool {
    rev_dir.join(".complete").is_file() || rev_dir.join(".complete.nodraft").is_file()
}

/// True when every `(repo, revision)` is complete in the managed cache, so a launch of it can
/// read the files directly.
pub fn revisions_cached(paths: &Paths, revisions: &[Key]) -> bool {
    revisions.iter().all(|(repo, rev)| {
        let Some((owner, name)) = split_valid_weight_repo(repo) else {
            return false;
        };
        is_revision(rev) && has_marker(&paths.recipes_hf_dir().join(owner).join(name).join(rev))
    })
}

/// Revision directories (40-hex names) under the managed cache. Symlinks are never followed.
fn scan_disk(paths: &Paths) -> Vec<DiskRev> {
    let root = paths.recipes_hf_dir();
    let mut out = Vec::new();
    let real_dirs = |dir: &Path| -> Vec<(String, PathBuf)> {
        let Ok(rd) = fs::read_dir(dir) else {
            return Vec::new();
        };
        rd.flatten()
            .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
            .filter_map(|e| Some((e.file_name().into_string().ok()?, e.path())))
            .collect()
    };
    for (owner, owner_path) in real_dirs(&root) {
        for (name, name_path) in real_dirs(&owner_path) {
            let repo = format!("{owner}/{name}");
            if split_valid_weight_repo(&repo).is_none() {
                continue;
            }
            for (rev, rev_path) in real_dirs(&name_path) {
                if !is_revision(&rev) {
                    continue;
                }
                out.push(DiskRev {
                    key: (repo.clone(), rev),
                    bytes: dir_size_bytes(&rev_path),
                    ready: has_marker(&rev_path),
                });
            }
        }
    }
    out
}

#[derive(Clone)]
struct RemovalStatus {
    state: LocationState,
    error: Option<String>,
}

struct JobInfo {
    done: u64,
    total: u64,
    error: Option<String>,
    failures: u32,
    retry_at: Option<Instant>,
}

struct Active {
    key: Key,
    cancel: watch::Sender<bool>,
    handle: JoinHandle<()>,
}

#[derive(Default)]
struct State {
    pins: Vec<DownloadPin>,
    removals: Vec<DownloadPin>,
    removal_status: BTreeMap<String, RemovalStatus>,
    in_use: BTreeSet<Key>,
    jobs: BTreeMap<Key, JobInfo>,
    active: Option<Active>,
    snapshot: Option<DownloadInventory>,
    p2p: P2pEnv,
}

pub struct DownloadManager {
    paths: Paths,
    tesserax_bin: PathBuf,
    disk_reader: Arc<dyn DiskReader>,
    state: Mutex<State>,
    wake: Notify,
}

enum Outcome {
    Done,
    Cancelled,
    Failed(String),
}

impl DownloadManager {
    pub fn new(paths: Paths, tesserax_bin: PathBuf, disk_reader: Arc<dyn DiskReader>) -> Arc<Self> {
        Arc::new(Self {
            paths,
            tesserax_bin,
            disk_reader,
            state: Mutex::new(State::default()),
            wake: Notify::new(),
        })
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Replaces the pin set (when the portal sent one) and the in-use revisions. Never blocks on
    /// disk or network; the background loop does the work.
    pub fn apply(&self, pins: Option<&[DownloadPin]>, in_use: BTreeSet<Key>) {
        {
            let mut st = self.lock();
            st.in_use = in_use;
            if let Some(list) = pins {
                let mut seen = BTreeSet::new();
                let (mut keep, mut remove) = (Vec::new(), Vec::new());
                for pin in list.iter().take(MAX_PINS) {
                    if !valid_pin(pin) || !seen.insert(pin.id.clone()) {
                        eprintln!("kindling: ignoring invalid download pin");
                        continue;
                    }
                    if pin.remove {
                        remove.push(pin.clone());
                    } else {
                        keep.push(pin.clone());
                    }
                }
                let ids: BTreeSet<&str> = remove.iter().map(|p| p.id.as_str()).collect();
                st.removal_status.retain(|id, _| ids.contains(id.as_str()));
                st.pins = keep;
                st.removals = remove;
            }
        }
        self.wake.notify_one();
    }

    /// Updates the peer-to-peer download/seeding policy applied to `tesserax fetch`.
    pub fn set_p2p(&self, p2p: P2pEnv) {
        self.lock().p2p = p2p;
    }

    /// Updates only the in-use set (instances changed or stopped).
    pub fn set_in_use(&self, in_use: BTreeSet<Key>) {
        self.lock().in_use = in_use;
        self.wake.notify_one();
    }

    /// Repos that a legacy whole-repo delete must leave alone: selected pins and the active job.
    pub fn protected_repos(&self) -> BTreeSet<String> {
        let st = self.lock();
        let mut set: BTreeSet<String> = st.pins.iter().map(|p| p.repo.clone()).collect();
        if let Some(a) = &st.active {
            set.insert(a.key.0.clone());
        }
        set
    }

    /// The last computed inventory. The first call computes it off the async threads.
    pub async fn inventory(self: &Arc<Self>) -> DownloadInventory {
        if let Some(snap) = self.lock().snapshot.clone() {
            return snap;
        }
        self.refresh().await
    }

    async fn refresh(self: &Arc<Self>) -> DownloadInventory {
        let paths = self.paths.clone();
        let disk = tokio::task::spawn_blocking(move || scan_disk(&paths))
            .await
            .unwrap_or_default();
        let mut st = self.lock();
        let snap = build_inventory(&st, &disk);
        st.snapshot = Some(snap.clone());
        snap
    }

    pub async fn run_loop(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) {
        loop {
            self.reconcile().await;
            let tick = if self.lock().active.is_some() {
                ACTIVE_TICK
            } else {
                IDLE_TICK
            };
            tokio::select! {
                _ = tokio::time::sleep(tick) => {}
                _ = self.wake.notified() => {}
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
            }
        }
        let active = self.lock().active.take();
        if let Some(a) = active {
            let _ = a.cancel.send(true);
            let _ = a.handle.await;
        }
    }

    async fn reconcile(self: &Arc<Self>) {
        self.reap_finished();
        self.process_removals().await;
        let paths = self.paths.clone();
        let disk = tokio::task::spawn_blocking(move || scan_disk(&paths))
            .await
            .unwrap_or_default();
        self.schedule(&disk);
        let mut st = self.lock();
        let snap = build_inventory(&st, &disk);
        st.snapshot = Some(snap);
    }

    fn reap_finished(&self) {
        let mut st = self.lock();
        if st.active.as_ref().is_some_and(|a| a.handle.is_finished()) {
            st.active = None;
        }
    }

    async fn process_removals(self: &Arc<Self>) {
        let removals = self.lock().removals.clone();
        for rm in removals {
            let key = (rm.repo.clone(), rm.revision.clone());
            // A previous deletion may have taken long enough for a new desired state to arrive.
            let manager = Arc::clone(self);
            let request = rm.clone();
            let status = tokio::task::spawn_blocking(move || {
                let st = manager.lock();
                if !st.removals.contains(&request) {
                    return None;
                }
                let key = (request.repo, request.revision);
                if st
                    .pins
                    .iter()
                    .any(|p| p.repo == key.0 && p.revision == key.1)
                {
                    return Some(blocked("selected by another pin"));
                }
                if st.in_use.contains(&key) {
                    return Some(blocked("in use by a model"));
                }
                if let Some(a) = &st.active
                    && a.key == key
                {
                    let _ = a.cancel.send(true);
                    return Some(blocked("download stopping"));
                }
                drop(st);
                Some(match purge_revision(&manager.paths, &key.0, &key.1) {
                    Ok(_) => RemovalStatus {
                        state: LocationState::Removed,
                        error: None,
                    },
                    Err(msg) => RemovalStatus {
                        state: LocationState::Error,
                        error: Some(msg.to_string()),
                    },
                })
            })
            .await;
            let status = match status {
                Ok(Some(status)) => status,
                Ok(None) => continue,
                Err(_) => RemovalStatus {
                    state: LocationState::Error,
                    error: Some("could not remove files".into()),
                },
            };
            let mut st = self.lock();
            if !st.removals.contains(&rm) {
                continue;
            }
            if status.state == LocationState::Removed {
                st.jobs.remove(&key);
            }
            st.removal_status.insert(rm.id, status);
        }
    }

    /// Stops a download nobody wants any more and starts the next wanted one.
    fn schedule(self: &Arc<Self>, disk: &[DiskRev]) {
        let mut st = self.lock();
        let wanted: Vec<Key> = {
            let mut seen = BTreeSet::new();
            st.pins
                .iter()
                .map(|p| (p.repo.clone(), p.revision.clone()))
                .filter(|k| seen.insert(k.clone()))
                .collect()
        };
        if let Some(a) = &st.active
            && !wanted.contains(&a.key)
        {
            let _ = a.cancel.send(true);
        }
        if st.active.is_some() {
            return;
        }
        let ready: BTreeSet<&Key> = disk.iter().filter(|d| d.ready).map(|d| &d.key).collect();
        let now = Instant::now();
        let next = wanted.into_iter().find(|k| {
            !ready.contains(k)
                && st
                    .jobs
                    .get(k)
                    .is_none_or(|j| j.retry_at.is_none_or(|t| t <= now))
        });
        let Some(key) = next else { return };
        let (cancel, cancel_rx) = watch::channel(false);
        let job = st.jobs.entry(key.clone()).or_insert(JobInfo {
            done: 0,
            total: 0,
            error: None,
            failures: 0,
            retry_at: None,
        });
        job.error = None;
        job.retry_at = None;
        let this = Arc::clone(self);
        let task_key = key.clone();
        let handle = tokio::spawn(async move { this.run_job(task_key, cancel_rx).await });
        st.active = Some(Active {
            key,
            cancel,
            handle,
        });
    }

    async fn run_job(self: Arc<Self>, key: Key, cancel: watch::Receiver<bool>) {
        let outcome = self.fetch(&key, cancel).await;
        let outcome = match outcome {
            // Success counts only when the cache holds the completion marker.
            Outcome::Done => {
                let paths = self.paths.clone();
                let k = key.clone();
                let ok = tokio::task::spawn_blocking(move || {
                    has_marker(&paths.recipes_hf_dir().join(k.0).join(k.1))
                })
                .await
                .unwrap_or(false);
                if ok {
                    Outcome::Done
                } else {
                    Outcome::Failed("download did not complete".into())
                }
            }
            other => other,
        };
        {
            let mut st = self.lock();
            match outcome {
                Outcome::Done => {
                    st.jobs.remove(&key);
                }
                Outcome::Cancelled => {
                    if let Some(j) = st.jobs.get_mut(&key) {
                        j.error = None;
                    }
                }
                Outcome::Failed(msg) => {
                    eprintln!("kindling: download of {}@{} failed: {msg}", key.0, key.1);
                    if let Some(j) = st.jobs.get_mut(&key) {
                        j.failures = j.failures.saturating_add(1);
                        let step =
                            BACKOFF_SECS[(j.failures as usize - 1).min(BACKOFF_SECS.len() - 1)];
                        j.retry_at = Some(Instant::now() + Duration::from_secs(step));
                        j.error = Some(msg);
                    }
                }
            }
        }
        self.wake.notify_one();
    }

    async fn fetch(&self, key: &Key, mut cancel: watch::Receiver<bool>) -> Outcome {
        let (repo, rev) = key;
        let dir =
            self.paths
                .downloads_dir()
                .join(format!("{}-{}", repo.replace('/', "--"), &rev[..12]));
        let recipe = format!("name = \"download\"\n[weights]\nhf = \"{repo}@{rev}\"\n");
        if validate_recipe(&recipe).is_err()
            || write_atomic(&dir.join("recipe.toml"), recipe.as_bytes(), false).is_err()
        {
            return Outcome::Failed("could not prepare download".into());
        }

        let p2p = self.lock().p2p;
        let mut cmd = Command::new(&self.tesserax_bin);
        cmd.arg("--recipe").arg(&dir).arg("fetch");
        // No loader store: the managed cache is the only store, and a token never reaches a loader.
        apply_tesserax_env(&mut cmd, &self.paths, None, None, p2p);
        cmd.stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let Ok(mut child) = cmd.spawn() else {
            return Outcome::Failed("download engine unavailable".into());
        };
        let (tx, mut rx) = mpsc::channel::<String>(64);
        let readers: Vec<_> = [
            child.stdout.take().map(|s| spawn_reader(s, tx.clone())),
            child.stderr.take().map(|s| spawn_reader(s, tx.clone())),
        ]
        .into_iter()
        .flatten()
        .collect();
        drop(tx);

        let rev_dir = self.paths.recipes_hf_dir().join(repo).join(rev);
        let mut tail: VecDeque<String> = VecDeque::new();
        let mut open = true;
        let mut ticker = tokio::time::interval(Duration::from_secs(1));
        let status = loop {
            tokio::select! {
                status = child.wait() => break status,
                line = rx.recv(), if open => match line {
                    Some(line) => {
                        if let Some(s) = parse_fetch_progress_line(&line)
                            && s.repo.as_deref().is_none_or(|r| r == repo)
                            && let Some(j) = self.lock().jobs.get_mut(key)
                        {
                            j.total = s.total;
                        }
                        if tail.len() >= 20 {
                            tail.pop_front();
                        }
                        tail.push_back(line);
                    }
                    None => open = false,
                },
                _ = ticker.tick() => {
                    let p = rev_dir.clone();
                    let done = tokio::task::spawn_blocking(move || dir_size_bytes(&p)).await.unwrap_or(0);
                    let total = {
                        let mut st = self.lock();
                        let Some(j) = st.jobs.get_mut(key) else { continue };
                        j.done = done;
                        j.total
                    };
                    if total > 0
                        && check_live_disk_space(&self.paths, total.saturating_sub(done), self.disk_reader.as_ref()).is_err()
                    {
                        terminate_child_with_grace(&mut child, CANCEL_GRACE).await;
                        return Outcome::Failed("not enough disk space".into());
                    }
                }
                _ = cancel.changed() => {
                    terminate_child_with_grace(&mut child, CANCEL_GRACE).await;
                    return Outcome::Cancelled;
                }
            }
        };
        // Drain before joining: a final burst can fill the bounded channel after child.wait().
        while let Some(line) = rx.recv().await {
            if tail.len() >= 20 {
                tail.pop_front();
            }
            tail.push_back(line);
        }
        for r in readers {
            let _ = r.await;
        }
        if status.is_ok_and(|s| s.success()) {
            Outcome::Done
        } else {
            Outcome::Failed(classify_failure(tail.iter().map(String::as_str)))
        }
    }
}

fn blocked(msg: &str) -> RemovalStatus {
    RemovalStatus {
        state: LocationState::Blocked,
        error: Some(msg.to_string()),
    }
}

/// Short fixed messages only: raw output can hold paths.
fn classify_failure<'a>(lines: impl Iterator<Item = &'a str>) -> String {
    let text = lines.collect::<Vec<_>>().join("\n").to_ascii_lowercase();
    let has = |needles: &[&str]| needles.iter().any(|n| text.contains(n));
    if has(&[
        "401",
        "403",
        "unauthorized",
        "forbidden",
        "gated",
        "access to model",
    ]) {
        "Hugging Face token required on this machine"
    } else if has(&["404", "not found", "revision"]) {
        "revision not found"
    } else if has(&[
        "peer-to-peer is disabled",
        "peer-to-peer downloads are disabled",
        "p2p is disabled",
        "p2p disabled",
        "p2p_disabled",
        "tessera_no_p2p",
    ]) {
        "peer-to-peer downloads are disabled"
    } else if has(&["no space", "disk full"]) {
        "not enough disk space"
    } else {
        "download failed"
    }
    .to_string()
}

fn spawn_reader<R>(mut reader: R, tx: mpsc::Sender<String>) -> JoinHandle<()>
where
    R: AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut chunk = [0u8; 4096];
        let mut pending: Vec<u8> = Vec::new();
        loop {
            let n = match reader.read(&mut chunk).await {
                Ok(0) | Err(_) => break,
                Ok(n) => n,
            };
            for &b in &chunk[..n] {
                if b == b'\n' || b == b'\r' {
                    if !pending.is_empty() {
                        let line = String::from_utf8_lossy(&pending).into_owned();
                        pending.clear();
                        if tx.send(line).await.is_err() {
                            return;
                        }
                    }
                } else if pending.len() < MAX_LINE_BYTES {
                    pending.push(b);
                }
            }
        }
        if !pending.is_empty() {
            let _ = tx
                .send(String::from_utf8_lossy(&pending).into_owned())
                .await;
        }
    })
}

fn build_inventory(st: &State, disk: &[DiskRev]) -> DownloadInventory {
    let on_disk: BTreeMap<&Key, &DiskRev> = disk.iter().map(|d| (&d.key, d)).collect();
    let selected: BTreeSet<Key> = st
        .pins
        .iter()
        .map(|p| (p.repo.clone(), p.revision.clone()))
        .collect();
    let removed_keys: BTreeSet<Key> = st
        .removals
        .iter()
        .map(|p| (p.repo.clone(), p.revision.clone()))
        .collect();
    // Selected and removal rows first so the row cap never hides what the portal asked for.
    let mut keys: Vec<Key> = Vec::new();
    let mut seen = BTreeSet::new();
    for k in selected
        .iter()
        .chain(removed_keys.iter())
        .chain(disk.iter().map(|d| &d.key))
    {
        if seen.insert(k.clone()) {
            keys.push(k.clone());
        }
    }
    keys.truncate(MAX_ROWS);

    let active_key = st.active.as_ref().map(|a| &a.key);
    let mut entries = Vec::new();
    for key in keys {
        let d = on_disk.get(&key);
        let bytes = d.map_or(0, |d| d.bytes);
        let ready = d.is_some_and(|d| d.ready);
        let job = st.jobs.get(&key);
        let mut locations = Vec::new();
        let removals: Vec<&DownloadPin> = st
            .removals
            .iter()
            .filter(|p| p.repo == key.0 && p.revision == key.1)
            .collect();
        if removals.is_empty() {
            let (state, done, total, error) = if active_key == Some(&key) {
                let done = job.map_or(0, |j| j.done).max(bytes);
                (
                    LocationState::Downloading,
                    done,
                    job.map_or(0, |j| j.total).max(done),
                    None,
                )
            } else if ready {
                (LocationState::Ready, bytes, bytes, None)
            } else if let Some(msg) = job.and_then(|j| j.error.clone()) {
                (
                    LocationState::Error,
                    bytes,
                    job.map_or(0, |j| j.total),
                    Some(msg),
                )
            } else if bytes > 0 {
                (
                    LocationState::Partial,
                    bytes,
                    job.map_or(0, |j| j.total),
                    None,
                )
            } else if selected.contains(&key) {
                (LocationState::Pending, 0, 0, None)
            } else {
                continue;
            };
            locations.push(DownloadLocation {
                node: LOCAL_NODE.into(),
                state,
                bytes_done: done,
                bytes_total: total,
                error,
                removal_id: None,
            });
        } else {
            for rm in removals {
                // A removal not evaluated yet reports blocked rather than a guess.
                let status = st
                    .removal_status
                    .get(&rm.id)
                    .cloned()
                    .unwrap_or_else(|| blocked("pending"));
                locations.push(DownloadLocation {
                    node: LOCAL_NODE.into(),
                    state: status.state,
                    bytes_done: bytes,
                    bytes_total: bytes,
                    error: status.error,
                    removal_id: Some(rm.id.clone()),
                });
            }
        }
        entries.push(DownloadEntry {
            in_use: st.in_use.contains(&key),
            repo: key.0,
            revision: key.1,
            nodes: Vec::new(),
            include: Vec::new(),
            external: false,
            locations,
        });
    }
    let applied_ids = st
        .pins
        .iter()
        .chain(st.removals.iter())
        .map(|p| p.id.clone())
        .collect();
    DownloadInventory {
        seed: false,
        entries,
        applied_ids,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paths::InstallMode;
    #[cfg(unix)]
    use std::os::unix::fs::symlink;

    const REV: &str = "0123456789abcdef0123456789abcdef01234567";
    const OTHER: &str = "fedcba9876543210fedcba9876543210fedcba98";

    fn pin(id: &str, repo: &str, rev: &str) -> DownloadPin {
        DownloadPin {
            id: id.into(),
            repo: repo.into(),
            revision: rev.into(),
            ..Default::default()
        }
    }

    fn temp_paths(tag: &str) -> Paths {
        let dir = std::env::temp_dir().join(format!("kindling-dl-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Paths::with_root(dir, InstallMode::User)
    }

    #[test]
    fn pins_are_validated() {
        assert!(valid_pin(&pin("abc123def456", "owner/name", REV)));
        for bad in [
            pin("short", "owner/name", REV),
            pin("ABC123DEF456", "owner/name", REV),
            pin("abc123def456", "owner/../name", REV),
            pin("abc123def456", "owner/name", "main"),
            pin("abc123def456", "owner/name", &REV.to_uppercase()),
            DownloadPin {
                nodes: vec!["n1".into()],
                ..pin("abc123def456", "owner/name", REV)
            },
            DownloadPin {
                include: vec!["*.json".into()],
                ..pin("abc123def456", "owner/name", REV)
            },
        ] {
            assert!(!valid_pin(&bad), "{bad:?}");
        }
    }

    #[test]
    fn purge_removes_only_the_exact_revision() {
        let paths = temp_paths("purge");
        let base = paths.recipes_hf_dir().join("owner/name");
        fs::create_dir_all(base.join(REV)).unwrap();
        fs::create_dir_all(base.join(OTHER)).unwrap();
        fs::write(base.join(REV).join("w.bin"), b"x").unwrap();
        assert_eq!(purge_revision(&paths, "owner/name", REV), Ok(true));
        assert!(!base.join(REV).exists());
        assert!(base.join(OTHER).exists());
        assert_eq!(purge_revision(&paths, "owner/name", REV), Ok(false));
        assert_eq!(purge_revision(&paths, "owner/name", OTHER), Ok(true));
        assert!(!paths.recipes_hf_dir().join("owner").exists());
        assert!(purge_revision(&paths, "owner/name", "main").is_err());
        assert!(purge_revision(&paths, "../x", REV).is_err());
        let _ = fs::remove_dir_all(paths.root());
    }

    #[cfg(unix)]
    #[test]
    fn purge_refuses_symlinked_entries() {
        let paths = temp_paths("symlink");
        let outside = paths.root().join("outside");
        fs::create_dir_all(outside.join("name").join(REV)).unwrap();
        fs::write(outside.join("name").join(REV).join("keep"), b"x").unwrap();
        fs::create_dir_all(paths.recipes_hf_dir()).unwrap();
        symlink(&outside, paths.recipes_hf_dir().join("owner")).unwrap();
        assert!(purge_revision(&paths, "owner/name", REV).is_err());
        assert!(purge_repo(&paths, "owner/name").is_err());
        assert!(outside.join("name").join(REV).join("keep").exists());
        let _ = fs::remove_dir_all(paths.root());
    }

    #[test]
    fn launch_reuse_needs_a_completion_marker() {
        let paths = temp_paths("cached");
        let dir = paths.recipes_hf_dir().join("owner/name").join(REV);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("model.safetensors.part"), b"x").unwrap();
        let want = [("owner/name".to_string(), REV.to_string())];
        assert!(!revisions_cached(&paths, &want));
        fs::write(dir.join(".complete.file-config"), b"").unwrap();
        assert!(!revisions_cached(&paths, &want));
        fs::write(dir.join(".complete.nodraft"), b"").unwrap();
        assert!(revisions_cached(&paths, &want));
        fs::remove_file(dir.join(".complete.nodraft")).unwrap();
        fs::write(dir.join(".complete"), b"").unwrap();
        assert!(revisions_cached(&paths, &want));
        assert!(!revisions_cached(
            &paths,
            &[("owner/name".to_string(), OTHER.to_string())]
        ));
        let _ = fs::remove_dir_all(paths.root());
    }

    #[test]
    fn legacy_remove_skips_pinned_repos() {
        let paths = temp_paths("legacy");
        let dir = paths.recipes_hf_dir().join("owner/name").join(REV);
        fs::create_dir_all(&dir).unwrap();
        let repos = ["owner/name".to_string()];
        let pinned: BTreeSet<String> = ["owner/name".to_string()].into();
        assert!(!crate::guard::process_remove_weights(
            &paths,
            &repos,
            &[],
            &pinned
        ));
        assert!(dir.exists());
        assert!(crate::guard::process_remove_weights(
            &paths,
            &repos,
            &[],
            &BTreeSet::new()
        ));
        assert!(!dir.exists());
        let _ = fs::remove_dir_all(paths.root());
    }

    #[test]
    fn failures_are_classified_without_leaking_output() {
        let out = classify_failure(["HTTP 401 Unauthorized for /secret/path/hf_xyz"].into_iter());
        assert_eq!(out, "Hugging Face token required on this machine");
        assert!(!out.contains("secret"));
        assert_eq!(classify_failure(["boom"].into_iter()), "download failed");
    }
}
