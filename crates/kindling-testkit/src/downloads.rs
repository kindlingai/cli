use crate::{fake_tesserax_bin, temp_state_dir};
use kindling_local::paths::{InstallMode, Paths};
use kindling_runtime::downloads::{DownloadManager, DownloadPin};
use kindling_runtime::guard::DiskReader;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::watch;

pub const REPO: &str = "owner/name";

pub const REV: &str = "0123456789abcdef0123456789abcdef01234567";

pub const OTHER: &str = "fedcba9876543210fedcba9876543210fedcba98";

struct PlentyOfDisk;

impl DiskReader for PlentyOfDisk {
    fn disk_free_bytes(&self, _path: &Path) -> u64 {
        u64::MAX / 2
    }
}

pub fn wrapper(dir: &Path, envs: &[(&str, &str)]) -> PathBuf {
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

pub struct Rig {
    pub dir: PathBuf,
    pub paths: Paths,
    pub mgr: Arc<DownloadManager>,
    pub stop: watch::Sender<bool>,
    pub task: tokio::task::JoinHandle<()>,
}

impl Rig {
    pub fn start(tag: &str, envs: &[(&str, &str)]) -> Self {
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

    pub fn rev_dir(&self, rev: &str) -> PathBuf {
        self.paths.recipes_hf_dir().join(REPO).join(rev)
    }

    /// State and removal id of the `@local` location.
    pub async fn finish(self) {
        let _ = self.stop.send(true);
        let _ = self.task.await;
        let _ = fs::remove_dir_all(&self.dir);
    }
}

pub fn pin(id: &str, rev: &str, remove: bool) -> DownloadPin {
    DownloadPin {
        id: id.into(),
        repo: REPO.into(),
        revision: rev.into(),
        remove,
        ..Default::default()
    }
}
