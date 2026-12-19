use super::*;

fn temp_paths() -> Paths {
    let dir = std::env::temp_dir().join(format!("kindling-lend-{}", rand::random::<u64>()));
    Paths::resolve(Some(dir)).unwrap()
}

#[test]
fn consent_round_trip() {
    let paths = temp_paths();
    assert!(!lend_enabled(&paths));
    set_on(&paths, true, true).unwrap();
    assert!(lend_enabled(&paths));
    set_lend_enabled(&paths, false).unwrap();
    assert!(!lend_enabled(&paths));
    fs::remove_dir_all(paths.root()).unwrap();
}

#[test]
fn refuses_off_linux() {
    let paths = temp_paths();
    let err = set_on(&paths, true, false).unwrap_err();
    assert!(err.to_string().contains("Linux"));
    assert!(!lend_enabled(&paths));
}

const ID: &str = "ls_0123456789abcdef";
const NAME: &str = "kindling-lend-ls_0123456789abcdef";

fn desired(deadline: Option<u64>) -> DesiredLend {
    DesiredLend {
        relay_url: String::new(),
        relay_public_key: "ssh-ed25519 AAAA".into(),
        sessions: vec![DesiredLendSession {
            id: ID.into(),
            label: "spark-abc234".into(),
            image: "ghcr.io/kindlingai/lend:cuda".into(),
            memory_bytes: 4096,
            expires_at: 1000,
            token: String::new(),
            evict: deadline.map(|deadline| LendEvict {
                reason: "reclaim".into(),
                deadline,
            }),
        }],
    }
}

#[test]
fn run_args() {
    let mut spec = desired(None).sessions.remove(0);
    let dir = Path::new("/state/run");
    for (backend, gpu) in [
        ("cuda", "--gpus all"),
        ("rocm", "--device /dev/kfd --device /dev/dri"),
    ] {
        spec.image = format!("ghcr.io/kindlingai/lend:{backend}");
        let expected = format!("run -d --init --name kindling-lend-ls_0123456789abcdef --hostname spark-abc234
            --pids-limit 4096 --memory 4096 --security-opt no-new-privileges --cap-drop ALL
            --cap-add CHOWN --cap-add DAC_OVERRIDE --cap-add FOWNER --cap-add SETUID --cap-add SETGID
            --cap-add SYS_CHROOT --cap-add KILL --cap-add AUDIT_WRITE --cap-add NET_BIND_SERVICE
            {gpu} -p 127.0.0.1::22 -v kindling-lend-spark-abc234:/work
            -v /state/run:/run/kindling:ro ghcr.io/kindlingai/lend:{backend}");
        assert_eq!(
            lend_run_args(&spec, backend, dir).unwrap(),
            expected.split_whitespace().collect::<Vec<_>>()
        );
    }
    assert!(lend_run_args(&spec, "metal", dir).is_err());
    spec.label = "-v".into();
    assert!(lend_run_args(&spec, "cuda", dir).is_err());
    spec.label = "spark-abc234".into();
    spec.image = "ghcr.io/kindlingai/lend-other:cuda".into();
    assert!(lend_run_args(&spec, "cuda", dir).is_err());
}

#[derive(Default)]
struct Fake {
    names: Mutex<Vec<String>>,
    stops: Mutex<Vec<String>>,
    runs: Mutex<usize>,
    fail: bool,
    exited: bool,
    key: Option<String>,
}

impl LendDocker for Fake {
    async fn run(&self, args: &[String]) -> Result<()> {
        *self.runs.lock().unwrap() += 1;
        ensure!(!self.fail, "run failed\nmore details");
        self.names.lock().unwrap().push(args[4].clone());
        Ok(())
    }

    async fn host_port(&self, _: &str) -> Result<Option<u16>> {
        Ok(Some(2222))
    }
    async fn host_key(&self, _: &str) -> Result<Option<String>> {
        Ok(self.key.clone())
    }
    async fn running(&self, _: &str) -> Result<bool> {
        Ok(!self.exited)
    }

    async fn stop_rm(&self, name: &str) -> Result<()> {
        self.stops.lock().unwrap().push(name.into());
        self.names.lock().unwrap().retain(|n| n != name);
        Ok(())
    }

    async fn list(&self) -> Result<Vec<String>> {
        Ok(self.names.lock().unwrap().clone())
    }
}

impl LendManager<Fake> {
    fn fixture() -> Self {
        let paths = temp_paths();
        set_on(&paths, true, true).unwrap();
        let manager = Self::new(paths, "cuda".into(), Fake::default());
        manager.set_desired(Some(desired(None)));
        manager
    }

    fn dir(&self) -> std::path::PathBuf {
        self.paths.root().join("lend").join(ID).join("run")
    }

    fn read(&self, name: &str) -> serde_json::Value {
        serde_json::from_slice(&fs::read(self.dir().join(name)).unwrap()).unwrap()
    }

    async fn check(&self, now: u64, state: State, reason: Option<&str>) {
        self.check_memory(now, u64::MAX, state, reason).await;
    }

    async fn check_memory(&self, now: u64, available: u64, state: State, reason: Option<&str>) {
        self.tick(now, available).await.unwrap();
        let statuses = self.status();
        assert_eq!(statuses.len(), 1);
        assert_eq!(statuses[0].id, ID);
        assert_eq!(statuses[0].state, state);
        assert_eq!(statuses[0].reason.as_deref(), reason);
    }

    fn cleanup(&self) {
        fs::remove_dir_all(self.paths.root()).unwrap();
    }
}

#[tokio::test]
async fn start_and_exit() {
    let mut m = LendManager::fixture();
    m.check(1, State::Starting, None).await;
    assert_eq!(
        fs::read_to_string(m.dir().join("authorized_keys")).unwrap(),
        "ssh-ed25519 AAAA\n"
    );
    assert_eq!(
        m.read("session.json"),
        json!({"session_id": ID, "label":"spark-abc234","expires_at":1000})
    );
    m.check(2, State::Starting, None).await;
    assert_eq!(m.session_port(ID), None);
    m.docker.key = Some("ssh-ed25519 BBBB".into());
    m.check(3, State::Running, None).await;
    assert_eq!(m.status()[0].host_key, m.docker.key);
    assert_eq!(m.session_port(ID), Some(2222));
    m.docker.exited = true;
    m.check(4, State::Stopped, Some("exited")).await;
    assert_eq!(m.session_port(ID), None);
    m.cleanup();
}

#[tokio::test]
async fn portal_eviction() {
    let m = LendManager::fixture();
    m.tick(1, u64::MAX).await.unwrap();
    m.set_desired(Some(desired(Some(800))));
    m.check(680, State::Evicting, Some("reclaim")).await;
    let notice = json!({"reason":"reclaim","deadline":800,"grace_s":120});
    assert_eq!(m.read("eviction.json"), notice);
    m.check(799, State::Evicting, Some("reclaim")).await;
    assert_eq!(m.read("eviction.json"), notice);
    assert!(m.docker.stops.lock().unwrap().is_empty());
    m.check(800, State::Stopped, Some("reclaim")).await;
    assert_eq!(*m.docker.stops.lock().unwrap(), [NAME]);
    m.set_desired(None);
    m.tick(801, u64::MAX).await.unwrap();
    assert!(!m.dir().exists());
    m.cleanup();
}

#[tokio::test]
async fn expiry() {
    let m = LendManager::fixture();
    m.tick(879, u64::MAX).await.unwrap();
    assert!(!m.dir().join("eviction.json").exists());
    m.check(880, State::Evicting, Some("expired")).await;
    assert_eq!(
        m.read("eviction.json"),
        json!({"reason":"expired","deadline":1000,"grace_s":120})
    );
    m.check(999, State::Evicting, Some("expired")).await;
    assert!(m.docker.stops.lock().unwrap().is_empty());
    m.check(1000, State::Stopped, Some("expired")).await;
    assert_eq!(*m.docker.stops.lock().unwrap(), [NAME]);
    m.cleanup();
}

#[tokio::test]
async fn earliest_deadline() {
    let m = LendManager::fixture();
    m.check(880, State::Evicting, Some("expired")).await;
    m.set_desired(Some(desired(Some(950))));
    m.check(900, State::Evicting, Some("reclaim")).await;
    m.set_desired(Some(desired(None)));
    m.check(949, State::Evicting, Some("reclaim")).await;
    assert_eq!(
        m.read("eviction.json"),
        json!({"reason":"reclaim","deadline":950,"grace_s":50})
    );
    m.check(950, State::Stopped, Some("reclaim")).await;
    m.cleanup();
}

#[tokio::test]
async fn removal() {
    for disable in [false, true] {
        let mut m = LendManager::fixture();
        m.tick(1, u64::MAX).await.unwrap();
        m.docker.key = Some("ssh-ed25519 BBBB".into());
        m.check(2, State::Running, None).await;
        assert!(m.tunnels.lock().unwrap().contains_key(ID));
        if disable {
            set_lend_enabled(&m.paths, false).unwrap();
        } else {
            m.set_desired(None);
        }
        m.tick(3, u64::MAX).await.unwrap();
        assert!(m.tunnels.lock().unwrap().is_empty());
        assert!(m.status().is_empty());
        assert_eq!(*m.docker.stops.lock().unwrap(), [NAME]);
        assert!(!m.dir().parent().unwrap().exists());
        m.cleanup();
    }
}

#[tokio::test]
async fn orphan() {
    let m = LendManager::fixture();
    m.set_desired(None);
    m.docker.names.lock().unwrap().push(NAME.into());
    fs::create_dir_all(m.dir()).unwrap();
    m.tick(1, u64::MAX).await.unwrap();
    assert_eq!(*m.docker.stops.lock().unwrap(), [NAME]);
    assert!(!m.dir().exists());
    // Foreign names stay, and idle ticks skip docker.
    let mut names = vec!["kindling-lend-mine".to_string()];
    *m.docker.names.lock().unwrap() = names.clone();
    m.tick(2, u64::MAX).await.unwrap();
    names.push(NAME.into());
    *m.docker.names.lock().unwrap() = names.clone();
    m.tick(3, u64::MAX).await.unwrap();
    assert_eq!(*m.docker.names.lock().unwrap(), names);
    m.cleanup();
}

#[tokio::test]
async fn failed_run() {
    let mut m = LendManager::fixture();
    m.docker.fail = true;
    m.check(1, State::Failed, Some("run failed")).await;
    m.set_desired(Some(desired(None)));
    m.check(2, State::Failed, Some("run failed")).await;
    assert_eq!(*m.docker.runs.lock().unwrap(), 1);
    m.cleanup();
}

#[tokio::test]
async fn low_memory_eviction_survives_recovery() {
    let mut m = LendManager::fixture();
    m.check(1, State::Starting, None).await;
    m.docker.key = Some("ssh-ed25519 BBBB".into());
    m.check_memory(2, LOW_MEMORY_BYTES, State::Running, None)
        .await;
    // A failed reading of zero evicts nothing.
    m.check_memory(3, 0, State::Running, None).await;
    m.check_memory(5, LOW_MEMORY_BYTES - 1, State::Evicting, Some("low_memory"))
        .await;
    let notice = json!({"reason":"low_memory","deadline":15,"grace_s":10});
    assert_eq!(m.read("eviction.json"), notice);
    m.check(14, State::Evicting, Some("low_memory")).await;
    assert_eq!(m.read("eviction.json"), notice);
    assert!(m.docker.stops.lock().unwrap().is_empty());
    m.check(15, State::Stopped, Some("low_memory")).await;
    assert_eq!(*m.docker.stops.lock().unwrap(), [NAME]);
    m.cleanup();
}

#[tokio::test]
async fn low_memory_keeps_earliest_reclaim_deadline() {
    for (reclaim, deadline, reason) in [(80, 20, "low_memory"), (15, 15, "reclaim")] {
        let m = LendManager::fixture();
        m.check(1, State::Starting, None).await;
        m.set_desired(Some(desired(Some(reclaim))));
        m.check(5, State::Evicting, Some("reclaim")).await;
        m.check_memory(10, 1, State::Evicting, Some(reason)).await;
        assert_eq!(m.read("eviction.json")["deadline"], deadline);
        m.check_memory(deadline, 1, State::Stopped, Some(reason))
            .await;
        assert_eq!(*m.docker.stops.lock().unwrap(), [NAME]);
        m.cleanup();
    }
}

#[tokio::test]
async fn low_memory_prevents_start() {
    let m = LendManager::fixture();
    m.check_memory(1, 1, State::Failed, Some("low_memory"))
        .await;
    m.check(2, State::Failed, Some("low_memory")).await;
    assert_eq!(*m.docker.runs.lock().unwrap(), 0);
    m.cleanup();
}
