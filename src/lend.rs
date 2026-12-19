use crate::proto::{
    DesiredLend, DesiredLendSession, LendEvict, LendSessionState as State, LendSessionStatus,
};
use serde_json::json;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::process::Command;

use crate::paths::{Paths, write_atomic};
use anyhow::{Result, bail, ensure};
use std::fs;

// shortcut: fixed 2 GiB floor, make it configurable if owners ask
const LOW_MEMORY_BYTES: u64 = 2 << 30;

const CONSENT: &str = "lend_enabled";

pub fn lend_enabled(paths: &Paths) -> bool {
    fs::read(paths.root().join(CONSENT)).is_ok_and(|data| data == b"true")
}

pub fn set_lend_enabled(paths: &Paths, enabled: bool) -> Result<()> {
    set_on(paths, enabled, cfg!(target_os = "linux"))
}

fn set_on(paths: &Paths, enabled: bool, linux: bool) -> Result<()> {
    ensure!(!enabled || linux, "GPU lending requires Linux");
    write_atomic(
        paths.root().join(CONSENT).as_path(),
        if enabled { b"true" } else { b"false" },
        false,
    )
}

const PREFIX: &str = "kindling-lend-";

fn lend_run_args(
    session: &DesiredLendSession,
    backend: &str,
    run_dir: &Path,
) -> Result<Vec<String>> {
    ensure!(
        session.image.starts_with("ghcr.io/kindlingai/lend:"),
        "invalid lending image"
    );
    let label = session.label.as_bytes();
    ensure!(
        (1..=27).contains(&label.len())
            && label[0] != b'-'
            && label
                .iter()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-'),
        "invalid lending label"
    );
    let mut args = vec![
        "run".into(),
        "-d".into(),
        "--init".into(),
        "--name".into(),
        format!("{PREFIX}{}", session.id),
        "--hostname".into(),
        session.label.clone(),
        "--pids-limit".into(),
        "4096".into(),
        "--memory".into(),
        session.memory_bytes.to_string(),
        "--security-opt".into(),
        "no-new-privileges".into(),
        "--cap-drop".into(),
        "ALL".into(),
    ];
    for cap in [
        "CHOWN",
        "DAC_OVERRIDE",
        "FOWNER",
        "SETUID",
        "SETGID",
        "SYS_CHROOT",
        "KILL",
        "AUDIT_WRITE",
        "NET_BIND_SERVICE",
    ] {
        args.extend(["--cap-add".into(), cap.into()]);
    }
    match backend {
        "cuda" => args.extend(["--gpus".into(), "all".into()]),
        "rocm" => args.extend([
            "--device".into(),
            "/dev/kfd".into(),
            "--device".into(),
            "/dev/dri".into(),
        ]),
        _ => bail!("unsupported lending backend"),
    }
    args.extend([
        "-p".into(),
        "127.0.0.1::22".into(),
        "-v".into(),
        format!("{PREFIX}{}:/work", session.label),
        "-v".into(),
        format!("{}:/run/kindling:ro", run_dir.display()),
        session.image.clone(),
    ]);
    Ok(args)
}

pub(crate) trait LendDocker {
    async fn run(&self, args: &[String]) -> Result<()>;
    async fn host_port(&self, name: &str) -> Result<Option<u16>>;
    async fn host_key(&self, name: &str) -> Result<Option<String>>;
    async fn running(&self, name: &str) -> Result<bool>;
    async fn stop_rm(&self, name: &str) -> Result<()>;
    async fn list(&self) -> Result<Vec<String>>;
}

pub(crate) struct Docker;

async fn docker(args: &[impl AsRef<std::ffi::OsStr>]) -> Result<String> {
    let out = Command::new("docker").args(args).output().await?;
    ensure!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr).trim()
    );
    Ok(String::from_utf8(out.stdout)?.trim().to_owned())
}

impl LendDocker for Docker {
    async fn run(&self, args: &[String]) -> Result<()> {
        docker(args).await?;
        Ok(())
    }

    async fn host_port(&self, name: &str) -> Result<Option<u16>> {
        let addr = docker(&["port", name, "22/tcp"]).await?;
        Ok(addr.strip_prefix("127.0.0.1:").and_then(|p| p.parse().ok()))
    }

    async fn host_key(&self, name: &str) -> Result<Option<String>> {
        let key = docker(&[
            "exec",
            name,
            "cat",
            "/work/.kindling/ssh_host_ed25519_key.pub",
        ])
        .await;
        let key = match key {
            Err(e) if e.to_string().contains("No such file") => return Ok(None),
            other => other?,
        };
        let mut fields = key.split_whitespace();
        Ok(fields
            .next()
            .zip(fields.next())
            .map(|(kind, data)| format!("{kind} {data}")))
    }

    async fn running(&self, name: &str) -> Result<bool> {
        Ok(docker(&["inspect", "--format", "{{.State.Running}}", name]).await? == "true")
    }

    async fn stop_rm(&self, name: &str) -> Result<()> {
        let _ = docker(&["stop", "-t", "10", name]).await;
        docker(&["rm", "-f", name]).await?;
        Ok(())
    }

    async fn list(&self) -> Result<Vec<String>> {
        Ok(docker(&["ps", "-a", "--format", "{{.Names}}"])
            .await?
            .lines()
            .filter(|n| n.starts_with(PREFIX))
            .map(String::from)
            .collect())
    }
}

#[derive(Clone)]
struct Session {
    status: LendSessionStatus,
    port: Option<u16>,
    eviction: Option<LendEvict>,
}

impl Session {
    fn new(id: &str) -> Self {
        Self {
            status: LendSessionStatus {
                id: id.into(),
                state: State::Starting,
                reason: None,
                host_key: None,
            },
            port: None,
            eviction: None,
        }
    }

    fn finish(&mut self, state: State, reason: &str) {
        self.status.state = state;
        self.status.reason = Some(reason.into());
        self.port = None;
    }

    fn notice(
        &mut self,
        spec: &DesiredLendSession,
        now: u64,
        dir: &Path,
        urgent: Option<&LendEvict>,
    ) -> Result<()> {
        let expiry = LendEvict {
            deadline: spec.expires_at,
            reason: "expired".into(),
        };
        let next = spec
            .evict
            .as_ref()
            .filter(|e| e.deadline < spec.expires_at)
            .or_else(|| {
                (now >= spec.expires_at.saturating_sub(120) || spec.evict.is_some())
                    .then_some(&expiry)
            })
            .into_iter()
            .chain(urgent)
            .min_by_key(|e| e.deadline);
        let path = dir.join("eviction.json");
        if self.eviction.is_none() && path.exists() {
            self.eviction = Some(serde_json::from_slice(&fs::read(&path)?)?);
        }
        if let Some(e) = next
            && self
                .eviction
                .as_ref()
                .is_none_or(|old| e.deadline < old.deadline)
        {
            let body = json!({"reason": e.reason, "deadline": e.deadline, "grace_s": e.deadline.saturating_sub(now)});
            write_atomic(&path, &serde_json::to_vec(&body)?, false)?;
            self.eviction = Some(e.clone());
        }
        if let Some(e) = &self.eviction {
            self.status.state = State::Evicting;
            self.status.reason = Some(e.reason.clone());
        }
        Ok(())
    }
}

pub(crate) struct LendManager<D = Docker> {
    paths: Paths,
    backend: String,
    docker: D,
    desired: Mutex<Option<DesiredLend>>,
    swept: AtomicBool,
    sessions: Mutex<Vec<Session>>,
    tunnels: Mutex<HashMap<String, tokio::task::JoinHandle<()>>>,
}

impl<D: LendDocker> LendManager<D> {
    pub(crate) fn new(paths: Paths, backend: String, docker: D) -> Self {
        Self {
            paths,
            backend,
            docker,
            desired: Mutex::default(),
            swept: AtomicBool::new(false),
            sessions: Mutex::default(),
            tunnels: Mutex::default(),
        }
    }

    pub(crate) fn set_desired(&self, desired: Option<DesiredLend>) {
        *self.desired.lock().unwrap() = desired.filter(|_| lend_enabled(&self.paths));
    }

    pub(crate) fn status(&self) -> Vec<LendSessionStatus> {
        self.sessions
            .lock()
            .unwrap()
            .iter()
            .map(|s| s.status.clone())
            .collect()
    }

    fn session_port(&self, id: &str) -> Option<u16> {
        self.sessions
            .lock()
            .unwrap()
            .iter()
            .find(|s| {
                s.status.id == id && matches!(s.status.state, State::Running | State::Evicting)
            })?
            .port
    }

    pub(crate) async fn tick(&self, now_unix: u64, available_bytes: u64) -> Result<()> {
        if !lend_enabled(&self.paths) {
            self.set_desired(None);
        }
        let desired = self.desired.lock().unwrap().clone();
        let mut previous = self.sessions.lock().unwrap().clone();
        // Idle machines sweep leftovers once, then skip docker.
        if desired.is_none() && previous.is_empty() && self.swept.swap(true, Ordering::Relaxed) {
            return Ok(());
        }
        let names = self.docker.list().await?;
        let root = self.paths.root().join("lend");
        let mut sessions = Vec::new();
        let wanted = |id: &str| {
            desired
                .as_ref()
                .is_some_and(|d| d.sessions.iter().any(|s| s.id == id))
        };
        for name in &names {
            if let Some(id) = name.strip_prefix(PREFIX)
                && valid_id(id)
                && !wanted(id)
            {
                if let Err(err) = self.docker.stop_rm(name).await {
                    eprintln!("kindling: stopping {name}: {err}");
                    continue;
                }
                remove_dir(&root.join(id));
            }
        }
        for s in &previous {
            let id = &s.status.id;
            if !wanted(id) && valid_id(id) && !names.contains(&format!("{PREFIX}{id}")) {
                remove_dir(&root.join(id));
            }
        }
        if let Some(desired) = &desired {
            // Zero means the reading failed, not low memory.
            let urgent =
                (available_bytes != 0 && available_bytes < LOW_MEMORY_BYTES).then(|| LendEvict {
                    reason: "low_memory".into(),
                    deadline: now_unix.saturating_add(10),
                });
            for spec in &desired.sessions {
                let mut session = previous
                    .iter()
                    .position(|s| s.status.id == spec.id)
                    .map(|i| previous.swap_remove(i))
                    .unwrap_or_else(|| Session::new(&spec.id));
                let exists = names.contains(&format!("{PREFIX}{}", spec.id));
                if !matches!(session.status.state, State::Stopped | State::Failed)
                    && let Err(err) = self
                        .reconcile(
                            &mut session,
                            spec,
                            &desired.relay_public_key,
                            exists,
                            now_unix,
                            urgent.as_ref(),
                        )
                        .await
                {
                    eprintln!("kindling: lending {}: {err}", spec.id);
                }
                sessions.push(session);
            }
        }
        *self.sessions.lock().unwrap() = sessions;
        let mut tunnels = self.tunnels.lock().unwrap();
        tunnels.retain(|id, task| {
            let active = self.session_port(id).is_some();
            if !active {
                task.abort();
            }
            active
        });
        if let Some(desired) = desired {
            for spec in desired.sessions {
                if let Some(port) = self.session_port(&spec.id) {
                    tunnels.entry(spec.id.clone()).or_insert_with(|| {
                        tokio::spawn(crate::lend_tunnel::run_tunnel(
                            desired.relay_url.clone(),
                            spec.id,
                            spec.label,
                            spec.token,
                            format!("127.0.0.1:{port}"),
                        ))
                    });
                }
            }
        }
        Ok(())
    }

    async fn reconcile(
        &self,
        session: &mut Session,
        spec: &DesiredLendSession,
        key: &str,
        exists: bool,
        now: u64,
        urgent: Option<&LendEvict>,
    ) -> Result<()> {
        ensure!(valid_id(&spec.id), "invalid session id");
        let dir = self.paths.root().join("lend").join(&spec.id).join("run");
        let name = format!("{PREFIX}{}", spec.id);
        let pending = !exists && !dir.join("session.json").exists();
        if pending && let Some(e) = urgent {
            session.finish(State::Failed, &e.reason);
            return Ok(());
        }
        session.notice(spec, now, &dir, urgent)?;
        if let Some(e) = &session.eviction
            && now >= e.deadline
        {
            if exists {
                self.docker.stop_rm(&name).await?;
            }
            session.status.state = State::Stopped;
            session.port = None;
        } else if pending {
            if let Err(err) = self.start(spec, key, &dir).await {
                session.finish(
                    State::Failed,
                    err.to_string().lines().next().unwrap_or_default(),
                );
            }
        } else if !exists || !self.docker.running(&name).await? {
            session.finish(State::Stopped, "exited");
        } else {
            if session.status.host_key.is_none() {
                session.status.host_key = self.docker.host_key(&name).await?;
            }
            if session.status.host_key.is_some() {
                if session.eviction.is_none() {
                    session.status.state = State::Running;
                }
                if session.port.is_none() {
                    session.port = self.docker.host_port(&name).await?;
                }
            }
        }
        Ok(())
    }

    async fn start(&self, spec: &DesiredLendSession, key: &str, dir: &Path) -> Result<()> {
        let args = lend_run_args(spec, &self.backend, dir)?;
        write_atomic(
            &dir.join("authorized_keys"),
            format!("{}\n", key.trim_end()).as_bytes(),
            false,
        )?;
        let body =
            json!({"session_id": spec.id, "label": spec.label, "expires_at": spec.expires_at});
        write_atomic(
            &dir.join("session.json"),
            &serde_json::to_vec(&body)?,
            false,
        )?;
        self.docker.run(&args).await
    }
}

fn remove_dir(dir: &Path) {
    if dir.exists()
        && let Err(err) = fs::remove_dir_all(dir)
    {
        eprintln!("kindling: removing {}: {err}", dir.display());
    }
}

fn valid_id(id: &str) -> bool {
    id.strip_prefix("ls_").is_some_and(|hex| {
        hex.len() == 16
            && hex
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    })
}

#[cfg(test)]
mod lend_test;
