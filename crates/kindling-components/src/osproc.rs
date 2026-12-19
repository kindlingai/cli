//! Cross-platform process helpers: liveness, signalling, detaching, restart backoff.

use crate::paths::{create_mode, set_mode};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use rand::RngCore;
use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::time::Duration;
use tokio::process::Child;

const MAX_LOG_BYTES: u64 = 10 * 1024 * 1024;

/// True when a process with `pid` exists.
pub fn pid_alive(pid: u32) -> bool {
    #[cfg(unix)]
    {
        i32::try_from(pid)
            .is_ok_and(|p| nix::sys::signal::kill(nix::unistd::Pid::from_raw(p), None).is_ok())
    }
    #[cfg(windows)]
    {
        use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System};
        let pid = Pid::from_u32(pid);
        let mut sys = System::new();
        sys.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[pid]),
            true,
            ProcessRefreshKind::nothing(),
        );
        sys.process(pid).is_some()
    }
}

/// SIGTERM (Windows: hard kill). True when delivered.
pub fn terminate_pid(pid: u32) -> bool {
    #[cfg(unix)]
    {
        signal(pid, nix::sys::signal::Signal::SIGTERM)
    }
    #[cfg(windows)]
    {
        // shortcut: Windows hard-kills, add console ctrl event if needed
        use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System};
        let pid = Pid::from_u32(pid);
        let mut sys = System::new();
        sys.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[pid]),
            true,
            ProcessRefreshKind::nothing(),
        );
        sys.process(pid).is_some_and(|p| p.kill())
    }
}

/// Force-kills `pid` (SIGKILL on Unix). True when delivered.
pub fn kill_pid(pid: u32) -> bool {
    #[cfg(unix)]
    {
        signal(pid, nix::sys::signal::Signal::SIGKILL)
    }
    #[cfg(windows)]
    {
        terminate_pid(pid)
    }
}

#[cfg(unix)]
fn signal(pid: u32, sig: nix::sys::signal::Signal) -> bool {
    // Pids above i32::MAX would signal a process group.
    i32::try_from(pid)
        .is_ok_and(|p| nix::sys::signal::kill(nix::unistd::Pid::from_raw(p), sig).is_ok())
}

/// Detaches a long-lived child (no console window on Windows).
pub fn detach(cmd: &mut std::process::Command) {
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(0x0800_0000 /* CREATE_NO_WINDOW */);
    }
    #[cfg(not(windows))]
    {
        let _ = cmd;
    }
}

/// Kill-on-close job so children die with us. Failure is ignored.
#[cfg(windows)]
pub fn kill_children_on_exit() {
    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
        SetInformationJobObject,
    };
    use windows_sys::Win32::System::Threading::GetCurrentProcess;

    // SAFETY: zeroed POD with correct size. Job handle deliberately leaked.
    unsafe {
        let job = CreateJobObjectW(std::ptr::null(), std::ptr::null());
        if job.is_null() {
            eprintln!("kill_children_on_exit: CreateJobObjectW failed");
            return;
        }
        let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = std::mem::zeroed();
        info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        if SetInformationJobObject(
            job,
            JobObjectExtendedLimitInformation,
            (&raw const info).cast(),
            std::mem::size_of_val(&info) as u32,
        ) == 0
            || AssignProcessToJobObject(job, GetCurrentProcess()) == 0
        {
            eprintln!("kill_children_on_exit: could not assign process to job object");
        }
    }
}

const RESTART_MIN: Duration = Duration::from_secs(2);
const RESTART_MAX: Duration = Duration::from_secs(60);

/// 2s doubling to 60s, reset after 60s run (systemd-like).
pub fn next_restart_delay(prev: Duration, ran: Duration) -> Duration {
    if ran >= RESTART_MAX {
        RESTART_MIN
    } else {
        (prev.max(RESTART_MIN) * 2).min(RESTART_MAX)
    }
}

pub async fn terminate_child_with_grace(child: &mut Child, grace: Duration) {
    if let Some(pid) = child.id() {
        terminate_pid(pid);
    }
    match tokio::time::timeout(grace, child.wait()).await {
        Ok(_) => {}
        Err(_) => {
            if let Some(pid) = child.id() {
                kill_pid(pid);
            }
            let _ = child.wait().await;
        }
    }
}

pub fn generate_internal_key() -> String {
    let mut buf = [0u8; 32];
    rand::rng().fill_bytes(&mut buf);
    URL_SAFE_NO_PAD.encode(buf)
}

pub fn open_truncated_log(path: &Path) -> std::io::Result<(fs::File, fs::File)> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    if let Ok(meta) = fs::metadata(path)
        && meta.len() > MAX_LOG_BYTES
    {
        let mut f = fs::File::open(path)?;
        let start = meta.len() - MAX_LOG_BYTES;
        f.seek(SeekFrom::Start(start))?;
        let mut tail = Vec::with_capacity(MAX_LOG_BYTES as usize);
        f.read_to_end(&mut tail)?;
        drop(f);
        let mut out = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(path)?;
        out.write_all(&tail)?;
    }

    let stdout_file = {
        let mut opts = OpenOptions::new();
        opts.create(true).append(true);
        create_mode(&mut opts, 0o644);
        opts.open(path)?
    };
    let _ = set_mode(path, 0o644);
    let stderr_file = stdout_file.try_clone()?;
    Ok((stdout_file, stderr_file))
}

#[cfg(test)]
mod osproc_test;
