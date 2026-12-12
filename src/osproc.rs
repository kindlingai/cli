//! Cross-platform process helpers: liveness, signalling, detaching, restart backoff.

use std::time::Duration;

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

/// Asks `pid` to stop (SIGTERM on Unix, a hard kill on Windows). True when delivered.
pub fn terminate_pid(pid: u32) -> bool {
    #[cfg(unix)]
    {
        signal(pid, nix::sys::signal::Signal::SIGTERM)
    }
    #[cfg(windows)]
    {
        // shortcut: Windows has no SIGTERM, this is a hard kill; add a console ctrl event if graceful stop is needed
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
    // A pid above i32::MAX would wrap negative and signal a process group.
    i32::try_from(pid)
        .is_ok_and(|p| nix::sys::signal::kill(nix::unistd::Pid::from_raw(p), sig).is_ok())
}

/// Prepares `cmd` for a child that outlives this process: no console window on Windows.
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

/// Puts this process in a kill-on-close job so its children die with it
/// (the systemd cgroup equivalent). Failure is reported and ignored.
#[cfg(windows)]
pub fn kill_children_on_exit() {
    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
        SetInformationJobObject,
    };
    use windows_sys::Win32::System::Threading::GetCurrentProcess;

    // SAFETY: plain Win32 calls with a zeroed POD struct of the size passed; the job handle
    // is deliberately leaked so it closes only when this process exits.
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

/// Backoff before restarting a crashed child: resets to 2 s after a run of 60 s or more,
/// otherwise doubles `prev` (at least 2 s) up to 60 s. Mirrors systemd `RestartSec`/`RestartMaxDelaySec`.
pub fn next_restart_delay(prev: Duration, ran: Duration) -> Duration {
    if ran >= RESTART_MAX {
        RESTART_MIN
    } else {
        (prev.max(RESTART_MIN) * 2).min(RESTART_MAX)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restart_delay_resets_doubles_and_caps() {
        let s = Duration::from_secs;
        assert_eq!(next_restart_delay(s(32), s(60)), s(2));
        let mut d = s(2);
        let mut seen = vec![];
        for _ in 0..3 {
            d = next_restart_delay(d, s(1));
            seen.push(d);
        }
        assert_eq!(seen, [s(4), s(8), s(16)]);
        assert_eq!(next_restart_delay(s(40), s(1)), s(60));
        assert_eq!(next_restart_delay(s(60), s(59)), s(60));
    }

    #[test]
    fn own_pid_is_alive() {
        assert!(pid_alive(std::process::id()));
    }
}
