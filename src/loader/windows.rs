use super::{LOADER_LOCAL_ADDR, UNIX_SYNC_TIMEOUT, catalog_ready_over};
use crate::paths::{Paths, write_atomic};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::fs::{self, File};
use std::io;
use std::net::{Ipv4Addr, TcpListener, TcpStream};
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::path::{Path, PathBuf};
use std::time::Duration;
use windows_sys::Win32::Foundation::{
    ERROR_INSUFFICIENT_BUFFER, ERROR_INVALID_PARAMETER, FILETIME, NO_ERROR, WAIT_OBJECT_0,
    WAIT_TIMEOUT,
};
use windows_sys::Win32::NetworkManagement::IpHelper::{
    GetExtendedTcpTable, MIB_TCP_STATE_ESTAB, MIB_TCPROW_OWNER_PID, TCP_TABLE_OWNER_PID_CONNECTIONS,
};
use windows_sys::Win32::Networking::WinSock::AF_INET;
use windows_sys::Win32::System::Threading::{
    GetProcessTimes, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION, PROCESS_SYNCHRONIZE,
    PROCESS_TERMINATE, TerminateProcess, WaitForSingleObject,
};

// The PID alone is not an identity after a crash or a reboot.
fn process(pid: u32, access: u32) -> io::Result<Option<(OwnedHandle, u64)>> {
    let raw = unsafe {
        OpenProcess(
            PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_SYNCHRONIZE | access,
            0,
            pid,
        )
    };
    if raw.is_null() {
        let err = io::Error::last_os_error();
        return if err.raw_os_error() == Some(ERROR_INVALID_PARAMETER as i32) {
            Ok(None)
        } else {
            Err(err)
        };
    }
    let handle = unsafe { OwnedHandle::from_raw_handle(raw) };
    match unsafe { WaitForSingleObject(raw, 0) } {
        WAIT_OBJECT_0 => return Ok(None),
        WAIT_TIMEOUT => {}
        _ => return Err(io::Error::last_os_error()),
    }
    let [mut start, mut end, mut kernel, mut user] = [FILETIME::default(); 4];
    if unsafe { GetProcessTimes(raw, &mut start, &mut end, &mut kernel, &mut user) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let created = (u64::from(start.dwHighDateTime) << 32) | u64::from(start.dwLowDateTime);
    Ok(Some((handle, created)))
}

// Check the server half of this exact connection, not a listener that may have been replaced.
fn owns_connection(pid: u32, client: u16, server: u16) -> bool {
    let mut words = Vec::<u32>::new();
    let mut bytes = 0;
    let mut buffer = std::ptr::null_mut();
    loop {
        let status = unsafe {
            GetExtendedTcpTable(
                buffer,
                &mut bytes,
                0,
                AF_INET.into(),
                TCP_TABLE_OWNER_PID_CONNECTIONS,
                0,
            )
        };
        match status {
            ERROR_INSUFFICIENT_BUFFER => {
                words.resize(bytes.div_ceil(4) as usize, 0);
                buffer = words.as_mut_ptr().cast();
            }
            NO_ERROR => break,
            _ => return false,
        }
    }
    // MIB_TCPTABLE_OWNER_PID is a DWORD count followed by DWORD-aligned rows.
    let rows = unsafe {
        std::slice::from_raw_parts(
            words[1..].as_ptr().cast::<MIB_TCPROW_OWNER_PID>(),
            words[0] as usize,
        )
    };
    let localhost = u32::from_ne_bytes(Ipv4Addr::LOCALHOST.octets());
    rows.iter().any(|row| {
        row.dwState == MIB_TCP_STATE_ESTAB as u32
            && row.dwOwningPid == pid
            && row.dwLocalAddr == localhost
            && row.dwRemoteAddr == localhost
            && row.dwLocalPort as u16 == server.to_be()
            && row.dwRemotePort as u16 == client.to_be()
    })
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Session {
    pid: u32,
    created: u64,
    pub(crate) token: String,
}

impl Session {
    pub(crate) fn owner_id(&self) -> String {
        format!("{}:{}", self.pid, self.created)
    }

    fn read(dir: &Path) -> Result<Option<Self>> {
        let bytes = match fs::read(dir.join("local-token")) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        let session: Self = serde_json::from_slice(&bytes)
            .map_err(|_| anyhow::anyhow!("invalid model-loader session"))?;
        ensure!(
            !session.token.is_empty() && session.token.bytes().all(|b| b.is_ascii_graphic()),
            "invalid model-loader token"
        );
        Ok(Some(session))
    }

    fn owner(&self, access: u32) -> io::Result<Option<OwnedHandle>> {
        Ok(process(self.pid, access)?
            .and_then(|(handle, created)| (created == self.created).then_some(handle)))
    }
}

pub(crate) fn connect(dir: &Path) -> Option<(TcpStream, Session)> {
    let session = Session::read(dir).ok()??;
    let _owner = session.owner(0).ok()??;
    let addr = LOADER_LOCAL_ADDR.parse().ok()?;
    let stream = TcpStream::connect_timeout(&addr, UNIX_SYNC_TIMEOUT).ok()?;
    owns_connection(session.pid, stream.local_addr().ok()?.port(), addr.port())
        .then_some((stream, session))
}

fn lock(paths: &Paths) -> Result<File> {
    let file = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(paths.loader_dir().join("local.lock"))?;
    file.try_lock()
        .context("model-loader is already managed or starting")?;
    Ok(file)
}

pub struct Launch {
    _lock: File,
    path: PathBuf,
    token: String,
    detached: bool,
}

impl Launch {
    pub fn begin(paths: &Paths) -> Result<Self> {
        let guard = lock(paths)?;
        if let Some(session) = Session::read(&paths.loader_dir())? {
            ensure!(
                session.owner(0)?.is_none(),
                "model-loader is already running"
            );
        }
        // User and system installs have separate state directories but share this port.
        TcpListener::bind(LOADER_LOCAL_ADDR).context("model-loader local port 7763 is in use")?;
        let _ = fs::remove_file(paths.loader_local_token_file());
        let _ = fs::remove_file(paths.loader_pid_file());
        Ok(Self {
            _lock: guard,
            path: paths.loader_local_token_file(),
            token: crate::supervisor::generate_internal_key(),
            detached: false,
        })
    }

    pub fn configure(&self, cmd: &mut std::process::Command) {
        cmd.env("MODEL_LOADER_LOCAL_TOKEN", &self.token);
    }

    pub(super) async fn publish_if_ready(&self, pid: u32) -> Result<bool> {
        let Ok(Ok(stream)) = tokio::time::timeout(
            Duration::from_secs(1),
            tokio::net::TcpStream::connect(LOADER_LOCAL_ADDR),
        )
        .await
        else {
            return Ok(false);
        };
        self.publish_over(pid, stream).await
    }

    async fn publish_over(&self, pid: u32, stream: tokio::net::TcpStream) -> Result<bool> {
        let Some((_owner, created)) = process(pid, 0)? else {
            return Ok(false);
        };
        if !owns_connection(pid, stream.local_addr()?.port(), stream.peer_addr()?.port())
            || !catalog_ready_over(stream, Some(&self.token)).await
        {
            return Ok(false);
        }
        let session = Session {
            pid,
            created,
            token: self.token.clone(),
        };
        write_atomic(&self.path, &serde_json::to_vec(&session)?, true)?;
        Ok(true)
    }

    pub async fn detach(mut self, mut child: std::process::Child, pid_file: &Path) -> Result<()> {
        let pid = child.id();
        let result = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                ensure!(
                    child.try_wait()?.is_none(),
                    "model-loader exited before becoming ready"
                );
                if self.publish_if_ready(pid).await? {
                    return write_atomic(pid_file, format!("{pid}\n").as_bytes(), false);
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .context("model-loader readiness timed out")
        .and_then(|r| r);
        self.detached = result.is_ok();
        if !self.detached && child.kill().is_ok() {
            let _ = child.wait();
        }
        result
    }
}

impl Drop for Launch {
    fn drop(&mut self) {
        if !self.detached {
            let _ = fs::remove_file(&self.path);
        }
    }
}

async fn terminate(owner: OwnedHandle) -> Result<()> {
    // Keep the validated handle through termination and wait; never reopen by PID.
    if unsafe { TerminateProcess(owner.as_raw_handle(), 1) } == 0 {
        return Err(io::Error::last_os_error()).context("failed to terminate model-loader");
    }
    tokio::task::spawn_blocking(move || {
        match unsafe { WaitForSingleObject(owner.as_raw_handle(), 10_000) } {
            WAIT_OBJECT_0 => Ok(()),
            WAIT_TIMEOUT => anyhow::bail!("timed out waiting for model-loader to exit"),
            _ => Err(io::Error::last_os_error()).context("failed to wait for model-loader"),
        }
    })
    .await?
}

pub async fn stop(paths: &Paths) -> Result<bool> {
    if !paths.loader_dir().try_exists()? {
        return Ok(false);
    }
    let _lock = lock(paths)?;
    let pid_file = paths.loader_pid_file();
    let Some(session) = Session::read(&paths.loader_dir())? else {
        ensure!(!pid_file.try_exists()?, "missing model-loader session");
        return Ok(false);
    };
    let stopped = if let Some(owner) = session.owner(PROCESS_TERMINATE)? {
        ensure!(
            fs::read_to_string(&pid_file)?.trim().parse::<u32>()? == session.pid,
            "not a standalone model-loader"
        );
        terminate(owner).await?;
        true
    } else {
        false
    };
    if pid_file.try_exists()? {
        fs::remove_file(pid_file)?;
    }
    fs::remove_file(paths.loader_local_token_file())?;
    Ok(stopped)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paths::InstallMode;

    #[tokio::test]
    async fn stop_preserves_unverified_session_and_waits_for_the_validated_child() {
        use std::process::{Command, Stdio};
        let mut child = Command::new("cmd.exe")
            .args(["/D", "/Q", "/K"])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let root = std::env::temp_dir().join(format!("kindling-loader-{}", rand::random::<u64>()));
        let paths = Paths::with_root(root.clone(), InstallMode::User);
        let pid = child.id();
        let (query_only, created) = process(pid, 0).unwrap().unwrap();
        let session = Session {
            pid,
            created,
            token: "active".into(),
        };
        let bytes = serde_json::to_vec(&session).unwrap();
        write_atomic(&paths.loader_local_token_file(), &bytes, true).unwrap();
        fs::write(paths.loader_pid_file(), "0").unwrap();
        assert!(terminate(query_only).await.is_err());
        assert!(stop(&paths).await.is_err());
        assert!(child.try_wait().unwrap().is_none());
        assert_eq!(fs::read(paths.loader_local_token_file()).unwrap(), bytes);
        assert_eq!(fs::read(paths.loader_pid_file()).unwrap(), b"0");

        fs::write(paths.loader_pid_file(), pid.to_string()).unwrap();
        assert!(stop(&paths).await.unwrap());
        assert!(child.try_wait().unwrap().is_some());
        assert!(!paths.loader_local_token_file().exists());
        assert!(!paths.loader_pid_file().exists());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn checks_server_side_owner_of_loopback_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let server = listener.local_addr().unwrap();
        let client = TcpStream::connect(server).unwrap();
        let (_accepted, peer) = listener.accept().unwrap();
        assert_eq!(client.local_addr().unwrap(), peer);
        let pid = std::process::id();
        assert!(owns_connection(pid, peer.port(), server.port()));
        assert!(!owns_connection(pid + 1, peer.port(), server.port()));
    }

    #[tokio::test]
    async fn only_authenticated_readiness_publishes_a_session_until_shutdown() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let root = std::env::temp_dir().join(format!("kindling-loader-{}", rand::random::<u64>()));
        let paths = Paths::with_root(root.clone(), InstallMode::User);
        fs::create_dir_all(paths.loader_dir()).unwrap();
        let launch = Launch {
            _lock: lock(&paths).unwrap(),
            path: paths.loader_local_token_file(),
            token: "secret".into(),
            detached: false,
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        for code in [401, 200] {
            let client = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            let (mut server, _) = listener.accept().await.unwrap();
            let (published, ()) = tokio::join!(
                launch.publish_over(std::process::id(), client),
                async {
                    let expected = b"GET /catalog HTTP/1.0\r\nHost: localhost\r\nAuthorization: Bearer secret\r\nConnection: close\r\n\r\n";
                    let mut request = [0; 128];
                    server
                        .read_exact(&mut request[..expected.len()])
                        .await
                        .unwrap();
                    assert_eq!(&request[..expected.len()], expected);
                    assert!(!launch.path.exists());
                    server
                        .write_all(format!("HTTP/1.0 {code} status\r\n\r\n").as_bytes())
                        .await
                        .unwrap();
                    server.shutdown().await.unwrap();
                }
            );
            assert_eq!(published.unwrap(), code == 200);
            assert_eq!(launch.path.exists(), code == 200);
        }
        drop(launch);
        assert!(!paths.loader_local_token_file().exists());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn competing_launch_preserves_session_and_reused_pid_is_rejected() {
        let root = std::env::temp_dir().join(format!("kindling-loader-{}", rand::random::<u64>()));
        let paths = Paths::with_root(root.clone(), InstallMode::User);
        let pid = std::process::id();
        let (_, created) = process(pid, 0).unwrap().unwrap();
        let mut session = Session {
            pid,
            created,
            token: "active".into(),
        };
        let bytes = serde_json::to_vec(&session).unwrap();
        write_atomic(&paths.loader_local_token_file(), &bytes, true).unwrap();
        let guard = lock(&paths).unwrap();
        assert!(Launch::begin(&paths).is_err());
        drop(guard);
        assert!(Launch::begin(&paths).is_err());
        assert_eq!(fs::read(paths.loader_local_token_file()).unwrap(), bytes);
        session.created -= 1;
        assert!(session.owner(0).unwrap().is_none());
        fs::remove_dir_all(root).unwrap();
    }
}
