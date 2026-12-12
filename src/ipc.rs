//! Local control-channel transport: a Unix domain socket on Unix, a named pipe on Windows.

use std::io;
use std::path::Path;

#[cfg(unix)]
mod imp {
    use super::*;
    use tokio::net::{UnixListener, UnixStream};

    pub type ServerStream = UnixStream;
    pub type ClientStream = UnixStream;

    pub struct Listener(UnixListener);

    impl Listener {
        /// Binds `path` (replacing a stale socket file) and applies `mode` to it.
        pub fn bind(path: &Path, mode: u32) -> io::Result<Self> {
            if path.exists() {
                let _ = std::fs::remove_file(path);
            }
            let listener = UnixListener::bind(path)?;
            if let Err(err) = crate::paths::set_mode(path, mode) {
                eprintln!(
                    "kindling: failed to set permissions {mode:o} on {}: {err}",
                    path.display()
                );
            }
            Ok(Self(listener))
        }

        pub async fn accept(&mut self) -> io::Result<ServerStream> {
            Ok(self.0.accept().await?.0)
        }
    }

    pub async fn connect(path: &Path) -> io::Result<ClientStream> {
        UnixStream::connect(path).await
    }
}

#[cfg(windows)]
mod imp {
    use super::*;
    use crate::paths::{InstallMode, default_state_dir, detect_install_mode};
    use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
    use std::ptr::null_mut;
    use std::time::{Duration, Instant};
    use tokio::net::windows::named_pipe::{
        ClientOptions, NamedPipeClient, NamedPipeServer, ServerOptions,
    };
    use windows_sys::Win32::Foundation::{ERROR_SUCCESS, LocalFree};
    use windows_sys::Win32::Security::Authorization::{GetSecurityInfo, SE_KERNEL_OBJECT};
    use windows_sys::Win32::Security::{
        EqualSid, GetTokenInformation, IsWellKnownSid, OWNER_SECURITY_INFORMATION, PSID,
        TOKEN_QUERY, TokenUser, WinLocalServiceSid,
    };
    use windows_sys::Win32::System::SystemServices::SE_TOKEN_USER;
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};

    pub type ServerStream = NamedPipeServer;
    pub type ClientStream = NamedPipeClient;

    const ERROR_PIPE_BUSY: i32 = 231;
    const BUSY_RETRY: Duration = Duration::from_millis(50);
    const BUSY_TIMEOUT: Duration = Duration::from_secs(2);

    pub struct Listener {
        name: String,
        server: NamedPipeServer,
    }

    impl Listener {
        /// Creates the first instance of the pipe derived from `path`.
        /// shortcut: the pipe keeps the default DACL (owner, SYSTEM and admins full, others read) and ignores `mode`; add an explicit ACL when system mode must be group-restricted
        pub fn bind(path: &Path, _mode: u32) -> io::Result<Self> {
            let name = pipe_name(&control_path(path)?);
            let server = ServerOptions::new()
                .first_pipe_instance(true)
                .create(&name)?;
            Ok(Self { name, server })
        }

        pub async fn accept(&mut self) -> io::Result<ServerStream> {
            self.server.connect().await?;
            let next = ServerOptions::new().create(&self.name)?;
            Ok(std::mem::replace(&mut self.server, next))
        }
    }

    pub async fn connect(path: &Path) -> io::Result<ClientStream> {
        let path = control_path(path)?;
        let name = pipe_name(&path);
        let start = Instant::now();
        loop {
            match ClientOptions::new().open(&name) {
                Ok(client) => {
                    verify_pipe_owner(&client, &path)?;
                    return Ok(client);
                }
                Err(err)
                    if err.raw_os_error() == Some(ERROR_PIPE_BUSY)
                        && start.elapsed() < BUSY_TIMEOUT =>
                {
                    tokio::time::sleep(BUSY_RETRY).await;
                }
                Err(err) => return Err(err),
            }
        }
    }

    // Authenticate the opened handle, not the name: another account can bind it first.
    fn verify_pipe_owner(client: &ClientStream, path: &Path) -> io::Result<()> {
        let mut owner = null_mut();
        let mut descriptor = null_mut();
        // SAFETY: the client stays open and the owner SID lives in the returned descriptor.
        unsafe {
            let status = GetSecurityInfo(
                client.as_raw_handle(),
                SE_KERNEL_OBJECT,
                OWNER_SECURITY_INFORMATION,
                &mut owner,
                null_mut(),
                null_mut(),
                null_mut(),
                &mut descriptor,
            );
            if status != ERROR_SUCCESS {
                return Err(io::Error::from_raw_os_error(status as i32));
            }
            let result = check_owner(owner, path);
            LocalFree(descriptor);
            result
        }
    }

    // SAFETY: owner must be null or a valid SID for the duration of the call.
    unsafe fn check_owner(owner: PSID, path: &Path) -> io::Result<()> {
        let mut token = null_mut();
        let mut user = SE_TOKEN_USER::default();
        // SAFETY: the token is owned on success. SE_TOKEN_USER holds TOKEN_USER and its SID.
        unsafe {
            if OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) == 0 {
                return Err(io::Error::last_os_error());
            }
            let token = OwnedHandle::from_raw_handle(token);
            if GetTokenInformation(
                token.as_raw_handle(),
                TokenUser,
                (&raw mut user).cast(),
                size_of::<SE_TOKEN_USER>() as u32,
                &mut 0,
            ) == 0
            {
                return Err(io::Error::last_os_error());
            }
            if !owner.is_null() {
                if EqualSid(owner, user.Anonymous1.User.Sid) != 0 {
                    return Ok(());
                }
                if IsWellKnownSid(owner, WinLocalServiceSid) != 0 && is_system_pipe(path) {
                    return Ok(());
                }
            }
        }
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "untrusted control pipe owner",
        ))
    }

    fn is_system_pipe(path: &Path) -> bool {
        // A user install can fall back to the system state directory.
        detect_install_mode() == InstallMode::System
            || default_state_dir(InstallMode::System)
                .ok()
                .and_then(|dir| dir.canonicalize().ok())
                .is_some_and(|dir| path.parent() == Some(&dir))
    }

    #[test]
    fn rejects_unrelated_pipe_owner() {
        use windows_sys::Win32::Security::{CreateWellKnownSid, SID, WinWorldSid};

        let mut sid = SID::default();
        let owner = (&raw mut sid).cast();
        // SAFETY: the Everyone SID has one subauthority and fits in SID.
        unsafe {
            let mut size = size_of::<SID>() as u32;
            assert_ne!(
                CreateWellKnownSid(WinWorldSid, null_mut(), owner, &mut size),
                0
            );
            let err = check_owner(owner, Path::new("control.sock")).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        }
    }
}

pub use imp::{ClientStream, Listener, ServerStream, connect};

// The socket itself does not exist on Windows. Resolve its state directory instead.
#[cfg(any(windows, test))]
fn control_path(path: &Path) -> io::Result<std::path::PathBuf> {
    let path = std::path::absolute(path)?;
    let name = path.file_name().ok_or(io::ErrorKind::InvalidInput)?;
    Ok(path.parent().unwrap().canonicalize()?.join(name))
}

/// `\\.\pipe\kindling-<first 16 hex of sha256(lowercased path)>`.
#[cfg(any(windows, test))]
fn pipe_name(path: &Path) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(path.to_string_lossy().to_lowercase().as_bytes());
    let hex: String = digest[..8].iter().map(|b| format!("{b:02x}")).collect();
    format!(r"\\.\pipe\kindling-{hex}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relative_pipe_names_are_scoped_to_the_state_directory() {
        let cwd = std::env::current_dir().unwrap().canonicalize().unwrap();
        let relative = control_path(Path::new("control.sock")).unwrap();
        assert_eq!(pipe_name(&relative), pipe_name(&cwd.join("control.sock")));
        let other = control_path(Path::new("../control.sock")).unwrap();
        assert_ne!(pipe_name(&relative), pipe_name(&other));
    }

    #[test]
    fn pipe_name_is_case_insensitive_and_stable() {
        let a = pipe_name(Path::new(
            r"C:\Users\Me\AppData\Local\Kindling\control.sock",
        ));
        let b = pipe_name(Path::new(
            r"c:\users\me\appdata\local\kindling\CONTROL.SOCK",
        ));
        assert_eq!(a, b);
        assert!(a.starts_with(r"\\.\pipe\kindling-"));
        assert_eq!(a.len(), r"\\.\pipe\kindling-".len() + 16);
        assert_ne!(
            a,
            pipe_name(Path::new(r"C:\ProgramData\Kindling\control.sock"))
        );
    }
}
