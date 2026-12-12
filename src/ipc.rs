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
    use std::time::{Duration, Instant};
    use tokio::net::windows::named_pipe::{
        ClientOptions, NamedPipeClient, NamedPipeServer, ServerOptions,
    };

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
            let name = super::pipe_name(path);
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
        let name = super::pipe_name(path);
        let start = Instant::now();
        loop {
            match ClientOptions::new().open(&name) {
                Err(err)
                    if err.raw_os_error() == Some(ERROR_PIPE_BUSY)
                        && start.elapsed() < BUSY_TIMEOUT =>
                {
                    tokio::time::sleep(BUSY_RETRY).await;
                }
                other => return other,
            }
        }
    }
}

pub use imp::{ClientStream, Listener, ServerStream, connect};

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
