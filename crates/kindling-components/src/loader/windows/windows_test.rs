use super::*;
use crate::paths::InstallMode;

#[tokio::test]
async fn stop_waits_validated() {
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
fn checks_loopback_owner() {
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
async fn readiness_requires_auth() {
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
fn rejects_reused_pid() {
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
