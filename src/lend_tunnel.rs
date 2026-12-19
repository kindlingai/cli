use futures_util::{SinkExt, StreamExt};
use http::HeaderValue;
use http::header::AUTHORIZATION;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{Instant, interval_at, sleep, timeout};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

const PING: Duration = Duration::from_secs(30);

async fn connect(
    url: &str,
    token: &str,
) -> anyhow::Result<WebSocketStream<MaybeTlsStream<TcpStream>>> {
    let mut request = url.into_client_request()?;
    let mut auth = HeaderValue::from_str(&format!("Bearer {token}"))?;
    auth.set_sensitive(true);
    request.headers_mut().insert(AUTHORIZATION, auth);
    Ok(timeout(Duration::from_secs(10), connect_async(request))
        .await??
        .0)
}

pub(crate) async fn run_tunnel(
    relay_url: String,
    session: String,
    label: String,
    token: String,
    port: u16,
) {
    crate::ws::ensure_rustls_provider();
    let base = relay_url.trim_end_matches('/');
    let query = format!("session={session}&label={label}");
    let control = format!("{base}/control?{query}");
    let mut delay = 1;
    loop {
        match connect(&control, &token).await {
            Ok(mut socket) => {
                delay = 1;
                let mut ping = interval_at(Instant::now() + PING, PING);
                let mut seen = true;
                loop {
                    tokio::select! {
                        _ = ping.tick() => {
                            // No frame since the last ping means a dead relay.
                            if !std::mem::take(&mut seen) {
                                break;
                            }
                            if socket.send(Message::Ping(Vec::new())).await.is_err() {
                                break;
                            }
                        }
                        frame = socket.next() => {
                            seen |= matches!(frame, Some(Ok(_)));
                            match frame {
                            Some(Ok(Message::Text(text))) => {
                                if let Some(conn) = text.strip_prefix("open ")
                                    && conn.len() == 16
                                    && conn.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
                                {
                                    let url = format!("{base}/data?{query}&conn={conn}");
                                    tokio::spawn(forward(url, token.clone(), port));
                                }
                            }
                            None | Some(Err(_) | Ok(Message::Close(_))) => break,
                            _ => {}
                            }
                        }
                    }
                }
            }
            Err(err) => eprintln!("kindling: lending tunnel {session}: {err}"),
        }
        sleep(Duration::from_secs(delay)).await;
        delay = (delay * 2).min(30);
    }
}

async fn forward(url: String, token: String, port: u16) -> anyhow::Result<()> {
    let socket = connect(&url, &token).await?;
    let mut tcp = TcpStream::connect(("127.0.0.1", port)).await?;
    let (mut read, mut write) = tcp.split();
    let (mut sink, mut stream) = socket.split();
    let upload = async {
        let mut buf = [0; 16384];
        loop {
            let n = read.read(&mut buf).await?;
            if n == 0 {
                return Ok(());
            }
            sink.send(Message::Binary(buf[..n].to_vec())).await?;
        }
    };
    let download = async {
        while let Some(frame) = stream.next().await {
            match frame? {
                Message::Binary(bytes) => write.write_all(&bytes).await?,
                Message::Close(_) => break,
                _ => {}
            }
        }
        Ok(())
    };
    let result: anyhow::Result<()> = tokio::select! {
        result = upload => result,
        result = download => result,
    };
    // A clean close lets the relay finish at once.
    let _ = sink.close().await;
    result
}

#[cfg(test)]
mod lend_tunnel_test;
