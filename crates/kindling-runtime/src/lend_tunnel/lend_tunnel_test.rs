use super::*;
use tokio::net::TcpListener;
use tokio::time::timeout;
use tokio_tungstenite::accept_hdr_async;
use tokio_tungstenite::tungstenite::handshake::server::Request;

const CONTROL: &str = "/agent/control?session=ls_0123456789abcdef&label=spark-abc234";
const DATA: &str =
    "/agent/data?session=ls_0123456789abcdef&label=spark-abc234&conn=abcdefgh12345678";

async fn accept(relay: &TcpListener, path: &str) -> WebSocketStream<TcpStream> {
    let (tcp, _) = relay.accept().await.unwrap();
    accept_hdr_async(tcp, |req: &Request, response| {
        assert_eq!(req.method(), "GET");
        assert_eq!(req.uri().path_and_query().unwrap().as_str(), path);
        assert_eq!(req.headers()[AUTHORIZATION], "Bearer test-token");
        Ok(response)
    })
    .await
    .unwrap()
}

async fn echo(socket: &mut WebSocketStream<TcpStream>, bytes: &[u8]) {
    socket.send(Message::Binary(bytes.to_vec())).await.unwrap();
    let mut received = Vec::new();
    while received.len() < bytes.len() {
        let Message::Binary(chunk) = socket.next().await.unwrap().unwrap() else {
            panic!("expected binary frame");
        };
        received.extend(chunk);
    }
    assert_eq!(received, bytes);
}

#[tokio::test]
async fn relay_reconnect_keeps_data_open() {
    let relay = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ssh = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = ssh.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (mut tcp, _) = ssh.accept().await.unwrap();
        let (mut read, mut write) = tcp.split();
        tokio::io::copy(&mut read, &mut write).await.unwrap();
    });
    let tunnel = tokio::spawn(run_tunnel(
        format!("ws://{}/agent", relay.local_addr().unwrap()),
        "ls_0123456789abcdef".into(),
        "spark-abc234".into(),
        "test-token".into(),
        format!("127.0.0.1:{port}"),
    ));
    timeout(Duration::from_secs(5), async {
        let mut control = accept(&relay, CONTROL).await;
        for text in ["open BAD", "hello"] {
            control.send(Message::Text(text.into())).await.unwrap();
        }
        assert!(
            timeout(Duration::from_millis(150), relay.accept())
                .await
                .is_err()
        );
        control
            .send(Message::Text("open abcdefgh12345678".into()))
            .await
            .unwrap();
        let mut data = accept(&relay, DATA).await;
        echo(&mut data, &[0, 255, 42]).await;
        drop(control);
        let _replacement = accept(&relay, CONTROL).await;
        echo(&mut data, b"still connected").await;
        data.close(None).await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
    tunnel.abort();
}
