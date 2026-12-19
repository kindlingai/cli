use super::*;

#[test]
fn converts_ws_urls() {
    assert_eq!(
        portal_ws_url("https://app.kindlingai.dev/").as_deref(),
        Some("wss://app.kindlingai.dev/api/v1/agent/ws")
    );
    assert_eq!(
        portal_ws_url("http://127.0.0.1:8798").as_deref(),
        Some("ws://127.0.0.1:8798/api/v1/agent/ws")
    );
    assert_eq!(portal_ws_url("ftp://example.com"), None);
}
