use super::*;

#[tokio::test]
async fn metrics_exclude_errors() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req_head = String::from_utf8_lossy(&buf[..n]);
                let first_line = req_head.lines().next().unwrap_or("");
                if first_line.contains("/v1/chat/completions?mode=json") {
                    tokio::time::sleep(Duration::from_millis(60)).await;
                    let body = r#"{"id":"1","choices":[]}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                } else if first_line.contains("/v1/chat/completions?mode=sse") {
                    // Headers now, first chunk after 150ms, second 70ms later.
                    let headers = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
                    let _ = stream.write_all(headers.as_bytes()).await;
                    let _ = stream.flush().await;
                    tokio::time::sleep(Duration::from_millis(150)).await;
                    let c1 = "data: {\"tok\":1}\n\n";
                    let _ = stream
                        .write_all(format!("{:x}\r\n{}\r\n", c1.len(), c1).as_bytes())
                        .await;
                    let _ = stream.flush().await;
                    tokio::time::sleep(Duration::from_millis(70)).await;
                    let c2 = "data: [DONE]\n\n";
                    let _ = stream
                        .write_all(format!("{:x}\r\n{}\r\n0\r\n\r\n", c2.len(), c2).as_bytes())
                        .await;
                } else if first_line.contains("/v1/chat/completions?mode=err500") {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    let body = r#"{"error":"boom"}"#;
                    let resp = format!(
                        "HTTP/1.1 500 Internal Server Error\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                } else if first_line.contains("/v1/chat/completions?mode=err400") {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    let body = r#"{"error":"bad"}"#;
                    let resp = format!(
                        "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                } else if first_line.contains("/v1/embeddings") {
                    tokio::time::sleep(Duration::from_millis(60)).await;
                    let body = r#"{"data":[]}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                }
                let _ = stream.shutdown().await;
            });
        }
    });

    // 1. Plain JSON: `busy_ms` tracked, `ttfb_hist` left empty.
    let m_json = MetricsStore::new();
    let ctx_json = test_proxy_context(Arc::clone(&m_json));
    assert_eq!(
        send_forwarded(
            &ctx_json,
            port,
            "inst-json",
            "/v1/chat/completions?mode=json",
            "/v1/chat/completions"
        )
        .await,
        StatusCode::OK
    );
    let p_json = m_json.prepare_sync_buckets(now_epoch_ms()).await;
    assert_eq!(p_json.buckets.len(), 1);
    assert!(
        p_json.buckets[0].busy_ms >= 40,
        "non-streaming 2xx generation should track busy_ms, got {}",
        p_json.buckets[0].busy_ms
    );
    assert_eq!(
        p_json.buckets[0].routes[0].ttfb_hist.iter().sum::<u64>(),
        0,
        "non-streaming JSON must NOT populate ttfb_hist"
    );
    assert_eq!(
        p_json.buckets[0].routes[0]
            .duration_hist
            .iter()
            .sum::<u64>(),
        1
    );

    // 2. SSE: `ttfb_hist` filled, prefill excluded from `busy_ms`.
    let m_sse = MetricsStore::new();
    let ctx_sse = test_proxy_context(Arc::clone(&m_sse));
    assert_eq!(
        send_forwarded(
            &ctx_sse,
            port,
            "inst-sse",
            "/v1/chat/completions?mode=sse",
            "/v1/chat/completions"
        )
        .await,
        StatusCode::OK
    );
    let p_sse = m_sse.prepare_sync_buckets(now_epoch_ms()).await;
    assert_eq!(p_sse.buckets.len(), 1);
    let sse_busy = p_sse.buckets[0].busy_ms;
    assert!(
        (40..145).contains(&sse_busy),
        "streaming busy_ms should exclude ~150ms prefill and reflect ~70ms decode, got {sse_busy}ms"
    );
    assert_eq!(
        p_sse.buckets[0].routes[0].ttfb_hist.iter().sum::<u64>(),
        1,
        "streaming 2xx SSE must populate ttfb_hist"
    );
    // ~150ms TTFT lands in bucket 3 (250ms) or higher.
    assert_eq!(
        p_sse.buckets[0].routes[0].ttfb_hist[..3]
            .iter()
            .sum::<u64>(),
        0
    );

    // 3. Errors must not populate `ttfb_hist` or `busy_ms`.
    let m_err = MetricsStore::new();
    let ctx_err = test_proxy_context(Arc::clone(&m_err));
    assert_eq!(
        send_forwarded(
            &ctx_err,
            port,
            "inst-err",
            "/v1/chat/completions?mode=err500",
            "/v1/chat/completions"
        )
        .await,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    assert_eq!(
        send_forwarded(
            &ctx_err,
            port,
            "inst-err",
            "/v1/chat/completions?mode=err400",
            "/v1/chat/completions"
        )
        .await,
        StatusCode::BAD_REQUEST
    );
    let p_err = m_err.prepare_sync_buckets(now_epoch_ms()).await;
    assert_eq!(p_err.buckets.len(), 1);
    assert_eq!(p_err.buckets[0].busy_ms, 0);
    assert_eq!(p_err.buckets[0].routes[0].ttfb_hist.iter().sum::<u64>(), 0);
    assert_eq!(p_err.buckets[0].routes[0].r4xx, 1);
    assert_eq!(p_err.buckets[0].routes[0].r5xx, 1);
    assert_eq!(
        p_err.buckets[0].routes[0].duration_hist.iter().sum::<u64>(),
        2
    );

    // 4. Non-generation route (/v1/embeddings) must NOT populate ttfb_hist or busy_ms.
    let m_embed = MetricsStore::new();
    let ctx_embed = test_proxy_context(Arc::clone(&m_embed));
    assert_eq!(
        send_forwarded(
            &ctx_embed,
            port,
            "inst-embed",
            "/v1/embeddings",
            "/v1/embeddings"
        )
        .await,
        StatusCode::OK
    );
    let p_embed = m_embed.prepare_sync_buckets(now_epoch_ms()).await;
    assert_eq!(p_embed.buckets.len(), 1);
    assert_eq!(p_embed.buckets[0].busy_ms, 0);
    assert_eq!(
        p_embed.buckets[0].routes[0].ttfb_hist.iter().sum::<u64>(),
        0
    );
    assert_eq!(p_embed.buckets[0].routes[0].r2xx, 1);

    server.abort();
}

#[tokio::test]
async fn metrics_skip_preamble() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req_head = String::from_utf8_lossy(&buf[..n]);
                let first_line = req_head.lines().next().unwrap_or("");
                let headers = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
                let _ = stream.write_all(headers.as_bytes()).await;
                let _ = stream.flush().await;

                if first_line.contains("/v1/chat/completions") {
                    // Tessera emits an empty role chunk immediately before prefill completes.
                    let role = "data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"\"},\"finish_reason\":null}]}\n\n";
                    let _ = stream
                        .write_all(format!("{:x}\r\n{}\r\n", role.len(), role).as_bytes())
                        .await;
                    let _ = stream.flush().await;
                    tokio::time::sleep(Duration::from_millis(160)).await;
                    let tok = "data: {\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"hi\"},\"finish_reason\":null}]}\n\n";
                    let _ = stream
                        .write_all(format!("{:x}\r\n{}\r\n", tok.len(), tok).as_bytes())
                        .await;
                    let _ = stream.flush().await;
                    tokio::time::sleep(Duration::from_millis(70)).await;
                    let done = "data: [DONE]\n\n";
                    let _ = stream
                        .write_all(format!("{:x}\r\n{}\r\n0\r\n\r\n", done.len(), done).as_bytes())
                        .await;
                } else if first_line.contains("/v1/messages") {
                    // Tessera emits message_start immediately before prefill completes.
                    let start = "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\"}}\n\n";
                    let _ = stream
                        .write_all(format!("{:x}\r\n{}\r\n", start.len(), start).as_bytes())
                        .await;
                    let _ = stream.flush().await;
                    tokio::time::sleep(Duration::from_millis(160)).await;
                    let delta = "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n";
                    let _ = stream
                        .write_all(format!("{:x}\r\n{}\r\n", delta.len(), delta).as_bytes())
                        .await;
                    let _ = stream.flush().await;
                    tokio::time::sleep(Duration::from_millis(70)).await;
                    let stop = "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n";
                    let _ = stream
                        .write_all(format!("{:x}\r\n{}\r\n0\r\n\r\n", stop.len(), stop).as_bytes())
                        .await;
                }
                let _ = stream.shutdown().await;
            });
        }
    });

    for (inst, path) in [
        ("inst-chat-prefill", "/v1/chat/completions"),
        ("inst-msg-prefill", "/v1/messages"),
    ] {
        let m = MetricsStore::new();
        let ctx = test_proxy_context(Arc::clone(&m));
        assert_eq!(
            send_forwarded(&ctx, port, inst, path, path).await,
            StatusCode::OK
        );
        let p = m.prepare_sync_buckets(now_epoch_ms()).await;
        let busy = p.buckets[0].busy_ms;
        assert!(
            (40..150).contains(&busy),
            "{path}: busy_ms must exclude 160ms prefill after empty header frame, got {busy}ms"
        );
        // TTFT ~160ms must NOT land in <=100ms bins (0..3).
        assert_eq!(
            p.buckets[0].routes[0].ttfb_hist[..3].iter().sum::<u64>(),
            0,
            "{path}: ttfb_hist must measure first token (~160ms), not header frame (~1ms)"
        );
        assert_eq!(p.buckets[0].routes[0].ttfb_hist.iter().sum::<u64>(), 1);
    }

    server.abort();
}
