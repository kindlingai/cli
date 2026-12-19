use kindling_daemon::link::ActiveLink;
use kindling_testkit::workloads::*;

#[tokio::test]
async fn six_routes_recorded() {
    with_models(Scenario::Six, async |client, base, _, metrics| {
        check_chat(client, base).await;
        check_embedding(client, base).await;
        check_transcription(client, base).await;
        check_diarization(client, base).await;
        check_image(client, base).await;
        check_speech(client, base).await;
        check_routes(metrics).await;
    })
    .await;
}

#[tokio::test]
async fn multipart_model_routing() {
    with_models(Scenario::Asr, async |client, url, _, _| {
        file_first(client, url).await;
        model_first(client, url).await;
        query_model(client, url).await;
        unknown_model(client, url).await;
        missing_model(client, url).await;
    })
    .await;
}

#[tokio::test]
async fn detect_routing() {
    with_models(Scenario::Detect, async |client, url, _, metrics| {
        multipart_detection(client, url).await;
        json_detection(client, url).await;
        query_detection(client, url).await;
        missing_detector(client, url).await;
        check_hits(metrics, "/v1/detect", 4).await;
    })
    .await;
}

#[tokio::test]
async fn decide_routing_systemone() {
    with_models(Scenario::Decide, async |_, _, proxy_port, metrics| {
        let val = request_decision(proxy_port).await;
        assert_eq!(val["model"], "clef-2");
        assert_eq!(val["answers"]["urgent"]["noul"], 0.91);
        check_hits(metrics, "/v1/systemone", 1).await;
    })
    .await;
}

#[tokio::test]
async fn usage_before_rollover() {
    with_usage(ActiveLink::default(), async |port, syncs| {
        live_request(port).await;
        wait_usage(syncs).await;
        check_idle(syncs).await;
    })
    .await;
}

#[cfg(unix)]
use kindling_testkit::donate::{check_pause, loader::check_watchdog, with_encoder};

#[cfg(unix)]
#[tokio::test]
async fn proxy_stops_encoder() {
    with_encoder(async |client, port, donate, paths, rx, sup| {
        check_pause(client, port, donate, paths).await;
        donate.step(rx).await;
        assert!(donate.is_encoder_running().await);
        check_watchdog(sup, port, donate).await;
    })
    .await;
}
