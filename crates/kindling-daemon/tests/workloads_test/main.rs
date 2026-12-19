use kindling_core::metrics::{MetricsStore, bucket_start_for};
use kindling_daemon::link::ActiveLink;
use kindling_testkit::pick_free_port;
use kindling_testkit::workloads::{
    active_snapshot, check_chat, check_diarization, check_embedding, check_hits, check_idle,
    check_image, check_routes, check_speech, check_transcription, concurrent_request, cpu_probe,
    decider, detector, file_first, json_detection, live_request, make_instance, missing_detector,
    missing_model, model_first, multipart_detection, query_detection, query_model,
    request_decision, sealed_snapshot, serve_models, serve_usage, six_models, start_cpu,
    start_sync, stop_proxy, test_paths, unknown_model, wait_for_running_models, wait_six,
    wait_usage,
};
use reqwest::Client;
use std::fs;
use tokio::sync::watch;

mod routing_test;
mod usage_test;
