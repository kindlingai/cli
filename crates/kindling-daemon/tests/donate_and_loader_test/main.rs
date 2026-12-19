#![cfg(unix)]

use kindling_core::machine::is_supported_backend;
use kindling_core::paths::write_atomic;
use kindling_daemon::proxy::IdleTracker;
use kindling_testkit::donate::encoding::{
    encoder_crashes, memory_pause, missing_asset, missing_probe, reject_key,
};
use kindling_testkit::donate::loader::{
    attach_loader, check_child_env, check_magnets, check_p2p, check_watchdog, disable_loader,
    reject_listen, remove_model, serve_models, start_loader, start_p2p, test_gate,
};
use kindling_testkit::donate::{
    FakeClock, FakeGpuProbe, FakeIdle, FakeSupervisorView, attach_donate, check_encoder, check_gpu,
    check_no_store, check_pause, check_rest, check_store, check_waiting, disable_donate,
    duty_manager, enable_gate, gate_rest, gate_resume, mock_site, running_loader, serve_mini,
    spawn_mock_site, start_encoding, start_proxy, temp_paths, test_loader, wait_encoding,
};
use reqwest::Client;
use std::fs;
use std::sync::Arc;
use tokio::sync::watch;

mod donate_test;
mod loader_test;
