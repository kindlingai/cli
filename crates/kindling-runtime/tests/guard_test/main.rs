#![cfg(unix)]

use kindling_core::proto::{InstanceKnobs, InstanceReason, InstanceState};
use kindling_runtime::guard::GIB;
use kindling_testkit::guard::live::{
    check_live_need, check_unsupported, clustered_live, known_disk, reject_mismatch, unknown_disk,
};
use kindling_testkit::guard::memory::{
    admit_discrete, admit_metal, apply_refusals, capture_budget, check_budget, check_full,
    check_idle, check_logs, cuda_supervisor, initial_supervisor, large_fetch, long_context,
    mac_supervisor, metal_supervisor, small_fetch, wait_eviction, wait_total,
};
use kindling_testkit::guard::{
    MockMemoryReader, admit_pair, apply_live, cgroup_paths, check_budget_log, check_capacity,
    check_compile, check_eviction, check_free_log, check_halted, check_timings, check_warming,
    check_weights, cleanup, crash_once, delete_weights, demo_state, desired_state, disk_defaults,
    expect_failure, fake_tesserax_wrapper, fetch_samples, free_memory, full_disk, gated_refusals,
    headroom_defaults, keep_progress, live_instance, load_warming, low_memory, make_instance,
    metal_reserve, need_wrapper, retry_cached, retry_newer, seed_weights, start_pair,
    start_watchdog, stop_watchdog, test_paths, test_supervisor, trigger_watchdog, valid_repos,
    wait_for_port_file, wait_recovery, watchdog_thresholds,
};
use std::fs;

mod admission_test;
mod live_test;
mod memory_test;
use kindling_core::machine::is_supported_backend;
use kindling_core::paths::write_atomic;
use kindling_testkit::donate::encoding::{
    encoder_crashes, memory_pause, missing_asset, missing_probe, reject_key,
};
use kindling_testkit::donate::loader::{
    attach_loader, check_child_env, check_magnets, check_p2p, disable_loader, reject_listen,
    remove_model, serve_models, start_loader, start_p2p, test_gate,
};
use kindling_testkit::donate::{
    FakeClock, FakeGpuProbe, FakeIdle, FakeSupervisorView, check_encoder, check_gpu,
    check_no_store, check_rest, check_store, check_waiting, disable_donate, duty_manager,
    enable_gate, gate_rest, gate_resume, mock_site, running_loader, spawn_mock_site,
    start_encoding, temp_paths, test_loader,
};
use reqwest::Client;
use std::sync::Arc;
use tokio::sync::watch;

mod donate_test;
mod loader_test;
