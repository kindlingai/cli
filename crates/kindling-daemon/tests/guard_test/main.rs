#![cfg(unix)]

use kindling_core::proto::{InstanceKnobs, InstanceReason, InstanceState};
use kindling_daemon::sync::probe_live_device_free;
use kindling_runtime::guard::GIB;
use kindling_testkit::guard::live::{
    check_live_need, check_unsupported, clustered_live, known_disk, reject_mismatch, unknown_disk,
};
use kindling_testkit::guard::memory::{
    admit_discrete, admit_metal, apply_refusals, capture_budget, changing_memory, check_budget,
    check_full, check_idle, check_logs, check_reprobe, cuda_supervisor, initial_supervisor,
    large_fetch, long_context, mac_supervisor, metal_supervisor, small_fetch, wait_eviction,
    wait_total,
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
use std::path::Path;
use std::time::Instant;

mod admission_test;
mod live_test;
mod memory_test;
