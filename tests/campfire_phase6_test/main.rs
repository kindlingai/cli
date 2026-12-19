#![cfg(unix)]

use kindling::campfire_cli::{collect_donate_status, configure_local_donate_off};
use kindling::hw_runner::default_k8s_gpu_resource;
use kindling::paths::{InstallMode, Paths};
use kindling_testkit::campfire::volunteer::{
    check_completion, check_desired, check_release, check_status, enable_donate,
    exchange_credentials, register_device, run_cycle, serve_campfire, serve_jobs, trigger_owner,
    volunteer_bundles, volunteer_gate,
};
use kindling_testkit::campfire::{
    MockCampfireState, cached_encoder, check_arch, check_busy, check_claim, check_cooldown,
    check_cuda, check_hours, check_intel, check_markers, check_pod, check_preemption, check_probe,
    check_result, check_rocm, check_triggers, docker_args, gpu_manifest, http_gate, metal_bundle,
    offline_probe, pause_gate, recording_encoder, run_bundle, run_claim, temp_dir,
};
use std::fs;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

mod campfire_test;
