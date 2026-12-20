#![cfg(unix)]

use crate::campfire::volunteer::{
    check_completion, check_desired, check_release, check_status, enable_donate,
    exchange_credentials, register_device, run_cycle, serve_campfire, serve_jobs, trigger_owner,
    volunteer_bundles, volunteer_gate,
};
use crate::campfire::{
    MockCampfireState, cached_encoder, check_arch, check_busy, check_claim, check_cuda,
    check_intel, check_markers, check_pod, check_probe, check_result, check_rocm, docker_args,
    gpu_manifest, metal_bundle, offline_probe, recording_encoder, run_bundle, run_claim, temp_dir,
};
use kindling_app::campfire_cli::{collect_donate_status, configure_local_donate_off};
use kindling_app::hw_runner::default_k8s_gpu_resource;
use kindling_local::paths::{InstallMode, Paths};
use std::fs;
use std::sync::{Arc, Mutex};

mod campfire_test;
