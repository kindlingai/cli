use kindling_core::machine::{gb_to_bytes, parse_machine_json};
use kindling_core::metrics::{MAX_UNSENT_BUCKETS_PER_INSTANCE, MetricsStore};
use kindling_testkit::portal::{
    FakePortal, check_card, check_cpu, check_endpoints, check_metrics, check_privacy,
    check_serve_types, check_sse, check_terminated, discover_machine, empty_models, fill_buckets,
    invalid_vectors, launch_daemon, legacy_host, linked_state, offline_request, profile_repos,
    reject_profiles, route_models, route_multipart, route_query, sample_instance, send_canary,
    start_daemon, start_linked, valid_vectors, wait_for_models, wait_readiness, wait_revocation,
};
use std::fs;
use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

mod integration_test;
