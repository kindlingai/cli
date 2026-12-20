#![cfg(unix)]

use crate::standalone::catalog::{
    cache_models, check_doctor, fetch_history, fetch_recipe, list_models, manage_token, pipe_token,
    pull_model, remove_model, seed_history,
};
use crate::standalone::serving::{
    check_discrete_daemon, check_foreground_v2, check_lists, check_lookup, check_spawn,
    check_stored, doctor_class, doctor_tips, replace_kv, restart_offline, run_parity_checks,
    run_refusals, run_variant, serve_refusals, serve_resolved, start_daemon, stop_demo,
    wait_socket,
};
use crate::standalone::{
    ChildGuard, MOCK_INDEX_V2, check_alpha, check_live, check_pinned, check_preflight,
    check_v2_index, daemon_status, daemon_token, linked_serve, live_recipe, profile_verbs,
    profiled_recipe, reject_linked, request_daemon_stop, run_cli, run_once, serve_alpha,
    serve_command, serve_live, serve_profile, show_recipe, size_recipe, standalone_paths,
    start_legacy, start_mock_recipes_http, start_standalone, stop_alpha, stop_daemon,
    stopped_status, stored_profile, v2_repo, wait_alpha, wait_for_log_line,
};
use kindling_commands::control::is_socket_reachable;
use kindling_testkit::{fake_tesserax_bin, pick_free_port, temp_state_dir};
use std::fs;
use std::process::Command;

mod catalog_test;
mod standalone_test;
