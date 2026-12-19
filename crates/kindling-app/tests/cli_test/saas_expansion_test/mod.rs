use kindling_core::metrics::MetricsStore;
use kindling_core::paths::{InstallMode, Paths};
use kindling_core::proto::{ApiKeyEntry, DesiredState, InstanceReason, InstanceState};
use kindling_daemon::proxy::{portal_origin, run_proxy};
use kindling_testkit::cluster::control::{
    check_disconnect, check_poke, delay_size, serve_control, serve_heartbeat, wait_applied,
};
use kindling_testkit::cluster::routing::{
    check_attribution, check_foreign, check_forwarded, check_models, check_no_cors,
    check_preflight, check_private, check_unauthorized, reject_bearer, reject_routes, remove_local,
    set_playground, set_routes, stream_remote, wait_models,
};
use kindling_testkit::cluster::{
    check_cluster_keys, check_disabled, check_inventory, check_networks, check_usage,
    control_paths, echo_realtime, kill_follower, launch_ranks, make_instance, make_test_ctx,
    missed_launch, pick_cluster_ports, rank_instances, rank_paths, rank_portal, reject_peer,
    reject_websockets, serve_ranks, set_realtime, sha256_hex, start_remote, start_sync, supervisor,
    wait_armed, wait_launch, wait_relaunch,
};
use kindling_testkit::{fake_tesserax_bin, pick_free_port, temp_state_dir};
use reqwest::Client;
use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, mpsc, watch};

mod cluster_test;
mod routing_test;
