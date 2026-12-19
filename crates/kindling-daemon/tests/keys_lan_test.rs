use http::header::{HeaderMap, HeaderValue};
use kindling_daemon::proxy::authenticate_key;
use kindling_runtime::supervisor::decode_api_keys;
use kindling_testkit::keys_lan::{
    accept_headers, allow_loopback, blocked_rebind, check_bearer, check_binds, check_buckets,
    check_invalid, check_keyless, check_peers, check_rebind, check_revoked, check_xapi,
    configure_proxy, decode_entries, make_key, make_test_ctx, mixed_bearer, public_health,
    rebind_loopback, reject_invalid, revoke_key, sample_instance, start_lan, status_peers,
    wait_proxy,
};
use kindling_testkit::{fake_tesserax_bin, pick_free_port};
use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;

#[test]
fn keys_authenticate() {
    check_binds();
    let secret1 = "kd_test_secret_alpha_0000000000000001";
    let secret2 = "kd_test_secret_beta_0000000000000002";
    let k1 = make_key(secret1);
    let k2 = make_key(secret2);
    let decoded = decode_entries(&k1, &k2);

    mixed_bearer(secret1, &k1, &decoded);

    // x-api-key fallback.
    let mut h_xapi = HeaderMap::new();
    h_xapi.insert("x-api-key", HeaderValue::from_str(secret2).unwrap());
    assert_eq!(authenticate_key(&h_xapi, &decoded), Some(k2.id.clone()));
    check_invalid(&decoded);

    // Revoked key removed from list.
    let decoded_after_revoke = decode_api_keys(&[k1]);
    assert_eq!(authenticate_key(&h_xapi, &decoded_after_revoke), None);
}

#[tokio::test]
async fn status_loopback_only() {
    let (state_dir, ctx) = make_test_ctx("status-peer", PathBuf::from("/nonexistent/tesserax"));
    let (loopback_v4, loopback_v6, lan_v4, lan_v6) = status_peers();
    for bind in ["127.0.0.1", "0.0.0.0"] {
        configure_proxy(&ctx, bind, 8080, vec![], vec![]).await;
        check_peers(&ctx, bind, loopback_v4, loopback_v6, lan_v4, lan_v6).await;
    }
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn lan_enforces_keys() {
    let (state_dir, ctx) = make_test_ctx("lan-auth", PathBuf::from("/nonexistent/tesserax"));
    let lan_peer = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 25)), 50000);
    let secret = "kd_lan_valid_secret_0000000000000001";
    let key_entry = make_key(secret);
    configure_proxy(&ctx, "0.0.0.0", 8080, vec![key_entry], vec![]).await;

    // Ensure subscribe_settings() sees settings applied before any receiver existed.
    let sub = ctx.status.as_ref().unwrap().supervisor.subscribe_settings();
    assert_eq!(sub.borrow().bind, "0.0.0.0");
    assert_eq!(sub.borrow().port, 8080);
    public_health(&ctx, lan_peer).await;
    reject_invalid(&ctx, lan_peer).await;
    accept_headers(&ctx, lan_peer, secret).await;
    revoke_key(&ctx, lan_peer, secret).await;
    allow_loopback(&ctx).await;
    let _ = fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn lan_rebind_attribution() {
    let tesserax = fake_tesserax_bin();
    let (state_dir, ctx) = make_test_ctx("live-rebind", tesserax);
    let port1 = pick_free_port();
    let port2 = pick_free_port();
    let port_blocked = pick_free_port();
    let secret1 = "kd_live_secret_one_0000000000000001";
    let secret2 = "kd_live_secret_two_0000000000000002";
    let k1 = make_key(secret1);
    let k2 = make_key(secret2);
    let inst = sample_instance("aaaa77770001", "rebind-model");

    let (shutdown_tx, proxy_task, client) = start_lan(&ctx, port1, &k1, &k2, &inst).await;
    wait_proxy(&ctx, &client, port1, secret1).await;
    check_keyless(&client, port1).await;
    let pid_before = check_bearer(&client, port1, secret1).await;
    check_xapi(&client, port1, secret2).await;
    check_revoked(&ctx, &client, port1, &k1, &inst, secret2).await;
    rebind_loopback(&ctx, port2, &k1, &inst).await;
    check_rebind(&client, port2, &pid_before, secret1).await;
    let _blocker = blocked_rebind(&ctx, &client, port_blocked, port2, &k1, inst).await;
    check_buckets(&ctx, &k1, &k2).await;
    let _ = shutdown_tx.send(true);
    let _ = proxy_task.await;
    ctx.status.as_ref().unwrap().supervisor.stop_all().await;
    let _ = fs::remove_dir_all(&state_dir);
}
