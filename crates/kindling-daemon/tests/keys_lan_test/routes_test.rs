use crate::keys_lan::*;
use http::header::{HeaderMap, HeaderValue};
use kindling_daemon::proxy::authenticate_key;
use kindling_runtime::supervisor::decode_api_keys;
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
    let mut h_xapi = HeaderMap::new();
    h_xapi.insert("x-api-key", HeaderValue::from_str(secret2).unwrap());
    assert_eq!(authenticate_key(&h_xapi, &decoded), Some(k2.id.clone()));
    check_invalid(&decoded);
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
    let sub = kindling_daemon::proxy::daemon_status(&ctx)
        .supervisor
        .subscribe_settings();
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
    with_lan(async |ctx, c, [a, b, blocked], [s, t], k1, k2, inst| {
        check_keyless(c, a).await;
        let pid = check_bearer(c, a, s).await;
        check_xapi(c, a, t).await;
        check_revoked(ctx, c, a, k1, &inst, t).await;
        rebind_loopback(ctx, b, k1, &inst).await;
        check_rebind(c, b, &pid, s).await;
        let _blocker = blocked_rebind(ctx, c, blocked, b, k1, inst).await;
        check_buckets(ctx, k1, k2).await;
    })
    .await;
}
