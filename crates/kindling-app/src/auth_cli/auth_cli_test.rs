use super::*;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::sync::atomic::{AtomicUsize, Ordering};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

fn temp_file(label: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "kindling-auth-cli-test-{label}-{}-{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir.join("credentials.json")
}

#[test]
fn credentials_roundtrip_0600() {
    let path = temp_file("creds");
    assert!(load_credentials_from(&path).unwrap().is_none());

    let creds = CliCredentials {
        token: "kdu_test_secret_token".to_string(),
        email: Some("dev@example.com".to_string()),
        name: Some("Dev User".to_string()),
        portal_url: "https://app.kindlingai.dev".to_string(),
        campfire_key: Some("eq_test_key".to_string()),
        campfire_handle: Some("devhandle".to_string()),
    };
    save_credentials_to(&path, &creds).unwrap();

    #[cfg(unix)]
    {
        let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "credentials.json must be mode 0600");
    }

    let loaded = load_credentials_from(&path).unwrap().unwrap();
    assert_eq!(loaded, creds);

    assert!(delete_credentials_at(&path).unwrap());
    assert!(!delete_credentials_at(&path).unwrap());
    assert!(load_credentials_from(&path).unwrap().is_none());

    let _ = fs::remove_dir_all(path.parent().unwrap());
}

#[test]
fn pkce_matches_rfc7636() {
    // RFC 7636 Appendix B test vector.
    let verifier = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
    let expected = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM";
    assert_eq!(pkce_s256_challenge(verifier), expected);

    let (v, c) = generate_pkce_pair();
    assert!(v.len() >= 43);
    assert_eq!(pkce_s256_challenge(&v), c);
}

#[test]
fn matches_catalog_names() {
    let catalog = json!({
        "models": [
            {
                "id": "qwen3-8b",
                "title": "Qwen3 8B",
                "recommended_variant_id": "qwen3-8b-rtx5090-exlr8",
                "variants": [
                    {
                        "id": "qwen3-8b-rtx5090-base",
                        "default_model_name": "qwen3-8b-base",
                        "fits": true
                    },
                    {
                        "id": "qwen3-8b-rtx5090-exlr8",
                        "default_model_name": "qwen3-8b",
                        "fits": true
                    }
                ]
            }
        ],
        "items": [
            {
                "id": "standalone-custom-1",
                "model_id": "custom-model",
                "title": "Custom Model",
                "default_model_name": "my-custom",
                "fits": true
            }
        ]
    });

    assert_eq!(
        response_catalog_id(&catalog, "qwen3-8b-rtx5090-base").unwrap(),
        "qwen3-8b-rtx5090-base"
    );
    assert_eq!(
        response_catalog_id(&catalog, "qwen3-8b").unwrap(),
        "qwen3-8b-rtx5090-exlr8"
    );
    assert_eq!(response_model_id(&catalog, "qwen3-8b").unwrap(), "qwen3-8b");
    assert_eq!(
        response_model_id(&catalog, "qwen3-8b-rtx5090-base").unwrap(),
        "qwen3-8b"
    );
    assert_eq!(
        response_catalog_id(&catalog, "my-custom").unwrap(),
        "standalone-custom-1"
    );
    assert!(response_catalog_id(&catalog, "does-not-exist").is_err());
    assert!(response_model_id(&catalog, "does-not-exist").is_err());
}

#[tokio::test]
async fn portal_v2_payload() {
    let (url, seen, server) = kindling_testkit::portal::mock_v2_portal().await;
    let client = build_cli_http_client(&url, Duration::from_secs(5)).unwrap();
    let knobs = InstanceKnobs {
        slots: Some(2),
        ..Default::default()
    };
    let v2_args = (None, Some("bit300"));
    portal_serve_instance(&client, &url, "tok", "m1", "qwen3-8b", v2_args, &knobs)
        .await
        .unwrap();
    let v1_args = (Some("fast"), None);
    portal_serve_instance(&client, &url, "tok", "m1", "qwen3-8b", v1_args, &knobs)
        .await
        .unwrap();

    let posts = seen.lock().unwrap().clone();
    assert_eq!(posts.len(), 2);
    assert_eq!(
        posts[0]["v2"],
        json!({"model_id": "qwen3-8b", "variant": "bit300"})
    );
    assert!(posts[0].get("catalog_id").is_none() && posts[0].get("variant").is_none());
    assert_eq!(posts[0]["knobs"]["slots"], json!(2));
    assert_eq!(posts[1]["catalog_id"], json!("qwen3-8b-rtx5090-exlr8"));
    assert_eq!(posts[1]["profile"], json!("fast"));
    assert!(posts[1].get("v2").is_none());
    server.abort();
}
