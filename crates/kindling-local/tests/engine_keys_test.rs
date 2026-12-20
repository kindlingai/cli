//! New engine recipe keys work. Own binary: replaces surface.
#![cfg(unix)]

use kindling_core::recipe::validate_recipe;
use kindling_local::{machine::use_engine, paths::Paths};
use kindling_testkit::validation::*;

#[tokio::test]
async fn engine_keys_allowlisted() {
    let new_serve = format!("{BASE}\n[serve]\nbrand_new = true\n");
    let new_extra = format!(
        "{BASE}\n[weights.extra]\nnovel = \"kindlingai/x@0123456789abcdef0123456789abcdef01234567\"\n",
    );
    let released_only = format!("{BASE}\n[serve]\nattic = true\n");

    assert!(validate_recipe(&new_serve).is_err());
    assert!(validate_recipe(&new_extra).is_err());
    assert!(validate_recipe(&released_only).is_ok());
    let root = kindling_testkit::temp_state_dir("engine-keys");
    let paths = Paths::resolve(Some(root.clone())).unwrap();
    let bin = root.join("tesserax");
    engine_keys(&bin, RECIPE_KEYS);
    use_engine(&bin, &paths).await;
    validate_recipe(&new_serve).unwrap();
    validate_recipe(&new_extra).unwrap();
    // Engine is authoritative: unlisted keys are rejected.
    assert!(validate_recipe(&released_only).is_err());

    // Pre-schema-1 engines have no keys (released file is read).
    engine_keys(&bin, r#"{"env":[]}"#);
    use_engine(&bin, &paths).await;
    assert!(validate_recipe(&new_serve).is_err());
    validate_recipe(&released_only).unwrap();

    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn probe_needs_advertisement() {
    let root = kindling_testkit::temp_state_dir("loader-probe");
    let bin = root.join("tesserax");
    let current = root.join("current");
    std::os::unix::fs::symlink(&bin, &current).unwrap();
    for &(json, status, supported) in [
        (r#"{"env":["MODEL_LOADER_LOCAL_TOKEN"]}"#, 0, false),
        (r#"{"env":["MODEL_LOADER_LOCAL_OWNER"]}"#, 1, false),
        (
            r#"{"env":["MODEL_LOADER_LOCAL_TOKEN","MODEL_LOADER_LOCAL_OWNER"]}"#,
            0,
            true,
        ),
    ]
    .iter()
    {
        kindling_testkit::host::write_engine(&bin, &format!("echo '{json}'\nexit {status}"));
        let resolved = kindling_local::machine::require_loader_owner(&current, &root).await;
        assert_eq!(resolved.is_ok(), supported);
        if supported {
            assert_eq!(resolved.unwrap(), bin.canonicalize().unwrap());
        }
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn routes_from_cli() {
    use kindling_core::surface::{EngineSurface, WorkloadRoutes};

    let root = kindling_testkit::temp_state_dir("cli-json-routes");
    let paths = Paths::resolve(Some(root.clone())).unwrap();
    let bin = root.join("tesserax");
    kindling_testkit::host::write_engine(&bin, kindling_testkit::host::ROUTES);
    use_engine(&bin, &paths).await;
    let routes = &EngineSurface::current().routes;
    assert_eq!(
        routes.matches("/v1/brand-new"),
        Some(("novel", "/v1/brand-new"))
    );
    assert_eq!(routes.matches("/v1/chat/completions"), None);

    for body in [r#"echo '{"env":[]}'"#, "exit 1"] {
        kindling_testkit::host::write_engine(&bin, body);
        use_engine(&bin, &paths).await;
        assert_eq!(
            &EngineSurface::current().routes,
            WorkloadRoutes::without_engine(),
            "{body}"
        );
    }
    std::fs::remove_dir_all(root).unwrap();
}
