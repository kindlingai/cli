//! New engine recipe keys work. Own binary: replaces surface.
#![cfg(unix)]

use kindling_core::{machine::use_engine, paths::Paths, recipe::validate_recipe};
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
