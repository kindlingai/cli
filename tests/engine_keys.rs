//! New engine recipe keys work. Own binary: replaces surface.
#![cfg(unix)]

use kindling::machine::use_engine;
use kindling::paths::{Paths, set_mode};
use kindling::recipe::validate_recipe;

#[tokio::test]
async fn installed_engine_keys_are_the_allowlist() {
    let recipe = |extra: &str| {
        format!(
            "name = \"t\"\n\n[weights]\nhf = \"kindlingai/test@0123456789abcdef0123456789abcdef01234567\"\n{extra}"
        )
    };
    let new_serve = recipe("\n[serve]\nbrand_new = true\n");
    let new_extra = recipe(
        "\n[weights.extra]\nnovel = \"kindlingai/x@0123456789abcdef0123456789abcdef01234567\"\n",
    );
    let released_only = recipe("\n[serve]\nattic = true\n");
    assert!(validate_recipe(&new_serve).is_err());
    assert!(validate_recipe(&new_extra).is_err());
    assert!(validate_recipe(&released_only).is_ok());

    let root = std::env::temp_dir().join(format!("kindling-engine-keys-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let paths = Paths::resolve(Some(root.clone())).unwrap();
    let bin = root.join("tesserax");
    let write = |json: &str| {
        std::fs::write(&bin, format!("#!/bin/sh\necho '{json}'\n")).unwrap();
        set_mode(&bin, 0o700).unwrap();
    };

    write(
        r#"{"schema":1,"recipe":{"remote_allow":["brand_new"],"remote_checked":[],"remote_extra":["novel"]}}"#,
    );
    use_engine(&bin, &paths).await;
    validate_recipe(&new_serve).unwrap();
    validate_recipe(&new_extra).unwrap();
    // Engine is authoritative: unlisted keys are rejected.
    assert!(validate_recipe(&released_only).is_err());

    // Pre-schema-1 engines have no keys (released file is read).
    write(r#"{"env":[]}"#);
    use_engine(&bin, &paths).await;
    assert!(validate_recipe(&new_serve).is_err());
    validate_recipe(&released_only).unwrap();

    std::fs::remove_dir_all(root).unwrap();
}
