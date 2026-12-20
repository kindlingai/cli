use super::*;

#[test]
fn validates_v2_inputs() {
    for bad in [
        "../escape",
        "a/b",
        ".hidden",
        "a..b",
        "",
        "demo.",
        "CON",
        "nul",
        "com1",
        "LPT9.txt",
    ] {
        assert!(!is_safe_id(bad), "{bad}");
    }
    for bad_ref in ["", "../escape", "a/b", "a\\b", ".hidden", "a\0b"] {
        assert!(!is_safe_ref(bad_ref), "{bad_ref}");
    }
    assert!(is_safe_ref("main"));

    let base = kindling_testkit::temp_state_dir("v2-val");
    let hf = "kindlingai/demo@0123456789abcdef0123456789abcdef01234567";
    let model = serde_json::json!({
        "schema": "2.0.0", "kind": "model", "model": {"id": "dual"},
        "base": {"min_tesserax": ">=0.8.5", "weights": {"hf": hf}, "serve": {"task": "generate"}},
        "variants": [
            {"name": "old", "status": "retired", "min_tesserax": ">=0.8.4"},
            {"name": "fast", "min_tesserax": ">=0.8.6"},
            {"name": "new", "min_tesserax": ">=0.9.0"}
        ]
    });
    assert!(check_v2_version("dual", &model, "0.8.6", None).is_ok());
    assert!(check_v2_version("dual", &model, "0.8.6", Some("new")).is_err());
    assert!(check_v2_version("dual", &model, "0.8.5", None).is_err());

    let v2 = base.join("v2");
    fs::create_dir_all(&v2).unwrap();
    fs::write(v2.join("model.json"), model.to_string()).unwrap();
    assert!(is_v2_target(v2.to_str().unwrap()));
    assert!(check_recipe_path(&v2).is_ok());

    let bad_scoped = serde_json::json!({
        "schema": "2.0.0", "kind": "overlays",
        "overlays": {"cuda": {"scoped": [{"serve": {"evil_key": true}}]}}
    });
    fs::write(v2.join("overlays.json"), bad_scoped.to_string()).unwrap();
    assert!(check_recipe_path(&v2).is_err());
    let bad_unscoped = serde_json::json!({
        "schema": "2.0.0", "kind": "overlays",
        "overlays": {"cuda": {"weights": {"path": "/etc/passwd"}}}
    });
    fs::write(v2.join("overlays.json"), bad_unscoped.to_string()).unwrap();
    assert!(check_recipe_path(&v2).is_err());
    fs::remove_file(v2.join("overlays.json")).unwrap();

    let bad_comp = serde_json::json!({
        "schema": "2.0.0", "kind": "model", "model": {"id": "dual"},
        "base": {"weights": {"hf": hf}},
        "variants": [{"name": "v1"}],
        "components": [{"name": "vision", "ladder": [{"config": {"../escape": {}}}]}]
    });
    fs::write(v2.join("model.json"), bad_comp.to_string()).unwrap();
    assert!(check_recipe_path(&v2).is_err());
    let _ = fs::remove_dir_all(&base);
}
