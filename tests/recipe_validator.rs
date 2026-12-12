//! Regression vectors for `kindling::recipe::validate_recipe`, plus an opt-in corpus check.
//!
//! Corpus: `RECIPES_DIR=<recipes checkout> cargo test --test recipe_validator -- --ignored`.

use kindling::proto::InstanceKnobs;
use kindling::recipe::{parse_knobs, validate_knobs, validate_profile_choice, validate_recipe};
use std::path::{Path, PathBuf};

const BASE: &str = r#"name = "t"

[weights]
hf = "kindlingai/test@0123456789abcdef0123456789abcdef01234567"
"#;

fn check(extra: &str) -> Result<(), String> {
    validate_recipe(&format!("{BASE}\n{extra}"))
        .map(|_| ())
        .map_err(|e| e.message)
}

#[test]
fn accepts_serve_fields_and_draft_tables() {
    let ok = [
        "[serve]\nattic = true\nreads = \"direct\"\nread_threads = 2\n",
        "[serve]\nkv_store = \"ram:,size=64G,keep=all\"\n",
        "[serve]\nkv_store = \"cache:spare,kind=spare_ram,floor=2G; ram:,size=8G,cache=spare\"\n",
        "[draft.lower]\ndtype = []\n[draft.lower.pins]\nkept = \"bf16\"\n",
        "[draft.lower]\nshape = [[\"delta:threads\", 256]]\n",
        "[profile.alt.draft.lower]\nshape = [[\"delta:threads\", 128]]\n[profile.alt.serve]\nattic = true\n",
        "[profile.alt]\nunset = [\"attic\", \"read-threads\"]\n",
        "[config.\"draft/config.json\".target_vocab]\nfile = \"dense/exlr8-vocab.safetensors\"\n",
        "[profile.alt.config.\"draft/config.json\"]\nfile = \"dense/a.b-c/d.safetensors\"\n",
    ];
    for toml in ok {
        assert_eq!(check(toml), Ok(()), "{toml}");
    }
}

#[test]
fn rejects_unsafe_serve_values() {
    let bad = [
        "[serve]\nattic = \"yes\"\n",
        "[serve]\nreads = \"sync\"\n",
        "[serve]\nread_threads = 0\n",
        "[serve]\nread_threads = \"2\"\n",
        "[serve]\nkv_store = \"ssd:/tmp/kv,size=1G\"\n",
        "[serve]\nkv_store = \"@/etc/passwd\"\n",
        "[serve]\nkv_store = \"remote:host:9000,size=1G\"\n",
        "[serve]\nkv_store = \"ram:,size=1G;ssd:kv,size=1G\"\n",
        "[serve]\nkv_store = \"ram:,size=1G,persist=on\"\n",
        "[serve]\nkv_store = \"ram:,size=1G,group=pool\"\n",
        "[serve]\nkv_store = \"ram:\"\n",
        "[serve]\nkv_store = \"ram:,size=0G\"\n",
        "[serve]\nkv_store = \"\"\n",
        "[serve]\nmanifest = \"dense/x\"\n",
    ];
    for toml in bad {
        assert!(check(toml).is_err(), "accepted {toml}");
    }
}

#[test]
fn rejects_unsafe_config_paths() {
    let value = |v: &str| format!("[config.\"draft/config.json\"]\nfile = \"{v}\"\n");
    for v in [
        "../x",
        "a/../x",
        "/etc/passwd",
        "a//b",
        "a/",
        "a/./b",
        ".hidden/x",
        "a/.hidden",
        "~/x",
        "a/~x",
        "a\\\\b",
        "C:/x",
        "file://host/x",
    ] {
        assert!(check(&value(v)).is_err(), "accepted config value {v}");
    }
    // Paths stay out of every other table.
    for toml in [
        "[lower]\nfavor = \"a/b\"\n",
        "[draft.lower]\nfavor = \"a/b\"\n",
        "[profile.alt.lower]\nfavor = \"a/b\"\n",
        "[weights.extra]\ndraft = \"a/b\"\n",
    ] {
        assert!(check(toml).is_err(), "accepted {toml}");
    }
}

#[test]
fn rejects_unsafe_draft_tables() {
    for toml in [
        "[draft]\nmodule = \"x\"\n",
        "[draft]\nlower = 1\n",
        "[draft.lower]\nshape = [[\"spec:draft_temp_cap\", 400]]\n",
        "[profile.alt.draft]\nscript = \"x\"\n",
        "[profile.alt.draft.lower]\nshape = [[\"spec:draft_temp_cap\", 400]]\n",
    ] {
        assert!(check(toml).is_err(), "accepted {toml}");
    }
    // A top-level key must come before the first table.
    assert!(
        validate_recipe(&format!("draft = 1\n{BASE}")).is_err(),
        "accepted non-table draft"
    );
}

fn collect(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            if path.file_name().is_some_and(|n| n != ".git") {
                collect(&path, out);
            }
        } else if path.file_name().is_some_and(|n| n == "recipe.toml") {
            out.push(path);
        }
    }
}

#[test]
fn profile_choice_must_name_a_defined_profile() {
    let with = validate_recipe(&format!("{BASE}\n[profile.full.serve]\nslots = 2\n")).unwrap();
    assert_eq!(with.profiles, ["full"]);
    assert!(validate_profile_choice(None, &with).is_ok());
    assert!(validate_profile_choice(Some("full"), &with).is_ok());
    let err = validate_profile_choice(Some("small"), &with).unwrap_err();
    assert!(err.message.contains("no profile `small`") && err.message.contains("full"));
    assert!(validate_profile_choice(Some("../x"), &with).is_err());

    let none = validate_recipe(BASE).unwrap();
    let err = validate_profile_choice(Some("full"), &none).unwrap_err();
    assert!(err.message.contains("defines no profiles"));
}

#[test]
fn reasoning_effort_knob_is_parsed_validated_and_overridable() {
    let pairs = [
        "default-reasoning-effort=low".to_string(),
        "slots=2".to_string(),
    ];
    let knobs = parse_knobs(&pairs, InstanceKnobs::default()).unwrap();
    assert_eq!(knobs.default_reasoning_effort.as_deref(), Some("low"));
    assert_eq!(knobs.slots, Some(2));

    // An explicit flag wins over `--knobs`.
    let flags = InstanceKnobs {
        default_reasoning_effort: Some("high".to_string()),
        slots: Some(4),
        ..Default::default()
    };
    let knobs = parse_knobs(&pairs, flags).unwrap();
    assert_eq!(knobs.default_reasoning_effort.as_deref(), Some("high"));
    assert_eq!(knobs.slots, Some(4));

    for bad in ["", "high --x", "-high", "a/b", &"x".repeat(33)] {
        let knobs = InstanceKnobs {
            default_reasoning_effort: Some(bad.to_string()),
            ..Default::default()
        };
        assert!(validate_knobs(&knobs).is_err(), "accepted `{bad}`");
    }
    assert!(
        parse_knobs(
            &["default_reasoning_effort=".to_string()],
            InstanceKnobs::default()
        )
        .is_err()
    );
    assert!(parse_knobs(&["bogus=1".to_string()], InstanceKnobs::default()).is_err());
    assert!(parse_knobs(&["slots=0".to_string()], InstanceKnobs::default()).is_err());
}

#[test]
#[ignore = "set RECIPES_DIR to a kindlingai/recipes checkout"]
fn corpus_validates() {
    let root = std::env::var("RECIPES_DIR").expect("RECIPES_DIR");
    let mut files = Vec::new();
    collect(Path::new(&root), &mut files);
    assert!(!files.is_empty(), "no recipe.toml under {root}");
    let failures: Vec<String> = files
        .iter()
        .filter_map(|p| {
            let text = std::fs::read_to_string(p).unwrap();
            validate_recipe(&text)
                .err()
                .map(|e| format!("{}: {}", p.display(), e.message))
        })
        .collect();
    assert!(
        failures.is_empty(),
        "{}/{} recipes failed:\n{}",
        failures.len(),
        files.len(),
        failures.join("\n")
    );
}
