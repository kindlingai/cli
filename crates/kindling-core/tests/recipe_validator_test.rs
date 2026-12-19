//! `validate_recipe` vectors. `RECIPES_DIR=<dir> cargo test --test recipe_validator_test -- --ignored`

use kindling_core::proto::InstanceKnobs;
use kindling_core::recipe::{
    parse_knobs, validate_knobs, validate_profile_choice, validate_recipe,
};
use kindling_testkit_core::validation::*;
use std::path::Path;

fn accepts(cases: &[impl AsRef<str>]) {
    for toml in cases {
        let toml = toml.as_ref();
        assert_eq!(check(toml), Ok(()), "{toml}");
    }
}

fn rejects(cases: &[impl AsRef<str>]) {
    for toml in cases {
        let toml = toml.as_ref();
        assert!(check(toml).is_err(), "accepted {toml}");
    }
}

#[test]
fn accepts_draft_tables() {
    accepts(VALID_DRAFTS);
}

#[test]
fn rejects_unsafe_serve_values() {
    rejects(UNSAFE_SERVE);
}

#[test]
fn rejects_unsafe_config_paths() {
    let value = |v: &str| format!("[config.\"draft/config.json\"]\nfile = \"{v}\"\n");
    for &v in UNSAFE_PATHS {
        assert!(check(&value(v)).is_err(), "accepted config value {v}");
    }
    // Paths stay out of every other table.
    rejects(UNSAFE_CONFIGS);
}

#[test]
fn validates_weights_file() {
    for &toml in VALID_WEIGHTS {
        let validated = validate_recipe(toml).unwrap_or_else(|e| panic!("rejected {toml}: {e}"));
        assert_eq!(validated.repos, vec!["Ultralytics/YOLO26"]);
    }

    for &bad_file in UNSAFE_FILES {
        let toml = weights_file(&format!("\"{bad_file}\""));
        assert!(validate_recipe(&toml).is_err(), "accepted {bad_file}");
    }
    assert!(validate_recipe(&weights_file("42")).is_err());
}

#[test]
fn validates_serve_classes() {
    accepts(VALID_CLASSES);
    rejects(INVALID_CLASSES);
}

#[test]
fn rejects_unsafe_draft_tables() {
    rejects(UNSAFE_DRAFTS);
    // A top-level key must come before the first table.
    assert!(
        validate_recipe(&format!("draft = 1\n{BASE}")).is_err(),
        "accepted non-table draft"
    );
}

#[test]
fn accepts_live_recipes() {
    accepts(&valid_live());
}

#[test]
fn rejects_unsafe_live() {
    rejects(&invalid_live());
}

#[test]
fn live_per_profile() {
    let with_default = validate_recipe(&talk_profile(true, false)).unwrap();
    assert_eq!(with_default.live_for(None), Ok(true));
    assert_eq!(with_default.live_for(Some("chat")), Ok(false));
    assert_eq!(with_default.live_for(Some("talk")), Ok(true));

    let mixed = validate_recipe(&talk_profile(false, false)).unwrap();
    assert!(mixed.live_for(None).is_err());
    assert_eq!(mixed.live_for(Some("talk")), Ok(true));

    let filtered = validate_recipe(&talk_profile(true, true)).unwrap();
    assert!(filtered.live_for(None).is_err(), "filter can select chat");
    let plain = validate_recipe(&format!("{BASE}\n[serve]\ntask = \"generate\"\n")).unwrap();
    assert_eq!(plain.live_for(None), Ok(false));
    let only = validate_recipe(&live_recipe()).unwrap();
    assert_eq!(only.live_for(None), Ok(true));
}

#[test]
fn workload_ties_live() {
    let live = validate_recipe(&live_recipe()).unwrap();
    assert_eq!(live.check_workload("live", None, false), Ok(true));
    assert!(live.check_workload("llm", None, false).is_err());
    assert!(live.check_workload("live", None, true).is_err());
    let plain = validate_recipe(BASE).unwrap();
    assert_eq!(plain.check_workload("llm", None, true), Ok(false));
    assert!(plain.check_workload("live", None, false).is_err());
}

#[test]
fn speech_pins_once() {
    let v = validate_recipe(&speech_recipe()).unwrap();
    let repos = [
        "kindlingai/asr",
        "kindlingai/test",
        "kindlingai/tts",
        "kindlingai/vad",
    ];
    assert_eq!(v.repos, repos);
    // The overridden ASR pin stays listed for either profile.
    assert_eq!(v.pinned_repos.len(), 5);
    let revs = |repo: &str| v.pinned_repos.iter().filter(|(r, _)| r == repo).count();
    assert_eq!((revs("kindlingai/asr"), revs("kindlingai/tts")), (2, 1));
}

#[test]
fn choice_must_exist() {
    let with = validate_recipe(&format!("{BASE}\n[profile.full.serve]\nslots = 2\n")).unwrap();
    assert_eq!(with.profiles, ["full"]);
    assert!(validate_profile_choice(None, &with).is_ok());
    assert!(validate_profile_choice(Some("full"), &with).is_ok());
    let err = validate_profile_choice(Some("small"), &with).unwrap_err();
    assert!(err.message.contains("no profile `small`") && err.message.contains("full"));
    assert!(validate_profile_choice(Some("../x"), &with).is_err());

    let none = validate_recipe(BASE).unwrap();
    let err = validate_profile_choice(Some("full"), &none).unwrap_err();
    assert!(err.message.contains("has no profiles"));
}

#[test]
fn filters_are_typed() {
    let profile = |filter: &str| format!("[profile.alt]\nfilter = {filter}\n");
    for &ok in VALID_FILTERS {
        assert_eq!(check(&profile(ok)), Ok(()), "{ok}");
    }
    for &bad in INVALID_FILTERS {
        assert!(check(&profile(bad)).is_err(), "accepted {bad}");
    }
    assert!(check("[profile.alt]\nfilter = \"cuda\"\n").is_err());
}

#[test]
fn rejects_ambiguous_filters() {
    let two = |a: &str, b: &str| format!("[profile.a]\nfilter = {a}\n[profile.b]\nfilter = {b}\n");
    // Tessera refuses to choose between these on matching hosts.
    for &(a, b) in AMBIGUOUS_FILTERS {
        let err = check(&two(a, b)).unwrap_err();
        assert!(err.contains("equal specificity"), "{a} vs {b}: {err}");
    }
    // Disjoint, or ranked apart, so selection is deterministic.
    for &(a, b) in DISTINCT_FILTERS {
        assert_eq!(check(&two(a, b)), Ok(()), "{a} vs {b}");
    }
    // An unfiltered profile is never auto-selected, so it cannot tie.
    assert_eq!(
        check(
            "[profile.a]\nfilter = { min_host_gib = 56 }\n[profile.b]\n[profile.c]\nfilter = {}\n"
        ),
        Ok(())
    );
}

#[test]
fn glob_follows_tessera() {
    use kindling_core::recipe::glob_match;
    for &(pattern, text) in MATCHING_GLOBS {
        assert!(glob_match(pattern, text), "{pattern} should match {text}");
    }
    for &(pattern, text) in UNMATCHED_GLOBS {
        assert!(
            !glob_match(pattern, text),
            "{pattern} must not match {text}"
        );
    }
    assert!(glob_match("", ""));
}

#[test]
fn reasoning_effort_knob() {
    let pairs = ["default-reasoning-effort=low".into(), "slots=2".into()];
    for (flags, value, slots) in [
        (InstanceKnobs::default(), "low", 2),
        (effort("high", Some(4)), "high", 4),
    ] {
        let knobs = parse_knobs(&pairs, flags).unwrap();
        assert_eq!(knobs.default_reasoning_effort.as_deref(), Some(value));
        assert_eq!(knobs.slots, Some(slots));
    }
    for bad in ["", "high --x", "-high", "a/b", &"x".repeat(33)] {
        assert!(
            validate_knobs(&effort(bad, None)).is_err(),
            "accepted `{bad}`"
        );
    }
    for bad in ["default_reasoning_effort=", "bogus=1", "slots=0"] {
        assert!(
            parse_knobs(&[bad.into()], InstanceKnobs::default()).is_err(),
            "{bad}"
        );
    }
}

#[test]
fn validates_kv_fields() {
    accepts(VALID_KV);
    rejects(INVALID_KV);
}

#[test]
fn magnet_revision_fields() {
    let v2 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let v1_hex = "fedcba9876543210fedcba9876543210fedcba98";
    let v1_b32 = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    let rev = "1111111111111111111111111111111111111111";
    let rev_draft = "2222222222222222222222222222222222222222";

    // Dual-source weights (hf + hybrid magnet) and dual-source extra_magnets.
    let parsed_dual = validate_recipe(&dual(rev, rev_draft, v2, v1_hex, v1_b32)).unwrap();
    assert_eq!(parsed_dual.pinned_repos.len(), 2);
    assert_eq!(parsed_dual.pinned_magnets.len(), 2);
    assert!(!parsed_dual.has_p2p_only_weights());
    assert!(parsed_dual.pinned_magnets.iter().any(|m| {
        m.repo.as_deref() == Some("kindlingai/dual") && m.revision == rev && m.magnet.contains(v2)
    }));
    assert!(parsed_dual.pinned_magnets.iter().any(|m| {
        m.repo.as_deref() == Some("kindlingai/draft")
            && m.revision == rev_draft
            && m.magnet.contains(v1_b32)
    }));

    // Peer-to-peer-only weights (magnet + explicit revision) and percent-encoded xt.
    let parsed_p2p = validate_recipe(&p2p_only(v2)).unwrap();
    assert!(parsed_p2p.repos.is_empty());
    assert!(parsed_p2p.pinned_repos.is_empty());
    assert!(parsed_p2p.has_p2p_only_weights());
    assert_eq!(parsed_p2p.pinned_magnets.len(), 1);
    let pin = &parsed_p2p.pinned_magnets[0];
    assert_eq!(pin.repo, None);
    assert_eq!(pin.name.as_deref(), Some("glm-5.3-exlr8"));
    assert_eq!(pin.revision, "abc1234");
    // P2P-only weights without revision use the magnet primary hash.
    let parsed_no_rev = validate_recipe(&p2p_no_rev(v2)).unwrap();
    assert_eq!(parsed_no_rev.pinned_magnets[0].revision, v2);
    assert!(parsed_no_rev.has_p2p_only_weights());

    // Reject bad magnets, revisions, missing sources, extra_magnets keys.
    for recipe in invalid_magnets(v1_hex) {
        assert!(validate_recipe(&recipe).is_err(), "accepted {recipe}");
    }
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
