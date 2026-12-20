//! `validate_recipe` vectors. `RECIPES_DIR=<dir> cargo test --test recipe_validator_test -- --ignored`

use kindling_commands::recipes_cli::check_recipe_path;
use kindling_core::proto::InstanceKnobs;
use kindling_core::recipe::{
    parse_knobs, validate_knobs, validate_profile_choice, validate_recipe,
};
use kindling_testkit::validation::*;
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
    let serve = "[serve]\ntask = \"detect\"\nserved_model_name = \"yolo26m\"\nimage_size = 640\nweight_dtype = \"f32\"\n";
    let pose = "[profile.pose.weights]\nfile = \"yolo26s-pose.pt\"\n";
    for (file, settings) in [("yolo26m.pt", serve), ("weights/yolo26m.pt", pose)] {
        let toml = yolo_recipe(file, settings);
        let validated = validate_recipe(&toml).unwrap_or_else(|e| panic!("rejected {toml}: {e}"));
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
    for classes in [
        r#""""#,
        r#""   ""#,
        r#"",,,""#,
        r#"" , , ""#,
        "[]",
        r#"[""]"#,
        r#"["person", "  "]"#,
        "42",
        "true",
        r#"["person", 123]"#,
        r#""/etc/passwd""#,
        r#""../classes.txt""#,
        r#"["person", "a/b"]"#,
        r#""~classes""#,
        r#"".hidden""#,
    ] {
        let input = format!("[serve]\nclasses = {classes}\n");
        assert!(check(&input).is_err(), "accepted {input}");
    }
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

fn check(extra: &str) -> Result<(), String> {
    validate_recipe(&format!("{BASE}\n{extra}"))
        .map(|_| ())
        .map_err(|e| e.message)
}

const VALID_DRAFTS: &[&str] = &[
    "[serve]\nattic = true\nreads = \"direct\"\nread_threads = 2\n",
    "[serve]\nkv_store = \"ram:,size=64G,keep=all\"\n",
    "[serve]\nkv_store = \"cache:spare,kind=spare_ram,floor=2G; ram:,size=8G,persist=off,spare_ram_cache=off,spare_ram_floor=1G\"\n",
    "[serve]\nkv_store = false\ndraft = false\nvision_path = false\n",
    "[serve]\nkv_store = [\"ram:,size=4G,name=hot\", \"mem:,size=8G,name=warm\"]\n",
    "[serve]\nkv_store = \"none\"\ndraft = \"auto\"\nvision_path = \"off\"\n",
    "[draft.lower]\ndtype = []\n[draft.lower.pins]\nkept = \"bf16\"\n",
    "[draft.lower]\nshape = [[\"delta:threads\", 256]]\n",
    "[profile.alt.draft.lower]\nshape = [[\"delta:threads\", 128]]\n[profile.alt.serve]\nattic = true\n",
    "[profile.alt]\nunset = [\"attic\", \"read-threads\"]\n",
    "[config.\"draft/config.json\".target_vocab]\nfile = \"dense/exlr8-vocab.safetensors\"\n",
    "[profile.alt.config.\"draft/config.json\"]\nfile = \"dense/a.b-c/d.safetensors\"\n",
];

const UNSAFE_SERVE: &[&str] = &[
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
    // Tessera: "ram: store cannot attach spare_ram cache".
    "[serve]\nkv_store = \"cache:spare,kind=spare_ram,floor=2G; ram:,size=8G,cache=spare\"\n",
    "[serve]\nkv_store = \"ram:,size=8G,spare_ram_cache=on\"\n",
    "[serve]\nkv_store = \"off; ram:,size=8G\"\n",
    "[serve]\nkv_store = true\n",
    "[serve]\nkv_store = [\"ram:,size=4G\", 1]\n",
    "[serve]\nkv_store = [\"ram:,size=4G\", \"remote:10.0.0.2:7000,size=1G\"]\n",
    "[serve]\ndraft = true\n",
    "[serve]\ndraft = \"false\"\n",
    "[serve]\nvision_path = true\n",
    "[serve]\nvision_path = \"auto,off\"\n",
    "[serve]\nmanifest = \"dense/x\"\n",
];

const UNSAFE_PATHS: &[&str] = &[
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
];

const UNSAFE_CONFIGS: &[&str] = &[
    "[lower]\nfavor = \"a/b\"\n",
    "[draft.lower]\nfavor = \"a/b\"\n",
    "[profile.alt.lower]\nfavor = \"a/b\"\n",
    "[weights.extra]\ndraft = \"a/b\"\n",
];

const UNSAFE_FILES: &[&str] = &[
    "",
    "/etc/passwd",
    "../yolo26m.pt",
    "a/../yolo26m.pt",
    ".hidden.pt",
    "~/yolo26m.pt",
    "a\\\\b.pt",
    "C:/yolo26m.pt",
    "a//b.pt",
    "a/",
];

const VALID_CLASSES: &[&str] = &[
    "[serve]\ntask = \"detect\"\nclasses = \"person,car,paper bag,wheelie bin\"\n",
    "[serve]\ntask = \"detect\"\nclasses = [\"person\", \"car\", \"paper bag\", \"wheelie bin\"]\n",
    "[weights.extra]\nclip = \"kindlingai/mobileclip2-b@0123456789abcdef0123456789abcdef01234567\"\n[serve]\ntask = \"detect\"\nclasses = \"person,dog\"\n",
    "[profile.custom.serve]\nclasses = [\"person\", \"bicycle\"]\n[profile.default]\nunset = [\"classes\"]\n",
];

const UNSAFE_DRAFTS: &[&str] = &[
    "[draft]\nmodule = \"x\"\n",
    "[draft]\nlower = 1\n",
    "[draft.lower]\nshape = [[\"spec:draft_temp_cap\", 400]]\n",
    "[profile.alt.draft]\nscript = \"x\"\n",
    "[profile.alt.draft.lower]\nshape = [[\"spec:draft_temp_cap\", 400]]\n",
];

const VALID_FILTERS: &[&str] = &[
    "{ min_host_gib = 56.0 }",
    "{ min_host_gib = 56 }",
    "{ backend = \"cuda\", arch = \"sm_121*\", gpus = 6, min_vram_gib = 110, integrated = true }",
    "{ device = \"*PRO 6000*\", min_gpus = 2, max_gpus = 8, min_vram_gib = 48.0, max_vram_gib = 96.0 }",
    "{ backend = \"host\", gpus = 0 }",
    "{ min_gpus = 3, max_gpus = 3, gpus = 3 }",
];

const INVALID_FILTERS: &[&str] = &[
    "{ min_host_gib = \"56\" }",
    "{ min_host_gib = -1 }",
    "{ min_host_gib = nan }",
    "{ min_host_gib = inf }",
    "{ min_vram_gib = true }",
    "{ gpus = \"6\" }",
    "{ gpus = 2.0 }",
    "{ gpus = -1 }",
    "{ min_gpus = 5000000000 }",
    "{ integrated = \"yes\" }",
    "{ integrated = 1 }",
    "{ backend = 3 }",
    "{ backend = \"\" }",
    "{ arch = \"  \" }",
    "{ device = [\"a\"] }",
    "{ arch = \"../sm_120\" }",
    "{ min_gpus = 4, max_gpus = 2 }",
    "{ gpus = 2, min_gpus = 3 }",
    "{ gpus = 4, max_gpus = 3 }",
    "{ min_vram_gib = 96, max_vram_gib = 24 }",
    "{ min_ram_gib = 8 }",
];

const AMBIGUOUS_FILTERS: &[(&str, &str)] = &[
    ("{ min_host_gib = 56 }", "{ min_host_gib = 88 }"),
    ("{ arch = \"sm_12*\" }", "{ arch = \"sm_121*\" }"),
    ("{ gpus = 6 }", "{ min_gpus = 6 }"),
    ("{ device = \"*5090*\" }", "{ device = \"*GeForce*\" }"),
];

const DISTINCT_FILTERS: &[(&str, &str)] = &[
    ("{ arch = \"sm_120*\" }", "{ arch = \"sm_121*\" }"),
    ("{ device = \"*5090\" }", "{ device = \"*4090\" }"),
    ("{ arch = \"sm_120\" }", "{ arch = \"sm_121\" }"),
    ("{ backend = \"cuda\" }", "{ backend = \"METAL\" }"),
    ("{ gpus = 3 }", "{ gpus = 6 }"),
    (
        "{ min_gpus = 1, max_gpus = 2 }",
        "{ min_gpus = 3, max_gpus = 6 }",
    ),
    (
        "{ min_vram_gib = 24, max_vram_gib = 32 }",
        "{ min_vram_gib = 48, max_vram_gib = 96 }",
    ),
    ("{ integrated = true }", "{ integrated = false }"),
    (
        "{ min_host_gib = 56 }",
        "{ min_host_gib = 88, backend = \"cuda\" }",
    ),
    ("{ min_host_gib = 56 }", "{ min_vram_gib = 20 }"),
];

const MATCHING_GLOBS: &[(&str, &str)] = &[
    ("sm_120", "sm_120"),
    ("SM_120", "sm_120"),
    ("sm_120", "SM_120"),
    ("sm_12*", "sm_121a"),
    ("sm_121*", "sm_121"),
    ("*", "anything"),
    ("*", ""),
    ("*5090*", "NVIDIA GeForce RTX 5090 D"),
    ("sm_*1", "sm_121"),
    ("s*m*2*", "sm_120"),
    ("**x", "x"),
];

const UNMATCHED_GLOBS: &[(&str, &str)] = &[
    ("sm_120", "sm_121"),
    ("sm_121", "sm_121a"),
    ("sm_12", "sm_120"),
    ("sm_12*", "sm_89"),
    ("sm_*1", "sm_120"),
    ("*5090", "RTX 5090 D"),
    ("", "sm_120"),
    ("sm_120", ""),
];

const VALID_KV: &[&str] = &[
    "[serve]\nbounded_kv = \"off\"\n",
    "[serve]\nbounded_kv = \"none\"\n",
    "[serve]\nbounded_kv = \"full\"\n",
    "[serve]\nbounded_kv = \"code\"\n",
    "[serve]\nbounded_kv = \"merge\"\n",
    "[serve]\nbounded_kv = \"streaming\"\n",
    "[serve]\nbounded_kv = \"stream\"\n",
    "[serve]\nbounded_kv = \"merge:64,1024,512,512\"\n",
    "[serve]\nbounded_kv = \"streaming:64,0,512,64\"\n",
    "[serve]\nbounded_kv = \"stream: 64, 0, 512, 64\"\n",
    "[serve]\nbounded_kv = \"code\"\nbounded_kv_prefix = 0\nbounded_kv_bias_scale = 0\n",
    "[serve]\nbounded_kv = \"code\"\nbounded_kv_prefix = 256\nbounded_kv_bias_scale = 0.5\n",
    "[serve]\nbounded_kv = \"merge\"\nbounded_kv_prefix = 4294967232\nbounded_kv_bias_scale = 1.0\n",
    "[profile.alt.serve]\nbounded_kv = \"code\"\nbounded_kv_prefix = 256\nbounded_kv_bias_scale = 0.5\n",
    "[profile.alt]\nunset = [\"bounded_kv\", \"bounded-kv-prefix\", \"bounded-kv-bias-scale\"]\n",
];

const INVALID_KV: &[&str] = &[
    "[serve]\nbounded_kv = \"\"\n",
    "[serve]\nbounded_kv = \"auto\"\n",
    "[serve]\nbounded_kv = \"code:64,1024,512,512\"\n",
    "[serve]\nbounded_kv = \"merge:64,0,512,64\"\n",
    "[serve]\nbounded_kv = \"merge:0,1024,512,64\"\n",
    "[serve]\nbounded_kv = \"merge:64,1024,0,64\"\n",
    "[serve]\nbounded_kv = \"merge:64,1024,512,0\"\n",
    "[serve]\nbounded_kv = \"merge:64,64,64\"\n",
    "[serve]\nbounded_kv = \"merge:64,64,64,64,64\"\n",
    "[serve]\nbounded_kv = \"merge:32,64,64,64\"\n",
    "[serve]\nbounded_kv = \"merge:+64,64,64,64\"\n",
    "[serve]\nbounded_kv = \"merge:4294967232,64,64,64\"\n",
    "[serve]\nbounded_kv = \"merge:/etc/passwd\"\n",
    "[serve]\nbounded_kv = true\n",
    "[serve]\nbounded_kv_prefix = -64\n",
    "[serve]\nbounded_kv_prefix = 100\n",
    "[serve]\nbounded_kv_prefix = 4294967296\n",
    "[serve]\nbounded_kv_prefix = 64.0\n",
    "[serve]\nbounded_kv_prefix = \"256\"\n",
    "[serve]\nbounded_kv_bias_scale = -0.5\n",
    "[serve]\nbounded_kv_bias_scale = -1\n",
    "[serve]\nbounded_kv_bias_scale = nan\n",
    "[serve]\nbounded_kv_bias_scale = inf\n",
    "[serve]\nbounded_kv_bias_scale = 1e300\n",
    "[serve]\nbounded_kv_bias_scale = \"0.5\"\n",
    "[serve]\nbounded_kv_bias_scale = true\n",
];

fn valid_live() -> Vec<String> {
    let [asr, tts, vad] = SPEECH_PINS;
    vec![
        format!("[weights.extra]\nasr = \"{asr}\"\n[serve]\ntask = \"live\"\n"),
        format!(
            "[weights.extra]\nasr = \"{asr}\"\ntts = \"{tts}\"\nvad = \"{vad}\"\n[serve]\ntask = \"live\"\n\
             asr_manifest = \"k4\"\nasr_batch = 2\nasr_priority = true\ntts_manifest = \"bit300\"\n\
             tts_slots = 2\ntts_context = 4096\nlive_tts_ahead_ms = 0\n"
        ),
        // The profile alone makes it live, not the base.
        format!(
            "[profile.talk.weights.extra]\nasr = \"{asr}\"\n[profile.talk.serve]\ntask = \"live\"\nasr_batch = 2\n"
        ),
        // `unset` removes a TTS knob a profile doesn't need.
        format!(
            "[weights.extra]\nasr = \"{asr}\"\ntts = \"{tts}\"\n[serve]\ntask = \"live\"\ntts_slots = 2\n\
             [profile.quiet]\nunset = [\"tts_slots\"]\n"
        ),
        format!(
            "[weights.extra]\nasr = \"{asr}\"\ntts = \"{tts}\"\ncodec_path = \"{vad}\"\n[serve]\ntask = \"live\"\n\
             voc_strides = \"1,2\"\nasr_batch = 4294967295\ntts_slots = 4294967295\ntts_context = 4294967295\n\
             live_tts_ahead_ms = 4294967295\nasr_manifest = \"{}\"\n",
            "a".repeat(64)
        ),
        // Non-live speech keeps its vocoder settings.
        format!(
            "[weights.extra]\ncodec_path = \"{vad}\"\n[serve]\ntask = \"speech\"\nvoc_strides = \"1,2\"\n"
        ),
        // Existing non-live users of `vad` are untouched.
        format!("[weights.extra]\nvad = \"{vad}\"\n[serve]\ntask = \"transcribe\"\n"),
    ]
}

fn invalid_live() -> Vec<String> {
    let [asr, tts, vad] = SPEECH_PINS;
    let live =
        format!("[weights.extra]\nasr = \"{asr}\"\ntts = \"{tts}\"\n[serve]\ntask = \"live\"\n");
    vec![
        // Live without ASR, on the base or on a profile.
        "[serve]\ntask = \"live\"\n".to_string(),
        format!("[weights.extra]\ntts = \"{tts}\"\n[serve]\ntask = \"live\"\n"),
        format!(
            "[weights.extra]\nasr = \"{asr}\"\n[serve]\ntask = \"live\"\n[profile.p.weights.extra]\nvad = \"{vad}\"\n\
             [profile.p]\nunset = [\"task\"]\n"
        ),
        "[profile.p.serve]\ntask = \"live\"\n".to_string(),
        // ASR/TTS models and live knobs on other tasks.
        format!("[weights.extra]\nasr = \"{asr}\"\n"),
        format!("[weights.extra]\ntts = \"{tts}\"\n[serve]\ntask = \"speech\"\n"),
        "[serve]\nasr_batch = 2\n".to_string(),
        "[serve]\ntask = \"transcribe\"\nasr_priority = true\n".to_string(),
        "[serve]\ntask = \"generate\"\nlive_tts_ahead_ms = 10\n".to_string(),
        format!("[profile.p.weights.extra]\nasr = \"{asr}\"\n"),
        // TTS knobs without a TTS model.
        format!("[weights.extra]\nasr = \"{asr}\"\n[serve]\ntask = \"live\"\ntts_slots = 2\n"),
        format!(
            "[weights.extra]\nasr = \"{asr}\"\n[serve]\ntask = \"live\"\nlive_tts_ahead_ms = 0\n"
        ),
        // Bad values.
        format!("{live}asr_batch = 0\n"),
        format!("{live}asr_batch = \"2\"\n"),
        format!("{live}asr_priority = \"yes\"\n"),
        format!("{live}tts_slots = 0\n"),
        format!("{live}tts_context = -1\n"),
        format!("{live}live_tts_ahead_ms = -1\n"),
        format!("{live}live_tts_ahead_ms = \"100\"\n"),
        format!("{live}live_tts_ahead_ms = 1.5\n"),
        format!("{live}live_tts_ahead_ms = 4294967296\n"),
        format!("{live}asr_batch = 4294967296\n"),
        format!("{live}tts_slots = 4294967296\n"),
        format!("{live}tts_context = 4294967296\n"),
        format!("{live}asr_manifest = \"{}\"\n", "a".repeat(65)),
        // Vocoder settings need the TTS model on a live server.
        format!(
            "[weights.extra]\nasr = \"{asr}\"\n[serve]\ntask = \"live\"\nvoc_strides = \"1,2\"\n"
        ),
        format!(
            "[weights.extra]\nasr = \"{asr}\"\ncodec_path = \"{vad}\"\n[serve]\ntask = \"live\"\n"
        ),
        format!("{live}asr_manifest = \"\"\n"),
        format!("{live}asr_manifest = \"a/b\"\n"),
        format!("{live}tts_manifest = \"..\"\n"),
        format!("{live}tts_manifest = \".hidden\"\n"),
        format!("{live}tts_manifest = 3\n"),
        // Models stay pinned Hugging Face repos, never paths.
        "[weights.extra]\nasr = \"/models/asr\"\n[serve]\ntask = \"live\"\n".to_string(),
        "[weights.extra]\nasr = \"kindlingai/asr\"\n[serve]\ntask = \"live\"\n".to_string(),
        format!("[weights.extra]\nasr = \"{asr}\"\ntts = \"../tts\"\n[serve]\ntask = \"live\"\n"),
        "[weights.extra]\nasr = 1\n[serve]\ntask = \"live\"\n".to_string(),
        // Model direct paths and `vad` stay out of `[serve]`.
        format!("{live}asr = \"{asr}\"\n"),
        format!("{live}tts = \"{tts}\"\n"),
        format!("{live}vad = \"{vad}\"\n"),
    ]
}

fn invalid_magnets(v1_hex: &str) -> Vec<String> {
    vec![
        // Missing both hf and magnet.
        "name = \"bad\"\n[weights]\nrevision = \"abc1234\"\n".to_string(),
        // Non-magnet scheme.
        "name = \"bad\"\n[weights]\nmagnet = \"https://example.com/file\"\n".to_string(),
        // Missing xt hash.
        "name = \"bad\"\n[weights]\nmagnet = \"magnet:?dn=missing-hash\"\n".to_string(),
        // Truncated v2 hash (not 64 hex chars).
        "name = \"bad\"\n[weights]\nmagnet = \"magnet:?xt=urn:btmh:1220deadbeef\"\n".to_string(),
        // Invalid v1 hash length.
        "name = \"bad\"\n[weights]\nmagnet = \"magnet:?xt=urn:btih:1234\"\n".to_string(),
        // '0' and '1' aren't RFC 4648 base32.
        "name = \"bad\"\n[weights]\nmagnet = \"magnet:?xt=urn:btih:00000000000000000000000000000000\"\n"
            .to_string(),
        // Control char in magnet URI.
        format!("name = \"bad\"\n[weights]\nmagnet = \"magnet:?xt=urn:btih:{v1_hex}\\n\"\n"),
        // Non-string magnet.
        "name = \"bad\"\n[weights]\nmagnet = 42\n".to_string(),
        // Bad revision (traversal / slash / empty).
        format!("name = \"bad\"\n[weights]\nmagnet = \"magnet:?xt=urn:btih:{v1_hex}\"\nrevision = \"../escape\"\n"),
        format!("name = \"bad\"\n[weights]\nmagnet = \"magnet:?xt=urn:btih:{v1_hex}\"\nrevision = \"a/b\"\n"),
        format!("name = \"bad\"\n[weights]\nmagnet = \"magnet:?xt=urn:btih:{v1_hex}\"\nrevision = \"\"\n"),
        // Disallowed extra_magnets key.
        format!(
            "name = \"bad\"\n[weights]\nmagnet = \"magnet:?xt=urn:btih:{v1_hex}\"\n[weights.extra_magnets]\nscript = \"magnet:?xt=urn:btih:{v1_hex}\"\n"
        ),
        // Malformed extra_magnets URI.
        format!(
            "name = \"bad\"\n[weights]\nmagnet = \"magnet:?xt=urn:btih:{v1_hex}\"\n[weights.extra_magnets]\ndraft = \"not-a-magnet\"\n"
        ),
]
}

#[test]
fn cluster_recipe_keys() {
    // Valid moe/sums/sum_wire values.
    for moe in ["ep", "tp", "ep+1", "ep+16", "tp2", "tp12"] {
        let toml = format!(
            "name = \"ok\"\n[weights]\nhf = \"a/b@0123456789abcdef0123456789abcdef01234567\"\n[serve]\nmoe = \"{moe}\"\nsums = \"arx\"\nsum_wire = \"fp8\"\n"
        );
        assert!(validate_recipe(&toml).is_ok(), "moe={moe} should pass");
    }
    for bad_moe in ["ep+0", "tp0", "ep+", "tp;x", "dp", ""] {
        let toml = format!(
            "name = \"bad\"\n[weights]\nhf = \"a/b@0123456789abcdef0123456789abcdef01234567\"\n[serve]\nmoe = \"{bad_moe}\"\n"
        );
        assert!(validate_recipe(&toml).is_err(), "moe={bad_moe} must fail");
    }
    // Shared recipes may set `parts` (Tessera's REMOTE_ALLOW).
    for forbidden in [
        "rank = 0",
        "peers = \"10.0.0.1:29500\"",
        "verbs = \"mlx5_0\"",
        "ring = \"eth0\"",
        "sums = \"invalid\"",
        "sum_wire = \"int4\"",
    ] {
        let toml = format!(
            "name = \"bad\"\n[weights]\nhf = \"a/b@0123456789abcdef0123456789abcdef01234567\"\n[serve]\n{forbidden}\n"
        );
        assert!(validate_recipe(&toml).is_err(), "{forbidden} must fail");
    }
}

#[test]
fn profile_repos() {
    // Profile repos join `repos`. Strict edge cases fail.
    let profile_repos = validate_recipe(
        r#"
name = "multi-repo-profile"
default_profile = "alt"

[weights]
hf = "kindlingai/base@0123456789abcdef0123456789abcdef01234567"

[profile.alt]
about = "Alt profile with M2/M3/M4 slash"
unset = ["kv_store"]

[profile.alt.weights]
hf = "kindlingai/alt@fedcba9876543210fedcba9876543210fedcba98"
extra = { draft = "kindlingai/draft@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" }

[profile.alt.serve]
no_host_embed = true
vision_path = "none"
kv_store = "none"
"#,
    )
    .expect("valid multi-repo profile recipe");
    assert_eq!(
        profile_repos.repos,
        vec![
            "kindlingai/alt".to_string(),
            "kindlingai/base".to_string(),
            "kindlingai/draft".to_string(),
        ]
    );
}

#[test]
fn profile_serve_types() {
    let hf = "kindlingai/base@0123456789abcdef0123456789abcdef01234567";
    let recipe =
        |name: &str, body: &str| format!("\nname = \"{name}\"\n[weights]\nhf = \"{hf}\"\n{body}\n");
    for (name, body) in [
        (
            "bad-no-host-embed-type",
            "[serve]\nno_host_embed = \"true\"",
        ),
        (
            "bad-weight-streaming-string",
            "[serve]\nallow_weight_streaming = \"yes\"",
        ),
        (
            "bad-weight-streaming-int",
            "[serve]\nallow_weight_streaming = 1",
        ),
        ("bad-profile-names", "[profile.x]\nnames = \"rules.toml\""),
        (
            "bad-profile-unset-disallowed",
            "[profile.x]\nunset = [\"api_key\"]",
        ),
    ] {
        assert!(validate_recipe(&recipe(name, body)).is_err(), "{name}");
    }
    let body = "[serve]\nallow_weight_streaming = true\n[profile.off]\nunset = [\"allow_weight_streaming\"]\n[profile.off.serve]\nallow_weight_streaming = false";
    validate_recipe(&recipe("good-weight-streaming", body))
        .expect("boolean allow_weight_streaming must pass");
    assert!(check_recipe_path(Path::new("/nonexistent/recipe.toml")).is_err());
}
