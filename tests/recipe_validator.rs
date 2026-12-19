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
fn accepts_and_rejects_weights_file() {
    let ok = [
        r#"name = "yolo26m"

[weights]
hf = "Ultralytics/YOLO26@070ac3c51435984d992ba92eb3f234daf4e4500d"
file = "yolo26m.pt"

[serve]
task = "detect"
served_model_name = "yolo26m"
image_size = 640
weight_dtype = "f32"
"#,
        r#"name = "yolo26m"

[weights]
hf = "Ultralytics/YOLO26@070ac3c51435984d992ba92eb3f234daf4e4500d"
file = "weights/yolo26m.pt"

[profile.pose.weights]
file = "yolo26s-pose.pt"
"#,
    ];
    for toml in ok {
        let validated = validate_recipe(toml).unwrap_or_else(|e| panic!("rejected {toml}: {e}"));
        assert_eq!(validated.repos, vec!["Ultralytics/YOLO26"]);
    }

    for bad_file in [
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
    ] {
        let toml = format!(
            "name = \"t\"\n[weights]\nhf = \"Ultralytics/YOLO26@070ac3c51435984d992ba92eb3f234daf4e4500d\"\nfile = \"{bad_file}\"\n"
        );
        assert!(
            validate_recipe(&toml).is_err(),
            "accepted unsafe weights.file `{bad_file}`"
        );
    }
    let bad_type = "name = \"t\"\n[weights]\nhf = \"Ultralytics/YOLO26@070ac3c51435984d992ba92eb3f234daf4e4500d\"\nfile = 42\n";
    assert!(validate_recipe(bad_type).is_err());
}

#[test]
fn accepts_and_rejects_serve_classes() {
    let ok = [
        "[serve]\ntask = \"detect\"\nclasses = \"person,car,paper bag,wheelie bin\"\n",
        "[serve]\ntask = \"detect\"\nclasses = [\"person\", \"car\", \"paper bag\", \"wheelie bin\"]\n",
        "[weights.extra]\nclip = \"kindlingai/mobileclip2-b@0123456789abcdef0123456789abcdef01234567\"\n[serve]\ntask = \"detect\"\nclasses = \"person,dog\"\n",
        "[profile.custom.serve]\nclasses = [\"person\", \"bicycle\"]\n[profile.default]\nunset = [\"classes\"]\n",
    ];
    for toml in ok {
        assert_eq!(check(toml), Ok(()), "{toml}");
    }

    let bad = [
        "[serve]\nclasses = \"\"\n",
        "[serve]\nclasses = \"   \"\n",
        "[serve]\nclasses = \",,,\"\n",
        "[serve]\nclasses = \" , , \"\n",
        "[serve]\nclasses = []\n",
        "[serve]\nclasses = [\"\"]\n",
        "[serve]\nclasses = [\"person\", \"  \"]\n",
        "[serve]\nclasses = 42\n",
        "[serve]\nclasses = true\n",
        "[serve]\nclasses = [\"person\", 123]\n",
        "[serve]\nclasses = \"/etc/passwd\"\n",
        "[serve]\nclasses = \"../classes.txt\"\n",
        "[serve]\nclasses = [\"person\", \"a/b\"]\n",
        "[serve]\nclasses = \"~classes\"\n",
        "[serve]\nclasses = \".hidden\"\n",
    ];
    for toml in bad {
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

const ASR: &str = "kindlingai/asr@1111111111111111111111111111111111111111";
const TTS: &str = "kindlingai/tts@2222222222222222222222222222222222222222";
const VAD: &str = "kindlingai/vad@3333333333333333333333333333333333333333";

#[test]
fn accepts_live_recipes_per_effective_profile() {
    let ok = [
        format!("[weights.extra]\nasr = \"{ASR}\"\n[serve]\ntask = \"live\"\n"),
        format!(
            "[weights.extra]\nasr = \"{ASR}\"\ntts = \"{TTS}\"\nvad = \"{VAD}\"\n[serve]\ntask = \"live\"\n\
             asr_manifest = \"k4\"\nasr_batch = 2\nasr_priority = true\ntts_manifest = \"bit300\"\n\
             tts_slots = 2\ntts_context = 4096\nlive_tts_ahead_ms = 0\n"
        ),
        // The profile alone makes a live recipe; the base stays a plain model.
        format!(
            "[profile.talk.weights.extra]\nasr = \"{ASR}\"\n[profile.talk.serve]\ntask = \"live\"\nasr_batch = 2\n"
        ),
        // `unset` removes a TTS knob a profile has no use for.
        format!(
            "[weights.extra]\nasr = \"{ASR}\"\ntts = \"{TTS}\"\n[serve]\ntask = \"live\"\ntts_slots = 2\n\
             [profile.quiet]\nunset = [\"tts_slots\"]\n"
        ),
        format!(
            "[weights.extra]\nasr = \"{ASR}\"\ntts = \"{TTS}\"\ncodec_path = \"{VAD}\"\n[serve]\ntask = \"live\"\n\
             voc_strides = \"1,2\"\nasr_batch = 4294967295\ntts_slots = 4294967295\ntts_context = 4294967295\n\
             live_tts_ahead_ms = 4294967295\nasr_manifest = \"{}\"\n",
            "a".repeat(64)
        ),
        // Non-live speech keeps its vocoder settings.
        format!(
            "[weights.extra]\ncodec_path = \"{VAD}\"\n[serve]\ntask = \"speech\"\nvoc_strides = \"1,2\"\n"
        ),
        // Existing non-live users of `vad` are untouched.
        format!("[weights.extra]\nvad = \"{VAD}\"\n[serve]\ntask = \"transcribe\"\n"),
    ];
    for toml in &ok {
        assert_eq!(check(toml), Ok(()), "{toml}");
    }
}

#[test]
fn rejects_unsafe_or_orphan_live_settings() {
    let live =
        format!("[weights.extra]\nasr = \"{ASR}\"\ntts = \"{TTS}\"\n[serve]\ntask = \"live\"\n");
    let bad = [
        // Live without ASR, on the base or on a profile.
        "[serve]\ntask = \"live\"\n".to_string(),
        format!("[weights.extra]\ntts = \"{TTS}\"\n[serve]\ntask = \"live\"\n"),
        format!(
            "[weights.extra]\nasr = \"{ASR}\"\n[serve]\ntask = \"live\"\n[profile.p.weights.extra]\nvad = \"{VAD}\"\n\
             [profile.p]\nunset = [\"task\"]\n"
        ),
        "[profile.p.serve]\ntask = \"live\"\n".to_string(),
        // ASR or TTS models and live knobs on any other task.
        format!("[weights.extra]\nasr = \"{ASR}\"\n"),
        format!("[weights.extra]\ntts = \"{TTS}\"\n[serve]\ntask = \"speech\"\n"),
        "[serve]\nasr_batch = 2\n".to_string(),
        "[serve]\ntask = \"transcribe\"\nasr_priority = true\n".to_string(),
        "[serve]\ntask = \"generate\"\nlive_tts_ahead_ms = 10\n".to_string(),
        format!("[profile.p.weights.extra]\nasr = \"{ASR}\"\n"),
        // TTS knobs without a TTS model.
        format!("[weights.extra]\nasr = \"{ASR}\"\n[serve]\ntask = \"live\"\ntts_slots = 2\n"),
        format!(
            "[weights.extra]\nasr = \"{ASR}\"\n[serve]\ntask = \"live\"\nlive_tts_ahead_ms = 0\n"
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
            "[weights.extra]\nasr = \"{ASR}\"\n[serve]\ntask = \"live\"\nvoc_strides = \"1,2\"\n"
        ),
        format!(
            "[weights.extra]\nasr = \"{ASR}\"\ncodec_path = \"{VAD}\"\n[serve]\ntask = \"live\"\n"
        ),
        format!("{live}asr_manifest = \"\"\n"),
        format!("{live}asr_manifest = \"a/b\"\n"),
        format!("{live}tts_manifest = \"..\"\n"),
        format!("{live}tts_manifest = \".hidden\"\n"),
        format!("{live}tts_manifest = 3\n"),
        // Models stay pinned Hugging Face repos, never paths.
        "[weights.extra]\nasr = \"/models/asr\"\n[serve]\ntask = \"live\"\n".to_string(),
        "[weights.extra]\nasr = \"kindlingai/asr\"\n[serve]\ntask = \"live\"\n".to_string(),
        format!("[weights.extra]\nasr = \"{ASR}\"\ntts = \"../tts\"\n[serve]\ntask = \"live\"\n"),
        "[weights.extra]\nasr = 1\n[serve]\ntask = \"live\"\n".to_string(),
        // Direct paths for the models and `vad` stay out of `[serve]`.
        format!("{live}asr = \"{ASR}\"\n"),
        format!("{live}tts = \"{TTS}\"\n"),
        format!("{live}vad = \"{VAD}\"\n"),
    ];
    for toml in &bad {
        assert!(check(toml).is_err(), "accepted {toml}");
    }
}

#[test]
fn live_for_answers_per_profile_and_refuses_mixed_recipes() {
    let live = |extra: &str| validate_recipe(&format!("{BASE}\n{extra}")).unwrap();
    let talk = format!(
        "default_profile = \"talk\"\n[profile.talk.weights.extra]\nasr = \"{ASR}\"\n[profile.talk.serve]\ntask = \"live\"\n[profile.chat]\n"
    );
    // The top-level key has to precede `[weights]`, so build it by hand.
    let with_default = validate_recipe(&format!(
        "default_profile = \"talk\"\n{BASE}\n[profile.talk.weights.extra]\nasr = \"{ASR}\"\n\
         [profile.talk.serve]\ntask = \"live\"\n[profile.chat]\nabout = \"plain\"\n"
    ))
    .unwrap();
    assert_eq!(with_default.live_for(None), Ok(true));
    assert_eq!(with_default.live_for(Some("chat")), Ok(false));
    assert_eq!(with_default.live_for(Some("talk")), Ok(true));

    let mixed = live(&talk.replace("default_profile = \"talk\"\n", ""));
    assert!(mixed.live_for(None).is_err());
    assert_eq!(mixed.live_for(Some("talk")), Ok(true));

    let filtered = validate_recipe(&format!(
        "default_profile = \"talk\"\n{BASE}\n[profile.talk.weights.extra]\nasr = \"{ASR}\"\n\
         [profile.talk.serve]\ntask = \"live\"\n[profile.chat.filter]\nbackend = \"cuda\"\n"
    ))
    .unwrap();
    assert!(
        filtered.live_for(None).is_err(),
        "a host filter may pick the non-live profile"
    );

    let plain = live("[serve]\ntask = \"generate\"\n");
    assert_eq!(plain.live_for(None), Ok(false));
    let only = live(&format!(
        "[weights.extra]\nasr = \"{ASR}\"\n[serve]\ntask = \"live\"\n"
    ));
    assert_eq!(only.live_for(None), Ok(true));
}

#[test]
fn check_workload_ties_workload_to_live_and_one_node() {
    let live = validate_recipe(&format!(
        "{BASE}\n[weights.extra]\nasr = \"{ASR}\"\n[serve]\ntask = \"live\"\n"
    ))
    .unwrap();
    assert_eq!(live.check_workload("live", None, false), Ok(true));
    assert!(live.check_workload("llm", None, false).is_err());
    assert!(live.check_workload("live", None, true).is_err());
    let plain = validate_recipe(BASE).unwrap();
    assert_eq!(plain.check_workload("llm", None, true), Ok(false));
    assert!(plain.check_workload("live", None, false).is_err());
}

#[test]
fn live_speech_pins_are_accounted_once() {
    let recipe = format!(
        "{BASE}\n[weights.extra]\nasr = \"{ASR}\"\ntts = \"{TTS}\"\nvad = \"{VAD}\"\n\
         [serve]\ntask = \"live\"\n\
         [profile.alt.weights.extra]\nasr = \"kindlingai/asr@4123456789abcdef0123456789abcdef01234567\"\n\
         tts = \"{TTS}\"\n"
    );
    let v = validate_recipe(&recipe).unwrap();
    let repos = [
        "kindlingai/asr",
        "kindlingai/test",
        "kindlingai/tts",
        "kindlingai/vad",
    ];
    assert_eq!(v.repos, repos);
    // The overridden ASR pin stays listed so a deployment of either profile has its weights.
    assert_eq!(v.pinned_repos.len(), 5);
    let revs = |repo: &str| v.pinned_repos.iter().filter(|(r, _)| r == repo).count();
    assert_eq!((revs("kindlingai/asr"), revs("kindlingai/tts")), (2, 1));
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
fn profile_filters_are_typed_like_tessera() {
    let profile = |filter: &str| format!("[profile.alt]\nfilter = {filter}\n");
    for ok in [
        "{ min_host_gib = 56.0 }",
        "{ min_host_gib = 56 }",
        "{ backend = \"cuda\", arch = \"sm_121*\", gpus = 6, min_vram_gib = 110, integrated = true }",
        "{ device = \"*PRO 6000*\", min_gpus = 2, max_gpus = 8, min_vram_gib = 48.0, max_vram_gib = 96.0 }",
        "{ backend = \"host\", gpus = 0 }",
        "{ min_gpus = 3, max_gpus = 3, gpus = 3 }",
    ] {
        assert_eq!(check(&profile(ok)), Ok(()), "{ok}");
    }
    for bad in [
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
    ] {
        assert!(check(&profile(bad)).is_err(), "accepted {bad}");
    }
    assert!(check("[profile.alt]\nfilter = \"cuda\"\n").is_err());
}

#[test]
fn equally_specific_overlapping_profile_filters_are_rejected() {
    let two = |a: &str, b: &str| format!("[profile.a]\nfilter = {a}\n[profile.b]\nfilter = {b}\n");
    // Tessera refuses to choose between these on a host that satisfies both.
    for (a, b) in [
        ("{ min_host_gib = 56 }", "{ min_host_gib = 88 }"),
        ("{ arch = \"sm_12*\" }", "{ arch = \"sm_121*\" }"),
        ("{ gpus = 6 }", "{ min_gpus = 6 }"),
        ("{ device = \"*5090*\" }", "{ device = \"*GeForce*\" }"),
    ] {
        let err = check(&two(a, b)).unwrap_err();
        assert!(err.contains("equal specificity"), "{a} vs {b}: {err}");
    }
    // Disjoint, or ranked apart, so selection is deterministic.
    for (a, b) in [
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
    ] {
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
fn glob_match_follows_tessera_rules() {
    use kindling::recipe::glob_match;
    for (pattern, text) in [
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
    ] {
        assert!(glob_match(pattern, text), "{pattern} should match {text}");
    }
    for (pattern, text) in [
        ("sm_120", "sm_121"),
        ("sm_121", "sm_121a"),
        ("sm_12", "sm_120"),
        ("sm_12*", "sm_89"),
        ("sm_*1", "sm_120"),
        ("*5090", "RTX 5090 D"),
        ("", "sm_120"),
        ("sm_120", ""),
    ] {
        assert!(
            !glob_match(pattern, text),
            "{pattern} must not match {text}"
        );
    }
    assert!(glob_match("", ""));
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
fn accepts_and_rejects_bounded_kv_serve_fields() {
    let ok = [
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
    for toml in ok {
        assert_eq!(check(toml), Ok(()), "{toml}");
    }

    let bad = [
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
    for toml in bad {
        assert!(check(toml).is_err(), "accepted {toml}");
    }
}

#[test]
fn weights_magnet_revision_and_extra_magnets() {
    let v2 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let v1_hex = "fedcba9876543210fedcba9876543210fedcba98";
    let v1_b32 = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    let rev = "1111111111111111111111111111111111111111";
    let rev_draft = "2222222222222222222222222222222222222222";

    // Dual-source weights (hf + hybrid magnet) and dual-source extra_magnets.
    let dual = format!(
        "name = \"dual\"\n\
         [weights]\n\
         hf = \"kindlingai/dual@{rev}\"\n\
         magnet = \"magnet:?xt=urn:btmh:1220{v2}&xt=urn:btih:{v1_hex}\"\n\
         [weights.extra]\n\
         draft = \"kindlingai/draft@{rev_draft}\"\n\
         [weights.extra_magnets]\n\
         draft = \"magnet:?xt=urn:btih:{v1_b32}\"\n\
         [serve]\n\
         task = \"generate\"\n"
    );
    let parsed_dual = validate_recipe(&dual).expect("dual-source recipe must validate");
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
    let p2p_only = format!(
        "name = \"glm-5.3-exlr8\"\n\
         [weights]\n\
         magnet = \"magnet:?xt=urn%3Abtmh%3A1220{v2}\"\n\
         revision = \"abc1234\"\n\
         [serve]\n\
         task = \"generate\"\n"
    );
    let parsed_p2p = validate_recipe(&p2p_only).expect("p2p-only recipe must validate");
    assert!(parsed_p2p.repos.is_empty());
    assert!(parsed_p2p.pinned_repos.is_empty());
    assert!(parsed_p2p.has_p2p_only_weights());
    assert_eq!(parsed_p2p.pinned_magnets.len(), 1);
    assert_eq!(parsed_p2p.pinned_magnets[0].repo, None);
    assert_eq!(
        parsed_p2p.pinned_magnets[0].name.as_deref(),
        Some("glm-5.3-exlr8")
    );
    assert_eq!(parsed_p2p.pinned_magnets[0].revision, "abc1234");

    // Peer-to-peer-only weights without explicit revision falls back to magnet primary hash.
    let p2p_no_rev = format!(
        "name = \"hash-rev\"\n\
         [weights]\n\
         magnet = \"magnet:?xt=urn:btmh:1220{v2}\"\n"
    );
    let parsed_no_rev = validate_recipe(&p2p_no_rev).expect("magnet without revision validates");
    assert_eq!(parsed_no_rev.pinned_magnets[0].revision, v2);
    assert!(parsed_no_rev.has_p2p_only_weights());

    // Malformed magnets, bad revisions, missing sources, and disallowed extra_magnets keys are rejected.
    let bad = [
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
        // Non-base32 char in 32-char v1 hash ('0' and '1' are not RFC 4648 base32).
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
    ];
    for recipe in bad {
        assert!(
            validate_recipe(&recipe).is_err(),
            "must reject invalid recipe:\n{recipe}"
        );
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
