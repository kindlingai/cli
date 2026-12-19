use kindling_core::recipe::validate_recipe;
use std::path::{Path, PathBuf};

pub const BASE: &str = r#"name = "t"

[weights]
hf = "kindlingai/test@0123456789abcdef0123456789abcdef01234567"
"#;

pub fn check(extra: &str) -> Result<(), String> {
    validate_recipe(&format!("{BASE}\n{extra}"))
        .map(|_| ())
        .map_err(|e| e.message)
}

const ASR: &str = "kindlingai/asr@1111111111111111111111111111111111111111";

const TTS: &str = "kindlingai/tts@2222222222222222222222222222222222222222";

const VAD: &str = "kindlingai/vad@3333333333333333333333333333333333333333";

pub fn collect(dir: &Path, out: &mut Vec<PathBuf>) {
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

pub const VALID_DRAFTS: &[&str] = &[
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

pub const UNSAFE_SERVE: &[&str] = &[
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

pub const UNSAFE_PATHS: &[&str] = &[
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

pub const UNSAFE_CONFIGS: &[&str] = &[
    "[lower]\nfavor = \"a/b\"\n",
    "[draft.lower]\nfavor = \"a/b\"\n",
    "[profile.alt.lower]\nfavor = \"a/b\"\n",
    "[weights.extra]\ndraft = \"a/b\"\n",
];

pub const VALID_WEIGHTS: &[&str] = &[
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

pub const UNSAFE_FILES: &[&str] = &[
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

pub const VALID_CLASSES: &[&str] = &[
    "[serve]\ntask = \"detect\"\nclasses = \"person,car,paper bag,wheelie bin\"\n",
    "[serve]\ntask = \"detect\"\nclasses = [\"person\", \"car\", \"paper bag\", \"wheelie bin\"]\n",
    "[weights.extra]\nclip = \"kindlingai/mobileclip2-b@0123456789abcdef0123456789abcdef01234567\"\n[serve]\ntask = \"detect\"\nclasses = \"person,dog\"\n",
    "[profile.custom.serve]\nclasses = [\"person\", \"bicycle\"]\n[profile.default]\nunset = [\"classes\"]\n",
];

pub const INVALID_CLASSES: &[&str] = &[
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

pub const UNSAFE_DRAFTS: &[&str] = &[
    "[draft]\nmodule = \"x\"\n",
    "[draft]\nlower = 1\n",
    "[draft.lower]\nshape = [[\"spec:draft_temp_cap\", 400]]\n",
    "[profile.alt.draft]\nscript = \"x\"\n",
    "[profile.alt.draft.lower]\nshape = [[\"spec:draft_temp_cap\", 400]]\n",
];

pub const VALID_FILTERS: &[&str] = &[
    "{ min_host_gib = 56.0 }",
    "{ min_host_gib = 56 }",
    "{ backend = \"cuda\", arch = \"sm_121*\", gpus = 6, min_vram_gib = 110, integrated = true }",
    "{ device = \"*PRO 6000*\", min_gpus = 2, max_gpus = 8, min_vram_gib = 48.0, max_vram_gib = 96.0 }",
    "{ backend = \"host\", gpus = 0 }",
    "{ min_gpus = 3, max_gpus = 3, gpus = 3 }",
];

pub const INVALID_FILTERS: &[&str] = &[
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

pub const AMBIGUOUS_FILTERS: &[(&str, &str)] = &[
    ("{ min_host_gib = 56 }", "{ min_host_gib = 88 }"),
    ("{ arch = \"sm_12*\" }", "{ arch = \"sm_121*\" }"),
    ("{ gpus = 6 }", "{ min_gpus = 6 }"),
    ("{ device = \"*5090*\" }", "{ device = \"*GeForce*\" }"),
];

pub const DISTINCT_FILTERS: &[(&str, &str)] = &[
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

pub const MATCHING_GLOBS: &[(&str, &str)] = &[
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

pub const UNMATCHED_GLOBS: &[(&str, &str)] = &[
    ("sm_120", "sm_121"),
    ("sm_121", "sm_121a"),
    ("sm_12", "sm_120"),
    ("sm_12*", "sm_89"),
    ("sm_*1", "sm_120"),
    ("*5090", "RTX 5090 D"),
    ("", "sm_120"),
    ("sm_120", ""),
];

pub const VALID_KV: &[&str] = &[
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

pub const INVALID_KV: &[&str] = &[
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

pub fn valid_live() -> Vec<String> {
    vec![
        format!("[weights.extra]\nasr = \"{ASR}\"\n[serve]\ntask = \"live\"\n"),
        format!(
            "[weights.extra]\nasr = \"{ASR}\"\ntts = \"{TTS}\"\nvad = \"{VAD}\"\n[serve]\ntask = \"live\"\n\
             asr_manifest = \"k4\"\nasr_batch = 2\nasr_priority = true\ntts_manifest = \"bit300\"\n\
             tts_slots = 2\ntts_context = 4096\nlive_tts_ahead_ms = 0\n"
        ),
        // The profile alone makes it live, not the base.
        format!(
            "[profile.talk.weights.extra]\nasr = \"{ASR}\"\n[profile.talk.serve]\ntask = \"live\"\nasr_batch = 2\n"
        ),
        // `unset` removes a TTS knob a profile doesn't need.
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
    ]
}

pub fn invalid_live() -> Vec<String> {
    let live =
        format!("[weights.extra]\nasr = \"{ASR}\"\ntts = \"{TTS}\"\n[serve]\ntask = \"live\"\n");
    vec![
        // Live without ASR, on the base or on a profile.
        "[serve]\ntask = \"live\"\n".to_string(),
        format!("[weights.extra]\ntts = \"{TTS}\"\n[serve]\ntask = \"live\"\n"),
        format!(
            "[weights.extra]\nasr = \"{ASR}\"\n[serve]\ntask = \"live\"\n[profile.p.weights.extra]\nvad = \"{VAD}\"\n\
             [profile.p]\nunset = [\"task\"]\n"
        ),
        "[profile.p.serve]\ntask = \"live\"\n".to_string(),
        // ASR/TTS models and live knobs on other tasks.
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
        // Model direct paths and `vad` stay out of `[serve]`.
        format!("{live}asr = \"{ASR}\"\n"),
        format!("{live}tts = \"{TTS}\"\n"),
        format!("{live}vad = \"{VAD}\"\n"),
    ]
}

pub fn invalid_magnets(v1_hex: &str) -> Vec<String> {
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

pub fn dual(rev: &str, rev_draft: &str, v2: &str, v1_hex: &str, v1_b32: &str) -> String {
    format!(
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
    )
}

pub fn p2p_only(v2: &str) -> String {
    format!(
        "name = \"glm-5.3-exlr8\"\n\
         [weights]\n\
         magnet = \"magnet:?xt=urn%3Abtmh%3A1220{v2}\"\n\
         revision = \"abc1234\"\n\
         [serve]\n\
         task = \"generate\"\n"
    )
}

pub fn p2p_no_rev(v2: &str) -> String {
    format!(
        "name = \"hash-rev\"\n\
         [weights]\n\
         magnet = \"magnet:?xt=urn:btmh:1220{v2}\"\n"
    )
}

pub fn talk_profile(default: bool, filtered: bool) -> String {
    let prefix = if default {
        "default_profile = \"talk\"\n"
    } else {
        ""
    };
    let chat = match (default, filtered) {
        (_, true) => "[profile.chat.filter]\nbackend = \"cuda\"\n",
        (true, false) => "[profile.chat]\nabout = \"plain\"\n",
        (false, false) => "[profile.chat]\n",
    };
    format!(
        "{prefix}{BASE}\n[profile.talk.weights.extra]\nasr = \"{ASR}\"\n[profile.talk.serve]\ntask = \"live\"\n{chat}"
    )
}
pub fn live_recipe() -> String {
    format!("{BASE}\n[weights.extra]\nasr = \"{ASR}\"\n[serve]\ntask = \"live\"\n")
}
pub fn speech_recipe() -> String {
    format!(
        "{BASE}\n[weights.extra]\nasr = \"{ASR}\"\ntts = \"{TTS}\"\nvad = \"{VAD}\"\n\
         [serve]\ntask = \"live\"\n\
         [profile.alt.weights.extra]\nasr = \"kindlingai/asr@4123456789abcdef0123456789abcdef01234567\"\n\
         tts = \"{TTS}\"\n"
    )
}
pub fn effort(value: &str, slots: Option<u64>) -> kindling_core::proto::InstanceKnobs {
    kindling_core::proto::InstanceKnobs {
        default_reasoning_effort: Some(value.into()),
        slots,
        ..Default::default()
    }
}
pub fn weights_file(value: &str) -> String {
    format!(
        "name = \"t\"\n[weights]\nhf = \"Ultralytics/YOLO26@070ac3c51435984d992ba92eb3f234daf4e4500d\"\nfile = {value}\n"
    )
}
pub fn engine_recipes() -> [String; 3] {
    let new_serve = engine_recipe("\n[serve]\nbrand_new = true\n");
    let new_extra = engine_recipe(
        "\n[weights.extra]\nnovel = \"kindlingai/x@0123456789abcdef0123456789abcdef01234567\"\n",
    );
    let released_only = engine_recipe("\n[serve]\nattic = true\n");

    [new_serve, new_extra, released_only]
}
fn engine_recipe(extra: &str) -> String {
    format!("{BASE}{extra}")
}
#[cfg(unix)]
pub fn engine_keys(bin: &Path, json: &str) {
    std::fs::write(bin, format!("#!/bin/sh\necho '{json}'\n")).unwrap();
    kindling_core::paths::set_mode(bin, 0o700).unwrap();
}
pub const RECIPE_KEYS: &str = r#"{"schema":1,"recipe":{"remote_allow":["brand_new"],"remote_checked":[],"remote_extra":["novel"]}}"#;
