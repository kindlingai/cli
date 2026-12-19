use std::path::{Path, PathBuf};

pub const BASE: &str = r#"name = "t"

[weights]
hf = "kindlingai/test@0123456789abcdef0123456789abcdef01234567"
"#;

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

pub const SPEECH_PINS: [&str; 3] = [ASR, TTS, VAD];
