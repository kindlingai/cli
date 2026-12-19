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

pub const ASR: &str = "kindlingai/asr@1111111111111111111111111111111111111111";

pub const TTS: &str = "kindlingai/tts@2222222222222222222222222222222222222222";

pub const VAD: &str = "kindlingai/vad@3333333333333333333333333333333333333333";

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
