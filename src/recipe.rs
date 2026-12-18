use crate::proto::{DesiredInstance, InstanceKnobs};
use std::collections::BTreeSet;
use std::fmt;

pub const MAX_RECIPE_BYTES: usize = 64 * 1024;

/// Proxy workload of a `[serve].task = "live"` recipe.
pub const LIVE_WORKLOAD: &str = "live";

/// Checks whether a workload / `[serve].task` identifier matches `^[a-z][a-z0-9_-]{0,31}$`.
pub fn is_valid_workload(s: &str) -> bool {
    let bytes = s.as_bytes();
    (1..=32).contains(&bytes.len())
        && bytes[0].is_ascii_lowercase()
        && bytes[1..]
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'))
}

const ALLOWED_TOP_LEVEL: &[&str] = &[
    "name",
    "about",
    "weights",
    "serve",
    "lower",
    "config",
    "draft",
    "default_profile",
    "profile",
];

const ALLOWED_WEIGHTS: &[&str] = &["hf", "extra", "width", "file"];

const ALLOWED_WEIGHTS_EXTRA: &[&str] = &[
    "asr",
    "tts",
    "draft",
    "vision_path",
    "codec_path",
    "vad",
    "diarizer",
    "clip",
    "dense_overlay",
];

// Safe fields of `tessera_recipe::Profile`.
// `names`, `module`, and `script` are strictly excluded because they accept local paths/WASM/scripts.
const ALLOWED_PROFILE: &[&str] = &[
    "about", "filter", "weights", "lower", "draft", "serve", "unset", "config",
];

const ALLOWED_PROFILE_FILTER: &[&str] = &[
    "backend",
    "arch",
    "device",
    "gpus",
    "min_gpus",
    "max_gpus",
    "min_vram_gib",
    "max_vram_gib",
    "min_host_gib",
    "integrated",
];

// Confirmed against tessera/frontend/serve/src/start.rs, task/*.rs,
// bundle/core/src/family.rs, and engine/ir/kv/src/spec.rs.
// - `vad` is excluded because it accepts local paths.
// - `draft` is restricted to literal "auto".
// - `vision_path` is restricted to literals "auto", "off", or "none".
// - `kv_store` is restricted to "off", "none", or in-memory tiers (see `is_safe_kv_store`).
// - `reads` is restricted to "cached", "direct", or "mmap".
// - `read_threads` is restricted to positive integers.
// - `attic`, `no_host_embed` and `allow_weight_streaming` are restricted to boolean values.
// - `bounded_kv` is restricted to Tessera bounded KV modes/budgets (see `is_valid_bounded_kv`).
// - `bounded_kv_prefix` is restricted to non-negative multiples of 64 up to `u32::MAX`.
// - `bounded_kv_bias_scale` is restricted to finite non-negative numbers.
// - `classes` is restricted to a non-empty safe string or non-empty array of safe strings.
const ALLOWED_SERVE: &[&str] = &[
    "task",
    "served_model_name",
    "manifest",
    "weight_dtype",
    "dtype",
    "head_dtype",
    "kv_dtype",
    "kv_cache_tokens",
    "kv_keep",
    "kv_system_after",
    "kv_store",
    "bounded_kv",
    "bounded_kv_bias_scale",
    "bounded_kv_prefix",
    "max_model_len",
    "slots",
    "max_batch_rows",
    "draft",
    "vision_path",
    "no_host_embed",
    "allow_weight_streaming",
    "attic",
    "reads",
    "read_threads",
    "mtp",
    "spec_len",
    "spec_adaptive",
    "reuse_prefix",
    "prefix_marks",
    "guided",
    "image_size",
    "classes",
    "voc_strides",
    "default_reasoning_effort",
    "default_thinking_budget",
    "sampling_defaults",
    "shape",
    "loop_guard",
    "layers",
    "require_fast_path",
    "require_favored",
    "moe",
    "sums",
    "sum_wire",
    "asr_manifest",
    "asr_batch",
    "asr_priority",
    "tts_manifest",
    "tts_slots",
    "tts_context",
    "live_tts_ahead_ms",
];

/// `[serve]` keys that only mean something for a live server, which always has an ASR model.
const LIVE_ASR_KNOBS: &[&str] = &["asr_manifest", "asr_batch", "asr_priority"];

/// `[serve]` keys that only mean something for a live server with a TTS model.
const LIVE_TTS_KNOBS: &[&str] = &[
    "tts_manifest",
    "tts_slots",
    "tts_context",
    "live_tts_ahead_ms",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecipeError {
    pub message: String,
}

impl RecipeError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for RecipeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for RecipeError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedRecipe {
    pub name: Option<String>,
    pub served_model_name: Option<String>,
    /// Unique `owner/name` Hugging Face repositories referenced by `[weights].{hf,extra}`
    /// and any `[profile.<name>.weights].{hf,extra}`.
    pub repos: Vec<String>,
    /// Unique `(owner/name, 40-hex revision)` pairs referenced by `[weights].{hf,extra}`
    /// and any `[profile.<name>.weights].{hf,extra}`.
    pub pinned_repos: Vec<(String, String)>,
    /// Names of the `[profile.<name>]` tables the recipe defines.
    pub profiles: Vec<String>,
    /// Profiles whose effective config (base overlaid by the profile) runs `task = "live"`.
    pub live_profiles: Vec<String>,
    /// Whether each config that can run when no profile is named is live: the default profile
    /// when the recipe has one and no profile filters, otherwise the base and every profile.
    unnamed_live: Vec<bool>,
}

impl ValidatedRecipe {
    /// Whether `profile`, or with `None` the config tesserax picks unprompted, runs a live
    /// server. A recipe whose candidates mix live and other tasks needs an explicit profile.
    pub fn live_for(&self, profile: Option<&str>) -> Result<bool, RecipeError> {
        if let Some(p) = profile {
            return Ok(self.live_profiles.iter().any(|n| n == p));
        }
        let live = self.unnamed_live.iter().filter(|l| **l).count();
        if live != 0 && live != self.unnamed_live.len() {
            return Err(RecipeError::new(
                "recipe mixes live and non-live profiles, choose one with `profile`",
            ));
        }
        Ok(live != 0)
    }

    /// Checks that the instance's `workload` says what `profile` really runs, and that a live
    /// recipe is not spread over a cluster. Returns whether the recipe runs live.
    pub fn check_workload(
        &self,
        workload: &str,
        profile: Option<&str>,
        clustered: bool,
    ) -> Result<bool, RecipeError> {
        let live = self.live_for(profile)?;
        if live != (workload == LIVE_WORKLOAD) {
            return Err(RecipeError::new(format!(
                "workload `{workload}` does not match a recipe that {} a live server",
                if live { "runs" } else { "does not run" }
            )));
        }
        if live && clustered {
            return Err(RecipeError::new(
                "a live recipe runs on one node, not a cluster",
            ));
        }
        Ok(live)
    }
}

/// Checks `^[A-Za-z0-9][A-Za-z0-9._-]*/[A-Za-z0-9][A-Za-z0-9._-]*@[0-9a-f]{40}$`
/// and returns `(owner/name, revision)` on success.
pub fn parse_pinned_hf_parts(spec: &str) -> Option<(&str, &str)> {
    let (repo, commit) = spec.split_once('@')?;
    if commit.len() != 40
        || !commit
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return None;
    }
    let (owner, name) = repo.split_once('/')?;
    if name.contains('/') {
        return None;
    }
    if !is_hf_segment(owner) || !is_hf_segment(name) {
        return None;
    }
    Some((repo, commit))
}

/// Checks `^[A-Za-z0-9][A-Za-z0-9._-]*/[A-Za-z0-9][A-Za-z0-9._-]*@[0-9a-f]{40}$`
/// and returns the `owner/name` prefix on success.
pub fn parse_pinned_hf(spec: &str) -> Option<&str> {
    parse_pinned_hf_parts(spec).map(|(repo, _)| repo)
}

fn is_hf_segment(seg: &str) -> bool {
    let mut bytes = seg.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    if !first.is_ascii_alphanumeric() {
        return false;
    }
    bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// Checks a `[config]` direct child key: `<seg>` or `<seg>/<seg>`,
/// where each `<seg>` matches `^[A-Za-z0-9][A-Za-z0-9._-]*$`.
pub fn is_valid_config_file_key(key: &str) -> bool {
    match key.split_once('/') {
        None => is_hf_segment(key),
        Some((dir, file)) => !file.contains('/') && is_hf_segment(dir) && is_hf_segment(file),
    }
}

pub fn is_valid_safe_string(s: &str) -> bool {
    if s.contains('/') || s.contains('\\') || s.contains('\0') {
        return false;
    }
    if s.starts_with('~') || s.starts_with('.') {
        return false;
    }
    true
}

/// Checks a `/`-separated path that stays inside its base directory: every segment is
/// non-empty and starts with neither `.` nor `~`, and the string has no `\\`, NUL or `:`.
pub fn is_valid_relative_path(s: &str) -> bool {
    !s.contains(['\\', '\0', ':'])
        && s.split('/')
            .all(|seg| !seg.is_empty() && !seg.starts_with(['.', '~']))
}

/// Checks `N`, `N.N` followed by `M`, `G` or `T`, where the number is positive.
fn is_kv_size(s: &str) -> bool {
    let Some(num) = s.strip_suffix(['M', 'G', 'T']) else {
        return false;
    };
    let (int, frac) = num.split_once('.').unwrap_or((num, "0"));
    [int, frac]
        .iter()
        .all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
        && num.bytes().any(|b| matches!(b, b'1'..=b'9'))
}

/// Accepts `off`, `none`, or `;`-separated host-memory tiers: `ram:` or `mem:` with
/// `size` (required), `keep`, `name`, `cache`, `spare_ram_cache`, `spare_ram_floor`,
/// and `cache:<name>,kind=spare_ram[,floor=<size>]` definitions. `ssd:`, `remote:`,
/// `@file` and tier options that name hosts or groups are rejected.
fn is_safe_kv_store(spec: &str) -> bool {
    if matches!(spec, "off" | "none") {
        return true;
    }
    let mut any = false;
    for entry in spec.split(';').map(str::trim).filter(|e| !e.is_empty()) {
        any = true;
        let mut parts = entry.split(',').map(str::trim);
        let head = parts.next().unwrap_or_default();
        let cache = head.strip_prefix("cache:");
        if cache.is_none() && !matches!(head, "ram:" | "mem:") {
            return false;
        }
        if cache.is_some_and(|name| !is_hf_segment(name)) {
            return false;
        }
        let (mut sized, mut spare) = (false, false);
        for opt in parts.filter(|o| !o.is_empty()) {
            let Some((k, v)) = opt.split_once('=') else {
                return false;
            };
            let (k, v) = (k.trim(), v.trim());
            let ok = match (cache.is_some(), k) {
                (false, "size") => {
                    sized = true;
                    is_kv_size(v)
                }
                (false, "keep") => matches!(v, "system" | "sessions" | "all"),
                (false, "name" | "cache") => is_hf_segment(v),
                (false, "spare_ram_cache") => matches!(v, "on" | "off" | "true" | "false"),
                (false, "spare_ram_floor") | (true, "floor") => is_kv_size(v),
                (true, "kind") => {
                    spare = v == "spare_ram";
                    spare
                }
                _ => false,
            };
            if !ok {
                return false;
            }
        }
        if !(if cache.is_some() { spare } else { sized }) {
            return false;
        }
    }
    any
}

/// Checks `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`.
pub fn is_valid_model_name(name: &str) -> bool {
    if name.is_empty() || name.len() > 64 {
        return false;
    }
    is_hf_segment(name)
}

/// Checks `^(ep|tp|ep\+[1-9][0-9]*|tp[1-9][0-9]*)$`.
pub fn is_valid_moe(val: &str) -> bool {
    if val == "ep" || val == "tp" {
        return true;
    }
    let digits = if let Some(rest) = val.strip_prefix("ep+") {
        rest
    } else if let Some(rest) = val.strip_prefix("tp") {
        rest
    } else {
        return false;
    };
    let mut bytes = digits.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    matches!(first, b'1'..=b'9') && bytes.all(|b| b.is_ascii_digit())
}

/// Mirrors `tessera/frontend/serve/src/task/bounded/mod.rs::parse`:
/// `off`, `none`, `full`, `code`, or `merge|streaming|stream` with optional `:S,M,W,H`
/// where each dimension is a non-negative base-10 integer <= `u32::MAX`, a multiple of 64,
/// their sum fits in `u32`, `S`, `W`, `H` are non-zero, and `M` is non-zero for `merge`.
fn is_valid_bounded_kv(spec: &str) -> bool {
    let spec = spec.trim();
    if matches!(spec, "off" | "none" | "full") {
        return true;
    }
    let (mode, budget) = match spec.split_once(':') {
        Some((mode, dims)) => (mode.trim(), Some(dims)),
        None => (spec, None),
    };
    match mode {
        "code" => return budget.is_none(),
        "merge" | "streaming" | "stream" => {}
        _ => return false,
    }
    let Some(dims) = budget else {
        return true;
    };
    let mut parts = dims.split(',').map(str::trim);
    let mut vals = [0u64; 4];
    for slot in &mut vals {
        let Some(raw) = parts.next() else {
            return false;
        };
        if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
            return false;
        }
        let Ok(n) = raw.parse::<u32>() else {
            return false;
        };
        if !n.is_multiple_of(64) {
            return false;
        }
        *slot = u64::from(n);
    }
    if parts.next().is_some() {
        return false;
    }
    let [sinks, merged, window, slack] = vals;
    if sinks + merged + window + slack > u64::from(u32::MAX) {
        return false;
    }
    if sinks == 0 || window == 0 || slack == 0 {
        return false;
    }
    if mode == "merge" && merged == 0 {
        return false;
    }
    true
}

/// Checks `^[a-z0-9]{12}$`.
pub fn is_valid_instance_id(id: &str) -> bool {
    id.len() == 12 && id.bytes().all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9'))
}

fn validate_about(val: &toml::Value, ctx: &str) -> Result<(), RecipeError> {
    let s = val
        .as_str()
        .ok_or_else(|| RecipeError::new(format!("{ctx} must be a string")))?;
    if s.contains('\0') {
        return Err(RecipeError::new(format!("{ctx} must not contain NUL")));
    }
    Ok(())
}

fn validate_weights_table(
    weights: &toml::Table,
    ctx: &str,
    require_hf: bool,
    repos: &mut BTreeSet<String>,
    pinned_repos: &mut BTreeSet<(String, String)>,
) -> Result<(), RecipeError> {
    for key in weights.keys() {
        if !ALLOWED_WEIGHTS.contains(&key.as_str()) {
            return Err(RecipeError::new(format!("disallowed key `{ctx}.{key}`")));
        }
    }

    match weights.get("hf") {
        Some(hf_val) => {
            let hf = hf_val
                .as_str()
                .ok_or_else(|| RecipeError::new(format!("`{ctx}.hf` must be a string")))?;
            let (repo, rev) = parse_pinned_hf_parts(hf).ok_or_else(|| {
                RecipeError::new(format!(
                    "`{ctx}.hf` must match `owner/name@<40-hex-commit>`"
                ))
            })?;
            repos.insert(repo.to_string());
            pinned_repos.insert((repo.to_string(), rev.to_string()));
        }
        None if require_hf => {
            return Err(RecipeError::new(format!(
                "missing required string `{ctx}.hf`"
            )));
        }
        None => {}
    }

    if let Some(extra_val) = weights.get("extra") {
        let extra = extra_val
            .as_table()
            .ok_or_else(|| RecipeError::new(format!("`{ctx}.extra` must be a table")))?;
        for (k, v) in extra {
            if !ALLOWED_WEIGHTS_EXTRA.contains(&k.as_str()) {
                return Err(RecipeError::new(format!(
                    "disallowed key `{ctx}.extra.{k}`"
                )));
            }
            let spec = v
                .as_str()
                .ok_or_else(|| RecipeError::new(format!("`{ctx}.extra.{k}` must be a string")))?;
            let (repo, rev) = parse_pinned_hf_parts(spec).ok_or_else(|| {
                RecipeError::new(format!(
                    "`{ctx}.extra.{k}` must match `owner/name@<40-hex-commit>`"
                ))
            })?;
            repos.insert(repo.to_string());
            pinned_repos.insert((repo.to_string(), rev.to_string()));
        }
    }

    if let Some(file_val) = weights.get("file") {
        let file = file_val
            .as_str()
            .ok_or_else(|| RecipeError::new(format!("`{ctx}.file` must be a string")))?;
        if !is_valid_relative_path(file) {
            return Err(RecipeError::new(format!(
                "`{ctx}.file` must be a safe relative path inside the weights repo"
            )));
        }
    }

    for (wk, wv) in weights {
        if wk == "hf" || wk == "extra" || wk == "file" {
            continue;
        }
        check_strings_recursive(wv, &format!("{ctx}.{wk}"), false)?;
    }

    Ok(())
}

fn validate_serve_table(serve: &toml::Table, ctx: &str) -> Result<Option<String>, RecipeError> {
    let mut served_model_name = None;
    for (k, v) in serve {
        if !ALLOWED_SERVE.contains(&k.as_str()) {
            return Err(RecipeError::new(format!("disallowed key `{ctx}.{k}`")));
        }
        match k.as_str() {
            "draft" => match v.as_str() {
                Some("auto") => {}
                _ => {
                    return Err(RecipeError::new(format!(
                        "`{ctx}.draft` may only be the literal string \"auto\""
                    )));
                }
            },
            "vision_path" => match v.as_str() {
                Some("auto" | "off" | "none") => {}
                _ => {
                    return Err(RecipeError::new(format!(
                        "`{ctx}.vision_path` may only be \"auto\", \"off\", or \"none\""
                    )));
                }
            },
            "kv_store" => match v.as_str() {
                Some(s) if is_safe_kv_store(s) => {}
                _ => {
                    return Err(RecipeError::new(format!(
                        "`{ctx}.kv_store` may only be \"off\", \"none\", or `ram:`/`mem:` tiers with `size=<N>M|G|T`"
                    )));
                }
            },
            "bounded_kv" => match v.as_str() {
                Some(s) if is_valid_bounded_kv(s) => {}
                _ => {
                    return Err(RecipeError::new(format!(
                        "`{ctx}.bounded_kv` must be \"off\", \"none\", \"full\", \"code\", or \"merge\"/\"streaming\"/\"stream\" with optional `:S,M,W,H` (multiples of 64)"
                    )));
                }
            },
            "bounded_kv_prefix" => {
                if !v
                    .as_integer()
                    .is_some_and(|n| (0..=i64::from(u32::MAX)).contains(&n) && n % 64 == 0)
                {
                    return Err(RecipeError::new(format!(
                        "`{ctx}.bounded_kv_prefix` must be a non-negative multiple of 64 up to {}",
                        u32::MAX
                    )));
                }
            }
            "bounded_kv_bias_scale" => {
                let ok = match v {
                    toml::Value::Integer(n) => *n >= 0 && (*n as f32).is_finite(),
                    toml::Value::Float(f) => f.is_finite() && *f >= 0.0 && (*f as f32).is_finite(),
                    _ => false,
                };
                if !ok {
                    return Err(RecipeError::new(format!(
                        "`{ctx}.bounded_kv_bias_scale` must be a finite non-negative number"
                    )));
                }
            }
            "reads" => match v.as_str() {
                Some("cached" | "direct" | "mmap") => {}
                _ => {
                    return Err(RecipeError::new(format!(
                        "`{ctx}.reads` may only be \"cached\", \"direct\", or \"mmap\""
                    )));
                }
            },
            "read_threads" => {
                if !v.as_integer().is_some_and(|n| n > 0) {
                    return Err(RecipeError::new(format!(
                        "`{ctx}.read_threads` must be a positive integer"
                    )));
                }
            }
            "attic" | "no_host_embed" | "allow_weight_streaming" | "asr_priority" => {
                if !v.is_bool() {
                    return Err(RecipeError::new(format!("`{ctx}.{k}` must be a boolean")));
                }
            }
            "asr_manifest" | "tts_manifest" => {
                if !v.as_str().is_some_and(is_valid_model_name) {
                    return Err(RecipeError::new(format!(
                        "`{ctx}.{k}` must match `^[A-Za-z0-9][A-Za-z0-9._-]{{0,63}}$`"
                    )));
                }
            }
            "asr_batch" | "tts_slots" | "tts_context" => {
                if !v
                    .as_integer()
                    .is_some_and(|n| (1..=i64::from(u32::MAX)).contains(&n))
                {
                    return Err(RecipeError::new(format!(
                        "`{ctx}.{k}` must be an integer from 1 to {}",
                        u32::MAX
                    )));
                }
            }
            "live_tts_ahead_ms" => {
                if !v
                    .as_integer()
                    .is_some_and(|n| (0..=i64::from(u32::MAX)).contains(&n))
                {
                    return Err(RecipeError::new(format!(
                        "`{ctx}.live_tts_ahead_ms` must be an integer from 0 to {}",
                        u32::MAX
                    )));
                }
            }
            "moe" => match v.as_str() {
                Some(s) if is_valid_moe(s) => {}
                _ => {
                    return Err(RecipeError::new(format!(
                        "`{ctx}.moe` must match `^(ep|tp|ep\\+[1-9][0-9]*|tp[1-9][0-9]*)$`"
                    )));
                }
            },
            "sums" => match v.as_str() {
                Some("auto" | "host" | "grid" | "arx" | "p2p" | "whole") => {}
                _ => {
                    return Err(RecipeError::new(format!(
                        "`{ctx}.sums` may only be \"auto\", \"host\", \"grid\", \"arx\", \"p2p\", or \"whole\""
                    )));
                }
            },
            "sum_wire" => match v.as_str() {
                Some("f32" | "bf16" | "f16" | "fp8") => {}
                _ => {
                    return Err(RecipeError::new(format!(
                        "`{ctx}.sum_wire` may only be \"f32\", \"bf16\", \"f16\", or \"fp8\""
                    )));
                }
            },
            "served_model_name" => {
                let s = v.as_str().ok_or_else(|| {
                    RecipeError::new(format!("`{ctx}.served_model_name` must be a string"))
                })?;
                served_model_name = Some(s.to_string());
            }
            "classes" => match v {
                toml::Value::String(s) if s.split(',').any(|p| !p.trim().is_empty()) => {}
                toml::Value::Array(items)
                    if !items.is_empty()
                        && items
                            .iter()
                            .all(|item| item.as_str().is_some_and(|s| !s.trim().is_empty())) => {}
                _ => {
                    return Err(RecipeError::new(format!(
                        "`{ctx}.classes` must be a non-empty class list string or non-empty array of non-empty strings"
                    )));
                }
            },
            _ => {}
        }
        check_strings_recursive(v, &format!("{ctx}.{k}"), false)?;
    }
    Ok(served_model_name)
}

/// `[serve]` and `[weights.extra]` as tesserax resolves them for `profile`: the profile's extras
/// override the base per key, then its `unset` keys leave `[serve]`, then its `[serve]` is applied.
/// Expects a recipe whose tables already passed validation.
fn effective_tables(root: &toml::Table, profile: Option<&str>) -> (toml::Table, toml::Table) {
    let table = |v: Option<&toml::Value>| v.and_then(|v| v.as_table()).cloned().unwrap_or_default();
    let mut serve = table(root.get("serve"));
    let mut extra = table(root.get("weights").and_then(|w| w.get("extra")));
    let Some(prof) = profile.and_then(|p| root.get("profile")?.get(p)) else {
        return (serve, extra);
    };
    extra.extend(table(prof.get("weights").and_then(|w| w.get("extra"))));
    for key in prof
        .get("unset")
        .and_then(|u| u.as_array())
        .into_iter()
        .flatten()
    {
        if let Some(key) = key.as_str() {
            serve.remove(key);
            serve.remove(&key.replace('-', "_"));
        }
    }
    serve.extend(table(prof.get("serve")));
    (serve, extra)
}

/// The `[serve].task` that applies for `profile`, after the profile overlay and `unset`.
pub fn effective_task(root: &toml::Table, profile: Option<&str>) -> Option<String> {
    let (serve, _) = effective_tables(root, profile);
    serve.get("task")?.as_str().map(str::to_string)
}

/// Live needs an ASR model and takes TTS knobs only with a TTS model. Live-only models and
/// knobs on any other task are refused so that a typo cannot silently drop them. Returns
/// whether the effective config is live.
fn check_live(serve: &toml::Table, extra: &toml::Table, ctx: &str) -> Result<bool, RecipeError> {
    let live = serve.get("task").and_then(|t| t.as_str()) == Some("live");
    if !live {
        if let Some(k) = ["asr", "tts"].iter().find(|k| extra.contains_key(**k)) {
            return Err(RecipeError::new(format!(
                "{ctx} sets `[weights.extra].{k}` without `[serve].task = \"live\"`"
            )));
        }
        if let Some(k) = LIVE_ASR_KNOBS
            .iter()
            .chain(LIVE_TTS_KNOBS)
            .find(|k| serve.contains_key(**k))
        {
            return Err(RecipeError::new(format!(
                "{ctx} sets `[serve].{k}` without `[serve].task = \"live\"`"
            )));
        }
        return Ok(false);
    }
    if !extra.contains_key("asr") {
        return Err(RecipeError::new(format!(
            "{ctx} runs `task = \"live\"` and needs `[weights.extra].asr`"
        )));
    }
    if !extra.contains_key("tts") {
        // `voc_strides` and `codec_path` also serve the `speech` task, so only live ties them to `tts`.
        let serve_knob = LIVE_TTS_KNOBS
            .iter()
            .chain(&["voc_strides"])
            .find(|k| serve.contains_key(**k));
        if let Some(k) = serve_knob {
            return Err(RecipeError::new(format!(
                "{ctx} sets `[serve].{k}` without `[weights.extra].tts`"
            )));
        }
        if extra.contains_key("codec_path") {
            return Err(RecipeError::new(format!(
                "{ctx} sets `[weights.extra].codec_path` without `[weights.extra].tts`"
            )));
        }
    }
    Ok(true)
}

fn validate_config_table(config: &toml::Table, ctx: &str) -> Result<(), RecipeError> {
    for (k, v) in config {
        if !is_valid_config_file_key(k) {
            return Err(RecipeError::new(format!(
                "config key `{k}` at `{ctx}` must be a 1- or 2-segment safe identifier"
            )));
        }
        check_strings_recursive(v, &format!("{ctx}.{k}"), true)?;
    }
    Ok(())
}

/// `[draft]` and `[profile.<name>.draft]` only carry a `lower` table. Knobs under
/// `spec:` belong on the target's `[lower]`, so they are rejected here.
fn validate_draft_table(draft: &toml::Table, ctx: &str) -> Result<(), RecipeError> {
    for (k, v) in draft {
        if k != "lower" {
            return Err(RecipeError::new(format!("disallowed key `{ctx}.{k}`")));
        }
        let lower = v
            .as_table()
            .ok_or_else(|| RecipeError::new(format!("`{ctx}.lower` must be a table")))?;
        check_strings_recursive(v, &format!("{ctx}.lower"), false)?;
        let spec_knob = lower
            .get("shape")
            .and_then(|s| s.as_array())
            .into_iter()
            .flatten()
            .filter_map(|entry| entry.as_array()?.first()?.as_str())
            .any(|knob| knob.starts_with("spec:"));
        if spec_knob {
            return Err(RecipeError::new(format!(
                "`{ctx}.lower.shape` must not set `spec:` knobs; put them in `[lower]`"
            )));
        }
    }
    Ok(())
}

/// Mirrors Tessera's `Filter`, which rejects unknown keys and mistyped values at boot, so a
/// bad profile fails here instead of on a user's machine.
fn validate_profile_filter(filter: &toml::Table, ctx: &str) -> Result<(), RecipeError> {
    for (k, v) in filter {
        if !ALLOWED_PROFILE_FILTER.contains(&k.as_str()) {
            return Err(RecipeError::new(format!("disallowed key `{ctx}.{k}`")));
        }
        check_strings_recursive(v, &format!("{ctx}.{k}"), false)?;
        let ok = match k.as_str() {
            "backend" | "arch" | "device" => v.as_str().is_some_and(|s| !s.trim().is_empty()),
            "gpus" | "min_gpus" | "max_gpus" => filter_count(v).is_some(),
            "integrated" => v.is_bool(),
            _ => filter_gib(v).is_some(),
        };
        if !ok {
            let want = match k.as_str() {
                "backend" | "arch" | "device" => "a non-empty string",
                "gpus" | "min_gpus" | "max_gpus" => "a non-negative integer",
                "integrated" => "a boolean",
                _ => "a non-negative number",
            };
            return Err(RecipeError::new(format!("`{ctx}.{k}` must be {want}")));
        }
    }
    // A bound pair that no host can satisfy would silently never select the profile.
    let count = |k: &str| filter.get(k).and_then(filter_count);
    let gib = |k: &str| filter.get(k).and_then(filter_gib);
    let inverted = |lo: Option<f64>, hi: Option<f64>| lo.zip(hi).is_some_and(|(lo, hi)| lo > hi);
    let n = |k: &str| count(k).map(f64::from);
    if inverted(n("min_gpus"), n("max_gpus"))
        || inverted(n("min_gpus"), n("gpus"))
        || inverted(n("gpus"), n("max_gpus"))
        || inverted(gib("min_vram_gib"), gib("max_vram_gib"))
    {
        return Err(RecipeError::new(format!(
            "`{ctx}` has a minimum above its maximum, so no host can match it"
        )));
    }
    Ok(())
}

fn filter_count(v: &toml::Value) -> Option<u32> {
    v.as_integer().and_then(|n| u32::try_from(n).ok())
}

fn filter_gib(v: &toml::Value) -> Option<f64> {
    let n = match v {
        toml::Value::Integer(n) => *n as f64,
        toml::Value::Float(f) => *f,
        _ => return None,
    };
    (n.is_finite() && n >= 0.0).then_some(n)
}

/// Case-insensitive match where `*` stands for any run of characters. Tessera applies the same
/// rule to profile `arch`/`device` filters and to a recipe's `tessera.arch`.
pub fn glob_match(pattern: &str, text: &str) -> bool {
    let p = pattern.as_bytes();
    let t = text.as_bytes();
    let (mut pi, mut ti) = (0, 0);
    let mut star: Option<(usize, usize)> = None;
    while ti < t.len() {
        if pi < p.len() && p[pi].eq_ignore_ascii_case(&t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == b'*' {
            star = Some((pi, ti));
            pi += 1;
        } else if let Some((sp, st)) = star {
            pi = sp + 1;
            ti = st + 1;
            star = Some((sp, st + 1));
        } else {
            return false;
        }
    }
    p[pi..].iter().all(|&b| b == b'*')
}

/// Tessera ranks matching profiles by filter specificity and refuses to pick between ties.
/// Flags two filtered profiles that rank equally and can match one host, which would make
/// every such host fail to boot until the user passes `--profile`.
fn check_filter_ties(profiles: &toml::Table) -> Result<(), RecipeError> {
    let filters: Vec<(&String, &toml::Table)> = profiles
        .iter()
        .filter_map(|(name, p)| Some((name, p.get("filter")?.as_table()?)))
        .filter(|(_, f)| !f.is_empty())
        .collect();
    for (i, (a_name, a)) in filters.iter().enumerate() {
        for (b_name, b) in &filters[i + 1..] {
            if filter_rank(a) == filter_rank(b) && filters_overlap(a, b) {
                return Err(RecipeError::new(format!(
                    "profiles `{a_name}` and `{b_name}` can both match one host with equal specificity"
                )));
            }
        }
    }
    Ok(())
}

/// Tessera's tie-break key: constrained fields, required GPU count, minimum VRAM in MiB.
fn filter_rank(f: &toml::Table) -> (usize, u32, u64) {
    let get = |k: &str| f.get(k).and_then(filter_count);
    let vram_mib = f
        .get("min_vram_gib")
        .and_then(filter_gib)
        .map_or(0, |g| (g * 1024.0).round() as u64);
    (
        f.len(),
        get("gpus").or(get("min_gpus")).unwrap_or(0),
        vram_mib,
    )
}

fn filters_overlap(a: &toml::Table, b: &toml::Table) -> bool {
    let text = |f: &toml::Table, k: &str| {
        f.get(k)
            .and_then(|v| v.as_str())
            .map(str::to_ascii_lowercase)
    };
    let num = |f: &toml::Table, k: &str| f.get(k).and_then(filter_gib);
    // Closed interval a host value must fall in for one filter; `gpus` pins both ends.
    let span = |f: &toml::Table, exact: Option<&str>, lo: &str, hi: &str| {
        let pin = exact.and_then(|k| num(f, k));
        (
            pin.into_iter().chain(num(f, lo)).fold(0.0, f64::max),
            pin.into_iter()
                .chain(num(f, hi))
                .fold(f64::INFINITY, f64::min),
        )
    };
    let meet = |x: (f64, f64), y: (f64, f64)| x.0.max(y.0) <= x.1.min(y.1);
    for k in ["backend", "arch", "device"] {
        if let (Some(x), Some(y)) = (text(a, k), text(b, k))
            && (k == "backend" && x != y || k != "backend" && !globs_may_overlap(&x, &y))
        {
            return false;
        }
    }
    if let (Some(x), Some(y)) = (a.get("integrated"), b.get("integrated"))
        && x != y
    {
        return false;
    }
    meet(
        span(a, Some("gpus"), "min_gpus", "max_gpus"),
        span(b, Some("gpus"), "min_gpus", "max_gpus"),
    ) && meet(
        span(a, None, "min_vram_gib", "max_vram_gib"),
        span(b, None, "min_vram_gib", "max_vram_gib"),
    )
}

/// With a wildcard on each side, the middle can contain both patterns' interior literals.
fn globs_may_overlap(a: &str, b: &str) -> bool {
    let prefix = |s: &str| s.split('*').next().unwrap_or("").len();
    let (pa, pb) = (&a[..prefix(a)], &b[..prefix(b)]);
    if !pa.starts_with(pb) && !pb.starts_with(pa) {
        return false;
    }
    match (a.contains('*'), b.contains('*')) {
        (false, false) => a == b,
        (false, true) => glob_match(b, a),
        (true, false) => glob_match(a, b),
        (true, true) => {
            let sa = a.rsplit('*').next().unwrap();
            let sb = b.rsplit('*').next().unwrap();
            sa.ends_with(sb) || sb.ends_with(sa)
        }
    }
}

fn validate_profiles_table(
    profiles: &toml::Table,
    default_profile: Option<&str>,
    repos: &mut BTreeSet<String>,
    pinned_repos: &mut BTreeSet<(String, String)>,
) -> Result<Option<String>, RecipeError> {
    let mut default_served_model_name = None;
    for (profile_name, profile_val) in profiles {
        if !is_hf_segment(profile_name) {
            return Err(RecipeError::new(format!(
                "invalid profile name `{profile_name}`"
            )));
        }
        let ctx = format!("[profile.{profile_name}]");
        let prof = profile_val
            .as_table()
            .ok_or_else(|| RecipeError::new(format!("`{ctx}` must be a table")))?;
        for (pk, pv) in prof {
            if !ALLOWED_PROFILE.contains(&pk.as_str()) {
                return Err(RecipeError::new(format!("disallowed key `{ctx}.{pk}`")));
            }
            match pk.as_str() {
                "about" => validate_about(pv, &format!("`{ctx}.about`"))?,
                "filter" => {
                    let filter = pv.as_table().ok_or_else(|| {
                        RecipeError::new(format!("`{ctx}.filter` must be a table"))
                    })?;
                    validate_profile_filter(filter, &format!("[profile.{profile_name}.filter]"))?;
                }
                "weights" => {
                    let weights = pv.as_table().ok_or_else(|| {
                        RecipeError::new(format!("`{ctx}.weights` must be a table"))
                    })?;
                    validate_weights_table(
                        weights,
                        &format!("[profile.{profile_name}.weights]"),
                        false,
                        repos,
                        pinned_repos,
                    )?;
                }
                "lower" => {
                    if !pv.is_table() {
                        return Err(RecipeError::new(format!("`{ctx}.lower` must be a table")));
                    }
                    check_strings_recursive(pv, &format!("profile.{profile_name}.lower"), false)?;
                }
                "draft" => {
                    let draft = pv.as_table().ok_or_else(|| {
                        RecipeError::new(format!("`{ctx}.draft` must be a table"))
                    })?;
                    validate_draft_table(draft, &format!("[profile.{profile_name}.draft]"))?;
                }
                "serve" => {
                    let serve = pv.as_table().ok_or_else(|| {
                        RecipeError::new(format!("`{ctx}.serve` must be a table"))
                    })?;
                    let name =
                        validate_serve_table(serve, &format!("[profile.{profile_name}.serve]"))?;
                    if default_profile == Some(profile_name.as_str()) && name.is_some() {
                        default_served_model_name = name;
                    }
                }
                "unset" => {
                    let items = pv.as_array().ok_or_else(|| {
                        RecipeError::new(format!("`{ctx}.unset` must be an array"))
                    })?;
                    for (idx, item) in items.iter().enumerate() {
                        let s = item.as_str().ok_or_else(|| {
                            RecipeError::new(format!("`{ctx}.unset[{idx}]` must be a string"))
                        })?;
                        if !is_valid_safe_string(s) {
                            return Err(RecipeError::new(format!(
                                "`{ctx}.unset[{idx}]` contains forbidden characters"
                            )));
                        }
                        let normalized = s.replace('-', "_");
                        if !ALLOWED_SERVE.contains(&normalized.as_str()) {
                            return Err(RecipeError::new(format!(
                                "disallowed serve key `{s}` in `{ctx}.unset[{idx}]`"
                            )));
                        }
                    }
                }
                "config" => {
                    let config = pv.as_table().ok_or_else(|| {
                        RecipeError::new(format!("`{ctx}.config` must be a table"))
                    })?;
                    validate_config_table(config, &format!("[profile.{profile_name}.config]"))?;
                }
                _ => unreachable!("checked against ALLOWED_PROFILE"),
            }
        }
    }
    Ok(default_served_model_name)
}

pub fn validate_recipe(toml_text: &str) -> Result<ValidatedRecipe, RecipeError> {
    if toml_text.len() > MAX_RECIPE_BYTES {
        return Err(RecipeError::new(format!(
            "recipe exceeds maximum size of {} bytes (got {} bytes)",
            MAX_RECIPE_BYTES,
            toml_text.len()
        )));
    }

    let table: toml::Table =
        toml::from_str(toml_text).map_err(|e| RecipeError::new(format!("invalid TOML: {e}")))?;

    for key in table.keys() {
        if !ALLOWED_TOP_LEVEL.contains(&key.as_str()) {
            return Err(RecipeError::new(format!(
                "disallowed top-level key `{key}`"
            )));
        }
    }

    let name = match table.get("name") {
        Some(v @ toml::Value::String(s)) => {
            check_strings_recursive(v, "name", false)?;
            Some(s.clone())
        }
        Some(_) => {
            return Err(RecipeError::new("top-level `name` must be a string"));
        }
        None => None,
    };

    if let Some(about) = table.get("about") {
        validate_about(about, "top-level `about`")?;
    }

    let default_profile = match table.get("default_profile") {
        Some(toml::Value::String(s)) => {
            if !is_hf_segment(s) {
                return Err(RecipeError::new(format!("invalid `default_profile` `{s}`")));
            }
            Some(s.as_str())
        }
        Some(_) => {
            return Err(RecipeError::new(
                "top-level `default_profile` must be a string",
            ));
        }
        None => None,
    };

    let weights = table
        .get("weights")
        .and_then(|v| v.as_table())
        .ok_or_else(|| RecipeError::new("missing required `[weights]` table"))?;

    let mut repos = BTreeSet::new();
    let mut pinned_repos = BTreeSet::new();
    validate_weights_table(weights, "[weights]", true, &mut repos, &mut pinned_repos)?;

    let mut served_model_name = None;
    if let Some(serve_val) = table.get("serve") {
        let serve = serve_val
            .as_table()
            .ok_or_else(|| RecipeError::new("`[serve]` must be a table"))?;
        served_model_name = validate_serve_table(serve, "[serve]")?;
    }

    if let Some(lower) = table.get("lower") {
        if !lower.is_table() {
            return Err(RecipeError::new("`[lower]` must be a table"));
        }
        check_strings_recursive(lower, "lower", false)?;
    }

    if let Some(draft_val) = table.get("draft") {
        let draft = draft_val
            .as_table()
            .ok_or_else(|| RecipeError::new("`[draft]` must be a table"))?;
        validate_draft_table(draft, "[draft]")?;
    }

    if let Some(config_val) = table.get("config") {
        let config = config_val
            .as_table()
            .ok_or_else(|| RecipeError::new("`[config]` must be a table"))?;
        validate_config_table(config, "[config]")?;
    }

    if let Some(profiles_val) = table.get("profile") {
        let profiles = profiles_val
            .as_table()
            .ok_or_else(|| RecipeError::new("`[profile]` must be a table"))?;
        if let Some(dp) = default_profile
            && !profiles.contains_key(dp)
        {
            return Err(RecipeError::new(format!(
                "`default_profile` `{dp}` does not match any defined `[profile.<name>]`"
            )));
        }
        if let Some(profile_served) =
            validate_profiles_table(profiles, default_profile, &mut repos, &mut pinned_repos)?
        {
            served_model_name = Some(profile_served);
        }
        check_filter_ties(profiles)?;
    } else if let Some(dp) = default_profile {
        return Err(RecipeError::new(format!(
            "`default_profile` `{dp}` requires a `[profile.{dp}]` table"
        )));
    }

    let profiles: Vec<String> = table
        .get("profile")
        .and_then(|v| v.as_table())
        .map(|p| p.keys().cloned().collect())
        .unwrap_or_default();

    // Any of these can be the recipe that runs, depending on `--profile` and host filters.
    let live_of = |profile: Option<&str>| {
        let (serve, extra) = effective_tables(&table, profile);
        let ctx = profile.map_or("recipe".to_string(), |p| format!("profile `{p}`"));
        check_live(&serve, &extra, &ctx)
    };
    let base_live = live_of(None)?;
    let mut live_profiles = Vec::new();
    for p in &profiles {
        if live_of(Some(p))? {
            live_profiles.push(p.clone());
        }
    }
    let filtered = table
        .get("profile")
        .and_then(|v| v.as_table())
        .is_some_and(|ps| {
            ps.values().any(|p| {
                p.get("filter")
                    .and_then(|f| f.as_table())
                    .is_some_and(|f| !f.is_empty())
            })
        });
    let unnamed_live = match default_profile {
        Some(dp) if !filtered => vec![live_profiles.iter().any(|p| p == dp)],
        _ => std::iter::once(base_live)
            .chain(profiles.iter().map(|p| live_profiles.contains(p)))
            .collect(),
    };

    Ok(ValidatedRecipe {
        name,
        served_model_name,
        repos: repos.into_iter().collect(),
        pinned_repos: pinned_repos.into_iter().collect(),
        profiles,
        live_profiles,
        unnamed_live,
    })
}

/// Checks a requested `[profile.<name>]` against the recipe: a valid name that the recipe defines.
pub fn validate_profile_choice(
    profile: Option<&str>,
    validated: &ValidatedRecipe,
) -> Result<(), RecipeError> {
    let Some(name) = profile else {
        return Ok(());
    };
    if !is_valid_model_name(name) {
        return Err(RecipeError::new(
            "`profile` must match `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`",
        ));
    }
    if validated.profiles.iter().any(|p| p == name) {
        return Ok(());
    }
    Err(RecipeError::new(if validated.profiles.is_empty() {
        format!("recipe defines no profiles, cannot use profile `{name}`")
    } else {
        format!(
            "recipe has no profile `{name}` (defined: {})",
            validated.profiles.join(", ")
        )
    }))
}

/// Rejects strings that could reach the host filesystem. `allow_paths` (used for `[config]`
/// values, which are relative to the weights directory) also accepts in-tree relative paths.
fn check_strings_recursive(
    val: &toml::Value,
    path: &str,
    allow_paths: bool,
) -> Result<(), RecipeError> {
    match val {
        toml::Value::String(s) => {
            let ok = if allow_paths && s.contains('/') {
                is_valid_relative_path(s)
            } else {
                is_valid_safe_string(s)
            };
            if !ok {
                return Err(RecipeError::new(format!(
                    "string at `{path}` contains forbidden character (`\\`, NUL{}) or leading `.`/`~`",
                    if allow_paths { ", `:`, `..`" } else { ", `/`" }
                )));
            }
            Ok(())
        }
        toml::Value::Array(items) => {
            for (idx, item) in items.iter().enumerate() {
                check_strings_recursive(item, &format!("{path}[{idx}]"), allow_paths)?;
            }
            Ok(())
        }
        toml::Value::Table(map) => {
            for (k, v) in map {
                if !is_valid_safe_string(k) {
                    return Err(RecipeError::new(format!(
                        "table key `{k}` at `{path}` contains forbidden character or leading `.`/`~`"
                    )));
                }
                check_strings_recursive(v, &format!("{path}.{k}"), allow_paths)?;
            }
            Ok(())
        }
        toml::Value::Integer(_)
        | toml::Value::Float(_)
        | toml::Value::Boolean(_)
        | toml::Value::Datetime(_) => Ok(()),
    }
}

pub fn validate_knobs(knobs: &InstanceKnobs) -> Result<(), RecipeError> {
    if let Some(v) = knobs.max_model_len
        && v == 0
    {
        return Err(RecipeError::new(
            "`max_model_len` must be a positive integer",
        ));
    }
    if let Some(v) = knobs.slots
        && v == 0
    {
        return Err(RecipeError::new("`slots` must be a positive integer"));
    }
    if let Some(v) = knobs.kv_cache_tokens
        && v == 0
    {
        return Err(RecipeError::new(
            "`kv_cache_tokens` must be a positive integer",
        ));
    }
    if let Some(name) = &knobs.served_model_name
        && !is_valid_model_name(name)
    {
        return Err(RecipeError::new(
            "`served_model_name` must match `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`",
        ));
    }
    // The engine checks the level against the model's chat template; this only keeps the
    // value a single safe argv token.
    if let Some(effort) = &knobs.default_reasoning_effort
        && (effort.len() > 32 || !is_hf_segment(effort))
    {
        return Err(RecipeError::new(
            "`default_reasoning_effort` must match `^[A-Za-z0-9][A-Za-z0-9._-]{0,31}$`",
        ));
    }
    Ok(())
}

/// Parses `--knobs key=value` pairs, then lets the explicit per-knob `flags` win, and validates.
pub fn parse_knobs(pairs: &[String], flags: InstanceKnobs) -> Result<InstanceKnobs, RecipeError> {
    let mut out = InstanceKnobs::default();
    for raw in pairs {
        let entry = raw.trim();
        if entry.is_empty() {
            continue;
        }
        let Some((k, v)) = entry.split_once('=') else {
            return Err(RecipeError::new(format!(
                "invalid --knobs entry `{entry}` (expected `key=value`)"
            )));
        };
        let key = k.trim().replace('-', "_");
        let val = v.trim();
        let int = || {
            val.parse::<u64>()
                .map_err(|_| RecipeError::new(format!("invalid integer for {key}: `{val}`")))
        };
        match key.as_str() {
            "max_model_len" => out.max_model_len = Some(int()?),
            "slots" => out.slots = Some(int()?),
            "kv_cache_tokens" => out.kv_cache_tokens = Some(int()?),
            "served_model_name" | "name" | "default_reasoning_effort" => {
                if val.is_empty() {
                    return Err(RecipeError::new(format!("empty value for {key}")));
                }
                let slot = if key == "default_reasoning_effort" {
                    &mut out.default_reasoning_effort
                } else {
                    &mut out.served_model_name
                };
                *slot = Some(val.to_string());
            }
            other => {
                return Err(RecipeError::new(format!(
                    "unknown knob `{other}` (supported: max_model_len, slots, kv_cache_tokens, \
                     served_model_name, default_reasoning_effort)"
                )));
            }
        }
    }
    out.max_model_len = flags.max_model_len.or(out.max_model_len);
    out.slots = flags.slots.or(out.slots);
    out.kv_cache_tokens = flags.kv_cache_tokens.or(out.kv_cache_tokens);
    out.served_model_name = flags.served_model_name.or(out.served_model_name);
    out.default_reasoning_effort = flags
        .default_reasoning_effort
        .or(out.default_reasoning_effort);
    validate_knobs(&out)?;
    Ok(out)
}

pub fn effective_model_name(instance: &DesiredInstance, validated: &ValidatedRecipe) -> String {
    if let Some(ref name) = instance.knobs.served_model_name {
        return name.clone();
    }
    if let Some(ref name) = validated.served_model_name {
        return name.clone();
    }
    if let Some(ref name) = validated.name {
        return name.clone();
    }
    instance.catalog_id.clone()
}
