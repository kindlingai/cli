use crate::proto::{DesiredInstance, InstanceKnobs};
use crate::surface::RecipeKeys;
use std::collections::{BTreeMap, BTreeSet};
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

const ALLOWED_WEIGHTS: &[&str] = &[
    "hf",
    "magnet",
    "revision",
    "extra",
    "extra_magnets",
    "width",
    "file",
];

/// `[weights.extra]` / `[weights.extra_magnets]` keys: Tessera's `REMOTE_EXTRA`, sourced from the
/// installed engine's `tesserax --cli-json` at runtime (pinned `cli.json` fallback).
fn is_allowed_extra_key(key: &str, keys: &RecipeKeys) -> bool {
    keys.extra.contains(key)
}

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

/// Whether a shared recipe may set `[serve].key`: Tessera's `REMOTE_ALLOW` plus `REMOTE_CHECKED`,
/// sourced from the installed engine's `tesserax --cli-json` at runtime (pinned `cli.json`
/// fallback; see [`crate::surface`]).
///
/// Value rules, as in Tessera's `safe_serve_entry` (`frontend/recipe/src/lib.rs`):
/// - `draft` is `false` or `"auto"`.
/// - `vision_path` is `false`, `"auto"`, `"off"` or `"none"`.
/// - `kv_store` is `false`, or a string or array of strings that each pass [`is_safe_kv_store`].
/// - The live knobs (`asr_*`, `tts_*`, `live_tts_ahead_ms`) follow Tessera's `live::knob`.
///
/// The cli also type-checks values that Tessera only rejects when `serve` starts: `reads`,
/// `read_threads`, the boolean flags, `bounded_kv*`, `moe`, `sums`, `sum_wire` and `classes`.
/// Those bad vectors are listed in `tests/recipe_vectors/managed.txt`.
fn is_allowed_serve_key(key: &str, keys: &RecipeKeys) -> bool {
    keys.serve.contains(key)
}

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

/// Parsed info-hashes extracted from a peer-to-peer magnet URI.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MagnetHashes {
    /// 64-char lowercase hex v2 SHA-256 info-hash (`urn:btmh:1220...`), if present.
    pub v2: Option<String>,
    /// 40-char lowercase hex v1 SHA-1 info-hash (`urn:btih:...`), if present.
    pub v1: Option<String>,
}

impl MagnetHashes {
    /// Preferred canonical hash identifier (v2 if present, otherwise v1).
    pub fn primary(&self) -> Option<&str> {
        self.v2.as_deref().or(self.v1.as_deref())
    }
}

/// A peer-to-peer magnet weight reference extracted from a recipe's `[weights]` or
/// `[profile.<name>.weights]` table.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct PinnedMagnet {
    /// Hugging Face `owner/name` repository when paired with `[weights].hf` / `[weights.extra]`,
    /// or `None` for peer-to-peer-only weights.
    pub repo: Option<String>,
    /// Optional model name hint for peer-to-peer-only weights.
    pub name: Option<String>,
    /// Pinned revision (`hf` commit SHA, explicit `[weights].revision`, or magnet primary hash).
    pub revision: String,
    /// Validated peer-to-peer magnet URI (`magnet:?...`).
    pub magnet: String,
}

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
    /// Unique peer-to-peer magnet entries referenced by `[weights].{magnet,extra_magnets}`
    /// and any `[profile.<name>.weights].{magnet,extra_magnets}`.
    pub pinned_magnets: Vec<PinnedMagnet>,
    /// Names of the `[profile.<name>]` tables the recipe defines.
    pub profiles: Vec<String>,
    /// Profiles whose effective config (base overlaid by the profile) runs `task = "live"`.
    pub live_profiles: Vec<String>,
    /// Whether each config that can run when no profile is named is live: the default profile
    /// when the recipe has one and no profile filters, otherwise the base and every profile.
    unnamed_live: Vec<bool>,
}

impl ValidatedRecipe {
    /// Returns true when the recipe references at least one peer-to-peer-only weight source
    /// (a magnet URI with no Hugging Face repository fallback).
    pub fn has_p2p_only_weights(&self) -> bool {
        self.pinned_magnets.iter().any(|m| m.repo.is_none())
    }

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

/// Checks a `[weights].revision` identifier: `^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`.
pub fn is_valid_weights_revision(rev: &str) -> bool {
    !rev.is_empty() && rev.len() <= 128 && is_hf_segment(rev)
}

fn percent_decode_magnet_value(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn is_base32_hash(s: &str) -> bool {
    s.bytes()
        .all(|b| matches!(b, b'A'..=b'Z' | b'a'..=b'z' | b'2'..=b'7'))
}

fn decode_base32_20(s: &str) -> Option<[u8; 20]> {
    let mut out = [0u8; 20];
    let mut bits: u32 = 0;
    let mut nbits: u8 = 0;
    let mut idx = 0usize;
    for b in s.bytes() {
        let val = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a',
            b'2'..=b'7' => b - b'2' + 26,
            _ => return None,
        };
        bits = (bits << 5) | u32::from(val);
        nbits += 5;
        if nbits >= 8 {
            nbits -= 8;
            if idx < 20 {
                out[idx] = ((bits >> nbits) & 0xff) as u8;
                idx += 1;
            }
        }
    }
    (idx == 20).then_some(out)
}

fn encode_hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// Parses and validates a peer-to-peer magnet URI (`magnet:?` with at least one valid
/// `xt=urn:btmh:1220<64-hex>` or `xt=urn:btih:<40-hex|32-base32>`).
pub fn parse_magnet_hashes(uri: &str) -> Result<MagnetHashes, String> {
    if uri.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return Err("magnet URI must not contain control characters".to_string());
    }
    let trimmed = uri.trim();
    let Some(query) = trimmed.strip_prefix("magnet:?") else {
        return Err("magnet URI must start with \"magnet:?\"".to_string());
    };
    let mut out = MagnetHashes::default();
    for pair in query.split('&') {
        let Some((k, v)) = pair.split_once('=') else {
            continue;
        };
        if k != "xt" && !k.starts_with("xt.") {
            continue;
        }
        let val = percent_decode_magnet_value(v);
        if let Some(rest) = val.strip_prefix("urn:btmh:1220") {
            if rest.len() == 64 && rest.bytes().all(|b| b.is_ascii_hexdigit()) {
                out.v2 = Some(rest.to_ascii_lowercase());
            } else {
                return Err(format!(
                    "invalid v2 info-hash in magnet URI: expected 64 hex chars after urn:btmh:1220, got `{rest}`"
                ));
            }
        } else if let Some(rest) = val.strip_prefix("urn:btih:") {
            if rest.len() == 40 && rest.bytes().all(|b| b.is_ascii_hexdigit()) {
                out.v1 = Some(rest.to_ascii_lowercase());
            } else if rest.len() == 32 && is_base32_hash(rest) {
                let decoded = decode_base32_20(rest)
                    .ok_or_else(|| format!("invalid base32 v1 info-hash `{rest}`"))?;
                out.v1 = Some(encode_hex_lower(&decoded));
            } else {
                return Err(format!(
                    "invalid v1 info-hash in magnet URI: expected 40 hex or 32 base32 chars, got `{rest}`"
                ));
            }
        }
    }
    if out.v2.is_none() && out.v1.is_none() {
        return Err(
            "magnet URI must include at least one xt=urn:btmh:1220<sha256> or xt=urn:btih:<sha1> hash"
                .to_string(),
        );
    }
    Ok(out)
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

/// One `--kv-store` value that keeps KV in host memory, as Tessera's `safe_kv_store` decides
/// with `KvConfig::parse` (`engine/ir/kv/src/spec.rs`): `off` or `none` alone, or
/// `;`-separated entries that are `ram:`/`mem:` tiers with `size` (required), `keep`, `name`,
/// `persist=off`, `spare_ram_cache=off` and `spare_ram_floor`, or
/// `cache:<name>,kind=spare_ram[,floor=<size>]` definitions. A RAM tier cannot attach a
/// spare-RAM cache (`cache=` or `spare_ram_cache=on`). `ssd:`, `remote:` and `@file` are
/// rejected.
fn is_safe_kv_store(spec: &str) -> bool {
    let entries: Vec<&str> = spec
        .split(';')
        .map(str::trim)
        .filter(|e| !e.is_empty())
        .collect();
    let disabled = entries.iter().any(|e| matches!(*e, "off" | "none"));
    if disabled {
        return entries.iter().all(|e| matches!(*e, "off" | "none"));
    }
    if entries.is_empty() {
        return false;
    }
    entries.into_iter().all(is_safe_kv_entry)
}

fn is_safe_kv_entry(entry: &str) -> bool {
    let mut parts = entry.split(',').map(str::trim);
    let head = parts.next().unwrap_or_default();
    let cache = head.strip_prefix("cache:");
    if cache.is_none() && !matches!(head, "ram:" | "mem:") {
        return false;
    }
    if cache.is_some_and(|name| !is_hf_segment(name)) {
        return false;
    }
    let off = |v: &str| matches!(v, "off" | "false");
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
            (false, "name") => is_hf_segment(v),
            (false, "persist" | "spare_ram_cache") => off(v),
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
    if cache.is_some() { spare } else { sized }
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

#[derive(Default)]
struct BaseWeightsContext {
    hf: Option<(String, String)>,
    revision: Option<String>,
    extra: BTreeMap<String, (String, String)>,
}

#[allow(clippy::too_many_arguments)]
fn validate_weights_table(
    weights: &toml::Table,
    ctx: &str,
    require_source: bool,
    recipe_name: Option<&str>,
    base: Option<&BaseWeightsContext>,
    keys: &RecipeKeys,
    repos: &mut BTreeSet<String>,
    pinned_repos: &mut BTreeSet<(String, String)>,
    pinned_magnets: &mut BTreeSet<PinnedMagnet>,
) -> Result<BaseWeightsContext, RecipeError> {
    for key in weights.keys() {
        if !ALLOWED_WEIGHTS.contains(&key.as_str()) {
            return Err(RecipeError::new(format!("disallowed key `{ctx}.{key}`")));
        }
    }

    let mut local_hf: Option<(String, String)> = None;
    if let Some(hf_val) = weights.get("hf") {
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
        local_hf = Some((repo.to_string(), rev.to_string()));
    }

    let mut local_revision: Option<String> = None;
    if let Some(rev_val) = weights.get("revision") {
        let rev = rev_val
            .as_str()
            .ok_or_else(|| RecipeError::new(format!("`{ctx}.revision` must be a string")))?;
        if !is_valid_weights_revision(rev) {
            return Err(RecipeError::new(format!(
                "`{ctx}.revision` must match `^[A-Za-z0-9][A-Za-z0-9._-]{{0,127}}$`"
            )));
        }
        local_revision = Some(rev.to_string());
    }

    let mut local_magnet: Option<(String, MagnetHashes)> = None;
    if let Some(magnet_val) = weights.get("magnet") {
        let magnet = magnet_val
            .as_str()
            .ok_or_else(|| RecipeError::new(format!("`{ctx}.magnet` must be a string")))?;
        let hashes = parse_magnet_hashes(magnet)
            .map_err(|err| RecipeError::new(format!("invalid `{ctx}.magnet`: {err}")))?;
        local_magnet = Some((magnet.trim().to_string(), hashes));
    }

    if require_source && local_hf.is_none() && local_magnet.is_none() {
        return Err(RecipeError::new(format!(
            "missing required `{ctx}.hf` or `{ctx}.magnet`"
        )));
    }

    if let Some((magnet, hashes)) = local_magnet {
        let effective_hf = local_hf
            .as_ref()
            .or_else(|| base.and_then(|b| b.hf.as_ref()));
        match effective_hf {
            Some((repo, rev)) => {
                pinned_magnets.insert(PinnedMagnet {
                    repo: Some(repo.clone()),
                    name: None,
                    revision: rev.clone(),
                    magnet,
                });
            }
            None => {
                let revision = local_revision
                    .clone()
                    .or_else(|| base.and_then(|b| b.revision.clone()))
                    .or_else(|| hashes.primary().map(str::to_string))
                    .ok_or_else(|| {
                        RecipeError::new(format!("`{ctx}.magnet` requires a revision or info-hash"))
                    })?;
                pinned_magnets.insert(PinnedMagnet {
                    repo: None,
                    name: recipe_name.map(str::to_string),
                    revision,
                    magnet,
                });
            }
        }
    }

    let mut local_extra: BTreeMap<String, (String, String)> = BTreeMap::new();
    if let Some(extra_val) = weights.get("extra") {
        let extra = extra_val
            .as_table()
            .ok_or_else(|| RecipeError::new(format!("`{ctx}.extra` must be a table")))?;
        for (k, v) in extra {
            if !is_allowed_extra_key(k, keys) {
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
            local_extra.insert(k.clone(), (repo.to_string(), rev.to_string()));
        }
    }

    if let Some(extra_magnets_val) = weights.get("extra_magnets") {
        let extra_magnets = extra_magnets_val
            .as_table()
            .ok_or_else(|| RecipeError::new(format!("`{ctx}.extra_magnets` must be a table")))?;
        for (k, v) in extra_magnets {
            if !is_allowed_extra_key(k, keys) {
                return Err(RecipeError::new(format!(
                    "disallowed key `{ctx}.extra_magnets.{k}`"
                )));
            }
            let magnet = v.as_str().ok_or_else(|| {
                RecipeError::new(format!("`{ctx}.extra_magnets.{k}` must be a string"))
            })?;
            let hashes = parse_magnet_hashes(magnet).map_err(|err| {
                RecipeError::new(format!("invalid `{ctx}.extra_magnets.{k}`: {err}"))
            })?;
            let paired_hf = local_extra
                .get(k)
                .or_else(|| base.and_then(|b| b.extra.get(k)));
            match paired_hf {
                Some((repo, rev)) => {
                    pinned_magnets.insert(PinnedMagnet {
                        repo: Some(repo.clone()),
                        name: None,
                        revision: rev.clone(),
                        magnet: magnet.trim().to_string(),
                    });
                }
                None => {
                    let revision = local_revision
                        .clone()
                        .or_else(|| base.and_then(|b| b.revision.clone()))
                        .or_else(|| hashes.primary().map(str::to_string))
                        .ok_or_else(|| {
                            RecipeError::new(format!(
                                "`{ctx}.extra_magnets.{k}` requires a revision or info-hash"
                            ))
                        })?;
                    let extra_name = match recipe_name {
                        Some(base_name) => format!("{base_name}-{k}"),
                        None => k.clone(),
                    };
                    pinned_magnets.insert(PinnedMagnet {
                        repo: None,
                        name: Some(extra_name),
                        revision,
                        magnet: magnet.trim().to_string(),
                    });
                }
            }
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
        if matches!(
            wk.as_str(),
            "hf" | "magnet" | "revision" | "extra" | "extra_magnets" | "file"
        ) {
            continue;
        }
        check_strings_recursive(wv, &format!("{ctx}.{wk}"), false)?;
    }

    Ok(BaseWeightsContext {
        hf: local_hf,
        revision: local_revision,
        extra: local_extra,
    })
}

fn validate_serve_table(
    serve: &toml::Table,
    ctx: &str,
    keys: &RecipeKeys,
) -> Result<Option<String>, RecipeError> {
    let mut served_model_name = None;
    for (k, v) in serve {
        if !is_allowed_serve_key(k, keys) {
            return Err(RecipeError::new(format!("disallowed key `{ctx}.{k}`")));
        }
        match k.as_str() {
            "draft" => match v {
                toml::Value::Boolean(false) => {}
                toml::Value::String(s) if s == "auto" => {}
                _ => {
                    return Err(RecipeError::new(format!(
                        "`{ctx}.draft` may only be `false` or the string \"auto\""
                    )));
                }
            },
            "vision_path" => match v {
                toml::Value::Boolean(false) => {}
                toml::Value::String(s) if matches!(s.as_str(), "auto" | "off" | "none") => {}
                _ => {
                    return Err(RecipeError::new(format!(
                        "`{ctx}.vision_path` may only be `false`, \"auto\", \"off\", or \"none\""
                    )));
                }
            },
            "kv_store" => {
                let ok = match v {
                    toml::Value::Boolean(false) => true,
                    toml::Value::String(s) => is_safe_kv_store(s),
                    toml::Value::Array(items) => items
                        .iter()
                        .all(|item| item.as_str().is_some_and(is_safe_kv_store)),
                    _ => false,
                };
                if !ok {
                    return Err(RecipeError::new(format!(
                        "`{ctx}.kv_store` may only be `false`, \"off\", \"none\", or `ram:`/`mem:` tiers with `size=<N>M|G|T` (a string or an array of strings)"
                    )));
                }
            }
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
    extra.extend(table(
        root.get("weights").and_then(|w| w.get("extra_magnets")),
    ));
    let Some(prof) = profile.and_then(|p| root.get("profile")?.get(p)) else {
        return (serve, extra);
    };
    extra.extend(table(prof.get("weights").and_then(|w| w.get("extra"))));
    extra.extend(table(
        prof.get("weights").and_then(|w| w.get("extra_magnets")),
    ));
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

#[allow(clippy::too_many_arguments)]
fn validate_profiles_table(
    profiles: &toml::Table,
    default_profile: Option<&str>,
    recipe_name: Option<&str>,
    base_weights: &BaseWeightsContext,
    keys: &RecipeKeys,
    repos: &mut BTreeSet<String>,
    pinned_repos: &mut BTreeSet<(String, String)>,
    pinned_magnets: &mut BTreeSet<PinnedMagnet>,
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
                        recipe_name,
                        Some(base_weights),
                        keys,
                        repos,
                        pinned_repos,
                        pinned_magnets,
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
                    let name = validate_serve_table(
                        serve,
                        &format!("[profile.{profile_name}.serve]"),
                        keys,
                    )?;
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
                        if !is_allowed_serve_key(&normalized, keys) {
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

/// Validates a recipe against the keys of the installed engine ([`RecipeKeys::current`]).
pub fn validate_recipe(toml_text: &str) -> Result<ValidatedRecipe, RecipeError> {
    let keys = RecipeKeys::current();
    validate_recipe_with_keys(toml_text, &keys).map_err(|mut err| {
        if keys.serve.is_empty() && err.message.starts_with("disallowed") {
            err.message.push_str(
                " (no tesserax engine to ask which keys are allowed; run `kindling system components install tesserax`)",
            );
        }
        err
    })
}

/// Validates a recipe against `keys`.
pub fn validate_recipe_with_keys(
    toml_text: &str,
    keys: &RecipeKeys,
) -> Result<ValidatedRecipe, RecipeError> {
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
    let mut pinned_magnets = BTreeSet::new();
    let base_weights = validate_weights_table(
        weights,
        "[weights]",
        true,
        name.as_deref(),
        None,
        keys,
        &mut repos,
        &mut pinned_repos,
        &mut pinned_magnets,
    )?;

    let mut served_model_name = None;
    if let Some(serve_val) = table.get("serve") {
        let serve = serve_val
            .as_table()
            .ok_or_else(|| RecipeError::new("`[serve]` must be a table"))?;
        served_model_name = validate_serve_table(serve, "[serve]", keys)?;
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
        if let Some(profile_served) = validate_profiles_table(
            profiles,
            default_profile,
            name.as_deref(),
            &base_weights,
            keys,
            &mut repos,
            &mut pinned_repos,
            &mut pinned_magnets,
        )? {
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
        pinned_magnets: pinned_magnets.into_iter().collect(),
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
