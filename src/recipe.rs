use crate::proto::{DesiredInstance, InstanceKnobs};
use crate::surface::RecipeKeys;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

const MAX_RECIPE_BYTES: usize = 64 * 1024;

/// Proxy workload of a `[serve].task = "live"` recipe.
pub const LIVE_WORKLOAD: &str = "live";

/// Checks whether a workload / `[serve].task` identifier matches `^[a-z][a-z0-9_-]{0,31}$`.
pub(crate) fn is_valid_workload(s: &str) -> bool {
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

/// Allowed `[weights.extra]` keys, from the installed engine's `cli.json`.
fn is_allowed_extra_key(key: &str, keys: &RecipeKeys) -> bool {
    keys.extra.contains(key)
}

// Safe `Profile` fields. `names`, `module`, `script` load local code.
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

/// Allowed keys and values: docs/internals.md#recipe-serve-values
fn is_allowed_serve_key(key: &str, keys: &RecipeKeys) -> bool {
    keys.serve.contains(key)
}

/// Live-only `[serve]` keys. A live server always has ASR.
const LIVE_ASR_KNOBS: &[&str] = &["asr_manifest", "asr_batch", "asr_priority"];

/// `[serve]` keys for a live server with TTS.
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
struct MagnetHashes {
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

/// A magnet weight reference from a (profile) `[weights]` table.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct PinnedMagnet {
    /// HF `owner/name` paired with this magnet. `None`: P2P only.
    pub repo: Option<String>,
    /// Optional model name hint for peer-to-peer-only weights.
    pub name: Option<String>,
    /// Pinned `hf` commit, `[weights].revision`, or magnet primary hash.
    pub revision: String,
    /// Validated peer-to-peer magnet URI (`magnet:?...`).
    pub magnet: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedRecipe {
    pub name: Option<String>,
    pub served_model_name: Option<String>,
    /// Unique HF repos across base and profile `weights.{hf,extra}`.
    pub repos: Vec<String>,
    /// Unique `(repo, 40-hex revision)` pairs, base and profile weights.
    pub pinned_repos: Vec<(String, String)>,
    /// Unique peer-to-peer magnet entries referenced by `[weights].{magnet,extra_magnets}`
    /// and any `[profile.<name>.weights].{magnet,extra_magnets}`.
    pub pinned_magnets: Vec<PinnedMagnet>,
    /// Names of the `[profile.<name>]` tables the recipe defines.
    pub profiles: Vec<String>,
    /// Profiles whose overlaid config runs `task = "live"`.
    pub live_profiles: Vec<String>,
    /// Liveness of each config runnable without a named profile.
    unnamed_live: Vec<bool>,
}

impl ValidatedRecipe {
    /// True when some magnet has no Hugging Face fallback.
    pub fn has_p2p_only_weights(&self) -> bool {
        self.pinned_magnets.iter().any(|m| m.repo.is_none())
    }

    /// Whether `profile` (or tesserax's unprompted pick) runs live.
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

    /// Checks `workload` matches `profile` and live isn't clustered.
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
pub(crate) fn parse_pinned_hf_parts(spec: &str) -> Option<(&str, &str)> {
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
fn is_valid_weights_revision(rev: &str) -> bool {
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

/// Parses a `magnet:?` URI needing a valid btmh or btih.
fn parse_magnet_hashes(uri: &str) -> Result<MagnetHashes, String> {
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

/// `[config]` child key: `<seg>` or `<seg>/<seg>`, `[A-Za-z0-9._-]`, alnum first.
fn is_config_key(key: &str) -> bool {
    match key.split_once('/') {
        None => is_hf_segment(key),
        Some((dir, file)) => !file.contains('/') && is_hf_segment(dir) && is_hf_segment(file),
    }
}

fn is_valid_safe_string(s: &str) -> bool {
    if s.contains('/') || s.contains('\\') || s.contains('\0') {
        return false;
    }
    if s.starts_with('~') || s.starts_with('.') {
        return false;
    }
    true
}

/// In-tree `/` path: no `.`/`~` segment starts, `\`, NUL, `:`.
fn is_valid_relative_path(s: &str) -> bool {
    !s.contains(['\\', '\0', ':'])
        && s.split('/')
            .all(|seg| !seg.is_empty() && !seg.starts_with(['.', '~']))
}

/// Positive `N` or `N.N` suffixed `M`, `G` or `T`.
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

/// Host-memory KV only: docs/internals.md#recipe-kv-store-values
fn is_safe_kv_store(spec: &str) -> bool {
    let entries: Vec<&str> = spec
        .split(';')
        .map(str::trim)
        .filter(|e| !e.is_empty())
        .collect();
    let disabled = entries.iter().any(|e| matches!(*e, "off" | "none"));
    // `off`/`none` must stand alone.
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
    // RAM tiers need `size` and cannot attach spare-RAM cache.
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
fn is_valid_moe(val: &str) -> bool {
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

/// Grammar: docs/internals.md#recipe-bounded-kv-values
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
    // `S,M,W,H`: u32 multiples of 64, summing within u32.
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
    // `S`, `W`, `H` non-zero. `M` too for `merge`.
    if sinks == 0 || window == 0 || slack == 0 {
        return false;
    }
    if mode == "merge" && merged == 0 {
        return false;
    }
    true
}

/// Checks `^[a-z0-9]{12}$`.
pub(crate) fn is_valid_instance_id(id: &str) -> bool {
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

mod tables;
pub use tables::*;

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
    // The engine validates the level, this only ensures safe argv.
    if let Some(effort) = &knobs.default_reasoning_effort
        && (effort.len() > 32 || !is_hf_segment(effort))
    {
        return Err(RecipeError::new(
            "`default_reasoning_effort` must match `^[A-Za-z0-9][A-Za-z0-9._-]{0,31}$`",
        ));
    }
    Ok(())
}

/// Parses `--knobs key=value`, lets explicit `flags` win, validates.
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

pub(crate) fn effective_model_name(
    instance: &DesiredInstance,
    validated: &ValidatedRecipe,
) -> String {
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
