use crate::paths::{Paths, read_trimmed_secret, write_atomic};
use anyhow::{Context, Result, bail};
pub use kindling_core::net::is_loopback_bind;
use kindling_core::proto::{
    DesiredDonate, DesiredInstance, DesiredSettings, DesiredState, DonateHours, InstanceKnobs,
    P2pSettings, PersistedDesired, default_headroom_bytes,
};
use kindling_core::recipe::{
    LIVE_WORKLOAD, MIN_TESSERAX_JSON_RECIPE, effective_task, is_valid_instance_id,
    is_valid_model_name, is_valid_workload, model_json, parse_pinned_hf_parts, parse_recipe,
    pick_recipe,
};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use std::fs;

const LOCAL_STATE_VERSION: u32 = 1;

fn default_local_version() -> u32 {
    LOCAL_STATE_VERSION
}

fn default_bind() -> String {
    "127.0.0.1".to_string()
}

pub fn load_persisted_desired(paths: &Paths) -> Option<PersistedDesired> {
    let raw = fs::read_to_string(paths.desired_file()).ok()?;
    serde_json::from_str(&raw).ok()
}

pub fn validate_standalone_bind(bind: &str) -> Result<()> {
    if !is_loopback_bind(bind) {
        bail!(
            "Standalone `kindling serve -d` requires a loopback address: the proxy requires API keys \
             for non-loopback binds, but standalone mode has none. Use `--host 127.0.0.1` or \
             configure LAN access and API keys through Portal."
        );
    }
    Ok(())
}

fn default_port() -> u16 {
    8080
}

fn default_workload() -> String {
    "llm".to_string()
}

fn default_start_seq() -> u64 {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LocalDonate {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_donate_pct")]
    pub pct: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hours: Option<DonateHours>,
    #[serde(default = "default_donate_cache_gb")]
    pub cache_gb: u64,
    #[serde(default = "default_donate_encoder_version")]
    pub encoder_version: String,
}

fn default_donate_pct() -> u8 {
    100
}

fn default_donate_cache_gb() -> u64 {
    20
}

fn default_donate_encoder_version() -> String {
    "latest".to_string()
}

impl Default for LocalDonate {
    fn default() -> Self {
        Self {
            enabled: false,
            pct: default_donate_pct(),
            hours: None,
            cache_gb: default_donate_cache_gb(),
            encoder_version: default_donate_encoder_version(),
        }
    }
}

/// Unlinked (standalone) desired state in `<state>/local.toml`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LocalConfig {
    #[serde(default = "default_local_version")]
    pub version: u32,
    #[serde(default)]
    pub settings: LocalSettings,
    #[serde(default)]
    pub instances: Vec<LocalInstance>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub donate: Option<LocalDonate>,
}

impl Default for LocalConfig {
    fn default() -> Self {
        Self {
            version: LOCAL_STATE_VERSION,
            settings: LocalSettings::default(),
            instances: Vec::new(),
            donate: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LocalSettings {
    #[serde(default = "default_bind")]
    pub bind: String,
    #[serde(default = "default_port")]
    pub port: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub headroom_bytes: Option<u64>,
    #[serde(flatten)]
    pub p2p: P2pSettings,
}

impl Default for LocalSettings {
    fn default() -> Self {
        Self {
            bind: default_bind(),
            port: default_port(),
            headroom_bytes: None,
            p2p: P2pSettings::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LocalInstance {
    pub id: String,
    pub model_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recipe_source: Option<String>,
    /// Empty when the recipe is only `recipe_json`.
    #[serde(default)]
    pub recipe_toml: String,
    /// `model.json` text of the same recipe.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recipe_json: Option<String>,
    #[serde(default = "default_workload")]
    pub workload: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    /// Declared need, for admission beside other models. 0: unknown.
    #[serde(default)]
    pub budget_bytes: u64,
    /// Hard cap a person set with `--budget-gb`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_limit_bytes: Option<u64>,
    #[serde(default)]
    pub disk_bytes: u64,
    #[serde(default)]
    pub gated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_tesserax: Option<String>,
    #[serde(default = "default_start_seq")]
    pub start_seq: u64,
    #[serde(default)]
    pub knobs: InstanceKnobs,
}

/// Generates a random 12-character lowercase alphanumeric instance ID matching
/// `recipe::is_valid_instance_id`.
pub fn generate_instance_id() -> String {
    const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789";
    let mut raw = [0u8; 12];
    rand::rng().fill_bytes(&mut raw);
    let mut out = String::with_capacity(12);
    for b in raw {
        out.push(ALPHABET[(b as usize) % ALPHABET.len()] as char);
    }
    debug_assert!(is_valid_instance_id(&out));
    out
}

/// Returns true when `<state>/token` exists and is non-empty (Portal-linked mode).
pub fn is_linked(paths: &Paths) -> bool {
    read_trimmed_secret(&paths.token_file()).is_some()
}

/// Loads `<state>/local.toml` if present. Returns `Ok(None)` when absent.
pub fn load_local_config(paths: &Paths) -> Result<Option<LocalConfig>> {
    let path = paths.local_state_file();
    let raw = match fs::read_to_string(&path) {
        Ok(s) => s,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            return Err(err).with_context(|| format!("failed to read {}", path.display()));
        }
    };
    let parsed: LocalConfig =
        toml::from_str(&raw).with_context(|| format!("failed to parse {}", path.display()))?;
    Ok(Some(parsed))
}

/// Loads `<state>/local.toml`, or the default if missing.
pub fn local_config_or_default(paths: &Paths) -> Result<LocalConfig> {
    Ok(load_local_config(paths)?.unwrap_or_default())
}

/// Atomically writes `cfg` to `<state>/local.toml`.
pub fn save_local_config(paths: &Paths, cfg: &LocalConfig) -> Result<()> {
    let serialized = toml::to_string_pretty(cfg).context("failed to serialize local.toml")?;
    write_atomic(&paths.local_state_file(), serialized.as_bytes(), false)
}

impl LocalConfig {
    /// Compiles standalone `LocalConfig` into the runtime `DesiredState` consumed by `Supervisor`.
    pub fn to_desired_state(
        &self,
        device_memory_bytes: u64,
        shares_host_memory: bool,
    ) -> DesiredState {
        let headroom_bytes = self
            .settings
            .headroom_bytes
            .unwrap_or_else(|| default_headroom_bytes(device_memory_bytes, shares_host_memory));

        let settings = DesiredSettings {
            bind: if self.settings.bind.trim().is_empty() {
                default_bind()
            } else {
                self.settings.bind.clone()
            },
            port: if self.settings.port == 0 {
                default_port()
            } else {
                self.settings.port
            },
            headroom_bytes,
            auto_update: false,
            // `/v1/realtime` needs a live instance to answer.
            realtime: self.instances.iter().any(|i| i.workload == LIVE_WORKLOAD),
            playground: false,
            p2p: self.settings.p2p,
        };

        let instances = self
            .instances
            .iter()
            .map(|inst| {
                let mut knobs = inst.knobs.clone();
                if knobs.served_model_name.is_none() && is_valid_model_name(&inst.model_name) {
                    knobs.served_model_name = Some(inst.model_name.clone());
                }
                DesiredInstance {
                    instance_id: inst.id.clone(),
                    start_seq: inst.start_seq.max(1),
                    catalog_id: inst
                        .recipe_source
                        .clone()
                        .unwrap_or_else(|| inst.model_name.clone()),
                    revision: 1,
                    workload: if inst.workload.trim().is_empty() {
                        default_workload()
                    } else {
                        inst.workload.clone()
                    },
                    profile: inst.profile.clone(),
                    gated: inst.gated,
                    recipe_toml: inst.recipe_toml.clone(),
                    recipe_json: inst.recipe_json.clone(),
                    budget_bytes: inst.budget_bytes,
                    disk_bytes: inst.disk_bytes,
                    min_tesserax: inst.min_tesserax.clone(),
                    knobs,
                    cluster: None,
                }
            })
            .collect();

        let donate = self.donate.as_ref().filter(|d| d.enabled).map(|d| {
            let version = if d.encoder_version.trim().is_empty() {
                default_donate_encoder_version()
            } else {
                d.encoder_version.clone()
            };
            DesiredDonate {
                encoder_version: version,
                pct: d.pct.min(100),
                hours: d.hours.clone(),
                cache_gb: d.cache_gb.max(1),
            }
        });

        DesiredState {
            settings,
            keys: Vec::new(),
            instances,
            remove_weights: Vec::new(),
            downloads: None,
            local_network: None,
            router: None,
            donate,
            lend: None,
            model_loader: None,
            mentat: None,
            tune: None,
        }
    }

    /// Upserts by id (name if new), bumping `start_seq` to restart.
    pub fn upsert_instance(&mut self, mut inst: LocalInstance) -> LocalInstance {
        if !is_valid_instance_id(&inst.id) {
            inst.id = generate_instance_id();
        }
        if inst.start_seq == 0 {
            inst.start_seq = 1;
        }
        if let Some(existing) = self
            .instances
            .iter_mut()
            .find(|e| e.id == inst.id || e.model_name.eq_ignore_ascii_case(&inst.model_name))
        {
            inst.id = existing.id.clone();
            inst.start_seq = existing.start_seq.saturating_add(1);
            *existing = inst.clone();
            return inst;
        }
        self.instances.push(inst.clone());
        inst
    }

    /// Exact ID, model/source (any case), or unique ID prefix.
    pub fn remove_matching(&mut self, target: &str) -> Result<Vec<LocalInstance>> {
        let needle = target.trim();
        if needle.is_empty() {
            bail!("stop target must not be empty");
        }
        let needle_lower = needle.to_ascii_lowercase();

        // 1. Exact ID match
        if let Some(pos) = self.instances.iter().position(|i| i.id == needle) {
            return Ok(vec![self.instances.remove(pos)]);
        }

        // 2. Exact model_name match (case-insensitive)
        let model_indices: Vec<usize> = self
            .instances
            .iter()
            .enumerate()
            .filter(|(_, i)| i.model_name.to_ascii_lowercase() == needle_lower)
            .map(|(idx, _)| idx)
            .collect();
        if !model_indices.is_empty() {
            let mut removed = Vec::with_capacity(model_indices.len());
            for idx in model_indices.into_iter().rev() {
                removed.push(self.instances.remove(idx));
            }
            removed.reverse();
            return Ok(removed);
        }

        // 3. Exact recipe_source match (case-insensitive)
        let source_indices: Vec<usize> = self
            .instances
            .iter()
            .enumerate()
            .filter(|(_, i)| {
                i.recipe_source
                    .as_deref()
                    .is_some_and(|s| s.to_ascii_lowercase() == needle_lower)
            })
            .map(|(idx, _)| idx)
            .collect();
        if !source_indices.is_empty() {
            let mut removed = Vec::with_capacity(source_indices.len());
            for idx in source_indices.into_iter().rev() {
                removed.push(self.instances.remove(idx));
            }
            removed.reverse();
            return Ok(removed);
        }

        // 4. Unique ID prefix match
        let prefix_indices: Vec<usize> = self
            .instances
            .iter()
            .enumerate()
            .filter(|(_, i)| i.id.starts_with(needle))
            .map(|(idx, _)| idx)
            .collect();
        match prefix_indices.len() {
            0 => Ok(Vec::new()),
            1 => Ok(vec![self.instances.remove(prefix_indices[0])]),
            _ => {
                let ids: Vec<&str> = prefix_indices
                    .iter()
                    .map(|&idx| self.instances[idx].id.as_str())
                    .collect();
                bail!(
                    "ambiguous target '{needle}'; matches multiple instances: {}",
                    ids.join(", ")
                );
            }
        }
    }

    pub fn clear_instances(&mut self) -> usize {
        let count = self.instances.len();
        self.instances.clear();
        count
    }
}

/// Coerces into `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`.
pub fn sanitize_model_name(raw: &str) -> String {
    let base = raw
        .split('@')
        .next()
        .unwrap_or(raw)
        .rsplit('/')
        .next()
        .unwrap_or(raw);
    let mut out = String::new();
    for ch in base.chars() {
        if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-') {
            if out.is_empty() && !ch.is_ascii_alphanumeric() {
                continue;
            }
            out.push(ch);
            if out.len() == 64 {
                break;
            }
        } else if !out.is_empty() && !out.ends_with('-') && out.len() < 64 {
            out.push('-');
        }
    }
    let trimmed = out.trim_end_matches('-').to_string();
    if trimmed.is_empty() {
        "model".to_string()
    } else {
        trimmed
    }
}

/// The recipe text and profile to run `inst` on `tesserax`.
pub fn instance_recipe<'a>(
    inst: &'a DesiredInstance,
    tesserax: &str,
) -> (&'a str, Option<&'a str>) {
    pick_recipe(
        &inst.recipe_toml,
        inst.recipe_json.as_deref(),
        inst.profile.as_deref(),
        tesserax,
    )
}

/// Recipe text naming the weights `inst` pins, in either format.
pub fn pinned_recipe(inst: &DesiredInstance) -> &str {
    instance_recipe(inst, MIN_TESSERAX_JSON_RECIPE).0
}

/// Flat TOML of a recipe, for engines without JSON.
pub fn recipe_as_toml(text: &str) -> Result<String> {
    let table = parse_recipe(text).map_err(|e| anyhow::anyhow!("{e}"))?;
    toml::to_string(&table).context("the recipe is not valid TOML")
}

/// The engine's flat resolved recipe as `model.json` text.
pub fn v2_recipe_json(recipe: &serde_json::Value, variant: &str) -> Result<String> {
    let workload = match recipe["serve"]["task"].as_str() {
        None | Some("generate" | "chat") => "llm",
        Some(task) => task,
    };
    model_json(recipe, workload, variant).map_err(|e| anyhow::anyhow!("{e}"))
}

/// Workload of `[serve].task`. Typos error before any daemon.
pub fn recipe_workload(recipe: &str, profile: Option<&str>) -> Result<String> {
    // shortcut: ignores host filters, `live_for` rejects mixed `live`.
    let table = parse_recipe(recipe).map_err(|e| anyhow::anyhow!("invalid recipe: {e}"))?;
    if let Some(name) = profile {
        let profiles = table.get("profile").and_then(|v| v.as_table());
        if !profiles.is_some_and(|p| p.contains_key(name)) {
            let defined: Vec<&str> = profiles
                .map(|p| p.keys().map(String::as_str).collect())
                .unwrap_or_default();
            if defined.is_empty() {
                bail!("recipe has no profiles, cannot use profile `{name}`");
            }
            bail!(
                "recipe has no profile `{name}` (defined: {})",
                defined.join(", ")
            );
        }
    }
    // Profile falls back to the default. Absent task: `llm`.
    let profile = profile.or(table.get("default_profile").and_then(|v| v.as_str()));
    match effective_task(&table, profile).as_deref() {
        None | Some("generate" | "chat") => Ok("llm".to_string()),
        Some(t) if is_valid_workload(t) => Ok(t.to_string()),
        Some(other) => bail!("invalid `[serve].task` `{other}`"),
    }
}

/// Minimal `model.json` text from a pinned `owner/name@<sha>`.
pub fn synthesize_hf_recipe(
    pinned_spec: &str,
    served_model_name: Option<&str>,
) -> Result<(String, String)> {
    let (repo, _commit) = parse_pinned_hf_parts(pinned_spec).ok_or_else(|| {
        anyhow::anyhow!(
            "Hugging Face repo `{pinned_spec}` must be pinned to a 40-char commit SHA (`owner/name@<sha>`)"
        )
    })?;
    let model_name = match served_model_name {
        Some(name) if is_valid_model_name(name) => name.to_string(),
        Some(name) => {
            bail!("invalid model name `{name}` (must match ^[A-Za-z0-9][A-Za-z0-9._-]{{0,63}}$)")
        }
        None => sanitize_model_name(repo),
    };
    let flat = serde_json::json!({
        "name": model_name,
        "weights": { "hf": pinned_spec },
        "serve": { "task": "generate", "served_model_name": model_name },
    });
    Ok((model_name, v2_recipe_json(&flat, "default")?))
}
