use crate::paths::{Paths, read_trimmed_secret, write_atomic};
use crate::proto::{
    DesiredDonate, DesiredInstance, DesiredSettings, DesiredState, DonateHours, InstanceKnobs,
    default_headroom_bytes,
};
use crate::recipe::{
    LIVE_WORKLOAD, effective_task, is_valid_instance_id, is_valid_model_name, is_valid_workload,
    parse_pinned_hf_parts,
};
use anyhow::{Context, Result, bail};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use std::fs;

pub const LOCAL_STATE_VERSION: u32 = 1;

fn default_local_version() -> u32 {
    LOCAL_STATE_VERSION
}

fn default_bind() -> String {
    "127.0.0.1".to_string()
}

pub fn validate_standalone_bind(bind: &str) -> Result<()> {
    if !crate::proxy::is_loopback_bind(bind) {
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

/// Declarative local desired state persisted at `<state>/local.toml` when the machine
/// runs in unlinked standalone mode (no `<state>/token`).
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
    /// Peer-to-peer downloads toggle (`None` -> enabled by default).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p2p: Option<bool>,
    /// Opt in to seeding verified peer-to-peer files (`None` -> disabled by default).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p2p_seed: Option<bool>,
}

impl LocalSettings {
    /// Effective peer-to-peer downloads setting (enabled by default).
    pub fn p2p_enabled(&self) -> bool {
        self.p2p.unwrap_or(true)
    }

    /// Effective peer-to-peer seeding setting (disabled by default).
    pub fn p2p_seed_enabled(&self) -> bool {
        self.p2p_seed.unwrap_or(false)
    }
}

impl Default for LocalSettings {
    fn default() -> Self {
        Self {
            bind: default_bind(),
            port: default_port(),
            headroom_bytes: None,
            p2p: None,
            p2p_seed: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LocalInstance {
    pub id: String,
    pub model_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recipe_source: Option<String>,
    pub recipe_toml: String,
    #[serde(default = "default_workload")]
    pub workload: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    #[serde(default)]
    pub budget_bytes: u64,
    #[serde(default)]
    pub disk_bytes: u64,
    #[serde(default)]
    pub gated: bool,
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

/// Loads `<state>/local.toml` if present; returns `Ok(None)` when absent.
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

/// Loads `<state>/local.toml`, or returns `LocalConfig::default()` if the file does not exist.
pub fn load_or_default_local_config(paths: &Paths) -> Result<LocalConfig> {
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
            // `/v1/realtime` is on only while a live instance can answer it.
            realtime: self.instances.iter().any(|i| i.workload == LIVE_WORKLOAD),
            playground: false,
            p2p: self.settings.p2p,
            p2p_seed: self.settings.p2p_seed,
        };

        // Compute default budget for instances that set budget_bytes == 0 so they fit
        // within available device memory alongside any explicitly budgeted instances.
        let explicit_sum: u64 = self
            .instances
            .iter()
            .filter(|i| i.budget_bytes > 0)
            .fold(0u64, |acc, i| acc.saturating_add(i.budget_bytes));
        let auto_count = self
            .instances
            .iter()
            .filter(|i| i.budget_bytes == 0)
            .count() as u64;
        let auto_budget = if auto_count > 0 && device_memory_bytes > 0 {
            device_memory_bytes
                .saturating_sub(headroom_bytes)
                .saturating_sub(explicit_sum)
                / auto_count
        } else {
            0
        };

        let instances = self
            .instances
            .iter()
            .map(|inst| {
                let mut knobs = inst.knobs.clone();
                if knobs.served_model_name.is_none() && is_valid_model_name(&inst.model_name) {
                    knobs.served_model_name = Some(inst.model_name.clone());
                }
                let budget_bytes = if inst.budget_bytes > 0 {
                    inst.budget_bytes
                } else {
                    auto_budget
                };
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
                    budget_bytes,
                    disk_bytes: inst.disk_bytes,
                    min_tesserax: None,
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
            model_loader: None,
            mentat: None,
            tune: None,
        }
    }

    /// Inserts or replaces an instance by matching `id` (or matching `model_name` when
    /// `id` is newly generated). Increments `start_seq` on replacement so `Supervisor`
    /// restarts it cleanly.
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

    /// Removes instances matching `target` (exact ID, exact model_name case-insensitive,
    /// exact recipe_source case-insensitive, or unique ID prefix).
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

/// Sanitizes an arbitrary model/repo string into a valid `served_model_name`
/// matching `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`.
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

/// Proxy workload for a recipe: its `[serve].task` as the chosen profile resolves it (the
/// recipe's default profile when none is named) mapped to a workload name; `generate` and an
/// absent task are `llm`. A `profile` that the recipe does not define is an error so a typo
/// never reaches a detached daemon.
// shortcut: host-filtered profile selection is not replayed here; `ValidatedRecipe::live_for`
// refuses recipes whose candidates disagree on `live`.
pub fn recipe_workload(recipe_toml: &str, profile: Option<&str>) -> Result<String> {
    let table: toml::Table = recipe_toml.parse().context("recipe is not valid TOML")?;
    if let Some(name) = profile {
        let profiles = table.get("profile").and_then(|v| v.as_table());
        if !profiles.is_some_and(|p| p.contains_key(name)) {
            let defined: Vec<&str> = profiles
                .map(|p| p.keys().map(String::as_str).collect())
                .unwrap_or_default();
            if defined.is_empty() {
                bail!("recipe defines no profiles, cannot use profile `{name}`");
            }
            bail!(
                "recipe has no profile `{name}` (defined: {})",
                defined.join(", ")
            );
        }
    }
    let profile = profile.or(table.get("default_profile").and_then(|v| v.as_str()));
    match effective_task(&table, profile).as_deref() {
        None | Some("generate" | "chat") => Ok("llm".to_string()),
        Some(t) if is_valid_workload(t) => Ok(t.to_string()),
        Some(other) => bail!("invalid `[serve].task` `{other}`"),
    }
}

/// Synthesizes a minimal valid `recipe.toml` from a pinned Hugging Face spec
/// (`owner/name@<40-hex-commit>`).
pub fn synthesize_pinned_hf_recipe(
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
    let toml_str = format!(
        "name = \"{model_name}\"\n\n[weights]\nhf = \"{pinned_spec}\"\n\n[serve]\ntask = \"generate\"\nserved_model_name = \"{model_name}\"\n"
    );
    Ok((model_name, toml_str))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paths::InstallMode;
    use crate::proto::GIB;
    use crate::recipe::validate_recipe;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static COUNTER: AtomicUsize = AtomicUsize::new(0);

    fn temp_paths(label: &str) -> (PathBuf, Paths) {
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "kindling-local-state-test-{label}-{}-{n}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let paths = Paths::with_root(dir.clone(), InstallMode::User);
        paths.ensure_layout().unwrap();
        (dir, paths)
    }

    fn sample_recipe(name: &str) -> String {
        format!(
            "name = \"{name}\"\n\n[weights]\nhf = \"kindlingai/{name}@0123456789abcdef0123456789abcdef01234567\"\n\n[serve]\ntask = \"generate\"\nserved_model_name = \"{name}\"\n"
        )
    }

    #[test]
    fn local_toml_round_trip_and_desired_state_reconciliation() {
        let (dir, paths) = temp_paths("roundtrip");
        assert!(load_local_config(&paths).unwrap().is_none());
        assert!(!is_linked(&paths));

        let mut cfg = LocalConfig::default();
        cfg.settings.bind = "0.0.0.0".to_string();
        cfg.settings.port = 9090;
        cfg.settings.headroom_bytes = Some(4 * GIB);

        let inst1 = cfg.upsert_instance(LocalInstance {
            id: "aaaa1111bbbb".to_string(),
            model_name: "alpha".to_string(),
            recipe_source: Some("alpha-1x-spark".to_string()),
            recipe_toml: sample_recipe("alpha"),
            workload: "llm".to_string(),
            profile: None,
            budget_bytes: 0,
            disk_bytes: 1024,
            gated: false,
            start_seq: 1,
            knobs: InstanceKnobs {
                max_model_len: Some(8192),
                slots: Some(4),
                served_model_name: None,
                kv_cache_tokens: None,
                default_reasoning_effort: None,
            },
        });
        assert_eq!(inst1.id, "aaaa1111bbbb");

        let inst2 = cfg.upsert_instance(LocalInstance {
            id: "cccc2222dddd".to_string(),
            model_name: "beta".to_string(),
            recipe_source: Some("beta-1x-spark".to_string()),
            recipe_toml: sample_recipe("beta"),
            workload: "llm".to_string(),
            profile: None,
            budget_bytes: 20 * GIB,
            disk_bytes: 2048,
            gated: true,
            start_seq: 1,
            knobs: InstanceKnobs::default(),
        });
        assert_eq!(inst2.id, "cccc2222dddd");

        save_local_config(&paths, &cfg).unwrap();
        let reloaded = load_local_config(&paths).unwrap().unwrap();
        assert_eq!(reloaded, cfg);

        let desired = reloaded.to_desired_state(64 * GIB, true);
        assert_eq!(desired.settings.bind, "0.0.0.0");
        assert_eq!(desired.settings.port, 9090);
        assert_eq!(desired.settings.headroom_bytes, 4 * GIB);
        assert!(!desired.settings.auto_update);
        assert_eq!(desired.instances.len(), 2);

        // inst1 has auto budget: 64 GiB - 4 GiB headroom - 20 GiB explicit = 40 GiB.
        assert_eq!(desired.instances[0].instance_id, "aaaa1111bbbb");
        assert_eq!(desired.instances[0].budget_bytes, 40 * GIB);
        assert_eq!(
            desired.instances[0].knobs.served_model_name.as_deref(),
            Some("alpha")
        );
        // inst2 keeps its explicit 20 GiB budget.
        assert_eq!(desired.instances[1].instance_id, "cccc2222dddd");
        assert_eq!(desired.instances[1].budget_bytes, 20 * GIB);
        assert!(desired.instances[1].gated);

        // Upserting same model name bumps start_seq and keeps id.
        let updated = cfg.upsert_instance(LocalInstance {
            id: generate_instance_id(),
            model_name: "ALPHA".to_string(),
            recipe_source: Some("alpha-1x-spark".to_string()),
            recipe_toml: sample_recipe("alpha"),
            workload: "llm".to_string(),
            profile: None,
            budget_bytes: 0,
            disk_bytes: 1024,
            gated: false,
            start_seq: 1,
            knobs: InstanceKnobs::default(),
        });
        assert_eq!(updated.id, "aaaa1111bbbb");
        assert_eq!(updated.start_seq, 2);
        assert_eq!(cfg.instances.len(), 2);

        // Removing by prefix, model name, and clear_instances.
        let removed = cfg.remove_matching("aaaa").unwrap();
        assert_eq!(removed.len(), 1);
        assert_eq!(removed[0].id, "aaaa1111bbbb");
        assert_eq!(cfg.instances.len(), 1);

        let removed_by_source = cfg.remove_matching("beta-1x-spark").unwrap();
        assert_eq!(removed_by_source.len(), 1);
        assert!(cfg.instances.is_empty());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn synthesize_pinned_hf_recipe_passes_validation() {
        let spec = "kindlingai/demo-model@0123456789abcdef0123456789abcdef01234567";
        let (name, toml_str) = synthesize_pinned_hf_recipe(spec, None).unwrap();
        assert_eq!(name, "demo-model");
        let validated = validate_recipe(&toml_str).unwrap();
        assert_eq!(validated.repos, vec!["kindlingai/demo-model".to_string()]);
        assert_eq!(validated.served_model_name.as_deref(), Some("demo-model"));
    }

    #[test]
    fn recipe_workload_follows_serve_task_and_profile_override() {
        let toml = "[serve]\ntask = \"embed\"\n\n[profile.big.serve]\ntask = \"generate\"\n\n[profile.small]\nabout = \"x\"\n";
        assert_eq!(recipe_workload(toml, None).unwrap(), "embed");
        assert_eq!(recipe_workload(toml, Some("small")).unwrap(), "embed");
        assert_eq!(recipe_workload(toml, Some("big")).unwrap(), "llm");
        assert_eq!(recipe_workload("name = \"m\"\n", None).unwrap(), "llm");
        assert_eq!(
            recipe_workload("[serve]\ntask = \"detect\"\n", None).unwrap(),
            "detect"
        );
        assert_eq!(
            recipe_workload("[serve]\ntask = \"decide\"\n", None).unwrap(),
            "decide"
        );
        // Any valid lowercase task identifier passes through without a hardcoded allowlist.
        assert_eq!(
            recipe_workload("[serve]\ntask = \"rerank\"\n", None).unwrap(),
            "rerank"
        );
        assert_eq!(
            recipe_workload("[serve]\ntask = \"ocr_v2\"\n", None).unwrap(),
            "ocr_v2"
        );
        let err = recipe_workload(toml, Some("nope")).unwrap_err().to_string();
        assert!(err.contains("big") && err.contains("small"), "{err}");
        assert!(recipe_workload("name = \"m\"\n", Some("x")).is_err());
        assert!(recipe_workload("[serve]\ntask = \"Bad Task\"\n", None).is_err());
        assert!(recipe_workload("[serve]\ntask = \"\"\n", None).is_err());
    }

    #[test]
    fn live_recipe_maps_to_live_workload_through_default_profile_and_unset() {
        let live = "default_profile = \"talk\"\n[serve]\ntask = \"embed\"\n\n[profile.talk.serve]\ntask = \"live\"\n\n[profile.plain]\nunset = [\"task\"]\n";
        assert_eq!(recipe_workload(live, None).unwrap(), "live");
        assert_eq!(recipe_workload(live, Some("talk")).unwrap(), "live");
        assert_eq!(recipe_workload(live, Some("plain")).unwrap(), "llm");
        let base = "[serve]\ntask = \"live\"\n";
        assert_eq!(recipe_workload(base, None).unwrap(), "live");
    }

    #[test]
    fn local_realtime_proxy_is_on_only_with_a_live_instance() {
        let instance = |id: &str, name: &str, workload: &str| LocalInstance {
            id: id.to_string(),
            model_name: name.to_string(),
            recipe_source: None,
            recipe_toml: sample_recipe(name),
            workload: workload.to_string(),
            profile: None,
            budget_bytes: 0,
            disk_bytes: 0,
            gated: false,
            start_seq: 1,
            knobs: InstanceKnobs::default(),
        };
        let mut cfg = LocalConfig::default();
        assert!(!cfg.to_desired_state(64 * GIB, true).settings.realtime);
        cfg.instances.push(instance("aaaa1111bbbb", "chat", "llm"));
        cfg.instances
            .push(instance("cccc2222dddd", "stt", "transcribe"));
        assert!(!cfg.to_desired_state(64 * GIB, true).settings.realtime);
        cfg.instances.push(instance("eeee3333ffff", "talk", "live"));
        assert!(cfg.to_desired_state(64 * GIB, true).settings.realtime);
        cfg.remove_matching("talk").unwrap();
        assert!(!cfg.to_desired_state(64 * GIB, true).settings.realtime);
    }

    #[test]
    fn local_settings_p2p_defaults_and_round_trip() {
        // Legacy local.toml without p2p fields deserializes cleanly with defaults (p2p on, seed off).
        let legacy: LocalConfig =
            toml::from_str("version = 1\n[settings]\nbind = \"127.0.0.1\"\nport = 8080\n").unwrap();
        assert_eq!(legacy.settings.p2p, None);
        assert_eq!(legacy.settings.p2p_seed, None);
        assert!(legacy.settings.p2p_enabled());
        assert!(!legacy.settings.p2p_seed_enabled());

        let desired_legacy = legacy.to_desired_state(64 * GIB, true);
        assert!(desired_legacy.settings.p2p_enabled());
        assert!(!desired_legacy.settings.p2p_seed_enabled());

        // Explicit opt-out and opt-in seeding persist and flow to DesiredSettings.
        let mut cfg = LocalConfig::default();
        cfg.settings.p2p = Some(false);
        cfg.settings.p2p_seed = Some(true);
        let serialized = toml::to_string_pretty(&cfg).unwrap();
        let reparsed: LocalConfig = toml::from_str(&serialized).unwrap();
        assert_eq!(reparsed.settings.p2p, Some(false));
        assert_eq!(reparsed.settings.p2p_seed, Some(true));
        assert!(!reparsed.settings.p2p_enabled());
        assert!(reparsed.settings.p2p_seed_enabled());

        let desired = reparsed.to_desired_state(64 * GIB, true);
        assert_eq!(desired.settings.p2p, Some(false));
        assert_eq!(desired.settings.p2p_seed, Some(true));
    }
}
