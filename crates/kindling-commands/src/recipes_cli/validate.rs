use super::*;
use serde_json::{Map, Value};
use std::path::Component;

const DUMMY_HF: &str = "kindlingai/probe@0000000000000000000000000000000000000000";

/// Private staging directory removed automatically on drop.
#[derive(Debug)]
pub(super) struct StagedDir {
    root: PathBuf,
}

impl StagedDir {
    pub(super) fn create(prefix: &str) -> Result<Self> {
        let base = std::env::temp_dir();
        for _ in 0..16 {
            let candidate = base.join(format!(
                "kindling-{prefix}-{}-{:016x}",
                std::process::id(),
                rand::random::<u64>()
            ));
            let mut builder = fs::DirBuilder::new();
            builder.recursive(false);
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            match builder.create(&candidate) {
                Ok(()) => return Ok(Self { root: candidate }),
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(err) => {
                    return Err(err).with_context(|| {
                        format!("failed to create private dir {}", candidate.display())
                    });
                }
            }
        }
        bail!("failed to allocate unique private directory in temp dir")
    }

    pub(super) fn path(&self) -> &Path {
        &self.root
    }
}

impl Drop for StagedDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// Rejects Windows reserved device names (with or without extension).
pub(super) fn is_windows_reserved(id: &str) -> bool {
    let stem = id.split('.').next().unwrap_or("").trim_end_matches(' ');
    let mut chars = stem.chars();
    let prefix: String = chars
        .by_ref()
        .take(3)
        .map(|c| c.to_ascii_uppercase())
        .collect();
    matches!(
        (prefix.as_str(), chars.next(), chars.next()),
        ("CON" | "PRN" | "AUX" | "NUL", None, None)
            | (
                "COM" | "LPT",
                Some('0'..='9' | '\u{00B9}' | '\u{00B2}' | '\u{00B3}'),
                None
            )
    )
}

/// Safe single-segment recipe slug across Unix and Windows.
pub(super) fn is_safe_id(id: &str) -> bool {
    is_valid_model_name(id)
        && !id.contains("..")
        && !id.ends_with('.')
        && !id.ends_with(' ')
        && !is_windows_reserved(id)
}

/// Safe single-segment git ref before joining cache paths.
pub(super) fn is_safe_ref(r: &str) -> bool {
    !r.is_empty()
        && !r.starts_with('.')
        && !r.ends_with('.')
        && !r.ends_with(' ')
        && !r.contains("..")
        && !r.contains('/')
        && !r.contains('\\')
        && !r.contains(':')
        && !r.contains('\0')
        && !is_windows_reserved(r)
        && Path::new(r).components().collect::<Vec<_>>()
            == [Component::Normal(std::ffi::OsStr::new(r))]
}

fn is_macos_link(path: &Path) -> bool {
    cfg!(target_os = "macos") && matches!(path.to_str(), Some("/var" | "/tmp" | "/etc"))
}

/// Rejects symlinks on `dest` or any existing path component.
pub(super) fn check_dest_links(dest: &Path) -> Result<()> {
    if let Ok(meta) = fs::symlink_metadata(dest)
        && meta.file_type().is_symlink()
    {
        bail!("destination {} must not be a symlink", dest.display());
    }
    let mut cur = PathBuf::new();
    let mut missing = false;
    for comp in dest.components() {
        if missing {
            if matches!(comp, Component::ParentDir) {
                bail!(
                    "destination {} contains invalid parent traversal",
                    dest.display()
                );
            }
            continue;
        }
        cur.push(comp);
        if matches!(comp, Component::Prefix(_) | Component::RootDir) {
            continue;
        }
        match fs::symlink_metadata(&cur) {
            Ok(meta) if meta.file_type().is_symlink() => {
                if !is_macos_link(&cur) {
                    bail!(
                        "destination {} traverses symlink {}",
                        dest.display(),
                        cur.display()
                    );
                }
            }
            Ok(_) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => missing = true,
            Err(err) => {
                return Err(err).with_context(|| format!("failed to inspect {}", cur.display()));
            }
        }
    }
    Ok(())
}

/// Canonicalizes nearest existing ancestor and appends remaining path components.
pub(super) fn resolve_target_path(dest: &Path) -> Result<PathBuf> {
    let mut cur = dest.to_path_buf();
    let mut tail = Vec::new();
    while !cur.exists() {
        let Some(name) = cur.file_name() else {
            break;
        };
        tail.push(name.to_os_string());
        let Some(parent) = cur.parent() else {
            break;
        };
        cur = parent.to_path_buf();
    }
    let mut canon = fs::canonicalize(&cur)
        .with_context(|| format!("failed to canonicalize {}", cur.display()))?;
    for part in tail.into_iter().rev() {
        canon.push(part);
    }
    Ok(canon)
}

/// Verifies destination has safe components and is empty or absent.
pub(super) fn ensure_safe_dest(dest: &Path) -> Result<PathBuf> {
    check_dest_links(dest)?;
    match fs::symlink_metadata(dest) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                bail!("destination {} must not be a symlink", dest.display());
            }
            if !meta.is_dir() {
                bail!("{} already exists and is not a directory", dest.display());
            }
            let mut entries = fs::read_dir(dest)
                .with_context(|| format!("failed to inspect {}", dest.display()))?;
            if entries.next().is_some() {
                bail!("{} already exists and is not empty", dest.display());
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => {
            return Err(err).with_context(|| format!("failed to inspect {}", dest.display()));
        }
    }
    resolve_target_path(dest)
}

/// Rejects overlapping source and destination directories before copy/write.
pub(super) fn check_no_overlap(
    src_canon: &Path,
    dest_canon: &Path,
    src_disp: &Path,
    dest_disp: &Path,
) -> Result<()> {
    if dest_canon.starts_with(src_canon) {
        bail!(
            "destination {} cannot be inside source {}",
            dest_disp.display(),
            src_disp.display()
        );
    }
    if src_canon.starts_with(dest_canon) {
        bail!(
            "destination {} cannot contain source {}",
            dest_disp.display(),
            src_disp.display()
        );
    }
    Ok(())
}

/// Rejects symlinks and nested `.git` directories inside fetched trees.
pub(super) fn check_no_symlinks(root: &Path, allow_top_git: bool) -> Result<()> {
    let meta = fs::symlink_metadata(root)
        .with_context(|| format!("failed to inspect {}", root.display()))?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        bail!("fetched recipe {} is not a safe directory", root.display());
    }
    check_dir_links(root, allow_top_git)
}

fn check_dir_links(dir: &Path, allow_top_git: bool) -> Result<()> {
    for entry in
        fs::read_dir(dir).with_context(|| format!("failed to read directory {}", dir.display()))?
    {
        let entry = entry?;
        let name = entry.file_name();
        let path = entry.path();
        if name == ".git" {
            if allow_top_git {
                continue;
            }
            bail!(
                "fetched recipe contains unexpected .git entry {}",
                path.display()
            );
        }
        let meta = fs::symlink_metadata(&path)
            .with_context(|| format!("failed to inspect {}", path.display()))?;
        if meta.file_type().is_symlink() {
            bail!("fetched recipe contains symlink {}", path.display());
        }
        if meta.is_dir() {
            check_dir_links(&path, false)?;
        } else if !meta.is_file() {
            bail!(
                "fetched recipe contains unsupported entry {}",
                path.display()
            );
        }
    }
    Ok(())
}

pub(super) fn merge_json_obj(base: &Value, patch: &Value) -> Value {
    match (base, patch) {
        (Value::Object(b), Value::Object(p)) => {
            let mut merged = b.clone();
            for (k, v) in p {
                if v.is_null() {
                    merged.remove(k);
                } else if let Some(prev) = merged.get(k) {
                    merged.insert(k.clone(), merge_json_obj(prev, v));
                } else {
                    merged.insert(k.clone(), v.clone());
                }
            }
            Value::Object(merged)
        }
        (_, other) => other.clone(),
    }
}

pub(super) fn apply_v2_sections(flat: &mut Map<String, Value>, patch: &Value) {
    for section in ["weights", "serve", "lower", "config", "draft"] {
        let Some(val) = patch.get(section) else {
            continue;
        };
        if val.is_null() {
            flat.remove(section);
        } else if let Some(prev) = flat.get(section) {
            let merged = merge_json_obj(prev, val);
            if merged.is_null() {
                flat.remove(section);
            } else {
                flat.insert(section.into(), merged);
            }
        } else {
            flat.insert(section.into(), val.clone());
        }
    }
}

fn component_matches(comp: &Value, vname: &str) -> bool {
    let Some(scope) = comp.get("for").and_then(Value::as_object) else {
        return true;
    };
    match scope.get("variant") {
        None | Some(Value::Null) => true,
        Some(Value::String(s)) => s == vname,
        Some(Value::Array(arr)) => arr.iter().any(|v| v.as_str() == Some(vname)),
        _ => false,
    }
}

const MAX_REQ_STATES: usize = 64;

/// Expands applicable required component ladders into effective flattened maps.
pub(super) fn expand_required(
    doc: &Value,
    vname: &str,
    base_flat: Map<String, Value>,
) -> Result<Vec<(String, Map<String, Value>)>> {
    let mut states = vec![(vname.to_string(), base_flat)];
    let Some(comps) = doc.get("components").and_then(Value::as_array) else {
        return Ok(states);
    };
    for comp in comps {
        if comp.get("required").and_then(Value::as_bool) != Some(true)
            || !component_matches(comp, vname)
        {
            continue;
        }
        let cname = comp["name"].as_str().unwrap_or("component");
        let rungs = comp
            .get("ladder")
            .and_then(Value::as_array)
            .filter(|l| !l.is_empty())
            .with_context(|| format!("required component `{cname}` has empty ladder"))?;
        let total = states
            .len()
            .checked_mul(rungs.len())
            .filter(|&n| n <= MAX_REQ_STATES)
            .with_context(|| {
                format!("required components for `{vname}` exceed {MAX_REQ_STATES} states")
            })?;
        let mut next = Vec::with_capacity(total);
        for (label, state) in &states {
            for rung in rungs {
                let rname = rung["name"].as_str().unwrap_or("rung");
                let mut merged = state.clone();
                apply_v2_sections(&mut merged, rung);
                next.push((format!("{label} ({cname}={rname})"), merged));
            }
        }
        states = next;
    }
    Ok(states)
}

/// Validates a flat recipe, or a patch with partial KV.
pub(super) fn validate_flat(flat: &Value) -> Result<crate::recipe::ValidatedRecipe> {
    let flat = drop_nulls(flat).context("recipe is empty")?;
    let table = toml::Table::try_from(flat).context("recipe is not valid TOML")?;
    validate_recipe(&toml::to_string(&table)?).map_err(|e| anyhow::anyhow!("{e}"))
}

fn drop_nulls(val: &Value) -> Option<Value> {
    match val {
        Value::Null => None,
        Value::Array(items) => Some(Value::Array(items.iter().filter_map(drop_nulls).collect())),
        Value::Object(map) => Some(Value::Object(
            map.iter()
                .filter_map(|(k, v)| Some((k.clone(), drop_nulls(v)?)))
                .collect(),
        )),
        other => Some(other.clone()),
    }
}

fn scaffold_live_patch(weights: &mut Map<String, Value>, serve: &mut Map<String, Value>) {
    const ASR_KEYS: &[&str] = &["asr_batch", "asr_manifest", "asr_priority"];
    const TTS_KEYS: &[&str] = &[
        "tts_slots",
        "tts_context",
        "tts_manifest",
        "live_tts_ahead_ms",
        "voc_strides",
    ];
    let has_extra = |k: &str| {
        weights
            .get("extra")
            .and_then(Value::as_object)
            .is_some_and(|e| e.contains_key(k))
    };
    let needs_tts = TTS_KEYS.iter().any(|k| serve.contains_key(*k)) || has_extra("tts");
    let is_live = serve.get("task").and_then(Value::as_str) == Some(crate::recipe::LIVE_WORKLOAD)
        || ASR_KEYS.iter().any(|k| serve.contains_key(*k))
        || needs_tts
        || has_extra("asr");
    if !is_live {
        return;
    }
    serve
        .entry("task".to_string())
        .or_insert_with(|| Value::String(crate::recipe::LIVE_WORKLOAD.to_string()));
    let extra = weights
        .entry("extra".to_string())
        .or_insert_with(|| Value::Object(Map::new()));
    if let Some(extra_map) = extra.as_object_mut() {
        extra_map
            .entry("asr".to_string())
            .or_insert_with(|| Value::String(DUMMY_HF.to_string()));
        if needs_tts {
            extra_map
                .entry("tts".to_string())
                .or_insert_with(|| Value::String(DUMMY_HF.to_string()));
        }
    }
}

/// Validates a v2 patch object against standalone recipe rules.
pub(super) fn validate_v2_patch(map: &Map<String, Value>, ctx: &str) -> Result<()> {
    for bad in ["script", "module", "names"] {
        if map.contains_key(bad) {
            bail!("{ctx}: disallowed key `{bad}`");
        }
    }
    let mut flat = Map::new();
    flat.insert("name".into(), Value::String("probe".into()));

    let mut weights = match map.get("weights") {
        Some(v) if !v.is_null() => {
            let obj = v
                .as_object()
                .with_context(|| format!("{ctx}: `weights` must be a JSON object"))?;
            if obj.get("path").is_some_and(|p| !p.is_null()) {
                bail!("{ctx}: disallowed key `weights.path`");
            }
            match drop_nulls(v) {
                Some(Value::Object(m)) => m,
                _ => Map::new(),
            }
        }
        _ => Map::new(),
    };
    if !weights.contains_key("hf") && !weights.contains_key("magnet") {
        weights.insert("hf".into(), Value::String(DUMMY_HF.into()));
    }

    let mut serve = match map.get("serve") {
        Some(v) if !v.is_null() => {
            v.as_object()
                .with_context(|| format!("{ctx}: `serve` must be a JSON object"))?;
            match drop_nulls(v) {
                Some(Value::Object(m)) => m,
                _ => Map::new(),
            }
        }
        _ => Map::new(),
    };

    scaffold_live_patch(&mut weights, &mut serve);
    flat.insert("weights".into(), Value::Object(weights));
    if !serve.is_empty() {
        flat.insert("serve".into(), Value::Object(serve));
    }

    for section in ["lower", "config", "draft"] {
        if let Some(v) = map.get(section)
            && !v.is_null()
        {
            v.as_object()
                .with_context(|| format!("{ctx}: `{section}` must be a JSON object"))?;
            if let Some(clean) = drop_nulls(v) {
                flat.insert(section.into(), clean);
            }
        }
    }

    validate_flat(&Value::Object(flat)).map_err(|e| anyhow::anyhow!("{ctx}: {e}"))?;

    if let Some(comps) = map.get("components")
        && !comps.is_null()
    {
        let comp_map = comps
            .as_object()
            .with_context(|| format!("{ctx}: `components` must be a JSON object"))?;
        for (cname, rungs) in comp_map {
            if rungs.is_null() {
                continue;
            }
            let rung_map = rungs
                .as_object()
                .with_context(|| format!("{ctx}: `components.{cname}` must be a JSON object"))?;
            for (rname, rung) in rung_map {
                if rung.is_null() {
                    continue;
                }
                let r_obj = rung.as_object().with_context(|| {
                    format!("{ctx}: `components.{cname}.{rname}` must be a JSON object")
                })?;
                validate_v2_patch(r_obj, &format!("{ctx}: components.{cname}.{rname}"))?;
            }
        }
    }
    Ok(())
}

/// Validates a v2 model document (base, variants, components).
pub(super) fn validate_v2_model(doc: &Value, ctx: &str) -> Result<()> {
    let root = doc
        .as_object()
        .with_context(|| format!("{ctx}: model document must be a JSON object"))?;
    for bad in ["script", "module", "names"] {
        if root.contains_key(bad) {
            bail!("{ctx}: disallowed key `{bad}`");
        }
    }
    let schema = doc["schema"].as_str().unwrap_or_default();
    if !schema.starts_with("2.") {
        bail!("{ctx}: unsupported v2 schema `{schema}`");
    }
    if doc["kind"].as_str() != Some("model") {
        bail!("{ctx}: expected kind `model`");
    }
    let id = doc["model"]["id"]
        .as_str()
        .filter(|s| is_safe_id(s))
        .with_context(|| format!("{ctx}: missing or invalid model.id"))?;
    if let Some(base) = doc.get("base")
        && !base.is_null()
    {
        let b_obj = base
            .as_object()
            .with_context(|| format!("{ctx}: `base` must be a JSON object"))?;
        validate_v2_patch(b_obj, &format!("{ctx} ({id}) base"))?;
    }
    if let Some(variants) = doc.get("variants")
        && !variants.is_null()
    {
        let arr = variants
            .as_array()
            .with_context(|| format!("{ctx}: `variants` must be an array"))?;
        for (idx, variant) in arr.iter().enumerate() {
            let v_obj = variant
                .as_object()
                .with_context(|| format!("{ctx}: variant[{idx}] must be a JSON object"))?;
            let vname = variant["name"].as_str().unwrap_or("?");
            validate_v2_patch(v_obj, &format!("{ctx} ({id}) variant `{vname}`"))?;
        }
    }
    if let Some(comps) = doc.get("components")
        && !comps.is_null()
    {
        let arr = comps
            .as_array()
            .with_context(|| format!("{ctx}: `components` must be an array"))?;
        for (ci, comp) in arr.iter().enumerate() {
            let c_obj = comp
                .as_object()
                .with_context(|| format!("{ctx}: components[{ci}] must be a JSON object"))?;
            let cname = c_obj
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("component");
            if let Some(ladder) = c_obj.get("ladder")
                && !ladder.is_null()
            {
                let rungs = ladder
                    .as_array()
                    .with_context(|| format!("{ctx}: component `{cname}` ladder must be array"))?;
                for (ri, rung) in rungs.iter().enumerate() {
                    let r_obj = rung.as_object().with_context(|| {
                        format!("{ctx}: component `{cname}` ladder[{ri}] must be object")
                    })?;
                    validate_v2_patch(r_obj, &format!("{ctx} ({id}) component `{cname}`[{ri}]"))?;
                }
            }
        }
    }
    Ok(())
}

fn validate_overlay_node(node: &Value, ctx: &str) -> Result<()> {
    let map = node
        .as_object()
        .with_context(|| format!("{ctx}: overlay node must be a JSON object"))?;
    validate_v2_patch(map, ctx)?;
    if let Some(scoped) = map.get("scoped")
        && !scoped.is_null()
    {
        let arr = scoped
            .as_array()
            .with_context(|| format!("{ctx}: `scoped` must be an array"))?;
        for (idx, item) in arr.iter().enumerate() {
            let item_obj = item
                .as_object()
                .with_context(|| format!("{ctx}: scoped[{idx}] must be a JSON object"))?;
            validate_v2_patch(item_obj, &format!("{ctx}.scoped[{idx}]"))?;
        }
    }
    if let Some(children) = map.get("overlays")
        && !children.is_null()
    {
        let child_map = children
            .as_object()
            .with_context(|| format!("{ctx}: nested `overlays` must be an object"))?;
        for (k, child) in child_map {
            validate_overlay_node(child, &format!("{ctx}.{k}"))?;
        }
    }
    Ok(())
}

/// Validates an overlays.json document recursively against standalone rules.
pub(super) fn validate_v2_overlay(doc: &Value, ctx: &str) -> Result<()> {
    let root = doc
        .as_object()
        .with_context(|| format!("{ctx}: overlays document must be a JSON object"))?;
    if let Some(kind) = root.get("kind")
        && kind.as_str() != Some("overlays")
    {
        bail!("{ctx}: expected kind `overlays`");
    }
    validate_v2_patch(root, ctx)?;
    if let Some(overlays) = root.get("overlays")
        && !overlays.is_null()
    {
        let map = overlays
            .as_object()
            .with_context(|| format!("{ctx}: `overlays` must be a JSON object"))?;
        for (backend, node) in map {
            validate_overlay_node(node, &format!("{ctx}.overlays.{backend}"))?;
        }
    }
    Ok(())
}

pub(super) fn parse_min_gate(gate: &str) -> Result<semver::Version> {
    let trimmed = gate.trim();
    let raw = trimmed.strip_prefix(">=").unwrap_or(trimmed).trim();
    let raw = raw.strip_prefix('v').unwrap_or(raw);
    semver::Version::parse(raw).with_context(|| format!("invalid min_tesserax gate `{gate}`"))
}

fn check_min_gate(label: &str, gate: &str, version: &str) -> Result<()> {
    let floor = parse_min_gate(gate)?;
    let have_raw = version.trim();
    let have = semver::Version::parse(have_raw.strip_prefix('v').unwrap_or(have_raw)).ok();
    if !have.is_some_and(|v| v >= floor) {
        bail!(
            "`{label}` requires tesserax {gate} (installed: {version}); \
             run `kindling system components update tesserax`"
        );
    }
    Ok(())
}

/// Computes `(base_floor, variant_floors)` for a v2 model doc.
pub(super) fn v2_min_tesserax_floors(doc: &Value) -> (String, BTreeMap<String, String>) {
    let mut base = semver::Version::parse(MIN_TESSERAX_V2).expect("valid v2 floor");
    for gate in [
        doc["min_tesserax"].as_str(),
        doc["base"]["min_tesserax"].as_str(),
    ]
    .into_iter()
    .flatten()
    {
        if let Ok(v) = parse_min_gate(gate)
            && v > base
        {
            base = v;
        }
    }
    let mut variants = BTreeMap::new();
    if let Some(arr) = doc["variants"].as_array() {
        for v in arr {
            if let (Some(name), Some(gate)) = (v["name"].as_str(), v["min_tesserax"].as_str())
                && let Ok(ver) = parse_min_gate(gate)
                && ver > base
            {
                variants.insert(name.to_string(), ver.to_string());
            }
        }
    }
    (base.to_string(), variants)
}

/// Checks v2 minimum engine version gates, skipping retired variants.
pub(super) fn check_v2_version(
    id: &str,
    doc: &Value,
    version: &str,
    variant: Option<&str>,
) -> Result<()> {
    if !engine_at_least(version, MIN_TESSERAX_V2) {
        bail!(
            "`{id}` requires tesserax >={MIN_TESSERAX_V2} (installed: {version}); \
             run `kindling system components update tesserax`"
        );
    }
    for gate in [
        doc["min_tesserax"].as_str(),
        doc["base"]["min_tesserax"].as_str(),
    ]
    .into_iter()
    .flatten()
    {
        check_min_gate(id, gate, version)?;
    }
    let variants = doc["variants"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    if let Some(want) = variant.map(str::trim).filter(|s| !s.is_empty()) {
        if let Some(v) = variants.iter().find(|v| v["name"].as_str() == Some(want))
            && let Some(gate) = v["min_tesserax"].as_str()
        {
            check_min_gate(&format!("{id} (variant {want})"), gate, version)?;
        }
    } else if !variants.is_empty() {
        let active: Vec<&Value> = variants
            .iter()
            .filter(|v| v["status"].as_str() != Some("retired"))
            .collect();
        if !active.is_empty() {
            let have_raw = version.trim();
            let have = semver::Version::parse(have_raw.strip_prefix('v').unwrap_or(have_raw)).ok();
            let mut any_ok = false;
            let mut lowest: Option<(semver::Version, &str)> = None;
            for v in &active {
                match v["min_tesserax"].as_str() {
                    None => any_ok = true,
                    Some(g) => {
                        let floor = parse_min_gate(g)?;
                        if have.as_ref().is_some_and(|h| *h >= floor) {
                            any_ok = true;
                        } else if lowest.as_ref().is_none_or(|(cur, _)| floor < *cur) {
                            lowest = Some((floor, g));
                        }
                    }
                }
            }
            if !any_ok && let Some((_, gate)) = lowest {
                check_min_gate(id, gate, version)?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod validate_test;
