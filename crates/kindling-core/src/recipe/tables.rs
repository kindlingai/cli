use super::*;
fn validate_serve_table(
    serve: &toml::Table,
    ctx: &str,
    keys: &RecipeKeys,
) -> Result<Option<String>, RecipeError> {
    let mut served_model_name = None;
    // Value rules follow `safe_serve_entry` in `frontend/recipe/src/lib.rs`.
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
            // Cli-only type checks: `crates/kindling-app/tests/recipe_vectors/managed.txt`.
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

/// `[serve]` and `[weights.extra]` as tesserax resolves `profile`.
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

/// `[serve].task` after the profile overlay and `unset`.
pub(crate) fn effective_task(root: &toml::Table, profile: Option<&str>) -> Option<String> {
    let (serve, _) = effective_tables(root, profile);
    serve.get("task")?.as_str().map(str::to_string)
}

/// Rejects live keys on other tasks. Returns whether live.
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
        // `voc_strides`/`codec_path` also serve `speech`, so only live needs `tts`.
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
        if !is_config_key(k) {
            return Err(RecipeError::new(format!(
                "config key `{k}` at `{ctx}` must be a 1- or 2-segment safe identifier"
            )));
        }
        check_strings_recursive(v, &format!("{ctx}.{k}"), true)?;
    }
    Ok(())
}

/// Draft tables take `lower`. `spec:` knobs belong on target.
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

/// Rejects what Tessera's `Filter` would, before a user boots it.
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
    // An unsatisfiable bound pair would silently never select.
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

/// Case-insensitive `*` glob, Tessera's rule for `arch`/`device` filters.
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

/// Flags equally ranked filters Tessera would refuse to pick between.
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

/// Tessera's tie-break: field count, GPU count, min VRAM MiB.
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
    // Each filter's closed host-value interval, `gpus` pins both ends.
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

/// Double-wildcard globs overlap: the middle fits both literals.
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

/// Validates against the installed engine's keys ([`RecipeKeys::current`]).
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
fn validate_recipe_with_keys(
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

    // `--profile` and host filters pick which of these runs.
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

/// Checks a requested `[profile.<name>]` is valid and defined.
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
        format!("recipe has no profiles, cannot use profile `{name}`")
    } else {
        format!(
            "recipe has no profile `{name}` (defined: {})",
            validated.profiles.join(", ")
        )
    }))
}

/// Rejects host paths. `allow_paths` accepts in-tree relative ones (`[config]`).
pub(super) fn check_strings_recursive(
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
