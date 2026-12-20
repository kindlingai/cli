use super::*;
/// Machine ID: state file, daemon, `desired.json`, then hostname match.
pub(crate) async fn resolve_linked_machine_id(
    paths: &Paths,
    client: &Client,
    portal_base: &str,
    user_token: &str,
    status_machine_id: Option<&str>,
) -> Result<String> {
    // 1. `<state>/machine_id`
    if let Some(id) = read_trimmed_secret(&paths.machine_id_file()) {
        return Ok(id);
    }
    // 2. Daemon status: `control.sock` or `/kindling/status`.
    if let Some(id) = status_machine_id.map(str::trim).filter(|s| !s.is_empty()) {
        let _ = write_atomic(
            &paths.machine_id_file(),
            format!("{id}\n").as_bytes(),
            false,
        );
        return Ok(id.to_string());
    }
    // 3. `desired.json` `local_network.self_id`.
    if let Some(persisted) = crate::local_state::load_persisted_desired(paths)
        && let Some(ln) = persisted.desired.local_network
        && !ln.self_id.trim().is_empty()
    {
        let _ = write_atomic(
            &paths.machine_id_file(),
            format!("{}\n", ln.self_id.trim()).as_bytes(),
            false,
        );
        return Ok(ln.self_id);
    }

    // Fallback: query Portal's machine list and match by local hostname.
    let url = format!("{}/api/v1/machines", portal_base.trim_end_matches('/'));
    if let Ok(resp) = client
        .get(&url)
        .header("X-Protocol-Version", PROTOCOL_VERSION)
        .bearer_auth(user_token)
        .send()
        .await
        && resp.status().is_success()
        && let Ok(val) = resp.json::<Value>().await
        && let Some(arr) = val.get("machines").and_then(|m| m.as_array())
    {
        let local_host = get_hostname().to_ascii_lowercase();
        let matches: Vec<&str> = arr
            .iter()
            .filter(|m| {
                m.get("hostname")
                    .and_then(|h| h.as_str())
                    .is_some_and(|h| h.to_ascii_lowercase() == local_host)
            })
            .filter_map(|m| m.get("id").and_then(|id| id.as_str()))
            .collect();
        if matches.len() == 1 {
            let id = matches[0].to_string();
            let _ = write_atomic(
                &paths.machine_id_file(),
                format!("{id}\n").as_bytes(),
                false,
            );
            return Ok(id);
        }
    }

    bail!(
        "could not determine the Portal machine ID for this host (missing {}). Run `kindling auth link` or check `kindling status`.",
        paths.machine_id_file().display()
    )
}

#[derive(Debug, Clone)]
pub(crate) struct PortalCreatedInstance {
    pub id: String,
    pub catalog_id: String,
    pub model_name: Option<String>,
}

/// Forwards `serve -d` through Portal on linked machines.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn portal_serve_instance(
    client: &Client,
    portal_base: &str,
    user_token: &str,
    machine_id: &str,
    model_query: &str,
    (profile, variant): (Option<&str>, Option<&str>),
    knobs: &InstanceKnobs,
) -> Result<PortalCreatedInstance> {
    let base = portal_base.trim_end_matches('/');
    let catalog_url = format!("{base}/api/v1/machines/{machine_id}/catalog");
    let cat_resp = client
        .get(&catalog_url)
        .header("X-Protocol-Version", PROTOCOL_VERSION)
        .bearer_auth(user_token)
        .send()
        .await
        .with_context(|| format!("failed to fetch Portal machine catalog from {catalog_url}"))?;

    if !cat_resp.status().is_success() {
        let status = cat_resp.status();
        let body = cat_resp.text().await.unwrap_or_default();
        bail!(
            "failed to load machine catalog from Portal ({})",
            format_portal_http_error(status, &body)
        );
    }

    let catalog_json: Value = cat_resp
        .json()
        .await
        .context("failed to decode Portal machine catalog JSON")?;

    let mut body = serde_json::Map::new();
    let fallback_id = if let Some(v) = variant.map(str::trim).filter(|s| !s.is_empty()) {
        let model_id = response_model_id(&catalog_json, model_query)?;
        body.insert(
            "v2".to_string(),
            json!({ "model_id": model_id, "variant": v }),
        );
        model_id
    } else {
        let catalog_id = response_catalog_id(&catalog_json, model_query)?;
        body.insert("catalog_id".to_string(), Value::String(catalog_id.clone()));
        if let Some(p) = profile {
            body.insert("profile".to_string(), Value::String(p.to_string()));
        }
        catalog_id
    };
    let mut knobs_map = serde_json::Map::new();
    if let Some(v) = knobs.max_model_len {
        knobs_map.insert("max_model_len".to_string(), Value::from(v));
    }
    if let Some(v) = knobs.slots {
        knobs_map.insert("slots".to_string(), Value::from(v));
    }
    if let Some(v) = knobs.kv_cache_tokens {
        knobs_map.insert("kv_cache_tokens".to_string(), Value::from(v));
    }
    if let Some(ref v) = knobs.served_model_name {
        knobs_map.insert("served_model_name".to_string(), Value::String(v.clone()));
    }
    if let Some(ref v) = knobs.default_reasoning_effort {
        knobs_map.insert(
            "default_reasoning_effort".to_string(),
            Value::String(v.clone()),
        );
    }
    if !knobs_map.is_empty() {
        body.insert("knobs".to_string(), Value::Object(knobs_map));
    }

    let create_url = format!("{base}/api/v1/machines/{machine_id}/instances");
    let create_resp = client
        .post(&create_url)
        .header("X-Protocol-Version", PROTOCOL_VERSION)
        .header("X-Kindling", "1")
        .bearer_auth(user_token)
        .json(&Value::Object(body))
        .send()
        .await
        .with_context(|| format!("failed to create Portal instance at {create_url}"))?;

    let status = create_resp.status();
    if !status.is_success() {
        let err_body = create_resp.text().await.unwrap_or_default();
        bail!(
            "Portal rejected instance deployment ({})",
            format_portal_http_error(status, &err_body)
        );
    }

    let resp_json: Value = create_resp
        .json()
        .await
        .context("failed to decode Portal create-instance response")?;
    let inst = resp_json.get("instance").unwrap_or(&resp_json);
    let id = inst
        .get("id")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown")
        .to_string();
    let returned_catalog = inst
        .get("catalog_id")
        .and_then(|v| v.as_str())
        .unwrap_or(&fallback_id)
        .to_string();
    let model_name = inst
        .get("knobs")
        .and_then(|k| k.get("served_model_name"))
        .and_then(|v| v.as_str())
        .or_else(|| inst.get("model_name").and_then(|v| v.as_str()))
        .map(str::to_string);

    Ok(PortalCreatedInstance {
        id,
        catalog_id: returned_catalog,
        model_name,
    })
}

/// Resolves a model query to a Portal v2 `model_id`.
pub(super) fn response_model_id(catalog: &Value, query: &str) -> Result<String> {
    let needle = query.trim();
    if needle.is_empty() {
        bail!("model or catalog ID must not be empty");
    }
    let eq = |s: &str| s.eq_ignore_ascii_case(needle);

    if let Some(models) = catalog.get("models").and_then(|m| m.as_array()) {
        for m in models {
            if let Some(mid) = m.get("id").and_then(Value::as_str)
                && mid == needle
            {
                return Ok(mid.to_string());
            }
        }
        for m in models {
            if let Some(mid) = m.get("id").and_then(Value::as_str)
                && eq(mid)
            {
                return Ok(mid.to_string());
            }
        }
        for m in models {
            let Some(mid) = m.get("id").and_then(Value::as_str) else {
                continue;
            };
            if m.get("title").and_then(Value::as_str).is_some_and(eq) {
                return Ok(mid.to_string());
            }
            if let Some(vars) = m.get("variants").and_then(Value::as_array)
                && vars.iter().any(|var| {
                    var.get("id").and_then(Value::as_str).is_some_and(eq)
                        || var
                            .get("default_model_name")
                            .and_then(Value::as_str)
                            .is_some_and(eq)
                })
            {
                return Ok(mid.to_string());
            }
        }
    }

    if let Some(items) = catalog.get("items").and_then(Value::as_array) {
        for item in items {
            let Some(mid) = item.get("model_id").and_then(Value::as_str) else {
                continue;
            };
            let matches = eq(mid)
                || item.get("id").and_then(Value::as_str).is_some_and(eq)
                || item.get("title").and_then(Value::as_str).is_some_and(eq)
                || item
                    .get("default_model_name")
                    .and_then(Value::as_str)
                    .is_some_and(eq);
            if matches {
                return Ok(mid.to_string());
            }
        }
    }

    bail!("model `{needle}` was not found in the Portal catalog for this machine")
}

/// Resolves a model or catalog ID against a Portal catalog.
pub(super) fn response_catalog_id(catalog: &Value, query: &str) -> Result<String> {
    let needle = query.trim();
    if needle.is_empty() {
        bail!("model or catalog ID must not be empty");
    }
    let needle_lower = needle.to_ascii_lowercase();

    #[derive(Clone)]
    struct Candidate {
        catalog_id: String,
        model_id: Option<String>,
        title: Option<String>,
        default_model_name: Option<String>,
        fits: bool,
    }

    let mut candidates: Vec<Candidate> = Vec::new();
    let mut model_recommended: Vec<(String, Option<String>, String)> = Vec::new();

    if let Some(models) = catalog.get("models").and_then(|m| m.as_array()) {
        for m in models {
            let model_id = m.get("id").and_then(|v| v.as_str()).map(str::to_string);
            let title = m.get("title").and_then(|v| v.as_str()).map(str::to_string);
            let rec_id = m
                .get("recommended_variant_id")
                .and_then(|v| v.as_str())
                .map(str::to_string);

            let mut first_fitting: Option<String> = None;
            let mut first_any: Option<String> = None;

            if let Some(variants) = m.get("variants").and_then(|v| v.as_array()) {
                for var in variants {
                    let Some(var_id) = var.get("id").and_then(|v| v.as_str()) else {
                        continue;
                    };
                    let fits = var.get("fits").and_then(|v| v.as_bool()).unwrap_or(true);
                    if first_any.is_none() {
                        first_any = Some(var_id.to_string());
                    }
                    if fits && first_fitting.is_none() {
                        first_fitting = Some(var_id.to_string());
                    }
                    candidates.push(Candidate {
                        catalog_id: var_id.to_string(),
                        model_id: model_id.clone(),
                        title: title.clone(),
                        default_model_name: var
                            .get("default_model_name")
                            .and_then(|v| v.as_str())
                            .map(str::to_string),
                        fits,
                    });
                }
            }

            if let Some(mid) = model_id
                && let Some(chosen) = rec_id.or(first_fitting).or(first_any)
            {
                model_recommended.push((mid, title, chosen));
            }
        }
    }

    if let Some(items) = catalog.get("items").and_then(|v| v.as_array()) {
        for item in items {
            let Some(cid) = item.get("id").and_then(|v| v.as_str()) else {
                continue;
            };
            if candidates.iter().any(|c| c.catalog_id == cid) {
                continue;
            }
            candidates.push(Candidate {
                catalog_id: cid.to_string(),
                model_id: item
                    .get("model_id")
                    .and_then(|v| v.as_str())
                    .map(str::to_string),
                title: item
                    .get("title")
                    .and_then(|v| v.as_str())
                    .map(str::to_string),
                default_model_name: item
                    .get("default_model_name")
                    .and_then(|v| v.as_str())
                    .map(str::to_string),
                fits: item.get("fits").and_then(|v| v.as_bool()).unwrap_or(true),
            });
        }
    }

    // 1. Exact catalog_id match (case-sensitive, then case-insensitive).
    if let Some(c) = candidates.iter().find(|c| c.catalog_id == needle) {
        return Ok(c.catalog_id.clone());
    }
    if let Some(c) = candidates
        .iter()
        .find(|c| c.catalog_id.eq_ignore_ascii_case(needle))
    {
        return Ok(c.catalog_id.clone());
    }

    // 2. Exact model_id match -> recommended/fitting variant.
    if let Some((_, _, chosen)) = model_recommended
        .iter()
        .find(|(mid, _, _)| mid.eq_ignore_ascii_case(needle))
    {
        return Ok(chosen.clone());
    }

    // 3. Exact default_model_name or title match (prefer fitting variant).
    if let Some(c) = candidates
        .iter()
        .filter(|c| c.fits)
        .find(|c| {
            c.default_model_name
                .as_deref()
                .is_some_and(|n| n.eq_ignore_ascii_case(needle))
                || c.title
                    .as_deref()
                    .is_some_and(|t| t.eq_ignore_ascii_case(needle))
                || c.model_id
                    .as_deref()
                    .is_some_and(|m| m.eq_ignore_ascii_case(needle))
        })
        .or_else(|| {
            candidates.iter().find(|c| {
                c.default_model_name
                    .as_deref()
                    .is_some_and(|n| n.eq_ignore_ascii_case(needle))
                    || c.title
                        .as_deref()
                        .is_some_and(|t| t.eq_ignore_ascii_case(needle))
                    || c.model_id
                        .as_deref()
                        .is_some_and(|m| m.eq_ignore_ascii_case(needle))
            })
        })
    {
        return Ok(c.catalog_id.clone());
    }

    // 4. Unique substring match on catalog_id / model_id / default_model_name.
    let mut sub_matches: Vec<&Candidate> = candidates
        .iter()
        .filter(|c| {
            c.catalog_id.to_ascii_lowercase().contains(&needle_lower)
                || c.model_id
                    .as_deref()
                    .is_some_and(|m| m.to_ascii_lowercase().contains(&needle_lower))
                || c.default_model_name
                    .as_deref()
                    .is_some_and(|n| n.to_ascii_lowercase().contains(&needle_lower))
        })
        .collect();
    if sub_matches.len() > 1 {
        let fitting: Vec<&Candidate> = sub_matches.iter().copied().filter(|c| c.fits).collect();
        if fitting.len() == 1 {
            sub_matches = fitting;
        }
    }
    if sub_matches.len() == 1 {
        return Ok(sub_matches[0].catalog_id.clone());
    }

    let available: Vec<String> = candidates
        .iter()
        .take(8)
        .map(|c| c.catalog_id.clone())
        .collect();
    if available.is_empty() {
        bail!("model `{needle}` was not found in the Portal catalog for this machine");
    }
    bail!(
        "model `{needle}` was not found in the Portal catalog for this machine (available: {})",
        available.join(", ")
    )
}

#[derive(Debug, Clone)]
pub(crate) struct PortalStoppedInstance {
    pub id: String,
    pub label: String,
}

#[derive(Debug, Clone)]
struct PortalInstanceSummary {
    id: String,
    catalog_id: String,
    model_name: Option<String>,
    desired: String,
}

/// Forwards `stop` through Portal on linked machines.
pub(crate) async fn portal_stop_instances(
    client: &Client,
    portal_base: &str,
    user_token: &str,
    machine_id: &str,
    target: Option<&str>,
    all: bool,
    fallback_local_instances: &[(String, String, String)],
) -> Result<Vec<PortalStoppedInstance>> {
    let base = portal_base.trim_end_matches('/');
    let mut instances = fetch_portal_machine_instances(client, base, user_token, machine_id)
        .await
        .unwrap_or_default();

    if instances.is_empty() && !fallback_local_instances.is_empty() {
        instances = fallback_local_instances
            .iter()
            .map(|(id, model_name, catalog_id)| PortalInstanceSummary {
                id: id.clone(),
                catalog_id: catalog_id.clone(),
                model_name: Some(model_name.clone()),
                desired: "running".to_string(),
            })
            .collect();
    }

    let to_stop: Vec<(String, String)> = if all {
        instances
            .iter()
            .filter(|i| i.desired != "stopped")
            .map(|i| {
                let label = i
                    .model_name
                    .clone()
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| i.catalog_id.clone());
                (i.id.clone(), label)
            })
            .collect()
    } else {
        let needle = target.unwrap_or("").trim();
        if needle.is_empty() {
            bail!("specify an instance ID / model name or pass --all");
        }
        let matched = match_portal_instances(&instances, needle)?;
        if matched.is_empty() {
            // Unlisted but valid-looking IDs may still be PATCHed.
            if crate::recipe::is_valid_instance_id(needle) {
                vec![(needle.to_string(), needle.to_string())]
            } else {
                bail!("no Portal instance on machine `{machine_id}` matches `{needle}`");
            }
        } else {
            matched
        }
    };

    let mut stopped = Vec::with_capacity(to_stop.len());
    for (id, label) in to_stop {
        let patch_url = format!("{base}/api/v1/instances/{id}");
        let resp = client
            .patch(&patch_url)
            .header("X-Protocol-Version", PROTOCOL_VERSION)
            .header("X-Kindling", "1")
            .bearer_auth(user_token)
            .json(&json!({ "desired": "stopped" }))
            .send()
            .await
            .with_context(|| format!("failed to stop Portal instance `{id}` at {patch_url}"))?;

        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            bail!(
                "Portal rejected stop for instance `{id}` ({})",
                format_portal_http_error(status, &body)
            );
        }
        stopped.push(PortalStoppedInstance { id, label });
    }

    Ok(stopped)
}

async fn fetch_portal_machine_instances(
    client: &Client,
    portal_base: &str,
    user_token: &str,
    machine_id: &str,
) -> Result<Vec<PortalInstanceSummary>> {
    let url = format!("{portal_base}/api/v1/machines/{machine_id}");
    let resp = client
        .get(&url)
        .header("X-Protocol-Version", PROTOCOL_VERSION)
        .bearer_auth(user_token)
        .send()
        .await?;
    if !resp.status().is_success() {
        bail!("HTTP {}", resp.status().as_u16());
    }
    let val: Value = resp.json().await?;
    let machine_obj = val.get("machine").unwrap_or(&val);
    let Some(arr) = machine_obj.get("instances").and_then(|v| v.as_array()) else {
        return Ok(Vec::new());
    };
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(id) = item.get("id").and_then(|v| v.as_str()) else {
            continue;
        };
        let catalog_id = item
            .get("catalog_id")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let model_name = item
            .get("knobs")
            .and_then(|k| k.get("served_model_name"))
            .and_then(|v| v.as_str())
            .or_else(|| item.get("model_name").and_then(|v| v.as_str()))
            .or_else(|| item.get("default_model_name").and_then(|v| v.as_str()))
            .map(str::to_string);
        let desired = item
            .get("desired")
            .and_then(|v| v.as_str())
            .unwrap_or("running")
            .to_string();
        out.push(PortalInstanceSummary {
            id: id.to_string(),
            catalog_id,
            model_name,
            desired,
        });
    }
    Ok(out)
}

fn match_portal_instances(
    instances: &[PortalInstanceSummary],
    needle: &str,
) -> Result<Vec<(String, String)>> {
    let needle_lower = needle.to_ascii_lowercase();
    let label_for = |i: &PortalInstanceSummary| {
        i.model_name
            .clone()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| i.catalog_id.clone())
    };

    // 1. Exact ID match
    if let Some(inst) = instances.iter().find(|i| i.id == needle) {
        return Ok(vec![(inst.id.clone(), label_for(inst))]);
    }

    // 2. Exact model_name or catalog_id match (prefer non-stopped)
    let mut exact: Vec<&PortalInstanceSummary> = instances
        .iter()
        .filter(|i| i.desired != "stopped")
        .filter(|i| {
            i.model_name
                .as_deref()
                .is_some_and(|n| n.to_ascii_lowercase() == needle_lower)
                || i.catalog_id.to_ascii_lowercase() == needle_lower
        })
        .collect();
    if exact.is_empty() {
        exact = instances
            .iter()
            .filter(|i| {
                i.model_name
                    .as_deref()
                    .is_some_and(|n| n.to_ascii_lowercase() == needle_lower)
                    || i.catalog_id.to_ascii_lowercase() == needle_lower
            })
            .collect();
    }
    if !exact.is_empty() {
        return Ok(exact
            .into_iter()
            .map(|i| (i.id.clone(), label_for(i)))
            .collect());
    }

    // 3. Unique ID prefix match
    let prefix: Vec<&PortalInstanceSummary> = instances
        .iter()
        .filter(|i| i.id.starts_with(needle))
        .collect();
    match prefix.len() {
        0 => Ok(Vec::new()),
        1 => Ok(vec![(prefix[0].id.clone(), label_for(prefix[0]))]),
        _ => {
            let ids: Vec<&str> = prefix.iter().map(|i| i.id.as_str()).collect();
            bail!(
                "ambiguous target `{needle}`; matches multiple Portal instances: {}",
                ids.join(", ")
            );
        }
    }
}
