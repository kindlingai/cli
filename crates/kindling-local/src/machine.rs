use crate::paths::Paths;
use anyhow::{Context, Result};
use kindling_core::machine::run_cli_json;
pub use kindling_core::machine::{
    MachineProbe, P2pEnv, V2Chosen, V2Pick, apply_base_env, apply_gpu_env_passthrough,
    detect_backend_from_fs, detect_backend_native, disk_free_bytes, disk_space_bytes,
    fallback_native_probe, gb_to_bytes, get_hostname, host_available_bytes, is_supported_backend,
    is_supported_gpu_backend, notes_text, parse_machine_json, require_loader_owner, v2_recipe_toml,
};
use kindling_core::surface::{EngineSurface, MIN_SURFACE_SCHEMA};
use std::path::{Path, PathBuf};
use tokio::process::Command;

const MACHINE_PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Persisted P2P policy (`desired.json`/`local.toml`), overlaid by CLI flags.
pub fn p2p_env_from_paths(paths: &Paths, no_p2p_flag: bool, p2p_seed_flag: bool) -> P2pEnv {
    let settings = if crate::local_state::is_linked(paths) {
        crate::local_state::load_persisted_desired(paths).map(|p| p.desired.settings.p2p)
    } else {
        crate::local_state::load_local_config(paths)
            .ok()
            .flatten()
            .map(|c| c.settings.p2p)
    }
    .unwrap_or_default();
    P2pEnv::resolve(no_p2p_flag, p2p_seed_flag, settings.p2p, settings.p2p_seed)
}

/// True for elastic-KV workloads that accept `TESSERA_MEMORY`.
pub fn enforces_engine_memory(workload: &str) -> bool {
    matches!(workload, "" | "llm" | "live")
}

/// `memory_limit_bytes` is a limit a person set, never an estimate.
pub fn apply_tesserax_env(
    cmd: &mut Command,
    paths: &Paths,
    memory_limit_bytes: Option<u64>,
    loader_store: Option<&Path>,
    p2p: P2pEnv,
) {
    apply_base_env(cmd.as_std_mut(), paths.root());
    cmd.env("HF_HOME", paths.hf_dir());
    cmd.env("TESSERA_RECIPES", paths.recipes_dir());
    if let Some(bytes) = memory_limit_bytes {
        cmd.env("TESSERA_MEMORY", bytes.to_string());
    } else {
        cmd.env_remove("TESSERA_MEMORY");
    }
    if let Some(store) = loader_store {
        cmd.env("MODEL_LOADER_STORE", store);
    }
    if !p2p.p2p {
        cmd.env("TESSERA_NO_P2P", "1");
    }
    if p2p.p2p_seed {
        cmd.env("TESSERA_P2P_SEED", "1");
    }
    if let Some(hf_token) = crate::paths::read_trimmed_secret(&paths.hf_token_file()) {
        cmd.env("HF_TOKEN", hf_token);
    }
    apply_gpu_env_passthrough(cmd);
    #[cfg(debug_assertions)]
    for var in [
        "FAKE_MACHINE",
        "FAKE_NEED",
        "FAKE_RSS_MB",
        "FAKE_DEVICE_FREE_GB",
        "FAKE_HOST_AVAILABLE_GB",
        "FAKE_FETCH_STDERR",
        "FAKE_FETCH_DELAY_MS",
        "FAKE_SIZE_DEVICE_FREE",
        "FAKE_SIZE_BACKEND",
        "FAKE_SIZE_PLE",
        "FAKE_JOIN_MS",
        "FAKE_REALTIME",
        "FAKE_DUMP_ENV",
        "FAKE_TUNE_MODE",
        "FAKE_TUNE_DELAY_MS",
        "FAKE_TUNE_VERDICT",
        "FAKE_TUNE_LOG",
        "FAKE_RECIPE_FITS",
        "FAKE_RECIPE_FAIL",
        "FAKE_RECIPE_DELAY_MS",
        "FAKE_RECIPE_P2P_ONLY",
        "FAKE_RECIPE_ZERO_NEED",
        "FAKE_RECIPE_NO_RECIPE",
        "FAKE_RECIPE_EVIL",
        "FAKE_SIZE_FAIL",
    ] {
        if let Ok(val) = std::env::var(var) {
            cmd.env(var, val);
        }
    }
}

/// `--cli-json`. Old/failing engines get [`EngineSurface::without_engine`].
async fn read_engine_surface(bin: &Path, paths: &Paths) -> EngineSurface {
    match run_cli_json(bin, paths.root()).await {
        Ok(stdout) => EngineSurface::from_cli_json(&stdout).unwrap_or_else(|| {
            eprintln!(
                "kindling: {} --cli-json has no routes or recipe keys (schema < {}); update tesserax",
                bin.display(),
                MIN_SURFACE_SCHEMA,
            );
            EngineSurface::without_engine().clone()
        }),
        Err(err) => {
            eprintln!("kindling: {} --cli-json failed ({err:#})", bin.display());
            EngineSurface::without_engine().clone()
        }
    }
}

/// Call before validating/routing: adopts `bin` if it changed.
pub async fn use_engine(bin: &Path, paths: &Paths) {
    type Stamp = (PathBuf, Option<std::time::SystemTime>, u64);
    static ASKED: std::sync::Mutex<Option<Stamp>> = std::sync::Mutex::new(None);

    let Ok(meta) = std::fs::metadata(bin) else {
        return;
    };
    let stamp = (bin.to_path_buf(), meta.modified().ok(), meta.len());
    if ASKED.lock().unwrap_or_else(|e| e.into_inner()).as_ref() == Some(&stamp) {
        return;
    }
    EngineSurface::set_current(read_engine_surface(bin, paths).await);
    *ASKED.lock().unwrap_or_else(|e| e.into_inner()) = Some(stamp);
}

pub async fn probe_machine(tesserax_bin: &Path, paths: &Paths) -> Result<MachineProbe> {
    let mut cmd = Command::new(tesserax_bin);
    cmd.arg("machine").kill_on_drop(true);
    apply_tesserax_env(
        &mut cmd,
        paths,
        None,
        None,
        p2p_env_from_paths(paths, false, false),
    );

    let output = tokio::time::timeout(MACHINE_PROBE_TIMEOUT, cmd.output())
        .await
        .context("tesserax machine timed out")?
        .with_context(|| format!("failed to run {} machine", tesserax_bin.display()))?;
    if !output.status.success() {
        anyhow::bail!("tesserax machine exited with status {}", output.status);
    }

    let stdout =
        String::from_utf8(output.stdout).context("tesserax machine output was not valid UTF-8")?;
    parse_machine_json(&stdout, get_hostname())
}

/// Asks the engine which v2 variant fits here.
pub async fn resolve_v2(
    tesserax_bin: &Path,
    paths: &Paths,
    recipe: &str,
    variant: Option<&str>,
    slots: Option<u64>,
    room_cap_bytes: Option<u64>,
    p2p: P2pEnv,
) -> Result<V2Pick> {
    let mut cmd = Command::new(tesserax_bin);
    cmd.arg("--recipe").arg(recipe);
    if let Some(v) = variant {
        cmd.arg("--variant").arg(v);
    }
    if let Some(n) = slots {
        cmd.arg("--slots").arg(n.to_string());
    }
    cmd.arg("recipe").arg("--json");
    cmd.stdin(std::process::Stdio::null()).kill_on_drop(true);
    apply_tesserax_env(&mut cmd, paths, room_cap_bytes, None, p2p);
    // Clients use their cache if daemon recipe cache is unwritable.
    cmd.env("TESSERA_RECIPES", paths.client_recipes_dir());
    // The engine runs the user's git to fetch the recipe.
    let git = recipe.starts_with("git+");
    if git && let Some(path) = std::env::var_os("PATH") {
        cmd.env("PATH", path);
    }
    let output = cmd
        .output()
        .await
        .with_context(|| format!("failed to run {} recipe", tesserax_bin.display()))?;
    if !output.status.success() {
        anyhow::bail!(
            "tesserax could not resolve {recipe}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    // The engine names the commit it read on stderr.
    if git {
        eprint!("{}", String::from_utf8_lossy(&output.stderr));
    }
    serde_json::from_slice(&output.stdout).context("failed to parse tesserax recipe JSON")
}

#[cfg(test)]
mod machine_test;
