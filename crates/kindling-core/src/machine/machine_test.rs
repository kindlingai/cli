use super::*;
use kindling_testkit::temp_state_dir as temp_root;
use kindling_testkit_core::host::*;
use std::fs;

#[cfg(unix)]
#[tokio::test]
async fn probe_needs_advertisement() {
    let root = temp_root("loader-probe");
    let bin = root.join("tesserax");
    let current = root.join("current");
    std::os::unix::fs::symlink(&bin, &current).unwrap();
    for &(json, status, supported) in LOADER_CASES {
        write_engine(&bin, &format!("echo '{json}'\nexit {status}"));
        let resolved = require_loader_owner(&current, &root).await;
        assert_eq!(resolved.is_ok(), supported);
        if supported {
            assert_eq!(resolved.unwrap(), bin.canonicalize().unwrap());
        }
    }
    fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn routes_from_cli() {
    use crate::surface::WorkloadRoutes;

    let root = temp_root("cli-json-routes");
    let paths = Paths::resolve(Some(root.clone())).unwrap();
    let bin = root.join("tesserax");
    write_engine(&bin, ROUTES);
    let routes = read_workload_routes(&bin, &paths).await;
    assert_eq!(
        routes.matches("/v1/brand-new"),
        Some(("novel", "/v1/brand-new"))
    );
    assert_eq!(routes.matches("/v1/chat/completions"), None);

    // Old or failing engines have no routes of their own.
    for body in [r#"echo '{"env":[]}'"#, "exit 1"] {
        write_engine(&bin, body);
        let routes = read_workload_routes(&bin, &paths).await;
        assert_eq!(&routes, WorkloadRoutes::without_engine(), "{body}");
    }
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn macos_detects_metal() {
    let d = Devices::new("macos");
    let got = detect_backend_from_fs("macos", "aarch64", &d.dev, &d.sys, &d.smi);
    assert_eq!(got, "metal");
}
#[test]
fn linux_probes_backends() {
    let d = Devices::new("linux");
    let probe = || detect_backend_from_fs("linux", "x86_64", &d.dev, &d.sys, &d.smi);
    assert_eq!(probe(), "host");
    for (node, vendor, expected) in [
        ("renderD128", "0x1002\n", "host"),
        ("renderD129", "0x8086\n", "intel"),
    ] {
        d.render(node, vendor);
        assert_eq!(probe(), expected, "{node}");
    }
    fs::write(d.dev.join("kfd"), b"").unwrap();
    assert_eq!(probe(), "rocm");
    fs::write(&d.smi, b"").unwrap();
    assert_eq!(probe(), "cuda");
    fs::remove_file(&d.smi).unwrap();
    fs::write(d.dev.join("nvidia0"), b"").unwrap();
    assert_eq!(probe(), "cuda");
}

#[test]
fn longest_mount_wins() {
    let mounts = [
        (Path::new("/"), 1u64),
        (Path::new("/data"), 2),
        (Path::new("/data2"), 3),
    ];
    let pick = |p: &str| longest_mount(Path::new(p), mounts.iter().copied());
    assert_eq!(pick("/data/models/x"), Some(2));
    assert_eq!(pick("/data2/x"), Some(3));
    assert_eq!(pick("/other"), Some(1));
    assert_eq!(
        longest_mount(Path::new("/x"), std::iter::empty::<(&Path, u64)>()),
        None
    );
}

#[test]
fn native_backend_known() {
    let backend = detect_backend_native();
    assert!(matches!(
        backend,
        "metal" | "cuda" | "rocm" | "intel" | "host"
    ));
}

#[test]
fn base_env_minimal() {
    let home = Path::new("kindling-home");
    let mut cmd = std::process::Command::new("x");
    apply_base_env(&mut cmd, home);
    let envs = environment(&cmd);
    assert_eq!(envs["HOME"], home.as_os_str());
    #[cfg(unix)]
    assert_eq!(envs["PATH"], "/usr/bin:/bin");
    #[cfg(windows)]
    {
        assert_eq!(envs["USERPROFILE"], home.as_os_str());
        assert!(envs["PATH"].to_string_lossy().contains("System32"));
    }
    assert!(!envs.contains_key("HF_TOKEN"));
}

#[test]
fn passes_k8s_vars() {
    for &var in GPU_VARS {
        assert!(GPU_ENV_PASS_THROUGH.contains(&var), "missing {var}");
    }
}

#[test]
fn env_propagates_p2p() {
    let root = temp_root("p2p-env");
    let paths = Paths::with_root(root.clone(), crate::paths::InstallMode::User);
    let envs_of = |p2p: P2pEnv| {
        let mut cmd = Command::new("tesserax");
        apply_tesserax_env(&mut cmd, &paths, None, None, p2p);
        environment(cmd.as_std())
    };
    let policy = |p2p, p2p_seed| P2pEnv { p2p, p2p_seed };
    let disabled = policy(false, false);
    let seeding = policy(true, true);
    for (policy, no_p2p, seed) in [
        (P2pEnv::default(), None, None),
        (disabled, Some("1"), None),
        (seeding, None, Some("1")),
    ] {
        let env = envs_of(policy);
        let value = |key: &str| env.get(key).and_then(|v| v.to_str());
        assert_eq!(value("TESSERA_NO_P2P"), no_p2p, "{policy:?}");
        assert_eq!(value("TESSERA_P2P_SEED"), seed, "{policy:?}");
    }

    // Persisted local.toml settings propagate through P2pEnv::from_paths.
    paths.ensure_layout().unwrap();
    let mut cfg = crate::local_state::LocalConfig::default();
    cfg.settings.p2p.p2p = Some(false);
    cfg.settings.p2p.p2p_seed = Some(true);
    crate::local_state::save_local_config(&paths, &cfg).unwrap();
    assert_eq!(
        P2pEnv::from_paths(&paths, false, false),
        policy(false, true)
    );
    // --no-p2p overrides local.toml seeding unless --p2p-seed also passed.
    assert_eq!(P2pEnv::from_paths(&paths, true, false), disabled);

    let _ = fs::remove_dir_all(&root);
}

#[cfg(unix)]
const LOADER_CASES: &[(&str, i32, bool)] = &[
    (r#"{"env":["MODEL_LOADER_LOCAL_TOKEN"]}"#, 0, false),
    (r#"{"env":["MODEL_LOADER_LOCAL_OWNER"]}"#, 1, false),
    (
        r#"{"env":["MODEL_LOADER_LOCAL_TOKEN","MODEL_LOADER_LOCAL_OWNER"]}"#,
        0,
        true,
    ),
];

pub const GPU_VARS: &[&str] = &[
    "CUDA_VISIBLE_DEVICES",
    "NVIDIA_VISIBLE_DEVICES",
    "NVIDIA_DRIVER_CAPABILITIES",
    "ROCR_VISIBLE_DEVICES",
    "HIP_VISIBLE_DEVICES",
    "HSA_OVERRIDE_GFX_VERSION",
];
