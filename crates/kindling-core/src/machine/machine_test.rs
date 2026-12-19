use super::*;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

fn temp_root(label: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "kindling-machine-test-{label}-{}-{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

#[cfg(unix)]
#[tokio::test]
async fn probe_needs_advertisement() {
    let root = temp_root("loader-probe");
    let bin = root.join("tesserax");
    let current = root.join("current");
    std::os::unix::fs::symlink(&bin, &current).unwrap();
    for (json, status, supported) in [
        (r#"{"env":["MODEL_LOADER_LOCAL_TOKEN"]}"#, 0, false),
        (r#"{"env":["MODEL_LOADER_LOCAL_OWNER"]}"#, 1, false),
        (
            r#"{"env":["MODEL_LOADER_LOCAL_TOKEN","MODEL_LOADER_LOCAL_OWNER"]}"#,
            0,
            true,
        ),
    ] {
        fs::write(
            &bin,
            format!("#!/bin/sh\n[ \"$1\" = --cli-json ] || exit 2\necho '{json}'\nexit {status}\n"),
        )
        .unwrap();
        crate::paths::set_mode(&bin, 0o700).unwrap();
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
    let write = |body: &str| {
        fs::write(
            &bin,
            format!("#!/bin/sh\n[ \"$1\" = --cli-json ] || exit 2\n{body}\n"),
        )
        .unwrap();
        crate::paths::set_mode(&bin, 0o700).unwrap();
    };

    write(
        r#"echo '{"schema":1,"routes":[{"method":"POST","path":"/v1/brand-new","workload":"novel","generation":false}]}'"#,
    );
    let routes = read_workload_routes(&bin, &paths).await;
    assert_eq!(
        routes.matches("/v1/brand-new"),
        Some(("novel", "/v1/brand-new"))
    );
    assert_eq!(routes.matches("/v1/chat/completions"), None);

    // Old or failing engines have no routes of their own.
    for body in [r#"echo '{"env":[]}'"#, "exit 1"] {
        write(body);
        let routes = read_workload_routes(&bin, &paths).await;
        assert_eq!(&routes, WorkloadRoutes::without_engine(), "{body}");
    }
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn macos_detects_metal() {
    let root = temp_root("macos");
    let got = detect_backend_from_fs(
        "macos",
        "aarch64",
        &root.join("dev"),
        &root.join("sys"),
        &root.join("nvidia-smi"),
    );
    assert_eq!(got, "metal");
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn linux_probes_backends() {
    let root = temp_root("linux");
    let dev = root.join("dev");
    let sys = root.join("sys");
    let smi = root.join("nvidia-smi");
    fs::create_dir_all(dev.join("dri")).unwrap();
    fs::create_dir_all(&sys).unwrap();

    // Empty Linux host => "host"
    assert_eq!(
        detect_backend_from_fs("linux", "x86_64", &dev, &sys, &smi),
        "host"
    );

    // Non-Intel DRM render node => still "host"
    fs::write(dev.join("dri/renderD128"), b"").unwrap();
    fs::create_dir_all(sys.join("renderD128/device")).unwrap();
    fs::write(sys.join("renderD128/device/vendor"), "0x1002\n").unwrap();
    assert_eq!(
        detect_backend_from_fs("linux", "x86_64", &dev, &sys, &smi),
        "host"
    );

    // Intel PCI vendor 0x8086 => "intel"
    fs::write(dev.join("dri/renderD129"), b"").unwrap();
    fs::create_dir_all(sys.join("renderD129/device")).unwrap();
    fs::write(sys.join("renderD129/device/vendor"), "0x8086\n").unwrap();
    assert_eq!(
        detect_backend_from_fs("linux", "x86_64", &dev, &sys, &smi),
        "intel"
    );

    // /dev/kfd takes precedence over Intel => "rocm"
    fs::write(dev.join("kfd"), b"").unwrap();
    assert_eq!(
        detect_backend_from_fs("linux", "x86_64", &dev, &sys, &smi),
        "rocm"
    );

    // /usr/bin/nvidia-smi => "cuda"
    fs::write(&smi, b"").unwrap();
    assert_eq!(
        detect_backend_from_fs("linux", "x86_64", &dev, &sys, &smi),
        "cuda"
    );
    fs::remove_file(&smi).unwrap();

    // /dev/nvidia0 => "cuda"
    fs::write(dev.join("nvidia0"), b"").unwrap();
    assert_eq!(
        detect_backend_from_fs("linux", "x86_64", &dev, &sys, &smi),
        "cuda"
    );

    let _ = fs::remove_dir_all(&root);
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
    let envs: std::collections::BTreeMap<_, _> = cmd
        .get_envs()
        .filter_map(|(k, v)| Some((k.to_str()?.to_owned(), v?.to_owned())))
        .collect();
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
    for var in [
        "CUDA_VISIBLE_DEVICES",
        "NVIDIA_VISIBLE_DEVICES",
        "NVIDIA_DRIVER_CAPABILITIES",
        "ROCR_VISIBLE_DEVICES",
        "HIP_VISIBLE_DEVICES",
        "HSA_OVERRIDE_GFX_VERSION",
    ] {
        assert!(
            GPU_ENV_PASS_THROUGH.contains(&var),
            "GPU_ENV_PASS_THROUGH missing {var}"
        );
    }
}

#[test]
fn env_propagates_p2p() {
    let root = temp_root("p2p-env");
    let paths = Paths::with_root(root.clone(), crate::paths::InstallMode::User);
    let envs_of = |p2p: P2pEnv| {
        let mut cmd = Command::new("tesserax");
        apply_tesserax_env(&mut cmd, &paths, None, None, p2p);
        cmd.as_std()
            .get_envs()
            .filter_map(|(k, v)| Some((k.to_str()?.to_owned(), v?.to_str()?.to_owned())))
            .collect::<std::collections::BTreeMap<_, _>>()
    };

    // Default: peer-to-peer on, seeding off -> neither env var set.
    let default_envs = envs_of(P2pEnv::default());
    assert!(!default_envs.contains_key("TESSERA_NO_P2P"));
    assert!(!default_envs.contains_key("TESSERA_P2P_SEED"));

    // Opt-out: TESSERA_NO_P2P=1.
    let no_p2p_envs = envs_of(P2pEnv {
        p2p: false,
        p2p_seed: false,
    });
    assert_eq!(
        no_p2p_envs.get("TESSERA_NO_P2P").map(String::as_str),
        Some("1")
    );
    assert!(!no_p2p_envs.contains_key("TESSERA_P2P_SEED"));

    // Opt-in seeding: TESSERA_P2P_SEED=1.
    let seed_envs = envs_of(P2pEnv {
        p2p: true,
        p2p_seed: true,
    });
    assert!(!seed_envs.contains_key("TESSERA_NO_P2P"));
    assert_eq!(
        seed_envs.get("TESSERA_P2P_SEED").map(String::as_str),
        Some("1")
    );

    // Persisted local.toml settings propagate through P2pEnv::from_paths.
    paths.ensure_layout().unwrap();
    let mut cfg = crate::local_state::LocalConfig::default();
    cfg.settings.p2p = Some(false);
    cfg.settings.p2p_seed = Some(true);
    crate::local_state::save_local_config(&paths, &cfg).unwrap();
    assert_eq!(
        P2pEnv::from_paths(&paths, false, false),
        P2pEnv {
            p2p: false,
            p2p_seed: true,
        }
    );
    // --no-p2p overrides local.toml seeding unless --p2p-seed also passed.
    assert_eq!(
        P2pEnv::from_paths(&paths, true, false),
        P2pEnv {
            p2p: false,
            p2p_seed: false,
        }
    );

    let _ = fs::remove_dir_all(&root);
}
