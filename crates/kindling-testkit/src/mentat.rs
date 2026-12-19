use crate::find_test_binary;
use kindling::components::{ComponentError, ManagerDeps};
use kindling::donate::ComponentResolver;
use kindling::loader::LoaderManager;
use kindling::mentat::MentatManager;
use kindling::net::Interface;
use kindling::paths::{InstallMode, Paths};
use std::fs;
use std::future::Future;
use std::net::{Ipv4Addr, TcpListener};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::process::Command as TokioCommand;
static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);

pub fn temp_paths(prefix: &str) -> (PathBuf, Paths) {
    let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let base = if cfg!(target_os = "macos") {
        PathBuf::from("/tmp")
    } else {
        std::env::temp_dir()
    };
    let root = base.join(format!("km-{prefix}-{}-{n}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let paths = Paths::with_root(root.clone(), InstallMode::User);
    paths.ensure_layout().unwrap();
    (root, paths)
}

pub fn pick_two_distinct_ports() -> (u16, u16) {
    let l1 = TcpListener::bind("127.0.0.1:0").expect("bind port 1");
    let l2 = TcpListener::bind("127.0.0.1:0").expect("bind port 2");
    (
        l1.local_addr().unwrap().port(),
        l2.local_addr().unwrap().port(),
    )
}

pub struct StaticComponentResolver {
    pub bin: PathBuf,
}

impl ComponentResolver for StaticComponentResolver {
    fn ensure_component<'a>(
        &'a self,
        _portal_url: &'a str,
        _paths: &'a Paths,
        _name: &'a str,
        _version: &'a str,
        _backend: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<PathBuf, ComponentError>> + Send + 'a>> {
        let bin = self.bin.clone();
        Box::pin(async move { Ok(bin) })
    }
}

pub fn mock_lan_ifaces() -> Vec<Interface> {
    vec![Interface {
        name: "eth0".to_string(),
        addrs: vec![(Ipv4Addr::new(192, 168, 1, 10), 24)],
        default_route: true,
        rdma: vec![],
    }]
}

pub fn cmd_args(cmd: &TokioCommand) -> Vec<String> {
    cmd.as_std()
        .get_args()
        .map(|s| s.to_string_lossy().into_owned())
        .collect()
}

pub async fn attach_managers(paths: &Paths) -> (Arc<MentatManager>, Arc<LoaderManager>) {
    let mentat = mentat_manager(paths);
    let fake_loader = find_test_binary("fake_model_loader");
    let loader = LoaderManager::with_deps(ManagerDeps::custom(
        paths.clone(),
        "http://127.0.0.1:9".to_string(),
        "metal".to_string(),
        Arc::new(StaticComponentResolver { bin: fake_loader }),
        true,
        Arc::new(mock_lan_ifaces),
    ));
    loader.attach_mentat(Arc::clone(&mentat)).await;
    (mentat, loader)
}

use kindling_core::proto::{ClusterSpec, MentatClusterSpec};
pub fn mesh_cluster() -> ClusterSpec {
    ClusterSpec {
        run_id: "run000000001".to_string(),
        rank: 0,
        peers: vec!["127.0.0.1:29500".into(), "127.0.0.1:29501".into()],
        verbs: vec!["mlx5_0".into()],
        launch_at: Some(1_700_000_000),
        mentat: Some(MentatClusterSpec {
            group: "qwen-cluster".to_string(),
            ranks: 2,
            head: Some("192.168.1.10".to_string()),
            shape: Some("ring".to_string()),
            peer_port: Some(29510),
        }),
    }
}

pub fn mentat_manager(paths: &Paths) -> Arc<MentatManager> {
    let fake_mentatd = find_test_binary("fake_mentatd");

    MentatManager::with_deps(ManagerDeps::custom(
        paths.clone(),
        "http://127.0.0.1:9".to_string(),
        "metal".to_string(),
        Arc::new(StaticComponentResolver { bin: fake_mentatd }),
        true,
        Arc::new(mock_lan_ifaces),
    ))
}

pub fn local_mentat() -> (kindling_core::proto::DesiredMentat, u16, u16) {
    let (ctrl_port, http_port) = pick_two_distinct_ports();
    let valid_spec = kindling_core::proto::DesiredMentat {
        version: "0.28.0".to_string(),
        bind: "127.0.0.1".to_string(),
        port: ctrl_port,
        http_port: Some(http_port),
        universe: Some("kd-acct1".to_string()),
        peers: vec![
            "192.168.1.20:6379".to_string(),
            "10.99.0.5:6379".to_string(),
            "8.8.8.8:6379".to_string(),
            "not-an-addr".to_string(),
        ],
        secret: "mentat-only-secret-value-0123456789abcdef".to_string(),
    };
    (valid_spec, ctrl_port, http_port)
}
