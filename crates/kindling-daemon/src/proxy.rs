use crate::DAEMON_VERSION;
use crate::donate::DonateManager;
use crate::link::ActiveLink;
use crate::machine::MachineProbe;
use crate::metrics::MetricsStore;
use crate::paths::{Paths, write_atomic};
use crate::proto::{
    ControlInstanceView, DecodedApiKey, DesiredSettings, HealthInstance, LocalStatus, RouterSpec,
};
use crate::supervisor::Supervisor;
use futures_util::future::BoxFuture;
pub use kindling_core::idle::{IdleTracker, InFlightGuard};
pub use kindling_core::net::is_loopback_bind;
use kindling_proxy::StatusProvider;
pub use kindling_proxy::{
    DEFAULT_MAX_MULTIPART_BODY_BYTES, ProxyBody, ProxyContext, RetryPolicy, RouteTable, Upstream,
    authenticate_key, handle_request, portal_origin, run_proxy,
};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};
use tokio::sync::watch;

/// [`RouteTable`] over the daemon's local child processes.
struct SupervisorRouteTable {
    supervisor: Arc<Supervisor>,
    in_flight: Mutex<HashMap<String, Arc<AtomicUsize>>>,
}

impl SupervisorRouteTable {
    fn new(supervisor: Arc<Supervisor>) -> Self {
        Self {
            supervisor,
            in_flight: Mutex::new(HashMap::new()),
        }
    }
}

impl RouteTable for SupervisorRouteTable {
    fn settings(&self) -> BoxFuture<'_, DesiredSettings> {
        Box::pin(self.supervisor.settings())
    }

    fn subscribe_settings(&self) -> watch::Receiver<DesiredSettings> {
        self.supervisor.subscribe_settings()
    }

    fn decoded_api_keys(&self) -> BoxFuture<'_, Vec<DecodedApiKey>> {
        Box::pin(self.supervisor.decoded_api_keys())
    }

    fn endpoints(&self) -> BoxFuture<'_, Vec<Upstream>> {
        Box::pin(async move {
            let running = self.supervisor.running_endpoints().await;
            let mut counters = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());
            counters.retain(|id, _| running.iter().any(|ep| &ep.instance_id == id));
            running
                .into_iter()
                .map(|ep| Upstream {
                    in_flight: Arc::clone(counters.entry(ep.instance_id.clone()).or_default()),
                    authority: format!("127.0.0.1:{}", ep.port),
                    instance_id: ep.instance_id,
                    model_name: ep.model_name,
                    workload: ep.workload,
                    bearer: ep.api_key,
                    model_card: ep.model_card,
                    meter: true,
                    sticky: false,
                })
                .collect()
        })
    }

    fn router(&self) -> BoxFuture<'_, Option<RouterSpec>> {
        Box::pin(self.supervisor.router())
    }

    fn health_instances(&self) -> BoxFuture<'_, Vec<HealthInstance>> {
        Box::pin(self.supervisor.health_instances())
    }

    fn set_proxy_error(&self, err: Option<String>) -> BoxFuture<'_, ()> {
        Box::pin(self.supervisor.set_proxy_error(err))
    }
}

/// `/kindling/status` data and port file writer for the local daemon.
#[derive(Clone)]
pub struct DaemonStatusProvider {
    pub paths: Paths,
    pub probe: MachineProbe,
    pub tesserax_version: String,
    pub supervisor: Arc<Supervisor>,
    pub active_link: ActiveLink,
}

impl StatusProvider for DaemonStatusProvider {
    fn local_status(&self) -> BoxFuture<'_, LocalStatus> {
        Box::pin(async move {
            let linked = crate::local_state::is_linked(&self.paths);
            let machine_id = if linked {
                crate::paths::read_trimmed_secret(&self.paths.machine_id_file())
            } else {
                None
            };
            let link = self.active_link.read().await.clone();
            let hardware_status = if self.probe.supported {
                None
            } else {
                Some("unsupported_hardware".to_string())
            };
            LocalStatus {
                linked,
                machine_id,
                link,
                machine: self.probe.inventory.clone(),
                hardware_status,
                instances: collect_instance_views(&self.supervisor).await,
                settings: self.supervisor.settings().await,
                daemon_version: DAEMON_VERSION.to_string(),
                tesserax_version: self.tesserax_version.clone(),
            }
        })
    }

    fn on_bound(&self, addr: SocketAddr) {
        let _ = write_atomic(
            &self.paths.port_file(),
            format!("{}\n", addr.port()).as_bytes(),
            false,
        );
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

pub fn daemon_status(ctx: &ProxyContext) -> &DaemonStatusProvider {
    ctx.status
        .as_ref()
        .expect("daemon proxy missing status provider")
        .as_any()
        .downcast_ref::<DaemonStatusProvider>()
        .expect("proxy status provider is not DaemonStatusProvider")
}

pub async fn collect_instance_views(supervisor: &Supervisor) -> Vec<ControlInstanceView> {
    supervisor
        .detailed_statuses()
        .await
        .into_iter()
        .map(|d| ControlInstanceView {
            instance_id: d.status.instance_id,
            model_name: d.model_name,
            catalog_id: d.catalog_id,
            workload: d.workload,
            start_seq: d.status.start_seq,
            state: d.status.state,
            reason: d.status.reason,
            progress: d.status.progress,
            resident_bytes: d.status.resident_bytes,
            load_seconds: d.status.load_seconds,
            need_bytes: d.status.need_bytes,
            port: d.port,
        })
        .collect()
}

/// Daemon proxy: routes to supervisor children and serves `/kindling/status`.
pub fn daemon_proxy_context(
    paths: Paths,
    probe: MachineProbe,
    tesserax_version: String,
    supervisor: Arc<Supervisor>,
    metrics: Arc<MetricsStore>,
    active_link: ActiveLink,
    idle: Arc<IdleTracker>,
) -> ProxyContext {
    let route = Arc::new(SupervisorRouteTable::new(Arc::clone(&supervisor)));
    let status = Arc::new(DaemonStatusProvider {
        paths,
        probe,
        tesserax_version,
        supervisor,
        active_link,
    });
    ProxyContext::with_route_table(route, Some(status), metrics, idle)
}

pub fn with_donate(ctx: ProxyContext, donate: Arc<DonateManager>) -> ProxyContext {
    ctx.with_on_busy(Arc::new(move || donate.mark_busy()))
}
