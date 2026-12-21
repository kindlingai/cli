use super::*;

fn llm_route(model: &str, addr: String, machine_id: &str) -> RouterRoute {
    RouterRoute {
        model: model.to_string(),
        workload: "llm".to_string(),
        realtime: false,
        speech: false,
        addr,
        machine_id: machine_id.to_string(),
    }
}

async fn apply_router(
    ctx: &ProxyContext,
    port: u16,
    fleet_key: &str,
    instances: Vec<DesiredInstance>,
    routes: Vec<RouterRoute>,
) {
    kindling::proxy::daemon_status(ctx)
        .supervisor
        .apply_desired(DesiredState {
            settings: DesiredSettings {
                bind: "127.0.0.1".to_string(),
                port,
                headroom_bytes: 8 * GIB,
                auto_update: true,
                ..Default::default()
            },
            instances,
            router: Some(RouterSpec {
                key: fleet_key.to_string(),
                routes,
            }),
            ..Default::default()
        })
        .await;
}

pub async fn set_routes(ctx_a: &ProxyContext, port_a: u16, port_b: u16, fleet_key: &str) {
    // A: loopback, one local LLM, routes to B and off-LAN.
    apply_router(
        ctx_a,
        port_a,
        fleet_key,
        vec![make_instance("aaaa11110001", "local-llm", 1, None)],
        vec![
            llm_route("remote-llm", format!("127.0.0.1:{port_b}"), "mach_b"),
            llm_route("off-lan-llm", "203.0.113.5:8080".to_string(), "mach_evil"),
        ],
    )
    .await;
}

pub async fn remove_local(ctx_a: &ProxyContext, port_a: u16, port_b: u16, fleet_key: &str) {
    // No local candidates + X-Kindling-Forwarded: 503, never forwarded.
    apply_router(
        ctx_a,
        port_a,
        fleet_key,
        vec![],
        vec![llm_route(
            "remote-llm",
            format!("127.0.0.1:{port_b}"),
            "mach_b",
        )],
    )
    .await;
}

pub async fn set_playground(ctx: &ProxyContext, bind: &str, playground: bool) {
    kindling::proxy::daemon_status(ctx)
        .supervisor
        .apply_desired(DesiredState {
            settings: DesiredSettings {
                bind: bind.to_string(),
                port: 8080,
                headroom_bytes: 8 * GIB,
                auto_update: true,
                realtime: false,
                playground,
                ..Default::default()
            },
            keys: vec![],
            ..Default::default()
        })
        .await;
}
