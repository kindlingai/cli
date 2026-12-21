use super::*;
pub async fn set_routes(ctx_a: &ProxyContext, port_a: u16, port_b: u16, fleet_key: &str) {
    // A: loopback, one local LLM, routes to B and off-LAN.
    kindling::proxy::daemon_status(ctx_a)
        .supervisor
        .apply_desired(DesiredState {
            settings: DesiredSettings {
                bind: "127.0.0.1".to_string(),
                port: port_a,
                headroom_bytes: 8 * GIB,
                auto_update: true,
                ..Default::default()
            },
            instances: vec![make_instance("aaaa11110001", "local-llm", 1, None)],
            router: Some(RouterSpec {
                key: fleet_key.to_string(),
                routes: vec![
                    RouterRoute {
                        model: "remote-llm".to_string(),
                        workload: "llm".to_string(),
                        realtime: false,
                        speech: false,
                        addr: format!("127.0.0.1:{port_b}"),
                        machine_id: "mach_b".to_string(),
                    },
                    RouterRoute {
                        model: "off-lan-llm".to_string(),
                        workload: "llm".to_string(),
                        realtime: false,
                        speech: false,
                        addr: "203.0.113.5:8080".to_string(),
                        machine_id: "mach_evil".to_string(),
                    },
                ],
            }),
            ..Default::default()
        })
        .await;
}

pub async fn remove_local(ctx_a: &ProxyContext, port_a: u16, port_b: u16, fleet_key: &str) {
    // No local candidates + X-Kindling-Forwarded: 503, never forwarded.
    kindling::proxy::daemon_status(ctx_a)
        .supervisor
        .apply_desired(DesiredState {
            settings: DesiredSettings {
                bind: "127.0.0.1".to_string(),
                port: port_a,
                headroom_bytes: 8 * GIB,
                auto_update: true,
                ..Default::default()
            },
            instances: vec![],
            router: Some(RouterSpec {
                key: fleet_key.to_string(),
                routes: vec![RouterRoute {
                    model: "remote-llm".to_string(),
                    workload: "llm".to_string(),
                    realtime: false,
                    speech: false,
                    addr: format!("127.0.0.1:{port_b}"),
                    machine_id: "mach_b".to_string(),
                }],
            }),
            ..Default::default()
        })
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
