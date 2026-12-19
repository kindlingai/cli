pub const ENGINE_JSON: &[u8] = br#"{"schema":2,"routes":[
            {"method":"POST","path":"/v1/new","workload":"newthing","generation":true},
            {"method":null,"path":"/v1/new/","workload":"newthing","generation":false},
            {"method":"GET","path":"/metrics","workload":null,"generation":false},
            {"method":"POST","path":"/v1/bad","workload":"Bad Name","generation":false},
            {"method":"POST","path":"relative","workload":"llm","generation":false}
        ],"unknown_block":{"ignored":true}}"#;

pub const LEND_STATUS: &str = r#"{
"lend": {"enabled": true,
         "sessions": [{"id": "ls_…", "state": "running", "reason": null, "host_key": "ssh-ed25519 AAAA…"}]}
        }"#;

pub const LEND_DESIRED: &str = r#"{
"lend": {"relay_url": "wss://lend.kindlingai.dev/agent",
         "relay_public_key": "ssh-ed25519 AAAA…",
         "sessions": [{"id": "ls_…", "label": "spark-4-k3x9qa", "image": "ghcr.io/kindlingai/lend:cuda",
                       "memory_bytes": 34359738368, "expires_at": 1766200000, "token": "<hex>",
                       "evict": null}]}
        }"#;

use kindling_core::proto::{DesiredLend, DesiredLendSession, LendEvict};
pub fn lend_spec(id: &str, deadline: Option<u64>) -> DesiredLend {
    DesiredLend {
        relay_url: String::new(),
        relay_public_key: "ssh-ed25519 AAAA".into(),
        sessions: vec![DesiredLendSession {
            id: id.into(),
            label: "spark-abc234".into(),
            image: "ghcr.io/kindlingai/lend:cuda".into(),
            memory_bytes: 4096,
            expires_at: 1000,
            token: String::new(),
            evict: deadline.map(|deadline| LendEvict {
                reason: "reclaim".into(),
                deadline,
            }),
        }],
    }
}
