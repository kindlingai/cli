pub const ENGINE_JSON: &[u8] = br#"{"schema":2,"routes":[
            {"method":"POST","path":"/v1/new","workload":"newthing","generation":true},
            {"method":null,"path":"/v1/new/","workload":"newthing","generation":false},
            {"method":"GET","path":"/metrics","workload":null,"generation":false},
            {"method":"POST","path":"/v1/bad","workload":"Bad Name","generation":false},
            {"method":"POST","path":"relative","workload":"llm","generation":false}
        ],"unknown_block":{"ignored":true}}"#;
pub const OLD_ENGINES: &[&str] = &[
    r#"{"commands":[],"env":["TESSERA_RECIPES"]}"#,
    r#"{"schema":0,"routes":[]}"#,
    r#"{"schema":1}"#,
    "not json",
    "",
];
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
