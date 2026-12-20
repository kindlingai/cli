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
