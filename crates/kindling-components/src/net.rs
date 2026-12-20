use crate::proto::{LinkReport, LocalNetworkSpec, RouterSpec};
use hmac::{Hmac, Mac};
pub(crate) use kindling_core::net::is_local_ip;
pub use kindling_core::net::{
    Interface, interfaces, ipv4_in_cidr, memlock_unlimited, to_net_inventory,
};
use rand::RngCore;
use sha2::Sha256;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::Arc;
use std::time::{Duration, Instant};
use subtle::ConstantTimeEq;
use tokio::net::UdpSocket;
use tokio::sync::{RwLock, watch};
use tokio::task::JoinHandle;

type HmacSha256 = Hmac<Sha256>;

const PROBE_INTERVAL: Duration = Duration::from_secs(60);
const PROBE_TIMEOUT: Duration = Duration::from_secs(1);
const RESPONDER_MAX_PER_SEC: u32 = 20;

/// Keeps only local-network (or allowed loopback) IPv4 routes.
pub fn filter_router_spec(
    mut spec: RouterSpec,
    ifaces: &[Interface],
    allow_loopback: bool,
) -> RouterSpec {
    spec.routes.retain(|route| {
        let Ok(addr) = route.addr.parse::<SocketAddrV4>() else {
            return false;
        };
        let ip = *addr.ip();
        is_local_ip(ip, ifaces) || (allow_loopback && ip.is_loopback())
    });
    spec
}

/// Computes lowercase hex HMAC-SHA256(link_key, "KDR1|<nonce>|<self_id>").
fn compute_probe_hmac(link_key: &str, nonce: &str, self_id: &str) -> String {
    let bytes = compute_probe_hmac_bytes(link_key, nonce, self_id);
    encode_hex_lower(&bytes)
}

fn compute_probe_hmac_bytes(link_key: &str, nonce: &str, self_id: &str) -> [u8; 32] {
    let mut mac =
        HmacSha256::new_from_slice(link_key.as_bytes()).expect("HMAC accepts any key size");
    mac.update(b"KDR1|");
    mac.update(nonce.as_bytes());
    mac.update(b"|");
    mac.update(self_id.as_bytes());
    let result = mac.finalize().into_bytes();
    let mut out = [0u8; 32];
    out.copy_from_slice(&result);
    out
}

/// Constant-time verification of a hex-encoded `KDR1` HMAC tag.
fn verify_probe_hmac(link_key: &str, nonce: &str, self_id: &str, hex_mac: &str) -> bool {
    let Some(got) = decode_hex_32(hex_mac) else {
        return false;
    };
    let expected = compute_probe_hmac_bytes(link_key, nonce, self_id);
    bool::from(expected.ct_eq(&got))
}

fn encode_hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn decode_hex_32(hex: &str) -> Option<[u8; 32]> {
    if hex.len() != 64 {
        return None;
    }
    let raw = hex.as_bytes();
    let mut out = [0u8; 32];
    for i in 0..32 {
        let hi = hex_nibble(raw[i * 2])?;
        let lo = hex_nibble(raw[i * 2 + 1])?;
        out[i] = (hi << 4) | lo;
    }
    Some(out)
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn is_valid_nonce(s: &str) -> bool {
    s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

fn generate_nonce() -> String {
    let mut buf = [0u8; 16];
    rand::rng().fill_bytes(&mut buf);
    encode_hex_lower(&buf)
}

/// Spawns the UDP `KDP1`/`KDR1` probe responder bound to `bind_addr`.
async fn spawn_probe_responder(
    bind_addr: SocketAddr,
    self_id: String,
    link_key: String,
    mut shutdown: watch::Receiver<bool>,
) -> std::io::Result<(SocketAddr, JoinHandle<()>)> {
    let sock = UdpSocket::bind(bind_addr).await?;
    let local_addr = sock.local_addr()?;

    let handle = tokio::spawn(async move {
        let mut buf = [0u8; 512];
        let mut window_start = Instant::now();
        let mut window_count: u32 = 0;

        loop {
            if *shutdown.borrow() {
                break;
            }
            tokio::select! {
                recv_res = sock.recv_from(&mut buf) => {
                    let Ok((n, src)) = recv_res else {
                        continue;
                    };
                    let Ok(msg) = std::str::from_utf8(&buf[..n]) else {
                        continue;
                    };
                    let mut parts = msg.trim().split(' ');
                    let Some("KDP1") = parts.next() else {
                        continue;
                    };
                    let Some(nonce) = parts.next() else {
                        continue;
                    };
                    if parts.next().is_some() || !is_valid_nonce(nonce) {
                        continue;
                    }

                    if window_start.elapsed() >= Duration::from_secs(1) {
                        window_start = Instant::now();
                        window_count = 0;
                    }
                    if window_count >= RESPONDER_MAX_PER_SEC {
                        continue;
                    }
                    window_count += 1;

                    let tag = compute_probe_hmac(&link_key, nonce, &self_id);
                    let reply = format!("KDR1 {nonce} {self_id} {tag}");
                    let _ = sock.send_to(reply.as_bytes(), src).await;
                }
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
            }
        }
    });

    Ok((local_addr, handle))
}

/// Sends `KDP1`, awaiting an authenticated `KDR1` reply within `timeout`.
async fn probe_peer_once(
    local_ip: Ipv4Addr,
    target: SocketAddrV4,
    expected_machine_id: &str,
    link_key: &str,
    timeout: Duration,
) -> bool {
    let Ok(sock) = UdpSocket::bind(SocketAddrV4::new(local_ip, 0)).await else {
        return false;
    };
    let nonce = generate_nonce();
    let req = format!("KDP1 {nonce}");
    if sock.send_to(req.as_bytes(), target).await.is_err() {
        return false;
    }

    let deadline = Instant::now() + timeout;
    let mut buf = [0u8; 512];
    loop {
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            return false;
        };
        let Ok(recv_res) = tokio::time::timeout(remaining, sock.recv_from(&mut buf)).await else {
            return false;
        };
        let Ok((n, from)) = recv_res else {
            return false;
        };
        if from != SocketAddr::V4(target) {
            continue;
        }
        let Ok(msg) = std::str::from_utf8(&buf[..n]) else {
            continue;
        };
        let mut parts = msg.trim().split(' ');
        let (Some("KDR1"), Some(r_nonce), Some(r_self_id), Some(r_mac), None) = (
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
        ) else {
            continue;
        };
        if r_nonce != nonce || r_self_id != expected_machine_id {
            continue;
        }
        if verify_probe_hmac(link_key, r_nonce, r_self_id, r_mac) {
            return true;
        }
    }
}

async fn run_probe_pass(spec: &LocalNetworkSpec) -> Vec<LinkReport> {
    let ifaces = interfaces();
    let mut pairs: Vec<(String, Ipv4Addr, Ipv4Addr)> = Vec::new();
    for peer in &spec.peers {
        for peer_addr_str in &peer.addrs {
            let Ok(peer_ip) = peer_addr_str.parse::<Ipv4Addr>() else {
                continue;
            };
            if peer_ip.is_loopback() {
                continue;
            }
            for iface in &ifaces {
                for &(local_ip, prefix) in &iface.addrs {
                    if prefix < 32
                        && !local_ip.is_loopback()
                        && ipv4_in_cidr(peer_ip, local_ip, prefix)
                    {
                        pairs.push((peer.machine_id.clone(), local_ip, peer_ip));
                    }
                }
            }
        }
    }

    let mut reports = Vec::with_capacity(pairs.len());
    for (machine_id, local_ip, peer_ip) in pairs {
        let target = SocketAddrV4::new(peer_ip, spec.probe_port);
        let ok =
            probe_peer_once(local_ip, target, &machine_id, &spec.link_key, PROBE_TIMEOUT).await;
        reports.push(LinkReport {
            machine_id,
            local_addr: local_ip.to_string(),
            peer_addr: peer_ip.to_string(),
            ok,
        });
    }
    reports
}

/// Runs the UDP probe responder and periodic prober.
#[derive(Default)]
pub struct LinkProbeManager {
    active_spec: Option<LocalNetworkSpec>,
    stop_tx: Option<watch::Sender<bool>>,
    tasks: Vec<JoinHandle<()>>,
    reports: Arc<RwLock<Vec<LinkReport>>>,
}

impl LinkProbeManager {
    pub async fn apply(&mut self, spec: Option<LocalNetworkSpec>) {
        if self.active_spec == spec {
            return;
        }
        self.stop().await;

        let Some(spec) = spec else {
            return;
        };

        let (stop_tx, stop_rx) = watch::channel(false);
        let bind_addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, spec.probe_port));
        match spawn_probe_responder(
            bind_addr,
            spec.self_id.clone(),
            spec.link_key.clone(),
            stop_rx.clone(),
        )
        .await
        {
            Ok((_, handle)) => self.tasks.push(handle),
            Err(err) => {
                eprintln!("kindling: failed to bind link probe responder on {bind_addr}: {err}");
            }
        }

        let reports_ref = Arc::clone(&self.reports);
        let prober_spec = spec.clone();
        let mut prober_stop = stop_rx;
        let prober_handle = tokio::spawn(async move {
            loop {
                if *prober_stop.borrow() {
                    break;
                }
                let latest = run_probe_pass(&prober_spec).await;
                if *prober_stop.borrow() {
                    break;
                }
                *reports_ref.write().await = latest;

                tokio::select! {
                    _ = tokio::time::sleep(PROBE_INTERVAL) => {}
                    _ = prober_stop.changed() => {
                        if *prober_stop.borrow() {
                            break;
                        }
                    }
                }
            }
        });
        self.tasks.push(prober_handle);
        self.stop_tx = Some(stop_tx);
        self.active_spec = Some(spec);
    }

    pub async fn stop(&mut self) {
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(true);
        }
        for h in self.tasks.drain(..) {
            let _ = h.await;
        }
        self.active_spec = None;
        self.reports.write().await.clear();
    }

    pub async fn reports(&self) -> Option<Vec<LinkReport>> {
        if self.active_spec.is_some() {
            Some(self.reports.read().await.clone())
        } else {
            None
        }
    }
}

#[cfg(test)]
mod net_test;
