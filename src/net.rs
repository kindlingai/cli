use crate::proto::{LinkReport, LocalNetworkSpec, NetInterface, NetInventory, RouterSpec};
use hmac::{Hmac, Mac};
#[cfg(unix)]
use nix::net::if_::InterfaceFlags;
use rand::RngCore;
use sha2::Sha256;
use std::collections::BTreeMap;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, UdpSocket as StdUdpSocket};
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Interface {
    pub name: String,
    pub addrs: Vec<(Ipv4Addr, u8)>,
    pub default_route: bool,
    pub rdma: Vec<String>,
}

/// Enumerates up, non-loopback IPv4 network interfaces with default-route detection
/// and Linux RDMA device association.
pub fn interfaces() -> Vec<Interface> {
    let default_ip = detect_default_route_ipv4();
    let rdma_map = detect_rdma_devices();

    let by_name = host_addrs();

    by_name
        .into_iter()
        .map(|(name, addrs)| {
            let default_route =
                default_ip.is_some_and(|dip| addrs.iter().any(|(ip, _)| *ip == dip));
            let rdma = rdma_map.get(&name).cloned().unwrap_or_default();
            Interface {
                name,
                addrs,
                default_route,
                rdma,
            }
        })
        .collect()
}

#[cfg(unix)]
fn host_addrs() -> BTreeMap<String, Vec<(Ipv4Addr, u8)>> {
    let mut by_name: BTreeMap<String, Vec<(Ipv4Addr, u8)>> = BTreeMap::new();
    if let Ok(iter) = nix::ifaddrs::getifaddrs() {
        for ifa in iter {
            if !ifa.flags.contains(InterfaceFlags::IFF_UP)
                || ifa.flags.contains(InterfaceFlags::IFF_LOOPBACK)
            {
                continue;
            }
            let Some(addr) = ifa.address.and_then(|a| a.as_sockaddr_in().copied()) else {
                continue;
            };
            let ip = addr.ip();
            if ip.is_loopback() {
                continue;
            }
            let prefix = ifa
                .netmask
                .and_then(|m| m.as_sockaddr_in().copied())
                .map(|m| u32::from(m.ip()).leading_ones() as u8)
                .unwrap_or(32);

            let entry = by_name.entry(ifa.interface_name).or_default();
            if !entry.contains(&(ip, prefix)) {
                entry.push((ip, prefix));
            }
        }
    }
    by_name
}

#[cfg(windows)]
fn host_addrs() -> BTreeMap<String, Vec<(Ipv4Addr, u8)>> {
    let mut by_name: BTreeMap<String, Vec<(Ipv4Addr, u8)>> = BTreeMap::new();
    for (name, data) in sysinfo::Networks::new_with_refreshed_list().iter() {
        let addrs: Vec<(Ipv4Addr, u8)> = data
            .ip_networks()
            .iter()
            .filter_map(|n| match n.addr {
                std::net::IpAddr::V4(ip) if is_inventory_ipv4(ip) => Some((ip, n.prefix)),
                _ => None,
            })
            .collect();
        if !addrs.is_empty() {
            by_name.insert(name.clone(), addrs);
        }
    }
    by_name
}

/// Inventory skips loopback and link-local (169.254.0.0/16) addresses.
#[cfg(any(windows, test))]
fn is_inventory_ipv4(ip: Ipv4Addr) -> bool {
    !ip.is_loopback() && !ip.is_link_local()
}

/// Converts current host interface inventory and memlock status into the sync wire shape.
pub fn to_net_inventory() -> NetInventory {
    let ifaces = interfaces();
    NetInventory {
        interfaces: ifaces
            .into_iter()
            .map(|iface| NetInterface {
                name: iface.name,
                addrs: iface
                    .addrs
                    .into_iter()
                    .map(|(ip, prefix)| format!("{ip}/{prefix}"))
                    .collect(),
                default_route: iface.default_route,
                rdma: iface.rdma,
            })
            .collect(),
        memlock_unlimited: memlock_unlimited(),
    }
}

/// Returns true if the process has unlimited locked memory (required for RDMA on Linux).
/// Always returns true on macOS.
pub fn memlock_unlimited() -> bool {
    #[cfg(target_os = "linux")]
    {
        std::fs::read_to_string("/proc/self/limits")
            .map(|raw| parse_proc_limits_memlock(&raw))
            .unwrap_or(false)
    }
    #[cfg(not(target_os = "linux"))]
    {
        true
    }
}

pub fn parse_proc_limits_memlock(contents: &str) -> bool {
    for line in contents.lines() {
        if let Some(rest) = line.strip_prefix("Max locked memory") {
            let mut cols = rest.split_whitespace();
            if let Some(soft) = cols.next() {
                return soft.eq_ignore_ascii_case("unlimited");
            }
        }
    }
    false
}

fn detect_default_route_ipv4() -> Option<Ipv4Addr> {
    let sock = StdUdpSocket::bind("0.0.0.0:0").ok()?;
    sock.connect("1.1.1.1:53").ok()?;
    match sock.local_addr().ok()? {
        SocketAddr::V4(v4) => Some(*v4.ip()),
        SocketAddr::V6(_) => None,
    }
}

#[cfg(target_os = "linux")]
fn detect_rdma_devices() -> BTreeMap<String, Vec<String>> {
    use std::collections::BTreeSet;
    use std::path::Path;

    let mut by_netdev: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let root = Path::new("/sys/class/infiniband");
    let Ok(entries) = std::fs::read_dir(root) else {
        return BTreeMap::new();
    };

    for entry in entries.flatten() {
        let Some(dev_name) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        let dev_path = entry.path();
        let mut found_netdev = false;

        if let Ok(net_entries) = std::fs::read_dir(dev_path.join("device/net")) {
            for net_entry in net_entries.flatten() {
                if let Some(netdev) = net_entry.file_name().to_str()
                    && !netdev.is_empty()
                {
                    by_netdev
                        .entry(netdev.to_string())
                        .or_default()
                        .insert(dev_name.clone());
                    found_netdev = true;
                }
            }
        }

        if !found_netdev
            && let Ok(raw) = std::fs::read_to_string(dev_path.join("ports/1/gid_attrs/ndevs/0"))
        {
            let netdev = raw.trim();
            if !netdev.is_empty() {
                by_netdev
                    .entry(netdev.to_string())
                    .or_default()
                    .insert(dev_name);
            }
        }
    }

    by_netdev
        .into_iter()
        .map(|(k, v)| (k, v.into_iter().collect()))
        .collect()
}

#[cfg(not(target_os = "linux"))]
fn detect_rdma_devices() -> BTreeMap<String, Vec<String>> {
    BTreeMap::new()
}

/// Returns true if `ip` lies inside the IPv4 CIDR `net_ip/prefix`.
pub fn ipv4_in_cidr(ip: Ipv4Addr, net_ip: Ipv4Addr, prefix: u8) -> bool {
    if prefix > 32 {
        return false;
    }
    if prefix == 0 {
        return true;
    }
    let mask = !0u32 << (32 - prefix);
    (u32::from(ip) & mask) == (u32::from(net_ip) & mask)
}

/// Returns true if `ip` lies inside any local non-loopback interface network with prefix < 32.
pub fn is_ip_in_local_networks(ip: Ipv4Addr, ifaces: &[Interface]) -> bool {
    ifaces.iter().any(|iface| {
        iface.addrs.iter().any(|&(net_ip, prefix)| {
            prefix < 32 && !net_ip.is_loopback() && ipv4_in_cidr(ip, net_ip, prefix)
        })
    })
}

/// Filters a `RouterSpec` so only routes whose `addr` parses as `SocketAddrV4` and whose IP
/// lies inside a local interface network (or loopback when `allow_loopback` is true) are kept.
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
        is_ip_in_local_networks(ip, ifaces) || (allow_loopback && ip.is_loopback())
    });
    spec
}

/// Computes lowercase hex HMAC-SHA256(link_key, "KDR1|<nonce>|<self_id>").
pub fn compute_probe_hmac(link_key: &str, nonce: &str, self_id: &str) -> String {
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
pub fn verify_probe_hmac(link_key: &str, nonce: &str, self_id: &str, hex_mac: &str) -> bool {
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
pub async fn spawn_probe_responder(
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

/// Probes a single `(local_ip, target)` pair with a `KDP1` request and waits up to `timeout`
/// for a matching, authenticated `KDR1` reply from `target`.
pub async fn probe_peer_once(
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

/// Manages the lifecycle of the UDP probe responder and periodic prober task.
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
mod tests {
    use super::*;
    use crate::proto::RouterRoute;

    #[test]
    fn inventory_skips_loopback_and_link_local() {
        assert!(!is_inventory_ipv4(Ipv4Addr::new(127, 0, 0, 1)));
        assert!(!is_inventory_ipv4(Ipv4Addr::new(169, 254, 3, 4)));
        assert!(is_inventory_ipv4(Ipv4Addr::new(192, 168, 1, 5)));
    }

    #[test]
    fn parse_memlock_limits_output() {
        let unlimited = "\
Limit                     Soft Limit           Hard Limit           Units     
Max cpu time              unlimited            unlimited            seconds   
Max locked memory         unlimited            unlimited            bytes     
";
        assert!(parse_proc_limits_memlock(unlimited));

        let capped = "\
Limit                     Soft Limit           Hard Limit           Units     
Max locked memory         65536                65536                bytes     
";
        assert!(!parse_proc_limits_memlock(capped));
    }

    #[test]
    fn cidr_and_router_filtering() {
        let ifaces = vec![Interface {
            name: "eth0".to_string(),
            addrs: vec![(Ipv4Addr::new(192, 168, 1, 10), 24)],
            default_route: true,
            rdma: vec![],
        }];
        assert!(ipv4_in_cidr(
            Ipv4Addr::new(192, 168, 1, 21),
            Ipv4Addr::new(192, 168, 1, 10),
            24
        ));
        assert!(!ipv4_in_cidr(
            Ipv4Addr::new(192, 168, 2, 21),
            Ipv4Addr::new(192, 168, 1, 10),
            24
        ));
        assert!(is_ip_in_local_networks(
            Ipv4Addr::new(192, 168, 1, 21),
            &ifaces
        ));
        assert!(!is_ip_in_local_networks(
            Ipv4Addr::new(203, 0, 113, 5),
            &ifaces
        ));

        let spec = RouterSpec {
            key: "kdf_secret".to_string(),
            routes: vec![
                RouterRoute {
                    model: "local-peer".to_string(),
                    workload: "llm".to_string(),
                    realtime: false,
                    addr: "192.168.1.21:8080".to_string(),
                    machine_id: "m1".to_string(),
                },
                RouterRoute {
                    model: "public-peer".to_string(),
                    workload: "llm".to_string(),
                    realtime: false,
                    addr: "203.0.113.5:8080".to_string(),
                    machine_id: "m2".to_string(),
                },
                RouterRoute {
                    model: "loopback-peer".to_string(),
                    workload: "llm".to_string(),
                    realtime: false,
                    addr: "127.0.0.1:8080".to_string(),
                    machine_id: "m3".to_string(),
                },
            ],
        };
        let strict = filter_router_spec(spec.clone(), &ifaces, false);
        assert_eq!(strict.routes.len(), 1);
        assert_eq!(strict.routes[0].model, "local-peer");

        let with_loopback = filter_router_spec(spec, &ifaces, true);
        assert_eq!(with_loopback.routes.len(), 2);
    }

    #[tokio::test]
    async fn udp_probe_responders_verify_and_reject_invalid_replies() {
        let key = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let (stop_tx, stop_rx) = watch::channel(false);

        let (addr_a, handle_a) = spawn_probe_responder(
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)),
            "mach_a".to_string(),
            key.to_string(),
            stop_rx.clone(),
        )
        .await
        .expect("spawn responder a");
        let (addr_b, handle_b) = spawn_probe_responder(
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)),
            "mach_b".to_string(),
            key.to_string(),
            stop_rx.clone(),
        )
        .await
        .expect("spawn responder b");

        let SocketAddr::V4(target_a) = addr_a else {
            unreachable!()
        };
        let SocketAddr::V4(target_b) = addr_b else {
            unreachable!()
        };

        // Mutual verification succeeds with matching key and self_id.
        assert!(
            probe_peer_once(
                Ipv4Addr::LOCALHOST,
                target_b,
                "mach_b",
                key,
                Duration::from_millis(500)
            )
            .await
        );
        assert!(
            probe_peer_once(
                Ipv4Addr::LOCALHOST,
                target_a,
                "mach_a",
                key,
                Duration::from_millis(500)
            )
            .await
        );

        // Wrong key -> false.
        assert!(
            !probe_peer_once(
                Ipv4Addr::LOCALHOST,
                target_b,
                "mach_b",
                "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
                Duration::from_millis(200)
            )
            .await
        );

        // Wrong self_id -> false.
        assert!(
            !probe_peer_once(
                Ipv4Addr::LOCALHOST,
                target_b,
                "wrong_id",
                key,
                Duration::from_millis(200)
            )
            .await
        );

        // Reply from a different source address/port -> false.
        let spoof_target = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let SocketAddr::V4(spoof_target_v4) = spoof_target.local_addr().unwrap() else {
            unreachable!()
        };
        let other_sender = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let key_owned = key.to_string();
        let spoof_task = tokio::spawn(async move {
            let mut buf = [0u8; 256];
            if let Ok((n, src)) = spoof_target.recv_from(&mut buf).await
                && let Ok(msg) = std::str::from_utf8(&buf[..n])
                && let Some(nonce) = msg.trim().strip_prefix("KDP1 ")
            {
                let tag = compute_probe_hmac(&key_owned, nonce, "mach_spoof");
                let reply = format!("KDR1 {nonce} mach_spoof {tag}");
                // Send valid HMAC reply from a DIFFERENT source socket!
                let _ = other_sender.send_to(reply.as_bytes(), src).await;
            }
        });
        assert!(
            !probe_peer_once(
                Ipv4Addr::LOCALHOST,
                spoof_target_v4,
                "mach_spoof",
                key,
                Duration::from_millis(250)
            )
            .await
        );
        let _ = spoof_task.await;

        let _ = stop_tx.send(true);
        let _ = handle_a.await;
        let _ = handle_b.await;
    }
}
