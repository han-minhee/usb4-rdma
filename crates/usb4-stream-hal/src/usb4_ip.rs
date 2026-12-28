//! USB4-IP (`thunderbolt-net` / macOS Thunderbolt Bridge) transport and peer discovery.
//!
//! Frames `U4RD` wire packets over tuned `TCP_NODELAY` sockets on USB4 / Thunderbolt IP
//! interfaces, supporting IPv4, IPv6, and scoped link-local IPv6 (`fe80::...%ifname`),
//! plus lightweight UDP beacon discovery for zero-config two-node setups.

use crate::{LinkCapabilities, TransportKind, stream::StreamLink};
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::{CStr, CString},
    io::{self, Read, Write},
    net::{
        IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6, TcpListener, TcpStream,
        UdpSocket,
    },
    os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
    time::{Duration, Instant},
};
use usb4_proto::{Error, NodeId, Result};

pub const DEFAULT_TCP_PORT: u16 = 19400;
pub const DEFAULT_DISCOVERY_PORT: u16 = 19399;
const DISCOVERY_MCAST_V4: Ipv4Addr = Ipv4Addr::new(239, 254, 85, 52);
const BEACON_MAGIC: [u8; 4] = *b"U4DP";
const BEACON_VERSION: u16 = 1;
const BEACON_BYTES: usize = 24;
const LANE_MAGIC: [u8; 4] = *b"U4LN";
const LANE_VERSION: u16 = 1;
const LANE_BYTES: usize = 16;
const LANE_FLAG_EXPRESS: u8 = 0x80;
const TCP_BUF_STEPS: &[libc::c_int] = &[4 * 1024 * 1024, 2 * 1024 * 1024, 1024 * 1024, 512 * 1024];
const TCP_EXPRESS_BUF_STEPS: &[libc::c_int] = &[512 * 1024, 256 * 1024];
const DEFAULT_NOTSENT_LOWAT: u32 = 256 * 1024;
#[cfg(target_os = "macos")]
const MACOS_TCP_NOTSENT_LOWAT: libc::c_int = 0x201;

/// Per-socket TCP tuning applied to USB4-IP data and control links.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TcpTuning {
    /// Optional `TCP_NOTSENT_LOWAT` cap in bytes to curb send-buffer bloat behind bulk writes.
    pub notsent_lowat: Option<u32>,
    /// Best-effort Linux `SO_BUSY_POLL` interval in microseconds.
    pub busy_poll_us: Option<u32>,
    /// Whether to set/re-arm Linux `TCP_QUICKACK` on short receives.
    pub quickack: bool,
}

impl Default for TcpTuning {
    fn default() -> Self {
        let notsent_lowat = match std::env::var("USB4_RDMA_TCP_NOTSENT_LOWAT") {
            Ok(v) if matches!(v.trim(), "0" | "off" | "none") => None,
            Ok(v) => v.trim().parse::<u32>().ok().or(Some(DEFAULT_NOTSENT_LOWAT)),
            Err(_) => Some(DEFAULT_NOTSENT_LOWAT),
        };
        let busy_poll_us = std::env::var("USB4_RDMA_TCP_BUSY_POLL_US")
            .ok()
            .and_then(|v| v.trim().parse::<u32>().ok())
            .filter(|&v| v > 0);
        let quickack = !std::env::var("USB4_RDMA_TCP_QUICKACK")
            .ok()
            .is_some_and(|v| matches!(v.trim(), "0" | "off" | "false"));
        Self {
            notsent_lowat,
            busy_poll_us,
            quickack,
        }
    }
}

/// Returns whether Linux `TCP_QUICKACK` re-arming is enabled in the active default tuning.
pub fn quickack_enabled() -> bool {
    cfg!(target_os = "linux") && TcpTuning::default().quickack
}

/// Re-arm Linux `TCP_QUICKACK` on a live TCP socket after a short receive.
#[inline]
pub fn rearm_quickack(fd: RawFd) {
    #[cfg(target_os = "linux")]
    {
        let one: libc::c_int = 1;
        // SAFETY: `fd` is a live TCP socket and `one` is an initialized `c_int`.
        unsafe {
            let _ = libc::setsockopt(
                fd,
                libc::IPPROTO_TCP,
                libc::TCP_QUICKACK,
                (&one as *const libc::c_int).cast(),
                std::mem::size_of_val(&one) as libc::socklen_t,
            );
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = fd;
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct Usb4IpInterface {
    pub name: String,
    pub hardware_port: Option<String>,
    pub ipv4: Vec<String>,
    pub ipv6: Vec<String>,
    pub speed_mbps: u32,
    #[serde(default)]
    pub tx_speed_mbps: u32,
    #[serde(default)]
    pub rx_speed_mbps: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mtu: Option<u32>,
    pub up: bool,
    pub is_bridge: bool,
}

#[derive(Default)]
struct IfAddrsInfo {
    up: bool,
    ipv4: Vec<(Ipv4Addr, Option<Ipv4Addr>)>,
    ipv6: Vec<Ipv6Addr>,
}

/// Parse `networksetup -listallhardwareports` output into `(hardware_port, device)` pairs
/// for Thunderbolt / USB4 network interfaces.
pub fn parse_macos_hardware_ports(raw: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let mut current_port: Option<String> = None;
    for line in raw.lines() {
        let trimmed = line.trim();
        if let Some(port) = trimmed.strip_prefix("Hardware Port:") {
            current_port = Some(port.trim().to_string());
        } else if let Some(dev) = trimmed.strip_prefix("Device:") {
            if let Some(port) = current_port.take() {
                let dev = dev.trim();
                let lower = port.to_ascii_lowercase();
                if !dev.is_empty() && (lower.contains("thunderbolt") || lower.contains("usb4")) {
                    out.push((port, dev.to_string()));
                }
            }
        } else if trimmed.is_empty() {
            current_port = None;
        }
    }
    out
}

/// Parse `ifconfig -a` output into `(active_ifaces, mtu_map)`.
pub fn parse_macos_ifconfig_active(raw: &str) -> BTreeSet<String> {
    parse_macos_ifconfig_info(raw).0
}

/// Parse `ifconfig -a` output into active interface names and per-interface MTU values.
pub fn parse_macos_ifconfig_info(raw: &str) -> (BTreeSet<String>, BTreeMap<String, u32>) {
    let mut active = BTreeSet::new();
    let mut mtus = BTreeMap::new();
    let mut current: Option<String> = None;
    for line in raw.lines() {
        if !line.starts_with([' ', '\t']) {
            current = line
                .split(':')
                .next()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
            if let Some(ref iface) = current
                && let Some(pos) = line.find(" mtu ")
            {
                let val = line[pos + 5..]
                    .split_whitespace()
                    .next()
                    .and_then(|s| s.parse::<u32>().ok());
                if let Some(mtu) = val {
                    mtus.insert(iface.clone(), mtu);
                }
            }
            continue;
        }
        if let Some(ref iface) = current
            && let Some(status) = line.trim().strip_prefix("status:")
            && status.trim().eq_ignore_ascii_case("active")
        {
            active.insert(iface.clone());
        }
    }
    (active, mtus)
}

/// Parse `system_profiler SPThunderboltDataType` output into `(receptacle, speed_mbps)` pairs
/// for connected Thunderbolt/USB4 ports.
pub fn parse_macos_thunderbolt_speeds(raw: &str) -> BTreeMap<u32, u32> {
    let mut out = BTreeMap::new();
    let mut connected = false;
    let mut speed_mbps: Option<u32> = None;
    let mut receptacle: Option<u32> = None;
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed == "Port:" {
            if connected && let (Some(rec), Some(sp)) = (receptacle, speed_mbps) {
                out.insert(rec, sp);
            }
            connected = false;
            speed_mbps = None;
            receptacle = None;
        } else if let Some(status) = trimmed.strip_prefix("Status:") {
            connected = status.trim().eq_ignore_ascii_case("Device connected");
        } else if let Some(sp) = trimmed.strip_prefix("Speed:") {
            let sp = sp.trim();
            if !sp.starts_with("Up to")
                && let Some(num) = sp.strip_suffix("Gb/s").or_else(|| sp.strip_suffix("Gbps"))
                && let Ok(gbps) = num.trim().parse::<f64>()
                && gbps.is_finite()
                && gbps > 0.0
            {
                speed_mbps = Some((gbps * 1000.0).round() as u32);
            }
        } else if let Some(rec) = trimmed.strip_prefix("Receptacle:") {
            receptacle = rec.trim().parse::<u32>().ok();
        }
    }
    if connected && let (Some(rec), Some(sp)) = (receptacle, speed_mbps) {
        out.insert(rec, sp);
    }
    out
}

fn collect_ifaddrs() -> BTreeMap<String, IfAddrsInfo> {
    let mut map: BTreeMap<String, IfAddrsInfo> = BTreeMap::new();
    let mut head: *mut libc::ifaddrs = std::ptr::null_mut();
    // SAFETY: `head` is an out-pointer populated by `getifaddrs` and freed via `freeifaddrs`.
    if unsafe { libc::getifaddrs(&mut head) } != 0 || head.is_null() {
        return map;
    }
    struct Guard(*mut libc::ifaddrs);
    impl Drop for Guard {
        fn drop(&mut self) {
            // SAFETY: `self.0` was returned by a successful `getifaddrs` call.
            unsafe { libc::freeifaddrs(self.0) };
        }
    }
    let _guard = Guard(head);
    let mut cur = head;
    while !cur.is_null() {
        // SAFETY: `cur` points to a valid node in the `ifaddrs` linked list.
        let ifa = unsafe { &*cur };
        if !ifa.ifa_name.is_null() {
            // SAFETY: `ifa_name` is a NUL-terminated C string owned by the `ifaddrs` list.
            let name = unsafe { CStr::from_ptr(ifa.ifa_name) }
                .to_string_lossy()
                .into_owned();
            let entry = map.entry(name).or_default();
            let flags = ifa.ifa_flags as libc::c_int;
            if (flags & libc::IFF_UP) != 0 && (flags & libc::IFF_RUNNING) != 0 {
                entry.up = true;
            }
            if !ifa.ifa_addr.is_null() {
                // SAFETY: `ifa_addr` points to a valid socket address structure.
                let family = unsafe { (*ifa.ifa_addr).sa_family } as libc::c_int;
                if family == libc::AF_INET {
                    // SAFETY: `sa_family == AF_INET` guarantees `sockaddr_in` layout.
                    let sin = unsafe { &*(ifa.ifa_addr.cast::<libc::sockaddr_in>()) };
                    let ip = Ipv4Addr::from(u32::from_be(sin.sin_addr.s_addr));
                    let mask = if !ifa.ifa_netmask.is_null() {
                        // SAFETY: `ifa_netmask` is non-null and holds a `sockaddr`.
                        let mfam = unsafe { (*ifa.ifa_netmask).sa_family } as libc::c_int;
                        if mfam == libc::AF_INET || (cfg!(not(target_os = "linux")) && mfam == 0) {
                            // SAFETY: IPv4 `ifa_netmask` on Linux/macOS/BSD holds `sockaddr_in` layout.
                            let m = unsafe { &*(ifa.ifa_netmask.cast::<libc::sockaddr_in>()) };
                            Some(Ipv4Addr::from(u32::from_be(m.sin_addr.s_addr)))
                        } else {
                            None
                        }
                    } else {
                        None
                    };
                    if !ip.is_loopback()
                        && !ip.is_unspecified()
                        && !entry.ipv4.iter().any(|(a, _)| *a == ip)
                    {
                        entry.ipv4.push((ip, mask));
                    }
                } else if family == libc::AF_INET6 {
                    // SAFETY: `sa_family == AF_INET6` guarantees `sockaddr_in6` layout.
                    let sin6 = unsafe { &*(ifa.ifa_addr.cast::<libc::sockaddr_in6>()) };
                    let ip = Ipv6Addr::from(sin6.sin6_addr.s6_addr);
                    if !ip.is_loopback() && !ip.is_unspecified() && !entry.ipv6.contains(&ip) {
                        entry.ipv6.push(ip);
                    }
                }
            }
        }
        cur = ifa.ifa_next;
    }
    map
}

/// Discover active or configured USB4 / Thunderbolt IP network interfaces on this host.
pub fn discover_interfaces() -> Vec<Usb4IpInterface> {
    let ifaddrs = collect_ifaddrs();
    let mut out = Vec::new();

    #[cfg(target_os = "linux")]
    {
        if let Ok(entries) = std::fs::read_dir("/sys/class/net") {
            for entry in entries.flatten() {
                let path = entry.path();
                let name = entry.file_name().to_string_lossy().into_owned();
                let driver_is_tb = std::fs::read_link(path.join("device/driver"))
                    .ok()
                    .and_then(|p| p.file_name().map(|n| n.to_string_lossy().into_owned()))
                    .is_some_and(|d| d == "thunderbolt-net" || d == "thunderbolt_net");
                if !driver_is_tb && !name.starts_with("thunderbolt") {
                    continue;
                }
                let oper_up = std::fs::read_to_string(path.join("operstate"))
                    .ok()
                    .is_some_and(|s| s.trim() == "up");
                let sysfs_speeds = {
                    let read_dir =
                        |dir: &std::path::Path| -> Option<(u32, u32)> {
                            let parse_speed = |n: &str| -> Option<f64> {
                                std::fs::read_to_string(dir.join(n))
                                    .ok()?
                                    .trim()
                                    .strip_suffix(" Gb/s")?
                                    .parse::<f64>()
                                    .ok()
                                    .filter(|v| v.is_finite() && *v > 0.0)
                            };
                            let parse_lanes = |n: &str| -> Option<u32> {
                                std::fs::read_to_string(dir.join(n))
                                    .ok()?
                                    .trim()
                                    .parse::<u32>()
                                    .ok()
                                    .filter(|v| (1..=3).contains(v))
                            };
                            let tx = parse_speed("tx_speed").zip(parse_lanes("tx_lanes")).map(
                                |(s, l)| {
                                    (s * l as f64 * 1000.0)
                                        .round()
                                        .clamp(1000.0, u32::MAX as f64)
                                        as u32
                                },
                            );
                            let rx = parse_speed("rx_speed").zip(parse_lanes("rx_lanes")).map(
                                |(s, l)| {
                                    (s * l as f64 * 1000.0)
                                        .round()
                                        .clamp(1000.0, u32::MAX as f64)
                                        as u32
                                },
                            );
                            match (tx, rx) {
                                (Some(t), Some(r)) => Some((t, r)),
                                (Some(t), None) => Some((t, t)),
                                (None, Some(r)) => Some((r, r)),
                                (None, None) => None,
                            }
                        };
                    path.join("device")
                        .canonicalize()
                        .ok()
                        .and_then(|dev| dev.ancestors().find_map(read_dir))
                };
                let net_speed_mbps = std::fs::read_to_string(path.join("speed"))
                    .ok()
                    .and_then(|s| s.trim().parse::<i64>().ok())
                    .filter(|&v| v > 0)
                    .map(|v| v as u32);
                let (tx_speed_mbps, rx_speed_mbps) = match (net_speed_mbps, sysfs_speeds) {
                    (Some(s), _) => (s, s),
                    (None, Some((tx, rx))) => (tx, rx),
                    (None, None) => (40_000, 40_000),
                };
                let speed_mbps = tx_speed_mbps.min(rx_speed_mbps);
                let mtu = std::fs::read_to_string(path.join("mtu"))
                    .ok()
                    .and_then(|s| s.trim().parse::<u32>().ok());
                let info = ifaddrs.get(&name);
                out.push(Usb4IpInterface {
                    name,
                    hardware_port: Some("thunderbolt-net".into()),
                    ipv4: info
                        .map(|i| i.ipv4.iter().map(|(ip, _)| ip.to_string()).collect())
                        .unwrap_or_default(),
                    ipv6: info
                        .map(|i| i.ipv6.iter().map(ToString::to_string).collect())
                        .unwrap_or_default(),
                    speed_mbps,
                    tx_speed_mbps,
                    rx_speed_mbps,
                    mtu,
                    up: oper_up || info.is_some_and(|i| i.up),
                    is_bridge: false,
                });
            }
        }
    }

    #[cfg(target_os = "macos")]
    {
        let ports = std::process::Command::new("networksetup")
            .arg("-listallhardwareports")
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| parse_macos_hardware_ports(&String::from_utf8_lossy(&o.stdout)))
            .unwrap_or_default();
        let (active_ifaces, mtus) = std::process::Command::new("ifconfig")
            .arg("-a")
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| parse_macos_ifconfig_info(&String::from_utf8_lossy(&o.stdout)))
            .unwrap_or_default();
        let tb_speeds = std::process::Command::new("system_profiler")
            .arg("SPThunderboltDataType")
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| parse_macos_thunderbolt_speeds(&String::from_utf8_lossy(&o.stdout)))
            .unwrap_or_default();
        let max_tb_speed = tb_speeds.values().copied().max().unwrap_or(40_000);
        for (port, dev) in ports {
            let info = ifaddrs.get(&dev);
            let is_bridge =
                port.to_ascii_lowercase().contains("bridge") || dev.starts_with("bridge");
            let has_ip = info.is_some_and(|i| !i.ipv4.is_empty() || !i.ipv6.is_empty());
            let speed_mbps = if is_bridge {
                max_tb_speed
            } else if let Some(idx) = dev.strip_prefix("en").and_then(|s| s.parse::<u32>().ok()) {
                tb_speeds.get(&idx).copied().unwrap_or(max_tb_speed)
            } else {
                max_tb_speed
            };
            out.push(Usb4IpInterface {
                name: dev.clone(),
                hardware_port: Some(port),
                ipv4: info
                    .map(|i| i.ipv4.iter().map(|(ip, _)| ip.to_string()).collect())
                    .unwrap_or_default(),
                ipv6: info
                    .map(|i| i.ipv6.iter().map(ToString::to_string).collect())
                    .unwrap_or_default(),
                speed_mbps,
                tx_speed_mbps: speed_mbps,
                rx_speed_mbps: speed_mbps,
                mtu: mtus.get(&dev).copied(),
                up: active_ifaces.contains(&dev) || has_ip,
                is_bridge,
            });
        }
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    let _ = ifaddrs;

    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

/// Split `host:port` (including bracketed IPv6 like `[fe80::1%en1]:19400`) or bare `host`.
pub fn split_host_port(spec: &str, default_port: u16) -> Result<(String, u16)> {
    let trimmed = spec.trim();
    if trimmed.is_empty() {
        return Err(Error::Config("empty USB4-IP address".into()));
    }
    if let Some(rest) = trimmed.strip_prefix('[') {
        let Some((host, after)) = rest.split_once(']') else {
            return Err(Error::Config(format!("invalid bracketed address: {spec}")));
        };
        if host.is_empty() {
            return Err(Error::Config(format!("empty host in: {spec}")));
        }
        if after.is_empty() {
            return Ok((host.to_string(), default_port));
        }
        let Some(port_str) = after.strip_prefix(':') else {
            return Err(Error::Config(format!("invalid port suffix in: {spec}")));
        };
        let port = port_str
            .parse::<u16>()
            .map_err(|_| Error::Config(format!("invalid port in: {spec}")))?;
        return Ok((host.to_string(), port));
    }
    if trimmed.matches(':').count() == 1
        && let Some((host, port_str)) = trimmed.split_once(':')
    {
        if host.is_empty() {
            return Err(Error::Config(format!("empty host in: {spec}")));
        }
        let port = port_str
            .parse::<u16>()
            .map_err(|_| Error::Config(format!("invalid port in: {spec}")))?;
        return Ok((host.to_string(), port));
    }
    Ok((trimmed.to_string(), default_port))
}

/// Resolve a `host[:port]` string (including scoped IPv6 like `[fe80::1%en2]:19400`)
/// into concrete `SocketAddr` values via `getaddrinfo`.
pub fn resolve_socket_addrs(spec: &str, default_port: u16) -> Result<Vec<SocketAddr>> {
    let (host, port) = split_host_port(spec, default_port)?;
    let chost = CString::new(host.as_str())
        .map_err(|_| Error::Config("address contains NUL byte".into()))?;
    let cport = CString::new(port.to_string())
        .map_err(|_| Error::Config("port contains NUL byte".into()))?;

    // SAFETY: zeroed `addrinfo` is valid hints storage.
    let mut hints: libc::addrinfo = unsafe { std::mem::zeroed() };
    hints.ai_family = libc::AF_UNSPEC;
    hints.ai_socktype = libc::SOCK_STREAM;

    let mut res: *mut libc::addrinfo = std::ptr::null_mut();
    // SAFETY: `chost` and `cport` are NUL-terminated; `res` is freed via `freeaddrinfo`.
    let rc = unsafe { libc::getaddrinfo(chost.as_ptr(), cport.as_ptr(), &hints, &mut res) };
    if rc != 0 || res.is_null() {
        return Err(Error::Config(format!(
            "cannot resolve USB4-IP address '{spec}'"
        )));
    }
    struct AddrGuard(*mut libc::addrinfo);
    impl Drop for AddrGuard {
        fn drop(&mut self) {
            // SAFETY: `self.0` was returned by a successful `getaddrinfo` call.
            unsafe { libc::freeaddrinfo(self.0) };
        }
    }
    let _guard = AddrGuard(res);
    let mut addrs = Vec::new();
    let mut cur = res;
    while !cur.is_null() {
        // SAFETY: `cur` points to a valid `addrinfo` entry.
        let info = unsafe { &*cur };
        if !info.ai_addr.is_null() {
            // SAFETY: `ai_addr` matches `ai_family`.
            let family = unsafe { (*info.ai_addr).sa_family } as libc::c_int;
            if family == libc::AF_INET
                && info.ai_addrlen as usize >= std::mem::size_of::<libc::sockaddr_in>()
            {
                // SAFETY: `ai_family == AF_INET` guarantees `sockaddr_in`.
                let sin = unsafe { &*(info.ai_addr.cast::<libc::sockaddr_in>()) };
                let ip = Ipv4Addr::from(u32::from_be(sin.sin_addr.s_addr));
                let port = u16::from_be(sin.sin_port);
                addrs.push(SocketAddr::V4(SocketAddrV4::new(ip, port)));
            } else if family == libc::AF_INET6
                && info.ai_addrlen as usize >= std::mem::size_of::<libc::sockaddr_in6>()
            {
                // SAFETY: `ai_family == AF_INET6` guarantees `sockaddr_in6`.
                let sin6 = unsafe { &*(info.ai_addr.cast::<libc::sockaddr_in6>()) };
                let ip = Ipv6Addr::from(sin6.sin6_addr.s6_addr);
                let port = u16::from_be(sin6.sin6_port);
                addrs.push(SocketAddr::V6(SocketAddrV6::new(
                    ip,
                    port,
                    sin6.sin6_flowinfo,
                    sin6.sin6_scope_id,
                )));
            }
        }
        cur = info.ai_next;
    }
    if addrs.is_empty() {
        return Err(Error::Config(format!(
            "no IPv4/IPv6 addresses resolved for '{spec}'"
        )));
    }
    Ok(addrs)
}

/// Bind a live TCP socket descriptor to a specific network interface name (`SO_BINDTODEVICE`
/// on Linux, `IP_BOUND_IF`/`IPV6_BOUND_IF` on macOS).
pub fn bind_socket_to_iface(fd: RawFd, iface: &str, is_ipv6: bool) -> io::Result<()> {
    if iface.is_empty()
        || iface.len() > 15
        || !iface.is_ascii()
        || iface.bytes().any(|b| b == 0 || b == b'/' || b == b'\\')
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid network interface name",
        ));
    }
    let cif = CString::new(iface)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "interface contains NUL"))?;
    #[cfg(target_os = "linux")]
    {
        let _ = is_ipv6;
        // SAFETY: `fd` is a live socket descriptor and `cif` is a NUL-terminated ASCII interface name.
        if unsafe {
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_BINDTODEVICE,
                cif.as_ptr().cast(),
                cif.as_bytes_with_nul().len() as libc::socklen_t,
            )
        } != 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
    #[cfg(target_os = "macos")]
    {
        // SAFETY: `cif` is a NUL-terminated C string.
        let idx = unsafe { libc::if_nametoindex(cif.as_ptr()) };
        if idx == 0 {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("unknown network interface '{iface}'"),
            ));
        }
        const IP_BOUND_IF: libc::c_int = 25;
        const IPV6_BOUND_IF: libc::c_int = 125;
        let (level, opt) = if is_ipv6 {
            (libc::IPPROTO_IPV6, IPV6_BOUND_IF)
        } else {
            (libc::IPPROTO_IP, IP_BOUND_IF)
        };
        // SAFETY: `fd` is a live socket descriptor and `idx` is an initialized interface index.
        if unsafe {
            libc::setsockopt(
                fd,
                level,
                opt,
                (&idx as *const libc::c_uint).cast(),
                std::mem::size_of_val(&idx) as libc::socklen_t,
            )
        } != 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = (fd, is_ipv6, cif);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "interface binding unsupported on this OS",
        ))
    }
}

fn bind_reuse_listener_on_iface(addr: SocketAddr, iface: Option<&str>) -> io::Result<TcpListener> {
    let domain = if addr.is_ipv4() {
        libc::AF_INET
    } else {
        libc::AF_INET6
    };
    // SAFETY: valid domain/SOCK_STREAM arguments; FD is wrapped immediately.
    let raw = unsafe { libc::socket(domain, libc::SOCK_STREAM, 0) };
    if raw < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `raw` is a newly created owned socket FD.
    let fd = unsafe { OwnedFd::from_raw_fd(raw) };
    // SAFETY: `fd` is live; set `FD_CLOEXEC`.
    let _ = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) };
    if let Some(ifname) = iface {
        bind_socket_to_iface(fd.as_raw_fd(), ifname, addr.is_ipv6())?;
    }
    let one: libc::c_int = 1;
    // SAFETY: `fd` is live and `one` is an initialized `c_int`.
    let _ = unsafe {
        libc::setsockopt(
            fd.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_REUSEADDR,
            (&one as *const libc::c_int).cast(),
            std::mem::size_of_val(&one) as libc::socklen_t,
        )
    };
    bind_raw_socket(fd.as_raw_fd(), addr)?;
    // SAFETY: `fd` is a bound TCP socket.
    if unsafe { libc::listen(fd.as_raw_fd(), 16) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(TcpListener::from(fd))
}

fn bind_raw_socket(fd: RawFd, addr: SocketAddr) -> io::Result<()> {
    match addr {
        SocketAddr::V4(v4) => {
            // SAFETY: zero-initialized `sockaddr_in` is valid.
            let mut sin: libc::sockaddr_in = unsafe { std::mem::zeroed() };
            sin.sin_family = libc::AF_INET as libc::sa_family_t;
            sin.sin_port = v4.port().to_be();
            sin.sin_addr = libc::in_addr {
                s_addr: u32::from_ne_bytes(v4.ip().octets()),
            };
            // SAFETY: `fd` is a live socket and `sin` has exact `sockaddr_in` length.
            if unsafe {
                libc::bind(
                    fd,
                    (&sin as *const libc::sockaddr_in).cast(),
                    std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t,
                )
            } != 0
            {
                return Err(io::Error::last_os_error());
            }
        }
        SocketAddr::V6(v6) => {
            // SAFETY: zero-initialized `sockaddr_in6` is valid.
            let mut sin6: libc::sockaddr_in6 = unsafe { std::mem::zeroed() };
            sin6.sin6_family = libc::AF_INET6 as libc::sa_family_t;
            sin6.sin6_port = v6.port().to_be();
            sin6.sin6_flowinfo = v6.flowinfo();
            sin6.sin6_addr = libc::in6_addr {
                s6_addr: v6.ip().octets(),
            };
            sin6.sin6_scope_id = v6.scope_id();
            // SAFETY: `fd` is a live socket and `sin6` has exact `sockaddr_in6` length.
            if unsafe {
                libc::bind(
                    fd,
                    (&sin6 as *const libc::sockaddr_in6).cast(),
                    std::mem::size_of::<libc::sockaddr_in6>() as libc::socklen_t,
                )
            } != 0
            {
                return Err(io::Error::last_os_error());
            }
        }
    }
    Ok(())
}

fn connect_with_optional_bind_on_iface(
    remote: SocketAddr,
    local_addr: Option<SocketAddr>,
    iface: Option<&str>,
    step_timeout: Duration,
) -> io::Result<TcpStream> {
    let bind_ip = local_addr.filter(|laddr| {
        (laddr.is_ipv4() && remote.is_ipv4()) || (laddr.is_ipv6() && remote.is_ipv6())
    });
    if bind_ip.is_some() || iface.is_some() {
        let domain = if remote.is_ipv4() {
            libc::AF_INET
        } else {
            libc::AF_INET6
        };
        // SAFETY: valid domain/SOCK_STREAM arguments; FD is wrapped immediately.
        let raw = unsafe { libc::socket(domain, libc::SOCK_STREAM, 0) };
        if raw < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `raw` is a newly created owned socket FD.
        let fd = unsafe { OwnedFd::from_raw_fd(raw) };
        // SAFETY: `fd` is live; set `FD_CLOEXEC`.
        let _ = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) };
        if let Some(ifname) = iface {
            bind_socket_to_iface(fd.as_raw_fd(), ifname, remote.is_ipv6())?;
        }
        if let Some(mut laddr) = bind_ip {
            laddr.set_port(0);
            bind_raw_socket(fd.as_raw_fd(), laddr)?;
        }
        let stream = TcpStream::from(fd);
        connect_raw_with_timeout(&stream, remote, step_timeout)?;
        return Ok(stream);
    }
    TcpStream::connect_timeout(&remote, step_timeout)
}

fn connect_raw_with_timeout(
    stream: &TcpStream,
    remote: SocketAddr,
    timeout: Duration,
) -> io::Result<()> {
    stream.set_nonblocking(true)?;
    let rc = match remote {
        SocketAddr::V4(v4) => {
            // SAFETY: zero-initialized `sockaddr_in` is valid.
            let mut sin: libc::sockaddr_in = unsafe { std::mem::zeroed() };
            sin.sin_family = libc::AF_INET as libc::sa_family_t;
            sin.sin_port = v4.port().to_be();
            sin.sin_addr = libc::in_addr {
                s_addr: u32::from_ne_bytes(v4.ip().octets()),
            };
            // SAFETY: `stream` is live and `sin` is initialized.
            unsafe {
                libc::connect(
                    stream.as_raw_fd(),
                    (&sin as *const libc::sockaddr_in).cast(),
                    std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t,
                )
            }
        }
        SocketAddr::V6(v6) => {
            // SAFETY: zero-initialized `sockaddr_in6` is valid.
            let mut sin6: libc::sockaddr_in6 = unsafe { std::mem::zeroed() };
            sin6.sin6_family = libc::AF_INET6 as libc::sa_family_t;
            sin6.sin6_port = v6.port().to_be();
            sin6.sin6_flowinfo = v6.flowinfo();
            sin6.sin6_addr = libc::in6_addr {
                s6_addr: v6.ip().octets(),
            };
            sin6.sin6_scope_id = v6.scope_id();
            // SAFETY: `stream` is live and `sin6` is initialized.
            unsafe {
                libc::connect(
                    stream.as_raw_fd(),
                    (&sin6 as *const libc::sockaddr_in6).cast(),
                    std::mem::size_of::<libc::sockaddr_in6>() as libc::socklen_t,
                )
            }
        }
    };
    if rc == 0 {
        return Ok(());
    }
    let err = io::Error::last_os_error();
    if !matches!(err.raw_os_error(), Some(libc::EINPROGRESS | libc::EINTR)) {
        return Err(err);
    }
    let deadline = Instant::now() + timeout;
    let mut pfd = [libc::pollfd {
        fd: stream.as_raw_fd(),
        events: libc::POLLOUT,
        revents: 0,
    }];
    loop {
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err(io::Error::new(io::ErrorKind::TimedOut, "connect timed out"));
        }
        let ready = crate::os::wait_fds(&mut pfd, rem)?;
        if ready > 0 {
            break;
        }
    }
    let mut so_err: libc::c_int = 0;
    let mut len = std::mem::size_of_val(&so_err) as libc::socklen_t;
    // SAFETY: `stream` is live and `so_err` is valid writable storage.
    if unsafe {
        libc::getsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_ERROR,
            (&mut so_err as *mut libc::c_int).cast(),
            &mut len,
        )
    } != 0
    {
        return Err(io::Error::last_os_error());
    }
    if so_err != 0 {
        return Err(io::Error::from_raw_os_error(so_err));
    }
    Ok(())
}

/// Apply low-latency, high-throughput tuning (`TCP_NODELAY`, stepped socket buffers,
/// optional `TCP_NOTSENT_LOWAT`, `TCP_QUICKACK`, `SO_BUSY_POLL`, `SO_NOSIGPIPE`, non-blocking).
fn configure_tcp_socket_with_buffers(
    stream: &TcpStream,
    buf_steps: &[libc::c_int],
    tuning: TcpTuning,
) -> Result<()> {
    stream.set_nodelay(true)?;
    let fd = stream.as_raw_fd();
    #[cfg(target_os = "macos")]
    {
        let one: libc::c_int = 1;
        // SAFETY: `fd` is a live socket and `one` is an initialized `c_int`.
        unsafe {
            let _ = libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_NOSIGPIPE,
                (&one as *const libc::c_int).cast(),
                std::mem::size_of_val(&one) as libc::socklen_t,
            );
        }
    }
    for opt in [libc::SO_SNDBUF, libc::SO_RCVBUF] {
        for &size in buf_steps {
            // SAFETY: `fd` is live and `size` is an initialized `c_int`.
            let rc = unsafe {
                libc::setsockopt(
                    fd,
                    libc::SOL_SOCKET,
                    opt,
                    (&size as *const libc::c_int).cast(),
                    std::mem::size_of_val(&size) as libc::socklen_t,
                )
            };
            if rc == 0 {
                break;
            }
        }
    }
    if let Some(lowat) = tuning.notsent_lowat {
        let val = lowat as libc::c_int;
        #[cfg(target_os = "linux")]
        // SAFETY: `fd` is a live TCP socket and `val` is an initialized `c_int`.
        unsafe {
            let _ = libc::setsockopt(
                fd,
                libc::IPPROTO_TCP,
                libc::TCP_NOTSENT_LOWAT,
                (&val as *const libc::c_int).cast(),
                std::mem::size_of_val(&val) as libc::socklen_t,
            );
        }
        #[cfg(target_os = "macos")]
        // SAFETY: `fd` is a live TCP socket and `val` is an initialized `c_int`; 0x201 is TCP_NOTSENT_LOWAT.
        unsafe {
            let _ = libc::setsockopt(
                fd,
                libc::IPPROTO_TCP,
                MACOS_TCP_NOTSENT_LOWAT,
                (&val as *const libc::c_int).cast(),
                std::mem::size_of_val(&val) as libc::socklen_t,
            );
        }
    }
    #[cfg(target_os = "linux")]
    {
        if tuning.quickack {
            rearm_quickack(fd);
        }
        if let Some(us) = tuning.busy_poll_us {
            let val = us as libc::c_int;
            // SAFETY: `fd` is a live socket and `val` is an initialized `c_int`.
            unsafe {
                let _ = libc::setsockopt(
                    fd,
                    libc::SOL_SOCKET,
                    libc::SO_BUSY_POLL,
                    (&val as *const libc::c_int).cast(),
                    std::mem::size_of_val(&val) as libc::socklen_t,
                );
            }
        }
    }
    stream.set_nonblocking(true)?;
    Ok(())
}

/// Apply low-latency, high-throughput tuning (`TCP_NODELAY`, stepped socket buffers,
/// optional `TCP_NOTSENT_LOWAT`, `TCP_QUICKACK`, `SO_BUSY_POLL`, `SO_NOSIGPIPE`, non-blocking).
pub fn configure_tcp_socket_tuned(stream: &TcpStream, tuning: TcpTuning) -> Result<()> {
    configure_tcp_socket_with_buffers(stream, TCP_BUF_STEPS, tuning)
}

/// Apply default low-latency, high-throughput tuning to a USB4-IP bulk TCP socket.
pub fn configure_tcp_socket(stream: &TcpStream) -> Result<()> {
    configure_tcp_socket_tuned(stream, TcpTuning::default())
}

/// Tune a paired USB4-IP express control TCP socket (smaller buffers, no `TCP_NOTSENT_LOWAT` cap).
pub fn configure_tcp_express_socket(stream: &TcpStream) -> Result<()> {
    let tuning = TcpTuning {
        notsent_lowat: None,
        ..TcpTuning::default()
    };
    configure_tcp_socket_with_buffers(stream, TCP_EXPRESS_BUF_STEPS, tuning)
}

/// Bind a reusable non-blocking TCP listener for `local_bind` (default `0.0.0.0:19400`).
pub fn bind_listener_for_peer(local_bind: Option<&str>) -> Result<TcpListener> {
    bind_listener_for_peer_on_iface(local_bind, None)
}

/// Bind a reusable non-blocking TCP listener, optionally pinned to `iface`.
pub fn bind_listener_for_peer_on_iface(
    local_bind: Option<&str>,
    iface: Option<&str>,
) -> Result<TcpListener> {
    let bind_spec = local_bind.unwrap_or("0.0.0.0:19400");
    let addrs = resolve_socket_addrs(bind_spec, DEFAULT_TCP_PORT)?;
    let listener = bind_reuse_listener_on_iface(addrs[0], iface)?;
    listener.set_nonblocking(true)?;
    Ok(listener)
}

/// Accept one incoming TCP connection on `listener` and tune it.
pub fn accept_one(listener: &TcpListener, timeout: Duration) -> Result<TcpStream> {
    let deadline = Instant::now() + timeout;
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                configure_tcp_socket(&stream)?;
                return Ok(stream);
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                let rem = deadline.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    return Err(Error::Timeout);
                }
                let mut pfd = [libc::pollfd {
                    fd: listener.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                }];
                let _ = crate::os::wait_fds(&mut pfd, rem.min(Duration::from_millis(25)));
            }
            Err(e) => return Err(e.into()),
        }
    }
}

/// Accept one TCP connection on `listener` while simultaneously answering UDP discovery beacons
/// so node 0 works whether node 1 passes `--peer <ip>` or uses zero-config beacon discovery.
pub fn accept_one_or_beacon(
    listener: &TcpListener,
    epoch: u64,
    local_node: NodeId,
    local_tcp_port: u16,
    discovery_port: u16,
    timeout: Duration,
) -> Result<TcpStream> {
    let beacon_sock = open_beacon_socket(discovery_port).ok();
    let pkt = encode_beacon(epoch, local_node, local_tcp_port);
    let targets = beacon_sock
        .as_ref()
        .map(|s| prepare_beacon_targets(s, discovery_port))
        .unwrap_or_default();
    let deadline = Instant::now() + timeout;
    let mut last_send: Option<Instant> = None;
    let mut buf = [0u8; 64];
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                configure_tcp_socket(&stream)?;
                return Ok(stream);
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
            Err(e) => return Err(e.into()),
        }
        let now = Instant::now();
        if now >= deadline {
            return Err(Error::Timeout);
        }
        if let Some(ref sock) = beacon_sock {
            if last_send.is_none_or(|prev| now.duration_since(prev) >= Duration::from_millis(100)) {
                for &dst in &targets {
                    let _ = sock.send_to(&pkt, dst);
                }
                last_send = Some(now);
            }
            while let Ok((n, src)) = sock.recv_from(&mut buf) {
                if let Some((pe, pn, pport)) = decode_beacon(&buf[..n])
                    && pe == epoch
                    && pn != local_node
                    && pport != 0
                {
                    let _ = sock.send_to(&pkt, SocketAddr::new(src.ip(), discovery_port));
                }
            }
        }
        let wait_dur = deadline
            .saturating_duration_since(Instant::now())
            .min(Duration::from_millis(25));
        let mut pfd = [
            libc::pollfd {
                fd: listener.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: beacon_sock.as_ref().map_or(-1, AsRawFd::as_raw_fd),
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        let nfds = if beacon_sock.is_some() { 2 } else { 1 };
        let _ = crate::os::wait_fds(&mut pfd[..nfds], wait_dur);
    }
}

/// Connect one tuned non-blocking TCP stream to `peer_addr` (returning the connected `SocketAddr`).
pub fn connect_tcp_with_addr(
    local_bind: Option<&str>,
    peer_addr: &str,
    timeout: Duration,
) -> Result<(TcpStream, SocketAddr, Option<SocketAddr>)> {
    connect_tcp_with_addr_on_iface(local_bind, peer_addr, None, timeout)
}

/// Connect one tuned non-blocking TCP stream, optionally pinned to `iface`.
pub fn connect_tcp_with_addr_on_iface(
    local_bind: Option<&str>,
    peer_addr: &str,
    iface: Option<&str>,
    timeout: Duration,
) -> Result<(TcpStream, SocketAddr, Option<SocketAddr>)> {
    let deadline = Instant::now() + timeout;
    let peers = resolve_socket_addrs(peer_addr, DEFAULT_TCP_PORT)?;
    let local_addr = local_bind
        .and_then(|s| resolve_socket_addrs(s, DEFAULT_TCP_PORT).ok())
        .and_then(|v| v.into_iter().next())
        .filter(|addr| !addr.ip().is_unspecified());
    loop {
        for &remote in &peers {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return Err(Error::Timeout);
            }
            match connect_with_optional_bind_on_iface(
                remote,
                local_addr,
                iface,
                rem.min(Duration::from_millis(250)),
            ) {
                Ok(stream) => {
                    configure_tcp_socket(&stream)?;
                    return Ok((stream, remote, local_addr));
                }
                Err(_) => {
                    if Instant::now() >= deadline {
                        return Err(Error::Timeout);
                    }
                }
            }
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn encode_lane_header(epoch: u64, lane_idx: u8, total_lanes: u8) -> [u8; LANE_BYTES] {
    let mut b = [0u8; LANE_BYTES];
    b[0..4].copy_from_slice(&LANE_MAGIC);
    b[4..6].copy_from_slice(&LANE_VERSION.to_le_bytes());
    b[6] = lane_idx;
    b[7] = total_lanes;
    b[8..16].copy_from_slice(&epoch.to_le_bytes());
    b
}

fn decode_lane_header(b: &[u8; LANE_BYTES]) -> Result<(u64, u8, u8)> {
    if b[0..4] != LANE_MAGIC {
        return Err(Error::Protocol("invalid USB4-IP sub-lane magic"));
    }
    let version = u16::from_le_bytes([b[4], b[5]]);
    if version != LANE_VERSION {
        return Err(Error::Protocol("unsupported USB4-IP sub-lane version"));
    }
    let lane_idx = b[6];
    let total_lanes = b[7];
    let epoch = u64::from_le_bytes(b[8..16].try_into().unwrap());
    Ok((epoch, lane_idx, total_lanes))
}

/// Extra bulk sub-lanes (`1..total_lanes`) and optional paired express sockets (`0..total_lanes`).
pub struct TcpLaneSet {
    pub extra_bulk: Vec<TcpStream>,
    pub express: Vec<Option<TcpStream>>,
}

/// Accept bulk sub-lanes `1..total_lanes` and optional express control sockets `0..total_lanes`
/// (`lane_idx | 0x80`) on the same listener, tolerating arbitrary arrival order.
pub fn accept_tcp_lanes(
    listener: &TcpListener,
    expected_peer_ip: Option<IpAddr>,
    epoch: u64,
    total_lanes: usize,
    want_express: bool,
    timeout: Duration,
) -> Result<TcpLaneSet> {
    let expected_bulk = total_lanes.saturating_sub(1);
    let expected_express = if want_express { total_lanes } else { 0 };
    let expected_total = expected_bulk + expected_express;
    if expected_total == 0 {
        return Ok(TcpLaneSet {
            extra_bulk: Vec::new(),
            express: (0..total_lanes).map(|_| None).collect(),
        });
    }
    let mut bulk_slots: Vec<Option<TcpStream>> = (0..expected_bulk).map(|_| None).collect();
    let mut express_slots: Vec<Option<TcpStream>> = (0..total_lanes).map(|_| None).collect();
    let deadline = Instant::now() + timeout;
    let mut filled = 0usize;
    while filled < expected_total {
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err(Error::Timeout);
        }
        let mut stream = accept_one(listener, rem)?;
        if let Some(exp_ip) = expected_peer_ip
            && let Ok(peer) = stream.peer_addr()
            && peer.ip() != exp_ip
        {
            continue;
        }
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err(Error::Timeout);
        }
        stream.set_nonblocking(false)?;
        stream.set_read_timeout(Some(rem))?;
        let mut hdr = [0u8; LANE_BYTES];
        stream.read_exact(&mut hdr)?;
        stream.set_read_timeout(None)?;
        let (pe, raw_lane, ptotal) = decode_lane_header(&hdr)?;
        let is_express = (raw_lane & LANE_FLAG_EXPRESS) != 0;
        let lane_idx = (raw_lane & !LANE_FLAG_EXPRESS) as usize;
        if pe != epoch || ptotal as usize != total_lanes || lane_idx >= total_lanes {
            return Err(Error::Protocol("USB4-IP sub-lane header mismatch"));
        }
        if is_express {
            if !want_express {
                return Err(Error::Protocol("unexpected USB4-IP express sub-lane"));
            }
            if express_slots[lane_idx].is_some() {
                return Err(Error::Protocol("duplicate USB4-IP express lane index"));
            }
            configure_tcp_express_socket(&stream)?;
            express_slots[lane_idx] = Some(stream);
        } else {
            if lane_idx == 0 {
                return Err(Error::Protocol("USB4-IP bulk lane 0 already established"));
            }
            let slot = lane_idx - 1;
            if bulk_slots[slot].is_some() {
                return Err(Error::Protocol("duplicate USB4-IP sub-lane index"));
            }
            configure_tcp_socket(&stream)?;
            bulk_slots[slot] = Some(stream);
        }
        filled += 1;
    }
    Ok(TcpLaneSet {
        extra_bulk: bulk_slots.into_iter().map(Option::unwrap).collect(),
        express: express_slots,
    })
}

/// Accept sub-lanes `1..total_lanes` on the same listener, ordered strictly by `lane_idx`.
pub fn accept_tcp_sub_lanes(
    listener: &TcpListener,
    expected_peer_ip: Option<IpAddr>,
    epoch: u64,
    total_lanes: usize,
    timeout: Duration,
) -> Result<Vec<TcpStream>> {
    Ok(accept_tcp_lanes(
        listener,
        expected_peer_ip,
        epoch,
        total_lanes,
        false,
        timeout,
    )?
    .extra_bulk)
}

/// Connect bulk sub-lanes `1..total_lanes` and optional express sockets `0..total_lanes`
/// (`lane_idx | 0x80`) to the same remote `SocketAddr`.
pub fn connect_tcp_lanes(
    remote: SocketAddr,
    local_addr: Option<SocketAddr>,
    epoch: u64,
    total_lanes: usize,
    want_express: bool,
    timeout: Duration,
) -> Result<TcpLaneSet> {
    connect_tcp_lanes_on_iface(
        remote,
        local_addr,
        None,
        epoch,
        total_lanes,
        want_express,
        timeout,
    )
}

/// Like [`connect_tcp_lanes`], optionally binding every sub-lane socket to `iface`.
pub fn connect_tcp_lanes_on_iface(
    remote: SocketAddr,
    local_addr: Option<SocketAddr>,
    iface: Option<&str>,
    epoch: u64,
    total_lanes: usize,
    want_express: bool,
    timeout: Duration,
) -> Result<TcpLaneSet> {
    let deadline = Instant::now() + timeout;
    let mut extra_bulk = Vec::with_capacity(total_lanes.saturating_sub(1));
    let mut express = Vec::with_capacity(total_lanes);
    for lane_idx in 1..total_lanes {
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err(Error::Timeout);
        }
        let mut stream = connect_with_optional_bind_on_iface(remote, local_addr, iface, rem)?;
        stream.set_nonblocking(false)?;
        stream.set_write_timeout(Some(rem))?;
        let hdr = encode_lane_header(epoch, lane_idx as u8, total_lanes as u8);
        stream.write_all(&hdr)?;
        stream.flush()?;
        stream.set_write_timeout(None)?;
        configure_tcp_socket(&stream)?;
        extra_bulk.push(stream);
    }
    for lane_idx in 0..total_lanes {
        if !want_express {
            express.push(None);
            continue;
        }
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err(Error::Timeout);
        }
        let mut stream = connect_with_optional_bind_on_iface(remote, local_addr, iface, rem)?;
        stream.set_nonblocking(false)?;
        stream.set_write_timeout(Some(rem))?;
        let hdr = encode_lane_header(epoch, LANE_FLAG_EXPRESS | lane_idx as u8, total_lanes as u8);
        stream.write_all(&hdr)?;
        stream.flush()?;
        stream.set_write_timeout(None)?;
        configure_tcp_express_socket(&stream)?;
        express.push(Some(stream));
    }
    Ok(TcpLaneSet {
        extra_bulk,
        express,
    })
}

/// Connect sub-lanes `1..total_lanes` to the same remote `SocketAddr` and announce `U4LN`.
pub fn connect_tcp_sub_lanes(
    remote: SocketAddr,
    local_addr: Option<SocketAddr>,
    epoch: u64,
    total_lanes: usize,
    timeout: Duration,
) -> Result<Vec<TcpStream>> {
    Ok(connect_tcp_lanes(remote, local_addr, epoch, total_lanes, false, timeout)?.extra_bulk)
}

/// Establish a tuned non-blocking TCP connection between two fabric peers.
///
/// The initiator (`is_listener == false`) connects to `peer_addr` (optionally binding a
/// local interface IP parsed from `local_bind`), while the acceptor (`is_listener == true`)
/// binds `local_bind` (or `0.0.0.0:DEFAULT_TCP_PORT`) and accepts one connection.
pub fn connect_tcp_peer(
    local_bind: Option<&str>,
    peer_addr: Option<&str>,
    is_listener: bool,
    timeout: Duration,
) -> Result<TcpStream> {
    connect_tcp_peer_on_iface(local_bind, peer_addr, None, is_listener, timeout)
}

/// Like [`connect_tcp_peer`], optionally binding the socket to `iface`.
pub fn connect_tcp_peer_on_iface(
    local_bind: Option<&str>,
    peer_addr: Option<&str>,
    iface: Option<&str>,
    is_listener: bool,
    timeout: Duration,
) -> Result<TcpStream> {
    if is_listener {
        let listener = bind_listener_for_peer_on_iface(local_bind, iface)?;
        accept_one(&listener, timeout)
    } else {
        let peer = peer_addr
            .ok_or_else(|| Error::Config("USB4-IP connector requires a peer address".into()))?;
        let (stream, _, _) = connect_tcp_with_addr_on_iface(local_bind, peer, iface, timeout)?;
        Ok(stream)
    }
}

/// Inspect active USB4-IP interfaces and OS TCP settings and return actionable tuning hints.
pub fn inspect_usb4_ip_tuning(ifaces: &[Usb4IpInterface]) -> Vec<String> {
    let mut warnings = Vec::new();
    for iface in ifaces {
        if iface.up
            && (!iface.ipv4.is_empty() || !iface.ipv6.is_empty())
            && iface.mtu.is_some_and(|m| m <= 1500)
        {
            warnings.push(format!(
                "USB4-IP interface {} uses MTU {} (max ~65500); raising MTU to 9000 or 65500 on both peers cuts framing overhead",
                iface.name,
                iface.mtu.unwrap_or(1500)
            ));
        }
    }
    #[cfg(target_os = "macos")]
    {
        if let Ok(out) = std::process::Command::new("sysctl")
            .args(["-n", "net.inet.tcp.delayed_ack"])
            .output()
            && out.status.success()
            && let Ok(val) = String::from_utf8_lossy(&out.stdout).trim().parse::<i32>()
            && val != 0
        {
            warnings.push(format!(
                "macOS net.inet.tcp.delayed_ack={val}; setting 0 or 2 reduces ping-pong latency spikes over Thunderbolt Bridge"
            ));
        }
    }
    #[cfg(target_os = "linux")]
    {
        let link_local_ifaces: Vec<&str> = ifaces
            .iter()
            .filter(|i| {
                i.up && i
                    .ipv4
                    .iter()
                    .any(|ip| ip.parse::<Ipv4Addr>().is_ok_and(|a| a.is_link_local()))
            })
            .map(|i| i.name.as_str())
            .collect();
        if link_local_ifaces.len() >= 2 {
            warnings.push(format!(
                "Multiple active USB4-IP interfaces ({}) carry 169.254.x.y link-local IPv4 addresses; pass ?iface=<dev> or scoped IPv6 [fe80::...%<dev>] to avoid ambiguous routing",
                link_local_ifaces.join(", ")
            ));
        }
        for (name, path) in [
            ("net.core.rmem_max", "/proc/sys/net/core/rmem_max"),
            ("net.core.wmem_max", "/proc/sys/net/core/wmem_max"),
        ] {
            if let Ok(raw) = std::fs::read_to_string(path)
                && let Ok(val) = raw.trim().parse::<u64>()
                && val < 4 * 1024 * 1024
            {
                warnings.push(format!(
                    "Linux {name}={val} (< 4 MiB); raise to >= 4194304 for full USB4-IP bandwidth"
                ));
            }
        }
    }
    warnings
}

/// Non-blocking `TcpStream` wrapper implementing `StreamIo`.
pub struct TcpStreamIo {
    stream: TcpStream,
}

impl TcpStreamIo {
    pub fn new(stream: TcpStream) -> Result<Self> {
        configure_tcp_socket(&stream)?;
        Ok(Self { stream })
    }

    pub fn as_raw_fd(&self) -> RawFd {
        self.stream.as_raw_fd()
    }
}

impl Read for TcpStreamIo {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.stream.read(buf)
    }
}

impl Write for TcpStreamIo {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.stream.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Wrap an established `TcpStream` as a `StreamLink` carrying `U4RD` frames over USB4-IP.
pub fn open_link(
    stream: TcpStream,
    mut caps: LinkCapabilities,
    rx_cap: usize,
) -> Result<StreamLink> {
    caps.transport_kind = TransportKind::Usb4Ip;
    caps.kernel_copies = true;
    caps.fixed_buffers = false;
    caps.sqpoll = false;
    caps.zero_copy_dma = false;
    let io = TcpStreamIo::new(stream)?;
    let fd = io.as_raw_fd();
    Ok(StreamLink::with_capacities(Box::new(io), caps, 64, rx_cap).with_raw_fd(fd))
}

fn encode_beacon(epoch: u64, node: NodeId, tcp_port: u16) -> [u8; BEACON_BYTES] {
    let mut b = [0u8; BEACON_BYTES];
    b[0..4].copy_from_slice(&BEACON_MAGIC);
    b[4..6].copy_from_slice(&BEACON_VERSION.to_le_bytes());
    b[8..12].copy_from_slice(&node.to_le_bytes());
    b[12..14].copy_from_slice(&tcp_port.to_le_bytes());
    b[16..24].copy_from_slice(&epoch.to_le_bytes());
    b
}

fn decode_beacon(b: &[u8]) -> Option<(u64, NodeId, u16)> {
    if b.len() < BEACON_BYTES || b[0..4] != BEACON_MAGIC {
        return None;
    }
    let version = u16::from_le_bytes(b[4..6].try_into().ok()?);
    if version != BEACON_VERSION {
        return None;
    }
    let node = u32::from_le_bytes(b[8..12].try_into().ok()?);
    let tcp_port = u16::from_le_bytes(b[12..14].try_into().ok()?);
    let epoch = u64::from_le_bytes(b[16..24].try_into().ok()?);
    Some((epoch, node, tcp_port))
}

fn directed_broadcast(ip: Ipv4Addr, mask: Option<Ipv4Addr>) -> Ipv4Addr {
    let mask_u32 = mask.map_or(0xFFFF_0000, u32::from);
    Ipv4Addr::from(u32::from(ip) | !mask_u32)
}

fn open_beacon_socket(discovery_port: u16) -> Result<UdpSocket> {
    let raw = {
        // SAFETY: valid AF_INET/SOCK_DGRAM arguments.
        let r = unsafe { libc::socket(libc::AF_INET, libc::SOCK_DGRAM, 0) };
        if r < 0 {
            return Err(io::Error::last_os_error().into());
        }
        // SAFETY: `r` is a newly created owned socket FD.
        unsafe { OwnedFd::from_raw_fd(r) }
    };
    let one: libc::c_int = 1;
    // SAFETY: `raw` is live and `one` is an initialized `c_int`.
    unsafe {
        let _ = libc::fcntl(raw.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC);
        let _ = libc::setsockopt(
            raw.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_REUSEADDR,
            (&one as *const libc::c_int).cast(),
            std::mem::size_of_val(&one) as libc::socklen_t,
        );
        #[cfg(target_os = "macos")]
        let _ = libc::setsockopt(
            raw.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_REUSEPORT,
            (&one as *const libc::c_int).cast(),
            std::mem::size_of_val(&one) as libc::socklen_t,
        );
    }
    bind_raw_socket(
        raw.as_raw_fd(),
        SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, discovery_port)),
    )?;
    let sock = UdpSocket::from(raw);
    sock.set_broadcast(true)?;
    sock.set_nonblocking(true)?;
    Ok(sock)
}

fn prepare_beacon_targets(sock: &UdpSocket, discovery_port: u16) -> Vec<SocketAddrV4> {
    let tb_ifaces = discover_interfaces();
    let ifaddrs = collect_ifaddrs();
    let mut targets: Vec<SocketAddrV4> = vec![
        SocketAddrV4::new(Ipv4Addr::BROADCAST, discovery_port),
        SocketAddrV4::new(DISCOVERY_MCAST_V4, discovery_port),
    ];
    for iface in &tb_ifaces {
        if let Some(info) = ifaddrs.get(&iface.name) {
            for &(ip, mask) in &info.ipv4 {
                let _ = sock.join_multicast_v4(&DISCOVERY_MCAST_V4, &ip);
                let bcast = directed_broadcast(ip, mask);
                let addr = SocketAddrV4::new(bcast, discovery_port);
                if !targets.contains(&addr) {
                    targets.push(addr);
                }
            }
        }
    }
    targets
}

/// Discover a peer over USB4-IP via UDP beacons for zero-config two-node startup.
///
/// Returns `(peer_ip, peer_tcp_port)` once a peer with matching `epoch` and `node != local_node`
/// answers on `discovery_port`.
pub fn discover_peer_beacon(
    epoch: u64,
    local_node: NodeId,
    local_tcp_port: u16,
    discovery_port: u16,
    timeout: Duration,
) -> Result<(IpAddr, u16)> {
    let sock = open_beacon_socket(discovery_port)?;
    let targets = prepare_beacon_targets(&sock, discovery_port);

    let pkt = encode_beacon(epoch, local_node, local_tcp_port);
    let deadline = Instant::now() + timeout;
    let mut last_send: Option<Instant> = None;
    let mut buf = [0u8; 64];
    loop {
        let now = Instant::now();
        if now >= deadline {
            return Err(Error::Timeout);
        }
        if last_send.is_none_or(|prev| now.duration_since(prev) >= Duration::from_millis(100)) {
            for &dst in &targets {
                let _ = sock.send_to(&pkt, dst);
            }
            last_send = Some(now);
        }
        match sock.recv_from(&mut buf) {
            Ok((n, src)) => {
                if let Some((pe, pn, pport)) = decode_beacon(&buf[..n])
                    && pe == epoch
                    && pn != local_node
                    && pport != 0
                {
                    // Send one immediate response beacon so the peer also sees us right away.
                    let _ = sock.send_to(&pkt, SocketAddr::new(src.ip(), discovery_port));
                    return Ok((src.ip(), pport));
                }
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(15));
            }
            Err(e) => return Err(e.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::StreamTransport;
    use usb4_proto::protocol::{FrameHeader, Kind, Packet};

    #[test]
    fn parses_macos_networksetup_thunderbolt_ports() {
        let sample = "\
Hardware Port: Ethernet Adapter (en3)
Device: en3
Ethernet Address: 32:67:7c:3f:a9:0a

Hardware Port: Thunderbolt Bridge
Device: bridge0
Ethernet Address: 36:8b:6e:2f:ce:00

Hardware Port: Wi-Fi
Device: en0
Ethernet Address: a0:9a:8e:18:56:fb

Hardware Port: Thunderbolt 1
Device: en1
Ethernet Address: 36:8b:6e:2f:ce:00

Hardware Port: Thunderbolt 2
Device: en2
Ethernet Address: 36:8b:6e:2f:ce:04
";
        let ports = parse_macos_hardware_ports(sample);
        assert_eq!(
            ports,
            vec![
                ("Thunderbolt Bridge".to_string(), "bridge0".to_string()),
                ("Thunderbolt 1".to_string(), "en1".to_string()),
                ("Thunderbolt 2".to_string(), "en2".to_string()),
            ]
        );
    }

    #[test]
    fn parses_macos_ifconfig_active_status() {
        let sample = "\
en0: flags=8863<UP,BROADCAST,SMART,RUNNING,SIMPLEX,MULTICAST> mtu 1500
\tinet 192.168.1.42 netmask 0xffff0000 broadcast 192.168.255.255
\tstatus: active
en1: flags=8863<UP,BROADCAST,SMART,RUNNING,SIMPLEX,MULTICAST> mtu 9000
\tstatus: inactive
bridge0: flags=8863<UP,BROADCAST,SMART,RUNNING,SIMPLEX,MULTICAST> mtu 1500
\tstatus: inactive
";
        let (active, mtus) = parse_macos_ifconfig_info(sample);
        assert!(active.contains("en0"));
        assert!(!active.contains("en1"));
        assert!(!active.contains("bridge0"));
        assert_eq!(mtus.get("en1"), Some(&9000));
        assert_eq!(mtus.get("bridge0"), Some(&1500));
    }

    #[test]
    fn parses_macos_tb_speeds_and_sub_lanes() {
        let sample = "\
Thunderbolt/USB4:
    Thunderbolt/USB4 Bus 1:
      Port:
          Status: No device connected
          Speed: Up to 40 Gb/s
          Receptacle: 2
    Thunderbolt/USB4 Bus 0:
      Port:
          Status: Device connected
          Speed: 20 Gb/s
          Receptacle: 1
";
        let speeds = parse_macos_thunderbolt_speeds(sample);
        assert_eq!(speeds.get(&1), Some(&20_000));
        assert_eq!(speeds.get(&2), None);

        let listener = bind_listener_for_peer(Some("127.0.0.1:0")).unwrap();
        let addr = listener.local_addr().unwrap();
        let l2 = listener.try_clone().unwrap();
        let srv = std::thread::spawn(move || {
            accept_tcp_sub_lanes(
                &l2,
                Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
                77,
                3,
                Duration::from_secs(3),
            )
            .unwrap()
        });
        let cli_lanes = connect_tcp_sub_lanes(addr, None, 77, 3, Duration::from_secs(3)).unwrap();
        let srv_lanes = srv.join().unwrap();
        assert_eq!(cli_lanes.len(), 2);
        assert_eq!(srv_lanes.len(), 2);

        // Verify express lane negotiation for total_lanes=1 and total_lanes=2 (out-of-order arrival).
        for total_lanes in [1usize, 2] {
            let l3 = listener.try_clone().unwrap();
            let srv_e = std::thread::spawn(move || {
                accept_tcp_lanes(
                    &l3,
                    Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
                    99,
                    total_lanes,
                    true,
                    Duration::from_secs(3),
                )
                .unwrap()
            });
            // Send express lanes in reverse order before bulk sub-lanes.
            let mut cli_expr: Vec<Option<TcpStream>> = (0..total_lanes).map(|_| None).collect();
            for lane_idx in (0..total_lanes).rev() {
                let mut s = TcpStream::connect(addr).unwrap();
                s.set_nonblocking(false).unwrap();
                s.write_all(&encode_lane_header(
                    99,
                    LANE_FLAG_EXPRESS | lane_idx as u8,
                    total_lanes as u8,
                ))
                .unwrap();
                s.flush().unwrap();
                configure_tcp_express_socket(&s).unwrap();
                cli_expr[lane_idx] = Some(s);
            }
            let mut cli_bulk = Vec::new();
            for lane_idx in 1..total_lanes {
                let mut s = TcpStream::connect(addr).unwrap();
                s.set_nonblocking(false).unwrap();
                s.write_all(&encode_lane_header(99, lane_idx as u8, total_lanes as u8))
                    .unwrap();
                s.flush().unwrap();
                configure_tcp_socket(&s).unwrap();
                cli_bulk.push(s);
            }
            let srv_set = srv_e.join().unwrap();
            assert_eq!(srv_set.extra_bulk.len(), total_lanes - 1);
            assert_eq!(cli_bulk.len(), total_lanes - 1);
            assert_eq!(srv_set.express.len(), total_lanes);
            assert!(srv_set.express.iter().all(Option::is_some));
            assert!(cli_expr.iter().all(Option::is_some));
        }
    }

    #[test]
    fn splits_and_resolves_ipv4_and_ipv6_addresses() {
        assert_eq!(
            split_host_port("169.254.10.2:19400", 19400).unwrap(),
            ("169.254.10.2".into(), 19400)
        );
        assert_eq!(
            split_host_port("169.254.10.2", 19400).unwrap(),
            ("169.254.10.2".into(), 19400)
        );
        assert_eq!(
            split_host_port("[fe80::1%en1]:19500", 19400).unwrap(),
            ("fe80::1%en1".into(), 19500)
        );
        assert_eq!(
            split_host_port("[::1]", 19400).unwrap(),
            ("::1".into(), 19400)
        );
        let resolved = resolve_socket_addrs("127.0.0.1:19400", 19400).unwrap();
        assert_eq!(resolved[0], "127.0.0.1:19400".parse().unwrap());
    }

    #[test]
    fn beacon_round_trip() {
        let pkt = encode_beacon(42, 1, 19405);
        assert_eq!(decode_beacon(&pkt), Some((42, 1, 19405)));
        assert_eq!(decode_beacon(&pkt[..10]), None);
    }

    #[test]
    fn tcp_peer_connect_and_stream_link_round_trip() {
        let listener = bind_reuse_listener_on_iface("127.0.0.1:0".parse().unwrap(), None).unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);

        let bind_addr = format!("127.0.0.1:{port}");
        let srv_bind = bind_addr.clone();
        let srv = std::thread::spawn(move || {
            connect_tcp_peer(Some(&srv_bind), None, true, Duration::from_secs(3)).unwrap()
        });
        let cli_stream =
            connect_tcp_peer(None, Some(&bind_addr), false, Duration::from_secs(3)).unwrap();
        let srv_stream = srv.join().unwrap();

        let caps = |peer| LinkCapabilities {
            peer,
            speed_mbps: 40_000,
            rx_speed_mbps: 0,
            controller_group: 0,
            transport_kind: TransportKind::Usb4Ip,
            kernel_copies: true,
            fixed_buffers: false,
            sqpoll: false,
            zero_copy_dma: false,
        };
        let mut link0 = open_link(srv_stream, caps(1), 16).unwrap();
        let mut link1 = open_link(cli_stream, caps(0), 16).unwrap();
        assert_eq!(link0.capabilities().transport_kind, TransportKind::Usb4Ip);

        let mut hdr = FrameHeader::control(Kind::Data, 0, 1, 1);
        hdr.total = 12;
        let pkt = Packet::new(hdr, b"usb4-ip-ping").unwrap();
        link0.try_submit(&pkt).unwrap().unwrap();
        link0.flush().unwrap();

        let deadline = Instant::now() + Duration::from_secs(2);
        let mut received = None;
        while Instant::now() < deadline {
            if let Some(crate::Event::Received(p)) = link1.poll().unwrap() {
                received = Some(p.data().to_vec());
                break;
            }
            std::thread::yield_now();
        }
        assert_eq!(received.as_deref(), Some(b"usb4-ip-ping".as_slice()));
    }

    #[test]
    fn warns_on_multiple_link_local_usb4_ip_interfaces() {
        let mk = |name: &str, ip: &str| Usb4IpInterface {
            name: name.into(),
            hardware_port: Some("thunderbolt-net".into()),
            ipv4: vec![ip.into()],
            ipv6: Vec::new(),
            speed_mbps: 40_000,
            tx_speed_mbps: 40_000,
            rx_speed_mbps: 40_000,
            mtu: Some(9000),
            up: true,
            is_bridge: false,
        };
        let hints = inspect_usb4_ip_tuning(&[
            mk("thunderbolt0", "169.254.1.1"),
            mk("thunderbolt1", "169.254.2.1"),
        ]);
        if cfg!(target_os = "linux") {
            assert!(
                hints.iter().any(|h| h.contains("?iface=<dev>")),
                "expected multi-interface link-local advisory, got {hints:?}"
            );
        }
    }
}
