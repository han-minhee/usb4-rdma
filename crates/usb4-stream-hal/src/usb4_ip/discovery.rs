use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::CStr,
    net::{Ipv4Addr, Ipv6Addr},
};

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
pub(super) struct IfAddrsInfo {
    pub(super) up: bool,
    pub(super) ipv4: Vec<(Ipv4Addr, Option<Ipv4Addr>)>,
    pub(super) ipv6: Vec<Ipv6Addr>,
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

pub(super) fn collect_ifaddrs() -> BTreeMap<String, IfAddrsInfo> {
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
