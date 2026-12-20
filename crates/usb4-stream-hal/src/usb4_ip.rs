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
const TCP_BUF_BYTES: libc::c_int = 4 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct Usb4IpInterface {
    pub name: String,
    pub hardware_port: Option<String>,
    pub ipv4: Vec<String>,
    pub ipv6: Vec<String>,
    pub speed_mbps: u32,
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

/// Parse `ifconfig -a` output into the set of interfaces reporting `status: active`.
pub fn parse_macos_ifconfig_active(raw: &str) -> BTreeSet<String> {
    let mut active = BTreeSet::new();
    let mut current: Option<String> = None;
    for line in raw.lines() {
        if !line.starts_with([' ', '\t']) {
            current = line
                .split(':')
                .next()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
            continue;
        }
        if let Some(ref iface) = current
            && let Some(status) = line.trim().strip_prefix("status:")
            && status.trim().eq_ignore_ascii_case("active")
        {
            active.insert(iface.clone());
        }
    }
    active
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
                let speed_mbps = std::fs::read_to_string(path.join("speed"))
                    .ok()
                    .and_then(|s| s.trim().parse::<i64>().ok())
                    .filter(|&v| v > 0)
                    .map_or(40_000, |v| v as u32);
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
        let active_ifaces = std::process::Command::new("ifconfig")
            .arg("-a")
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| parse_macos_ifconfig_active(&String::from_utf8_lossy(&o.stdout)))
            .unwrap_or_default();
        for (port, dev) in ports {
            let info = ifaddrs.get(&dev);
            let is_bridge =
                port.to_ascii_lowercase().contains("bridge") || dev.starts_with("bridge");
            let has_ip = info.is_some_and(|i| !i.ipv4.is_empty() || !i.ipv6.is_empty());
            out.push(Usb4IpInterface {
                name: dev.clone(),
                hardware_port: Some(port),
                ipv4: info
                    .map(|i| i.ipv4.iter().map(|(ip, _)| ip.to_string()).collect())
                    .unwrap_or_default(),
                ipv6: info
                    .map(|i| i.ipv6.iter().map(ToString::to_string).collect())
                    .unwrap_or_default(),
                speed_mbps: 40_000,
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

fn bind_reuse_listener(addr: SocketAddr) -> io::Result<TcpListener> {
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

fn connect_with_optional_bind(
    remote: SocketAddr,
    local_addr: Option<SocketAddr>,
    step_timeout: Duration,
) -> io::Result<TcpStream> {
    if let Some(mut laddr) = local_addr {
        let same_family =
            (laddr.is_ipv4() && remote.is_ipv4()) || (laddr.is_ipv6() && remote.is_ipv6());
        if same_family {
            laddr.set_port(0);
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
            bind_raw_socket(fd.as_raw_fd(), laddr)?;
            let stream = TcpStream::from(fd);
            connect_raw_with_timeout(&stream, remote, step_timeout)?;
            return Ok(stream);
        }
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

/// Apply low-latency, high-throughput tuning (`TCP_NODELAY`, 4 MiB socket buffers, non-blocking).
pub fn configure_tcp_socket(stream: &TcpStream) -> Result<()> {
    stream.set_nodelay(true)?;
    for opt in [libc::SO_SNDBUF, libc::SO_RCVBUF] {
        let size = TCP_BUF_BYTES;
        // SAFETY: `stream` owns a live socket FD and `size` is an initialized `c_int`.
        let _ = unsafe {
            libc::setsockopt(
                stream.as_raw_fd(),
                libc::SOL_SOCKET,
                opt,
                (&size as *const libc::c_int).cast(),
                std::mem::size_of_val(&size) as libc::socklen_t,
            )
        };
    }
    stream.set_nonblocking(true)?;
    Ok(())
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
    let deadline = Instant::now() + timeout;
    if is_listener {
        let bind_spec = local_bind.unwrap_or("0.0.0.0:19400");
        let addrs = resolve_socket_addrs(bind_spec, DEFAULT_TCP_PORT)?;
        let listener = bind_reuse_listener(addrs[0])?;
        listener.set_nonblocking(true)?;
        loop {
            match listener.accept() {
                Ok((stream, _)) => {
                    configure_tcp_socket(&stream)?;
                    return Ok(stream);
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    if Instant::now() >= deadline {
                        return Err(Error::Timeout);
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(e) => return Err(e.into()),
            }
        }
    } else {
        let peer = peer_addr
            .ok_or_else(|| Error::Config("USB4-IP connector requires a peer address".into()))?;
        let peers = resolve_socket_addrs(peer, DEFAULT_TCP_PORT)?;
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
                match connect_with_optional_bind(
                    remote,
                    local_addr,
                    rem.min(Duration::from_millis(250)),
                ) {
                    Ok(stream) => {
                        configure_tcp_socket(&stream)?;
                        return Ok(stream);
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
en1: flags=8863<UP,BROADCAST,SMART,RUNNING,SIMPLEX,MULTICAST> mtu 1500
\tstatus: inactive
bridge0: flags=8863<UP,BROADCAST,SMART,RUNNING,SIMPLEX,MULTICAST> mtu 1500
\tstatus: inactive
";
        let active = parse_macos_ifconfig_active(sample);
        assert!(active.contains("en0"));
        assert!(!active.contains("en1"));
        assert!(!active.contains("bridge0"));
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
        let listener = bind_reuse_listener("127.0.0.1:0".parse().unwrap()).unwrap();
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
}
