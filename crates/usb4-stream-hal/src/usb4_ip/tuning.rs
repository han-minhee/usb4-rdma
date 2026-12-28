use super::discovery::Usb4IpInterface;
#[cfg(target_os = "linux")]
use std::net::Ipv4Addr;
use std::{
    net::TcpStream,
    os::fd::{AsRawFd, RawFd},
};
use usb4_proto::Result;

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
