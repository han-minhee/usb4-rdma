use super::{
    addr::bind_raw_socket,
    discovery::{collect_ifaddrs, discover_interfaces},
    tuning::configure_tcp_socket,
};
use std::{
    io,
    net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4, TcpListener, TcpStream, UdpSocket},
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    time::{Duration, Instant},
};
use usb4_proto::{Error, NodeId, Result};

const DISCOVERY_MCAST_V4: Ipv4Addr = Ipv4Addr::new(239, 254, 85, 52);
const BEACON_MAGIC: [u8; 4] = *b"U4DP";
const BEACON_VERSION: u16 = 1;
const BEACON_BYTES: usize = 24;

pub(super) fn encode_beacon(epoch: u64, node: NodeId, tcp_port: u16) -> [u8; BEACON_BYTES] {
    let mut b = [0u8; BEACON_BYTES];
    b[0..4].copy_from_slice(&BEACON_MAGIC);
    b[4..6].copy_from_slice(&BEACON_VERSION.to_le_bytes());
    b[8..12].copy_from_slice(&node.to_le_bytes());
    b[12..14].copy_from_slice(&tcp_port.to_le_bytes());
    b[16..24].copy_from_slice(&epoch.to_le_bytes());
    b
}

pub(super) fn decode_beacon(b: &[u8]) -> Option<(u64, NodeId, u16)> {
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
